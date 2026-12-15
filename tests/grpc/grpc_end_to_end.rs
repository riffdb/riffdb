//! Loopback gRPC conformance over an injected API-neutral application service.

#![cfg(all(feature = "server", feature = "client"))]
#![forbid(unsafe_code)]

use std::collections::BTreeSet;
use std::num::NonZeroU16;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use riffdb_api_grpc::generated::admin_service_client::AdminServiceClient;
use riffdb_api_grpc::generated::contract_service_client::ContractServiceClient;
use riffdb_api_grpc::generated::query_service_client::QueryServiceClient;
use riffdb_api_grpc::{
    CheckedGrpcRestoreRetrySecurityContext, CheckedGrpcSecurityContext, DEADLINE_EXCEEDED_MESSAGE,
    GrpcApplication, GrpcBootstrapCompletion, GrpcDeploymentCompletion, GrpcLifecycleRoute,
    GrpcOfflineMaintenanceOperation, GrpcRequestLimits, UNAUTHENTICATED_MESSAGE,
};
use riffdb_application::{
    ApplicationInstallationCampaign, ApplicationInstallationPlan, InstallationStage,
    InstallationStageEvidence,
};
use riffdb_auth::{
    AuthenticatedPrincipal, AuthenticationContext, AuthenticationFailure,
    CapabilityDigestKeyProvider, CredentialAuthenticator, CurrentCapabilityActivity,
    CurrentCapabilityResolver, OpaqueCredential,
};
use riffdb_client_rust::{
    BearerCredential, CallMetadata, RiffDbClient, StartApplicationInstallation,
};
use riffdb_errors::{
    PublicError, ValidationCode, ValidationIssue, ValidationIssues, ValidationPath,
};
use riffdb_proto::v1;
use riffdb_proto::{MAX_PUBLIC_ERROR_BYTES, decode_public_error};
use riffdb_service::{
    AdministrationApplication, ApplicationService, CommandToolDiscoveryItem, CommitApplication,
    CompactCommandToolDiscoveryItem, CompactResourceDescriptor, ContractApplication,
    ContractDescriptor, CreateCapabilityInvocation, CreateCapabilityResult, CursorToken,
    DiscoverCommandToolsRequest, DiscoverCommandToolsResult, DiscoverResourcesRequest,
    DiscoverResourcesResult, DiscoveryApplication, DiscoveryCatalogFence, DiscoveryRepresentation,
    FixedToolKind, GetContractVersionResult, GetOfflineMaintenanceOperationResult,
    GetProjectionStatusResult, GetReactiveWakeupResult, HealthContext, HealthRequest, HealthResult,
    ListPendingOutboxDeliveriesResult, OfflineMaintenanceApplication,
    OfflineMaintenanceObservationPhase, OfflineMaintenanceOperationObservation,
    OfflineMaintenanceStartDisposition, OfflineMaintenanceStartResult, OperationSchemaCatalog,
    Page, PageLimit, ProjectionFailureCode, ProjectionPageFence, ProjectionRow,
    ProjectionStatusSnapshot, ProjectionUnavailableReason, QueryApplication, QueryProjectionReady,
    QueryProjectionRequest, QueryProjectionResult, ReactiveWakeupGeneration,
    RecoveryOfflineMaintenanceApplication, RecoveryRestoreOfflineBackupInvocation, RequestContext,
    ResolveCommandOutcomeResult, ResolveCommandOutcomeSelectorRef, ResourceDescriptor,
    RestoreOfflineBackupInvocation, RestoreRetryOfflineMaintenanceApplication, ServiceFailure,
    ServiceFuture, SymbolicQueryApplication, TraceProvenanceResult,
};
use riffdb_testkit::authorization::{
    AuthorizationFixture, AuthorizationFixtureConfig, AuthorizationFixtureTimes,
};
use riffdb_types::{
    ActorId, ActorKind, ApplicationInstallationCampaignId, Audience, BackupNameV1,
    CapabilityGrantV1, CapabilityPermissionsV1, CommitSequence, ContractBundleHash,
    ContractLineage, ContractPlanRootHash, ContractVersion, DatabaseId, Environment,
    FrontierPosition, OfflineMaintenanceInputHash, OfflineMaintenanceOperationId,
    OfflineMaintenanceOperationKind, OfflineMaintenanceReplacementConfirmation, PartitionScopeV1,
    PlanHash, ProjectionGeneration, ProjectionId, ProjectionIdentity, ProjectionPlanHash,
    RequestId, ServiceIngressKindV1, ServiceOperationV1, SourceHash, TenantScope, Timestamp,
    offline_maintenance_input_hash,
};
use tokio::sync::oneshot;
use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};
use tonic::codegen::http::uri::PathAndQuery;
use tonic::metadata::MetadataValue;
use tonic::transport::server::TcpIncoming;
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Code, Request, Response, Status};
use tonic_prost::prost::Message as _;
use tonic_prost::prost::bytes::{Buf, BufMut};

#[path = "unary_transport.rs"]
mod unary_transport;

const CAPABILITY_TOKEN: &str = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8";
const CAPABILITY_KEYS: &[u8] = b"riffdb-capability-digest-keys-v1\n1:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n";
const LINEAGE: &str = "grpc-projection";
const SERVER_GENERATION: [u8; 16] = [0xa5; 16];
const OUTCOME_LOCATOR: &str = "riffdb://outcome/agent_01/legalspend/2/riffdb_cmd_legalspend_allocatebudget/AQAAAAEAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

#[derive(Clone, Debug, Eq, PartialEq)]
struct ObservedInvocation {
    request_id: RequestId,
    capability_id: riffdb_types::CapabilityId,
    principal_id: ActorId,
    ingress: ServiceIngressKindV1,
    operation: ServiceOperationV1,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn installation_start_retry_and_observe_cross_authenticated_grpc() {
    let database_id =
        DatabaseId::from_unix_milliseconds_and_random(25, [0x25; 10]).expect("database ID");
    let environment = Environment::new("dev").expect("environment");
    let audience = Audience::new("grpc-loopback").expect("audience");
    let principal = authenticated_principal(database_id, environment.clone(), audience.clone());
    let service = Arc::new(ProjectionService::new());
    let route: Arc<dyn GrpcLifecycleRoute> = Arc::new(ActiveRoute {
        service: service.clone(),
        security: CheckedGrpcSecurityContext::new(
            Arc::new(AcceptingAuthenticator { principal }),
            AuthenticationContext::new(database_id, environment, audience),
            Arc::new(
                CapabilityDigestKeyProvider::parse_document(CAPABILITY_KEYS)
                    .expect("capability keys"),
            ),
        ),
        read_stage_telemetry: None,
        swap_on_admission: None,
    });
    let application = GrpcApplication::new(
        route,
        GrpcRequestLimits::new(Duration::from_secs(30)).expect("request limit"),
    );
    let incoming =
        TcpIncoming::bind("127.0.0.1:0".parse().expect("loopback address")).expect("bind listener");
    let address = incoming.local_addr().expect("listener address");
    let (shutdown_sender, shutdown_receiver) = oneshot::channel();
    let server = tokio::spawn(
        Server::builder()
            .add_service(application.admin_server())
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = shutdown_receiver.await;
            }),
    );
    let channel = Endpoint::from_shared(format!("http://{address}"))
        .expect("endpoint")
        .connect()
        .await
        .expect("connect");
    let mut client = RiffDbClient::from_channel(channel);
    let metadata =
        CallMetadata::authenticated(BearerCredential::new(CAPABILITY_TOKEN).expect("credential"));
    let campaign_id =
        ApplicationInstallationCampaignId::from_unix_milliseconds_and_random(31, [0x31; 10])
            .expect("campaign ID");
    let plan = ApplicationInstallationPlan::decode_canonical(include_bytes!(
        "../../fixtures/installation/application-installation-plan-v1.json"
    ))
    .expect("canonical plan");
    let start = StartApplicationInstallation::new(campaign_id, plan);
    let first = client
        .start_application_installation_with_retry(
            &start,
            riffdb_client_rust::AttemptBudget::new(2).expect("attempt budget"),
            &metadata,
        )
        .await
        .expect("start campaign");
    let first_observation = first.observation.expect("start observation");
    assert_eq!(
        first_observation.completed_stages,
        vec![v1::ApplicationInstallationStage::Preflight as i32]
    );
    assert_eq!(
        first_observation.next_action,
        v1::ApplicationInstallationNextAction::DeployContract as i32
    );

    let retry = client
        .start_application_installation_with_retry(
            &start,
            riffdb_client_rust::AttemptBudget::new(2).expect("attempt budget"),
            &metadata,
        )
        .await
        .expect("same campaign retry");
    assert_eq!(retry.observation, Some(first_observation.clone()));

    let observed = client
        .get_application_installation(
            v1::GetApplicationInstallationRequest {
                request_id: request_id(0x32).into_bytes().to_vec(),
                campaign_id: campaign_id.into_bytes().to_vec(),
            },
            &metadata,
        )
        .await
        .expect("observe campaign");
    let Some(v1::get_application_installation_response::Result::Found(found)) = observed.result
    else {
        panic!("campaign must be retained");
    };
    assert_eq!(found.observation, Some(first_observation));
    assert_eq!(
        service
            .observed()
            .into_iter()
            .map(|item| item.operation)
            .collect::<Vec<_>>(),
        vec![
            ServiceOperationV1::StartApplicationInstallation,
            ServiceOperationV1::StartApplicationInstallation,
            ServiceOperationV1::GetApplicationInstallation,
        ]
    );

    shutdown_sender.send(()).expect("server running");
    server.await.expect("server task").expect("clean shutdown");
}

struct ProjectionService {
    projection_payload: Option<riffdb_types::CanonicalValue>,
    observed: Mutex<Vec<ObservedInvocation>>,
    command_discovery_prior: Mutex<Vec<bool>>,
    outcome_locators: Mutex<Vec<String>>,
    shortened_deadline_observed: Mutex<bool>,
    /// What was left of each invocation's deadline when it reached the service.
    remaining_deadlines: Mutex<Vec<Duration>>,
    pending_probe: Mutex<Option<PendingProbe>>,
    current_authority: Option<Arc<AuthorizationFixture>>,
    resource_cursors: Mutex<ResourceCursorState>,
    maintenance_invocations: Mutex<Vec<ObservedMaintenanceInvocation>>,
    installation: Mutex<Option<(ApplicationInstallationPlan, ApplicationInstallationCampaign)>>,
    /// Optional residual-stage sink for SpawnDispatch in the gRPC harness.
    read_stage_telemetry: Option<Arc<dyn riffdb_service::ServiceTelemetry>>,
    authoritative_tuples: Arc<Mutex<AuthoritativeTupleState>>,
    tuple_commit_notify: Arc<tokio::sync::Notify>,
    event_stream_handler: Option<
        Arc<
            dyn Fn() -> ServiceFuture<'static, riffdb_service::ConsumeEventStreamResult>
                + Send
                + Sync,
        >,
    >,
}

#[derive(Default)]
struct AuthoritativeTupleState {
    head: u64,
    snapshots: std::collections::BTreeMap<u64, Option<i64>>,
}

impl riffdb_service::ApplicationInstallationApplication for ProjectionService {
    fn start_application_installation(
        &self,
        context: RequestContext,
        request: riffdb_service::StartApplicationInstallationRequest,
    ) -> ServiceFuture<'_, riffdb_service::ApplicationInstallationOperationResult> {
        self.observe(&context, ServiceOperationV1::StartApplicationInstallation);
        let (campaign_id, plan) = request.into_parts();
        let mut retained = self.installation.lock().expect("installation state lock");
        match retained.as_mut() {
            Some((stored_plan, campaign)) if stored_plan == plan.as_ref() => {
                if campaign.resume(campaign_id, plan.as_ref()).is_err() {
                    return denied();
                }
            }
            Some(_) => return denied(),
            None => {
                retained.replace((
                    plan.as_ref().clone(),
                    ApplicationInstallationCampaign::start(campaign_id, plan.identity()),
                ));
            }
        }
        let (stored_plan, campaign) = retained.as_mut().expect("installed campaign");
        if campaign.observe().next_stage() == Some(InstallationStage::Preflight) {
            let input = stored_plan.input();
            if campaign
                .complete_stage(
                    stored_plan,
                    InstallationStageEvidence::Preflight {
                        source_hash: input.source_hash,
                        lock_hash: input.lock_hash,
                        manifest_hash: input.manifest_hash,
                    },
                )
                .is_err()
            {
                return denied();
            }
        }
        let result = riffdb_service::ApplicationInstallationOperationResult::new(
            stored_plan.input().target.lineage().clone(),
            campaign.observe(),
            None,
        )
        .map_err(|_| ServiceFailure::from(PublicError::authorization_denied()));
        Box::pin(async move { result })
    }

    fn get_application_installation(
        &self,
        context: RequestContext,
        request: riffdb_service::GetApplicationInstallationRequest,
    ) -> ServiceFuture<'_, riffdb_service::GetApplicationInstallationResult> {
        self.observe(&context, ServiceOperationV1::GetApplicationInstallation);
        let result = self
            .installation
            .lock()
            .expect("installation state lock")
            .as_ref()
            .filter(|(_, campaign)| campaign.observe().campaign_id() == request.campaign_id())
            .map_or_else(
                || Ok(riffdb_service::GetApplicationInstallationResult::NotFound),
                |(plan, campaign)| {
                    riffdb_service::ApplicationInstallationOperationResult::new(
                        plan.input().target.lineage().clone(),
                        campaign.observe(),
                        None,
                    )
                    .map(|result| {
                        riffdb_service::GetApplicationInstallationResult::Found(Box::new(result))
                    })
                    .map_err(|_| ServiceFailure::from(PublicError::authorization_denied()))
                },
            );
        Box::pin(async move { result })
    }
}

struct PendingProbe {
    started: oneshot::Sender<()>,
    cancelled: oneshot::Sender<()>,
}

#[derive(Default)]
struct ResourceCursorState {
    next_ordinal: u8,
    valid: BTreeSet<CursorToken>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum ObservedMaintenanceInvocation {
    Create {
        request_id: RequestId,
        operation_id: OfflineMaintenanceOperationId,
        backup_name: String,
    },
    Restore {
        redacted_invocation: String,
    },
    Retire {
        request_id: RequestId,
        operation_id: OfflineMaintenanceOperationId,
        backup_name: String,
    },
    Scrub {
        request_id: RequestId,
        operation_id: OfflineMaintenanceOperationId,
    },
    Get {
        request_id: RequestId,
        operation_id: OfflineMaintenanceOperationId,
    },
}

impl ProjectionService {
    fn new() -> Self {
        Self {
            projection_payload: None,
            observed: Mutex::new(Vec::new()),
            command_discovery_prior: Mutex::new(Vec::new()),
            outcome_locators: Mutex::new(Vec::new()),
            shortened_deadline_observed: Mutex::new(false),
            remaining_deadlines: Mutex::new(Vec::new()),
            pending_probe: Mutex::new(None),
            read_stage_telemetry: None,
            current_authority: None,
            resource_cursors: Mutex::new(ResourceCursorState::default()),
            maintenance_invocations: Mutex::new(Vec::new()),
            installation: Mutex::new(None),
            authoritative_tuples: Arc::new(Mutex::new(AuthoritativeTupleState::default())),
            tuple_commit_notify: Arc::new(tokio::sync::Notify::new()),
            event_stream_handler: None,
        }
    }

    fn with_current_authority(current_authority: Arc<AuthorizationFixture>) -> Self {
        Self {
            current_authority: Some(current_authority),
            ..Self::new()
        }
    }

    fn observed(&self) -> Vec<ObservedInvocation> {
        self.observed
            .lock()
            .expect("observation lock remains available")
            .clone()
    }

    fn maintenance_invocations(&self) -> Vec<ObservedMaintenanceInvocation> {
        self.maintenance_invocations
            .lock()
            .expect("maintenance observation lock remains available")
            .clone()
    }

    fn observe(&self, context: &RequestContext, operation: ServiceOperationV1) {
        self.remaining_deadlines
            .lock()
            .expect("deadline observation lock remains available")
            .push(
                context
                    .control()
                    .deadline()
                    .saturating_duration_since(Instant::now()),
            );
        self.observed
            .lock()
            .expect("observation lock remains available")
            .push(ObservedInvocation {
                request_id: context.request_id(),
                capability_id: context.principal().capability_id(),
                principal_id: context.principal().principal_id().clone(),
                ingress: context.ingress(),
                operation,
            });
    }

    fn command_discovery_prior(&self) -> Vec<bool> {
        self.command_discovery_prior
            .lock()
            .expect("discovery observation lock remains available")
            .clone()
    }

    fn outcome_locators(&self) -> Vec<String> {
        self.outcome_locators
            .lock()
            .expect("outcome observation lock remains available")
            .clone()
    }

    fn remaining_deadlines(&self) -> Vec<Duration> {
        self.remaining_deadlines
            .lock()
            .expect("deadline observation lock remains available")
            .clone()
    }

    fn shortened_deadline_observed(&self) -> bool {
        *self
            .shortened_deadline_observed
            .lock()
            .expect("deadline observation lock remains available")
    }

    fn prepare_pending_probe(&self) -> (oneshot::Receiver<()>, oneshot::Receiver<()>) {
        let (started_sender, started_receiver) = oneshot::channel();
        let (cancelled_sender, cancelled_receiver) = oneshot::channel();
        let previous = self
            .pending_probe
            .lock()
            .expect("pending-probe lock remains available")
            .replace(PendingProbe {
                started: started_sender,
                cancelled: cancelled_sender,
            });
        assert!(previous.is_none(), "only one pending probe may be armed");
        (started_receiver, cancelled_receiver)
    }

    fn take_pending_probe(&self) -> PendingProbe {
        self.pending_probe
            .lock()
            .expect("pending-probe lock remains available")
            .take()
            .expect("pending request must have an armed probe")
    }

    fn current_authority_allows(&self, context: &RequestContext) -> bool {
        let Some(fixture) = &self.current_authority else {
            return true;
        };
        fixture
            .current_capability_resolver()
            .resolve_current(context.principal())
            .is_ok_and(|current| current.activity() == CurrentCapabilityActivity::Active)
    }

    fn issue_resource_cursor(&self) -> CursorToken {
        let mut state = self
            .resource_cursors
            .lock()
            .expect("resource-cursor lock remains available");
        state.next_ordinal = state
            .next_ordinal
            .checked_add(1)
            .expect("the conformance test issues only bounded cursor tokens");
        let token = CursorToken::from_bytes([state.next_ordinal; 16]);
        assert!(
            state.valid.insert(token),
            "issued cursor token must be unique"
        );
        token
    }

    fn resource_cursor_is_valid(&self, token: CursorToken) -> bool {
        self.resource_cursors
            .lock()
            .expect("resource-cursor lock remains available")
            .valid
            .contains(&token)
    }

    fn invalidate_resource_cursor(&self, bytes: &[u8]) {
        let token = CursorToken::from_bytes(
            bytes
                .try_into()
                .expect("public cursor has the exact 16-byte representation"),
        );
        assert!(
            self.resource_cursors
                .lock()
                .expect("resource-cursor lock remains available")
                .valid
                .remove(&token),
            "only an issued cursor may be invalidated"
        );
    }
}

fn denied<T>() -> ServiceFuture<'static, T> {
    Box::pin(async { Err(ServiceFailure::from(PublicError::authorization_denied())) })
}

macro_rules! denied_operation {
    ($name:ident, $context:ty, $request:ty, $result:ty) => {
        fn $name(&self, _context: $context, _request: $request) -> ServiceFuture<'_, $result> {
            denied()
        }
    };
}

impl ContractApplication for ProjectionService {
    denied_operation!(
        validate_contract,
        RequestContext,
        riffdb_service::ValidateContractRequest,
        riffdb_service::ContractValidationResult
    );
    denied_operation!(
        explain_command,
        RequestContext,
        riffdb_service::ExplainCommandRequest,
        riffdb_service::ExplainCommandResult
    );
    denied_operation!(
        deploy_contract,
        RequestContext,
        riffdb_service::DeployContractRequest,
        riffdb_service::DeployContractResult
    );
    denied_operation!(
        get_active_contract,
        RequestContext,
        riffdb_service::GetActiveContractRequest,
        riffdb_service::GetActiveContractResult
    );
    fn get_contract_version(
        &self,
        context: RequestContext,
        _request: riffdb_service::GetContractVersionRequest,
    ) -> ServiceFuture<'_, GetContractVersionResult> {
        self.observe(&context, ServiceOperationV1::GetContractVersion);
        Box::pin(async { Ok(GetContractVersionResult::Found(contract_descriptor())) })
    }
}

impl riffdb_service::CommandApplication for ProjectionService {
    fn execute_command(
        &self,
        context: RequestContext,
        request: riffdb_service::ExecuteCommandRequest,
    ) -> ServiceFuture<'_, riffdb_service::ExecuteCommandResult> {
        self.observe(&context, ServiceOperationV1::ExecuteCommand);
        let name = request.command().as_str().to_owned();
        let authoritative_tuples = Arc::clone(&self.authoritative_tuples);
        let tuple_commit_notify = Arc::clone(&self.tuple_commit_notify);
        Box::pin(async move {
            match name.as_str() {
                "Overloaded" => Err(ServiceFailure::from(PublicError::overloaded())),
                "InputInvalid" => Err(ServiceFailure::from(PublicError::validation(
                    ValidationIssues::one(ValidationIssue::new(
                        ValidationCode::InvalidValue,
                        ValidationPath::root(),
                    )),
                ))),
                "WriteTuple" => {
                    let seq = {
                        let mut state = authoritative_tuples
                            .lock()
                            .expect("authoritative tuple state lock");
                        state.head += 1;
                        let seq = state.head;
                        state.snapshots.insert(seq, Some(1));
                        seq
                    };
                    tuple_commit_notify.notify_waiters();
                    let result = riffdb_service::ReadOnlyCommandResult::integration_fixture(
                        ContractLineage::new("transport-residual").expect("lineage"),
                        ContractVersion::new(1).expect("version"),
                        PlanHash::from_bytes([0xD1; 32]),
                        &format!("TupleWrittenAt{seq}"),
                    )
                    .expect("fixture write tuple result");
                    Ok(riffdb_service::ExecuteCommandResult::ReadOnlyExecuted(
                        result,
                    ))
                }
                "DeleteTuple" => {
                    let seq = {
                        let mut state = authoritative_tuples
                            .lock()
                            .expect("authoritative tuple state lock");
                        state.head += 1;
                        let seq = state.head;
                        state.snapshots.insert(seq, None);
                        seq
                    };
                    tuple_commit_notify.notify_waiters();
                    let result = riffdb_service::ReadOnlyCommandResult::integration_fixture(
                        ContractLineage::new("transport-residual").expect("lineage"),
                        ContractVersion::new(1).expect("version"),
                        PlanHash::from_bytes([0xD2; 32]),
                        &format!("TupleDeletedAt{seq}"),
                    )
                    .expect("fixture delete tuple result");
                    Ok(riffdb_service::ExecuteCommandResult::ReadOnlyExecuted(
                        result,
                    ))
                }
                // Distinct plan hashes so mirroring/order assertions discriminate.
                "OkCommandA" => {
                    let result = riffdb_service::ReadOnlyCommandResult::integration_fixture(
                        ContractLineage::new(LINEAGE).expect("lineage"),
                        ContractVersion::new(1).expect("version"),
                        PlanHash::from_bytes([0xA1; 32]),
                        "CompletedA",
                    )
                    .expect("fixture read-only result");
                    Ok(riffdb_service::ExecuteCommandResult::ReadOnlyExecuted(
                        result,
                    ))
                }
                "OkCommandB" => {
                    let result = riffdb_service::ReadOnlyCommandResult::integration_fixture(
                        ContractLineage::new(LINEAGE).expect("lineage"),
                        ContractVersion::new(1).expect("version"),
                        PlanHash::from_bytes([0xB2; 32]),
                        "CompletedB",
                    )
                    .expect("fixture read-only result");
                    Ok(riffdb_service::ExecuteCommandResult::ReadOnlyExecuted(
                        result,
                    ))
                }
                "OkCommandC" => {
                    let result = riffdb_service::ReadOnlyCommandResult::integration_fixture(
                        ContractLineage::new(LINEAGE).expect("lineage"),
                        ContractVersion::new(1).expect("version"),
                        PlanHash::from_bytes([0xC3; 32]),
                        "CompletedC",
                    )
                    .expect("fixture read-only result");
                    Ok(riffdb_service::ExecuteCommandResult::ReadOnlyExecuted(
                        result,
                    ))
                }
                _ => {
                    let result = riffdb_service::ReadOnlyCommandResult::integration_fixture(
                        ContractLineage::new(LINEAGE).expect("lineage"),
                        ContractVersion::new(1).expect("version"),
                        PlanHash::from_bytes([0x44; 32]),
                        "Completed",
                    )
                    .expect("fixture read-only result");
                    Ok(riffdb_service::ExecuteCommandResult::ReadOnlyExecuted(
                        result,
                    ))
                }
            }
        })
    }
    fn resolve_command_outcome(
        &self,
        context: RequestContext,
        request: riffdb_service::ResolveCommandOutcomeRequest,
    ) -> ServiceFuture<'_, ResolveCommandOutcomeResult> {
        self.observe(&context, ServiceOperationV1::ResolveCommandOutcome);
        if let ResolveCommandOutcomeSelectorRef::Locator(locator) = request.selector() {
            self.outcome_locators
                .lock()
                .expect("outcome observation lock remains available")
                .push(locator.canonical_uri().to_owned());
        }
        Box::pin(async { Ok(ResolveCommandOutcomeResult::NotFound) })
    }
    fn recover_command_outcome(
        &self,
        context: RequestContext,
        _request: riffdb_service::ExecuteCommandRequest,
    ) -> ServiceFuture<'_, ResolveCommandOutcomeResult> {
        self.observe(&context, ServiceOperationV1::ResolveCommandOutcome);
        Box::pin(async { Ok(ResolveCommandOutcomeResult::NotFound) })
    }
}

impl QueryApplication for ProjectionService {
    denied_operation!(
        get_entity,
        RequestContext,
        riffdb_service::GetEntityRequest,
        riffdb_service::GetEntityResult
    );
    denied_operation!(
        scan_index,
        RequestContext,
        riffdb_service::ScanIndexRequest,
        riffdb_service::ScanIndexResult
    );

    fn query_projection(
        &self,
        context: RequestContext,
        request: QueryProjectionRequest,
    ) -> ServiceFuture<'_, QueryProjectionResult> {
        self.observe(&context, ServiceOperationV1::QueryProjection);

        if matches!(request.projection_id().get(), 6 | 7) {
            let probe = self.take_pending_probe();
            if request.projection_id().get() == 6 {
                *self
                    .shortened_deadline_observed
                    .lock()
                    .expect("deadline observation lock remains available") = context
                    .control()
                    .deadline()
                    .saturating_duration_since(Instant::now())
                    <= Duration::from_secs(1);
                return Box::pin(async move {
                    let _ = probe.started.send(());
                    tokio::time::sleep_until(tokio::time::Instant::from_std(
                        context.control().deadline(),
                    ))
                    .await;
                    assert!(context.control().is_deadline_exceeded());
                    let _ = probe.cancelled.send(());
                    Err(ServiceFailure::DeadlineExceeded)
                });
            }
            drop(tokio::spawn(async move {
                let _ = probe.started.send(());
                context.control().cancelled().await;
                let _ = probe.cancelled.send(());
            }));
            return Box::pin(std::future::pending());
        }

        let result = match request.projection_id().get() {
            1 => Ok(match self.projection_payload.clone() {
                Some(value) => unary_transport::ready_projection_with_value(value),
                None => ready_projection(),
            }),
            2 => Ok(QueryProjectionResult::WaitTimedOut {
                required: CommitSequence::first(),
                current: FrontierPosition::BeforeFirst,
            }),
            3 => Ok(QueryProjectionResult::Degraded {
                current: FrontierPosition::AppliedThrough(CommitSequence::first()),
                reason: ProjectionUnavailableReason::Rebuilding,
            }),
            4 => Ok(QueryProjectionResult::Invalid {
                reason: ProjectionFailureCode::HardLimitExceeded,
                retained_sequence: None,
            }),
            _ => Err(ServiceFailure::from(PublicError::authorization_denied())),
        };
        Box::pin(async move { result })
    }

    fn get_projection_status(
        &self,
        context: RequestContext,
        _request: riffdb_service::GetProjectionStatusRequest,
    ) -> ServiceFuture<'_, GetProjectionStatusResult> {
        self.observe(&context, ServiceOperationV1::GetProjectionStatus);
        Box::pin(async {
            Ok(GetProjectionStatusResult::Found(
                ProjectionStatusSnapshot::uninitialized(
                    projection_identity(),
                    FrontierPosition::AppliedThrough(CommitSequence::first()),
                ),
            ))
        })
    }
}

impl CommitApplication for ProjectionService {
    denied_operation!(
        get_commit,
        RequestContext,
        riffdb_service::GetCommitRequest,
        riffdb_service::GetCommitResult
    );
    denied_operation!(
        scan_commits,
        RequestContext,
        riffdb_service::ScanCommitsRequest,
        riffdb_service::ScanCommitsResult
    );
    denied_operation!(
        subscribe_to_commits,
        RequestContext,
        riffdb_service::SubscribeToCommitsRequest,
        riffdb_service::SubscribeToCommitsResult
    );
    fn trace_provenance(
        &self,
        context: RequestContext,
        _request: riffdb_service::TraceProvenanceRequest,
    ) -> ServiceFuture<'_, TraceProvenanceResult> {
        self.observe(&context, ServiceOperationV1::TraceProvenance);
        Box::pin(async { Ok(TraceProvenanceResult::NotFound) })
    }
}

impl riffdb_service::EventServiceApplication for ProjectionService {
    fn describe_event(
        &self,
        context: RequestContext,
        _request: riffdb_service::DescribeEventRequest,
    ) -> ServiceFuture<'_, riffdb_service::DescribeEventResult> {
        self.observe(&context, ServiceOperationV1::DescribeEvent);
        Box::pin(async { Ok(riffdb_service::DescribeEventResult::NotFound) })
    }
    denied_operation!(
        replay_events,
        RequestContext,
        riffdb_service::ReplayEventsRequest,
        riffdb_service::ReplayEventsResult
    );
    denied_operation!(
        tail_events,
        RequestContext,
        riffdb_service::TailEventsRequest,
        riffdb_service::TailEventsResult
    );
}

impl riffdb_service::EventConsumerServiceApplication for ProjectionService {
    fn consume_event_stream(
        &self,
        context: RequestContext,
        _request: riffdb_service::ConsumeEventStreamRequest,
    ) -> ServiceFuture<'_, riffdb_service::ConsumeEventStreamResult> {
        self.observe(&context, ServiceOperationV1::ConsumeEventStream);
        if let Some(handler) = &self.event_stream_handler {
            handler()
        } else {
            denied()
        }
    }
    denied_operation!(
        acknowledge_event_stream,
        RequestContext,
        riffdb_service::AcknowledgeEventStreamRequest,
        riffdb_service::AcknowledgeEventStreamResult
    );
    denied_operation!(
        negative_acknowledge_event_stream,
        RequestContext,
        riffdb_service::NegativeAcknowledgeEventStreamRequest,
        riffdb_service::EventConsumerMutationResult
    );
    denied_operation!(
        seek_event_stream_consumer,
        RequestContext,
        riffdb_service::SeekEventStreamConsumerRequest,
        riffdb_service::EventConsumerMutationResult
    );
    denied_operation!(
        retire_event_stream_consumer,
        RequestContext,
        riffdb_service::EventConsumerSelection,
        riffdb_service::EventConsumerMutationResult
    );
    denied_operation!(
        get_event_stream_consumer_status,
        RequestContext,
        riffdb_service::EventConsumerSelection,
        Option<riffdb_service::EventConsumerPublicStatus>
    );
}

impl riffdb_service::ContextualSubscriptionApplication for ProjectionService {
    denied_operation!(
        consume_contextual_subscription,
        RequestContext,
        riffdb_service::ConsumeContextualSubscriptionRequest,
        riffdb_service::ConsumeContextualSubscriptionResult
    );
    denied_operation!(
        acknowledge_contextual_subscription,
        RequestContext,
        riffdb_service::EventConsumerLeaseSelection,
        riffdb_service::EventConsumerMutationResult
    );

    fn negative_acknowledge_contextual_subscription(
        &self,
        _context: RequestContext,
        _lease: riffdb_service::EventConsumerLeaseSelection,
        _retry_delay: Duration,
    ) -> ServiceFuture<'_, riffdb_service::EventConsumerMutationResult> {
        denied()
    }

    denied_operation!(
        get_contextual_subscription_status,
        RequestContext,
        riffdb_service::EventConsumerSelection,
        Option<riffdb_service::EventConsumerPublicStatus>
    );
    denied_operation!(
        execute_contextual_reaction,
        RequestContext,
        riffdb_service::ExecuteContextualReactionRequest,
        riffdb_service::ExecuteCommandResult
    );
}

impl AdministrationApplication for ProjectionService {
    denied_operation!(health, HealthContext, HealthRequest, HealthResult);
    denied_operation!(
        statistics,
        RequestContext,
        riffdb_service::StatisticsRequest,
        riffdb_service::StatisticsResult
    );

    fn create_capability(
        &self,
        _invocation: CreateCapabilityInvocation,
    ) -> ServiceFuture<'_, CreateCapabilityResult> {
        denied()
    }

    denied_operation!(
        revoke_capability,
        RequestContext,
        riffdb_service::RevokeCapabilityRequest,
        riffdb_service::RevokeCapabilityResult
    );
    fn list_pending_outbox_deliveries(
        &self,
        context: RequestContext,
        request: riffdb_service::ListPendingOutboxDeliveriesRequest,
    ) -> ServiceFuture<'_, ListPendingOutboxDeliveriesResult> {
        self.observe(&context, ServiceOperationV1::ListPendingOutboxDeliveries);
        let page = Page::new(request.page().limit(), Vec::new(), None, ())
            .expect("valid empty outbox page");
        Box::pin(async move { Ok(ListPendingOutboxDeliveriesResult::new(page)) })
    }
}

impl OfflineMaintenanceApplication for ProjectionService {
    fn create_offline_backup(
        &self,
        context: RequestContext,
        request: riffdb_service::CreateOfflineBackupRequest,
    ) -> ServiceFuture<'_, OfflineMaintenanceStartResult> {
        self.maintenance_invocations
            .lock()
            .expect("maintenance observation lock remains available")
            .push(ObservedMaintenanceInvocation::Create {
                request_id: context.request_id(),
                operation_id: request.operation_id(),
                backup_name: request.backup_name().as_str().to_owned(),
            });
        let observation = OfflineMaintenanceOperationObservation::new(
            request.operation_id(),
            OfflineMaintenanceOperationKind::CreateBackup,
            request.backup_name().clone(),
            request.input_hash(),
            OfflineMaintenanceObservationPhase::Accepted,
            None,
        )
        .expect("matching backup-create observation");
        let result = OfflineMaintenanceStartResult::new(
            OfflineMaintenanceStartDisposition::Accepted,
            observation,
        )
        .expect("matching accepted start result");
        Box::pin(async move { Ok(result) })
    }

    fn restore_offline_backup(
        &self,
        invocation: RestoreOfflineBackupInvocation,
    ) -> ServiceFuture<'_, OfflineMaintenanceStartResult> {
        self.maintenance_invocations
            .lock()
            .expect("maintenance observation lock remains available")
            .push(ObservedMaintenanceInvocation::Restore {
                redacted_invocation: format!("{invocation:?}"),
            });
        Box::pin(async { Ok(maintenance_restore_start_result()) })
    }

    fn restore_archived_backup(
        &self,
        invocation: riffdb_service::RestoreArchivedBackupInvocation,
    ) -> ServiceFuture<'_, OfflineMaintenanceStartResult> {
        self.maintenance_invocations
            .lock()
            .unwrap()
            .push(ObservedMaintenanceInvocation::Restore {
                redacted_invocation: format!("{invocation:?}"),
            });
        let observation = OfflineMaintenanceOperationObservation::new(
            invocation.operation_id(),
            OfflineMaintenanceOperationKind::RestoreBackup,
            BackupNameV1::new("restore").unwrap(),
            invocation.input_hash(),
            OfflineMaintenanceObservationPhase::Accepted,
            None,
        )
        .unwrap()
        .with_archive_restore(
            riffdb_service::ArchiveRestoreObservation::new(
                riffdb_types::ArchiveNameV1::new("daily").unwrap(),
                riffdb_types::ArchiveRestoreStopV1::AtApplicationSequence(
                    CommitSequence::new(7).unwrap(),
                ),
                None,
                None,
            )
            .unwrap(),
        )
        .unwrap();
        Box::pin(async move {
            Ok(OfflineMaintenanceStartResult::new(
                OfflineMaintenanceStartDisposition::Accepted,
                observation,
            )
            .unwrap())
        })
    }

    fn retire_offline_backup(
        &self,
        context: RequestContext,
        request: riffdb_service::RetireOfflineBackupRequest,
    ) -> ServiceFuture<'_, OfflineMaintenanceStartResult> {
        self.maintenance_invocations
            .lock()
            .expect("maintenance observation lock remains available")
            .push(ObservedMaintenanceInvocation::Retire {
                request_id: context.request_id(),
                operation_id: request.operation_id(),
                backup_name: request.backup_name().as_str().to_owned(),
            });
        let observation = OfflineMaintenanceOperationObservation::new(
            request.operation_id(),
            OfflineMaintenanceOperationKind::RetireBackup,
            request.backup_name().clone(),
            request.input_hash(),
            OfflineMaintenanceObservationPhase::Accepted,
            None,
        )
        .expect("matching backup-retire observation");
        let result = OfflineMaintenanceStartResult::new(
            OfflineMaintenanceStartDisposition::Accepted,
            observation,
        )
        .expect("matching accepted start result");
        Box::pin(async move { Ok(result) })
    }

    fn start_offline_storage_scrub(
        &self,
        context: RequestContext,
        request: riffdb_service::StartOfflineStorageScrubRequest,
    ) -> ServiceFuture<'_, OfflineMaintenanceStartResult> {
        self.maintenance_invocations
            .lock()
            .expect("maintenance observation lock remains available")
            .push(ObservedMaintenanceInvocation::Scrub {
                request_id: context.request_id(),
                operation_id: request.operation_id(),
            });
        let observation = OfflineMaintenanceOperationObservation::storage_scrub(
            request.operation_id(),
            OfflineMaintenanceObservationPhase::Accepted,
            None,
        )
        .expect("matching storage-scrub observation");
        let result = OfflineMaintenanceStartResult::new(
            OfflineMaintenanceStartDisposition::Accepted,
            observation,
        )
        .expect("matching accepted start result");
        Box::pin(async move { Ok(result) })
    }

    fn get_offline_maintenance_operation(
        &self,
        context: RequestContext,
        request: riffdb_service::GetOfflineMaintenanceOperationRequest,
    ) -> ServiceFuture<'_, GetOfflineMaintenanceOperationResult> {
        self.maintenance_invocations
            .lock()
            .expect("maintenance observation lock remains available")
            .push(ObservedMaintenanceInvocation::Get {
                request_id: context.request_id(),
                operation_id: request.operation_id(),
            });
        let result = GetOfflineMaintenanceOperationResult::Found(maintenance_create_observation(
            request.operation_id(),
        ));
        Box::pin(async move { Ok(result) })
    }
}

impl DiscoveryApplication for ProjectionService {
    fn discover_command_tools(
        &self,
        context: RequestContext,
        request: DiscoverCommandToolsRequest,
    ) -> ServiceFuture<'_, DiscoverCommandToolsResult> {
        self.observe(&context, ServiceOperationV1::DiscoverCommandTools);
        self.command_discovery_prior
            .lock()
            .expect("discovery observation lock remains available")
            .push(request.prior_fence().is_some());

        let operation_schemas = OperationSchemaCatalog::accepted().expect("accepted test schemas");
        let fence = DiscoveryCatalogFence::no_active_contract(operation_schemas.identity());
        let result = match (request.representation(), request.prior_fence()) {
            (DiscoveryRepresentation::Full, None) => {
                let page = Page::new(
                    request.page().limit(),
                    vec![CommandToolDiscoveryItem::Fixed(FixedToolKind::GetHealth)],
                    None,
                    fence,
                )
                .expect("valid full command discovery page");
                DiscoverCommandToolsResult::page(&request, page, operation_schemas)
                    .expect("matching full command discovery result")
            }
            (DiscoveryRepresentation::CompactObservation, Some(prior)) => {
                DiscoverCommandToolsResult::catalog_unchanged(&request, prior.clone())
                    .expect("matching conditional discovery result")
            }
            (DiscoveryRepresentation::CompactObservation, None) => {
                let page = Page::<CompactCommandToolDiscoveryItem, _>::new(
                    request.page().limit(),
                    Vec::new(),
                    None,
                    fence,
                )
                .expect("valid compact command discovery page");
                DiscoverCommandToolsResult::compact_page(&request, page)
                    .expect("matching compact command discovery result")
            }
            (DiscoveryRepresentation::Full, Some(_)) => {
                unreachable!("service request DTO rejects a prior fence for full discovery")
            }
        };
        Box::pin(async move { Ok(result) })
    }

    fn discover_resources(
        &self,
        context: RequestContext,
        request: DiscoverResourcesRequest,
    ) -> ServiceFuture<'_, DiscoverResourcesResult> {
        self.observe(&context, ServiceOperationV1::DiscoverResources);
        if !self.current_authority_allows(&context) {
            return Box::pin(async {
                Err(ServiceFailure::from(PublicError::authorization_denied()))
            });
        }
        let continuation = request.page().cursor();
        if continuation.is_some_and(|cursor| !self.resource_cursor_is_valid(cursor)) {
            let failure = PublicError::validation(ValidationIssues::one(ValidationIssue::new(
                ValidationCode::InvalidValue,
                ValidationPath::root(),
            )));
            return Box::pin(async move { Err(ServiceFailure::from(failure)) });
        }
        let next_cursor = (self.current_authority.is_some()
            && request.representation() == DiscoveryRepresentation::Full
            && continuation.is_none())
        .then(|| self.issue_resource_cursor());
        let fence = discovery_fence();
        let result = match (request.representation(), request.prior_fence()) {
            (DiscoveryRepresentation::Full, None) => {
                let page = Page::new(
                    request.page().limit(),
                    vec![ResourceDescriptor::server_health()],
                    next_cursor,
                    fence,
                )
                .expect("valid full resource discovery page");
                DiscoverResourcesResult::page(&request, page)
                    .expect("matching full resource discovery result")
            }
            (DiscoveryRepresentation::CompactObservation, Some(prior)) => {
                DiscoverResourcesResult::catalog_unchanged(&request, prior.clone())
                    .expect("matching conditional resource discovery result")
            }
            (DiscoveryRepresentation::CompactObservation, None) => {
                let page = Page::<CompactResourceDescriptor, _>::new(
                    request.page().limit(),
                    Vec::new(),
                    None,
                    fence,
                )
                .expect("valid compact resource discovery page");
                DiscoverResourcesResult::compact_page(&request, page)
                    .expect("matching compact resource discovery result")
            }
            (DiscoveryRepresentation::Full, Some(_)) => {
                unreachable!("service request DTO rejects a prior fence for full discovery")
            }
        };
        Box::pin(async move { Ok(result) })
    }

    fn get_reactive_wakeup(
        &self,
        context: RequestContext,
    ) -> ServiceFuture<'_, GetReactiveWakeupResult> {
        self.observe(&context, ServiceOperationV1::GetReactiveWakeup);
        Box::pin(async {
            Ok(GetReactiveWakeupResult::new(
                ReactiveWakeupGeneration::from_bytes([0x55; 32]),
            ))
        })
    }
}

impl ProjectionService {
    /// Denies exactly like every other unimplemented operation unless this
    /// harness was explicitly configured for residual-stage instrumentation.
    ///
    /// The default is denial so no other test's expectations change; only the
    /// residual-stage test opts into the synthetic success needed to reach the
    /// response-encoding stage.
    fn residual_symbolic_query(
        &self,
        application_head: Option<u64>,
    ) -> ServiceFuture<'_, riffdb_service::ExecuteSymbolicQueryResult> {
        let Some(telemetry) = self.read_stage_telemetry.clone() else {
            return denied();
        };
        // Production records SpawnDispatch as the first statement of the
        // spawned task; this harness has no spawner, so it records the same
        // stage at service-body entry.
        let submitted = Instant::now();
        let authoritative_tuples = Arc::clone(&self.authoritative_tuples);
        let tuple_commit_notify = Arc::clone(&self.tuple_commit_notify);
        Box::pin(async move {
            telemetry.record(
                riffdb_service::ServiceTelemetryEvent::ReadPipelineStageCompleted {
                    stage: riffdb_service::ReadPipelineStage::SpawnDispatch,
                    elapsed: submitted.elapsed(),
                },
            );
            let mut result =
                riffdb_service::ExecuteSymbolicQueryResult::transport_residual_fixture();
            if let Some(head) = application_head {
                let snapshot_value = tokio::time::timeout(Duration::from_secs(5), async {
                    loop {
                        let notified = tuple_commit_notify.notified();
                        {
                            let state = authoritative_tuples
                                .lock()
                                .expect("authoritative tuple state lock");
                            if state.head >= head {
                                return state.snapshots.get(&head).copied().flatten();
                            }
                        }
                        notified.await;
                    }
                })
                .await
                .map_err(|_| ServiceFailure::DeadlineExceeded)?;
                let (identity, outcome, _, _, _, _, enum_variant_names, _) =
                    result.into_response_parts();
                let identity = identity.with_module_hash_for_test(
                    riffdb_types::QueryModuleHash::from_bytes([0x33; 32]),
                );
                let (outcome, fields) = match snapshot_value {
                    None => ("NotFound".to_owned(), std::collections::BTreeMap::new()),
                    Some(object_id) => {
                        let record = riffdb_service::SymbolicResultRecord::from_shared_for_test(
                            Arc::from("TupleState"),
                            std::collections::BTreeMap::from([(
                                Arc::from("object_id"),
                                riffdb_types::CanonicalValue::I64(object_id),
                            )]),
                        );
                        (
                            outcome,
                            std::collections::BTreeMap::from([(
                                "tuple".to_owned(),
                                riffdb_service::SymbolicResultField::One(record),
                            )]),
                        )
                    }
                };
                result = riffdb_service::ExecuteSymbolicQueryResult::from_parts_for_test(
                    identity,
                    outcome,
                    head,
                    fields,
                    enum_variant_names,
                );
            }
            Ok(result)
        })
    }
}

impl SymbolicQueryApplication for ProjectionService {
    denied_operation!(
        describe_symbolic_contract,
        RequestContext,
        riffdb_service::SymbolicContractSelector,
        riffdb_service::DescribeSymbolicContractResult
    );
    fn get_application_catalog(
        &self,
        _context: RequestContext,
        request: riffdb_service::ApplicationCatalogRequest,
    ) -> ServiceFuture<'_, riffdb_service::ApplicationCatalogResult> {
        if request
            .contract()
            .exact_identity()
            .is_some_and(|(lineage, _, _)| lineage.as_str() == "SessionCapacity")
        {
            return Box::pin(async move {
                riffdb_service::ApplicationCatalogResult::empty_for_test(request.contract())
                    .ok_or_else(|| PublicError::authorization_denied().into())
            });
        }
        denied()
    }
    denied_operation!(
        check_symbolic_query,
        RequestContext,
        riffdb_service::CompileSymbolicQueryRequest,
        riffdb_service::CheckSymbolicQueryResult
    );
    denied_operation!(
        explain_symbolic_query,
        RequestContext,
        riffdb_service::CompileSymbolicQueryRequest,
        riffdb_service::ExplainSymbolicQueryResult
    );
    fn execute_symbolic_query(
        &self,
        _context: RequestContext,
        request: riffdb_service::ExecuteSymbolicQueryRequest,
    ) -> ServiceFuture<'_, riffdb_service::ExecuteSymbolicQueryResult> {
        self.residual_symbolic_query(request.minimum_application_head())
    }
    denied_operation!(
        deploy_query_module,
        RequestContext,
        riffdb_service::DeployQueryModuleRequest,
        riffdb_service::DeployQueryModuleResult
    );
    denied_operation!(
        deploy_reactive_module,
        RequestContext,
        riffdb_service::DeployReactiveModuleRequest,
        riffdb_service::DeployReactiveModuleResult
    );
    denied_operation!(
        get_query_module,
        RequestContext,
        riffdb_service::GetQueryModuleRequest,
        Option<riffdb_service::QueryModuleInspection>
    );
    denied_operation!(
        explain_named_symbolic_query,
        RequestContext,
        riffdb_service::NamedSymbolicQueryRequest,
        riffdb_service::ExplainSymbolicQueryResult
    );
    fn execute_named_symbolic_query(
        &self,
        _context: RequestContext,
        request: riffdb_service::NamedSymbolicQueryRequest,
    ) -> ServiceFuture<'_, riffdb_service::ExecuteSymbolicQueryResult> {
        self.residual_symbolic_query(request.minimum_application_head())
    }
}

impl riffdb_service::LiveNamedQueryApplication for ProjectionService {
    fn watch_live_named_query(
        &self,
        context: RequestContext,
        _request: riffdb_service::WatchLiveNamedQueryRequest,
    ) -> ServiceFuture<'_, riffdb_service::WatchLiveNamedQueryResult> {
        self.remaining_deadlines
            .lock()
            .expect("deadline observation lock remains available")
            .push(
                context
                    .control()
                    .deadline()
                    .saturating_duration_since(Instant::now()),
            );
        Box::pin(async {
            Ok(riffdb_service::WatchLiveNamedQueryResult::transport_terminal_fixture())
        })
    }
}

impl riffdb_service::ProjectedQueryApplication for ProjectionService {
    denied_operation!(
        execute_projected_query,
        RequestContext,
        riffdb_service::ExecuteProjectedQueryRequest,
        riffdb_service::ExecuteProjectedQueryResult
    );
}

#[derive(Clone)]
struct AcceptingAuthenticator {
    principal: AuthenticatedPrincipal,
}

impl CredentialAuthenticator for AcceptingAuthenticator {
    fn authenticate(
        &self,
        _credential: OpaqueCredential<'_>,
        _context: &AuthenticationContext,
    ) -> Result<AuthenticatedPrincipal, AuthenticationFailure> {
        Ok(self.principal.clone())
    }
}

struct CountingAcceptingAuthenticator {
    principal: AuthenticatedPrincipal,
    calls: AtomicUsize,
}

impl CountingAcceptingAuthenticator {
    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

impl CredentialAuthenticator for CountingAcceptingAuthenticator {
    fn authenticate(
        &self,
        _credential: OpaqueCredential<'_>,
        _context: &AuthenticationContext,
    ) -> Result<AuthenticatedPrincipal, AuthenticationFailure> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(self.principal.clone())
    }
}

struct RecordingRecoveryService {
    invocations: Mutex<Vec<String>>,
}

impl RecordingRecoveryService {
    fn new() -> Self {
        Self {
            invocations: Mutex::new(Vec::new()),
        }
    }

    fn invocations(&self) -> Vec<String> {
        self.invocations
            .lock()
            .expect("recovery invocation lock remains available")
            .clone()
    }
}

impl RecoveryOfflineMaintenanceApplication for RecordingRecoveryService {
    fn restore_offline_backup(
        &self,
        invocation: RecoveryRestoreOfflineBackupInvocation,
    ) -> ServiceFuture<'_, OfflineMaintenanceStartResult> {
        self.invocations
            .lock()
            .expect("recovery invocation lock remains available")
            .push(format!("{invocation:?}"));
        Box::pin(async { Ok(maintenance_restore_start_result()) })
    }
}

struct ArchiveRetryRoute {
    operation_id: OfflineMaintenanceOperationId,
    input_hash: OfflineMaintenanceInputHash,
    service: Arc<dyn RestoreRetryOfflineMaintenanceApplication>,
    security: CheckedGrpcRestoreRetrySecurityContext,
}

struct MaintenanceRoute {
    retry: Option<ArchiveRetryRoute>,
    ready: Option<Arc<dyn ApplicationService>>,
    recovery: Option<Arc<dyn RecoveryOfflineMaintenanceApplication>>,
    security: Option<CheckedGrpcSecurityContext>,
    ready_admissions: Mutex<Vec<GrpcOfflineMaintenanceOperation>>,
    recovery_admissions: Mutex<Vec<(OfflineMaintenanceOperationId, OfflineMaintenanceInputHash)>>,
    security_fetches: AtomicUsize,
}

impl MaintenanceRoute {
    fn ready_admissions(&self) -> Vec<GrpcOfflineMaintenanceOperation> {
        self.ready_admissions
            .lock()
            .expect("maintenance admission lock remains available")
            .clone()
    }

    fn recovery_admissions(
        &self,
    ) -> Vec<(OfflineMaintenanceOperationId, OfflineMaintenanceInputHash)> {
        self.recovery_admissions
            .lock()
            .expect("recovery admission lock remains available")
            .clone()
    }

    fn security_fetches(&self) -> usize {
        self.security_fetches.load(Ordering::SeqCst)
    }
}

impl GrpcLifecycleRoute for MaintenanceRoute {
    /// The mocked retry, recovery and maintenance states cannot
    /// authenticate an ordinary caller before admission.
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
        operation: GrpcOfflineMaintenanceOperation,
    ) -> Option<Arc<dyn ApplicationService>> {
        self.ready_admissions
            .lock()
            .expect("maintenance admission lock remains available")
            .push(operation);
        self.ready.clone()
    }

    fn offline_maintenance_refusal(&self) -> Option<PublicError> {
        None
    }

    fn admit_restore_retry(
        &self,
        operation_id: OfflineMaintenanceOperationId,
        input_hash: OfflineMaintenanceInputHash,
    ) -> Option<Arc<dyn RestoreRetryOfflineMaintenanceApplication>> {
        self.retry
            .as_ref()
            .filter(|retry| retry.operation_id == operation_id && retry.input_hash == input_hash)
            .map(|retry| retry.service.clone())
    }

    fn admit_recovery_restore(
        &self,
        operation_id: OfflineMaintenanceOperationId,
        input_hash: OfflineMaintenanceInputHash,
    ) -> Option<Arc<dyn RecoveryOfflineMaintenanceApplication>> {
        self.recovery_admissions
            .lock()
            .expect("recovery admission lock remains available")
            .push((operation_id, input_hash));
        self.recovery.clone()
    }

    fn security_context(&self) -> Option<CheckedGrpcSecurityContext> {
        self.security_fetches.fetch_add(1, Ordering::SeqCst);
        self.security.clone()
    }

    fn restore_retry_security_context(&self) -> Option<CheckedGrpcRestoreRetrySecurityContext> {
        self.retry.as_ref().map(|retry| retry.security.clone())
    }

    fn server_generation(&self) -> Option<[u8; 16]> {
        None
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
}

struct ActiveRoute {
    service: Arc<dyn ApplicationService>,
    security: CheckedGrpcSecurityContext,
    read_stage_telemetry: Option<Arc<dyn riffdb_service::ServiceTelemetry>>,
    swap_on_admission: Option<SwapOnAdmission>,
}

#[derive(Default)]
struct SwapOnAdmission {
    withdrawn: AtomicBool,
    installed: AtomicBool,
}

impl SwapOnAdmission {
    fn waiting(&self) -> bool {
        self.withdrawn.load(Ordering::Acquire) && !self.installed.load(Ordering::Acquire)
    }
}

struct DeniedContractMigrationService;

impl riffdb_service::ContractMigrationApplication for DeniedContractMigrationService {
    denied_operation!(
        check_contract_migration,
        RequestContext,
        riffdb_service::CheckContractMigrationRequest,
        riffdb_service::ContractMigrationStartResult
    );
    denied_operation!(
        apply_contract_migration,
        RequestContext,
        riffdb_service::ApplyContractMigrationRequest,
        riffdb_service::ContractMigrationStartResult
    );
    denied_operation!(
        get_contract_migration_operation,
        RequestContext,
        riffdb_service::GetContractMigrationOperationRequest,
        riffdb_service::GetContractMigrationOperationResult
    );
    denied_operation!(
        pause_contract_migration,
        RequestContext,
        riffdb_service::PauseContractMigrationRequest,
        riffdb_service::ControlContractMigrationResult
    );
    denied_operation!(
        resume_contract_migration,
        RequestContext,
        riffdb_service::ResumeContractMigrationRequest,
        riffdb_service::ControlContractMigrationResult
    );
    denied_operation!(
        abort_contract_migration,
        RequestContext,
        riffdb_service::AbortContractMigrationRequest,
        riffdb_service::ControlContractMigrationResult
    );
}

impl GrpcLifecycleRoute for ActiveRoute {
    fn serving_security_context(&self) -> Option<CheckedGrpcSecurityContext> {
        (!self
            .swap_on_admission
            .as_ref()
            .is_some_and(SwapOnAdmission::waiting))
        .then(|| self.security.clone())
    }

    fn awaiting_successor_routes(&self) -> bool {
        self.swap_on_admission.as_ref().is_some_and(|swap| {
            // Withdraw the routes after this request's first ready sample,
            // before the transport next tries to obtain its security context.
            swap.withdrawn.swap(true, Ordering::AcqRel) && swap.waiting()
        })
    }

    fn wait_for_successor_routes(
        &self,
        _until: Instant,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send + '_>> {
        Box::pin(async {
            if let Some(swap) = &self.swap_on_admission {
                swap.installed.store(true, Ordering::Release);
            }
            true
        })
    }

    fn admit_authenticated(
        &self,
        operation: ServiceOperationV1,
    ) -> Option<Arc<dyn ApplicationService>> {
        matches!(
            operation,
            ServiceOperationV1::QueryProjection
                | ServiceOperationV1::DescribeContract
                | ServiceOperationV1::GetContractVersion
                | ServiceOperationV1::ExecuteCommand
                | ServiceOperationV1::ResolveCommandOutcome
                | ServiceOperationV1::GetProjectionStatus
                | ServiceOperationV1::TraceProvenance
                | ServiceOperationV1::ListPendingOutboxDeliveries
                | ServiceOperationV1::DiscoverCommandTools
                | ServiceOperationV1::DiscoverResources
                | ServiceOperationV1::GetReactiveWakeup
                | ServiceOperationV1::DescribeEvent
                | ServiceOperationV1::ExecuteQuery
                | ServiceOperationV1::WatchNamedQuery
                | ServiceOperationV1::StartApplicationInstallation
                | ServiceOperationV1::GetApplicationInstallation
        )
        .then(|| Arc::clone(&self.service))
    }

    fn admit_offline_maintenance(
        &self,
        _operation: riffdb_api_grpc::GrpcOfflineMaintenanceOperation,
    ) -> Option<Arc<dyn ApplicationService>> {
        None
    }

    fn offline_maintenance_refusal(&self) -> Option<PublicError> {
        None
    }

    fn admit_contract_migration(
        &self,
        _operation: riffdb_api_grpc::GrpcContractMigrationOperation,
    ) -> Option<Arc<dyn riffdb_service::ContractMigrationApplication>> {
        (!self
            .swap_on_admission
            .as_ref()
            .is_some_and(SwapOnAdmission::waiting))
        .then(|| {
            Arc::new(DeniedContractMigrationService)
                as Arc<dyn riffdb_service::ContractMigrationApplication>
        })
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
    ) -> Option<Arc<dyn riffdb_service::RecoveryOfflineMaintenanceApplication>> {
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

    fn read_stage_telemetry(&self) -> Option<Arc<dyn riffdb_service::ServiceTelemetry>> {
        self.read_stage_telemetry.clone()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ready_offline_maintenance_uses_one_shared_service_and_exact_current_authentication() {
    let database_id =
        DatabaseId::from_unix_milliseconds_and_random(21, [0x21; 10]).expect("valid database ID");
    let environment = Environment::new("grpc-maintenance").expect("valid environment");
    let audience = Audience::new("grpc-loopback").expect("valid audience");
    let principal = authenticated_principal(database_id, environment.clone(), audience.clone());
    let authenticator = Arc::new(CountingAcceptingAuthenticator {
        principal,
        calls: AtomicUsize::new(0),
    });
    let security = CheckedGrpcSecurityContext::new(
        authenticator.clone(),
        AuthenticationContext::new(database_id, environment, audience),
        Arc::new(
            CapabilityDigestKeyProvider::parse_document(CAPABILITY_KEYS)
                .expect("valid capability key fixture"),
        ),
    );
    let service = Arc::new(ProjectionService::new());
    let shared_service: Arc<dyn ApplicationService> = service.clone();
    let route = Arc::new(MaintenanceRoute {
        retry: None,
        ready: Some(shared_service),
        recovery: None,
        security: Some(security),
        ready_admissions: Mutex::new(Vec::new()),
        recovery_admissions: Mutex::new(Vec::new()),
        security_fetches: AtomicUsize::new(0),
    });
    let application = GrpcApplication::new(
        route.clone(),
        GrpcRequestLimits::new(Duration::from_secs(30)).expect("bounded request duration"),
    );

    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().expect("loopback address"))
        .expect("bind loopback listener");
    let address = incoming.local_addr().expect("bound loopback address");
    let (shutdown_sender, shutdown_receiver) = oneshot::channel();
    let server = tokio::spawn(
        Server::builder()
            .add_service(application.admin_server())
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = shutdown_receiver.await;
            }),
    );
    let endpoint =
        Endpoint::from_shared(format!("http://{address}")).expect("valid loopback endpoint");
    let channel = endpoint.connect().await.expect("connect loopback client");
    let mut client = AdminServiceClient::new(channel);

    let create_operation_id = maintenance_operation_id(1);
    let mut create = Request::new(v1::CreateOfflineBackupRequest {
        request_id: request_id(21).into_bytes().to_vec(),
        operation_id: create_operation_id.into_bytes().to_vec(),
        backup_name: "nightly".to_owned(),
    });
    authorize(&mut create);
    let create = client
        .create_offline_backup(create)
        .await
        .expect("ready create reaches shared service")
        .into_inner();
    assert_eq!(
        create.disposition,
        v1::OfflineMaintenanceStartDisposition::Accepted as i32
    );
    assert_eq!(
        create.operation.expect("create observation").operation_id,
        create_operation_id.as_bytes()
    );
    assert_eq!(authenticator.calls(), 1);

    let restore_operation_id = maintenance_operation_id(2);
    let mut restore = Request::new(v1::RestoreOfflineBackupRequest {
        request_id: request_id(22).into_bytes().to_vec(),
        operation_id: restore_operation_id.into_bytes().to_vec(),
        backup_name: "restore".to_owned(),
        replacement_confirmation:
            v1::OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget as i32,
    });
    authorize(&mut restore);
    let restore = client
        .restore_offline_backup(restore)
        .await
        .expect("ready restore reaches shared service")
        .into_inner();
    assert_eq!(
        restore.disposition,
        v1::OfflineMaintenanceStartDisposition::Accepted as i32
    );
    assert_eq!(
        restore.operation.expect("restore observation").operation_id,
        restore_operation_id.as_bytes()
    );
    assert_eq!(
        authenticator.calls(),
        2,
        "ready restore authenticates the current database exactly once"
    );

    let retire_operation_id = maintenance_operation_id(3);
    let mut retire = Request::new(v1::RetireOfflineBackupRequest {
        request_id: request_id(23).into_bytes().to_vec(),
        operation_id: retire_operation_id.into_bytes().to_vec(),
        backup_name: "nightly".to_owned(),
    });
    authorize(&mut retire);
    let retire = client
        .retire_offline_backup(retire)
        .await
        .expect("ready retirement reaches shared service")
        .into_inner();
    assert_eq!(
        retire.disposition,
        v1::OfflineMaintenanceStartDisposition::Accepted as i32
    );
    assert_eq!(
        retire.operation.expect("retire observation").operation_id,
        retire_operation_id.as_bytes()
    );
    assert_eq!(authenticator.calls(), 3);

    let mut poll = Request::new(v1::GetOfflineMaintenanceOperationRequest {
        request_id: request_id(24).into_bytes().to_vec(),
        operation_id: create_operation_id.into_bytes().to_vec(),
    });
    authorize(&mut poll);
    let poll = client
        .get_offline_maintenance_operation(poll)
        .await
        .expect("ready poll reaches shared service")
        .into_inner();
    assert!(matches!(
        poll.result,
        Some(v1::get_offline_maintenance_operation_response::Result::Found(_))
    ));
    assert_eq!(authenticator.calls(), 4);

    assert_eq!(
        route.ready_admissions(),
        vec![
            GrpcOfflineMaintenanceOperation::CreateBackup,
            GrpcOfflineMaintenanceOperation::RestoreBackup {
                operation_id: restore_operation_id,
                input_hash: restore_input_hash("restore"),
            },
            GrpcOfflineMaintenanceOperation::RetireBackup,
            GrpcOfflineMaintenanceOperation::GetOperation,
        ]
    );
    assert!(route.recovery_admissions().is_empty());
    assert_eq!(route.security_fetches(), 4);
    assert_eq!(
        service.maintenance_invocations(),
        vec![
            ObservedMaintenanceInvocation::Create {
                request_id: request_id(21),
                operation_id: create_operation_id,
                backup_name: "nightly".to_owned(),
            },
            ObservedMaintenanceInvocation::Restore {
                redacted_invocation: "RestoreOfflineBackupInvocation([REDACTED])".to_owned(),
            },
            ObservedMaintenanceInvocation::Retire {
                request_id: request_id(23),
                operation_id: retire_operation_id,
                backup_name: "nightly".to_owned(),
            },
            ObservedMaintenanceInvocation::Get {
                request_id: request_id(24),
                operation_id: create_operation_id,
            },
        ]
    );

    let archive_request = v1::RestoreArchivedBackupRequest {
        request_id: request_id(25).into_bytes().to_vec(),
        operation_id: maintenance_operation_id(4).into_bytes().to_vec(),
        backup_name: "restore".to_owned(),
        archive_name: "daily".to_owned(),
        stop_at_sequence: Some(7),
        replacement_confirmation:
            v1::OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget as i32,
    };
    let mut archive = Request::new(archive_request.clone());
    authorize(&mut archive);
    let archive = client
        .restore_archived_backup(archive)
        .await
        .expect("distinct archive RPC")
        .into_inner();
    riffdb_proto::validate_restore_archived_backup_exchange(&archive_request, &archive).unwrap();
    assert_eq!(authenticator.calls(), 5);
    assert_eq!(
        service.maintenance_invocations().last(),
        Some(&ObservedMaintenanceInvocation::Restore {
            redacted_invocation: "RestoreArchivedBackupInvocation([REDACTED])".to_owned(),
        })
    );
    assert!(route.recovery_admissions().is_empty());
    assert_ne!(
        archive.operation.as_ref().unwrap().input_hash,
        restore_input_hash("restore").as_bytes()
    );

    drop(client);
    shutdown_sender.send(()).expect("server still running");
    server
        .await
        .expect("server task did not panic")
        .expect("server shut down cleanly");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovery_mode_exposes_only_restore_and_performs_no_current_authentication() {
    let database_id =
        DatabaseId::from_unix_milliseconds_and_random(31, [0x31; 10]).expect("valid database ID");
    let environment = Environment::new("grpc-recovery").expect("valid environment");
    let audience = Audience::new("grpc-loopback").expect("valid audience");
    let principal = authenticated_principal(database_id, environment.clone(), audience.clone());
    let authenticator = Arc::new(CountingAcceptingAuthenticator {
        principal,
        calls: AtomicUsize::new(0),
    });
    let security = CheckedGrpcSecurityContext::new(
        authenticator.clone(),
        AuthenticationContext::new(database_id, environment, audience),
        Arc::new(
            CapabilityDigestKeyProvider::parse_document(CAPABILITY_KEYS)
                .expect("valid capability key fixture"),
        ),
    );
    let recovery = Arc::new(RecordingRecoveryService::new());
    let recovery_service: Arc<dyn RecoveryOfflineMaintenanceApplication> = recovery.clone();
    let route = Arc::new(MaintenanceRoute {
        retry: None,
        ready: None,
        recovery: Some(recovery_service),
        security: Some(security),
        ready_admissions: Mutex::new(Vec::new()),
        recovery_admissions: Mutex::new(Vec::new()),
        security_fetches: AtomicUsize::new(0),
    });
    let application = GrpcApplication::new(
        route.clone(),
        GrpcRequestLimits::new(Duration::from_secs(30)).expect("bounded request duration"),
    );

    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().expect("loopback address"))
        .expect("bind loopback listener");
    let address = incoming.local_addr().expect("bound loopback address");
    let (shutdown_sender, shutdown_receiver) = oneshot::channel();
    let server = tokio::spawn(
        Server::builder()
            .add_service(application.admin_server())
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = shutdown_receiver.await;
            }),
    );
    let endpoint =
        Endpoint::from_shared(format!("http://{address}")).expect("valid loopback endpoint");
    let channel = endpoint.connect().await.expect("connect loopback client");
    let mut client = AdminServiceClient::new(channel);

    let operation_id = maintenance_operation_id(2);
    let mut create = Request::new(v1::CreateOfflineBackupRequest {
        request_id: request_id(31).into_bytes().to_vec(),
        operation_id: operation_id.into_bytes().to_vec(),
        backup_name: "restore".to_owned(),
    });
    authorize(&mut create);
    assert_eq!(
        client
            .create_offline_backup(create)
            .await
            .expect_err("recovery mode cannot create a backup")
            .code(),
        Code::Unavailable
    );

    let mut poll = Request::new(v1::GetOfflineMaintenanceOperationRequest {
        request_id: request_id(32).into_bytes().to_vec(),
        operation_id: operation_id.into_bytes().to_vec(),
    });
    authorize(&mut poll);
    assert_eq!(
        client
            .get_offline_maintenance_operation(poll)
            .await
            .expect_err("recovery mode cannot poll receipts")
            .code(),
        Code::Unavailable
    );

    let mut restore = Request::new(v1::RestoreOfflineBackupRequest {
        request_id: request_id(33).into_bytes().to_vec(),
        operation_id: operation_id.into_bytes().to_vec(),
        backup_name: "restore".to_owned(),
        replacement_confirmation:
            v1::OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget as i32,
    });
    authorize(&mut restore);
    let restore = client
        .restore_offline_backup(restore)
        .await
        .expect("restricted recovery restore reaches recovery service")
        .into_inner();
    assert_eq!(
        restore.disposition,
        v1::OfflineMaintenanceStartDisposition::Accepted as i32
    );
    assert_eq!(
        authenticator.calls(),
        0,
        "recovery restore must not authenticate against current state"
    );
    assert_eq!(route.security_fetches(), 0);
    assert_eq!(
        route.recovery_admissions(),
        vec![(operation_id, restore_input_hash("restore"))],
        "recovery admission receives the structurally checked receipt identity"
    );
    assert_eq!(
        route.ready_admissions(),
        vec![
            GrpcOfflineMaintenanceOperation::CreateBackup,
            GrpcOfflineMaintenanceOperation::GetOperation,
            GrpcOfflineMaintenanceOperation::RestoreBackup {
                operation_id,
                input_hash: restore_input_hash("restore"),
            },
        ]
    );
    assert_eq!(
        recovery.invocations(),
        vec!["RecoveryRestoreOfflineBackupInvocation([REDACTED])"]
    );

    drop(client);
    shutdown_sender.send(()).expect("server still running");
    server
        .await
        .expect("server task did not panic")
        .expect("server shut down cleanly");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn projection_variants_and_public_error_cross_real_grpc() {
    let database_id =
        DatabaseId::from_unix_milliseconds_and_random(1, [1; 10]).expect("valid database ID");
    let environment = Environment::new("grpc-test").expect("valid environment");
    let audience = Audience::new("grpc-loopback").expect("valid audience");
    let principal = authenticated_principal(database_id, environment.clone(), audience.clone());
    let expected_capability = principal.capability_id();
    let expected_actor = principal.principal_id().clone();

    let service = Arc::new(ProjectionService::new());
    let application_service: Arc<dyn ApplicationService> = service.clone();
    let authenticator: Arc<dyn CredentialAuthenticator> =
        Arc::new(AcceptingAuthenticator { principal });
    let capability_keys = Arc::new(
        CapabilityDigestKeyProvider::parse_document(CAPABILITY_KEYS)
            .expect("valid capability key fixture"),
    );
    let security = CheckedGrpcSecurityContext::new(
        authenticator,
        AuthenticationContext::new(database_id, environment, audience),
        capability_keys,
    );
    let route: Arc<dyn GrpcLifecycleRoute> = Arc::new(ActiveRoute {
        service: application_service,
        security,
        read_stage_telemetry: None,
        swap_on_admission: None,
    });
    let application = GrpcApplication::new(
        route,
        GrpcRequestLimits::new(Duration::from_secs(30)).expect("bounded request duration"),
    );

    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().expect("loopback address"))
        .expect("bind loopback listener");
    let address = incoming.local_addr().expect("bound loopback address");
    let (shutdown_sender, shutdown_receiver) = oneshot::channel();
    let server = tokio::spawn(
        Server::builder()
            .add_service(application.query_server())
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = shutdown_receiver.await;
            }),
    );

    let endpoint =
        Endpoint::from_shared(format!("http://{address}")).expect("valid loopback endpoint");
    let channel = endpoint.connect().await.expect("connect loopback client");
    let mut client = RiffDbClient::from_channel(channel.clone());
    let metadata = CallMetadata::authenticated(
        BearerCredential::new(CAPABILITY_TOKEN).expect("valid credential presentation"),
    );
    let request_ids = (1_u8..=5).map(request_id).collect::<Vec<_>>();

    let ready = client
        .query_projection(projection_request(request_ids[0], 1, false), &metadata)
        .await
        .expect("ready projection response");
    assert_ready(ready);

    let timed_out = client
        .query_projection(projection_request(request_ids[1], 2, true), &metadata)
        .await
        .expect("wait timeout response");
    assert_wait_timed_out(timed_out);

    let degraded = client
        .query_projection(projection_request(request_ids[2], 3, false), &metadata)
        .await
        .expect("degraded projection response");
    assert_degraded(degraded);

    let invalid = client
        .query_projection(projection_request(request_ids[3], 4, false), &metadata)
        .await
        .expect("invalid projection response");
    assert_invalid(invalid);

    let mut live = client
        .watch_named_query(
            v1::WatchNamedQueryRequest {
                request_id: request_id(6).into_bytes().to_vec(),
                reactive_module_hash: vec![0x41; 32],
                operation_name: "WatchProjection".to_owned(),
                parameters: Vec::new(),
                cursor: None,
            },
            &metadata,
        )
        .await
        .expect("live watch stream");
    let update = live
        .message()
        .await
        .expect("checked live update")
        .expect("terminal update");
    let Some(v1::live_query_update::Update::Terminal(terminal)) = update.update else {
        panic!("expected live terminal");
    };
    assert_eq!(
        terminal.reason,
        v1::LiveQueryTerminalReason::AuthorizationChanged as i32
    );

    let mut raw_client = QueryServiceClient::new(channel);
    let mut request = Request::new(projection_request(request_ids[4], 5, false));
    request.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(format!("Bearer {CAPABILITY_TOKEN}"))
            .expect("valid authorization metadata"),
    );
    let status = raw_client
        .query_projection(request)
        .await
        .expect_err("public error must cross gRPC directly");
    let expected_error = PublicError::authorization_denied();
    assert_eq!(status.code(), Code::PermissionDenied);
    assert_eq!(status.message(), expected_error.safe_message());
    assert!(!status.details().is_empty());
    assert!(status.details().len() <= MAX_PUBLIC_ERROR_BYTES);
    assert_eq!(decode_public_error(status.details()), Ok(expected_error));

    let observed = service.observed();
    assert_eq!(observed.len(), request_ids.len());
    for (observation, expected_request) in observed.iter().zip(request_ids) {
        assert_eq!(observation.request_id, expected_request);
        assert_eq!(observation.capability_id, expected_capability);
        assert_eq!(observation.principal_id, expected_actor);
        assert_eq!(observation.ingress, ServiceIngressKindV1::Grpc);
    }

    drop(raw_client);
    drop(client);
    shutdown_sender.send(()).expect("server still running");
    server
        .await
        .expect("server task did not panic")
        .expect("server shut down cleanly");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn grpc_failure_boundaries_remain_fail_closed_and_exact() {
    let database_id =
        DatabaseId::from_unix_milliseconds_and_random(3, [3; 10]).expect("valid database ID");
    let environment = Environment::new("grpc-failures").expect("valid environment");
    let audience = Audience::new("grpc-loopback").expect("valid audience");
    let current_authority = Arc::new(authorization_fixture(
        database_id,
        environment.clone(),
        audience.clone(),
    ));
    let principal = current_authority.authenticated_principal().clone();

    let service = Arc::new(ProjectionService::with_current_authority(Arc::clone(
        &current_authority,
    )));
    let application_service: Arc<dyn ApplicationService> = service.clone();
    let authenticator: Arc<dyn CredentialAuthenticator> =
        Arc::new(AcceptingAuthenticator { principal });
    let capability_keys = Arc::new(
        CapabilityDigestKeyProvider::parse_document(CAPABILITY_KEYS)
            .expect("valid capability key fixture"),
    );
    let security = CheckedGrpcSecurityContext::new(
        authenticator,
        AuthenticationContext::new(database_id, environment, audience),
        capability_keys,
    );
    let route: Arc<dyn GrpcLifecycleRoute> = Arc::new(ActiveRoute {
        service: application_service,
        security,
        read_stage_telemetry: None,
        swap_on_admission: None,
    });
    let application = GrpcApplication::new(
        route,
        GrpcRequestLimits::new(Duration::from_millis(100)).expect("bounded request duration"),
    );

    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().expect("loopback address"))
        .expect("bind loopback listener");
    let address = incoming.local_addr().expect("bound loopback address");
    let (shutdown_sender, shutdown_receiver) = oneshot::channel();
    let server = tokio::spawn(
        Server::builder()
            .add_service(application.contract_server())
            .add_service(application.query_server())
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = shutdown_receiver.await;
            }),
    );

    let endpoint =
        Endpoint::from_shared(format!("http://{address}")).expect("valid loopback endpoint");
    let channel = endpoint.connect().await.expect("connect loopback client");
    let mut query_client = QueryServiceClient::new(channel.clone());

    let status = query_client
        .query_projection(Request::new(projection_request(request_id(30), 1, false)))
        .await
        .expect_err("missing authentication must fail before service admission");
    assert_eq!(status.code(), Code::Unauthenticated);
    assert_eq!(status.message(), UNAUTHENTICATED_MESSAGE);
    assert!(status.details().is_empty());
    assert!(service.observed().is_empty());

    let (deadline_started, deadline_cancelled) = service.prepare_pending_probe();
    let mut deadline_request = Request::new(projection_request(request_id(31), 6, false));
    authorize(&mut deadline_request);
    deadline_request
        .metadata_mut()
        .insert("grpc-timeout", MetadataValue::from_static("10S"));
    let mut deadline_client = query_client.clone();
    let deadline_call =
        tokio::spawn(async move { deadline_client.query_projection(deadline_request).await });
    await_probe(deadline_started, "deadline request reached the service").await;
    let status = deadline_call
        .await
        .expect("deadline client task did not panic")
        .expect_err("in-flight request must observe its gRPC deadline");
    assert_eq!(status.code(), Code::DeadlineExceeded);
    assert_eq!(status.message(), DEADLINE_EXCEEDED_MESSAGE);
    assert!(status.details().is_empty());
    assert!(service.shortened_deadline_observed());
    await_probe(
        deadline_cancelled,
        "deadline dropped the server future and cancelled RequestControl",
    )
    .await;

    let (cancellation_started, cancellation_observed) = service.prepare_pending_probe();
    let mut cancellation_request = Request::new(projection_request(request_id(32), 7, false));
    authorize(&mut cancellation_request);
    let mut cancellation_client = query_client.clone();
    let cancellation_call = tokio::spawn(async move {
        cancellation_client
            .query_projection(cancellation_request)
            .await
    });
    await_probe(
        cancellation_started,
        "cancellable request reached the service",
    )
    .await;
    cancellation_call.abort();
    assert!(
        cancellation_call
            .await
            .expect_err("aborted client call must not complete")
            .is_cancelled()
    );
    await_probe(
        cancellation_observed,
        "dropping the client RPC cancelled RequestControl",
    )
    .await;

    let mut contract_client = ContractServiceClient::new(channel);
    // Full policy/cursor orchestration remains covered in tests/service. This
    // adapter schedule uses the production current-capability resolver and a
    // stateful issue/invalidate lifecycle so transport errors are not fabricated.
    let mut issued_cursors = Vec::new();
    for ordinal in [33, 34] {
        let mut first_page = Request::new(resource_first_page_request(ordinal));
        authorize(&mut first_page);
        let response = contract_client
            .discover_resources(first_page)
            .await
            .expect("active current authority may discover one resource")
            .into_inner();
        let Some(v1::discover_resources_response::Result::Page(page)) = response.result else {
            panic!("full resource discovery must return a page");
        };
        issued_cursors.push(
            page.next_cursor
                .expect("nonterminal conformance page cursor"),
        );
    }

    service.invalidate_resource_cursor(&issued_cursors[0]);
    let mut invalid_cursor_request =
        Request::new(resource_continuation_request(35, issued_cursors[0].clone()));
    authorize(&mut invalid_cursor_request);
    let status = contract_client
        .discover_resources(invalid_cursor_request)
        .await
        .expect_err("an invalidated issued cursor must fail closed");
    let invalid_cursor = PublicError::validation(ValidationIssues::one(ValidationIssue::new(
        ValidationCode::InvalidValue,
        ValidationPath::root(),
    )));
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(status.message(), invalid_cursor.safe_message());
    assert_eq!(decode_public_error(status.details()), Ok(invalid_cursor));

    current_authority
        .revoke_current(timestamp(160))
        .expect("current test capability revokes exactly once");
    let mut stale_policy_request =
        Request::new(resource_continuation_request(36, issued_cursors[1].clone()));
    authorize(&mut stale_policy_request);
    let status = contract_client
        .discover_resources(stale_policy_request)
        .await
        .expect_err("fresh current-authority denial must discard the valid continuation");
    let denied = PublicError::authorization_denied();
    assert_eq!(status.code(), Code::PermissionDenied);
    assert_eq!(status.message(), denied.safe_message());
    assert_eq!(decode_public_error(status.details()), Ok(denied));

    let operations = service
        .observed()
        .into_iter()
        .map(|observation| observation.operation)
        .collect::<Vec<_>>();
    assert_eq!(
        operations,
        vec![
            ServiceOperationV1::QueryProjection,
            ServiceOperationV1::QueryProjection,
            ServiceOperationV1::DiscoverResources,
            ServiceOperationV1::DiscoverResources,
            ServiceOperationV1::DiscoverResources,
            ServiceOperationV1::DiscoverResources,
        ]
    );

    drop(contract_client);
    drop(query_client);
    shutdown_sender.send(()).expect("server still running");
    server
        .await
        .expect("server task did not panic")
        .expect("server shut down cleanly");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wp137_unary_surface_crosses_authenticated_loopback_grpc() {
    let database_id =
        DatabaseId::from_unix_milliseconds_and_random(2, [2; 10]).expect("valid database ID");
    let environment = Environment::new("grpc-wp137").expect("valid environment");
    let audience = Audience::new("grpc-loopback").expect("valid audience");
    let principal = authenticated_principal(database_id, environment.clone(), audience.clone());
    let expected_capability = principal.capability_id();
    let expected_actor = principal.principal_id().clone();

    let service = Arc::new(ProjectionService::new());
    let application_service: Arc<dyn ApplicationService> = service.clone();
    let authenticator: Arc<dyn CredentialAuthenticator> =
        Arc::new(AcceptingAuthenticator { principal });
    let capability_keys = Arc::new(
        CapabilityDigestKeyProvider::parse_document(CAPABILITY_KEYS)
            .expect("valid capability key fixture"),
    );
    let security = CheckedGrpcSecurityContext::new(
        authenticator,
        AuthenticationContext::new(database_id, environment, audience),
        capability_keys,
    );
    let route: Arc<dyn GrpcLifecycleRoute> = Arc::new(ActiveRoute {
        service: application_service,
        security,
        read_stage_telemetry: None,
        swap_on_admission: None,
    });
    let application = GrpcApplication::new(
        route,
        GrpcRequestLimits::new(Duration::from_secs(30)).expect("bounded request duration"),
    );

    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().expect("loopback address"))
        .expect("bind loopback listener");
    let address = incoming.local_addr().expect("bound loopback address");
    let (shutdown_sender, shutdown_receiver) = oneshot::channel();
    let server = tokio::spawn(
        Server::builder()
            .add_service(application.contract_server())
            .add_service(application.command_server())
            .add_service(application.query_server())
            .add_service(application.commit_server())
            .add_service(application.event_server())
            .add_service(application.admin_server())
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = shutdown_receiver.await;
            }),
    );

    let endpoint =
        Endpoint::from_shared(format!("http://{address}")).expect("valid loopback endpoint");
    let channel = endpoint.connect().await.expect("connect loopback client");
    let mut client = RiffDbClient::from_channel(channel);
    let metadata = CallMetadata::authenticated(
        BearerCredential::new(CAPABILITY_TOKEN).expect("valid credential presentation"),
    );
    let request_ids = (10_u8..=20).map(request_id).collect::<Vec<_>>();

    let contract = client
        .get_contract_version(
            v1::GetContractVersionRequest {
                request_id: request_ids[0].into_bytes().to_vec(),
                contract_lineage: LINEAGE.to_owned(),
                contract_version: 1,
            },
            &metadata,
        )
        .await
        .expect("historical contract response");
    let Some(v1::get_contract_version_response::Result::Found(contract)) = contract.result else {
        panic!("expected historical contract");
    };
    assert_eq!(contract.contract_lineage, LINEAGE);
    assert_eq!(contract.contract_version, 1);
    assert_eq!(contract.bundle_hash, vec![0x11; 32]);

    let projection = client
        .get_projection_status(
            v1::GetProjectionStatusRequest {
                request_id: request_ids[1].into_bytes().to_vec(),
                contract: Some(exact_contract_selection()),
                projection_id: 1,
            },
            &metadata,
        )
        .await
        .expect("projection status response");
    let Some(v1::get_projection_status_response::Result::Found(projection)) = projection.result
    else {
        panic!("expected projection status");
    };
    assert_eq!(
        projection.lifecycle,
        v1::ProjectionLifecycle::Building as i32
    );
    assert_eq!(
        projection
            .identity
            .expect("projection identity")
            .contract_lineage,
        LINEAGE
    );
    assert_applied_through(projection.authoritative_head, 1);

    let provenance = client
        .trace_provenance(
            v1::TraceProvenanceRequest {
                request_id: request_ids[2].into_bytes().to_vec(),
                selector: Some(v1::ProvenanceSelection {
                    selection: Some(v1::provenance_selection::Selection::CommitSequence(1)),
                }),
            },
            &metadata,
        )
        .await
        .expect("provenance response");
    assert!(matches!(
        provenance.result,
        Some(v1::trace_provenance_response::Result::NotFound(_))
    ));

    let outbox = client
        .list_pending_outbox_deliveries(
            v1::ListPendingOutboxDeliveriesRequest {
                request_id: request_ids[3].into_bytes().to_vec(),
                page: Some(wire_page(2)),
            },
            &metadata,
        )
        .await
        .expect("outbox response");
    let outbox_page = outbox.page.expect("outbox page");
    assert!(outbox_page.items.is_empty());
    assert!(outbox_page.next_cursor.is_none());

    let resources = client
        .discover_resources(
            v1::DiscoverResourcesRequest {
                request_id: request_ids[4].into_bytes().to_vec(),
                page: Some(wire_page(2)),
                prior_fence: None,
                representation: v1::DiscoveryRepresentation::Full as i32,
                kind: v1::ResourceDiscoveryKind::Concrete as i32,
            },
            &metadata,
        )
        .await
        .expect("resource discovery response");
    let Some(v1::discover_resources_response::Result::Page(resources)) = resources.result else {
        panic!("expected full resource page");
    };
    assert!(matches!(
        resources.items.as_slice(),
        [v1::ResourceDescriptor {
            resource: Some(v1::resource_descriptor::Resource::ServerHealth(_))
        }]
    ));
    assert_eq!(
        resources
            .observed_fence
            .expect("resource discovery fence")
            .server_generation,
        SERVER_GENERATION
    );

    let full_tools = client
        .discover_command_tools(
            v1::DiscoverCommandToolsRequest {
                request_id: request_ids[5].into_bytes().to_vec(),
                page: Some(wire_page(2)),
                prior_fence: None,
                representation: v1::DiscoveryRepresentation::Full as i32,
            },
            &metadata,
        )
        .await
        .expect("full command discovery response");
    let Some(v1::discover_command_tools_response::Result::Page(full_tools)) = full_tools.result
    else {
        panic!("expected full command-tool page");
    };
    assert!(full_tools.operation_schemas.is_some());
    assert!(matches!(
        full_tools.items.as_slice(),
        [v1::CommandToolDiscoveryItem {
            item: Some(v1::command_tool_discovery_item::Item::FixedTool(kind))
        }] if *kind == v1::FixedToolKind::GetHealth as i32
    ));
    let current_fence = full_tools.observed_fence.expect("command discovery fence");
    assert_eq!(current_fence.server_generation, SERVER_GENERATION);

    let unchanged = client
        .discover_command_tools(
            v1::DiscoverCommandToolsRequest {
                request_id: request_ids[6].into_bytes().to_vec(),
                page: Some(wire_page(2)),
                prior_fence: Some(current_fence.clone()),
                representation: v1::DiscoveryRepresentation::CompactObservation as i32,
            },
            &metadata,
        )
        .await
        .expect("unchanged command discovery response");
    let Some(v1::discover_command_tools_response::Result::CatalogUnchanged(unchanged)) =
        unchanged.result
    else {
        panic!("expected unchanged command catalog");
    };
    assert_eq!(unchanged.server_generation, SERVER_GENERATION);

    let mut stale_fence = current_fence;
    stale_fence.server_generation = vec![0x5a; 16];
    let refreshed = client
        .discover_command_tools(
            v1::DiscoverCommandToolsRequest {
                request_id: request_ids[7].into_bytes().to_vec(),
                page: Some(wire_page(2)),
                prior_fence: Some(stale_fence),
                representation: v1::DiscoveryRepresentation::CompactObservation as i32,
            },
            &metadata,
        )
        .await
        .expect("refreshed command discovery response");
    let Some(v1::discover_command_tools_response::Result::CompactPage(refreshed)) =
        refreshed.result
    else {
        panic!("stale generation must force a normal compact page");
    };
    assert_eq!(
        refreshed
            .observed_fence
            .expect("refreshed command discovery fence")
            .server_generation,
        SERVER_GENERATION
    );

    let outcome = client
        .get_outcome(
            v1::GetOutcomeRequest {
                request_id: request_ids[8].into_bytes().to_vec(),
                contract_lineage: String::new(),
                command_name: String::new(),
                idempotency_key: String::new(),
                outcome_uri: Some(OUTCOME_LOCATOR.to_owned()),
            },
            &metadata,
        )
        .await
        .expect("locator-form outcome response");
    assert!(matches!(
        outcome.result,
        Some(v1::get_outcome_response::Result::NotFound(_))
    ));

    let event = client
        .describe_event(
            v1::DescribeEventRequest {
                request_id: request_ids[9].into_bytes().to_vec(),
                event_name: "BudgetAllocated".to_owned(),
            },
            &metadata,
        )
        .await
        .expect("event description response");
    assert!(matches!(
        event.result,
        Some(v1::describe_event_response::Result::NotFound(_))
    ));

    let wakeup = client
        .get_reactive_wakeup(
            v1::GetReactiveWakeupRequest {
                request_id: request_ids[10].into_bytes().to_vec(),
            },
            &metadata,
        )
        .await
        .expect("reactive wakeup response");
    assert_eq!(wakeup.generation, vec![0x55; 32]);

    assert_eq!(service.command_discovery_prior(), vec![false, true, false]);
    assert_eq!(service.outcome_locators(), vec![OUTCOME_LOCATOR]);
    let expected_operations = [
        ServiceOperationV1::GetContractVersion,
        ServiceOperationV1::GetProjectionStatus,
        ServiceOperationV1::TraceProvenance,
        ServiceOperationV1::ListPendingOutboxDeliveries,
        ServiceOperationV1::DiscoverResources,
        ServiceOperationV1::DiscoverCommandTools,
        ServiceOperationV1::DiscoverCommandTools,
        ServiceOperationV1::DiscoverCommandTools,
        ServiceOperationV1::ResolveCommandOutcome,
        ServiceOperationV1::DescribeEvent,
        ServiceOperationV1::GetReactiveWakeup,
    ];
    let observed = service.observed();
    assert_eq!(observed.len(), expected_operations.len());
    for ((observation, expected_operation), expected_request_id) in
        observed.iter().zip(expected_operations).zip(request_ids)
    {
        assert_eq!(observation.request_id, expected_request_id);
        assert_eq!(observation.operation, expected_operation);
        assert_eq!(observation.capability_id, expected_capability);
        assert_eq!(observation.principal_id, expected_actor);
        assert_eq!(observation.ingress, ServiceIngressKindV1::Grpc);
    }

    drop(client);
    shutdown_sender.send(()).expect("server still running");
    server
        .await
        .expect("server task did not panic")
        .expect("server shut down cleanly");
}

fn contract_descriptor() -> ContractDescriptor {
    ContractDescriptor::genesis(
        ContractLineage::new(LINEAGE).expect("valid contract lineage"),
        ContractVersion::new(1).expect("nonzero contract version"),
        ContractBundleHash::from_bytes([0x11; 32]),
        SourceHash::from_bytes([0x22; 32]),
        ContractPlanRootHash::from_bytes([0x33; 32]),
    )
}

fn projection_identity() -> ProjectionIdentity {
    ProjectionIdentity::new(
        ContractLineage::new(LINEAGE).expect("valid projection lineage"),
        ProjectionId::first(),
        ProjectionPlanHash::from_bytes([7; 32]),
    )
}

fn discovery_fence() -> DiscoveryCatalogFence {
    let operation_schemas = OperationSchemaCatalog::accepted().expect("accepted test schemas");
    DiscoveryCatalogFence::no_active_contract(operation_schemas.identity())
}

fn exact_contract_selection() -> v1::ContractSelection {
    v1::ContractSelection {
        selection: Some(v1::contract_selection::Selection::Exact(
            v1::ExactContractSelection {
                contract_lineage: LINEAGE.to_owned(),
                contract_version: 1,
            },
        )),
    }
}

fn wire_page(limit: u32) -> v1::PageRequest {
    v1::PageRequest {
        limit: Some(limit),
        cursor: None,
    }
}

fn resource_first_page_request(ordinal: u8) -> v1::DiscoverResourcesRequest {
    v1::DiscoverResourcesRequest {
        request_id: request_id(ordinal).into_bytes().to_vec(),
        page: Some(v1::PageRequest {
            limit: Some(1),
            cursor: None,
        }),
        prior_fence: None,
        representation: v1::DiscoveryRepresentation::Full as i32,
        kind: v1::ResourceDiscoveryKind::All as i32,
    }
}

fn resource_continuation_request(ordinal: u8, cursor: Vec<u8>) -> v1::DiscoverResourcesRequest {
    v1::DiscoverResourcesRequest {
        request_id: request_id(ordinal).into_bytes().to_vec(),
        page: Some(v1::PageRequest {
            limit: Some(1),
            cursor: Some(cursor),
        }),
        prior_fence: None,
        representation: v1::DiscoveryRepresentation::Full as i32,
        kind: v1::ResourceDiscoveryKind::All as i32,
    }
}

async fn await_probe(receiver: oneshot::Receiver<()>, expectation: &'static str) {
    tokio::time::timeout(Duration::from_secs(2), receiver)
        .await
        .unwrap_or_else(|_| panic!("timed out: {expectation}"))
        .unwrap_or_else(|_| panic!("probe sender dropped: {expectation}"));
}

fn authorize<T>(request: &mut Request<T>) {
    request.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(format!("Bearer {CAPABILITY_TOKEN}"))
            .expect("valid authorization metadata"),
    );
}

fn authenticated_principal(
    database_id: DatabaseId,
    environment: Environment,
    audience: Audience,
) -> AuthenticatedPrincipal {
    authorization_fixture(database_id, environment, audience)
        .authenticated_principal()
        .clone()
}

fn authorization_fixture(
    database_id: DatabaseId,
    environment: Environment,
    audience: Audience,
) -> AuthorizationFixture {
    let grant = CapabilityGrantV1::new(
        TenantScope::Global,
        PartitionScopeV1::All,
        CapabilityPermissionsV1::new(Vec::new()).expect("empty permission set is valid"),
        Vec::new(),
        NonZeroU16::MIN,
        Vec::new(),
    )
    .expect("valid test grant");
    AuthorizationFixture::new(AuthorizationFixtureConfig::new(
        database_id,
        environment,
        ActorId::new("grpc-principal").expect("valid principal"),
        ActorKind::Human,
        audience,
        AuthorizationFixtureTimes::new(timestamp(100), timestamp(200), timestamp(150)),
        grant,
    ))
    .expect("valid authorization fixture")
}

fn timestamp(seconds: i64) -> Timestamp {
    Timestamp::new(seconds, 0).expect("canonical timestamp")
}

fn maintenance_operation_id(ordinal: u8) -> OfflineMaintenanceOperationId {
    OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(
        u64::from(ordinal),
        [ordinal; 10],
    )
    .expect("valid maintenance operation ID")
}

fn restore_input_hash(name: &str) -> OfflineMaintenanceInputHash {
    offline_maintenance_input_hash(
        OfflineMaintenanceOperationKind::RestoreBackup,
        &BackupNameV1::new(name).expect("valid backup name"),
        OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget,
    )
}

fn maintenance_create_observation(
    operation_id: OfflineMaintenanceOperationId,
) -> OfflineMaintenanceOperationObservation {
    let backup_name = BackupNameV1::new("nightly").expect("valid backup name");
    let request =
        riffdb_service::CreateOfflineBackupRequest::new(operation_id, backup_name.clone())
            .expect("valid create request");
    OfflineMaintenanceOperationObservation::new(
        operation_id,
        OfflineMaintenanceOperationKind::CreateBackup,
        backup_name,
        request.input_hash(),
        OfflineMaintenanceObservationPhase::Accepted,
        None,
    )
    .expect("valid create observation")
}

fn maintenance_restore_start_result() -> OfflineMaintenanceStartResult {
    let operation_id = maintenance_operation_id(2);
    let backup_name = BackupNameV1::new("restore").expect("valid backup name");
    let request = riffdb_service::RestoreOfflineBackupRequest::new(
        operation_id,
        backup_name.clone(),
        OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget,
    )
    .expect("valid restore request");
    let observation = OfflineMaintenanceOperationObservation::new(
        operation_id,
        OfflineMaintenanceOperationKind::RestoreBackup,
        backup_name,
        request.input_hash(),
        OfflineMaintenanceObservationPhase::Accepted,
        None,
    )
    .expect("valid restore observation");
    OfflineMaintenanceStartResult::new(OfflineMaintenanceStartDisposition::Accepted, observation)
        .expect("valid restore start result")
}

fn request_id(ordinal: u8) -> RequestId {
    RequestId::from_unix_milliseconds_and_random(u64::from(ordinal), [ordinal; 10])
        .expect("valid fresh request ID")
}

fn projection_request(
    request_id: RequestId,
    projection_id: u32,
    waits: bool,
) -> v1::QueryProjectionRequest {
    v1::QueryProjectionRequest {
        request_id: request_id.into_bytes().to_vec(),
        contract: Some(v1::ContractSelection {
            selection: Some(v1::contract_selection::Selection::Active(v1::Unit {})),
        }),
        projection_id,
        leading_components: Vec::new(),
        required_sequence: waits.then_some(CommitSequence::first().get()),
        wait_nanos: u64::from(waits),
        page: Some(v1::PageRequest {
            limit: Some(1),
            cursor: None,
        }),
    }
}

fn ready_projection() -> QueryProjectionResult {
    let frontier = FrontierPosition::AppliedThrough(CommitSequence::first());
    let identity = ProjectionIdentity::new(
        ContractLineage::new(LINEAGE).expect("valid projection lineage"),
        ProjectionId::first(),
        ProjectionPlanHash::from_bytes([7; 32]),
    );
    let fence = ProjectionPageFence::new(identity, ProjectionGeneration::first(), frontier);
    let page = Page::new(
        PageLimit::new(1).expect("nonzero page limit"),
        Vec::<ProjectionRow>::new(),
        None,
        fence,
    )
    .expect("valid empty terminal page");
    QueryProjectionResult::Ready(
        QueryProjectionReady::new(page, frontier).expect("matching projection frontiers"),
    )
}

fn assert_ready(response: v1::QueryProjectionResponse) {
    let Some(v1::query_projection_response::Result::Ready(ready)) = response.result else {
        panic!("expected ready projection response");
    };
    let data = ready.data.expect("ready data");
    assert!(data.items.is_empty());
    let fence = data.observed_fence.expect("ready fence");
    assert_eq!(fence.generation, 1);
    assert_eq!(
        fence.identity.expect("projection identity").projection_id,
        1
    );
    assert_applied_through(fence.frontier, 1);
    assert_applied_through(ready.frontier, 1);
}

fn assert_wait_timed_out(response: v1::QueryProjectionResponse) {
    let Some(v1::query_projection_response::Result::WaitTimedOut(result)) = response.result else {
        panic!("expected projection wait timeout");
    };
    assert_eq!(result.required_sequence, 1);
    assert!(matches!(
        result.current.and_then(|frontier| frontier.position),
        Some(v1::frontier_position::Position::BeforeFirst(_))
    ));
}

fn assert_degraded(response: v1::QueryProjectionResponse) {
    let Some(v1::query_projection_response::Result::Degraded(result)) = response.result else {
        panic!("expected degraded projection response");
    };
    assert_applied_through(result.current, 1);
    assert!(matches!(
        result.reason.and_then(|reason| reason.reason),
        Some(v1::projection_unavailable_reason::Reason::Rebuilding(_))
    ));
}

fn assert_invalid(response: v1::QueryProjectionResponse) {
    let Some(v1::query_projection_response::Result::Invalid(result)) = response.result else {
        panic!("expected invalid projection response");
    };
    assert_eq!(
        result.reason,
        v1::ProjectionFailureCode::HardLimitExceeded as i32
    );
}

fn assert_applied_through(frontier: Option<v1::FrontierPosition>, expected: u64) {
    assert!(matches!(
        frontier.and_then(|frontier| frontier.position),
        Some(v1::frontier_position::Position::AppliedThrough(sequence)) if sequence == expected
    ));
}

fn empty_command_input() -> v1::Value {
    v1::Value {
        kind: Some(v1::value::Kind::RecordValue(v1::ValueRecord {
            fields: Vec::new(),
        })),
    }
}

fn batch_command(ordinal: u8, name: &str) -> v1::ExecuteCommandRequest {
    v1::ExecuteCommandRequest {
        request_id: request_id(ordinal).into_bytes().to_vec(),
        command_name: name.to_owned(),
        expected_contract_version: None,
        input: Some(empty_command_input()),
    }
}

#[derive(Default)]
struct RawExecuteCodec;

struct RawExecuteEncoder;
struct RawExecuteResponseDecoder;

impl Codec for RawExecuteCodec {
    type Encode = Vec<u8>;
    type Decode = v1::ExecuteCommandResponse;
    type Encoder = RawExecuteEncoder;
    type Decoder = RawExecuteResponseDecoder;

    fn encoder(&mut self) -> Self::Encoder {
        RawExecuteEncoder
    }

    fn decoder(&mut self) -> Self::Decoder {
        RawExecuteResponseDecoder
    }
}

impl Encoder for RawExecuteEncoder {
    type Item = Vec<u8>;
    type Error = Status;

    fn encode(
        &mut self,
        item: Self::Item,
        destination: &mut EncodeBuf<'_>,
    ) -> Result<(), Self::Error> {
        destination.put_slice(&item);
        Ok(())
    }
}

impl Decoder for RawExecuteResponseDecoder {
    type Item = v1::ExecuteCommandResponse;
    type Error = Status;

    fn decode(&mut self, source: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error> {
        let bytes = source.copy_to_bytes(source.remaining());
        v1::ExecuteCommandResponse::decode(bytes)
            .map(Some)
            .map_err(|_| Status::internal("test response decode failed"))
    }
}

fn raw_varint(mut value: usize) -> Vec<u8> {
    let mut encoded = Vec::new();
    loop {
        let mut byte = u8::try_from(value & 0x7f).expect("seven-bit varint chunk");
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        encoded.push(byte);
        if value == 0 {
            return encoded;
        }
    }
}

fn raw_length_delimited(field_number: usize, payload: &[u8]) -> Vec<u8> {
    let mut encoded = raw_varint((field_number << 3) | 2);
    encoded.extend(raw_varint(payload.len()));
    encoded.extend_from_slice(payload);
    encoded
}

fn raw_vector_value(component_count: usize, packed: bool) -> Vec<u8> {
    let mut vector = Vec::new();
    if packed {
        vector = raw_length_delimited(1, &vec![0_u8; component_count * size_of::<f32>()]);
    } else {
        vector.reserve(component_count * 5);
        for _ in 0..component_count {
            vector.push(0x0d);
            vector.extend_from_slice(&0.0_f32.to_le_bytes());
        }
    }
    raw_length_delimited(15, &vector)
}

fn raw_execute_request_with_field_value(ordinal: u8, field_value: &[u8]) -> Vec<u8> {
    let mut field = raw_length_delimited(2, b"embedding");
    field.extend(raw_length_delimited(3, field_value));
    let record = raw_length_delimited(1, &field);
    let input = raw_length_delimited(14, &record);

    let mut request = raw_length_delimited(1, &request_id(ordinal).into_bytes());
    request.extend(raw_length_delimited(2, b"OkCommandA"));
    request.extend(raw_length_delimited(4, &input));
    request
}

/// A strict-decode rejection is the one fixed validation error (ADR-0391).
fn assert_structural_validation(status: &Status) {
    let expected = PublicError::validation(ValidationIssues::one(ValidationIssue::new(
        ValidationCode::InvalidValue,
        ValidationPath::root(),
    )));
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(status.message(), expected.safe_message());
    assert_eq!(decode_public_error(status.details()), Ok(expected));
}

async fn raw_execute(
    channel: Channel,
    bytes: Vec<u8>,
) -> Result<Response<v1::ExecuteCommandResponse>, Status> {
    let mut client = tonic::client::Grpc::new(channel);
    client.ready().await.expect("raw gRPC client ready");
    let mut request = Request::new(bytes);
    authorize(&mut request);
    client
        .unary(
            request,
            PathAndQuery::from_static("/riffdb.v1.CommandService/Execute"),
            RawExecuteCodec,
        )
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn execute_command_raw_vector_preflight_is_exact_before_prost_allocation() {
    let database_id =
        DatabaseId::from_unix_milliseconds_and_random(78, [0x78; 10]).expect("database ID");
    let environment = Environment::new("grpc-vector-wire").expect("environment");
    let audience = Audience::new("grpc-loopback").expect("audience");
    let principal = authenticated_principal(database_id, environment.clone(), audience.clone());
    let service = Arc::new(ProjectionService::new());
    let route: Arc<dyn GrpcLifecycleRoute> = Arc::new(ActiveRoute {
        service: service.clone(),
        security: CheckedGrpcSecurityContext::new(
            Arc::new(AcceptingAuthenticator { principal }),
            AuthenticationContext::new(database_id, environment, audience),
            Arc::new(
                CapabilityDigestKeyProvider::parse_document(CAPABILITY_KEYS)
                    .expect("capability keys"),
            ),
        ),
        read_stage_telemetry: None,
        swap_on_admission: None,
    });
    let application = GrpcApplication::new(
        route,
        GrpcRequestLimits::new(Duration::from_secs(30)).expect("request limits"),
    );
    let incoming =
        TcpIncoming::bind("127.0.0.1:0".parse().expect("loopback address")).expect("bind listener");
    let address = incoming.local_addr().expect("listener address");
    let (shutdown_sender, shutdown_receiver) = oneshot::channel();
    let server = tokio::spawn(
        Server::builder()
            .add_service(application.command_server())
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = shutdown_receiver.await;
            }),
    );
    let channel = Endpoint::from_shared(format!("http://{address}"))
        .expect("endpoint")
        .connect()
        .await
        .expect("connect");

    for (ordinal, packed) in [(0x81, true), (0x82, false)] {
        let response = raw_execute(
            channel.clone(),
            raw_execute_request_with_field_value(ordinal, &raw_vector_value(4_096, packed)),
        )
        .await
        .expect("4,096 packed or unpacked components pass strict server decode");
        assert_eq!(response.into_inner().outcome_type, "CompletedA");
    }

    for (ordinal, packed) in [(0x83, true), (0x84, false)] {
        let status = raw_execute(
            channel.clone(),
            raw_execute_request_with_field_value(ordinal, &raw_vector_value(4_097, packed)),
        )
        .await
        .expect_err("4,097 components must be refused");
        assert_structural_validation(&status);
    }

    let malformed_vector = raw_length_delimited(15, &raw_length_delimited(1, &[0, 0, 0]));
    let malformed = raw_execute(
        channel.clone(),
        raw_execute_request_with_field_value(0x85, &malformed_vector),
    )
    .await
    .expect_err("malformed packed float length");
    assert_structural_validation(&malformed);

    let mut duplicate_oneof = raw_vector_value(1, true);
    duplicate_oneof.extend_from_slice(&[0x08, 0x00]);
    let duplicate = raw_execute(
        channel.clone(),
        raw_execute_request_with_field_value(0x86, &duplicate_oneof),
    )
    .await
    .expect_err("duplicate Value oneof branches");
    assert_structural_validation(&duplicate);

    let mut later_unknown = vec![0x08, 0x00];
    later_unknown.extend(raw_length_delimited(16, &[0xff; 4]));
    let response = raw_execute(
        channel,
        raw_execute_request_with_field_value(0x87, &later_unknown),
    )
    .await
    .expect("unknown Value field 16 remains forward-compatible");
    assert_eq!(response.into_inner().outcome_type, "CompletedA");

    assert_eq!(
        service
            .observed()
            .iter()
            .filter(|invocation| invocation.operation == ServiceOperationV1::ExecuteCommand)
            .count(),
        3,
        "only packed/unpacked 4,096 and unknown field 16 reach the application service"
    );

    shutdown_sender.send(()).expect("server still running");
    server
        .await
        .expect("server task")
        .expect("clean server shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn execute_batch_carries_per_item_results_over_authenticated_loopback() {
    let database_id =
        DatabaseId::from_unix_milliseconds_and_random(77, [0x77; 10]).expect("valid database ID");
    let environment = Environment::new("grpc-batch").expect("valid environment");
    let audience = Audience::new("grpc-loopback").expect("valid audience");
    let principal = authenticated_principal(database_id, environment.clone(), audience.clone());
    let service = Arc::new(ProjectionService::new());
    let application_service: Arc<dyn ApplicationService> = service.clone();
    let authenticator = Arc::new(CountingAcceptingAuthenticator {
        principal,
        calls: AtomicUsize::new(0),
    });
    let capability_keys = Arc::new(
        CapabilityDigestKeyProvider::parse_document(CAPABILITY_KEYS)
            .expect("valid capability key fixture"),
    );
    let security = CheckedGrpcSecurityContext::new(
        authenticator.clone(),
        AuthenticationContext::new(database_id, environment, audience),
        capability_keys,
    );
    let route: Arc<dyn GrpcLifecycleRoute> = Arc::new(ActiveRoute {
        service: application_service,
        security,
        read_stage_telemetry: None,
        swap_on_admission: None,
    });
    let application = GrpcApplication::new(
        route,
        GrpcRequestLimits::new(Duration::from_secs(30)).expect("bounded request duration"),
    );

    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().expect("loopback address"))
        .expect("bind loopback listener");
    let address = incoming.local_addr().expect("bound loopback address");
    let (shutdown_sender, shutdown_receiver) = oneshot::channel();
    let server = tokio::spawn(
        Server::builder()
            .add_service(application.command_server())
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = shutdown_receiver.await;
            }),
    );

    let endpoint =
        Endpoint::from_shared(format!("http://{address}")).expect("valid loopback endpoint");
    let channel = endpoint.connect().await.expect("connect loopback client");
    let mut client = RiffDbClient::from_channel(channel);
    let metadata = CallMetadata::authenticated(
        BearerCredential::new(CAPABILITY_TOKEN).expect("valid credential presentation"),
    );

    // Mixed batch: distinct successes + capacity rejection — input order preserved
    // by plan-hash discrimination, legacy field 1 empty, typed error names batch op.
    let mixed = client
        .execute_batch(
            v1::ExecuteCommandBatchRequest {
                commands: vec![
                    batch_command(10, "OkCommandA"),
                    batch_command(11, "Overloaded"),
                    batch_command(12, "OkCommandC"),
                ],
            },
            &metadata,
        )
        .await
        .expect("mixed batch is a normal response");
    assert!(
        mixed.responses.is_empty(),
        "field 1 must be empty when any item fails"
    );
    assert_eq!(mixed.items.len(), 3);
    match mixed.items[0].result.as_ref().expect("item 0 set") {
        v1::execute_command_batch_item::Result::Response(response) => {
            assert_eq!(response.plan_hash, vec![0xA1; 32]);
            assert_eq!(response.outcome_type, "CompletedA");
        }
        v1::execute_command_batch_item::Result::Error(_) => panic!("expected success arm"),
    }
    match mixed.items[1].result.as_ref().expect("item 1 set") {
        v1::execute_command_batch_item::Result::Error(error) => {
            assert_eq!(
                error.code,
                riffdb_proto::app::v1::ApplicationErrorCode::Overloaded as i32
            );
            assert_eq!(
                error.operation,
                riffdb_proto::app::v1::ApplicationOperation::BatchCommand as i32
            );
        }
        v1::execute_command_batch_item::Result::Response(_) => {
            panic!("expected capacity error arm")
        }
    }
    match mixed.items[2].result.as_ref().expect("item 2 set") {
        v1::execute_command_batch_item::Result::Response(response) => {
            assert_eq!(response.plan_hash, vec![0xC3; 32]);
            assert_eq!(response.outcome_type, "CompletedC");
        }
        v1::execute_command_batch_item::Result::Error(_) => panic!("expected success arm"),
    }

    // Validation rejection is carried per-item (exercises InputInvalid arm).
    let invalid = client
        .execute_batch(
            v1::ExecuteCommandBatchRequest {
                commands: vec![
                    batch_command(13, "OkCommandA"),
                    batch_command(14, "InputInvalid"),
                ],
            },
            &metadata,
        )
        .await
        .expect("validation mixed batch");
    assert!(invalid.responses.is_empty());
    assert_eq!(invalid.items.len(), 2);
    match invalid.items[1].result.as_ref().expect("invalid item") {
        v1::execute_command_batch_item::Result::Error(error) => {
            assert_eq!(
                error.code,
                riffdb_proto::app::v1::ApplicationErrorCode::InputInvalid as i32
            );
        }
        v1::execute_command_batch_item::Result::Response(_) => {
            panic!("expected validation error arm")
        }
    }

    // All-success: both fields populated and positionally mirrored with distinct rows.
    let all_success = client
        .execute_batch(
            v1::ExecuteCommandBatchRequest {
                commands: vec![
                    batch_command(20, "OkCommandA"),
                    batch_command(21, "OkCommandB"),
                ],
            },
            &metadata,
        )
        .await
        .expect("all-success batch");
    assert_eq!(all_success.items.len(), 2);
    assert_eq!(all_success.responses.len(), 2);
    assert_ne!(
        all_success.responses[0].plan_hash, all_success.responses[1].plan_hash,
        "fixture responses must be distinct so reverse-mirror would fail"
    );
    for (index, item) in all_success.items.iter().enumerate() {
        let v1::execute_command_batch_item::Result::Response(response) =
            item.result.as_ref().expect("success arm")
        else {
            panic!("expected response arm at {index}");
        };
        assert_eq!(&all_success.responses[index], response);
    }
    assert_eq!(all_success.responses[0].plan_hash, vec![0xA1; 32]);
    assert_eq!(all_success.responses[1].plan_hash, vec![0xB2; 32]);

    let observed = service.observed();
    assert!(
        observed
            .iter()
            .filter(|item| item.operation == ServiceOperationV1::ExecuteCommand)
            .count()
            >= 7
    );
    assert_eq!(
        authenticator.calls(),
        3,
        "each bounded ExecuteBatch envelope authenticates exactly once"
    );

    shutdown_sender.send(()).expect("server still running");
    server
        .await
        .expect("server task did not panic")
        .expect("server shut down cleanly");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn execute_query_records_five_residual_read_pipeline_stages() {
    use riffdb_api_grpc::generated_app::application_query_service_client::ApplicationQueryServiceClient;
    use riffdb_errors::IncidentIdSource;
    use riffdb_observability::Observability;
    use riffdb_proto::app::v1 as app_v1;
    use riffdb_service::{ReadPipelineStage, ServiceTelemetry};
    use riffdb_types::IncidentId;

    struct FixedIncidents;
    impl IncidentIdSource for FixedIncidents {
        fn next_incident_id(&self) -> Result<IncidentId, riffdb_errors::IncidentIdSourceError> {
            IncidentId::from_bytes([0xee; 16]).map_err(|_| riffdb_errors::IncidentIdSourceError)
        }
    }

    let database_id =
        DatabaseId::from_unix_milliseconds_and_random(77, [0x77; 10]).expect("valid database ID");
    let environment = Environment::new("grpc-residual").expect("valid environment");
    let audience = Audience::new("grpc-loopback").expect("valid audience");
    let principal = authenticated_principal(database_id, environment.clone(), audience.clone());

    let observability =
        Arc::new(Observability::new(Arc::new(FixedIncidents), 32).expect("bounded observability"));
    let telemetry: Arc<dyn ServiceTelemetry> = observability.clone();

    let mut service = ProjectionService::new();
    service.read_stage_telemetry = Some(Arc::clone(&telemetry));
    let application_service: Arc<dyn ApplicationService> = Arc::new(service);
    let authenticator: Arc<dyn CredentialAuthenticator> =
        Arc::new(AcceptingAuthenticator { principal });
    let capability_keys = Arc::new(
        CapabilityDigestKeyProvider::parse_document(CAPABILITY_KEYS)
            .expect("valid capability key fixture"),
    );
    let security = CheckedGrpcSecurityContext::new(
        authenticator,
        AuthenticationContext::new(database_id, environment, audience),
        capability_keys,
    );
    let route: Arc<dyn GrpcLifecycleRoute> = Arc::new(ActiveRoute {
        service: application_service,
        security,
        read_stage_telemetry: Some(telemetry),
        swap_on_admission: None,
    });
    let application = GrpcApplication::new(
        route,
        GrpcRequestLimits::new(Duration::from_secs(30)).expect("bounded request duration"),
    );

    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().expect("loopback address"))
        .expect("bind loopback listener");
    let address = incoming.local_addr().expect("bound loopback address");
    let (shutdown_sender, shutdown_receiver) = oneshot::channel();
    let server = tokio::spawn(
        Server::builder()
            .add_service(application.application_query_server())
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = shutdown_receiver.await;
            }),
    );

    let endpoint =
        Endpoint::from_shared(format!("http://{address}")).expect("valid loopback endpoint");
    let channel = endpoint.connect().await.expect("connect loopback client");
    let mut client = ApplicationQueryServiceClient::new(channel);

    let mut request = tonic::Request::new(app_v1::ExecuteQueryRequest {
        contract: None,
        module_hash: None,
        parameters: Vec::new(),
        cursor: None,
        minimum_application_head: None,
        accepted_result_encodings: Vec::new(),
        consistency: app_v1::QueryConsistency::Unspecified as i32,
        request_id: request_id(1).into_bytes().to_vec(),
        query: Some(app_v1::execute_query_request::Query::Source(
            "query Q { return Ok { x: 1 } outcomes Ok }".to_owned(),
        )),
    });
    request.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(format!("Bearer {CAPABILITY_TOKEN}"))
            .expect("valid authorization metadata"),
    );
    let response = client
        .execute_query(request)
        .await
        .expect("execute_query residual path succeeds");
    assert_eq!(response.get_ref().outcome, "Ok");

    for stage in [
        ReadPipelineStage::TransportAdapt,
        ReadPipelineStage::Authn,
        ReadPipelineStage::AdmissionContext,
        ReadPipelineStage::SpawnDispatch,
        ReadPipelineStage::EncodeConvert,
        ReadPipelineStage::ServiceAwait,
        ReadPipelineStage::ServerHandler,
    ] {
        let snapshot = observability.metrics().read_stage_duration(stage);
        assert!(
            snapshot.count >= 1,
            "expected residual stage {stage:?} count >= 1, got {}",
            snapshot.count
        );
    }

    // The envelopes must contain what they claim to, or the server-side
    // remainder derived from them bounds nothing.
    let handler = observability
        .metrics()
        .read_stage_duration(ReadPipelineStage::ServerHandler);
    let service_await = observability
        .metrics()
        .read_stage_duration(ReadPipelineStage::ServiceAwait);
    assert_eq!(handler.count, service_await.count);
    assert!(
        handler.sum >= service_await.sum,
        "ServerHandler must contain ServiceAwait, got {} < {}",
        handler.sum,
        service_await.sum
    );

    // Shutdown line inventory is 15 stages.
    let line =
        riffdb_observability::format_read_stages_v1_line(&observability.read_stage_snapshot());
    assert!(line.starts_with("riffdb-read-stages-v1\t"));
    let payload = line
        .strip_prefix("riffdb-read-stages-v1\t")
        .expect("prefix");
    let parsed = riffdb_observability::parse_read_stages_v1_payload(payload).expect("parse");
    assert_eq!(parsed.len(), 15);

    shutdown_sender.send(()).expect("server still running");
    server
        .await
        .expect("server task did not panic")
        .expect("server shut down cleanly");
}

// req: MIG-022
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn migration_status_waits_when_cutover_withdraws_routes_during_authentication() {
    let database_id =
        DatabaseId::from_unix_milliseconds_and_random(89, [0x89; 10]).expect("database ID");
    let environment = Environment::new("grpc-migration-status").expect("environment");
    let audience = Audience::new("grpc-loopback").expect("audience");
    let principal = authenticated_principal(database_id, environment.clone(), audience.clone());
    let route = Arc::new(ActiveRoute {
        service: Arc::new(ProjectionService::new()),
        security: CheckedGrpcSecurityContext::new(
            Arc::new(AcceptingAuthenticator { principal }),
            AuthenticationContext::new(database_id, environment, audience),
            Arc::new(CapabilityDigestKeyProvider::parse_document(CAPABILITY_KEYS).expect("keys")),
        ),
        read_stage_telemetry: None,
        swap_on_admission: Some(SwapOnAdmission::default()),
    });
    let application = GrpcApplication::new(
        route.clone(),
        GrpcRequestLimits::new(Duration::from_secs(30)).expect("request limits"),
    );
    let loopback = std::net::SocketAddr::from((std::net::Ipv4Addr::LOCALHOST, 0));
    let incoming = TcpIncoming::bind(loopback).expect("bind listener");
    let address = incoming.local_addr().expect("listener address");
    let (shutdown_sender, shutdown_receiver) = oneshot::channel();
    let server = tokio::spawn(
        Server::builder()
            .add_service(application.admin_server())
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = shutdown_receiver.await;
            }),
    );
    let channel = Endpoint::from_shared(format!("http://{address}"))
        .expect("endpoint")
        .connect()
        .await
        .expect("connect");
    let mut client = RiffDbClient::from_channel(channel);
    let metadata =
        CallMetadata::authenticated(BearerCredential::new(CAPABILITY_TOKEN).expect("credential"));
    let error = client
        .get_contract_migration_operation(
            v1::GetContractMigrationOperationRequest {
                request_id: request_id(0x81).into_bytes().to_vec(),
                operation_id: request_id(0x82).into_bytes().to_vec(),
            },
            &metadata,
        )
        .await
        .expect_err("the successor's migration handler denies the call");
    assert_eq!(
        error.public_error().map(PublicError::kind),
        Some(riffdb_errors::PublicErrorKind::AuthorizationDenied),
        "the RPC must reach the successor's authorization check: {error:?}"
    );
    assert!(
        route
            .swap_on_admission
            .as_ref()
            .unwrap()
            .installed
            .load(Ordering::Acquire)
    );
    shutdown_sender.send(()).expect("server still running");
    server
        .await
        .expect("server task")
        .expect("server shut down");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transport_authenticates_and_caps_concurrency_before_decoding_command_and_migration_messages()
 {
    use riffdb_api_grpc::generated::admin_service_server::AdminService;
    use riffdb_api_grpc::generated::application_session_service_client::ApplicationSessionServiceClient;
    use riffdb_api_grpc::generated::command_service_server::CommandService;

    let database_id =
        DatabaseId::from_unix_milliseconds_and_random(88, [0x88; 10]).expect("database ID");
    let environment = Environment::new("grpc-pre-decode").expect("environment");
    let audience = Audience::new("grpc-loopback").expect("audience");
    let principal = authenticated_principal(database_id, environment.clone(), audience.clone());
    let service = Arc::new(ProjectionService::new());
    let route: Arc<dyn GrpcLifecycleRoute> = Arc::new(ActiveRoute {
        service: service.clone(),
        security: CheckedGrpcSecurityContext::new(
            Arc::new(AcceptingAuthenticator { principal }),
            AuthenticationContext::new(database_id, environment, audience),
            Arc::new(
                CapabilityDigestKeyProvider::parse_document(CAPABILITY_KEYS)
                    .expect("capability keys"),
            ),
        ),
        read_stage_telemetry: None,
        swap_on_admission: None,
    });
    let limits = GrpcRequestLimits::new(Duration::from_secs(30))
        .expect("request limits")
        .with_max_concurrent_requests(1)
        .expect("concurrency limit");
    let application = GrpcApplication::new(route, limits);

    // Direct handler invocations with invalid protobuf fields must fail authentication
    // before converting the request payload.
    let direct_cmd = CommandService::execute(
        &application,
        Request::new(v1::ExecuteCommandRequest {
            request_id: vec![0xff],
            ..v1::ExecuteCommandRequest::default()
        }),
    )
    .await
    .expect_err("unauthenticated direct execute must fail closed before conversion");
    assert_eq!(direct_cmd.code(), Code::Unauthenticated);
    assert_eq!(direct_cmd.message(), UNAUTHENTICATED_MESSAGE);

    let direct_check = AdminService::check_contract_migration(
        &application,
        Request::new(v1::CheckContractMigrationRequest {
            request_id: vec![0xff],
            operation_id: vec![0xff],
            ..v1::CheckContractMigrationRequest::default()
        }),
    )
    .await
    .expect_err("unauthenticated direct check_contract_migration must fail before conversion");
    assert_eq!(direct_check.code(), Code::Unauthenticated);

    let direct_apply = AdminService::apply_contract_migration(
        &application,
        Request::new(v1::ApplyContractMigrationRequest {
            request_id: vec![0xff],
            operation_id: vec![0xff],
            ..v1::ApplyContractMigrationRequest::default()
        }),
    )
    .await
    .expect_err("unauthenticated direct apply_contract_migration must fail before conversion");
    assert_eq!(direct_apply.code(), Code::Unauthenticated);

    let incoming =
        TcpIncoming::bind("127.0.0.1:0".parse().expect("loopback address")).expect("bind listener");
    let address = incoming.local_addr().expect("listener address");
    let (shutdown_sender, shutdown_receiver) = oneshot::channel();
    let server = tokio::spawn(
        Server::builder()
            .add_service(application.application_session_server())
            .add_service(application.command_server())
            .add_service(application.admin_server())
            .add_service(application.query_server())
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = shutdown_receiver.await;
            }),
    );
    let channel = Endpoint::from_shared(format!("http://{address}"))
        .expect("endpoint")
        .connect()
        .await
        .expect("connect");

    // Raw corrupt wire frames that would fail StrictProstCodec with InvalidArgument
    // if decoded must instead be rejected with Unauthenticated before decoding.
    for path in [
        "/riffdb.v1.CommandService/Execute",
        "/riffdb.v1.CommandService/ExecuteBatch",
        "/riffdb.v1.AdminService/CheckContractMigration",
        "/riffdb.v1.AdminService/ApplyContractMigration",
    ] {
        let mut client = tonic::client::Grpc::new(channel.clone());
        client.ready().await.expect("raw gRPC client ready");
        let status = client
            .unary(
                Request::new(vec![0xff, 0xff, 0xff]),
                PathAndQuery::from_static(path),
                RawExecuteCodec,
            )
            .await
            .expect_err("unauthenticated corrupt frame must be rejected before decode");
        assert_eq!(status.code(), Code::Unauthenticated, "{path}");
        assert_eq!(status.message(), UNAUTHENTICATED_MESSAGE, "{path}");
        assert!(status.details().is_empty(), "{path}");
    }

    let (send, receive) = tokio::sync::mpsc::channel(2);
    send.send(v1::ApplicationSessionRequest {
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
                request_id: request_id(88).into_bytes().to_vec(),
            },
        )),
    })
    .await
    .expect("queue session open");
    let mut request = Request::new(futures_util::stream::unfold(
        receive,
        |mut receive| async move { receive.recv().await.map(|frame| (frame, receive)) },
    ));
    authorize(&mut request);
    let mut session = ApplicationSessionServiceClient::new(channel.clone())
        .open(request)
        .await
        .expect("authenticated session opens")
        .into_inner();
    assert!(matches!(
        session
            .message()
            .await
            .expect("successful stream")
            .and_then(|frame| frame.response),
        Some(v1::application_session_response::Response::Opened(_))
    ));

    // Hold the single concurrency permit with an in-flight query_projection(6),
    // then verify a concurrent request is rejected with ResourceExhausted before decode.
    let (started_tx, started_rx) = oneshot::channel();
    let (cancelled_tx, _cancelled_rx) = oneshot::channel();
    *service.pending_probe.lock().expect("pending probe lock") = Some(PendingProbe {
        started: started_tx,
        cancelled: cancelled_tx,
    });
    let mut query_client = QueryServiceClient::new(channel.clone());
    let mut held_request = Request::new(projection_request(request_id(90), 6, false));
    authorize(&mut held_request);
    let held_call = tokio::spawn(async move { query_client.query_projection(held_request).await });
    await_probe(started_rx, "in-flight request holds the single permit").await;

    let mut raw_client = tonic::client::Grpc::new(channel.clone());
    raw_client.ready().await.expect("raw gRPC client ready");
    let mut overflow_request = Request::new(vec![0xff, 0xff, 0xff]);
    authorize(&mut overflow_request);
    let overflow_status = raw_client
        .unary(
            overflow_request,
            PathAndQuery::from_static("/riffdb.v1.CommandService/Execute"),
            RawExecuteCodec,
        )
        .await
        .expect_err("concurrent request exceeding permit cap must be rejected before decode");
    assert_eq!(overflow_status.code(), Code::ResourceExhausted);
    assert_eq!(
        decode_public_error(overflow_status.details()),
        Ok(PublicError::overloaded())
    );

    send.send(v1::ApplicationSessionRequest {
        correlation_id: 2,
        request: Some(v1::application_session_request::Request::Command(
            v1::ExecuteCommandRequest {
                expected_contract_version: Some(1),
                ..batch_command(89, "BudgetCreate")
            },
        )),
    })
    .await
    .expect("queue session command");
    let response = session
        .message()
        .await
        .expect("successful stream")
        .expect("bounded failure frame");
    assert_eq!(response.correlation_id, 2);
    let Some(v1::application_session_response::Response::Failure(failure)) = response.response
    else {
        panic!("session command should be rejected while the only server permit is held");
    };
    assert_eq!(failure.grpc_code, Code::ResourceExhausted as i32);
    assert_eq!(
        decode_public_error(&failure.details),
        Ok(PublicError::overloaded())
    );
    drop(send);
    drop(session);

    held_call.abort();
    let _ = held_call.await;
    shutdown_sender.send(()).expect("server still running");
    server
        .await
        .expect("server task")
        .expect("clean server shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_named_queries_preserve_carrier_response_across_cache_races() {
    use riffdb_client_rust::{
        ApplicationCommand, ApplicationContract, AttemptBudget, NamedQuery, QueryOptions,
        StableApplicationClient, clear_raised_query_caches_for_test,
        install_before_raise_query_result_hook_for_test,
    };
    use riffdb_proto::{
        clear_client_query_wire_caches_for_test, clear_local_client_query_wire_cache_for_test,
        install_client_query_wire_decode_hook_for_test,
    };
    use std::collections::BTreeMap;
    use std::sync::Condvar;
    use std::sync::atomic::AtomicBool;
    use tokio::task::JoinSet;

    struct HookCleanupGuard;
    impl Drop for HookCleanupGuard {
        fn drop(&mut self) {
            install_client_query_wire_decode_hook_for_test(None);
            install_before_raise_query_result_hook_for_test(None);
        }
    }
    let _hook_cleanup = HookCleanupGuard;

    let database_id =
        DatabaseId::from_unix_milliseconds_and_random(89, [0x89; 10]).expect("valid database ID");
    let environment = Environment::new("grpc-carrier-race").expect("valid environment");
    let audience = Audience::new("grpc-loopback").expect("valid audience");
    let principal = authenticated_principal(database_id, environment.clone(), audience.clone());
    let authenticator: Arc<dyn CredentialAuthenticator> =
        Arc::new(AcceptingAuthenticator { principal });
    let capability_keys = Arc::new(
        CapabilityDigestKeyProvider::parse_document(CAPABILITY_KEYS)
            .expect("valid capability key fixture"),
    );
    let security = CheckedGrpcSecurityContext::new(
        authenticator,
        AuthenticationContext::new(database_id, environment, audience),
        capability_keys,
    );
    let telemetry: Arc<dyn riffdb_service::ServiceTelemetry> = Arc::new(
        riffdb_observability::Observability::new(
            Arc::new({
                struct FixedIncidents;
                impl riffdb_errors::IncidentIdSource for FixedIncidents {
                    fn next_incident_id(
                        &self,
                    ) -> Result<riffdb_types::IncidentId, riffdb_errors::IncidentIdSourceError>
                    {
                        riffdb_types::IncidentId::from_bytes([0xef; 16])
                            .map_err(|_| riffdb_errors::IncidentIdSourceError)
                    }
                }
                FixedIncidents
            }),
            32,
        )
        .expect("bounded observability"),
    );
    let mut service = ProjectionService::new();
    service.read_stage_telemetry = Some(Arc::clone(&telemetry));
    let service = Arc::new(service);
    let route: Arc<dyn GrpcLifecycleRoute> = Arc::new(ActiveRoute {
        service: Arc::clone(&service) as Arc<dyn ApplicationService>,
        security,
        read_stage_telemetry: Some(telemetry),
        swap_on_admission: None,
    });
    let application = GrpcApplication::new(
        route,
        GrpcRequestLimits::new(Duration::from_secs(30)).expect("bounded request duration"),
    );

    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().expect("loopback address"))
        .expect("bind loopback listener");
    let address = incoming.local_addr().expect("bound loopback address");
    let (shutdown_sender, shutdown_receiver) = oneshot::channel();
    let server = tokio::spawn(
        Server::builder()
            .add_service(application.command_server())
            .add_service(application.application_query_server())
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = shutdown_receiver.await;
            }),
    );

    let endpoint =
        Endpoint::from_shared(format!("http://{address}")).expect("valid loopback endpoint");
    let mut writer_client = StableApplicationClient::connect(endpoint.clone())
        .await
        .expect("connect writer client");
    let mut client_a = StableApplicationClient::connect(endpoint.clone())
        .await
        .expect("connect client a");
    let client_a_shared = client_a.clone();
    let client_b = StableApplicationClient::connect(endpoint)
        .await
        .expect("connect client b");
    let metadata = CallMetadata::authenticated(
        BearerCredential::new(CAPABILITY_TOKEN).expect("valid credential presentation"),
    );
    let attempts = AttemptBudget::new(2).expect("attempt budget");
    let tuple_input = || {
        BTreeMap::from([(
            "object_id".to_owned(),
            riffdb_client_rust::ApplicationValue::I64(1),
        )])
    };
    let query = NamedQuery::new(
        ApplicationContract::Exact {
            lineage: "transport-residual".to_owned(),
            version: 1,
            bundle_hash: Some([0x11; 32]),
        },
        "ResidualFixture",
        Some([0x33; 32]),
        BTreeMap::new(),
        None,
    )
    .expect("named query")
    .expect_plan_hash([0x22; 32]);

    // Phase 1: Controlled schedule forcing duplicate shared wire-cache insertion
    // for identical wire bytes plus thread-local cache eviction/migration between
    // StrictProstDecoder::decode and raise_query_result_shared_from_client_wire.
    let write_head_1 = writer_client
        .execute_command(
            ApplicationCommand::new("WriteTuple", Some(1), tuple_input()).expect("write command"),
            attempts,
            &metadata,
        )
        .await
        .expect("commit snapshot 1");
    assert_eq!(write_head_1.outcome.as_deref(), Some("TupleWrittenAt1"));

    clear_client_query_wire_caches_for_test();
    clear_raised_query_caches_for_test();
    // The decode hook parks the calling thread until the other racer has also
    // decoded. Each racer therefore owns a dedicated OS thread and a
    // current-thread runtime that also drives its connection: parking a
    // worker of the shared runtime strands whatever that worker has queued
    // (the other racer's response among them), so the second decoder could
    // only run once the first gave up waiting.
    #[derive(Default)]
    struct DecodeRendezvous {
        wire_ids: Vec<u32>,
        racer_returned: bool,
    }
    let decode_rendezvous = Arc::new((Mutex::new(DecodeRendezvous::default()), Condvar::new()));
    let decode_rendezvous_hook = Arc::clone(&decode_rendezvous);
    install_client_query_wire_decode_hook_for_test(Some(Arc::new(move |_wire_hash, wire_id| {
        let (lock, cvar) = &*decode_rendezvous_hook;
        let Ok(mut state) = lock.lock() else {
            return;
        };
        state.wire_ids.push(wire_id);
        cvar.notify_all();
        // A racer returns only after its own decode, which needs both IDs.
        // One that returned while a single ID is recorded never decoded, so
        // the waiter is released and the two-decoder assertion below fails.
        let _released = cvar.wait_while(state, |state| {
            state.wire_ids.len() < 2 && !state.racer_returned
        });
    })));
    install_before_raise_query_result_hook_for_test(Some(Arc::new(move |encoding| {
        if encoding < 0 {
            clear_local_client_query_wire_cache_for_test();
            clear_raised_query_caches_for_test();
        }
    })));

    let race_endpoint =
        Endpoint::from_shared(format!("http://{address}")).expect("valid loopback endpoint");
    let spawn_racer = |name: &'static str| {
        let (result_sender, result_receiver) = oneshot::channel();
        let endpoint = race_endpoint.clone();
        let metadata = metadata.clone();
        let rendezvous = Arc::clone(&decode_rendezvous);
        let racer_query = query
            .clone()
            .with_options(QueryOptions::new().read_after_commit(1))
            .expect("query head 1");
        let thread = std::thread::Builder::new()
            .name(name.to_owned())
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("racer runtime");
                let result = runtime.block_on(async move {
                    let mut client = StableApplicationClient::connect(endpoint).await?;
                    client.execute_named_query(racer_query, &metadata).await
                });
                let (lock, cvar) = &*rendezvous;
                if let Ok(mut state) = lock.lock() {
                    state.racer_returned = true;
                }
                cvar.notify_all();
                let _ = result_sender.send(result);
            })
            .expect("spawn racer thread");
        (thread, result_receiver)
    };
    let (thread_a, receiver_a) = spawn_racer("carrier-racer-a");
    let (thread_b, receiver_b) = spawn_racer("carrier-racer-b");
    let (res_a, res_b) = tokio::join!(receiver_a, receiver_b);
    thread_a.join().expect("racer a thread");
    thread_b.join().expect("racer b thread");
    let res_a = res_a
        .expect("racer a reports its result")
        .expect("duplicate-insertion race query a must succeed");
    let res_b = res_b
        .expect("racer b reports its result")
        .expect("duplicate-insertion race query b must succeed");
    assert_eq!(res_a.application_head, 1);
    assert_eq!(res_a.outcome, "Ok");
    assert!(!res_a.fields.is_empty());
    assert_eq!(res_b, res_a);
    {
        let state = decode_rendezvous.0.lock().expect("decode rendezvous lock");
        let allocated_ids = &state.wire_ids;
        assert_eq!(
            allocated_ids.len(),
            2,
            "both concurrent decoders must miss initial caches and race into shared insertion"
        );
        assert_ne!(
            allocated_ids[0], allocated_ids[1],
            "concurrent decoders must allocate distinct candidate wire_cache_ids before canonicalization"
        );
    }

    // Phase 2: Controlled schedule forcing complete eviction of both thread-local
    // and process-shared wire caches between decode and result reconstruction.
    install_client_query_wire_decode_hook_for_test(None);
    let write_head_2 = writer_client
        .execute_command(
            ApplicationCommand::new("WriteTuple", Some(1), tuple_input()).expect("write command"),
            attempts,
            &metadata,
        )
        .await
        .expect("commit snapshot 2");
    assert_eq!(write_head_2.outcome.as_deref(), Some("TupleWrittenAt2"));

    clear_client_query_wire_caches_for_test();
    clear_raised_query_caches_for_test();
    install_before_raise_query_result_hook_for_test(Some(Arc::new(move |encoding| {
        if encoding < 0 {
            clear_client_query_wire_caches_for_test();
            clear_raised_query_caches_for_test();
        }
    })));
    let q2 = query
        .clone()
        .with_options(QueryOptions::new().read_after_commit(2))
        .expect("query head 2");
    let evicted_res = client_a
        .execute_named_query(q2, &metadata)
        .await
        .expect("future-captured wire response must survive full local + shared cache eviction");
    assert_eq!(evicted_res.application_head, 2);
    assert_eq!(evicted_res.outcome, "Ok");
    assert!(!evicted_res.fields.is_empty());

    install_before_raise_query_result_hook_for_test(None);

    // Phase 3: Concurrent authoritative command writes advancing application_head
    // alongside multi-client named queries, with bounded failure cleanup so an
    // early worker exit aborts siblings immediately instead of hanging at a barrier.
    let stop_flag = Arc::new(AtomicBool::new(false));
    let mut join_set = JoinSet::new();
    {
        let stop_flag = Arc::clone(&stop_flag);
        let metadata = metadata.clone();
        join_set.spawn(async move {
            for target_head in 3..=64_u64 {
                if stop_flag.load(Ordering::Relaxed) {
                    break;
                }
                let command_name = if target_head % 2 == 1 {
                    "DeleteTuple"
                } else {
                    "WriteTuple"
                };
                let cmd = ApplicationCommand::new(command_name, Some(1), tuple_input())
                    .expect("authoritative tuple command");
                if let Err(err) = writer_client
                    .execute_command(cmd, attempts, &metadata)
                    .await
                {
                    stop_flag.store(true, Ordering::Relaxed);
                    return Err(err);
                }
            }
            Ok::<(), riffdb_client_rust::ApplicationClientError>(())
        });
    }
    for mut reader_client in [client_a, client_a_shared, client_b] {
        let stop_flag = Arc::clone(&stop_flag);
        let metadata = metadata.clone();
        let query = query.clone();
        join_set.spawn(async move {
            for target_head in 3..=64_u64 {
                if stop_flag.load(Ordering::Relaxed) {
                    break;
                }
                let q = query
                    .clone()
                    .with_options(QueryOptions::new().read_after_commit(target_head))
                    .expect("query with head");
                let result = match reader_client.execute_named_query(q, &metadata).await {
                    Ok(result) => result,
                    Err(err) => {
                        stop_flag.store(true, Ordering::Relaxed);
                        return Err(err);
                    }
                };
                assert_eq!(result.application_head, target_head);
                if target_head % 2 == 1 {
                    assert_eq!(result.outcome, "NotFound");
                    assert!(result.fields.is_empty());
                } else {
                    assert_eq!(result.outcome, "Ok");
                    assert!(!result.fields.is_empty());
                }
            }
            Ok::<(), riffdb_client_rust::ApplicationClientError>(())
        });
    }

    let phase3_outcome = tokio::time::timeout(Duration::from_secs(15), async {
        while let Some(joined) = join_set.join_next().await {
            match joined {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    stop_flag.store(true, Ordering::Relaxed);
                    join_set.abort_all();
                    return Err(format!(
                        "concurrent worker returned ApplicationClientError: {err:?}"
                    ));
                }
                Err(join_err) => {
                    stop_flag.store(true, Ordering::Relaxed);
                    join_set.abort_all();
                    return Err(format!(
                        "concurrent worker panicked or cancelled: {join_err}"
                    ));
                }
            }
        }
        Ok(())
    })
    .await;
    if phase3_outcome.is_err() {
        stop_flag.store(true, Ordering::Relaxed);
        join_set.abort_all();
    }
    phase3_outcome
        .expect("concurrent write/read phase must complete within bounded timeout")
        .expect("concurrent write/read workers must succeed without InvalidResponse");
    assert_eq!(
        service
            .observed()
            .iter()
            .filter(|item| item.operation == ServiceOperationV1::ExecuteCommand)
            .count(),
        64,
        "all 64 snapshots must be produced by authoritative ExecuteCommand invocations"
    );

    shutdown_sender.send(()).expect("server still running");
    server
        .await
        .expect("server task")
        .expect("clean server shutdown");
}

#[path = "archive_restore_retry.rs"]
mod archive_restore_retry;

#[path = "stream_event_consumer_cutover.rs"]
mod stream_event_consumer_cutover;

#[path = "standby_failover_uncertainty.rs"]
mod standby_failover_uncertainty;
