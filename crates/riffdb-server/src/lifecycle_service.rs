//! API-neutral transport proxy over the one production lifecycle route.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use riffdb_api_grpc::{
    CutoverPermitAttempt, GrpcDeploymentCompletion, GrpcLifecycleRoute,
    GrpcOfflineMaintenanceOperation, classify_grpc_deployment_completion,
};
use riffdb_catalog::ValidatedContractBundle;
use riffdb_contract_ir::{CommandPlan, ExecutionClass};
use riffdb_errors::PublicError;
use riffdb_idempotency::{
    CommandIdempotencyScopeV1, IdempotencyDigestProvider, prepare_idempotency_lookup,
};
use riffdb_service::{
    AbortContractMigrationRequest, AcknowledgeEventStreamRequest, AcknowledgeEventStreamResult,
    AdministrationApplication, ApplicationCatalogRequest, ApplicationCatalogResult,
    ApplicationInstallationApplication, ApplicationInstallationOperationResult,
    ApplicationReimportApplication, ApplicationReimportOperationRequestV1,
    ApplicationReimportOperationResultV1, ApplyApplicationReimportPageRequestV1,
    ApplyContractMigrationRequest, CheckContractMigrationRequest, CheckSymbolicQueryResult,
    CommandApplication, CommitApplication, CompileSymbolicQueryRequest,
    ConsumeContextualSubscriptionRequest, ConsumeContextualSubscriptionResult,
    ConsumeEventStreamRequest, ConsumeEventStreamResult, ContextualSubscriptionApplication,
    ContractApplication, ContractMigrationApplication, ContractMigrationStartResult,
    ContractValidationResult, ControlContractMigrationResult, CreateCapabilityInvocation,
    CreateCapabilityResult, CreateOfflineBackupRequest, DeployContractRequest,
    DeployContractResult, DeployQueryModuleRequest, DeployQueryModuleResult,
    DeployReactiveModuleRequest, DeployReactiveModuleResult, DescribeEventRequest,
    DescribeEventResult, DescribeSymbolicContractResult, DiscoverCommandToolsRequest,
    DiscoverCommandToolsResult, DiscoverResourcesRequest, DiscoverResourcesResult,
    DiscoveryApplication, EventConsumerLeaseSelection, EventConsumerMutationResult,
    EventConsumerPublicStatus, EventConsumerSelection, EventConsumerServiceApplication,
    EventServiceApplication, ExecuteCommandRequest, ExecuteCommandResult,
    ExecuteContextualReactionRequest, ExecuteProjectedQueryRequest, ExecuteProjectedQueryResult,
    ExecuteSymbolicQueryRequest, ExecuteSymbolicQueryResult, ExplainCommandRequest,
    ExplainCommandResult, ExplainSymbolicQueryResult, GetActiveContractRequest,
    GetActiveContractResult, GetApplicationInstallationRequest, GetApplicationInstallationResult,
    GetApplicationReimportResultV1, GetCommitRequest, GetCommitResult,
    GetContractMigrationOperationRequest, GetContractMigrationOperationResult,
    GetContractVersionRequest, GetContractVersionResult, GetEntityRequest, GetEntityResult,
    GetOfflineMaintenanceOperationRequest, GetOfflineMaintenanceOperationResult,
    GetProjectionStatusRequest, GetProjectionStatusResult, GetQueryModuleRequest,
    GetReactiveWakeupResult, HealthContext, HealthRequest, HealthResult, InspectVectorStateRequest,
    InspectVectorStateResult, ListPendingOutboxDeliveriesRequest,
    ListPendingOutboxDeliveriesResult, LiveNamedQueryApplication, NamedSymbolicQueryRequest,
    NegativeAcknowledgeEventStreamRequest, OfflineMaintenanceApplication,
    OfflineMaintenanceStartResult, PauseContractMigrationRequest, ProjectedQueryApplication,
    QueryApplication, QueryModuleInspection, QueryProjectionRequest, QueryProjectionResult,
    ReplayEventsRequest, ReplayEventsResult, RequestContext, ResolveCommandOutcomeRequest,
    ResolveCommandOutcomeResult, RestoreOfflineBackupInvocation, ResumeContractMigrationRequest,
    RevokeCapabilityRequest, RevokeCapabilityResult, ScanCommitsRequest, ScanCommitsResult,
    ScanIndexRequest, ScanIndexResult, SeekEventStreamConsumerRequest, ServiceFuture,
    StartApplicationInstallationRequest, StartApplicationReimportRequestV1, StatisticsRequest,
    StatisticsResult, SubmittedFieldIdentity, SubmittedRecord, SubmittedValue,
    SubscribeToCommitsRequest, SubscribeToCommitsResult, SymbolicContractSelector,
    SymbolicQueryApplication, TailEventsRequest, TailEventsResult, TraceProvenanceRequest,
    TraceProvenanceResult, ValidateContractRequest, WatchLiveNamedQueryRequest,
    WatchLiveNamedQueryResult,
};
use riffdb_storage_api::{
    AdmissionLookupResultV1, AdmissionRepository, CatalogRepository, StoredAdmissionStateV1,
};
use riffdb_types::{DatabaseId, Environment, IdempotencyKey, ServiceOperationV1, TenantScope};

use crate::storage::SharedRedbOperationalPorts;

/// Server-private proxy that applies the production lifecycle to non-gRPC callers.
pub(crate) struct LifecycleApplicationService {
    route: Arc<dyn GrpcLifecycleRoute>,
}

impl LifecycleApplicationService {
    pub(crate) fn new(route: Arc<dyn GrpcLifecycleRoute>) -> Self {
        Self { route }
    }

    fn admit(
        &self,
        operation: ServiceOperationV1,
    ) -> Option<Arc<dyn riffdb_service::ApplicationService>> {
        self.route.admit_authenticated(operation)
    }
}

impl fmt::Debug for LifecycleApplicationService {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("LifecycleApplicationService([CAPABILITY])")
    }
}

/// Whether a migration observation reports a terminal outcome. The operation
/// phase and the online phase are separate receipts that need not advance
/// together, so a terminal value of either is an outcome.
fn releases_migration_outcome(
    phase: riffdb_service::ContractMigrationObservationPhase,
    online_phase: Option<riffdb_service::OnlineContractMigrationObservationPhase>,
) -> bool {
    use riffdb_service::{
        ContractMigrationObservationPhase as Phase,
        OnlineContractMigrationObservationPhase as Online,
    };
    matches!(
        phase,
        Phase::Succeeded | Phase::FailedClosed | Phase::FailedRolledBack
    ) || matches!(
        online_phase,
        Some(Online::Complete | Online::FailedClosed | Online::Aborted)
    )
}

/// One request's control-plane admission: `None` without a control plane.
type Admission = Option<riffdb_commit::AdmittedEpoch>;

fn unavailable<T>() -> ServiceFuture<'static, T> {
    Box::pin(async { Err(PublicError::storage_unavailable().into()) })
}

/// A parked request's wait for the cutover gate, ended at the request's own
/// deadline with the deadline outcome (`ADR-0380` Amendment 3 item 3), so
/// every transport answers a write parked behind a committed swap the same
/// way, whether or not it drops the future at that deadline.
async fn park_within_deadline(
    parked: std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<riffdb_api_grpc::CutoverInFlightGuard, PublicError>,
                > + Send
                + 'static,
        >,
    >,
    deadline: std::time::Instant,
) -> riffdb_service::ServiceResult<riffdb_api_grpc::CutoverInFlightGuard> {
    match riffdb_commit::seam_ports::timeout_at(
        riffdb_commit::seam_ports::SeamInstant::from_std_deadline(deadline),
        parked,
    )
    .await
    {
        Ok(Ok(guard)) => Ok(guard),
        Ok(Err(error)) => Err(error.into()),
        Err(_elapsed) => Err(riffdb_service::ServiceFailure::DeadlineExceeded),
    }
}

macro_rules! delegate_operation {
    (
        $trait_name:ident {
            $(
                $method:ident(
                    $context:ident: RequestContext
                    $(, $arg:ident: $arg_type:ty )* $(,)?
                ) -> $result_type:ty => $operation:ident;
            )*
        }
    ) => {
        impl $trait_name for LifecycleApplicationService {
            $(
                fn $method(
                    &self,
                    $context: RequestContext,
                    $( $arg: $arg_type, )*
                ) -> ServiceFuture<'_, $result_type> {
                    match self.route.try_acquire_cutover_permit(ServiceOperationV1::$operation.cutover_hold_class()) {
                        None => {
                            let Some(service) = self.admit(ServiceOperationV1::$operation) else {
                                return unavailable();
                            };
                            Box::pin(async move { service.$method($context $(, $arg )*).await })
                        }
                        Some(CutoverPermitAttempt::Immediate(guard)) => {
                            let Some(service) = self.admit(ServiceOperationV1::$operation) else {
                                drop(guard);
                                return unavailable();
                            };
                            Box::pin(async move {
                                let _guard = guard;
                                service.$method($context $(, $arg )*).await
                            })
                        }
                        Some(CutoverPermitAttempt::Rejected(err)) => {
                            Box::pin(async move { Err(err.into()) })
                        }
                        Some(CutoverPermitAttempt::Parked(parked_fut)) => {
                            let route = Arc::clone(&self.route);
                            Box::pin(async move {
                                let _guard =
                                    park_within_deadline(parked_fut, $context.control().deadline()).await?;
                                let Some(service) =
                                    route.admit_authenticated(ServiceOperationV1::$operation)
                                else {
                                    return Err(PublicError::storage_unavailable().into());
                                };
                                service.$method($context $(, $arg )*).await
                            })
                        }
                    }
                }
            )*
        }
    };
}

impl ContractApplication for LifecycleApplicationService {
    fn validate_contract(
        &self,
        context: RequestContext,
        request: ValidateContractRequest,
    ) -> ServiceFuture<'_, ContractValidationResult> {
        match self
            .route
            .try_acquire_cutover_permit(ServiceOperationV1::ValidateContract.cutover_hold_class())
        {
            None => {
                let Some(service) = self.admit(ServiceOperationV1::ValidateContract) else {
                    return unavailable();
                };
                Box::pin(async move { service.validate_contract(context, request).await })
            }
            Some(CutoverPermitAttempt::Immediate(guard)) => {
                let Some(service) = self.admit(ServiceOperationV1::ValidateContract) else {
                    drop(guard);
                    return unavailable();
                };
                Box::pin(async move {
                    let _guard = guard;
                    service.validate_contract(context, request).await
                })
            }
            Some(CutoverPermitAttempt::Rejected(err)) => Box::pin(async move { Err(err.into()) }),
            Some(CutoverPermitAttempt::Parked(parked_fut)) => {
                let route = Arc::clone(&self.route);
                Box::pin(async move {
                    let _guard =
                        park_within_deadline(parked_fut, context.control().deadline()).await?;
                    let Some(service) =
                        route.admit_authenticated(ServiceOperationV1::ValidateContract)
                    else {
                        return Err(PublicError::storage_unavailable().into());
                    };
                    service.validate_contract(context, request).await
                })
            }
        }
    }

    fn explain_command(
        &self,
        context: RequestContext,
        request: ExplainCommandRequest,
    ) -> ServiceFuture<'_, ExplainCommandResult> {
        match self
            .route
            .try_acquire_cutover_permit(ServiceOperationV1::ExplainCommand.cutover_hold_class())
        {
            None => {
                let Some(service) = self.admit(ServiceOperationV1::ExplainCommand) else {
                    return unavailable();
                };
                Box::pin(async move { service.explain_command(context, request).await })
            }
            Some(CutoverPermitAttempt::Immediate(guard)) => {
                let Some(service) = self.admit(ServiceOperationV1::ExplainCommand) else {
                    drop(guard);
                    return unavailable();
                };
                Box::pin(async move {
                    let _guard = guard;
                    service.explain_command(context, request).await
                })
            }
            Some(CutoverPermitAttempt::Rejected(err)) => Box::pin(async move { Err(err.into()) }),
            Some(CutoverPermitAttempt::Parked(parked_fut)) => {
                let route = Arc::clone(&self.route);
                Box::pin(async move {
                    let _guard =
                        park_within_deadline(parked_fut, context.control().deadline()).await?;
                    let Some(service) =
                        route.admit_authenticated(ServiceOperationV1::ExplainCommand)
                    else {
                        return Err(PublicError::storage_unavailable().into());
                    };
                    service.explain_command(context, request).await
                })
            }
        }
    }

    fn deploy_contract(
        &self,
        context: RequestContext,
        request: DeployContractRequest,
    ) -> ServiceFuture<'_, DeployContractResult> {
        match self
            .route
            .try_acquire_cutover_permit(ServiceOperationV1::DeployContract.cutover_hold_class())
        {
            None => {
                let Some(service) = self.admit(ServiceOperationV1::DeployContract) else {
                    return unavailable();
                };
                let route = Arc::clone(&self.route);
                Box::pin(async move {
                    let lifecycle = OwnedDeploymentLifecycleGuard::new(route);
                    let result = service.deploy_contract(context, request).await;
                    lifecycle.complete(classify_grpc_deployment_completion(&result));
                    result
                })
            }
            Some(CutoverPermitAttempt::Immediate(guard)) => {
                let Some(service) = self.admit(ServiceOperationV1::DeployContract) else {
                    drop(guard);
                    return unavailable();
                };
                let route = Arc::clone(&self.route);
                Box::pin(async move {
                    let _guard = guard;
                    let lifecycle = OwnedDeploymentLifecycleGuard::new(route);
                    let result = service.deploy_contract(context, request).await;
                    lifecycle.complete(classify_grpc_deployment_completion(&result));
                    result
                })
            }
            Some(CutoverPermitAttempt::Rejected(err)) => Box::pin(async move { Err(err.into()) }),
            Some(CutoverPermitAttempt::Parked(parked_fut)) => {
                let route = Arc::clone(&self.route);
                Box::pin(async move {
                    let _guard =
                        park_within_deadline(parked_fut, context.control().deadline()).await?;
                    let Some(service) =
                        route.admit_authenticated(ServiceOperationV1::DeployContract)
                    else {
                        return Err(PublicError::storage_unavailable().into());
                    };
                    let lifecycle = OwnedDeploymentLifecycleGuard::new(route);
                    let result = service.deploy_contract(context, request).await;
                    lifecycle.complete(classify_grpc_deployment_completion(&result));
                    result
                })
            }
        }
    }

    fn get_active_contract(
        &self,
        context: RequestContext,
        request: GetActiveContractRequest,
    ) -> ServiceFuture<'_, GetActiveContractResult> {
        match self
            .route
            .try_acquire_cutover_permit(ServiceOperationV1::GetActiveContract.cutover_hold_class())
        {
            None => {
                let Some(service) = self.admit(ServiceOperationV1::GetActiveContract) else {
                    return unavailable();
                };
                Box::pin(async move { service.get_active_contract(context, request).await })
            }
            Some(CutoverPermitAttempt::Immediate(guard)) => {
                let Some(service) = self.admit(ServiceOperationV1::GetActiveContract) else {
                    drop(guard);
                    return unavailable();
                };
                Box::pin(async move {
                    let _guard = guard;
                    service.get_active_contract(context, request).await
                })
            }
            Some(CutoverPermitAttempt::Rejected(err)) => Box::pin(async move { Err(err.into()) }),
            Some(CutoverPermitAttempt::Parked(parked_fut)) => {
                let route = Arc::clone(&self.route);
                Box::pin(async move {
                    let _guard =
                        park_within_deadline(parked_fut, context.control().deadline()).await?;
                    let Some(service) =
                        route.admit_authenticated(ServiceOperationV1::GetActiveContract)
                    else {
                        return Err(PublicError::storage_unavailable().into());
                    };
                    service.get_active_contract(context, request).await
                })
            }
        }
    }

    fn get_contract_version(
        &self,
        context: RequestContext,
        request: GetContractVersionRequest,
    ) -> ServiceFuture<'_, GetContractVersionResult> {
        match self
            .route
            .try_acquire_cutover_permit(ServiceOperationV1::GetContractVersion.cutover_hold_class())
        {
            None => {
                let Some(service) = self.admit(ServiceOperationV1::GetContractVersion) else {
                    return unavailable();
                };
                Box::pin(async move { service.get_contract_version(context, request).await })
            }
            Some(CutoverPermitAttempt::Immediate(guard)) => {
                let Some(service) = self.admit(ServiceOperationV1::GetContractVersion) else {
                    drop(guard);
                    return unavailable();
                };
                Box::pin(async move {
                    let _guard = guard;
                    service.get_contract_version(context, request).await
                })
            }
            Some(CutoverPermitAttempt::Rejected(err)) => Box::pin(async move { Err(err.into()) }),
            Some(CutoverPermitAttempt::Parked(parked_fut)) => {
                let route = Arc::clone(&self.route);
                Box::pin(async move {
                    let _guard =
                        park_within_deadline(parked_fut, context.control().deadline()).await?;
                    let Some(service) =
                        route.admit_authenticated(ServiceOperationV1::GetContractVersion)
                    else {
                        return Err(PublicError::storage_unavailable().into());
                    };
                    service.get_contract_version(context, request).await
                })
            }
        }
    }
}

delegate_operation! {
    ApplicationInstallationApplication {
        start_application_installation(
            context: RequestContext,
            request: StartApplicationInstallationRequest
        ) -> ApplicationInstallationOperationResult => StartApplicationInstallation;
        get_application_installation(
            context: RequestContext,
            request: GetApplicationInstallationRequest
        ) -> GetApplicationInstallationResult => GetApplicationInstallation;
    }
}

delegate_operation! {
    CommandApplication {
        execute_command(
            context: RequestContext,
            request: ExecuteCommandRequest
        ) -> ExecuteCommandResult => ExecuteCommand;
        resolve_command_outcome(
            context: RequestContext,
            request: ResolveCommandOutcomeRequest
        ) -> ResolveCommandOutcomeResult => ResolveCommandOutcome;
        recover_command_outcome(
            context: RequestContext,
            request: ExecuteCommandRequest
        ) -> ResolveCommandOutcomeResult => ResolveCommandOutcome;
    }
}

delegate_operation! {
    QueryApplication {
        get_entity(
            context: RequestContext,
            request: GetEntityRequest
        ) -> GetEntityResult => GetEntity;
        scan_index(
            context: RequestContext,
            request: ScanIndexRequest
        ) -> ScanIndexResult => ScanIndex;
        query_projection(
            context: RequestContext,
            request: QueryProjectionRequest
        ) -> QueryProjectionResult => QueryProjection;
        get_projection_status(
            context: RequestContext,
            request: GetProjectionStatusRequest
        ) -> GetProjectionStatusResult => GetProjectionStatus;
        inspect_vector_state(
            context: RequestContext,
            request: InspectVectorStateRequest
        ) -> InspectVectorStateResult => InspectVectorState;
    }
}

delegate_operation! {
    CommitApplication {
        get_commit(
            context: RequestContext,
            request: GetCommitRequest
        ) -> GetCommitResult => GetCommit;
        scan_commits(
            context: RequestContext,
            request: ScanCommitsRequest
        ) -> ScanCommitsResult => ScanCommits;
        subscribe_to_commits(
            context: RequestContext,
            request: SubscribeToCommitsRequest
        ) -> SubscribeToCommitsResult => SubscribeToCommits;
        trace_provenance(
            context: RequestContext,
            request: TraceProvenanceRequest
        ) -> TraceProvenanceResult => TraceProvenance;
    }
}

delegate_operation! {
    EventServiceApplication {
        describe_event(
            context: RequestContext,
            request: DescribeEventRequest
        ) -> DescribeEventResult => DescribeEvent;
        replay_events(
            context: RequestContext,
            request: ReplayEventsRequest
        ) -> ReplayEventsResult => ReplayEvents;
        tail_events(
            context: RequestContext,
            request: TailEventsRequest
        ) -> TailEventsResult => TailEvents;
    }
}

delegate_operation! {
    EventConsumerServiceApplication {
        consume_event_stream(
            context: RequestContext,
            request: ConsumeEventStreamRequest
        ) -> ConsumeEventStreamResult => ConsumeEventStream;
        acknowledge_event_stream(
            context: RequestContext,
            request: AcknowledgeEventStreamRequest
        ) -> AcknowledgeEventStreamResult => AcknowledgeEventStream;
        negative_acknowledge_event_stream(
            context: RequestContext,
            request: NegativeAcknowledgeEventStreamRequest
        ) -> EventConsumerMutationResult => NegativeAcknowledgeEventStream;
        seek_event_stream_consumer(
            context: RequestContext,
            request: SeekEventStreamConsumerRequest
        ) -> EventConsumerMutationResult => SeekEventStreamConsumer;
        retire_event_stream_consumer(
            context: RequestContext,
            request: EventConsumerSelection
        ) -> EventConsumerMutationResult => RetireEventStreamConsumer;
        get_event_stream_consumer_status(
            context: RequestContext,
            request: EventConsumerSelection
        ) -> Option<EventConsumerPublicStatus> => GetEventStreamConsumerStatus;
    }
}

delegate_operation! {
    ContextualSubscriptionApplication {
        consume_contextual_subscription(
            context: RequestContext,
            request: ConsumeContextualSubscriptionRequest
        ) -> ConsumeContextualSubscriptionResult => ConsumeContextualSubscription;
        acknowledge_contextual_subscription(
            context: RequestContext,
            lease: EventConsumerLeaseSelection
        ) -> EventConsumerMutationResult => AcknowledgeContextualSubscription;
        negative_acknowledge_contextual_subscription(
            context: RequestContext,
            lease: EventConsumerLeaseSelection,
            retry_delay: Duration
        ) -> EventConsumerMutationResult => NegativeAcknowledgeContextualSubscription;
        get_contextual_subscription_status(
            context: RequestContext,
            selection: EventConsumerSelection
        ) -> Option<EventConsumerPublicStatus> => GetContextualSubscriptionStatus;
        execute_contextual_reaction(
            context: RequestContext,
            request: ExecuteContextualReactionRequest
        ) -> ExecuteCommandResult => ExecuteContextualReaction;
    }
}

impl AdministrationApplication for LifecycleApplicationService {
    fn get_cluster_status(
        &self,
        context: RequestContext,
        request: riffdb_service::GetClusterStatusRequest,
    ) -> ServiceFuture<'_, riffdb_service::ClusterResult> {
        let Some(service) = self.admit(ServiceOperationV1::GetClusterStatus) else {
            return unavailable();
        };
        Box::pin(async move { service.get_cluster_status(context, request).await })
    }

    fn change_cluster(
        &self,
        context: RequestContext,
        request: riffdb_service::ChangeClusterRequest,
    ) -> ServiceFuture<'static, riffdb_service::ClusterResult> {
        let Some(service) = self.admit(ServiceOperationV1::ChangeCluster) else {
            return unavailable();
        };
        // The completion holds no graph service (ADR-0387 Amendment 3 item
        // 6): a promotion replaces this graph while the caller waits.
        service.change_cluster(context, request)
    }

    fn acknowledge_promotion_receipt_loss(
        &self,
        context: RequestContext,
        request: riffdb_service::AcknowledgePromotionReceiptLossRequest,
    ) -> ServiceFuture<'_, riffdb_service::AcknowledgePromotionReceiptLossResult> {
        const OPERATION: ServiceOperationV1 = ServiceOperationV1::AcknowledgePromotionReceiptLoss;
        match self
            .route
            .try_acquire_cutover_permit(OPERATION.cutover_hold_class())
        {
            None => {
                let Some(service) = self.admit(OPERATION) else {
                    return unavailable();
                };
                Box::pin(async move {
                    service
                        .acknowledge_promotion_receipt_loss(context, request)
                        .await
                })
            }
            Some(CutoverPermitAttempt::Immediate(guard)) => {
                let Some(service) = self.admit(OPERATION) else {
                    drop(guard);
                    return unavailable();
                };
                Box::pin(async move {
                    let _guard = guard;
                    service
                        .acknowledge_promotion_receipt_loss(context, request)
                        .await
                })
            }
            Some(CutoverPermitAttempt::Rejected(err)) => Box::pin(async move { Err(err.into()) }),
            Some(CutoverPermitAttempt::Parked(parked_fut)) => {
                let route = Arc::clone(&self.route);
                Box::pin(async move {
                    let _guard =
                        park_within_deadline(parked_fut, context.control().deadline()).await?;
                    let Some(service) = route.admit_authenticated(OPERATION) else {
                        return Err(PublicError::storage_unavailable().into());
                    };
                    service
                        .acknowledge_promotion_receipt_loss(context, request)
                        .await
                })
            }
        }
    }

    fn abandon_saga(
        &self,
        context: RequestContext,
        request: riffdb_service::AbandonSagaRequest,
    ) -> ServiceFuture<'_, riffdb_service::GetSagaResult> {
        match self
            .route
            .try_acquire_cutover_permit(ServiceOperationV1::AbandonSaga.cutover_hold_class())
        {
            None => {
                let Some(service) = self.admit(ServiceOperationV1::AbandonSaga) else {
                    return unavailable();
                };
                Box::pin(async move { service.abandon_saga(context, request).await })
            }
            Some(CutoverPermitAttempt::Immediate(guard)) => {
                let Some(service) = self.admit(ServiceOperationV1::AbandonSaga) else {
                    drop(guard);
                    return unavailable();
                };
                Box::pin(async move {
                    let _guard = guard;
                    service.abandon_saga(context, request).await
                })
            }
            Some(CutoverPermitAttempt::Rejected(err)) => Box::pin(async move { Err(err.into()) }),
            Some(CutoverPermitAttempt::Parked(parked_fut)) => {
                let route = Arc::clone(&self.route);
                Box::pin(async move {
                    let _guard =
                        park_within_deadline(parked_fut, context.control().deadline()).await?;
                    let Some(service) = route.admit_authenticated(ServiceOperationV1::AbandonSaga)
                    else {
                        return Err(PublicError::storage_unavailable().into());
                    };
                    service.abandon_saga(context, request).await
                })
            }
        }
    }

    fn health(
        &self,
        context: HealthContext,
        request: HealthRequest,
    ) -> ServiceFuture<'_, HealthResult> {
        let Some(service) = self.admit(ServiceOperationV1::GetHealth) else {
            return unavailable();
        };
        Box::pin(async move { service.health(context, request).await })
    }

    fn statistics(
        &self,
        context: RequestContext,
        request: StatisticsRequest,
    ) -> ServiceFuture<'_, StatisticsResult> {
        match self
            .route
            .try_acquire_cutover_permit(ServiceOperationV1::GetStatistics.cutover_hold_class())
        {
            None => {
                let Some(service) = self.admit(ServiceOperationV1::GetStatistics) else {
                    return unavailable();
                };
                Box::pin(async move { service.statistics(context, request).await })
            }
            Some(CutoverPermitAttempt::Immediate(guard)) => {
                let Some(service) = self.admit(ServiceOperationV1::GetStatistics) else {
                    drop(guard);
                    return unavailable();
                };
                Box::pin(async move {
                    let _guard = guard;
                    service.statistics(context, request).await
                })
            }
            Some(CutoverPermitAttempt::Rejected(err)) => Box::pin(async move { Err(err.into()) }),
            Some(CutoverPermitAttempt::Parked(parked_fut)) => {
                let route = Arc::clone(&self.route);
                Box::pin(async move {
                    let _guard =
                        park_within_deadline(parked_fut, context.control().deadline()).await?;
                    let Some(service) =
                        route.admit_authenticated(ServiceOperationV1::GetStatistics)
                    else {
                        return Err(PublicError::storage_unavailable().into());
                    };
                    service.statistics(context, request).await
                })
            }
        }
    }

    fn create_capability(
        &self,
        invocation: CreateCapabilityInvocation,
    ) -> ServiceFuture<'_, CreateCapabilityResult> {
        if matches!(&invocation, CreateCapabilityInvocation::Bootstrap { .. }) {
            return unavailable();
        }
        match self
            .route
            .try_acquire_cutover_permit(ServiceOperationV1::CreateCapability.cutover_hold_class())
        {
            None => {
                let Some(service) = self.admit(ServiceOperationV1::CreateCapability) else {
                    return unavailable();
                };
                Box::pin(async move { service.create_capability(invocation).await })
            }
            Some(CutoverPermitAttempt::Immediate(guard)) => {
                let Some(service) = self.admit(ServiceOperationV1::CreateCapability) else {
                    drop(guard);
                    return unavailable();
                };
                Box::pin(async move {
                    let _guard = guard;
                    service.create_capability(invocation).await
                })
            }
            Some(CutoverPermitAttempt::Rejected(err)) => Box::pin(async move { Err(err.into()) }),
            Some(CutoverPermitAttempt::Parked(parked_fut)) => {
                let route = Arc::clone(&self.route);
                let deadline = match &invocation {
                    CreateCapabilityInvocation::Normal { context, .. } => {
                        context.control().deadline()
                    }
                    CreateCapabilityInvocation::Bootstrap { context, .. } => {
                        context.control().deadline()
                    }
                };
                Box::pin(async move {
                    let _guard = park_within_deadline(parked_fut, deadline).await?;
                    let Some(service) =
                        route.admit_authenticated(ServiceOperationV1::CreateCapability)
                    else {
                        return Err(PublicError::storage_unavailable().into());
                    };
                    service.create_capability(invocation).await
                })
            }
        }
    }

    fn fence_replication_primary(
        &self,
        context: RequestContext,
        request: riffdb_service::FenceReplicationPrimaryRequest,
    ) -> ServiceFuture<'_, riffdb_service::FenceReplicationPrimaryResult> {
        match self.route.try_acquire_cutover_permit(
            ServiceOperationV1::FenceReplicationPrimary.cutover_hold_class(),
        ) {
            None => {
                let Some(service) = self.admit(ServiceOperationV1::FenceReplicationPrimary) else {
                    return unavailable();
                };
                Box::pin(async move { service.fence_replication_primary(context, request).await })
            }
            Some(CutoverPermitAttempt::Immediate(guard)) => {
                let Some(service) = self.admit(ServiceOperationV1::FenceReplicationPrimary) else {
                    drop(guard);
                    return unavailable();
                };
                Box::pin(async move {
                    let _guard = guard;
                    service.fence_replication_primary(context, request).await
                })
            }
            Some(CutoverPermitAttempt::Rejected(err)) => Box::pin(async move { Err(err.into()) }),
            Some(CutoverPermitAttempt::Parked(parked_fut)) => {
                let route = Arc::clone(&self.route);
                Box::pin(async move {
                    let _guard =
                        park_within_deadline(parked_fut, context.control().deadline()).await?;
                    let Some(service) =
                        route.admit_authenticated(ServiceOperationV1::FenceReplicationPrimary)
                    else {
                        return Err(PublicError::storage_unavailable().into());
                    };
                    service.fence_replication_primary(context, request).await
                })
            }
        }
    }

    fn register_follower(
        &self,
        context: RequestContext,
        request: riffdb_service::RegisterFollowerRequest,
    ) -> ServiceFuture<'_, riffdb_service::RegisterFollowerResult> {
        match self
            .route
            .try_acquire_cutover_permit(ServiceOperationV1::RegisterFollower.cutover_hold_class())
        {
            None => {
                let Some(service) = self.admit(ServiceOperationV1::RegisterFollower) else {
                    return unavailable();
                };
                Box::pin(async move { service.register_follower(context, request).await })
            }
            Some(CutoverPermitAttempt::Immediate(guard)) => {
                let Some(service) = self.admit(ServiceOperationV1::RegisterFollower) else {
                    drop(guard);
                    return unavailable();
                };
                Box::pin(async move {
                    let _guard = guard;
                    service.register_follower(context, request).await
                })
            }
            Some(CutoverPermitAttempt::Rejected(err)) => Box::pin(async move { Err(err.into()) }),
            Some(CutoverPermitAttempt::Parked(parked_fut)) => {
                let route = Arc::clone(&self.route);
                Box::pin(async move {
                    let _guard =
                        park_within_deadline(parked_fut, context.control().deadline()).await?;
                    let Some(service) =
                        route.admit_authenticated(ServiceOperationV1::RegisterFollower)
                    else {
                        return Err(PublicError::storage_unavailable().into());
                    };
                    service.register_follower(context, request).await
                })
            }
        }
    }

    fn retire_follower(
        &self,
        context: RequestContext,
        request: riffdb_service::RetireFollowerRequest,
    ) -> ServiceFuture<'_, riffdb_service::RetireFollowerResult> {
        match self
            .route
            .try_acquire_cutover_permit(ServiceOperationV1::RetireFollower.cutover_hold_class())
        {
            None => {
                let Some(service) = self.admit(ServiceOperationV1::RetireFollower) else {
                    return unavailable();
                };
                Box::pin(async move { service.retire_follower(context, request).await })
            }
            Some(CutoverPermitAttempt::Immediate(guard)) => {
                let Some(service) = self.admit(ServiceOperationV1::RetireFollower) else {
                    drop(guard);
                    return unavailable();
                };
                Box::pin(async move {
                    let _guard = guard;
                    service.retire_follower(context, request).await
                })
            }
            Some(CutoverPermitAttempt::Rejected(err)) => Box::pin(async move { Err(err.into()) }),
            Some(CutoverPermitAttempt::Parked(parked_fut)) => {
                let route = Arc::clone(&self.route);
                Box::pin(async move {
                    let _guard =
                        park_within_deadline(parked_fut, context.control().deadline()).await?;
                    let Some(service) =
                        route.admit_authenticated(ServiceOperationV1::RetireFollower)
                    else {
                        return Err(PublicError::storage_unavailable().into());
                    };
                    service.retire_follower(context, request).await
                })
            }
        }
    }

    fn revoke_capability(
        &self,
        context: RequestContext,
        request: RevokeCapabilityRequest,
    ) -> ServiceFuture<'_, RevokeCapabilityResult> {
        match self
            .route
            .try_acquire_cutover_permit(ServiceOperationV1::RevokeCapability.cutover_hold_class())
        {
            None => {
                let Some(service) = self.admit(ServiceOperationV1::RevokeCapability) else {
                    return unavailable();
                };
                Box::pin(async move { service.revoke_capability(context, request).await })
            }
            Some(CutoverPermitAttempt::Immediate(guard)) => {
                let Some(service) = self.admit(ServiceOperationV1::RevokeCapability) else {
                    drop(guard);
                    return unavailable();
                };
                Box::pin(async move {
                    let _guard = guard;
                    service.revoke_capability(context, request).await
                })
            }
            Some(CutoverPermitAttempt::Rejected(err)) => Box::pin(async move { Err(err.into()) }),
            Some(CutoverPermitAttempt::Parked(parked_fut)) => {
                let route = Arc::clone(&self.route);
                Box::pin(async move {
                    let _guard =
                        park_within_deadline(parked_fut, context.control().deadline()).await?;
                    let Some(service) =
                        route.admit_authenticated(ServiceOperationV1::RevokeCapability)
                    else {
                        return Err(PublicError::storage_unavailable().into());
                    };
                    service.revoke_capability(context, request).await
                })
            }
        }
    }

    fn list_pending_outbox_deliveries(
        &self,
        context: RequestContext,
        request: ListPendingOutboxDeliveriesRequest,
    ) -> ServiceFuture<'_, ListPendingOutboxDeliveriesResult> {
        match self.route.try_acquire_cutover_permit(
            ServiceOperationV1::ListPendingOutboxDeliveries.cutover_hold_class(),
        ) {
            None => {
                let Some(service) = self.admit(ServiceOperationV1::ListPendingOutboxDeliveries)
                else {
                    return unavailable();
                };
                Box::pin(async move {
                    service
                        .list_pending_outbox_deliveries(context, request)
                        .await
                })
            }
            Some(CutoverPermitAttempt::Immediate(guard)) => {
                let Some(service) = self.admit(ServiceOperationV1::ListPendingOutboxDeliveries)
                else {
                    drop(guard);
                    return unavailable();
                };
                Box::pin(async move {
                    let _guard = guard;
                    service
                        .list_pending_outbox_deliveries(context, request)
                        .await
                })
            }
            Some(CutoverPermitAttempt::Rejected(err)) => Box::pin(async move { Err(err.into()) }),
            Some(CutoverPermitAttempt::Parked(parked_fut)) => {
                let route = Arc::clone(&self.route);
                Box::pin(async move {
                    let _guard =
                        park_within_deadline(parked_fut, context.control().deadline()).await?;
                    let Some(service) =
                        route.admit_authenticated(ServiceOperationV1::ListPendingOutboxDeliveries)
                    else {
                        return Err(PublicError::storage_unavailable().into());
                    };
                    service
                        .list_pending_outbox_deliveries(context, request)
                        .await
                })
            }
        }
    }
}

impl OfflineMaintenanceApplication for LifecycleApplicationService {
    fn create_offline_backup(
        &self,
        context: RequestContext,
        request: CreateOfflineBackupRequest,
    ) -> ServiceFuture<'_, OfflineMaintenanceStartResult> {
        let Some(service) = self
            .route
            .admit_offline_maintenance(GrpcOfflineMaintenanceOperation::CreateBackup)
        else {
            return unavailable();
        };
        Box::pin(async move { service.create_offline_backup(context, request).await })
    }

    fn restore_offline_backup(
        &self,
        invocation: RestoreOfflineBackupInvocation,
    ) -> ServiceFuture<'_, OfflineMaintenanceStartResult> {
        let operation_id = invocation.operation_id();
        let input_hash = invocation.input_hash();
        let Some(service) =
            self.route
                .admit_offline_maintenance(GrpcOfflineMaintenanceOperation::RestoreBackup {
                    operation_id,
                    input_hash,
                })
        else {
            return unavailable();
        };
        Box::pin(async move { service.restore_offline_backup(invocation).await })
    }

    fn restore_archived_backup(
        &self,
        invocation: riffdb_service::RestoreArchivedBackupInvocation,
    ) -> ServiceFuture<'_, OfflineMaintenanceStartResult> {
        let Some(service) =
            self.route
                .admit_offline_maintenance(GrpcOfflineMaintenanceOperation::RestoreBackup {
                    operation_id: invocation.operation_id(),
                    input_hash: invocation.input_hash(),
                })
        else {
            return unavailable();
        };
        Box::pin(async move { service.restore_archived_backup(invocation).await })
    }

    fn retire_offline_backup(
        &self,
        context: RequestContext,
        request: riffdb_service::RetireOfflineBackupRequest,
    ) -> ServiceFuture<'_, OfflineMaintenanceStartResult> {
        let Some(service) = self
            .route
            .admit_offline_maintenance(GrpcOfflineMaintenanceOperation::RetireBackup)
        else {
            return unavailable();
        };
        Box::pin(async move { service.retire_offline_backup(context, request).await })
    }

    fn start_offline_storage_scrub(
        &self,
        context: RequestContext,
        request: riffdb_service::StartOfflineStorageScrubRequest,
    ) -> ServiceFuture<'_, OfflineMaintenanceStartResult> {
        let Some(service) = self
            .route
            .admit_offline_maintenance(GrpcOfflineMaintenanceOperation::StorageScrub)
        else {
            return unavailable();
        };
        Box::pin(async move { service.start_offline_storage_scrub(context, request).await })
    }

    fn get_offline_maintenance_operation(
        &self,
        context: RequestContext,
        request: GetOfflineMaintenanceOperationRequest,
    ) -> ServiceFuture<'_, GetOfflineMaintenanceOperationResult> {
        let Some(service) = self
            .route
            .admit_offline_maintenance(GrpcOfflineMaintenanceOperation::GetOperation)
        else {
            return unavailable();
        };
        Box::pin(async move {
            service
                .get_offline_maintenance_operation(context, request)
                .await
        })
    }
}

delegate_operation! {
    DiscoveryApplication {
        discover_command_tools(
            context: RequestContext,
            request: DiscoverCommandToolsRequest
        ) -> DiscoverCommandToolsResult => DiscoverCommandTools;
        discover_resources(
            context: RequestContext,
            request: DiscoverResourcesRequest
        ) -> DiscoverResourcesResult => DiscoverResources;
        get_reactive_wakeup(
            context: RequestContext
        ) -> GetReactiveWakeupResult => GetReactiveWakeup;
    }
}

delegate_operation! {
    SymbolicQueryApplication {
        describe_symbolic_contract(
            context: RequestContext,
            request: SymbolicContractSelector
        ) -> DescribeSymbolicContractResult => DescribeContract;
        get_application_catalog(
            context: RequestContext,
            request: ApplicationCatalogRequest
        ) -> ApplicationCatalogResult => DescribeContract;
        check_symbolic_query(
            context: RequestContext,
            request: CompileSymbolicQueryRequest
        ) -> CheckSymbolicQueryResult => CheckQuery;
        explain_symbolic_query(
            context: RequestContext,
            request: CompileSymbolicQueryRequest
        ) -> ExplainSymbolicQueryResult => ExplainQuery;
        execute_symbolic_query(
            context: RequestContext,
            request: ExecuteSymbolicQueryRequest
        ) -> ExecuteSymbolicQueryResult => ExecuteQuery;
        deploy_query_module(
            context: RequestContext,
            request: DeployQueryModuleRequest
        ) -> DeployQueryModuleResult => DeployQueryModule;
        deploy_reactive_module(
            context: RequestContext,
            request: DeployReactiveModuleRequest
        ) -> DeployReactiveModuleResult => DeployReactiveModule;
        get_query_module(
            context: RequestContext,
            request: GetQueryModuleRequest
        ) -> Option<QueryModuleInspection> => ExplainQuery;
        explain_named_symbolic_query(
            context: RequestContext,
            request: NamedSymbolicQueryRequest
        ) -> ExplainSymbolicQueryResult => ExplainQuery;
        execute_named_symbolic_query(
            context: RequestContext,
            request: NamedSymbolicQueryRequest
        ) -> ExecuteSymbolicQueryResult => ExecuteQuery;
    }
}

delegate_operation! {
    ProjectedQueryApplication {
        execute_projected_query(
            context: RequestContext,
            request: ExecuteProjectedQueryRequest
        ) -> ExecuteProjectedQueryResult => ExecuteProjectedQuery;
    }
}

delegate_operation! {
    LiveNamedQueryApplication {
        watch_live_named_query(
            context: RequestContext,
            request: WatchLiveNamedQueryRequest
        ) -> WatchLiveNamedQueryResult => WatchNamedQuery;
    }
}

/// Activated application service wrapper that preserves historical idempotent
/// command replay when an explicit `--expected-version` matches the durable
/// admission record's committed contract version after an additive deploy, and
/// enforces deployment-configured semi-synchronous quorum commit durability.
pub(crate) struct ProductionApplicationService {
    service: Arc<dyn riffdb_service::ApplicationService>,
    storage: SharedRedbOperationalPorts,
    idempotency_digests: Arc<dyn IdempotencyDigestProvider>,
    database_id: DatabaseId,
    environment: Environment,
    /// The configured mode and K, which govern release only without a
    /// control plane.
    commit_acknowledgement: crate::config::CommitAcknowledgementMode,
    /// Under a control plane, the replicated policy of the applied
    /// designation at the epoch a request was admitted at: its mode and K
    /// govern that request's release, never the configuration's (ADR-0387
    /// decision 9, annex 4.8); `None` without one.
    designation_policy: Option<crate::control_plane_host::DesignationPolicy>,
    /// How long a quorum release waits when the designation's policy asks
    /// for quorum acknowledgement.
    quorum_timeout: std::time::Duration,
    follower_ack_receiver: Option<tokio::sync::watch::Receiver<u64>>,
    /// The follower points this primary process counted in memory, the only
    /// acknowledgements a quorum release counts (`ADR-0413` Amendment 1
    /// decisions 1 and 2); `None` without a replication source, when no
    /// quorum release is possible.
    acknowledged_points: Option<Arc<crate::replication_source::AcknowledgedPoints>>,
    /// The voter configurations acknowledgements count over: the control
    /// plane's applied configurations, read at each check, each counted on
    /// its own (ADR-0408 decision 4); `None` without a control plane, when
    /// every registration counts.
    quorum_voters: Option<crate::control_plane_host::QuorumConfigurations>,
    /// Admission and release bound to the control plane (ADR-0387
    /// decision 5); `None` without one.
    control: Option<Arc<riffdb_commit::ControlAdmission>>,
    /// The batched read-index release gate a local-acknowledgement release
    /// waits on (ADR-0387 decision 7); `None` without a control plane.
    gate: Option<Arc<riffdb_commit::ControlReleaseGate>>,
    migration: Option<Arc<dyn ContractMigrationApplication>>,
    reimport: Option<Arc<dyn ApplicationReimportApplication>>,
}

impl ProductionApplicationService {
    pub(crate) fn new(
        service: Arc<dyn riffdb_service::ApplicationService>,
        storage: SharedRedbOperationalPorts,
        idempotency_digests: Arc<dyn IdempotencyDigestProvider>,
        database_id: DatabaseId,
        environment: Environment,
    ) -> Self {
        Self {
            service,
            storage,
            idempotency_digests,
            database_id,
            environment,
            commit_acknowledgement: crate::config::CommitAcknowledgementMode::Local,
            designation_policy: None,
            quorum_timeout: std::time::Duration::from_millis(5_000),
            follower_ack_receiver: None,
            acknowledged_points: None,
            quorum_voters: None,
            control: None,
            gate: None,
            migration: None,
            reimport: None,
        }
    }

    pub(crate) fn with_migration(
        mut self,
        migration: Arc<dyn ContractMigrationApplication>,
    ) -> Self {
        self.migration = Some(migration);
        self
    }

    pub(crate) fn with_reimport(
        mut self,
        reimport: Arc<dyn ApplicationReimportApplication>,
    ) -> Self {
        self.reimport = Some(reimport);
        self
    }

    pub(crate) fn with_commit_quorum(
        mut self,
        commit_acknowledgement: crate::config::CommitAcknowledgementMode,
        follower_ack_receiver: Option<tokio::sync::watch::Receiver<u64>>,
    ) -> Self {
        self.commit_acknowledgement = commit_acknowledgement;
        self.follower_ack_receiver = follower_ack_receiver;
        self
    }

    /// Binds the points release counts (`ADR-0413` Amendment 1 decision 1).
    pub(crate) fn with_acknowledged_points(
        mut self,
        acknowledged_points: Option<Arc<crate::replication_source::AcknowledgedPoints>>,
    ) -> Self {
        self.acknowledged_points = acknowledged_points;
        self
    }

    /// Under a control plane, releases count by the policy of the applied
    /// designation at each request's admitted epoch, waiting at most
    /// `quorum_timeout` for quorum acknowledgement.
    pub(crate) fn with_designation_policy(
        mut self,
        designation_policy: Option<crate::control_plane_host::DesignationPolicy>,
        quorum_timeout: std::time::Duration,
    ) -> Self {
        self.designation_policy = designation_policy;
        self.quorum_timeout = quorum_timeout;
        self
    }

    /// The mode and K a request admitted under `admission` is released by:
    /// without a control plane the configured ones; with one, the policy of
    /// this node's applied designation at the admitted epoch. `None` when
    /// that policy cannot be read, so the release fails closed.
    fn release_mode(
        &self,
        admission: Admission,
    ) -> Option<crate::config::CommitAcknowledgementMode> {
        use riffdb_storage_api::control_store::ControlAcknowledgementModeV1 as Mode;
        let Some(policy) = &self.designation_policy else {
            return Some(self.commit_acknowledgement);
        };
        let policy = policy(admission?.epoch())?;
        match policy.mode {
            Mode::Local => Some(crate::config::CommitAcknowledgementMode::Local),
            Mode::Quorum => Some(crate::config::CommitAcknowledgementMode::Quorum {
                required_followers: std::num::NonZeroU32::new(policy.acknowledgement_count)?,
                timeout: self.quorum_timeout,
            }),
        }
    }

    pub(crate) fn with_quorum_voters(
        mut self,
        quorum_voters: Option<crate::control_plane_host::QuorumConfigurations>,
    ) -> Self {
        self.quorum_voters = quorum_voters;
        self
    }

    /// The voters of every configuration now, in hold order, or `None` when
    /// every registration counts.
    fn voters(&self) -> Option<Vec<riffdb_storage_api::ReplicationSourceHoldIdV1>> {
        self.quorum_voters.as_ref().map(|configurations| {
            configurations()
                .into_iter()
                .flat_map(|configuration| configuration.holds)
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .collect()
        })
    }

    /// Whether `holds` is true of every counted configuration's progress for
    /// the follower acknowledgements that configuration needs, `k` being
    /// the designation's count. A release needs K + 1 holders among each
    /// configuration's voters, the primary counting only where it is one
    /// (ADR-0408 decision 4); with no configuration known it fails closed.
    /// Without a control plane one population counts, the primary included.
    /// Only the points this primary process counted in memory under its
    /// current epoch rank; a persisted hold never counts (`ADR-0413`
    /// Amendment 1 decisions 1 and 2). With no points source nothing holds.
    fn quorum_holds(
        &self,
        k: std::num::NonZeroU32,
        mut holds: impl FnMut(
            &riffdb_storage_api::ReplicationSourceProgressV3,
            std::num::NonZeroU32,
        ) -> Result<bool, PublicError>,
    ) -> Result<bool, PublicError> {
        let shared = self.storage.shared_read_ports();
        let Some(points) = self.acknowledged_points.as_ref() else {
            return Ok(false);
        };
        let counted = points.counted();
        let Some(configurations) = self.quorum_voters.as_ref() else {
            let progress = shared
                .observe_replication_source_release_progress_v3(None, &counted)
                .map_err(|_| PublicError::outcome_unknown())?;
            return holds(&progress, k);
        };
        let configurations = configurations();
        if configurations.is_empty() {
            return Ok(false);
        }
        for configuration in configurations {
            let progress = shared
                .observe_replication_source_release_progress_v3(
                    Some(&configuration.holds),
                    &counted,
                )
                .map_err(|_| PublicError::outcome_unknown())?;
            if !holds(&progress, configuration.required_acknowledgements(k))? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Binds admission and release to the control plane: its admission and
    /// the release gate its local-acknowledgement releases and linearizable
    /// reads wait on, given together so neither exists without the other
    /// (ADR-0387 decisions 5 and 7). `None` without a control plane.
    pub(crate) fn with_control_admission(
        mut self,
        control: Option<(
            Arc<riffdb_commit::ControlAdmission>,
            Arc<riffdb_commit::ControlReleaseGate>,
        )>,
    ) -> Self {
        let (control, gate) = control.unzip();
        self.control = control;
        self.gate = gate;
        self
    }

    /// Releases a locally acknowledged durable result admitted under
    /// `admission`: the decision 5 check, then, under a control plane, one
    /// shared read-index round called after the write is durable and the
    /// check again (ADR-0387 decision 7, CPC-020). False means the outcome
    /// is unknown.
    async fn locally_released(&self, admission: Admission) -> bool {
        if !self.control_released(admission) {
            return false;
        }
        match (&self.control, &self.gate, admission) {
            (None, _, _) => true,
            (Some(control), Some(gate), Some(admitted)) => {
                gate.release(control, admitted).await.is_ok()
            }
            _ => false,
        }
    }

    /// Admits one request: `Some` with its admission when it may start,
    /// `None` when the control plane refuses it. Without a control plane every
    /// request is admitted.
    fn control_admit(&self) -> Option<Admission> {
        match &self.control {
            None => Some(None),
            Some(control) => control.admit().ok().map(Some),
        }
    }

    /// Whether a request admitted under `admission` may be released now,
    /// after its write is durable or its read's snapshot is taken.
    fn control_released(&self, admission: Admission) -> bool {
        match (&self.control, admission) {
            (None, _) => true,
            (Some(control), Some(admitted)) => control.release(admitted).is_ok(),
            (Some(_), None) => false,
        }
    }

    /// A read admitted under `admission`, answered only if the release check
    /// still holds once its snapshot is taken; otherwise it is unavailable.
    fn released_read<'a, T: Send + 'a>(
        &'a self,
        admission: Admission,
        read: ServiceFuture<'a, T>,
    ) -> ServiceFuture<'a, T> {
        if self.control.is_none() {
            return read;
        }
        Box::pin(async move {
            let result = read.await?;
            if !self.control_released(admission) {
                return Err(PublicError::storage_unavailable().into());
            }
            Ok(result)
        })
    }

    /// A linearizable read admitted under `admission` (U10): answered only
    /// once its snapshot is taken, the release check holds, and one shared
    /// read-index round called after the snapshot confirms it; otherwise it
    /// is unavailable (CPC-020). `snapshot_head` names the application head
    /// of the snapshot the answer was read from: `None` when it is unknown,
    /// `Some(None)` when that snapshot holds no application commit.
    fn linearizable_read<'a, T: Send + 'a>(
        &'a self,
        admission: Admission,
        snapshot_head: impl FnOnce(&T) -> Option<Option<riffdb_types::CommitSequence>> + Send + 'a,
        read: ServiceFuture<'a, T>,
    ) -> ServiceFuture<'a, T> {
        if self.control.is_none() {
            return read;
        }
        Box::pin(async move {
            let result = read.await?;
            // Under quorum acknowledgement a linearizable read observes only
            // committed state, as Raft's ReadIndex serves at the commit
            // index: the head of the snapshot it answers from must be
            // quorum-acknowledged within the quorum timeout, else the read
            // is unavailable (annex 4.9). A write durable here but not yet
            // acknowledged is never shown, and a write committed after the
            // snapshot never delays it. A read whose head is unknown waits
            // for the current durable tail, which bounds it.
            if self.quorum_acknowledged(admission) {
                let waited = match snapshot_head(&result) {
                    Some(None) => Ok(()),
                    Some(Some(head)) => self.wait_for_commit_quorum(admission, head).await,
                    None => self.wait_for_current_changelog_quorum(admission).await,
                };
                if waited.is_err() {
                    return Err(PublicError::storage_unavailable().into());
                }
            }
            if !self.locally_released(admission).await {
                return Err(PublicError::storage_unavailable().into());
            }
            Ok(result)
        })
    }

    /// Whether a request admitted under `admission` is released under quorum
    /// acknowledgement. A policy that cannot be read counts as quorum, whose
    /// wait then fails closed.
    fn quorum_acknowledged(&self, admission: Admission) -> bool {
        !matches!(
            self.release_mode(admission),
            Some(crate::config::CommitAcknowledgementMode::Local)
        )
    }

    /// Releases a command outcome lookup (U10). A found outcome is a durable
    /// result, released as its commit is. Any other answer says what the
    /// current committed state does not hold, so it is a linearizable read:
    /// answered only after one shared read-index round, else unavailable,
    /// and a deposed primary never answers an absence its successor
    /// contradicts.
    async fn released_outcome_lookup(
        &self,
        admission: Admission,
        result: &ResolveCommandOutcomeResult,
    ) -> Result<(), PublicError> {
        if let ResolveCommandOutcomeResult::Found(recovered) = result {
            return self
                .wait_for_commit_quorum(admission, recovered.commit_sequence())
                .await;
        }
        if self.locally_released(admission).await {
            Ok(())
        } else {
            Err(PublicError::storage_unavailable())
        }
    }

    /// Admits one follower retirement and runs `commit`: refused before
    /// committing, then held for the acknowledgement quorum (`D-09`).
    fn gated_retire<'a, T: Send + 'a>(
        &'a self,
        commit: impl FnOnce() -> ServiceFuture<'a, T> + Send + 'a,
    ) -> ServiceFuture<'a, T> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = commit().await?;
            self.wait_for_current_changelog_quorum(admission).await?;
            Ok(result)
        })
    }

    /// Releases a durable command outcome admitted under `admission`: only
    /// while the control plane still admits at its epoch, read after the
    /// write is durable, and, under quorum acknowledgement, once the quorum
    /// holds it. Otherwise the outcome is unknown (CPC-005).
    async fn wait_for_commit_quorum(
        &self,
        admission: Admission,
        commit_sequence: riffdb_types::CommitSequence,
    ) -> Result<(), PublicError> {
        if !self.control_released(admission) {
            return Err(PublicError::outcome_unknown());
        }
        let crate::config::CommitAcknowledgementMode::Quorum {
            required_followers,
            timeout,
        } = self
            .release_mode(admission)
            .ok_or_else(PublicError::outcome_unknown)?
        else {
            return if self.locally_released(admission).await {
                Ok(())
            } else {
                Err(PublicError::outcome_unknown())
            };
        };
        let Some(ref ack_receiver) = self.follower_ack_receiver else {
            return Err(PublicError::outcome_unknown());
        };
        let mut rx = ack_receiver.clone();
        riffdb_commit::seam_ports::timeout(timeout, async move {
            loop {
                if !self.control_released(admission) {
                    return Err(PublicError::outcome_unknown());
                }
                let _ = rx.borrow_and_update();
                if self.quorum_holds(required_followers, |progress, required| {
                    Ok(progress
                        .has_quorum_acknowledged_application_commit(commit_sequence, required))
                })? {
                    return Ok(());
                }
                rx.changed()
                    .await
                    .map_err(|_| PublicError::outcome_unknown())?;
            }
        })
        .await
        .map_err(|_| PublicError::outcome_unknown())?
    }

    /// Waits for quorum acknowledgement of the store's current durable changelog
    /// tail sequence (covering administration, saga, deployment, migration,
    /// reimport, and consumer mutations under `CommitAcknowledgementMode::Quorum`, M-5).
    async fn wait_for_current_changelog_quorum(
        &self,
        admission: Admission,
    ) -> Result<(), PublicError> {
        if !self.control_released(admission) {
            return Err(PublicError::outcome_unknown());
        }
        let crate::config::CommitAcknowledgementMode::Quorum {
            required_followers,
            timeout,
        } = self
            .release_mode(admission)
            .ok_or_else(PublicError::outcome_unknown)?
        else {
            return if self.locally_released(admission).await {
                Ok(())
            } else {
                Err(PublicError::outcome_unknown())
            };
        };
        let Some(ref ack_receiver) = self.follower_ack_receiver else {
            return Err(PublicError::outcome_unknown());
        };
        let shared = self.storage.shared_read_ports();
        let target_point = shared
            .observe_replication_source_progress_v3()
            .map_err(|_| PublicError::outcome_unknown())?
            .history()
            .tail();
        let acknowledged = |progress: &riffdb_storage_api::ReplicationSourceProgressV3,
                            required| {
            shared
                .has_quorum_acknowledged_changelog_point_v3(progress, target_point, required)
                .map_err(|_| PublicError::outcome_unknown())
        };
        if self.quorum_holds(required_followers, &acknowledged)? {
            return Ok(());
        }
        let mut rx = ack_receiver.clone();
        riffdb_commit::seam_ports::timeout(timeout, async move {
            loop {
                if !self.control_released(admission) {
                    return Err(PublicError::outcome_unknown());
                }
                let _ = rx.borrow_and_update();
                if self.quorum_holds(required_followers, &acknowledged)? {
                    return Ok(());
                }
                rx.changed()
                    .await
                    .map_err(|_| PublicError::outcome_unknown())?;
            }
        })
        .await
        .map_err(|_| PublicError::outcome_unknown())?
    }

    fn normalize_historical_replay_request(
        &self,
        context: &RequestContext,
        request: ExecuteCommandRequest,
    ) -> ExecuteCommandRequest {
        normalize_historical_replay_request_for_principal(
            &self.storage,
            self.idempotency_digests.as_ref(),
            self.database_id,
            &self.environment,
            context.principal().principal_id(),
            request,
        )
    }
}

fn normalize_historical_replay_request_for_principal(
    storage: &SharedRedbOperationalPorts,
    idempotency_digests: &dyn IdempotencyDigestProvider,
    database_id: DatabaseId,
    environment: &Environment,
    principal_id: &riffdb_types::ActorId,
    request: ExecuteCommandRequest,
) -> ExecuteCommandRequest {
    let Some(expected_version) = request.expected_contract_version() else {
        return request;
    };
    let Ok(Some(pointer)) = CatalogRepository::read_active_catalog(storage) else {
        return request;
    };
    if pointer.contract_version() == expected_version {
        return request;
    }
    let Ok(Some(stored_bundle)) =
        CatalogRepository::read_contract_bundle(storage, pointer.lineage(), expected_version)
    else {
        return request;
    };
    let Ok(bundle) = ValidatedContractBundle::from_stored(&stored_bundle) else {
        return request;
    };
    let Some(plan) = bundle
        .bundle()
        .commands()
        .iter()
        .find(|plan| !plan.is_reimport() && plan.name() == request.command().as_str())
        .filter(|plan| plan.execution_class() == ExecutionClass::IdempotentMutation)
    else {
        return request;
    };
    let Some(caller_key) = extract_historical_replay_idempotency_key(plan, request.input()) else {
        return request;
    };
    let scope = CommandIdempotencyScopeV1::new(
        database_id,
        environment.clone(),
        TenantScope::Global,
        principal_id.clone(),
        pointer.lineage().clone(),
        plan.command_id(),
    );
    let Ok(prepared_lookup) = prepare_idempotency_lookup(&scope, &caller_key, idempotency_digests)
    else {
        return request;
    };
    let candidates = prepared_lookup.lookup_candidates().clone();
    let Ok(AdmissionLookupResultV1::Found(state)) =
        AdmissionRepository::lookup_admission(storage, candidates.clone())
    else {
        return request;
    };
    if !candidates.contains(state.identity()) {
        return request;
    }
    let admitted_version = match state.as_ref() {
        StoredAdmissionStateV1::Pending(pending) => pending.plan().contract_version(),
        StoredAdmissionStateV1::StoredOutcome(outcome) => outcome.plan().contract_version(),
        StoredAdmissionStateV1::ExecutionFailed(failure) => {
            failure.pending().plan().contract_version()
        }
    };
    if admitted_version != expected_version {
        return request;
    }
    ExecuteCommandRequest::new(
        request.command().clone(),
        Some(pointer.contract_version()),
        request.input().clone(),
    )
    .unwrap_or(request)
}

impl fmt::Debug for ProductionApplicationService {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ProductionApplicationService([CAPABILITY])")
    }
}

fn extract_historical_replay_idempotency_key(
    plan: &CommandPlan,
    submitted: &SubmittedRecord,
) -> Option<IdempotencyKey> {
    let target = plan.idempotency_input()?;
    let declared = plan.input().record().field(target)?;
    let mut candidate = None;
    for field in submitted.fields() {
        let matches = match field.identity() {
            SubmittedFieldIdentity::Id(id) => *id == target,
            SubmittedFieldIdentity::Name(name) => name.as_str() == declared.name(),
            SubmittedFieldIdentity::IdAndName { id, name } => {
                *id == target && name.as_str() == declared.name()
            }
        };
        if matches {
            if candidate.is_some() {
                return None;
            }
            candidate = Some(field.value());
        }
    }
    let raw = match candidate? {
        SubmittedValue::String(value) => value.as_str().to_owned(),
        SubmittedValue::Uuid(bytes) => format!(
            "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
            bytes[0],
            bytes[1],
            bytes[2],
            bytes[3],
            bytes[4],
            bytes[5],
            bytes[6],
            bytes[7],
            bytes[8],
            bytes[9],
            bytes[10],
            bytes[11],
            bytes[12],
            bytes[13],
            bytes[14],
            bytes[15],
        ),
        _ => return None,
    };
    IdempotencyKey::new(raw).ok()
}

/// The application head an `AdmissionHead` symbolic query answered at.
fn symbolic_snapshot_head(
    result: &ExecuteSymbolicQueryResult,
) -> Option<Option<riffdb_types::CommitSequence>> {
    Some(riffdb_types::CommitSequence::new(result.application_head()))
}

/// The U10 inventory (ADR-0387 annex 4.9: "a result the primary answers as
/// its current committed state with no frontier or token bounding it ...
/// including a read-only command's outcome"). Under a control plane these
/// wait on the batched read-index gate after their snapshot:
///
/// - the delegated direct reads marked `@linearizable`, `get_entity` and
///   `scan_index`;
/// - a `ReadOnlyExecuted` command outcome, under either acknowledgement mode
///   (`execute_command`);
/// - an outcome lookup that finds no outcome (`resolve_command_outcome`,
///   `recover_command_outcome`); a found outcome is a durable result,
///   released as its commit is;
/// - a symbolic or named query with `AdmissionHead` consistency.
///
/// Projection queries carry a `Causal`, `Bounded` or `Available` policy, and
/// symbolic queries without `AdmissionHead` and live named query watches
/// answer from a published snapshot and report its frontier; the annex scope excludes both ("they
/// need no confirmation"). Commit-log, event and provenance reads are
/// addressed by sequence or cursor and return their position; contract,
/// installation, module, catalog, projection-status and vector-state reads
/// are administrative metadata that ADR-0337 and ADR-0358 never call
/// linearizable. None of those wait on the gate.
macro_rules! delegate_direct_operation {
    (
        $trait_name:ident {
            $(
                $(@$kind:ident)? $method:ident(
                    $($arg_name:ident: $arg_type:ty),* $(,)?
                ) -> $result_type:ty;
            )*
        }
    ) => {
        impl $trait_name for ProductionApplicationService {
            $(
                delegate_direct_operation!(
                    @method $($kind)? $method($($arg_name: $arg_type),*) -> $result_type
                );
            )*
        }
    };
    (
        @method linearizable $method:ident(
            $context:ident: $context_type:ty, $request:ident: $request_type:ty
        ) -> $result_type:ty
    ) => {
        fn $method(
            &self,
            $context: $context_type,
            $request: $request_type,
        ) -> ServiceFuture<'_, $result_type> {
            let Some(admission) = self.control_admit() else {
                return unavailable();
            };
            // The read records the application head of the snapshot it
            // answers from, so a quorum wait covers exactly that head.
            let probe = Arc::new(riffdb_service::SnapshotHeadProbe::new());
            let future = self
                .service
                .$method($context.with_snapshot_head_probe(Arc::clone(&probe)), $request);
            self.linearizable_read(admission, move |_| probe.observed(), future)
        }
    };
    (
        @method $method:ident(
            $($arg_name:ident: $arg_type:ty),*
        ) -> $result_type:ty
    ) => {
        fn $method(
            &self,
            $($arg_name: $arg_type),*
        ) -> ServiceFuture<'_, $result_type> {
            let Some(admission) = self.control_admit() else {
                return unavailable();
            };
            self.released_read(admission, self.service.$method($($arg_name),*))
        }
    };
}

impl ContractApplication for ProductionApplicationService {
    fn validate_contract(
        &self,
        context: RequestContext,
        request: ValidateContractRequest,
    ) -> ServiceFuture<'_, ContractValidationResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        self.released_read(admission, self.service.validate_contract(context, request))
    }

    fn explain_command(
        &self,
        context: RequestContext,
        request: ExplainCommandRequest,
    ) -> ServiceFuture<'_, ExplainCommandResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        self.released_read(admission, self.service.explain_command(context, request))
    }

    fn deploy_contract(
        &self,
        context: RequestContext,
        request: DeployContractRequest,
    ) -> ServiceFuture<'_, DeployContractResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = self.service.deploy_contract(context, request).await?;
            self.wait_for_current_changelog_quorum(admission).await?;
            Ok(result)
        })
    }

    fn get_active_contract(
        &self,
        context: RequestContext,
        request: GetActiveContractRequest,
    ) -> ServiceFuture<'_, GetActiveContractResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        self.released_read(
            admission,
            self.service.get_active_contract(context, request),
        )
    }

    fn get_contract_version(
        &self,
        context: RequestContext,
        request: GetContractVersionRequest,
    ) -> ServiceFuture<'_, GetContractVersionResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        self.released_read(
            admission,
            self.service.get_contract_version(context, request),
        )
    }
}

impl ApplicationInstallationApplication for ProductionApplicationService {
    fn start_application_installation(
        &self,
        context: RequestContext,
        request: StartApplicationInstallationRequest,
    ) -> ServiceFuture<'_, ApplicationInstallationOperationResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = self
                .service
                .start_application_installation(context, request)
                .await?;
            self.wait_for_current_changelog_quorum(admission).await?;
            Ok(result)
        })
    }

    fn get_application_installation(
        &self,
        context: RequestContext,
        request: GetApplicationInstallationRequest,
    ) -> ServiceFuture<'_, GetApplicationInstallationResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        self.released_read(
            admission,
            self.service.get_application_installation(context, request),
        )
    }
}

impl CommandApplication for ProductionApplicationService {
    fn execute_command(
        &self,
        context: RequestContext,
        request: ExecuteCommandRequest,
    ) -> ServiceFuture<'_, ExecuteCommandResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        let request = self.normalize_historical_replay_request(&context, request);
        Box::pin(async move {
            let result = self.service.execute_command(context, request).await?;
            match result {
                ExecuteCommandResult::Journaled(ref journaled) => {
                    self.wait_for_commit_quorum(admission, journaled.commit_sequence())
                        .await?;
                }
                ExecuteCommandResult::ReadOnlyExecuted(_) => {
                    // Inline sagas return `ReadOnlyExecuted` after mutating
                    // authoritative saga state and child steps (M-5).
                    self.wait_for_current_changelog_quorum(admission).await?;
                    // A read-only outcome is a linearizable read (U10): under
                    // quorum acknowledgement an already acknowledged head
                    // needs no new acknowledgement, so it takes its own round;
                    // under local acknowledgement the release above took it.
                    if self.quorum_acknowledged(admission)
                        && !self.locally_released(admission).await
                    {
                        return Err(PublicError::outcome_unknown().into());
                    }
                }
            }
            Ok(result)
        })
    }

    fn resolve_command_outcome(
        &self,
        context: RequestContext,
        request: ResolveCommandOutcomeRequest,
    ) -> ServiceFuture<'_, ResolveCommandOutcomeResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = self
                .service
                .resolve_command_outcome(context, request)
                .await?;
            self.released_outcome_lookup(admission, &result).await?;
            Ok(result)
        })
    }

    fn recover_command_outcome(
        &self,
        context: RequestContext,
        request: ExecuteCommandRequest,
    ) -> ServiceFuture<'_, ResolveCommandOutcomeResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        // The submission is prepared exactly as execution prepares it, so the
        // input compared with the stored record is the input that would run.
        let request = self.normalize_historical_replay_request(&context, request);
        Box::pin(async move {
            let result = self
                .service
                .recover_command_outcome(context, request)
                .await?;
            self.released_outcome_lookup(admission, &result).await?;
            Ok(result)
        })
    }
}

delegate_direct_operation! {
    QueryApplication {
        @linearizable get_entity(
            context: RequestContext,
            request: GetEntityRequest
        ) -> GetEntityResult;
        @linearizable scan_index(
            context: RequestContext,
            request: ScanIndexRequest
        ) -> ScanIndexResult;
        query_projection(
            context: RequestContext,
            request: QueryProjectionRequest
        ) -> QueryProjectionResult;
        get_projection_status(
            context: RequestContext,
            request: GetProjectionStatusRequest
        ) -> GetProjectionStatusResult;
        inspect_vector_state(
            context: RequestContext,
            request: InspectVectorStateRequest
        ) -> InspectVectorStateResult;
    }
}

delegate_direct_operation! {
    CommitApplication {
        get_commit(
            context: RequestContext,
            request: GetCommitRequest
        ) -> GetCommitResult;
        scan_commits(
            context: RequestContext,
            request: ScanCommitsRequest
        ) -> ScanCommitsResult;
        subscribe_to_commits(
            context: RequestContext,
            request: SubscribeToCommitsRequest
        ) -> SubscribeToCommitsResult;
        trace_provenance(
            context: RequestContext,
            request: TraceProvenanceRequest
        ) -> TraceProvenanceResult;
    }
}

delegate_direct_operation! {
    EventServiceApplication {
        describe_event(
            context: RequestContext,
            request: DescribeEventRequest
        ) -> DescribeEventResult;
        replay_events(
            context: RequestContext,
            request: ReplayEventsRequest
        ) -> ReplayEventsResult;
        tail_events(
            context: RequestContext,
            request: TailEventsRequest
        ) -> TailEventsResult;
    }
}

impl EventConsumerServiceApplication for ProductionApplicationService {
    fn consume_event_stream(
        &self,
        context: RequestContext,
        request: ConsumeEventStreamRequest,
    ) -> ServiceFuture<'_, ConsumeEventStreamResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = self.service.consume_event_stream(context, request).await?;
            self.wait_for_current_changelog_quorum(admission).await?;
            Ok(result)
        })
    }

    fn acknowledge_event_stream(
        &self,
        context: RequestContext,
        request: AcknowledgeEventStreamRequest,
    ) -> ServiceFuture<'_, AcknowledgeEventStreamResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = self
                .service
                .acknowledge_event_stream(context, request)
                .await?;
            self.wait_for_current_changelog_quorum(admission).await?;
            Ok(result)
        })
    }

    fn negative_acknowledge_event_stream(
        &self,
        context: RequestContext,
        request: NegativeAcknowledgeEventStreamRequest,
    ) -> ServiceFuture<'_, EventConsumerMutationResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = self
                .service
                .negative_acknowledge_event_stream(context, request)
                .await?;
            self.wait_for_current_changelog_quorum(admission).await?;
            Ok(result)
        })
    }

    fn seek_event_stream_consumer(
        &self,
        context: RequestContext,
        request: SeekEventStreamConsumerRequest,
    ) -> ServiceFuture<'_, EventConsumerMutationResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = self
                .service
                .seek_event_stream_consumer(context, request)
                .await?;
            self.wait_for_current_changelog_quorum(admission).await?;
            Ok(result)
        })
    }

    fn retire_event_stream_consumer(
        &self,
        context: RequestContext,
        request: EventConsumerSelection,
    ) -> ServiceFuture<'_, EventConsumerMutationResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = self
                .service
                .retire_event_stream_consumer(context, request)
                .await?;
            self.wait_for_current_changelog_quorum(admission).await?;
            Ok(result)
        })
    }

    fn get_event_stream_consumer_status(
        &self,
        context: RequestContext,
        request: EventConsumerSelection,
    ) -> ServiceFuture<'_, Option<EventConsumerPublicStatus>> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        self.released_read(
            admission,
            self.service
                .get_event_stream_consumer_status(context, request),
        )
    }
}

impl ContextualSubscriptionApplication for ProductionApplicationService {
    fn consume_contextual_subscription(
        &self,
        context: RequestContext,
        request: ConsumeContextualSubscriptionRequest,
    ) -> ServiceFuture<'_, ConsumeContextualSubscriptionResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = self
                .service
                .consume_contextual_subscription(context, request)
                .await?;
            self.wait_for_current_changelog_quorum(admission).await?;
            Ok(result)
        })
    }

    fn acknowledge_contextual_subscription(
        &self,
        context: RequestContext,
        lease: EventConsumerLeaseSelection,
    ) -> ServiceFuture<'_, EventConsumerMutationResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = self
                .service
                .acknowledge_contextual_subscription(context, lease)
                .await?;
            self.wait_for_current_changelog_quorum(admission).await?;
            Ok(result)
        })
    }

    fn negative_acknowledge_contextual_subscription(
        &self,
        context: RequestContext,
        lease: EventConsumerLeaseSelection,
        retry_delay: Duration,
    ) -> ServiceFuture<'_, EventConsumerMutationResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = self
                .service
                .negative_acknowledge_contextual_subscription(context, lease, retry_delay)
                .await?;
            self.wait_for_current_changelog_quorum(admission).await?;
            Ok(result)
        })
    }

    fn get_contextual_subscription_status(
        &self,
        context: RequestContext,
        selection: EventConsumerSelection,
    ) -> ServiceFuture<'_, Option<EventConsumerPublicStatus>> {
        // A consumer's durable cursor and its absence are committed state,
        // released as `get_event_stream_consumer_status` releases them.
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        self.released_read(
            admission,
            self.service
                .get_contextual_subscription_status(context, selection),
        )
    }

    fn execute_contextual_reaction(
        &self,
        context: RequestContext,
        request: ExecuteContextualReactionRequest,
    ) -> ServiceFuture<'_, ExecuteCommandResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = self
                .service
                .execute_contextual_reaction(context, request)
                .await?;
            match result {
                ExecuteCommandResult::Journaled(ref journaled) => {
                    self.wait_for_commit_quorum(admission, journaled.commit_sequence())
                        .await?;
                }
                ExecuteCommandResult::ReadOnlyExecuted(_) => {
                    self.wait_for_current_changelog_quorum(admission).await?;
                }
            }
            Ok(result)
        })
    }
}

impl AdministrationApplication for ProductionApplicationService {
    fn get_cluster_status(
        &self,
        context: RequestContext,
        request: riffdb_service::GetClusterStatusRequest,
    ) -> ServiceFuture<'_, riffdb_service::ClusterResult> {
        // A read of the control plane's applied state, released as any
        // read is: only while this node still admits at its epoch.
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        self.released_read(admission, self.service.get_cluster_status(context, request))
    }

    fn change_cluster(
        &self,
        context: RequestContext,
        request: riffdb_service::ChangeClusterRequest,
    ) -> ServiceFuture<'static, riffdb_service::ClusterResult> {
        // A change is committed by the control plane's own log quorum before
        // it is answered (ADR-0387 decision 8); its audit rows change no
        // replicated data state, so, as for a fence, the answer is not held
        // for the changelog acknowledgement quorum.
        if self.control_admit().is_none() {
            return unavailable();
        }
        self.service.change_cluster(context, request)
    }

    fn acknowledge_promotion_receipt_loss(
        &self,
        context: RequestContext,
        request: riffdb_service::AcknowledgePromotionReceiptLossRequest,
    ) -> ServiceFuture<'_, riffdb_service::AcknowledgePromotionReceiptLossResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = self
                .service
                .acknowledge_promotion_receipt_loss(context, request)
                .await?;
            self.wait_for_current_changelog_quorum(admission).await?;
            Ok(result)
        })
    }

    fn abandon_saga(
        &self,
        context: RequestContext,
        request: riffdb_service::AbandonSagaRequest,
    ) -> ServiceFuture<'_, riffdb_service::GetSagaResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = self.service.abandon_saga(context, request).await?;
            self.wait_for_current_changelog_quorum(admission).await?;
            Ok(result)
        })
    }

    fn fence_replication_primary(
        &self,
        context: RequestContext,
        request: riffdb_service::FenceReplicationPrimaryRequest,
    ) -> ServiceFuture<'_, riffdb_service::FenceReplicationPrimaryResult> {
        // Fencing is not gated on control admission or a lease: it only
        // closes this source's admission, never widens it (ADR-0358). It is
        // not exempt from the vote: its receipt passes the store's vote fence,
        // which refuses it once this node's vote maps above its epoch, and
        // the result is not quorum-released.
        self.service.fence_replication_primary(context, request)
    }

    fn health(
        &self,
        context: HealthContext,
        request: HealthRequest,
    ) -> ServiceFuture<'_, HealthResult> {
        self.service.health(context, request)
    }

    fn statistics(
        &self,
        context: RequestContext,
        request: StatisticsRequest,
    ) -> ServiceFuture<'_, StatisticsResult> {
        self.service.statistics(context, request)
    }

    fn create_capability(
        &self,
        invocation: CreateCapabilityInvocation,
    ) -> ServiceFuture<'_, CreateCapabilityResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        let is_initial_replication_bootstrap = matches!(
            &invocation,
            CreateCapabilityInvocation::Normal { request, .. }
                if !request.requested().grant().permissions().as_slice().is_empty()
                    && request.requested().grant().permissions().as_slice().iter().all(
                        |permission| {
                            matches!(
                                permission,
                                riffdb_types::CapabilityPermissionV1::Unparameterized(
                                    riffdb_types::CapabilityPermissionKindV1::ReplicateChangelog
                                )
                            )
                        }
                    )
        );
        let (await_quorum, quorum_reachable) = match &invocation {
            CreateCapabilityInvocation::Bootstrap { .. } => (false, true),
            CreateCapabilityInvocation::Normal { .. } => match self.release_mode(admission) {
                None => return unavailable(),
                Some(crate::config::CommitAcknowledgementMode::Local) => (false, true),
                Some(crate::config::CommitAcknowledgementMode::Quorum {
                    required_followers,
                    ..
                }) => {
                    // Budget health judges a follower from the point it
                    // acknowledged to this process, so a lazily persisted
                    // hold never makes a caught-up follower unreachable
                    // (`ADR-0413` Amendment 1 decision 5).
                    let counted = self
                        .acknowledged_points
                        .as_ref()
                        .map(|points| points.counted())
                        .unwrap_or_default();
                    let Ok(progress) = self
                        .storage
                        .shared_read_ports()
                        .observe_replication_source_health_progress_v3(
                            self.voters().as_deref(),
                            &counted,
                        )
                    else {
                        return unavailable();
                    };
                    let registered_followers = progress.follower_count();
                    let live_followers =
                        registered_followers.saturating_sub(progress.degraded_followers());
                    if is_initial_replication_bootstrap && registered_followers == 0 {
                        (false, true)
                    } else {
                        (true, live_followers >= required_followers.get())
                    }
                }
            },
        };
        // Pre-check quorum reachability before committing locally so a
        // one-time secret token is never committed and dropped when quorum
        // acknowledgement cannot succeed.
        if await_quorum && !quorum_reachable {
            return unavailable();
        }
        Box::pin(async move {
            let result = self.service.create_capability(invocation).await?;
            if await_quorum {
                self.wait_for_current_changelog_quorum(admission).await?;
            } else if !self.locally_released(admission).await {
                // A locally acknowledged token is released only after the
                // read-index round (CPC-020): a deposed primary whose lease
                // clock froze never hands one out after its successor's
                // designation.
                return Err(PublicError::outcome_unknown().into());
            }
            Ok(result)
        })
    }

    fn register_follower(
        &self,
        context: RequestContext,
        request: riffdb_service::RegisterFollowerRequest,
    ) -> ServiceFuture<'_, riffdb_service::RegisterFollowerResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = self.service.register_follower(context, request).await?;
            if !self.locally_released(admission).await {
                return Err(PublicError::outcome_unknown().into());
            }
            Ok(result)
        })
    }

    fn retire_follower(
        &self,
        context: RequestContext,
        request: riffdb_service::RetireFollowerRequest,
    ) -> ServiceFuture<'_, riffdb_service::RetireFollowerResult> {
        self.gated_retire(move || self.service.retire_follower(context, request))
    }

    fn revoke_capability(
        &self,
        context: RequestContext,
        request: RevokeCapabilityRequest,
    ) -> ServiceFuture<'_, RevokeCapabilityResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = self.service.revoke_capability(context, request).await?;
            self.wait_for_current_changelog_quorum(admission).await?;
            Ok(result)
        })
    }

    fn list_pending_outbox_deliveries(
        &self,
        context: RequestContext,
        request: ListPendingOutboxDeliveriesRequest,
    ) -> ServiceFuture<'_, ListPendingOutboxDeliveriesResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        let future = self
            .service
            .list_pending_outbox_deliveries(context, request);
        self.released_read(admission, future)
    }
}

delegate_direct_operation! {
    OfflineMaintenanceApplication {
        create_offline_backup(
            context: RequestContext,
            request: CreateOfflineBackupRequest
        ) -> OfflineMaintenanceStartResult;
        restore_offline_backup(
            invocation: RestoreOfflineBackupInvocation
        ) -> OfflineMaintenanceStartResult;
        restore_archived_backup(
            invocation: riffdb_service::RestoreArchivedBackupInvocation
        ) -> OfflineMaintenanceStartResult;
        retire_offline_backup(
            context: RequestContext,
            request: riffdb_service::RetireOfflineBackupRequest
        ) -> OfflineMaintenanceStartResult;
        start_offline_storage_scrub(
            context: RequestContext,
            request: riffdb_service::StartOfflineStorageScrubRequest
        ) -> OfflineMaintenanceStartResult;
        get_offline_maintenance_operation(
            context: RequestContext,
            request: GetOfflineMaintenanceOperationRequest
        ) -> GetOfflineMaintenanceOperationResult;
    }
}

delegate_direct_operation! {
    DiscoveryApplication {
        discover_command_tools(
            context: RequestContext,
            request: DiscoverCommandToolsRequest
        ) -> DiscoverCommandToolsResult;
        discover_resources(
            context: RequestContext,
            request: DiscoverResourcesRequest
        ) -> DiscoverResourcesResult;
        get_reactive_wakeup(
            context: RequestContext
        ) -> GetReactiveWakeupResult;
    }
}

impl SymbolicQueryApplication for ProductionApplicationService {
    fn describe_symbolic_contract(
        &self,
        context: RequestContext,
        request: SymbolicContractSelector,
    ) -> ServiceFuture<'_, DescribeSymbolicContractResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        self.released_read(
            admission,
            self.service.describe_symbolic_contract(context, request),
        )
    }

    fn get_application_catalog(
        &self,
        context: RequestContext,
        request: ApplicationCatalogRequest,
    ) -> ServiceFuture<'_, ApplicationCatalogResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        self.released_read(
            admission,
            self.service.get_application_catalog(context, request),
        )
    }

    fn check_symbolic_query(
        &self,
        context: RequestContext,
        request: CompileSymbolicQueryRequest,
    ) -> ServiceFuture<'_, CheckSymbolicQueryResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        self.released_read(
            admission,
            self.service.check_symbolic_query(context, request),
        )
    }

    fn explain_symbolic_query(
        &self,
        context: RequestContext,
        request: CompileSymbolicQueryRequest,
    ) -> ServiceFuture<'_, ExplainSymbolicQueryResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        self.released_read(
            admission,
            self.service.explain_symbolic_query(context, request),
        )
    }

    fn execute_symbolic_query(
        &self,
        context: RequestContext,
        request: ExecuteSymbolicQueryRequest,
    ) -> ServiceFuture<'_, ExecuteSymbolicQueryResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        // `AdmissionHead` captures the authoritative head after admission:
        // a linearizable read (U10). Without it the query answers from a
        // published snapshot bounded by its frontier and never waits.
        let current =
            request.consistency() == Some(riffdb_service::QueryConsistencyV1::AdmissionHead);
        let read = self.service.execute_symbolic_query(context, request);
        if current {
            self.linearizable_read(admission, symbolic_snapshot_head, read)
        } else {
            self.released_read(admission, read)
        }
    }

    fn deploy_query_module(
        &self,
        context: RequestContext,
        request: DeployQueryModuleRequest,
    ) -> ServiceFuture<'_, DeployQueryModuleResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = self.service.deploy_query_module(context, request).await?;
            self.wait_for_current_changelog_quorum(admission).await?;
            Ok(result)
        })
    }

    fn deploy_reactive_module(
        &self,
        context: RequestContext,
        request: DeployReactiveModuleRequest,
    ) -> ServiceFuture<'_, DeployReactiveModuleResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = self
                .service
                .deploy_reactive_module(context, request)
                .await?;
            self.wait_for_current_changelog_quorum(admission).await?;
            Ok(result)
        })
    }

    fn get_query_module(
        &self,
        context: RequestContext,
        request: GetQueryModuleRequest,
    ) -> ServiceFuture<'_, Option<QueryModuleInspection>> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        self.released_read(admission, self.service.get_query_module(context, request))
    }

    fn explain_named_symbolic_query(
        &self,
        context: RequestContext,
        request: NamedSymbolicQueryRequest,
    ) -> ServiceFuture<'_, ExplainSymbolicQueryResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        self.released_read(
            admission,
            self.service.explain_named_symbolic_query(context, request),
        )
    }

    fn execute_named_symbolic_query(
        &self,
        context: RequestContext,
        request: NamedSymbolicQueryRequest,
    ) -> ServiceFuture<'_, ExecuteSymbolicQueryResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        // `AdmissionHead` captures the authoritative head after admission:
        // a linearizable read (U10). Without it the query answers from a
        // published snapshot bounded by its frontier and never waits.
        let current =
            request.consistency() == Some(riffdb_service::QueryConsistencyV1::AdmissionHead);
        let read = self.service.execute_named_symbolic_query(context, request);
        if current {
            self.linearizable_read(admission, symbolic_snapshot_head, read)
        } else {
            self.released_read(admission, read)
        }
    }

    fn stream_symbolic_query(
        &self,
        context: RequestContext,
        request: ExecuteSymbolicQueryRequest,
        max_pages: u32,
    ) -> ServiceFuture<'_, riffdb_service::QueryPageStream> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        let current =
            request.consistency() == Some(riffdb_service::QueryConsistencyV1::AdmissionHead);
        let read = self
            .service
            .stream_symbolic_query(context, request, max_pages);
        if current {
            self.linearizable_read(
                admission,
                |stream: &riffdb_service::QueryPageStream| {
                    Some(riffdb_types::CommitSequence::new(stream.application_head()))
                },
                read,
            )
        } else {
            self.released_read(admission, read)
        }
    }

    fn stream_named_symbolic_query(
        &self,
        context: RequestContext,
        request: NamedSymbolicQueryRequest,
        max_pages: u32,
    ) -> ServiceFuture<'_, riffdb_service::QueryPageStream> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        let current =
            request.consistency() == Some(riffdb_service::QueryConsistencyV1::AdmissionHead);
        let read = self
            .service
            .stream_named_symbolic_query(context, request, max_pages);
        if current {
            self.linearizable_read(
                admission,
                |stream: &riffdb_service::QueryPageStream| {
                    Some(riffdb_types::CommitSequence::new(stream.application_head()))
                },
                read,
            )
        } else {
            self.released_read(admission, read)
        }
    }
}

impl ContractMigrationApplication for ProductionApplicationService {
    fn check_contract_migration(
        &self,
        context: RequestContext,
        request: CheckContractMigrationRequest,
    ) -> ServiceFuture<'_, ContractMigrationStartResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        let Some(ref migration) = self.migration else {
            return unavailable();
        };
        self.released_read(
            admission,
            migration.check_contract_migration(context, request),
        )
    }

    fn apply_contract_migration(
        &self,
        context: RequestContext,
        request: ApplyContractMigrationRequest,
    ) -> ServiceFuture<'_, ContractMigrationStartResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        let Some(migration) = self.migration.clone() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = migration.apply_contract_migration(context, request).await?;
            self.wait_for_current_changelog_quorum(admission).await?;
            Ok(result)
        })
    }

    fn get_contract_migration_operation(
        &self,
        context: RequestContext,
        request: GetContractMigrationOperationRequest,
    ) -> ServiceFuture<'_, GetContractMigrationOperationResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        let Some(migration) = self.migration.clone() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = migration
                .get_contract_migration_operation(context, request)
                .await?;
            // A terminal phase is the outcome of a write the background driver
            // committed on its own (the cutover or the abort), after the
            // quorum wait of the request that started it. Reporting it
            // releases that outcome, so it waits for the same acknowledgement
            // quorum as every other acknowledged write: a cutover no follower
            // holds can be lost by a failover and must not be reported as
            // succeeded. Progress phases are not outcomes and are not held.
            if let GetContractMigrationOperationResult::Found(observation) = &result
                && releases_migration_outcome(
                    observation.phase(),
                    observation
                        .online_progress()
                        .map(|progress| progress.online_phase),
                )
            {
                self.wait_for_current_changelog_quorum(admission).await?;
            }
            Ok(result)
        })
    }

    fn pause_contract_migration(
        &self,
        context: RequestContext,
        request: PauseContractMigrationRequest,
    ) -> ServiceFuture<'_, ControlContractMigrationResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        let Some(migration) = self.migration.clone() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = migration.pause_contract_migration(context, request).await?;
            self.wait_for_current_changelog_quorum(admission).await?;
            Ok(result)
        })
    }

    fn resume_contract_migration(
        &self,
        context: RequestContext,
        request: ResumeContractMigrationRequest,
    ) -> ServiceFuture<'_, ControlContractMigrationResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        let Some(migration) = self.migration.clone() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = migration
                .resume_contract_migration(context, request)
                .await?;
            self.wait_for_current_changelog_quorum(admission).await?;
            Ok(result)
        })
    }

    fn abort_contract_migration(
        &self,
        context: RequestContext,
        request: AbortContractMigrationRequest,
    ) -> ServiceFuture<'_, ControlContractMigrationResult> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        let Some(migration) = self.migration.clone() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = migration.abort_contract_migration(context, request).await?;
            self.wait_for_current_changelog_quorum(admission).await?;
            Ok(result)
        })
    }
}

impl ApplicationReimportApplication for ProductionApplicationService {
    fn start_application_reimport(
        &self,
        context: RequestContext,
        request_id: riffdb_types::RequestId,
        request: StartApplicationReimportRequestV1,
    ) -> ServiceFuture<'_, ApplicationReimportOperationResultV1> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        let Some(reimport) = self.reimport.clone() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = reimport
                .start_application_reimport(context, request_id, request)
                .await?;
            self.wait_for_current_changelog_quorum(admission).await?;
            Ok(result)
        })
    }

    fn apply_application_reimport_page(
        &self,
        context: RequestContext,
        request_id: riffdb_types::RequestId,
        request: ApplyApplicationReimportPageRequestV1,
    ) -> ServiceFuture<'_, ApplicationReimportOperationResultV1> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        let Some(reimport) = self.reimport.clone() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = reimport
                .apply_application_reimport_page(context, request_id, request)
                .await?;
            self.wait_for_current_changelog_quorum(admission).await?;
            Ok(result)
        })
    }

    fn get_application_reimport(
        &self,
        context: RequestContext,
        request_id: riffdb_types::RequestId,
        request: ApplicationReimportOperationRequestV1,
    ) -> ServiceFuture<'_, GetApplicationReimportResultV1> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        let Some(ref reimport) = self.reimport else {
            return unavailable();
        };
        self.released_read(
            admission,
            reimport.get_application_reimport(context, request_id, request),
        )
    }

    fn cancel_application_reimport(
        &self,
        context: RequestContext,
        request_id: riffdb_types::RequestId,
        request: ApplicationReimportOperationRequestV1,
    ) -> ServiceFuture<'_, GetApplicationReimportResultV1> {
        let Some(admission) = self.control_admit() else {
            return unavailable();
        };
        let Some(reimport) = self.reimport.clone() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = reimport
                .cancel_application_reimport(context, request_id, request)
                .await?;
            self.wait_for_current_changelog_quorum(admission).await?;
            Ok(result)
        })
    }
}

delegate_direct_operation! {
    ProjectedQueryApplication {
        execute_projected_query(
            context: RequestContext,
            request: ExecuteProjectedQueryRequest
        ) -> ExecuteProjectedQueryResult;
    }
}

delegate_direct_operation! {
    LiveNamedQueryApplication {
        watch_live_named_query(
            context: RequestContext,
            request: WatchLiveNamedQueryRequest
        ) -> WatchLiveNamedQueryResult;
    }
}

struct OwnedDeploymentLifecycleGuard {
    route: Arc<dyn GrpcLifecycleRoute>,
    completed: bool,
}

impl OwnedDeploymentLifecycleGuard {
    fn new(route: Arc<dyn GrpcLifecycleRoute>) -> Self {
        Self {
            route,
            completed: false,
        }
    }

    fn complete(mut self, completion: GrpcDeploymentCompletion) {
        self.completed = true;
        self.route.finish_deployment(completion);
    }
}

impl Drop for OwnedDeploymentLifecycleGuard {
    fn drop(&mut self) {
        if !self.completed {
            self.route
                .finish_deployment(GrpcDeploymentCompletion::Abandoned);
        }
    }
}

/// Generation-swappable `ApplicationService` slot for `HostedMcp` session
/// continuity across single-database and multi-database generation transitions.
pub(crate) struct SwappableApplicationService {
    inner: std::sync::RwLock<Option<Arc<dyn riffdb_service::ApplicationService>>>,
}

impl SwappableApplicationService {
    pub(crate) fn new(service: Arc<dyn riffdb_service::ApplicationService>) -> Self {
        Self {
            inner: std::sync::RwLock::new(Some(service)),
        }
    }

    pub(crate) fn replace(&self, service: Arc<dyn riffdb_service::ApplicationService>) {
        if let Ok(mut guard) = self.inner.write() {
            *guard = Some(service);
        }
    }

    pub(crate) fn clear(&self) {
        if let Ok(mut guard) = self.inner.write() {
            *guard = None;
        }
    }

    fn current(&self) -> Option<Arc<dyn riffdb_service::ApplicationService>> {
        self.inner.read().ok().and_then(|guard| guard.clone())
    }
}

impl fmt::Debug for SwappableApplicationService {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("SwappableApplicationService([CAPABILITY])")
    }
}

macro_rules! delegate_swappable_operation {
    (
        $trait_name:ident {
            $(
                $method:ident(
                    $($arg_name:ident: $arg_type:ty),* $(,)?
                ) -> $result_type:ty;
            )*
        }
    ) => {
        impl $trait_name for SwappableApplicationService {
            $(
                fn $method(
                    &self,
                    $($arg_name: $arg_type),*
                ) -> ServiceFuture<'_, $result_type> {
                    let Some(service) = self.current() else {
                        return unavailable();
                    };
                    Box::pin(async move { service.$method($($arg_name),*).await })
                }
            )*
        }
    };
}

delegate_swappable_operation! {
    ContractApplication {
        validate_contract(
            context: RequestContext,
            request: ValidateContractRequest
        ) -> ContractValidationResult;
        explain_command(
            context: RequestContext,
            request: ExplainCommandRequest
        ) -> ExplainCommandResult;
        deploy_contract(
            context: RequestContext,
            request: DeployContractRequest
        ) -> DeployContractResult;
        get_active_contract(
            context: RequestContext,
            request: GetActiveContractRequest
        ) -> GetActiveContractResult;
        get_contract_version(
            context: RequestContext,
            request: GetContractVersionRequest
        ) -> GetContractVersionResult;
    }
}

delegate_swappable_operation! {
    ApplicationInstallationApplication {
        start_application_installation(
            context: RequestContext,
            request: StartApplicationInstallationRequest
        ) -> ApplicationInstallationOperationResult;
        get_application_installation(
            context: RequestContext,
            request: GetApplicationInstallationRequest
        ) -> GetApplicationInstallationResult;
    }
}

delegate_swappable_operation! {
    CommandApplication {
        execute_command(
            context: RequestContext,
            request: ExecuteCommandRequest
        ) -> ExecuteCommandResult;
        resolve_command_outcome(
            context: RequestContext,
            request: ResolveCommandOutcomeRequest
        ) -> ResolveCommandOutcomeResult;
        recover_command_outcome(
            context: RequestContext,
            request: ExecuteCommandRequest
        ) -> ResolveCommandOutcomeResult;
    }
}

delegate_swappable_operation! {
    QueryApplication {
        get_entity(
            context: RequestContext,
            request: GetEntityRequest
        ) -> GetEntityResult;
        scan_index(
            context: RequestContext,
            request: ScanIndexRequest
        ) -> ScanIndexResult;
        query_projection(
            context: RequestContext,
            request: QueryProjectionRequest
        ) -> QueryProjectionResult;
        get_projection_status(
            context: RequestContext,
            request: GetProjectionStatusRequest
        ) -> GetProjectionStatusResult;
        inspect_vector_state(
            context: RequestContext,
            request: InspectVectorStateRequest
        ) -> InspectVectorStateResult;
    }
}

delegate_swappable_operation! {
    CommitApplication {
        get_commit(
            context: RequestContext,
            request: GetCommitRequest
        ) -> GetCommitResult;
        scan_commits(
            context: RequestContext,
            request: ScanCommitsRequest
        ) -> ScanCommitsResult;
        subscribe_to_commits(
            context: RequestContext,
            request: SubscribeToCommitsRequest
        ) -> SubscribeToCommitsResult;
        trace_provenance(
            context: RequestContext,
            request: TraceProvenanceRequest
        ) -> TraceProvenanceResult;
    }
}

delegate_swappable_operation! {
    EventServiceApplication {
        describe_event(
            context: RequestContext,
            request: DescribeEventRequest
        ) -> DescribeEventResult;
        replay_events(
            context: RequestContext,
            request: ReplayEventsRequest
        ) -> ReplayEventsResult;
        tail_events(
            context: RequestContext,
            request: TailEventsRequest
        ) -> TailEventsResult;
    }
}

delegate_swappable_operation! {
    EventConsumerServiceApplication {
        consume_event_stream(
            context: RequestContext,
            request: ConsumeEventStreamRequest
        ) -> ConsumeEventStreamResult;
        acknowledge_event_stream(
            context: RequestContext,
            request: AcknowledgeEventStreamRequest
        ) -> AcknowledgeEventStreamResult;
        negative_acknowledge_event_stream(
            context: RequestContext,
            request: NegativeAcknowledgeEventStreamRequest
        ) -> EventConsumerMutationResult;
        seek_event_stream_consumer(
            context: RequestContext,
            request: SeekEventStreamConsumerRequest
        ) -> EventConsumerMutationResult;
        retire_event_stream_consumer(
            context: RequestContext,
            request: EventConsumerSelection
        ) -> EventConsumerMutationResult;
        get_event_stream_consumer_status(
            context: RequestContext,
            request: EventConsumerSelection
        ) -> Option<EventConsumerPublicStatus>;
    }
}

delegate_swappable_operation! {
    ContextualSubscriptionApplication {
        consume_contextual_subscription(
            context: RequestContext,
            request: ConsumeContextualSubscriptionRequest
        ) -> ConsumeContextualSubscriptionResult;
        acknowledge_contextual_subscription(
            context: RequestContext,
            lease: EventConsumerLeaseSelection
        ) -> EventConsumerMutationResult;
        negative_acknowledge_contextual_subscription(
            context: RequestContext,
            lease: EventConsumerLeaseSelection,
            retry_delay: Duration
        ) -> EventConsumerMutationResult;
        get_contextual_subscription_status(
            context: RequestContext,
            selection: EventConsumerSelection
        ) -> Option<EventConsumerPublicStatus>;
        execute_contextual_reaction(
            context: RequestContext,
            request: ExecuteContextualReactionRequest
        ) -> ExecuteCommandResult;
    }
}

delegate_swappable_operation! {
    AdministrationApplication {
        fence_replication_primary(
            context: RequestContext,
            request: riffdb_service::FenceReplicationPrimaryRequest
        ) -> riffdb_service::FenceReplicationPrimaryResult;
        health(
            context: HealthContext,
            request: HealthRequest
        ) -> HealthResult;
        statistics(
            context: RequestContext,
            request: StatisticsRequest
        ) -> StatisticsResult;
        create_capability(
            invocation: CreateCapabilityInvocation
        ) -> CreateCapabilityResult;
        register_follower(
            context: RequestContext,
            request: riffdb_service::RegisterFollowerRequest
        ) -> riffdb_service::RegisterFollowerResult;
        retire_follower(
            context: RequestContext,
            request: riffdb_service::RetireFollowerRequest
        ) -> riffdb_service::RetireFollowerResult;
        revoke_capability(
            context: RequestContext,
            request: RevokeCapabilityRequest
        ) -> RevokeCapabilityResult;
        list_pending_outbox_deliveries(
            context: RequestContext,
            request: ListPendingOutboxDeliveriesRequest
        ) -> ListPendingOutboxDeliveriesResult;
    }
}

delegate_swappable_operation! {
    OfflineMaintenanceApplication {
        create_offline_backup(
            context: RequestContext,
            request: CreateOfflineBackupRequest
        ) -> OfflineMaintenanceStartResult;
        restore_offline_backup(
            invocation: RestoreOfflineBackupInvocation
        ) -> OfflineMaintenanceStartResult;
        restore_archived_backup(
            invocation: riffdb_service::RestoreArchivedBackupInvocation
        ) -> OfflineMaintenanceStartResult;
        retire_offline_backup(
            context: RequestContext,
            request: riffdb_service::RetireOfflineBackupRequest
        ) -> OfflineMaintenanceStartResult;
        start_offline_storage_scrub(
            context: RequestContext,
            request: riffdb_service::StartOfflineStorageScrubRequest
        ) -> OfflineMaintenanceStartResult;
        get_offline_maintenance_operation(
            context: RequestContext,
            request: GetOfflineMaintenanceOperationRequest
        ) -> GetOfflineMaintenanceOperationResult;
    }
}

delegate_swappable_operation! {
    DiscoveryApplication {
        discover_command_tools(
            context: RequestContext,
            request: DiscoverCommandToolsRequest
        ) -> DiscoverCommandToolsResult;
        discover_resources(
            context: RequestContext,
            request: DiscoverResourcesRequest
        ) -> DiscoverResourcesResult;
        get_reactive_wakeup(
            context: RequestContext
        ) -> GetReactiveWakeupResult;
    }
}

delegate_swappable_operation! {
    SymbolicQueryApplication {
        describe_symbolic_contract(
            context: RequestContext,
            request: SymbolicContractSelector
        ) -> DescribeSymbolicContractResult;
        get_application_catalog(
            context: RequestContext,
            request: ApplicationCatalogRequest
        ) -> ApplicationCatalogResult;
        check_symbolic_query(
            context: RequestContext,
            request: CompileSymbolicQueryRequest
        ) -> CheckSymbolicQueryResult;
        explain_symbolic_query(
            context: RequestContext,
            request: CompileSymbolicQueryRequest
        ) -> ExplainSymbolicQueryResult;
        execute_symbolic_query(
            context: RequestContext,
            request: ExecuteSymbolicQueryRequest
        ) -> ExecuteSymbolicQueryResult;
        deploy_query_module(
            context: RequestContext,
            request: DeployQueryModuleRequest
        ) -> DeployQueryModuleResult;
        deploy_reactive_module(
            context: RequestContext,
            request: DeployReactiveModuleRequest
        ) -> DeployReactiveModuleResult;
        get_query_module(
            context: RequestContext,
            request: GetQueryModuleRequest
        ) -> Option<QueryModuleInspection>;
        explain_named_symbolic_query(
            context: RequestContext,
            request: NamedSymbolicQueryRequest
        ) -> ExplainSymbolicQueryResult;
        execute_named_symbolic_query(
            context: RequestContext,
            request: NamedSymbolicQueryRequest
        ) -> ExecuteSymbolicQueryResult;
    }
}

delegate_swappable_operation! {
    ProjectedQueryApplication {
        execute_projected_query(
            context: RequestContext,
            request: ExecuteProjectedQueryRequest
        ) -> ExecuteProjectedQueryResult;
    }
}

delegate_swappable_operation! {
    LiveNamedQueryApplication {
        watch_live_named_query(
            context: RequestContext,
            request: WatchLiveNamedQueryRequest
        ) -> WatchLiveNamedQueryResult;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use riffdb_api_grpc::{
        CheckedGrpcSecurityContext, GrpcBootstrapCompletion, GrpcDeploymentCompletion,
    };
    use riffdb_service::{HealthRequest, HealthResult};

    use super::*;

    thread_local! {
        /// The counted points of the test on this thread: a current-thread
        /// runtime runs every task of one test here.
        static POINTS: Arc<crate::replication_source::AcknowledgedPoints> = Arc::default();
    }

    fn test_points() -> Arc<crate::replication_source::AcknowledgedPoints> {
        POINTS.with(Arc::clone)
    }

    /// A follower acknowledgement as the source applies it (`ADR-0413`
    /// Amendment 1): counted in memory, and here persisted at once too.
    trait AcknowledgeCounted {
        fn acknowledge_counted(
            &self,
            hold: riffdb_storage_api::ReplicationSourceHoldV1,
        ) -> Result<bool, riffdb_storage_api::ChangelogCursorErrorV3>;
    }

    impl AcknowledgeCounted for riffdb_storage_redb::RedbSharedPorts {
        fn acknowledge_counted(
            &self,
            hold: riffdb_storage_api::ReplicationSourceHoldV1,
        ) -> Result<bool, riffdb_storage_api::ChangelogCursorErrorV3> {
            test_points().record(hold.id(), hold.lineage(), hold.fence());
            self.advance_replication_source_hold_v3(hold)
        }
    }

    #[derive(Default)]
    struct RecordingRoute {
        deployments: Mutex<Vec<GrpcDeploymentCompletion>>,
        gate: Option<Arc<crate::cutover_hold_gate::CutoverHoldGate>>,
    }

    impl GrpcLifecycleRoute for RecordingRoute {
        fn serving_security_context(&self) -> Option<CheckedGrpcSecurityContext> {
            None
        }

        fn try_acquire_cutover_permit(
            &self,
            class: riffdb_types::CutoverHoldClassV1,
        ) -> Option<CutoverPermitAttempt> {
            self.gate.as_ref().map(|gate| gate.try_acquire(class))
        }

        fn admit_authenticated(
            &self,
            _operation: ServiceOperationV1,
        ) -> Option<Arc<dyn riffdb_service::ApplicationService>> {
            None
        }

        fn admit_offline_maintenance(
            &self,
            _operation: riffdb_api_grpc::GrpcOfflineMaintenanceOperation,
        ) -> Option<Arc<dyn riffdb_service::ApplicationService>> {
            None
        }

        fn offline_maintenance_refusal(&self) -> Option<riffdb_errors::PublicError> {
            None
        }

        fn admit_restore_retry(
            &self,
            _operation_id: riffdb_types::OfflineMaintenanceOperationId,
            _input_hash: riffdb_types::OfflineMaintenanceInputHash,
        ) -> Option<Arc<dyn riffdb_service::RestoreRetryOfflineMaintenanceApplication>> {
            None
        }

        fn admit_recovery_restore(
            &self,
            _operation_id: riffdb_types::OfflineMaintenanceOperationId,
            _input_hash: riffdb_types::OfflineMaintenanceInputHash,
        ) -> Option<Arc<dyn riffdb_service::RecoveryOfflineMaintenanceApplication>> {
            None
        }

        fn security_context(&self) -> Option<CheckedGrpcSecurityContext> {
            None
        }

        fn restore_retry_security_context(
            &self,
        ) -> Option<riffdb_api_grpc::CheckedGrpcRestoreRetrySecurityContext> {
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

        fn begin_bootstrap(&self) -> Option<Arc<dyn riffdb_service::ApplicationService>> {
            None
        }

        fn finish_bootstrap(&self, _completion: GrpcBootstrapCompletion) {}

        fn finish_deployment(&self, completion: GrpcDeploymentCompletion) {
            self.deployments
                .lock()
                .expect("deployment observation lock")
                .push(completion);
        }
    }

    #[test]
    fn deployment_guard_reports_exact_completion_or_abandonment_once() {
        let route = Arc::new(RecordingRoute::default());
        let lifecycle: Arc<dyn GrpcLifecycleRoute> = route.clone();

        drop(OwnedDeploymentLifecycleGuard::new(Arc::clone(&lifecycle)));
        OwnedDeploymentLifecycleGuard::new(lifecycle).complete(GrpcDeploymentCompletion::Activated);

        assert_eq!(
            *route.deployments.lock().expect("deployment observations"),
            [
                GrpcDeploymentCompletion::Abandoned,
                GrpcDeploymentCompletion::Activated,
            ]
        );
    }

    #[test]
    fn proxy_is_one_application_service_over_the_lifecycle_trait() {
        fn assert_application_service<T: riffdb_service::ApplicationService>() {}
        assert_application_service::<LifecycleApplicationService>();
    }

    struct DeterministicDigestProvider;

    impl IdempotencyDigestProvider for DeterministicDigestProvider {
        fn digest_candidates(
            &self,
            caller_key: &IdempotencyKey,
        ) -> Result<
            riffdb_idempotency::IdempotencyDigestCandidatesV1,
            riffdb_idempotency::IdempotencyDigestError,
        > {
            let mut bytes = [0_u8; 32];
            for (index, byte) in caller_key.expose_secret().bytes().take(32).enumerate() {
                bytes[index] = byte;
            }
            let digest = riffdb_storage_api::IdempotencyKeyDigest::from_hmac_bytes(
                riffdb_types::DigestKeyId::new(1).expect("digest key ID"),
                bytes,
            );
            riffdb_idempotency::IdempotencyDigestCandidatesV1::new(vec![digest])
        }
    }

    #[test]
    fn historical_idempotent_replay_normalizes_expected_version_after_additive_deploy_and_fails_closed_for_uncommitted_keys()
     {
        use std::num::NonZeroU64;

        use riffdb_contract_compiler::compile_contract_source;
        use riffdb_service::{SourceName, SubmittedField};
        use riffdb_storage_api::{
            AdmissionRequestV1, AdmissionResultV1, AuditPrincipalV1, CatalogActivationIntentV1,
            CatalogActivationResult, CatalogAdministrationRepository, ExecutablePlanRef,
            PreEvaluationCommitContext, StoredAdmittedProvenanceClaimsV1, StoredPendingAdmissionV1,
        };
        use riffdb_types::{
            ActorId, ActorKind, AdmittedActorContext, AggregateTypeId, CanonicalInputHash,
            CapabilityId, ContractVersion, LogicalTime, PartitionKeyBuilder, RequestId, Timestamp,
            hash_partition_key,
        };

        let real = crate::real_storage_support::RealStorage::open("historical-replay-normalize");
        let mut storage = real.storage.clone();
        let v1 = ValidatedContractBundle::from_compiler_bundle(
            compile_contract_source(include_str!(
                "../../../examples/ticketdesk/lifecycle/riffdb/contract.riff"
            ))
            .expect("compile v1 contract"),
        )
        .expect("validate v1 contract");
        let v2 = ValidatedContractBundle::from_compiler_bundle(
            compile_contract_source(include_str!(
                "../../../examples/ticketdesk/lifecycle-v2/riffdb/contract.riff"
            ))
            .expect("compile v2 contract"),
        )
        .expect("validate v2 contract");
        let v1_stored = v1.to_stored().expect("encode v1 contract");
        let audit_principal = AuditPrincipalV1::new(
            ActorId::new("lifecycle-operator").expect("operator actor"),
            ActorKind::Human,
            CapabilityId::from_unix_milliseconds_and_random(7, [0x41; 10])
                .expect("capability identity"),
            NonZeroU64::MIN,
        );
        assert!(matches!(
            storage
                .activate_catalog(&CatalogActivationIntentV1::new(
                    None,
                    v1_stored.clone(),
                    RequestId::from_unix_milliseconds_and_random(1, [0x11; 10])
                        .expect("request id"),
                    audit_principal.clone(),
                    Timestamp::new(1_000, 0).expect("timestamp"),
                    None,
                ))
                .expect("activate v1 contract"),
            CatalogActivationResult::Activated { .. }
        ));
        let v1_pointer = CatalogRepository::read_active_catalog(&storage)
            .expect("read v1 pointer")
            .expect("v1 pointer present");
        assert!(matches!(
            storage
                .activate_catalog(&CatalogActivationIntentV1::new(
                    Some(v1_pointer.contract_version()),
                    v2.to_stored().expect("encode v2 contract"),
                    RequestId::from_unix_milliseconds_and_random(2, [0x22; 10])
                        .expect("request id"),
                    audit_principal,
                    Timestamp::new(2_000, 0).expect("timestamp"),
                    None,
                ))
                .expect("activate v2 contract"),
            CatalogActivationResult::Activated { .. }
        ));

        let v1_command = v1
            .bundle()
            .commands()
            .iter()
            .find(|plan| !plan.is_reimport() && plan.name() == "UpdateTicket")
            .expect("find v1 UpdateTicket");
        let plan_ref = ExecutablePlanRef::new(
            v1_stored.lineage().clone(),
            v1_stored.contract_version(),
            v1_stored.bundle_hash(),
            v1_command.command_id(),
            v1_command.plan_hash(),
        );
        let environment = Environment::new("production").expect("environment");
        let principal_id = ActorId::new("ticketdesk-runtime").expect("runtime actor");
        let caller_key =
            IdempotencyKey::new("ticketdesk-lifecycle-update-0").expect("idempotency key");
        let digests = DeterministicDigestProvider;
        let scope = CommandIdempotencyScopeV1::new(
            real.database_id,
            environment.clone(),
            TenantScope::Global,
            principal_id.clone(),
            v1.bundle().lineage().clone(),
            v1_command.command_id(),
        );
        let prepared =
            prepare_idempotency_lookup(&scope, &caller_key, &digests).expect("prepare lookup");
        let mut partition =
            PartitionKeyBuilder::new(AggregateTypeId::new(1).expect("aggregate type"));
        partition.push_u64(1).expect("partition key");
        let partition = partition.finish().expect("finish partition");
        let pending = StoredPendingAdmissionV1::new(
            prepared.lookup_candidates().as_slice()[0].clone(),
            CanonicalInputHash::from_bytes([0x55; 32]),
            RequestId::from_unix_milliseconds_and_random(3, [0x33; 10]).expect("request id"),
            plan_ref,
            LogicalTime::new(Timestamp::new(1_500, 0).expect("logical time")),
            AdmittedActorContext::new(
                principal_id.clone(),
                ActorKind::Service,
                TenantScope::Global,
                None,
            ),
            partition.clone(),
            StoredAdmittedProvenanceClaimsV1::default(),
        )
        .expect("pending admission");
        let pre_eval = PreEvaluationCommitContext::new(
            pending,
            hash_partition_key(partition.as_bytes()),
            Vec::new(),
        )
        .expect("pre-evaluation context");
        let admission_request =
            AdmissionRequestV1::new(prepared.lookup_candidates().clone(), &pre_eval)
                .expect("admission request");
        assert!(matches!(
            AdmissionRepository::admit_or_resolve(&storage, admission_request)
                .expect("admit v1 command"),
            AdmissionResultV1::Created(_)
        ));

        let build_request = |key: &str| {
            let input = SubmittedRecord::new_command_input(vec![SubmittedField::new(
                SubmittedFieldIdentity::Name(
                    SourceName::new("idempotency_key").expect("field name"),
                ),
                SubmittedValue::string(key).expect("key value"),
            )])
            .expect("submitted record");
            ExecuteCommandRequest::new(
                SourceName::new("UpdateTicket").expect("command name"),
                Some(ContractVersion::new(1).expect("v1")),
                input,
            )
            .expect("command request")
        };

        let normalized = normalize_historical_replay_request_for_principal(
            &storage,
            &digests,
            real.database_id,
            &environment,
            &principal_id,
            build_request("ticketdesk-lifecycle-update-0"),
        );
        assert_eq!(
            normalized.expected_contract_version(),
            Some(ContractVersion::new(2).expect("v2"))
        );

        let uncommitted = normalize_historical_replay_request_for_principal(
            &storage,
            &digests,
            real.database_id,
            &environment,
            &principal_id,
            build_request("ticketdesk-uncommitted"),
        );
        assert_eq!(
            uncommitted.expected_contract_version(),
            Some(ContractVersion::new(1).expect("v1"))
        );

        let other_principal = ActorId::new("other-runtime").expect("other actor");
        let wrong_principal = normalize_historical_replay_request_for_principal(
            &storage,
            &digests,
            real.database_id,
            &environment,
            &other_principal,
            build_request("ticketdesk-lifecycle-update-0"),
        );
        assert_eq!(
            wrong_principal.expected_contract_version(),
            Some(ContractVersion::new(1).expect("v1"))
        );
    }

    // req: REP-002, REP-003, REP-006, ID-001, ID-002
    #[tokio::test]
    async fn quorum_commit_waits_for_k_follower_acks_and_returns_unknown_on_timeout() {
        use std::num::NonZeroU32;
        use std::time::Duration;

        use riffdb_errors::PublicErrorKind;
        use riffdb_storage_api::{
            ReplicationSourceHoldIdV1, ReplicationSourceHoldKindV1, ReplicationSourceHoldV1,
        };
        use riffdb_types::CommitSequence;

        let real = crate::real_storage_support::RealStorage::open("quorum-commit-barrier");
        let shared = real.storage.shared_read_ports();
        let initial_progress = shared
            .observe_replication_source_progress_v3()
            .expect("observe initial source progress");
        let initial_history = initial_progress.history();
        let lineage = initial_history.lineage();

        let follower_a_id = ReplicationSourceHoldIdV1::new([0xA1; 16]).expect("follower A hold id");
        let follower_b_id = ReplicationSourceHoldIdV1::new([0xB2; 16]).expect("follower B hold id");
        assert!(
            shared
                .register_replication_source_hold_v3(ReplicationSourceHoldV1::new(
                    follower_a_id,
                    ReplicationSourceHoldKindV1::FollowerAcknowledgement,
                    lineage,
                    initial_history.tail(),
                ))
                .expect("register follower A hold")
        );
        assert!(
            shared
                .register_replication_source_hold_v3(ReplicationSourceHoldV1::new(
                    follower_b_id,
                    ReplicationSourceHoldKindV1::FollowerAcknowledgement,
                    lineage,
                    initial_history.tail(),
                ))
                .expect("register follower B hold")
        );

        let commit_1 = CommitSequence::new(1).expect("commit sequence 1");
        let commit_1_history = shared
            .record_application_commit_sequence_for_test(commit_1)
            .expect("advance application commit 1");

        // Advance only follower A; with required_followers = 2, quorum is not yet met.
        assert!(
            shared
                .acknowledge_counted(ReplicationSourceHoldV1::new(
                    follower_a_id,
                    ReplicationSourceHoldKindV1::FollowerAcknowledgement,
                    lineage,
                    commit_1_history.tail(),
                ))
                .expect("advance follower A to commit 1")
        );

        let (ack_tx, ack_rx) = tokio::sync::watch::channel(1_u64);
        let dummy_inner: Arc<dyn riffdb_service::ApplicationService> = Arc::new(
            LifecycleApplicationService::new(Arc::new(RecordingRoute::default())),
        );
        let timeout_service = ProductionApplicationService::new(
            Arc::clone(&dummy_inner),
            real.storage.clone(),
            Arc::new(DeterministicDigestProvider),
            real.database_id,
            Environment::new("production").expect("environment"),
        )
        .with_acknowledged_points(Some(test_points()))
        .with_commit_quorum(
            crate::config::CommitAcknowledgementMode::Quorum {
                required_followers: NonZeroU32::new(2).expect("2 followers"),
                timeout: Duration::from_millis(50),
            },
            Some(ack_rx.clone()),
        );

        let err = timeout_service
            .wait_for_commit_quorum(None, commit_1)
            .await
            .expect_err("1 of 2 follower acks must time out with OUTCOME_UNKNOWN");
        assert_eq!(err.kind(), PublicErrorKind::OutcomeUnknown);

        // Now test that advancing follower B and notifying wakes the quorum barrier immediately.
        let ready_service = ProductionApplicationService::new(
            dummy_inner,
            real.storage.clone(),
            Arc::new(DeterministicDigestProvider),
            real.database_id,
            Environment::new("production").expect("environment"),
        )
        .with_acknowledged_points(Some(test_points()))
        .with_commit_quorum(
            crate::config::CommitAcknowledgementMode::Quorum {
                required_followers: NonZeroU32::new(2).expect("2 followers"),
                timeout: Duration::from_secs(5),
            },
            Some(ack_rx),
        );

        let shared_for_ack = shared.clone();
        let ack_task = tokio::spawn(async move {
            tokio::task::yield_now().await;
            assert!(
                shared_for_ack
                    .acknowledge_counted(ReplicationSourceHoldV1::new(
                        follower_b_id,
                        ReplicationSourceHoldKindV1::FollowerAcknowledgement,
                        lineage,
                        commit_1_history.tail(),
                    ))
                    .expect("advance follower B to commit 1")
            );
            let _ = ack_tx.send(2);
        });

        ready_service
            .wait_for_commit_quorum(None, commit_1)
            .await
            .expect("quorum commit succeeds once both followers acknowledge commit 1");
        ack_task.await.expect("follower B ack task");
    }

    /// `ADR-0413` Amendment 1 decisions 1 and 2: a release counts only the
    /// points this primary process counted in memory under its current
    /// epoch. A persisted hold, as after a restart, and a point received
    /// under an earlier epoch never count; the same point counted under the
    /// current epoch releases.
    // req: REP-006, REP-008
    #[tokio::test]
    async fn a_release_counts_only_points_acknowledged_to_this_process_under_its_epoch() {
        use riffdb_errors::PublicErrorKind;
        use riffdb_storage_api::{
            ReplicationSourceHoldIdV1, ReplicationSourceHoldKindV1, ReplicationSourceHoldV1,
        };
        use riffdb_types::CommitSequence;
        use std::num::NonZeroU32;

        let real = crate::real_storage_support::RealStorage::open("quorum-counted-points");
        let shared = real.storage.shared_read_ports();
        let initial = shared
            .observe_replication_source_progress_v3()
            .expect("observe")
            .history();
        let lineage = initial.lineage();
        let follower = ReplicationSourceHoldIdV1::new([0xA1; 16]).expect("hold id");
        let hold = |point| {
            ReplicationSourceHoldV1::new(
                follower,
                ReplicationSourceHoldKindV1::FollowerAcknowledgement,
                lineage,
                point,
            )
        };
        assert!(
            shared
                .register_replication_source_hold_v3(hold(initial.tail()))
                .expect("register")
        );
        let commit = CommitSequence::new(1).expect("sequence");
        let committed = shared
            .record_application_commit_sequence_for_test(commit)
            .expect("commit")
            .tail();
        // The persisted hold reaches the commit; nothing was acknowledged to
        // this process.
        assert!(
            shared
                .advance_replication_source_hold_v3(hold(committed))
                .expect("persist")
        );
        let points = Arc::new(crate::replication_source::AcknowledgedPoints::default());
        let (_ack_tx, ack_rx) = tokio::sync::watch::channel(0_u64);
        let service = ProductionApplicationService::new(
            Arc::new(LifecycleApplicationService::new(Arc::new(
                RecordingRoute::default(),
            ))),
            real.storage.clone(),
            Arc::new(DeterministicDigestProvider),
            real.database_id,
            Environment::new("production").expect("environment"),
        )
        .with_acknowledged_points(Some(Arc::clone(&points)))
        .with_commit_quorum(
            crate::config::CommitAcknowledgementMode::Quorum {
                required_followers: NonZeroU32::new(1).expect("1"),
                timeout: Duration::from_millis(50),
            },
            Some(ack_rx),
        );
        let unknown = |result: Result<(), PublicError>| {
            assert_eq!(
                result.expect_err("not released").kind(),
                PublicErrorKind::OutcomeUnknown
            );
        };
        unknown(service.wait_for_commit_quorum(None, commit).await);
        unknown(service.wait_for_current_changelog_quorum(None).await);
        // A point received under another epoch than the store's current one
        // never counts.
        let other_epoch = riffdb_storage_api::ChangelogLineageV3::new_with_catalog(
            lineage.database_id(),
            lineage.history_incarnation(),
            riffdb_types::LeadershipEpochV1::new(lineage.leadership_epoch().get() + 1)
                .expect("epoch"),
            lineage.catalog_digest(),
        )
        .expect("lineage");
        assert!(points.record(follower, other_epoch, committed));
        unknown(service.wait_for_commit_quorum(None, commit).await);
        // A recorded epoch never moves back; the current epoch's point counts
        // once this process receives one, as after a re-acknowledgement.
        assert!(!points.record(follower, lineage, committed));
        let fresh = Arc::new(crate::replication_source::AcknowledgedPoints::default());
        assert!(fresh.record(follower, lineage, committed));
        let service = service.with_acknowledged_points(Some(fresh));
        service
            .wait_for_commit_quorum(None, commit)
            .await
            .expect("a counted point releases");
        service
            .wait_for_current_changelog_quorum(None)
            .await
            .expect("a counted point releases the tail");
    }

    #[tokio::test]
    async fn quorum_commit_ignores_non_voter_acknowledgements_when_voters_configured() {
        use std::num::NonZeroU32;
        use std::time::Duration;

        use riffdb_errors::PublicErrorKind;
        use riffdb_storage_api::{
            ReplicationSourceHoldIdV1, ReplicationSourceHoldKindV1, ReplicationSourceHoldV1,
        };
        use riffdb_types::CommitSequence;

        let real = crate::real_storage_support::RealStorage::open("quorum-voter-filter");
        let shared = real.storage.shared_read_ports();
        let initial_progress = shared
            .observe_replication_source_progress_v3()
            .expect("observe initial source progress");
        let initial_history = initial_progress.history();
        let lineage = initial_history.lineage();

        let voter_id = ReplicationSourceHoldIdV1::new([0xA1; 16]).expect("voter hold id");
        let non_voter_id = ReplicationSourceHoldIdV1::new([0xC3; 16]).expect("non-voter hold id");
        assert!(
            shared
                .register_replication_source_hold_v3(ReplicationSourceHoldV1::new(
                    voter_id,
                    ReplicationSourceHoldKindV1::FollowerAcknowledgement,
                    lineage,
                    initial_history.tail(),
                ))
                .expect("register voter hold")
        );
        assert!(
            shared
                .register_replication_source_hold_v3(ReplicationSourceHoldV1::new(
                    non_voter_id,
                    ReplicationSourceHoldKindV1::FollowerAcknowledgement,
                    lineage,
                    initial_history.tail(),
                ))
                .expect("register non-voter hold")
        );

        let commit_1 = CommitSequence::new(1).expect("commit sequence 1");
        let commit_1_history = shared
            .record_application_commit_sequence_for_test(commit_1)
            .expect("advance application commit 1");

        // Advance only the non-voter follower to commit 1; voter still lags at initial_history.
        assert!(
            shared
                .acknowledge_counted(ReplicationSourceHoldV1::new(
                    non_voter_id,
                    ReplicationSourceHoldKindV1::FollowerAcknowledgement,
                    lineage,
                    commit_1_history.tail(),
                ))
                .expect("advance non-voter to commit 1")
        );

        let (ack_tx, ack_rx) = tokio::sync::watch::channel(1_u64);
        let dummy_inner: Arc<dyn riffdb_service::ApplicationService> = Arc::new(
            LifecycleApplicationService::new(Arc::new(RecordingRoute::default())),
        );
        let service = ProductionApplicationService::new(
            dummy_inner,
            real.storage.clone(),
            Arc::new(DeterministicDigestProvider),
            real.database_id,
            Environment::new("production").expect("environment"),
        )
        .with_acknowledged_points(Some(test_points()))
        .with_commit_quorum(
            crate::config::CommitAcknowledgementMode::Quorum {
                required_followers: NonZeroU32::new(1).expect("1 voter"),
                timeout: Duration::from_millis(60),
            },
            Some(ack_rx),
        )
        .with_quorum_voters(Some(Arc::new(move || {
            vec![crate::control_plane_host::VoterConfiguration {
                holds: vec![voter_id],
                primary_is_voter: true,
            }]
        })));

        let err = service
            .wait_for_commit_quorum(None, commit_1)
            .await
            .expect_err("non-voter ack must not satisfy voter quorum requirement");
        assert_eq!(err.kind(), PublicErrorKind::OutcomeUnknown);

        // Once the configured voter acknowledges commit 1, quorum succeeds.
        assert!(
            shared
                .acknowledge_counted(ReplicationSourceHoldV1::new(
                    voter_id,
                    ReplicationSourceHoldKindV1::FollowerAcknowledgement,
                    lineage,
                    commit_1_history.tail(),
                ))
                .expect("advance voter to commit 1")
        );
        let _ = ack_tx.send(2);
        service
            .wait_for_commit_quorum(None, commit_1)
            .await
            .expect("voter ack satisfies quorum");
    }

    /// ADR-0408 decision 4: each configuration counts K + 1 holders among
    /// its own voters, the primary only where it is one. With K = 1, the
    /// joint configuration [{primary, A}, {A, B}] releases only once A and B
    /// both hold the commit; A alone gives {primary, A} its two holders but
    /// {A, B} only one, as a configuration without the primary needs K + 1
    /// acknowledging voters.
    // req: CPC-004, REP-006
    #[tokio::test]
    async fn a_configuration_without_the_primary_needs_k_plus_one_acknowledging_voters() {
        use std::num::NonZeroU32;
        use std::time::Duration;

        use riffdb_errors::PublicErrorKind;
        use riffdb_storage_api::{
            ReplicationSourceHoldIdV1, ReplicationSourceHoldKindV1, ReplicationSourceHoldV1,
        };
        use riffdb_types::CommitSequence;

        use crate::control_plane_host::VoterConfiguration;

        let real = crate::real_storage_support::RealStorage::open("quorum-per-configuration");
        let shared = real.storage.shared_read_ports();
        let initial = shared
            .observe_replication_source_progress_v3()
            .expect("observe initial source progress")
            .history();
        let lineage = initial.lineage();
        let a = ReplicationSourceHoldIdV1::new([0xA1; 16]).expect("hold A");
        let b = ReplicationSourceHoldIdV1::new([0xB2; 16]).expect("hold B");
        let hold = |id, point| {
            ReplicationSourceHoldV1::new(
                id,
                ReplicationSourceHoldKindV1::FollowerAcknowledgement,
                lineage,
                point,
            )
        };
        for id in [a, b] {
            assert!(
                shared
                    .register_replication_source_hold_v3(hold(id, initial.tail()))
                    .expect("register hold")
            );
        }
        let commit = CommitSequence::new(1).expect("commit sequence 1");
        let committed = shared
            .record_application_commit_sequence_for_test(commit)
            .expect("advance application commit 1")
            .tail();
        let (ack_tx, ack_rx) = tokio::sync::watch::channel(1_u64);
        let inner: Arc<dyn riffdb_service::ApplicationService> = Arc::new(
            LifecycleApplicationService::new(Arc::new(RecordingRoute::default())),
        );
        let service = ProductionApplicationService::new(
            inner,
            real.storage.clone(),
            Arc::new(DeterministicDigestProvider),
            real.database_id,
            Environment::new("production").expect("environment"),
        )
        .with_acknowledged_points(Some(test_points()))
        .with_commit_quorum(
            crate::config::CommitAcknowledgementMode::Quorum {
                required_followers: NonZeroU32::new(1).expect("K = 1"),
                timeout: Duration::from_millis(60),
            },
            Some(ack_rx),
        )
        .with_quorum_voters(Some(Arc::new(move || {
            vec![
                VoterConfiguration {
                    holds: vec![a],
                    primary_is_voter: true,
                },
                VoterConfiguration {
                    holds: vec![a, b],
                    primary_is_voter: false,
                },
            ]
        })));

        assert!(
            shared
                .acknowledge_counted(hold(a, committed))
                .expect("advance A")
        );
        let _ = ack_tx.send(2);
        let refused = service
            .wait_for_commit_quorum(None, commit)
            .await
            .expect_err("one holder of {A, B} is not K + 1");
        assert_eq!(refused.kind(), PublicErrorKind::OutcomeUnknown);
        let refused = service
            .wait_for_current_changelog_quorum(None)
            .await
            .expect_err("the changelog tail waits on {A, B} alike");
        assert_eq!(refused.kind(), PublicErrorKind::OutcomeUnknown);

        assert!(
            shared
                .acknowledge_counted(hold(b, committed))
                .expect("advance B")
        );
        let _ = ack_tx.send(3);
        service
            .wait_for_commit_quorum(None, commit)
            .await
            .expect("A and B hold it in {A, B}; the primary and A in {primary, A}");
        service
            .wait_for_current_changelog_quorum(None)
            .await
            .expect("the tail is held in each configuration");
    }

    /// ADR-0387 decision 9, annex 4.8 and REP-006: under a control plane a
    /// release counts by the mode and K of the applied designation at the
    /// request's admitted epoch, never the server configuration's. Five
    /// voters, the primary one of them, under a configured K of 1 and a
    /// replicated K of 2: one acknowledging voter does not release, two do.
    /// Configured `local` under a replicated quorum of one: nothing is
    /// released before a voter acknowledges. A request whose epoch has no
    /// designation of this node, or whose policy cannot be read, is never
    /// released.
    // req: REP-006, CPC-016
    #[tokio::test]
    async fn a_release_counts_by_the_designations_policy_not_the_configuration() {
        use std::num::NonZeroU32;
        use std::time::Duration;

        use riffdb_errors::PublicErrorKind;
        use riffdb_storage_api::control_store::{
            ControlAcknowledgementModeV1, ControlReplicationPolicyV1,
        };
        use riffdb_storage_api::{
            ReplicationSourceHoldIdV1, ReplicationSourceHoldKindV1, ReplicationSourceHoldV1,
        };
        use riffdb_types::CommitSequence;

        use crate::control_plane_host::VoterConfiguration;

        let real = crate::real_storage_support::RealStorage::open("quorum-designation-policy");
        let shared = real.storage.shared_read_ports();
        let initial = shared
            .observe_replication_source_progress_v3()
            .expect("observe initial source progress")
            .history();
        let lineage = initial.lineage();
        let epoch = lineage.leadership_epoch();
        let holds = [0xA1_u8, 0xB2, 0xC3, 0xD4]
            .map(|byte| ReplicationSourceHoldIdV1::new([byte; 16]).expect("hold"));
        let hold = |id, point| {
            ReplicationSourceHoldV1::new(
                id,
                ReplicationSourceHoldKindV1::FollowerAcknowledgement,
                lineage,
                point,
            )
        };
        for id in holds {
            assert!(
                shared
                    .register_replication_source_hold_v3(hold(id, initial.tail()))
                    .expect("register hold")
            );
        }
        let commit = CommitSequence::new(1).expect("commit sequence 1");
        let committed = shared
            .record_application_commit_sequence_for_test(commit)
            .expect("advance application commit 1")
            .tail();

        // The control plane admits at the store's epoch for as long as the
        // writer lives.
        let cell = Arc::new(riffdb_commit::AdmissionAuthorityCell::closed());
        let writer = cell.try_claim_writer().expect("the cell's writer");
        let vote = Arc::new(riffdb_commit::ControlVoteCell::new());
        vote.publish(epoch);
        writer.open(epoch, riffdb_commit::AuthorityInstant::UNBOUNDED);
        let admission = Arc::new(riffdb_commit::ControlAdmission::new(
            cell,
            vote,
            Arc::new(riffdb_commit::MonotonicLeaseClock::new()),
            Some(epoch),
        ));
        let gate = riffdb_commit::ControlReleaseGate::new(Arc::new(ConfirmingRound));
        let admitted = Some(admission.admit().expect("admitted"));

        let (ack_tx, ack_rx) = tokio::sync::watch::channel(1_u64);
        let service = |configured, replicated: Option<ControlReplicationPolicyV1>| {
            let inner: Arc<dyn riffdb_service::ApplicationService> = Arc::new(
                LifecycleApplicationService::new(Arc::new(RecordingRoute::default())),
            );
            ProductionApplicationService::new(
                inner,
                real.storage.clone(),
                Arc::new(DeterministicDigestProvider),
                real.database_id,
                Environment::new("production").expect("environment"),
            )
            .with_acknowledged_points(Some(test_points()))
            .with_commit_quorum(configured, Some(ack_rx.clone()))
            .with_designation_policy(
                Some(Arc::new(move |at| replicated.filter(|_| at == epoch))),
                Duration::from_millis(60),
            )
            .with_quorum_voters(Some(Arc::new(move || {
                vec![VoterConfiguration {
                    holds: holds.to_vec(),
                    primary_is_voter: true,
                }]
            })))
            .with_control_admission(Some((Arc::clone(&admission), Arc::clone(&gate))))
        };
        let quorum = |count| ControlReplicationPolicyV1 {
            mode: ControlAcknowledgementModeV1::Quorum,
            acknowledgement_count: count,
            auto_failover: true,
        };
        let configured_one = crate::config::CommitAcknowledgementMode::Quorum {
            required_followers: NonZeroU32::new(1).expect("K = 1"),
            timeout: Duration::from_millis(60),
        };

        // Configured local, replicated quorum of one: no voter holds it yet.
        let refused = service(
            crate::config::CommitAcknowledgementMode::Local,
            Some(quorum(1)),
        )
        .wait_for_commit_quorum(admitted, commit)
        .await
        .expect_err("the replicated quorum of one governs, not the configured local");
        assert_eq!(refused.kind(), PublicErrorKind::OutcomeUnknown);

        // Configured K = 1, replicated K = 2: one holder is not enough.
        assert!(
            shared
                .acknowledge_counted(hold(holds[0], committed))
                .expect("advance the first voter")
        );
        let _ = ack_tx.send(2);
        let refused = service(configured_one, Some(quorum(2)))
            .wait_for_commit_quorum(admitted, commit)
            .await
            .expect_err("the replicated K of 2 governs, not the configured 1");
        assert_eq!(refused.kind(), PublicErrorKind::OutcomeUnknown);
        let refused = service(configured_one, Some(quorum(2)))
            .wait_for_current_changelog_quorum(admitted)
            .await
            .expect_err("the changelog tail counts by the replicated K too");
        assert_eq!(refused.kind(), PublicErrorKind::OutcomeUnknown);
        // No designation of this node at the admitted epoch: never released.
        let refused = service(configured_one, None)
            .wait_for_commit_quorum(admitted, commit)
            .await
            .expect_err("a release with no designation policy fails closed");
        assert_eq!(refused.kind(), PublicErrorKind::OutcomeUnknown);

        assert!(
            shared
                .acknowledge_counted(hold(holds[1], committed))
                .expect("advance the second voter")
        );
        let _ = ack_tx.send(3);
        service(configured_one, Some(quorum(2)))
            .wait_for_commit_quorum(admitted, commit)
            .await
            .expect("two voters and the primary hold it");
        service(
            crate::config::CommitAcknowledgementMode::Local,
            Some(quorum(1)),
        )
        .wait_for_commit_quorum(admitted, commit)
        .await
        .expect("the replicated quorum of one is met");
        drop(writer);
    }

    // req: MIG-022
    #[tokio::test]
    async fn contextual_reaction_and_mutating_admin_contract_operations_honor_cutover_hold_gate() {
        use riffdb_service::{
            ContextualCausationToken, ContractSource, EventConsumerSelection, QueryParameters,
            RequestControl, SourceName,
        };
        use riffdb_storage_api::{
            CapabilityGrantV1, CapabilityPermissionKindV1, CapabilityPermissionV1,
            CapabilityPermissionsV1, PartitionScopeV1,
        };
        use riffdb_testkit::authorization::{
            AuthorizationFixture, AuthorizationFixtureConfig, AuthorizationFixtureTimes,
        };
        use riffdb_types::{
            ActorId, ActorKind, Audience, EventConsumerName, ReactiveModuleHash,
            ReactiveOperationName, RequestId, Timestamp,
        };
        use std::collections::BTreeMap;
        use std::num::NonZeroU16;
        use std::task::{Context, Poll, Waker};
        use std::time::Instant;

        let gate = Arc::new(crate::cutover_hold_gate::CutoverHoldGate::with_bounds(
            8,
            Duration::from_secs(3),
        ));
        gate.begin_hold();
        let route = Arc::new(RecordingRoute {
            deployments: Mutex::new(Vec::new()),
            gate: Some(Arc::clone(&gate)),
        });
        let proxy = LifecycleApplicationService::new(route);

        let grant = CapabilityGrantV1::new(
            TenantScope::Global,
            PartitionScopeV1::All,
            CapabilityPermissionsV1::new(vec![
                CapabilityPermissionV1::unparameterized(CapabilityPermissionKindV1::ReadHealth)
                    .expect("perm"),
            ])
            .expect("perms"),
            Vec::new(),
            NonZeroU16::MIN,
            Vec::new(),
        )
        .expect("grant");
        let auth_fixture = AuthorizationFixture::new(AuthorizationFixtureConfig::new(
            DatabaseId::from_bytes([0x01, 0x8f, 0, 0, 0, 0, 0x70, 0, 0x80, 0, 0, 0, 0, 0, 0, 1])
                .expect("db id"),
            Environment::new("production").expect("env"),
            ActorId::new("cutover-test-actor").expect("actor id"),
            ActorKind::Service,
            Audience::new("riffdb-cutover-test").expect("audience"),
            AuthorizationFixtureTimes::new(
                Timestamp::new(10, 0).expect("t1"),
                Timestamp::new(20, 0).expect("t2"),
                Timestamp::new(14, 0).expect("t3"),
            ),
            grant,
        ))
        .expect("auth fixture");
        let dummy_ctx = |seed: u8| {
            RequestContext::from_authenticated_mcp_http(
                RequestId::from_unix_milliseconds_and_random(10, [seed; 10]).expect("req id"),
                auth_fixture.authenticated_principal().clone(),
                RequestControl::new(Instant::now() + Duration::from_secs(30)).0,
                None,
            )
        };

        let selection = EventConsumerSelection::new(
            ReactiveModuleHash::from_bytes([9; 32]),
            ReactiveOperationName::new("OnRowSaved").expect("op name"),
            QueryParameters::checked(BTreeMap::new()).expect("empty params"),
            EventConsumerName::new("worker-1").expect("consumer name"),
        );
        let command = ExecuteCommandRequest::new(
            SourceName::new("SaveRow").expect("cmd"),
            None,
            SubmittedRecord::new_command_input(vec![riffdb_service::SubmittedField::new(
                SubmittedFieldIdentity::Name(SourceName::new("id").expect("field")),
                SubmittedValue::U64(1),
            )])
            .expect("input"),
        )
        .expect("cmd req");
        let reaction_req = ExecuteContextualReactionRequest::new(
            selection,
            ContextualCausationToken::checked(vec![1; 48]).expect("causation token"),
            "ReactRow".to_owned(),
            command,
        )
        .expect("reaction req");

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        let mut reaction_fut = proxy.execute_contextual_reaction(dummy_ctx(1), reaction_req);
        assert!(
            matches!(reaction_fut.as_mut().poll(&mut cx), Poll::Pending),
            "Hosted MCP execute_contextual_reaction must park on CutoverHoldGate while holding"
        );
        assert_eq!(gate.parked_waiter_count(), 1);

        let deploy_req = DeployContractRequest::new(
            ContractSource::new("contract T version 1 {}").expect("source"),
            None,
        )
        .expect("deploy req");
        let mut deploy_fut = proxy.deploy_contract(dummy_ctx(2), deploy_req);
        assert!(
            matches!(deploy_fut.as_mut().poll(&mut cx), Poll::Pending),
            "deploy_contract must park on CutoverHoldGate while holding"
        );
        assert_eq!(gate.parked_waiter_count(), 2);

        drop(reaction_fut);
        drop(deploy_fut);
        assert_eq!(gate.parked_waiter_count(), 0);
        gate.release_hold();
    }

    // req: REP-003, MIG-023
    #[test]
    fn a_terminal_value_of_either_migration_receipt_is_an_outcome() {
        use riffdb_service::{
            ContractMigrationObservationPhase as Phase,
            OnlineContractMigrationObservationPhase as Online,
        };
        for phase in [
            Phase::Succeeded,
            Phase::FailedClosed,
            Phase::FailedRolledBack,
        ] {
            assert!(releases_migration_outcome(phase, None));
            assert!(releases_migration_outcome(phase, Some(Online::CuttingOver)));
        }
        // The online receipt may be terminal while the operation phase still
        // reports progress: the cutover, abort or failure is already reported.
        for online in [Online::Complete, Online::FailedClosed, Online::Aborted] {
            assert!(releases_migration_outcome(Phase::Publishing, Some(online)));
            assert!(releases_migration_outcome(Phase::Accepted, Some(online)));
        }
        for online in [
            Online::Snapshotting,
            Online::Backfilling,
            Online::Paused,
            Online::CatchingUp,
            Online::CuttingOver,
            Online::Proposed,
            Online::Activating,
        ] {
            assert!(!releases_migration_outcome(
                Phase::Transforming,
                Some(online)
            ));
        }
        assert!(!releases_migration_outcome(Phase::Accepted, None));
    }

    /// A primary over real storage whose admission is bound to control-plane
    /// cells this test writes, with the lifecycle proxy as the inner service.
    struct ControlAdmissionFixture {
        real: crate::real_storage_support::RealStorage,
        service: ProductionApplicationService,
        writer: riffdb_commit::AuthorityWriter,
        vote: Arc<riffdb_commit::ControlVoteCell>,
        control: Arc<riffdb_commit::ControlAdmission>,
    }

    /// A read-index round every majority acknowledges: the release check
    /// after it alone decides, so the tests observe decision 5's recheck.
    struct ConfirmingRound;

    impl riffdb_commit::ControlConfirmationRound for ConfirmingRound {
        fn confirm(
            &self,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send + '_>> {
            Box::pin(async { true })
        }
    }

    fn control_epoch(value: u64) -> riffdb_types::LeadershipEpochV1 {
        riffdb_types::LeadershipEpochV1::new(value).expect("nonzero epoch")
    }

    impl ControlAdmissionFixture {
        /// The node leads at epoch 1, its vote maps there and its store writes
        /// there. The lease never ends: a primary whose clock runs slow beyond
        /// the bound still believes itself leased.
        fn open(label: &str) -> Self {
            Self::open_with(
                label,
                riffdb_commit::AuthorityInstant::UNBOUNDED,
                Arc::new(riffdb_commit::MonotonicLeaseClock::new()),
            )
        }

        /// As [`Self::open`], with the lease ending at `deadline` on `clock`.
        fn open_with(
            label: &str,
            deadline: riffdb_commit::AuthorityInstant,
            clock: Arc<dyn riffdb_commit::ControlLeaseClock>,
        ) -> Self {
            let real = crate::real_storage_support::RealStorage::open(label);
            let authority = Arc::new(riffdb_commit::AdmissionAuthorityCell::closed());
            let writer = authority.try_claim_writer().expect("the only writer");
            let vote = Arc::new(riffdb_commit::ControlVoteCell::new());
            vote.publish(control_epoch(1));
            writer.open(control_epoch(1), deadline);
            let control = Arc::new(riffdb_commit::ControlAdmission::new(
                authority,
                Arc::clone(&vote),
                clock,
                Some(control_epoch(1)),
            ));
            let service = ProductionApplicationService::new(
                Arc::new(LifecycleApplicationService::new(Arc::new(
                    RecordingRoute::default(),
                ))),
                real.storage.clone(),
                Arc::new(DeterministicDigestProvider),
                real.database_id,
                Environment::new("production").expect("environment"),
            )
            .with_control_admission(Some((
                Arc::clone(&control),
                riffdb_commit::ControlReleaseGate::new(Arc::new(ConfirmingRound)),
            )));
            Self {
                real,
                service,
                writer,
                vote,
                control,
            }
        }

        /// One administrative write through the gate whose commit, durable
        /// once it returns, runs `after_durable` before the release check.
        async fn write(
            &self,
            commits: &std::sync::atomic::AtomicUsize,
            after_durable: impl FnOnce() + Send,
        ) -> Result<(), riffdb_errors::PublicErrorKind> {
            self.service
                .gated_retire(|| {
                    commits.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                    after_durable();
                    Box::pin(async { Ok(()) })
                })
                .await
                .map_err(|failure| failure.public_error().expect("public error").kind())
        }
    }

    /// Annex 4.9 (coordinator ruling H1): under quorum acknowledgement a
    /// linearizable read observes only committed state. While the store's
    /// tail is durable here but not quorum-acknowledged, a gated read is
    /// unavailable after the quorum timeout rather than answering a state a
    /// successor may never hold; once the quorum acknowledges the tail, the
    /// same read answers.
    // req: CPC-020
    #[tokio::test]
    async fn a_quorum_linearizable_read_waits_for_exactly_its_snapshot_head() {
        // The authoritative entity read reports the application head of its
        // own snapshot: empty before any commit, then the committed head.
        let probe_storage = crate::real_storage_support::RealStorage::open("snapshot-head-probe");
        let entity = riffdb_types::EntityTypeId::new(1).expect("entity type");
        let mut key = riffdb_types::EntityKeyBuilder::new(entity);
        key.push_u64(7).expect("key");
        let target = riffdb_storage_api::EntityTarget::new(entity, key.finish().expect("key"))
            .expect("target");
        let (absent, empty) = probe_storage
            .storage
            .read_entity_at_snapshot_head(&target)
            .expect("read");
        assert_eq!((absent, empty), (None, None), "no commit, no head");
        let probe = riffdb_service::SnapshotHeadProbe::new();
        assert_eq!(probe.observed(), None, "nothing recorded yet");
        probe.record(empty);
        assert_eq!(
            probe.observed(),
            Some(None),
            "an empty snapshot is recorded"
        );
        probe.record(Some(sequence(4)));
        probe.record(Some(sequence(2)));
        assert_eq!(
            probe.observed(),
            Some(Some(sequence(4))),
            "several snapshots keep the highest head"
        );

        fn sequence(value: u64) -> riffdb_types::CommitSequence {
            riffdb_types::CommitSequence::new(value).expect("sequence")
        }

        use std::num::NonZeroU32;
        use std::time::Duration;

        use riffdb_errors::PublicErrorKind;
        use riffdb_storage_api::{
            ReplicationSourceHoldIdV1, ReplicationSourceHoldKindV1, ReplicationSourceHoldV1,
        };

        let real = crate::real_storage_support::RealStorage::open("quorum-linearizable-read");
        let shared = real.storage.shared_read_ports();
        let initial = shared
            .observe_replication_source_progress_v3()
            .expect("observe")
            .history();
        let lineage = initial.lineage();
        let follower = ReplicationSourceHoldIdV1::new([0xA1; 16]).expect("hold id");
        assert!(
            shared
                .register_replication_source_hold_v3(ReplicationSourceHoldV1::new(
                    follower,
                    ReplicationSourceHoldKindV1::FollowerAcknowledgement,
                    lineage,
                    initial.tail(),
                ))
                .expect("register")
        );
        // A write is durable here; its follower has not acknowledged it.
        let written = shared
            .record_application_commit_sequence_for_test(
                riffdb_types::CommitSequence::new(1).expect("sequence"),
            )
            .expect("commit");
        let authority = Arc::new(riffdb_commit::AdmissionAuthorityCell::closed());
        let writer = authority.try_claim_writer().expect("the only writer");
        let vote = Arc::new(riffdb_commit::ControlVoteCell::new());
        vote.publish(control_epoch(1));
        writer.open(control_epoch(1), riffdb_commit::AuthorityInstant::UNBOUNDED);
        let control = Arc::new(riffdb_commit::ControlAdmission::new(
            authority,
            vote,
            Arc::new(riffdb_commit::MonotonicLeaseClock::new()),
            Some(control_epoch(1)),
        ));
        let (ack_tx, ack_rx) = tokio::sync::watch::channel(0_u64);
        let service = ProductionApplicationService::new(
            Arc::new(LifecycleApplicationService::new(Arc::new(
                RecordingRoute::default(),
            ))),
            real.storage.clone(),
            Arc::new(DeterministicDigestProvider),
            real.database_id,
            Environment::new("production").expect("environment"),
        )
        .with_control_admission(Some((
            Arc::clone(&control),
            riffdb_commit::ControlReleaseGate::new(Arc::new(ConfirmingRound)),
        )))
        .with_acknowledged_points(Some(test_points()))
        .with_commit_quorum(
            crate::config::CommitAcknowledgementMode::Quorum {
                required_followers: NonZeroU32::new(1).expect("one follower"),
                timeout: Duration::from_millis(50),
            },
            Some(ack_rx),
        );
        let read = || {
            let admission = control.admit().expect("admitted");
            // The read's snapshot saw the write at sequence 1.
            service.linearizable_read(
                Some(admission),
                |_| Some(Some(sequence(1))),
                Box::pin(async { Ok(()) }),
            )
        };
        let dirty = read()
            .await
            .map_err(|failure| failure.public_error().expect("public error").kind());
        assert_eq!(
            dirty,
            Err(PublicErrorKind::StorageUnavailable),
            "a read never answers over an unacknowledged durable write"
        );
        assert!(
            shared
                .acknowledge_counted(ReplicationSourceHoldV1::new(
                    follower,
                    ReplicationSourceHoldKindV1::FollowerAcknowledgement,
                    lineage,
                    written.tail(),
                ))
                .expect("acknowledge")
        );
        let _ = ack_tx.send(1);
        assert!(read().await.is_ok(), "an acknowledged state is answered");

        // Hazard (a): a write committed after a read's snapshot, and not yet
        // acknowledged, never delays that read. The read future commits
        // sequence 2 after its snapshot at sequence 1 was taken.
        let admission = control.admit().expect("admitted");
        let later = real.storage.clone();
        let answered = service
            .linearizable_read(
                Some(admission),
                |_| Some(Some(sequence(1))),
                Box::pin(async move {
                    later
                        .shared_read_ports()
                        .record_application_commit_sequence_for_test(sequence(2))
                        .expect("a later commit");
                    Ok(())
                }),
            )
            .await;
        assert!(
            answered.is_ok(),
            "a later unacknowledged write does not hold an earlier snapshot's read"
        );
        drop(writer);
    }

    /// CPC-005: a primary that stepped down to a higher vote, with its
    /// authority cell still open and its lease still unexpired (its clock
    /// runs slow beyond the bound, so it never sees the lease end), releases
    /// nothing durable once the vote reaches its vote cell: the write that
    /// was durable when the vote moved answers `OutcomeUnknown`, and every
    /// later request is refused before it commits. Deterministic: the vote
    /// moves at a fixed point between durability and release.
    // req: CPC-005
    #[tokio::test]
    async fn a_primary_stepped_down_to_a_higher_vote_releases_nothing_durable() {
        use riffdb_errors::PublicErrorKind;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let fixture = ControlAdmissionFixture::open("control-admission-vote-moves");
        let commits = AtomicUsize::new(0);
        assert_eq!(fixture.write(&commits, || {}).await, Ok(()));
        assert_eq!(commits.load(Ordering::Acquire), 1);

        // The write is durable, then the node votes for a higher term before
        // its release: the authority cell, which follows the library's
        // metrics asynchronously, still names epoch 1 with an open lease.
        let vote = Arc::clone(&fixture.vote);
        assert_eq!(
            fixture
                .write(&commits, move || vote.publish(control_epoch(2)))
                .await,
            Err(PublicErrorKind::OutcomeUnknown)
        );
        assert_eq!(commits.load(Ordering::Acquire), 2);
        assert_eq!(
            fixture.control.data_epoch(),
            Some(control_epoch(1)),
            "the store still writes at the epoch the cell names"
        );

        // Nothing more is admitted, so nothing more commits.
        for _ in 0..3 {
            assert_eq!(
                fixture.write(&commits, || {}).await,
                Err(PublicErrorKind::StorageUnavailable)
            );
        }
        assert_eq!(commits.load(Ordering::Acquire), 2);
        drop(fixture.real);
    }

    /// A lease clock that runs at a quarter of the rate of real time, far
    /// beyond the bound decision 7 assumes. The test sets real time; the
    /// node reads `real / 4`.
    struct SlowLeaseClock(std::sync::atomic::AtomicU64);

    impl SlowLeaseClock {
        const RATE_DIVISOR: u64 = 4;

        fn set_real(&self, nanos: u64) {
            self.0.store(nanos, std::sync::atomic::Ordering::Release);
        }
    }

    impl riffdb_commit::ControlLeaseClock for SlowLeaseClock {
        fn now(&self) -> riffdb_commit::AuthorityInstant {
            riffdb_commit::AuthorityInstant::from_nanos(
                self.0.load(std::sync::atomic::Ordering::Acquire) / Self::RATE_DIVISOR,
            )
        }
    }

    /// CPC-005, CPC-008: the same as above with a finite lease and a lease
    /// clock whose rate error is beyond the bound. Real time has passed the
    /// lease deadline, so every voter may already have voted for a higher
    /// term, yet the slow clock still reads the lease as unexpired. Only the
    /// vote cell fences the node: once the vote reaches it, the write durable
    /// at that moment answers `OutcomeUnknown` and nothing later commits.
    /// Deterministic: the clock is set, never slept on.
    // req: CPC-005, CPC-008
    #[tokio::test]
    async fn a_slow_clock_primary_stepped_down_to_a_higher_vote_releases_nothing_durable() {
        use riffdb_errors::PublicErrorKind;
        use std::sync::atomic::{AtomicUsize, Ordering};

        const LEASE: u64 = 1_000_000_000;
        let clock = Arc::new(SlowLeaseClock(std::sync::atomic::AtomicU64::new(0)));
        let fixture = ControlAdmissionFixture::open_with(
            "control-admission-slow-clock",
            riffdb_commit::AuthorityInstant::from_nanos(LEASE),
            Arc::clone(&clock) as Arc<dyn riffdb_commit::ControlLeaseClock>,
        );
        let commits = AtomicUsize::new(0);
        assert_eq!(fixture.write(&commits, || {}).await, Ok(()));

        // Real time is now three leases past the deadline; the slow clock
        // reads three quarters of a lease, so the node still admits.
        clock.set_real(3 * LEASE);
        assert!(
            riffdb_commit::ControlLeaseClock::now(clock.as_ref()).as_nanos() < LEASE,
            "the slow clock has not reached the deadline"
        );
        assert_eq!(fixture.write(&commits, || {}).await, Ok(()));
        assert_eq!(commits.load(Ordering::Acquire), 2);

        // A voter, whose own clock is correct, votes for a higher term; the
        // vote reaches this node's cell between durability and release.
        let vote = Arc::clone(&fixture.vote);
        assert_eq!(
            fixture
                .write(&commits, move || vote.publish(control_epoch(2)))
                .await,
            Err(PublicErrorKind::OutcomeUnknown)
        );
        assert_eq!(commits.load(Ordering::Acquire), 3);
        assert!(
            riffdb_commit::ControlLeaseClock::now(clock.as_ref()).as_nanos() < LEASE,
            "the lease still reads unexpired: only the vote fenced the release"
        );
        for _ in 0..3 {
            assert_eq!(
                fixture.write(&commits, || {}).await,
                Err(PublicErrorKind::StorageUnavailable)
            );
        }
        assert_eq!(commits.load(Ordering::Acquire), 3);
        drop(fixture.real);
    }

    /// CPC-005: admission needs the cell open at the epoch the store writes
    /// at; a closed cell, an expired lease, or a designation the data plane
    /// has not moved to yet admits nothing, and a cell that closes between
    /// durability and release answers `OutcomeUnknown`.
    // req: CPC-005
    #[tokio::test]
    async fn admission_and_release_follow_the_cell_the_lease_and_the_data_epoch() {
        use riffdb_errors::PublicErrorKind;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let fixture = ControlAdmissionFixture::open("control-admission-cell");
        let commits = AtomicUsize::new(0);

        // Designated at epoch 2 (vote and cell), the store still at epoch 1.
        fixture.vote.publish(control_epoch(2));
        fixture
            .writer
            .open(control_epoch(2), riffdb_commit::AuthorityInstant::UNBOUNDED);
        assert_eq!(
            fixture.write(&commits, || {}).await,
            Err(PublicErrorKind::StorageUnavailable)
        );
        assert_eq!(commits.load(Ordering::Acquire), 0);
        // Once the data plane has moved, the new generation admits.
        fixture.control.set_data_epoch(control_epoch(2));
        assert_eq!(fixture.write(&commits, || {}).await, Ok(()));
        assert_eq!(commits.load(Ordering::Acquire), 1);

        // The lease ended: a deadline at the clock's origin is always past.
        fixture.writer.open(
            control_epoch(2),
            riffdb_commit::AuthorityInstant::from_nanos(0),
        );
        assert_eq!(
            fixture.write(&commits, || {}).await,
            Err(PublicErrorKind::StorageUnavailable)
        );
        assert_eq!(commits.load(Ordering::Acquire), 1);

        // Open again, then closed between durability and release.
        fixture
            .writer
            .open(control_epoch(2), riffdb_commit::AuthorityInstant::UNBOUNDED);
        let writer = &fixture.writer;
        assert_eq!(
            fixture.write(&commits, || writer.close()).await,
            Err(PublicErrorKind::OutcomeUnknown)
        );
        assert_eq!(commits.load(Ordering::Acquire), 2);
    }
}
