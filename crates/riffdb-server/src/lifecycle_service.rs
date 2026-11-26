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
    AbortContractMigrationRequest, AdministrationApplication, ApplicationCatalogRequest,
    ApplicationCatalogResult, ApplicationInstallationApplication,
    ApplicationInstallationOperationResult, ApplicationReimportApplication,
    ApplicationReimportOperationRequestV1, ApplicationReimportOperationResultV1,
    ApplyApplicationReimportPageRequestV1, ApplyContractMigrationRequest,
    CheckContractMigrationRequest, CheckSymbolicQueryResult, CommandApplication, CommitApplication,
    CompileSymbolicQueryRequest, ConsumeContextualSubscriptionRequest,
    ConsumeContextualSubscriptionResult, ConsumeEventStreamRequest, ConsumeEventStreamResult,
    ContextualSubscriptionApplication, ContractApplication, ContractMigrationApplication,
    ContractMigrationStartResult, ContractValidationResult, ControlContractMigrationResult,
    CreateCapabilityInvocation, CreateCapabilityResult, CreateOfflineBackupRequest,
    DeployContractRequest, DeployContractResult, DeployQueryModuleRequest, DeployQueryModuleResult,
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

/// Outcome of the `retire_follower` admission gate (`D-09`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RetireFollowerGate {
    /// The primary lease is not valid, or the evidence could not be read.
    Refused,
    /// Commit, then wait for the configured acknowledgement quorum.
    AwaitQuorum,
    /// Commit under a valid lease without waiting: the target is positively
    /// dead and the voters not known to be dead cannot reach the quorum.
    SkipQuorumWaitTargetDead,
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

fn unavailable<T>() -> ServiceFuture<'static, T> {
    Box::pin(async { Err(PublicError::storage_unavailable().into()) })
}

macro_rules! delegate_operation {
    (
        $trait_name:ident {
            $(
                $method:ident(
                    $( $arg:ident: $arg_type:ty ),* $(,)?
                ) -> $result_type:ty => $operation:ident;
            )*
        }
    ) => {
        impl $trait_name for LifecycleApplicationService {
            $(
                fn $method(
                    &self,
                    $( $arg: $arg_type, )*
                ) -> ServiceFuture<'_, $result_type> {
                    match self.route.try_acquire_cutover_permit() {
                        None => {
                            let Some(service) = self.admit(ServiceOperationV1::$operation) else {
                                return unavailable();
                            };
                            Box::pin(async move { service.$method($( $arg ),*).await })
                        }
                        Some(CutoverPermitAttempt::Immediate(guard)) => {
                            let Some(service) = self.admit(ServiceOperationV1::$operation) else {
                                drop(guard);
                                return unavailable();
                            };
                            Box::pin(async move {
                                let _guard = guard;
                                service.$method($( $arg ),*).await
                            })
                        }
                        Some(CutoverPermitAttempt::Rejected(err)) => {
                            Box::pin(async move { Err(err.into()) })
                        }
                        Some(CutoverPermitAttempt::Parked(parked_fut)) => {
                            let route = Arc::clone(&self.route);
                            Box::pin(async move {
                                let _guard = match parked_fut.await {
                                    Ok(guard) => guard,
                                    Err(err) => return Err(err.into()),
                                };
                                let Some(service) =
                                    route.admit_authenticated(ServiceOperationV1::$operation)
                                else {
                                    return Err(PublicError::storage_unavailable().into());
                                };
                                service.$method($( $arg ),*).await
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
        match self.route.try_acquire_cutover_permit() {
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
                    let _guard = parked_fut.await?;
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
        match self.route.try_acquire_cutover_permit() {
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
                    let _guard = parked_fut.await?;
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
        match self.route.try_acquire_cutover_permit() {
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
                    let _guard = parked_fut.await?;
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
        match self.route.try_acquire_cutover_permit() {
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
                    let _guard = parked_fut.await?;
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
        match self.route.try_acquire_cutover_permit() {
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
                    let _guard = parked_fut.await?;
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
            request: EventConsumerLeaseSelection
        ) -> EventConsumerMutationResult => AcknowledgeEventStream;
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
    fn acknowledge_promotion_receipt_loss(
        &self,
        context: RequestContext,
        request: riffdb_service::AcknowledgePromotionReceiptLossRequest,
    ) -> ServiceFuture<'_, riffdb_service::AcknowledgePromotionReceiptLossResult> {
        const OPERATION: ServiceOperationV1 = ServiceOperationV1::AcknowledgePromotionReceiptLoss;
        match self.route.try_acquire_cutover_permit() {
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
                    let _guard = parked_fut.await?;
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
        match self.route.try_acquire_cutover_permit() {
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
                    let _guard = parked_fut.await?;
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
        match self.route.try_acquire_cutover_permit() {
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
                    let _guard = parked_fut.await?;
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
        match self.route.try_acquire_cutover_permit() {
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
                Box::pin(async move {
                    let _guard = parked_fut.await?;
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
        match self.route.try_acquire_cutover_permit() {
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
                    let _guard = parked_fut.await?;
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
        match self.route.try_acquire_cutover_permit() {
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
                    let _guard = parked_fut.await?;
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
        match self.route.try_acquire_cutover_permit() {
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
                    let _guard = parked_fut.await?;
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
        match self.route.try_acquire_cutover_permit() {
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
                    let _guard = parked_fut.await?;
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
        match self.route.try_acquire_cutover_permit() {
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
                    let _guard = parked_fut.await?;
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
    commit_acknowledgement: crate::config::CommitAcknowledgementMode,
    follower_ack_receiver: Option<tokio::sync::watch::Receiver<u64>>,
    quorum_voters: Option<Vec<riffdb_storage_api::ReplicationSourceHoldIdV1>>,
    primary_lease: Option<Arc<crate::replication_source::PrimaryQuorumLeaseTracker>>,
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
            follower_ack_receiver: None,
            quorum_voters: None,
            primary_lease: None,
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

    pub(crate) fn with_quorum_voters(
        mut self,
        quorum_voters: Option<Vec<riffdb_storage_api::ReplicationSourceHoldIdV1>>,
    ) -> Self {
        self.quorum_voters = quorum_voters;
        self
    }

    pub(crate) fn with_primary_lease(
        mut self,
        primary_lease: Option<Arc<crate::replication_source::PrimaryQuorumLeaseTracker>>,
    ) -> Self {
        if self.quorum_voters.is_none()
            && let Some(ref lease) = primary_lease
        {
            self.quorum_voters = Some(lease.voters().to_vec());
        }
        self.primary_lease = primary_lease;
        self
    }

    /// Decides how `retire_follower` is admitted at monotonic instant `now`.
    ///
    /// The primary lease is enforced in every case. The quorum wait is skipped
    /// only on positive evidence that waiting cannot succeed: the lease tracker
    /// has heard nothing from the target voter for
    /// `DEAD_VOTER_LEASE_MULTIPLE` lease periods, and fewer than
    /// `required_followers` other registered voters remain that are not
    /// presumed dead by the same measure. A follower that merely trails the
    /// tail, a non-voter target, and a primary without a lease tracker (which
    /// has no acknowledgement recency signal) always wait.
    fn retire_follower_gate(
        &self,
        target: riffdb_storage_api::ReplicationSourceHoldIdV1,
        now: std::time::Instant,
    ) -> RetireFollowerGate {
        if self
            .primary_lease
            .as_ref()
            .is_some_and(|lease| !lease.check_or_fence(now))
        {
            return RetireFollowerGate::Refused;
        }
        let crate::config::CommitAcknowledgementMode::Quorum {
            required_followers, ..
        } = self.commit_acknowledgement
        else {
            return RetireFollowerGate::AwaitQuorum;
        };
        let Some(lease) = self.primary_lease.as_ref() else {
            return RetireFollowerGate::AwaitQuorum;
        };
        let Some(presumed_dead) = lease.voters_presumed_dead(now) else {
            return RetireFollowerGate::AwaitQuorum;
        };
        if !presumed_dead.contains(&target) {
            return RetireFollowerGate::AwaitQuorum;
        }
        let possibly_live_others: Vec<_> = lease
            .voters()
            .iter()
            .copied()
            .filter(|voter| *voter != target && !presumed_dead.contains(voter))
            .collect();
        // Fail closed if replication source holds cannot be read.
        let Ok(assessment) = self
            .storage
            .shared_read_ports()
            .observe_follower_retire_assessment_for_voters_v3(Some(&possibly_live_others), target)
        else {
            return RetireFollowerGate::Refused;
        };
        if assessment.other_registered_followers >= required_followers.get() {
            RetireFollowerGate::AwaitQuorum
        } else {
            RetireFollowerGate::SkipQuorumWaitTargetDead
        }
    }

    /// Admits one follower retirement at monotonic instant `now` and runs
    /// `commit` under the gate's decision (`D-09`): refused before committing,
    /// committed then held for the acknowledgement quorum, or committed
    /// without that wait for a positively dead target.
    fn gated_retire<'a, T: Send + 'a>(
        &'a self,
        target: riffdb_storage_api::ReplicationSourceHoldIdV1,
        now: std::time::Instant,
        commit: impl FnOnce() -> ServiceFuture<'a, T> + Send + 'a,
    ) -> ServiceFuture<'a, T> {
        if self
            .primary_lease
            .as_ref()
            .is_some_and(|lease| lease.is_permanently_fenced())
        {
            return unavailable();
        }
        let await_quorum = match self.retire_follower_gate(target, now) {
            RetireFollowerGate::Refused => return unavailable(),
            RetireFollowerGate::AwaitQuorum => true,
            RetireFollowerGate::SkipQuorumWaitTargetDead => false,
        };
        Box::pin(async move {
            let result = commit().await?;
            if await_quorum {
                self.wait_for_current_changelog_quorum().await?;
            }
            Ok(result)
        })
    }

    fn ensure_primary_lease_valid(&self) -> bool {
        self.primary_lease
            .as_ref()
            .is_none_or(|lease| lease.check_or_fence(std::time::Instant::now()))
    }

    async fn wait_for_commit_quorum(
        &self,
        commit_sequence: riffdb_types::CommitSequence,
    ) -> Result<(), PublicError> {
        if !self.ensure_primary_lease_valid() {
            return Err(PublicError::outcome_unknown());
        }
        let crate::config::CommitAcknowledgementMode::Quorum {
            required_followers,
            timeout,
        } = self.commit_acknowledgement
        else {
            return Ok(());
        };
        let Some(ref ack_receiver) = self.follower_ack_receiver else {
            return Err(PublicError::outcome_unknown());
        };
        let mut rx = ack_receiver.clone();
        let shared = self.storage.shared_read_ports();
        let quorum_voters = self.quorum_voters.clone();
        let primary_lease = self.primary_lease.clone();
        tokio::time::timeout(timeout, async move {
            loop {
                if primary_lease
                    .as_ref()
                    .is_some_and(|lease| !lease.check_or_fence(std::time::Instant::now()))
                {
                    return Err(PublicError::outcome_unknown());
                }
                let _ = rx.borrow_and_update();
                let progress = shared
                    .observe_replication_source_progress_for_voters_v3(quorum_voters.as_deref())
                    .map_err(|_| PublicError::outcome_unknown())?;
                if progress
                    .has_quorum_acknowledged_application_commit(commit_sequence, required_followers)
                {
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
    async fn wait_for_current_changelog_quorum(&self) -> Result<(), PublicError> {
        if !self.ensure_primary_lease_valid() {
            return Err(PublicError::outcome_unknown());
        }
        let crate::config::CommitAcknowledgementMode::Quorum {
            required_followers,
            timeout,
        } = self.commit_acknowledgement
        else {
            return Ok(());
        };
        let Some(ref ack_receiver) = self.follower_ack_receiver else {
            return Err(PublicError::outcome_unknown());
        };
        let shared = self.storage.shared_read_ports();
        let quorum_voters = self.quorum_voters.clone();
        let initial_progress = shared
            .observe_replication_source_progress_for_voters_v3(quorum_voters.as_deref())
            .map_err(|_| PublicError::outcome_unknown())?;
        let target_point = initial_progress.history().tail();
        if shared
            .has_quorum_acknowledged_changelog_point_v3(
                &initial_progress,
                target_point,
                required_followers,
            )
            .map_err(|_| PublicError::outcome_unknown())?
        {
            return Ok(());
        }
        let mut rx = ack_receiver.clone();
        let primary_lease = self.primary_lease.clone();
        tokio::time::timeout(timeout, async move {
            loop {
                if primary_lease
                    .as_ref()
                    .is_some_and(|lease| !lease.check_or_fence(std::time::Instant::now()))
                {
                    return Err(PublicError::outcome_unknown());
                }
                let _ = rx.borrow_and_update();
                let progress = shared
                    .observe_replication_source_progress_for_voters_v3(quorum_voters.as_deref())
                    .map_err(|_| PublicError::outcome_unknown())?;
                if shared
                    .has_quorum_acknowledged_changelog_point_v3(
                        &progress,
                        target_point,
                        required_followers,
                    )
                    .map_err(|_| PublicError::outcome_unknown())?
                {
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

macro_rules! delegate_direct_operation {
    (
        $trait_name:ident {
            $(
                $method:ident(
                    $($arg_name:ident: $arg_type:ty),* $(,)?
                ) -> $result_type:ty;
            )*
        }
    ) => {
        impl $trait_name for ProductionApplicationService {
            $(
                fn $method(
                    &self,
                    $($arg_name: $arg_type),*
                ) -> ServiceFuture<'_, $result_type> {
                    if !self.ensure_primary_lease_valid() {
                        return unavailable();
                    }
                    let future = self.service.$method($($arg_name),*);
                    if self.primary_lease.is_none() {
                        return future;
                    }
                    Box::pin(async move {
                        let result = future.await?;
                        if !self.ensure_primary_lease_valid() {
                            return Err(PublicError::storage_unavailable().into());
                        }
                        Ok(result)
                    })
                }
            )*
        }
    };
}

impl ContractApplication for ProductionApplicationService {
    fn validate_contract(
        &self,
        context: RequestContext,
        request: ValidateContractRequest,
    ) -> ServiceFuture<'_, ContractValidationResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        self.service.validate_contract(context, request)
    }

    fn explain_command(
        &self,
        context: RequestContext,
        request: ExplainCommandRequest,
    ) -> ServiceFuture<'_, ExplainCommandResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        self.service.explain_command(context, request)
    }

    fn deploy_contract(
        &self,
        context: RequestContext,
        request: DeployContractRequest,
    ) -> ServiceFuture<'_, DeployContractResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        Box::pin(async move {
            let result = self.service.deploy_contract(context, request).await?;
            self.wait_for_current_changelog_quorum().await?;
            Ok(result)
        })
    }

    fn get_active_contract(
        &self,
        context: RequestContext,
        request: GetActiveContractRequest,
    ) -> ServiceFuture<'_, GetActiveContractResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        self.service.get_active_contract(context, request)
    }

    fn get_contract_version(
        &self,
        context: RequestContext,
        request: GetContractVersionRequest,
    ) -> ServiceFuture<'_, GetContractVersionResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        self.service.get_contract_version(context, request)
    }
}

impl ApplicationInstallationApplication for ProductionApplicationService {
    fn start_application_installation(
        &self,
        context: RequestContext,
        request: StartApplicationInstallationRequest,
    ) -> ServiceFuture<'_, ApplicationInstallationOperationResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        Box::pin(async move {
            let result = self
                .service
                .start_application_installation(context, request)
                .await?;
            self.wait_for_current_changelog_quorum().await?;
            Ok(result)
        })
    }

    fn get_application_installation(
        &self,
        context: RequestContext,
        request: GetApplicationInstallationRequest,
    ) -> ServiceFuture<'_, GetApplicationInstallationResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        self.service.get_application_installation(context, request)
    }
}

impl CommandApplication for ProductionApplicationService {
    fn execute_command(
        &self,
        context: RequestContext,
        request: ExecuteCommandRequest,
    ) -> ServiceFuture<'_, ExecuteCommandResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        let request = self.normalize_historical_replay_request(&context, request);
        Box::pin(async move {
            let result = self.service.execute_command(context, request).await?;
            match result {
                ExecuteCommandResult::Journaled(ref journaled) => {
                    self.wait_for_commit_quorum(journaled.commit_sequence())
                        .await?;
                }
                ExecuteCommandResult::ReadOnlyExecuted(_) => {
                    // Inline sagas return `ReadOnlyExecuted` after mutating
                    // authoritative saga state and child steps (M-5).
                    self.wait_for_current_changelog_quorum().await?;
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
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        Box::pin(async move {
            let result = self
                .service
                .resolve_command_outcome(context, request)
                .await?;
            if let ResolveCommandOutcomeResult::Found(ref recovered) = result {
                self.wait_for_commit_quorum(recovered.commit_sequence())
                    .await?;
            }
            Ok(result)
        })
    }

    fn recover_command_outcome(
        &self,
        context: RequestContext,
        request: ExecuteCommandRequest,
    ) -> ServiceFuture<'_, ResolveCommandOutcomeResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        // The submission is prepared exactly as execution prepares it, so the
        // input compared with the stored record is the input that would run.
        let request = self.normalize_historical_replay_request(&context, request);
        Box::pin(async move {
            let result = self
                .service
                .recover_command_outcome(context, request)
                .await?;
            if let ResolveCommandOutcomeResult::Found(ref recovered) = result {
                self.wait_for_commit_quorum(recovered.commit_sequence())
                    .await?;
            }
            Ok(result)
        })
    }
}

delegate_direct_operation! {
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
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        Box::pin(async move {
            let result = self.service.consume_event_stream(context, request).await?;
            self.wait_for_current_changelog_quorum().await?;
            Ok(result)
        })
    }

    fn acknowledge_event_stream(
        &self,
        context: RequestContext,
        request: EventConsumerLeaseSelection,
    ) -> ServiceFuture<'_, EventConsumerMutationResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        Box::pin(async move {
            let result = self
                .service
                .acknowledge_event_stream(context, request)
                .await?;
            self.wait_for_current_changelog_quorum().await?;
            Ok(result)
        })
    }

    fn negative_acknowledge_event_stream(
        &self,
        context: RequestContext,
        request: NegativeAcknowledgeEventStreamRequest,
    ) -> ServiceFuture<'_, EventConsumerMutationResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        Box::pin(async move {
            let result = self
                .service
                .negative_acknowledge_event_stream(context, request)
                .await?;
            self.wait_for_current_changelog_quorum().await?;
            Ok(result)
        })
    }

    fn seek_event_stream_consumer(
        &self,
        context: RequestContext,
        request: SeekEventStreamConsumerRequest,
    ) -> ServiceFuture<'_, EventConsumerMutationResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        Box::pin(async move {
            let result = self
                .service
                .seek_event_stream_consumer(context, request)
                .await?;
            self.wait_for_current_changelog_quorum().await?;
            Ok(result)
        })
    }

    fn retire_event_stream_consumer(
        &self,
        context: RequestContext,
        request: EventConsumerSelection,
    ) -> ServiceFuture<'_, EventConsumerMutationResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        Box::pin(async move {
            let result = self
                .service
                .retire_event_stream_consumer(context, request)
                .await?;
            self.wait_for_current_changelog_quorum().await?;
            Ok(result)
        })
    }

    fn get_event_stream_consumer_status(
        &self,
        context: RequestContext,
        request: EventConsumerSelection,
    ) -> ServiceFuture<'_, Option<EventConsumerPublicStatus>> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        self.service
            .get_event_stream_consumer_status(context, request)
    }
}

impl ContextualSubscriptionApplication for ProductionApplicationService {
    fn consume_contextual_subscription(
        &self,
        context: RequestContext,
        request: ConsumeContextualSubscriptionRequest,
    ) -> ServiceFuture<'_, ConsumeContextualSubscriptionResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        Box::pin(async move {
            let result = self
                .service
                .consume_contextual_subscription(context, request)
                .await?;
            self.wait_for_current_changelog_quorum().await?;
            Ok(result)
        })
    }

    fn acknowledge_contextual_subscription(
        &self,
        context: RequestContext,
        lease: EventConsumerLeaseSelection,
    ) -> ServiceFuture<'_, EventConsumerMutationResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        Box::pin(async move {
            let result = self
                .service
                .acknowledge_contextual_subscription(context, lease)
                .await?;
            self.wait_for_current_changelog_quorum().await?;
            Ok(result)
        })
    }

    fn negative_acknowledge_contextual_subscription(
        &self,
        context: RequestContext,
        lease: EventConsumerLeaseSelection,
        retry_delay: Duration,
    ) -> ServiceFuture<'_, EventConsumerMutationResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        Box::pin(async move {
            let result = self
                .service
                .negative_acknowledge_contextual_subscription(context, lease, retry_delay)
                .await?;
            self.wait_for_current_changelog_quorum().await?;
            Ok(result)
        })
    }

    fn get_contextual_subscription_status(
        &self,
        context: RequestContext,
        selection: EventConsumerSelection,
    ) -> ServiceFuture<'_, Option<EventConsumerPublicStatus>> {
        self.service
            .get_contextual_subscription_status(context, selection)
    }

    fn execute_contextual_reaction(
        &self,
        context: RequestContext,
        request: ExecuteContextualReactionRequest,
    ) -> ServiceFuture<'_, ExecuteCommandResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        Box::pin(async move {
            let result = self
                .service
                .execute_contextual_reaction(context, request)
                .await?;
            match result {
                ExecuteCommandResult::Journaled(ref journaled) => {
                    self.wait_for_commit_quorum(journaled.commit_sequence())
                        .await?;
                }
                ExecuteCommandResult::ReadOnlyExecuted(_) => {
                    self.wait_for_current_changelog_quorum().await?;
                }
            }
            Ok(result)
        })
    }
}

impl AdministrationApplication for ProductionApplicationService {
    fn acknowledge_promotion_receipt_loss(
        &self,
        context: RequestContext,
        request: riffdb_service::AcknowledgePromotionReceiptLossRequest,
    ) -> ServiceFuture<'_, riffdb_service::AcknowledgePromotionReceiptLossResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        Box::pin(async move {
            let result = self
                .service
                .acknowledge_promotion_receipt_loss(context, request)
                .await?;
            self.wait_for_current_changelog_quorum().await?;
            Ok(result)
        })
    }

    fn abandon_saga(
        &self,
        context: RequestContext,
        request: riffdb_service::AbandonSagaRequest,
    ) -> ServiceFuture<'_, riffdb_service::GetSagaResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        Box::pin(async move {
            let result = self.service.abandon_saga(context, request).await?;
            self.wait_for_current_changelog_quorum().await?;
            Ok(result)
        })
    }

    fn fence_replication_primary(
        &self,
        context: RequestContext,
        request: riffdb_service::FenceReplicationPrimaryRequest,
    ) -> ServiceFuture<'_, riffdb_service::FenceReplicationPrimaryResult> {
        // Direct authenticated primary fencing stays available regardless of lease state (ADR-0358).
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
        if self
            .primary_lease
            .as_ref()
            .is_some_and(|lease| lease.is_permanently_fenced())
        {
            return unavailable();
        }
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
            CreateCapabilityInvocation::Normal { .. } => match self.commit_acknowledgement {
                crate::config::CommitAcknowledgementMode::Local => (false, true),
                crate::config::CommitAcknowledgementMode::Quorum {
                    required_followers, ..
                } => {
                    let Ok(progress) = self
                        .storage
                        .shared_read_ports()
                        .observe_replication_source_progress_for_voters_v3(
                            self.quorum_voters.as_deref(),
                        )
                    else {
                        return unavailable();
                    };
                    let registered_followers = progress.follower_count();
                    let live_followers =
                        registered_followers.saturating_sub(progress.degraded_followers());
                    match self.primary_lease.as_ref() {
                        Some(lease) if lease.is_awaiting_initial_lease() => (false, true),
                        Some(_) => (true, live_followers >= required_followers.get()),
                        None if is_initial_replication_bootstrap && registered_followers == 0 => {
                            (false, true)
                        }
                        None => (true, live_followers >= required_followers.get()),
                    }
                }
            },
        };
        // Pre-check both lease validity and quorum reachability before committing
        // locally so a one-time secret token is never committed and dropped when
        // quorum acknowledgement cannot succeed.
        if await_quorum && (!quorum_reachable || !self.ensure_primary_lease_valid()) {
            return unavailable();
        }
        Box::pin(async move {
            let result = self.service.create_capability(invocation).await?;
            if await_quorum {
                self.wait_for_current_changelog_quorum().await?;
            }
            Ok(result)
        })
    }

    fn register_follower(
        &self,
        context: RequestContext,
        request: riffdb_service::RegisterFollowerRequest,
    ) -> ServiceFuture<'_, riffdb_service::RegisterFollowerResult> {
        // Initial follower enrollment remains open while awaiting the first voter lease.
        if self
            .primary_lease
            .as_ref()
            .is_some_and(|lease| lease.is_permanently_fenced())
        {
            return unavailable();
        }
        let await_quorum = self
            .primary_lease
            .as_ref()
            .is_some_and(|lease| !lease.is_awaiting_initial_lease());
        if await_quorum && !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        Box::pin(async move {
            let result = self.service.register_follower(context, request).await?;
            if await_quorum {
                self.wait_for_current_changelog_quorum().await?;
            }
            Ok(result)
        })
    }

    fn retire_follower(
        &self,
        context: RequestContext,
        request: riffdb_service::RetireFollowerRequest,
    ) -> ServiceFuture<'_, riffdb_service::RetireFollowerResult> {
        let target = request.target().hold_id();
        self.gated_retire(target, std::time::Instant::now(), move || {
            self.service.retire_follower(context, request)
        })
    }

    fn revoke_capability(
        &self,
        context: RequestContext,
        request: RevokeCapabilityRequest,
    ) -> ServiceFuture<'_, RevokeCapabilityResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        Box::pin(async move {
            let result = self.service.revoke_capability(context, request).await?;
            self.wait_for_current_changelog_quorum().await?;
            Ok(result)
        })
    }

    fn list_pending_outbox_deliveries(
        &self,
        context: RequestContext,
        request: ListPendingOutboxDeliveriesRequest,
    ) -> ServiceFuture<'_, ListPendingOutboxDeliveriesResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        let future = self
            .service
            .list_pending_outbox_deliveries(context, request);
        if self.primary_lease.is_none() {
            return future;
        }
        Box::pin(async move {
            let result = future.await?;
            if !self.ensure_primary_lease_valid() {
                return Err(PublicError::storage_unavailable().into());
            }
            Ok(result)
        })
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
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        self.service.describe_symbolic_contract(context, request)
    }

    fn get_application_catalog(
        &self,
        context: RequestContext,
        request: ApplicationCatalogRequest,
    ) -> ServiceFuture<'_, ApplicationCatalogResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        self.service.get_application_catalog(context, request)
    }

    fn check_symbolic_query(
        &self,
        context: RequestContext,
        request: CompileSymbolicQueryRequest,
    ) -> ServiceFuture<'_, CheckSymbolicQueryResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        self.service.check_symbolic_query(context, request)
    }

    fn explain_symbolic_query(
        &self,
        context: RequestContext,
        request: CompileSymbolicQueryRequest,
    ) -> ServiceFuture<'_, ExplainSymbolicQueryResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        self.service.explain_symbolic_query(context, request)
    }

    fn execute_symbolic_query(
        &self,
        context: RequestContext,
        request: ExecuteSymbolicQueryRequest,
    ) -> ServiceFuture<'_, ExecuteSymbolicQueryResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        self.service.execute_symbolic_query(context, request)
    }

    fn deploy_query_module(
        &self,
        context: RequestContext,
        request: DeployQueryModuleRequest,
    ) -> ServiceFuture<'_, DeployQueryModuleResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        Box::pin(async move {
            let result = self.service.deploy_query_module(context, request).await?;
            self.wait_for_current_changelog_quorum().await?;
            Ok(result)
        })
    }

    fn deploy_reactive_module(
        &self,
        context: RequestContext,
        request: DeployReactiveModuleRequest,
    ) -> ServiceFuture<'_, DeployReactiveModuleResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        Box::pin(async move {
            let result = self
                .service
                .deploy_reactive_module(context, request)
                .await?;
            self.wait_for_current_changelog_quorum().await?;
            Ok(result)
        })
    }

    fn get_query_module(
        &self,
        context: RequestContext,
        request: GetQueryModuleRequest,
    ) -> ServiceFuture<'_, Option<QueryModuleInspection>> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        self.service.get_query_module(context, request)
    }

    fn explain_named_symbolic_query(
        &self,
        context: RequestContext,
        request: NamedSymbolicQueryRequest,
    ) -> ServiceFuture<'_, ExplainSymbolicQueryResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        self.service.explain_named_symbolic_query(context, request)
    }

    fn execute_named_symbolic_query(
        &self,
        context: RequestContext,
        request: NamedSymbolicQueryRequest,
    ) -> ServiceFuture<'_, ExecuteSymbolicQueryResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        self.service.execute_named_symbolic_query(context, request)
    }
}

impl ContractMigrationApplication for ProductionApplicationService {
    fn check_contract_migration(
        &self,
        context: RequestContext,
        request: CheckContractMigrationRequest,
    ) -> ServiceFuture<'_, ContractMigrationStartResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        let Some(ref migration) = self.migration else {
            return unavailable();
        };
        migration.check_contract_migration(context, request)
    }

    fn apply_contract_migration(
        &self,
        context: RequestContext,
        request: ApplyContractMigrationRequest,
    ) -> ServiceFuture<'_, ContractMigrationStartResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        let Some(migration) = self.migration.clone() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = migration.apply_contract_migration(context, request).await?;
            self.wait_for_current_changelog_quorum().await?;
            Ok(result)
        })
    }

    fn get_contract_migration_operation(
        &self,
        context: RequestContext,
        request: GetContractMigrationOperationRequest,
    ) -> ServiceFuture<'_, GetContractMigrationOperationResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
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
                self.wait_for_current_changelog_quorum().await?;
            }
            Ok(result)
        })
    }

    fn pause_contract_migration(
        &self,
        context: RequestContext,
        request: PauseContractMigrationRequest,
    ) -> ServiceFuture<'_, ControlContractMigrationResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        let Some(migration) = self.migration.clone() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = migration.pause_contract_migration(context, request).await?;
            self.wait_for_current_changelog_quorum().await?;
            Ok(result)
        })
    }

    fn resume_contract_migration(
        &self,
        context: RequestContext,
        request: ResumeContractMigrationRequest,
    ) -> ServiceFuture<'_, ControlContractMigrationResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        let Some(migration) = self.migration.clone() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = migration
                .resume_contract_migration(context, request)
                .await?;
            self.wait_for_current_changelog_quorum().await?;
            Ok(result)
        })
    }

    fn abort_contract_migration(
        &self,
        context: RequestContext,
        request: AbortContractMigrationRequest,
    ) -> ServiceFuture<'_, ControlContractMigrationResult> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        let Some(migration) = self.migration.clone() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = migration.abort_contract_migration(context, request).await?;
            self.wait_for_current_changelog_quorum().await?;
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
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        let Some(reimport) = self.reimport.clone() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = reimport
                .start_application_reimport(context, request_id, request)
                .await?;
            self.wait_for_current_changelog_quorum().await?;
            Ok(result)
        })
    }

    fn apply_application_reimport_page(
        &self,
        context: RequestContext,
        request_id: riffdb_types::RequestId,
        request: ApplyApplicationReimportPageRequestV1,
    ) -> ServiceFuture<'_, ApplicationReimportOperationResultV1> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        let Some(reimport) = self.reimport.clone() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = reimport
                .apply_application_reimport_page(context, request_id, request)
                .await?;
            self.wait_for_current_changelog_quorum().await?;
            Ok(result)
        })
    }

    fn get_application_reimport(
        &self,
        context: RequestContext,
        request_id: riffdb_types::RequestId,
        request: ApplicationReimportOperationRequestV1,
    ) -> ServiceFuture<'_, GetApplicationReimportResultV1> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        let Some(ref reimport) = self.reimport else {
            return unavailable();
        };
        reimport.get_application_reimport(context, request_id, request)
    }

    fn cancel_application_reimport(
        &self,
        context: RequestContext,
        request_id: riffdb_types::RequestId,
        request: ApplicationReimportOperationRequestV1,
    ) -> ServiceFuture<'_, GetApplicationReimportResultV1> {
        if !self.ensure_primary_lease_valid() {
            return unavailable();
        }
        let Some(reimport) = self.reimport.clone() else {
            return unavailable();
        };
        Box::pin(async move {
            let result = reimport
                .cancel_application_reimport(context, request_id, request)
                .await?;
            self.wait_for_current_changelog_quorum().await?;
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
            request: EventConsumerLeaseSelection
        ) -> EventConsumerMutationResult;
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

    #[derive(Default)]
    struct RecordingRoute {
        deployments: Mutex<Vec<GrpcDeploymentCompletion>>,
        gate: Option<Arc<crate::cutover_hold_gate::CutoverHoldGate>>,
        retire_admissions: std::sync::atomic::AtomicUsize,
    }

    impl RecordingRoute {
        fn retire_admissions(&self) -> usize {
            self.retire_admissions
                .load(std::sync::atomic::Ordering::Acquire)
        }
    }

    impl GrpcLifecycleRoute for RecordingRoute {
        fn try_acquire_cutover_permit(&self) -> Option<CutoverPermitAttempt> {
            self.gate
                .as_ref()
                .map(crate::cutover_hold_gate::CutoverHoldGate::try_acquire)
        }

        fn admit_authenticated(
            &self,
            operation: ServiceOperationV1,
        ) -> Option<Arc<dyn riffdb_service::ApplicationService>> {
            if operation == ServiceOperationV1::RetireFollower {
                self.retire_admissions
                    .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            }
            None
        }

        fn admit_offline_maintenance(
            &self,
            _operation: riffdb_api_grpc::GrpcOfflineMaintenanceOperation,
        ) -> Option<Arc<dyn riffdb_service::ApplicationService>> {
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
                .advance_replication_source_hold_v3(ReplicationSourceHoldV1::new(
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
        .with_commit_quorum(
            crate::config::CommitAcknowledgementMode::Quorum {
                required_followers: NonZeroU32::new(2).expect("2 followers"),
                timeout: Duration::from_millis(50),
            },
            Some(ack_rx.clone()),
        );

        let err = timeout_service
            .wait_for_commit_quorum(commit_1)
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
                    .advance_replication_source_hold_v3(ReplicationSourceHoldV1::new(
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
            .wait_for_commit_quorum(commit_1)
            .await
            .expect("quorum commit succeeds once both followers acknowledge commit 1");
        ack_task.await.expect("follower B ack task");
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
                .advance_replication_source_hold_v3(ReplicationSourceHoldV1::new(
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
        .with_commit_quorum(
            crate::config::CommitAcknowledgementMode::Quorum {
                required_followers: NonZeroU32::new(1).expect("1 voter"),
                timeout: Duration::from_millis(60),
            },
            Some(ack_rx),
        )
        .with_quorum_voters(Some(vec![voter_id]));

        let err = service
            .wait_for_commit_quorum(commit_1)
            .await
            .expect_err("non-voter ack must not satisfy voter quorum requirement");
        assert_eq!(err.kind(), PublicErrorKind::OutcomeUnknown);

        // Once the configured voter acknowledges commit 1, quorum succeeds.
        assert!(
            shared
                .advance_replication_source_hold_v3(ReplicationSourceHoldV1::new(
                    voter_id,
                    ReplicationSourceHoldKindV1::FollowerAcknowledgement,
                    lineage,
                    commit_1_history.tail(),
                ))
                .expect("advance voter to commit 1")
        );
        let _ = ack_tx.send(2);
        service
            .wait_for_commit_quorum(commit_1)
            .await
            .expect("voter ack satisfies quorum");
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
            ..RecordingRoute::default()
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

    /// A primary with two configured follower voters over real storage, a
    /// real lease tracker and the lifecycle proxy as the recorded inner service.
    struct RetireGateFixture {
        real: crate::real_storage_support::RealStorage,
        route: Arc<RecordingRoute>,
        lease: Arc<crate::replication_source::PrimaryQuorumLeaseTracker>,
        service: ProductionApplicationService,
        voter_a: riffdb_storage_api::ReplicationSourceHoldIdV1,
        voter_b: riffdb_storage_api::ReplicationSourceHoldIdV1,
        /// Monotonic instant the tracker began observing, far enough before
        /// `now` that silence since then is evidence of death.
        observing_since: std::time::Instant,
        now: std::time::Instant,
        /// Keeps the acknowledgement channel open so a quorum wait times out
        /// instead of observing a closed channel.
        _ack_tx: tokio::sync::watch::Sender<u64>,
    }

    const RETIRE_GATE_LEASE: Duration = Duration::from_secs(20);

    impl RetireGateFixture {
        /// Registers both voters at the tail, then commits once so that both
        /// trail the tail the way healthy followers do under write load.
        fn open(label: &str, required_followers: u32) -> Self {
            use riffdb_storage_api::{
                ReplicationSourceHoldIdV1, ReplicationSourceHoldKindV1, ReplicationSourceHoldV1,
            };

            let real = crate::real_storage_support::RealStorage::open(label);
            let shared = real.storage.shared_read_ports();
            let history = shared
                .observe_replication_source_progress_v3()
                .expect("observe initial source progress")
                .history();
            let voter_a = ReplicationSourceHoldIdV1::new([0xA1; 16]).expect("voter a");
            let voter_b = ReplicationSourceHoldIdV1::new([0xB2; 16]).expect("voter b");
            for voter in [voter_a, voter_b] {
                assert!(
                    shared
                        .register_replication_source_hold_v3(ReplicationSourceHoldV1::new(
                            voter,
                            ReplicationSourceHoldKindV1::FollowerAcknowledgement,
                            history.lineage(),
                            history.tail(),
                        ))
                        .expect("register voter hold")
                );
            }
            shared
                .record_application_commit_sequence_for_test(
                    riffdb_types::CommitSequence::new(1).expect("commit sequence 1"),
                )
                .expect("advance the tail past both voter holds");
            let progress = shared
                .observe_replication_source_progress_for_voters_v3(Some(&[voter_a, voter_b]))
                .expect("observe voter progress");
            assert!(
                !progress.has_quorum_acknowledged_changelog_sequence(
                    progress.history().tail().sequence(),
                    std::num::NonZeroU32::MIN,
                ),
                "both voters must trail the tail"
            );

            // A manual clock that only moves forward from the present, so it
            // cannot underflow on a freshly booted host: the tracker starts
            // observing now and the test's `now` lies ten lease periods ahead.
            let observing_since = std::time::Instant::now();
            let now = observing_since + RETIRE_GATE_LEASE * 10;
            let lease = crate::replication_source::PrimaryQuorumLeaseTracker::new(
                vec![voter_a, voter_b],
                RETIRE_GATE_LEASE,
                RETIRE_GATE_LEASE * 2,
                crate::runtime_support::RuntimeRoutingState::new(),
                observing_since,
            )
            .expect("lease tracker");
            let route = Arc::new(RecordingRoute::default());
            let (ack_tx, ack_rx) = tokio::sync::watch::channel(0_u64);
            let service = ProductionApplicationService::new(
                Arc::new(LifecycleApplicationService::new(route.clone())),
                real.storage.clone(),
                Arc::new(DeterministicDigestProvider),
                real.database_id,
                Environment::new("production").expect("environment"),
            )
            .with_commit_quorum(
                crate::config::CommitAcknowledgementMode::Quorum {
                    required_followers: std::num::NonZeroU32::new(required_followers)
                        .expect("required followers"),
                    timeout: Duration::from_millis(100),
                },
                Some(ack_rx),
            )
            .with_primary_lease(Some(lease.clone()));
            Self {
                real,
                route,
                lease,
                service,
                voter_a,
                voter_b,
                observing_since,
                now,
                _ack_tx: ack_tx,
            }
        }

        /// Drives the `retire_follower` path at the fixture's manual `now` and
        /// reports whether the gate let the request through to the inner
        /// service.
        async fn retire_reaches_inner_service(
            &self,
            target: riffdb_storage_api::ReplicationSourceHoldIdV1,
        ) -> bool {
            use riffdb_service::RequestControl;
            use riffdb_storage_api::{
                CapabilityGrantV1, CapabilityPermissionKindV1, CapabilityPermissionV1,
                CapabilityPermissionsV1, PartitionScopeV1,
            };
            use riffdb_testkit::authorization::{
                AuthorizationFixture, AuthorizationFixtureConfig, AuthorizationFixtureTimes,
            };
            use riffdb_types::{ActorId, ActorKind, Audience, RequestId, Timestamp};

            let grant = CapabilityGrantV1::new(
                TenantScope::Global,
                PartitionScopeV1::All,
                CapabilityPermissionsV1::new(vec![
                    CapabilityPermissionV1::unparameterized(CapabilityPermissionKindV1::ReadHealth)
                        .expect("perm"),
                ])
                .expect("perms"),
                Vec::new(),
                std::num::NonZeroU16::MIN,
                Vec::new(),
            )
            .expect("grant");
            let auth = AuthorizationFixture::new(AuthorizationFixtureConfig::new(
                self.real.database_id,
                Environment::new("production").expect("env"),
                ActorId::new("retire-gate-operator").expect("actor id"),
                ActorKind::Service,
                Audience::new("riffdb-retire-gate-test").expect("audience"),
                AuthorizationFixtureTimes::new(
                    Timestamp::new(10, 0).expect("t1"),
                    Timestamp::new(20, 0).expect("t2"),
                    Timestamp::new(14, 0).expect("t3"),
                ),
                grant,
            ))
            .expect("auth fixture");
            let context = RequestContext::from_authenticated_mcp_http(
                RequestId::from_unix_milliseconds_and_random(10, [7; 10]).expect("req id"),
                auth.authenticated_principal().clone(),
                RequestControl::new(std::time::Instant::now() + Duration::from_secs(30)).0,
                None,
            );
            let request = riffdb_service::RetireFollowerRequest::new(
                riffdb_types::ReplicationFollowerAuditTargetV1::new(
                    self.real.database_id,
                    1,
                    riffdb_types::LeadershipEpochV1::initial(),
                    target,
                )
                .expect("retire target"),
                riffdb_storage_api::ChangelogTransactionSequence::new(1).expect("generation"),
            );
            let before = self.route.retire_admissions();
            let failure = self
                .service
                .gated_retire(target, self.now, || {
                    self.service.service.retire_follower(context, request)
                })
                .await
                .expect_err("the recording route never completes a retirement");
            assert_eq!(
                failure.public_error().expect("public error").kind(),
                riffdb_errors::PublicErrorKind::StorageUnavailable
            );
            self.route.retire_admissions() > before
        }
    }

    impl RetireGateFixture {
        /// Runs a retirement whose commit succeeds, counting commits, so the
        /// post-commit branch selected by the gate actually executes.
        async fn retire_with_successful_commit(
            &self,
            target: riffdb_storage_api::ReplicationSourceHoldIdV1,
            commits: &std::sync::atomic::AtomicUsize,
        ) -> Result<(), riffdb_errors::PublicErrorKind> {
            self.service
                .gated_retire(target, self.now, || {
                    commits.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                    Box::pin(async { Ok(()) })
                })
                .await
                .map_err(|failure| failure.public_error().expect("public error").kind())
        }

        fn acknowledge_tail(&self, voter: riffdb_storage_api::ReplicationSourceHoldIdV1) {
            use riffdb_storage_api::{ReplicationSourceHoldKindV1, ReplicationSourceHoldV1};
            let shared = self.real.storage.shared_read_ports();
            let history = shared
                .observe_replication_source_progress_v3()
                .expect("observe progress")
                .history();
            assert!(
                shared
                    .advance_replication_source_hold_v3(ReplicationSourceHoldV1::new(
                        voter,
                        ReplicationSourceHoldKindV1::FollowerAcknowledgement,
                        history.lineage(),
                        history.tail(),
                    ))
                    .expect("advance voter hold to the tail")
            );
        }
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
        ] {
            assert!(!releases_migration_outcome(
                Phase::Transforming,
                Some(online)
            ));
        }
        assert!(!releases_migration_outcome(Phase::Accepted, None));
    }

    // req: REP-003, REP-005
    #[tokio::test]
    async fn d09_gate_decision_selects_the_post_commit_quorum_wait() {
        use riffdb_errors::PublicErrorKind;
        use std::sync::atomic::{AtomicUsize, Ordering};

        // AwaitQuorum: the commit runs, then the retirement is held for a
        // quorum that the trailing voters have not given.
        let waiting = RetireGateFixture::open("d09-wiring-await", 2);
        for voter in [waiting.voter_a, waiting.voter_b] {
            assert!(
                waiting
                    .lease
                    .record_voter_acknowledgement(voter, waiting.now)
            );
        }
        let commits = AtomicUsize::new(0);
        assert_eq!(
            waiting
                .retire_with_successful_commit(waiting.voter_a, &commits)
                .await,
            Err(PublicErrorKind::OutcomeUnknown),
            "a healthy target's retirement must wait for the quorum after committing"
        );
        assert_eq!(commits.load(Ordering::Acquire), 1);
        // Once both voters acknowledge the tail the same path completes.
        waiting.acknowledge_tail(waiting.voter_a);
        waiting.acknowledge_tail(waiting.voter_b);
        assert_eq!(
            waiting
                .retire_with_successful_commit(waiting.voter_a, &commits)
                .await,
            Ok(())
        );
        assert_eq!(commits.load(Ordering::Acquire), 2);

        // SkipQuorumWaitTargetDead: the commit runs and completes although
        // the quorum is unacknowledged and unreachable.
        let dead = RetireGateFixture::open("d09-wiring-skip", 2);
        assert!(
            dead.lease
                .record_voter_acknowledgement(dead.voter_b, dead.now)
        );
        let commits = AtomicUsize::new(0);
        assert_eq!(
            dead.retire_with_successful_commit(dead.voter_a, &commits)
                .await,
            Ok(()),
            "a dead target's retirement must not wait for an unreachable quorum"
        );
        assert_eq!(commits.load(Ordering::Acquire), 1);
        // The live peer on the same cluster still waits.
        assert_eq!(
            dead.retire_with_successful_commit(dead.voter_b, &commits)
                .await,
            Err(PublicErrorKind::OutcomeUnknown)
        );
        assert_eq!(commits.load(Ordering::Acquire), 2);

        // Refused: nothing is committed.
        let unleased = RetireGateFixture::open("d09-wiring-refused", 1);
        let commits = AtomicUsize::new(0);
        assert_eq!(
            unleased
                .retire_with_successful_commit(unleased.voter_a, &commits)
                .await,
            Err(PublicErrorKind::StorageUnavailable)
        );
        assert_eq!(commits.load(Ordering::Acquire), 0);
    }

    // req: REP-003, REP-005
    #[tokio::test]
    async fn d09_retire_is_refused_without_a_valid_lease_in_every_case() {
        // No voter has acknowledged: the lease was never established.
        let never_leased = RetireGateFixture::open("d09-retire-no-lease", 1);
        for target in [never_leased.voter_a, never_leased.voter_b] {
            assert!(
                !never_leased.retire_reaches_inner_service(target).await,
                "retiring a trailing follower without a lease must be refused"
            );
        }

        // Same, when the quorum also needs both followers.
        let never_leased_two = RetireGateFixture::open("d09-retire-no-lease-k2", 2);
        assert!(
            !never_leased_two
                .retire_reaches_inner_service(never_leased_two.voter_a)
                .await
        );

        // A deposed primary: both voters acknowledged long ago, then silence.
        // Both are positively dead, which must not open an unleased path.
        let deposed = RetireGateFixture::open("d09-retire-expired-lease", 1);
        for voter in [deposed.voter_a, deposed.voter_b] {
            assert!(
                deposed
                    .lease
                    .record_voter_acknowledgement(voter, deposed.observing_since)
            );
        }
        assert!(deposed.lease.check_or_fence(deposed.observing_since));
        assert_eq!(
            deposed
                .service
                .retire_follower_gate(deposed.voter_a, deposed.now),
            RetireFollowerGate::Refused
        );
        assert!(
            !deposed.retire_reaches_inner_service(deposed.voter_a).await,
            "a primary whose lease expired must not retire a follower"
        );
        assert!(deposed.lease.is_permanently_fenced());

        // An unregistered target gets no exemption either.
        let unregistered = riffdb_storage_api::ReplicationSourceHoldIdV1::new([0xEE; 16])
            .expect("unregistered hold");
        assert!(
            !never_leased
                .retire_reaches_inner_service(unregistered)
                .await
        );
    }

    // req: REP-003, REP-005
    #[tokio::test]
    async fn d09_two_healthy_followers_trailing_under_write_load_enforce_lease_and_quorum() {
        for required_followers in [1, 2] {
            let fixture =
                RetireGateFixture::open("d09-retire-healthy-trailing", required_followers);
            // Both voters acknowledge (they are alive) but neither is at the tail.
            for voter in [fixture.voter_a, fixture.voter_b] {
                assert!(
                    fixture
                        .lease
                        .record_voter_acknowledgement(voter, fixture.now)
                );
            }
            for target in [fixture.voter_a, fixture.voter_b] {
                assert_eq!(
                    fixture.service.retire_follower_gate(target, fixture.now),
                    RetireFollowerGate::AwaitQuorum,
                    "trailing the tail is not evidence of death"
                );
                assert!(fixture.retire_reaches_inner_service(target).await);
            }
            // The wait the gate selected is real: no voter has acknowledged the
            // tail, so it ends in OUTCOME_UNKNOWN instead of a silent success.
            let error = fixture
                .service
                .wait_for_current_changelog_quorum()
                .await
                .expect_err("trailing voters have not acknowledged the tail");
            assert_eq!(error.kind(), riffdb_errors::PublicErrorKind::OutcomeUnknown);
        }
    }

    // req: REP-003, REP-005
    #[tokio::test]
    async fn d09_dead_target_in_three_node_cluster_retires_without_quorum_deadlock() {
        // required_followers = 2: with voter A dead the quorum is unreachable,
        // so waiting for it could never succeed.
        let fixture = RetireGateFixture::open("d09-retire-dead-target", 2);
        // B is alive; A has been silent since the tracker began observing.
        assert!(
            fixture
                .lease
                .record_voter_acknowledgement(fixture.voter_b, fixture.now)
        );
        assert_eq!(
            fixture
                .service
                .retire_follower_gate(fixture.voter_a, fixture.now),
            RetireFollowerGate::SkipQuorumWaitTargetDead
        );
        assert!(
            fixture.retire_reaches_inner_service(fixture.voter_a).await,
            "the dead follower's retirement must be admitted under the valid lease"
        );
        let error = fixture
            .service
            .wait_for_current_changelog_quorum()
            .await
            .expect_err("the skipped wait is the one that could not have succeeded");
        assert_eq!(error.kind(), riffdb_errors::PublicErrorKind::OutcomeUnknown);

        // Retiring the live follower B is never exempt, dead peer or not.
        assert_eq!(
            fixture
                .service
                .retire_follower_gate(fixture.voter_b, fixture.now),
            RetireFollowerGate::AwaitQuorum
        );

        // required_followers = 1: live B can still satisfy the quorum without
        // A, so the dead target's retirement waits for it like any other write.
        let reachable = RetireGateFixture::open("d09-retire-dead-target-k1", 1);
        assert!(
            reachable
                .lease
                .record_voter_acknowledgement(reachable.voter_b, reachable.now)
        );
        assert_eq!(
            reachable
                .service
                .retire_follower_gate(reachable.voter_a, reachable.now),
            RetireFollowerGate::AwaitQuorum
        );

        // Silence shorter than the dead-voter window is not evidence of death.
        let recent = RetireGateFixture::open("d09-retire-recently-silent", 2);
        let just_inside = recent.now
            - RETIRE_GATE_LEASE * crate::replication_source::lease::DEAD_VOTER_LEASE_MULTIPLE
            + Duration::from_millis(1);
        assert!(
            recent
                .lease
                .record_voter_acknowledgement(recent.voter_a, just_inside)
        );
        assert!(
            recent
                .lease
                .record_voter_acknowledgement(recent.voter_b, recent.now)
        );
        assert_eq!(
            recent
                .service
                .retire_follower_gate(recent.voter_a, recent.now),
            RetireFollowerGate::AwaitQuorum
        );
    }

    // req: REP-003, REP-005
    #[test]
    fn d09_retire_assessment_counts_registered_peers_of_the_supplied_voters() {
        let fixture = RetireGateFixture::open("d09-retire-assessment", 1);
        let shared = fixture.real.storage.shared_read_ports();
        let (a, b) = (fixture.voter_a, fixture.voter_b);

        let all = shared
            .observe_follower_retire_assessment_for_voters_v3(None, a)
            .expect("observe assessment");
        assert!(all.target_registered);
        assert_eq!(all.other_registered_followers, 1);

        // The target is never its own peer, and a peer outside the supplied
        // voter set is not counted.
        let only_target = shared
            .observe_follower_retire_assessment_for_voters_v3(Some(&[a]), a)
            .expect("observe filtered assessment");
        assert_eq!(only_target.other_registered_followers, 0);
        let with_peer = shared
            .observe_follower_retire_assessment_for_voters_v3(Some(&[b]), a)
            .expect("observe peer assessment");
        assert_eq!(with_peer.other_registered_followers, 1);

        let unknown =
            riffdb_storage_api::ReplicationSourceHoldIdV1::new([0xEE; 16]).expect("unknown hold");
        let absent = shared
            .observe_follower_retire_assessment_for_voters_v3(None, unknown)
            .expect("observe absent target");
        assert!(!absent.target_registered);
        assert_eq!(absent.other_registered_followers, 2);
    }
}
