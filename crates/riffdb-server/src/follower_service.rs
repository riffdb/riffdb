//! Follower service graph: immutable reads, current policy and no primary executors.
use super::*;
use crate::columnar_adapter::{FollowerColumnarRuntime, RunningFollowerColumnarWorker};
use crate::port_driver::BlockingPortExecutor;
use crate::replication_bootstrap::FollowerReadSnapshots;
use crate::startup::FollowerStartupEvidence;
use riffdb_service::{
    ComponentHealth, HealthComponentKind, HealthComponentStatus, OperationalHealthSnapshot,
    OperationalStatisticsSnapshot, OperationalStatusError,
};
use riffdb_types::{LeadershipEpochV1, ReplicationSourceHoldIdV1};

#[derive(Clone, Copy)]
pub(crate) struct FollowerDemotionReplayEvidence {
    pub(crate) fence_operation_id: riffdb_types::ReplicationFenceOperationId,
    pub(crate) target: riffdb_types::ReplicationFollowerAuditTargetV1,
    pub(crate) registration_generation: riffdb_storage_api::ChangelogTransactionSequence,
    pub(crate) handoff_point: riffdb_storage_api::ChangelogHistoryPointV3,
    pub(crate) anchor_point: riffdb_storage_api::ChangelogHistoryPointV3,
    pub(crate) attached_leadership_epoch: LeadershipEpochV1,
    pub(crate) attached_hold_id: ReplicationSourceHoldIdV1,
}

struct FollowerDemotionReplayCoordinator {
    evidence: FollowerDemotionReplayEvidence,
}

impl riffdb_service::PrimaryDemotionCoordinatorPort for FollowerDemotionReplayCoordinator {
    fn submit(
        &self,
        submission: riffdb_service::PrimaryDemotionSubmission,
    ) -> Result<
        riffdb_service::PortReceipt<
            riffdb_service::DemotePrimaryToFollowerResult,
            riffdb_service::PrimaryDemotionPortError,
        >,
        riffdb_service::PortAdmissionError,
    > {
        use riffdb_service::{
            DemotePrimaryPhase, DemotePrimaryToFollowerResult, DemotedPrimaryReceipt,
            PrimaryDemotionAdmission, PrimaryDemotionPortError, PrimaryFenceRefusal,
            port_completion_channel,
        };
        let (request, _request_id, _principal, _ingress, admission) = submission.into_parts();
        let outcome = match admission {
            PrimaryDemotionAdmission::Denied => Err(PrimaryDemotionPortError::AuthorizationDenied),
            PrimaryDemotionAdmission::Unavailable => Err(PrimaryDemotionPortError::Unavailable),
            PrimaryDemotionAdmission::Authorized(_) => {
                if request.fence_operation_id() != self.evidence.fence_operation_id {
                    Ok(DemotePrimaryToFollowerResult::Refused(
                        PrimaryFenceRefusal::FenceConflict,
                    ))
                } else if request.target() != self.evidence.target
                    || request.generation() != self.evidence.registration_generation
                {
                    Err(PrimaryDemotionPortError::SelectionConflict)
                } else {
                    match request.phase() {
                        DemotePrimaryPhase::PrepareHandoff => Ok(
                            DemotePrimaryToFollowerResult::Replayed(DemotedPrimaryReceipt::new(
                                self.evidence.fence_operation_id,
                                self.evidence.target,
                                self.evidence.registration_generation,
                                self.evidence.handoff_point,
                                None,
                                false,
                            )),
                        ),
                        DemotePrimaryPhase::CompleteAttachment {
                            new_follower_hold_id,
                            new_leadership_epoch,
                            ..
                        } => {
                            if *new_follower_hold_id != self.evidence.attached_hold_id
                                || *new_leadership_epoch != self.evidence.attached_leadership_epoch
                            {
                                Err(PrimaryDemotionPortError::SelectionConflict)
                            } else {
                                Ok(DemotePrimaryToFollowerResult::Replayed(
                                    DemotedPrimaryReceipt::new(
                                        self.evidence.fence_operation_id,
                                        self.evidence.target,
                                        self.evidence.registration_generation,
                                        self.evidence.anchor_point,
                                        Some(self.evidence.attached_leadership_epoch),
                                        true,
                                    ),
                                ))
                            }
                        }
                    }
                }
            }
        };
        let (completion, receipt) = port_completion_channel();
        completion.complete(outcome);
        Ok(receipt)
    }
}

pub(crate) struct RunningFollowerService {
    /// This graph's binding to the control plane, released as the graph
    /// stops so the plane keeps no handle on its store.
    control_binding: Option<crate::control_plane_host::ControlGraphBinding>,
    lifecycle: Arc<ProductionLifecycleRoute>,
    spawner: SupervisedServiceJobSpawner,
    blocking: BlockingPortDriver,
    notifier: ProjectionNotifier,
    hosted: Option<HostedMcpDependencies>,
    hosted_http: HostedHttpDependencies,
    exact_worker: RunningExactTextWorker,
    columnar_worker: RunningFollowerColumnarWorker,
}
impl RunningFollowerService {
    pub(crate) fn active_generation_routes(&self) -> crate::hibernation::ActiveGenerationRoutes {
        crate::hibernation::ActiveGenerationRoutes {
            lifecycle: Arc::clone(&self.lifecycle),
            hosted_authenticator: Arc::clone(&self.hosted_http.authenticator),
        }
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn start(
        startup: FollowerStartupEvidence,
        reads: FollowerReadSnapshots,
        notifier: ProjectionNotifier,
        projections_root: &std::path::Path,
        projections: &[crate::config::ConfiguredProjection],
        activator: RiffDbServiceActivator,
        keys: ProductionDigestKeys,
        audience: Audience,
        mcp_audience: Option<Audience>,
        environment: Environment,
        process: ServiceProcessMetadata,
        clocks: &ProductionWallClocks,
        lifecycle: Arc<ProductionLifecycleRoute>,
        promotion: Option<Arc<crate::promotion_admission::PromotionController>>,
    ) -> Result<Self, ProductionGraphBuildError> {
        Self::start_with_demotion_replay(
            startup,
            reads,
            notifier,
            projections_root,
            projections,
            activator,
            keys,
            audience,
            mcp_audience,
            !matches!(environment.as_str(), "prod" | "production"),
            environment,
            process,
            clocks,
            lifecycle,
            promotion,
            None,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn start_with_demotion_replay(
        startup: FollowerStartupEvidence,
        reads: FollowerReadSnapshots,
        notifier: ProjectionNotifier,
        projections_root: &std::path::Path,
        projections: &[crate::config::ConfiguredProjection],
        activator: RiffDbServiceActivator,
        keys: ProductionDigestKeys,
        audience: Audience,
        mcp_audience: Option<Audience>,
        authorization_diagnostics: bool,
        environment: Environment,
        process: ServiceProcessMetadata,
        clocks: &ProductionWallClocks,
        lifecycle: Arc<ProductionLifecycleRoute>,
        promotion: Option<Arc<crate::promotion_admission::PromotionController>>,
        demotion_replay: Option<FollowerDemotionReplayEvidence>,
        database_path: Option<std::path::PathBuf>,
    ) -> Result<Self, ProductionGraphBuildError> {
        if let Ok(initial) = reads.latest() {
            if initial.history().lineage().database_id() != startup.database_id
                || initial.history().lineage().history_incarnation()
                    != startup.retained_metadata.history_incarnation()
            {
                return Err(ProductionGraphBuildError::CurrentView);
            }
            crate::columnar_adapter::validate_follower_columnar_admission(&initial, projections)
                .map_err(|source| ProductionGraphBuildError::ColumnarRegistration {
                    source,
                    cleanup: None,
                })?;
            drop(initial);
        } else {
            // Silent-at-`C` follower (`ADR-0380` decision 14): no read view is
            // published yet so all application reads are refused, while
            // durable history still proves lineage identity.
            let history = reads
                .journal_tail_history()
                .ok_or(ProductionGraphBuildError::CurrentView)?;
            if history.lineage().database_id() != startup.database_id
                || history.lineage().history_incarnation()
                    != startup.retained_metadata.history_incarnation()
            {
                return Err(ProductionGraphBuildError::CurrentView);
            }
        }
        let FollowerStartupEvidence {
            database_id,
            retained_metadata,
            catalog_history: _validated_catalog_history,
            lifecycle: startup_lifecycle,
            allocator_capacity,
        } = startup;
        let generation = ProductionServerGenerationSource::new()
            .next_generation()
            .map_err(ProductionGraphBuildError::ServerGeneration)?;
        let columnar_runtime = FollowerColumnarRuntime::open(
            reads.clone(),
            projections,
            projections_root,
            generation.bytes(),
            clocks.columnar_replay(),
        )
        .map_err(|source| ProductionGraphBuildError::ColumnarRegistration {
            source,
            cleanup: None,
        })?;
        let cursor_clock: Arc<dyn CursorMonotonicClock> =
            Arc::new(ProductionCursorMonotonicClock::new());
        let catalog_reads = reads.clone();
        let provider_source =
            crate::projection_read_source::ProjectionReadSource::new(reads.clone())
                .with_catalog_probe(move |snapshot, graph| {
                    use crate::exact_text_adapter::RebuildFailure;
                    use riffdb_storage_api::CatalogRepository;
                    let _work = graph
                        .budget
                        .reserve(32 * 1024)
                        .map_err(|_| RebuildFailure::Transient)?;
                    let pointer = snapshot
                        .read_active_catalog()
                        .map_err(|_| RebuildFailure::Transient)?;
                    let view = catalog_reads
                        .latest()
                        .map_err(|_| RebuildFailure::Transient)?;
                    let catalog = view
                        .catalog()
                        .filter(|catalog| Some(catalog.pointer()) == pointer.as_ref())
                        .ok_or(RebuildFailure::Transient)?;
                    let _admitted = graph
                        .admit(1024, catalog, |catalog, inspection| {
                            inspection.visit(catalog)
                        })
                        .map_err(|error| match error {
                            crate::exact_provider_graph::ProviderAdmissionError::Capacity => {
                                RebuildFailure::Transient
                            }
                            crate::exact_provider_graph::ProviderAdmissionError::Integrity => {
                                RebuildFailure::Integrity
                            }
                        })?;
                    Ok(catalog.clone())
                });
        let exact_runtime = ExactTextRuntime::open(
            provider_source,
            projections_root,
            retained_metadata.history_incarnation(),
            exact_generation_from_process(&generation),
            Arc::clone(&cursor_clock),
        )
        .map_err(|source| ProductionGraphBuildError::ExactTextRuntime {
            source,
            cleanup: None,
        })?;
        let runtime = lifecycle.runtime_routing();
        let spawner = SupervisedServiceJobSpawner::from_current_runtime(runtime.clone())
            .map_err(ProductionGraphBuildError::Runtime)?;
        let identifiers = ProductionIdentifierSources::new();
        let incident_ids: Arc<dyn IncidentIdSource> = Arc::new(identifiers.incident_ids());
        let observability = Arc::new(
            Observability::new_production(incident_ids.clone())
                .map_err(ProductionGraphBuildError::Observability)?,
        );
        for component in [
            AuthoritativeComponent::Storage,
            AuthoritativeComponent::Catalog,
        ] {
            observability
                .health()
                .set_authoritative(component, AuthoritativeCondition::Healthy);
        }
        let (capability_keys, _) = keys.into_parts();
        let mut audiences = vec![audience.clone()];
        audiences.extend(mcp_audience.clone());
        let policy = Arc::new(ServerCurrentPolicyPort::new(
            reads.clone(),
            clocks.authorization(),
            database_id,
            environment.clone(),
            TrustedAudienceCatalog::new(audiences)
                .map_err(ProductionGraphBuildError::TrustedAudience)?,
            observability.clone(),
        ));
        // The control plane reports the durable received frontier, which a
        // publication may trail (ADR-0387 annex 4.1), together with any
        // durable `RDBOMPV1` prepared-cutover rank at that exact tail (`ADR-0380`
        // decision 9) and its pre-designation drainer (`ADR-0380` decision 14).
        let control_binding = {
            let reads = reads.clone();
            let prepared_cutover: Option<crate::control_plane_host::PreparedCutoverReader> =
                database_path.map(|db_path| {
                    Arc::new(
                        move |history: &riffdb_storage_api::ChangelogHistoryStateV3| {
                            let marker =
                                riffdb_storage_redb::read_active_follower_prepared_marker(&db_path)
                                    .ok()??;
                            (marker.lineage() == history.lineage()
                                && marker.cutover().predecessor() == history.tail())
                            .then(|| riffdb_replication::ControlPreparedCutoverRank {
                                attempt: marker.attempt().get(),
                                cutover_hash: marker.cutover().position().history_hash(),
                            })
                        },
                    ) as crate::control_plane_host::PreparedCutoverReader
                });
            let prepared_drainer: Option<crate::control_plane_host::PreparedCutoverDrainer> =
                promotion.clone().map(|promoter| {
                    Arc::new(move || {
                        let promoter = Arc::clone(&promoter);
                        Box::pin(async move {
                            let receiver = promoter.submit_prepared_cutover_drain().ok()?;
                            receiver.await.ok()?
                        })
                            as std::pin::Pin<
                                Box<
                                    dyn std::future::Future<
                                            Output = Option<
                                                riffdb_replication::ControlFrontierPosition,
                                            >,
                                        > + Send,
                                >,
                            >
                    }) as crate::control_plane_host::PreparedCutoverDrainer
                });
            crate::control_plane_host::attach(
                &lifecycle,
                policy.clone(),
                Arc::new(move || reads.journal_tail_history()),
                None,
                promotion.clone(),
                None,
                None,
                prepared_cutover,
                prepared_drainer,
            )
        };
        if let Some(controller) = promotion {
            lifecycle
                .install_promotion(Arc::new(riffdb_service::FollowerPromotionService::new(
                    database_id,
                    environment.clone(),
                    policy.clone(),
                    controller,
                )))
                .map_err(|source| ProductionGraphBuildError::Activation {
                    source,
                    cleanup: None,
                })?;
        }
        if let Some(replay_evidence) = demotion_replay {
            lifecycle
                .install_demotion(Arc::new(riffdb_service::PrimaryDemotionService::new(
                    database_id,
                    environment.clone(),
                    policy.clone(),
                    Arc::new(FollowerDemotionReplayCoordinator {
                        evidence: replay_evidence,
                    }),
                )))
                .map_err(|source| ProductionGraphBuildError::Activation {
                    source,
                    cleanup: None,
                })?;
        }
        let authenticator = Arc::new(crate::auth_adapters::FollowerCredentialAuthenticator::new(
            reads.clone(),
            capability_keys.clone(),
            clocks.authentication(),
            observability.clone(),
        ));
        let application_authentication =
            AuthenticationContext::new(database_id, environment.clone(), audience);
        let security = CheckedGrpcSecurityContext::new(
            authenticator.clone(),
            application_authentication.clone(),
            capability_keys.clone(),
        );
        let hosted_http = HostedHttpDependencies {
            authenticator: authenticator.clone(),
            authentication: application_authentication,
            service: Arc::new(LifecycleApplicationService::new(lifecycle.clone())),
            request_ids: identifiers.request_ids(),
            cutover_route: None,
        };
        let hosted = mcp_audience.map(|audience| HostedMcpDependencies {
            authenticator,
            authentication: AuthenticationContext::new(database_id, environment.clone(), audience),
            service: Arc::new(LifecycleApplicationService::new(lifecycle.clone())),
            request_ids: identifiers.request_ids(),
            telemetry: observability.clone(),
            cutover_route: None,
        });
        let blocking = BlockingPortDriver::new(runtime.clone())
            .map_err(ProductionGraphBuildError::BlockingDriver)?;
        let catalog = Arc::new(ServerCatalogReadPort::new(reads.clone(), &blocking));
        let authoritative = Arc::new(ServerAuthoritativeReadPort::follower(
            reads.clone(),
            &blocking,
        ));
        let projection = Arc::new(ServerProjectionQueryPort::new(
            reads.clone(),
            notifier.clone(),
            &blocking,
        ));
        let operational = Arc::new(FollowerOperationalStatus::new(
            reads.clone(),
            columnar_runtime.clone(),
            &blocking,
        ));
        let diagnostics = Arc::new(ProductionObservabilityDiagnostics::new(
            runtime.clone(),
            observability.clone(),
        ));
        let health = Arc::new(ProductionObservabilityHealthHooks::new(
            runtime.clone(),
            observability.clone(),
        ));
        let providers = ServiceProviders::new(
            catalog.clone(),
            policy,
            authoritative,
            projection,
            None,
            operational,
            Arc::new(ServerCapabilityTokenIssuer::new(capability_keys.clone())),
            incident_ids,
            diagnostics,
            observability.clone(),
            health,
            Arc::new(spawner.clone()),
            Arc::new(TokioRequestDeadlineScheduler),
            Arc::new(ProductionCursorTokenGenerator::new()),
            cursor_clock,
        )
        .with_query_executor(Arc::new(riffdb_query_executor::StorageQueryExecutor::new(
            reads.clone(),
        )))
        .with_application_head_notification(Arc::new(reads.application_head_notification()))
        .with_query_modules(catalog.clone())
        .with_reactive_modules(catalog)
        .with_exact_text(exact_runtime.clone())
        .with_exact_predicate(exact_runtime.clone())
        .with_long_pattern(exact_runtime.clone())
        .with_tokenized_text(exact_runtime.clone())
        .with_columnar(columnar_runtime.clone())
        .with_vector_projection(columnar_runtime.clone())
        .with_live_query_clock(Arc::new(clocks.administration()))
        .with_contextual_causation(
            riffdb_service::ContextualCausationTokenCodec::from_provider(capability_keys),
        );
        // ADR-0387 Amendment 3 item 6: the control-plane leader serving
        // `cluster promote` may host only a follower graph.
        let providers = if crate::control_plane_host::hosted() {
            providers.with_cluster_administration(Arc::new(
                crate::cluster_administration::FollowerClusterAdministration::new(),
            ))
        } else {
            providers
        };
        let identity = ServiceIdentity::new(
            database_id,
            environment,
            AgentSessionAdmissionPolicy::Discard,
            retained_metadata.history_incarnation(),
        )
        .with_authorization_diagnostics(authorization_diagnostics);
        let exact_worker = match RunningExactTextWorker::start(exact_runtime) {
            Ok(worker) => worker,
            Err(source) => {
                let cleanup = blocking.shutdown_and_drain().err().map(|blocking| {
                    ProductionGraphShutdownError {
                        blocking: Some(blocking),
                        ..ProductionGraphShutdownError::checkpoint_close_only()
                    }
                });
                return Err(ProductionGraphBuildError::ExactTextWorker { source, cleanup });
            }
        };
        let columnar_worker = match RunningFollowerColumnarWorker::start(columnar_runtime) {
            Ok(worker) => worker,
            Err(source) => {
                let exact = exact_worker.shutdown().err();
                let blocking = blocking.shutdown_and_drain().err();
                let cleanup = (exact.is_some() || blocking.is_some()).then_some(
                    ProductionGraphShutdownError {
                        exact,
                        blocking,
                        ..ProductionGraphShutdownError::checkpoint_close_only()
                    },
                );
                return Err(ProductionGraphBuildError::ColumnarWorker { source, cleanup });
            }
        };
        let service = Arc::new(activator.activate(
            identity,
            process,
            ServiceExecutors::follower(),
            providers,
        ));
        let installed = (|| {
            lifecycle.bind_follower_reads(reads)?;
            lifecycle.install_contract_migration(service.clone())?;
            lifecycle.install_application_export(service.clone())?;
            lifecycle.install_application_reimport(service.clone())?;
            lifecycle.install_activated_with_telemetry(
                service,
                security,
                generation,
                retained_metadata.history_incarnation(),
                startup_lifecycle,
                allocator_capacity,
                Some(observability),
            )
        })();
        if let Err(source) = installed {
            lifecycle.stop();
            let exact = exact_worker.shutdown().err();
            let columnar = columnar_worker.shutdown().err();
            let blocking = blocking.shutdown_and_drain().err();
            let cleanup = (exact.is_some() || columnar.is_some() || blocking.is_some()).then_some(
                ProductionGraphShutdownError {
                    exact,
                    columnar,
                    blocking,
                    ..ProductionGraphShutdownError::checkpoint_close_only()
                },
            );
            return Err(ProductionGraphBuildError::Activation { source, cleanup });
        }
        Ok(Self {
            control_binding,
            lifecycle,
            spawner,
            blocking,
            notifier,
            hosted,
            hosted_http,
            exact_worker,
            columnar_worker,
        })
    }
    pub(crate) fn is_available(&self) -> bool {
        use riffdb_api_grpc::GrpcLifecycleRoute;
        self.lifecycle
            .admit_authenticated(riffdb_types::ServiceOperationV1::GetHealth)
            .is_some()
            || (self.lifecycle.runtime_routing().is_routing_allowed()
                && self.lifecycle.follower_history().is_some())
    }
    pub(crate) fn hosted_mcp_dependencies(&self) -> Option<HostedMcpDependencies> {
        self.hosted.clone()
    }
    pub(crate) fn hosted_http_dependencies(&self) -> HostedHttpDependencies {
        self.hosted_http.clone()
    }
    /// Transport admission must be closed before draining admitted requests.
    pub(crate) async fn shutdown(mut self) -> Result<(), riffdb_storage_api::StorageError> {
        drop(self.control_binding.take());
        self.lifecycle.stop();
        self.columnar_worker.stop_admission();
        self.lifecycle
            .runtime_routing()
            .fail_authoritative_readiness(
                riffdb_service::AuthoritativeReadinessFailure::CoordinatorFenced,
            );
        let notification = ProjectionSchemaRegistry::new(Vec::new())
            .map_err(|_| unavailable())
            .and_then(|empty| {
                self.notifier
                    .synchronize_registry(&empty)
                    .map(|_| ())
                    .map_err(|_| unavailable())
            });
        self.spawner.wait_for_idle().await;
        tokio::task::spawn_blocking(move || {
            let exact = self.exact_worker.shutdown().map_err(|_| unavailable());
            let columnar = self.columnar_worker.shutdown().map_err(|_| unavailable());
            let blocking = self
                .blocking
                .shutdown_and_drain()
                .map_err(|_| unavailable());
            exact.and(columnar).and(blocking)
        })
        .await
        .map_err(|_| unavailable())?
        .map_err(|_| unavailable())
        .and(notification)
    }
}
fn unavailable() -> riffdb_storage_api::StorageError {
    riffdb_storage_api::StorageError::new(riffdb_storage_api::StorageErrorKind::Unavailable, None)
}
struct FollowerOperationalStatus {
    health: BlockingPortExecutor<(), OperationalHealthSnapshot, OperationalStatusError>,
    statistics: BlockingPortExecutor<(), OperationalStatisticsSnapshot, OperationalStatusError>,
}
impl FollowerOperationalStatus {
    fn new(
        reads: FollowerReadSnapshots,
        columnar: Arc<FollowerColumnarRuntime>,
        driver: &BlockingPortDriver,
    ) -> Self {
        let source = reads.clone();
        let health = driver.executor(move |()| {
            let view = source
                .latest()
                .map_err(|_| OperationalStatusError::Unavailable)?;
            let catalog = if view.catalog().is_some() {
                HealthComponentStatus::Healthy
            } else {
                HealthComponentStatus::Degraded
            };
            OperationalHealthSnapshot::new(vec![
                ComponentHealth::new(
                    HealthComponentKind::AuthoritativeStorage,
                    HealthComponentStatus::Healthy,
                ),
                ComponentHealth::new(HealthComponentKind::Catalog, catalog),
                ComponentHealth::new(
                    HealthComponentKind::Projection,
                    if columnar.is_healthy() {
                        catalog
                    } else {
                        HealthComponentStatus::Degraded
                    },
                ),
                ComponentHealth::replication(follower_replication_statistics_from_reads(
                    &view, &source,
                )?),
            ])
            .and_then(|snapshot| {
                // ADR-0203: the member is present in authenticated health. A
                // follower's startup always takes the complete path and runs no
                // background scrub, so its member honestly stays pending.
                let lineage = view.history().lineage();
                snapshot
                    .with_database_lineage(
                        lineage.database_id(),
                        lineage.history_incarnation(),
                        lineage.leadership_epoch(),
                    )
                    .with_storage_scrub(riffdb_service::StorageScrubHealth::new(
                        riffdb_service::StorageScrubHealthState::Pending,
                    )?)
            })
            .map_err(|_| OperationalStatusError::Integrity)
        });
        let statistics = driver.executor(move |()| {
            let view = reads
                .latest()
                .map_err(|_| OperationalStatusError::Unavailable)?;
            let count = view
                .catalog()
                .map(|catalog| u32::try_from(catalog.bundle().bundle().projections().len()))
                .transpose()
                .map_err(|_| OperationalStatusError::Integrity)?;
            Ok(OperationalStatisticsSnapshot::new(
                view.history().tail().frontier().application(),
                None,
                count,
            )
            .with_replication(follower_replication_statistics_from_reads(&view, &reads)?))
        });
        Self { health, statistics }
    }
}
pub(crate) fn follower_replication_statistics_from_reads(
    view: &crate::replication_bootstrap::FollowerReadView,
    reads: &FollowerReadSnapshots,
) -> Result<riffdb_service::ReplicationStatistics, OperationalStatusError> {
    let applied = view.history().tail().frontier();
    let (acknowledged, observed_source_head) = match reads.recorded_journal_observation() {
        Some(observation) => (
            Some(observation.history.tail().frontier()),
            observation.source_head,
        ),
        None => (
            view.acknowledged().map(|point| point.frontier()),
            view.source_head(),
        ),
    };
    let source_frontier = if reads.source_stalled() {
        None
    } else {
        observed_source_head.map(|head| head.frontier())
    };
    riffdb_service::ReplicationStatistics::follower(applied, acknowledged, source_frontier)
        .map_err(|_| OperationalStatusError::Integrity)
}

/// A follower whose source stalled it (`source_stalled`) reports its source
/// head unknown: the source refuses it, so its lag cannot be measured and its
/// replication component is degraded (hazard (b) of WP-983).
#[cfg(test)]
pub(crate) fn follower_replication_statistics(
    view: &crate::replication_bootstrap::FollowerReadView,
    source_stalled: bool,
) -> Result<riffdb_service::ReplicationStatistics, OperationalStatusError> {
    riffdb_service::ReplicationStatistics::follower(
        view.history().tail().frontier(),
        view.acknowledged().map(|point| point.frontier()),
        if source_stalled {
            None
        } else {
            view.source_head().map(|head| head.frontier())
        },
    )
    .map_err(|_| OperationalStatusError::Integrity)
}
impl OperationalStatusPort for FollowerOperationalStatus {
    fn reserve_health<'a>(
        &'a self,
        control: &'a riffdb_service::RequestControl,
    ) -> riffdb_service::PortFuture<
        'a,
        riffdb_service::BoxPortCapacityPermit<
            (),
            OperationalHealthSnapshot,
            OperationalStatusError,
        >,
        riffdb_service::PortAdmissionError,
    > {
        Box::pin(self.health.reserve_async(control))
    }
    fn reserve_statistics<'a>(
        &'a self,
        control: &'a riffdb_service::RequestControl,
    ) -> riffdb_service::PortFuture<
        'a,
        riffdb_service::BoxPortCapacityPermit<
            (),
            OperationalStatisticsSnapshot,
            OperationalStatusError,
        >,
        riffdb_service::PortAdmissionError,
    > {
        Box::pin(self.statistics.reserve_async(control))
    }
}
