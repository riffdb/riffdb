//! A control-plane designation promotion (ADR-0405 decisions 3 to 6).
//!
//! The committed `Fork` designation of this node is the fence: no record is
//! read from the old primary and no operator capability is reauthorized. The
//! attempt is audited under the fixed service principal
//! `riffdb-control-plane` with the `ControlPlane` ingress, or, for a
//! designation `cluster promote` appended, under the operator's principal
//! with the request's `Grpc` ingress (ADR-0387 Amendment 3 item 6). It is
//! checked against the applied control state before drain and again, under
//! the report lock, before `Selected`, and then runs the operator path's
//! cutover.
use super::*;
use crate::promotion_admission::{DesignatedPromotion, PromotionController};
use riffdb_storage_api::{
    AuditPrincipalV1, DesignationFenceEvidenceV1, ReplicationPromotionRequestV1 as Request,
};
use riffdb_types::{ActorId, ActorKind, CapabilityId, ReplicationPromotionOperationId};

/// The fixed service principal of every designation promotion the control
/// plane's driver initiates.
pub(crate) const CONTROL_PLANE_PRINCIPAL: &str = "riffdb-control-plane";

/// Whether `principal` is the control plane's own service principal.
pub(crate) fn is_control_plane_principal(principal: &AuditPrincipalV1) -> bool {
    principal.actor_kind() == ActorKind::Service && names_control_plane(principal)
}

/// Whether `principal` names the reserved control-plane actor id, of any
/// kind. An operator's receipt never does, so a receipt that names it with
/// another kind is neither the control plane's nor an operator's.
pub(crate) fn names_control_plane(principal: &AuditPrincipalV1) -> bool {
    principal.principal_id().as_str() == CONTROL_PLANE_PRINCIPAL
}

/// The ingress a designation promotion's record carries, derived from its
/// attempt receipt's principal alone, so a restart that completes it derives
/// the same record: the control plane's own principal arrives by the
/// `ControlPlane` ingress, and an operator's `cluster promote` by `Grpc`, the
/// only transport `ChangeCluster` has (ADR-0387 Amendment 3 item 6).
pub(crate) fn designation_ingress(principal: &AuditPrincipalV1) -> ServiceIngressKindV1 {
    if is_control_plane_principal(principal) {
        ServiceIngressKindV1::ControlPlane
    } else {
        ServiceIngressKindV1::Grpc
    }
}

/// Commits `C` from a durable `RDBOMPV1` prepared marker on a closed follower
/// store, checkpoints the stage, and renames it over `db_path` while retaining
/// the prepared marker (`ADR-0380` decision 14: a crash before designation
/// restarts silent-at-`C`, and the promoted primary arms its new-epoch
/// activation hold until `min(K, |S|)` hold `C`).
pub(super) fn commit_follower_prepared_marker_closed(
    db_path: &std::path::Path,
    inputs: riffdb_storage_api::StartupValidationInputs,
    commit_profile: riffdb_storage_redb::RedbCommitProfile,
    extent_profile: riffdb_storage_redb::JournalExtentProfile,
    marker: &riffdb_storage_api::OnlineMigrationPreparedMarkerV1,
) -> Result<riffdb_storage_api::ChangelogHistoryPointV3, Failure> {
    let checked = crate::startup::open_redb_follower_startup_with_profiles_cancellable(
        db_path,
        inputs,
        commit_profile,
        extent_profile,
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
    )
    .map_err(|_| Failure::ValidationFailed)?;
    let current_pos = checked
        .applier
        .journal_tail_position()
        .map_err(|_| Failure::StorageUnavailable)?;
    if current_pos.sequence() >= marker.cutover().position().sequence() {
        checked.applier.close().map_err(|_| Failure::DrainFailed)?;
        return Ok(current_pos);
    }
    let prepare = checked
        .applier
        .read_online_migration_prepare_sync(marker.operation_id())
        .map_err(|_| Failure::StorageUnavailable)?
        .ok_or(Failure::ValidationFailed)?;
    checked.applier.close().map_err(|_| Failure::DrainFailed)?;

    let (stage_path, resolved_anchor) =
        riffdb_storage_redb::try_resume_follower_online_migration_stage(db_path, &prepare)
            .map_err(|_| Failure::StorageUnavailable)?
            .ok_or(Failure::ValidationFailed)?;
    let store = riffdb_storage_redb::RedbFollowerStore::open_with_commit_profile(
        &stage_path,
        riffdb_storage_redb::RedbCommitProfile::Hardened,
    )
    .map_err(|_| Failure::StorageUnavailable)?;
    let stage = riffdb_storage_redb::RedbContractMigrationStage::open_follower_online(
        store,
        &prepare,
        resolved_anchor,
    )
    .map_err(|_| Failure::ValidationFailed)?;
    let required = stage
        .durable_online_journal()
        .map_err(|_| Failure::StorageUnavailable)?
        .ok_or(Failure::ValidationFailed)?
        .required_projections()
        .to_vec();
    let reached = stage
        .commit_prepared_follower_cutover_closed(db_path, &required, marker)
        .map_err(|_| Failure::ValidationFailed)?;
    stage
        .checkpoint_for_cutover()
        .map_err(|_| Failure::StorageUnavailable)?;
    drop(stage);
    riffdb_storage_redb::publish_follower_online_migration_stage(db_path, marker.operation_id())
        .map_err(|_| Failure::StorageUnavailable)?;
    Ok(reached)
}

/// Executes a prepared designee's pre-designation drain (`ADR-0380` decision
/// 14, `ADR-0387` annex 4.2 / U11): stops the live follower, commits `C` from
/// its durable `RDBOMPV1` marker, renames (retaining the marker), restarts the
/// follower silent-at-`C`, and reports the drained frontier at `C`.
#[allow(clippy::too_many_arguments)]
pub(super) async fn drain_prepared_cutover(
    config: &ServerConfig,
    database_index: usize,
    completion: tokio::sync::oneshot::Sender<Option<riffdb_replication::ControlFrontierPosition>>,
    routes: &GrpcDatabaseRoutes,
    hosted_mcp: &Option<HostedMcp>,
    hosted_http: &Option<HostedHttp>,
    graphs: &mut [MultiDatabaseGraph],
) -> Result<bool, DaemonError> {
    let generation = graphs
        .get_mut(database_index)
        .ok_or(DaemonError::MaintenanceDriver)?;
    if generation.deprovisioned || generation.follower.is_none() {
        let _ = completion.send(None);
        return Ok(false);
    }
    let database = config
        .databases()
        .iter()
        .find(|db| db.alias() == &generation.alias)
        .ok_or(DaemonError::MaintenanceDriver)?;
    let path = database.database_path().to_path_buf();
    let Some(marker) = riffdb_storage_redb::read_active_follower_prepared_marker(&path)
        .ok()
        .flatten()
    else {
        let _ = completion.send(None);
        return Ok(false);
    };
    let Ok(prepared) = GenerationInputs::load(config) else {
        let _ = completion.send(None);
        return Ok(false);
    };
    let storage = generation
        .maintenance
        .as_ref()
        .ok_or(DaemonError::MaintenanceDriver)?
        .storage();
    let drain_custody = storage
        .acquire_custody_async(riffdb_service::MaintenanceBusyV1::startup_or_recovery())
        .await
        .map_err(|()| DaemonError::MaintenanceDriver)?;
    // Take the follower offline so its `.redb` file lock is released before
    // committing `C` on the stage and renaming over the store.
    generation.lifecycle.stop();
    let (initializing, _activator, issuer) = RiffDbService::begin_initialization();
    let offline = Arc::new(ProductionLifecycleRoute::new_with_maintenance(
        initializing,
        issuer,
        RuntimeRoutingState::new(),
        generation.maintenance_lifecycle.clone(),
    ));
    let _ = routes.replace(&generation.alias, offline.clone());
    generation.lifecycle = offline;
    if let Some(hosted) = hosted_mcp {
        let _ = hosted.suspend(&generation.alias);
    }
    if let Some(hosted) = hosted_http {
        let _ = hosted.suspend(&generation.alias);
    }
    let Some(follower) = generation.follower.take() else {
        let _ = completion.send(None);
        return Ok(false);
    };
    if follower.shutdown().await.is_err() {
        let _ = completion.send(None);
        return Err(DaemonError::MaintenanceDriver);
    }

    let drain_path = path.clone();
    let inputs = prepared.startup_inputs.clone();
    let commit_profile = config.redb_commit_profile();
    let extent_profile = database.limits().extent_profile();
    let marker_clone = marker.clone();
    let drained = riffdb_commit::seam_ports::spawn_blocking(move || {
        commit_follower_prepared_marker_closed(
            &drain_path,
            inputs,
            commit_profile,
            extent_profile,
            &marker_clone,
        )
    })
    .await
    .map_err(|_| DaemonError::MaintenanceDriver)?;
    drop(drain_custody);

    // Restart the follower over the store (now at `C` with marker retained ->
    // silent-at-`C`, refusing all application reads until designated and held).
    if let Err(error) = restore_follower(
        config,
        database,
        generation,
        routes,
        hosted_mcp,
        hosted_http,
    )
    .await
    {
        let _ = completion.send(None);
        return Err(error);
    }
    let Ok(cutover_point) = drained else {
        let _ = completion.send(None);
        return Ok(false);
    };
    let lineage = marker.lineage();
    let _ = completion.send(Some(riffdb_replication::ControlFrontierPosition {
        leadership_epoch: lineage.leadership_epoch().get(),
        transaction_sequence: cutover_point.sequence().get(),
        history_incarnation: lineage.history_incarnation(),
        history_hash: cutover_point.history_hash(),
        prepared_cutover: None,
        handed_off: false,
    }));
    Ok(false)
}

/// Runs one designation promotion and completes `completion` with whether
/// the cutover committed and the primary graph was installed. True means a
/// new source graph was installed; a refusal before drain leaves the
/// follower intact.
#[allow(clippy::too_many_arguments)]
pub(super) async fn run(
    config: &ServerConfig,
    started_at: riffdb_types::Timestamp,
    database_index: usize,
    designated: DesignatedPromotion,
    completion: tokio::sync::oneshot::Sender<bool>,
    routes: &GrpcDatabaseRoutes,
    hosted_mcp: &Option<HostedMcp>,
    hosted_http: &Option<HostedHttp>,
    graphs: &mut [MultiDatabaseGraph],
    recovery: &MaintenanceRecoveryController,
) -> Result<bool, DaemonError> {
    let generation = graphs
        .get_mut(database_index)
        .ok_or(DaemonError::MaintenanceDriver)?;
    let database = config
        .databases()
        .iter()
        .find(|db| db.alias() == &generation.alias)
        .ok_or(DaemonError::MaintenanceDriver)?;
    let Some(admitted) = admit(config, generation, database, designated).await? else {
        let _ = completion.send(false);
        return Ok(false);
    };
    let Admitted {
        mut attempt,
        evidence,
        prepared,
        custody,
    } = admitted;
    let storage = generation
        .maintenance
        .as_ref()
        .ok_or(DaemonError::MaintenanceDriver)?
        .storage();
    let mut frozen = None;
    let outcome = std::panic::AssertUnwindSafe(execute(
        config,
        database,
        started_at,
        generation,
        routes,
        hosted_mcp,
        hosted_http,
        &mut attempt,
        evidence,
        prepared,
        recovery,
        &mut frozen,
    ))
    .catch_unwind()
    .await
    .unwrap_or(Err(Failure::StorageUnavailable));
    match outcome {
        Ok(()) => {
            drop(frozen);
            drop(custody);
            let _ = completion.send(true);
            Ok(true)
        }
        Err(failure) => {
            let uncertain = record_failure(&storage, &mut attempt, failure);
            drop(custody);
            // From CutoverPending the frozen record is completed or
            // reconciled at restart before the plane serves a report.
            if let (Ok(true) | Err(_), Some(frozen)) = (&uncertain, frozen) {
                frozen.keep();
            }
            let uncertain = match uncertain {
                Ok(uncertain) => uncertain,
                Err(error) => {
                    let _ = completion.send(false);
                    return Err(error);
                }
            };
            // ADR-0405 decision 3: a check that fails before CutoverPending
            // fails closed with the follower intact. The attempt is closed
            // FailedClosed above; a follower already taken offline restarts
            // over its unchanged store, attached and reporting again, before
            // the term is given up, so a later designation can choose it.
            if !uncertain
                && generation.follower.is_none()
                && let Err(error) = restore_follower(
                    config,
                    database,
                    generation,
                    routes,
                    hosted_mcp,
                    hosted_http,
                )
                .await
            {
                let _ = completion.send(false);
                return Err(error);
            }
            let _ = completion.send(false);
            if generation.follower.is_some() {
                Ok(false)
            } else {
                Err(DaemonError::MaintenanceDriver)
            }
        }
    }
}

/// A fully built replacement follower generation ready to be installed into
/// the daemon's routing tables on the supervisor loop.
pub(crate) struct RestoredFollowerGeneration {
    started: follower::RunningFollowerGeneration,
    promotion: Arc<PromotionController>,
    promotion_receiver: tokio::sync::mpsc::Receiver<crate::promotion_admission::PromotionTrigger>,
    lifecycle: Arc<ProductionLifecycleRoute>,
    routing: RuntimeRoutingState,
}

impl RestoredFollowerGeneration {
    pub(crate) async fn shutdown(self) -> Result<(), DaemonError> {
        self.started.shutdown().await
    }
}

/// Builds a replacement follower generation off the supervisor loop so slow
/// full validation walks or sibling rebuilds never block shutdown or other
/// databases' lifecycle events.
pub(crate) async fn build_restored_follower(
    config: &ServerConfig,
    database: &DatabaseConfig,
    maintenance: MaintenanceController,
    maintenance_lifecycle: Arc<MaintenanceLifecycle>,
) -> Result<RestoredFollowerGeneration, DaemonError> {
    let prepared = GenerationInputs::load(config).map_err(|_| DaemonError::MaintenanceDriver)?;
    // Ensure any background online migration worker from a deposed primary
    // generation has exited and dropped its `RedbSharedPorts` before opening
    // the store in follower mode.
    let stop_maint = maintenance.clone();
    let _ = riffdb_commit::seam_ports::spawn_blocking(move || {
        stop_maint.stop_any_online_worker(std::time::Duration::from_secs(10))
    })
    .await;
    let (promotion, promotion_receiver) = PromotionController::channel();
    let (initializing, activator, issuer) = RiffDbService::begin_initialization();
    let routing = RuntimeRoutingState::new();
    let lifecycle = Arc::new(ProductionLifecycleRoute::new_with_maintenance(
        initializing,
        issuer,
        routing.clone(),
        maintenance_lifecycle,
    ));
    let started = follower::start_online(
        config,
        database,
        prepared.startup_inputs,
        prepared.digest_keys,
        &prepared.clocks,
        activator,
        lifecycle.clone(),
        promotion.clone(),
        maintenance.storage(),
        follower::OnlineStartRetry::SingleAttempt,
    )
    .await
    .inspect_err(|_error| {
        #[cfg(feature = "test-fixtures")]
        crate::control_plane_host::fixture::observe(&match _error {
            DaemonError::Replication(failure) => format!("follower-restart-failed\t{failure:?}"),
            other => format!("follower-restart-failed\t{other:?}"),
        });
    })
    .map_err(|error| match error {
        // Undecided for now, as a deposed primary's probe the designee
        // answers `UNAVAILABLE`: the caller retries the start.
        DaemonError::Replication(failure) if follower::start_retried(failure) => {
            DaemonError::Replication(failure)
        }
        _ => DaemonError::MaintenanceDriver,
    })?;
    Ok(RestoredFollowerGeneration {
        started,
        promotion,
        promotion_receiver,
        lifecycle,
        routing,
    })
}

/// Installs a built replacement follower generation into `generation` and
/// rebinds every ingress to it.
pub(crate) fn install_restored_follower(
    restored: RestoredFollowerGeneration,
    generation: &mut MultiDatabaseGraph,
    routes: &GrpcDatabaseRoutes,
    hosted_mcp: &Option<HostedMcp>,
    hosted_http: &Option<HostedHttp>,
) -> Result<(), DaemonError> {
    generation.generation = generation.generation.saturating_add(1);
    generation.hibernatable = None;
    generation.follower = Some(restored.started);
    generation._promotion = Some(restored.promotion);
    generation.promotion_receiver = Some(restored.promotion_receiver);
    generation.lifecycle = restored.lifecycle;
    generation.routing = restored.routing;
    let alias = generation.alias.clone();
    if let Some(hosted) = hosted_mcp
        && let Some(dependencies) = generation.hosted_mcp_dependencies()
    {
        hosted
            .replace(&alias, dependencies)
            .map_err(|_| DaemonError::MaintenanceDriver)?;
    }
    if let Some(hosted) = hosted_http
        && let Some(dependencies) = generation.hosted_http_dependencies()
    {
        hosted
            .replace(&alias, dependencies)
            .map_err(|_| DaemonError::MaintenanceDriver)?;
    }
    routes
        .replace(&alias, generation.grpc_route())
        .map_err(|_| DaemonError::MaintenanceDriver)?;
    Ok(())
}

/// Restarts this database's follower graph over its store after an attempt
/// failed closed once it was taken offline, as a demotion starts one, and
/// rebinds every ingress to it. Any failure is the caller's to fail closed.
pub(crate) async fn restore_follower(
    config: &ServerConfig,
    database: &DatabaseConfig,
    generation: &mut MultiDatabaseGraph,
    routes: &GrpcDatabaseRoutes,
    hosted_mcp: &Option<HostedMcp>,
    hosted_http: &Option<HostedHttp>,
) -> Result<(), DaemonError> {
    let maintenance = generation
        .maintenance
        .as_ref()
        .ok_or(DaemonError::MaintenanceDriver)?
        .clone();
    let restored = build_restored_follower(
        config,
        database,
        maintenance,
        generation.maintenance_lifecycle.clone(),
    )
    .await?;
    install_restored_follower(restored, generation, routes, hosted_mcp, hosted_http)
}

/// The first and largest waits before a follower restart that decided
/// nothing yet is retried.
const FOLLOWER_RESTART_RETRY_INITIAL: Duration = Duration::from_millis(250);
const FOLLOWER_RESTART_RETRY_MAXIMUM: Duration = Duration::from_secs(5);

/// Spawns a detached follower restart for a stopped generation (ADR-0410
/// decision 2, Amendment 9 decision 6) so slow validation walks or sibling
/// rebuilds never block shutdown or other databases on the supervisor loop.
pub(crate) fn spawn_follower_restart(
    config: &ServerConfig,
    database_index: usize,
    attempt: u32,
    graphs: &mut [MultiDatabaseGraph],
    monitors: &mut Vec<TokioJoinHandle<()>>,
    event_sender: &tokio::sync::mpsc::Sender<MultiDatabaseEvent>,
) {
    let Some(graph) = graphs.get_mut(database_index) else {
        return;
    };
    if graph.follower_restart_in_flight {
        return;
    }
    graph.follower_restart_in_flight = true;
    let generation = graph.generation;
    let config = config.clone();
    let database = config
        .databases()
        .iter()
        .find(|db| db.alias() == &graph.alias)
        .cloned();
    let maintenance = graph.maintenance.clone();
    let maintenance_lifecycle = Arc::clone(&graph.maintenance_lifecycle);
    let sender = event_sender.clone();
    let alias = graph.alias.clone();
    monitors.extend(
        riffdb_commit::seam_ports::spawn(crate::seam_node_state::scope_database(
            alias,
            async move {
                let outcome = match (database, maintenance) {
                    (Some(database), Some(maintenance)) => {
                        build_restored_follower(
                            &config,
                            &database,
                            maintenance,
                            maintenance_lifecycle,
                        )
                        .await
                    }
                    _ => Err(DaemonError::MaintenanceDriver),
                };
                if let Err(tokio::sync::mpsc::error::SendError(
                    MultiDatabaseEvent::FollowerRestartCompleted { outcome, .. },
                )) = sender
                    .send(MultiDatabaseEvent::FollowerRestartCompleted {
                        database_index,
                        generation,
                        attempt,
                        outcome: Box::new(outcome),
                    })
                    .await
                    && let Ok(restored) = *outcome
                {
                    let _ = restored.shutdown().await;
                }
            },
        ))
        .into_tokio_handle(),
    );
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn finish_follower_restart(
    database_index: usize,
    generation: u64,
    attempt: u32,
    outcome: Result<RestoredFollowerGeneration, DaemonError>,
    graphs: &mut [MultiDatabaseGraph],
    routes: &GrpcDatabaseRoutes,
    hosted_mcp: &Option<HostedMcp>,
    hosted_http: &Option<HostedHttp>,
    monitors: &mut Vec<TokioJoinHandle<()>>,
    event_sender: &tokio::sync::mpsc::Sender<MultiDatabaseEvent>,
) {
    let Some(graph) = graphs.get_mut(database_index) else {
        if let Ok(restored) = outcome {
            let _ = restored.shutdown().await;
        }
        return;
    };
    if graph.generation != generation
        || graph.graph.is_some()
        || graph.follower.is_some()
        || graph.deprovisioned
    {
        if let Ok(restored) = outcome {
            let _ = restored.shutdown().await;
        }
        return;
    }
    graph.follower_restart_in_flight = false;
    let restarted = match outcome {
        Ok(restored) => install_restored_follower(restored, graph, routes, hosted_mcp, hosted_http),
        Err(error) => Err(error),
    };
    #[cfg(feature = "test-fixtures")]
    crate::control_plane_host::fixture::observe(&format!(
        "follower-restarted\t{:?}",
        restarted.as_ref().map(|_| ()).map_err(DaemonError::kind)
    ));
    match restarted {
        Ok(()) => {
            if let Some(mut promo_rx) = graph.promotion_receiver.take() {
                let sender = event_sender.clone();
                monitors.extend(
                    riffdb_commit::seam_ports::spawn(async move {
                        while let Some(trigger) = promo_rx.recv().await {
                            if sender
                                .send(MultiDatabaseEvent::Promotion {
                                    database_index,
                                    trigger,
                                })
                                .await
                                .is_err()
                            {
                                return;
                            }
                        }
                    })
                    .into_tokio_handle(),
                );
                monitors.push(spawn_multi_runtime_monitor(
                    database_index,
                    graph.generation,
                    graph.routing.clone(),
                    event_sender.clone(),
                ));
            }
        }
        Err(DaemonError::Replication(failure)) if follower::start_retried(failure) => {
            let wait = FOLLOWER_RESTART_RETRY_INITIAL
                .saturating_mul(2_u32.saturating_pow(attempt.min(8)))
                .min(FOLLOWER_RESTART_RETRY_MAXIMUM);
            let (sender, generation) = (event_sender.clone(), graph.generation);
            monitors.extend(
                riffdb_commit::seam_ports::spawn(async move {
                    riffdb_commit::seam_ports::sleep(wait).await;
                    let _ = sender
                        .send(MultiDatabaseEvent::RetryFollowerRestart {
                            database_index,
                            generation,
                            attempt: attempt.saturating_add(1),
                        })
                        .await;
                })
                .into_tokio_handle(),
            );
        }
        Err(_) => {}
    }
}

struct Admitted {
    attempt: Receipt,
    evidence: DesignationFenceEvidenceV1,
    prepared: GenerationInputs,
    custody: crate::maintenance_custody::MaintenanceCustodyGuard,
}

/// Builds the evidence at this follower's durable head, audits the attempt
/// and runs the first decision 3 check. `None` when no attempt starts: no
/// follower, evidence the designation does not describe, or another attempt
/// not yet terminal (decision 6). A failed check fails the audited attempt
/// closed with the follower intact.
async fn admit(
    config: &ServerConfig,
    generation: &mut MultiDatabaseGraph,
    database: &DatabaseConfig,
    designated: DesignatedPromotion,
) -> Result<Option<Admitted>, DaemonError> {
    if generation.deprovisioned || generation.follower.is_none() {
        return Ok(None);
    }
    let Some(source) = database.follower() else {
        return Ok(None);
    };
    let Some(history) = crate::control_plane_host::bound_history() else {
        return Ok(None);
    };
    let DesignatedPromotion {
        cluster_id,
        designation,
        reports,
        initiator,
    } = designated;
    // An operator's request arrives only by gRPC; any other ingress could
    // not be derived again from the receipt at restart, so none starts.
    if let riffdb_replication::ControlPromotionInitiator::Operator { principal, ingress } =
        &initiator
        && (*ingress != ServiceIngressKindV1::Grpc || names_control_plane(principal))
    {
        return Ok(None);
    }
    let Ok(evidence) = DesignationFenceEvidenceV1::new(
        cluster_id,
        designation.node_id,
        designation.epoch,
        source.hold,
        reports,
        history,
    ) else {
        return Ok(None);
    };
    let Ok(prepared) = GenerationInputs::load(config) else {
        return Ok(None);
    };
    let mint = || prepared.identifiers.request_ids().next_request_id().ok();
    let (Some(request_id), Some(operation), Some(capability)) = (mint(), mint(), mint()) else {
        return Ok(None);
    };
    let Ok(operation) = ReplicationPromotionOperationId::from_bytes(operation.into_bytes()) else {
        return Ok(None);
    };
    let Ok(capability) = CapabilityId::from_bytes(capability.into_bytes()) else {
        return Ok(None);
    };
    // The `Continue` a switchover hands this follower keeps the source
    // incarnation (ADR-0387 Amendment 2 item 3); a `Fork` mints one.
    let lossless =
        designation.kind == riffdb_storage_api::control_store::ControlDesignationKindV1::Continue;
    let Ok(request) = Request::for_designation_with_mode(operation, &evidence, lossless) else {
        return Ok(None);
    };
    let Ok(now) = prepared.clocks.authorization().now() else {
        return Ok(None);
    };
    let principal = match initiator {
        riffdb_replication::ControlPromotionInitiator::ControlPlane => AuditPrincipalV1::new(
            ActorId::new(CONTROL_PLANE_PRINCIPAL).map_err(|_| DaemonError::MaintenanceDriver)?,
            ActorKind::Service,
            capability,
            std::num::NonZeroU64::MIN,
        ),
        riffdb_replication::ControlPromotionInitiator::Operator { principal, .. } => principal,
    };
    let mut attempt = Receipt::attempted(request, request_id, principal, None, now);
    let storage = generation
        .maintenance
        .as_ref()
        .ok_or(DaemonError::MaintenanceDriver)?
        .storage();
    let custody = storage
        .acquire_custody_async(riffdb_service::MaintenanceBusyV1::promotion(operation))
        .await
        .map_err(|()| DaemonError::MaintenanceDriver)?;
    let mut owner_slot = storage
        .write()
        .map_err(|_| DaemonError::MaintenanceDriver)?;
    let mut owner = owner_slot
        .ordinary_mut()
        .map_err(|_| DaemonError::MaintenanceDriver)?;
    let inventory = owner
        .ordinary_ref()
        .promotion_receipts()
        .map_err(DaemonError::MaintenanceStorage)?;
    // One attempt at a time, so one designation yields at most one
    // Promotion transaction (decision 6).
    if inventory.receipts().iter().any(|row| !row.is_terminal()) {
        return Ok(None);
    }
    owner
        .persist_promotion_receipt(&attempt)
        .map_err(DaemonError::MaintenanceStorage)?;
    let database_id = history.lineage().database_id();
    if crate::control_plane_host::verify_designation(&evidence, database_id).is_err() {
        attempt
            .advance(Step::FailedClosed(Failure::FenceInvalid))
            .map_err(|_| DaemonError::MaintenanceDriver)?;
        owner
            .persist_promotion_receipt(&attempt)
            .map_err(DaemonError::MaintenanceStorage)?;
        return Ok(None);
    }
    Ok(Some(Admitted {
        attempt,
        evidence,
        prepared,
        custody,
    }))
}

#[allow(clippy::too_many_arguments)]
async fn execute(
    config: &ServerConfig,
    database: &DatabaseConfig,
    started_at: riffdb_types::Timestamp,
    generation: &mut MultiDatabaseGraph,
    routes: &GrpcDatabaseRoutes,
    hosted_mcp: &Option<HostedMcp>,
    hosted_http: &Option<HostedHttp>,
    attempt: &mut Receipt,
    evidence: DesignationFenceEvidenceV1,
    prepared: GenerationInputs,
    recovery: &MaintenanceRecoveryController,
    frozen: &mut Option<crate::control_plane_host::FrozenReports>,
) -> Result<(), Failure> {
    let maintenance = generation
        .maintenance
        .as_ref()
        .ok_or(Failure::StorageUnavailable)?
        .clone();
    let owner = maintenance.storage();
    let total_started = riffdb_commit::seam_ports::now();
    take_offline(generation, routes, hosted_mcp, hosted_http, &owner, attempt).await?;
    let drain_ms = u64::try_from(total_started.elapsed().as_millis()).unwrap_or(u64::MAX);
    let read_started = riffdb_commit::seam_ports::now();
    let path = database.database_path().to_path_buf();
    let commit_profile = config.redb_commit_profile();
    let extent_profile = database.limits().extent_profile();
    let (history, state) = riffdb_commit::seam_ports::spawn_blocking(move || {
        let (history, state, _, _) =
            riffdb_storage_redb::RedbFollowerStore::read_drained_promotion_state(
                &path,
                commit_profile,
                extent_profile,
                None,
                None,
            )
            .map_err(|_| Failure::ValidationFailed)?;
        Ok::<_, Failure>((history, state))
    })
    .await
    .map_err(|_| Failure::StorageUnavailable)??;
    let read_state_ms = u64::try_from(read_started.elapsed().as_millis()).unwrap_or(u64::MAX);
    // The drained store's tail must still be the designation's anchor.
    if history.lineage() != evidence.source_history().lineage()
        || history.tail() != evidence.applied()
    {
        return Err(Failure::FenceInvalid);
    }
    let database_id = history.lineage().database_id();
    *frozen = Some(
        crate::control_plane_host::freeze_for_designation(&evidence, database_id)
            .map_err(|_| Failure::FenceInvalid)?,
    );
    let ingress = designation_ingress(attempt.principal());
    let selection = Selection::new_designated(attempt.request(), state, evidence)
        .map_err(|_| Failure::FenceInvalid)?;
    let timestamp = prepared
        .clocks
        .authorization()
        .now()
        .map_err(|_| Failure::StorageUnavailable)?;
    cut_over(
        config,
        database,
        started_at,
        generation,
        routes,
        hosted_mcp,
        hosted_http,
        attempt,
        selection,
        timestamp,
        ingress,
        recovery,
        prepared,
        maintenance,
        None,
        (drain_ms, read_state_ms, total_started),
    )
    .await
    .map(drop)
}

/// Persists the failure step, never over a later phase, and returns
/// whether the outcome is uncertain (the attempt reached `CutoverPending`).
fn record_failure(
    storage: &crate::maintenance_adapter::SharedMaintenanceStorage,
    attempt: &mut Receipt,
    failure: Failure,
) -> Result<bool, DaemonError> {
    let mut owner_slot = storage
        .write()
        .map_err(|_| DaemonError::MaintenanceDriver)?;
    let mut owner = owner_slot
        .ordinary_mut()
        .map_err(|_| DaemonError::MaintenanceDriver)?;
    let inventory = owner
        .ordinary_ref()
        .promotion_receipts()
        .map_err(DaemonError::MaintenanceStorage)?;
    *attempt = inventory
        .receipts()
        .iter()
        .find(|r| r.request_id() == attempt.request_id())
        .cloned()
        .ok_or(DaemonError::MaintenanceDriver)?;
    let uncertain = matches!(
        attempt.phase(),
        Phase::CutoverPending | Phase::CutoverCommitted | Phase::Validated | Phase::Succeeded
    );
    if !attempt.is_terminal() {
        let step = if uncertain {
            Step::Uncertain(if failure == Failure::ValidationFailed {
                failure
            } else {
                Failure::StorageUnavailable
            })
        } else {
            Step::FailedClosed(failure)
        };
        attempt
            .advance(step)
            .map_err(|_| DaemonError::MaintenanceDriver)?;
        owner
            .persist_promotion_receipt(attempt)
            .map_err(DaemonError::MaintenanceStorage)?;
    }
    Ok(uncertain)
}
