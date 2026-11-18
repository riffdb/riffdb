//! Daemon integration for non-blocking online catch-up contract migrations and
//! `<500ms` in-place generation swaps behind `CutoverHoldGate` (`ADR-0352`).

use super::*;
use crate::cutover_hold_gate::CutoverHoldRoute;
use crate::online_migration_driver::{
    CUTOVER_CONVERGENCE_BUDGET, MAX_DEFERRED_CUTOVER_ATTEMPTS, OnlineCutoverStageOutcome,
    OnlineMigrationBackgroundOutcome, PreparedOnlineMigrationCutover, RunningOnlineMigrationWorker,
    finalize_online_stage_under_cutover_hold, publish_and_complete_online_cutover,
};

/// Reconciles any persisted `OnlineContractMigrationReceiptV1` after `v1` opens
/// on startup (`MIG-021`), re-pinning the V3 hold and spawning the background
/// catch-up worker if the receipt is in `Backfilling` or `CatchingUp`.
pub(crate) fn reconcile_and_spawn_online_migration_if_active(
    config: &ServerConfig,
    graph: &RunningProductionGraph,
    maintenance: &MaintenanceController,
) -> Result<Option<RunningOnlineMigrationWorker>, DaemonError> {
    let build =
        contract_migration_backup_build_metadata().map_err(|_| DaemonError::MaintenanceDriver)?;
    let shared_ports = graph.shared_read_ports();
    let storage = maintenance.storage();
    let reconciled = {
        let slot = storage.lock().map_err(|_| DaemonError::MaintenanceDriver)?;
        let maint = slot
            .ordinary_ref()
            .map_err(|_| DaemonError::MaintenanceDriver)?;
        riffdb_storage_redb::RedbOnlineMigrationController::reconcile_after_reopen(
            maint,
            &shared_ports,
            &build,
        )
        .map_err(DaemonError::MaintenanceStorage)?
    };
    let Some(receipt) = reconciled else {
        return Ok(None);
    };
    match receipt.current_phase() {
        riffdb_storage_api::OnlineMigrationPhaseV1::Snapshotting
        | riffdb_storage_api::OnlineMigrationPhaseV1::Backfilling
        | riffdb_storage_api::OnlineMigrationPhaseV1::CatchingUp => {
            let _ = maintenance
                .claim_resumed_online_migration(receipt.database_id(), receipt.operation_id());
            let worker = RunningOnlineMigrationWorker::spawn(
                storage,
                shared_ports,
                receipt.operation_id(),
                config.redb_commit_profile(),
                build,
            );
            maintenance.register_online_worker(worker.sync_handle());
            Ok(Some(worker))
        }
        riffdb_storage_api::OnlineMigrationPhaseV1::Paused => {
            let _ = maintenance
                .claim_resumed_online_migration(receipt.database_id(), receipt.operation_id());
            Ok(None)
        }
        riffdb_storage_api::OnlineMigrationPhaseV1::CuttingOver
        | riffdb_storage_api::OnlineMigrationPhaseV1::Complete
        | riffdb_storage_api::OnlineMigrationPhaseV1::FailedClosed
        | riffdb_storage_api::OnlineMigrationPhaseV1::Aborted => Ok(None),
    }
}

/// Spawns a background `RunningOnlineMigrationWorker` for a newly accepted
/// `OnlineContractMigrationApply` trigger.
pub(crate) fn spawn_online_migration_for_trigger(
    config: &ServerConfig,
    graph: &RunningProductionGraph,
    maintenance: &MaintenanceController,
    operation_id: riffdb_types::ContractMigrationOperationId,
) -> Result<RunningOnlineMigrationWorker, DaemonError> {
    spawn_online_migration_with_attempts(config, graph, maintenance, operation_id, 0)
}

fn spawn_online_migration_with_attempts(
    config: &ServerConfig,
    graph: &RunningProductionGraph,
    maintenance: &MaintenanceController,
    operation_id: riffdb_types::ContractMigrationOperationId,
    deferred_attempts: u8,
) -> Result<RunningOnlineMigrationWorker, DaemonError> {
    let build =
        contract_migration_backup_build_metadata().map_err(|_| DaemonError::MaintenanceDriver)?;
    let worker = RunningOnlineMigrationWorker::spawn_with_deferred_attempts(
        maintenance.storage(),
        graph.shared_read_ports(),
        operation_id,
        config.redb_commit_profile(),
        build,
        deferred_attempts,
    );
    maintenance.register_online_worker(worker.sync_handle());
    Ok(worker)
}

/// Executes `<500ms` single-DB online cutover behind `CutoverHoldGate` without
/// closing `HostedGrpc`, `HostedMcp`, or `HostedHttp` (`ADR-0352` Decision 1.4).
#[expect(
    clippy::too_many_arguments,
    reason = "in-place cutover coordinates active graph, routing, hold gate, maintenance, and server config"
)]
pub(crate) async fn execute_single_db_online_cutover(
    config: &ServerConfig,
    started_at: riffdb_types::Timestamp,
    mut graph: RunningProductionGraph,
    routing: RuntimeRoutingState,
    cutover_route: &Arc<CutoverHoldRoute>,
    maintenance_lifecycle: &Arc<MaintenanceLifecycle>,
    maintenance: &MaintenanceController,
    demotion: Option<Arc<crate::demotion_admission::DemotionController>>,
    recovery: &MaintenanceRecoveryController,
    prepared: PreparedOnlineMigrationCutover,
) -> Result<
    (
        RunningProductionGraph,
        RuntimeRoutingState,
        Option<RunningOnlineMigrationWorker>,
    ),
    DaemonError,
> {
    let operation_id = prepared.operation_id;
    let deferred_attempts = prepared.deferred_attempts;
    let enforce_convergence_budget = deferred_attempts < MAX_DEFERRED_CUTOVER_ATTEMPTS;
    let drain_budget = if enforce_convergence_budget {
        CUTOVER_CONVERGENCE_BUDGET
    } else {
        std::time::Duration::from_millis(riffdb_storage_api::CUTOVER_HOLD_MAX_DURATION_MS)
    };
    let commit_profile = config.redb_commit_profile();

    // 1. Park incoming callers in FIFO order and drain in-flight v1 operations
    // within the 250ms convergence budget (deferring cleanly to CatchingUp on timeout).
    #[cfg(feature = "test-fixtures")]
    crate::online_cutover_probe::observe(
        crate::online_cutover_probe::OnlineCutoverTestPoint::BeforeHoldBegin,
        Some(cutover_route.gate()),
    );
    cutover_route.gate().begin_hold();
    let _ = graph.begin_cutover_idle_drain();
    let hold_started = std::time::Instant::now();
    #[cfg(feature = "test-fixtures")]
    crate::online_cutover_probe::observe(
        crate::online_cutover_probe::OnlineCutoverTestPoint::HoldBegunBeforeDrain,
        Some(cutover_route.gate()),
    );
    if tokio::time::timeout(
        drain_budget,
        cutover_route.gate().wait_for_in_flight_drain(),
    )
    .await
    .is_err()
    {
        let _ = graph.end_cutover_idle_drain();
        cutover_route.gate().release_hold();
        #[cfg(feature = "test-fixtures")]
        crate::online_cutover_probe::observe(
            crate::online_cutover_probe::OnlineCutoverTestPoint::DeferredBackToCatchingUp,
            Some(cutover_route.gate()),
        );
        let worker = spawn_online_migration_with_attempts(
            config,
            &graph,
            maintenance,
            operation_id,
            deferred_attempts.saturating_add(1),
        )?;
        return Ok((graph, routing, Some(worker)));
    }

    // 2. Quiesce every authoritative and background writer (`saga`, `outbox`,
    // `registration`, `retention`, supervised jobs, `archive`, derived workers,
    // and `CommitCoordinator`) BEFORE capturing the final v1 frontier (`MIG-022`).
    let _ = cutover_route.clear_active_for_swap();
    let _ = graph.begin_transport_shutdown();
    if let Err(err) = graph.quiesce_authoritative_writers_for_cutover().await {
        cutover_route
            .gate()
            .fail_hold(riffdb_errors::PublicError::storage_unavailable());
        return Err(DaemonError::GraphShutdown(err));
    }

    let v1_shared_ports = graph.shared_read_ports();
    let storage = maintenance.storage();
    let convergence_deadline =
        enforce_convergence_budget.then(|| hold_started + CUTOVER_CONVERGENCE_BUDGET);

    // 3. Replay final <= 32 delta commits and commit `ContractMigrationCutover` on stage
    // while v1 has zero active writers.
    let stage_outcome = match tokio::task::spawn_blocking(move || {
        finalize_online_stage_under_cutover_hold(
            &storage,
            &v1_shared_ports,
            prepared,
            commit_profile,
            convergence_deadline,
        )
    })
    .await
    {
        Ok(Ok(outcome)) => outcome,
        Ok(Err(())) | Err(_) => {
            cutover_route
                .gate()
                .fail_hold(riffdb_errors::PublicError::storage_unavailable());
            return Err(DaemonError::MaintenanceDriver);
        }
    };

    // 4. Finish closing v1 storage handle so redb file lock is released cleanly.
    if let Err(err) = graph.shutdown_for_maintenance(recovery).await {
        cutover_route
            .gate()
            .fail_hold(riffdb_errors::PublicError::storage_unavailable());
        return Err(DaemonError::GraphShutdown(err));
    }

    let admin_seq = match &stage_outcome {
        OnlineCutoverStageOutcome::StageFinalized {
            administration_sequence,
        } => Some(*administration_sequence),
        OnlineCutoverStageOutcome::DeferredBudgetExceededKeepV1
        | OnlineCutoverStageOutcome::PausedKeepV1
        | OnlineCutoverStageOutcome::FailedClosedKeepV1 => None,
    };

    // 5. Publish stage (when finalized) and open target generation (`v2` or preserved `v1`).
    let gen_inputs = match GenerationInputs::load(config) {
        Ok(inputs) => inputs,
        Err(err) => {
            cutover_route
                .gate()
                .fail_hold(riffdb_errors::PublicError::storage_unavailable());
            return Err(err);
        }
    };
    let db_config = config.databases()[0].clone();
    let storage_for_pub = maintenance.storage();
    let startup_inputs = gen_inputs.startup_inputs.clone();
    let db_ids = gen_inputs.identifiers.database_ids();
    let open_res = tokio::task::spawn_blocking(move || {
        if let Some(seq) = admin_seq {
            publish_and_complete_online_cutover(&storage_for_pub, operation_id, seq)
                .map_err(|()| DaemonError::MaintenanceDriver)?;
        }
        let startup = open_redb_startup_with_extent_profile(
            db_config.database_path(),
            startup_inputs,
            &db_ids,
            commit_profile,
            db_config.limits().extent_profile(),
        )
        .map_err(DaemonError::Startup)?;
        startup
            .wait_for_locator_ready()
            .map_err(DaemonError::Startup)?;
        Ok(startup)
    })
    .await
    .map_err(|_| {
        cutover_route
            .gate()
            .fail_hold(riffdb_errors::PublicError::storage_unavailable());
        DaemonError::MaintenanceDriver
    })?;

    let startup = match open_res {
        Ok(startup) => startup,
        Err(err) => {
            cutover_route
                .gate()
                .fail_hold(riffdb_errors::PublicError::storage_unavailable());
            return Err(err);
        }
    };

    let build = match build_info(&startup) {
        Ok(b) => b,
        Err(err) => {
            cutover_route
                .gate()
                .fail_hold(riffdb_errors::PublicError::storage_unavailable());
            return Err(err);
        }
    };
    let (initializing, activator, issuer) = RiffDbService::begin_initialization();
    let next_routing = RuntimeRoutingState::new();
    let next_lifecycle = Arc::new(ProductionLifecycleRoute::new_with_maintenance(
        initializing,
        issuer,
        next_routing.clone(),
        Arc::clone(maintenance_lifecycle),
    ));
    let next_graph = match ProductionGraphBuilder::new(
        startup,
        activator,
        gen_inputs.digest_keys,
        config,
        &config.databases()[0],
        started_at,
        build,
        gen_inputs.identifiers,
        gen_inputs.clocks,
        next_lifecycle,
        maintenance.clone(),
    )
    .with_demotion(demotion)
    .build()
    {
        Ok(g) => g,
        Err(err) => {
            cutover_route
                .gate()
                .fail_hold(riffdb_errors::PublicError::storage_unavailable());
            return Err(DaemonError::GraphBuild(err));
        }
    };

    match stage_outcome {
        OnlineCutoverStageOutcome::StageFinalized { .. }
        | OnlineCutoverStageOutcome::FailedClosedKeepV1 => {
            let _ = maintenance.finish_migration(operation_id);
        }
        OnlineCutoverStageOutcome::PausedKeepV1
        | OnlineCutoverStageOutcome::DeferredBudgetExceededKeepV1 => {}
    }

    // 6. Install routes (`v2` on StageFinalized, or preserved `v1` on KeepV1) and unpark FIFO waiters!
    cutover_route.install_and_release(next_graph.active_generation_routes());

    if matches!(
        stage_outcome,
        OnlineCutoverStageOutcome::DeferredBudgetExceededKeepV1
    ) {
        #[cfg(feature = "test-fixtures")]
        crate::online_cutover_probe::observe(
            crate::online_cutover_probe::OnlineCutoverTestPoint::DeferredBackToCatchingUp,
            Some(cutover_route.gate()),
        );
        let worker = spawn_online_migration_with_attempts(
            config,
            &next_graph,
            maintenance,
            operation_id,
            deferred_attempts.saturating_add(1),
        )?;
        return Ok((next_graph, next_routing, Some(worker)));
    }

    Ok((next_graph, next_routing, None))
}

/// Spawns a non-blocking background online migration worker for one database in
/// multi-DB mode and forwards `ReadyForCutover` to `event_sender` (`ADR-0352`).
pub(crate) fn spawn_multi_db_online_migration(
    config: &ServerConfig,
    database_index: usize,
    generation: &mut MultiDatabaseGraph,
    event_sender: tokio::sync::mpsc::Sender<MultiDatabaseEvent>,
    operation_id: riffdb_types::ContractMigrationOperationId,
) -> Result<tokio::task::JoinHandle<()>, DaemonError> {
    spawn_multi_db_online_migration_with_attempts(
        config,
        database_index,
        generation,
        event_sender,
        operation_id,
        0,
    )
}

pub(crate) fn spawn_multi_db_online_migration_with_attempts(
    config: &ServerConfig,
    database_index: usize,
    generation: &mut MultiDatabaseGraph,
    event_sender: tokio::sync::mpsc::Sender<MultiDatabaseEvent>,
    operation_id: riffdb_types::ContractMigrationOperationId,
    deferred_attempts: u8,
) -> Result<tokio::task::JoinHandle<()>, DaemonError> {
    let maintenance = generation
        .maintenance
        .as_ref()
        .ok_or(DaemonError::MaintenanceDriver)?
        .clone();
    let v1_graph = generation
        .graph
        .as_ref()
        .ok_or(DaemonError::MaintenanceDriver)?;
    let worker = spawn_online_migration_with_attempts(
        config,
        v1_graph,
        &maintenance,
        operation_id,
        deferred_attempts,
    )?;
    let expected_generation = generation.generation;
    Ok(tokio::spawn(async move {
        match worker.join.await {
            Ok(Ok(OnlineMigrationBackgroundOutcome::Paused)) => {}
            Ok(Ok(OnlineMigrationBackgroundOutcome::TerminalWithoutCutover { operation_id })) => {
                let _ = maintenance.finish_migration(operation_id);
            }
            Ok(Ok(OnlineMigrationBackgroundOutcome::ReadyForCutover(prepared))) => {
                let _ = event_sender
                    .send(MultiDatabaseEvent::OnlineMigrationCutover {
                        database_index,
                        generation: expected_generation,
                        prepared,
                    })
                    .await;
            }
            Ok(Err(())) | Err(_) => {
                let _ = maintenance.finish_migration(operation_id);
            }
        }
    }))
}

/// Executes `<500ms` online cutover on one database in multi-DB mode behind its
/// persistent `CutoverHoldRoute` while all sibling databases continue serving
/// uninterrupted (`ADR-0352`).
#[expect(
    clippy::too_many_arguments,
    reason = "multi-database online cutover coordinates alias routes, MCP/HTTP slots, and generation state"
)]
pub(crate) async fn execute_multi_db_online_cutover(
    config: &ServerConfig,
    database: &DatabaseConfig,
    started_at: riffdb_types::Timestamp,
    generation: &mut MultiDatabaseGraph,
    routes: &GrpcDatabaseRoutes,
    hosted_mcp: &Option<HostedMcp>,
    hosted_http: &Option<HostedHttp>,
    recovery: &MaintenanceRecoveryController,
    prepared: PreparedOnlineMigrationCutover,
) -> Result<Option<(riffdb_types::ContractMigrationOperationId, u8)>, DaemonError> {
    let operation_id = prepared.operation_id;
    let deferred_attempts = prepared.deferred_attempts;
    let enforce_convergence_budget = deferred_attempts < MAX_DEFERRED_CUTOVER_ATTEMPTS;
    let drain_budget = if enforce_convergence_budget {
        CUTOVER_CONVERGENCE_BUDGET
    } else {
        std::time::Duration::from_millis(riffdb_storage_api::CUTOVER_HOLD_MAX_DURATION_MS)
    };
    let maintenance = generation
        .maintenance
        .as_ref()
        .ok_or(DaemonError::MaintenanceDriver)?
        .clone();

    let persistent_cutover = generation.cutover_route.clone();
    let cutover_route = match persistent_cutover.clone() {
        Some(existing) => existing,
        None => {
            let active_routes = generation
                .graph
                .as_ref()
                .ok_or(DaemonError::MaintenanceDriver)?
                .active_generation_routes();
            let transient = CutoverHoldRoute::new(active_routes);
            let dyn_route: Arc<dyn GrpcLifecycleRoute> = transient.clone();
            routes
                .replace(&generation.alias, dyn_route)
                .map_err(|_| DaemonError::GrpcConfiguration)?;
            if let Some(mcp) = hosted_mcp.as_ref() {
                let deps = generation
                    .graph
                    .as_ref()
                    .and_then(RunningProductionGraph::hosted_mcp_dependencies)
                    .ok_or(DaemonError::McpDependencies)?;
                mcp.replace(
                    &generation.alias,
                    transient.wrap_hosted_mcp_dependencies(deps),
                )
                .map_err(DaemonError::McpStart)?;
            }
            if let Some(http) = hosted_http.as_ref() {
                let deps = generation
                    .graph
                    .as_ref()
                    .ok_or(DaemonError::MaintenanceDriver)?
                    .hosted_http_dependencies();
                http.replace(
                    &generation.alias,
                    transient.wrap_hosted_http_dependencies(deps),
                )
                .map_err(DaemonError::HttpStart)?;
            }
            transient
        }
    };

    #[cfg(feature = "test-fixtures")]
    crate::online_cutover_probe::observe(
        crate::online_cutover_probe::OnlineCutoverTestPoint::BeforeHoldBegin,
        Some(cutover_route.gate()),
    );
    cutover_route.gate().begin_hold();
    if let Some(active_graph) = generation.graph.as_ref() {
        let _ = active_graph.begin_cutover_idle_drain();
    }
    let hold_started = std::time::Instant::now();
    #[cfg(feature = "test-fixtures")]
    crate::online_cutover_probe::observe(
        crate::online_cutover_probe::OnlineCutoverTestPoint::HoldBegunBeforeDrain,
        Some(cutover_route.gate()),
    );
    if tokio::time::timeout(
        drain_budget,
        cutover_route.gate().wait_for_in_flight_drain(),
    )
    .await
    .is_err()
    {
        if let Some(active_graph) = generation.graph.as_ref() {
            let _ = active_graph.end_cutover_idle_drain();
        }
        cutover_route.gate().release_hold();
        if persistent_cutover.is_none() {
            restore_multi_db_routes(generation, routes, hosted_mcp, hosted_http)?;
        }
        #[cfg(feature = "test-fixtures")]
        crate::online_cutover_probe::observe(
            crate::online_cutover_probe::OnlineCutoverTestPoint::DeferredBackToCatchingUp,
            Some(cutover_route.gate()),
        );
        return Ok(Some((operation_id, deferred_attempts.saturating_add(1))));
    }

    crate::hibernation::prepare_for_offline_or_shutdown(generation);
    generation.generation = generation.generation.checked_add(1).ok_or_else(|| {
        cutover_route
            .gate()
            .fail_hold(riffdb_errors::PublicError::storage_unavailable());
        DaemonError::MaintenanceDriver
    })?;
    let _ = cutover_route.clear_active_for_swap();
    generation.lifecycle.stop();
    let (initializing, activator, issuer) = RiffDbService::begin_initialization();
    let next_routing = RuntimeRoutingState::new();
    let next_lifecycle = Arc::new(ProductionLifecycleRoute::new_with_maintenance(
        initializing,
        issuer,
        next_routing.clone(),
        Arc::clone(&generation.maintenance_lifecycle),
    ));
    // Drop `generation.lifecycle` before shutting down `old_graph` and building `next_graph`
    // so the predecessor generation's `ReplicationService` releases `inventory.lock`.
    generation.lifecycle = Arc::clone(&next_lifecycle);
    generation.routing = next_routing;
    let mut old_graph = generation.graph.take().ok_or_else(|| {
        cutover_route
            .gate()
            .fail_hold(riffdb_errors::PublicError::storage_unavailable());
        DaemonError::MaintenanceDriver
    })?;
    let _ = old_graph.begin_transport_shutdown();
    if let Err(err) = old_graph.quiesce_authoritative_writers_for_cutover().await {
        cutover_route
            .gate()
            .fail_hold(riffdb_errors::PublicError::storage_unavailable());
        return Err(DaemonError::GraphShutdown(err));
    }

    let v1_shared_ports = old_graph.shared_read_ports();
    let storage = maintenance.storage();
    let commit_profile = config.redb_commit_profile();
    let convergence_deadline =
        enforce_convergence_budget.then(|| hold_started + CUTOVER_CONVERGENCE_BUDGET);
    let stage_outcome = match tokio::task::spawn_blocking(move || {
        finalize_online_stage_under_cutover_hold(
            &storage,
            &v1_shared_ports,
            prepared,
            commit_profile,
            convergence_deadline,
        )
    })
    .await
    {
        Ok(Ok(outcome)) => outcome,
        Ok(Err(())) | Err(_) => {
            cutover_route
                .gate()
                .fail_hold(riffdb_errors::PublicError::storage_unavailable());
            return Err(DaemonError::MaintenanceDriver);
        }
    };

    if let Err(err) = old_graph.shutdown_for_maintenance(recovery).await {
        cutover_route
            .gate()
            .fail_hold(riffdb_errors::PublicError::storage_unavailable());
        return Err(DaemonError::GraphShutdown(err));
    }

    let admin_seq = match &stage_outcome {
        OnlineCutoverStageOutcome::StageFinalized {
            administration_sequence,
        } => Some(*administration_sequence),
        OnlineCutoverStageOutcome::DeferredBudgetExceededKeepV1
        | OnlineCutoverStageOutcome::PausedKeepV1
        | OnlineCutoverStageOutcome::FailedClosedKeepV1 => None,
    };

    let gen_inputs = match GenerationInputs::load(config) {
        Ok(inputs) => inputs,
        Err(err) => {
            cutover_route
                .gate()
                .fail_hold(riffdb_errors::PublicError::storage_unavailable());
            return Err(err);
        }
    };
    let db_config = database.clone();
    let storage_for_pub = maintenance.storage();
    let startup_inputs = gen_inputs.startup_inputs.clone();
    let db_ids = gen_inputs.identifiers.database_ids();
    let open_res = tokio::task::spawn_blocking(move || {
        if let Some(seq) = admin_seq {
            publish_and_complete_online_cutover(&storage_for_pub, operation_id, seq)
                .map_err(|()| DaemonError::MaintenanceDriver)?;
        }
        let startup = open_redb_startup_with_extent_profile(
            db_config.database_path(),
            startup_inputs,
            &db_ids,
            commit_profile,
            db_config.limits().extent_profile(),
        )
        .map_err(DaemonError::Startup)?;
        startup
            .wait_for_locator_ready()
            .map_err(DaemonError::Startup)?;
        Ok(startup)
    })
    .await
    .map_err(|_| {
        cutover_route
            .gate()
            .fail_hold(riffdb_errors::PublicError::storage_unavailable());
        DaemonError::MaintenanceDriver
    })?;
    let startup = match open_res {
        Ok(startup) => startup,
        Err(err) => {
            cutover_route
                .gate()
                .fail_hold(riffdb_errors::PublicError::storage_unavailable());
            return Err(err);
        }
    };

    let build = match build_info(&startup) {
        Ok(build) => build,
        Err(err) => {
            cutover_route
                .gate()
                .fail_hold(riffdb_errors::PublicError::storage_unavailable());
            return Err(err);
        }
    };
    let next_graph = match ProductionGraphBuilder::new(
        startup,
        activator,
        gen_inputs.digest_keys,
        config,
        database,
        started_at,
        build,
        gen_inputs.identifiers,
        gen_inputs.clocks,
        next_lifecycle,
        maintenance.clone(),
    )
    .with_demotion(generation._demotion.clone())
    .build()
    {
        Ok(graph) => graph,
        Err(err) => {
            cutover_route
                .gate()
                .fail_hold(riffdb_errors::PublicError::storage_unavailable());
            return Err(DaemonError::GraphBuild(err));
        }
    };

    let next_active = next_graph.active_generation_routes();
    if let Some(hibernatable) = generation.hibernatable.as_ref() {
        hibernatable.install_active(next_active.clone());
    }
    match stage_outcome {
        OnlineCutoverStageOutcome::StageFinalized { .. }
        | OnlineCutoverStageOutcome::FailedClosedKeepV1 => {
            let _ = maintenance.finish_migration(operation_id);
        }
        OnlineCutoverStageOutcome::PausedKeepV1
        | OnlineCutoverStageOutcome::DeferredBudgetExceededKeepV1 => {}
    }
    cutover_route.install_and_release(next_active);

    generation.graph = Some(next_graph);
    if persistent_cutover.is_none() {
        restore_multi_db_routes(generation, routes, hosted_mcp, hosted_http)?;
    }

    if matches!(
        stage_outcome,
        OnlineCutoverStageOutcome::DeferredBudgetExceededKeepV1
    ) {
        #[cfg(feature = "test-fixtures")]
        crate::online_cutover_probe::observe(
            crate::online_cutover_probe::OnlineCutoverTestPoint::DeferredBackToCatchingUp,
            Some(cutover_route.gate()),
        );
        return Ok(Some((operation_id, deferred_attempts.saturating_add(1))));
    }

    Ok(None)
}

fn restore_multi_db_routes(
    generation: &MultiDatabaseGraph,
    routes: &GrpcDatabaseRoutes,
    hosted_mcp: &Option<HostedMcp>,
    hosted_http: &Option<HostedHttp>,
) -> Result<(), DaemonError> {
    if generation.graph.is_none() {
        return Ok(());
    }
    if let Some(hosted_mcp) = hosted_mcp.as_ref() {
        let dependencies = generation
            .hosted_mcp_dependencies()
            .ok_or(DaemonError::McpDependencies)?;
        hosted_mcp
            .replace(&generation.alias, dependencies)
            .map_err(DaemonError::McpStart)?;
    }
    if let Some(hosted_http) = hosted_http.as_ref() {
        let dependencies = generation
            .hosted_http_dependencies()
            .ok_or(DaemonError::MaintenanceDriver)?;
        hosted_http
            .replace(&generation.alias, dependencies)
            .map_err(DaemonError::HttpStart)?;
    }
    routes
        .replace(&generation.alias, generation.grpc_route())
        .map_err(|_| DaemonError::GrpcConfiguration)
}
