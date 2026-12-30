//! Explicit live follower cutover under the daemon's exclusive maintenance owner.
use super::*;
use crate::promotion_admission::{AuditedPromotion, PromotionTrigger};
use futures_util::FutureExt;
use riffdb_policy::{
    AuthorizationClock, AuthorizedReplicationPromotionPreparation, CapabilityActivity,
    TransactionCurrentCapabilityFacts,
};
use riffdb_service::{FollowerPromotionPortError, PromoteFollowerResult};
use riffdb_storage_api::{
    CapabilityLifecycleV1, PrimaryFenceRequestV1, ReplicationPromotionFailureV1 as Failure,
    ReplicationPromotionPhaseV1 as Phase, ReplicationPromotionReceiptV1 as Receipt,
    ReplicationPromotionSelectionV1 as Selection, ReplicationPromotionStepV1 as Step,
};
use riffdb_types::ServiceIngressKindV1;

#[path = "daemon_promotion_designated.rs"]
pub(crate) mod designated;

/// True means a new source graph was installed. A pre-drain refusal leaves the
/// existing follower intact; a failure after drain requires quarantine.
#[allow(clippy::too_many_arguments)]
pub(super) async fn run(
    config: &ServerConfig,
    started_at: riffdb_types::Timestamp,
    database_index: usize,
    trigger: PromotionTrigger,
    routes: &GrpcDatabaseRoutes,
    hosted_mcp: &Option<HostedMcp>,
    hosted_http: &Option<HostedHttp>,
    graphs: &mut [MultiDatabaseGraph],
    recovery: &MaintenanceRecoveryController,
) -> Result<bool, DaemonError> {
    let alias = graphs[database_index].alias.clone();
    crate::seam_node_state::scope_database(
        alias,
        run_scoped(
            config,
            started_at,
            database_index,
            trigger,
            routes,
            hosted_mcp,
            hosted_http,
            graphs,
            recovery,
        ),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_scoped(
    config: &ServerConfig,
    started_at: riffdb_types::Timestamp,
    database_index: usize,
    trigger: PromotionTrigger,
    routes: &GrpcDatabaseRoutes,
    hosted_mcp: &Option<HostedMcp>,
    hosted_http: &Option<HostedHttp>,
    graphs: &mut [MultiDatabaseGraph],
    recovery: &MaintenanceRecoveryController,
) -> Result<bool, DaemonError> {
    let trigger = match trigger {
        PromotionTrigger::Designated {
            designated,
            completion,
        } => {
            return designated::run(
                config,
                started_at,
                database_index,
                *designated,
                completion,
                routes,
                hosted_mcp,
                hosted_http,
                graphs,
                recovery,
            )
            .await;
        }
        PromotionTrigger::DrainPreparedCutover { completion } => {
            return designated::drain_prepared_cutover(
                config,
                database_index,
                completion,
                routes,
                hosted_mcp,
                hosted_http,
                graphs,
            )
            .await;
        }
        explicit => explicit,
    };
    let generation = graphs
        .get_mut(database_index)
        .ok_or(DaemonError::MaintenanceDriver)?;
    if generation.deprovisioned {
        return Ok(false);
    }
    let database = config
        .databases()
        .iter()
        .find(|db| db.alias() == &generation.alias)
        .ok_or(DaemonError::MaintenanceDriver)?;
    let source = database.follower().ok_or(DaemonError::MaintenanceDriver)?;
    let expected = riffdb_types::ReplicationFollowerAuditTargetV1::new(
        source.lineage.database_id(),
        source.lineage.history_incarnation(),
        source.lineage.leadership_epoch(),
        source.hold,
    )
    .ok_or(DaemonError::MaintenanceDriver)?;
    let storage = generation
        .maintenance
        .as_ref()
        .ok_or(DaemonError::MaintenanceDriver)?
        .storage();
    let operation_id = trigger
        .explicit_operation_id()
        .ok_or(DaemonError::MaintenanceDriver)?;
    let _custody = storage
        .acquire_custody_async(riffdb_service::MaintenanceBusyV1::promotion(operation_id))
        .await
        .map_err(|()| DaemonError::MaintenanceDriver)?;
    let (mut attempt, authorization, ingress, completion) = {
        let audited = trigger
            .audit(
                &mut storage
                    .write()
                    .map_err(|_| DaemonError::MaintenanceDriver)?
                    .ordinary_mut()
                    .map_err(|_| DaemonError::MaintenanceDriver)?,
                expected,
                database.environment(),
            )
            .map_err(DaemonError::MaintenanceStorage)?;
        let Some(AuditedPromotion {
            attempt,
            authorization,
            ingress,
            completion,
        }) = audited
        else {
            return Ok(false);
        };
        (attempt, *authorization, ingress, completion)
    };
    // A panic cannot escape the per-database supervisor or produce success.
    // The retained phase determines whether the failure is closed or uncertain.
    let outcome = std::panic::AssertUnwindSafe(execute(
        config,
        database,
        started_at,
        generation,
        routes,
        hosted_mcp,
        hosted_http,
        &mut attempt,
        authorization,
        ingress,
        recovery,
    ))
    .catch_unwind()
    .await
    .unwrap_or(Err(Failure::StorageUnavailable));
    match outcome {
        Ok(result) => {
            completion.complete(Ok(result));
            Ok(true)
        }
        Err(failure) => {
            let persisted = (|| {
                let mut owner_slot = storage
                    .write()
                    .map_err(|_| DaemonError::MaintenanceDriver)?;
                let mut owner = owner_slot
                    .ordinary_mut()
                    .map_err(|_| DaemonError::MaintenanceDriver)?;
                // Reconciliation may have advanced the durable row before a
                // later graph build failed. Never overwrite a later phase.
                let inventory = owner
                    .ordinary_ref()
                    .promotion_receipts()
                    .map_err(DaemonError::MaintenanceStorage)?;
                attempt = inventory
                    .receipts()
                    .iter()
                    .find(|r| r.request_id() == attempt.request_id())
                    .cloned()
                    .ok_or(DaemonError::MaintenanceDriver)?;
                let uncertain = matches!(
                    attempt.phase(),
                    Phase::CutoverPending
                        | Phase::CutoverCommitted
                        | Phase::Validated
                        | Phase::Succeeded
                );
                if !attempt.is_terminal() {
                    let step = if uncertain {
                        Step::Uncertain(if failure == Failure::ValidationFailed {
                            failure
                        } else {
                            Failure::StorageUnavailable
                        })
                    } else if failure == Failure::AuthorizationDenied {
                        Step::Denied(failure)
                    } else {
                        Step::FailedClosed(failure)
                    };
                    attempt
                        .advance(step)
                        .map_err(|_| DaemonError::MaintenanceDriver)?;
                    owner
                        .persist_promotion_receipt(&attempt)
                        .map_err(DaemonError::MaintenanceStorage)?;
                }
                Ok(uncertain)
            })();
            let reply = match &persisted {
                Ok(true) | Err(_) => FollowerPromotionPortError::OutcomeUnknown,
                // The control plane's refusal comes first in `execute`, so a
                // denial under a configured plane of a non-lossless request
                // is exactly that refusal (ADR-0405 decision 9).
                Ok(false)
                    if failure == Failure::AuthorizationDenied
                        && operator_promotion_admitted(
                            crate::control_plane_host::hosted(),
                            attempt.request().lossless_switchover(),
                        )
                        .is_err() =>
                {
                    FollowerPromotionPortError::ControlPlaneOwnsPromotion
                }
                Ok(false) if failure == Failure::AuthorizationDenied => {
                    FollowerPromotionPortError::AuthorizationDenied
                }
                Ok(false) if failure == Failure::HeldCutoverLossNotAccepted => {
                    FollowerPromotionPortError::HeldCutoverLossNotAccepted
                }
                Ok(false) => FollowerPromotionPortError::Unavailable,
            };
            completion.complete(Err(reply));
            persisted?;
            if generation.follower.is_some() {
                Ok(false)
            } else {
                Err(DaemonError::MaintenanceDriver)
            }
        }
    }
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
    authorization: AuthorizedReplicationPromotionPreparation,
    ingress: ServiceIngressKindV1,
    recovery: &MaintenanceRecoveryController,
) -> Result<PromoteFollowerResult, Failure> {
    let source = database.follower().ok_or(Failure::FenceInvalid)?;
    if generation.follower.is_none() {
        return Err(Failure::FenceInvalid);
    }
    let prepared = GenerationInputs::load(config).map_err(|_| Failure::StorageUnavailable)?;
    let before_history = generation
        .lifecycle
        .follower_history()
        .ok_or(Failure::DrainFailed)?;
    let mut before = before_history.tail();
    let request = attempt.request();
    operator_promotion_admitted(
        crate::control_plane_host::hosted(),
        request.lossless_switchover(),
    )?;
    let maintenance = generation
        .maintenance
        .as_ref()
        .ok_or(Failure::StorageUnavailable)?
        .clone();
    let owner = maintenance.storage();
    let frozen = owner
        .read()
        .map_err(|_| Failure::StorageUnavailable)?
        .ordinary_ref()
        .map_err(|_| Failure::StorageUnavailable)?
        .promotion_receipts()
        .map_err(|_| Failure::StorageUnavailable)?
        .selection_for(request.operation_id())
        .cloned();
    let proof_request = || {
        prepared
            .identifiers
            .request_ids()
            .next_request_id()
            .map(|id| {
                PrimaryFenceRequestV1::new(
                    id,
                    request.fence_operation_id(),
                    request.target(),
                    request.generation(),
                )
            })
            .map_err(|_| Failure::StorageUnavailable)
    };
    let (direct_peer, initial) = async {
        // A separate configured connection leaves the receiver's single active
        // stream untouched while first-time fence proof is obtained.
        let peer = riffdb_commit::seam_ports::timeout(
            Duration::from_secs(30),
            follower::connect(source.clone()),
        )
        .await
        .map_err(|_| Failure::FenceUnavailable)?
        .map_err(|_| Failure::FenceUnavailable)?;
        let mut initial = riffdb_commit::seam_ports::timeout(
            Duration::from_secs(30),
            peer.authenticated_primary_fence(proof_request()?, before),
        )
        .await
        .map_err(|_| Failure::FenceUnavailable)?
        .map_err(|error| match error {
            riffdb_service::ReplicationFailure::Unavailable => Failure::FenceUnavailable,
            _ => Failure::FenceInvalid,
        })?
        .into_evidence();
        if request.lossless_switchover() && !lossless_fence_applied(initial.evidence()) {
            let observed_seq = initial.evidence().fence().observed().sequence();
            let fence_admin_seq = initial.evidence().fence().administration_sequence();
            let catchup_deadline = riffdb_commit::seam_ports::now() + Duration::from_secs(10);
            while riffdb_commit::seam_ports::now() < catchup_deadline {
                riffdb_commit::seam_ports::sleep(Duration::from_millis(10)).await;
                let current_tail = generation
                    .lifecycle
                    .follower_history()
                    .ok_or(Failure::DrainFailed)?
                    .tail();
                before = current_tail;
                if current_tail.sequence() > observed_seq
                    && current_tail.frontier().administration() >= Some(fence_admin_seq)
                {
                    break;
                }
            }
            initial = riffdb_commit::seam_ports::timeout(
                Duration::from_secs(5),
                peer.authenticated_primary_fence(proof_request()?, before),
            )
            .await
            .map_err(|_| Failure::FenceUnavailable)?
            .map_err(|error| match error {
                riffdb_service::ReplicationFailure::Unavailable => Failure::FenceUnavailable,
                _ => Failure::FenceInvalid,
            })?
            .into_evidence();
        }
        Ok::<_, Failure>((peer, initial))
    }
    .await?;
    if frozen.as_ref().is_some_and(|s| {
        s.evidence().primary_fence().map(|f| f.fence()) != Some(initial.evidence().fence())
    }) {
        return Err(Failure::FenceInvalid);
    }
    if request.lossless_switchover() && !lossless_fence_applied(initial.evidence()) {
        return Err(Failure::FenceUnavailable);
    }
    // ADR-0380 decisions 14 and 15 (without a control plane): if the fenced
    // primary reports a latest held cutover that this follower has neither
    // applied nor prepared at `before`, refuse with
    // `HELD_CUTOVER_LOSS_NOT_ACCEPTED` unless `accept_cutover_loss_operation_id`
    // explicitly names that operation.
    let db_path = database.database_path().to_path_buf();
    let prepared_marker = riffdb_storage_redb::read_active_follower_prepared_marker(&db_path)
        .map_err(|_| Failure::StorageUnavailable)?;
    let matching_prepared_marker = prepared_marker.filter(|marker| {
        marker.lineage() == before_history.lineage()
            && marker.cutover().predecessor() == before
            && marker.cutover().position().sequence()
                <= initial.evidence().source_history().tail().sequence()
    });
    let dropped_cutover_op = if let Some(held) = initial.latest_held_cutover() {
        let already_applied = before.sequence() >= held.cutover().sequence();
        let is_prepared = matching_prepared_marker.as_ref().is_some_and(|marker| {
            marker.operation_id() == held.operation_id()
                && marker.attempt() == held.attempt()
                && marker.cutover().position() == held.cutover()
        });
        if !already_applied && !is_prepared {
            if request.accept_cutover_loss_operation_id() != Some(held.operation_id()) {
                return Err(Failure::HeldCutoverLossNotAccepted);
            }
            Some(held.operation_id())
        } else {
            None
        }
    } else {
        None
    };

    // The designated epoch is checked before drain, so a node the
    // designation does not name is refused with its follower intact; the
    // selection checks it again against the final proof.
    if frozen.is_none() {
        designated_epoch(initial.evidence().fence().lineage().leadership_epoch())?;
    }
    let total_started = riffdb_commit::seam_ports::now();
    take_offline(generation, routes, hosted_mcp, hosted_http, &owner, attempt).await?;
    let drain_ms = u64::try_from(total_started.elapsed().as_millis()).unwrap_or(u64::MAX);
    let read_started = riffdb_commit::seam_ports::now();
    let path = database.database_path().to_path_buf();
    let commit_profile = config.redb_commit_profile();
    let extent_profile = database.limits().extent_profile();
    let inputs = prepared.startup_inputs.clone();
    let capability = authorization.principal().capability_id();
    let (state, current, dropped_cutover) = riffdb_commit::seam_ports::spawn_blocking(move || {
        // ADR-0380 decision 14: without a control plane, a prepared
        // direct-fence promotion target commits `C` from its durable marker
        // before promoting (retaining the marker so the promoted primary arms
        // its new-epoch activation hold until `min(K, |S|)` hold `C`).
        if let Some(marker) = matching_prepared_marker {
            designated::commit_follower_prepared_marker_closed(
                &path,
                inputs,
                commit_profile,
                extent_profile,
                &marker,
            )?;
        }
        let (_, state, current, candidate_hash) =
            riffdb_storage_redb::RedbFollowerStore::read_drained_promotion_state(
                &path,
                commit_profile,
                extent_profile,
                Some(capability),
                dropped_cutover_op,
            )
            .map_err(|_| Failure::ValidationFailed)?;
        let dropped_cutover = dropped_cutover_op.map(|op_id| (op_id, candidate_hash));
        Ok::<_, Failure>((state, current, dropped_cutover))
    })
    .await
    .map_err(|_| Failure::StorageUnavailable)??;
    let read_state_ms = u64::try_from(read_started.elapsed().as_millis()).unwrap_or(u64::MAX);
    let (_, applied, _) = state.attached_state().ok_or(Failure::FenceInvalid)?;
    let final_proof = riffdb_commit::seam_ports::timeout(
        Duration::from_secs(30),
        direct_peer.authenticated_primary_fence(proof_request()?, applied),
    )
    .await
    .map_err(|_| Failure::FenceUnavailable)?
    .map_err(|_| Failure::FenceInvalid)?
    .into_evidence();
    if final_proof.evidence().fence() != initial.evidence().fence() {
        return Err(Failure::FenceInvalid);
    }
    let selection = match frozen {
        Some(selected) => {
            if selected.applied() != applied
                || selected.evidence().primary_fence().map(|f| f.fence())
                    != Some(final_proof.evidence().fence())
            {
                return Err(Failure::FenceInvalid);
            }
            // Later administration (including stream audit) may advance the
            // source tail; the immutable original fence/selection stays exact.
            selected
        }
        None => {
            let epoch =
                designated_epoch(final_proof.evidence().fence().lineage().leadership_epoch())?;
            Selection::new(request, state, final_proof.evidence().clone(), epoch)
                .map_err(|_| Failure::CounterExhausted)?
        }
    };
    let now = prepared
        .clocks
        .authorization()
        .now()
        .map_err(|_| Failure::StorageUnavailable)?;
    let timestamp = {
        let current = current.ok_or(Failure::AuthorizationDenied)?;
        let facts = TransactionCurrentCapabilityFacts::new(
            current.capability_id(),
            current.revision(),
            match current.lifecycle() {
                CapabilityLifecycleV1::Active => CapabilityActivity::Active,
                CapabilityLifecycleV1::Revoked { .. } => CapabilityActivity::Revoked,
            },
            current.database_id(),
            current.environment().clone(),
            current.principal_id().clone(),
            current.actor_kind(),
            current.audiences().to_vec(),
            current.issued_at(),
            current.expires_at(),
            current.grant().clone(),
        )
        .map_err(|_| Failure::AuthorizationDenied)?;
        let (_, timestamp) = authorization
            .reauthorize(&facts, now)
            .map_err(|_| Failure::AuthorizationDenied)?
            .into_parts();
        timestamp
    };
    let record = cut_over(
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
        dropped_cutover,
        (drain_ms, read_state_ms, total_started),
    )
    .await?;
    let mut result = PromoteFollowerResult::from_committed_record(&record, false)
        .ok_or(Failure::FenceInvalid)?;
    if record.attempt().request().lossless_switchover() {
        let (_, receipt_bytes) =
            riffdb_storage_redb::encode_committed_promotion_anchor_receipt(&record)
                .map_err(|_| Failure::FenceInvalid)?;
        result = result.with_handoff_promotion_receipt(receipt_bytes);
    }
    Ok(result)
}

/// Drains the follower: `Draining`, the offline route, the receiver
/// stopped, `Offline`. A failure from here leaves the follower offline.
async fn take_offline(
    generation: &mut MultiDatabaseGraph,
    routes: &GrpcDatabaseRoutes,
    hosted_mcp: &Option<HostedMcp>,
    hosted_http: &Option<HostedHttp>,
    owner: &crate::maintenance_adapter::SharedMaintenanceStorage,
    attempt: &mut Receipt,
) -> Result<(), Failure> {
    phase(owner, attempt, Phase::Draining)?;
    generation.generation = generation
        .generation
        .checked_add(1)
        .ok_or(Failure::CounterExhausted)?;
    generation.lifecycle.stop();
    let (initializing, _activator, issuer) = RiffDbService::begin_initialization();
    let offline = Arc::new(ProductionLifecycleRoute::new_with_maintenance(
        initializing,
        issuer,
        RuntimeRoutingState::new(),
        generation.maintenance_lifecycle.clone(),
    ));
    routes
        .replace(&generation.alias, offline.clone())
        .map_err(|_| Failure::DrainFailed)?;
    generation.lifecycle = offline;
    if let Some(hosted) = hosted_mcp {
        hosted
            .suspend(&generation.alias)
            .map_err(|_| Failure::DrainFailed)?;
    }
    if let Some(hosted) = hosted_http {
        hosted
            .suspend(&generation.alias)
            .map_err(|_| Failure::DrainFailed)?;
    }
    generation
        .follower
        .take()
        .ok_or(Failure::DrainFailed)?
        .shutdown()
        .await
        .map_err(|_| Failure::DrainFailed)?;
    phase(owner, attempt, Phase::Offline)?;
    Ok(())
}

/// Freezes `selection`, then `CutoverPending`, the cutover, primary
/// startup and the primary graph; returns the committed record.
#[allow(clippy::too_many_arguments)]
async fn cut_over(
    config: &ServerConfig,
    database: &DatabaseConfig,
    started_at: riffdb_types::Timestamp,
    generation: &mut MultiDatabaseGraph,
    routes: &GrpcDatabaseRoutes,
    hosted_mcp: &Option<HostedMcp>,
    hosted_http: &Option<HostedHttp>,
    attempt: &mut Receipt,
    selection: Selection,
    timestamp: riffdb_types::Timestamp,
    ingress: ServiceIngressKindV1,
    recovery: &MaintenanceRecoveryController,
    prepared: GenerationInputs,
    maintenance: MaintenanceController,
    dropped_cutover: Option<(
        riffdb_types::ContractMigrationOperationId,
        Option<riffdb_types::ContractBundleHash>,
    )>,
    (drain_ms, read_state_ms, total_started): (u64, u64, riffdb_commit::seam_ports::SeamInstant),
) -> Result<riffdb_storage_api::StoredPromotionAdministrationV1, Failure> {
    let owner = maintenance.storage();
    let designated = selection.is_designated();
    attempt
        .record_selection(selection)
        .map_err(|_| Failure::FenceInvalid)?;
    if designated {
        // ADR-0405 decision 6: a designation's selection and `CutoverPending`
        // become durable together, so a restart either closes an attempt
        // with no selection or completes one at `CutoverPending`.
        attempt
            .advance(Step::Phase(Phase::CutoverPending))
            .map_err(|_| Failure::FenceInvalid)?;
    }
    owner
        .write()
        .map_err(|_| Failure::StorageUnavailable)?
        .ordinary_mut()
        .map_err(|_| Failure::StorageUnavailable)?
        .persist_promotion_receipt(attempt)
        .map_err(|_| Failure::StorageUnavailable)?;
    phase(&owner, attempt, Phase::CutoverPending)?;
    // The native owner derives the exact control record, including a catalog
    // V3 switchover's reference to its incarnation's minting fact.
    let mut record = owner
        .write()
        .map_err(|_| Failure::StorageUnavailable)?
        .ordinary_mut()
        .map_err(|_| Failure::StorageUnavailable)?
        .ordinary_ref()
        .promotion_record(attempt.clone(), timestamp, ingress)
        .map_err(|error| promotion_record_failure(&error))?;
    if let Some((op_id, candidate_hash)) = dropped_cutover {
        record = record.with_dropped_cutover(op_id, candidate_hash);
    }
    let published_lineage = record
        .attempt()
        .selection()
        .ok_or(Failure::FenceInvalid)?
        .published_lineage();
    let committed = record.clone();
    let owner = maintenance.storage();
    let inputs = prepared.startup_inputs.clone();
    let profile = config.redb_commit_profile();
    let (startup, store_instance, cutover_ms, reconcile_ms) =
        riffdb_commit::seam_ports::spawn_blocking(move || {
            let mut owner_slot = owner.write().map_err(|_| Failure::StorageUnavailable)?;
            let mut owner = owner_slot
                .ordinary_mut()
                .map_err(|_| Failure::StorageUnavailable)?;
            let cutover_started = riffdb_commit::seam_ports::now();
            owner.apply_promotion_cutover(&record).map_err(|error| {
                emit_promotion_failed(
                    designated,
                    "cutover",
                    storage_error_kind_label(error.kind()),
                );
                Failure::StorageUnavailable
            })?;
            let cutover_ms =
                u64::try_from(cutover_started.elapsed().as_millis()).unwrap_or(u64::MAX);
            #[cfg(feature = "test-fixtures")]
            crate::maintenance_status_probe::observe(
                crate::maintenance_status_probe::MaintenanceStatusTestPoint::PromotionCutover,
            );
            super::promotion_retry::edge("live-cutover-committed");
            let store_instance = owner.read_store_instance_id().map_err(|error| {
                emit_promotion_failed(
                    designated,
                    "read_store_instance",
                    storage_error_kind_label(error.kind()),
                );
                Failure::StorageUnavailable
            })?;
            let reconcile_started = riffdb_commit::seam_ports::now();
            let startup = crate::startup::promotion::reconcile_promoted_redb_startup(
                &mut owner,
                &record,
                inputs,
                Arc::new(std::sync::atomic::AtomicBool::new(false)),
                profile,
            )
            .map_err(|error| {
                emit_promotion_failed(designated, "reconcile", redb_startup_error_label(&error));
                Failure::ValidationFailed
            })?;
            let reconcile_ms =
                u64::try_from(reconcile_started.elapsed().as_millis()).unwrap_or(u64::MAX);
            // The receiver is drained and the cutover is committed: whatever
            // migration this follower was still staging belongs to the lineage it
            // just left.
            crate::startup::promotion::discard_abandoned_follower_migration_stages_with_dropped(
                owner.ordinary_ref().configured_database_file(),
                dropped_cutover,
            );
            Ok((startup, store_instance, cutover_ms, reconcile_ms))
        })
        .await
        .map_err(|_| Failure::StorageUnavailable)??;
    crate::operational_logging::diagnostics::emit(
        crate::operational_logging::diagnostics::Diagnostic::PromotionStages {
            designated,
            drain_ms,
            read_state_ms,
            cutover_ms,
            reconcile_ms,
            total_ms: u64::try_from(total_started.elapsed().as_millis()).unwrap_or(u64::MAX),
        },
    );
    crate::replication_role_state::persist_role_state(
        database.database_path(),
        database.alias(),
        store_instance,
        &crate::replication_role_state::PersistedReplicationRoleV1::Primary {
            database_id: crate::replication_role_state::format_uuid_hyphenated(
                published_lineage.database_id().as_bytes(),
            ),
            history_incarnation: published_lineage.history_incarnation(),
            leadership_epoch: published_lineage.leadership_epoch().get(),
        },
    )
    .map_err(|_| Failure::StorageUnavailable)?;
    // A database that started as a follower never had online maintenance
    // enabled. As a primary it gets what primary startup grants, and before
    // any route of the new graph is installed: a migration applied through
    // those routes must never be admitted as online-capable or not by timing.
    // The storage owner is read under its lock, never skipped.
    let online_maintenance = !recovery.is_armed()
        && !maintenance
            .storage()
            .read()
            .map_err(|_| Failure::StorageUnavailable)?
            .ordinary_ref()
            .map_err(|_| Failure::StorageUnavailable)?
            .has_test_controller();
    generation
        .maintenance_lifecycle
        .set_online_execution_enabled(online_maintenance);
    let (demotion, demotion_receiver) = crate::demotion_admission::DemotionController::channel();
    let (initializing, activator, issuer) = RiffDbService::begin_initialization();
    let routing = RuntimeRoutingState::new();
    let lifecycle = Arc::new(ProductionLifecycleRoute::new_with_maintenance(
        initializing,
        issuer,
        routing.clone(),
        generation.maintenance_lifecycle.clone(),
    ));
    let build = build_info(&startup).map_err(|_| Failure::ValidationFailed)?;
    let graph = ProductionGraphBuilder::new(
        startup,
        activator,
        prepared.digest_keys,
        config,
        database,
        started_at,
        build,
        prepared.identifiers,
        prepared.clocks,
        lifecycle.clone(),
        maintenance.clone(),
    )
    .with_demotion(Some(demotion.clone()))
    .build()
    .map_err(|_| Failure::ValidationFailed)?;
    let idle_hibernate = database.limits().idle_hibernate();
    generation.idle_hibernate = idle_hibernate;
    generation.hibernatable = idle_hibernate.map(|_| {
        crate::hibernation::make_production_hibernatable_route(
            graph.active_generation_routes(),
            config.clone(),
            database.clone(),
            started_at,
            generation.maintenance_lifecycle.clone(),
            maintenance,
            Some(demotion.clone()),
        )
    });
    // Retain the graph before fallible public installation, so the caller's
    // quarantine path can drain it on every error.
    generation.cutover_route = generation.hibernatable.is_none().then(|| {
        let route =
            crate::cutover_hold_gate::CutoverHoldRoute::new(graph.active_generation_routes());
        crate::control_plane_host::hold_cutover_route(&route);
        route
    });
    generation.graph = Some(graph);
    generation._demotion = Some(demotion);
    generation.demotion_receiver = Some(demotion_receiver);
    generation.lifecycle = lifecycle;
    generation.routing = routing;
    if let Some(hosted) = hosted_mcp {
        let dependencies = generation
            .hosted_mcp_dependencies()
            .ok_or(Failure::ValidationFailed)?;
        hosted
            .replace(&generation.alias, dependencies)
            .map_err(|_| Failure::ValidationFailed)?;
    }
    if let Some(hosted) = hosted_http {
        let dependencies = generation
            .hosted_http_dependencies()
            .ok_or(Failure::ValidationFailed)?;
        hosted
            .replace(&generation.alias, dependencies)
            .map_err(|_| Failure::ValidationFailed)?;
    }
    routes
        .replace(&generation.alias, generation.grpc_route())
        .map_err(|_| Failure::ValidationFailed)?;
    Ok(committed)
}

fn lossless_fence_applied(evidence: &riffdb_storage_api::PrimaryFenceSourceEvidenceV1) -> bool {
    let fence = evidence.fence();
    let applied = evidence.applied();
    evidence.application_rpo() == 0
        && applied.sequence() > fence.observed().sequence()
        && applied.frontier().administration() >= Some(fence.administration_sequence())
}

fn emit_promotion_failed(designated: bool, stage: &'static str, reason: &'static str) {
    crate::operational_logging::diagnostics::emit(
        crate::operational_logging::diagnostics::Diagnostic::PromotionFailed {
            designated,
            stage,
            reason,
        },
    );
}

fn storage_error_kind_label(kind: riffdb_storage_api::StorageErrorKind) -> &'static str {
    use riffdb_storage_api::StorageErrorKind as K;
    match kind {
        K::Unavailable => "storage_unavailable",
        K::CommitStatusUnknown => "storage_commit_status_unknown",
        K::CorruptData => "storage_corrupt_data",
        K::IncompatibleFormat => "storage_incompatible_format",
        K::LimitExceeded => "storage_limit_exceeded",
        K::InvariantViolation => "storage_invariant_violation",
        K::SequenceExhausted => "storage_sequence_exhausted",
        K::HistoryPruned => "storage_history_pruned",
        K::RequestConflict => "storage_request_conflict",
        K::SourceUnavailable => "storage_source_unavailable",
    }
}

fn redb_startup_error_label(error: &crate::startup::RedbStartupError) -> &'static str {
    match error {
        crate::startup::RedbStartupError::Format(_) => "format",
        crate::startup::RedbStartupError::Storage(storage) => {
            storage_error_kind_label(storage.kind())
        }
        crate::startup::RedbStartupError::Catalog(_) => "catalog",
        crate::startup::RedbStartupError::Identifier(_) => "identifier",
        crate::startup::RedbStartupError::Integrity(_) => "integrity",
    }
}

/// An attempt whose record the allocator cannot assign is exhausted, as
/// before; any other failure to derive the record leaves the store unchanged.
pub(crate) fn promotion_record_failure(error: &StorageError) -> Failure {
    if error.kind() == riffdb_storage_api::StorageErrorKind::SequenceExhausted {
        Failure::CounterExhausted
    } else {
        Failure::StorageUnavailable
    }
}

fn phase(
    owner: &crate::maintenance_adapter::SharedMaintenanceStorage,
    attempt: &mut Receipt,
    next: Phase,
) -> Result<(), Failure> {
    attempt
        .advance(Step::Phase(next))
        .map_err(|_| Failure::StorageUnavailable)?;
    owner
        .write()
        .map_err(|_| Failure::StorageUnavailable)?
        .ordinary_mut()
        .map_err(|_| Failure::StorageUnavailable)?
        .persist_promotion_receipt(attempt)
        .map_err(|_| Failure::StorageUnavailable)?;
    match next {
        Phase::Draining => super::promotion_retry::edge("live-draining"),
        Phase::Offline => super::promotion_retry::edge("live-offline"),
        Phase::CutoverPending => super::promotion_retry::edge("live-cutover-pending"),
        _ => {}
    }
    Ok(())
}

pub(crate) fn parse_voter_entry(
    entry: &str,
) -> Option<(
    riffdb_storage_api::ReplicationSourceHoldIdV1,
    Option<riffdb_config::CanonicalHttpsEndpoint>,
    Option<riffdb_config::TlsServerIdentity>,
)> {
    let (hold_hex, rest) = match entry.split_once('@') {
        Some((h, r)) => (h, Some(r)),
        None => (entry, None),
    };
    let hold_bytes = riffdb_types::parse_hex16(hold_hex).ok()?;
    let hold_id = riffdb_storage_api::ReplicationSourceHoldIdV1::new(hold_bytes)?;
    let Some(rest) = rest else {
        return Some((hold_id, None, None));
    };
    let (endpoint_str, server_name_str) = match rest.split_once('#') {
        Some((e, s)) => (e, Some(s)),
        None => (rest, None),
    };
    let endpoint = riffdb_config::CanonicalHttpsEndpoint::parse(endpoint_str).ok()?;
    let server_name = match server_name_str {
        Some(s) => Some(riffdb_config::TlsServerIdentity::parse(s).ok()?),
        None => None,
    };
    Some((hold_id, Some(endpoint), server_name))
}

/// ADR-0405 decision 9: while a control plane is configured, an operator
/// promotion other than a lossless switchover is refused before drain; the
/// control plane promotes a `Fork` designee itself. Without one nothing
/// changes.
pub(crate) fn operator_promotion_admitted(
    control_plane: bool,
    lossless_switchover: bool,
) -> Result<(), Failure> {
    if control_plane && !lossless_switchover {
        return Err(Failure::AuthorizationDenied);
    }
    Ok(())
}

/// The epoch this promotion publishes: the designated one under a control
/// plane, never a derived successor (ADR-0403 decision 8). A node the applied
/// designation does not name has no authority to choose one; a designation not
/// above the source's epoch is stale evidence.
pub(crate) fn designated_epoch(
    source: riffdb_types::LeadershipEpochV1,
) -> Result<riffdb_types::LeadershipEpochV1, Failure> {
    crate::control_plane_host::promotion_epoch(source).map_err(|refusal| match refusal {
        crate::control_plane_host::PromotionEpochRefusal::NotDesignated => {
            Failure::AuthorizationDenied
        }
        crate::control_plane_host::PromotionEpochRefusal::NotAbove => Failure::FenceInvalid,
    })
}

#[cfg(test)]
mod operator_promotion_tests {
    // req: CPC-028
    use super::*;

    /// Under a control plane only a lossless switchover is an operator
    /// promotion; the refusal comes before drain, so the follower stays
    /// intact. Without a control plane every promotion is admitted.
    #[test]
    fn a_control_plane_refuses_a_non_lossless_operator_promotion() {
        assert_eq!(
            operator_promotion_admitted(true, false),
            Err(Failure::AuthorizationDenied)
        );
        assert_eq!(operator_promotion_admitted(true, true), Ok(()));
        assert_eq!(operator_promotion_admitted(false, false), Ok(()));
        assert_eq!(operator_promotion_admitted(false, true), Ok(()));
    }
}
