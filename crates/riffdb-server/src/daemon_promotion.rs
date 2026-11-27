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
    CapabilityLifecycleV1, CapabilityReader, PrimaryFenceRequestV1,
    ReplicationPromotionFailureV1 as Failure, ReplicationPromotionPhaseV1 as Phase,
    ReplicationPromotionReceiptV1 as Receipt, ReplicationPromotionSelectionV1 as Selection,
    ReplicationPromotionStepV1 as Step,
};
use riffdb_types::ServiceIngressKindV1;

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
    let (mut attempt, authorization, ingress, completion) = match trigger {
        PromotionTrigger::Explicit { .. } => {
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
            (attempt, Some(*authorization), ingress, Some(completion))
        }
        PromotionTrigger::AutoFailover => {
            if !database.replication().auto_failover
                || database.replication().voters.is_empty()
                || generation.follower.is_none()
            {
                return Ok(false);
            }
            let prepared =
                GenerationInputs::load(config).map_err(|_| DaemonError::MaintenanceDriver)?;
            let Some(before_history) = generation.lifecycle.follower_history() else {
                return Ok(false);
            };
            let request_ids = prepared.identifiers.request_ids();
            let operation_id = request_ids
                .next_promotion_operation_id()
                .map_err(|_| DaemonError::MaintenanceDriver)?;
            let fence_operation_id = request_ids
                .next_fence_operation_id()
                .map_err(|_| DaemonError::MaintenanceDriver)?;
            let request_id = request_ids
                .next_request_id()
                .map_err(|_| DaemonError::MaintenanceDriver)?;
            let capability_id = request_ids
                .next_capability_id()
                .map_err(|_| DaemonError::MaintenanceDriver)?;
            let now = prepared
                .clocks
                .authorization()
                .now()
                .map_err(|_| DaemonError::MaintenanceDriver)?;
            let request = riffdb_service::PromoteFollowerRequest::new(
                operation_id,
                fence_operation_id,
                expected,
                before_history.tail().sequence(),
            );
            let principal = riffdb_storage_api::AuditPrincipalV1::new(
                riffdb_types::ActorId::new("riffdbd-auto-failover")
                    .map_err(|_| DaemonError::MaintenanceDriver)?,
                riffdb_types::ActorKind::Service,
                capability_id,
                std::num::NonZeroU64::MIN,
            );
            let attempt = Receipt::attempted(request, request_id, principal, None, now);
            storage
                .write()
                .map_err(|_| DaemonError::MaintenanceDriver)?
                .ordinary_mut()
                .map_err(|_| DaemonError::MaintenanceDriver)?
                .persist_promotion_receipt(&attempt)
                .map_err(DaemonError::MaintenanceStorage)?;
            (attempt, None, ServiceIngressKindV1::Grpc, None)
        }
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
            if let Some(completion) = completion {
                completion.complete(Ok(result));
            }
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
            if let Some(completion) = completion {
                let reply = match &persisted {
                    Ok(true) | Err(_) => FollowerPromotionPortError::OutcomeUnknown,
                    Ok(false) if failure == Failure::AuthorizationDenied => {
                        FollowerPromotionPortError::AuthorizationDenied
                    }
                    Ok(false) => FollowerPromotionPortError::Unavailable,
                };
                completion.complete(Err(reply));
            }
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
    authorization: Option<AuthorizedReplicationPromotionPreparation>,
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
    let voter_exclusion = generation
        .follower
        .as_ref()
        .and_then(follower::RunningFollowerGeneration::voter_exclusion);
    let (direct_peer, initial) = if authorization.is_none() {
        let evidence = collect_quorum_fence_evidence(
            database,
            source,
            &owner,
            &prepared.identifiers,
            attempt,
            before_history,
            voter_exclusion.as_deref(),
        )
        .await?;
        (None, evidence)
    } else {
        let direct_primary = async {
            // A separate configured connection leaves the receiver's single active
            // stream untouched while first-time fence proof is obtained.
            let peer =
                tokio::time::timeout(Duration::from_secs(30), follower::connect(source.clone()))
                    .await
                    .map_err(|_| Failure::FenceUnavailable)?
                    .map_err(|_| Failure::FenceUnavailable)?;
            let mut initial = tokio::time::timeout(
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
            if request.lossless_switchover() && !lossless_fence_applied(&initial) {
                let observed_seq = initial.fence().observed().sequence();
                let fence_admin_seq = initial.fence().administration_sequence();
                let catchup_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
                while tokio::time::Instant::now() < catchup_deadline {
                    tokio::time::sleep(Duration::from_millis(10)).await;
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
                initial = tokio::time::timeout(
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
        .await;
        match direct_primary {
            Ok((peer, initial)) => (Some(peer), initial),
            Err(Failure::FenceUnavailable)
                if database.replication().auto_failover
                    && !database.replication().voters.is_empty() =>
            {
                let evidence = collect_quorum_fence_evidence(
                    database,
                    source,
                    &owner,
                    &prepared.identifiers,
                    attempt,
                    before_history,
                    voter_exclusion.as_deref(),
                )
                .await?;
                (None, evidence)
            }
            Err(error) => return Err(error),
        }
    };
    if frozen
        .as_ref()
        .is_some_and(|s| s.evidence().fence() != initial.fence())
    {
        return Err(Failure::FenceInvalid);
    }
    if request.lossless_switchover() && !lossless_fence_applied(&initial) {
        return Err(Failure::FenceUnavailable);
    }
    phase(&owner, attempt, Phase::Draining)?;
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
    phase(&owner, attempt, Phase::Offline)?;
    let path = database.database_path().to_path_buf();
    let inputs = prepared.startup_inputs.clone();
    let capability = authorization
        .as_ref()
        .map(|auth| auth.principal().capability_id());
    let (after_history, state, current) = tokio::task::spawn_blocking(move || {
        let checked = crate::startup::open_redb_follower_startup(&path, inputs)
            .map_err(|_| Failure::ValidationFailed)?;
        let (history, state, snapshot) = checked
            .applier
            .capture_read_progress_snapshot()
            .map_err(|_| Failure::StorageUnavailable)?;
        let current = match capability {
            Some(capability) => snapshot
                .read_capability(capability)
                .map_err(|_| Failure::StorageUnavailable)?,
            None => None,
        };
        drop(snapshot);
        checked.applier.close().map_err(|_| Failure::DrainFailed)?;
        Ok::<_, Failure>((history, state, current))
    })
    .await
    .map_err(|_| Failure::StorageUnavailable)??;
    let (_, applied, _) = state.attached_state().ok_or(Failure::FenceInvalid)?;
    let final_proof = match direct_peer {
        Some(peer) => tokio::time::timeout(
            Duration::from_secs(30),
            peer.authenticated_primary_fence(proof_request()?, applied),
        )
        .await
        .map_err(|_| Failure::FenceUnavailable)?
        .map_err(|_| Failure::FenceInvalid)?
        .into_evidence(),
        None => {
            if applied == before {
                initial.clone()
            } else {
                collect_quorum_fence_evidence(
                    database,
                    source,
                    &owner,
                    &prepared.identifiers,
                    attempt,
                    after_history,
                    voter_exclusion.as_deref(),
                )
                .await?
            }
        }
    };
    if final_proof.fence() != initial.fence() {
        return Err(Failure::FenceInvalid);
    }
    let selection = match frozen {
        Some(selected) => {
            if selected.applied() != applied || selected.evidence().fence() != final_proof.fence() {
                return Err(Failure::FenceInvalid);
            }
            // Later administration (including stream audit) may advance the
            // source tail; the immutable original fence/selection stays exact.
            selected
        }
        None => {
            Selection::new(request, state, final_proof).map_err(|_| Failure::CounterExhausted)?
        }
    };
    let now = prepared
        .clocks
        .authorization()
        .now()
        .map_err(|_| Failure::StorageUnavailable)?;
    let timestamp = if let Some(authorization) = authorization {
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
    } else {
        now
    };
    attempt
        .record_selection(selection)
        .map_err(|_| Failure::FenceInvalid)?;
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
    let record = owner
        .write()
        .map_err(|_| Failure::StorageUnavailable)?
        .ordinary_mut()
        .map_err(|_| Failure::StorageUnavailable)?
        .ordinary_ref()
        .promotion_record(attempt.clone(), timestamp, ingress)
        .map_err(|error| promotion_record_failure(&error))?;
    let mut result = PromoteFollowerResult::from_committed_record(&record, false)
        .ok_or(Failure::FenceInvalid)?;
    if record.attempt().request().lossless_switchover() {
        let (_, receipt_bytes) =
            riffdb_storage_redb::encode_committed_promotion_anchor_receipt(&record)
                .map_err(|_| Failure::FenceInvalid)?;
        result = result.with_handoff_promotion_receipt(receipt_bytes);
    }
    let published_lineage = record
        .attempt()
        .selection()
        .ok_or(Failure::FenceInvalid)?
        .published_lineage();
    let inputs = prepared.startup_inputs.clone();
    let profile = config.redb_commit_profile();
    let startup = tokio::task::spawn_blocking(move || {
        let mut owner_slot = owner.write().map_err(|_| Failure::StorageUnavailable)?;
        let mut owner = owner_slot
            .ordinary_mut()
            .map_err(|_| Failure::StorageUnavailable)?;
        owner
            .apply_promotion_cutover(&record)
            .map_err(|_| Failure::StorageUnavailable)?;
        #[cfg(feature = "test-fixtures")]
        crate::maintenance_status_probe::observe(
            crate::maintenance_status_probe::MaintenanceStatusTestPoint::PromotionCutover,
        );
        let store_instance = owner
            .read_store_instance_id()
            .map_err(|_| Failure::StorageUnavailable)?;
        let startup = crate::startup::promotion::reconcile_promoted_redb_startup(
            &mut owner,
            &record,
            inputs,
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            profile,
        )
        .map_err(|_| Failure::ValidationFailed)?;
        // The receiver is drained and the cutover is committed: whatever
        // migration this follower was still staging belongs to the lineage it
        // just left.
        crate::startup::promotion::discard_abandoned_follower_migration_stages(
            owner.ordinary_ref().configured_database_file(),
        );
        Ok((startup, store_instance))
    })
    .await
    .map_err(|_| Failure::StorageUnavailable)??;
    let (startup, store_instance) = startup;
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
        maintenance,
    )
    .with_demotion(Some(demotion.clone()))
    .build()
    .map_err(|_| Failure::ValidationFailed)?;
    // Retain the graph before fallible public installation, so the caller's
    // quarantine path can drain it on every error.
    generation.cutover_route = generation
        .hibernatable
        .is_none()
        .then(|| crate::cutover_hold_gate::CutoverHoldRoute::new(graph.active_generation_routes()));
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
    Ok(result)
}

fn lossless_fence_applied(evidence: &riffdb_storage_api::PrimaryFenceSourceEvidenceV1) -> bool {
    let fence = evidence.fence();
    let applied = evidence.applied();
    evidence.application_rpo() == 0
        && applied.sequence() > fence.observed().sequence()
        && applied.frontier().administration() >= Some(fence.administration_sequence())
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
        .map_err(|_| Failure::StorageUnavailable)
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

pub(crate) async fn collect_quorum_fence_evidence(
    database: &DatabaseConfig,
    source: &crate::config::FollowerSourceConfig,
    owner: &crate::maintenance_adapter::SharedMaintenanceStorage,
    identifiers: &ProductionIdentifierSources,
    attempt: &Receipt,
    follower_history: riffdb_storage_api::ChangelogHistoryStateV3,
    voter_exclusion: Option<&crate::replication_source::VoterExclusionFence>,
) -> Result<riffdb_storage_api::PrimaryFenceSourceEvidenceV1, Failure> {
    let applied = follower_history.tail();
    let request = attempt.request();
    let configured_voters = &database.replication().voters;
    if !database.replication().auto_failover
        || configured_voters.is_empty()
        || configured_voters.len() > riffdb_types::MAX_REPLICATION_VOTERS_V1
    {
        return Err(Failure::FenceInvalid);
    }
    let mut voter_ids = Vec::with_capacity(configured_voters.len());
    let mut remote_peers = Vec::new();
    for entry in configured_voters {
        let (hold_id, endpoint, server_name) =
            parse_voter_entry(entry).ok_or(Failure::FenceInvalid)?;
        if voter_ids.contains(&hold_id) {
            return Err(Failure::FenceInvalid);
        }
        voter_ids.push(hold_id);
        if hold_id != source.hold
            && let Some(endpoint) = endpoint
        {
            remote_peers.push((hold_id, endpoint, server_name));
        }
    }
    if !voter_ids.contains(&source.hold) {
        return Err(Failure::FenceInvalid);
    }
    let proposed_epoch = source
        .lineage
        .leadership_epoch()
        .checked_next()
        .ok_or(Failure::CounterExhausted)?;
    let seq = std::num::NonZeroU64::new(applied.sequence().get()).ok_or(Failure::FenceInvalid)?;
    let candidate_pos = riffdb_types::ReplicationEpochVotePositionV1::new(
        seq,
        applied.history_hash(),
        applied.frontier(),
    );
    let self_vote = {
        let mut slot = owner.write().map_err(|_| Failure::StorageUnavailable)?;
        let storage = slot
            .ordinary_mut()
            .map_err(|_| Failure::StorageUnavailable)?;
        let existing = storage
            .ordinary_ref()
            .read_promised_leadership_epoch()
            .map_err(|_| Failure::StorageUnavailable)?;
        let can_self_promise = existing.is_none_or(|(promised, candidate)| {
            proposed_epoch > promised || (proposed_epoch == promised && candidate == source.hold)
        });
        if !can_self_promise {
            return Err(Failure::FenceInvalid);
        }
        // F-05: Fail closed if no voter exclusion fence is configured.
        let Some(fence) = voter_exclusion else {
            return Err(Failure::FenceInvalid);
        };
        let admission =
            fence.try_admit_vote(proposed_epoch.get(), std::time::Instant::now(), || {
                storage
                    .ordinary_ref()
                    .persist_promised_leadership_epoch(proposed_epoch, source.hold)
                    .map_err(|_| Failure::StorageUnavailable)
            })?;
        match admission {
            crate::replication_source::VoteAdmission::Granted => {}
            crate::replication_source::VoteAdmission::Excluded => {
                return Err(Failure::FenceUnavailable);
            }
            crate::replication_source::VoteAdmission::Rejected => {
                return Err(Failure::FenceInvalid);
            }
        }
        riffdb_types::ReplicationEpochVoteV1::new(
            source.hold,
            source.lineage.database_id(),
            source.lineage.history_incarnation(),
            proposed_epoch,
            source.hold,
            candidate_pos,
            candidate_pos,
            true,
        )
        .ok_or(Failure::FenceInvalid)?
    };
    let mut collected_votes = vec![self_vote];
    let mut saw_lagging_or_higher_epoch_rejection = false;
    // F-08: Fan out remote epoch-vote RPCs concurrently with bounded per-peer
    // timeout and match `daemon_demotion`'s TLS fallback identity (`endpoint.identity()`).
    let mut vote_tasks = tokio::task::JoinSet::new();
    for (peer_hold, endpoint, server_name) in remote_peers {
        let req_id = identifiers
            .request_ids()
            .next_request_id()
            .map_err(|_| Failure::StorageUnavailable)?;
        let vote_request = riffdb_types::ReplicationEpochVoteRequestV1::new(
            req_id,
            request.target(),
            proposed_epoch,
            candidate_pos,
        )
        .ok_or(Failure::FenceInvalid)?;
        let identity = server_name.unwrap_or_else(|| endpoint.identity().clone());
        let Ok(tls) = riffdb_config::TlsClientConfig::new(
            endpoint,
            source.tls.trust_root().clone(),
            identity,
            Duration::from_secs(5),
            Duration::from_secs(30),
            std::num::NonZeroU32::MIN,
            std::num::NonZeroU32::MIN,
        ) else {
            continue;
        };
        let peer_config = crate::config::FollowerSourceConfig {
            tls,
            credential: source.credential.clone(),
            database: source.database.clone(),
            lineage: source.lineage,
            hold: peer_hold,
        };
        vote_tasks.spawn(async move {
            let Ok(Ok(peer)) =
                tokio::time::timeout(Duration::from_secs(5), follower::connect(peer_config)).await
            else {
                return None;
            };
            tokio::time::timeout(
                Duration::from_secs(5),
                peer.request_epoch_vote(vote_request),
            )
            .await
            .ok()
            .and_then(Result::ok)
        });
    }
    while let Some(joined) = vote_tasks.join_next().await {
        let Ok(Some(vote)) = joined else {
            continue;
        };
        if vote.granted() {
            collected_votes.push(vote);
        } else if !candidate_pos.is_at_least_as_up_to_date_as(vote.voter_applied())
            || vote.promised_epoch() > proposed_epoch
        {
            saw_lagging_or_higher_epoch_rejection = true;
        }
    }
    let certificate = riffdb_types::QuorumFenceCertificateV1::new(
        source.lineage.database_id(),
        source.lineage.history_incarnation(),
        source.lineage.leadership_epoch(),
        proposed_epoch,
        source.hold,
        candidate_pos,
        &voter_ids,
        collected_votes,
    )
    .map_err(|_| {
        if saw_lagging_or_higher_epoch_rejection {
            Failure::FenceInvalid
        } else {
            Failure::FenceUnavailable
        }
    })?;
    riffdb_storage_api::PrimaryFenceSourceEvidenceV1::from_quorum_fence_certificate(
        &certificate,
        request,
        attempt.request_id(),
        attempt.principal().clone(),
        attempt.timestamp(),
        follower_history,
    )
    .map_err(|_| Failure::FenceInvalid)
}
