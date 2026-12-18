//! Coordinated lossless primary demotion and delta follower re-attachment (`ADR-0353` Decision 3).

use super::*;
use crate::cutover_hold_gate::CutoverHoldRoute;
use crate::demotion_admission::DemotionTrigger;
use crate::promotion_admission::PromotionController;
use crate::replication_role_state::{
    DemotedFromEvidenceV1, PersistedAttachmentIntentV1, PersistedReplicationRoleV1,
    decode_hex_bytes, format_hex, format_uuid_hyphenated, load_verified_attachment_intent,
    load_verified_role_state, persist_attachment_intent, persist_role_state,
    reconstruct_history_point, remove_attachment_intent, resolve_attached_follower_config,
};
use riffdb_policy::UntrustedInvocationClaims;
use riffdb_service::{
    AdministrationApplication, DemotePrimaryPhase, DemotePrimaryToFollowerRequest,
    DemotePrimaryToFollowerResult, DemotedPrimaryReceipt, FenceReplicationPrimaryRequest,
    FenceReplicationPrimaryResult, PrimaryDemotionAdmission, PrimaryDemotionPortError,
    ReplicationPhase, ReplicationRequest, ReplicationSourcePort, RequestContext, RequestControl,
};
use riffdb_storage_api::{
    AuthoritativeTransactionV3, ChangelogAttributionV3, ChangelogFrameV3, ChangelogHistoryPointV3,
    MAX_CHANGELOG_FRAME_BYTES, MAX_STAGED_COMMANDS,
};

struct HoldReleaseGuard<'a>(Option<&'a CutoverHoldRoute>);

impl Drop for HoldReleaseGuard<'_> {
    fn drop(&mut self) {
        if let Some(route) = self.0.take() {
            route.gate().release_hold();
        }
    }
}

pub(super) fn is_complete_attachment(trigger: &DemotionTrigger) -> bool {
    matches!(
        trigger.submission_phase(),
        DemotePrimaryPhase::CompleteAttachment { .. }
    )
}

impl DemotionTrigger {
    pub(super) fn submission_phase(&self) -> &DemotePrimaryPhase {
        self.submission.request_phase()
    }
}

/// Executes Phase 1 (`PrepareHandoff`) on an active primary graph:
/// drains in-flight ordinary operations via `CutoverHoldGate`, commits `PrimaryFence`
/// at `S_handoff`, persists `DemotedStandby` in `replication-role-state-v1.json`,
/// and releases `CutoverHoldGate` while keeping `StreamChangelog` open.
pub(super) async fn execute_prepare_handoff(
    database: &DatabaseConfig,
    graph: &RunningProductionGraph,
    cutover_route: Option<&Arc<CutoverHoldRoute>>,
    maintenance_storage: &crate::maintenance_adapter::SharedMaintenanceStorage,
    trigger: DemotionTrigger,
) {
    let DemotionTrigger {
        submission,
        completion,
    } = trigger;
    let (request, request_id, principal, ingress, admission) = submission.into_parts();
    match admission {
        PrimaryDemotionAdmission::Denied => {
            completion.complete(Err(PrimaryDemotionPortError::AuthorizationDenied));
            return;
        }
        PrimaryDemotionAdmission::Unavailable => {
            completion.complete(Err(PrimaryDemotionPortError::Unavailable));
            return;
        }
        PrimaryDemotionAdmission::Authorized(_) => {}
    }

    let raw_service = match graph.raw_service() {
        Some(svc) => svc,
        None => {
            completion.complete(Err(PrimaryDemotionPortError::Unavailable));
            return;
        }
    };

    #[cfg(feature = "test-fixtures")]
    crate::maintenance_status_probe::observe(
        crate::maintenance_status_probe::MaintenanceStatusTestPoint::DemotionWaitingForCustody,
    );
    let Ok(_custody) = maintenance_storage
        .acquire_custody_async(riffdb_service::MaintenanceBusyV1::demotion(
            request.fence_operation_id(),
        ))
        .await
    else {
        completion.complete(Err(PrimaryDemotionPortError::Unavailable));
        return;
    };

    if let Some(route) = cutover_route {
        route.gate().begin_hold();
        route.gate().wait_for_in_flight_drain().await;
    }
    let _hold_guard = HoldReleaseGuard(cutover_route.map(Arc::as_ref));

    let (control, _cancel_guard) = RequestControl::new(
        (riffdb_commit::seam_ports::now() + Duration::from_secs(30)).to_std_deadline(),
    );
    let ctx = RequestContext::new(
        request_id,
        principal,
        ingress,
        UntrustedInvocationClaims::new(None, None, None, None, None),
        control,
        None,
    );
    let fence_req = FenceReplicationPrimaryRequest::new(
        request.fence_operation_id(),
        request.target(),
        request.generation(),
    );
    let fence_outcome = raw_service.fence_replication_primary(ctx, fence_req).await;
    let replayed = match fence_outcome {
        Ok(FenceReplicationPrimaryResult::Applied(_)) => false,
        Ok(FenceReplicationPrimaryResult::Replayed(_)) => true,
        Ok(FenceReplicationPrimaryResult::Refused(refusal)) => {
            completion.complete(Ok(DemotePrimaryToFollowerResult::Refused(refusal)));
            return;
        }
        Err(failure) => {
            let err = match failure.public_error().map(|e| e.kind()) {
                Some(riffdb_errors::PublicErrorKind::AuthorizationDenied) => {
                    PrimaryDemotionPortError::AuthorizationDenied
                }
                Some(riffdb_errors::PublicErrorKind::IdempotencyKeyReuse) => {
                    PrimaryDemotionPortError::SelectionConflict
                }
                _ => PrimaryDemotionPortError::Unavailable,
            };
            completion.complete(Err(err));
            return;
        }
    };

    let handoff_point = match graph.shared_read_ports().read_current_history_state_v3() {
        Ok(state) => state.tail(),
        Err(_) => {
            completion.complete(Err(PrimaryDemotionPortError::Unavailable));
            return;
        }
    };

    let target = request.target();
    let role_state = PersistedReplicationRoleV1::DemotedStandby {
        database_id: format_uuid_hyphenated(target.database_id().as_bytes()),
        history_incarnation: target.history_incarnation(),
        leadership_epoch: target.leadership_epoch().get(),
        fence_operation_id: format_uuid_hyphenated(request.fence_operation_id().as_bytes()),
        target_hold_id: format_hex(target.hold_id().as_bytes()),
        registration_generation: request.generation().get(),
        handoff_sequence: handoff_point.sequence().get(),
        handoff_history_hash: format_hex(&handoff_point.history_hash()),
    };
    let Ok(store_instance) = graph.shared_read_ports().read_store_instance_id() else {
        completion.complete(Err(PrimaryDemotionPortError::Unavailable));
        return;
    };
    if persist_role_state(
        database.database_path(),
        database.alias(),
        store_instance,
        &role_state,
    )
    .is_err()
    {
        completion.complete(Err(PrimaryDemotionPortError::Unavailable));
        return;
    }

    let receipt = DemotedPrimaryReceipt::new(
        request.fence_operation_id(),
        target,
        request.generation(),
        handoff_point,
        None,
        false,
    );
    let result = if replayed {
        DemotePrimaryToFollowerResult::Replayed(receipt)
    } else {
        DemotePrimaryToFollowerResult::Applied(receipt)
    };
    completion.complete(Ok(result));
}

fn voter_matches_successor_attachment(
    configured_voters: &[String],
    target_hold_id: riffdb_storage_api::ReplicationSourceHoldIdV1,
    new_source_endpoint: &str,
    new_source_server_name: &str,
) -> Result<bool, PrimaryDemotionPortError> {
    let requested_endpoint = riffdb_config::CanonicalHttpsEndpoint::parse(new_source_endpoint)
        .map_err(|_| PrimaryDemotionPortError::Unavailable)?;
    let requested_server_name = riffdb_config::TlsServerIdentity::parse(new_source_server_name)
        .map_err(|_| PrimaryDemotionPortError::Unavailable)?;
    Ok(configured_voters.iter().any(|voter| {
        let Some((voter_hold_id, voter_endpoint, voter_server_name)) =
            crate::daemon::promotion::parse_voter_entry(voter)
        else {
            return false;
        };
        voter_hold_id == target_hold_id
            && voter_endpoint.as_ref().is_some_and(|endpoint| {
                endpoint == &requested_endpoint
                    && voter_server_name
                        .as_ref()
                        .unwrap_or_else(|| endpoint.identity())
                        == &requested_server_name
            })
    }))
}

fn resolve_attachment_source_config(
    database: &DatabaseConfig,
    request: &DemotePrimaryToFollowerRequest,
) -> Result<
    (
        crate::config::FollowerSourceConfig,
        PersistedReplicationRoleV1,
    ),
    PrimaryDemotionPortError,
> {
    let DemotePrimaryPhase::CompleteAttachment {
        new_source_endpoint,
        new_source_server_name,
        new_follower_hold_id,
        new_leadership_epoch,
        new_source_trust_root_path,
        new_source_credential_path,
        ..
    } = request.phase()
    else {
        return Err(PrimaryDemotionPortError::Unavailable);
    };
    let configured_follower = database.follower();
    let configured_voters = &database.replication().voters;
    if !configured_voters.is_empty()
        && !voter_matches_successor_attachment(
            configured_voters,
            request.target().hold_id(),
            new_source_endpoint,
            new_source_server_name,
        )?
    {
        return Err(PrimaryDemotionPortError::SelectionConflict);
    }
    let fallback_trust = configured_follower
        .and_then(|f| f.tls.as_ref())
        .and_then(|tls| tls.trust_root().as_path().to_str());
    let fallback_cred = configured_follower.and_then(|f| f.credential.as_path().to_str());
    // F-08 / ADR-0359 Decision 2: if a configured follower already owns
    // protected trust-root / credential custody, refuse silent path overrides.
    if let (Some(supplied), Some(expected)) =
        (new_source_trust_root_path.as_deref(), fallback_trust)
        && supplied != expected
    {
        return Err(PrimaryDemotionPortError::SelectionConflict);
    }
    if let (Some(supplied), Some(expected)) = (new_source_credential_path.as_deref(), fallback_cred)
        && supplied != expected
    {
        return Err(PrimaryDemotionPortError::SelectionConflict);
    }
    let trust_root = fallback_trust
        .or(new_source_trust_root_path.as_deref())
        .ok_or(PrimaryDemotionPortError::Unavailable)?;
    let credential_file = fallback_cred
        .or(new_source_credential_path.as_deref())
        .ok_or(PrimaryDemotionPortError::Unavailable)?;
    let target = request.target();
    let database_id_str = format_uuid_hyphenated(target.database_id().as_bytes());
    let hold_hex = format_hex(new_follower_hold_id.as_bytes());
    let persisted = PersistedReplicationRoleV1::AttachedFollower {
        endpoint: new_source_endpoint.clone(),
        server_name: new_source_server_name.clone(),
        trust_root: trust_root.to_owned(),
        credential_file: credential_file.to_owned(),
        database: database.alias().as_str().to_owned(),
        database_id: database_id_str,
        history_incarnation: target.history_incarnation(),
        leadership_epoch: new_leadership_epoch.get(),
        hold_id: hold_hex,
        demoted_from: None,
    };
    let source_cfg = resolve_attached_follower_config(&persisted)
        .map_err(|_| PrimaryDemotionPortError::Unavailable)?;
    Ok((source_cfg, persisted))
}

/// Proves that every local receipt strictly after `handoff_point` through
/// `local_tail` on the demoted primary is strictly a non-mutating hold, fence,
/// or standalone service-audit receipt (zero divergent commands, sagas, outbox
/// transitions, consumer mutations, or administrative state changes).
fn verify_post_handoff_receipts_are_hold_or_fence_only(
    ports: &riffdb_storage_redb::RedbSharedPorts,
    lineage: riffdb_storage_api::ChangelogLineageV3,
    handoff_point: ChangelogHistoryPointV3,
    local_tail: ChangelogHistoryPointV3,
) -> Result<(), PrimaryDemotionPortError> {
    match ports.verify_post_handoff_receipts_hold_or_fence_only_v3(
        lineage,
        handoff_point,
        local_tail,
    ) {
        Ok(true) => Ok(()),
        Ok(false) => Err(PrimaryDemotionPortError::SelectionConflict),
        Err(_) => Err(PrimaryDemotionPortError::Unavailable),
    }
}

/// Validates Phase 1 local durable `DemotedStandby` evidence and structurally
/// binds `handoff_promotion_receipt` to the local store's handoff point (`ADR-0359`, F-08).
fn validate_phase1_standby_and_promotion_receipt(
    database: &DatabaseConfig,
    request: &DemotePrimaryToFollowerRequest,
    expected_handoff: ChangelogHistoryPointV3,
    new_leadership_epoch: riffdb_storage_api::LeadershipEpochV1,
    handoff_promotion_receipt: &[u8],
) -> Result<(ChangelogHistoryPointV3, ChangelogHistoryPointV3), PrimaryDemotionPortError> {
    let target = request.target();
    let expected_db_id = format_uuid_hyphenated(target.database_id().as_bytes());
    let expected_fence_op = format_uuid_hyphenated(request.fence_operation_id().as_bytes());
    let expected_hold = format_hex(target.hold_id().as_bytes());
    let persisted = load_verified_role_state(database.database_path(), database.alias())
        .map_err(|_| PrimaryDemotionPortError::SelectionConflict)?;
    let Some(PersistedReplicationRoleV1::DemotedStandby {
        database_id,
        history_incarnation,
        leadership_epoch,
        fence_operation_id,
        target_hold_id,
        registration_generation,
        handoff_sequence,
        ..
    }) = persisted
    else {
        return Err(PrimaryDemotionPortError::SelectionConflict);
    };
    if database_id != expected_db_id
        || history_incarnation != target.history_incarnation()
        || leadership_epoch != target.leadership_epoch().get()
        || fence_operation_id != expected_fence_op
        || target_hold_id != expected_hold
        || registration_generation != request.generation().get()
        || handoff_sequence > expected_handoff.sequence().get()
    {
        return Err(PrimaryDemotionPortError::SelectionConflict);
    }
    // The promoted primary's epoch is the designated one, above the
    // demoted source's, and never derived from it (ADR-0403 decision 8).
    if new_leadership_epoch <= target.leadership_epoch() {
        return Err(PrimaryDemotionPortError::SelectionConflict);
    }
    let promotion_receipt = AuthoritativeTransactionV3::decode(handoff_promotion_receipt)
        .map_err(|_| PrimaryDemotionPortError::SelectionConflict)?;
    let handoff_seq = promotion_receipt
        .binding()
        .predecessor
        .ok_or(PrimaryDemotionPortError::SelectionConflict)?;
    if promotion_receipt.attribution() != ChangelogAttributionV3::Promotion
        || promotion_receipt.binding().database_id != target.database_id()
        || promotion_receipt.binding().history_incarnation != target.history_incarnation()
        || promotion_receipt.binding().sequence
            != handoff_seq
                .checked_next()
                .ok_or(PrimaryDemotionPortError::SelectionConflict)?
        || handoff_seq > expected_handoff.sequence()
        || promotion_receipt
            .binding()
            .predecessor_frontier
            .application()
            != expected_handoff.frontier().application()
    {
        return Err(PrimaryDemotionPortError::SelectionConflict);
    }
    let handoff_point = ChangelogHistoryPointV3::new(
        handoff_seq,
        promotion_receipt.binding().prior_history_hash,
        promotion_receipt.binding().predecessor_frontier,
    );
    let anchor_point = ChangelogHistoryPointV3::from_receipt(&promotion_receipt)
        .map_err(|_| PrimaryDemotionPortError::SelectionConflict)?;
    Ok((handoff_point, anchor_point))
}

/// Connects to the configured successor peer over verified TLS with the protected
/// replication credential and proves the successor owns the exact `(lineage, hold, anchor)`
/// before any local attachment intent or store conversion occurs (`ADR-0359`, F-08).
async fn verify_successor_attachment_proof(
    source_cfg: &crate::config::FollowerSourceConfig,
    expected_anchor: ChangelogHistoryPointV3,
) -> Result<(), PrimaryDemotionPortError> {
    let cred_path = source_cfg.credential.as_path().to_path_buf();
    let credential = riffdb_commit::seam_ports::spawn_blocking(move || {
        riffdb_auth::load_capability_token_file(&cred_path)
    })
    .await
    .map_err(|_| PrimaryDemotionPortError::Unavailable)?
    .map_err(|_| PrimaryDemotionPortError::SelectionConflict)?;
    let peer = crate::VerifiedReplicationPeer::connect(
        source_cfg
            .tls
            .clone()
            .ok_or(PrimaryDemotionPortError::SelectionConflict)?,
        credential,
        source_cfg.database.clone(),
    )
    .await
    .map_err(|_| PrimaryDemotionPortError::SelectionConflict)?;
    let request = ReplicationRequest {
        cutover_reports: Default::default(),
        replication_protocol: riffdb_service::REPLICATION_PROTOCOL_REVISION,
        database_id: source_cfg.lineage.database_id(),
        history_incarnation: source_cfg.lineage.history_incarnation(),
        leadership_epoch: source_cfg.lineage.leadership_epoch().get(),
        phase: ReplicationPhase::Follower {
            hold_id: *source_cfg.hold.as_bytes(),
        },
        after_sequence: expected_anchor.sequence().get(),
        after_hash: expected_anchor.history_hash(),
        after_frontier: expected_anchor.frontier(),
        readable_format: ChangelogFrameV3::IDENTITY.to_owned(),
        catalog_digest: source_cfg.lineage.catalog_digest(),
        maximum_frame_bytes: MAX_CHANGELOG_FRAME_BYTES as u64,
        maximum_transitions: MAX_STAGED_COMMANDS as u64,
    };
    let stream = riffdb_commit::seam_ports::timeout(Duration::from_secs(10), peer.open(request))
        .await
        .map_err(|_| PrimaryDemotionPortError::Unavailable)?
        .map_err(|_| PrimaryDemotionPortError::SelectionConflict)?;
    drop(stream);
    Ok(())
}

fn build_attachment_intent(
    persisted_role: &PersistedReplicationRoleV1,
    request: &DemotePrimaryToFollowerRequest,
    expected_handoff: ChangelogHistoryPointV3,
    expected_anchor: ChangelogHistoryPointV3,
    handoff_promotion_receipt: &[u8],
) -> PersistedAttachmentIntentV1 {
    let target_role = persisted_role
        .clone()
        .with_demoted_from(DemotedFromEvidenceV1::from_points(
            request,
            expected_handoff,
            expected_anchor,
        ));
    PersistedAttachmentIntentV1 {
        target_role,
        expected_handoff_sequence: expected_handoff.sequence().get(),
        expected_handoff_history_hash: format_hex(&expected_handoff.history_hash()),
        expected_handoff_application_sequence: expected_handoff
            .frontier()
            .application()
            .map(|s| s.get()),
        expected_handoff_administration_sequence: expected_handoff
            .frontier()
            .administration()
            .map(|s| s.get()),
        expected_anchor_sequence: expected_anchor.sequence().get(),
        expected_anchor_history_hash: format_hex(&expected_anchor.history_hash()),
        expected_anchor_application_sequence: expected_anchor
            .frontier()
            .application()
            .map(|s| s.get()),
        expected_anchor_administration_sequence: expected_anchor
            .frontier()
            .administration()
            .map(|s| s.get()),
        handoff_promotion_receipt_hex: format_hex(handoff_promotion_receipt),
    }
}

/// Reconciles any durable `replication-attachment-intent-v1.json` left by a crash
/// during Phase 2 (`CompleteAttachment`) before primary or follower routes open
/// (`ADR-0359` Decision 3, F-06).
pub(super) async fn reconcile_pending_attachment_intents(
    config: &mut ServerConfig,
) -> Result<(), DaemonError> {
    let mut reconciled_any = false;
    for db in config.databases_mut() {
        let Some(intent) = load_verified_attachment_intent(db.database_path(), db.alias())
            .map_err(|_| DaemonError::MaintenanceDriver)?
        else {
            continue;
        };
        let source_cfg = resolve_attached_follower_config(&intent.target_role)
            .map_err(|_| DaemonError::MaintenanceDriver)?;
        let expected_handoff = reconstruct_history_point(
            intent.expected_handoff_sequence,
            &intent.expected_handoff_history_hash,
            intent.expected_handoff_application_sequence,
            intent.expected_handoff_administration_sequence,
        )
        .ok_or(DaemonError::MaintenanceDriver)?;
        let expected_anchor = reconstruct_history_point(
            intent.expected_anchor_sequence,
            &intent.expected_anchor_history_hash,
            intent.expected_anchor_application_sequence,
            intent.expected_anchor_administration_sequence,
        )
        .ok_or(DaemonError::MaintenanceDriver)?;
        let receipt_bytes = decode_hex_bytes(&intent.handoff_promotion_receipt_hex)
            .ok_or(DaemonError::MaintenanceDriver)?;

        let current_role = load_verified_role_state(db.database_path(), db.alias())
            .map_err(|_| DaemonError::MaintenanceDriver)?;
        match current_role {
            Some(ref role) if role == &intent.target_role => {
                // Crash happened after role-file publication, before intent cleanup.
                remove_attachment_intent(db.database_path(), db.alias())
                    .map_err(|_| DaemonError::MaintenanceDriver)?;
                db.set_follower_override(Some(source_cfg));
                reconciled_any = true;
                continue;
            }
            Some(PersistedReplicationRoleV1::DemotedStandby {
                database_id,
                history_incarnation,
                leadership_epoch,
                fence_operation_id,
                target_hold_id,
                registration_generation,
                ..
            }) => {
                let PersistedReplicationRoleV1::AttachedFollower {
                    database_id: ref intent_db_id,
                    history_incarnation: intent_incarnation,
                    demoted_from: Some(ref ev),
                    ..
                } = intent.target_role
                else {
                    return Err(DaemonError::MaintenanceDriver);
                };
                if &database_id != intent_db_id
                    || history_incarnation != intent_incarnation
                    || leadership_epoch != ev.previous_leadership_epoch
                    || fence_operation_id != ev.fence_operation_id
                    || target_hold_id != ev.target_hold_id
                    || registration_generation != ev.registration_generation
                {
                    return Err(DaemonError::MaintenanceDriver);
                }
            }
            _ => return Err(DaemonError::MaintenanceDriver),
        }

        let db_path = db.database_path().to_path_buf();
        let backup_root = db.backup_root().to_path_buf();
        let new_lineage = source_cfg.lineage;
        let new_hold = source_cfg.hold;
        let store_instance =
            riffdb_commit::seam_ports::spawn_blocking(move || -> Result<_, DaemonError> {
                let mut owner =
                    RedbMaintenanceStorage::acquire_for_startup_recovery(&db_path, &backup_root)
                        .map_err(|_| DaemonError::MaintenanceDriver)?;
                if let Some(history) = owner
                    .finalize_demoted_follower_post_commit_cleanup()
                    .map_err(|_| DaemonError::MaintenanceDriver)?
                {
                    if history.lineage() != new_lineage
                        || history.tail().sequence() < expected_anchor.sequence()
                    {
                        return Err(DaemonError::MaintenanceDriver);
                    }
                } else {
                    let anchor = owner
                        .apply_demotion_to_attached_follower(
                            expected_handoff,
                            new_lineage,
                            new_hold,
                            &receipt_bytes,
                        )
                        .map_err(|_| DaemonError::MaintenanceDriver)?;
                    if anchor != expected_anchor {
                        return Err(DaemonError::MaintenanceDriver);
                    }
                }
                owner
                    .read_store_instance_id()
                    .map_err(|_| DaemonError::MaintenanceDriver)
            })
            .await
            .map_err(|_| DaemonError::MaintenanceDriver)??;

        persist_role_state(
            db.database_path(),
            db.alias(),
            store_instance,
            &intent.target_role,
        )
        .map_err(|_| DaemonError::MaintenanceDriver)?;
        remove_attachment_intent(db.database_path(), db.alias())
            .map_err(|_| DaemonError::MaintenanceDriver)?;
        db.set_follower_override(Some(source_cfg));
        reconciled_any = true;
    }
    if reconciled_any {
        let any_follower = config.databases().iter().any(|db| db.follower().is_some());
        config.set_mode_override(if any_follower {
            crate::config::ServerMode::Follower
        } else {
            crate::config::ServerMode::Primary
        });
    }
    Ok(())
}

/// Executes Phase 1 or Phase 2 on a `MultiDatabaseGraph` (`run_multi_database_server`).
/// Returns `Ok(true)` when Phase 2 installed a new `RunningFollowerGeneration` (requiring runtime
/// and promotion monitor registration), `Ok(false)` when Phase 1 or a pre-drain refusal completed
/// without changing the generation, or `Err` if post-drain cutover requires quarantine.
#[allow(clippy::too_many_arguments)]
pub(super) async fn run_multi(
    config: &mut ServerConfig,
    database_index: usize,
    trigger: DemotionTrigger,
    routes: &GrpcDatabaseRoutes,
    hosted_mcp: &Option<HostedMcp>,
    hosted_http: &Option<HostedHttp>,
    graphs: &mut [MultiDatabaseGraph],
) -> Result<bool, DaemonError> {
    let generation = graphs
        .get_mut(database_index)
        .ok_or(DaemonError::MaintenanceDriver)?;
    if generation.deprovisioned {
        return Ok(false);
    }
    let db_alias = generation.alias.clone();

    if !is_complete_attachment(&trigger) {
        let Some(database) = config.databases().iter().find(|db| db.alias() == &db_alias) else {
            return Ok(false);
        };
        let (Some(graph), Some(maintenance)) =
            (generation.graph.as_ref(), generation.maintenance.as_ref())
        else {
            trigger
                .completion
                .complete(Err(PrimaryDemotionPortError::Unavailable));
            return Ok(false);
        };
        let maintenance_storage = maintenance.storage();
        execute_prepare_handoff(
            database,
            graph,
            generation.cutover_route.as_ref(),
            &maintenance_storage,
            trigger,
        )
        .await;
        return Ok(false);
    }

    let DemotionTrigger {
        submission,
        completion,
    } = trigger;
    let (request, _request_id, _principal, _ingress, admission) = submission.into_parts();
    match admission {
        PrimaryDemotionAdmission::Denied => {
            completion.complete(Err(PrimaryDemotionPortError::AuthorizationDenied));
            return Ok(false);
        }
        PrimaryDemotionAdmission::Unavailable => {
            completion.complete(Err(PrimaryDemotionPortError::Unavailable));
            return Ok(false);
        }
        PrimaryDemotionAdmission::Authorized(_) => {}
    }

    let DemotePrimaryPhase::CompleteAttachment {
        new_follower_hold_id,
        new_leadership_epoch,
        handoff_promotion_receipt,
        ..
    } = request.phase().clone()
    else {
        completion.complete(Err(PrimaryDemotionPortError::Unavailable));
        return Ok(false);
    };

    if generation.follower.is_some() {
        if let Some(db) = config.databases().iter().find(|db| db.alias() == &db_alias)
            && let Some(src) = db.follower()
            && src.lineage.leadership_epoch() == new_leadership_epoch
            && src.hold == new_follower_hold_id
            && let Some(history) = generation.lifecycle.follower_history()
        {
            let receipt = DemotedPrimaryReceipt::new(
                request.fence_operation_id(),
                request.target(),
                request.generation(),
                history.tail(),
                Some(new_leadership_epoch),
                true,
            );
            completion.complete(Ok(DemotePrimaryToFollowerResult::Replayed(receipt)));
            return Ok(false);
        }
        completion.complete(Err(PrimaryDemotionPortError::SelectionConflict));
        return Ok(false);
    }

    let Some(database_snapshot) = config
        .databases()
        .iter()
        .find(|db| db.alias() == &db_alias)
        .cloned()
    else {
        completion.complete(Err(PrimaryDemotionPortError::Unavailable));
        return Ok(false);
    };

    let (source_cfg, persisted_role) =
        match resolve_attachment_source_config(&database_snapshot, &request) {
            Ok(v) => v,
            Err(err) => {
                completion.complete(Err(err));
                return Ok(false);
            }
        };

    let local_history = match generation
        .graph
        .as_ref()
        .ok_or(DaemonError::MaintenanceDriver)?
        .shared_read_ports()
        .read_current_history_state_v3()
    {
        Ok(state) => state,
        Err(_) => {
            completion.complete(Err(PrimaryDemotionPortError::Unavailable));
            return Ok(false);
        }
    };
    let expected_handoff = local_history.tail();

    let (promotion_handoff_point, expected_anchor) =
        match validate_phase1_standby_and_promotion_receipt(
            &database_snapshot,
            &request,
            expected_handoff,
            new_leadership_epoch,
            &handoff_promotion_receipt,
        ) {
            Ok(points) => points,
            Err(err) => {
                completion.complete(Err(err));
                return Ok(false);
            }
        };
    if let Err(err) = verify_post_handoff_receipts_are_hold_or_fence_only(
        &generation
            .graph
            .as_ref()
            .ok_or(DaemonError::MaintenanceDriver)?
            .shared_read_ports(),
        local_history.lineage(),
        promotion_handoff_point,
        expected_handoff,
    ) {
        completion.complete(Err(err));
        return Ok(false);
    }
    if let Err(err) = verify_successor_attachment_proof(&source_cfg, expected_anchor).await {
        completion.complete(Err(err));
        return Ok(false);
    }

    let prepared = match GenerationInputs::load(config) {
        Ok(p) => p,
        Err(_) => {
            completion.complete(Err(PrimaryDemotionPortError::Unavailable));
            return Ok(false);
        }
    };
    let maintenance = match generation.maintenance.as_ref() {
        Some(m) => m.clone(),
        None => {
            completion.complete(Err(PrimaryDemotionPortError::Unavailable));
            return Ok(false);
        }
    };

    let attachment_intent = build_attachment_intent(
        &persisted_role,
        &request,
        expected_handoff,
        expected_anchor,
        &handoff_promotion_receipt,
    );

    let Ok(demotion_custody) = maintenance
        .storage()
        .acquire_custody_async(riffdb_service::MaintenanceBusyV1::demotion(
            request.fence_operation_id(),
        ))
        .await
    else {
        completion.complete(Err(PrimaryDemotionPortError::Unavailable));
        return Ok(false);
    };

    // Park and drain active transport routes before closing the primary graph.
    if let Some(cutover_route) = generation.cutover_route.as_ref() {
        cutover_route.gate().begin_hold();
        cutover_route.gate().wait_for_in_flight_drain().await;
        let _ = cutover_route.clear_active_for_swap();
    }
    generation.generation = match generation.generation.checked_add(1) {
        Some(g) => g,
        None => {
            completion.complete(Err(PrimaryDemotionPortError::Unavailable));
            return Err(DaemonError::MaintenanceDriver);
        }
    };
    generation.lifecycle.stop();
    generation.hibernatable = None;
    let (initializing, _unused_activator, issuer) = RiffDbService::begin_initialization();
    let offline = Arc::new(ProductionLifecycleRoute::new_with_maintenance(
        initializing,
        issuer,
        RuntimeRoutingState::new(),
        generation.maintenance_lifecycle.clone(),
    ));
    let _ = routes.replace(&db_alias, offline.clone());
    generation.lifecycle = offline;
    if let Some(hosted) = hosted_mcp {
        let _ = hosted.suspend(&db_alias);
    }
    if let Some(hosted) = hosted_http {
        let _ = hosted.suspend(&db_alias);
    }
    generation._demotion = None;
    generation.demotion_receiver = None;
    if let Some(cutover_route) = generation.cutover_route.take() {
        cutover_route.stop();
    }
    if let Some(graph) = generation.graph.take() {
        graph.notify_replication_unavailable();
        let _ = graph.begin_transport_shutdown();
        if graph
            .shutdown_for_maintenance(&MaintenanceRecoveryController::disabled())
            .await
            .is_err()
        {
            completion.complete(Err(PrimaryDemotionPortError::OutcomeUnknown));
            return Err(DaemonError::MaintenanceDriver);
        }
    }

    if persist_attachment_intent(
        database_snapshot.database_path(),
        database_snapshot.alias(),
        &attachment_intent,
    )
    .is_err()
    {
        completion.complete(Err(PrimaryDemotionPortError::Unavailable));
        return Err(DaemonError::MaintenanceDriver);
    }

    let owner = maintenance.storage();
    let new_lineage = source_cfg.lineage;
    let receipt_bytes = handoff_promotion_receipt;
    let anchor_res = riffdb_commit::seam_ports::spawn_blocking(move || {
        let mut slot = owner
            .write()
            .map_err(|_| (PrimaryDemotionPortError::OutcomeUnknown, false))?;
        let mut maint = slot
            .ordinary_mut()
            .map_err(|_| (PrimaryDemotionPortError::OutcomeUnknown, false))?;
        match maint.apply_demotion_to_attached_follower(
            expected_handoff,
            new_lineage,
            new_follower_hold_id,
            &receipt_bytes,
        ) {
            Ok(pt) => maint
                .read_store_instance_id()
                .map(|store_instance| (pt, store_instance))
                .map_err(|_| (PrimaryDemotionPortError::OutcomeUnknown, true)),
            Err(_) => {
                // Only clear the attachment intent if the store definitively
                // did not commit the follower attachment.
                let committed = !matches!(maint.read_attached_follower_history_state(), Ok(None));
                Err((PrimaryDemotionPortError::OutcomeUnknown, committed))
            }
        }
    })
    .await
    .map_err(|_| (PrimaryDemotionPortError::OutcomeUnknown, true))
    .and_then(|r| r);

    let (anchor_point, store_instance) = match anchor_res {
        Ok((pt, store_instance)) if pt == expected_anchor => (pt, store_instance),
        Ok(_) => {
            completion.complete(Err(PrimaryDemotionPortError::OutcomeUnknown));
            return Err(DaemonError::MaintenanceDriver);
        }
        Err((err, committed)) => {
            if !committed {
                let _ = remove_attachment_intent(
                    database_snapshot.database_path(),
                    database_snapshot.alias(),
                );
            }
            completion.complete(Err(err));
            return Err(DaemonError::MaintenanceDriver);
        }
    };
    let persisted_role = persisted_role.with_demoted_from(DemotedFromEvidenceV1::from_points(
        &request,
        expected_handoff,
        anchor_point,
    ));

    if persist_role_state(
        database_snapshot.database_path(),
        database_snapshot.alias(),
        store_instance,
        &persisted_role,
    )
    .is_err()
    {
        completion.complete(Err(PrimaryDemotionPortError::OutcomeUnknown));
        return Err(DaemonError::MaintenanceDriver);
    }
    let _ = remove_attachment_intent(database_snapshot.database_path(), database_snapshot.alias());
    drop(demotion_custody);

    if let Some(db_mut) = config
        .databases_mut()
        .iter_mut()
        .find(|db| db.alias() == &db_alias)
    {
        db_mut.set_follower_override(Some(source_cfg));
    }
    let any_follower = config.databases().iter().any(|db| db.follower().is_some());
    config.set_mode_override(if any_follower {
        crate::config::ServerMode::Follower
    } else {
        crate::config::ServerMode::Primary
    });

    let Some(updated_db) = config.databases().iter().find(|db| db.alias() == &db_alias) else {
        completion.complete(Err(PrimaryDemotionPortError::OutcomeUnknown));
        return Err(DaemonError::MaintenanceDriver);
    };

    let (promotion, promotion_receiver) = PromotionController::channel();
    let (follower_init, follower_activator, follower_issuer) =
        RiffDbService::begin_initialization();
    let follower_routing = RuntimeRoutingState::new();
    let follower_lifecycle = Arc::new(ProductionLifecycleRoute::new_with_maintenance(
        follower_init,
        follower_issuer,
        follower_routing.clone(),
        generation.maintenance_lifecycle.clone(),
    ));
    let started_follower = match follower::start_online(
        config,
        updated_db,
        prepared.startup_inputs,
        prepared.digest_keys,
        &prepared.clocks,
        follower_activator,
        follower_lifecycle.clone(),
        promotion.clone(),
        maintenance.storage(),
        follower::OnlineStartRetry::BoundedPeerRetry(Duration::from_secs(30)),
    )
    .await
    {
        Ok(f) => f,
        Err(_) => {
            completion.complete(Err(PrimaryDemotionPortError::OutcomeUnknown));
            return Err(DaemonError::MaintenanceDriver);
        }
    };

    generation.follower = Some(started_follower);
    generation._promotion = Some(promotion);
    generation.promotion_receiver = Some(promotion_receiver);
    generation.lifecycle = follower_lifecycle;
    generation.routing = follower_routing;

    if let Some(hosted) = hosted_mcp
        && let Some(deps) = generation.hosted_mcp_dependencies()
        && hosted.replace(&db_alias, deps).is_err()
    {
        completion.complete(Err(PrimaryDemotionPortError::OutcomeUnknown));
        return Err(DaemonError::MaintenanceDriver);
    }
    if let Some(hosted) = hosted_http
        && let Some(deps) = generation.hosted_http_dependencies()
        && hosted.replace(&db_alias, deps).is_err()
    {
        completion.complete(Err(PrimaryDemotionPortError::OutcomeUnknown));
        return Err(DaemonError::MaintenanceDriver);
    }
    if routes.replace(&db_alias, generation.grpc_route()).is_err() {
        completion.complete(Err(PrimaryDemotionPortError::OutcomeUnknown));
        return Err(DaemonError::MaintenanceDriver);
    }

    let receipt = DemotedPrimaryReceipt::new(
        request.fence_operation_id(),
        request.target(),
        request.generation(),
        anchor_point,
        Some(new_leadership_epoch),
        true,
    );
    completion.complete(Ok(DemotePrimaryToFollowerResult::Applied(receipt)));
    Ok(true)
}

/// Executes Phase 2 (`CompleteAttachment`) on a single-DB `ReadyGeneration` (`run_server`),
/// attaches as an online follower behind `cutover_route`, and supervises the follower until
/// process shutdown or subsequent promotion back into `ReadyGeneration`.
#[allow(clippy::too_many_arguments)]
pub(super) async fn complete_single_db_demotion_and_supervise(
    config: &ServerConfig,
    started_at: riffdb_types::Timestamp,
    graph: RunningProductionGraph,
    cutover_route: &Arc<CutoverHoldRoute>,
    mut transport: HostedGrpc,
    hosted_mcp: &mut Option<HostedMcp>,
    mut hosted_http: Option<HostedHttp>,
    shutdown: &mut Option<ShutdownReceiver>,
    stdin_thread: &mut Option<JoinHandle<()>>,
    process_signal: &mut ProductionShutdownSignal,
    maintenance_lifecycle: &Arc<MaintenanceLifecycle>,
    maintenance: &MaintenanceController,
    trigger: DemotionTrigger,
) -> Result<ReadyProcessCompletion, DaemonError> {
    let DemotionTrigger {
        submission,
        completion,
    } = trigger;
    let (request, _request_id, _principal, _ingress, admission) = submission.into_parts();
    match admission {
        PrimaryDemotionAdmission::Denied => {
            completion.complete(Err(PrimaryDemotionPortError::AuthorizationDenied));
            return Err(DaemonError::MaintenanceDriver);
        }
        PrimaryDemotionAdmission::Unavailable => {
            completion.complete(Err(PrimaryDemotionPortError::Unavailable));
            return Err(DaemonError::MaintenanceDriver);
        }
        PrimaryDemotionAdmission::Authorized(_) => {}
    }

    let DemotePrimaryPhase::CompleteAttachment {
        new_follower_hold_id,
        new_leadership_epoch,
        handoff_promotion_receipt,
        ..
    } = request.phase().clone()
    else {
        completion.complete(Err(PrimaryDemotionPortError::Unavailable));
        return Err(DaemonError::MaintenanceDriver);
    };

    let mut follower_config = config.clone();
    let database_snapshot = follower_config.databases()[0].clone();
    let (source_cfg, persisted_role) =
        match resolve_attachment_source_config(&database_snapshot, &request) {
            Ok(v) => v,
            Err(err) => {
                completion.complete(Err(err));
                // Keep running the current primary generation if attachment args were invalid!
                let routing = graph.active_generation_routes().lifecycle.runtime_routing();
                let (demotion, demotion_receiver) =
                    crate::demotion_admission::DemotionController::channel();
                return Ok(ReadyProcessCompletion::NextGeneration(Box::new(
                    ReadyGeneration {
                        graph,
                        routing,
                        cutover_route: cutover_route.clone(),
                        transport,
                        hosted_mcp: hosted_mcp.take(),
                        hosted_http,
                        demotion: Some(demotion),
                        demotion_receiver: Some(demotion_receiver),
                    },
                )));
            }
        };

    let local_history = match graph.shared_read_ports().read_current_history_state_v3() {
        Ok(state) => state,
        Err(_) => {
            completion.complete(Err(PrimaryDemotionPortError::Unavailable));
            return Err(DaemonError::MaintenanceDriver);
        }
    };
    let expected_handoff = local_history.tail();

    let keep_primary_generation =
        |graph: RunningProductionGraph,
         cutover_route: &Arc<CutoverHoldRoute>,
         transport: HostedGrpc,
         hosted_mcp: &mut Option<HostedMcp>,
         hosted_http: Option<HostedHttp>| {
            let routing = graph.active_generation_routes().lifecycle.runtime_routing();
            let (demotion, demotion_receiver) =
                crate::demotion_admission::DemotionController::channel();
            Ok(ReadyProcessCompletion::NextGeneration(Box::new(
                ReadyGeneration {
                    graph,
                    routing,
                    cutover_route: cutover_route.clone(),
                    transport,
                    hosted_mcp: hosted_mcp.take(),
                    hosted_http,
                    demotion: Some(demotion),
                    demotion_receiver: Some(demotion_receiver),
                },
            )))
        };

    let (promotion_handoff_point, expected_anchor) =
        match validate_phase1_standby_and_promotion_receipt(
            &database_snapshot,
            &request,
            expected_handoff,
            new_leadership_epoch,
            &handoff_promotion_receipt,
        ) {
            Ok(points) => points,
            Err(err) => {
                completion.complete(Err(err));
                return keep_primary_generation(
                    graph,
                    cutover_route,
                    transport,
                    hosted_mcp,
                    hosted_http,
                );
            }
        };
    if let Err(err) = verify_post_handoff_receipts_are_hold_or_fence_only(
        &graph.shared_read_ports(),
        local_history.lineage(),
        promotion_handoff_point,
        expected_handoff,
    ) {
        completion.complete(Err(err));
        return keep_primary_generation(graph, cutover_route, transport, hosted_mcp, hosted_http);
    }
    if let Err(err) = verify_successor_attachment_proof(&source_cfg, expected_anchor).await {
        completion.complete(Err(err));
        return keep_primary_generation(graph, cutover_route, transport, hosted_mcp, hosted_http);
    }

    let prepared = match GenerationInputs::load(&follower_config) {
        Ok(p) => p,
        Err(err) => {
            completion.complete(Err(PrimaryDemotionPortError::Unavailable));
            return Err(err);
        }
    };

    let attachment_intent = build_attachment_intent(
        &persisted_role,
        &request,
        expected_handoff,
        expected_anchor,
        &handoff_promotion_receipt,
    );

    let Ok(demotion_custody) = maintenance
        .storage()
        .acquire_custody_async(riffdb_service::MaintenanceBusyV1::demotion(
            request.fence_operation_id(),
        ))
        .await
    else {
        completion.complete(Err(PrimaryDemotionPortError::Unavailable));
        return Err(DaemonError::MaintenanceDriver);
    };

    cutover_route.gate().begin_hold();
    cutover_route.gate().wait_for_in_flight_drain().await;
    let _ = cutover_route.clear_active_for_swap();
    graph.notify_replication_unavailable();
    let _ = graph.begin_transport_shutdown();
    if let Err(err) = graph
        .shutdown_for_maintenance(&MaintenanceRecoveryController::disabled())
        .await
    {
        cutover_route.stop();
        completion.complete(Err(PrimaryDemotionPortError::OutcomeUnknown));
        return Err(DaemonError::GraphShutdown(err));
    }

    if persist_attachment_intent(
        database_snapshot.database_path(),
        database_snapshot.alias(),
        &attachment_intent,
    )
    .is_err()
    {
        cutover_route.stop();
        completion.complete(Err(PrimaryDemotionPortError::Unavailable));
        return Err(DaemonError::MaintenanceDriver);
    }

    let owner = maintenance.storage();
    let new_lineage = source_cfg.lineage;
    let anchor_res = riffdb_commit::seam_ports::spawn_blocking(move || {
        let mut slot = owner
            .write()
            .map_err(|_| (PrimaryDemotionPortError::OutcomeUnknown, false))?;
        let mut maint = slot
            .ordinary_mut()
            .map_err(|_| (PrimaryDemotionPortError::OutcomeUnknown, false))?;
        match maint.apply_demotion_to_attached_follower(
            expected_handoff,
            new_lineage,
            new_follower_hold_id,
            &handoff_promotion_receipt,
        ) {
            Ok(pt) => maint
                .read_store_instance_id()
                .map(|store_instance| (pt, store_instance))
                .map_err(|_| (PrimaryDemotionPortError::OutcomeUnknown, true)),
            Err(_) => {
                let committed = !matches!(maint.read_attached_follower_history_state(), Ok(None));
                Err((PrimaryDemotionPortError::OutcomeUnknown, committed))
            }
        }
    })
    .await
    .map_err(|_| (PrimaryDemotionPortError::OutcomeUnknown, true))
    .and_then(|r| r);

    let (anchor_point, store_instance) = match anchor_res {
        Ok((pt, store_instance)) if pt == expected_anchor => (pt, store_instance),
        Ok(_) => {
            cutover_route.stop();
            completion.complete(Err(PrimaryDemotionPortError::OutcomeUnknown));
            return Err(DaemonError::MaintenanceDriver);
        }
        Err((err, committed)) => {
            if !committed {
                let _ = remove_attachment_intent(
                    database_snapshot.database_path(),
                    database_snapshot.alias(),
                );
            }
            cutover_route.stop();
            completion.complete(Err(err));
            return Err(DaemonError::MaintenanceDriver);
        }
    };
    let persisted_role = persisted_role.with_demoted_from(DemotedFromEvidenceV1::from_points(
        &request,
        expected_handoff,
        anchor_point,
    ));

    if persist_role_state(
        database_snapshot.database_path(),
        database_snapshot.alias(),
        store_instance,
        &persisted_role,
    )
    .is_err()
    {
        cutover_route.stop();
        completion.complete(Err(PrimaryDemotionPortError::OutcomeUnknown));
        return Err(DaemonError::MaintenanceDriver);
    }
    let _ = remove_attachment_intent(database_snapshot.database_path(), database_snapshot.alias());
    drop(demotion_custody);

    follower_config.databases_mut()[0].set_follower_override(Some(source_cfg));
    follower_config.set_mode_override(crate::config::ServerMode::Follower);

    let (promotion, mut promotion_receiver) = PromotionController::channel();
    let (follower_init, follower_activator, follower_issuer) =
        RiffDbService::begin_initialization();
    let follower_routing = RuntimeRoutingState::new();
    let follower_lifecycle = Arc::new(ProductionLifecycleRoute::new_with_maintenance(
        follower_init,
        follower_issuer,
        follower_routing.clone(),
        Arc::clone(maintenance_lifecycle),
    ));

    let started_follower = match follower::start_online(
        &follower_config,
        &follower_config.databases()[0],
        prepared.startup_inputs,
        prepared.digest_keys,
        &prepared.clocks,
        follower_activator,
        follower_lifecycle.clone(),
        promotion.clone(),
        maintenance.storage(),
        follower::OnlineStartRetry::BoundedPeerRetry(Duration::from_secs(30)),
    )
    .await
    {
        Ok(f) => f,
        Err(err) => {
            cutover_route.stop();
            completion.complete(Err(PrimaryDemotionPortError::OutcomeUnknown));
            return Err(err);
        }
    };

    cutover_route.install_and_release(started_follower.active_generation_routes());

    let receipt = DemotedPrimaryReceipt::new(
        request.fence_operation_id(),
        request.target(),
        request.generation(),
        anchor_point,
        Some(new_leadership_epoch),
        true,
    );
    completion.complete(Ok(DemotePrimaryToFollowerResult::Applied(receipt)));

    let alias = follower_config.databases()[0].alias().clone();
    let route_for_dummy: Arc<dyn GrpcLifecycleRoute> = follower_lifecycle.clone();
    let dummy_routes = GrpcDatabaseRoutes::new(vec![(alias.clone(), route_for_dummy)])
        .map_err(|_| DaemonError::GrpcConfiguration)?;
    let mut single_slot = vec![MultiDatabaseGraph {
        alias,
        graph: None,
        follower: Some(started_follower),
        lifecycle: follower_lifecycle,
        routing: follower_routing,
        maintenance_lifecycle: Arc::clone(maintenance_lifecycle),
        maintenance: Some(maintenance.clone()),
        maintenance_receiver: None,
        generation: 1,
        _promotion: Some(promotion),
        promotion_receiver: None,
        _demotion: None,
        demotion_receiver: None,
        hibernatable: None,
        cutover_route: None,
        idle_hibernate: None,
        deprovisioned: false,
        follower_restart_in_flight: false,
    }];

    loop {
        tokio::select! {
            biased;
            signal = process_signal.received() => {
                signal.map_err(DaemonError::ShutdownSignal)?;
                break;
            }
            input = wait_for_shutdown_input(shutdown) => {
                match input {
                    Some(ReadyProcessTrigger::Command) => break,
                    Some(ReadyProcessTrigger::ShutdownInputFailure) => {
                        return Err(DaemonError::ShutdownInput);
                    }
                    None => continue,
                    Some(_) => return Err(DaemonError::ShutdownInput),
                }
            }
            completion = transport.completed() => {
                completion?;
                cutover_route.stop();
                if let Some(slot) = single_slot.pop() {
                    let _ = slot.shutdown().await;
                }
                return Err(DaemonError::TransportEnded);
            }
            mcp_done = wait_for_hosted_mcp(hosted_mcp) => {
                mcp_done.map_err(DaemonError::McpStop)?;
                cutover_route.stop();
                if let Some(slot) = single_slot.pop() {
                    let _ = slot.shutdown().await;
                }
                return Err(DaemonError::McpTransportEnded);
            }
            http_done = wait_for_hosted_http(&mut hosted_http) => {
                http_done.map_err(DaemonError::HttpStop)?;
                cutover_route.stop();
                if let Some(slot) = single_slot.pop() {
                    let _ = slot.shutdown().await;
                }
                return Err(DaemonError::HttpTransportEnded);
            }
            maybe_promo = promotion_receiver.recv() => {
                let Some(promo_trigger) = maybe_promo else {
                    continue;
                };
                cutover_route.gate().begin_hold();
                cutover_route.gate().wait_for_in_flight_drain().await;
                let _ = cutover_route.clear_active_for_swap();
                let promo_res = promotion::run(
                    &follower_config,
                    started_at,
                    0,
                    promo_trigger,
                    &dummy_routes,
                    &None,
                    &None,
                    &mut single_slot,
                    // This path has no fixture recovery controller to consult.
                    &crate::maintenance_recovery_controller::MaintenanceRecoveryController::disabled(),
                )
                .await;
                match promo_res {
                    Ok(true) => {
                        let next_graph = single_slot[0]
                            .graph
                            .take()
                            .ok_or(DaemonError::MaintenanceDriver)?;
                        cutover_route.install_and_release(next_graph.active_generation_routes());
                        let next_routing = single_slot[0].routing.clone();
                        let next_demotion = single_slot[0]._demotion.take();
                        let next_demotion_rx = single_slot[0].demotion_receiver.take();
                        return Ok(ReadyProcessCompletion::NextGeneration(Box::new(
                            ReadyGeneration {
                                graph: next_graph,
                                routing: next_routing,
                                cutover_route: cutover_route.clone(),
                                transport,
                                hosted_mcp: hosted_mcp.take(),
                                hosted_http,
                                demotion: next_demotion,
                                demotion_receiver: next_demotion_rx,
                            },
                        )));
                    }
                    Ok(false) => {
                        // A designation promotion that failed closed after
                        // taking the follower offline restarted it with a
                        // new promotion owner (ADR-0405 decision 3); later
                        // triggers reach that owner's receiver.
                        if let Some(restored) = single_slot[0].promotion_receiver.take() {
                            promotion_receiver = restored;
                        }
                        if let Some(f) = single_slot[0].follower.as_ref() {
                            cutover_route.install_and_release(f.active_generation_routes());
                        } else {
                            cutover_route.stop();
                            return Err(DaemonError::MaintenanceDriver);
                        }
                    }
                    Err(err) => {
                        cutover_route.stop();
                        return Err(err);
                    }
                }
            }
        }
    }

    drop(stdin_thread.take());
    if let Some(mcp) = hosted_mcp.as_mut() {
        mcp.begin_shutdown();
    }
    if let Some(http) = hosted_http.as_mut() {
        http.begin_shutdown();
    }
    cutover_route.stop();
    transport.drain_after_signal().await?;
    if let Some(mut mcp) = hosted_mcp.take() {
        mcp.drain_after_signal()
            .await
            .map_err(DaemonError::McpStop)?;
    }
    if let Some(mut http) = hosted_http.take() {
        http.drain_after_signal()
            .await
            .map_err(DaemonError::HttpStop)?;
    }
    if let Some(slot) = single_slot.pop() {
        slot.shutdown().await?;
    }
    Ok(ReadyProcessCompletion::Stopped)
}

#[cfg(test)]
mod voter_matching_tests {
    use super::*;

    #[test]
    fn switchover_phase2_matches_formatted_voter_entries_and_rejects_mismatches() {
        let target_hold_bytes = [0x11_u8; 16];
        let target_hold = riffdb_storage_api::ReplicationSourceHoldIdV1::new(target_hold_bytes)
            .expect("nonzero hold id");
        let target_hold_hex = format_hex(&target_hold_bytes);
        let other_hold_hex = format_hex(&[0x22_u8; 16]);
        let voters = vec![
            format!("{other_hold_hex}@https://198.51.100.2:7443#standby-b.example.com"),
            format!("{target_hold_hex}@https://198.51.100.1:7443#standby-a.example.com"),
        ];

        assert_eq!(
            voter_matches_successor_attachment(
                &voters,
                target_hold,
                "https://198.51.100.1:7443",
                "standby-a.example.com",
            ),
            Ok(true)
        );
        assert_eq!(
            voter_matches_successor_attachment(
                &voters,
                target_hold,
                "https://198.51.100.9:7443",
                "standby-a.example.com",
            ),
            Ok(false)
        );
        assert_eq!(
            voter_matches_successor_attachment(
                &voters,
                target_hold,
                "https://198.51.100.1:7443",
                "wrong.example.com",
            ),
            Ok(false)
        );
        let other_hold =
            riffdb_storage_api::ReplicationSourceHoldIdV1::new([0x44_u8; 16]).expect("other hold");
        assert_eq!(
            voter_matches_successor_attachment(
                &voters,
                other_hold,
                "https://198.51.100.1:7443",
                "standby-a.example.com",
            ),
            Ok(false)
        );

        // Entries formatted as `<hold>@https://host:port` without `#server_name`
        // match the endpoint authority's implicit TLS server identity, while
        // bare `<hold>` entries still fail closed.
        let implicit_hold_bytes = [0x33_u8; 16];
        let implicit_hold = riffdb_storage_api::ReplicationSourceHoldIdV1::new(implicit_hold_bytes)
            .expect("nonzero hold");
        let implicit_hold_hex = format_hex(&implicit_hold_bytes);
        let implicit_voters = vec![
            format!("{implicit_hold_hex}@https://standby-c.example.com:7443"),
            other_hold_hex,
        ];
        assert_eq!(
            voter_matches_successor_attachment(
                &implicit_voters,
                implicit_hold,
                "https://standby-c.example.com:7443",
                "standby-c.example.com",
            ),
            Ok(true)
        );
        assert_eq!(
            voter_matches_successor_attachment(
                &implicit_voters,
                implicit_hold,
                "https://standby-c.example.com:7443",
                "wrong.example.com",
            ),
            Ok(false)
        );
        let bare_hold =
            riffdb_storage_api::ReplicationSourceHoldIdV1::new([0x22_u8; 16]).expect("bare hold");
        assert_eq!(
            voter_matches_successor_attachment(
                &implicit_voters,
                bare_hold,
                "https://standby-c.example.com:7443",
                "standby-c.example.com",
            ),
            Ok(false)
        );
    }
}
