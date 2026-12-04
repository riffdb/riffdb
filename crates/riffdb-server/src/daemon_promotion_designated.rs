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
    let Some(admitted) = admit(config, generation, database, designated)? else {
        let _ = completion.send(false);
        return Ok(false);
    };
    let Admitted {
        mut attempt,
        evidence,
        prepared,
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
            let _ = completion.send(true);
            Ok(true)
        }
        Err(failure) => {
            let uncertain = record_failure(&storage, &mut attempt, failure);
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
    let prepared = GenerationInputs::load(config).map_err(|_| DaemonError::MaintenanceDriver)?;
    let maintenance = generation
        .maintenance
        .as_ref()
        .ok_or(DaemonError::MaintenanceDriver)?
        .clone();
    let (promotion, promotion_receiver) = PromotionController::channel();
    let (initializing, activator, issuer) = RiffDbService::begin_initialization();
    let routing = RuntimeRoutingState::new();
    let lifecycle = Arc::new(ProductionLifecycleRoute::new_with_maintenance(
        initializing,
        issuer,
        routing.clone(),
        generation.maintenance_lifecycle.clone(),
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
    generation.follower = Some(started);
    generation._promotion = Some(promotion);
    generation.promotion_receiver = Some(promotion_receiver);
    generation.lifecycle = lifecycle;
    generation.routing = routing;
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

struct Admitted {
    attempt: Receipt,
    evidence: DesignationFenceEvidenceV1,
    prepared: GenerationInputs,
}

/// Builds the evidence at this follower's durable head, audits the attempt
/// and runs the first decision 3 check. `None` when no attempt starts: no
/// follower, evidence the designation does not describe, or another attempt
/// not yet terminal (decision 6). A failed check fails the audited attempt
/// closed with the follower intact.
fn admit(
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
    take_offline(generation, routes, hosted_mcp, hosted_http, &owner, attempt).await?;
    let path = database.database_path().to_path_buf();
    let inputs = prepared.startup_inputs.clone();
    let (history, state) = tokio::task::spawn_blocking(move || {
        let checked = crate::startup::open_redb_follower_startup(&path, inputs)
            .map_err(|_| Failure::ValidationFailed)?;
        let (history, state, snapshot) = checked
            .applier
            .capture_read_progress_snapshot()
            .map_err(|_| Failure::StorageUnavailable)?;
        drop(snapshot);
        checked.applier.close().map_err(|_| Failure::DrainFailed)?;
        Ok::<_, Failure>((history, state))
    })
    .await
    .map_err(|_| Failure::StorageUnavailable)??;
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
