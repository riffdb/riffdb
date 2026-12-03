//! Boot recovery of a control-plane designation promotion (ADR-0405
//! decision 6). It runs before the graph binds the control plane, so the
//! node serves no frontier report until it returns, and it reads no control
//! store: the frozen record and receipt are checked against themselves and
//! the store.
use super::*;
use riffdb_storage_api::{
    ReplicationPromotionFailureV1 as Failure, ReplicationPromotionPhaseV1 as Phase,
    ReplicationPromotionReceiptV1 as Receipt, ReplicationPromotionStepV1 as Step,
};
use riffdb_types::ServiceIngressKindV1;

/// Whether one attempt's own facts say "designation": the designation
/// convention (ADR-0405 decision 2) and a selection, which states it by being
/// a designation. Its principal and a committed record's ingress must then
/// agree with each other: the fixed `riffdb-control-plane` service principal
/// with the `ControlPlane` ingress, or an operator's `cluster promote` with
/// `Grpc` (ADR-0387 Amendment 3 item 6); an operator attempt that is not a
/// designation names neither the control-plane principal nor its ingress,
/// and no attempt names the reserved actor id under another kind.
/// Anything partial is refused.
pub(super) fn classify(
    receipt: &Receipt,
    ingress: Option<ServiceIngressKindV1>,
) -> Result<bool, DaemonError> {
    use super::super::promotion::designated::{is_control_plane_principal, names_control_plane};
    let convention = receipt.request().is_designation();
    let control_plane = is_control_plane_principal(receipt.principal());
    // The reserved actor id under another kind is neither the control
    // plane's principal nor an operator's.
    if names_control_plane(receipt.principal()) && !control_plane {
        return Err(DaemonError::MaintenanceDriver);
    }
    let selected = receipt.selection().map(|s| s.is_designated());
    if selected.is_some_and(|selected| selected != convention) {
        return Err(DaemonError::MaintenanceDriver);
    }
    let expected = if convention {
        super::super::promotion::designated::designation_ingress(receipt.principal())
    } else if control_plane {
        return Err(DaemonError::MaintenanceDriver);
    } else {
        // An operator attempt is recorded under its own transport, never the
        // control plane's.
        if ingress == Some(ServiceIngressKindV1::ControlPlane) {
            return Err(DaemonError::MaintenanceDriver);
        }
        return Ok(false);
    };
    if ingress.is_some_and(|ingress| ingress != expected) {
        return Err(DaemonError::MaintenanceDriver);
    }
    Ok(true)
}

/// Whether a promotion's source lineage and hold belong to this node's
/// configured source. An operator attempt names the configured lineage
/// exactly. A designation names its store's own lineage at the
/// designation's anchor, which an epoch step (ADR-0403, CPC-027) may have
/// carried above the configured epoch within the same incarnation: the
/// database, incarnation, catalog and hold must still match and the epoch
/// may not fall below the configured one. The configured lineage is where
/// the follower was bootstrapped, not where its store is now; the cutover
/// itself refuses a store whose tail is not the designation's anchor.
pub(super) fn names_source(
    source: &crate::config::FollowerSourceConfig,
    lineage: riffdb_storage_api::ChangelogLineageV3,
    hold: riffdb_types::ReplicationSourceHoldIdV1,
    designated: bool,
) -> bool {
    let configured = source.lineage;
    if !designated {
        return lineage == configured && hold == source.hold;
    }
    lineage.database_id() == configured.database_id()
        && lineage.history_incarnation() == configured.history_incarnation()
        && lineage.catalog_digest() == configured.catalog_digest()
        && lineage.leadership_epoch() >= configured.leadership_epoch()
        && hold == source.hold
}

/// [`names_source`] for a pending request's audited target, which carries
/// no catalog digest.
pub(super) fn targets_source(
    source: &crate::config::FollowerSourceConfig,
    request: riffdb_storage_api::ReplicationPromotionRequestV1,
    designated: bool,
) -> bool {
    let target = request.target();
    let configured = source.lineage;
    let epoch = if designated {
        target.leadership_epoch() >= configured.leadership_epoch()
    } else {
        target.leadership_epoch() == configured.leadership_epoch()
    };
    target.database_id() == configured.database_id()
        && target.history_incarnation() == configured.history_incarnation()
        && epoch
        && target.hold_id() == source.hold
}

/// Whether `request`'s pending attempt is the control plane's; every
/// receipt of the request must classify the same way.
pub(super) fn is_control_plane(
    promotions: &riffdb_storage_api::ReplicationPromotionReceiptInventoryV1,
    request: riffdb_storage_api::ReplicationPromotionRequestV1,
) -> Result<bool, DaemonError> {
    let mut kinds = promotions
        .receipts()
        .iter()
        .filter(|receipt| receipt.request() == request)
        .map(|receipt| classify(receipt, None));
    let first = kinds.next().ok_or(DaemonError::MaintenanceDriver)??;
    for kind in kinds {
        if kind? != first {
            return Err(DaemonError::MaintenanceDriver);
        }
    }
    Ok(first)
}

/// Closes an open designation attempt that never reached `CutoverPending`
/// as failed, leaving the attached follower at its anchor for a later term;
/// completes one at or after `CutoverPending` from its frozen selection:
/// the record is derived again from the persisted attempt (so a repeated
/// restart derives the identical record), the cutover refuses a store whose
/// tail is not the anchor, and the promoted store is validated cold.
pub(super) fn recover(
    owner: &mut RedbMaintenanceStorage,
    request: riffdb_storage_api::ReplicationPromotionRequestV1,
    inputs: StartupValidationInputs,
    profile: RedbCommitProfile,
    path: &Path,
    alias: &DatabaseAlias,
) -> Result<Option<CheckedRedbStartup>, DaemonError> {
    let failed = |source| {
        DaemonError::maintenance_startup(source, MaintenanceStartupOrigin::ReceiptReconciliation)
    };
    let inventory = owner.promotion_receipts().map_err(failed)?;
    let mut open = inventory
        .receipts()
        .iter()
        .filter(|receipt| receipt.request() == request && !receipt.is_terminal());
    let (Some(attempt), None) = (open.next().cloned(), open.next()) else {
        return Err(DaemonError::MaintenanceDriver);
    };
    match (attempt.phase(), attempt.selection()) {
        (Phase::CutoverPending, Some(selection)) if selection.is_designated() => {
            complete(owner, attempt, inputs, profile, path, alias).map(Some)
        }
        (Phase::Attempted | Phase::Draining | Phase::Offline, None) => {
            let mut closed = attempt;
            closed
                .advance(Step::FailedClosed(Failure::DrainFailed))
                .map_err(|_| DaemonError::MaintenanceDriver)?;
            owner.persist_promotion_receipt(&closed).map_err(failed)?;
            Ok(None)
        }
        _ => Err(DaemonError::MaintenanceDriver),
    }
}

fn complete(
    owner: &mut RedbMaintenanceStorage,
    attempt: Receipt,
    inputs: StartupValidationInputs,
    profile: RedbCommitProfile,
    path: &Path,
    alias: &DatabaseAlias,
) -> Result<CheckedRedbStartup, DaemonError> {
    let failed = |source| {
        DaemonError::maintenance_startup(source, MaintenanceStartupOrigin::ReceiptReconciliation)
    };
    let timestamp = attempt.timestamp();
    let ingress = super::super::promotion::designated::designation_ingress(attempt.principal());
    let record = owner
        .promotion_record(attempt, timestamp, ingress)
        .map_err(failed)?;
    owner.apply_promotion_cutover(&record).map_err(failed)?;
    let store_instance = super::read_store_instance(owner)?;
    let started = crate::startup::promotion::reconcile_promoted_redb_startup(
        owner,
        &record,
        inputs,
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
        profile,
    )
    .map_err(DaemonError::Startup)?;
    let lineage = record
        .attempt()
        .selection()
        .ok_or(DaemonError::MaintenanceDriver)?
        .published_lineage();
    super::persist_primary_role(path, alias, store_instance, lineage)?;
    crate::startup::promotion::discard_abandoned_follower_migration_stages(
        owner.configured_database_file(),
    );
    Ok(started)
}
