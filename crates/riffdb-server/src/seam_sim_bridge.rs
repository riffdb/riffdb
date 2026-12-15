//! Thin test-fixture bridge exposing production control-plane/data-plane seam
//! entrypoints to the `riffdb-sim` deterministic simulator (ADR-0423 decisions
//! 3 and 5).
//!
//! Only compiled under `feature = "test-fixtures"`. Production release builds
//! never compile or link this module (SIM-008).

use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use riffdb_commit::{ControlAdmission, ControlLeaseClock};
use riffdb_replication::rpc::ControlPeerTransport;
use riffdb_replication::{ControlPlane, ControlPlaneCells, ControlPlaneConfig, ControlPlaneError};
use riffdb_service::ReplicationSourcePort;
use riffdb_storage_api::control_store::ControlStorePort;
use riffdb_storage_api::{
    ChangelogHistoryPointV3, ChangelogHistoryStateV3, DesignationFenceEvidenceV1,
    EpochStepRequestV1, ReplicationSourceHoldIdV1,
};
use riffdb_storage_redb::{RedbBootstrapReceiverRepository, RedbMaintenanceStorage};
use riffdb_types::{DatabaseId, LeadershipEpochV1};

pub use crate::control_plane_host::sim_support::{SimGraphBinding, SimPromoterCallback};

static SKIP_RETIRE_BEFORE_FORK_CROSSING: AtomicBool = AtomicBool::new(false);

/// Arms or disarms the ADR-0423 decision 5 liveness negative control that
/// omits `retire_before_fork_crossing` before advancing across a `Fork` anchor
/// (reproducing the `b8add1e54` bug class).
pub fn set_skip_retire_before_fork_crossing(enabled: bool) {
    SKIP_RETIRE_BEFORE_FORK_CROSSING.store(enabled, Ordering::SeqCst);
}

pub(crate) fn skip_retire_before_fork_crossing() -> bool {
    SKIP_RETIRE_BEFORE_FORK_CROSSING.load(Ordering::SeqCst)
}

/// Outcome of calling production [`crate::daemon::follower::try_cross_fork_anchor`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SimCrossingOutcome {
    /// The anchor was installed cleanly.
    Crossed,
    /// Follower is behind the fork anchor and must rebuild.
    Behind,
    /// Foreign lineage or uncrossable anchor.
    Foreign,
    /// Transient transport/timeout refusal.
    Unavailable,
}

/// Starts a production [`ControlPlane`] inside the active [`crate::seam_node_state::SeamNodeState`]
/// wired to `store`, `clock`, and `transport`.
///
/// # Errors
///
/// Propagates any [`ControlPlaneError`] from [`ControlPlane::start_with_peers`].
pub async fn start_sim_plane(
    store: Arc<dyn ControlStorePort>,
    config: ControlPlaneConfig,
    clock: Arc<dyn ControlLeaseClock>,
    transport: Arc<dyn ControlPeerTransport>,
) -> Result<(Arc<ControlPlane>, ControlPlaneCells), ControlPlaneError> {
    crate::control_plane_host::sim_support::start_sim_plane(store, config, clock, transport).await
}

/// Builds the production [`ControlAdmission`] bound to the active node's
/// control plane at `data_epoch`.
#[must_use]
pub fn admission(data_epoch: Option<LeadershipEpochV1>) -> Option<Arc<ControlAdmission>> {
    crate::control_plane_host::admission(data_epoch)
}

/// Epoch-stepper callback passed into [`bind_sim_graph`].
pub type SimEpochStepper = Arc<
    dyn Fn(EpochStepRequestV1) -> Pin<Box<dyn Future<Output = Option<LeadershipEpochV1>> + Send>>
        + Send
        + Sync,
>;

/// Production `fork_designee_readiness()` refused to serve as fork designee
/// (for example, stale designation view or incomplete registration).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ForkDesigneeUnavailable;

/// Binds a simulated node's data-store history, optional epoch stepper,
/// optional promoter callback, and optional handoff reader into the active
/// node's control-plane host graph.
#[must_use]
pub fn bind_sim_graph(
    history: Arc<dyn Fn() -> Option<ChangelogHistoryStateV3> + Send + Sync>,
    stepper: Option<SimEpochStepper>,
    promoter: Option<SimPromoterCallback>,
    handoff: Option<Arc<dyn Fn() -> Option<ChangelogHistoryPointV3> + Send + Sync>>,
) -> SimGraphBinding {
    crate::control_plane_host::sim_support::bind_sim_graph(history, stepper, promoter, handoff)
}

/// Calls production `control_plane_host::verify_designation`.
#[must_use]
pub fn verify_designation(evidence: &DesignationFenceEvidenceV1, database_id: DatabaseId) -> bool {
    crate::control_plane_host::verify_designation(evidence, database_id).is_ok()
}

/// Calls production `control_plane_host::fork_designee_readiness`.
///
/// # Errors
///
/// Returns [`ForkDesigneeUnavailable`] when the production readiness check
/// refuses to serve (for example, stale designation view or incomplete
/// registration).
pub fn fork_designee_readiness() -> Result<Option<LeadershipEpochV1>, ForkDesigneeUnavailable> {
    crate::control_plane_host::fork_designee_readiness().map_err(|()| ForkDesigneeUnavailable)
}

/// Calls production `control_plane_host::promotion_epoch`.
#[must_use]
pub fn promotion_epoch(source: LeadershipEpochV1) -> Option<LeadershipEpochV1> {
    crate::control_plane_host::promotion_epoch(source).ok()
}

/// Calls production `control_plane_host::depose`.
pub fn depose(epoch: LeadershipEpochV1) {
    crate::control_plane_host::depose(epoch);
}

/// Calls production `control_plane_host::is_deposed`.
#[must_use]
pub fn is_deposed() -> bool {
    crate::control_plane_host::is_deposed()
}

/// Marks `epoch` as registered in the active node's registrar state.
pub fn set_registered_epoch(epoch: u64) {
    crate::control_plane_host::sim_support::set_registered_epoch(epoch);
}

/// Checks whether the production `PlaneRegistrations` authorizes registering
/// `hold` at `epoch`.
#[must_use]
pub fn registrations_authorize(epoch: LeadershipEpochV1, hold: ReplicationSourceHoldIdV1) -> bool {
    crate::control_plane_host::sim_support::registrations_authorize(epoch, hold)
}

/// Checks whether the production `PlaneRegistrations` authorizes hand-off or
/// accepted-loss permission at `epoch`.
#[must_use]
pub fn registrations_authorize_handoff(epoch: LeadershipEpochV1) -> bool {
    crate::control_plane_host::sim_support::registrations_authorize_handoff(epoch)
}

/// Calls the production `daemon_follower::try_cross_fork_anchor` directly over
/// a real [`RedbMaintenanceStorage`] and [`RedbBootstrapReceiverRepository`].
pub async fn try_cross_fork_anchor_sim(
    storage: RedbMaintenanceStorage,
    peer: &dyn ReplicationSourcePort,
    repository: &RedbBootstrapReceiverRepository,
    path: &Path,
) -> SimCrossingOutcome {
    let shared = crate::maintenance_adapter::SharedMaintenanceStorage::from_storage(storage);
    match crate::daemon::follower::try_cross_fork_anchor(&shared, peer, repository, path).await {
        crate::control_plane_host::CrossingOutcome::Crossed => SimCrossingOutcome::Crossed,
        crate::control_plane_host::CrossingOutcome::Behind => SimCrossingOutcome::Behind,
        crate::control_plane_host::CrossingOutcome::Foreign => SimCrossingOutcome::Foreign,
        crate::control_plane_host::CrossingOutcome::Unavailable => SimCrossingOutcome::Unavailable,
    }
}
