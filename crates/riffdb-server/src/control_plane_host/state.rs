//! Per-node control-plane host instance state (ADR-0423 decision 3).
//!
//! Replaces the 22 process-global statics previously defined in
//! `control_plane_host.rs` so multiple simulated nodes can coexist cleanly in
//! one process with zero shared mutable state.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use riffdb_commit::seam_ports::SeamInstant;
use riffdb_replication::{ControlPlane, ControlPlaneCells};
use riffdb_storage_api::control_store::{
    ControlClusterIdV1, ControlNodeIdV1, ControlStoreIdentityV1, ControlStorePort,
};
use riffdb_types::DatabaseAlias;

use super::{
    ControlEndpointProxy, ControlPlaneSettings, EndpointHold, EndpointInstaller, ForkCrossing,
    PlaneRound, PrimaryReleaseProgress, graph,
};

/// All per-node control-plane host state.
pub(crate) struct HostState {
    pub(super) settings: OnceLock<Arc<ControlPlaneSettings>>,
    pub(super) active: OnceLock<ControlClusterIdV1>,
    pub(super) store: Mutex<Option<Arc<dyn ControlStorePort>>>,
    pub(super) cells: Mutex<Option<ControlPlaneCells>>,
    pub(super) initialised: Mutex<bool>,
    pub(super) admission: Mutex<Option<Weak<riffdb_commit::ControlAdmission>>>,
    pub(super) cutover: Mutex<Option<Weak<crate::cutover_hold_gate::CutoverHoldRoute>>>,
    pub(super) switchover_hold_active: AtomicBool,
    pub(super) primary_progress_next_id: AtomicU64,
    pub(super) primary_progress: Mutex<Option<(u64, Arc<PrimaryReleaseProgress>)>>,
    pub(super) gate: Arc<riffdb_commit::ControlReleaseGate>,
    pub(super) running: Mutex<Option<Weak<ControlPlane>>>,
    pub(super) barrier: Mutex<Option<BTreeSet<ControlNodeIdV1>>>,
    pub(super) membership_voter_changes_in_flight: AtomicUsize,
    pub(super) last_cutover_swap_at: Mutex<Option<SeamInstant>>,
    pub(super) fork_crossing: Mutex<ForkCrossing>,
    pub(super) deposed: AtomicBool,
    pub(super) deposed_epoch: AtomicU64,
    pub(super) opened: OnceLock<()>,
    pub(super) rollback_writer: Mutex<
        Option<(
            ControlStoreIdentityV1,
            riffdb_storage_redb::ControlRollbackWriter,
        )>,
    >,
    pub(super) endpoint_proxy: Mutex<Option<Arc<ControlEndpointProxy>>>,
    pub(super) endpoint_hold: Mutex<EndpointHold>,
    pub(super) graph: Arc<graph::GraphCell>,
    pub(super) installer: Mutex<EndpointInstaller>,
    pub(super) started: OnceLock<()>,
}

impl HostState {
    pub(crate) fn new_for(alias: Option<DatabaseAlias>) -> Self {
        Self {
            settings: OnceLock::new(),
            active: OnceLock::new(),
            store: Mutex::new(None),
            cells: Mutex::new(None),
            initialised: Mutex::new(false),
            admission: Mutex::new(None),
            cutover: Mutex::new(None),
            switchover_hold_active: AtomicBool::new(false),
            primary_progress_next_id: AtomicU64::new(1),
            primary_progress: Mutex::new(None),
            gate: riffdb_commit::ControlReleaseGate::new(Arc::new(PlaneRound(alias))),
            running: Mutex::new(None),
            barrier: Mutex::new(None),
            membership_voter_changes_in_flight: AtomicUsize::new(0),
            last_cutover_swap_at: Mutex::new(None),
            fork_crossing: Mutex::new(ForkCrossing::Idle),
            deposed: AtomicBool::new(false),
            deposed_epoch: AtomicU64::new(0),
            opened: OnceLock::new(),
            rollback_writer: Mutex::new(None),
            endpoint_proxy: Mutex::new(None),
            endpoint_hold: Mutex::new(EndpointHold {
                routes: None,
                endpoint: None,
            }),
            graph: Arc::new(graph::GraphCell::default()),
            installer: Mutex::new(EndpointInstaller {
                lifecycle: None,
                running: None,
            }),
            started: OnceLock::new(),
        }
    }
}
