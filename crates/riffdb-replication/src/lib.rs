#![forbid(unsafe_code)]

//! Control-plane consensus for RiffDB replication (ADR-0387).
//!
//! This crate is the only one that depends on OpenRaft, and only its private
//! `raft` module names an OpenRaft path. Raft here carries leadership terms,
//! membership and primary designation only; application transactions,
//! outcomes, events and changelog frames never enter its log (REP-001).
//!
//! The facade below speaks RiffDB types: a [`ControlPlane`] over a
//! [`ControlStorePort`](riffdb_storage_api::control_store::ControlStorePort),
//! a [`ControlMembershipView`], and the admission authority and vote cells of
//! `riffdb-commit` it writes. Its peers are reached through a
//! [`rpc::ControlPeerTransport`] carrying the [`rpc`] values as the
//! [`wire`] messages; WP-983 adds the admission gating.

mod control_plane;
mod designation;
mod membership;
mod raft;
pub mod rpc;
pub mod wire;

pub use control_plane::{
    ControlDesignationAttempt, ControlDesignationRequest, ControlDesignee, ControlMembershipView,
    ControlPlane, ControlPlaneCells, ControlPlaneConfig, ControlPlaneError,
    ControlPromotionInitiator, ControlRollbackCheckOutcome, MAX_CLOCK_RATE_ERROR_PPM,
    MIN_CLOCK_RATE_ERROR_PPM,
};
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub use designation::seam_neg_controls as seam_replication_neg_controls;
pub use designation::{
    ControlRanking, ControlRankingRefusal, ControlReportLineage, automatic_failover,
    automatic_fork_permitted, fork_discards_only_quorum_epochs, rank_reports, report_lineage,
};
pub use membership::{
    ControlMembershipBarrier, ControlMembershipChange, ControlMembershipRefusal,
    ControlPolicyRefusal, ControlPromotionRefusal, NoMembershipBarrier, acknowledgement_in_range,
    policy_well_formed,
};
pub use raft::OfflineMaintenanceGuard;
pub use rpc::{ControlFrontierPosition, ControlPreparedCutoverRank};
