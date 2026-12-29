//! A new primary's registrations of every member and learner (ADR-0410
//! decision 4 and Amendment 1, CPC-012).
//!
//! Each primary graph under a running control plane runs one registrar. Once
//! the store writes at the epoch of this node's own applied designation, it
//! registers every other member's and learner's membership hold through the
//! coordinator's control-plane registration intent, and only then records
//! the epoch as registered, which opens admission at it. The first round of a
//! designee whose run of designations began with its own `Fork`, including a
//! `Continue` of it after a restart, places each hold at the store's anchor,
//! attached; a hold registered later (a learner added under this primary, or
//! one first seen under a seed's or switchover target's `Continue`) is placed
//! at the tail awaiting its bootstrap, as an operator registration places it. The registration is idempotent by hold
//! id, so a repeated round writes nothing.
//!
//! The intent is built here and nowhere else: no request handler,
//! configuration value, CLI command or public RPC can construct it
//! (`crates/riffdb-server/tests/architecture.rs`).

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use riffdb_commit::{
    ControlAdmission, ControlPlaneExecutor, ControlRegistrationAuthority, ControlRegistrationIntent,
};
use riffdb_storage_api::control_store::{
    ControlDesignationKindV1, ControlDesignationLinkV1, ControlMembershipV1, ControlNodeIdV1,
};
use riffdb_storage_api::{
    ControlRegistrationOutcomeV1, ControlRegistrationPlacementV1, FollowerHoldBudget,
};
use riffdb_types::{LeadershipEpochV1, ReplicationSourceHoldIdV1};

/// The sequence allowance of every control-plane registration: a health
/// signal only, since a control-plane registration carries no expiry.
const REGISTRATION_BUDGET_SEQUENCES: u64 = 1 << 20;

/// How often a registrar rechecks the applied state without a wake-up.
const RECHECK: Duration = Duration::from_millis(100);

/// The registration holds `membership` records for every member and learner
/// other than `me`, in node-id order; bounded by the member limit.
pub(super) fn member_holds(
    membership: &ControlMembershipV1,
    me: ControlNodeIdV1,
) -> BTreeSet<ReplicationSourceHoldIdV1> {
    membership
        .members()
        .iter()
        .filter(|(id, _)| **id != me)
        .filter_map(|(_, record)| record.registration_hold)
        .filter_map(ReplicationSourceHoldIdV1::new)
        .collect()
}

/// The member or learner whose registration hold `membership` records as
/// `hold`.
fn member_of(
    membership: &ControlMembershipV1,
    hold: ReplicationSourceHoldIdV1,
) -> Option<ControlNodeIdV1> {
    membership
        .members()
        .iter()
        .find(|(_, record)| record.registration_hold == Some(*hold.as_bytes()))
        .map(|(id, _)| *id)
}

/// The first designation of `me`'s current run of consecutive designations,
/// the latest last in `chain`, when that run began at an anchor: a `Fork`,
/// after which this node minted the store's incarnation at its promotion
/// anchor, or a switchover `Continue` that follows another node's
/// designation, after which this node continues that node's incarnation
/// from its switchover anchor at `S_handoff` (ADR-0387 Amendment 2 items 3
/// and 6). A later `Fork` of the same run starts a new one. `None` for a run
/// that began with the seed's first designation, or that the bounded chain
/// no longer shows from its start.
pub(super) fn tenure_anchor(
    chain: &[ControlDesignationLinkV1],
    me: ControlNodeIdV1,
) -> Option<ControlDesignationLinkV1> {
    for (index, link) in chain.iter().enumerate().rev() {
        if link.node_id != me {
            return None;
        }
        if link.kind == ControlDesignationKindV1::Fork {
            return Some(*link);
        }
        if index
            .checked_sub(1)
            .and_then(|previous| chain.get(previous))
            .is_some_and(|previous| previous.node_id != me)
        {
            return Some(*link);
        }
    }
    None
}

/// The running plane's authority over its own registrations.
pub(super) struct PlaneRegistrations {
    state: Arc<crate::seam_node_state::DatabaseSeamState>,
}

impl PlaneRegistrations {
    pub(super) fn for_current() -> Self {
        Self {
            state: crate::seam_node_state::current_database(),
        }
    }

    fn running(&self) -> Option<Arc<super::ControlPlane>> {
        self.state
            .control_plane
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .and_then(std::sync::Weak::upgrade)
    }

    fn vote_cell(&self) -> Option<Arc<riffdb_commit::ControlVoteCell>> {
        self.state
            .control_plane
            .cells
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map(|cells| Arc::clone(&cells.vote))
    }
}

impl ControlRegistrationAuthority for PlaneRegistrations {
    /// Amendment 1 decision 2: under the report lock, the latest applied
    /// designation names this node at `epoch`, the vote maps to `epoch`, and
    /// the applied membership records `hold` for another member or learner.
    fn authorizes(&self, epoch: LeadershipEpochV1, hold: ReplicationSourceHoldIdV1) -> bool {
        let (Some(plane), Some(vote)) = (self.running(), self.vote_cell()) else {
            return false;
        };
        let me = plane.node_id();
        vote.under_report_lock(|voted| {
            if voted != Some(epoch) {
                return false;
            }
            let applied = plane.applied();
            applied
                .designation
                .is_some_and(|designation| designation.node_id == me && designation.epoch == epoch)
                && member_holds(&applied.membership, me).contains(&hold)
        })
    }

    /// ADR-0387 Amendment 2 item 1: under the report lock, the latest
    /// applied designation names this node at `epoch` and the vote maps to
    /// `epoch`.
    fn authorizes_handoff(&self, epoch: LeadershipEpochV1) -> bool {
        let (Some(plane), Some(vote)) = (self.running(), self.vote_cell()) else {
            return false;
        };
        let me = plane.node_id();
        vote.under_report_lock(|voted| {
            voted == Some(epoch)
                && plane.applied().designation.is_some_and(|designation| {
                    designation.node_id == me && designation.epoch == epoch
                })
        })
    }

    /// ADR-0387 Amendment 5 item 1: under the report lock, the vote cell
    /// maps to `epoch`, this node leads the term `epoch` maps to with its
    /// newest durable vote in that term, and its latest applied designation
    /// still names it at `epoch`. A report this node seals in a later term
    /// reads its durable vote term first, so it precedes this check, which
    /// then refuses, or follows the revert and states no hand-off.
    fn authorizes_handoff_revert(&self, epoch: LeadershipEpochV1) -> bool {
        let (Some(plane), Some(vote)) = (self.running(), self.vote_cell()) else {
            return false;
        };
        let me = plane.node_id();
        vote.under_report_lock(|voted| {
            voted == Some(epoch)
                && plane.leads_at(epoch)
                && plane.applied().designation.is_some_and(|designation| {
                    designation.node_id == me && designation.epoch == epoch
                })
        })
    }

    fn is_member_hold(&self, hold: ReplicationSourceHoldIdV1) -> bool {
        self.running().is_some_and(|plane| {
            plane
                .applied()
                .membership
                .members()
                .values()
                .any(|record| record.registration_hold == Some(*hold.as_bytes()))
        })
    }
}

/// What this process's registrar has confirmed: every hold it found
/// registered at `epoch`.
#[derive(Default)]
struct Confirmed {
    epoch: Option<LeadershipEpochV1>,
    holds: BTreeSet<ReplicationSourceHoldIdV1>,
}

/// Per-node registrar confirmation and wake state.
pub(crate) struct State {
    confirmed: Mutex<Confirmed>,
    wake: tokio::sync::Notify,
    round: tokio::sync::watch::Sender<u64>,
    registered_epoch: std::sync::atomic::AtomicU64,
}

impl State {
    pub(crate) fn new() -> Self {
        Self {
            confirmed: Mutex::new(Confirmed {
                epoch: None,
                holds: BTreeSet::new(),
            }),
            wake: tokio::sync::Notify::new(),
            round: tokio::sync::watch::channel(0).0,
            registered_epoch: std::sync::atomic::AtomicU64::new(0),
        }
    }
}

/// Whether this node's registrar has registered every member and learner
/// at `epoch` (ADR-0410 decision 4), as a `Fork` designee's readiness
/// requires (Amendment 5 decision 1).
pub(crate) fn registered_at(epoch: LeadershipEpochV1) -> bool {
    crate::seam_node_state::current_database()
        .registrations
        .registered_epoch
        .load(std::sync::atomic::Ordering::SeqCst)
        == epoch.get()
}

#[cfg(feature = "test-fixtures")]
pub(crate) fn set_registered_epoch_for_sim(epoch: u64) {
    crate::seam_node_state::current_database()
        .registrations
        .registered_epoch
        .store(epoch, std::sync::atomic::Ordering::SeqCst);
}

/// Waits, at most `timeout`, until the registrar has registered `hold` at
/// this node's current epoch. Wakes it first.
pub(crate) async fn registered(hold: ReplicationSourceHoldIdV1, timeout: Duration) -> bool {
    let state = crate::seam_node_state::current_database();
    let mut rounds = state.registrations.round.subscribe();
    state.registrations.wake.notify_one();
    riffdb_commit::seam_ports::timeout(timeout, async move {
        loop {
            if state
                .registrations
                .confirmed
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .holds
                .contains(&hold)
            {
                return true;
            }
            if rounds.changed().await.is_err() {
                return false;
            }
        }
    })
    .await
    .unwrap_or(false)
}

/// One primary graph's registrar: its coordinator and its admission.
pub(crate) struct Registrar {
    pub(crate) executor: ControlPlaneExecutor,
    pub(crate) admission: Arc<ControlAdmission>,
}

/// Runs `registrar` until its graph's binding drops the task.
pub(super) async fn run(registrar: Registrar) {
    let state = crate::seam_node_state::current_database();
    loop {
        round(&registrar).await;
        state
            .registrations
            .round
            .send_modify(|round| *round = round.wrapping_add(1));
        let _woken =
            riffdb_commit::seam_ports::timeout(RECHECK, state.registrations.wake.notified()).await;
    }
}

/// One round: registers every unconfirmed member hold at this node's
/// designated epoch, once the store writes at it, and opens admission at it
/// when every hold is registered.
async fn round(registrar: &Registrar) {
    let Some(plane) = super::running() else {
        return;
    };
    let me = plane.node_id();
    let applied = plane.applied();
    let Some(designation) = applied
        .designation
        .filter(|designation| designation.node_id == me)
    else {
        return;
    };
    let epoch = designation.epoch;
    if registrar.admission.data_epoch() != Some(epoch) {
        return;
    }
    let first = registrar.admission.registered_epoch() != Some(epoch);
    #[cfg(feature = "test-fixtures")]
    if super::fixture::registration_held() {
        return;
    }
    let pending = {
        let state = crate::seam_node_state::current_database();
        let mut confirmed = state
            .registrations
            .confirmed
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if confirmed.epoch != Some(epoch) {
            *confirmed = Confirmed {
                epoch: Some(epoch),
                holds: BTreeSet::new(),
            };
        }
        member_holds(&applied.membership, me)
            .into_iter()
            .filter(|hold| !confirmed.holds.contains(hold))
            .collect::<Vec<_>>()
    };
    // The first round of a designee whose own `Fork` started this tenure
    // holds every member at its anchor: each was a member of the history
    // before it, which it resumes from there. That includes a `Continue` of
    // the same designee after a restart that ended its `Fork` round early:
    // an epoch step moves no anchor (ADR-0403 decision 10).
    let placement = if first && tenure_anchor(&applied.designation_chain, me).is_some() {
        ControlRegistrationPlacementV1::Anchor
    } else {
        ControlRegistrationPlacementV1::Bootstrap
    };
    let Some(budget) = FollowerHoldBudget::new(REGISTRATION_BUDGET_SEQUENCES) else {
        return;
    };
    let mut complete = true;
    for hold in pending {
        let registered = register(registrar, hold, placement, budget).await;
        match &registered {
            Some(
                ControlRegistrationOutcomeV1::Registered(_)
                | ControlRegistrationOutcomeV1::AlreadyRegistered,
            ) => {
                let state = crate::seam_node_state::current_database();
                let mut confirmed = state
                    .registrations
                    .confirmed
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if confirmed.epoch == Some(epoch) {
                    confirmed.holds.insert(hold);
                }
            }
            Some(ControlRegistrationOutcomeV1::Refused(reason)) => {
                complete = false;
                // A stalled learner names its cause (`RDB-LOG-0312`).
                if let Some(node) = member_of(&applied.membership, hold) {
                    crate::member_registration_log::refused(node.get(), *reason);
                }
            }
            None => complete = false,
        }
        #[cfg(feature = "test-fixtures")]
        super::fixture::observe(&format!(
            "registration\t{}\t{}",
            epoch.get(),
            match &registered {
                Some(ControlRegistrationOutcomeV1::Registered(_)) => "registered",
                Some(ControlRegistrationOutcomeV1::AlreadyRegistered) => "already",
                Some(ControlRegistrationOutcomeV1::Refused(_)) => "refused",
                None => "unavailable",
            }
        ));
    }
    if complete && first {
        registrar.admission.mark_registered(epoch);
        crate::seam_node_state::current_database()
            .registrations
            .registered_epoch
            .store(epoch.get(), std::sync::atomic::Ordering::SeqCst);
        #[cfg(feature = "test-fixtures")]
        super::fixture::observe(&format!("registered\t{}", epoch.get()));
    }
}

/// Commits one registration through the coordinator; `None` when it could
/// not be submitted or its outcome is unknown.
async fn register(
    registrar: &Registrar,
    hold: ReplicationSourceHoldIdV1,
    placement: ControlRegistrationPlacementV1,
    budget: FollowerHoldBudget,
) -> Option<ControlRegistrationOutcomeV1> {
    let receipt = registrar
        .executor
        .reserve_capacity()
        .await
        .ok()?
        .submit_control_registration(ControlRegistrationIntent::new(hold, placement, budget))
        .ok()?;
    receipt.completion().await.ok()
}

#[cfg(test)]
mod tests {
    use super::tenure_anchor;
    use riffdb_storage_api::control_store::{
        ControlAcknowledgementModeV1, ControlDesignationAnchorV1, ControlDesignationKindV1,
        ControlDesignationLinkV1, ControlNodeIdV1, ControlReplicationPolicyV1,
    };
    use riffdb_types::LeadershipEpochV1;

    fn link(node: u64, epoch: u64, kind: ControlDesignationKindV1) -> ControlDesignationLinkV1 {
        ControlDesignationLinkV1 {
            node_id: ControlNodeIdV1::new(node).unwrap(),
            epoch: LeadershipEpochV1::new(epoch).unwrap(),
            kind,
            anchor: ControlDesignationAnchorV1 {
                leadership_epoch: epoch,
                transaction_sequence: 1,
                history_incarnation: 1,
                history_hash: [0; 32],
            },
            policy: ControlReplicationPolicyV1 {
                mode: ControlAcknowledgementModeV1::Quorum,
                acknowledgement_count: 1,
                auto_failover: true,
            },
        }
    }

    // A designee restarted after its own `Fork` is continued by `Continue`:
    // its first round still places every member at the anchor, which the
    // epoch step did not move. A switchover target's run, which began with
    // its `Continue` after another node's designation, places them at its
    // switchover anchor too; the seed's run does not (ADR-0410 decision 4,
    // ADR-0403 decision 10, ADR-0387 Amendment 2 item 6).
    // req: CPC-012
    #[test]
    fn a_continued_fork_or_switchover_designee_places_members_at_its_anchor() {
        use ControlDesignationKindV1::{Continue, Fork};
        let me = ControlNodeIdV1::new(2).unwrap();
        let started = |chain: &[ControlDesignationLinkV1]| {
            tenure_anchor(chain, me).map(|link| (link.epoch.get(), link.kind))
        };
        // The seed's first designation, then a `Fork` of this node, then
        // its `Continue` after a restart.
        let chain = [link(1, 2, Continue), link(2, 3, Fork), link(2, 4, Continue)];
        assert_eq!(started(&chain), Some((3, Fork)));
        assert_eq!(started(&chain[..2]), Some((3, Fork)));
        // A switchover target, continued after another node's tenure and
        // then after its own restart, runs from its switchover `Continue`.
        let switchover = [
            link(1, 2, Continue),
            link(2, 3, Continue),
            link(2, 4, Continue),
        ];
        assert_eq!(started(&switchover), Some((3, Continue)));
        // A `Fork` later in the same run starts a new one.
        assert_eq!(
            started(&[link(1, 2, Continue), link(2, 3, Continue), link(2, 5, Fork)]),
            Some((5, Fork))
        );
        // The seed itself, alone or continued.
        assert_eq!(started(&[link(2, 2, Continue)]), None);
        assert_eq!(started(&[link(2, 2, Continue), link(2, 3, Continue)]), None);
        // Another node's designation is latest: not this node's tenure.
        assert_eq!(started(&[link(2, 3, Fork), link(1, 4, Fork)]), None);
        assert_eq!(started(&[]), None);
    }
}
