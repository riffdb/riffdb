//! A new primary's registrations of every member and learner (ADR-0410
//! decision 4 and Amendment 1, CPC-012).
//!
//! Each primary graph under a running control plane runs one registrar. Once
//! the store writes at the epoch of this node's own applied designation, it
//! registers every other member's and learner's membership hold through the
//! coordinator's control-plane registration intent, and only then records
//! the epoch as registered, which opens admission at it. A `Fork` designee's
//! first round places each hold at the store's anchor, attached; a hold
//! registered later (a learner added under this primary, or one first seen
//! after a `Continue`) is placed at the tail awaiting its bootstrap, as an
//! operator registration places it. The registration is idempotent by hold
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
    ControlDesignationKindV1, ControlMembershipV1, ControlNodeIdV1,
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

/// The running plane's authority over its own registrations.
pub(super) struct PlaneRegistrations;

impl ControlRegistrationAuthority for PlaneRegistrations {
    /// Amendment 1 decision 2: under the report lock, the latest applied
    /// designation names this node at `epoch`, the vote maps to `epoch`, and
    /// the applied membership records `hold` for another member or learner.
    fn authorizes(&self, epoch: LeadershipEpochV1, hold: ReplicationSourceHoldIdV1) -> bool {
        let (Some(plane), Some(vote)) = (super::running(), super::vote_cell()) else {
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

    fn is_member_hold(&self, hold: ReplicationSourceHoldIdV1) -> bool {
        super::running().is_some_and(|plane| {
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

static CONFIRMED: Mutex<Confirmed> = Mutex::new(Confirmed {
    epoch: None,
    holds: BTreeSet::new(),
});

/// Wakes the registrar early, and tells waiters a round ended.
static WAKE: std::sync::LazyLock<tokio::sync::Notify> =
    std::sync::LazyLock::new(tokio::sync::Notify::new);
static ROUND: std::sync::LazyLock<tokio::sync::watch::Sender<u64>> =
    std::sync::LazyLock::new(|| tokio::sync::watch::channel(0).0);

/// Waits, at most `timeout`, until the registrar has registered `hold` at
/// this node's current epoch. Wakes it first.
pub(crate) async fn registered(hold: ReplicationSourceHoldIdV1, timeout: Duration) -> bool {
    let mut rounds = ROUND.subscribe();
    WAKE.notify_one();
    tokio::time::timeout(timeout, async move {
        loop {
            if CONFIRMED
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
    loop {
        round(&registrar).await;
        ROUND.send_modify(|round| *round = round.wrapping_add(1));
        let _woken = tokio::time::timeout(RECHECK, WAKE.notified()).await;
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
    let pending = {
        let mut confirmed = CONFIRMED.lock().unwrap_or_else(PoisonError::into_inner);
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
    // A `Fork` designee's first round holds every member at its anchor: each
    // was a member of the history before it, which it resumes from there.
    let placement = if first && designation.kind == ControlDesignationKindV1::Fork {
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
        match registered {
            Some(
                ControlRegistrationOutcomeV1::Registered(_)
                | ControlRegistrationOutcomeV1::AlreadyRegistered,
            ) => {
                let mut confirmed = CONFIRMED.lock().unwrap_or_else(PoisonError::into_inner);
                if confirmed.epoch == Some(epoch) {
                    confirmed.holds.insert(hold);
                }
            }
            _ => complete = false,
        }
    }
    if complete && first {
        registrar.admission.mark_registered(epoch);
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
