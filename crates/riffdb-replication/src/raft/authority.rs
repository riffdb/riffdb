//! Writes the admission authority cell from the library's metrics watch.
//!
//! The cell opens at epoch base + t only while this node leads term t and has
//! applied its own designation of term t. Its deadline is the data lease of
//! decision 7, computed from the send time of the newest heartbeat round a
//! quorum acknowledged; a self-quorum leader holds an unbounded lease. Any
//! other state, a fatal library error, or the binding stopping closes it.
//!
//! The binding latches the cell closed for the current term before it sends a
//! leadership transfer or a vote request (decision 5, annex 4.7); the task
//! reads the latch under the writer lock, so it never reopens a latched term.
//!
//! The task writes through the cell's only [`AuthorityWriter`], held in a
//! slot the binding empties when it stops or is dropped. Taking the writer
//! closes the cell, and the task never writes again once the slot is empty,
//! however its abort races with it.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use openraft::type_config::async_runtime::WatchReceiver as _;
use openraft::{Instant as _, RaftMetrics, ServerState, TokioInstant};
use riffdb_commit::{AuthorityInstant, AuthorityWriter, ControlLeaseClock};
use riffdb_storage_api::control_store::{ControlNodeIdV1, ControlStateMachineV1};
use riffdb_types::LeadershipEpochV1;

use super::ControlRaft;
use super::shared::Shared;
use super::types::ControlConfig;

/// L(1 − ρ)/(1 + ρ) − L/100 in nanoseconds (decision 7).
pub(crate) fn lease_window(lease: Duration, rho_ppm: u32) -> u64 {
    let lease = lease.as_nanos();
    let rho = u128::from(rho_ppm);
    let scaled = lease * (1_000_000 - rho.min(999_999)) / (1_000_000 + rho);
    u64::try_from(scaled.saturating_sub(lease / 100)).unwrap_or(u64::MAX - 1)
}

/// The term, epoch and deadline this node may admit at, if any.
pub(crate) fn authority(
    me: ControlNodeIdV1,
    metrics: &RaftMetrics<ControlConfig>,
    state: &ControlStateMachineV1,
    now: AuthorityInstant,
    window: u64,
) -> Option<(u64, LeadershipEpochV1, AuthorityInstant)> {
    metrics.running_state.as_ref().ok()?;
    if metrics.state != ServerState::Leader || metrics.current_leader != Some(me) {
        return None;
    }
    let term = metrics.current_term;
    let designation = state.designation?;
    let designated_at = state.designation_log_id?;
    let epoch = state.designation_epoch(designated_at)?;
    if designation.node_id != me || designated_at.term != term || designation.epoch != epoch {
        return None;
    }
    let voters = metrics
        .membership_config
        .membership()
        .voter_ids()
        .collect::<Vec<_>>();
    if voters == [me] {
        return Some((term, epoch, AuthorityInstant::UNBOUNDED));
    }
    let acked = metrics.last_quorum_acked.as_ref()?;
    let sent = **acked;
    let current = TokioInstant::now();
    let age = if current > sent {
        current - sent
    } else {
        Duration::ZERO
    };
    let age = u64::try_from(age.as_nanos()).unwrap_or(u64::MAX);
    let deadline = now.as_nanos().checked_sub(age)?.checked_add(window)?;
    Some((term, epoch, AuthorityInstant::from_nanos(deadline)))
}

/// The authority cell's writer, until the binding takes it.
pub(crate) type WriterSlot = Arc<Mutex<Option<AuthorityWriter>>>;

/// Takes the writer out of `slot`, closing the cell for good.
pub(crate) fn revoke(slot: &WriterSlot) {
    let writer = slot.lock().unwrap_or_else(PoisonError::into_inner).take();
    drop(writer);
}

pub(crate) async fn run(
    raft: ControlRaft,
    shared: Arc<Shared>,
    me: ControlNodeIdV1,
    slot: WriterSlot,
    clock: Arc<dyn ControlLeaseClock>,
    window: u64,
    refresh: Duration,
) {
    let mut metrics = raft.metrics();
    loop {
        let decided = {
            let current = metrics.borrow_watched();
            authority(me, &current, &shared.state(), clock.now(), window)
        };
        {
            let writer = slot.lock().unwrap_or_else(PoisonError::into_inner);
            let Some(writer) = writer.as_ref() else {
                return;
            };
            match decided {
                Some((term, epoch, deadline)) if shared.admits_term(term) => {
                    writer.open(epoch, deadline);
                }
                _ => writer.close(),
            }
        }
        // A timeout only re-evaluates the lease; a closed watch means the
        // library stopped.
        if let Ok(Err(_)) = tokio::time::timeout(refresh, metrics.changed()).await {
            break;
        }
    }
    revoke(&slot);
}
