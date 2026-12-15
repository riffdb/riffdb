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
//! The library stamps heartbeat rounds on tokio's monotonic clock; the cell's
//! deadlines are read on the lease clock, which counts suspension (annex
//! 4.3). The task samples the offset between the two at least every L/8,
//! reading the lease clock first, and converts the send time t_s by the
//! newest sample taken at or before it. The offset never decreases, so the
//! converted t_s is never later than the true one, and a suspension at any
//! time after the sample counts against the deadline. With no sample at or
//! before t_s the cell closes.
//!
//! The task writes through the cell's only [`AuthorityWriter`], held in a
//! slot the binding empties when it stops or is dropped. Taking the writer
//! closes the cell, and the task never writes again once the slot is empty,
//! however its abort races with it.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use openraft::type_config::async_runtime::WatchReceiver as _;
use openraft::{RaftMetrics, ServerState};
use riffdb_commit::seam_ports;
use riffdb_commit::{AuthorityInstant, AuthorityWriter, ControlLeaseClock};
use riffdb_storage_api::control_store::{ControlNodeIdV1, ControlStateMachineV1};
use riffdb_types::LeadershipEpochV1;

use super::ControlRaft;
use super::seam_rt::SeamOpenRaftInstant;
use super::shared::Shared;
use super::types::ControlConfig;

/// L(1 − ρ)/(1 + ρ) − L/100 in nanoseconds (decision 7).
pub(crate) fn lease_window(lease: Duration, rho_ppm: u32) -> u64 {
    let lease = lease.as_nanos();
    let rho = u128::from(rho_ppm);
    let scaled = lease * (1_000_000 - rho.min(999_999)) / (1_000_000 + rho);
    u64::try_from(scaled.saturating_sub(lease / 100)).unwrap_or(u64::MAX - 1)
}

/// Offset samples between the monotonic clock and the lease clock.
pub(crate) struct OffsetSamples {
    origin: SeamOpenRaftInstant,
    /// (monotonic nanoseconds since `origin`, lease clock minus monotonic),
    /// oldest first; the offsets never decrease.
    samples: VecDeque<(u64, i128)>,
    /// Samples older than this, measured back from the newest, are dropped
    /// once a newer one covers the span.
    keep: u64,
    /// Samples closer together than this replace nothing.
    spacing: u64,
}

/// At most this many samples are kept.
const MAX_OFFSET_SAMPLES: usize = 64;

fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

impl OffsetSamples {
    /// Samples covering `2L`, at least `L/32` apart.
    pub(crate) fn new(lease: Duration) -> Self {
        Self {
            origin: SeamOpenRaftInstant(seam_ports::now()),
            samples: VecDeque::new(),
            keep: nanos(lease).saturating_mul(2),
            spacing: nanos(lease / 32),
        }
    }

    fn monotonic(&self, instant: SeamOpenRaftInstant) -> Option<u64> {
        (instant >= self.origin).then(|| nanos(instant - self.origin))
    }

    /// Records the offset of `lease` read just before `monotonic`.
    pub(crate) fn record(&mut self, lease: AuthorityInstant, monotonic: SeamOpenRaftInstant) {
        let Some(at) = self.monotonic(monotonic) else {
            return;
        };
        let offset = i128::from(lease.as_nanos()) - i128::from(at);
        if let Some(&(last_at, last_offset)) = self.samples.back() {
            // A stale or close sample adds nothing; the offset never moves
            // back, so a smaller one is a read-order artifact and is kept out.
            if at < last_at.saturating_add(self.spacing) || offset < last_offset {
                return;
            }
        }
        self.samples.push_back((at, offset));
        while self.samples.len() > MAX_OFFSET_SAMPLES
            || self
                .samples
                .get(1)
                .is_some_and(|&(second, _)| at.saturating_sub(second) >= self.keep)
        {
            self.samples.pop_front();
        }
    }

    /// `sent` on the lease clock, by the newest sample taken at or before it.
    pub(crate) fn convert(&self, sent: SeamOpenRaftInstant) -> Option<u64> {
        let at = self.monotonic(sent)?;
        let (_, offset) = self
            .samples
            .iter()
            .rev()
            .find(|(sample, _)| *sample <= at)?;
        u64::try_from(i128::from(at) + offset).ok()
    }
}

/// The term, epoch and deadline this node may admit at, if any.
pub(crate) fn authority(
    me: ControlNodeIdV1,
    metrics: &RaftMetrics<ControlConfig>,
    state: &ControlStateMachineV1,
    samples: &OffsetSamples,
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
    let deadline = bounded_deadline(samples.convert(**acked)?, window)?;
    Some((term, epoch, deadline))
}

/// The deadline `window` after the converted send time `sent`. It never
/// reaches [`AuthorityInstant::UNBOUNDED`], which only a self-quorum leader
/// holds, and an overflow closes the cell.
/// The leader this node knows in its vote's term (ADR-0414 Amendment 4
/// decision 1), as that term and a deadline on the lease clock: itself while
/// it holds admitting authority, until its lease expiry (`decided`); or the
/// other node its committed vote names, from OpenRaft's last contact with
/// that leader, which OpenRaft clears at restart and on every vote change,
/// until the contact is `lease` old.
pub(crate) fn known_leader(
    me: ControlNodeIdV1,
    metrics: &RaftMetrics<ControlConfig>,
    decided: Option<(u64, LeadershipEpochV1, AuthorityInstant)>,
    samples: &OffsetSamples,
    lease: u64,
) -> Option<(u64, AuthorityInstant)> {
    if let Some((term, _, deadline)) = decided {
        return Some((term, deadline));
    }
    let vote = &metrics.vote;
    if !vote.committed || vote.leader_id.voted_for == me || metrics.state == ServerState::Leader {
        return None;
    }
    let contact = metrics.last_leader_contact.as_ref()?;
    let deadline = bounded_deadline(samples.convert(**contact)?, lease)?;
    Some((vote.leader_id.term, deadline))
}

fn bounded_deadline(sent: u64, window: u64) -> Option<AuthorityInstant> {
    let deadline = sent
        .checked_add(window)?
        .min(AuthorityInstant::UNBOUNDED.as_nanos() - 1);
    Some(AuthorityInstant::from_nanos(deadline))
}

/// The lease timing the task works to.
pub(crate) struct LeaseTiming {
    /// The lease window after t_s, in nanoseconds.
    pub(crate) window: u64,
    /// L.
    pub(crate) lease: Duration,
    /// How often the cell is re-evaluated without a metrics change.
    pub(crate) refresh: Duration,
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
    timing: LeaseTiming,
) {
    let LeaseTiming {
        window,
        lease,
        refresh,
    } = timing;
    // Samples are taken at least every L/8.
    let refresh = refresh.min(lease / 8);
    let mut metrics = raft.metrics();
    let mut samples = OffsetSamples::new(lease);
    shared.set_lease_clock(Arc::clone(&clock));
    loop {
        // The lease clock is read first, so a suspension between the two
        // reads only shrinks the sample (annex 4.3). A failed read records
        // nothing: admission checks read the failing clock past every
        // deadline, and the samples stay usable once reads succeed again.
        let reading = clock.try_now();
        if let Some(reading) = reading {
            samples.record(reading, SeamOpenRaftInstant(seam_ports::now()));
        }
        let decided = {
            let current = metrics.borrow_watched();
            authority(me, &current, &shared.state(), &samples, window)
        };
        #[cfg(feature = "test-fixtures")]
        let decided = renewal_hold::cap(decided, reading);
        let known = {
            let current = metrics.borrow_watched();
            known_leader(me, &current, decided, &samples, nanos(lease))
        };
        shared.publish_known_leader(known);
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
        if let Ok(Err(_)) = seam_ports::timeout(refresh, metrics.changed()).await {
            break;
        }
    }
    revoke(&slot);
}

/// A test's hold on lease renewal: while held, the deadline stays at the
/// first bounded one opened under the hold, so the lease ends although
/// heartbeats keep succeeding. Built only with the test fixtures.
#[cfg(feature = "test-fixtures")]
pub(crate) mod renewal_hold {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    use riffdb_commit::AuthorityInstant;
    use riffdb_types::LeadershipEpochV1;

    static HELD: AtomicBool = AtomicBool::new(false);
    /// The held deadline in nanoseconds; 0 while none is held.
    static CAP: AtomicU64 = AtomicU64::new(0);
    /// Whether a lease-clock reading has passed the held deadline.
    static EXPIRED: AtomicBool = AtomicBool::new(false);

    /// Holds or releases renewal; a release forgets the held deadline.
    pub(crate) fn set(held: bool) {
        HELD.store(held, Ordering::SeqCst);
        if !held {
            CAP.store(0, Ordering::SeqCst);
            EXPIRED.store(false, Ordering::SeqCst);
        }
    }

    /// Whether the held lease has ended on the lease clock.
    pub(crate) fn expired() -> bool {
        EXPIRED.load(Ordering::SeqCst)
    }

    pub(super) fn cap(
        decided: Option<(u64, LeadershipEpochV1, AuthorityInstant)>,
        reading: Option<AuthorityInstant>,
    ) -> Option<(u64, LeadershipEpochV1, AuthorityInstant)> {
        let (term, epoch, deadline) = decided?;
        if !HELD.load(Ordering::SeqCst) || deadline == AuthorityInstant::UNBOUNDED {
            return Some((term, epoch, deadline));
        }
        let _ = CAP.compare_exchange(0, deadline.as_nanos(), Ordering::SeqCst, Ordering::SeqCst);
        let held = CAP.load(Ordering::SeqCst);
        if reading.is_some_and(|now| now.as_nanos() > held) {
            EXPIRED.store(true, Ordering::SeqCst);
        }
        Some((
            term,
            epoch,
            AuthorityInstant::from_nanos(deadline.as_nanos().min(held)),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_bounded_deadline_never_reaches_unbounded() {
        let max = AuthorityInstant::UNBOUNDED.as_nanos();
        assert_eq!(
            bounded_deadline(10, 5).map(AuthorityInstant::as_nanos),
            Some(15)
        );
        assert_eq!(
            bounded_deadline(max - 5, 5).map(AuthorityInstant::as_nanos),
            Some(max - 1)
        );
        assert_eq!(
            bounded_deadline(max - 1, 1).map(AuthorityInstant::as_nanos),
            Some(max - 1)
        );
        assert_eq!(bounded_deadline(max - 1, 2), None);
    }
}
