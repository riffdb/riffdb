//! Admission authority and vote cells of the ADR-0387 control plane.
//!
//! The control-plane binding (`riffdb-replication`) writes these cells; the
//! coordinator reads them. Both live here, at or below the coordinator, so the
//! admission check names no consensus type (CPC-001). A check is atomic loads
//! and a comparison with a supplied clock reading: no await, I/O or lock
//! (decision 5).
//!
//! The authority cell holds the epoch and lease deadline the binding derives
//! from the library's metrics. The vote cell holds the epoch the node's
//! persisted vote maps to; the control store publishes it inside `save_vote`,
//! after the vote is durable and before any vote reply (annex 4.1). Admission
//! needs both: the authority cell follows the metrics asynchronously, so only
//! the vote cell, read after the write is durable, proves the node has not
//! voted past its epoch.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use riffdb_types::LeadershipEpochV1;

/// A reading of the lease clock, in nanoseconds since an arbitrary origin.
///
/// Deadlines and readings must come from the same clock. ADR-0387 decision 7
/// moves this clock to one that counts suspension; until the binding is wired
/// (WP-983) the process-monotonic clock below supplies it.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct AuthorityInstant(u64);

impl AuthorityInstant {
    /// A lease that does not expire: a self-quorum leader that is not
    /// transferring keeps its lease (annex 4.3).
    pub const UNBOUNDED: Self = Self(u64::MAX);

    /// A reading of `nanos` on the lease clock.
    #[must_use]
    pub const fn from_nanos(nanos: u64) -> Self {
        Self(nanos)
    }

    /// Nanoseconds on the lease clock.
    #[must_use]
    pub const fn as_nanos(self) -> u64 {
        self.0
    }
}

/// The clock admission compares lease deadlines with.
pub trait ControlLeaseClock: Send + Sync + 'static {
    /// The current reading.
    fn now(&self) -> AuthorityInstant;
}

/// Process-monotonic lease clock.
#[derive(Debug)]
pub struct MonotonicLeaseClock {
    origin: Instant,
}

impl MonotonicLeaseClock {
    /// A clock whose origin is now.
    #[must_use]
    pub fn new() -> Self {
        Self {
            origin: Instant::now(),
        }
    }

    /// The reading for `instant`, saturating before the origin.
    #[must_use]
    pub fn reading(&self, instant: Instant) -> AuthorityInstant {
        let nanos = instant.saturating_duration_since(self.origin).as_nanos();
        AuthorityInstant(u64::try_from(nanos).unwrap_or(u64::MAX - 1))
    }
}

impl Default for MonotonicLeaseClock {
    fn default() -> Self {
        Self::new()
    }
}

impl ControlLeaseClock for MonotonicLeaseClock {
    fn now(&self) -> AuthorityInstant {
        self.reading(Instant::now())
    }
}

/// The epoch the node's persisted vote maps to.
#[derive(Debug, Default)]
pub struct ControlVoteCell {
    epoch: AtomicU64,
}

impl ControlVoteCell {
    /// A cell with no vote.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            epoch: AtomicU64::new(0),
        }
    }

    /// Publishes the epoch a durable vote maps to. A vote never moves back,
    /// so a stale publication cannot lower the cell.
    pub fn publish(&self, epoch: LeadershipEpochV1) {
        self.epoch.fetch_max(epoch.get(), Ordering::SeqCst);
    }

    /// The epoch the persisted vote maps to, if any.
    #[must_use]
    pub fn epoch(&self) -> Option<LeadershipEpochV1> {
        LeadershipEpochV1::new(self.epoch.load(Ordering::SeqCst))
    }
}

/// Why admission was refused.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AdmissionRefusal {
    /// The node holds no admitting epoch, or it is changing.
    Closed,
    /// The data lease ended.
    LeaseExpired,
    /// The persisted vote no longer maps to the admitting epoch.
    VoteMoved,
}

/// One store the authority writer performs, in order.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AuthorityStore {
    Epoch(u64),
    Deadline(u64),
}

/// Stores that move the cell from `current` to `(epoch, deadline)`.
///
/// A new epoch is published by closing first, then writing the deadline, then
/// the epoch, so a reader that sees the same epoch before and after loading
/// the deadline holds that epoch's deadline.
pub(crate) fn open_plan(current: u64, epoch: u64, deadline: u64) -> Vec<AuthorityStore> {
    if current == epoch {
        vec![AuthorityStore::Deadline(deadline)]
    } else {
        vec![
            AuthorityStore::Epoch(0),
            AuthorityStore::Deadline(deadline),
            AuthorityStore::Epoch(epoch),
        ]
    }
}

/// Stores that close the cell.
pub(crate) const CLOSE_PLAN: [AuthorityStore; 2] =
    [AuthorityStore::Epoch(0), AuthorityStore::Deadline(0)];

/// The decision a reader takes from its three loads and the vote cell.
pub(crate) fn decide(
    first_epoch: u64,
    deadline: u64,
    second_epoch: u64,
    vote_epoch: u64,
    now: u64,
) -> Result<LeadershipEpochV1, AdmissionRefusal> {
    let Some(epoch) = LeadershipEpochV1::new(first_epoch) else {
        return Err(AdmissionRefusal::Closed);
    };
    if second_epoch != first_epoch {
        return Err(AdmissionRefusal::Closed);
    }
    if deadline != u64::MAX && now >= deadline {
        return Err(AdmissionRefusal::LeaseExpired);
    }
    if vote_epoch != first_epoch {
        return Err(AdmissionRefusal::VoteMoved);
    }
    Ok(epoch)
}

/// Lock-free cell of the admitting epoch and its lease deadline.
///
/// One writer, the control-plane binding, opens and closes it.
#[derive(Debug, Default)]
pub struct AdmissionAuthorityCell {
    epoch: AtomicU64,
    deadline: AtomicU64,
}

impl AdmissionAuthorityCell {
    /// A closed cell.
    #[must_use]
    pub const fn closed() -> Self {
        Self {
            epoch: AtomicU64::new(0),
            deadline: AtomicU64::new(0),
        }
    }

    fn store(&self, step: AuthorityStore) {
        match step {
            AuthorityStore::Epoch(value) => self.epoch.store(value, Ordering::SeqCst),
            AuthorityStore::Deadline(value) => self.deadline.store(value, Ordering::SeqCst),
        }
    }

    /// Opens, or extends, admission at `epoch` until `deadline`.
    pub fn open(&self, epoch: LeadershipEpochV1, deadline: AuthorityInstant) {
        let current = self.epoch.load(Ordering::SeqCst);
        for step in open_plan(current, epoch.get(), deadline.as_nanos()) {
            self.store(step);
        }
    }

    /// Closes admission.
    pub fn close(&self) {
        for step in CLOSE_PLAN {
            self.store(step);
        }
    }

    /// The epoch the cell currently names, open or not yet expired.
    #[must_use]
    pub fn epoch(&self) -> Option<LeadershipEpochV1> {
        LeadershipEpochV1::new(self.epoch.load(Ordering::SeqCst))
    }

    /// Admits at the returned epoch only while the cell is open, its lease is
    /// unexpired at `now` and the vote cell still maps to that epoch.
    pub fn check(
        &self,
        vote: &ControlVoteCell,
        now: AuthorityInstant,
    ) -> Result<LeadershipEpochV1, AdmissionRefusal> {
        let first = self.epoch.load(Ordering::SeqCst);
        let deadline = self.deadline.load(Ordering::SeqCst);
        let second = self.epoch.load(Ordering::SeqCst);
        let vote = vote.epoch.load(Ordering::SeqCst);
        decide(first, deadline, second, vote, now.as_nanos())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn epoch(value: u64) -> LeadershipEpochV1 {
        LeadershipEpochV1::new(value).unwrap()
    }

    #[test]
    fn admits_only_while_open_unexpired_and_vote_matches() {
        let cell = AdmissionAuthorityCell::closed();
        let vote = ControlVoteCell::new();
        let now = AuthorityInstant::from_nanos(10);
        assert_eq!(cell.check(&vote, now), Err(AdmissionRefusal::Closed));
        vote.publish(epoch(5));
        cell.open(epoch(5), AuthorityInstant::from_nanos(20));
        assert_eq!(cell.check(&vote, now), Ok(epoch(5)));
        assert_eq!(
            cell.check(&vote, AuthorityInstant::from_nanos(20)),
            Err(AdmissionRefusal::LeaseExpired)
        );
        vote.publish(epoch(6));
        assert_eq!(cell.check(&vote, now), Err(AdmissionRefusal::VoteMoved));
        vote.publish(epoch(4));
        assert_eq!(vote.epoch(), Some(epoch(6)), "a vote never moves back");
        cell.open(epoch(6), AuthorityInstant::UNBOUNDED);
        assert_eq!(
            cell.check(&vote, AuthorityInstant::from_nanos(u64::MAX - 1)),
            Ok(epoch(6))
        );
        cell.close();
        assert_eq!(cell.check(&vote, now), Err(AdmissionRefusal::Closed));
    }

    /// Every interleaving of one reader's three loads with one writer's
    /// stores, under sequential consistency, either refuses or admits a
    /// consistent (epoch, deadline) pair the writer published.
    #[test]
    fn every_interleaving_admits_only_a_published_pair() {
        const OLD: (u64, u64) = (5, 100);
        const NEW: (u64, u64) = (6, 50);
        type Plan = (Vec<AuthorityStore>, Vec<(u64, u64)>);
        let plans: Vec<Plan> = vec![
            (open_plan(OLD.0, NEW.0, NEW.1), vec![OLD, NEW]),
            (open_plan(OLD.0, OLD.0, 200), vec![OLD, (OLD.0, 200)]),
            (CLOSE_PLAN.to_vec(), vec![OLD]),
        ];
        for (plan, published) in plans {
            let readers = 3_usize;
            let total = plan.len() + readers;
            let mut explored = 0;
            // Each schedule chooses which of the `total` steps are reader loads.
            for mask in 0_u32..(1 << total) {
                if mask.count_ones() as usize != readers {
                    continue;
                }
                explored += 1;
                let (mut memory_epoch, mut memory_deadline) = OLD;
                let mut loads = Vec::new();
                let mut writes = plan.iter();
                for step in 0..total {
                    if mask & (1 << step) != 0 {
                        loads.push(match loads.len() {
                            1 => memory_deadline,
                            _ => memory_epoch,
                        });
                    } else {
                        match writes.next().unwrap() {
                            AuthorityStore::Epoch(value) => memory_epoch = *value,
                            AuthorityStore::Deadline(value) => memory_deadline = *value,
                        }
                    }
                }
                for now in [0, 49, 50, 99, 100, 199, 200] {
                    for vote in [OLD.0, NEW.0] {
                        if let Ok(admitted) = decide(loads[0], loads[1], loads[2], vote, now) {
                            assert!(
                                published.contains(&(admitted.get(), loads[1])),
                                "admitted {admitted:?} with an unpublished deadline {}",
                                loads[1]
                            );
                            assert!(now < loads[1], "admitted {admitted:?} past its deadline");
                            assert_eq!(vote, admitted.get());
                        }
                    }
                }
            }
            assert!(explored > 0);
        }
    }
}
