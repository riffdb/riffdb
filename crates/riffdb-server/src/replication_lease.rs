//! Automatic follower election coordinator and voter exclusion (`ADR-0337`).

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use riffdb_storage_api::ReplicationSourceHoldIdV1;

/// Deterministic priority step per voter index so higher-priority voters bid first.
pub(crate) const ELECTION_RANK_STEP: Duration = Duration::from_millis(50);

/// Acknowledgement renewal schedule of a follower behind a pending cutover
/// backfill (`F-48`), in fractions of the lease period `L`.
///
/// The primary counts a voter while `now - last_ack < L`, from the instant it
/// receives the acknowledgement. Renewal `k` is sent at `s_k` and received at
/// `r_k` in `[s_k, s_k + O]`, where `O` bounds the stream open. The next
/// renewal is due at `s_k + I`, and the follower looks at that deadline only
/// between backfill slices of at most `S` and after reading the answer for at
/// most `R`. So `s_{k+1} < s_k + max(I, O + R) + S`, and
///
/// `r_{k+1} - r_k < max(I, O + R) + S + O = L/3 + L/6 + L/4 = 3L/4`,
///
/// which leaves `L/4` for the local durable acknowledgement before the open,
/// scheduling, and the one backfill batch a slice may overrun its budget by.
pub(crate) const BACKFILL_RENEWAL_INTERVAL_DIVISOR: u32 = 3;
/// `S`: longest backfill slice between two looks at the renewal deadline.
pub(crate) const BACKFILL_SLICE_DIVISOR: u32 = 6;
/// `O`: longest renewal stream open.
pub(crate) const BACKFILL_RENEWAL_OPEN_DIVISOR: u32 = 4;
/// `R`: longest wait for the primary's answer on the renewal stream.
pub(crate) const BACKFILL_RENEWAL_ANSWER_DIVISOR: u32 = 12;
/// A slice shorter than this makes no progress worth its storage step.
const BACKFILL_SLICE_FLOOR: Duration = Duration::from_millis(25);

pub(crate) fn backfill_renewal_interval(lease: Duration) -> Duration {
    lease / BACKFILL_RENEWAL_INTERVAL_DIVISOR
}

pub(crate) fn backfill_slice_budget(lease: Duration) -> Duration {
    (lease / BACKFILL_SLICE_DIVISOR).max(BACKFILL_SLICE_FLOOR)
}

pub(crate) fn backfill_renewal_open_timeout(lease: Duration) -> Duration {
    lease / BACKFILL_RENEWAL_OPEN_DIVISOR
}

pub(crate) fn backfill_renewal_answer_timeout(lease: Duration) -> Duration {
    lease / BACKFILL_RENEWAL_ANSWER_DIVISOR
}

/// Upper bound on the time between two consecutive renewals reaching the
/// primary, as derived above.
#[cfg(test)]
fn backfill_renewal_worst_case_gap(lease: Duration) -> Duration {
    let open = backfill_renewal_open_timeout(lease);
    backfill_renewal_interval(lease).max(open + backfill_renewal_answer_timeout(lease))
        + backfill_slice_budget(lease)
        + open
}

/// Bounded relative clock-rate skew safety divisor (5% of lease duration) added
/// to voter exclusion windows so relative monotonic clock drift cannot let a
/// voter grant a higher-epoch vote while the predecessor primary's lease is live (`F-05`).
const VOTER_EXCLUSION_CLOCK_SKEW_DIVISOR: u32 = 20;

/// Atomic admission result from `VoterExclusionFence::try_admit_vote`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum VoteAdmission {
    /// Blocked by an active lower-epoch renewal exclusion window.
    Excluded,
    /// Persistence rejected the promise (e.g., concurrent higher promise).
    Rejected,
    /// Vote persisted and promised epoch recorded atomically under the fence.
    Granted,
}

/// Serializes a voter follower's lease-acknowledgement exclusion window against
/// higher-epoch vote admission (`ADR-0358` Decision 3).
pub(crate) struct VoterExclusionFence {
    lease_duration: Duration,
    state: Mutex<VoterExclusionState>,
}

struct VoterExclusionState {
    excluded_epoch: u64,
    excluded_until: Option<Instant>,
    promised_epoch: u64,
}

impl VoterExclusionFence {
    fn effective_exclusion_duration(lease_duration: Duration) -> Duration {
        let skew_margin = lease_duration / VOTER_EXCLUSION_CLOCK_SKEW_DIVISOR;
        lease_duration.saturating_add(skew_margin)
    }

    /// Creates a voter exclusion fence. When `conservative_startup_exclusion`
    /// is true, the voter conservatively blocks higher-epoch votes for one full
    /// `lease_duration` (+ clock-rate skew margin) after restart so a pre-restart
    /// acknowledgement cannot overlap with a newly granted vote.
    pub(crate) fn new(
        lease_duration: Duration,
        initial_epoch: u64,
        initial_promised_epoch: u64,
        started_at: Instant,
        conservative_startup_exclusion: bool,
    ) -> Arc<Self> {
        let effective = Self::effective_exclusion_duration(lease_duration);
        let excluded_until = conservative_startup_exclusion.then(|| started_at + effective);
        Arc::new(Self {
            lease_duration,
            state: Mutex::new(VoterExclusionState {
                excluded_epoch: initial_epoch,
                excluded_until,
                promised_epoch: initial_promised_epoch.max(initial_epoch),
            }),
        })
    }

    /// Records a lease exclusion window `[now, now + lease_duration + skew]` BEFORE
    /// transmitting an authenticated renewal or acknowledgement for `epoch`.
    /// Returns `false` if this voter has already promised a strictly higher
    /// epoch (the caller must refuse to transmit the renewal).
    pub(crate) fn record_acknowledgement_exclusion(&self, epoch: u64, now: Instant) -> bool {
        let Ok(mut state) = self.state.lock() else {
            return false;
        };
        if state.promised_epoch > epoch {
            return false;
        }
        let until = now + Self::effective_exclusion_duration(self.lease_duration);
        if epoch > state.excluded_epoch {
            state.excluded_epoch = epoch;
            state.excluded_until = Some(until);
        } else {
            state.excluded_until = Some(
                state
                    .excluded_until
                    .map_or(until, |existing| existing.max(until)),
            );
        }
        true
    }

    /// Whether a vote for `proposed_epoch` would be refused at `now` because an
    /// acknowledgement this voter sent may still be counted by the primary of
    /// a lower epoch. Read-only: `try_admit_vote` remains the only admission.
    pub(crate) fn blocks_vote(&self, proposed_epoch: u64, now: Instant) -> bool {
        self.state.lock().map_or(true, |state| {
            state
                .excluded_until
                .is_some_and(|until| now < until && proposed_epoch > state.excluded_epoch)
        })
    }

    /// Atomically checks exclusion, persists the higher-epoch vote promise via
    /// `persist`, and records `promised_epoch` under a single mutex hold so no
    /// concurrent lower-epoch lease renewal can race between exclusion check
    /// and promise persistence (`F-05`).
    pub(crate) fn try_admit_vote<E>(
        &self,
        proposed_epoch: u64,
        now: Instant,
        persist: impl FnOnce() -> Result<bool, E>,
    ) -> Result<VoteAdmission, E> {
        let Ok(mut state) = self.state.lock() else {
            return Ok(VoteAdmission::Excluded);
        };
        if state
            .excluded_until
            .is_some_and(|until| now < until && proposed_epoch > state.excluded_epoch)
        {
            return Ok(VoteAdmission::Excluded);
        }
        if persist()? {
            state.promised_epoch = state.promised_epoch.max(proposed_epoch);
            Ok(VoteAdmission::Granted)
        } else {
            Ok(VoteAdmission::Rejected)
        }
    }
}

/// Follower election timeout and automatic failover coordinator (`ADR-0337` Decision 3).
#[derive(Clone, Debug)]
pub(crate) struct AutoFailoverCoordinator {
    lease_duration: Duration,
    effective_election_timeout: Duration,
    last_primary_activity: Instant,
    /// Last election started past the pending-cutover bound (`F-48`).
    last_backfill_election: Option<Instant>,
}

impl AutoFailoverCoordinator {
    pub(crate) fn new(
        voters: Vec<ReplicationSourceHoldIdV1>,
        candidate_hold: ReplicationSourceHoldIdV1,
        lease_duration: Duration,
        base_election_timeout: Duration,
        started_at: Instant,
    ) -> Option<Self> {
        if voters.is_empty()
            || voters.len() > riffdb_types::MAX_REPLICATION_VOTERS_V1
            || lease_duration.is_zero()
            || base_election_timeout < lease_duration.saturating_add(lease_duration / 2)
        {
            return None;
        }
        let rank = voters.iter().position(|&v| v == candidate_hold)?;
        let rank_offset = Duration::from_millis(
            (rank as u64).saturating_mul(ELECTION_RANK_STEP.as_millis() as u64),
        );
        let effective_election_timeout = base_election_timeout.saturating_add(rank_offset);
        Some(Self {
            lease_duration,
            effective_election_timeout,
            last_primary_activity: started_at,
            last_backfill_election: None,
        })
    }

    pub(crate) const fn lease_duration(&self) -> Duration {
        self.lease_duration
    }

    #[cfg(test)]
    pub(crate) const fn effective_election_timeout(&self) -> Duration {
        self.effective_election_timeout
    }

    pub(crate) fn record_primary_activity(&mut self, at: Instant) {
        if at > self.last_primary_activity {
            self.last_primary_activity = at;
            self.last_backfill_election = None;
        }
    }

    pub(crate) fn should_start_election(&self, now: Instant) -> bool {
        now.saturating_duration_since(self.last_primary_activity) >= self.effective_election_timeout
    }

    /// Records a renewal of this follower's acknowledgement that the primary
    /// of the current epoch answered while a pending cutover backfill kept the
    /// follower from reading frames (`F-48`). It moves the election-timer
    /// baseline exactly as a received frame does, and credits nothing else:
    /// no lease, vote or promised epoch changes.
    pub(crate) fn record_answered_renewal(&mut self, at: Instant) {
        self.record_primary_activity(at);
    }

    /// Election decision while a pending cutover backfill keeps this follower
    /// from reading the stream (`F-48`). The baseline is the last frame it
    /// received or the last renewal the primary answered, and the normal
    /// effective election timeout applies from there: a follower whose
    /// renewals are answered never elects, and one whose renewals fail or
    /// fall overdue elects as any other follower would. Because the backfill
    /// loop asks again after every slice, the answer is yes at most once per
    /// effective election timeout.
    pub(crate) fn should_start_election_during_cutover_backfill(&mut self, now: Instant) -> bool {
        if !self.should_start_election(now) {
            return false;
        }
        if self.last_backfill_election.is_some_and(|last| {
            now.saturating_duration_since(last) < self.effective_election_timeout
        }) {
            return false;
        }
        self.last_backfill_election = Some(now);
        true
    }
}

#[cfg(test)]
mod f126_tests {
    use super::*;

    fn voter(byte: u8) -> ReplicationSourceHoldIdV1 {
        ReplicationSourceHoldIdV1::new([byte; 16]).expect("voter hold id")
    }

    #[test]
    fn election_timeout_enforces_minimum_one_point_five_x_lease_margin_f126() {
        let now = Instant::now();
        assert!(
            AutoFailoverCoordinator::new(
                vec![voter(1)],
                voter(1),
                Duration::from_millis(2_000),
                Duration::from_millis(2_999),
                now,
            )
            .is_none()
        );
        assert!(
            AutoFailoverCoordinator::new(
                vec![voter(1)],
                voter(1),
                Duration::from_millis(2_000),
                Duration::from_millis(3_000),
                now,
            )
            .is_some()
        );
    }

    #[test]
    fn pending_cutover_backfill_renewals_reach_the_primary_within_the_lease() {
        // Every lease period the configuration admits, in milliseconds.
        for lease_ms in (100..=30_000_u64).step_by(7).chain([30_000]) {
            let lease = Duration::from_millis(lease_ms);
            let gap = backfill_renewal_worst_case_gap(lease);
            assert!(gap < lease, "lease {lease:?}: worst renewal gap {gap:?}");
            // Above the slice floor the gap is three quarters of the lease,
            // leaving a quarter for the local acknowledgement and scheduling.
            if lease >= BACKFILL_SLICE_FLOOR * BACKFILL_SLICE_DIVISOR {
                assert!(gap <= (lease * 3) / 4 + Duration::from_millis(1));
            }
        }
        // The answer is awaited inside the interval, so it never delays the
        // next renewal on its own.
        let lease = Duration::from_millis(3_000);
        assert!(
            backfill_renewal_open_timeout(lease) + backfill_renewal_answer_timeout(lease)
                <= backfill_renewal_interval(lease)
        );
    }

    #[test]
    fn voter_exclusion_reports_a_blocked_vote_without_admitting_one() {
        let t0 = Instant::now();
        let lease = Duration::from_millis(2_000);
        let fence = VoterExclusionFence::new(lease, 1, 1, t0, false);
        assert!(!fence.blocks_vote(2, t0));
        assert!(fence.record_acknowledgement_exclusion(1, t0));
        let exclusion = VoterExclusionFence::effective_exclusion_duration(lease);
        assert!(exclusion > lease, "the skew margin is kept");
        assert!(fence.blocks_vote(2, t0));
        assert!(fence.blocks_vote(2, t0 + exclusion - Duration::from_nanos(1)));
        assert!(!fence.blocks_vote(2, t0 + exclusion));
    }

    #[test]
    fn pending_cutover_backfill_election_suppression_is_bounded_f48() {
        // Manual clock: every instant is derived from `t0`.
        let t0 = Instant::now();
        let lease = Duration::from_millis(2_000);
        let timeout = Duration::from_millis(3_000);
        // Rank 1 adds one ELECTION_RANK_STEP to the effective timeout.
        let mut coord =
            AutoFailoverCoordinator::new(vec![voter(1), voter(2)], voter(2), lease, timeout, t0)
                .expect("coordinator");
        let effective = coord.effective_election_timeout();
        assert_eq!(effective, timeout + ELECTION_RANK_STEP);
        let tick = Duration::from_nanos(1);

        // Without an answered renewal the normal timeout applies from the
        // last frame, however long the backfill runs,
        assert!(!coord.should_start_election_during_cutover_backfill(t0 + effective - tick));
        assert!(coord.should_start_election_during_cutover_backfill(t0 + effective));
        // and then once per effective election timeout, not once per slice.
        assert!(!coord.should_start_election_during_cutover_backfill(t0 + effective + tick));
        assert!(!coord.should_start_election_during_cutover_backfill(t0 + effective * 2 - tick));
        assert!(coord.should_start_election_during_cutover_backfill(t0 + effective * 2));

        // Answered renewals keep moving the baseline: a follower that renews
        // every two thirds of a lease never reaches the timeout.
        let mut renewing =
            AutoFailoverCoordinator::new(vec![voter(1), voter(2)], voter(2), lease, timeout, t0)
                .expect("coordinator");
        let step = (lease * 2) / 3;
        let mut now = t0;
        for _ in 0..64 {
            now += step;
            assert!(!renewing.should_start_election_during_cutover_backfill(now));
            renewing.record_answered_renewal(now);
        }
        // Once renewals stop being answered, the timeout runs from the last
        // answered one, not from the last frame and not from the last attempt.
        assert!(!renewing.should_start_election_during_cutover_backfill(now + effective - tick));
        assert!(renewing.should_start_election_during_cutover_backfill(now + effective));
        // An answered renewal after a paced election re-arms it.
        let heard = now + effective + tick;
        renewing.record_answered_renewal(heard);
        assert!(!renewing.should_start_election_during_cutover_backfill(heard + effective - tick));
        assert!(renewing.should_start_election_during_cutover_backfill(heard + effective));
    }
}
