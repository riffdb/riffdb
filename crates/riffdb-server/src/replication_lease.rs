//! Monotonic primary quorum lease monitor and automatic follower election coordinator (`ADR-0337`).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use riffdb_service::{AuthoritativeReadinessFailure, ServiceHealthHooks};
use riffdb_storage_api::ReplicationSourceHoldIdV1;

use crate::runtime_support::RuntimeRoutingState;
#[cfg(test)]
use crate::runtime_support::RuntimeStopReason;

/// Deterministic priority step per voter index so higher-priority voters bid first.
pub(crate) const ELECTION_RANK_STEP: Duration = Duration::from_millis(50);

/// Lease periods of acknowledgement silence after which a voter is presumed
/// dead for follower retirement (`D-09`). A live voter acknowledges at least
/// every third of a lease period, so this is nine consecutive missed
/// acknowledgements and twice the smallest admissible election timeout.
pub(crate) const DEAD_VOTER_LEASE_MULTIPLE: u32 = 3;

/// Election timeouts of primary silence a follower tolerates while it applies a
/// pending cutover backfill (`F-48`). The backfill reads no stream, so the
/// follower cannot observe primary liveness; suppression of its election is
/// therefore bounded by this multiple of its configured election timeout,
/// measured from the last real primary activity.
pub(crate) const PENDING_CUTOVER_ELECTION_TIMEOUT_MULTIPLE: u32 = 4;

/// Monotonic primary quorum lease phase (`ADR-0358`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PrimaryLeasePhase {
    /// Started without synthetic voter contact; waits for real authenticated
    /// acknowledgements from `required_voters` before admitting authoritative
    /// application reads and writes. Replication streams, follower enrollment,
    /// health, and direct primary fencing remain open so enrollment cannot deadlock.
    AwaitingInitialLease,
    /// Active lease backed by real authenticated voter acknowledgements. Any
    /// drop below `required_voters` transitions permanently to `Fenced`.
    Active,
    /// Permanently fenced for this epoch. Late acknowledgements cannot resurrect it.
    Fenced,
}

struct PrimaryLeaseState {
    phase: PrimaryLeasePhase,
    last_voter_ack: BTreeMap<ReplicationSourceHoldIdV1, Instant>,
}

/// Monotonic primary quorum lease monitor (`ADR-0337`, amended by `ADR-0358`).
///
/// Tracks monotonic `Instant` timestamps of authenticated voter follower
/// acknowledgements. Starts in `AwaitingInitialLease` with zero synthetic voter
/// contact. Once `required_voters` have acknowledged within `lease_duration`,
/// transitions to `Active`. When fewer than `required_voters` remain within
/// `lease_duration`, immediately transitions permanently to `Fenced` and
/// self-fences `RuntimeRoutingState` (`RuntimeStopReason::CoordinatorFenced`)
/// before any follower's `election_timeout` (`> lease_duration`) can elapse.
pub(crate) struct PrimaryQuorumLeaseTracker {
    voters: Vec<ReplicationSourceHoldIdV1>,
    required_voters: usize,
    lease_duration: Duration,
    /// Monotonic instant this tracker began observing acknowledgements. Silence
    /// is only ever measured from here, never from before the process could
    /// have heard a voter.
    observing_since: Instant,
    state: Mutex<PrimaryLeaseState>,
    routing: RuntimeRoutingState,
    coordinator_fence: Option<riffdb_commit::CoordinatorFenceHandle>,
    #[cfg(test)]
    voter_refresh_count: std::sync::atomic::AtomicU64,
}

impl PrimaryQuorumLeaseTracker {
    #[cfg(test)]
    pub(crate) fn new(
        voters: Vec<ReplicationSourceHoldIdV1>,
        lease_duration: Duration,
        election_timeout: Duration,
        routing: RuntimeRoutingState,
        started_at: Instant,
    ) -> Option<Arc<Self>> {
        Self::new_with_coordinator_fence(
            voters,
            lease_duration,
            election_timeout,
            routing,
            None,
            started_at,
        )
    }

    pub(crate) fn new_with_coordinator_fence(
        voters: Vec<ReplicationSourceHoldIdV1>,
        lease_duration: Duration,
        election_timeout: Duration,
        routing: RuntimeRoutingState,
        coordinator_fence: Option<riffdb_commit::CoordinatorFenceHandle>,
        started_at: Instant,
    ) -> Option<Arc<Self>> {
        if voters.is_empty()
            || voters.len() > riffdb_types::MAX_REPLICATION_VOTERS_V1
            || lease_duration.is_zero()
            || election_timeout < lease_duration.saturating_add(lease_duration / 2)
        {
            return None;
        }
        let mut seen = BTreeMap::new();
        for &voter in &voters {
            if seen.insert(voter, ()).is_some() {
                return None;
            }
        }
        // Intersect every strict majority of the configured follower voters.
        let required_voters = voters.len().div_ceil(2);
        Some(Arc::new(Self {
            voters,
            required_voters,
            lease_duration,
            observing_since: started_at,
            state: Mutex::new(PrimaryLeaseState {
                phase: PrimaryLeasePhase::AwaitingInitialLease,
                last_voter_ack: BTreeMap::new(),
            }),
            routing,
            coordinator_fence,
            #[cfg(test)]
            voter_refresh_count: std::sync::atomic::AtomicU64::new(0),
        }))
    }

    fn self_fence(&self) {
        if let Some(fence) = &self.coordinator_fence {
            fence.fence();
        }
        self.routing
            .fail_authoritative_readiness(AuthoritativeReadinessFailure::CoordinatorFenced);
    }

    pub(crate) const fn lease_duration(&self) -> Duration {
        self.lease_duration
    }

    pub(crate) fn voters(&self) -> &[ReplicationSourceHoldIdV1] {
        &self.voters
    }

    fn count_active_voters(
        &self,
        map: &BTreeMap<ReplicationSourceHoldIdV1, Instant>,
        now: Instant,
    ) -> usize {
        self.voters
            .iter()
            .filter(|voter| {
                map.get(voter).is_some_and(|&last_ack| {
                    now.saturating_duration_since(last_ack) < self.lease_duration
                })
            })
            .count()
    }

    /// Returns the configured voters for which this primary holds positive
    /// evidence of death at `now`: no authenticated acknowledgement for
    /// `DEAD_VOTER_LEASE_MULTIPLE` lease periods, measured on the same
    /// monotonic clock as the lease and never from before this tracker began
    /// observing. A voter that merely trails the changelog tail keeps
    /// acknowledging and is never listed.
    ///
    /// Returns `None` when no judgement is available (poisoned state); callers
    /// must then treat every voter as possibly alive.
    pub(crate) fn voters_presumed_dead(
        &self,
        now: Instant,
    ) -> Option<Vec<ReplicationSourceHoldIdV1>> {
        let silence_limit = self
            .lease_duration
            .saturating_mul(DEAD_VOTER_LEASE_MULTIPLE);
        let state = self.state.lock().ok()?;
        Some(
            self.voters
                .iter()
                .copied()
                .filter(|voter| {
                    let last_heard = state
                        .last_voter_ack
                        .get(voter)
                        .map_or(self.observing_since, |&ack| ack.max(self.observing_since));
                    now.saturating_duration_since(last_heard) >= silence_limit
                })
                .collect(),
        )
    }

    /// Records an authenticated durable voter acknowledgement at `at` if the
    /// primary has not already self-fenced.
    pub(crate) fn record_voter_acknowledgement(
        &self,
        hold_id: ReplicationSourceHoldIdV1,
        at: Instant,
    ) -> bool {
        if !self.routing.is_routing_allowed() {
            return false;
        }
        if !self.voters.contains(&hold_id) {
            return false;
        }
        let Ok(mut state) = self.state.lock() else {
            self.self_fence();
            return false;
        };
        if state.phase == PrimaryLeasePhase::Fenced {
            return false;
        }
        state
            .last_voter_ack
            .entry(hold_id)
            .and_modify(|prev| {
                if at > *prev {
                    *prev = at;
                }
            })
            .or_insert(at);
        if state.phase == PrimaryLeasePhase::AwaitingInitialLease
            && self.count_active_voters(&state.last_voter_ack, at) >= self.required_voters
        {
            state.phase = PrimaryLeasePhase::Active;
        }
        #[cfg(test)]
        self.voter_refresh_count
            .fetch_add(1, std::sync::atomic::Ordering::Release);
        true
    }

    /// Evaluates whether the primary currently holds an active quorum lease at
    /// `now`. Returns `false` without permanently fencing while awaiting initial
    /// voter acknowledgements. Once active, expiry immediately transitions to
    /// `Fenced` and self-fences `RuntimeRoutingState`.
    pub(crate) fn check_or_fence(&self, now: Instant) -> bool {
        if !self.routing.is_routing_allowed() {
            return false;
        }
        let Ok(mut state) = self.state.lock() else {
            self.self_fence();
            return false;
        };
        match state.phase {
            PrimaryLeasePhase::Fenced => false,
            PrimaryLeasePhase::AwaitingInitialLease => {
                if self.count_active_voters(&state.last_voter_ack, now) >= self.required_voters {
                    state.phase = PrimaryLeasePhase::Active;
                    true
                } else {
                    false
                }
            }
            PrimaryLeasePhase::Active => {
                if self.count_active_voters(&state.last_voter_ack, now) < self.required_voters {
                    state.phase = PrimaryLeasePhase::Fenced;
                    drop(state);
                    self.self_fence();
                    false
                } else {
                    true
                }
            }
        }
    }

    /// Returns whether this tracker has permanently fenced (distinct from
    /// awaiting initial voter enrollment).
    pub(crate) fn is_permanently_fenced(&self) -> bool {
        if !self.routing.is_routing_allowed() {
            return true;
        }
        let Ok(state) = self.state.lock() else {
            return true;
        };
        state.phase == PrimaryLeasePhase::Fenced
    }

    /// Returns whether this tracker is still awaiting initial voter enrollment
    /// (before the first quorum lease has been established).
    pub(crate) fn is_awaiting_initial_lease(&self) -> bool {
        let Ok(state) = self.state.lock() else {
            return false;
        };
        state.phase == PrimaryLeasePhase::AwaitingInitialLease
    }

    /// Background monitor tick. Returns `false` only after permanent fencing.
    fn monitor_tick(&self, now: Instant) -> bool {
        if !self.routing.is_routing_allowed() {
            return false;
        }
        let Ok(mut state) = self.state.lock() else {
            self.self_fence();
            return false;
        };
        match state.phase {
            PrimaryLeasePhase::AwaitingInitialLease => true,
            PrimaryLeasePhase::Fenced => false,
            PrimaryLeasePhase::Active => {
                if self.count_active_voters(&state.last_voter_ack, now) < self.required_voters {
                    state.phase = PrimaryLeasePhase::Fenced;
                    drop(state);
                    self.self_fence();
                    false
                } else {
                    true
                }
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn voter_refresh_count(&self) -> u64 {
        self.voter_refresh_count
            .load(std::sync::atomic::Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn is_fenced(&self) -> bool {
        !self.routing.is_routing_allowed()
            && self.routing.stop_reason() == Some(RuntimeStopReason::CoordinatorFenced)
    }

    /// Spawns a background watchdog that periodically checks the monotonic
    /// quorum lease and self-fences immediately on expiry.
    pub(crate) fn spawn_monitor(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let tracker = Arc::clone(self);
        let tick_interval = (self.lease_duration / 4).max(Duration::from_millis(10));
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(tick_interval);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    biased;
                    _ = tracker.routing.stopped() => break,
                    _ = interval.tick() => {
                        if !tracker.monitor_tick(Instant::now()) {
                            break;
                        }
                    }
                }
            }
        })
    }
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

    /// Returns `true` if a vote for `proposed_epoch` is blocked by an active
    /// exclusion window at `now`.
    #[cfg(test)]
    pub(crate) fn is_vote_excluded(&self, proposed_epoch: u64, now: Instant) -> bool {
        let Ok(state) = self.state.lock() else {
            return true;
        };
        state
            .excluded_until
            .is_some_and(|until| now < until && proposed_epoch > state.excluded_epoch)
    }

    /// Records a persisted higher-epoch vote promise so no subsequent renewal
    /// for any lower epoch may be transmitted.
    #[cfg(test)]
    pub(crate) fn record_promised_epoch(&self, epoch: u64) {
        if let Ok(mut state) = self.state.lock() {
            state.promised_epoch = state.promised_epoch.max(epoch);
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

    /// Whether a follower behind a pending cutover backfill may still renew its
    /// acknowledgement at `now` (`F-48`). Each renewal starts a voter exclusion
    /// of one lease period, so renewals stop one lease period before the
    /// bounded election is due: by then this voter is free to vote, whether
    /// the primary is alive or not.
    pub(crate) fn renews_acknowledgement_during_cutover_backfill(&self, now: Instant) -> bool {
        let bound = self
            .effective_election_timeout
            .saturating_mul(PENDING_CUTOVER_ELECTION_TIMEOUT_MULTIPLE);
        now.saturating_duration_since(self.last_primary_activity)
            .saturating_add(self.lease_duration)
            < bound
    }

    /// Election decision while a pending cutover backfill keeps this follower
    /// from reading the stream (`F-48`). Nothing is credited to the primary:
    /// `last_primary_activity` is the last frame actually received. The
    /// follower only waits longer, up to
    /// `PENDING_CUTOVER_ELECTION_TIMEOUT_MULTIPLE` effective election
    /// timeouts. Past that bound it elects, and because the backfill loop asks
    /// again after every slice, at most once per effective election timeout.
    pub(crate) fn should_start_election_during_cutover_backfill(&mut self, now: Instant) -> bool {
        let bound = self
            .effective_election_timeout
            .saturating_mul(PENDING_CUTOVER_ELECTION_TIMEOUT_MULTIPLE);
        if now.saturating_duration_since(self.last_primary_activity) < bound {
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
        let routing = RuntimeRoutingState::new();
        assert!(
            PrimaryQuorumLeaseTracker::new(
                vec![voter(1)],
                Duration::from_millis(2_000),
                Duration::from_millis(2_500),
                routing.clone(),
                now,
            )
            .is_none(),
            "election_timeout < 1.5 * lease_duration must be rejected"
        );
        assert!(
            PrimaryQuorumLeaseTracker::new(
                vec![voter(1)],
                Duration::from_millis(2_000),
                Duration::from_millis(3_000),
                routing,
                now,
            )
            .is_some(),
            "election_timeout == 1.5 * lease_duration must be accepted"
        );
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
    fn pending_cutover_backfill_renewals_stop_one_lease_before_the_bounded_election() {
        // Manual clock: every instant is derived from `t0`.
        let t0 = Instant::now();
        let lease = Duration::from_millis(2_000);
        let mut coord = AutoFailoverCoordinator::new(
            vec![voter(1)],
            voter(1),
            lease,
            Duration::from_millis(3_000),
            t0,
        )
        .expect("coordinator");
        let bound = coord.effective_election_timeout() * PENDING_CUTOVER_ELECTION_TIMEOUT_MULTIPLE;
        let tick = Duration::from_nanos(1);
        assert!(coord.renews_acknowledgement_during_cutover_backfill(t0));
        assert!(coord.renews_acknowledgement_during_cutover_backfill(t0 + bound - lease - tick));
        // The exclusion a renewal starts lasts one lease period: the last one
        // allowed has lapsed when the bounded election is due.
        assert!(!coord.renews_acknowledgement_during_cutover_backfill(t0 + bound - lease));
        assert!(!coord.renews_acknowledgement_during_cutover_backfill(t0 + bound));
        assert!(coord.should_start_election_during_cutover_backfill(t0 + bound));
        // A frame actually received re-arms renewal with the election.
        coord.record_primary_activity(t0 + bound);
        assert!(coord.renews_acknowledgement_during_cutover_backfill(t0 + bound));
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
        let bound = effective * PENDING_CUTOVER_ELECTION_TIMEOUT_MULTIPLE;

        let tick = Duration::from_nanos(1);
        // Past the normal timeout a backfilling follower still waits...
        assert!(coord.should_start_election(t0 + effective));
        assert!(!coord.should_start_election_during_cutover_backfill(t0 + effective));
        assert!(!coord.should_start_election_during_cutover_backfill(t0 + bound - tick));
        // ...but only up to the bound, however long the backfill runs,
        assert!(coord.should_start_election_during_cutover_backfill(t0 + bound));
        // and then once per effective election timeout, not once per slice.
        assert!(!coord.should_start_election_during_cutover_backfill(t0 + bound + tick));
        assert!(
            !coord.should_start_election_during_cutover_backfill(t0 + bound + effective - tick)
        );
        assert!(coord.should_start_election_during_cutover_backfill(t0 + bound + effective));
        assert!(coord.should_start_election_during_cutover_backfill(t0 + bound * 10));

        // Only real primary activity moves the deadline, and it re-arms pacing.
        let heard = t0 + bound * 10 + tick;
        coord.record_primary_activity(heard);
        assert!(!coord.should_start_election_during_cutover_backfill(heard + bound - tick));
        assert!(coord.should_start_election_during_cutover_backfill(heard + bound));
    }

    #[cfg(feature = "test-fixtures")]
    #[test]
    fn lease_expiry_fences_attached_commit_coordinator_directly_f126() {
        let fence_handle = riffdb_commit::CoordinatorFenceHandle::new_accepting_for_test();
        let routing = RuntimeRoutingState::new();
        let t0 = Instant::now();
        let tracker = PrimaryQuorumLeaseTracker::new_with_coordinator_fence(
            vec![voter(1)],
            Duration::from_millis(1_000),
            Duration::from_millis(1_500),
            routing.clone(),
            Some(fence_handle.clone()),
            t0,
        )
        .expect("tracker");
        assert!(tracker.record_voter_acknowledgement(voter(1), t0));
        assert!(tracker.check_or_fence(t0 + Duration::from_millis(500)));
        assert_eq!(
            fence_handle.lifecycle_state(),
            riffdb_commit::CoordinatorLifecycleState::Accepting
        );
        // Once lease expires, BOTH routing readiness and the commit coordinator
        // must immediately transition to Fenced.
        assert!(!tracker.check_or_fence(t0 + Duration::from_millis(1_001)));
        assert!(tracker.is_fenced());
        assert_eq!(
            fence_handle.lifecycle_state(),
            riffdb_commit::CoordinatorLifecycleState::Fenced
        );
    }
}
