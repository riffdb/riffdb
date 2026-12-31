use super::*;
use riffdb_service::{CutoverPrepareRefusalClassV1, CutoverPrepareRefusalV1};
use riffdb_storage_api::ChangelogTransactionSequence;
use riffdb_types::DualFrontier;
use std::num::NonZeroU64;

struct Fixed(Option<Vec<CountingSet>>);

impl CutoverCountingSets for Fixed {
    fn counting_sets(&self) -> Option<Vec<CountingSet>> {
        self.0.clone()
    }
}

fn point(sequence: u64, seed: u8) -> ChangelogHistoryPointV3 {
    ChangelogHistoryPointV3::new(
        ChangelogTransactionSequence::new(sequence).unwrap(),
        [seed; 32],
        DualFrontier::INITIAL,
    )
}

fn operation() -> ContractMigrationOperationId {
    ContractMigrationOperationId::from_unix_milliseconds_and_random(1_785_000_000_000, [3; 10])
        .unwrap()
}

fn table(k: u32, sets: Option<Vec<CountingSet>>) -> Arc<CutoverQuorum> {
    CutoverQuorum::new(
        CutoverQuorumPolicy {
            k: NonZeroU32::new(k).unwrap(),
            quorum_ack_timeout: Duration::from_secs(5),
            voters: None,
        },
        Duration::from_secs(60),
        Box::new(Fixed(sets)),
    )
}

fn any_registered(size: usize) -> Option<Vec<CountingSet>> {
    Some(vec![CountingSet {
        size,
        members: None,
    }])
}

fn attempt_binding(attempt: u64) -> ProposalBinding {
    ProposalBinding {
        attempt: CutoverAttemptV1 {
            operation_id: operation(),
            attempt: NonZeroU64::new(attempt).unwrap(),
            cutover_sequence: NonZeroU64::new(101).unwrap(),
            cutover_history_hash: [9; 32],
        },
        predecessor: point(100, 1),
        epoch: 4,
    }
}

fn ready() -> CutoverStreamReportsV1 {
    CutoverStreamReportsV1 {
        stage_ready: Some(operation()),
        ..CutoverStreamReportsV1::NONE
    }
}

fn prepared(binding: &ProposalBinding) -> CutoverStreamReportsV1 {
    CutoverStreamReportsV1 {
        stage_ready: Some(operation()),
        prepared: Some(binding.attempt),
        refused: None,
    }
}

// req: MIG-023, REP-006
#[test]
fn the_activation_threshold_is_k_plus_one_or_the_whole_set() {
    let k = |k| NonZeroU32::new(k).unwrap();
    assert_eq!(activation_threshold(k(1), 1), 1);
    assert_eq!(activation_threshold(k(1), 2), 2);
    assert_eq!(activation_threshold(k(1), 3), 2);
    assert_eq!(activation_threshold(k(2), 5), 3);
    assert_eq!(activation_threshold(k(15), 4), 4);
}

// req: MIG-023
#[test]
fn readiness_needs_the_threshold_inside_the_lag_bound_and_is_renewed_by_each_open() {
    let quorum = table(1, any_registered(3));
    let now = Instant::now();
    let any = |_: ChangelogHistoryPointV3| true;
    let bound = READINESS_LAG_BOUND_SEQUENCES;
    let head = point(bound + 1_000, 7);
    quorum.record([1; 16], 4, point(1_000, 1), ready(), now);
    assert!(!quorum.ready(operation(), head, 4, now, &any), "one of two");
    // A follower beyond the lag bound does not count.
    quorum.record([2; 16], 4, point(999, 1), ready(), now);
    assert!(!quorum.ready(operation(), head, 4, now, &any), "lagging");
    quorum.record([2; 16], 4, point(bound + 999, 1), ready(), now);
    assert!(quorum.ready(operation(), head, 4, now, &any));
    // Nor does one whose frames to the head exceed the byte bound.
    let within_bytes = |after: ChangelogHistoryPointV3| after.sequence().get() != 1_000;
    assert!(
        !quorum.ready(operation(), head, 4, now, &within_bytes),
        "lagging in bytes"
    );
    // Another epoch's report does not count.
    assert!(!quorum.ready(operation(), head, 5, now, &any));
    // An open without the report leaves readiness.
    quorum.record(
        [2; 16],
        4,
        point(bound + 999, 1),
        CutoverStreamReportsV1::NONE,
        now,
    );
    assert!(!quorum.ready(operation(), head, 4, now, &any));
    // A report lives for its lifetime only.
    quorum.record([2; 16], 4, point(bound + 999, 1), ready(), now);
    assert!(!quorum.ready(operation(), head, 4, now + Duration::from_secs(61), &any));
    // Unknown counting sets are never ready (fail closed).
    let unknown = table(1, None);
    unknown.record([1; 16], 4, point(bound + 999, 1), ready(), now);
    assert!(!unknown.ready(operation(), head, 4, now, &any));
}

// req: MIG-023
#[test]
fn an_acknowledgement_on_the_open_stream_renews_the_latest_report_only() {
    let quorum = table(1, any_registered(1));
    let now = Instant::now();
    let later = now + Duration::from_secs(50);
    let expired = now + Duration::from_secs(61);
    let any = |_: ChangelogHistoryPointV3| true;
    let bound = READINESS_LAG_BOUND_SEQUENCES;
    let head = point(bound + 2_000, 7);
    // No report: an acknowledgement records nothing.
    quorum.renew([1; 16], 4, point(bound + 1_999, 1), now);
    assert!(!quorum.ready(operation(), head, 4, now, &any));
    // An open reports ready, lagging beyond the bound.
    quorum.record([1; 16], 4, point(1_000, 1), ready(), now);
    assert!(!quorum.ready(operation(), head, 4, now, &any), "lagging");
    // An acknowledgement under another epoch, or of an older point, does not
    // move the report.
    quorum.renew([1; 16], 5, point(bound + 1_999, 1), later);
    quorum.renew([1; 16], 4, point(999, 1), later);
    assert!(!quorum.ready(operation(), head, 4, now, &any));
    assert!(
        !quorum.ready(operation(), head, 4, expired, &any),
        "not renewed"
    );
    // One on the stream advances the position and renews the lifetime, and
    // keeps the open's readiness report.
    quorum.renew([1; 16], 4, point(bound + 1_999, 1), later);
    assert!(quorum.ready(operation(), head, 4, expired, &any));
    // A later open without the report leaves readiness; acknowledgements do
    // not restore it.
    quorum.record(
        [1; 16],
        4,
        point(bound + 1_999, 1),
        CutoverStreamReportsV1::NONE,
        later,
    );
    quorum.renew([1; 16], 4, point(bound + 2_000, 1), later);
    assert!(!quorum.ready(operation(), head, 4, later, &any));
}

// req: MIG-023, REP-006, CQA-003
#[test]
fn held_needs_prepared_members_at_p_for_this_attempt_and_readiness_never_counts() {
    let quorum = table(1, any_registered(2));
    let now = Instant::now();
    let binding = attempt_binding(2);
    quorum.record([1; 16], 4, binding.predecessor, ready(), now);
    quorum.record([2; 16], 4, binding.predecessor, ready(), now);
    assert_eq!(
        quorum.held_state(&binding, now),
        HeldState::Waiting,
        "readiness is not evidence for Held"
    );
    quorum.record([1; 16], 4, binding.predecessor, prepared(&binding), now);
    assert_eq!(quorum.held_state(&binding, now), HeldState::Waiting);
    // A report of an earlier attempt, a position other than P, or another
    // epoch does not count.
    quorum.record(
        [2; 16],
        4,
        binding.predecessor,
        prepared(&attempt_binding(1)),
        now,
    );
    assert_eq!(quorum.held_state(&binding, now), HeldState::Waiting);
    quorum.record([2; 16], 4, point(99, 1), prepared(&binding), now);
    assert_eq!(quorum.held_state(&binding, now), HeldState::Waiting);
    quorum.record([2; 16], 3, binding.predecessor, prepared(&binding), now);
    assert_eq!(quorum.held_state(&binding, now), HeldState::Waiting);
    quorum.record([2; 16], 4, binding.predecessor, prepared(&binding), now);
    assert_eq!(quorum.held_state(&binding, now), HeldState::Held);
    let counts = quorum.counts(operation(), Some(binding.predecessor), None, now);
    assert_eq!(counts.required, 2);
    assert_eq!(counts.stage_ready, 2);
    assert_eq!(counts.prepared, 0, "no proposal published yet");
    quorum.set_proposal(Some(binding));
    assert_eq!(
        quorum
            .counts(operation(), Some(binding.predecessor), None, now)
            .prepared,
        2
    );
}

// req: CQA-015
#[test]
fn local_mode_control_plane_epoch_reports_zero_followers_required_without_reports() {
    use riffdb_storage_api::control_store::{
        ControlAcknowledgementModeV1, ControlReplicationPolicyV1,
    };

    let quorum = table(
        2,
        Some(vec![CountingSet {
            size: 3,
            members: None,
        }]),
    );
    quorum.bind_designation_policy(Arc::new(|_| {
        Some(ControlReplicationPolicyV1 {
            mode: ControlAcknowledgementModeV1::Local,
            acknowledgement_count: 1,
            auto_failover: true,
        })
    }));
    let now = Instant::now();
    assert_eq!(quorum.counts(operation(), None, Some(1), now).required, 0);
    assert_eq!(quorum.counts(operation(), None, None, now).required, 0);
}

// req: MIG-023
#[test]
fn a_refusal_of_this_attempt_ends_the_wait_and_every_set_must_hold() {
    let quorum = table(
        1,
        Some(vec![
            CountingSet {
                size: 2,
                members: Some([[1; 16], [2; 16]].into_iter().collect()),
            },
            CountingSet {
                size: 2,
                members: Some([[3; 16], [4; 16]].into_iter().collect()),
            },
        ]),
    );
    let now = Instant::now();
    let binding = attempt_binding(1);
    for member in [[1; 16], [2; 16], [3; 16]] {
        quorum.record(member, 4, binding.predecessor, prepared(&binding), now);
    }
    assert_eq!(
        quorum.held_state(&binding, now),
        HeldState::Waiting,
        "the second set has one of two"
    );
    quorum.record([4; 16], 4, binding.predecessor, prepared(&binding), now);
    assert_eq!(quorum.held_state(&binding, now), HeldState::Held);
    quorum.record(
        [4; 16],
        4,
        binding.predecessor,
        CutoverStreamReportsV1 {
            refused: Some(CutoverPrepareRefusalV1 {
                operation_id: operation(),
                attempt: binding.attempt.attempt,
                class: CutoverPrepareRefusalClassV1::TrialFailed,
            }),
            ..CutoverStreamReportsV1::NONE
        },
        now,
    );
    assert_eq!(quorum.held_state(&binding, now), HeldState::Refused);
    // A member outside every set changes nothing.
    let outside = table(
        1,
        Some(vec![CountingSet {
            size: 1,
            members: Some([[1; 16]].into_iter().collect()),
        }]),
    );
    outside.record([9; 16], 4, binding.predecessor, prepared(&binding), now);
    assert_eq!(outside.held_state(&binding, now), HeldState::Waiting);
}

// One deadline per attempt (`ADR-0380` Amendment 3 item 1): the instant the
// gate enters proposal mode plus the park ceiling less the swap budget.
// req: MIG-022
#[test]
fn the_hold_deadline_is_the_park_ceiling_less_the_swap_budget_after_the_proposal_opens() {
    let budget = Duration::from_millis(riffdb_storage_api::CUTOVER_HOLD_MAX_DURATION_MS)
        - PROPOSAL_SWAP_BUDGET;
    assert_eq!(budget, Duration::from_millis(1_450));
    let before = Instant::now();
    let deadline = HoldDeadline::starting_now();
    let after = Instant::now();
    assert!(deadline.instant() >= before + budget);
    assert!(deadline.instant() <= after + budget);
    assert!(!deadline.passed());
}

// A step bounded by the deadline ends when it passes, and one that finishes
// first returns its output.
// req: MIG-022
#[tokio::test]
async fn a_step_bounded_by_the_hold_deadline_stops_at_it() {
    let deadline = HoldDeadline::starting_now();
    assert_eq!(deadline.bound(async { 7 }).await, Some(7));
    let started = Instant::now();
    assert_eq!(deadline.bound(std::future::pending::<()>()).await, None);
    assert!(deadline.passed());
    assert!(started.elapsed() < Duration::from_secs(3));
}

// req: MIG-023
#[tokio::test(start_paused = true)]
async fn the_wait_wakes_on_each_report_and_ends_at_the_deadline() {
    let quorum = table(1, any_registered(1));
    let binding = attempt_binding(1);
    let notify = tokio::sync::Notify::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let waiting = quorum.wait_held(&binding, deadline, || false, &notify);
    tokio::pin!(waiting);
    assert!(
        futures_util::FutureExt::now_or_never(waiting.as_mut()).is_none(),
        "nothing is prepared yet"
    );
    quorum.record(
        [1; 16],
        4,
        binding.predecessor,
        prepared(&binding),
        Instant::now(),
    );
    assert_eq!(waiting.await, ProposalWait::Held);
    let unprepared = table(1, any_registered(1));
    assert_eq!(
        unprepared
            .wait_held(&binding, deadline, || false, &notify)
            .await,
        ProposalWait::Deadline
    );
}

// An acknowledgement admitted before a freeze keeps the freeze from reading
// `P` until it finished, and none is admitted once the freeze began
// (`ADR-0380` decisions 5 and 8). Deterministic schedule: each step is
// polled once, with no time passing.
// req: MIG-023
#[test]
fn a_freeze_admits_no_acknowledgement_and_waits_for_those_admitted_before_it() {
    fn poll(future: &mut std::pin::Pin<Box<dyn std::future::Future<Output = ()> + '_>>) -> bool {
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        future.as_mut().poll(&mut context).is_ready()
    }
    let rows = HoldRowGate::new();
    let first = rows
        .admit_acknowledgement()
        .expect("admitted before any freeze");
    let second = rows
        .admit_acknowledgement()
        .expect("admitted before any freeze");
    let freeze = rows.begin_freeze();
    assert!(rows.frozen());
    assert!(
        rows.admit_acknowledgement().is_none(),
        "no acknowledgement is admitted once the freeze began"
    );
    let mut drain: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + '_>> =
        Box::pin(rows.drain_acknowledgements());
    assert!(
        !poll(&mut drain),
        "two admitted acknowledgements are in flight"
    );
    drop(first);
    assert!(
        !poll(&mut drain),
        "one admitted acknowledgement is in flight"
    );
    drop(second);
    assert!(poll(&mut drain), "every admitted acknowledgement finished");
    drop(drain);
    drop(freeze);
    assert!(!rows.frozen());
    assert!(
        rows.admit_acknowledgement().is_some(),
        "the freeze ended and acknowledgements are admitted again"
    );
}

// ADR-0416 decision 2: an open's cutover reports are recorded when its
// acknowledgement is applied, so a slow earlier open can be applied after a
// later one. Its older reports never replace the later open's.
// req: MIG-023, REP-006
#[test]
fn a_delayed_earlier_open_never_overwrites_a_later_opens_reports() {
    let quorum = table(1, any_registered(1));
    let now = Instant::now();
    let any = |_: ChangelogHistoryPointV3| true;
    let head = point(1_000, 7);
    let earlier = quorum.stamp_open();
    let later = quorum.stamp_open();
    // The later open, at the same point, reports the stage ready first.
    quorum.record_opened(later, [1; 16], 4, point(1_000, 1), ready(), now);
    assert!(quorum.ready(operation(), head, 4, now, &any));
    // The earlier open, with no report, is applied after it.
    quorum.record_opened(
        earlier,
        [1; 16],
        4,
        point(1_000, 1),
        CutoverStreamReportsV1::NONE,
        now,
    );
    assert!(
        quorum.ready(operation(), head, 4, now, &any),
        "the earlier open's reports replaced the later open's"
    );
    // A still later open replaces them.
    quorum.record_opened(
        quorum.stamp_open(),
        [1; 16],
        4,
        point(1_000, 1),
        CutoverStreamReportsV1::NONE,
        now,
    );
    assert!(!quorum.ready(operation(), head, 4, now, &any));
}
