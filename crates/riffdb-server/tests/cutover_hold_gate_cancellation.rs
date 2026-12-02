#![forbid(unsafe_code)]

//! Deterministic cancellation and schedule regressions for `CutoverHoldGate`
//! (`ADR-0352` Decision 1.4, `MIG-022`).

// req: MIG-022, REC-001

use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use riffdb_api_grpc::CutoverPermitAttempt;
use riffdb_server::cutover_hold_gate::CutoverHoldGate;

#[tokio::test]
async fn cancelling_notified_parked_waiter_before_resume_releases_in_flight_permit_and_unblocks_next_cutover()
 {
    let gate = Arc::new(CutoverHoldGate::with_bounds(8, Duration::from_secs(3)));
    gate.begin_hold();
    assert!(gate.is_holding());

    let mut parked = match gate.try_acquire(riffdb_types::CutoverHoldClassV1::Write) {
        CutoverPermitAttempt::Parked(fut) => fut,
        other => panic!("expected Parked while holding, got {}", describe(&other)),
    };

    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    assert!(
        matches!(parked.as_mut().poll(&mut cx), Poll::Pending),
        "waiter must park while hold gate is active"
    );
    assert_eq!(gate.parked_waiter_count(), 1);
    assert_eq!(gate.in_flight_count(), 0);

    // Release hold: sends notification/permit into the oneshot channel before
    // the caller task gets a chance to poll `parked` again.
    gate.release_hold();
    assert!(!gate.is_holding());

    // Cancel/drop the request future before it ever resumes polling.
    drop(parked);

    assert_eq!(
        gate.in_flight_count(),
        0,
        "cancelling a notified parked waiter before resume must not leak in_flight permits"
    );

    // A subsequent cutover hold must drain immediately without hanging.
    gate.begin_hold();
    tokio::time::timeout(Duration::from_millis(200), gate.wait_for_in_flight_drain())
        .await
        .expect("subsequent cutover wait_for_in_flight_drain must resolve immediately");
    gate.release_hold();
}

#[tokio::test]
async fn cancelling_queued_parked_waiters_reclaims_waiter_slots_immediately() {
    let gate = Arc::new(CutoverHoldGate::with_bounds(2, Duration::from_secs(3)));
    gate.begin_hold();

    let mut waiter_1 = match gate.try_acquire(riffdb_types::CutoverHoldClassV1::Write) {
        CutoverPermitAttempt::Parked(fut) => fut,
        other => panic!("expected Parked #1, got {}", describe(&other)),
    };
    let mut waiter_2 = match gate.try_acquire(riffdb_types::CutoverHoldClassV1::Write) {
        CutoverPermitAttempt::Parked(fut) => fut,
        other => panic!("expected Parked #2, got {}", describe(&other)),
    };
    assert!(
        matches!(
            gate.try_acquire(riffdb_types::CutoverHoldClassV1::Write),
            CutoverPermitAttempt::Rejected(_)
        ),
        "third waiter must reject while max_waiters=2 slots are occupied"
    );

    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    assert!(matches!(waiter_1.as_mut().poll(&mut cx), Poll::Pending));
    assert!(matches!(waiter_2.as_mut().poll(&mut cx), Poll::Pending));

    // Drop both parked futures while gate is still holding.
    drop(waiter_1);
    drop(waiter_2);

    assert_eq!(
        gate.parked_waiter_count(),
        0,
        "cancelled parked futures must be evicted from the waiter queue on drop"
    );
    assert_eq!(gate.in_flight_count(), 0);

    // New arrivals can now park cleanly and resume in FIFO order on release.
    let waiter_3 = match gate.try_acquire(riffdb_types::CutoverHoldClassV1::Write) {
        CutoverPermitAttempt::Parked(fut) => fut,
        other => panic!(
            "expected Parked #3 after slot reclaim, got {}",
            describe(&other)
        ),
    };
    gate.release_hold();
    let guard_3 = waiter_3.await.expect("resumed waiter acquires guard");
    assert_eq!(gate.in_flight_count(), 1);
    drop(guard_3);
    assert_eq!(gate.in_flight_count(), 0);
}

// Before the cutover activates a parked write is refused retryably at the
// park ceiling; once the hold is committed to its swap (`ADR-0380`
// Amendment 3 item 3) it waits past the ceiling for the release, and the
// next proposal restores the ceiling.
// req: MIG-022
#[tokio::test(start_paused = true)]
async fn a_committed_hold_keeps_parked_writes_past_the_ceiling_until_the_release() {
    let gate = Arc::new(CutoverHoldGate::with_bounds(8, Duration::from_secs(3)));
    let park = |gate: &Arc<CutoverHoldGate>| match gate
        .try_acquire(riffdb_types::CutoverHoldClassV1::Write)
    {
        CutoverPermitAttempt::Parked(fut) => fut,
        other => panic!("expected Parked while proposing, got {}", describe(&other)),
    };

    gate.begin_proposal();
    let uncommitted = park(&gate);
    let refused = tokio::time::timeout(Duration::from_secs(4), uncommitted)
        .await
        .expect("the ceiling answers an uncommitted park");
    assert_eq!(
        refused.err().map(|error| error.kind()),
        Some(riffdb_errors::PublicErrorKind::StorageUnavailable)
    );
    gate.release_hold();
    assert!(!gate.is_committed());

    gate.begin_proposal();
    let committed = tokio::spawn(park(&gate));
    tokio::task::yield_now().await;
    gate.commit_hold();
    assert!(gate.is_committed());
    gate.begin_hold();
    tokio::time::advance(Duration::from_secs(10)).await;
    assert!(
        !committed.is_finished(),
        "a write parked behind a committed swap outlives the ceiling"
    );
    gate.release_hold();
    let guard = committed
        .await
        .expect("the parked task")
        .expect("released onto the successor");
    drop(guard);
    assert!(!gate.is_committed(), "the release ended the commitment");

    gate.begin_proposal();
    let next = park(&gate);
    assert!(
        tokio::time::timeout(Duration::from_secs(4), next)
            .await
            .expect("the next proposal's ceiling applies")
            .is_err()
    );
    gate.release_hold();
}

fn describe(attempt: &CutoverPermitAttempt) -> &'static str {
    match attempt {
        CutoverPermitAttempt::Immediate(_) => "Immediate",
        CutoverPermitAttempt::Parked(_) => "Parked",
        CutoverPermitAttempt::Rejected(_) => "Rejected",
    }
}
