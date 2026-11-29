#![forbid(unsafe_code)]

//! Shuttle-explored schedules of the production `CutoverHoldGate` in
//! proposal mode and its paced release (`ADR-0380` decisions 3 and 10).
//!
//! Each schedule drives the real gate from several shuttle threads. The gate
//! takes its own lock only inside each call and never across a yield, so
//! the explored interleavings are those of the gate's calls and of the
//! callers holding and returning permits.

#![cfg(feature = "shuttle")]

// req: MIG-022, CQA-004, CQA-007

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc as StdArc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use riffdb_api_grpc::{CutoverInFlightGuard, CutoverPermitAttempt};
use riffdb_errors::PublicError;
use riffdb_server::cutover_hold_gate::CutoverHoldGate;
use riffdb_types::CutoverHoldClassV1;
use shuttle::sync::Arc;
use shuttle::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use shuttle::thread;

const ITERATIONS: usize = 400;

/// Polls `future` to completion, yielding to the shuttle scheduler while it
/// is pending, so another shuttle thread can make the progress it waits on.
fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    let mut cx = Context::from_waker(Waker::noop());
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
            return output;
        }
        thread::yield_now();
    }
}

type Parked = Pin<Box<dyn Future<Output = Result<CutoverInFlightGuard, PublicError>> + Send>>;

fn acquire(gate: &StdArc<CutoverHoldGate>, class: CutoverHoldClassV1) -> CutoverInFlightGuard {
    match gate.try_acquire(class) {
        CutoverPermitAttempt::Immediate(guard) => guard,
        CutoverPermitAttempt::Parked(parked) => {
            let parked: Parked = parked;
            block_on(parked).expect("a parked caller is released, never failed")
        }
        CutoverPermitAttempt::Rejected(_) => panic!("the waiter cap is never reached here"),
    }
}

/// The parked future arms a tokio timer for the hold ceiling; the ceiling
/// never elapses in these schedules, but the timer needs a runtime handle.
fn with_timer_runtime(body: impl FnOnce()) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("timer runtime");
    let _entered = runtime.enter();
    body();
}

// While a proposal is open no write is admitted after the in-flight writes
// drained, reads and controls never park, and every parked writer completes
// after the release with no permit leaked.
#[test]
fn a_proposal_parks_every_later_write_lets_reads_through_and_leaks_nothing() {
    shuttle::check_random(
        || {
            with_timer_runtime(|| {
                let gate = StdArc::new(CutoverHoldGate::with_bounds(64, Duration::from_secs(60)));
                let frozen = Arc::new(AtomicBool::new(false));
                let writes_inside = Arc::new(AtomicUsize::new(0));
                let writers = (0..3)
                    .map(|_| {
                        let gate = StdArc::clone(&gate);
                        let frozen = Arc::clone(&frozen);
                        let writes_inside = Arc::clone(&writes_inside);
                        thread::spawn(move || {
                            let guard = acquire(&gate, CutoverHoldClassV1::Write);
                            assert!(
                                !frozen.load(Ordering::SeqCst),
                                "a write was admitted while the proposal was frozen"
                            );
                            writes_inside.fetch_add(1, Ordering::SeqCst);
                            thread::yield_now();
                            writes_inside.fetch_sub(1, Ordering::SeqCst);
                            drop(guard);
                        })
                    })
                    .collect::<Vec<_>>();

                gate.begin_proposal();
                block_on(gate.wait_for_in_flight_drain());
                assert_eq!(writes_inside.load(Ordering::SeqCst), 0);
                frozen.store(true, Ordering::SeqCst);

                let readers = (0..2)
                    .map(|index| {
                        let gate = StdArc::clone(&gate);
                        thread::spawn(move || {
                            let class = if index == 0 {
                                CutoverHoldClassV1::Read
                            } else {
                                CutoverHoldClassV1::Control
                            };
                            match gate.try_acquire(class) {
                                CutoverPermitAttempt::Immediate(guard) => {
                                    thread::yield_now();
                                    drop(guard);
                                }
                                _ => panic!("a {class:?} parked while a proposal was open"),
                            }
                        })
                    })
                    .collect::<Vec<_>>();
                for reader in readers {
                    reader.join().expect("reader");
                }
                assert_eq!(writes_inside.load(Ordering::SeqCst), 0);
                frozen.store(false, Ordering::SeqCst);
                gate.release_hold();
                for writer in writers {
                    writer.join().expect("writer");
                }
                assert_eq!(gate.in_flight_count(), 0);
                assert_eq!(gate.parked_waiter_count(), 0);
                assert!(!gate.is_holding());
            });
        },
        ITERATIONS,
    );
}

// The swap closes reads too: once a swap hold drained, nothing is in
// flight until it is released.
#[test]
fn the_swap_parks_reads_and_drains_them_before_it_proceeds() {
    shuttle::check_random(
        || {
            with_timer_runtime(|| {
                let gate = StdArc::new(CutoverHoldGate::with_bounds(64, Duration::from_secs(60)));
                let swapping = Arc::new(AtomicBool::new(false));
                let callers = [
                    CutoverHoldClassV1::Read,
                    CutoverHoldClassV1::Write,
                    CutoverHoldClassV1::Control,
                ]
                .into_iter()
                .map(|class| {
                    let gate = StdArc::clone(&gate);
                    let swapping = Arc::clone(&swapping);
                    thread::spawn(move || {
                        let guard = acquire(&gate, class);
                        assert!(
                            !swapping.load(Ordering::SeqCst),
                            "a {class:?} was admitted during the swap"
                        );
                        thread::yield_now();
                        drop(guard);
                    })
                })
                .collect::<Vec<_>>();
                gate.begin_proposal();
                gate.begin_hold();
                block_on(gate.wait_for_in_flight_drain());
                assert_eq!(gate.in_flight_count(), 0);
                swapping.store(true, Ordering::SeqCst);
                thread::yield_now();
                swapping.store(false, Ordering::SeqCst);
                gate.release_hold();
                for caller in callers {
                    caller.join().expect("caller");
                }
                assert_eq!(gate.in_flight_count(), 0);
                assert_eq!(gate.parked_waiter_count(), 0);
            });
        },
        ITERATIONS,
    );
}

// Release is paced: parked callers and writers arriving during the release
// never have more than the window in flight, and all of them complete.
#[test]
fn the_release_never_lets_more_than_the_window_through_at_once() {
    const WINDOW: usize = 2;
    shuttle::check_random(
        || {
            with_timer_runtime(|| {
                let gate = StdArc::new(CutoverHoldGate::with_release_window(
                    64,
                    Duration::from_secs(60),
                    WINDOW,
                ));
                gate.begin_hold();
                let inside = Arc::new(AtomicUsize::new(0));
                let most = Arc::new(AtomicUsize::new(0));
                let parked = Arc::new(AtomicUsize::new(0));
                let spawn_writer = |count_parked: bool| {
                    let gate = StdArc::clone(&gate);
                    let inside = Arc::clone(&inside);
                    let most = Arc::clone(&most);
                    let parked = Arc::clone(&parked);
                    thread::spawn(move || {
                        let guard = match gate.try_acquire(CutoverHoldClassV1::Write) {
                            CutoverPermitAttempt::Immediate(guard) => guard,
                            CutoverPermitAttempt::Parked(future) => {
                                if count_parked {
                                    parked.fetch_add(1, Ordering::SeqCst);
                                }
                                let future: Parked = future;
                                block_on(future).expect("released")
                            }
                            CutoverPermitAttempt::Rejected(_) => panic!("cap not reached"),
                        };
                        // Only the parked group is paced; a writer arriving
                        // once the queue is empty proceeds as in steady state.
                        if count_parked {
                            let now = inside.fetch_add(1, Ordering::SeqCst) + 1;
                            most.fetch_max(now, Ordering::SeqCst);
                        }
                        thread::yield_now();
                        if count_parked {
                            inside.fetch_sub(1, Ordering::SeqCst);
                        }
                        drop(guard);
                    })
                };
                let first = (0..5).map(|_| spawn_writer(true)).collect::<Vec<_>>();
                while parked.load(Ordering::SeqCst) < first.len() {
                    thread::yield_now();
                }
                gate.release_hold();
                let late = (0..2).map(|_| spawn_writer(false)).collect::<Vec<_>>();
                for writer in first.into_iter().chain(late) {
                    writer.join().expect("writer");
                }
                assert!(
                    most.load(Ordering::SeqCst) <= WINDOW,
                    "{} callers were in flight at once during a paced release",
                    most.load(Ordering::SeqCst)
                );
                assert_eq!(gate.in_flight_count(), 0);
                assert_eq!(gate.parked_waiter_count(), 0);
            });
        },
        ITERATIONS,
    );
}
