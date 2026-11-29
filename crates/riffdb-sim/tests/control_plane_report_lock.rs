//! The acknowledgement, release and report ordering of ADR-0387 annex 4.1,
//! over Shuttle, at the granularity of its atomic steps.
//!
//! `control_plane_schedule` runs each protocol step as one event; here the
//! steps of one acknowledgement, one release and one vote interleave:
//!
//! - a follower's applier checks its vote cell before it applies a frame,
//!   makes the frame durable, then takes the report lock, reads the cell
//!   again and acknowledges only if the vote still maps to the frame's epoch;
//! - a primary makes its head durable, then reads its own vote cell and
//!   releases only if the vote still maps to its epoch;
//! - an elector's `save_vote` publishes the cell, and the member's report then
//!   reads its durable frontier under the same lock.
//!
//! The vote cells and durable heads are sequentially consistent atomics, as
//! the annex allows in place of the lock. Each run checks that a released
//! commit is in the designee's history (decision 6(d)): the designee of the
//! new term ranks at or above every report its majority sent. Negative
//! controls drop one re-read each (the applier acknowledging on its
//! pre-check alone; the primary reading its cell before its head is durable)
//! and are caught by that check. Non-vacuity is counted per scenario.

// req: CPC-004, CPC-005

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering as Counted};

use shuttle::sync::Mutex;
use shuttle::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use shuttle::thread;

/// Schedules explored per scenario, from a frozen seed.
const BUDGET: usize = 3_000;
const SEED: u64 = 0x0387_0041;

/// The epoch-1 commit c, at sequence 1.
const C: u64 = 1;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Variant {
    Correct,
    /// The applier acknowledges on its pre-check alone, without reading the
    /// vote cell again once the frame is durable.
    AckOnPreCheckOnly,
    /// The primary reads its vote cell before its head is durable.
    ReleaseCheckedBeforeDurable,
}

/// One member's vote cell, durable received head and report lock.
struct Member {
    vote: AtomicU64,
    durable: AtomicU64,
    report_lock: Mutex<()>,
}

impl Member {
    fn new() -> Self {
        Self {
            vote: AtomicU64::new(1),
            durable: AtomicU64::new(0),
            report_lock: Mutex::new(()),
        }
    }

    /// `save_vote` for the new term, then the frontier report under the
    /// report lock.
    fn vote_and_report(&self, term: u64) -> u64 {
        self.vote.store(term, Ordering::SeqCst);
        let _guard = self.report_lock.lock().expect("report lock");
        self.durable.load(Ordering::SeqCst)
    }
}

/// Counts a correct run's event (controls run alongside in other tests).
fn count(variant: Variant, counter: &AtomicUsize) {
    if variant == Variant::Correct {
        counter.fetch_add(1, Counted::Relaxed);
    }
}

/// Runs in which the follower's re-read refused an acknowledgement.
static ACK_SUPPRESSED: AtomicUsize = AtomicUsize::new(0);
/// Runs in which the follower's pre-check refused the frame.
static FRAME_REFUSED: AtomicUsize = AtomicUsize::new(0);
/// Follower scenario runs in which c was released and the designee held it.
static FOLLOWER_RELEASED: AtomicUsize = AtomicUsize::new(0);
/// Runs in which the primary's re-read refused the release.
static RELEASE_REFUSED: AtomicUsize = AtomicUsize::new(0);
/// Primary scenario runs in which c was released and the designee held it.
static PRIMARY_RELEASED: AtomicUsize = AtomicUsize::new(0);

/// Term 2 is elected by the follower F and a node holding nothing, so F's
/// report decides; the primary P (not asked) releases c once F acknowledges.
fn follower_scenario(variant: Variant) {
    let follower = Arc::new(Member::new());
    let acked = Arc::new(AtomicU64::new(0));
    let released = Arc::new(AtomicBool::new(false));

    let applier = {
        let (follower, acked) = (Arc::clone(&follower), Arc::clone(&acked));
        thread::spawn(move || {
            // A newly received frame below the vote's epoch is refused.
            if follower.vote.load(Ordering::SeqCst) != 1 {
                count(variant, &FRAME_REFUSED);
                return;
            }
            follower.durable.store(C, Ordering::SeqCst);
            if variant == Variant::AckOnPreCheckOnly {
                acked.store(C, Ordering::SeqCst);
                return;
            }
            let _guard = follower.report_lock.lock().expect("report lock");
            if follower.vote.load(Ordering::SeqCst) == 1 {
                acked.store(C, Ordering::SeqCst);
            } else {
                count(variant, &ACK_SUPPRESSED);
            }
        })
    };
    let primary = {
        let (acked, released) = (Arc::clone(&acked), Arc::clone(&released));
        thread::spawn(move || {
            // P's head is durable and its vote stays at 1: only the
            // acknowledgement decides. It waits a bounded number of yields.
            for _ in 0..4 {
                if acked.load(Ordering::SeqCst) >= C {
                    released.store(true, Ordering::SeqCst);
                    return;
                }
                thread::yield_now();
            }
        })
    };
    // The other voter of term 2 holds nothing, so F's report is the
    // designee's head.
    let designee = follower.vote_and_report(2);
    applier.join().expect("applier");
    primary.join().expect("primary");
    if released.load(Ordering::SeqCst) {
        assert!(
            designee >= C,
            "the designee lacks released c (report {designee})"
        );
        count(variant, &FOLLOWER_RELEASED);
    }
}

/// Term 2 is elected by the primary P and a node holding nothing, so P's
/// report decides; F has acknowledged c before P's own head is durable.
fn primary_scenario(variant: Variant) {
    let primary = Arc::new(Member::new());
    let released = Arc::new(AtomicBool::new(false));

    let writer = {
        let (primary, released) = (Arc::clone(&primary), Arc::clone(&released));
        thread::spawn(move || {
            // F's acknowledgement of c has already arrived.
            let early = primary.vote.load(Ordering::SeqCst) == 1;
            primary.durable.store(C, Ordering::SeqCst);
            let fenced = if variant == Variant::ReleaseCheckedBeforeDurable {
                early
            } else {
                primary.vote.load(Ordering::SeqCst) == 1
            };
            if fenced {
                released.store(true, Ordering::SeqCst);
            } else {
                count(variant, &RELEASE_REFUSED);
            }
        })
    };
    // The other voter of term 2 holds nothing, so P's report is the
    // designee's head.
    let designee = primary.vote_and_report(2);
    writer.join().expect("writer");
    if released.load(Ordering::SeqCst) {
        assert!(
            designee >= C,
            "the designee lacks released c (report {designee})"
        );
        count(variant, &PRIMARY_RELEASED);
    }
}

fn explore(model: impl Fn() + Send + Sync + 'static) {
    shuttle::check_random_with_seed(model, SEED, BUDGET);
}

/// The message of the first violated check some schedule reaches, if any.
fn caught(model: impl Fn() + Send + Sync + 'static) -> Option<String> {
    let payload =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| explore(model))).err()?;
    Some(
        payload
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| {
                payload
                    .downcast_ref::<&str>()
                    .map(|text| (*text).to_owned())
            })
            .unwrap_or_default(),
    )
}

#[test]
fn a_follower_acknowledges_only_under_the_vote_it_applied_at() {
    explore(|| follower_scenario(Variant::Correct));
    let counts = [
        (
            "acknowledgement suppressed by the re-read",
            ACK_SUPPRESSED.load(Counted::Relaxed),
        ),
        (
            "frame refused by the pre-check",
            FRAME_REFUSED.load(Counted::Relaxed),
        ),
        (
            "released and held",
            FOLLOWER_RELEASED.load(Counted::Relaxed),
        ),
    ];
    eprintln!("follower scenario over {BUDGET} schedules: {counts:?}");
    for (name, reached) in counts {
        assert!(reached > 0, "no schedule reached: {name}");
    }
}

#[test]
fn a_primary_releases_only_under_the_vote_its_durable_head_was_read_at() {
    explore(|| primary_scenario(Variant::Correct));
    let counts = [
        (
            "release refused by the re-read",
            RELEASE_REFUSED.load(Counted::Relaxed),
        ),
        ("released and held", PRIMARY_RELEASED.load(Counted::Relaxed)),
    ];
    eprintln!("primary scenario over {BUDGET} schedules: {counts:?}");
    for (name, reached) in counts {
        assert!(reached > 0, "no schedule reached: {name}");
    }
}

#[test]
fn an_acknowledgement_on_the_pre_check_alone_is_caught() {
    let message = caught(|| follower_scenario(Variant::AckOnPreCheckOnly))
        .expect("the broken acknowledgement is caught within the budget");
    assert!(
        message.contains("the designee lacks released c"),
        "caught by another check: {message}"
    );
}

#[test]
fn a_release_fenced_before_the_head_is_durable_is_caught() {
    let message = caught(|| primary_scenario(Variant::ReleaseCheckedBeforeDurable))
        .expect("the broken release is caught within the budget");
    assert!(
        message.contains("the designee lacks released c"),
        "caught by another check: {message}"
    );
}
