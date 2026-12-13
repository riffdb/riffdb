//! Fixture-only quiescence notifications for `ADR-0428` decision 7.2.
//!
//! Compiled strictly under `#[cfg(feature = "test-fixtures")]`; shipped binaries
//! never include this module (`./scripts/check-shipped-binary-features`).
//!
//! Background projection, columnar, and outbox workers signal this tracker when
//! they finish a pass with zero lag or zero pending work, letting the
//! differential noninterference harness settle both daemons explicitly using a
//! condition variable with zero sleeps.

use std::sync::{Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

#[derive(Default)]
struct QuiescenceState {
    projection_pass_count: u64,
    projection_settled_head: u64,
    columnar_pass_count: u64,
    columnar_settled_head: u64,
    outbox_idle_count: u64,
}

struct QuiescenceTracker {
    state: Mutex<QuiescenceState>,
    changed: Condvar,
}

static TRACKER: OnceLock<QuiescenceTracker> = OnceLock::new();

fn tracker() -> &'static QuiescenceTracker {
    TRACKER.get_or_init(|| QuiescenceTracker {
        state: Mutex::new(QuiescenceState::default()),
        changed: Condvar::new(),
    })
}

/// Records that `projection_worker` completed a clean pass at `head`.
pub(crate) fn note_projection_settled(head: u64) {
    let tracker = tracker();
    let mut state = tracker
        .state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    state.projection_pass_count = state.projection_pass_count.saturating_add(1);
    state.projection_settled_head = state.projection_settled_head.max(head);
    tracker.changed.notify_all();
}

/// Records that `columnar_worker` completed a clean pass with zero lag at `head`.
pub(crate) fn note_columnar_settled(head: u64) {
    let tracker = tracker();
    let mut state = tracker
        .state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    state.columnar_pass_count = state.columnar_pass_count.saturating_add(1);
    state.columnar_settled_head = state.columnar_settled_head.max(head);
    tracker.changed.notify_all();
}

/// Records that `outbox_worker` completed a clean pass with zero pending deliveries.
pub(crate) fn note_outbox_idle() {
    let tracker = tracker();
    let mut state = tracker
        .state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    state.outbox_idle_count = state.outbox_idle_count.saturating_add(1);
    tracker.changed.notify_all();
}

/// Waits on the quiescence condition variable until projection and columnar
/// workers have settled at or beyond `target_head` (and if any outbox worker
/// has reported idle, at least one fresh idle pass has completed when
/// `wait_outbox` is set), or returns an error on deadline expiry.
pub fn wait_for_quiescence(
    target_head: u64,
    wait_projection: bool,
    wait_columnar: bool,
    wait_outbox: bool,
    timeout: Duration,
) -> Result<(), String> {
    let tracker = tracker();
    let deadline = Instant::now() + timeout;
    let mut state = tracker
        .state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let initial_outbox = state.outbox_idle_count;
    loop {
        let projection_ok = !wait_projection || state.projection_settled_head >= target_head;
        let columnar_ok = !wait_columnar || state.columnar_settled_head >= target_head;
        let outbox_ok = !wait_outbox || state.outbox_idle_count > initial_outbox;
        if projection_ok && columnar_ok && outbox_ok {
            return Ok(());
        }
        let now = Instant::now();
        if now >= deadline {
            return Err(format!(
                "quiescence timeout waiting for head {target_head}: projection={} (need={wait_projection}), columnar={} (need={wait_columnar}), outbox_passes={} (initial={initial_outbox}, need={wait_outbox})",
                state.projection_settled_head, state.columnar_settled_head, state.outbox_idle_count
            ));
        }
        let remaining = deadline.saturating_duration_since(now);
        let (next, _) = tracker
            .changed
            .wait_timeout(state, remaining)
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state = next;
    }
}
