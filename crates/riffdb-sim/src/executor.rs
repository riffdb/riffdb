//! Seeded single-threaded deterministic `Future` executor (ADR-0423 decision 1).
//!
//! Runs N simulated nodes in one thread with no tokio runtime, no OS threads,
//! no ambient clocks, and no hash-randomized collections (`SIM-001`, `SIM-007`).
//! Every scheduling choice, timer firing, and entropy draw is driven by a
//! [`SplitMix64`] PRNG and folded into a running [`TraceHash`].

use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::Wake;

use crate::rng::SplitMix64;
use crate::trace::TraceHash;

/// Trace tags folded into [`TraceHash`] by the executor (`SIM-001`).
const TAG_SPAWN: u64 = 0x5101;
const TAG_POLL: u64 = 0x5102;
const TAG_COMPLETE: u64 = 0x5103;
const TAG_TIMER_SET: u64 = 0x5104;
const TAG_TIMER_FIRE: u64 = 0x5105;
const TAG_CLOCK_ADVANCE: u64 = 0x5106;
const TAG_NODE_CRASH: u64 = 0x5107;
const TAG_ENTROPY: u64 = 0x5108;
const TAG_EVENT: u64 = 0x5109;

/// Opaque simulated node identifier inside the executor (0 = global/harness).
pub type SimNodeKey = u64;

/// Opaque task identifier inside the executor.
pub type SimTaskId = u64;

/// Callback installed per node to enter that node's thread-local port/host
/// scopes for the duration of a single `Future::poll`.
pub type NodeScopeEnter = Arc<dyn Fn() -> Box<dyn std::any::Any> + Send + Sync>;

/// Per-node clock configuration: a signed rate error in parts per million
/// (`[-rho_ppm, +rho_ppm]`) and an optional pause offset for monotonic clock
/// suspension testing.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SimClockSkew {
    /// Rate error in parts per million (`0` = exact real time, `+500` = +0.05%).
    pub rate_error_ppm: i64,
    /// Cumulative nanoseconds the node's monotonic clock was frozen (while
    /// `CLOCK_BOOTTIME` kept counting).
    pub suspended_nanos: u64,
    /// Initial clock offset in nanoseconds so node clocks don't share zero.
    pub origin_offset_nanos: u64,
}

impl SimClockSkew {
    /// Maps global simulated real time `global_nanos` to this node's
    /// `CLOCK_BOOTTIME` reading (counts suspension, applies rate error).
    #[must_use]
    pub fn boottime_nanos(&self, global_nanos: u64) -> u64 {
        let scaled = scale_ppm(global_nanos, self.rate_error_ppm);
        self.origin_offset_nanos.saturating_add(scaled)
    }

    /// Maps global simulated real time `global_nanos` to this node's
    /// monotonic `SeamClock` reading (freezes during suspension, applies rate error).
    #[must_use]
    pub fn monotonic_nanos(&self, global_nanos: u64) -> u64 {
        let active = global_nanos.saturating_sub(self.suspended_nanos);
        let scaled = scale_ppm(active, self.rate_error_ppm);
        self.origin_offset_nanos.saturating_add(scaled)
    }

    /// Converts a node-local monotonic deadline back to the earliest global
    /// simulated real time at which `self.monotonic_nanos(t) >= target_local`.
    #[must_use]
    pub fn global_time_for_local(&self, target_local: u64) -> u64 {
        let local_elapsed = target_local.saturating_sub(self.origin_offset_nanos);
        let denom = (1_000_000_i128 + i128::from(self.rate_error_ppm)).max(1);
        let active = ((u128::from(local_elapsed) * 1_000_000_u128)
            .div_ceil(u128::try_from(denom).unwrap_or(1_000_000)))
        .min(u128::from(u64::MAX));
        u64::try_from(active)
            .unwrap_or(u64::MAX)
            .saturating_add(self.suspended_nanos)
    }
}

fn scale_ppm(nanos: u64, rate_error_ppm: i64) -> u64 {
    let factor = (1_000_000_i128 + i128::from(rate_error_ppm)).max(1);
    let product = (u128::from(nanos) * u128::try_from(factor).unwrap_or(1_000_000)) / 1_000_000;
    u64::try_from(product).unwrap_or(u64::MAX)
}

struct TaskEntry {
    node: SimNodeKey,
    future: Pin<Box<dyn Future<Output = ()> + Send + 'static>>,
    aborted: Arc<AtomicBool>,
    finished: Arc<AtomicBool>,
}

struct TimerEntry {
    node: SimNodeKey,
    fired: Arc<AtomicBool>,
    waker: Arc<Mutex<Option<Waker>>>,
}

/// Shared interior state of [`SimExecutor`], guarded by a synchronous mutex
/// (never held across a `Future::poll`).
struct ExecutorInner {
    rng: SplitMix64,
    trace: TraceHash,
    global_nanos: u64,
    next_task_id: SimTaskId,
    next_timer_id: u64,
    node_clocks: BTreeMap<SimNodeKey, SimClockSkew>,
    node_scopes: BTreeMap<SimNodeKey, NodeScopeEnter>,
    node_sync_latency: BTreeMap<SimNodeKey, Duration>,
    tasks: BTreeMap<SimTaskId, TaskEntry>,
    ready: BTreeSet<SimTaskId>,
    /// Keyed by `(fire_at_global_nanos, timer_id)` for deterministic ordering.
    timers: BTreeMap<(u64, u64), TimerEntry>,
    /// Count of polled steps executed so far.
    steps: u64,
}

impl ExecutorInner {
    fn lock_state(state: &Arc<Mutex<Self>>) -> std::sync::MutexGuard<'_, Self> {
        state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

struct TaskWaker {
    task_id: SimTaskId,
    inner: Arc<Mutex<ExecutorInner>>,
}

impl Wake for TaskWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let mut inner = ExecutorInner::lock_state(&self.inner);
        if inner.tasks.contains_key(&self.task_id) {
            inner.ready.insert(self.task_id);
        }
    }
}

/// Future returned by [`SimExecutor::sleep_until_local`] and
/// [`SimExecutor::sleep_for`].
pub struct SimTimerFuture {
    fired: Arc<AtomicBool>,
    waker: Arc<Mutex<Option<Waker>>>,
}

impl Future for SimTimerFuture {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.fired.load(Ordering::SeqCst) {
            return Poll::Ready(());
        }
        *self.waker.lock().unwrap_or_else(PoisonError::into_inner) = Some(cx.waker().clone());
        if self.fired.load(Ordering::SeqCst) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

/// Result of one [`SimExecutor::step`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StepOutcome {
    /// Polled one ready task belonging to `node`.
    Polled {
        /// Node owning the polled task.
        node: SimNodeKey,
        /// Identifier of the polled task.
        task_id: SimTaskId,
    },
    /// Advanced global simulated time to fire one or more timers.
    TimersFired {
        /// Number of timers fired at `global_nanos`.
        count: usize,
        /// Global simulated real time after advancing.
        global_nanos: u64,
    },
    /// No ready tasks and no pending timers remain.
    Idle,
}

/// Cloneable handle to the single-threaded seeded executor.
#[derive(Clone)]
pub struct SimExecutor {
    inner: Arc<Mutex<ExecutorInner>>,
}

impl SimExecutor {
    /// Creates a new deterministic executor seeded with `seed`.
    #[must_use]
    pub fn new(seed: u64) -> Self {
        let mut trace = TraceHash::new();
        trace.fold_u64(seed);
        Self {
            inner: Arc::new(Mutex::new(ExecutorInner {
                rng: SplitMix64::new(seed),
                trace,
                global_nanos: 0,
                next_task_id: 1,
                next_timer_id: 1,
                node_clocks: BTreeMap::new(),
                node_scopes: BTreeMap::new(),
                node_sync_latency: BTreeMap::new(),
                tasks: BTreeMap::new(),
                ready: BTreeSet::new(),
                timers: BTreeMap::new(),
                steps: 0,
            })),
        }
    }

    /// Registers a simulated node's clock skew, sync latency, and poll scope guard.
    pub fn register_node(
        &self,
        node: SimNodeKey,
        clock: SimClockSkew,
        sync_latency: Duration,
        scope: NodeScopeEnter,
    ) {
        let mut inner = ExecutorInner::lock_state(&self.inner);
        inner.node_clocks.insert(node, clock);
        inner.node_sync_latency.insert(node, sync_latency);
        inner.node_scopes.insert(node, scope);
    }

    /// Updates a node's poll scope (e.g. after crash/restart with fresh host state).
    pub fn update_node_scope(&self, node: SimNodeKey, scope: NodeScopeEnter) {
        let mut inner = ExecutorInner::lock_state(&self.inner);
        inner.node_scopes.insert(node, scope);
    }

    /// Updates a node's clock skew (e.g. to simulate suspension or drift).
    pub fn update_node_clock(&self, node: SimNodeKey, clock: SimClockSkew) {
        let mut inner = ExecutorInner::lock_state(&self.inner);
        inner.node_clocks.insert(node, clock);
    }

    /// Current global simulated real time in nanoseconds.
    #[must_use]
    pub fn global_nanos(&self) -> u64 {
        ExecutorInner::lock_state(&self.inner).global_nanos
    }

    /// Current monotonic clock reading for `node` in nanoseconds.
    #[must_use]
    pub fn node_monotonic_nanos(&self, node: SimNodeKey) -> u64 {
        let inner = ExecutorInner::lock_state(&self.inner);
        let skew = inner.node_clocks.get(&node).copied().unwrap_or_default();
        skew.monotonic_nanos(inner.global_nanos)
    }

    /// Current `CLOCK_BOOTTIME` reading for `node` in nanoseconds.
    #[must_use]
    pub fn node_boottime_nanos(&self, node: SimNodeKey) -> u64 {
        let inner = ExecutorInner::lock_state(&self.inner);
        let skew = inner.node_clocks.get(&node).copied().unwrap_or_default();
        skew.boottime_nanos(inner.global_nanos)
    }

    /// Configured control-store sync latency for `node`.
    #[must_use]
    pub fn node_sync_latency(&self, node: SimNodeKey) -> Duration {
        let inner = ExecutorInner::lock_state(&self.inner);
        inner
            .node_sync_latency
            .get(&node)
            .copied()
            .unwrap_or(Duration::ZERO)
    }

    /// Draws deterministic entropy bytes for `node` and folds them into the trace.
    pub fn fill_entropy(&self, node: SimNodeKey, dest: &mut [u8]) {
        let mut inner = ExecutorInner::lock_state(&self.inner);
        let mut offset = 0;
        while offset < dest.len() {
            let word = inner.rng.next_u64();
            let bytes = word.to_le_bytes();
            let take = (dest.len() - offset).min(bytes.len());
            dest[offset..offset + take].copy_from_slice(&bytes[..take]);
            offset += take;
        }
        inner.trace.fold_u64(TAG_ENTROPY);
        inner.trace.fold_u64(node);
        inner.trace.fold_bytes(dest);
    }

    /// Draws a deterministic `u64` in `0..bound` from the executor's PRNG.
    #[must_use]
    pub fn next_below(&self, bound: u64) -> u64 {
        ExecutorInner::lock_state(&self.inner).rng.next_below(bound)
    }

    /// Draws a deterministic `u64` from the executor's PRNG.
    #[must_use]
    pub fn next_u64(&self) -> u64 {
        ExecutorInner::lock_state(&self.inner).rng.next_u64()
    }

    /// Folds an external simulator event (network delivery/drop, fault, invariant)
    /// into the running `SIM-001` trace digest.
    pub fn fold_event(&self, tag: u64, a: u64, b: u64) {
        let mut inner = ExecutorInner::lock_state(&self.inner);
        inner.trace.fold_u64(TAG_EVENT);
        inner.trace.fold_u64(tag);
        inner.trace.fold_u64(a);
        inner.trace.fold_u64(b);
    }

    /// Folds arbitrary bytes into the running `SIM-001` trace digest.
    pub fn fold_bytes(&self, bytes: &[u8]) {
        ExecutorInner::lock_state(&self.inner)
            .trace
            .fold_bytes(bytes);
    }

    /// Current running `SIM-001` trace digest.
    #[must_use]
    pub fn trace_digest(&self) -> u64 {
        ExecutorInner::lock_state(&self.inner).trace.digest()
    }

    /// Total steps executed so far.
    #[must_use]
    pub fn steps(&self) -> u64 {
        ExecutorInner::lock_state(&self.inner).steps
    }

    /// Spawns a future owned by `node` onto the executor.
    pub fn spawn_for_node(
        &self,
        node: SimNodeKey,
        future: Pin<Box<dyn Future<Output = ()> + Send + 'static>>,
        aborted: Arc<AtomicBool>,
        finished: Arc<AtomicBool>,
    ) -> SimTaskId {
        let mut inner = ExecutorInner::lock_state(&self.inner);
        let id = inner.next_task_id;
        inner.next_task_id = inner.next_task_id.wrapping_add(1);
        inner.tasks.insert(
            id,
            TaskEntry {
                node,
                future,
                aborted,
                finished,
            },
        );
        inner.ready.insert(id);
        inner.trace.fold_u64(TAG_SPAWN);
        inner.trace.fold_u64(node);
        inner.trace.fold_u64(id);
        id
    }

    /// Registers a timer sleeping for `duration` on `node`'s monotonic clock.
    #[must_use]
    pub fn sleep_for(&self, node: SimNodeKey, duration: Duration) -> SimTimerFuture {
        let now_local = self.node_monotonic_nanos(node);
        let add = u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
        self.sleep_until_local(node, now_local.saturating_add(add))
    }

    /// Registers a timer firing when `node`'s monotonic clock reaches `target_local`.
    #[must_use]
    pub fn sleep_until_local(&self, node: SimNodeKey, target_local: u64) -> SimTimerFuture {
        let mut inner = ExecutorInner::lock_state(&self.inner);
        let skew = inner.node_clocks.get(&node).copied().unwrap_or_default();
        let current_local = skew.monotonic_nanos(inner.global_nanos);
        let fired = Arc::new(AtomicBool::new(current_local >= target_local));
        let waker = Arc::new(Mutex::new(None));
        if !fired.load(Ordering::SeqCst) {
            let fire_global = skew
                .global_time_for_local(target_local)
                .max(inner.global_nanos);
            let timer_id = inner.next_timer_id;
            inner.next_timer_id = inner.next_timer_id.wrapping_add(1);
            inner.timers.insert(
                (fire_global, timer_id),
                TimerEntry {
                    node,
                    fired: Arc::clone(&fired),
                    waker: Arc::clone(&waker),
                },
            );
            inner.trace.fold_u64(TAG_TIMER_SET);
            inner.trace.fold_u64(node);
            inner.trace.fold_u64(fire_global);
        }
        SimTimerFuture { fired, waker }
    }

    /// Aborts and drops every live task and pending timer belonging to `node`
    /// (simulating an abrupt process crash / `SIGKILL`).
    pub fn crash_node(&self, node: SimNodeKey) -> usize {
        let dropped_tasks = {
            let mut inner = ExecutorInner::lock_state(&self.inner);
            let victim_ids: Vec<SimTaskId> = inner
                .tasks
                .iter()
                .filter(|(_, entry)| entry.node == node)
                .map(|(id, _)| *id)
                .collect();
            let mut dropped = Vec::with_capacity(victim_ids.len());
            for id in victim_ids {
                inner.ready.remove(&id);
                if let Some(entry) = inner.tasks.remove(&id) {
                    entry.aborted.store(true, Ordering::SeqCst);
                    entry.finished.store(true, Ordering::SeqCst);
                    dropped.push(entry);
                }
            }
            inner.timers.retain(|_, timer| timer.node != node);
            inner.trace.fold_u64(TAG_NODE_CRASH);
            inner.trace.fold_u64(node);
            inner.trace.fold_u64(dropped.len() as u64);
            dropped
        };
        let count = dropped_tasks.len();
        // Drop futures outside the executor mutex so Drop impls may safely interact
        // with channels/scopes without deadlocking.
        drop(dropped_tasks);
        count
    }

    /// Aborts and drops all remaining tasks, pending timers, and registered
    /// node scopes so no reference cycles between [`SimExecutor`] and per-node
    /// `SeamPorts` survive after a simulation run completes. Preserves
    /// [`Self::trace_digest`], [`Self::steps`], and [`Self::global_nanos`].
    pub fn shutdown(&self) {
        let (dropped_tasks, dropped_scopes, dropped_timers) = {
            let mut inner = ExecutorInner::lock_state(&self.inner);
            inner.ready.clear();
            let tasks = std::mem::take(&mut inner.tasks);
            for entry in tasks.values() {
                entry.aborted.store(true, Ordering::SeqCst);
                entry.finished.store(true, Ordering::SeqCst);
            }
            let scopes = std::mem::take(&mut inner.node_scopes);
            let timers = std::mem::take(&mut inner.timers);
            inner.node_clocks.clear();
            inner.node_sync_latency.clear();
            (tasks, scopes, timers)
        };
        drop(dropped_tasks);
        drop(dropped_timers);
        drop(dropped_scopes);
    }

    /// Advances global simulated time directly by `delta` and fires all timers
    /// due at or before the new global time.
    pub fn advance_global(&self, delta: Duration) -> usize {
        let add = u64::try_from(delta.as_nanos()).unwrap_or(u64::MAX);
        let wakers = {
            let mut inner = ExecutorInner::lock_state(&self.inner);
            let target = inner.global_nanos.saturating_add(add);
            inner.global_nanos = target;
            inner.trace.fold_u64(TAG_CLOCK_ADVANCE);
            inner.trace.fold_u64(target);
            drain_due_timers(&mut inner, target)
        };
        let count = wakers.len();
        for waker in wakers {
            waker.wake();
        }
        count
    }

    /// Executes one deterministic scheduler step:
    /// - If ready tasks exist, picks one uniformly via `SplitMix64` and polls it
    ///   inside its owning node's port/host scope.
    /// - Otherwise, advances global simulated time to the next pending timer
    ///   (bounded by `max_advance_nanos`, if any) and fires all timers at that instant.
    pub fn step(&self, max_advance_nanos: Option<u64>) -> StepOutcome {
        // Phase 1: check for ready tasks.
        let picked = {
            let mut inner = ExecutorInner::lock_state(&self.inner);
            if !inner.ready.is_empty() {
                let len = inner.ready.len() as u64;
                let idx = usize::try_from(inner.rng.next_below(len)).unwrap_or(0);
                let task_id = *inner.ready.iter().nth(idx).unwrap_or(&0);
                inner.ready.remove(&task_id);
                if let Some(entry) = inner.tasks.remove(&task_id) {
                    inner.steps = inner.steps.saturating_add(1);
                    inner.trace.fold_u64(TAG_POLL);
                    inner.trace.fold_u64(entry.node);
                    inner.trace.fold_u64(task_id);
                    let scope = inner.node_scopes.get(&entry.node).cloned();
                    Some((task_id, entry, scope))
                } else {
                    None
                }
            } else {
                None
            }
        };

        if let Some((task_id, mut entry, scope)) = picked {
            let node = entry.node;
            if entry.aborted.load(Ordering::SeqCst) {
                entry.finished.store(true, Ordering::SeqCst);
                drop(entry);
                return StepOutcome::Polled { node, task_id };
            }
            let waker = Waker::from(Arc::new(TaskWaker {
                task_id,
                inner: Arc::clone(&self.inner),
            }));
            let mut cx = Context::from_waker(&waker);
            let _guard = scope.as_ref().map(|enter| enter());
            let poll = entry.future.as_mut().poll(&mut cx);
            drop(_guard);

            match poll {
                Poll::Ready(()) => {
                    entry.finished.store(true, Ordering::SeqCst);
                    drop(entry);
                    let mut inner = ExecutorInner::lock_state(&self.inner);
                    inner.trace.fold_u64(TAG_COMPLETE);
                    inner.trace.fold_u64(node);
                    inner.trace.fold_u64(task_id);
                }
                Poll::Pending => {
                    if entry.aborted.load(Ordering::SeqCst) {
                        entry.finished.store(true, Ordering::SeqCst);
                        drop(entry);
                    } else {
                        let mut inner = ExecutorInner::lock_state(&self.inner);
                        inner.tasks.insert(task_id, entry);
                    }
                }
            }
            return StepOutcome::Polled { node, task_id };
        }

        // Phase 2: no ready tasks — advance to next timer.
        let fired = {
            let mut inner = ExecutorInner::lock_state(&self.inner);
            let Some(&(next_at, _)) = inner.timers.keys().next() else {
                return StepOutcome::Idle;
            };
            let target = match max_advance_nanos {
                Some(cap) => next_at.min(inner.global_nanos.saturating_add(cap)),
                None => next_at,
            };
            if target > inner.global_nanos {
                inner.global_nanos = target;
                inner.trace.fold_u64(TAG_CLOCK_ADVANCE);
                inner.trace.fold_u64(target);
            }
            let now = inner.global_nanos;
            let wakers = drain_due_timers(&mut inner, now);
            inner.steps = inner.steps.saturating_add(1);
            (wakers, now)
        };
        let count = fired.0.len();
        for waker in fired.0 {
            waker.wake();
        }
        StepOutcome::TimersFired {
            count,
            global_nanos: fired.1,
        }
    }

    /// Runs until all tasks are idle or `step_budget` steps / `deadline_global`
    /// is reached.
    pub fn run_until(&self, step_budget: u64, deadline_global: u64) -> u64 {
        let mut ran = 0;
        while ran < step_budget {
            let now = self.global_nanos();
            if now >= deadline_global {
                break;
            }
            let remaining = deadline_global.saturating_sub(now);
            match self.step(Some(remaining)) {
                StepOutcome::Idle => break,
                StepOutcome::Polled { .. } | StepOutcome::TimersFired { .. } => {
                    ran += 1;
                }
            }
        }
        ran
    }
}

fn drain_due_timers(inner: &mut ExecutorInner, now_global: u64) -> Vec<Waker> {
    let due_keys: Vec<(u64, u64)> = inner
        .timers
        .keys()
        .take_while(|&&(at, _)| at <= now_global)
        .copied()
        .collect();
    let mut wakers = Vec::with_capacity(due_keys.len());
    for key in due_keys {
        if let Some(timer) = inner.timers.remove(&key) {
            timer.fired.store(true, Ordering::SeqCst);
            inner.trace.fold_u64(TAG_TIMER_FIRE);
            inner.trace.fold_u64(timer.node);
            inner.trace.fold_u64(key.0);
            if let Some(waker) = timer
                .waker
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
            {
                wakers.push(waker);
            }
        }
    }
    wakers
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Weak;

    // req: SIM-001
    #[test]
    fn shutdown_breaks_node_scope_arc_cycles_and_preserves_summary_state() {
        let exec = SimExecutor::new(42);
        let sentinel = Arc::new(0xDEAD_BEEF_u64);
        let weak: Weak<u64> = Arc::downgrade(&sentinel);
        let exec_in_scope = exec.clone();
        let scope: NodeScopeEnter = Arc::new(move || {
            let _keep_exec = exec_in_scope.clone();
            let _keep_sentinel = Arc::clone(&sentinel);
            Box::new(())
        });
        exec.register_node(1, SimClockSkew::default(), Duration::ZERO, scope);
        let _timer = exec.sleep_for(1, Duration::from_millis(10));
        let digest_before = exec.trace_digest();
        let steps_before = exec.steps();
        let nanos_before = exec.global_nanos();

        exec.shutdown();
        assert_eq!(exec.trace_digest(), digest_before);
        assert_eq!(exec.steps(), steps_before);
        assert_eq!(exec.global_nanos(), nanos_before);
        drop(exec);

        assert!(
            weak.upgrade().is_none(),
            "shutdown() must release node scopes and break SimExecutor Arc cycles"
        );
    }
}
