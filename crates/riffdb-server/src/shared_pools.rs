//! Process-wide shared bounded worker pools (`ADR-0446` Decision 2).
//!
//! Replaces per-database OS threads for blocking port execution and background
//! database maintenance workers (`projection`, `columnar`, `exact_text`,
//! `scrub`, `source`) with strictly bounded `O(cores)` process-wide pools.
//!
//! Isolation invariants:
//! - Every database retains its own bounded concurrency cap (e.g.
//!   `blocking_worker_threads` and `max_blocking_operations` on
//!   [`crate::port_driver::BlockingPortDriver`]), preventing any noisy tenant
//!   from starving sibling databases.
//! - Every submitted job/step runs inside `catch_unwind` so a fault on one
//!   database never terminates a shared worker thread or affects siblings.
//! - Every task handle supports synchronous cancellation and join before
//!   database storage drops.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, VecDeque};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, mpsc};
use std::thread;
use std::time::{Duration, Instant};

const MAX_SHARED_BLOCKING_WORKERS: usize = 24;
const MAX_SHARED_BACKGROUND_WORKERS: usize = 12;
const SHARED_BLOCKING_QUEUE_CAPACITY: usize = 8_192;

fn host_parallelism() -> usize {
    thread::available_parallelism().map_or(2, std::num::NonZeroUsize::get)
}

// ---------------------------------------------------------------------------
// 1. Shared bounded blocking-port worker pool
// ---------------------------------------------------------------------------

type BoxedJob = Box<dyn FnOnce() + Send + 'static>;

struct SharedBlockingPool {
    sender: mpsc::SyncSender<BoxedJob>,
}

impl SharedBlockingPool {
    fn start() -> Result<Self, std::io::Error> {
        let workers = host_parallelism()
            .saturating_mul(2)
            .clamp(4, MAX_SHARED_BLOCKING_WORKERS);
        let (sender, receiver) = mpsc::sync_channel::<BoxedJob>(SHARED_BLOCKING_QUEUE_CAPACITY);
        let receiver = Arc::new(Mutex::new(receiver));
        for index in 0..workers {
            let receiver = Arc::clone(&receiver);
            thread::Builder::new()
                .name(format!("riffdb-shared-port-{index}"))
                .stack_size(crate::PRODUCTION_THREAD_STACK_BYTES)
                .spawn(move || {
                    loop {
                        let job = {
                            let Ok(guard) = receiver.lock() else {
                                return;
                            };
                            let Ok(job) = guard.recv() else {
                                return;
                            };
                            job
                        };
                        let _ = catch_unwind(AssertUnwindSafe(job));
                    }
                })?;
        }
        Ok(Self { sender })
    }
}

fn blocking_pool() -> Result<&'static SharedBlockingPool, ()> {
    static POOL: OnceLock<Result<SharedBlockingPool, ()>> = OnceLock::new();
    match POOL.get_or_init(|| SharedBlockingPool::start().map_err(|_| ())) {
        Ok(pool) => Ok(pool),
        Err(()) => Err(()),
    }
}

/// Ensures the process-wide shared blocking pool is initialized.
pub(crate) fn ensure_blocking_pool() -> Result<(), ()> {
    blocking_pool().map(|_| ())
}

/// Submits a per-database blocking drain turn to the shared blocking pool.
pub(crate) fn submit_blocking_turn(job: impl FnOnce() + Send + 'static) -> Result<(), ()> {
    blocking_pool()?.sender.send(Box::new(job)).map_err(|_| ())
}

// ---------------------------------------------------------------------------
// 2. Shared bounded background worker pool + timer wheel
// ---------------------------------------------------------------------------

/// Step outcome returned by a periodic background task running on the shared
/// background pool.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum BackgroundStep {
    /// Reschedule after `delay` (unless cancelled or explicitly woken earlier).
    Sleep(Duration),
    /// Task has terminated cleanly and must not be rescheduled.
    Done,
}

struct BackgroundTaskInner {
    cancelled: AtomicBool,
    in_flight: Mutex<bool>,
    done_cv: Condvar,
    finished: AtomicBool,
    panicked: AtomicBool,
    step: Mutex<Option<Box<dyn FnMut() -> BackgroundStep + Send + 'static>>>,
}

impl BackgroundTaskInner {
    fn mark_finished(&self, panicked: bool) {
        if panicked {
            self.panicked.store(true, Ordering::Release);
        }
        self.finished.store(true, Ordering::Release);
        if let Ok(mut step) = self.step.lock() {
            let _ = step.take();
        }
        let mut in_flight = self
            .in_flight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *in_flight = false;
        self.done_cv.notify_all();
    }
}

struct TimerState {
    heap: BinaryHeap<Reverse<(Instant, u64)>>,
    tasks: HashMap<u64, Arc<BackgroundTaskInner>>,
}

struct ReadyQueue {
    queue: Mutex<VecDeque<u64>>,
    available: Condvar,
}

struct SharedBackgroundPool {
    next_id: AtomicU64,
    timers: Mutex<TimerState>,
    timer_cv: Condvar,
    ready: ReadyQueue,
}

impl SharedBackgroundPool {
    fn start() -> Result<&'static Self, ()> {
        static POOL: OnceLock<Result<SharedBackgroundPool, ()>> = OnceLock::new();
        let pool = match POOL.get_or_init(|| {
            Ok(SharedBackgroundPool {
                next_id: AtomicU64::new(1),
                timers: Mutex::new(TimerState {
                    heap: BinaryHeap::new(),
                    tasks: HashMap::new(),
                }),
                timer_cv: Condvar::new(),
                ready: ReadyQueue {
                    queue: Mutex::new(VecDeque::new()),
                    available: Condvar::new(),
                },
            })
        }) {
            Ok(pool) => pool,
            Err(()) => return Err(()),
        };

        static STARTED: OnceLock<Result<(), ()>> = OnceLock::new();
        match STARTED.get_or_init(|| Self::spawn_threads(pool)) {
            Ok(()) => Ok(pool),
            Err(()) => Err(()),
        }
    }

    fn spawn_threads(pool: &'static Self) -> Result<(), ()> {
        let _ = crate::seam_ports_prod::spawn_worker_thread(
            "riffdb-bg-timer",
            crate::PRODUCTION_THREAD_STACK_BYTES,
            Box::new(move || pool.run_timer_loop()),
        )
        .map_err(|_| ())?;

        let workers = host_parallelism().clamp(4, MAX_SHARED_BACKGROUND_WORKERS);
        for index in 0..workers {
            thread::Builder::new()
                .name(format!("riffdb-shared-bg-{index}"))
                .stack_size(crate::PRODUCTION_THREAD_STACK_BYTES)
                .spawn(move || pool.run_worker_loop())
                .map_err(|_| ())?;
        }
        Ok(())
    }

    fn run_timer_loop(&self) {
        let mut timers = self
            .timers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        loop {
            let now = Instant::now();
            let mut due = Vec::new();
            while let Some(&Reverse((when, id))) = timers.heap.peek() {
                if when <= now {
                    let _ = timers.heap.pop();
                    due.push(id);
                } else {
                    break;
                }
            }
            if !due.is_empty() {
                drop(timers);
                self.enqueue_ready_batch(due);
                timers = self
                    .timers
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                continue;
            }
            match timers.heap.peek() {
                Some(&Reverse((next_when, _))) => {
                    let wait = next_when.saturating_duration_since(Instant::now());
                    if wait.is_zero() {
                        continue;
                    }
                    let (guard, _) = self
                        .timer_cv
                        .wait_timeout(timers, wait)
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    timers = guard;
                }
                None => {
                    timers = self
                        .timer_cv
                        .wait(timers)
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                }
            }
        }
    }

    fn enqueue_ready_batch(&self, ids: Vec<u64>) {
        let mut q = self
            .ready
            .queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for id in ids {
            q.push_back(id);
        }
        self.ready.available.notify_all();
    }

    fn run_worker_loop(&self) {
        loop {
            let id = {
                let mut q = self
                    .ready
                    .queue
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                loop {
                    if let Some(id) = q.pop_front() {
                        break id;
                    }
                    q = self
                        .ready
                        .available
                        .wait(q)
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                }
            };
            self.execute_task_step(id);
        }
    }

    fn execute_task_step(&self, id: u64) {
        let task = {
            let timers = self
                .timers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            timers.tasks.get(&id).cloned()
        };
        let Some(task) = task else {
            return;
        };

        // Serialize steps for the same task id: if another worker is already
        // executing this id (e.g. due to an overlapping wake), skip this tick.
        {
            let mut in_flight = task
                .in_flight
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if *in_flight {
                return;
            }
            if task.finished.load(Ordering::Acquire) {
                return;
            }
            *in_flight = true;
        }

        if task.cancelled.load(Ordering::Acquire) {
            self.remove_task(id);
            task.mark_finished(false);
            return;
        }

        let mut step_fn = {
            let mut guard = task
                .step
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.take()
        };
        let Some(mut step_closure) = step_fn.take() else {
            self.remove_task(id);
            task.mark_finished(false);
            return;
        };

        let outcome = catch_unwind(AssertUnwindSafe(&mut step_closure));
        match outcome {
            Ok(BackgroundStep::Sleep(delay)) if !task.cancelled.load(Ordering::Acquire) => {
                {
                    let mut guard = task
                        .step
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    *guard = Some(step_closure);
                }
                {
                    let mut in_flight = task
                        .in_flight
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    *in_flight = false;
                    task.done_cv.notify_all();
                }
                if task.cancelled.load(Ordering::Acquire) {
                    self.remove_task(id);
                    task.mark_finished(false);
                } else {
                    self.schedule_at(id, Instant::now() + delay);
                }
            }
            Ok(BackgroundStep::Sleep(_) | BackgroundStep::Done) => {
                drop(step_closure);
                self.remove_task(id);
                task.mark_finished(false);
            }
            Err(_) => {
                drop(step_closure);
                self.remove_task(id);
                task.mark_finished(true);
            }
        }
    }

    fn schedule_at(&self, id: u64, when: Instant) {
        let mut timers = self
            .timers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if timers.tasks.contains_key(&id) {
            timers.heap.push(Reverse((when, id)));
            self.timer_cv.notify_one();
        }
    }

    fn remove_task(&self, id: u64) {
        let mut timers = self
            .timers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        timers.tasks.remove(&id);
    }
}

/// Owning handle to one periodic or one-shot task registered on the shared
/// background pool.
pub(crate) struct BackgroundTaskHandle {
    pool: &'static SharedBackgroundPool,
    id: u64,
    inner: Arc<BackgroundTaskInner>,
}

impl BackgroundTaskHandle {
    /// Cancels this task and blocks until any currently executing step finishes
    /// and the step closure (including captured storage handles) has been dropped.
    ///
    /// Returns `Err(())` if the task panicked during execution.
    pub(crate) fn cancel_and_join(self) -> Result<(), ()> {
        self.inner.cancelled.store(true, Ordering::Release);
        self.pool.remove_task(self.id);
        let mut in_flight = self
            .inner
            .in_flight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while *in_flight {
            in_flight = self
                .inner
                .done_cv
                .wait(in_flight)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        drop(in_flight);
        // Drop the step closure synchronously if it wasn't running so all
        // captured storage handles release before returning to the caller.
        if let Ok(mut step) = self.inner.step.lock() {
            let _ = step.take();
        }
        self.inner.finished.store(true, Ordering::Release);
        if self.inner.panicked.load(Ordering::Acquire) {
            Err(())
        } else {
            Ok(())
        }
    }
}

/// Schedules a periodic background step on the process-wide shared background
/// pool without spawning a per-database OS thread (`ADR-0446` Decision 2).
pub(crate) fn schedule_periodic(
    initial_delay: Duration,
    step: impl FnMut() -> BackgroundStep + Send + 'static,
) -> Result<BackgroundTaskHandle, ()> {
    let pool = SharedBackgroundPool::start()?;
    let id = pool.next_id.fetch_add(1, Ordering::Relaxed);
    let inner = Arc::new(BackgroundTaskInner {
        cancelled: AtomicBool::new(false),
        in_flight: Mutex::new(false),
        done_cv: Condvar::new(),
        finished: AtomicBool::new(false),
        panicked: AtomicBool::new(false),
        step: Mutex::new(Some(Box::new(step))),
    });
    {
        let mut timers = pool
            .timers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        timers.tasks.insert(id, Arc::clone(&inner));
        timers
            .heap
            .push(Reverse((Instant::now() + initial_delay, id)));
        pool.timer_cv.notify_one();
    }
    Ok(BackgroundTaskHandle { pool, id, inner })
}

/// Schedules a one-shot background job on the process-wide shared background
/// pool (for example, startup background scrub).
pub(crate) fn spawn_background_oneshot(
    job: impl FnOnce() + Send + 'static,
) -> Result<BackgroundTaskHandle, ()> {
    let mut job = Some(job);
    schedule_periodic(Duration::ZERO, move || {
        if let Some(run) = job.take() {
            run();
        }
        BackgroundStep::Done
    })
}

fn shared_async_runtime() -> Result<&'static tokio::runtime::Runtime, ()> {
    static RT: OnceLock<Result<tokio::runtime::Runtime, ()>> = OnceLock::new();
    match RT.get_or_init(|| {
        let workers = (host_parallelism() / 2).clamp(2, 4);
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(workers)
            .thread_name("riffdb-shared-async")
            .thread_stack_size(crate::PRODUCTION_THREAD_STACK_BYTES)
            .enable_all()
            .build()
            .map_err(|_| ())
    }) {
        Ok(rt) => Ok(rt),
        Err(()) => Err(()),
    }
}

/// Synchronous join handle for an async background task spawned on the
/// process-wide shared async runtime (such as [`crate::saga_worker::RunningSagaWorker`]
/// and [`crate::replication_registration_worker::RunningRegistrationMaintenance`]).
///
/// Running on a dedicated shared runtime guarantees that calling synchronous
/// `join()` from a `current_thread` Tokio test or shutdown thread can never
/// starve the task it is waiting on.
pub(crate) struct TokioTaskJoinHandle {
    state: Arc<(Mutex<bool>, Condvar)>,
}

impl TokioTaskJoinHandle {
    pub(crate) fn spawn_shared<F>(fut: F) -> Result<Self, ()>
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let rt = shared_async_runtime()?;
        let state = Arc::new((Mutex::new(false), Condvar::new()));
        let task_state = Arc::clone(&state);
        rt.spawn(async move {
            struct NotifyDone(Arc<(Mutex<bool>, Condvar)>);
            impl Drop for NotifyDone {
                fn drop(&mut self) {
                    let (lock, cv) = &*self.0;
                    let mut done = lock
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    *done = true;
                    cv.notify_all();
                }
            }
            let _notify = NotifyDone(task_state);
            fut.await;
        });
        Ok(Self { state })
    }

    pub(crate) fn join(self) {
        let (lock, cv) = &*self.state;
        let mut done = lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while !*done {
            done = cv
                .wait(done)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }
}

// ---------------------------------------------------------------------------
// 3. Lazy per-database ConflictManager wrapper (0 OS threads while idle)
// ---------------------------------------------------------------------------

/// Lazily initializes a database's isolated [`riffdb_conflict::ShardedConflictManager`]
/// on first command conflict acquisition (`ADR-0446` Decision 2), avoiding
/// spawning per-database conflict deadline/telemetry OS threads for idle open
/// databases while preserving full per-database isolation once active.
pub(crate) struct LazyConflictManager {
    config: riffdb_conflict::ConflictManagerConfig,
    observer: Arc<dyn riffdb_conflict::ConflictObserver>,
    inner: OnceLock<Result<riffdb_conflict::ShardedConflictManager, ()>>,
}

impl LazyConflictManager {
    pub(crate) fn new(
        config: riffdb_conflict::ConflictManagerConfig,
        observer: Arc<dyn riffdb_conflict::ConflictObserver>,
    ) -> Self {
        Self {
            config,
            observer,
            inner: OnceLock::new(),
        }
    }

    fn get_or_init(&self) -> Result<&riffdb_conflict::ShardedConflictManager, ()> {
        match self.inner.get_or_init(|| {
            riffdb_conflict::ShardedConflictManager::with_observer(
                self.config,
                Arc::clone(&self.observer),
            )
            .map_err(|_| ())
        }) {
            Ok(manager) => Ok(manager),
            Err(()) => Err(()),
        }
    }
}

impl riffdb_conflict::ConflictManager for LazyConflictManager {
    fn acquire_mut(
        &self,
        keys: Vec<riffdb_types::ConflictKey>,
        deadline: Instant,
        cancellation: riffdb_conflict::CancellationToken,
    ) -> riffdb_conflict::AcquisitionFuture<'_> {
        match self.get_or_init() {
            Ok(manager) => manager.acquire_mut(keys, deadline, cancellation),
            Err(()) => Box::pin(std::future::ready(Err(
                riffdb_conflict::ConflictError::WaiterCapacityExceeded { maximum: 0 },
            ))),
        }
    }

    fn try_acquire_mut(
        &self,
        keys: Vec<riffdb_types::ConflictKey>,
        deadline: Instant,
        cancellation: riffdb_conflict::CancellationToken,
    ) -> Result<Option<riffdb_conflict::MutationLease>, riffdb_conflict::ConflictError> {
        let manager = self
            .get_or_init()
            .map_err(|()| riffdb_conflict::ConflictError::WaiterCapacityExceeded { maximum: 0 })?;
        manager.try_acquire_mut(keys, deadline, cancellation)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn shared_background_pool_isolates_task_panic_from_sibling_tasks() {
        let (entered_tx, entered_rx) = mpsc::sync_channel(1);
        let panicker = spawn_background_oneshot(move || {
            let _ = entered_tx.send(());
            panic!("isolated tenant background fault");
        })
        .expect("schedule panicker");
        entered_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("panicker started");
        assert!(
            panicker.cancel_and_join().is_err(),
            "panicking task must report Err on join"
        );

        let ran = Arc::new(AtomicUsize::new(0));
        let ran_clone = Arc::clone(&ran);
        let sibling = spawn_background_oneshot(move || {
            ran_clone.fetch_add(1, Ordering::AcqRel);
        })
        .expect("schedule sibling");
        assert!(
            sibling.cancel_and_join().is_ok(),
            "healthy sibling task must still complete after peer panic"
        );
        // Wait briefly if cancel raced before first run; verify pool stayed alive via periodic check.
        let counter = Arc::new(AtomicUsize::new(0));
        let counter_clone = Arc::clone(&counter);
        let (tx, rx) = mpsc::sync_channel(1);
        let periodic = schedule_periodic(Duration::ZERO, move || {
            counter_clone.fetch_add(1, Ordering::AcqRel);
            let _ = tx.try_send(());
            BackgroundStep::Done
        })
        .expect("schedule periodic");
        rx.recv_timeout(Duration::from_secs(2))
            .expect("sibling task must run on healthy shared pool");
        assert!(periodic.cancel_and_join().is_ok());
        assert_eq!(counter.load(Ordering::Acquire), 1);
    }
}
