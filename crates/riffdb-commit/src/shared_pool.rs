//! Process-wide bounded shared worker pools and coordinator runtime for
//! `riffdb-commit` (`ADR-0446` Decision 2).
//!
//! Replaces per-database OS threads (`CommandEvaluationPool`,
//! `DirectIdempotencyInspectionBatcher`, `CommandCoordinatorActor`,
//! `CommandWriter`, and `CompletionOwner`) with strictly bounded `O(cores)`
//! process-wide pools while preserving sole-writer serialization, `SelfJoin`
//! detection, and per-database panic isolation.

use std::any::Any;
use std::cell::Cell;
use std::future::Future;
use std::panic::{self, AssertUnwindSafe};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, mpsc};
use std::task::{Context, Poll};
use std::thread;
use std::time::Duration;

use tokio::runtime::{self, Handle};

const MAX_SHARED_EVAL_WORKERS: usize = 8;
const MAX_SHARED_IDEMPOTENCY_WORKERS: usize = 8;
const MAX_SHARED_WRITER_WORKERS: usize = 24;
const MAX_SHARED_COORD_RT_WORKERS: usize = 4;
const SHARED_JOB_QUEUE_CAPACITY: usize = 4_096;

/// Idle park timeout before an active `CommandWriter` returns its shared
/// worker thread to the pool.
pub(crate) const WRITER_IDLE_PARK_TIMEOUT: Duration = Duration::from_millis(200);

/// Maximum continuous turn duration for a `CommandWriter` when another database
/// is queued waiting for a shared writer worker, guaranteeing fair progress
/// under >W concurrently active databases with zero overhead when uncontended.
pub(crate) const WRITER_CONTENDED_SLICE: Duration = Duration::from_millis(10);

type Job = Box<dyn FnOnce() + Send + 'static>;

struct SharedJobPool {
    sender: mpsc::SyncSender<Job>,
    pending_jobs: Arc<AtomicUsize>,
}

impl SharedJobPool {
    fn start(prefix: &'static str, workers: usize) -> Result<Self, ()> {
        let workers = workers.max(1);
        let (sender, receiver) = mpsc::sync_channel::<Job>(SHARED_JOB_QUEUE_CAPACITY);
        let receiver = Arc::new(Mutex::new(receiver));
        let pending_jobs = Arc::new(AtomicUsize::new(0));
        for index in 0..workers {
            let receiver = Arc::clone(&receiver);
            let pending_jobs = Arc::clone(&pending_jobs);
            thread::Builder::new()
                .name(format!("{prefix}-{index}"))
                .spawn(move || {
                    loop {
                        let job = {
                            let Ok(guard) = receiver.lock() else {
                                return;
                            };
                            let Ok(job) = guard.recv() else {
                                return;
                            };
                            pending_jobs.fetch_sub(1, Ordering::AcqRel);
                            job
                        };
                        let _ = panic::catch_unwind(AssertUnwindSafe(job));
                    }
                })
                .map_err(|_| ())?;
        }
        Ok(Self {
            sender,
            pending_jobs,
        })
    }

    fn submit(&self, job: impl FnOnce() + Send + 'static) -> Result<(), ()> {
        self.pending_jobs.fetch_add(1, Ordering::AcqRel);
        if self.sender.send(Box::new(job)).is_err() {
            self.pending_jobs.fetch_sub(1, Ordering::AcqRel);
            return Err(());
        }
        Ok(())
    }

    fn has_yieldable_waiters(&self) -> bool {
        let pending = self.pending_jobs.load(Ordering::Acquire);
        pending > 0 && pending < SHARED_JOB_QUEUE_CAPACITY / 2
    }
}

fn host_parallelism() -> usize {
    thread::available_parallelism().map_or(2, std::num::NonZeroUsize::get)
}

fn eval_pool() -> Result<&'static SharedJobPool, ()> {
    static POOL: OnceLock<Result<SharedJobPool, ()>> = OnceLock::new();
    match POOL.get_or_init(|| {
        let count = host_parallelism()
            .saturating_sub(1)
            .clamp(1, MAX_SHARED_EVAL_WORKERS);
        SharedJobPool::start("riffdb-cmd-eval", count)
    }) {
        Ok(pool) => Ok(pool),
        Err(()) => Err(()),
    }
}

fn idempotency_pool() -> Result<&'static SharedJobPool, ()> {
    static POOL: OnceLock<Result<SharedJobPool, ()>> = OnceLock::new();
    match POOL.get_or_init(|| {
        let count = host_parallelism().clamp(2, MAX_SHARED_IDEMPOTENCY_WORKERS);
        SharedJobPool::start("riffdb-idem-eval", count)
    }) {
        Ok(pool) => Ok(pool),
        Err(()) => Err(()),
    }
}

/// Each active `CommandWriter` turn on `writer_pool()` owns at most one
/// `CompletionOwner` task on `completion_pool()` and waits synchronously for
/// its published completions before parking or shutting down. Sizing both
/// pools identically guarantees `completion_workers >= writer_workers`, so an
/// active writer can never deadlock waiting for a completion worker.
fn writer_and_completion_worker_count() -> usize {
    host_parallelism()
        .saturating_mul(2)
        .clamp(4, MAX_SHARED_WRITER_WORKERS)
}

fn writer_pool() -> Result<&'static SharedJobPool, ()> {
    static POOL: OnceLock<Result<SharedJobPool, ()>> = OnceLock::new();
    match POOL.get_or_init(|| {
        SharedJobPool::start(
            "riffdb-command-writer",
            writer_and_completion_worker_count(),
        )
    }) {
        Ok(pool) => Ok(pool),
        Err(()) => Err(()),
    }
}

fn completion_pool() -> Result<&'static SharedJobPool, ()> {
    static POOL: OnceLock<Result<SharedJobPool, ()>> = OnceLock::new();
    match POOL.get_or_init(|| {
        SharedJobPool::start("riffdb-cmd-complete", writer_and_completion_worker_count())
    }) {
        Ok(pool) => Ok(pool),
        Err(()) => Err(()),
    }
}

struct SharedCoordinatorRuntimes {
    handles: Vec<Handle>,
    next: AtomicUsize,
}

impl SharedCoordinatorRuntimes {
    fn start() -> Result<Self, ()> {
        let count = (host_parallelism() / 2).clamp(2, MAX_SHARED_COORD_RT_WORKERS);
        let mut handles = Vec::with_capacity(count);
        for index in 0..count {
            let (tx, rx) = mpsc::sync_channel::<Result<Handle, ()>>(1);
            thread::Builder::new()
                .name(format!("riffdb-coord-rt-{index}"))
                .spawn(move || {
                    let rt = match runtime::Builder::new_current_thread().enable_time().build() {
                        Ok(rt) => rt,
                        Err(_) => {
                            let _ = tx.send(Err(()));
                            return;
                        }
                    };
                    let handle = rt.handle().clone();
                    if tx.send(Ok(handle)).is_err() {
                        return;
                    }
                    rt.block_on(std::future::pending::<()>());
                })
                .map_err(|_| ())?;
            let handle = rx.recv().map_err(|_| ())??;
            handles.push(handle);
        }
        Ok(Self {
            handles,
            next: AtomicUsize::new(0),
        })
    }

    fn pick_handle(&self) -> &Handle {
        let idx = self.next.fetch_add(1, Ordering::Relaxed) % self.handles.len();
        &self.handles[idx]
    }
}

/// Process-wide shared Tokio runtime handle hosting coordinator intake actors
/// and direct idempotency batchers without per-database OS threads or epoll FDs.
pub(crate) fn coordinator_runtime() -> Result<&'static Handle, ()> {
    static RTS: OnceLock<Result<SharedCoordinatorRuntimes, ()>> = OnceLock::new();
    let rts = match RTS.get_or_init(SharedCoordinatorRuntimes::start) {
        Ok(rts) => rts,
        Err(()) => return Err(()),
    };
    Ok(rts.pick_handle())
}

/// Returns `true` when at least one other database writer turn is waiting in
/// the shared writer pool and the queue has ample capacity to accept a fair
/// re-enqueue without blocking.
pub(crate) fn writer_pool_has_waiters() -> bool {
    writer_pool().is_ok_and(SharedJobPool::has_yieldable_waiters)
}

pub(crate) fn ensure_eval_pool() -> Result<(), ()> {
    eval_pool().map(|_| ())
}

pub(crate) fn submit_evaluation(job: impl FnOnce() + Send + 'static) -> Result<(), ()> {
    eval_pool()?.submit(job)
}

pub(crate) fn submit_idempotency(job: impl FnOnce() + Send + 'static) -> Result<(), ()> {
    idempotency_pool()?.submit(job)
}

type TaskOutcome = Result<(), Box<dyn Any + Send + 'static>>;
type SharedTaskState = Arc<(Mutex<Option<TaskOutcome>>, Condvar)>;

/// Join handle for a task running on a shared pool or runtime, capturing
/// normal completion or unwind payload for per-database fault isolation.
pub(crate) struct SharedTaskHandle {
    state: SharedTaskState,
}

impl SharedTaskHandle {
    pub(crate) fn join(self) -> TaskOutcome {
        let (lock, cv) = &*self.state;
        let mut guard = lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while guard.is_none() {
            guard = cv
                .wait(guard)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        guard.take().unwrap_or(Ok(()))
    }
}

struct FinishGuard {
    state: SharedTaskState,
    completed: bool,
}

impl FinishGuard {
    fn finish(mut self, result: TaskOutcome) {
        self.completed = true;
        let (lock, cv) = &*self.state;
        let mut guard = lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = Some(result);
        cv.notify_all();
    }
}

impl Drop for FinishGuard {
    fn drop(&mut self) {
        if !self.completed {
            let (lock, cv) = &*self.state;
            let mut guard = lock
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            *guard = Some(Err(Box::new("shared coordinator task panicked")));
            cv.notify_all();
        }
    }
}

/// Submits a completion-lane runner to the shared completion pool.
pub(crate) fn spawn_completion(
    job: impl FnOnce() + Send + 'static,
) -> Result<SharedTaskHandle, ()> {
    let state = Arc::new((Mutex::new(None), Condvar::new()));
    let worker_state = Arc::clone(&state);
    completion_pool()?.submit(move || {
        let guard = FinishGuard {
            state: worker_state,
            completed: false,
        };
        let outcome = panic::catch_unwind(AssertUnwindSafe(job));
        guard.finish(outcome);
    })?;
    Ok(SharedTaskHandle { state })
}

static NEXT_ACTOR_SCOPE_ID: AtomicU64 = AtomicU64::new(1);

thread_local! {
    static CURRENT_ACTOR_SCOPE_ID: Cell<u64> = const { Cell::new(0) };
}

pub(crate) fn next_actor_scope_id() -> u64 {
    NEXT_ACTOR_SCOPE_ID.fetch_add(1, Ordering::Relaxed)
}

pub(crate) fn is_current_actor_scope(scope_id: u64) -> bool {
    scope_id != 0 && CURRENT_ACTOR_SCOPE_ID.with(|cell| cell.get() == scope_id)
}

struct ScopedActorFuture<F> {
    scope_id: u64,
    inner: F,
}

impl<F: Future + Unpin> Future for ScopedActorFuture<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY-free pin projection via `Pin::map_unchecked_mut` is forbidden (`#![forbid(unsafe_code)]`),
        // so `ScopedActorFuture` requires `F: Unpin` (we pass `Box::pin(fut)`).
        let this = self.get_mut();
        let prev = CURRENT_ACTOR_SCOPE_ID.with(|cell| cell.replace(this.scope_id));
        struct Restore(u64);
        impl Drop for Restore {
            fn drop(&mut self) {
                CURRENT_ACTOR_SCOPE_ID.with(|cell| cell.set(self.0));
            }
        }
        let _restore = Restore(prev);
        Pin::new(&mut this.inner).poll(cx)
    }
}

/// Spawns a coordinator intake actor future on the shared Tokio runtime,
/// preserving exact `SelfJoin` scope detection and synchronous `join()`.
pub(crate) fn spawn_actor_task<F>(scope_id: u64, fut: F) -> Result<SharedTaskHandle, ()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let rt = coordinator_runtime()?;
    let state = Arc::new((Mutex::new(None), Condvar::new()));
    let task_state = Arc::clone(&state);
    rt.spawn(async move {
        let guard = FinishGuard {
            state: task_state,
            completed: false,
        };
        let scoped = ScopedActorFuture {
            scope_id,
            inner: Box::pin(fut),
        };
        scoped.await;
        guard.finish(Ok(()));
    });
    Ok(SharedTaskHandle { state })
}

/// Spawns an auxiliary async task (such as a direct idempotency microbatcher)
/// on the shared Tokio runtime with synchronous `join()`.
pub(crate) fn spawn_aux_task<F>(fut: F) -> Result<SharedTaskHandle, ()>
where
    F: Future<Output = ()> + Send + 'static,
{
    spawn_actor_task(0, fut)
}

/// Outcome of one shared-pool `CommandWriter` turn.
pub(crate) enum WriterTurnOutcome<W, U> {
    /// No pending units and `in_flight` is drained; park state until next work.
    Parked(W, mpsc::Receiver<U>),
    /// Channel closed (shutdown) or fatal exit; writer will not be resumed.
    Exited,
}

struct LazyWriterState<W, U> {
    parked: Option<(W, mpsc::Receiver<U>)>,
    active: bool,
    shutting_down: bool,
    panicked: bool,
}

/// Race-free lazy-start + idle-park owner for one database's `CommandWriter`.
///
/// Consumes zero OS threads while the database is idle and executes strictly
/// one serialized writer turn at a time on the shared bounded writer pool when
/// writes arrive.
pub(crate) struct LazyWriterSlot<W, U>
where
    W: Send + 'static,
    U: Send + 'static,
{
    state: Mutex<LazyWriterState<W, U>>,
    idle_cv: Condvar,
    queued: AtomicUsize,
    runner: fn(W, mpsc::Receiver<U>, &AtomicUsize) -> WriterTurnOutcome<W, U>,
    panicked_flag: Arc<AtomicBool>,
}

impl<W, U> LazyWriterSlot<W, U>
where
    W: Send + 'static,
    U: Send + 'static,
{
    pub(crate) fn new(
        writer: W,
        work_rx: mpsc::Receiver<U>,
        runner: fn(W, mpsc::Receiver<U>, &AtomicUsize) -> WriterTurnOutcome<W, U>,
    ) -> Result<Arc<Self>, ()> {
        // Ensure the shared writer pool is initialized up front so startup
        // surfaces thread-unavailable errors identically to dedicated threads.
        let _ = writer_pool()?;
        Ok(Arc::new(Self {
            state: Mutex::new(LazyWriterState {
                parked: Some((writer, work_rx)),
                active: false,
                shutting_down: false,
                panicked: false,
            }),
            idle_cv: Condvar::new(),
            queued: AtomicUsize::new(0),
            runner,
            panicked_flag: Arc::new(AtomicBool::new(false)),
        }))
    }

    pub(crate) fn ensure_running(self: &Arc<Self>) {
        let pair = {
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.active || guard.shutting_down {
                return;
            }
            let Some(pair) = guard.parked.take() else {
                return;
            };
            guard.active = true;
            pair
        };
        let slot = Arc::clone(self);
        if writer_pool()
            .and_then(|pool| pool.submit(move || slot.run_turn(pair)))
            .is_err()
        {
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.active = false;
            guard.panicked = true;
            self.panicked_flag.store(true, Ordering::Release);
            self.idle_cv.notify_all();
        }
    }

    fn run_turn(self: Arc<Self>, mut current: (W, mpsc::Receiver<U>)) {
        loop {
            let (writer, rx) = current;
            let runner = self.runner;
            let outcome =
                panic::catch_unwind(AssertUnwindSafe(|| runner(writer, rx, &self.queued)));
            match outcome {
                Ok(WriterTurnOutcome::Parked(writer, rx)) => {
                    let mut guard = self
                        .state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if self.queued.load(Ordering::SeqCst) > 0 && !guard.shutting_down {
                        if !writer_pool_has_waiters() {
                            current = (writer, rx);
                            continue;
                        }
                        guard.parked = Some((writer, rx));
                        guard.active = false;
                        self.idle_cv.notify_all();
                        drop(guard);
                        self.ensure_running();
                        return;
                    }
                    if guard.shutting_down {
                        drop(writer);
                        drop(rx);
                    } else {
                        guard.parked = Some((writer, rx));
                    }
                    guard.active = false;
                    self.idle_cv.notify_all();
                    return;
                }
                Ok(WriterTurnOutcome::Exited) => {
                    let mut guard = self
                        .state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    guard.active = false;
                    self.idle_cv.notify_all();
                    return;
                }
                Err(_) => {
                    let mut guard = self
                        .state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    guard.active = false;
                    guard.panicked = true;
                    self.panicked_flag.store(true, Ordering::Release);
                    self.idle_cv.notify_all();
                    return;
                }
            }
        }
    }

    /// Marks shutdown, waits for any in-flight writer turn to exit, and
    /// drops parked state synchronously. Returns `true` if the writer panicked.
    pub(crate) fn shutdown_and_join(&self) -> bool {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.shutting_down = true;
        // Drop parked writer immediately if idle (zero thread wakeup needed).
        let _ = guard.parked.take();
        while guard.active {
            guard = self
                .idle_cv
                .wait(guard)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        guard.panicked || self.panicked_flag.load(Ordering::Acquire)
    }
}

/// Channel sender paired with an optional [`LazyWriterSlot`] that wakes the
/// shared writer pool whenever a unit is dispatched.
pub(crate) struct LazyWorkSender<W, U>
where
    W: Send + 'static,
    U: Send + 'static,
{
    tx: mpsc::SyncSender<U>,
    slot: Option<Arc<LazyWriterSlot<W, U>>>,
}

impl<W, U> Clone for LazyWorkSender<W, U>
where
    W: Send + 'static,
    U: Send + 'static,
{
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
            slot: self.slot.as_ref().map(Arc::clone),
        }
    }
}

impl<W, U> LazyWorkSender<W, U>
where
    W: Send + 'static,
    U: Send + 'static,
{
    pub(crate) fn new(tx: mpsc::SyncSender<U>, slot: Arc<LazyWriterSlot<W, U>>) -> Self {
        Self {
            tx,
            slot: Some(slot),
        }
    }

    #[cfg(test)]
    pub(crate) fn from_raw_for_test(tx: mpsc::SyncSender<U>) -> Self {
        Self { tx, slot: None }
    }

    pub(crate) fn try_send(&self, unit: U) -> Result<(), mpsc::TrySendError<U>> {
        if let Some(slot) = &self.slot {
            slot.queued.fetch_add(1, Ordering::SeqCst);
        }
        match self.tx.try_send(unit) {
            Ok(()) => {
                if let Some(slot) = &self.slot {
                    slot.ensure_running();
                }
                Ok(())
            }
            Err(error) => {
                if let Some(slot) = &self.slot {
                    slot.queued.fetch_sub(1, Ordering::SeqCst);
                }
                Err(error)
            }
        }
    }
}
