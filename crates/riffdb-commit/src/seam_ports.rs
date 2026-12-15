//! Seam effect ports (ADR-0423 decision 3).
//!
//! Control-plane and replication seam code reaches monotonic clocks, timers,
//! task spawns, store worker execution, and entropy only through this module.
//!
//! - In production builds (`not(feature = "test-fixtures")`), every function
//!   dispatches statically to the unchanged production implementation in
//!   [`prod`]: no simulated clock, runtime, or entropy source is compiled in
//!   or selectable (`SIM-007`, `SIM-008`).
//! - Under `feature = "test-fixtures"`, a deterministic simulator may install
//!   per-node [`SeamPorts`] for the duration of a single-threaded task poll;
//!   when none is installed, regular Tokio tests fall straight through to
//!   [`prod`].

mod prod;

use std::fmt;
use std::future::Future;
use std::io;
use std::ops::{Add, AddAssign, Sub, SubAssign};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

#[cfg(feature = "test-fixtures")]
use std::cell::RefCell;
#[cfg(feature = "test-fixtures")]
use std::sync::Arc;
#[cfg(feature = "test-fixtures")]
use std::sync::atomic::{AtomicBool, Ordering};

#[cfg(feature = "test-fixtures")]
use crate::control_authority::ControlLeaseClock;

/// A monotonic nanosecond reading on [`SeamClock`].
#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct SeamInstant(u64);

impl SeamInstant {
    /// Constructs an instant from monotonic nanoseconds since clock origin.
    #[must_use]
    pub const fn from_nanos(nanos: u64) -> Self {
        Self(nanos)
    }

    /// Nanoseconds since clock origin.
    #[must_use]
    pub const fn as_nanos(self) -> u64 {
        self.0
    }

    /// The current reading on the active seam clock.
    #[must_use]
    pub fn now() -> Self {
        now()
    }

    /// Time elapsed since `self` on the active seam clock, saturating at zero.
    #[must_use]
    pub fn elapsed(self) -> Duration {
        now().saturating_duration_since(self)
    }

    /// `self + duration`, returning `None` on overflow.
    #[must_use]
    pub fn checked_add(self, duration: Duration) -> Option<Self> {
        let add = u64::try_from(duration.as_nanos()).ok()?;
        self.0.checked_add(add).map(Self)
    }

    /// `self - duration`, returning `None` on underflow.
    #[must_use]
    pub fn checked_sub(self, duration: Duration) -> Option<Self> {
        let sub = u64::try_from(duration.as_nanos()).ok()?;
        self.0.checked_sub(sub).map(Self)
    }

    /// Duration from `earlier` to `self`, saturating at zero if `earlier >= self`.
    #[must_use]
    pub const fn saturating_duration_since(self, earlier: Self) -> Duration {
        Duration::from_nanos(self.0.saturating_sub(earlier.0))
    }

    /// Duration from `earlier` to `self`, saturating at zero.
    #[must_use]
    pub const fn duration_since(self, earlier: Self) -> Duration {
        self.saturating_duration_since(earlier)
    }

    /// Converts an incoming standard `Instant` deadline (e.g. from transport
    /// ingress) into a [`SeamInstant`] on the active seam clock.
    #[must_use]
    pub fn from_std_deadline(deadline: std::time::Instant) -> Self {
        from_std_deadline(deadline)
    }

    /// Converts this [`SeamInstant`] into a `std::time::Instant` for storage
    /// checkpoint waits that accept a standard deadline.
    #[must_use]
    pub fn to_std_deadline(self) -> std::time::Instant {
        to_std_deadline(self)
    }
}

impl Add<Duration> for SeamInstant {
    type Output = Self;

    fn add(self, rhs: Duration) -> Self::Output {
        let add = u64::try_from(rhs.as_nanos()).unwrap_or(u64::MAX);
        Self(self.0.saturating_add(add))
    }
}

impl AddAssign<Duration> for SeamInstant {
    fn add_assign(&mut self, rhs: Duration) {
        *self = *self + rhs;
    }
}

impl Sub<Duration> for SeamInstant {
    type Output = Self;

    fn sub(self, rhs: Duration) -> Self::Output {
        let sub = u64::try_from(rhs.as_nanos()).unwrap_or(u64::MAX);
        Self(self.0.saturating_sub(sub))
    }
}

impl SubAssign<Duration> for SeamInstant {
    fn sub_assign(&mut self, rhs: Duration) {
        *self = *self - rhs;
    }
}

impl Sub<SeamInstant> for SeamInstant {
    type Output = Duration;

    fn sub(self, rhs: SeamInstant) -> Self::Output {
        self.saturating_duration_since(rhs)
    }
}

/// Monotonic clock port for seam timeouts, backoffs, and rate limits.
pub trait SeamClock: Send + Sync + 'static {
    /// Current monotonic instant.
    fn now(&self) -> SeamInstant;
}

/// Error returned when the entropy port cannot produce bytes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SeamEntropyError;

impl fmt::Display for SeamEntropyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("seam entropy source unavailable")
    }
}

impl std::error::Error for SeamEntropyError {}

/// Entropy port for node identity, hold identifiers, and consensus jitter.
pub trait SeamEntropy: Send + Sync + 'static {
    /// Fills `dest` with entropy bytes.
    fn fill_bytes(&self, dest: &mut [u8]) -> Result<(), SeamEntropyError>;
}

/// Timeout elapsed error returned by [`timeout`] and [`timeout_at`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SeamTimeoutError;

impl fmt::Display for SeamTimeoutError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("deadline has elapsed")
    }
}

impl std::error::Error for SeamTimeoutError {}

/// Error returned when a spawned seam task fails to yield its output.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SeamJoinError {
    /// Task was cancelled or aborted before completion.
    Cancelled,
    /// Task panicked while executing.
    Panicked,
}

impl SeamJoinError {
    /// Whether the task terminated because of a panic.
    #[must_use]
    pub const fn is_panic(&self) -> bool {
        matches!(self, Self::Panicked)
    }

    /// Whether the task was cancelled.
    #[must_use]
    pub const fn is_cancelled(&self) -> bool {
        matches!(self, Self::Cancelled)
    }
}

impl fmt::Display for SeamJoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Cancelled => f.write_str("seam task cancelled"),
            Self::Panicked => f.write_str("seam task panicked"),
        }
    }
}

impl std::error::Error for SeamJoinError {}

/// Abort handle returned by [`SeamRuntime::spawn_boxed`] in simulated runs.
#[cfg(feature = "test-fixtures")]
#[derive(Clone, Debug)]
pub struct SeamAbortHandle {
    aborted: Arc<AtomicBool>,
    finished: Arc<AtomicBool>,
}

#[cfg(feature = "test-fixtures")]
impl SeamAbortHandle {
    /// Creates a fresh abort/finished state pair.
    #[must_use]
    pub fn new() -> (Self, Arc<AtomicBool>, Arc<AtomicBool>) {
        let aborted = Arc::new(AtomicBool::new(false));
        let finished = Arc::new(AtomicBool::new(false));
        (
            Self {
                aborted: Arc::clone(&aborted),
                finished: Arc::clone(&finished),
            },
            aborted,
            finished,
        )
    }

    /// Marks the task aborted.
    pub fn abort(&self) {
        self.aborted.store(true, Ordering::SeqCst);
    }

    /// Whether the task has finished.
    #[must_use]
    pub fn is_finished(&self) -> bool {
        self.finished.load(Ordering::SeqCst)
    }
}

/// Runtime port for seam timers, spawns, blocking jobs, and store workers.
#[cfg(feature = "test-fixtures")]
pub trait SeamRuntime: Send + Sync + 'static {
    /// Sleeps for `duration` on the node's monotonic clock.
    fn sleep(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send>>;

    /// Sleeps until `deadline` on the node's monotonic clock.
    fn sleep_until(&self, deadline: SeamInstant) -> Pin<Box<dyn Future<Output = ()> + Send>>;

    /// Spawns a future onto the node's executor.
    fn spawn_boxed(
        &self,
        future: Pin<Box<dyn Future<Output = ()> + Send + 'static>>,
    ) -> SeamAbortHandle;

    /// Schedules a synchronous closure as a task on the node's executor.
    fn spawn_blocking_boxed(&self, job: Box<dyn FnOnce() + Send + 'static>) -> SeamAbortHandle;

    /// Whether `StoreWorker` runs as a task on this runtime instead of an OS thread.
    fn runs_store_worker_as_task(&self) -> bool {
        true
    }

    /// Optional per-write sync latency simulated for control-store durability.
    fn control_store_sync_latency(&self) -> Duration {
        Duration::ZERO
    }
}

/// Complete per-node seam port bundle installed by the deterministic simulator.
#[cfg(feature = "test-fixtures")]
pub struct SeamPorts {
    /// Per-node monotonic clock.
    pub clock: Arc<dyn SeamClock>,
    /// Per-node suspension-counting lease clock (`ControlLeaseClock`).
    pub lease_clock: Arc<dyn ControlLeaseClock>,
    /// Per-node timers and task executor.
    pub runtime: Arc<dyn SeamRuntime>,
    /// Per-node deterministic entropy source.
    pub entropy: Arc<dyn SeamEntropy>,
}

#[cfg(feature = "test-fixtures")]
thread_local! {
    static ACTIVE_PORTS: RefCell<Option<Arc<SeamPorts>>> = const { RefCell::new(None) };
}

/// RAII guard restoring the previous active [`SeamPorts`] on drop.
#[cfg(feature = "test-fixtures")]
pub struct SeamPortsGuard {
    previous: Option<Arc<SeamPorts>>,
}

#[cfg(feature = "test-fixtures")]
impl Drop for SeamPortsGuard {
    fn drop(&mut self) {
        ACTIVE_PORTS.with(|slot| {
            *slot.borrow_mut() = self.previous.take();
        });
    }
}

/// Installs `ports` as the active thread-local seam context until the guard drops.
#[cfg(feature = "test-fixtures")]
#[must_use]
pub fn enter_seam_ports(ports: Arc<SeamPorts>) -> SeamPortsGuard {
    let previous = ACTIVE_PORTS.with(|slot| slot.borrow_mut().replace(ports));
    SeamPortsGuard { previous }
}

/// Returns the currently active simulated seam ports, if inside a simulator poll.
#[cfg(feature = "test-fixtures")]
#[must_use]
pub fn active_seam_ports() -> Option<Arc<SeamPorts>> {
    ACTIVE_PORTS.with(|slot| slot.borrow().clone())
}

/// Returns the active simulated lease clock if inside a simulator poll.
#[cfg(feature = "test-fixtures")]
#[must_use]
pub fn try_sim_lease_clock() -> Option<Arc<dyn ControlLeaseClock>> {
    active_seam_ports().map(|ports| Arc::clone(&ports.lease_clock))
}

/// Fills `dest` from the active simulated entropy port if inside a simulator poll.
#[cfg(feature = "test-fixtures")]
pub fn try_fill_sim_entropy(dest: &mut [u8]) -> Option<Result<(), SeamEntropyError>> {
    active_seam_ports().map(|ports| ports.entropy.fill_bytes(dest))
}

/// Whether the active runtime runs `StoreWorker` as a spawned task rather than an OS thread.
#[must_use]
pub fn runs_store_worker_as_task() -> bool {
    #[cfg(feature = "test-fixtures")]
    if let Some(ports) = active_seam_ports() {
        return ports.runtime.runs_store_worker_as_task();
    }
    false
}

/// Simulated control-store sync latency (zero in production).
#[must_use]
pub fn control_store_sync_latency() -> Duration {
    #[cfg(feature = "test-fixtures")]
    if let Some(ports) = active_seam_ports() {
        return ports.runtime.control_store_sync_latency();
    }
    Duration::ZERO
}

/// Current monotonic instant on [`SeamClock`].
#[must_use]
pub fn now() -> SeamInstant {
    #[cfg(feature = "test-fixtures")]
    if let Some(ports) = active_seam_ports() {
        return ports.clock.now();
    }
    prod::now()
}

/// Converts a `std::time::Instant` deadline to a [`SeamInstant`].
#[must_use]
pub fn from_std_deadline(deadline: std::time::Instant) -> SeamInstant {
    #[cfg(feature = "test-fixtures")]
    if let Some(ports) = active_seam_ports() {
        // Compute remaining duration relative to wall clock and map onto simulated clock.
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        return ports.clock.now() + remaining;
    }
    prod::from_std_instant(deadline)
}

/// Converts a [`SeamInstant`] deadline to a `std::time::Instant`.
#[must_use]
pub fn to_std_deadline(deadline: SeamInstant) -> std::time::Instant {
    #[cfg(feature = "test-fixtures")]
    if let Some(ports) = active_seam_ports() {
        let remaining = deadline.saturating_duration_since(ports.clock.now());
        return std::time::Instant::now() + remaining;
    }
    prod::to_std_instant(deadline)
}

/// Future returned by [`sleep`] and [`sleep_until`].
pub struct SeamSleep {
    inner: SeamSleepInner,
}

enum SeamSleepInner {
    Prod(Pin<Box<tokio::time::Sleep>>),
    #[cfg(feature = "test-fixtures")]
    Sim(Pin<Box<dyn Future<Output = ()> + Send>>),
}

impl Future for SeamSleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match &mut self.inner {
            SeamSleepInner::Prod(sleep) => sleep.as_mut().poll(cx),
            #[cfg(feature = "test-fixtures")]
            SeamSleepInner::Sim(sleep) => sleep.as_mut().poll(cx),
        }
    }
}

/// Sleeps for `duration` on the active [`SeamRuntime`].
#[must_use]
pub fn sleep(duration: Duration) -> SeamSleep {
    #[cfg(feature = "test-fixtures")]
    if let Some(ports) = active_seam_ports() {
        return SeamSleep {
            inner: SeamSleepInner::Sim(ports.runtime.sleep(duration)),
        };
    }
    SeamSleep {
        inner: SeamSleepInner::Prod(Box::pin(prod::sleep(duration))),
    }
}

/// Sleeps until `deadline` on the active [`SeamRuntime`].
#[must_use]
pub fn sleep_until(deadline: SeamInstant) -> SeamSleep {
    #[cfg(feature = "test-fixtures")]
    if let Some(ports) = active_seam_ports() {
        return SeamSleep {
            inner: SeamSleepInner::Sim(ports.runtime.sleep_until(deadline)),
        };
    }
    SeamSleep {
        inner: SeamSleepInner::Prod(Box::pin(prod::sleep_until(deadline))),
    }
}

/// Future returned by [`timeout`] and [`timeout_at`].
pub struct SeamTimeout<F> {
    inner: SeamTimeoutInner<F>,
}

enum SeamTimeoutInner<F> {
    Prod(Pin<Box<tokio::time::Timeout<F>>>),
    #[cfg(feature = "test-fixtures")]
    Sim {
        future: Pin<Box<F>>,
        sleep: Pin<Box<dyn Future<Output = ()> + Send>>,
    },
}

impl<F> Unpin for SeamTimeout<F> {}

impl<F: Future> Future for SeamTimeout<F> {
    type Output = Result<F::Output, SeamTimeoutError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match &mut self.inner {
            SeamTimeoutInner::Prod(t) => prod::poll_tokio_timeout(t.as_mut(), cx),
            #[cfg(feature = "test-fixtures")]
            SeamTimeoutInner::Sim { future, sleep } => {
                // Deterministic biased poll: inner future first, then timer.
                if let Poll::Ready(value) = future.as_mut().poll(cx) {
                    return Poll::Ready(Ok(value));
                }
                if sleep.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(Err(SeamTimeoutError));
                }
                Poll::Pending
            }
        }
    }
}

/// Bounds `future` to complete within `duration` on the active [`SeamRuntime`].
#[must_use]
pub fn timeout<F: Future>(duration: Duration, future: F) -> SeamTimeout<F> {
    #[cfg(feature = "test-fixtures")]
    if let Some(ports) = active_seam_ports() {
        return SeamTimeout {
            inner: SeamTimeoutInner::Sim {
                future: Box::pin(future),
                sleep: ports.runtime.sleep(duration),
            },
        };
    }
    SeamTimeout {
        inner: SeamTimeoutInner::Prod(Box::pin(prod::timeout(duration, future))),
    }
}

/// Bounds `future` to complete before `deadline` on the active [`SeamRuntime`].
#[must_use]
pub fn timeout_at<F: Future>(deadline: SeamInstant, future: F) -> SeamTimeout<F> {
    #[cfg(feature = "test-fixtures")]
    if let Some(ports) = active_seam_ports() {
        return SeamTimeout {
            inner: SeamTimeoutInner::Sim {
                future: Box::pin(future),
                sleep: ports.runtime.sleep_until(deadline),
            },
        };
    }
    SeamTimeout {
        inner: SeamTimeoutInner::Prod(Box::pin(prod::timeout_at(deadline, future))),
    }
}

/// Handle to a task spawned through [`spawn`] or [`spawn_blocking`].
pub struct SeamJoinHandle<T> {
    inner: SeamJoinHandleInner<T>,
}

enum SeamJoinHandleInner<T> {
    Prod(tokio::task::JoinHandle<T>),
    #[cfg(feature = "test-fixtures")]
    Sim {
        receiver: tokio::sync::oneshot::Receiver<T>,
        abort: SeamAbortHandle,
    },
}

impl<T> fmt::Debug for SeamJoinHandle<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SeamJoinHandle").finish_non_exhaustive()
    }
}

impl<T> Unpin for SeamJoinHandle<T> {}

impl<T> SeamJoinHandle<T> {
    /// Requests cancellation of the spawned task.
    pub fn abort(&self) {
        match &self.inner {
            SeamJoinHandleInner::Prod(handle) => handle.abort(),
            #[cfg(feature = "test-fixtures")]
            SeamJoinHandleInner::Sim { abort, .. } => abort.abort(),
        }
    }

    /// Whether the spawned task has completed.
    #[must_use]
    pub fn is_finished(&self) -> bool {
        match &self.inner {
            SeamJoinHandleInner::Prod(handle) => handle.is_finished(),
            #[cfg(feature = "test-fixtures")]
            SeamJoinHandleInner::Sim { abort, .. } => abort.is_finished(),
        }
    }

    /// Unwraps the underlying production Tokio `JoinHandle`, or `None` when
    /// running on a simulated runtime.
    #[must_use]
    pub fn into_tokio_handle(self) -> Option<tokio::task::JoinHandle<T>> {
        match self.inner {
            SeamJoinHandleInner::Prod(handle) => Some(handle),
            #[cfg(feature = "test-fixtures")]
            SeamJoinHandleInner::Sim { .. } => None,
        }
    }
}

impl<T> Future for SeamJoinHandle<T> {
    type Output = Result<T, SeamJoinError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match &mut self.inner {
            SeamJoinHandleInner::Prod(handle) => match Pin::new(handle).poll(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(Ok(val)) => Poll::Ready(Ok(val)),
                Poll::Ready(Err(err)) => Poll::Ready(Err(prod::map_join_error(err))),
            },
            #[cfg(feature = "test-fixtures")]
            SeamJoinHandleInner::Sim { receiver, .. } => match Pin::new(receiver).poll(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(Ok(val)) => Poll::Ready(Ok(val)),
                Poll::Ready(Err(_)) => Poll::Ready(Err(SeamJoinError::Cancelled)),
            },
        }
    }
}

/// Spawns `future` on the active [`SeamRuntime`].
pub fn spawn<F>(future: F) -> SeamJoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    #[cfg(feature = "test-fixtures")]
    if let Some(ports) = active_seam_ports() {
        let (tx, receiver) = tokio::sync::oneshot::channel();
        let abort = ports.runtime.spawn_boxed(Box::pin(async move {
            let output = future.await;
            let _ = tx.send(output);
        }));
        return SeamJoinHandle {
            inner: SeamJoinHandleInner::Sim { receiver, abort },
        };
    }
    SeamJoinHandle {
        inner: SeamJoinHandleInner::Prod(prod::spawn(future)),
    }
}

/// Spawns `future` if an async runtime is currently active (used from `Drop` or
/// synchronous callbacks where no runtime may exist).
pub fn try_spawn<F>(future: F) -> Option<SeamJoinHandle<F::Output>>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    #[cfg(feature = "test-fixtures")]
    if active_seam_ports().is_some() {
        return Some(spawn(future));
    }
    prod::try_spawn_on_current(future).map(|handle| SeamJoinHandle {
        inner: SeamJoinHandleInner::Prod(handle),
    })
}

/// Runs a blocking closure on the active [`SeamRuntime`] (Tokio's blocking pool
/// in production; scheduled task on the single-threaded executor in simulation).
pub fn spawn_blocking<F, T>(f: F) -> SeamJoinHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    #[cfg(feature = "test-fixtures")]
    if let Some(ports) = active_seam_ports() {
        let (tx, receiver) = tokio::sync::oneshot::channel();
        let abort = ports.runtime.spawn_blocking_boxed(Box::new(move || {
            let output = f();
            let _ = tx.send(output);
        }));
        return SeamJoinHandle {
            inner: SeamJoinHandleInner::Sim { receiver, abort },
        };
    }
    SeamJoinHandle {
        inner: SeamJoinHandleInner::Prod(prod::spawn_blocking(f)),
    }
}

/// Spawns a dedicated production OS worker thread (`StoreWorker` or registration
/// worker). Simulation paths check [`runs_store_worker_as_task`] first and use
/// [`spawn`] instead.
pub fn spawn_store_worker(
    name: &'static str,
    job: Box<dyn FnOnce() + Send + 'static>,
) -> io::Result<()> {
    prod::spawn_store_worker(name, job)
}
