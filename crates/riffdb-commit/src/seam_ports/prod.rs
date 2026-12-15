//! Production implementations of the ADR-0423 decision 3 seam ports.
//!
//! Each production implementation is the unchanged wall-clock / tokio / OS
//! thread primitive used before ADR-0423. No simulated clock, timer, task
//! executor, or entropy source exists in this module.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::OnceLock;
use std::task::{Context, Poll};
use std::time::Duration;

use super::{SeamInstant, SeamJoinError, SeamTimeoutError};

/// Process-monotonic origin for [`SeamInstant`] in production.
///
/// Anchored to `tokio::time::Instant::now()` so production timeouts and
/// tokio-paused tests share one exact monotonic timeline.
fn origin() -> tokio::time::Instant {
    static ORIGIN: OnceLock<tokio::time::Instant> = OnceLock::new();
    *ORIGIN.get_or_init(tokio::time::Instant::now)
}

pub(super) fn now() -> SeamInstant {
    let elapsed = tokio::time::Instant::now()
        .saturating_duration_since(origin())
        .as_nanos();
    SeamInstant::from_nanos(u64::try_from(elapsed).unwrap_or(u64::MAX - 1))
}

pub(super) fn from_std_instant(instant: std::time::Instant) -> SeamInstant {
    let tokio_instant = tokio::time::Instant::from_std(instant);
    let elapsed = tokio_instant.saturating_duration_since(origin()).as_nanos();
    SeamInstant::from_nanos(u64::try_from(elapsed).unwrap_or(u64::MAX - 1))
}

pub(super) fn to_std_instant(deadline: SeamInstant) -> std::time::Instant {
    to_tokio_instant(deadline).into_std()
}

fn to_tokio_instant(instant: SeamInstant) -> tokio::time::Instant {
    origin()
        .checked_add(Duration::from_nanos(instant.as_nanos()))
        .unwrap_or_else(tokio::time::Instant::now)
}

pub(super) fn sleep(duration: Duration) -> tokio::time::Sleep {
    tokio::time::sleep(duration)
}

pub(super) fn sleep_until(deadline: SeamInstant) -> tokio::time::Sleep {
    tokio::time::sleep_until(to_tokio_instant(deadline))
}

pub(super) fn timeout<F>(duration: Duration, future: F) -> tokio::time::Timeout<F>
where
    F: Future,
{
    tokio::time::timeout(duration, future)
}

pub(super) fn timeout_at<F>(deadline: SeamInstant, future: F) -> tokio::time::Timeout<F>
where
    F: Future,
{
    tokio::time::timeout_at(to_tokio_instant(deadline), future)
}

pub(super) fn spawn<F>(future: F) -> tokio::task::JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    tokio::spawn(future)
}

pub(super) fn try_spawn_on_current<F>(future: F) -> Option<tokio::task::JoinHandle<F::Output>>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    tokio::runtime::Handle::try_current()
        .ok()
        .map(|handle| handle.spawn(future))
}

pub(super) fn spawn_blocking<F, T>(f: F) -> tokio::task::JoinHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(f)
}

pub(super) fn spawn_store_worker(
    name: &'static str,
    job: Box<dyn FnOnce() + Send + 'static>,
) -> io::Result<()> {
    std::thread::Builder::new()
        .name(name.to_owned())
        .spawn(job)
        .map(|_| ())
}

pub(super) fn map_join_error(error: tokio::task::JoinError) -> SeamJoinError {
    if error.is_panic() {
        SeamJoinError::Panicked
    } else {
        SeamJoinError::Cancelled
    }
}

pub(super) fn poll_tokio_timeout<F: Future>(
    timeout: Pin<&mut tokio::time::Timeout<F>>,
    cx: &mut Context<'_>,
) -> Poll<Result<F::Output, SeamTimeoutError>> {
    match timeout.poll(cx) {
        Poll::Pending => Poll::Pending,
        Poll::Ready(Ok(value)) => Poll::Ready(Ok(value)),
        Poll::Ready(Err(_)) => Poll::Ready(Err(SeamTimeoutError)),
    }
}
