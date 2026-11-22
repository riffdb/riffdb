//! Bounded register-before-read waits for the local authoritative application head.
//!
//! A follower serves authoritative reads from its own applied prefix (REP-004).
//! A read-after-commit floor above that prefix waits for the prefix to reach
//! it, bounded by the earliest of the request deadline, cancellation, and the
//! server-owned freshness-wait ceiling (OQ-079), and otherwise ends in the
//! typed freshness family (OQ-080). A node without this port (the primary,
//! whose acknowledged commits are already visible) checks the floor once.

#[cfg(feature = "test-fixtures")]
#[path = "application_head_wait_probe.rs"]
mod probe;
#[cfg(feature = "test-fixtures")]
pub use probe::install_application_head_wait_probe;

use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::task::Poll;
use std::time::{Duration, Instant};

use riffdb_errors::{ApplicationErrorCode, PublicError, ValidationCode};
use riffdb_types::CommitSequence;

use crate::symbolic_query::application_validation_failure;
use crate::{RequestContext, RiffDbServiceInner, ServiceFailure, ServiceResult};

/// Maximum simultaneous application-head waiters in one process.
pub const MAX_APPLICATION_HEAD_WAITERS: usize = 256;

/// Server-owned ceiling on one authoritative read-after-commit wait (OQ-079).
///
/// It sits below the first-party clients' default request timeout, so a floor
/// that is not reached in time reaches the caller as the typed freshness
/// result rather than a transport timeout.
pub const MAX_APPLICATION_HEAD_WAIT: Duration = Duration::from_secs(10);

/// Closed failure of an application-head observation or wait.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ApplicationHeadWaitError {
    /// The local read publication was withdrawn or its source closed.
    Unavailable,
    /// Every process-wide waiter slot is in use.
    CapacityExceeded,
}

/// One registered wake: completes once the local application head reaches the
/// floor it was registered for, or fails when the publication is withdrawn.
/// Dropping it releases its waiter slot.
pub type ApplicationHeadWake =
    Pin<Box<dyn Future<Output = Result<(), ApplicationHeadWaitError>> + Send + 'static>>;

/// The local application head relative to one floor, observed after the wake
/// was registered so that no publication between the two can be missed.
pub enum ApplicationHeadObservation {
    /// The current published prefix already covers the floor.
    Reached,
    /// The prefix is below the floor; the wake fires when it is covered.
    Pending(ApplicationHeadWake),
}

/// Register-before-read notification over the locally published application head.
pub trait ApplicationHeadNotificationPort: Send + Sync {
    /// Registers a waiter for `floor`, then observes the current head.
    fn observe(
        &self,
        floor: CommitSequence,
    ) -> Result<ApplicationHeadObservation, ApplicationHeadWaitError>;
}

enum WaitEnd {
    Reached,
    Lost(ApplicationHeadWaitError),
    TimedOut,
    Cancelled,
}

/// Waits until the local application head covers `floor`.
///
/// Returns `Ok(true)` when it parked at least once, so the caller rechecks
/// current policy before it reads; `Ok(false)` when no wait was needed or no
/// port is installed. The caller then reads one complete snapshot and still
/// checks the floor against it.
pub(crate) async fn wait_for_application_head(
    service: &RiffDbServiceInner,
    context: &RequestContext,
    floor: Option<u64>,
) -> ServiceResult<bool> {
    let (Some(floor), Some(port)) = (
        floor,
        service.providers.application_head_notification.as_ref(),
    ) else {
        return Ok(false);
    };
    let floor = CommitSequence::new(floor).ok_or_else(freshness_unsatisfied)?;
    let control = context.control();
    let wait_deadline = Instant::now()
        .checked_add(MAX_APPLICATION_HEAD_WAIT)
        .map_or(control.deadline(), |ceiling| {
            ceiling.min(control.deadline())
        });
    let mut wake = match port.observe(floor).map_err(lost)? {
        ApplicationHeadObservation::Reached => return Ok(false),
        ApplicationHeadObservation::Pending(wake) => wake,
    };
    #[cfg(feature = "test-fixtures")]
    probe::observe();
    let mut cancelled = Box::pin(control.cancelled());
    let mut timer = service
        .providers
        .deadline_scheduler
        .wait_until(wait_deadline);
    let end = poll_fn(|cx| {
        if control.is_cancelled() || Pin::as_mut(&mut cancelled).poll(cx).is_ready() {
            return Poll::Ready(WaitEnd::Cancelled);
        }
        if let Poll::Ready(woken) = Pin::as_mut(&mut wake).poll(cx) {
            return Poll::Ready(woken.map_or_else(WaitEnd::Lost, |()| WaitEnd::Reached));
        }
        if Instant::now() >= wait_deadline || Pin::as_mut(&mut timer).poll(cx).is_ready() {
            return Poll::Ready(WaitEnd::TimedOut);
        }
        Poll::Pending
    })
    .await;
    // Release the waiter slot before any further work.
    drop(wake);
    match end {
        WaitEnd::Reached => Ok(true),
        WaitEnd::Lost(error) => Err(lost(error)),
        WaitEnd::Cancelled => Err(ServiceFailure::Cancelled),
        // One last observation: a publication racing the timer still counts.
        WaitEnd::TimedOut => match port.observe(floor) {
            Ok(ApplicationHeadObservation::Reached) => Ok(true),
            Ok(ApplicationHeadObservation::Pending(_))
            | Err(ApplicationHeadWaitError::CapacityExceeded) => Err(freshness_unsatisfied()),
            Err(error @ ApplicationHeadWaitError::Unavailable) => Err(lost(error)),
        },
    }
}

fn freshness_unsatisfied() -> ServiceFailure {
    application_validation_failure(
        ValidationCode::InvalidValue,
        ApplicationErrorCode::FreshnessUnsatisfied,
    )
}

fn lost(error: ApplicationHeadWaitError) -> ServiceFailure {
    match error {
        ApplicationHeadWaitError::Unavailable | ApplicationHeadWaitError::CapacityExceeded => {
            PublicError::storage_unavailable().into()
        }
    }
}
