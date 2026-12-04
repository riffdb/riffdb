//! Cancellation- and deadline-aware admission waits.

use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::task::Poll;
use std::time::Instant;

use crate::{RequestControl, RequestDeadlineScheduler};

/// Closed reason a service wait ended before its protected operation completed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ControlledWaitError {
    Cancelled,
    DeadlineExceeded,
}

/// Closed reason a pre-admission capacity wait ended without a reservation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AdmissionWaitError {
    /// Request cancellation was proven while still unadmitted.
    Cancelled,
    /// The absolute admission wait cap elapsed while still unadmitted.
    AdmissionCapExceeded,
}

/// Races one cancellation-safe lower future against request cancellation and deadline.
pub(crate) async fn wait_with_control<F>(
    control: &RequestControl,
    deadline_scheduler: &dyn RequestDeadlineScheduler,
    future: F,
) -> Result<F::Output, ControlledWaitError>
where
    F: Future,
{
    let mut future = Box::pin(future);
    let mut cancelled = Box::pin(control.cancelled());
    let mut deadline = deadline_scheduler.wait_until(control.deadline());

    poll_fn(|context| {
        if control.is_cancelled() || Pin::as_mut(&mut cancelled).poll(context).is_ready() {
            return Poll::Ready(Err(ControlledWaitError::Cancelled));
        }
        if control.is_deadline_exceeded() || Pin::as_mut(&mut deadline).poll(context).is_ready() {
            return Poll::Ready(Err(ControlledWaitError::DeadlineExceeded));
        }
        Pin::as_mut(&mut future).poll(context).map(Ok)
    })
    .await
}

/// Bounded pre-admission wait: cancellation remains cancellation; the absolute
/// cap (not the raw request deadline) maps to overload.
///
/// Does not hold service-owned mutable state across the await. The admission
/// deadline is an absolute `Instant` already reduced by the service edge.
pub(crate) async fn wait_for_admission_capacity<F>(
    control: &RequestControl,
    deadline_scheduler: &dyn RequestDeadlineScheduler,
    admission_deadline: Instant,
    future: F,
) -> Result<F::Output, AdmissionWaitError>
where
    F: Future,
{
    let mut future = Box::pin(future);
    let mut cancelled = Box::pin(control.cancelled());
    let mut admission = deadline_scheduler.wait_until(admission_deadline);

    poll_fn(|context| {
        if control.is_cancelled() || Pin::as_mut(&mut cancelled).poll(context).is_ready() {
            return Poll::Ready(Err(AdmissionWaitError::Cancelled));
        }
        // Also treat an already-elapsed absolute cap as ready without waiting
        // for the scheduler future (covers clocks that only fire via poll of
        // a long-lived sleep registered against a later Instant).
        if control.is_deadline_exceeded()
            || Instant::now() >= admission_deadline
            || Pin::as_mut(&mut admission).poll(context).is_ready()
        {
            return Poll::Ready(Err(AdmissionWaitError::AdmissionCapExceeded));
        }
        Pin::as_mut(&mut future).poll(context).map(Ok)
    })
    .await
}

// Bounds policy reloads and lower-port admissions per unit of time even if a
// provider emits an adversarial sequence of immediate wake observations within
// a bounded projection wait. A wait that uses its window's observations waits
// for the next window; the wait deadline alone ends the wait, with the typed
// timeout. Shared by every service path that waits on a projection.
pub(crate) const MAX_PROJECTION_WAIT_OBSERVATIONS_PER_WINDOW: usize = 64;
pub(crate) const PROJECTION_WAIT_OBSERVATION_WINDOW: std::time::Duration =
    std::time::Duration::from_secs(1);

/// Closed reason a projection wait ended before its lower operation completed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ProjectionOperationWaitError {
    Controlled(ControlledWaitError),
    ProjectionDeadlineElapsed,
}

/// Polls one lower projection future exactly once, after request cancellation
/// and the request deadline: `None` when it is not ready at once.
///
/// A projection wait whose deadline has elapsed uses this for its final
/// capacity reservation, so saturated capacity answers from the wait's own
/// state instead of queuing until the request deadline. Dropping the pending
/// future releases its place in the queue.
pub(crate) async fn poll_projection_operation_once<F>(
    control: &RequestControl,
    future: F,
) -> Result<Option<F::Output>, ControlledWaitError>
where
    F: Future,
{
    let mut future = Box::pin(future);
    poll_fn(|context| {
        if control.is_cancelled() {
            return Poll::Ready(Err(ControlledWaitError::Cancelled));
        }
        if control.is_deadline_exceeded() {
            return Poll::Ready(Err(ControlledWaitError::DeadlineExceeded));
        }
        Poll::Ready(Ok(match Pin::as_mut(&mut future).poll(context) {
            Poll::Ready(output) => Some(output),
            Poll::Pending => None,
        }))
    })
    .await
}

/// Races one lower projection future against request cancellation, the request
/// deadline, and the optional projection wait deadline.
pub(crate) async fn wait_for_projection_operation<F>(
    control: &RequestControl,
    deadline_scheduler: &dyn RequestDeadlineScheduler,
    projection_deadline: Option<Instant>,
    future: F,
) -> Result<F::Output, ProjectionOperationWaitError>
where
    F: Future,
{
    let mut future = Box::pin(future);
    let mut cancelled = Box::pin(control.cancelled());
    let mut request_deadline = deadline_scheduler.wait_until(control.deadline());
    let mut projection_deadline_wait =
        projection_deadline.map(|deadline| deadline_scheduler.wait_until(deadline));

    poll_fn(|context| {
        if control.is_cancelled() || Pin::as_mut(&mut cancelled).poll(context).is_ready() {
            return Poll::Ready(Err(ProjectionOperationWaitError::Controlled(
                ControlledWaitError::Cancelled,
            )));
        }
        if control.is_deadline_exceeded()
            || Pin::as_mut(&mut request_deadline).poll(context).is_ready()
        {
            return Poll::Ready(Err(ProjectionOperationWaitError::Controlled(
                ControlledWaitError::DeadlineExceeded,
            )));
        }
        if projection_deadline.is_some_and(|deadline| Instant::now() >= deadline)
            || projection_deadline_wait
                .as_mut()
                .is_some_and(|deadline| Pin::as_mut(deadline).poll(context).is_ready())
        {
            return Poll::Ready(Err(ProjectionOperationWaitError::ProjectionDeadlineElapsed));
        }
        Pin::as_mut(&mut future).poll(context).map(Ok)
    })
    .await
}
