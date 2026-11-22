//! Register-before-read, bound, and release of follower application-head waits.
use super::*;
use std::task::{Context, Poll, Waker};

fn sequence(value: u64) -> Option<CommitSequence> {
    CommitSequence::new(value)
}

fn notification(initial: Option<u64>) -> (watch::Sender<Option<Arc<u64>>>, HeadNotification<u64>) {
    let (sender, receiver) = watch::channel(initial.map(Arc::new));
    (
        sender,
        HeadNotification::new(receiver, |head| sequence(*head)),
    )
}

fn pending(observation: ApplicationHeadObservation) -> riffdb_service::ApplicationHeadWake {
    match observation {
        ApplicationHeadObservation::Pending(wake) => wake,
        ApplicationHeadObservation::Reached => panic!("floor unexpectedly reached"),
    }
}

fn poll(
    wake: &mut riffdb_service::ApplicationHeadWake,
) -> Poll<Result<(), ApplicationHeadWaitError>> {
    wake.as_mut().poll(&mut Context::from_waker(Waker::noop()))
}

#[test]
fn a_covered_floor_is_reached_without_a_waiter() {
    let (_sender, notification) = notification(Some(7));
    let floor = sequence(7).unwrap();
    assert!(matches!(
        notification.observe(floor).unwrap(),
        ApplicationHeadObservation::Reached
    ));
    assert_eq!(notification.waiters.load(Ordering::Acquire), 0);
}

#[test]
fn a_publication_before_the_first_poll_is_not_lost() {
    let (sender, notification) = notification(Some(3));
    let mut wake = pending(notification.observe(sequence(5).unwrap()).unwrap());
    // Published between registration and the first poll of the wake.
    sender.send_replace(Some(Arc::new(5)));
    assert_eq!(poll(&mut wake), Poll::Ready(Ok(())));
}

#[test]
fn a_lower_publication_keeps_waiting_and_a_covering_one_wakes() {
    let (sender, notification) = notification(Some(3));
    let mut wake = pending(notification.observe(sequence(9).unwrap()).unwrap());
    assert_eq!(poll(&mut wake), Poll::Pending);
    sender.send_replace(Some(Arc::new(8)));
    assert_eq!(poll(&mut wake), Poll::Pending);
    sender.send_replace(Some(Arc::new(10)));
    assert_eq!(poll(&mut wake), Poll::Ready(Ok(())));
}

#[test]
fn withdrawal_and_closure_fail_closed() {
    let (sender, notification) = notification(None);
    assert_eq!(
        notification.observe(sequence(1).unwrap()).err(),
        Some(ApplicationHeadWaitError::Unavailable)
    );
    sender.send_replace(Some(Arc::new(1)));
    let mut withdrawn = pending(notification.observe(sequence(2).unwrap()).unwrap());
    sender.send_replace(None);
    assert_eq!(
        poll(&mut withdrawn),
        Poll::Ready(Err(ApplicationHeadWaitError::Unavailable))
    );
    sender.send_replace(Some(Arc::new(1)));
    let mut closed = pending(notification.observe(sequence(2).unwrap()).unwrap());
    drop(sender);
    assert_eq!(
        poll(&mut closed),
        Poll::Ready(Err(ApplicationHeadWaitError::Unavailable))
    );
}

#[test]
fn waiters_are_bounded_and_dropping_a_wake_releases_its_slot() {
    let (_sender, notification) = notification(Some(1));
    let floor = sequence(2).unwrap();
    let mut held = (0..MAX_APPLICATION_HEAD_WAITERS)
        .map(|_| pending(notification.observe(floor).unwrap()))
        .collect::<Vec<_>>();
    assert_eq!(
        notification.observe(floor).err(),
        Some(ApplicationHeadWaitError::CapacityExceeded)
    );
    // A cancelled (dropped) wait, polled or not, frees exactly one slot.
    assert_eq!(poll(&mut held[0]), Poll::Pending);
    held.truncate(MAX_APPLICATION_HEAD_WAITERS - 1);
    assert_eq!(
        notification.waiters.load(Ordering::Acquire),
        MAX_APPLICATION_HEAD_WAITERS - 1
    );
    let _again = pending(notification.observe(floor).unwrap());
    drop(held);
    assert_eq!(notification.waiters.load(Ordering::Acquire), 1);
}
