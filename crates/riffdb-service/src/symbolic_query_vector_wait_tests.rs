//! ADR-0412 decision 3: the vector freshness wait is bounded only by the
//! declared wait and the request deadline, never by a count of publishes.
// req: VEC-005, VEC-011
use super::*;

const SOURCE: &str = "Document.embedding";
/// Publishes after which the wait gave up before ADR-0412.
const OLD_OBSERVATION_CAP: usize = 64;

fn block_on<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("runtime")
        .block_on(future)
}

fn deadline_in(duration: Duration) -> Instant {
    Instant::now().checked_add(duration).expect("deadline")
}

/// Every pass publishes once after registering, so each wake is a real
/// publish that does not satisfy the read. The read is served only on the
/// pass after the 65th such publish, beyond the old 64-observation cap.
// req: VEC-005, VEC-011
#[test]
fn publishes_that_do_not_satisfy_the_read_do_not_shorten_the_wait() {
    let notifier = crate::ColumnarNotifier::from_names([SOURCE.to_owned()]);
    let (control, _cancel) = crate::RequestControl::new(deadline_in(Duration::from_secs(30)));
    let publishes_before_served = OLD_OBSERVATION_CAP + 1;
    let mut attempts = 0_usize;
    let mut rechecks = 0_usize;
    let wait = block_on(wait_for_vector_freshness(
        &notifier,
        SOURCE,
        &control,
        deadline_in(Duration::from_secs(10)),
        || {
            attempts += 1;
            if attempts > publishes_before_served {
                return Ok(attempts);
            }
            notifier.notify(SOURCE).expect("publish");
            Err(VectorProjectionPortError::FreshnessUnsatisfied)
        },
        || {
            rechecks += 1;
            async { Ok(()) }
        },
    ))
    .expect("wait");
    assert_eq!(
        wait,
        VectorFreshnessWait::Served(publishes_before_served + 1),
        "the read is served after more publishes than the old cap"
    );
    assert_eq!(
        rechecks, publishes_before_served,
        "authority is rechecked on every publish"
    );
}

/// With no publish the wait ends at its deadline with the typed freshness
/// refusal.
// req: VEC-005
#[test]
fn an_unsatisfied_read_is_refused_at_the_wait_deadline() {
    let notifier = crate::ColumnarNotifier::from_names([SOURCE.to_owned()]);
    let (control, _cancel) = crate::RequestControl::new(deadline_in(Duration::from_secs(30)));
    let wait_deadline = deadline_in(Duration::from_millis(20));
    let wait = block_on(wait_for_vector_freshness(
        &notifier,
        SOURCE,
        &control,
        wait_deadline,
        || Err::<(), _>(VectorProjectionPortError::FreshnessUnsatisfied),
        || async { Ok(()) },
    ))
    .expect("wait");
    assert!(Instant::now() >= wait_deadline);
    assert_eq!(
        wait,
        VectorFreshnessWait::Refused(VectorProjectionPortError::FreshnessUnsatisfied)
    );
}

/// ADR-0412 decision 4: a size-bound refusal is returned at once and is not
/// retried by the wait.
// req: VEC-005
#[test]
fn an_unavailable_read_is_refused_at_once_and_not_retried() {
    let notifier = crate::ColumnarNotifier::from_names([SOURCE.to_owned()]);
    let (control, _cancel) = crate::RequestControl::new(deadline_in(Duration::from_secs(30)));
    let mut attempts = 0_usize;
    let wait = block_on(wait_for_vector_freshness(
        &notifier,
        SOURCE,
        &control,
        deadline_in(Duration::from_secs(10)),
        || {
            attempts += 1;
            Err::<(), _>(VectorProjectionPortError::Unavailable)
        },
        || async { Ok(()) },
    ))
    .expect("wait");
    assert_eq!(
        wait,
        VectorFreshnessWait::Refused(VectorProjectionPortError::Unavailable)
    );
    assert_eq!(attempts, 1);
}
