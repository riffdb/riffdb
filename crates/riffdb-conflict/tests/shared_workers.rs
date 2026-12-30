//! Public-boundary tests for ADR-0446 Amendment 1 (`WP-1063`):
//! verifies that 512 concurrently active `ShardedConflictManager` instances
//! share O(1) process-wide deadline and telemetry workers while preserving
//! per-manager deadline expiry, drop cleanup, and observer telemetry isolation.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};

use riffdb_conflict::{
    CancellationToken, ConflictError, ConflictEvent, ConflictEventKind, ConflictManager as _,
    ConflictManagerConfig, ConflictObserver, ShardedConflictManager,
};
use riffdb_types::{AggregateTypeId, ConflictKey, ConflictKeyBuilder};

struct CountingObserver {
    acquired: AtomicUsize,
    released: AtomicUsize,
    timed_out: AtomicUsize,
    notify: (Mutex<usize>, Condvar),
}

impl Default for CountingObserver {
    fn default() -> Self {
        Self {
            acquired: AtomicUsize::new(0),
            released: AtomicUsize::new(0),
            timed_out: AtomicUsize::new(0),
            notify: (Mutex::new(0), Condvar::new()),
        }
    }
}

impl CountingObserver {
    fn wait_for_total(&self, expected: usize, timeout: Duration) -> usize {
        let (lock, cv) = &self.notify;
        let deadline = Instant::now() + timeout;
        let mut count = lock.lock().expect("lock");
        while *count < expected {
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                break;
            };
            let (next, _) = cv.wait_timeout(count, remaining).expect("wait");
            count = next;
        }
        *count
    }
}

impl ConflictObserver for CountingObserver {
    fn observe(&self, event: ConflictEvent) {
        match event.kind() {
            ConflictEventKind::Acquired => {
                self.acquired.fetch_add(1, Ordering::AcqRel);
            }
            ConflictEventKind::Released => {
                self.released.fetch_add(1, Ordering::AcqRel);
            }
            ConflictEventKind::DeadlineExceeded => {
                self.timed_out.fetch_add(1, Ordering::AcqRel);
            }
            _ => {}
        }
        let (lock, cv) = &self.notify;
        let mut count = lock.lock().expect("lock");
        *count += 1;
        cv.notify_all();
    }
}

struct ThreadWake(std::thread::Thread);

impl Wake for ThreadWake {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = Box::pin(future);
    let waker = Waker::from(Arc::new(ThreadWake(std::thread::current())));
    let mut cx = Context::from_waker(&waker);
    loop {
        match Pin::as_mut(&mut future).poll(&mut cx) {
            Poll::Ready(out) => return out,
            Poll::Pending => std::thread::park(),
        }
    }
}

fn conflict_key(id: u64) -> ConflictKey {
    let mut builder = ConflictKeyBuilder::new(AggregateTypeId::new(1).expect("nonzero aggregate"));
    builder.push_u64(id).expect("push u64");
    builder.finish().expect("finish conflict key")
}

#[cfg(target_os = "linux")]
fn process_os_thread_count() -> usize {
    let status = std::fs::read_to_string("/proc/self/status").expect("read /proc/self/status");
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("Threads:") {
            return rest.trim().parse::<usize>().expect("parse Threads count");
        }
    }
    panic!("Threads: line missing from /proc/self/status");
}

#[test]
fn five_hundred_twelve_active_conflict_managers_share_bounded_workers() {
    const MANAGER_COUNT: usize = 512;

    #[cfg(target_os = "linux")]
    let threads_before = process_os_thread_count();

    let mut managers = Vec::with_capacity(MANAGER_COUNT);
    let mut observers = Vec::with_capacity(MANAGER_COUNT);
    for _ in 0..MANAGER_COUNT {
        let observer = Arc::new(CountingObserver::default());
        let manager = ShardedConflictManager::with_observer(
            ConflictManagerConfig::default(),
            Arc::clone(&observer) as Arc<dyn ConflictObserver>,
        )
        .expect("build conflict manager");
        managers.push(manager);
        observers.push(observer);
    }

    // Exercise simultaneous writes (acquire + release) across all 512 managers.
    for (idx, manager) in managers.iter().enumerate() {
        let lease = block_on(manager.acquire_mut(
            vec![conflict_key(idx as u64)],
            Instant::now() + Duration::from_secs(5),
            CancellationToken::new(),
        ))
        .expect("immediate acquisition");
        lease.release();
    }

    #[cfg(target_os = "linux")]
    {
        let threads_after = process_os_thread_count();
        let delta = threads_after.saturating_sub(threads_before);
        assert!(
            delta <= 8,
            "512 active ShardedConflictManagers must share O(1) background workers (<= 8 threads added), observed delta={delta} (before={threads_before}, after={threads_after})"
        );
    }

    // Verify independent deadline expiration across distinct managers on the shared wheel.
    let mut holders = Vec::new();
    for idx in [0usize, 127, 255, 511] {
        let holder = block_on(managers[idx].acquire_mut(
            vec![conflict_key(9_000)],
            Instant::now() + Duration::from_secs(5),
            CancellationToken::new(),
        ))
        .expect("holder lease");
        holders.push((idx, holder));
    }

    for &(idx, _) in &holders {
        let err = block_on(managers[idx].acquire_mut(
            vec![conflict_key(9_000)],
            Instant::now() + Duration::from_millis(25),
            CancellationToken::new(),
        ))
        .expect_err("contended waiter must time out via shared deadline wheel");
        assert_eq!(err, ConflictError::DeadlineExceeded);
    }

    for (_, holder) in holders {
        holder.release();
    }

    // Drop the first half of the managers while keeping the second half active, then verify
    // surviving managers still expire deadlines and deliver telemetry cleanly.
    managers.drain(0..256);
    observers.drain(0..256);

    let survivor = &managers[managers.len() - 1];
    let survivor_observer = &observers[observers.len() - 1];
    let holder = block_on(survivor.acquire_mut(
        vec![conflict_key(77)],
        Instant::now() + Duration::from_secs(5),
        CancellationToken::new(),
    ))
    .expect("survivor holder");
    let err = block_on(survivor.acquire_mut(
        vec![conflict_key(77)],
        Instant::now() + Duration::from_millis(25),
        CancellationToken::new(),
    ))
    .expect_err("survivor waiter must expire after sibling managers drop");
    assert_eq!(err, ConflictError::DeadlineExceeded);
    holder.release();

    // Expect all 10 events on this manager: initial acquire+release (2), earlier
    // holder+queued+timeout+release (4), survivor holder+queued+timeout+release (4).
    let observed = survivor_observer.wait_for_total(10, Duration::from_secs(5));
    assert!(
        observed >= 10,
        "expected >= 10 telemetry events on surviving manager, got {observed}"
    );
    assert_eq!(survivor_observer.acquired.load(Ordering::Acquire), 3);
    assert_eq!(survivor_observer.released.load(Ordering::Acquire), 3);
    assert_eq!(survivor_observer.timed_out.load(Ordering::Acquire), 2);
}
