pub use riffdb_observability::{
    ConflictEvent, ConflictEventKind, ConflictObserver, NoopConflictObserver,
};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{SyncSender, TrySendError, sync_channel};
use std::sync::{Arc, OnceLock};
use std::thread;

pub(crate) const DEFAULT_TELEMETRY_QUEUE_CAPACITY: usize = 4_096;

/// Bounded process-wide handoff channel shared across all production conflict
/// managers (`ADR-0446` Amendment 1). Per-manager `in_flight` caps ensure one
/// noisy database can never starve sibling observers.
const SHARED_TELEMETRY_CHANNEL_CAPACITY: usize = 16_384;

struct TelemetryEnvelope {
    observer: Arc<dyn ConflictObserver>,
    event: ConflictEvent,
    in_flight: Arc<AtomicUsize>,
}

impl Drop for TelemetryEnvelope {
    fn drop(&mut self) {
        self.in_flight.fetch_sub(1, Ordering::AcqRel);
    }
}

static SHARED_TELEMETRY_SENDER: OnceLock<Result<SyncSender<TelemetryEnvelope>, ()>> =
    OnceLock::new();

fn shared_telemetry_sender() -> Result<SyncSender<TelemetryEnvelope>, ConflictTelemetryBuildError> {
    let result = SHARED_TELEMETRY_SENDER.get_or_init(|| {
        let (sender, receiver) =
            sync_channel::<TelemetryEnvelope>(SHARED_TELEMETRY_CHANNEL_CAPACITY);
        thread::Builder::new()
            .name("riffdb-conflict-telemetry".to_owned())
            .spawn(move || {
                while let Ok(envelope) = receiver.recv() {
                    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        envelope.observer.observe(envelope.event);
                    }));
                    drop(envelope);
                }
            })
            .map_err(|_| ())?;
        Ok(sender)
    });
    match result {
        Ok(sender) => Ok(sender.clone()),
        Err(()) => Err(ConflictTelemetryBuildError),
    }
}

/// A bounded, nonblocking handoff between lock progress and observer code.
///
/// Production managers share one process-wide detached telemetry worker with a
/// per-manager in-flight permit cap so active writers across up to 512
/// databases use O(1) OS threads while preserving nonblocking lock progress,
/// panic isolation, and per-manager drop accounting (`ADR-0446` Amendment 1).
pub(crate) struct ConflictTelemetry {
    observer: Option<Arc<dyn ConflictObserver>>,
    sender: Option<SyncSender<TelemetryEnvelope>>,
    in_flight: Arc<AtomicUsize>,
    capacity: usize,
    dropped: AtomicUsize,
}

impl ConflictTelemetry {
    pub(crate) fn new(
        observer: Arc<dyn ConflictObserver>,
        capacity: usize,
    ) -> Result<Self, ConflictTelemetryBuildError> {
        debug_assert!(capacity > 0);
        let sender = shared_telemetry_sender()?;
        Ok(Self {
            observer: Some(observer),
            sender: Some(sender),
            in_flight: Arc::new(AtomicUsize::new(0)),
            capacity,
            dropped: AtomicUsize::new(0),
        })
    }

    #[cfg(test)]
    pub(crate) fn new_isolated(
        observer: Arc<dyn ConflictObserver>,
        capacity: usize,
    ) -> Result<Self, ConflictTelemetryBuildError> {
        debug_assert!(capacity > 0);
        let (sender, receiver) = sync_channel::<TelemetryEnvelope>(capacity);
        let _worker = thread::Builder::new()
            .name("riffdb-conflict-telemetry-test".to_owned())
            .spawn(move || {
                while let Ok(envelope) = receiver.recv() {
                    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        envelope.observer.observe(envelope.event);
                    }));
                    drop(envelope);
                }
            })
            .map_err(|_| ConflictTelemetryBuildError)?;
        Ok(Self {
            observer: Some(observer),
            sender: Some(sender),
            in_flight: Arc::new(AtomicUsize::new(0)),
            capacity,
            dropped: AtomicUsize::new(0),
        })
    }

    #[cfg(any(test, feature = "loom", feature = "shuttle"))]
    pub(crate) fn disabled() -> Self {
        Self {
            observer: None,
            sender: None,
            in_flight: Arc::new(AtomicUsize::new(0)),
            capacity: 0,
            dropped: AtomicUsize::new(0),
        }
    }

    pub(crate) fn emit(&self, event: ConflictEvent) {
        let (Some(sender), Some(observer)) = (&self.sender, &self.observer) else {
            return;
        };
        let reserved = self
            .in_flight
            .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                (current < self.capacity).then_some(current + 1)
            });
        if reserved.is_err() {
            self.record_drop();
            return;
        }
        let envelope = TelemetryEnvelope {
            observer: Arc::clone(observer),
            event,
            in_flight: Arc::clone(&self.in_flight),
        };
        if let Err(TrySendError::Full(env) | TrySendError::Disconnected(env)) =
            sender.try_send(envelope)
        {
            drop(env);
            self.record_drop();
        }
    }

    fn record_drop(&self) {
        let _ = self
            .dropped
            .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                Some(current.saturating_add(1))
            });
    }

    pub(crate) fn dropped(&self) -> usize {
        self.dropped.load(Ordering::Acquire)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ConflictTelemetryBuildError;

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    struct CountingTestObserver(AtomicUsize);

    impl ConflictObserver for CountingTestObserver {
        fn observe(&self, _event: ConflictEvent) {
            self.0.fetch_add(1, Ordering::AcqRel);
        }
    }

    #[test]
    fn per_manager_in_flight_cap_isolates_drops_across_shared_worker() {
        let noisy_obs = Arc::new(CountingTestObserver(AtomicUsize::new(0)));
        let quiet_obs = Arc::new(CountingTestObserver(AtomicUsize::new(0)));

        let noisy = ConflictTelemetry::new(noisy_obs.clone(), 1).expect("shared telemetry");
        let quiet = ConflictTelemetry::new(quiet_obs.clone(), 4).expect("shared telemetry");

        let sample_event = ConflictEvent::new(
            ConflictEventKind::Acquired,
            riffdb_types::ConflictKeyHash::from_bytes([1; 32]),
            std::time::Duration::ZERO,
            0,
            0,
            1,
        );

        // Saturate `noisy`'s per-manager in-flight permit (1) directly to verify that
        // `noisy` drops its own event while `quiet` still enqueues without drops.
        noisy.in_flight.store(1, Ordering::Release);
        noisy.emit(sample_event);
        assert_eq!(noisy.dropped(), 1);

        quiet.emit(sample_event);
        assert_eq!(quiet.dropped(), 0);

        noisy.in_flight.store(0, Ordering::Release);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while quiet_obs.0.load(Ordering::Acquire) < 1 && std::time::Instant::now() < deadline {
            std::thread::yield_now();
        }
        assert_eq!(quiet_obs.0.load(Ordering::Acquire), 1);
    }
}
