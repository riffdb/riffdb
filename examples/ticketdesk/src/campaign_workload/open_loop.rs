//! Open-loop rate and hourly burst scheduler with a hard in-flight ceiling
//! (`ADR-0385` decision 6).
//!
//! Launches operations according to the offered schedule rather than waiting
//! for prior completions, bounded by a semaphore so stalled replicas surface
//! as latency and in-flight pressure rather than silently lowering the rate.

use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Offered-rate configuration for one open-loop worker stream.
#[derive(Clone, Copy, Debug)]
pub struct OpenLoopConfig {
    /// Steady offered operations per second.
    pub steady_per_sec: u32,
    /// Burst offered operations per second.
    pub burst_per_sec: u32,
    /// Burst window length within each period.
    pub burst_duration: Duration,
    /// Burst repetition period (e.g., 1 hour in campaign, 5 minutes in shake-down).
    pub burst_period: Duration,
    /// Maximum concurrent in-flight operations.
    pub max_in_flight: usize,
}

/// Deterministic open-loop pacer with hourly burst support and in-flight ceiling.
pub struct OpenLoopPacer {
    config: OpenLoopConfig,
    started: Instant,
    next_due: Instant,
    permits: Arc<Semaphore>,
}

impl OpenLoopPacer {
    /// Creates a new pacer starting at the current instant.
    #[must_use]
    pub fn new(config: OpenLoopConfig) -> Self {
        let now = Instant::now();
        Self {
            config,
            started: now,
            next_due: now,
            permits: Arc::new(Semaphore::new(config.max_in_flight.max(1))),
        }
    }

    /// Returns whether `elapsed` falls inside the configured burst window.
    #[must_use]
    pub fn in_burst(&self, elapsed: Duration) -> bool {
        if self.config.burst_period.is_zero() || self.config.burst_duration.is_zero() {
            return false;
        }
        let period_ns = self.config.burst_period.as_nanos();
        let offset_ns = elapsed.as_nanos() % period_ns;
        offset_ns < self.config.burst_duration.as_nanos()
    }

    /// Current offered rate (ops/sec) at `elapsed`.
    #[must_use]
    pub fn offered_rate(&self, elapsed: Duration) -> u32 {
        if self.in_burst(elapsed) {
            self.config.burst_per_sec.max(1)
        } else {
            self.config.steady_per_sec.max(1)
        }
    }

    /// Waits until the next scheduled launch time AND acquires one in-flight
    /// permit from the closed ceiling, stopping early if `deadline` is reached.
    pub async fn next_permit(&mut self, deadline: Instant) -> Option<OwnedSemaphorePermit> {
        let now = Instant::now();
        if now >= deadline {
            return None;
        }
        if self.next_due > now {
            let wake = self.next_due.min(deadline);
            tokio::time::sleep_until(tokio::time::Instant::from_std(wake)).await;
            if Instant::now() >= deadline {
                return None;
            }
        }
        let elapsed = self.next_due.saturating_duration_since(self.started);
        let rate = u64::from(self.offered_rate(elapsed));
        let interval = Duration::from_nanos(1_000_000_000 / rate.max(1));
        self.next_due += interval;

        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return None;
        }
        let permit =
            tokio::time::timeout(remaining, Arc::clone(&self.permits).acquire_owned()).await;
        permit.ok().and_then(Result::ok)
    }

    /// Waits until every acquired in-flight permit has been returned.
    pub async fn drain(&self) {
        let max = u32::try_from(self.config.max_in_flight.max(1)).unwrap_or(1);
        let _ = self.permits.acquire_many(max).await;
    }
}
