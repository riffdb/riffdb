//! Drains every open store's bounded evidence outlet into the typed
//! `Diagnostic` registry (`ADR-0407` decision 2).
//!
//! Storage records fixed numeric samples and never prints. One process-wide
//! drain tick, started with the first registered store and independent of
//! retention, outbox or any other configuration, emits each queued sample as
//! its own `Diagnostic` variant every [`DRAIN_INTERVAL`], so text mode keeps
//! the versioned line byte for byte and JSON mode carries the same line as the
//! event's evidence. [`finish`] stops the tick at process shutdown and drains
//! once more, including stores already released. Lost evidence is never
//! silent: samples a full outlet dropped and stores the registry could not
//! hold are reported on `riffdb-storage-evidence-dropped-v1`.

use std::sync::Mutex;
use std::sync::mpsc::{RecvTimeoutError, SyncSender, sync_channel};
use std::thread::JoinHandle;
use std::time::Duration;

use riffdb_storage_redb::{StorageEvidence, StorageEvidenceDrain};

use crate::operational_logging::diagnostics::Diagnostic;

/// Open stores whose outlets the process drains. Multi-database inventories
/// are bounded far below this; a store beyond it is reported as lost.
const MAX_REGISTERED_STORES: usize = 1_024;
/// Samples taken from one outlet per drain, bounding one drain's work. A
/// drain takes an outlet's whole fixed capacity.
const MAX_SAMPLES_PER_DRAIN: usize = riffdb_storage_redb::STORAGE_EVIDENCE_OUTLET_CAPACITY;
/// The drain tick's period. An outlet holds 64 samples; the busiest producer
/// records a few per retention step, so one second never fills one.
pub(crate) const DRAIN_INTERVAL: Duration = Duration::from_secs(1);

static REGISTRY: Mutex<Registry> = Mutex::new(Registry::new(MAX_REGISTERED_STORES));
static TICKER: Mutex<Option<Ticker>> = Mutex::new(None);

/// The registered outlets and the stores that could not be registered.
pub(crate) struct Registry {
    drains: Vec<StorageEvidenceDrain>,
    capacity: usize,
    unregistered_stores: u64,
}

impl Registry {
    pub(crate) const fn new(capacity: usize) -> Self {
        Self {
            drains: Vec::new(),
            capacity,
            unregistered_stores: 0,
        }
    }

    /// Registers one opened store's outlet. Released stores are drained and
    /// forgotten first; a store that still finds no room is counted as lost
    /// and reported by the next drain.
    pub(crate) fn register(
        &mut self,
        drain: StorageEvidenceDrain,
        emit: &mut dyn FnMut(Diagnostic<'static>),
    ) {
        self.drain(true, emit);
        if self.drains.len() < self.capacity {
            self.drains.push(drain);
        } else {
            self.unregistered_stores = self.unregistered_stores.saturating_add(1);
            report_losses(0, &mut self.unregistered_stores, emit);
        }
    }

    /// Emits every queued sample of every registered store and the losses
    /// since the last drain. With `forget_released`, a store released before
    /// its outlet was drained is forgotten after this final drain of it.
    pub(crate) fn drain(
        &mut self,
        forget_released: bool,
        emit: &mut dyn FnMut(Diagnostic<'static>),
    ) {
        let mut dropped = 0_u64;
        self.drains.retain(|drain| {
            // Decided before draining: once released, nothing records into
            // this outlet again, and one drain takes its whole capacity.
            let released = drain.store_released();
            drain.drain(MAX_SAMPLES_PER_DRAIN, |sample| emit(diagnostic(sample)));
            dropped = dropped.saturating_add(drain.take_dropped());
            !(forget_released && released)
        });
        report_losses(dropped, &mut self.unregistered_stores, emit);
    }

    #[cfg(test)]
    pub(crate) fn registered(&self) -> usize {
        self.drains.len()
    }
}

fn report_losses(
    samples: u64,
    unregistered_stores: &mut u64,
    emit: &mut dyn FnMut(Diagnostic<'static>),
) {
    let stores = std::mem::take(unregistered_stores);
    if samples != 0 || stores != 0 {
        emit(Diagnostic::StorageEvidenceDropped {
            samples,
            unregistered_stores: stores,
        });
    }
}

fn emit_operational(diagnostic: Diagnostic<'static>) {
    crate::operational_logging::diagnostics::emit(diagnostic);
}

/// Registers one opened store's outlet with the process registry and makes
/// sure the drain tick runs. Fails only when the tick cannot be started.
pub(crate) fn register(drain: StorageEvidenceDrain) -> std::io::Result<()> {
    if let Ok(mut registry) = REGISTRY.lock() {
        registry.register(drain, &mut emit_operational);
    }
    ensure_ticker()
}

/// One drain pass of the process registry. The tick never waits for a
/// concurrent drain; shutdown does.
fn drain_registry(wait: bool) {
    let registry = if wait {
        REGISTRY.lock().ok()
    } else {
        REGISTRY.try_lock().ok()
    };
    if let Some(mut registry) = registry {
        registry.drain(true, &mut emit_operational);
    }
}

/// Stops the drain tick and drains every store, released ones included, one
/// last time. Called once the process has closed its stores.
pub(crate) fn finish() {
    let ticker = TICKER.lock().ok().and_then(|mut ticker| ticker.take());
    if let Some(ticker) = ticker {
        ticker.stop();
    }
    drain_registry(true);
}

fn ensure_ticker() -> std::io::Result<()> {
    let mut ticker = TICKER
        .lock()
        .map_err(|_| std::io::Error::other("storage evidence tick is unavailable"))?;
    if ticker.is_none() {
        *ticker = Some(Ticker::start(DRAIN_INTERVAL, || drain_registry(false))?);
    }
    Ok(())
}

/// A named thread that runs `tick` every interval until stopped.
pub(crate) struct Ticker {
    stop: SyncSender<()>,
    thread: JoinHandle<()>,
}

impl Ticker {
    pub(crate) fn start(
        interval: Duration,
        mut tick: impl FnMut() + Send + 'static,
    ) -> std::io::Result<Self> {
        let (stop, stopped) = sync_channel::<()>(1);
        let thread = std::thread::Builder::new()
            .name("riffdb-evidence".to_owned())
            .spawn(move || {
                loop {
                    match stopped.recv_timeout(interval) {
                        Err(RecvTimeoutError::Timeout) => tick(),
                        Ok(()) | Err(RecvTimeoutError::Disconnected) => return,
                    }
                }
            })?;
        Ok(Self { stop, thread })
    }

    pub(crate) fn stop(self) {
        let _ = self.stop.try_send(());
        drop(self.stop);
        let _ = self.thread.join();
    }
}

/// The one `Diagnostic` variant of each storage evidence line.
pub(crate) fn diagnostic(sample: StorageEvidence) -> Diagnostic<'static> {
    match sample {
        StorageEvidence::BootstrapCustodyWork(values) => Diagnostic::BootstrapCustodyWork(values),
        StorageEvidence::FollowerAckWork(values) => Diagnostic::FollowerAckWork(values),
        StorageEvidence::SourceBytesV1(values) => Diagnostic::RetentionSourceBytesV1(values),
        StorageEvidence::SourceBytesV2(values) => Diagnostic::RetentionSourceBytesV2(values),
        StorageEvidence::BackendReadProbe(values) => Diagnostic::BackendReadProbe(values),
        StorageEvidence::ExtentRetired(values) => Diagnostic::RetentionExtentRetired(values),
        StorageEvidence::PhysicalBytes(values) => Diagnostic::RetentionPhysicalBytes(values),
        StorageEvidence::PhysicalBytesRefusal(kind) => {
            Diagnostic::RetentionPhysicalBytesRefusal(kind)
        }
        StorageEvidence::LogicalBytes(values) => Diagnostic::RetentionLogicalBytes(values),
        StorageEvidence::LogicalBytesRefusal(kind) => {
            Diagnostic::RetentionLogicalBytesRefusal(kind)
        }
    }
}

#[cfg(test)]
#[path = "storage_evidence_tests.rs"]
mod tests;
