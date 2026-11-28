//! Drains every open store's bounded evidence outlet into the typed
//! `Diagnostic` registry (`ADR-0407` decision 2).
//!
//! Storage records fixed numeric samples and never prints. The server's
//! existing workers call [`drain_all`]; each sample is emitted as its own
//! `Diagnostic` variant, so text mode keeps the versioned line byte for byte
//! and JSON mode carries the same line as the event's evidence. A drain never
//! waits: a concurrent drainer or a busy registry simply defers the samples.

use std::sync::Mutex;

use riffdb_storage_redb::{StorageEvidence, StorageEvidenceDrain};

use crate::operational_logging::diagnostics::{Diagnostic, emit};

/// Open stores whose outlets the process drains. Multi-database inventories
/// are bounded far below this; a store beyond it keeps its samples in its own
/// fixed-size outlet, where they drop and count.
const MAX_REGISTERED_STORES: usize = 1_024;
/// Samples taken from one outlet per drain, bounding one drain's work.
const MAX_SAMPLES_PER_DRAIN: usize = riffdb_storage_redb::STORAGE_EVIDENCE_OUTLET_CAPACITY;

static REGISTRY: Mutex<Vec<StorageEvidenceDrain>> = Mutex::new(Vec::new());

/// Registers one opened store's outlet. A released store's outlet stays
/// registered until a drain has emitted its last samples.
pub(crate) fn register(drain: StorageEvidenceDrain) {
    if let Ok(mut registry) = REGISTRY.lock()
        && registry.len() < MAX_REGISTERED_STORES
    {
        registry.push(drain);
    }
}

/// Emits every queued sample of every registered store, then forgets stores
/// that have been released and fully drained.
pub(crate) fn drain_all() {
    let Ok(mut registry) = REGISTRY.try_lock() else {
        return;
    };
    registry.retain(|drain| {
        // Decided before draining: once released, nothing records into this
        // outlet again, and one drain takes its whole fixed capacity.
        let released = drain.store_released();
        drain.drain(MAX_SAMPLES_PER_DRAIN, |sample| emit(diagnostic(sample)));
        let dropped = drain.take_dropped();
        if dropped != 0 {
            emit(Diagnostic::StorageEvidenceDropped(dropped));
        }
        !released
    });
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
