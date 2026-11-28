//! Bounded typed outlet for storage evidence samples (`ADR-0407` decision 2).
//!
//! Storage never writes to stdout or stderr. Each evidence sample is a fixed
//! set of numbers (no string, no path, no stored value) recorded into a
//! fixed-size queue owned by the store. The server drains it from its
//! existing workers and emits each sample through its typed `Diagnostic`
//! registry. A full queue drops the newest sample and counts the drop; a
//! writer never waits for the drainer.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, TryRecvError, TrySendError, sync_channel};
use std::sync::{Arc, Mutex};

use riffdb_storage_api::StorageErrorKind;

/// Samples one store's outlet holds before it drops and counts new ones.
pub const STORAGE_EVIDENCE_OUTLET_CAPACITY: usize = 64;

/// One storage evidence sample. Each variant is one versioned evidence line;
/// [`Self::render_line`] spells it exactly as earlier releases printed it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StorageEvidence {
    /// `riffdb-bootstrap-custody-work-v1`: result, elapsed µs, initial rows,
    /// continued rows.
    BootstrapCustodyWork([u64; 4]),
    /// `riffdb-follower-ack-work-v1`: phase, result, off-gate µs, writer wait
    /// µs, gate-held µs, initial rows, continued rows.
    FollowerAckWork([u64; 7]),
    /// `riffdb-retention-source-bytes-v1`, in line order.
    SourceBytesV1([u64; 10]),
    /// `riffdb-retention-source-bytes-v2`, in line order.
    SourceBytesV2([u64; 18]),
    /// `riffdb-backend-read-probe-v1`: read calls and bytes.
    BackendReadProbe([u64; 2]),
    /// `riffdb-retention-extent-retired-v1`: root, generation, deleted,
    /// recycled.
    ExtentRetired([u64; 4]),
    /// `riffdb-retention-physical-bytes-v1`, in line order (without the
    /// constant `diagnostic_pin_excluded=1`).
    PhysicalBytes([u64; 13]),
    /// `riffdb-retention-physical-bytes-refusal-v1`: the closed failure kind.
    PhysicalBytesRefusal(StorageErrorKind),
    /// `riffdb-retention-logical-bytes-v1`, in line order.
    LogicalBytes([u64; 11]),
    /// `riffdb-retention-logical-bytes-refusal-v1`: the closed failure kind.
    LogicalBytesRefusal(StorageErrorKind),
}

impl StorageEvidence {
    /// The versioned evidence line, byte-identical to earlier releases.
    #[must_use]
    pub fn render_line(&self) -> String {
        match *self {
            Self::BootstrapCustodyWork([result, elapsed_us, initial_rows, continued_rows]) => {
                format!(
                    "riffdb-bootstrap-custody-work-v1\tresult={result}\telapsed_us={elapsed_us}\tinitial_rows={initial_rows}\tcontinued_rows={continued_rows}"
                )
            }
            Self::FollowerAckWork(
                [
                    phase,
                    result,
                    off_gate_us,
                    writer_wait_us,
                    gate_held_us,
                    initial_rows,
                    continued_rows,
                ],
            ) => format!(
                "riffdb-follower-ack-work-v1\tphase={phase}\tresult={result}\toff_gate_us={off_gate_us}\twriter_wait_us={writer_wait_us}\tgate_held_us={gate_held_us}\tinitial_rows={initial_rows}\tcontinued_rows={continued_rows}"
            ),
            Self::SourceBytesV1(
                [
                    root,
                    incarnation,
                    first,
                    ceiling,
                    rows,
                    bytes,
                    key_bytes,
                    age_us,
                    collection_us,
                    pages,
                ],
            ) => format!(
                "riffdb-retention-source-bytes-v1\troot={root}\tincarnation={incarnation}\tresume={first}\tceiling={ceiling}\trows={rows}\tcanonical_receipt_bytes={bytes}\tkey_bytes={key_bytes}\tcapture_age_us={age_us}\tcollection_us={collection_us}\tpages={pages}"
            ),
            Self::SourceBytesV2(
                [
                    root,
                    incarnation,
                    first,
                    ceiling,
                    rows,
                    bytes,
                    key_bytes,
                    age_us,
                    collection_us,
                    pages,
                    reused_rows,
                    checked_rows,
                    subtracted_rows,
                    publication_kind,
                    publication_hash_a,
                    publication_hash_b,
                    publication_hash_c,
                    publication_hash_d,
                ],
            ) => format!(
                "riffdb-retention-source-bytes-v2\troot={root}\tincarnation={incarnation}\tresume={first}\tceiling={ceiling}\trows={rows}\tcanonical_receipt_bytes={bytes}\tkey_bytes={key_bytes}\tcapture_age_us={age_us}\tcollection_us={collection_us}\tpages={pages}\treused_rows={reused_rows}\tchecked_rows={checked_rows}\tsubtracted_rows={subtracted_rows}\tpublication_kind={publication_kind}\tpublication_hash_a={publication_hash_a}\tpublication_hash_b={publication_hash_b}\tpublication_hash_c={publication_hash_c}\tpublication_hash_d={publication_hash_d}"
            ),
            Self::BackendReadProbe([calls, bytes]) => {
                format!("riffdb-backend-read-probe-v1\t{calls}\t{bytes}")
            }
            Self::ExtentRetired([root, generation, deleted, recycled]) => format!(
                "riffdb-retention-extent-retired-v1\troot={root}\tgeneration={generation}\tdeleted={deleted}\trecycled={recycled}"
            ),
            Self::PhysicalBytes(
                [
                    root,
                    incarnation,
                    watermark,
                    minimum_resume,
                    active_generation,
                    sealed_extents,
                    eligible_allocated_bytes,
                    protected_allocated_bytes,
                    reference_protected_allocated_bytes,
                    reader_protected_allocated_bytes,
                    reader_held,
                    capture_age_us,
                    pages,
                ],
            ) => format!(
                "riffdb-retention-physical-bytes-v1\troot={root}\tincarnation={incarnation}\twatermark={watermark}\tminimum_resume={minimum_resume}\tactive_generation={active_generation}\tsealed_extents={sealed_extents}\teligible_allocated_bytes={eligible_allocated_bytes}\tprotected_allocated_bytes={protected_allocated_bytes}\treference_protected_allocated_bytes={reference_protected_allocated_bytes}\treader_protected_allocated_bytes={reader_protected_allocated_bytes}\treader_held={reader_held}\tcapture_age_us={capture_age_us}\tpages={pages}\tdiagnostic_pin_excluded=1"
            ),
            Self::PhysicalBytesRefusal(kind) => {
                format!("riffdb-retention-physical-bytes-refusal-v1\tkind={kind:?}")
            }
            Self::LogicalBytes(
                [
                    root,
                    incarnation,
                    watermark,
                    head,
                    ceiling,
                    through,
                    rows,
                    values,
                    keys,
                    age_us,
                    pages,
                ],
            ) => format!(
                "riffdb-retention-logical-bytes-v1\troot={root}\tincarnation={incarnation}\twatermark={watermark}\thead={head}\tceiling={ceiling}\tthrough={through}\trows={rows}\tcanonical_history_value_bytes={values}\tremoved_key_bytes={keys}\tcapture_age_us={age_us}\tpages={pages}"
            ),
            Self::LogicalBytesRefusal(kind) => {
                format!("riffdb-retention-logical-bytes-refusal-v1\tkind={kind:?}")
            }
        }
    }
}

/// The store-owned fixed-size queue of evidence samples.
#[derive(Debug)]
pub(crate) struct StorageEvidenceOutlet {
    sender: SyncSender<StorageEvidence>,
    receiver: Mutex<Receiver<StorageEvidence>>,
    dropped: AtomicU64,
}

impl Default for StorageEvidenceOutlet {
    fn default() -> Self {
        let (sender, receiver) = sync_channel(STORAGE_EVIDENCE_OUTLET_CAPACITY);
        Self {
            sender,
            receiver: Mutex::new(receiver),
            dropped: AtomicU64::new(0),
        }
    }
}

impl StorageEvidenceOutlet {
    /// Records one sample without blocking: a full outlet drops this, the
    /// newest, sample and counts the drop.
    pub(crate) fn record(&self, sample: StorageEvidence) {
        // Unit tests keep the native producer's line on the test's own
        // stderr, where `scripts/check-ticketdesk-lifecycle-native-bytes`
        // pairs it with the collectors. Production builds never print.
        #[cfg(test)]
        eprintln!("{}", sample.render_line());
        match self.sender.try_send(sample) {
            Ok(()) => {}
            Err(TrySendError::Full(_) | TrySendError::Disconnected(_)) => {
                self.dropped.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

/// The server's handle on one store's evidence outlet. It can only take
/// samples out; it cannot record, reorder or alter one.
#[derive(Clone, Debug)]
pub struct StorageEvidenceDrain(pub(crate) Arc<StorageEvidenceOutlet>);

impl StorageEvidenceDrain {
    /// Takes at most `limit` queued samples, oldest first, handing each to
    /// `emit`. Never waits: a concurrent drainer makes this call take none.
    pub fn drain(&self, limit: usize, mut emit: impl FnMut(StorageEvidence)) -> usize {
        let Ok(receiver) = self.0.receiver.try_lock() else {
            return 0;
        };
        let mut taken = 0;
        while taken < limit {
            match receiver.try_recv() {
                Ok(sample) => {
                    emit(sample);
                    taken += 1;
                }
                Err(TryRecvError::Empty | TryRecvError::Disconnected) => break,
            }
        }
        taken
    }

    /// Returns and resets the count of samples dropped since the last call.
    #[must_use]
    pub fn take_dropped(&self) -> u64 {
        self.0.dropped.swap(0, Ordering::Relaxed)
    }

    /// Whether the store that owns this outlet is gone, so only this drain
    /// (and its clones) still reach it.
    #[must_use]
    pub fn store_released(&self) -> bool {
        Arc::strong_count(&self.0) == 1
    }

    /// A fresh outlet with two handles: the first stands in for its owning
    /// store (dropping it releases the store), the second is the drain.
    ///
    /// Absent from default builds.
    #[cfg(feature = "test-fixtures")]
    #[must_use]
    pub fn detached_pair_for_test() -> (Self, Self) {
        let outlet = Arc::new(StorageEvidenceOutlet::default());
        (Self(Arc::clone(&outlet)), Self(outlet))
    }

    /// Records a sample as the owning store would, dropping and counting it
    /// when the outlet is full.
    ///
    /// Absent from default builds.
    #[cfg(feature = "test-fixtures")]
    pub fn record_for_test(&self, sample: StorageEvidence) {
        self.0.record(sample);
    }
}

#[cfg(test)]
#[path = "evidence_outlet_tests.rs"]
mod tests;
