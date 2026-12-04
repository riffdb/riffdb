//! Dormant redb handle, identity probe, and atomic initialization.
#[path = "store/transient_access.rs"]
mod transient_access;
#[cfg(any(test, feature = "test-fixtures"))]
pub use initialization::fixture_store_instance_id;

#[path = "store/initialization.rs"]
mod initialization;
pub(crate) use initialization::ProvenEmptyInitializationV1;

mod read_census;

mod locator_root_tracking;
use locator_root_tracking::RootTracking;

mod async_checkpoint_install;
mod checkpoint_completion;
mod source_reclamation_drain;
use checkpoint_completion::{CheckpointCompletion, CheckpointPublisher};
pub(super) use source_reclamation_drain::Readiness as SourceDrainReadiness;

#[cfg(test)]
#[path = "store/in_place_checkpoint_tests.rs"]
mod in_place_checkpoint_tests;
#[cfg(test)]
#[path = "changelog_source_continuation_tests.rs"]
mod source_continuation_tests;

mod provider_read_access;
mod provider_read_range;
pub(crate) use provider_read_access::{ProviderSourceBytesV1, copy_provider_bytes_v1};
pub(crate) use provider_read_range::{ProviderSourcePageBytesV1, copy_provider_range_v1};

#[path = "store/maintenance_writer.rs"]
mod maintenance_writer;
pub(crate) use maintenance_writer::JournaledTransition;
#[path = "store/retention_admission.rs"]
mod retention_admission;
mod source_command_prefix;
#[path = "store/source_native_read.rs"]
mod source_native_read;
#[path = "store/source_original_cursor.rs"]
mod source_original_cursor;
#[path = "store/source_original_retention.rs"]
mod source_original_retention;
#[path = "store/source_primary_base.rs"]
mod source_primary_base;
pub(crate) use retention_admission::RetentionWriteBegin;
#[cfg(test)]
pub(crate) use source_native_read::SourceOwnedNativeRead;
#[cfg(any(test, feature = "projection-source-driver"))]
pub(crate) use source_original_cursor::OriginalSourceCursor;
pub(crate) use source_original_retention::{
    OriginalLogicalRead, OriginalPrefixRetentionLease, OriginalSourceReadContext,
    RetainedOriginalSourceInputs, SourceReadWork,
};
#[cfg(test)]
pub(crate) use source_original_retention::{
    install_original_fold_pause_for_test, pause_original_fold_for_test,
};

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Condvar, Mutex, RwLock};
use std::time::{Duration, Instant};

#[path = "store_export_ledger.rs"]
mod export_ledger;

#[path = "store_follower.rs"]
mod follower;
pub(crate) use follower::validate_open as validate_follower_open;
pub use follower::{
    RedbFollowerApplier, RedbFollowerProjectionRecovery, RedbFollowerRecoveryCatalogSession,
    RedbFollowerStore,
};

#[derive(Clone, Eq, PartialEq)]
enum OpenMode {
    Source,
    OfflineSource,
    OfflineFollower,
    ReconciledPromotion(Arc<crate::maintenance::PromotionValidationBinding>),
    Follower,
    PrivateRestore(Arc<crate::maintenance::PrivateArchiveValidationBinding>),
    PrivatePromotion(Arc<crate::maintenance::PromotionValidationBinding>),
}

impl OpenMode {
    fn is_offline_scrub(&self) -> bool {
        matches!(self, Self::OfflineSource | Self::OfflineFollower)
    }

    fn is_follower(&self) -> bool {
        matches!(self, Self::Follower | Self::OfflineFollower)
    }
    fn is_source(&self) -> bool {
        matches!(self, Self::Source | Self::ReconciledPromotion(_))
    }

    fn is_private_validation(&self) -> bool {
        matches!(self, Self::PrivateRestore(_) | Self::PrivatePromotion(_))
            || self.is_offline_scrub()
    }
}

#[path = "store_open.rs"]
mod engine_open;
pub(crate) use engine_open::OwnedEngineOpen;
#[path = "store_offline_scrub.rs"]
mod offline_scrub;
#[path = "store_private_restore.rs"]
mod private_restore;
#[path = "store_promotion.rs"]
mod promotion;

#[path = "store_graceful_close.rs"]
mod graceful_close;

#[path = "store_changelog_lifecycle.rs"]
pub(crate) mod changelog_lifecycle;

#[path = "store_changelog_source_control.rs"]
pub(crate) mod changelog_source_control;
pub use changelog_source_control::RedbHoldAdvanceOffers;
pub(crate) use changelog_source_control::epoch_step::{ReclaimedEpoch, RetainedEpochSteps};
pub(crate) use changelog_source_control::hold_advance::{
    CarriedHoldAdvances, HoldAdvanceOffers, HoldAdvanceOutcome,
};
pub(crate) use changelog_source_control::{AcknowledgementPublication, ReplicationSourceControl};
pub(crate) use changelog_source_control::{
    ControlWrite, PendingPrefixRefresh, PrefixRefreshPublication,
};

#[path = "store_v3_layout.rs"]
pub(crate) mod v3_layout;

#[cfg(test)]
#[path = "store_changelog_lifecycle_tests.rs"]
mod changelog_lifecycle_tests;

#[cfg(test)]
#[path = "store_v3_layout_tests.rs"]
mod v3_layout_tests;

#[path = "store_journal_checkpoint.rs"]
mod journal_checkpoint;

#[path = "store_journal_runtime.rs"]
mod journal_runtime;
use journal_runtime::{OverlayAdmission, await_checkpoint_for_admission};

#[path = "store_journal_source.rs"]
mod journal_source;

use redb::{
    Builder, Database, Durability, MultimapTableHandle, ReadTransaction, ReadableDatabase,
    ReadableTable, ReadableTableMetadata, TableDefinition, TableHandle, WriteTransaction,
};
use riffdb_storage_api::{
    CommandSegmentDigestV1, DatabaseIdentityProbe, DatabaseIdentityProbePort,
    DatabaseInitializationPort, DatabaseInitializationResult, DeferredCommandFence,
    StorageCapacityRefusal, StorageError, StorageErrorKind, StorageFormatVersion,
    proto_codec::{
        decode_administration_sequence_allocator_v1, decode_application_sequence_allocator_v1,
        decode_database_identity_v1, decode_history_incarnation_v1, decode_record_registry_digest,
        decode_storage_format_version_v1, encode_administration_sequence_allocator_v1,
    },
};
use riffdb_types::{
    AdministrationSequence, CommitSequence, DatabaseId, DualFrontier, OwnedCapacitySharedV1,
    SchemaHash, StoreInstanceId,
};

use crate::codec::decode_service_audit_request_index_v1;

use crate::checkpoint_root::{CheckpointRoot, CheckpointRootOwner};
use crate::composite_view::RedbCompositeReadView;
use crate::engine_owner::EngineOwner;
use crate::error::{
    commit_error, database_error, precommit_storage_error, storage_error, table_error,
    transaction_error,
};
use crate::format_preflight::{
    RedbDurableFormatPreflight, RedbDurableFormatPreflightError, preflight_durable_format_path,
    preflight_durable_format_path_with_media, publish_initialized_current_marker_with_media,
};
use crate::gate::{ExclusiveGate, ExclusiveLease};
use crate::hooks::{RedbTestController, RedbTestOperation};
use crate::journal::JournalTable;
use crate::keys::{decode_audit_by_request_key, encode_audit_by_request_prefix};
use crate::layout::{
    AUDIT, COLUMNAR_PROJECTION_CONTROLS, COMMITS, EVENTS, META, META_ADMINISTRATION_SEQUENCE,
    META_APPLICATION_SEQUENCE, META_CAPABILITY_BOOTSTRAP, META_CHANGELOG_V2_ROTATION_RECEIPT,
    META_CLEAN_CLOSE_LIFECYCLE, META_DATABASE_ID, META_FORMAT_VERSION, META_HISTORY_INCARNATION,
    META_INDEX_EPOCH_ROWS_REPAIRED, META_KEYS, META_RECORD_REGISTRY, META_RETENTION_HOLDS,
    META_RETENTION_WATERMARK, META_VALIDATED_PREFIX_CHECKPOINT, OUTBOX_STATUS, PROJECTION_APPLIED,
    PROJECTION_FRONTIER, PROJECTION_STATE, TABLE_NAMES, VALIDATED_PREFIX_ENTITY_HEADS,
    VECTOR_PROJECTION_CONTROLS,
};
use crate::locator_memory::LocatorAllocationClass;
use crate::media::{DynStorageBackend, JournalMedia, RealJournalMedia, RedbStorageMedia};
use crate::transient::{
    LocatorGeneration, TransientIndexDelta, TransientIndexState, TransientIndexes,
};

/// Fixed redb page-cache budget for the derived sidecar.
///
/// redb's ambient default is 1 GiB and grows with pages touched. Keeping the
/// adapter's cache explicit prevents a clean reopen from acquiring
/// population-sized process-owned memory while retaining one bounded cache for
/// reads and writes. This is an internal performance bound; it does not alter
/// the durable format or transaction semantics.
pub(crate) const REDB_CACHE_SIZE_BYTES: usize = 4 * 1024 * 1024;

/// The authoritative checkpoint needs its own bounded point-read cache while
/// command history is retained in the journal. Keep the derived sidecar at the
/// smaller budget above; both remain subject to the existing lifecycle gates.
pub(crate) const PRIMARY_REDB_CACHE_SIZE_BYTES: usize = 12 * 1024 * 1024;

/// Sibling file that holds rebuildable derived state for a primary redb path.
pub(crate) fn derived_store_path(path: &Path) -> PathBuf {
    let mut name = path
        .file_name()
        .unwrap_or_else(|| std::ffi::OsStr::new("db"))
        .to_os_string();
    name.push(".derived");
    path.with_file_name(name)
}

/// Every file this database owns, including rebuildable derived state.
///
/// Restore, retirement and publication must account for this set rather than a
/// fixed three-file list (ADR-0246). The sidecar is rebuildable: removing it is
/// always correct.
pub(crate) fn owned_store_files(database: &Path) -> Vec<PathBuf> {
    vec![
        database.to_path_buf(),
        crate::journal::journal_path(database),
        crate::durable_format_marker_path(database),
        crate::format_preflight::durable_format_fence_marker_path(database),
        derived_store_path(database),
    ]
}

/// Drops derived state that belonged to a replaced timeline.
pub(crate) fn discard_replaced_derived_sidecar(database: &Path) -> Result<(), StorageError> {
    crate::locator_snapshot::discard_locator_snapshot_files(database);
    let sidecar = derived_store_path(database);
    if !owned_store_files(database)
        .iter()
        .any(|file| file == &sidecar)
    {
        return Err(storage_error(StorageErrorKind::InvariantViolation));
    }
    match std::fs::remove_file(sidecar) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(_) => Err(storage_error(StorageErrorKind::Unavailable)),
    }
}

#[cfg(test)]
thread_local! {
    /// Filesystem probes for the derived sidecar on this thread, so tests can
    /// hold how often reads stat it.
    pub(crate) static DERIVED_PATH_PROBES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(feature = "test-fixtures")]
struct ExternalKillBarrierFileBackend {
    inner: redb::backends::FileBackend,
    controller: RedbTestController,
}

#[cfg(feature = "test-fixtures")]
impl std::fmt::Debug for ExternalKillBarrierFileBackend {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ExternalKillBarrierFileBackend")
    }
}

#[cfg(feature = "test-fixtures")]
impl redb::StorageBackend for ExternalKillBarrierFileBackend {
    fn try_lock_range(
        &self,
        start: std::ops::Bound<u64>,
        end: std::ops::Bound<u64>,
    ) -> Result<bool, redb::BackendError> {
        self.inner.try_lock_range(start, end)
    }

    fn try_lock_shared_range(
        &self,
        start: std::ops::Bound<u64>,
        end: std::ops::Bound<u64>,
    ) -> Result<bool, redb::BackendError> {
        self.inner.try_lock_shared_range(start, end)
    }

    fn lock_range(
        &self,
        start: std::ops::Bound<u64>,
        end: std::ops::Bound<u64>,
    ) -> Result<(), redb::BackendError> {
        self.inner.lock_range(start, end)
    }

    fn lock_shared_range(
        &self,
        start: std::ops::Bound<u64>,
        end: std::ops::Bound<u64>,
    ) -> Result<(), redb::BackendError> {
        self.inner.lock_shared_range(start, end)
    }

    fn unlock_range(
        &self,
        start: std::ops::Bound<u64>,
        end: std::ops::Bound<u64>,
    ) -> Result<(), redb::BackendError> {
        self.inner.unlock_range(start, end)
    }

    fn query_lock_range(
        &self,
        start: std::ops::Bound<u64>,
        end: std::ops::Bound<u64>,
    ) -> Result<bool, redb::BackendError> {
        self.inner.query_lock_range(start, end)
    }

    fn len(&self) -> Result<u64, std::io::Error> {
        self.inner.len()
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), std::io::Error> {
        self.inner.read(offset, out)
    }

    fn set_len(&self, len: u64) -> Result<(), std::io::Error> {
        self.inner.set_len(len)
    }

    fn sync_data(&self) -> Result<(), std::io::Error> {
        self.controller.wait_before_engine_sync_if_armed()?;
        self.inner.sync_data()?;
        self.controller.note_engine_sync_completed_if_armed();
        Ok(())
    }

    fn write(&self, offset: u64, data: &[u8]) -> Result<(), std::io::Error> {
        self.inner.write(offset, data)
    }

    fn close(&self) -> Result<(), std::io::Error> {
        self.inner.close()
    }
}

/// Bound on `OUTBOX_STATUS` rows decoded by the pre-readiness `Delivering`
/// probe.
///
/// The probe exists to let a bounded start assert an invariant, so it must
/// itself be bounded: above this many retained status rows it reports
/// `Inconclusive` and the caller normalizes instead of claiming proof. Chosen at
/// the same order as the crate's other pre-readiness observation bounds
/// (`MAX_ROOT_VALIDATION_OBSERVATIONS`), which is far above any plausible
/// in-flight delivery set and far below a population-sized table.
///
/// A deployment that retains more than this many status rows keeps the
/// normalization it has today; it does not lose bounded startup.
pub(crate) const MAX_DELIVERING_PROBE_ROWS: u64 = 4_096;

/// Result of the bounded pre-readiness `Delivering` probe.
///
/// Three outcomes, not two, because "I could not tell" must not be recorded as
/// either proof. Only `Observed` is a contradiction of a clean certificate;
/// `Inconclusive` is ignorance and is resolved by doing the work.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum OutboxDeliveringProbe {
    /// Proven: no `Delivering` entry exists in this snapshot.
    NoneObserved,
    /// A `Delivering` entry was positively observed.
    Observed,
    /// Too many retained status rows to decide within the probe's bound.
    Inconclusive,
}

static COMMAND_PUBLICATION_COUNT: AtomicU64 = AtomicU64::new(0);
static COMMAND_PUBLICATION_RESIDENCE_MICROS: AtomicU64 = AtomicU64::new(0);
static COMMAND_PUBLICATION_RESIDENCE_MAX_MICROS: AtomicU64 = AtomicU64::new(0);
static COMMAND_RECEIPT_BLOCK_MICROS: AtomicU64 = AtomicU64::new(0);
static COMMAND_RECEIPT_BLOCK_MAX_MICROS: AtomicU64 = AtomicU64::new(0);
static COMMAND_DURABLE_TO_PUBLISH_MICROS: AtomicU64 = AtomicU64::new(0);
static COMMAND_DURABLE_TO_PUBLISH_MAX_MICROS: AtomicU64 = AtomicU64::new(0);
static COMMAND_PUBLICATION_WORK_MICROS: AtomicU64 = AtomicU64::new(0);
static COMMAND_PUBLICATION_WORK_MAX_MICROS: AtomicU64 = AtomicU64::new(0);

fn record_publication_duration(sum: &AtomicU64, maximum: &AtomicU64, elapsed: std::time::Duration) {
    let micros = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
    let _ = sum.try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(micros))
    });
    let _ = maximum.try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.max(micros))
    });
}

fn saturating_elapsed_microseconds(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX)
}

pub(crate) fn command_publication_stage_census() -> [u64; 9] {
    [
        COMMAND_PUBLICATION_COUNT.load(Ordering::Relaxed),
        COMMAND_PUBLICATION_RESIDENCE_MICROS.load(Ordering::Relaxed),
        COMMAND_PUBLICATION_RESIDENCE_MAX_MICROS.load(Ordering::Relaxed),
        COMMAND_RECEIPT_BLOCK_MICROS.load(Ordering::Relaxed),
        COMMAND_RECEIPT_BLOCK_MAX_MICROS.load(Ordering::Relaxed),
        COMMAND_DURABLE_TO_PUBLISH_MICROS.load(Ordering::Relaxed),
        COMMAND_DURABLE_TO_PUBLISH_MAX_MICROS.load(Ordering::Relaxed),
        COMMAND_PUBLICATION_WORK_MICROS.load(Ordering::Relaxed),
        COMMAND_PUBLICATION_WORK_MAX_MICROS.load(Ordering::Relaxed),
    ]
}

#[path = "extent_reclamation.rs"]
pub(crate) mod extent_reclamation;

/// Publication is complete only after this job's retirement and sealing syncs.
/// Its thread may still be preparing the next spare; that work has no authority
/// over the already published checkpoint root.
pub(crate) struct JournalSealer {
    pub(super) handle: std::thread::JoinHandle<()>,
    pub(super) publication_complete: Arc<AtomicBool>,
    finished: Arc<CheckpointCompletion>,
    /// Present when this job, or the job it is chained behind, prepares a
    /// spare: that preparation's pacing, which a joiner marks urgent
    /// (ADR-0317 Amendment 1 item 4) and an on-demand deferral awaits
    /// (Amendment 2 item 1).
    pub(super) pacing: Option<Arc<crate::media::ExtentPreparationPacing>>,
}

/// The work of one background extent-maintenance job.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum SealerJob {
    /// Retire the installed checkpoint extent and seal it, at checkpoint
    /// install. It prepares no spare (ADR-0317 Amendment 1 item 2).
    Seal,
    /// Retire and seal, then prepare a paced spare.
    #[cfg(test)]
    SealAndPrepare,
    /// Prepare a paced spare once extent fullness reaches a quarter. It
    /// never retires, since a checkpoint may still be in flight.
    Preparation,
}

impl SealerJob {
    const fn seals(self) -> bool {
        match self {
            Self::Seal => true,
            #[cfg(test)]
            Self::SealAndPrepare => true,
            Self::Preparation => false,
        }
    }

    const fn prepares(self) -> bool {
        !matches!(self, Self::Seal)
    }
}

/// The typed, retryable refusal of an admission whose rotation could not be
/// prepared: its spare failed to fill (ADR-0317 Amendment 2 item 3) or an
/// extent at the sealing name refused its seal (ADR-0417 Amendment 1 item
/// 3). Capacity exhaustion is `LimitExceeded`, any other failure
/// `Unavailable`, never `CommitStatusUnknown`, since no command was accepted
/// and the journal runtime is untouched.
fn rotation_preparation_refusal(failure: crate::journal::JournalIoError) -> StorageError {
    match failure {
        crate::journal::JournalIoError::Capacity => storage_error(StorageErrorKind::LimitExceeded),
        crate::journal::JournalIoError::StorageExhausted => {
            StorageError::capacity_refused(StorageCapacityRefusal::StorageExhausted)
        }
        _ => storage_error(StorageErrorKind::Unavailable),
    }
}

/// The cutover store flag is clear (`ADR-0380` decision 5).
pub(crate) const CUTOVER_SEAL_OPEN: u8 = 0;
/// A contract cutover is `Proposed`: every authoritative write site refuses
/// except a primary fence and the proposal's own withdrawal.
pub(crate) const CUTOVER_SEAL_PROPOSED: u8 = 1;
/// A held cutover is `Activating`: every authoritative write site refuses.
pub(crate) const CUTOVER_SEAL_ACTIVATING: u8 = 2;

pub(crate) struct SharedRedb {
    /// Charged tracking headroom survives dead weak pins, and its final release
    /// retires at most one weak allocation per queued cleanup item.
    extent_roots: crate::locator_memory::ChargedLocatorAllocation<RootTracking>,
    extent_scrubs: std::sync::atomic::AtomicUsize,
    extent_cursor: Mutex<extent_reclamation::Cursor>,
    pub(crate) derived_source_pins: Arc<crate::derived_source_pin::DerivedSourcePins>,
    open_mode: OpenMode,
    follower_namespace: Mutex<Option<crate::maintenance::FollowerNamespace>>,
    pub(crate) database: OwnedCapacitySharedV1<EngineOwner<Database>>,
    pub(super) checkpoint_rewrite: Arc<crate::checkpoint_rewrite::CheckpointRewrite>,
    /// The store-owned bounded evidence outlet (`ADR-0407` decision 2).
    pub(crate) evidence: Arc<crate::evidence_outlet::StorageEvidenceOutlet>,
    pub(super) restore_integrity: Option<crate::maintenance::RestoreIntegrityBinding>,
    // Closed read-allocation provenance, never inferred from IDs or OpenMode.
    source_native_file_backend: bool,
    pub(crate) outbox_stage_census: crate::outbox_stage_census::Census,
    /// Sidecar redb for rebuildable derived state (ADR-0240). Writes here never
    /// acquire `mutation_gate` or the primary store's write transaction.
    /// Opened on first derived read or write so archive inventories that never
    /// touch derived state keep their closed three-file sets.
    derived: std::sync::OnceLock<OwnedCapacitySharedV1<EngineOwner<Database>>>,
    // Empty escaped reads retain their exact in-memory engine, independently
    // of a sidecar that may be created after their capture.
    empty_derived: std::sync::OnceLock<OwnedCapacitySharedV1<EngineOwner<Database>>>,
    /// Serialises the first open of `derived`. redb takes an exclusive file
    /// lock, so two threads racing to open the sidecar leave one holding an
    /// `Unavailable` that says nothing about the store's health. Only the
    /// holder of this opens; everyone else waits and then reads the `OnceLock`.
    derived_open: std::sync::Mutex<()>,
    derived_in_memory: bool,
    /// Set once a derived read has observed that the sidecar file does not
    /// exist. While this handle is open nothing else creates it: this handle
    /// creates it only through `derived_database`, which publishes `derived`
    /// before it returns and is checked first by every read, and each offline
    /// creator requires the stopped database. The absence therefore stays true
    /// until `derived` is set, and a read need not stat the file again.
    derived_absent: AtomicBool,
    pub(crate) projection_checkpoints: Mutex<
        BTreeMap<
            riffdb_types::ProjectionIdentity,
            crate::derived::checkpoint::CachedProjectionCheckpoint,
        >,
    >,
    pub(crate) module_version_cache: Mutex<crate::administration::ModuleVersionCache>,
    path: PathBuf,
    /// The journal media port serving every side-file operation of this
    /// handle (ADR-0113). Production opens install [`RealJournalMedia`];
    /// only the hidden simulation constructor installs anything else.
    journal_media: Arc<dyn JournalMedia>,
    application_commit_profile: RedbCommitProfile,
    saga_journal_reader_fenced: AtomicBool,
    pub(crate) extent_profile: crate::journal::JournalExtentProfile,
    pub(crate) mutation_gate: ExclusiveGate,
    pub(crate) write_fenced: AtomicBool,
    /// Set with `write_fenced` when the fence was caused by exhausted
    /// storage (`ADR-0420` decision 8).
    pub(crate) write_fenced_for_capacity: AtomicBool,
    /// `ADR-0380` decision 5: the cutover store flag, one of the
    /// `CUTOVER_SEAL_*` states. Set while a contract cutover is `Proposed`
    /// or `Activating` on this predecessor. Reversible; refuses
    /// authoritative write sites only, never a read site.
    pub(crate) cutover_seal: std::sync::atomic::AtomicU8,
    /// True when redb invoked repair while opening this handle. Engine repair
    /// always disqualifies carried clean-close evidence for this generation.
    engine_repaired_at_open: bool,
    /// True when THIS open created the durable unit (the format preflight
    /// selected `InitializeCurrent`). A brand-new redb file has no persisted
    /// allocator state, so `engine_repaired_at_open` is always true here and
    /// says nothing about a previous close.
    engine_initialized_at_open: bool,
    /// Set only by the ADR-0182 bounded dirty startup handoff. Operational
    /// composition uses it to keep rebuildable population accelerators cold.
    pub(crate) bounded_startup: AtomicBool,
    durable_commit_epoch: AtomicU64,
    pub(crate) source_continuation_epoch: AtomicU64,
    /// Graph handles share one source-proof owner. A weak link avoids retaining
    /// the database through its own proof owner after graph shutdown.
    pub(crate) source_control_owner: Mutex<std::sync::Weak<Mutex<ReplicationSourceControl>>>,
    /// The follower hold advances the source-control owner offers to the
    /// next transaction that materializes the journal suffix or closes the
    /// store (`ADR-0413` Amendment 2).
    pub(crate) hold_advance_offers: HoldAdvanceOffers,
    /// Even values name stable redb roots; odd values mean an engine commit is
    /// in flight or visible but has not yet published its exact root identity.
    /// Readers use the adjacent condition variable only while an odd value is
    /// observed. The writer never holds that mutex across engine I/O.
    durable_root_publication: AtomicU64,
    /// Exact locator ownership published under the same odd/even engine fence.
    /// An absent or pending entry never proves a command-derived absence.
    durable_locator_capability: RwLock<Option<(u64, crate::locator_capability::LocatorCapability)>>,
    durable_root_publication_wait: Mutex<()>,
    durable_root_publication_changed: Condvar,
    /// Predecessor read root installed before the first unpublished subgroup.
    ///
    /// `None` means ordinary readers may open redb's newest root. While an
    /// epoch is active every operational reader clones this immutable root;
    /// the epoch writer alone may observe redb's newer deferred roots.
    durable_read_frontier: RwLock<Option<CheckpointRootOwner>>,
    /// The newest frontier-free read root, with the durable commit epoch that
    /// was already installed when it was captured.
    ///
    /// Only `begin_operational_read` reads it, and only on the branch where no
    /// durable frontier governs reads. See `current_read_root` for why an
    /// unchanged epoch entitles a later access to the same snapshot.
    current_read_root: RwLock<Option<(u64, CheckpointRootOwner)>>,
    /// True while `current_read_root` may hold a root, so the frontier install
    /// can skip the lock on every later call once the root has been retired.
    current_read_root_live: AtomicBool,
    /// Shadow publication root used while WP-488 replaces the standard writer.
    /// It is not selected by operational reads until the complete frame-first
    /// path and recovery barriers are installed.
    composite_publication: RwLock<Option<crate::composite_view::RedbCompositePublication>>,
    /// Newest complete writer-private composite successor, including sealed
    /// epochs whose journal fence has not published yet.
    private_composite_frontier: Mutex<Option<OwnedCapacitySharedV1<RedbCompositeReadView>>>,
    /// Journal frames awaiting public composite-view advancement, in the exact
    /// order in which the sole writer submitted them.
    publication_queue: Mutex<PublicationQueue>,
    next_publication_ticket: AtomicU64,
    journal_runtime: Mutex<Option<JournalRuntime>>,
    /// At most one idle physical append owner. It retains no read root,
    /// semantic history, frame proof, mutation lease or publication authority.
    idle_journal_lane: Mutex<Option<IdleJournalLane>>,
    journal_checkpoint: Mutex<Option<AsyncJournalCheckpoint>>,
    /// Serializes every move of the spare extent name: the background spare
    /// preparation, checkpoint start, and runtime open.
    journal_spare: Arc<Mutex<()>>,
    /// The active extent's fullness in millionths of its rotation threshold,
    /// published by every writer at open and after each frame append and read
    /// by a paced spare preparation (ADR-0317 Amendment 1 as amended by
    /// ADR-0417). In memory only.
    journal_progress: Arc<std::sync::atomic::AtomicU32>,
    /// Set when a preparation publishes a spare and cleared when a rotation
    /// consumes it, so progress notes past the threshold skip the spare-name
    /// check while one is ready. In memory only; rotations still check the
    /// name itself.
    journal_spare_ready: Arc<AtomicBool>,
    /// The background job sealing the last installed extent and preparing the
    /// next spare (ADR-0263). At most one runs; it is joined before the next
    /// install and when the store drops.
    journal_sealer: Mutex<Option<JournalSealer>>,
    /// Registers this store's retained extents for history-stub resolution
    /// (ADR-0263 Amendment 3) once its database identity is known.
    history_resolver: std::sync::OnceLock<Arc<crate::history_stub::HistoryResolver>>,
    snapshot_history_resolver: std::sync::OnceLock<crate::history_stub::SnapshotHistoryResolverRef>,
    command_segment_preparation: crate::command_segment_preparation::CommandSegmentPreparationPool,
    test_controller: Option<RedbTestController>,
    transient_indexes: RwLock<TransientIndexState>,
    /// True only after this handle's startup validation session finished with
    /// ZERO structural findings of any scope. Gates every validated-prefix
    /// checkpoint write (ADR-0019 A1: a finding of any severity vetoes the
    /// write so the fast path can never silence it).
    startup_validation_clean: AtomicBool,
    /// Failed checkpoint writes after clean validation (non-fatal; fast path lost).
    checkpoint_write_failures: AtomicU64,
    /// Per-reason counts of ignored validated-prefix checkpoints
    /// (index = `CheckpointIgnoreReason::index`).
    checkpoint_ignored: [AtomicU64; 10],
    /// Failed clean-close certificate writes (non-fatal; next open's bounded
    /// path lost). The checkpoint path's peer counter for the same class of
    /// deliberately-ignored graceful-shutdown write failure.
    clean_close_write_failures: AtomicU64,
    /// Per-reason counts of declined ADR-0157 bounded startups
    /// (index = `CleanCloseDeclineReason::index`).
    clean_close_declined: [AtomicU64; 8],
    /// True only when a bounded start PROVED no in-flight `Delivering` outbox
    /// entry exists. Never set optimistically: an inconclusive probe leaves it
    /// false, so a caller that skips normalization on the strength of this flag
    /// can only do so on proof.
    outbox_delivering_proven_absent: AtomicBool,
    /// Synchronous population-index rebuilds and their walked `COMMITS` rows.
    /// Full source/follower activation records this work; a bounded handoff
    /// and its subsequent request paths must not synchronously scan population
    /// authority. The separately admitted background locator builder does not
    /// increment these counters, whether it finishes before or after Ready.
    transient_index_rebuilds: AtomicU64,
    transient_index_commit_rows: AtomicU64,
    fresh_locator_history_fallback_scans: AtomicU64,
    fresh_locator_history_fallback_rows: AtomicU64,
    /// Retention watermark sequence, loaded and self-hash-verified once at
    /// open. The watermark advances only under exclusive OFFLINE maintenance,
    /// which cannot run while this handle holds the database open, so reads
    /// never re-hash the meta record per call (ADR-0085 A2 hot-path rule).
    retention_watermark: AtomicU64,
    /// Journal checkpoints finished by this process, with a signal for the
    /// online retention lane, which steps right after one (WP-811).
    journal_checkpoints_finished: std::sync::Mutex<u64>,
    journal_checkpoint_finished: std::sync::Condvar,
    /// Terminal `ExecutionFailed` rows in `IDEMPOTENCY`.
    ///
    /// The checkpoint's `idempotency_count` admits only materialized
    /// `StoredOutcome` rows, which redb's `IDEMPOTENCY` row count cannot
    /// distinguish; this census is
    /// the one quantity the O(1) checkpoint build cannot read from table
    /// metadata. It is seeded from the startup walk that also opens the
    /// checkpoint write gate — the same statement pair, so a checkpoint can
    /// never be written from an unseeded census — and advanced by the single
    /// lane that writes such a row, inside that lane's mutation lease.
    ///
    /// Process memory only. It never survives a crash and never needs to:
    /// checkpoints are written only at clean points, and every open re-seeds
    /// from its own evidence. A drifted census can never be silently trusted —
    /// the next open compares every recorded count against redb's own row counts
    /// and refuses on divergence (`verify_checkpoint_prefix_counts`).
    terminal_execution_failure_rows: AtomicU64,
    /// History rows iterated to compute checkpoint counts on this handle. Stays
    /// zero for the whole life of a handle whose checkpoints are all built from
    /// table metadata (test observability; pins the O(1) claim).
    checkpoint_count_rows_walked: AtomicU64,
    /// The ADR-0100 changelog publication observer.
    ///
    /// Set once, at the single open site, and never replaced: the publication
    /// edge therefore needs no lock to reach it and cannot be re-pointed at
    /// runtime. The default observes nothing.
    pub(crate) locator_snapshot_state: crate::locator_snapshot::LocatorSnapshotPersistState,
    changelog_port: Arc<dyn riffdb_storage_api::ChangelogPublicationPort>,
}

/// Closed redb durability profiles for authoritative application writes.
///
/// Both profiles retain `Durability::Immediate` and the same RiffDB
/// acknowledgement contract. `Standard` uses redb's checksummed one-phase
/// commit slots and assumes a non-Byzantine host and storage stack. `Hardened`
/// adds redb's optional two-phase commit defense for a stronger local threat
/// model. This is a process composition choice, never a command input.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RedbCommitProfile {
    /// Immediate one-phase commits with checksummed commit slots.
    Standard,
    /// Immediate two-phase commits for the stronger local recovery oracle.
    Hardened,
}

impl RedbCommitProfile {
    pub(crate) const fn uses_two_phase(self) -> bool {
        matches!(self, Self::Hardened)
    }
}

impl SharedRedb {
    pub(crate) fn verify_mutation_lease_affinity(
        &self,
        lease: &ExclusiveLease,
    ) -> Result<(), StorageError> {
        if lease.belongs_to(&self.mutation_gate) {
            Ok(())
        } else {
            Err(storage_error(StorageErrorKind::InvariantViolation))
        }
    }

    pub(crate) fn is_offline_source_mode(&self) -> bool {
        self.open_mode == OpenMode::OfflineSource
    }

    pub(crate) fn is_offline_follower_mode(&self) -> bool {
        self.open_mode == OpenMode::OfflineFollower
    }

    pub(crate) fn is_native_restore_image_mode(&self) -> bool {
        matches!(
            self.open_mode,
            OpenMode::OfflineSource | OpenMode::PrivatePromotion(_)
        )
    }

    pub(crate) fn is_follower_mode(&self) -> bool {
        self.open_mode.is_follower()
    }

    pub(crate) fn is_source_mode(&self) -> bool {
        self.open_mode == OpenMode::Source
    }

    pub(crate) fn cannot_serve_command_commit(&self) -> bool {
        self.open_mode != OpenMode::Source
    }

    pub(crate) fn derived_database(&self) -> Result<&Database, StorageError> {
        if let Some(database) = self.derived.get() {
            return Ok(database);
        }
        // Serialise the open. Retrying on `Unavailable` while the winner has
        // not yet published is not sufficient: between a loser's failed open
        // and the winner's `set`, `get` is still empty, and the loser returns
        // an `Unavailable` that describes a race rather than the store. Holding
        // this guard means exactly one thread ever calls `open_derived_database`
        // for a handle, so `Unavailable` from it is always real.
        let _open = self
            .derived_open
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        if let Some(database) = self.derived.get() {
            return Ok(database);
        }
        let mut pairing = self.database.begin_ordinary_derived_construction()?;
        let opened = RedbStore::open_derived_database(&self.path, self.derived_in_memory)?;
        let _ = self.derived.set(pairing.bind(
            opened,
            REDB_CACHE_SIZE_BYTES,
            self.engine_allocation_class(),
        )?);
        self.derived
            .get()
            .map(|owner| owner.database())
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))
    }

    pub(crate) fn captured_derived_read(
        &self,
    ) -> Result<
        (
            redb::ReadTransaction,
            OwnedCapacitySharedV1<EngineOwner<Database>>,
        ),
        StorageError,
    > {
        let engine = self.captured_derived_engine()?;
        let read = engine.begin_read().map_err(transaction_error)?;
        Ok((read, engine))
    }

    fn captured_derived_engine(
        &self,
    ) -> Result<OwnedCapacitySharedV1<EngineOwner<Database>>, StorageError> {
        let _open = self
            .derived_open
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        let engine = if let Some(engine) = self.derived.get() {
            engine.clone()
        } else if !self.derived_in_memory
            && (self.derived_absent.load(Ordering::Acquire) || {
                #[cfg(test)]
                DERIVED_PATH_PROBES.with(|probes| probes.set(probes.get() + 1));
                !derived_store_path(&self.path).exists()
            })
        {
            self.derived_absent.store(true, Ordering::Release);
            if self.empty_derived.get().is_none() {
                let mut pairing = self.database.begin_ordinary_derived_construction()?;
                let database = RedbStore::open_derived_database(Path::new("empty-derived"), true)?;
                let owner = pairing.bind(
                    database,
                    REDB_CACHE_SIZE_BYTES,
                    self.engine_allocation_class(),
                )?;
                let _ = self.empty_derived.set(owner);
            }
            self.empty_derived
                .get()
                .cloned()
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
        } else {
            let mut pairing = self.database.begin_ordinary_derived_construction()?;
            let database = RedbStore::open_derived_database(&self.path, self.derived_in_memory)?;
            let owner = pairing.bind(
                database,
                REDB_CACHE_SIZE_BYTES,
                self.engine_allocation_class(),
            )?;
            let _ = self.derived.set(owner.clone());
            owner
        };
        Ok(engine)
    }

    fn engine_allocation_class(&self) -> LocatorAllocationClass {
        if self.open_mode.is_private_validation() {
            LocatorAllocationClass::Maintenance
        } else {
            LocatorAllocationClass::Ordinary
        }
    }

    #[cfg(test)]
    pub(crate) fn locator_close_gate_for_test(&self) -> ExclusiveGate {
        self.mutation_gate.clone_for_test()
    }
    #[cfg(feature = "test-fixtures")]
    pub(crate) fn locator_test_controller(&self) -> Option<RedbTestController> {
        self.test_controller.clone()
    }
    pub(crate) fn before_test_commit(
        &self,
        operation: RedbTestOperation,
    ) -> Result<(), StorageError> {
        if let Some(controller) = &self.test_controller {
            controller.before_commit(operation)?;
        }
        Ok(())
    }

    pub(crate) fn after_test_commit(
        &self,
        operation: RedbTestOperation,
    ) -> Result<(), StorageError> {
        if let Some(controller) = &self.test_controller
            && let Err(error) = controller.after_commit(operation)
        {
            self.fence_writes(error.capacity_refusal());
            return Err(error);
        }
        Ok(())
    }

    /// Fences every later write. The fence carries its cause: one set for
    /// exhausted storage makes every later write refuse with that capacity
    /// reason (`ADR-0420` decision 8). The first fence keeps its cause.
    pub(crate) fn fence_writes(&self, cause: Option<StorageCapacityRefusal>) {
        if cause == Some(StorageCapacityRefusal::StorageExhausted)
            && !self.write_fenced.load(Ordering::Acquire)
        {
            self.write_fenced_for_capacity
                .store(true, Ordering::Release);
        }
        self.write_fenced.store(true, Ordering::Release);
    }

    /// The refusal of a write that finds the store fenced or sealed.
    pub(crate) fn fenced_write_refusal(&self) -> StorageError {
        if self.write_fenced_for_capacity.load(Ordering::Acquire) {
            StorageError::capacity_refused(StorageCapacityRefusal::StorageExhausted)
        } else {
            storage_error(StorageErrorKind::Unavailable)
        }
    }

    /// Whether an authoritative write site must refuse because a cutover is
    /// `Proposed` or `Activating` (`ADR-0380` decision 5).
    pub(crate) fn cutover_sealed(&self) -> bool {
        self.cutover_seal.load(Ordering::SeqCst) != CUTOVER_SEAL_OPEN
    }

    /// Whether a held cutover is `Activating`: then even the writes a
    /// proposal admits (a primary fence, the proposal's own withdrawal) are
    /// refused (`ADR-0380` decisions 5 and 10).
    pub(crate) fn cutover_activating(&self) -> bool {
        self.cutover_seal.load(Ordering::SeqCst) == CUTOVER_SEAL_ACTIVATING
    }

    /// Hands one published durable-frontier advancement to the ADR-0100
    /// changelog publication observer.
    ///
    /// Called strictly AFTER the frontier swap, at the same release rank as
    /// every other covered effect (ADR-0101 §4). It returns `()` and cannot
    /// fail: the frontier is already published, so there is nothing left for
    /// an observer to refuse. The observer receives the exact published
    /// snapshot, pinned — it can never reach a writer-private applied root.
    fn observe_changelog_publication(
        &self,
        predecessor: riffdb_types::DualFrontier,
        covered: riffdb_types::DualFrontier,
        frame_hash: [u8; 32],
        transition_count: usize,
        journaled: bool,
        published: RedbReadAccess,
    ) {
        self.changelog_port.observe_published_advancement(
            riffdb_storage_api::PublishedFrontierAdvancement::new(
                predecessor,
                covered,
                frame_hash,
                u32::try_from(transition_count).unwrap_or(u32::MAX),
                journaled,
                Arc::new(crate::changelog::RedbPublishedSnapshot::new(published)),
            ),
        );
    }

    /// Enqueues an already published pin; receipt reads and framing belong to
    /// the consumer, after this callback returns and the writer gate releases.
    fn observe_changelog_snapshot_v3(&self, published: RedbReadAccess) {
        self.changelog_port.observe_published_snapshot_v3(Arc::new(
            crate::changelog::RedbPublishedSnapshot::new(published),
        ));
    }

    /// A drained direct/lifecycle owner can pin the committed checkpoint. A
    /// failed pin closes consumers without changing the durable write's result.
    fn observe_changelog_checkpoint_v3(&self) {
        match self.capture_checkpoint_root() {
            Ok(root) => self.observe_changelog_snapshot_v3(RedbReadAccess::Durable(root)),
            Err(_) => self.changelog_port.observe_source_unavailable_v3(),
        }
    }

    /// Retention watermark sequence verified once at open (0 = unpruned).
    pub(crate) fn retention_watermark(&self) -> u64 {
        self.retention_watermark.load(Ordering::Acquire)
    }

    /// Raises the live watermark for an online retention step about to
    /// commit (ADR-0182 section 6), returning the prior value.
    pub(crate) fn publish_retention_watermark(&self, watermark: u64) -> u64 {
        self.retention_watermark
            .fetch_max(watermark, Ordering::AcqRel)
    }

    /// Restores the live watermark after an online step failed to commit.
    pub(crate) fn restore_retention_watermark(&self, watermark: u64) {
        self.retention_watermark.store(watermark, Ordering::Release);
    }

    pub(crate) fn durable_commit_epoch(&self) -> u64 {
        self.durable_commit_epoch.load(Ordering::Acquire)
    }

    pub(crate) fn set_startup_validation_clean(&self, clean: bool) {
        self.startup_validation_clean
            .store(clean, Ordering::Release);
    }

    pub(crate) fn startup_validation_clean(&self) -> bool {
        self.startup_validation_clean.load(Ordering::Acquire)
    }

    pub(crate) fn note_checkpoint_write_failure(&self) {
        let _ = self
            .checkpoint_write_failures
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn checkpoint_write_failures(&self) -> u64 {
        self.checkpoint_write_failures.load(Ordering::Relaxed)
    }

    /// Counts one failed clean-close certificate write.
    ///
    /// The graceful-shutdown call site discards the error per ADR-0019 A1
    /// write-failure semantics, which is defensible — acknowledged work is
    /// already durable — but it left a failed certificate write with no
    /// observable at all. The next open then reports `record_absent` or
    /// `state_not_clean` with nothing to distinguish "never tried" from
    /// "tried and failed". This is the checkpoint path's
    /// `note_checkpoint_write_failure` equivalent; it changes no control flow.
    pub(crate) fn note_clean_close_write_failure(&self) {
        let _ = self
            .clean_close_write_failures
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn clean_close_write_failures(&self) -> u64 {
        self.clean_close_write_failures.load(Ordering::Relaxed)
    }

    pub(crate) fn note_clean_close_declined(
        &self,
        reason: crate::clean_close::CleanCloseDeclineReason,
    ) {
        let _ = self.clean_close_declined[reason.index()].fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn outbox_delivering_proven_absent(&self) -> bool {
        self.outbox_delivering_proven_absent.load(Ordering::Acquire)
    }

    pub(crate) fn note_transient_index_rebuild(&self, commit_rows: u64) {
        let _ = self
            .transient_index_rebuilds
            .fetch_add(1, Ordering::Relaxed);
        let _ = self
            .transient_index_commit_rows
            .fetch_add(commit_rows, Ordering::Relaxed);
    }

    /// Gate-free journal activity for the online retention lane: the
    /// journal's last application sequence, and how many journaled
    /// transitions are not yet materialized in the engine.
    pub(crate) fn journal_suffix_activity(&self) -> Result<(u64, usize), StorageError> {
        let runtime = self
            .journal_runtime
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        Ok(runtime.as_ref().map_or((0, 0), |runtime| {
            (
                runtime.last_sequence.map_or(0, CommitSequence::get),
                runtime
                    .suffix_transitions
                    .saturating_add(runtime.unpublished_transitions),
            )
        }))
    }

    fn note_journal_checkpoint_finished(&self) {
        let mut finished = self
            .journal_checkpoints_finished
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *finished = finished.wrapping_add(1);
        self.journal_checkpoint_finished.notify_all();
    }

    /// The number of journal checkpoints finished so far.
    pub(crate) fn journal_checkpoints_finished(&self) -> u64 {
        *self
            .journal_checkpoints_finished
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Waits up to `timeout` for a journal checkpoint to finish after
    /// `seen`, returning the current count. Holds no storage lock or gate.
    pub(crate) fn wait_for_journal_checkpoint(
        &self,
        seen: u64,
        timeout: std::time::Duration,
    ) -> u64 {
        let finished = self
            .journal_checkpoints_finished
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (finished, _) = self
            .journal_checkpoint_finished
            .wait_timeout_while(finished, timeout, |finished| *finished == seen)
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *finished
    }

    pub(crate) fn transient_index_rebuilds(&self) -> u64 {
        self.transient_index_rebuilds.load(Ordering::Relaxed)
    }

    pub(crate) fn transient_index_commit_rows(&self) -> u64 {
        self.transient_index_commit_rows.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn fresh_locator_history_fallback_scans(&self) -> u64 {
        self.fresh_locator_history_fallback_scans
            .load(Ordering::Relaxed)
    }

    pub(crate) fn clean_close_decline_counts(&self) -> [(&'static str, u64); 8] {
        crate::clean_close::CleanCloseDeclineReason::ALL.map(|reason| {
            (
                reason.as_str(),
                self.clean_close_declined[reason.index()].load(Ordering::Relaxed),
            )
        })
    }

    /// Seeds the terminal execution-failure census from one completed startup
    /// walk. Called only where the checkpoint write gate opens, so "the census
    /// is exact for this durable head" and "checkpoints may be written" become
    /// true together.
    pub(crate) fn seed_terminal_execution_failure_rows(&self, rows: u64) {
        self.terminal_execution_failure_rows
            .store(rows, Ordering::Release);
    }

    pub(crate) fn terminal_execution_failure_rows(&self) -> u64 {
        self.terminal_execution_failure_rows.load(Ordering::Acquire)
    }

    /// Counts one newly durable terminal `ExecutionFailed` row. Called from the
    /// commit path while the mutation lease is still held, so a checkpoint write
    /// that acquires the lease afterwards can never observe the row without its
    /// census increment.
    pub(crate) fn note_terminal_execution_failure_row(&self) {
        let _ = self
            .terminal_execution_failure_rows
            .fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) fn note_checkpoint_count_rows_walked(&self, rows: u64) {
        let _ = self
            .checkpoint_count_rows_walked
            .fetch_add(rows, Ordering::Relaxed);
    }

    pub(crate) fn checkpoint_count_rows_walked(&self) -> u64 {
        self.checkpoint_count_rows_walked.load(Ordering::Relaxed)
    }

    pub(crate) fn note_checkpoint_ignored(
        &self,
        reason: crate::validated_prefix::CheckpointIgnoreReason,
    ) {
        let _ = self.checkpoint_ignored[reason.index()].fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn checkpoint_ignore_counts(&self) -> [(&'static str, u64); 10] {
        crate::validated_prefix::CheckpointIgnoreReason::ALL.map(|reason| {
            (
                reason.as_str(),
                self.checkpoint_ignored[reason.index()].load(Ordering::Relaxed),
            )
        })
    }

    /// Classifies the ADR-0157 clean-close lifecycle record this startup will
    /// consume, naming why it is not reused.
    ///
    /// No startup of this release reuses a clean certificate: the
    /// catalog-V1-only clean-close fast path is removed (ADR-0399), so every
    /// record declines, and an intact CLEAN one declines as
    /// `clean_startup_unsupported`. The closed reason is counted on the store
    /// and readable from the startup session without exposing stored
    /// identities.
    pub(crate) fn clean_close_decline_reason(
        &self,
        transaction: &ReadTransaction,
        database_id: DatabaseId,
        history_incarnation: u64,
    ) -> Result<crate::clean_close::CleanCloseDeclineReason, StorageError> {
        let reason =
            self.classify_clean_close_lifecycle(transaction, database_id, history_incarnation)?;
        self.note_clean_close_declined(reason);
        Ok(reason)
    }

    /// ADR-0182 bounded startup. No clean-close record is reused (ADR-0399);
    /// a primary start takes this path only when the current record registry
    /// holds a Completed binding for this lineage or a validated-prefix
    /// checkpoint loads, and otherwise runs complete validation. It
    /// re-validates the bounded roots themselves — the fixed meta roots, the
    /// singleton active catalog, and every active query-module pointer and
    /// body — after the journal suffix was recovered at engine open.
    /// Population rows are validated locally on first access; the background
    /// scrub owns the complete exact-end walk.
    pub(crate) fn validate_bounded_dirty_roots(
        &self,
        transaction: &ReadTransaction,
        _database_id: DatabaseId,
    ) -> Result<(), StorageError> {
        // The journal digest component of the clean binding is irrelevant
        // here: no certificate comparison follows. A fixed domain-separated
        // label keeps the bounded-root preimage distinct from every clean
        // binding ever written.
        const DIRTY_BOUNDED_ROOT_LABEL: [u8; 32] = [0xdd; 32];
        crate::clean_close::bounded_state_binding_hash(transaction, DIRTY_BOUNDED_ROOT_LABEL)?;
        // The bounded outbox-recovery skip needs the same bounded probe the
        // clean path runs: only a proven-absent result permits the skip, and
        // the probe is bounded and never reaches the population indexes.
        match self.probe_outbox_delivering(transaction)? {
            OutboxDeliveringProbe::NoneObserved => {
                self.outbox_delivering_proven_absent
                    .store(true, Ordering::Release);
            }
            _ => {
                self.outbox_delivering_proven_absent
                    .store(false, Ordering::Release);
            }
        }
        Ok(())
    }

    fn classify_clean_close_lifecycle(
        &self,
        transaction: &ReadTransaction,
        database_id: DatabaseId,
        history_incarnation: u64,
    ) -> Result<crate::clean_close::CleanCloseDeclineReason, StorageError> {
        use crate::clean_close::CleanCloseDeclineReason;

        if self.engine_repaired_at_open {
            // The split only says whether the rebuild was the unavoidable cost
            // of creating the durable unit or the consequence of a previous
            // close that left no allocator state.
            return Ok(if self.engine_initialized_at_open {
                CleanCloseDeclineReason::EngineInitializedAtOpen
            } else {
                CleanCloseDeclineReason::EngineRepairedAtOpen
            });
        }
        let meta = transaction.open_table(META).map_err(table_error)?;
        let Some(encoded) = meta
            .get(META_CLEAN_CLOSE_LIFECYCLE)
            .map_err(precommit_storage_error)?
        else {
            return Ok(CleanCloseDeclineReason::RecordAbsent);
        };
        let Ok(lifecycle) = crate::clean_close::CleanCloseLifecycle::decode(encoded.value()) else {
            return Ok(CleanCloseDeclineReason::RecordDecodeFailed);
        };
        Ok(if lifecycle.database_id() != database_id {
            CleanCloseDeclineReason::DatabaseIdMismatch
        } else if lifecycle.history_incarnation() != history_incarnation {
            CleanCloseDeclineReason::IncarnationMismatch
        } else if !matches!(
            lifecycle.state(),
            crate::clean_close::CleanCloseState::Clean(_)
        ) {
            CleanCloseDeclineReason::StateNotClean
        } else {
            CleanCloseDeclineReason::CleanStartupUnsupported
        })
    }

    /// Bounded probe for any in-flight `Delivering` outbox entry.
    ///
    /// `Delivering` is written only by a delivery worker holding a lease, and an
    /// event with no `OUTBOX_STATUS` row canonically means never-attempted
    /// `Pending` (SPEC 8.6). So `Delivering` is a subset of `OUTBOX_STATUS`
    /// rows, and this probe never consults `COMMITS`, the undelivered set, or
    /// the transient population indexes — it cannot reach
    /// `ensure_transient_indexes_ready` and therefore cannot trigger a rebuild.
    ///
    /// Bounded three ways, in cost order: redb reports the row count from table
    /// metadata (no walk); an empty table proves absence outright; and a
    /// non-empty table is decoded only up to
    /// [`MAX_DELIVERING_PROBE_ROWS`], above which the probe reports
    /// [`OutboxDeliveringProbe::Inconclusive`] rather than walking a
    /// population-sized table before readiness (ADR-0156 §5).
    ///
    /// Inconclusive is ignorance, not contradiction: the caller must still
    /// normalize, and must not treat it as proof of either state.
    pub(crate) fn probe_outbox_delivering(
        &self,
        transaction: &ReadTransaction,
    ) -> Result<OutboxDeliveringProbe, StorageError> {
        let statuses = transaction.open_table(OUTBOX_STATUS).map_err(table_error)?;
        let rows = statuses.len().map_err(precommit_storage_error)?;
        if rows == 0 {
            return Ok(OutboxDeliveringProbe::NoneObserved);
        }
        if rows > MAX_DELIVERING_PROBE_ROWS {
            return Ok(OutboxDeliveringProbe::Inconclusive);
        }
        let mut inspected = 0_u64;
        for entry in statuses.iter().map_err(precommit_storage_error)? {
            let (_, value) = entry.map_err(precommit_storage_error)?;
            inspected = inspected.saturating_add(1);
            if inspected > MAX_DELIVERING_PROBE_ROWS {
                // The count and the iteration disagreed. Claim nothing.
                return Ok(OutboxDeliveringProbe::Inconclusive);
            }
            let status = crate::codec::decode_outbox_status_v1(value.value())?;
            if matches!(
                status.value().state(),
                riffdb_storage_api::OutboxDeliveryStateV1::Delivering { .. }
            ) {
                return Ok(OutboxDeliveringProbe::Observed);
            }
        }
        Ok(OutboxDeliveringProbe::NoneObserved)
    }

    pub(crate) fn advance_dirty_lifecycle_before_activation(
        &self,
        database_id: DatabaseId,
        history_incarnation: u64,
    ) -> Result<(), StorageError> {
        let read = self.database.begin_read().map_err(transaction_error)?;
        if crate::follower_lifecycle::preserve_attached_lifecycle(
            &read,
            database_id,
            history_incarnation,
        )? {
            return Ok(());
        }
        drop(read);
        self.database.locator_build_domain().rearm_precondition()?;
        let mut transaction = self.database.begin_write().map_err(transaction_error)?;
        transaction
            .set_durability(Durability::Immediate)
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        let receipt = changelog_lifecycle::prepare(
            &transaction,
            changelog_lifecycle::LifecycleSource::Dirty,
            database_id,
            history_incarnation,
        )?;
        let mut meta = transaction.open_table(META).map_err(table_error)?;
        let current = meta
            .get(META_CLEAN_CLOSE_LIFECYCLE)
            .map_err(precommit_storage_error)?
            .map(|encoded| crate::clean_close::CleanCloseLifecycle::decode(encoded.value()));
        let next = match current {
            Some(Ok(observed))
                if observed.database_id() == database_id
                    && observed.history_incarnation() == history_incarnation =>
            {
                observed.successor_dirty()
            }
            None | Some(Err(_)) | Some(Ok(_)) => {
                crate::clean_close::CleanCloseLifecycle::dirty(database_id, history_incarnation, 1)
            }
        }
        .map_err(|error| match error {
            crate::clean_close::CleanCloseCodecError::GenerationExhausted => {
                storage_error(StorageErrorKind::SequenceExhausted)
            }
            crate::clean_close::CleanCloseCodecError::Invalid => {
                storage_error(StorageErrorKind::CorruptData)
            }
        })?;
        let encoded = next
            .encode()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        meta.insert(META_CLEAN_CLOSE_LIFECYCLE, encoded.as_slice())
            .map_err(precommit_storage_error)?;
        drop(meta);
        if let Some(receipt) = receipt {
            receipt.stage(&transaction)?;
        }
        #[cfg(test)]
        changelog_lifecycle::crash_edge("dirty-staged");
        self.commit_durable(transaction)?;
        self.database
            .locator_build_domain()
            .rearm_after_verified_dirty()?;
        #[cfg(test)]
        changelog_lifecycle::crash_edge("dirty-committed");
        self.observe_changelog_checkpoint_v3();
        Ok(())
    }

    pub(crate) fn invalidate_source_continuation(&self) {
        // MAX is permanently unqualified. Failure cannot wrap to an old proof.
        let _ = self.source_continuation_epoch.try_update(
            Ordering::AcqRel,
            Ordering::Acquire,
            |epoch| epoch.checked_add(1),
        );
    }

    /// Read-only early-discard check, never a validation or publication permit.
    pub(crate) fn checkpoint_publication_matches(&self, publication: u64) -> bool {
        publication.is_multiple_of(2)
            && self.durable_root_publication.load(Ordering::Acquire) == publication
    }

    pub(crate) fn owns_current_locator_source(&self, access: &RedbReadAccess) -> bool {
        let root = match access {
            RedbReadAccess::Current(root) | RedbReadAccess::Durable(root) => root,
            RedbReadAccess::Composite(_) => return false,
        };
        let publication = self.durable_root_publication.load(Ordering::Acquire);
        if !publication.is_multiple_of(2) || publication != root.identity() {
            return false;
        }
        let Ok(current) = self.durable_locator_capability.read() else {
            return false;
        };
        // This is an ownership/cancellation check, not a completeness proof.
        // Require the exact admitted source owner and both stable epoch reads;
        // a scalar application head cannot establish this relationship.
        current.as_ref().is_some_and(|(epoch, capability)| {
            *epoch == publication
                && capability.same_construction(root.locator_capability())
                && self.durable_root_publication.load(Ordering::Acquire) == publication
        })
    }

    pub(crate) fn commit_durable(&self, transaction: WriteTransaction) -> Result<(), StorageError> {
        self.commit_with_source_footprint(
            transaction,
            crate::source_continuation::SourceContinuationFootprint::unknown(),
        )
    }

    pub(crate) fn commit_with_source_footprint(
        &self,
        transaction: WriteTransaction,
        footprint: crate::source_continuation::SourceContinuationFootprint,
    ) -> Result<(), StorageError> {
        let capability = crate::locator_capability::LocatorCapability::try_pending(
            LocatorAllocationClass::Maintenance,
        )?;
        self.commit_with_source_footprint_and_locator(transaction, footprint, capability)
    }

    fn begin_operational_read(&self) -> Result<RedbReadAccess, StorageError> {
        // Keep the shared guard through the selection below: an epoch cannot
        // install its predecessor frontier between observing `None` and redb
        // selecting the newest (possibly deferred) root.
        let frontier = self
            .durable_read_frontier
            .read()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        if let Some(transaction) = frontier.as_ref() {
            return Ok(RedbReadAccess::Durable(transaction.clone()));
        }
        Ok(RedbReadAccess::Current(self.current_read_root()?))
    }

    /// The newest snapshot a frontier-free reader is entitled to observe.
    ///
    /// A `ReadTransaction` is one fixed committed root, so the only question a
    /// reused one raises is freshness: may THIS access be served the snapshot
    /// an earlier access opened? `durable_root_publication` marks an engine
    /// commit in progress before I/O, remains odd across the interval where
    /// redb may expose the successor, and publishes one distinct even generation
    /// after success or failure. A capture is accepted only when the same even
    /// generation brackets `begin_read`; otherwise it waits or retries within
    /// fixed bounds. The cached root therefore contains exactly the stable
    /// generation in its stamp and can be reused only at that generation.
    ///
    /// The caller holds the durable-read-frontier guard, so a frontier install
    /// cannot interleave with the capture; once one does install, it retires
    /// this root rather than leaving it to pin pages no reader can select.
    fn current_read_root(&self) -> Result<CheckpointRootOwner, StorageError> {
        let epoch = self.stable_durable_root_version()?;
        {
            let cached = self
                .current_read_root
                .read()
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
            if let Some((captured, root)) = cached.as_ref()
                && *captured == epoch
            {
                return Ok(root.clone());
            }
        }
        let mut cached = self
            .current_read_root
            .write()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        // Re-read under the exclusive guard. A commit between the two loads
        // must not be stamped with the older epoch, and a racing capture that
        // already installed the newest snapshot must be reused rather than
        // replaced by an equally new one.
        let epoch = self.stable_durable_root_version()?;
        if let Some((captured, root)) = cached.as_ref()
            && *captured == epoch
        {
            return Ok(root.clone());
        }
        let root = self.capture_checkpoint_root_at(epoch)?;
        *cached = Some((epoch, (root).clone()));
        self.current_read_root_live.store(true, Ordering::Release);
        Ok(root)
    }

    fn stable_durable_root_version(&self) -> Result<u64, StorageError> {
        const MAX_WAIT: Duration = Duration::from_secs(30);
        let started = Instant::now();
        loop {
            let version = self.durable_root_publication.load(Ordering::Acquire);
            if version.is_multiple_of(2) {
                return Ok(version);
            }
            #[cfg(test)]
            if let Some(controller) = &self.test_controller {
                controller.observe_root_capture_retry();
            }
            let guard = match self.durable_root_publication_wait.lock() {
                Ok(guard) => guard,
                Err(_) => {
                    self.fence_writes(None);
                    return Err(storage_error(StorageErrorKind::CommitStatusUnknown));
                }
            };
            if self
                .durable_root_publication
                .load(Ordering::Acquire)
                .is_multiple_of(2)
            {
                drop(guard);
                continue;
            }
            let remaining = MAX_WAIT
                .checked_sub(started.elapsed())
                .ok_or_else(|| storage_error(StorageErrorKind::Unavailable))?;
            let (_guard, wait) = match self
                .durable_root_publication_changed
                .wait_timeout(guard, remaining)
            {
                Ok(wait) => wait,
                Err(_) => {
                    self.fence_writes(None);
                    return Err(storage_error(StorageErrorKind::CommitStatusUnknown));
                }
            };
            if wait.timed_out()
                && !self
                    .durable_root_publication
                    .load(Ordering::Acquire)
                    .is_multiple_of(2)
            {
                return Err(storage_error(StorageErrorKind::Unavailable));
            }
        }
    }

    fn capture_checkpoint_root_at(
        &self,
        expected: u64,
    ) -> Result<CheckpointRootOwner, StorageError> {
        const MAX_CAPTURE_ATTEMPTS: usize = 64;
        let mut version = expected;
        for _ in 0..MAX_CAPTURE_ATTEMPTS {
            let mut extent_roots = self
                .extent_roots
                .lock()
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
            extent_roots.retain(|root| root.strong_count() != 0);
            // One stable engine identity denotes one immutable physical root.
            // Reuse its admitted descriptor rather than allocating another
            // CheckpointRoot behind a clone of the same charged capability.
            if let Some(root) = extent_roots
                .iter()
                .filter_map(crate::checkpoint_root::TrackedRootWeak::upgrade)
                .find(|root| root.identity() == version)
            {
                if self.durable_root_publication.load(Ordering::Acquire) == version
                    && version.is_multiple_of(2)
                {
                    return Ok(root);
                }
                drop(root);
                drop(extent_roots);
                version = self.stable_durable_root_version()?;
                continue;
            }
            if extent_roots.len() >= extent_reclamation::MAX_EXTENT_READ_ROOTS {
                return Err(storage_error(StorageErrorKind::LimitExceeded));
            }
            let transaction = self.database.begin_read().map_err(transaction_error)?;
            let after = self.durable_root_publication.load(Ordering::Acquire);
            if version == after && after.is_multiple_of(2) {
                let capability = self
                    .durable_locator_capability
                    .read()
                    .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
                    .as_ref()
                    .filter(|(publication, _)| *publication == after)
                    .map(|(_, capability)| capability.clone());
                let root = match capability {
                    Some(capability) => {
                        CheckpointRoot::new_with_locator_capability(transaction, after, capability)
                    }
                    None => CheckpointRoot::new(transaction, after),
                }?;
                let root = CheckpointRootOwner::new(self.retain_snapshot_root(root)?);
                extent_roots.push(CheckpointRoot::downgrade_for_tracking(&root));
                return Ok(root);
            }
            drop(transaction);
            drop(extent_roots);
            version = self.stable_durable_root_version()?;
        }
        Err(storage_error(StorageErrorKind::Unavailable))
    }

    pub(crate) fn retain_snapshot_root(
        &self,
        root: CheckpointRoot,
    ) -> Result<CheckpointRoot, StorageError> {
        if self.snapshot_history_resolver.get().is_none()
            && let Some(resolver) = self.history_resolver.get()
        {
            let candidate = resolver.snapshot_custody()?;
            let _ = self.snapshot_history_resolver.set(candidate);
        }
        Ok(root.retain_engine_and_history(
            (self.database).clone(),
            self.snapshot_history_resolver.get().cloned(),
        ))
    }

    pub(crate) fn capture_checkpoint_root(&self) -> Result<CheckpointRootOwner, StorageError> {
        let version = self.stable_durable_root_version()?;
        self.capture_checkpoint_root_at(version)
    }

    #[cfg(test)]
    pub(crate) fn root_tracking_for_tests(
        &self,
    ) -> crate::locator_memory::ChargedLocatorAllocation<RootTracking> {
        self.extent_roots.clone()
    }

    /// Binds a genuinely committed raw fixture to a fresh source owner. Tests
    /// call this only while quiescent; old pins retain their original owner.
    #[cfg(test)]
    pub(crate) fn bind_test_locator_generation(
        &self,
        generation: LocatorGeneration,
    ) -> Result<(), StorageError> {
        let capability = crate::locator_capability::LocatorCapability::try_complete(
            generation,
            LocatorAllocationClass::Ordinary,
        )?;
        let previous = self.stable_durable_root_version()?;
        let successor = previous
            .checked_add(2)
            .ok_or_else(|| storage_error(StorageErrorKind::SequenceExhausted))?;
        self.durable_root_publication
            .compare_exchange(previous, successor - 1, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        *self
            .durable_locator_capability
            .write()
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))? =
            Some((successor, capability));
        self.retire_current_read_root();
        self.durable_root_publication
            .store(successor, Ordering::Release);
        self.durable_root_publication_changed.notify_all();
        let root = self.capture_checkpoint_root()?;
        let metadata = root.meta_table().map_err(table_error)?;
        let database = metadata
            .get(META_DATABASE_ID)
            .map_err(precommit_storage_error)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        let incarnation = metadata
            .get(META_HISTORY_INCARNATION)
            .map_err(precommit_storage_error)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        let registry = metadata
            .get(META_RECORD_REGISTRY)
            .map_err(precommit_storage_error)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        root.locator_capability().bind_source(
            *decode_database_identity_v1(database.value())
                .map_err(crate::error::codec_error)?
                .value(),
            *decode_history_incarnation_v1(incarnation.value())
                .map_err(crate::error::codec_error)?
                .value(),
            *decode_record_registry_digest(registry.value())
                .map_err(crate::error::codec_error)?
                .value(),
        )?;
        drop(database);
        drop(incarnation);
        drop(registry);
        let mut frontier = self
            .durable_read_frontier
            .write()
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        if frontier.is_some() {
            *frontier = Some(root);
        }
        drop(frontier);
        self.clear_composite_publication()?;
        Ok(())
    }

    /// Rebuilds the exact fresh physical source after quiescent raw-row fixture
    /// writes. Callers already holding the mutation lease must remain its sole
    /// writer. This is not a startup bypass or an authoritative journal drain:
    /// fixtures with a published/unpublished suffix must retain that source.
    #[cfg(test)]
    pub(crate) fn rebuild_test_source_indexes(&self) -> Result<(), StorageError> {
        let _lease = if self.mutation_gate.is_held() {
            None
        } else {
            Some(self.mutation_gate.acquire()?)
        };
        let (_, unmaterialized) = self.journal_suffix_activity()?;
        if unmaterialized != 0 {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let identity = self
            .stable_durable_root_version()?
            .checked_add(2)
            .ok_or_else(|| storage_error(StorageErrorKind::SequenceExhausted))?;
        let transaction = self.database.begin_read().map_err(transaction_error)?;
        let root = self.retain_snapshot_root(CheckpointRoot::new(transaction, identity)?)?;
        let access = RedbReadAccess::Current(CheckpointRootOwner::new(root));
        let (indexes, _) = TransientIndexes::rebuild_from_access_with_owner(
            &access,
            access.locator_capability().construction_owner()?,
            LocatorAllocationClass::Ordinary,
            || false,
        )?;
        self.bind_test_locator_generation(indexes.locator_generation()?)?;
        *self
            .transient_indexes
            .write()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))? =
            TransientIndexState::Ready(indexes);
        Ok(())
    }

    /// Whether a reusable frontier-free root is held right now.
    ///
    /// Test observability for the retirement contract: the pin it would leave
    /// behind is invisible from outside redb, so it is asserted directly.
    #[cfg(test)]
    pub(crate) fn holds_reusable_read_root(&self) -> bool {
        self.current_read_root
            .read()
            .expect("reusable read root")
            .is_some()
    }

    /// Releases the reusable frontier-free root once a durable frontier governs
    /// every operational read.
    ///
    /// Called under the durable-read-frontier write guard at each install, so
    /// no capture can be in flight and none can start afterwards. Holding the
    /// root past that point would keep a redb read transaction alive that no
    /// reader can ever be handed again, pinning every page freed after it.
    pub(crate) fn retire_current_read_root(&self) {
        if !self.current_read_root_live.load(Ordering::Acquire) {
            return;
        }
        self.current_read_root_live.store(false, Ordering::Release);
        if let Ok(mut cached) = self.current_read_root.write() {
            *cached = None;
        }
    }

    /// The currently published composite view, if the standard profile has one.
    #[cfg(feature = "test-fixtures")]
    pub(crate) fn published_composite_view(
        &self,
    ) -> Result<Option<OwnedCapacitySharedV1<RedbCompositeReadView>>, StorageError> {
        self.composite_publication
            .read()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
            .as_ref()
            .map(crate::composite_view::RedbCompositePublication::capture)
            .transpose()
    }

    pub(crate) fn begin_composite_operational_read(&self) -> Result<RedbReadAccess, StorageError> {
        // A published composite view is the complete standard-profile state:
        // one immutable redb checkpoint plus the exact fenced journal suffix.
        // Capture it before consulting the legacy deferred-redb frontier so a
        // reader can never select the checkpoint alone after publication.
        let composite = self
            .composite_publication
            .read()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        if let Some(publication) = composite.as_ref() {
            return Ok(RedbReadAccess::Composite(publication.capture()?));
        }
        drop(composite);
        self.begin_operational_read()
    }

    #[cfg(test)]
    pub(crate) fn begin_composite_operational_read_profiled(
        &self,
    ) -> Result<(RedbReadAccess, CompositeReadAcquireProfileV1), StorageError> {
        let outer_started = Instant::now();
        let composite = self
            .composite_publication
            .read()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        let outer_lock_ns = elapsed_nanos(outer_started);
        let view_started = Instant::now();
        let access = if let Some(publication) = composite.as_ref() {
            RedbReadAccess::Composite(publication.capture()?)
        } else {
            drop(composite);
            self.begin_operational_read()?
        };
        Ok((
            access,
            CompositeReadAcquireProfileV1 {
                outer_lock_ns,
                view_capture_ns: elapsed_nanos(view_started),
            },
        ))
    }
}

/// A dormant handle to one redb-backed RiffDB database.
///
/// Opening this handle performs only redb recovery. It does not claim RiffDB
/// structural, catalog, or operational readiness.
pub struct RedbStore {
    pub(crate) shared: Arc<SharedRedb>,
}

/// Unforgeable crate-internal proof that an offline retention operation owns
/// a recovered redb checkpoint and an empty rebased journal.
pub(crate) struct RedbOfflineRetentionPreparation<'a> {
    database: &'a Database,
    _journal: crate::journal::RetentionJournalRebaseWitness,
}

impl RedbOfflineRetentionPreparation<'_> {
    pub(crate) const fn database(&self) -> &Database {
        self.database
    }
}

/// Redb ports released by a complete structural evidence session.
///
/// This value is still dormant: it exposes no storage trait implementation and
/// is not an operational-readiness proof.
pub struct RedbDormantPorts {
    pub(crate) shared: Arc<SharedRedb>,
}

/// Activated redb-backed semantic storage ports.
///
/// Only server composition should construct this value, after it has matched
/// the structural handoff with the catalog-owned validation proof.
pub struct RedbOperationalPorts {
    pub(crate) shared: Arc<SharedRedb>,
}

// All operational helpers receive the sealed captured owner, never a raw
// writable transaction. Journal epochs retain their separate mutation source.
pub(crate) type OperationalWriteTransaction = crate::changelog_v3_write::CapturedImmediateWrite;

/// Where a deferrable direct write's opening time went, in microseconds.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct WriteBeginTiming {
    /// Waiting for the first-come writer gate.
    pub(crate) gate_wait_us: u64,
    /// Under the gate: publishing, checkpointing, and draining the journal.
    pub(crate) drain_us: u64,
}

pub(crate) fn elapsed_us(from: std::time::Instant, to: std::time::Instant) -> u64 {
    u64::try_from(to.saturating_duration_since(from).as_micros()).unwrap_or(u64::MAX)
}

pub(crate) struct RedbWriteAccess {
    shared: Arc<SharedRedb>,
    transaction: Option<Box<OperationalWriteTransaction>>,
    direct_changelog_attribution: Option<riffdb_storage_api::ChangelogAttributionV3>,
    ownership: Option<RedbWriteOwnership>,
    journal_mutations: Option<RefCell<crate::journal::JournalMutationBuffer>>,
    journal_mutation_start: u32,
    journal_checkpoint: Option<JournalRuntime>,
    /// The follower hold advances a direct write's drain carries
    /// (`ADR-0413` Amendment 2), recorded when it commits.
    carried_holds: Option<CarriedHoldAdvances>,
    composite_predecessor: Option<OwnedCapacitySharedV1<RedbCompositeReadView>>,
    pub(crate) composite_stage: Option<RefCell<crate::composite_view::RedbCompositeMutationStage>>,
    command_prefix_capture: RefCell<crate::command_prefix::CommandMutationCapture>,
}

/// Write transaction against the derived-state sidecar (ADR-0240).
///
/// Holds no primary mutation lease and does not open a primary write
/// transaction. Failpoints still observe `RedbTestOperation` so crash tests
/// retain their existing before/after-commit edges.
pub(crate) struct DerivedWriteAccess {
    shared: Arc<SharedRedb>,
    transaction: Option<Box<WriteTransaction>>,
}

impl DerivedWriteAccess {
    pub(crate) fn transaction(&self) -> Result<&WriteTransaction, StorageError> {
        self.transaction
            .as_deref()
            .ok_or_else(|| storage_error(StorageErrorKind::Unavailable))
    }

    pub(crate) fn commit_for(mut self, operation: RedbTestOperation) -> Result<(), StorageError> {
        self.shared.before_test_commit(operation)?;
        let sidecar = self
            .transaction
            .take()
            .ok_or_else(|| storage_error(StorageErrorKind::Unavailable))?;
        match sidecar.commit() {
            Ok(()) => self.shared.after_test_commit(operation),
            Err(error) => Err(commit_error(error)),
        }
    }

    pub(crate) fn abort(mut self) -> Result<(), StorageError> {
        if let Some(transaction) = self.transaction.take() {
            transaction
                .abort()
                .map_err(crate::error::precommit_storage_error)?;
        }
        Ok(())
    }
}

impl Drop for DerivedWriteAccess {
    fn drop(&mut self) {
        if let Some(transaction) = self.transaction.take() {
            let _ = transaction.abort();
        }
    }
}

enum RedbWriteOwnership {
    Direct {
        _lease: ExclusiveLease,
        // The exact logical state drained into this access's transaction. It
        // can include acknowledged commands absent from the physical root.
        predecessor: RedbReadAccess,
    },
    Epoch(Box<RedbDurabilityEpoch>),
    ServiceAudit {
        _lease: ExclusiveLease,
    },
}

/// Closed standard-profile durability epoch.
///
/// The value owns the database mutation lease and every unpublished command
/// result. Dropping an epoch that owns unpublished state before a successful
/// tail fence permanently fences this process handle and deliberately leaves
/// the predecessor read frontier installed. A pristine epoch may be dropped to
/// cancel command evaluation after a proven rollback because it has no private
/// state to publish.
pub struct RedbDurabilityEpoch {
    shared: Arc<SharedRedb>,
    lease: Option<ExclusiveLease>,
    applied: Vec<riffdb_storage_api::UnpublishedAuditedBatchV1>,
    transient_deltas: Vec<TransientIndexDelta>,
    command_count: usize,
    last_sequence: Option<riffdb_types::CommitSequence>,
    semantic_bytes: usize,
    reserved_encoded_bytes: usize,
    journal_mutations: crate::journal::JournalMutationBuffer,
    journal_mutation_groups: usize,
    composite_predecessor: OwnedCapacitySharedV1<RedbCompositeReadView>,
    composite_stage: Option<crate::composite_view::RedbCompositeMutationStage>,
    completed: bool,
}

struct IdleJournalLane {
    lane: Arc<crate::journal::JournalLane>,
    database_id: DatabaseId,
    physical_bytes: usize,
    /// The extent's frame count, which an in-lease drain keeps as an
    /// in-place checkpoint does (ADR-0417 Amendment 1 item 2).
    extent_frames: usize,
}

struct JournalRuntime {
    changelog_history: Option<riffdb_storage_api::ChangelogHistoryStateV3>,
    lane: Arc<crate::journal::JournalLane>,
    database_id: DatabaseId,
    last_sequence: Option<CommitSequence>,
    last_administration_sequence: Option<AdministrationSequence>,
    last_hash: [u8; 32],
    published_sequence: Option<CommitSequence>,
    published_administration_sequence: Option<AdministrationSequence>,
    published_hash: [u8; 32],
    suffix_transitions: usize,
    suffix_commands: usize,
    suffix_audits: usize,
    suffix_bytes: usize,
    /// Physical bytes the active extent holds: retained frames before its
    /// anchor plus the padded suffix frames after it.
    suffix_physical_bytes: usize,
    /// Frames the active extent holds, retained and suffix: counted at each
    /// append, bounded by bytes for those present at open, kept by an
    /// in-place checkpoint and reset by a rotation. Fullness reserves the
    /// sealed footer that indexes them (ADR-0417 Amendment 1).
    extent_frames: usize,
    suffix_frames: Vec<ValidatedCheckpointFrame>,
    unpublished_transitions: usize,
    unpublished_commands: usize,
    unpublished_audits: usize,
    unpublished_bytes: usize,
    reanchor_required: bool,
}

#[derive(Clone)]
struct ValidatedCheckpointFrame {
    source_reclamation: Option<Arc<crate::journal::SourceReclamationProof>>,
    changelog_binding: Option<riffdb_storage_api::AuthoritativeTransactionBindingV3>,
    database_id: DatabaseId,
    predecessor_sequence: Option<CommitSequence>,
    covered_sequence: Option<CommitSequence>,
    predecessor_administration_sequence: Option<AdministrationSequence>,
    covered_administration_sequence: Option<AdministrationSequence>,
    previous_hash: [u8; 32],
    frame_hash: [u8; 32],
    transition_count: u16,
    command_count: u16,
    audit_count: u16,
    encoded: crate::journal::EncodedJournalFrame,
    mutations: crate::changelog_v3_cursor::SharedSourceMutations,
    /// The extent generation and position the lane writes this frame at, which
    /// the checkpoint's history stubs name (ADR-0263 Amendment 3).
    extent_generation: u64,
    placement: crate::journal::FramePlacement,
    /// Summaries of the command segments the writer staged, by mutation index,
    /// so materialization writes their stubs without decoding them again.
    segment_summaries: Arc<[(usize, crate::history_stub::SegmentSummary)]>,
}

#[derive(Default)]
struct PublicationQueue {
    pending: VecDeque<PendingPublication>,
}

#[derive(Clone)]
struct PublicationTicket {
    id: u64,
    result: Arc<Mutex<Option<Result<(), StorageError>>>>,
}

impl PublicationTicket {
    fn result(&self) -> Result<Option<()>, StorageError> {
        self.result
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::CommitStatusUnknown))?
            .clone()
            .transpose()
    }

    fn complete(&self, result: Result<(), StorageError>) {
        if let Ok(mut slot) = self.result.lock()
            && slot.is_none()
        {
            *slot = Some(result);
        }
    }
}

struct PendingPublication {
    ticket: PublicationTicket,
    receipt: crate::journal::JournalFenceReceipt,
    payload: PendingPublicationPayload,
    registered_at: Instant,
}

enum PendingPublicationPayload {
    Command(CommandPublication),
    ServiceAudit(ServiceAuditPublication),
}

struct CommandPublication {
    successor: CheckpointRootOwner,
    transient_deltas: Vec<TransientIndexDelta>,
    command_count: usize,
    encoded_bytes: usize,
    first_sequence: CommitSequence,
    last_sequence: CommitSequence,
    predecessor_administration_sequence: Option<AdministrationSequence>,
    last_administration_sequence: Option<AdministrationSequence>,
    audit_count: usize,
    composite_predecessor: OwnedCapacitySharedV1<RedbCompositeReadView>,
    composite_successor: OwnedCapacitySharedV1<RedbCompositeReadView>,
}

struct RetentionPrunePublication {
    through: CommitSequence,
    segments: Vec<Arc<riffdb_storage_api::StoredCommandSegmentV1>>,
}

struct ServiceAuditPublication {
    operation: RedbTestOperation,
    audit_count: usize,
    prune: Option<RetentionPrunePublication>,
    source_reclamation: bool,
    /// The pending-outbox index delta of a journaled outbox transition,
    /// applied at publication in frame order (`ADR-0418` decision 4).
    transient_delta: Option<TransientIndexDelta>,
    successor: CheckpointRootOwner,
    transition_count: usize,
    encoded_bytes: usize,
    predecessor_sequence: Option<CommitSequence>,
    covered_sequence: Option<CommitSequence>,
    predecessor_administration_sequence: Option<AdministrationSequence>,
    covered_administration_sequence: Option<AdministrationSequence>,
    composite_predecessor: OwnedCapacitySharedV1<RedbCompositeReadView>,
    composite_successor: OwnedCapacitySharedV1<RedbCompositeReadView>,
}

/// The outcome of reserving journal capacity for one staged frame.
#[derive(Clone, Copy)]
struct FrameHeadroom {
    /// A covered checkpoint installed, so the staged frame's composite
    /// predecessor must be captured again.
    rebased: bool,
    /// The frame met a suffix, overlay or checkpoint ceiling and took the
    /// bounded backpressure (ADR-0418 Amendment 1) before it was admitted.
    backpressured: bool,
}

#[derive(Clone, Copy)]
struct JournalCapacityCharge {
    checkpoint_transitions: usize,
    checkpoint_bytes: usize,
    suffix_transitions: usize,
    suffix_bytes: usize,
    suffix_physical_bytes: usize,
    extent_frames: usize,
    unpublished_transitions: usize,
    unpublished_bytes: usize,
}

impl JournalCapacityCharge {
    #[cfg(test)]
    fn admits(self, transitions: usize, bytes: usize, physical_bytes: usize) -> bool {
        self.admits_for_profile(
            crate::journal::JournalExtentProfile::Standard,
            transitions,
            bytes,
            physical_bytes,
        )
    }

    fn admits_for_profile(
        self,
        profile: crate::journal::JournalExtentProfile,
        transitions: usize,
        bytes: usize,
        physical_bytes: usize,
    ) -> bool {
        transitions <= crate::journal::MAX_JOURNAL_TRANSITIONS
            && bytes <= profile.max_frame_bytes()
            && self
                .checkpoint_transitions
                .saturating_add(self.suffix_transitions)
                .saturating_add(transitions)
                <= crate::journal::MAX_JOURNAL_SUFFIX_TRANSITIONS
            && self
                .checkpoint_bytes
                .saturating_add(self.suffix_bytes)
                .saturating_add(bytes)
                <= crate::journal::MAX_JOURNAL_SUFFIX_BYTES
            && crate::journal::frame_and_footer_fit(
                profile,
                self.suffix_physical_bytes,
                self.extent_frames,
                physical_bytes,
            )
            && self.unpublished_transitions.saturating_add(transitions)
                <= crate::journal::MAX_JOURNAL_TRANSITIONS
            && self.unpublished_bytes.saturating_add(bytes) <= profile.max_frame_bytes()
    }
}

/// The most times one admission releases the writer lease to wait for an
/// in-flight checkpoint before a full extent's rotation (ADR-0417 decision
/// 3). Each wait outlasts one checkpoint, after which the admission starts
/// the rotation itself under the lease, so two suffice; past the bound the
/// admission is refused retryable `Unavailable`, before any frame is staged.
const MAX_ROTATION_CHECKPOINT_WAITS: usize = 8;

const JOURNAL_CHECKPOINT_START_TRANSITIONS: usize =
    crate::journal::MAX_JOURNAL_SUFFIX_TRANSITIONS / 2;

/// The scheduled checkpoint's suffix-transition trigger (ADR-0263 decision 7).
/// A `test-fixtures` build may lower it with
/// `RIFFDB_TEST_SCHEDULED_CHECKPOINT_TRANSITIONS` (1 to the compiled value),
/// read once per process, so a real-daemon crash test reaches a scheduled
/// in-place checkpoint before the extent fills. It cannot be raised, and no
/// other build reads it.
fn journal_checkpoint_start_transitions() -> usize {
    #[cfg(feature = "test-fixtures")]
    {
        static LOWERED: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
        *LOWERED.get_or_init(|| {
            std::env::var("RIFFDB_TEST_SCHEDULED_CHECKPOINT_TRANSITIONS")
                .ok()
                .and_then(|value| value.parse::<usize>().ok())
                .filter(|value| (1..=JOURNAL_CHECKPOINT_START_TRANSITIONS).contains(value))
                .unwrap_or(JOURNAL_CHECKPOINT_START_TRANSITIONS)
        })
    }
    #[cfg(not(feature = "test-fixtures"))]
    {
        JOURNAL_CHECKPOINT_START_TRANSITIONS
    }
}
const JOURNAL_CHECKPOINT_START_BYTES: usize = crate::journal::MAX_JOURNAL_SUFFIX_BYTES / 2;
const JOURNAL_CHECKPOINT_START_OVERLAY_BYTES: usize =
    riffdb_storage_api::MAX_COMPOSITE_OVERLAY_BYTES / 2;
const JOURNAL_STAGE_OVERLAY_MAX_PREDECESSOR_BYTES: usize =
    riffdb_storage_api::MAX_COMPOSITE_OVERLAY_BYTES * 3 / 4;

#[cfg(test)]
fn journal_checkpoint_start_physical_bytes() -> Option<usize> {
    crate::journal::EXTENT_DATA_BYTES.checked_sub(crate::journal::extent_frame_bytes(
        crate::journal::MAX_JOURNAL_FRAME_BYTES,
    )?)
}

#[derive(Clone)]
struct JournalCheckpointBatch {
    database_id: DatabaseId,
    checkpoint_sequence: Option<CommitSequence>,
    checkpoint_administration_sequence: Option<AdministrationSequence>,
    checkpoint_hash: [u8; 32],
    last_sequence: Option<CommitSequence>,
    last_administration_sequence: Option<AdministrationSequence>,
    last_hash: [u8; 32],
    transition_count: usize,
    command_count: usize,
    audit_count: usize,
    encoded_bytes: usize,
    frames: Vec<ValidatedCheckpointFrame>,
}

struct AsyncJournalCheckpoint {
    batch: JournalCheckpointBatch,
    covered_view: OwnedCapacitySharedV1<RedbCompositeReadView>,
    locator_descriptor: Option<crate::locator_memory::LocatorCharge>,
    completion: Option<Arc<CheckpointCompletion>>,
    result: Option<Result<(), StorageError>>,
    /// Whether this checkpoint rotated the active extent, so its install
    /// starts the seal of the checkpoint extent; an in-place checkpoint
    /// anchored the active extent itself (ADR-0417 decision 5).
    rotates: bool,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[cfg(test)]
pub(crate) struct CompositeReadAcquireProfileV1 {
    pub(crate) outer_lock_ns: u64,
    pub(crate) view_capture_ns: u64,
}

#[cfg(test)]
fn elapsed_nanos(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

pub struct RedbSubmittedCommandFence {
    shared: Arc<SharedRedb>,
    receipt: Option<crate::journal::JournalFenceReceipt>,
    successor: CheckpointRootOwner,
    applied: Vec<riffdb_storage_api::UnpublishedAuditedBatchV1>,
    transient_deltas: Vec<TransientIndexDelta>,
    command_count: usize,
    last_sequence: CommitSequence,
    predecessor_administration_sequence: Option<AdministrationSequence>,
    last_administration_sequence: Option<AdministrationSequence>,
    journaled: bool,
    // A checkpoint may finish while this frame remains unpublished. Draining
    // this fence makes the runtime quiescent so the next writer turn can
    // install that checkpoint before consuming its reserved journal headroom.
    pipeline_drain_required: bool,
    publication_ticket: Option<PublicationTicket>,
    completed: bool,
}

pub(crate) struct RedbSubmittedServiceAuditFence {
    shared: Arc<SharedRedb>,
    receipt: Option<crate::journal::JournalFenceReceipt>,
    results: Option<Vec<riffdb_storage_api::ServiceAuditAppendResult>>,
    covered_sequence: Option<CommitSequence>,
    covered_administration_sequence: Option<AdministrationSequence>,
    publication_ticket: PublicationTicket,
    source_successor: Option<(OwnedCapacitySharedV1<RedbCompositeReadView>, u64)>,
    completed: bool,
}

#[derive(Clone)]
pub(crate) enum RedbReadAccess {
    Current(CheckpointRootOwner),
    Durable(CheckpointRootOwner),
    Composite(OwnedCapacitySharedV1<RedbCompositeReadView>),
}

impl RedbReadAccess {
    pub(crate) fn locator_capability(&self) -> &crate::locator_capability::LocatorCapability {
        match self {
            Self::Current(root) | Self::Durable(root) => root.locator_capability(),
            Self::Composite(view) => view.locator_capability(),
        }
    }

    #[cfg(test)]
    pub(crate) fn into_shared(self) -> Result<CheckpointRootOwner, StorageError> {
        match self {
            Self::Current(root) => Ok(root),
            Self::Durable(transaction) => Ok(transaction),
            Self::Composite(_) => Err(storage_error(StorageErrorKind::InvariantViolation)),
        }
    }

    pub(crate) fn read_value(
        &self,
        table: crate::journal::JournalTable,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, StorageError> {
        match self {
            Self::Current(root) | Self::Durable(root) => {
                root.read_value(table, key).map_err(journal_io_error)
            }
            Self::Composite(view) => view.resolve_point(table.composite(), key),
        }
    }

    /// Cached byte-table handle for the two non-overlay read variants.
    ///
    /// `Composite` returns before reaching this: every overlay-bearing table
    /// must merge the checkpoint with the published suffix, which the callers
    /// above do first. A logical table with no byte definition is the same
    /// invariant violation it has always been, not an empty scan.
    fn cached_byte_table(
        &self,
        table: crate::journal::JournalTable,
    ) -> Result<&redb::ReadOnlyTable<&'static [u8], &'static [u8]>, StorageError> {
        match self {
            Self::Current(root) | Self::Durable(root) => root
                .journal_byte_table(table)
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
                .map_err(table_error),
            Self::Composite(_) => Err(storage_error(StorageErrorKind::InvariantViolation)),
        }
    }

    pub(crate) fn read_range(
        &self,
        table: crate::journal::JournalTable,
        start_inclusive: &[u8],
        end_exclusive: &[u8],
        max_rows: usize,
    ) -> Result<Vec<riffdb_storage_api::CompositeRow>, StorageError> {
        self.read_range_to(table, start_inclusive, Some(end_exclusive), max_rows)
    }

    /// Overlay-aware forward scan whose upper bound may be open.
    ///
    /// ADR-0104 section 2 requires every operational scan of a table named by
    /// [`crate::journal::JournalTable`] to merge the captured checkpoint with
    /// the published overlay. `Deref` exposes the checkpoint root alone, so a
    /// caller that needs an open-ended page must use this method rather than
    /// iterating the dereferenced table.
    pub(crate) fn read_range_to(
        &self,
        table: crate::journal::JournalTable,
        start_inclusive: &[u8],
        end_exclusive: Option<&[u8]>,
        max_rows: usize,
    ) -> Result<Vec<riffdb_storage_api::CompositeRow>, StorageError> {
        if max_rows == 0 {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        if let Self::Composite(view) = self {
            let tombstones = view
                .overlay()
                .table_tombstone_count(table.composite())
                .max(riffdb_storage_api::MAX_COMPOSITE_OVERLAY_TRANSITIONS);
            return view
                .merge_bounded(
                    table.composite(),
                    start_inclusive,
                    end_exclusive,
                    max_rows,
                    max_rows.saturating_add(tombstones),
                )
                .map(|page| page.rows().to_vec());
        }
        self.cached_byte_table(table)?
            .range::<&[u8]>((
                std::ops::Bound::Included(start_inclusive),
                end_exclusive.map_or(std::ops::Bound::Unbounded, std::ops::Bound::Excluded),
            ))
            .map_err(precommit_storage_error)?
            .take(max_rows)
            .map(|row| {
                row.map(|(key, value)| {
                    (
                        key.value().to_vec().into_boxed_slice(),
                        value.value().to_vec().into_boxed_slice(),
                    )
                })
                .map_err(precommit_storage_error)
            })
            .collect()
    }

    pub(crate) fn read_range_reverse(
        &self,
        table: crate::journal::JournalTable,
        start_inclusive: &[u8],
        end_exclusive: &[u8],
        max_rows: usize,
    ) -> Result<Vec<riffdb_storage_api::CompositeRow>, StorageError> {
        if max_rows == 0 {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        if let Self::Composite(view) = self {
            let tombstones = view
                .overlay()
                .table_tombstone_count(table.composite())
                .max(riffdb_storage_api::MAX_COMPOSITE_OVERLAY_TRANSITIONS);
            return view
                .merge_bounded_reverse(
                    table.composite(),
                    start_inclusive,
                    Some(end_exclusive),
                    max_rows,
                    max_rows.saturating_add(tombstones),
                )
                .map(|page| page.rows().to_vec());
        }
        self.cached_byte_table(table)?
            .range::<&[u8]>((
                std::ops::Bound::Included(start_inclusive),
                std::ops::Bound::Excluded(end_exclusive),
            ))
            .map_err(precommit_storage_error)?
            .rev()
            .take(max_rows)
            .map(|row| {
                row.map(|(key, value)| {
                    (
                        key.value().to_vec().into_boxed_slice(),
                        value.value().to_vec().into_boxed_slice(),
                    )
                })
                .map_err(precommit_storage_error)
            })
            .collect()
    }

    pub(crate) fn application_frontier(&self) -> Result<Option<CommitSequence>, StorageError> {
        crate::reads::read_snapshot_head(self)
    }

    pub(crate) fn administration_frontier(
        &self,
    ) -> Result<Option<AdministrationSequence>, StorageError> {
        match self {
            Self::Current(transaction) => read_administration_tail(transaction),
            Self::Durable(transaction) => read_administration_tail(transaction),
            Self::Composite(view) => Ok(view.overlay().published_administration()),
        }
    }

    pub(crate) fn checkpoint_application_frontier(&self) -> Option<CommitSequence> {
        match self {
            Self::Composite(view) => view.overlay().checkpoint().application_frontier(),
            Self::Current(_) | Self::Durable(_) => self.application_frontier().ok().flatten(),
        }
    }
}

pub(crate) enum RedbIndexedReadLease {
    Direct { _lease: ExclusiveLease },
    DurableEpoch,
}

impl Deref for RedbReadAccess {
    type Target = ReadTransaction;

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Current(root) | Self::Durable(root) => root.transaction(),
            // Only non-overlay tables may use `Deref`. Every table named by
            // `JournalTable` must go through the explicit point/range methods.
            Self::Composite(view) => view.checkpoint_root().transaction(),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LayoutState {
    Empty,
    Initialized,
    InitializedWithoutValidatedPrefixEntityHeads,
}

/// Last observed redb repair progress in basis points (0..=10_000), for recovery telemetry.
static LAST_REPAIR_PROGRESS_BPS: AtomicU64 = AtomicU64::new(0);

/// Returns the last observed redb repair progress in basis points (0..=10_000).
#[must_use]
pub fn last_repair_progress_basis_points() -> u64 {
    LAST_REPAIR_PROGRESS_BPS.load(Ordering::Relaxed)
}

/// Databases whose storage-engine crash repair ran in an earlier open by this
/// process (the maintenance owner's target probe) rather than in the store's
/// own open. The next store open of that path consumes the entry and reports
/// the repair as its own, so startup evidence attributes the repair's cost to
/// the engine instead of reporting a repair-free open.
static ENGINE_REPAIRED_BY_PRIOR_OPEN: std::sync::Mutex<Vec<std::path::PathBuf>> =
    std::sync::Mutex::new(Vec::new());

/// Records that an engine open of `path` outside the store ran crash repair.
pub(crate) fn note_engine_repaired_by_prior_open(path: &Path) {
    if let Ok(mut paths) = ENGINE_REPAIRED_BY_PRIOR_OPEN.lock()
        && !paths.iter().any(|recorded| recorded == path)
    {
        paths.push(path.to_path_buf());
    }
}

fn take_engine_repaired_by_prior_open(path: &Path) -> bool {
    ENGINE_REPAIRED_BY_PRIOR_OPEN.lock().is_ok_and(|mut paths| {
        let before = paths.len();
        paths.retain(|recorded| recorded != path);
        paths.len() != before
    })
}

/// Sentinel for [`reset_last_repair_progress_for_tests`]: never produced by the
/// repair callback, so "changed from sentinel" proves the callback fired even
/// at 0% progress.
#[doc(hidden)]
pub const REPAIR_PROGRESS_SENTINEL: u64 = u64::MAX;

/// Resets the process-global repair observation to the sentinel so a test can
/// assert the callback fired for ITS open (the static is process-global and
/// otherwise indistinguishable from an earlier in-process repair).
#[doc(hidden)]
pub fn reset_last_repair_progress_for_tests() {
    LAST_REPAIR_PROGRESS_BPS.store(REPAIR_PROGRESS_SENTINEL, Ordering::Relaxed);
}

/// The default publication observer: a port that observes nothing.
pub(crate) fn default_changelog_port() -> Arc<dyn riffdb_storage_api::ChangelogPublicationPort> {
    Arc::new(riffdb_storage_api::NoChangelogPublicationPort)
}

pub(crate) fn format_preflight_storage_error(
    error: RedbDurableFormatPreflightError,
) -> StorageError {
    let kind = match error {
        RedbDurableFormatPreflightError::Marker(
            riffdb_storage_api::DurableFormatMarkerError::Malformed
            | riffdb_storage_api::DurableFormatMarkerError::ChecksumMismatch,
        ) => StorageErrorKind::CorruptData,
        RedbDurableFormatPreflightError::Marker(
            riffdb_storage_api::DurableFormatMarkerError::UnknownVersion
            | riffdb_storage_api::DurableFormatMarkerError::ManifestMismatch,
        ) => StorageErrorKind::IncompatibleFormat,
        // ADR-0399 decision 3: another release's store names its remedy, a
        // new database, or the newer release that wrote it (ADR-0401).
        RedbDurableFormatPreflightError::Unsupported(refusal) => {
            return refusal.storage_error();
        }
        RedbDurableFormatPreflightError::EarlierJournalEncoding => return legacy_journal_error(),
        // No release wrote this file: refused as incompatible with the new
        // database remedy, naming no retained identity (AFC-003).
        RedbDurableFormatPreflightError::NotAStore => {
            return StorageError::incompatible_format(
                riffdb_storage_api::FormatRemedy::CreateNewDatabase,
                riffdb_storage_api::FormatRefusalCause::NotAStore,
            );
        }
        RedbDurableFormatPreflightError::Unavailable
        | RedbDurableFormatPreflightError::AmbiguousInventory => StorageErrorKind::Unavailable,
    };
    storage_error(kind)
}

impl RedbStore {
    /// Opens an existing redb file or creates an empty redb container.
    ///
    /// Authoritative application writes use [`RedbCommitProfile::Standard`].
    /// Initialization and migration retain their independently hardened
    /// durability boundary.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        Self::open_inner(
            path.as_ref(),
            RedbCommitProfile::Standard,
            None,
            default_changelog_port(),
            None,
        )
    }

    /// Opens a database over simulated storage media: a redb engine backend
    /// plus the journal media instance that must serve the format preflight,
    /// marker publication, and every journal side-file operation of this
    /// handle — so a simulated open is fully simulated from the first
    /// filesystem touch (ADR-0113 Phase 1).
    ///
    /// Hidden test surface following the `open_with_test_controller`
    /// convention; production opens never construct media and remain
    /// byte-identical to the pre-seam behavior.
    #[doc(hidden)]
    pub fn open_with_storage_media(
        path: impl AsRef<Path>,
        media: RedbStorageMedia,
    ) -> Result<Self, StorageError> {
        Self::open_inner(
            path.as_ref(),
            RedbCommitProfile::Standard,
            None,
            default_changelog_port(),
            Some(media),
        )
    }

    /// Opens a database with an explicit process-wide application commit profile.
    pub fn open_with_commit_profile(
        path: impl AsRef<Path>,
        application_commit_profile: RedbCommitProfile,
    ) -> Result<Self, StorageError> {
        Self::open_inner(
            path.as_ref(),
            application_commit_profile,
            None,
            default_changelog_port(),
            None,
        )
    }

    /// Opens a database with a changelog publication observer installed.
    ///
    /// This is the single construction site for the ADR-0100 emitter binding:
    /// the port is fixed for the life of the handle, so no later caller can
    /// re-point the publication edge at a different observer.
    pub fn open_with_changelog_publication_port(
        path: impl AsRef<Path>,
        application_commit_profile: RedbCommitProfile,
        changelog_port: Arc<dyn riffdb_storage_api::ChangelogPublicationPort>,
    ) -> Result<Self, StorageError> {
        Self::open_inner(
            path.as_ref(),
            application_commit_profile,
            None,
            changelog_port,
            None,
        )
    }

    /// Opens a database with explicit application commit and journal extent
    /// profiles and the default changelog publication port.
    pub fn open_with_commit_and_extent_profile(
        path: impl AsRef<Path>,
        application_commit_profile: RedbCommitProfile,
        extent_profile: crate::journal::JournalExtentProfile,
    ) -> Result<Self, StorageError> {
        Self::open_with_extent_profile(
            path,
            application_commit_profile,
            extent_profile,
            default_changelog_port(),
        )
    }

    /// Opens a database with explicit application commit and journal extent profiles.
    pub fn open_with_extent_profile(
        path: impl AsRef<Path>,
        application_commit_profile: RedbCommitProfile,
        extent_profile: crate::journal::JournalExtentProfile,
        changelog_port: Arc<dyn riffdb_storage_api::ChangelogPublicationPort>,
    ) -> Result<Self, StorageError> {
        Self::open_inner_with_extent_profile(
            path.as_ref(),
            application_commit_profile,
            extent_profile,
            None,
            changelog_port,
            None,
            engine_open::EngineRepairPolicy::Recover,
        )
    }

    /// Opens a closed database for offline maintenance bound only to its path
    /// (retention, compaction) in the extent profile its active extent
    /// records, the profile its daemon last ran under, or Standard when it
    /// records none. Opening in another profile would restamp the active
    /// extent's capacity.
    pub(crate) fn open_offline_in_recorded_profile(path: &Path) -> Result<Self, StorageError> {
        let profile = crate::journal::recorded_extent_profile_with_media(
            &crate::media::RealJournalMedia,
            path,
        )
        .map_err(recovery_journal_error)?
        .unwrap_or_default();
        Self::open_with_commit_and_extent_profile(path, RedbCommitProfile::Standard, profile)
    }

    /// Returns the configured journal extent profile for this handle.
    #[must_use]
    pub fn extent_profile(&self) -> crate::journal::JournalExtentProfile {
        self.shared.extent_profile
    }

    /// Opens a database with one closed process-test failpoint controller.
    #[doc(hidden)]
    pub fn open_with_test_controller(
        path: impl AsRef<Path>,
        controller: RedbTestController,
    ) -> Result<Self, StorageError> {
        Self::open_inner(
            path.as_ref(),
            RedbCommitProfile::Standard,
            Some(controller),
            default_changelog_port(),
            None,
        )
    }

    /// Opens a database with one explicit profile and process-test controller.
    #[doc(hidden)]
    pub fn open_with_test_controller_and_commit_profile(
        path: impl AsRef<Path>,
        application_commit_profile: RedbCommitProfile,
        controller: RedbTestController,
    ) -> Result<Self, StorageError> {
        Self::open_inner(
            path.as_ref(),
            application_commit_profile,
            Some(controller),
            default_changelog_port(),
            None,
        )
    }

    /// Opens with the production V3 observer and the existing process-test hooks.
    #[doc(hidden)]
    pub fn open_with_test_controller_and_changelog_publication_port(
        path: impl AsRef<Path>,
        application_commit_profile: RedbCommitProfile,
        controller: RedbTestController,
        changelog_port: Arc<dyn riffdb_storage_api::ChangelogPublicationPort>,
    ) -> Result<Self, StorageError> {
        Self::open_inner(
            path.as_ref(),
            application_commit_profile,
            Some(controller),
            changelog_port,
            None,
        )
    }

    /// Opens an existing database over the real redb file backend with the
    /// closed external-kill barrier installed.
    ///
    /// This fixture-only seam delegates every operation to redb's real
    /// `FileBackend`. With a hardened two-phase command commit, the controller
    /// arms immediately before `WriteTransaction::commit`. The backend lets
    /// the first following `sync_data` durably synchronize redb's secondary
    /// slot, then blocks the second sync after the primary-header write. This
    /// is a first-party process-kill oracle, not simulated storage.
    #[cfg(feature = "test-fixtures")]
    #[doc(hidden)]
    pub fn open_with_external_kill_barrier(
        path: impl AsRef<Path>,
        application_commit_profile: RedbCommitProfile,
        controller: RedbTestController,
    ) -> Result<Self, StorageError> {
        let path = path.as_ref();
        let format_preflight =
            preflight_durable_format_path(path).map_err(format_preflight_storage_error)?;
        if format_preflight != RedbDurableFormatPreflight::OpenCurrent {
            return Err(storage_error(StorageErrorKind::IncompatibleFormat));
        }
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        let inner = redb::backends::FileBackend::new(file).map_err(database_error)?;
        let backend = ExternalKillBarrierFileBackend {
            inner,
            controller: controller.clone(),
        };
        Self::open_after_format_preflight(
            OpenMode::Source,
            path,
            application_commit_profile,
            Some(controller),
            default_changelog_port(),
            None,
            Some(Box::new(backend)),
            Arc::new(RealJournalMedia),
        )
    }

    fn open_inner(
        path: &Path,
        application_commit_profile: RedbCommitProfile,
        test_controller: Option<RedbTestController>,
        changelog_port: Arc<dyn riffdb_storage_api::ChangelogPublicationPort>,
        media: Option<RedbStorageMedia>,
    ) -> Result<Self, StorageError> {
        Self::open_inner_with_repair_policy(
            path,
            application_commit_profile,
            test_controller,
            changelog_port,
            media,
            engine_open::EngineRepairPolicy::Recover,
        )
    }

    pub(crate) fn open_private_stage_authorization(
        path: &Path,
        application_commit_profile: RedbCommitProfile,
        changelog_port: Arc<dyn riffdb_storage_api::ChangelogPublicationPort>,
    ) -> Result<Self, StorageError> {
        Self::open_inner_with_repair_policy(
            path,
            application_commit_profile,
            None,
            changelog_port,
            None,
            engine_open::EngineRepairPolicy::Refuse,
        )
    }

    fn open_inner_with_repair_policy(
        path: &Path,
        application_commit_profile: RedbCommitProfile,
        test_controller: Option<RedbTestController>,
        changelog_port: Arc<dyn riffdb_storage_api::ChangelogPublicationPort>,
        media: Option<RedbStorageMedia>,
        repair_policy: engine_open::EngineRepairPolicy,
    ) -> Result<Self, StorageError> {
        Self::open_inner_with_extent_profile(
            path,
            application_commit_profile,
            crate::journal::JournalExtentProfile::Standard,
            test_controller,
            changelog_port,
            media,
            repair_policy,
        )
    }

    fn open_inner_with_extent_profile(
        path: &Path,
        application_commit_profile: RedbCommitProfile,
        extent_profile: crate::journal::JournalExtentProfile,
        test_controller: Option<RedbTestController>,
        changelog_port: Arc<dyn riffdb_storage_api::ChangelogPublicationPort>,
        media: Option<RedbStorageMedia>,
        repair_policy: engine_open::EngineRepairPolicy,
    ) -> Result<Self, StorageError> {
        configured_source_open::open_with_repair_policy_and_extent_profile(
            path,
            application_commit_profile,
            extent_profile,
            test_controller,
            changelog_port,
            media,
            repair_policy,
            None,
        )
    }

    fn open_derived_database(path: &Path, memory: bool) -> Result<Database, StorageError> {
        let mut sidecar_builder = Builder::new();
        let sidecar_cache = REDB_CACHE_SIZE_BYTES;
        sidecar_builder.set_cache_size(sidecar_cache);
        let database = if memory {
            sidecar_builder.create_with_backend(redb::backends::InMemoryBackend::new())
        } else {
            sidecar_builder.create(derived_store_path(path))
        }
        .map_err(database_error)?;
        let sidecar = database.begin_write().map_err(transaction_error)?;
        drop(sidecar.open_table(PROJECTION_STATE).map_err(table_error)?);
        drop(
            sidecar
                .open_table(PROJECTION_FRONTIER)
                .map_err(table_error)?,
        );
        drop(
            sidecar
                .open_table(PROJECTION_APPLIED)
                .map_err(table_error)?,
        );
        drop(
            sidecar
                .open_table(COLUMNAR_PROJECTION_CONTROLS)
                .map_err(table_error)?,
        );
        sidecar.commit().map_err(commit_error)?;
        Ok(database)
    }

    /// Reconciles the redb checkpoint with a complete bounded durability
    /// journal before any startup validation or operational handle can exist.
    fn recover_durability_journal(&self) -> Result<(), StorageError> {
        let transaction = self
            .shared
            .database
            .begin_read()
            .map_err(transaction_error)?;
        if classify_read_layout(&transaction)? == LayoutState::Empty {
            for journal in [
                crate::journal::journal_path(&self.shared.path),
                crate::journal::checkpoint_journal_path(&self.shared.path),
                crate::journal::spare_journal_path(&self.shared.path),
            ] {
                match self.shared.journal_media.try_exists(&journal) {
                    Ok(false) => {}
                    Ok(true) => return Err(storage_error(StorageErrorKind::CorruptData)),
                    Err(_) => return Err(storage_error(StorageErrorKind::Unavailable)),
                }
            }
            return Ok(());
        }
        let database_id = read_identity_from_read_transaction_for_recovery(&transaction)?;
        drop(transaction);
        self.shared.register_history_resolver(database_id);
        let media = self.shared.journal_media.as_ref();
        let checkpoint = crate::journal::checkpoint_journal_path(&self.shared.path);
        if media
            .try_exists(&checkpoint)
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
        {
            crate::journal::recover_journal_path_with_media(
                media,
                &self.shared.database,
                &checkpoint,
                database_id,
            )
            .map_err(recovery_journal_error)?;
            // Its frames are materialized and back history stubs (ADR-0263),
            // so the extent is sealed and retained, never removed. Any earlier
            // seal a crash interrupted finishes first.
            crate::journal::seal_extent_with_media(media, &self.shared.path, database_id)
                .map_err(recovery_journal_error)?;
            let sealing = crate::journal::sealing_journal_path(&self.shared.path);
            media
                .rename(&checkpoint, &sealing)
                .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
            crate::journal::sync_parent_directory_with_media(media, &sealing)
                .map_err(journal_io_error)?;
        }
        // A crash between retiring the active extent and creating its successor
        // leaves only the sealing name; the successor continues after it.
        let extent_data_bytes = self.shared.extent_profile.extent_data_bytes();
        crate::journal::recreate_missing_active_with_media_and_capacity(
            media,
            &self.shared.path,
            extent_data_bytes,
        )
        .map_err(recovery_journal_error)?;
        crate::journal::recover_journal_with_media(
            media,
            &self.shared.database,
            &self.shared.path,
            database_id,
        )
        .map_err(recovery_journal_error)?;
        // An extent written before ADR-0263 raised the ceilings keeps its legacy
        // capacity until here, where its recovered suffix is empty.
        crate::journal::normalize_active_capacity_with_media_to(
            media,
            &self.shared.path,
            database_id,
            extent_data_bytes,
        )
        .map_err(recovery_journal_error)?;

        // An extent whose checkpoint installed before a crash may still wait
        // at the sealing name; its frames are materialized, so sealing it is
        // all that remains (ADR-0263). A half-prepared spare is scratch.
        crate::journal::seal_extent_with_media(media, &self.shared.path, database_id)
            .map_err(recovery_journal_error)?;
        let recycled = crate::journal::recycled_journal_path(&self.shared.path);
        match media.remove_file(&recycled) {
            Ok(()) => crate::journal::sync_parent_directory_with_media(media, &recycled)
                .map_err(journal_io_error)?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return Err(storage_error(StorageErrorKind::Unavailable)),
        }
        let preparing = crate::journal::preparing_spare_journal_path(&self.shared.path);
        match media.remove_file(&preparing) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return Err(storage_error(StorageErrorKind::Unavailable)),
        }

        // The spare extent is never authoritative: it is only a preallocated
        // destination for the next active generation. Recovery first proves
        // the redb checkpoint plus checkpoint/active suffix chain, then may
        // discard any scratch name left by a crash between rotation renames.
        let spare = crate::journal::spare_journal_path(&self.shared.path);
        match media.remove_file(&spare) {
            Ok(()) => crate::journal::sync_parent_directory_with_media(media, &spare)
                .map_err(journal_io_error),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(_) => Err(storage_error(StorageErrorKind::Unavailable)),
        }
    }

    /// Loads and semantically verifies the retention watermark once per open
    /// handle; an undecodable watermark record refuses the open (fail closed
    /// — no read or validation path accepts one anyway).
    fn cache_verified_retention_watermark(&self) -> Result<(), StorageError> {
        let transaction = self
            .shared
            .database
            .begin_read()
            .map_err(transaction_error)?;
        // A pre-initialization database has no META table yet: watermark 0.
        let sequence = match transaction.open_table(crate::layout::META) {
            Err(redb::TableError::TableDoesNotExist(_)) => 0,
            Err(error) => return Err(crate::error::table_error(error)),
            Ok(_) => crate::retention::load_watermark(&transaction)?
                .map(|watermark| watermark.watermark_sequence())
                .unwrap_or(0),
        };
        self.shared
            .retention_watermark
            .store(sequence, Ordering::Release);
        Ok(())
    }

    /// Admits only this release's storage format and record registry. Before
    /// 1.0 no registry is migrated at open (`ADR-0399` decision 1): any other
    /// format or registry is the typed incompatible-format refusal, and
    /// nothing is written.
    fn ensure_current_storage_format(&self) -> Result<(), StorageError> {
        let transaction = self
            .shared
            .database
            .begin_read()
            .map_err(transaction_error)?;
        let layout = classify_read_layout(&transaction)?;
        if layout == LayoutState::Empty {
            return Ok(());
        }
        let metadata = transaction.open_table(META).map_err(table_error)?;
        let encoded_format = metadata
            .get(META_FORMAT_VERSION)
            .map_err(precommit_storage_error)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        // The marker pair already matched this release, and no release writes
        // another storage format or record registry under these markers: a
        // mismatch here is corruption, not another release's format (whose
        // typed refusal the marker preflight owns, `AFC-003`).
        let format = *decode_storage_format_version_v1(encoded_format.value())
            .map_err(crate::error::codec_error)?
            .value();
        if format != StorageFormatVersion::V2 {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        let registry = metadata
            .get(META_RECORD_REGISTRY)
            .map_err(precommit_storage_error)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        let observed =
            decode_record_registry_digest(registry.value()).map_err(crate::error::codec_error)?;
        if observed.value() != &riffdb_storage_api::proto_codec::current_record_registry_digest() {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        // A current store holds the export ledger table; its absence is
        // corruption, never an installation.
        if export_ledger::needs_installation(&transaction, false)? {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        drop(registry);
        drop(encoded_format);
        drop(metadata);
        drop(transaction);

        // ADR-0192 keeps tag 65 only as a bounded structural predecessor.
        // Its decoded values are discarded and never participate in common
        // control, selection, retention, health, or path resolution.
        validate_inert_legacy_vector_controls(&self.shared)?;

        // This additive proof table reuses the already-frozen entity-chain-head
        // encoding, so installing it does not rotate the record registry.
        if layout == LayoutState::InitializedWithoutValidatedPrefixEntityHeads {
            install_validated_prefix_entity_heads_table(&self.shared)?;
        }
        Ok(())
    }

    pub(crate) fn acquire_mutation_lease(&self) -> Result<ExclusiveLease, StorageError> {
        self.shared.mutation_gate.acquire()
    }

    pub(crate) fn ensure_writable(&self) -> Result<(), StorageError> {
        if !self.shared.open_mode.is_source() {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        if self.shared.write_fenced.load(Ordering::Acquire) {
            return Err(self.shared.fenced_write_refusal());
        }
        Ok(())
    }

    pub(crate) fn fence_writes(&self, cause: Option<StorageCapacityRefusal>) {
        self.shared.fence_writes(cause);
    }

    /// Compatibility checkpoint writer retained for existing callers.
    ///
    /// Production shutdown has no caller for this API. It retains its existing
    /// semantics for compatibility and explicit falsifiability, but must not be
    /// composed into runtime close.
    #[doc(hidden)]
    pub fn write_validated_prefix_checkpoint(&self) -> Result<bool, StorageError> {
        let _lease = self.acquire_mutation_lease()?;
        self.ensure_writable()?;
        if !self.shared.startup_validation_clean() {
            return Ok(false);
        }
        if let Err(error) = self
            .shared
            .checkpoint_published_journal_suffix_for_barrier()
        {
            self.shared.note_checkpoint_write_failure();
            return Err(error);
        }
        let transaction = self
            .shared
            .database
            .begin_read()
            .map_err(transaction_error)?;
        let retained = crate::startup::read_retained_metadata_pub(&transaction)?;
        drop(transaction);
        match crate::validated_prefix::write_validated_prefix_checkpoint(
            &self.shared,
            &retained,
            crate::validated_prefix::CheckpointPurpose::TestFixture,
        ) {
            Ok(()) => Ok(true),
            Err(error) => {
                // ADR-0019 A1: count the lost fast path; callers decide fatality.
                self.shared.note_checkpoint_write_failure();
                Err(error)
            }
        }
    }

    /// Performs the one storage-owned graceful-close sequence from the journal
    /// barrier through immutable checkpoint classification and final CLEAN.
    #[doc(hidden)]
    #[must_use]
    pub fn complete_graceful_close(&self) -> crate::GracefulCheckpointCloseReceiptV1 {
        let started = Instant::now();
        if self.ensure_writable().is_err() {
            self.shared.note_clean_close_write_failure();
            return crate::GracefulCheckpointCloseReceiptV1::barrier_failed([
                saturating_elapsed_microseconds(started),
                0,
                0,
            ]);
        }
        if !self.shared.source_close_eligible() {
            self.shared.note_clean_close_write_failure();
            return crate::GracefulCheckpointCloseReceiptV1::classification_failed([
                saturating_elapsed_microseconds(started),
                0,
                0,
            ]);
        }
        let closed = match self.shared.drain_locator_builders_before_close(started) {
            Ok(closed) => closed,
            Err(_) => {
                self.shared.note_clean_close_write_failure();
                return crate::GracefulCheckpointCloseReceiptV1::barrier_failed([
                    saturating_elapsed_microseconds(started),
                    0,
                    0,
                ]);
            }
        };
        let drain_us = saturating_elapsed_microseconds(started);
        let Ok(_lease) = self.acquire_mutation_lease() else {
            self.shared.note_clean_close_write_failure();
            return crate::GracefulCheckpointCloseReceiptV1::barrier_failed([
                saturating_elapsed_microseconds(started),
                0,
                0,
            ]);
        };
        if self.ensure_writable().is_err() || closed.verify_under_mutation_lease().is_err() {
            self.shared.note_clean_close_write_failure();
            return crate::GracefulCheckpointCloseReceiptV1::barrier_failed([
                saturating_elapsed_microseconds(started),
                0,
                0,
            ]);
        }
        let receipt = self
            .shared
            .complete_graceful_close_under_locator_drain(&closed)
            .with_prior_barrier_elapsed(drain_us);
        if receipt.lifecycle() != crate::GracefulLifecycleOutcomeV1::CleanCommitted {
            self.shared.note_clean_close_write_failure();
        }
        receipt
    }

    /// Compatibility entry point for storage-level lifecycle tests.
    ///
    /// Production shutdown uses [`Self::complete_graceful_close`] so it retains
    /// the closed receipt even when CLEAN is not known committed.
    pub fn write_clean_close_lifecycle(&self) -> Result<(), StorageError> {
        match self.complete_graceful_close().lifecycle() {
            crate::GracefulLifecycleOutcomeV1::CleanCommitted => Ok(()),
            crate::GracefulLifecycleOutcomeV1::CleanUnknown => Err(StorageError::new(
                StorageErrorKind::CommitStatusUnknown,
                None,
            )),
            crate::GracefulLifecycleOutcomeV1::CleanNotAttempted
            | crate::GracefulLifecycleOutcomeV1::CleanFailed => {
                Err(StorageError::new(StorageErrorKind::Unavailable, None))
            }
        }
    }

    /// Failed checkpoint writes after clean validation (non-fatal; counted).
    #[doc(hidden)]
    #[must_use]
    pub fn checkpoint_write_failures(&self) -> u64 {
        self.shared.checkpoint_write_failures()
    }

    /// Failed clean-close certificate writes on this handle (non-fatal; counted).
    #[doc(hidden)]
    #[must_use]
    pub fn clean_close_write_failures(&self) -> u64 {
        self.shared.clean_close_write_failures()
    }

    /// Per-reason counts of declined ADR-0157 bounded startups on this handle.
    #[doc(hidden)]
    #[must_use]
    pub fn clean_close_decline_counts(&self) -> [(&'static str, u64); 8] {
        self.shared.clean_close_decline_counts()
    }

    /// Per-reason counts of ignored validated-prefix checkpoints on this handle.
    #[doc(hidden)]
    #[must_use]
    pub fn checkpoint_ignore_counts(&self) -> [(&'static str, u64); 10] {
        self.shared.checkpoint_ignore_counts()
    }

    /// History rows iterated to compute checkpoint counts on this handle.
    #[doc(hidden)]
    #[must_use]
    pub fn checkpoint_count_rows_walked(&self) -> u64 {
        self.shared.checkpoint_count_rows_walked()
    }

    #[cfg(test)]
    pub(crate) fn reopen_for_test(&self) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

pub(crate) fn validate_inert_legacy_vector_controls(
    shared: &SharedRedb,
) -> Result<(), StorageError> {
    const MAX_LEGACY_VECTOR_CONTROLS: u64 = 4_096;

    let transaction = shared.database.begin_read().map_err(transaction_error)?;
    let table = transaction
        .open_table(VECTOR_PROJECTION_CONTROLS)
        .map_err(table_error)?;
    if table.len().map_err(precommit_storage_error)? > MAX_LEGACY_VECTOR_CONTROLS {
        return Err(storage_error(StorageErrorKind::LimitExceeded));
    }
    for row in table.iter().map_err(precommit_storage_error)? {
        let (key, value) = row.map_err(precommit_storage_error)?;
        let source = crate::keys::decode_vector_projection_control_key(key.value())
            .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
        let control = riffdb_storage_api::decode_vector_projection_control_v1(value.value())
            .map_err(crate::error::codec_error)?;
        if control.value().source() != &source {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
    }
    Ok(())
}

fn install_validated_prefix_entity_heads_table(shared: &SharedRedb) -> Result<(), StorageError> {
    let mut transaction = shared.database.begin_write().map_err(transaction_error)?;
    transaction
        .set_durability(Durability::Immediate)
        .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
    drop(
        transaction
            .open_table(VALIDATED_PREFIX_ENTITY_HEADS)
            .map_err(table_error)?,
    );
    shared.commit_durable(transaction)
}

impl RedbDormantPorts {
    /// Consumes dormant ports after the caller has matched the separate
    /// catalog-owned startup proof.
    ///
    /// Server composition owns the catalog proof join. A pending V3 migration
    /// retains the structural session's lease across that join and through the
    /// atomic activation, DIRTY transition, and operational handoff.
    pub fn into_operational_after_catalog_validation(
        self,
    ) -> Result<RedbOperationalPorts, StorageError> {
        if !self.shared.open_mode.is_source() {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        activate_operational_ports(self.shared)
    }
}

impl RedbStore {
    /// Proves the ADR-0085 Amendment 4 precondition before offline retention
    /// is allowed to open its first write transaction.
    pub(crate) fn prepare_offline_retention(
        &self,
    ) -> Result<RedbOfflineRetentionPreparation<'_>, StorageError> {
        let transaction = self
            .shared
            .database
            .begin_read()
            .map_err(transaction_error)?;
        let database_id = read_identity_from_read_transaction(&transaction)?;
        let application_frontier = read_commit_tail(&transaction)?;
        let administration_frontier = read_administration_tail(&transaction)?;
        // Offline maintenance has no preceding operational startup session.
        // Validate the retained V3 source chain before granting its first write.
        if crate::changelog_v3_journal::has_recovery_roots(&transaction)? {
            crate::changelog_v3_roots::validate_retained_history(&transaction)?
                .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        }
        drop(transaction);
        let journal = crate::journal::verify_retention_journal_rebase_with_media(
            self.shared.journal_media.as_ref(),
            &self.shared.path,
            database_id,
            application_frontier,
            administration_frontier,
        )
        .map_err(recovery_journal_error)?;
        Ok(RedbOfflineRetentionPreparation {
            database: &self.shared.database,
            _journal: journal,
        })
    }

    /// Releases ports only to the crate-private migration-stage recovery gate.
    pub(crate) fn into_contract_migration_ports(
        self,
    ) -> Result<RedbOperationalPorts, StorageError> {
        activate_operational_ports(self.shared)
    }
}

fn activate_operational_ports(
    shared: Arc<SharedRedb>,
) -> Result<RedbOperationalPorts, StorageError> {
    if !shared.open_mode.is_source() {
        return Err(storage_error(StorageErrorKind::InvariantViolation));
    }
    {
        let read = shared.database.begin_read().map_err(transaction_error)?;
        // Operational reads, required audit and existing replication drain also
        // serve a fenced source. Consult its checked admission before handoff;
        // the coordinator independently seeds command/control refusal from it,
        // and physical receipt admission prevents authoritative write bypasses.
        // The declared catalog selects through the dispatch owner (ADR-0384
        // decision 3): catalogs V2 and V3 carry primary admission.
        if let Some(history) = crate::changelog_v3_roots::read_checkpoint_roots(&read)?
            && crate::catalog_dispatch::requires_primary_admission(
                history.lineage().catalog_digest(),
            )?
        {
            crate::primary_admission_roots::read_source_admission(&read)?;
        }
    }
    if shared.bounded_startup.load(Ordering::Acquire) {
        let state = shared
            .transient_indexes
            .read()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        if !matches!(*state, TransientIndexState::Dormant) {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        drop(state);
        // Preserve bounded readiness: population work belongs to the admitted
        // background owner of this exact captured source, never this handoff.
        let access = shared.begin_composite_operational_read()?;
        let mut empty = true;
        for table in [
            JournalTable::Commits,
            JournalTable::EventRoutes,
            JournalTable::Outbox,
            JournalTable::OutboxStatus,
        ] {
            if access
                .visit_next_locator_row(table, None, |_, _| Ok(()))?
                .is_some()
            {
                empty = false;
                break;
            }
        }
        if empty {
            // Four borrowed first-row probes prove exact empty membership.
            // No operational port has escaped this handoff; an activation lease
            // may already be held, so do not reacquire the mutation gate here.
            let indexes = TransientIndexes::try_empty_with_owner(
                access.locator_capability().construction_owner()?,
                LocatorAllocationClass::Ordinary,
            )?;
            access
                .locator_capability()
                .install_generation(indexes.locator_generation()?)?;
            let mut state = shared
                .transient_indexes
                .write()
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
            if !matches!(*state, TransientIndexState::Dormant) {
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
            *state = TransientIndexState::Ready(indexes);
            drop(state);
        } else {
            #[cfg(feature = "test-fixtures")]
            let force_background_builder = shared
                .test_controller
                .as_ref()
                .is_some_and(crate::hooks::RedbTestController::is_locator_builder_test_point_armed);
            #[cfg(not(feature = "test-fixtures"))]
            let force_background_builder = false;
            if force_background_builder
                || !crate::locator_snapshot::try_complete_startup_from_snapshot(&shared, &access)?
            {
                crate::locator_builder::start_locator_builder(access, Some(Arc::clone(&shared)))?;
            }
        }
        return Ok(RedbOperationalPorts { shared });
    }
    // Startup control can already own a composite suffix. Construct against
    // that exact source and complete its admitted owner: rebuilding the raw
    // engine and replacing only its capability would leave the operational
    // composite owner pending, or attach evidence for a different command set.
    let access = shared.begin_composite_operational_read()?;
    let capability = access.locator_capability();
    let (indexes, commit_rows) = TransientIndexes::rebuild_from_access_with_owner(
        &access,
        capability.construction_owner()?,
        LocatorAllocationClass::Ordinary,
        || false,
    )?;
    let generation = indexes.locator_generation()?;
    generation.validate_source(&access)?;
    capability.install_generation(generation)?;
    // Preserve a complete raw-root capability when this is the captured
    // physical source. A composite generation cannot authorize a potentially
    // different checkpoint root. Existing startup exclusion protects both
    // this installation and the ancillary state handoff; do not reacquire it.
    if matches!(
        &access,
        RedbReadAccess::Current(_) | RedbReadAccess::Durable(_)
    ) {
        let epoch = shared.stable_durable_root_version()?;
        *shared
            .durable_locator_capability
            .write()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))? =
            Some((epoch, capability.clone()));
    }
    shared.note_transient_index_rebuild(commit_rows);
    let mut state = shared
        .transient_indexes
        .write()
        .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
    if !matches!(*state, TransientIndexState::Dormant) {
        return Err(storage_error(StorageErrorKind::InvariantViolation));
    }
    *state = TransientIndexState::Ready(indexes);
    drop(state);
    crate::locator_snapshot::persist_for_shared(&shared);
    Ok(RedbOperationalPorts { shared })
}

impl RedbOperationalPorts {
    /// The server's drain of this store's bounded evidence outlet
    /// (`ADR-0407` decision 2). It only takes samples out.
    #[must_use]
    pub fn storage_evidence_drain(&self) -> crate::StorageEvidenceDrain {
        crate::StorageEvidenceDrain(Arc::clone(&self.shared.evidence))
    }

    /// Captures the complete published durable view for authorized replication
    /// composition. This releases only a read capability, never the writer.
    pub fn published_changelog_snapshot_v3(
        &self,
    ) -> Result<Arc<dyn riffdb_storage_api::PublishedDurableSnapshot>, StorageError> {
        Ok(Arc::new(crate::changelog::RedbPublishedSnapshot::new(
            self.shared.begin_composite_operational_read()?,
        )))
    }

    /// True when this handle reached readiness through the ADR-0182 bounded
    /// dirty startup and intentionally left population caches cold.
    #[doc(hidden)]
    pub fn bounded_startup(&self) -> bool {
        self.shared.bounded_startup.load(Ordering::Acquire)
    }

    /// Follower mode refuses every outbox and event-consumer transition
    /// `Unavailable`: a follower applies them only as replicated history
    /// through its one applier (`ADR-0418` decision 7, REP-002).
    pub(crate) fn refuse_transition_on_follower(&self) -> Result<(), StorageError> {
        if self.shared.is_follower_mode() {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        Ok(())
    }

    pub(crate) fn standard_writer_journal_enabled(&self) -> bool {
        self.shared.application_commit_profile == RedbCommitProfile::Standard
    }

    pub(crate) fn note_fresh_locator_history_fallback_scan(&self, rows: u64) {
        self.shared.note_fresh_locator_history_fallback_scan(rows);
    }

    pub(crate) fn command_derived_frontier(&self) -> Result<Option<CommitSequence>, StorageError> {
        let state = self
            .shared
            .transient_indexes
            .read()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        match &*state {
            TransientIndexState::Ready(indexes) => indexes
                .command_segment_coverage()
                .ok_or_else(|| storage_error(StorageErrorKind::Unavailable)),
            TransientIndexState::Dormant => Ok(None),
            TransientIndexState::Invalid => Err(storage_error(StorageErrorKind::Unavailable)),
        }
    }

    /// Populates the command-derived index before an administration-audit read.
    ///
    /// A command-owned administration audit member is durable only inside its
    /// command segment: no locator row is written into `AUDIT` for it, so the
    /// command-derived transient index is its only lookup structure. Clean-close
    /// fast startup (ADR-0156 section 5) deliberately leaves that index cold,
    /// and a cold index answers "no record" — which the administration read path
    /// cannot distinguish from a durably absent record, because it pairs the
    /// index against the physical row and treats absence on both sides as
    /// corruption. Leaving the index cold therefore reports an intact database
    /// as corrupt.
    ///
    /// WP-704 requires every integrity fact skipped at clean startup to move
    /// onto the operational path that first uses it, so the first such read
    /// populates the index here — the same deferred population that
    /// `pending_outbox_page` and `partition_event_route_page` already perform.
    /// This narrows what the read path accepts rather than widening it: a
    /// sequence still absent from a populated index remains a corruption
    /// incident, and `Invalid` still fails closed.
    fn ensure_command_audit_index(&self) -> Result<(), StorageError> {
        self.shared.ensure_transient_indexes_ready()
    }

    /// Exclusive-gate tickets ever issued on this database.
    ///
    /// Lets a test prove an operation answered without taking the mutation
    /// gate: `begin_write` and `acquire_indexed_read_lease` each take one
    /// ticket, `begin_read` takes none.
    #[cfg(test)]
    pub(crate) fn mutation_gate_tickets(&self) -> u128 {
        self.shared.mutation_gate.tickets_issued()
    }

    /// Compatibility checkpoint writer retained for existing callers.
    ///
    /// Gated exactly like the startup write: returns `Ok(false)` without
    /// writing unless this database's startup validation completed with zero
    /// structural findings of any scope.
    #[doc(hidden)]
    pub fn write_validated_prefix_checkpoint(&self) -> Result<bool, StorageError> {
        RedbStore {
            shared: Arc::clone(&self.shared),
        }
        .write_validated_prefix_checkpoint()
    }

    /// Writes the final private clean-close lifecycle certificate.
    pub fn write_clean_close_lifecycle(&self) -> Result<(), StorageError> {
        RedbStore {
            shared: Arc::clone(&self.shared),
        }
        .write_clean_close_lifecycle()
    }

    /// Performs the bounded graceful-close sequence and returns only closed,
    /// redaction-safe process evidence.
    #[doc(hidden)]
    #[must_use]
    pub fn complete_graceful_close(&self) -> crate::GracefulCheckpointCloseReceiptV1 {
        RedbStore {
            shared: Arc::clone(&self.shared),
        }
        .complete_graceful_close()
    }

    /// Failed checkpoint writes after clean validation (non-fatal; counted).
    #[doc(hidden)]
    #[must_use]
    pub fn checkpoint_write_failures(&self) -> u64 {
        self.shared.checkpoint_write_failures()
    }

    /// Failed clean-close certificate writes on this database (non-fatal; counted).
    #[doc(hidden)]
    #[must_use]
    pub fn clean_close_write_failures(&self) -> u64 {
        self.shared.clean_close_write_failures()
    }

    /// Per-reason counts of declined ADR-0157 bounded startups on this database.
    ///
    /// Nonzero at exactly one index after an open that took the complete
    /// validation pass, naming which precondition closed the bounded gate.
    #[doc(hidden)]
    #[must_use]
    pub fn clean_close_decline_counts(&self) -> [(&'static str, u64); 8] {
        self.shared.clean_close_decline_counts()
    }

    /// True only when bounded startup PROVED no in-flight `Delivering` outbox
    /// entry exists at the startup snapshot.
    ///
    /// Callers may skip outbox normalization on the readiness path only on this
    /// proof. It is false on the complete path and false whenever the bounded
    /// probe could not decide, so ignorance never reads as proof.
    #[doc(hidden)]
    #[must_use]
    pub fn outbox_delivering_proven_absent(&self) -> bool {
        self.shared.outbox_delivering_proven_absent()
    }

    /// Synchronous population-index rebuilds performed on startup/read paths.
    ///
    /// Expected to be zero for the whole life of a handle that reached
    /// readiness through bounded clean-close startup. A nonzero value means the
    /// bounded path's saving was given back by a later derived read. Admitted
    /// background locator construction is independent and is not counted here.
    #[doc(hidden)]
    #[must_use]
    pub fn transient_index_rebuilds(&self) -> u64 {
        self.shared.transient_index_rebuilds()
    }

    /// `COMMITS` rows walked by those synchronous population-index rebuilds.
    /// Admitted background locator construction is not counted here.
    #[doc(hidden)]
    #[must_use]
    pub fn transient_index_commit_rows(&self) -> u64 {
        self.shared.transient_index_commit_rows()
    }

    /// Per-reason counts of ignored validated-prefix checkpoints on this database.
    #[doc(hidden)]
    #[must_use]
    pub fn checkpoint_ignore_counts(&self) -> [(&'static str, u64); 10] {
        self.shared.checkpoint_ignore_counts()
    }

    /// History rows iterated to compute checkpoint counts on this database.
    ///
    /// Stays zero across a whole process, including the graceful-shutdown write:
    /// checkpoint counts come from table metadata, never from a history pass.
    #[doc(hidden)]
    #[must_use]
    pub fn checkpoint_count_rows_walked(&self) -> u64 {
        self.shared.checkpoint_count_rows_walked()
    }

    /// Terminal `ExecutionFailed` rows counted on this database since open.
    #[doc(hidden)]
    #[must_use]
    pub fn terminal_execution_failure_rows(&self) -> u64 {
        self.shared.terminal_execution_failure_rows()
    }

    /// Returns a cloneable pure-read handle over the same activated database.
    ///
    /// Mutation exclusion is the exclusive mutation gate, not handle uniqueness.
    /// The shared handle implements only `&self` storage ports.
    #[must_use]
    pub fn shared_ports(&self) -> crate::shared_ports::RedbSharedPorts {
        crate::shared_ports::RedbSharedPorts::new(Arc::clone(&self.shared))
    }

    pub(crate) fn begin_read(&self) -> Result<RedbReadAccess, StorageError> {
        self.shared.begin_operational_read()
    }

    pub(crate) fn begin_composite_read(&self) -> Result<RedbReadAccess, StorageError> {
        self.shared.begin_composite_operational_read()
    }

    /// Read transaction over the derived-state sidecar. The primary writer does
    /// not wait for this transaction. A missing sidecar is an empty read, not a
    /// create, so a read-only mount does not grow a sibling file.
    pub(crate) fn begin_derived_read(
        &self,
    ) -> Result<crate::derived::DerivedReadAccess, StorageError> {
        let engine = match self.shared.derived.get() {
            Some(engine) => engine.clone(),
            None => self.shared.captured_derived_engine()?,
        };
        crate::derived::DerivedReadAccess::capture(engine)
    }

    /// Write transaction over the derived-state sidecar. Does not acquire the
    /// primary mutation gate or the primary store's write transaction.
    pub(crate) fn begin_derived_write(&self) -> Result<DerivedWriteAccess, StorageError> {
        let mut transaction = self
            .shared
            .derived_database()?
            .begin_write()
            .map_err(transaction_error)?;
        transaction
            .set_durability(Durability::Immediate)
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        Ok(DerivedWriteAccess {
            shared: Arc::clone(&self.shared),
            transaction: Some(Box::new(transaction)),
        })
    }

    #[cfg(any(test, feature = "test-fixtures", feature = "benchmark-support"))]
    pub(crate) fn begin_write(&self) -> Result<RedbWriteAccess, StorageError> {
        self.begin_attributed_write(
            riffdb_storage_api::ChangelogAttributionV3::CatalogAdministration,
        )
    }

    pub(crate) fn begin_attributed_write(
        &self,
        source: riffdb_storage_api::ChangelogAttributionV3,
    ) -> Result<RedbWriteAccess, StorageError> {
        self.begin_attributed_write_admitting(source, false, None)
    }

    /// A direct write whose waits for an in-flight checkpoint happen off the
    /// writer lease and end with `wait`; one still waiting then is refused
    /// before durability as overload (`ADR-0420` decision 8).
    pub(crate) fn begin_attributed_write_within(
        &self,
        source: riffdb_storage_api::ChangelogAttributionV3,
        wait: &riffdb_storage_api::WriteAdmissionWait,
    ) -> Result<RedbWriteAccess, StorageError> {
        self.begin_attributed_write_admitting(source, false, Some(wait))
    }

    /// The write of a `Proposed` cutover's withdrawal (`ADR-0380` decision
    /// 12): admitted past the `Proposed` store flag, which refuses every other
    /// write, and refused once the cutover is `Activating` or the store is
    /// fenced. The caller clears the flag when it commits.
    pub(crate) fn begin_proposal_withdrawal_write(&self) -> Result<RedbWriteAccess, StorageError> {
        self.begin_attributed_write_admitting(
            riffdb_storage_api::ChangelogAttributionV3::ContractMigrationBatch,
            true,
            None,
        )
    }

    fn begin_attributed_write_admitting(
        &self,
        source: riffdb_storage_api::ChangelogAttributionV3,
        admits_proposed: bool,
        wait: Option<&riffdb_storage_api::WriteAdmissionWait>,
    ) -> Result<RedbWriteAccess, StorageError> {
        loop {
            if let Some(access) = self.begin_attributed_write_inner(
                source,
                false,
                wait.is_some(),
                None,
                None,
                admits_proposed,
            )? {
                return Ok(access);
            }
            let completion = self.direct_write_checkpoint_completion()?;
            match (completion, wait) {
                (Some(completion), Some(wait)) => {
                    await_checkpoint_for_admission(&completion, wait)?;
                }
                (Some(completion), None) => {
                    let _ = completion.poll(true);
                }
                (None, Some(wait)) if wait.is_over() => {
                    return Err(StorageError::capacity_refused(
                        StorageCapacityRefusal::OverlayCeiling,
                    ));
                }
                (None, _) => {}
            }
        }
    }

    /// The in-flight checkpoint or extent sealing a direct write waits for.
    /// Clones only the completion capability, never the checkpoint state lock
    /// or writer lease. Publication and fencing remain gate-owned.
    fn direct_write_checkpoint_completion(
        &self,
    ) -> Result<Option<Arc<CheckpointCompletion>>, StorageError> {
        let completion = self
            .shared
            .journal_checkpoint
            .lock()
            .map_err(|_| {
                self.shared.fence_writes(None);
                storage_error(StorageErrorKind::CommitStatusUnknown)
            })?
            .as_ref()
            .and_then(|checkpoint| checkpoint.completion.clone());
        Ok(match completion {
            Some(completion) => Some(completion),
            None => self
                .shared
                .journal_sealer
                .lock()
                .map_err(|_| {
                    self.shared.fence_writes(None);
                    storage_error(StorageErrorKind::CommitStatusUnknown)
                })?
                .as_ref()
                .filter(|sealer| !sealer.handle.is_finished())
                .map(|sealer| Arc::clone(&sealer.finished)),
        })
    }

    /// A deferrable direct write: `None`, with the gate already released,
    /// when an asynchronous journal checkpoint is in flight, so the caller
    /// never waits for that checkpoint while holding the writer gate. With
    /// `checkpoint_first` it then materializes the published journal suffix
    /// into the engine under the held gate (the source-control barrier), so an
    /// engine snapshot opened afterward sees every acknowledged transition
    /// ordered before this write.
    ///
    /// `timing` receives the microseconds spent waiting for the writer gate
    /// and then publishing, checkpointing, and draining the journal suffix.
    #[cfg(test)]
    pub(crate) fn begin_attributed_write_unless_checkpointing(
        &self,
        source: riffdb_storage_api::ChangelogAttributionV3,
        checkpoint_first: bool,
        timing: &mut WriteBeginTiming,
    ) -> Result<Option<RedbWriteAccess>, StorageError> {
        self.begin_attributed_write_inner(source, checkpoint_first, true, Some(timing), None, false)
    }

    fn begin_attributed_write_inner(
        &self,
        source: riffdb_storage_api::ChangelogAttributionV3,
        checkpoint_first: bool,
        yield_to_checkpoint: bool,
        mut timing: Option<&mut WriteBeginTiming>,
        pending_retention: Option<&mut bool>,
        admits_proposed: bool,
    ) -> Result<Option<RedbWriteAccess>, StorageError> {
        crate::changelog_v3_write::require_direct_attribution(source)?;
        // Under Standard every outbox and event-consumer transition is a
        // journal frame (`ADR-0418` decisions 1 and 9): none commits directly
        // or drains the journal suffix.
        if self.shared.application_commit_profile == RedbCommitProfile::Standard
            && matches!(
                source,
                riffdb_storage_api::ChangelogAttributionV3::OutboxTransition
                    | riffdb_storage_api::ChangelogAttributionV3::EventConsumerTransition
            )
        {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        use crate::outbox_stage_census::Stage;
        let stage = |stage| self.shared.outbox_stage_census.measure(Some(source), stage);
        let wait_span = stage(Stage::GateWait);
        let began = std::time::Instant::now();
        let lease = self.shared.mutation_gate.acquire()?;
        let gate_acquired = std::time::Instant::now();
        drop(wait_span);
        let _held_span = stage(Stage::BeginHeld);
        if let Some(timing) = timing.as_deref_mut() {
            timing.gate_wait_us = elapsed_us(began, gate_acquired);
        }
        let sealed = if admits_proposed {
            self.shared.cutover_activating()
        } else {
            self.shared.cutover_sealed()
        };
        if self.shared.write_fenced.load(Ordering::Acquire) || sealed {
            return Err(self.shared.fenced_write_refusal());
        }
        self.shared.publish_pending_journal_prefix()?;
        if let Some(pending) = pending_retention {
            if source != riffdb_storage_api::ChangelogAttributionV3::RetentionPrune {
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
            if self.shared.retention_native_dependency_pending()? {
                *pending = true;
                if let Some(timing) = timing.as_deref_mut() {
                    timing.drain_us = elapsed_us(gate_acquired, Instant::now());
                }
                return Ok(None);
            }
        }
        if yield_to_checkpoint {
            self.shared.poll_async_checkpoint_locked(false)?;
            if self.shared.async_checkpoint_in_flight()? {
                drop(lease);
                return Ok(None);
            }
        }
        if !matches!(
            source,
            riffdb_storage_api::ChangelogAttributionV3::ColumnarProjectionControl
                | riffdb_storage_api::ChangelogAttributionV3::OutboxTransition
                | riffdb_storage_api::ChangelogAttributionV3::EventConsumerTransition
        ) {
            self.shared
                .ensure_command_derived_indexes_ready_under_mutation_lease()?;
        }
        if checkpoint_first {
            self.shared
                .checkpoint_published_journal_suffix_for_barrier()?;
        }
        self.shared.poll_async_checkpoint_locked(true)?;
        // Publication and checkpoint installation are complete under this
        // mutation lease. Pin that exact logical predecessor before taking
        // its runtime suffix and materializing it in the private transaction.
        // A later physical-root capture would omit commands in that drain.
        let direct_predecessor = self.shared.begin_composite_operational_read()?;
        let journal_checkpoint = self.shared.take_published_journal_suffix_locked(true)?;
        let engine_span = stage(Stage::EngineOpen);
        let mut transaction = match self.shared.database.begin_write() {
            Ok(transaction) => transaction,
            Err(error) => {
                if let Some(runtime) = journal_checkpoint {
                    self.shared.restore_journal_runtime(runtime)?;
                }
                return Err(transaction_error(error));
            }
        };
        drop(engine_span);
        transaction.set_two_phase_commit(self.shared.application_commit_profile.uses_two_phase());
        transaction
            .set_durability(Durability::Immediate)
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        let footprint = if let Some(runtime) = journal_checkpoint.as_ref() {
            match self.shared.apply_published_journal_suffix_with_limits(
                &transaction,
                runtime,
                false,
            ) {
                Ok(footprint) => footprint,
                Err(error) => {
                    let _ = transaction.abort();
                    if let Some(runtime) = journal_checkpoint {
                        let _ = self.shared.restore_journal_runtime(runtime);
                    }
                    self.shared.fence_writes(error.capacity_refusal());
                    return Err(error);
                }
            }
        } else {
            crate::source_continuation::SourceContinuationFootprint::fresh()
        };
        // ADR-0413 Amendment 2: a drain that materialized the published suffix
        // carries the due follower hold advances after its last frame, before
        // this write's own mutations and receipt.
        let carried_holds = if journal_checkpoint.is_some() {
            match self.shared.stage_carried_hold_advances(&transaction) {
                Ok(carried) => carried,
                Err(error) => {
                    let _ = transaction.abort();
                    if let Some(runtime) = journal_checkpoint {
                        self.shared.restore_journal_runtime(runtime)?;
                    }
                    return Err(error);
                }
            }
        } else {
            CarriedHoldAdvances::none()
        };
        let mut footprint = footprint;
        footprint.combine(self.shared.carried_hold_footprint(&carried_holds));
        if let Some(timing) = timing {
            timing.drain_us = elapsed_us(gate_acquired, std::time::Instant::now());
        }
        #[inline(never)]
        fn box_checked_drain(
            transaction: WriteTransaction,
            source: riffdb_storage_api::ChangelogAttributionV3,
            footprint: crate::source_continuation::SourceContinuationFootprint,
        ) -> Result<Box<OperationalWriteTransaction>, StorageError> {
            OperationalWriteTransaction::from_checked_drain(transaction, source, footprint)
                .map(Box::new)
        }
        let transaction = match box_checked_drain(transaction, source, footprint) {
            Ok(transaction) => transaction,
            Err(error) => {
                if let Some(runtime) = journal_checkpoint {
                    self.shared.restore_journal_runtime(runtime)?;
                }
                self.shared.fence_writes(error.capacity_refusal());
                return Err(error);
            }
        };
        Ok(Some(RedbWriteAccess {
            shared: Arc::clone(&self.shared),
            transaction: Some(transaction),
            direct_changelog_attribution: Some(source),
            ownership: Some(RedbWriteOwnership::Direct {
                _lease: lease,
                predecessor: direct_predecessor,
            }),
            journal_mutations: None,
            journal_mutation_start: 0,
            journal_checkpoint,
            carried_holds: Some(carried_holds),
            composite_predecessor: None,
            composite_stage: None,
            command_prefix_capture: RefCell::default(),
        }))
    }

    /// [`Self::begin_deferred_epoch_within`] for an epoch no request bounds.
    #[cfg(test)]
    pub(crate) fn begin_deferred_epoch(&self) -> Result<RedbDurabilityEpoch, StorageError> {
        self.begin_deferred_epoch_within(&riffdb_storage_api::WriteAdmissionWait::unrequested())
    }

    /// Waits, off the writer lease, until a write on `lane` begun now would
    /// find capacity, or until `wait` is over (`ADR-0420` decision 8), as
    /// that write's own begin would wait. It stages none of the write and
    /// commits no application data; like the write's own begin under the
    /// lease, it may install a finished checkpoint, drain the published
    /// journal prefix a checkpoint needs, or start a checkpoint that is due.
    /// A fenced or sealed store answers at once: the write's begin refuses it
    /// with its cause. While nothing could make the write wait, it answers
    /// without taking the writer lease.
    pub(crate) fn await_write_headroom(
        &self,
        lane: riffdb_storage_api::WriteAdmissionLane,
        wait: &riffdb_storage_api::WriteAdmissionWait,
    ) -> Result<(), StorageError> {
        if self.shared.write_fenced.load(Ordering::Acquire) || self.shared.cutover_sealed() {
            return Ok(());
        }
        match lane {
            riffdb_storage_api::WriteAdmissionLane::Journaled => {
                if self.shared.application_commit_profile != RedbCommitProfile::Standard
                    || !self.shared.journaled_admission_may_wait()?
                {
                    return Ok(());
                }
                self.admitted_epoch_lease(wait).map(drop)
            }
            riffdb_storage_api::WriteAdmissionLane::Direct => loop {
                if !self.shared.async_checkpoint_in_flight()? {
                    return Ok(());
                }
                let lease = self.shared.mutation_gate.acquire()?;
                if self.shared.write_fenced.load(Ordering::Acquire) || self.shared.cutover_sealed()
                {
                    return Ok(());
                }
                // Installs a finished checkpoint, as a deferrable direct
                // write's begin does before it yields to one in flight.
                self.shared.poll_async_checkpoint_locked(false)?;
                let completion = if self.shared.async_checkpoint_in_flight()? {
                    self.direct_write_checkpoint_completion()?
                } else {
                    None
                };
                drop(lease);
                match completion {
                    Some(completion) => await_checkpoint_for_admission(&completion, wait)?,
                    None => return Ok(()),
                }
            },
        }
    }

    /// The writer lease of a durability epoch admitted to stage. While a
    /// full extent awaits rotation or the overlay is at its admission bound,
    /// it releases the lease and waits for the in-flight checkpoint until
    /// `wait` ends, and is then refused before durability as overload
    /// (`ADR-0420` decision 8).
    fn admitted_epoch_lease(
        &self,
        wait: &riffdb_storage_api::WriteAdmissionWait,
    ) -> Result<crate::gate::ExclusiveLease, StorageError> {
        let mut checkpoint_waits = 0;
        loop {
            let lease = self.shared.mutation_gate.acquire()?;
            if self.shared.write_fenced.load(Ordering::Acquire)
                || self.shared.cutover_sealed()
                || self.shared.application_commit_profile != RedbCommitProfile::Standard
            {
                return Err(self.shared.fenced_write_refusal());
            }
            self.shared
                .ensure_command_derived_indexes_ready_under_mutation_lease()?;
            self.shared
                .drain_pending_prefix_for_checkpoint_if_needed()?;
            self.shared.poll_async_checkpoint_locked(false)?;
            // A full extent rotates only once the in-flight checkpoint
            // installs; its frame waits off the lease (ADR-0417 decision 3)
            // until `wait` ends, and is then refused as overload (ADR-0420
            // decision 8).
            if let Some(completion) = self.shared.rotation_wait_for_checkpoint()? {
                drop(lease);
                checkpoint_waits += 1;
                if checkpoint_waits > MAX_ROTATION_CHECKPOINT_WAITS {
                    return Err(storage_error(StorageErrorKind::Unavailable));
                }
                await_checkpoint_for_admission(&completion, wait)?;
                continue;
            }
            self.shared.maybe_start_async_checkpoint()?;
            match self.shared.overlay_stage_admission()? {
                OverlayAdmission::Admitted => return Ok(lease),
                OverlayAdmission::AwaitCheckpoint(completion) => {
                    drop(lease);
                    await_checkpoint_for_admission(&completion, wait)?;
                }
            }
        }
    }

    /// Opens one durability epoch. While the overlay is at its admission
    /// bound the epoch waits off the writer lease for the in-flight
    /// checkpoint until `wait` ends, and is then refused before durability
    /// as overload (`ADR-0420` decision 8).
    pub(crate) fn begin_deferred_epoch_within(
        &self,
        wait: &riffdb_storage_api::WriteAdmissionWait,
    ) -> Result<RedbDurabilityEpoch, StorageError> {
        let lease = self.admitted_epoch_lease(wait)?;
        let mut frontier = self
            .shared
            .durable_read_frontier
            .write()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        if frontier.is_none() {
            let transaction = self.shared.capture_checkpoint_root()?;
            *frontier = Some(transaction);
            // Still under the write guard, so no frontier-free capture can be
            // in flight and none can begin: every later read takes the durable
            // branch instead.
            self.shared.retire_current_read_root();
        }
        drop(frontier);
        let composite_predecessor = self.shared.capture_or_initialize_composite_view()?;
        let composite_stage = crate::composite_view::RedbCompositeMutationStage::from_published(
            &composite_predecessor,
        )?;
        #[cfg(feature = "test-fixtures")]
        if let Some(controller) = &self.shared.test_controller {
            controller
                .checkpoint_test_pause(crate::hooks::RedbCheckpointTestPoint::BeforeCommandApply);
        }
        Ok(RedbDurabilityEpoch {
            shared: Arc::clone(&self.shared),
            lease: Some(lease),
            applied: Vec::new(),
            transient_deltas: Vec::new(),
            command_count: 0,
            last_sequence: None,
            semantic_bytes: 0,
            reserved_encoded_bytes: 0,
            journal_mutations: crate::journal::JournalMutationBuffer::default(),
            journal_mutation_groups: 0,
            composite_predecessor,
            composite_stage: Some(composite_stage),
            completed: false,
        })
    }

    pub(crate) fn begin_deferred_service_audit_write(
        &self,
    ) -> Result<RedbWriteAccess, StorageError> {
        self.begin_deferred_service_audit_write_within(
            &riffdb_storage_api::WriteAdmissionWait::unrequested(),
        )
    }

    /// A deferred service-audit write whose wait for overlay capacity ends
    /// with `wait` (`ADR-0420` decision 8).
    pub(crate) fn begin_deferred_service_audit_write_within(
        &self,
        wait: &riffdb_storage_api::WriteAdmissionWait,
    ) -> Result<RedbWriteAccess, StorageError> {
        self.begin_deferred_maintenance_write_inner(
            &mut WriteBeginTiming::default(),
            false,
            false,
            wait,
        )?
        .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))
    }

    /// The deferred write of a primary fence's own service audits: admitted
    /// past the `Proposed` store flag, since the fence is admitted whole
    /// (`ADR-0380` Amendment 1), and refused once the cutover is
    /// `Activating` or the store is fenced.
    pub(crate) fn begin_deferred_primary_fence_audit_write(
        &self,
        wait: &riffdb_storage_api::WriteAdmissionWait,
    ) -> Result<RedbWriteAccess, StorageError> {
        self.begin_deferred_maintenance_write_inner(
            &mut WriteBeginTiming::default(),
            false,
            true,
            wait,
        )?
        .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))
    }

    /// The direct write of a primary fence's own service audits, admitted as
    /// [`Self::begin_deferred_primary_fence_audit_write`] is.
    pub(crate) fn begin_primary_fence_audit_write(
        &self,
        wait: &riffdb_storage_api::WriteAdmissionWait,
    ) -> Result<RedbWriteAccess, StorageError> {
        self.begin_attributed_write_admitting(
            riffdb_storage_api::ChangelogAttributionV3::DirectApplicationOrServiceAuditGroup,
            true,
            Some(wait),
        )
    }

    fn begin_deferred_maintenance_write_inner(
        &self,
        timing: &mut WriteBeginTiming,
        yield_pending: bool,
        admits_proposed: bool,
        wait: &riffdb_storage_api::WriteAdmissionWait,
    ) -> Result<Option<RedbWriteAccess>, StorageError> {
        let mut checkpoint_waits = 0;
        let (lease, acquired) = loop {
            let waiting = Instant::now();
            let lease = self.shared.mutation_gate.acquire()?;
            let acquired = Instant::now();
            timing.gate_wait_us = elapsed_us(waiting, acquired);
            let sealed = if admits_proposed {
                self.shared.cutover_activating()
            } else {
                self.shared.cutover_sealed()
            };
            if self.shared.write_fenced.load(Ordering::Acquire)
                || sealed
                || self.shared.application_commit_profile != RedbCommitProfile::Standard
            {
                return Err(self.shared.fenced_write_refusal());
            }
            if yield_pending && self.shared.retention_native_dependency_pending()? {
                timing.drain_us = elapsed_us(acquired, Instant::now());
                return Ok(None);
            }
            self.shared
                .ensure_command_derived_indexes_ready_under_mutation_lease()?;
            self.shared
                .drain_pending_prefix_for_checkpoint_if_needed()?;
            self.shared.poll_async_checkpoint_locked(false)?;
            // A full extent rotates only once the in-flight checkpoint
            // installs; the frame waits off the lease and retries, a bounded
            // number of times (ADR-0417 decision 3), each wait ending with
            // `wait` as overload (ADR-0420 decision 8).
            if let Some(completion) = self.shared.rotation_wait_for_checkpoint()? {
                drop(lease);
                checkpoint_waits += 1;
                if checkpoint_waits > MAX_ROTATION_CHECKPOINT_WAITS {
                    return Err(storage_error(StorageErrorKind::Unavailable));
                }
                await_checkpoint_for_admission(&completion, wait)?;
                continue;
            }
            self.shared.maybe_start_async_checkpoint()?;
            // ADR-0420 decision 8: above the overlay bound the write waits off
            // the lease for the in-flight checkpoint, until `wait` ends.
            match self.shared.overlay_stage_admission()? {
                OverlayAdmission::Admitted => break (lease, acquired),
                OverlayAdmission::AwaitCheckpoint(completion) => {
                    drop(lease);
                    await_checkpoint_for_admission(&completion, wait)?;
                }
            }
        };
        let mut frontier = self
            .shared
            .durable_read_frontier
            .write()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        if frontier.is_none() {
            *frontier = Some(self.shared.capture_checkpoint_root()?);
            self.shared.retire_current_read_root();
        }
        drop(frontier);
        let composite_predecessor = self.shared.capture_or_initialize_composite_view()?;
        let composite_stage =
            crate::composite_view::RedbCompositeMutationStage::from_published_with_class(
                &composite_predecessor,
                LocatorAllocationClass::Maintenance,
            )?;
        timing.drain_us = elapsed_us(acquired, Instant::now());
        Ok(Some(RedbWriteAccess {
            shared: Arc::clone(&self.shared),
            transaction: None,
            ownership: Some(RedbWriteOwnership::ServiceAudit { _lease: lease }),
            direct_changelog_attribution: None,
            journal_mutations: Some(RefCell::new(
                crate::journal::JournalMutationBuffer::default(),
            )),
            journal_mutation_start: 0,
            journal_checkpoint: None,
            carried_holds: None,
            composite_predecessor: Some(composite_predecessor),
            composite_stage: Some(RefCell::new(composite_stage)),
            command_prefix_capture: RefCell::default(),
        }))
    }

    pub(crate) fn acquire_indexed_read_lease(&self) -> Result<RedbIndexedReadLease, StorageError> {
        let frontier = self
            .shared
            .durable_read_frontier
            .read()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        if frontier.is_some() {
            return Ok(RedbIndexedReadLease::DurableEpoch);
        }
        drop(frontier);
        self.shared
            .mutation_gate
            .acquire()
            .map(|lease| RedbIndexedReadLease::Direct { _lease: lease })
    }

    pub(crate) fn pending_outbox_page(
        &self,
        after: Option<riffdb_types::EventId>,
        limit: usize,
    ) -> Result<(Vec<riffdb_types::EventId>, bool), StorageError> {
        self.shared.pending_outbox_page(after, limit)
    }

    pub(crate) fn undelivered_outbox_page(
        &self,
        after: Option<riffdb_types::EventId>,
        limit: usize,
    ) -> Result<(Vec<riffdb_types::EventId>, bool), StorageError> {
        self.shared.undelivered_outbox_page(after, limit)
    }

    pub(crate) fn outbox_intent_last(&self) -> Result<Option<riffdb_types::EventId>, StorageError> {
        self.shared.ensure_transient_indexes_ready()?;
        let state = self
            .shared
            .transient_indexes
            .read()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        match &*state {
            TransientIndexState::Ready(indexes) => indexes
                .outbox_intent_last()
                .ok_or_else(|| storage_error(StorageErrorKind::Unavailable)),
            TransientIndexState::Dormant | TransientIndexState::Invalid => {
                Err(storage_error(StorageErrorKind::Unavailable))
            }
        }
    }

    pub(crate) fn partition_event_route_page(
        &self,
        partition_hash: riffdb_types::PartitionKeyHash,
        after: Option<riffdb_types::EventId>,
        requested_upper: Option<riffdb_types::EventId>,
        limit: usize,
    ) -> Result<
        (
            riffdb_storage_api::EventRouteUpperFenceV1,
            Vec<riffdb_storage_api::StoredEventRouteV1>,
            bool,
        ),
        StorageError,
    > {
        let state = self
            .shared
            .transient_indexes
            .read()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        if let TransientIndexState::Ready(indexes) = &*state {
            return indexes
                .partition_event_route_page(partition_hash, after, requested_upper, limit)
                .ok_or_else(|| storage_error(StorageErrorKind::Unavailable))?;
        }
        if matches!(*state, TransientIndexState::Invalid) {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        drop(state);
        if !self.shared.bounded_startup.load(Ordering::Acquire) {
            // Dormant low-level conformance handles retain the historical
            // private exact-view behavior; only a verified clean operational
            // handle installs a deferred shared accelerator.
            let transaction = self.begin_read()?;
            let indexes = TransientIndexes::rebuild(&transaction)?;
            return indexes
                .partition_event_route_page(partition_hash, after, requested_upper, limit)
                .ok_or_else(|| storage_error(StorageErrorKind::Unavailable))?;
        }
        self.shared.ensure_transient_indexes_ready()?;
        let state = self
            .shared
            .transient_indexes
            .read()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        let TransientIndexState::Ready(indexes) = &*state else {
            return Err(storage_error(StorageErrorKind::Unavailable));
        };
        indexes
            .partition_event_route_page(partition_hash, after, requested_upper, limit)
            .ok_or_else(|| storage_error(StorageErrorKind::Unavailable))?
    }
}

impl RedbWriteAccess {
    /// The saga row layout of the store this access writes (`ADR-0381`).
    pub(crate) fn saga_row_format(&self) -> Result<riffdb_types::SagaRowFormatV1, StorageError> {
        crate::saga::saga_row_format_for_shared(&self.shared)
    }

    /// The Audit key of this actual engine's installed catalog-origin context,
    /// if any. It selects a row only; `validate_native_origin_head` checks it.
    pub(crate) fn native_origin_anchor_key(&self) -> Option<[u8; 9]> {
        self.shared.database.native_origin_context().anchor_key()
    }

    pub(crate) fn validate_native_origin_head(
        &self,
        key: &[u8],
        encoded: &[u8],
    ) -> Result<AdministrationSequence, StorageError> {
        let read = |key: &str| -> Result<Vec<u8>, StorageError> {
            let value = self
                .read_command_value(crate::journal::JournalTable::Meta, key.as_bytes())?
                .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
            if value.is_empty() || value.len() > 512 {
                return Err(storage_error(StorageErrorKind::CorruptData));
            }
            Ok(value)
        };
        let catalog_key = riffdb_storage_api::AuthoritativeNamespaceV1::AuthoritativeStateCatalog
            .metadata_key()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        let leadership_key = riffdb_storage_api::AuthoritativeNamespaceV1::LeadershipEpoch
            .metadata_key()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        let catalog = read(catalog_key)?;
        let incarnation = read(META_HISTORY_INCARNATION)?;
        let leadership = read(leadership_key)?;
        self.shared
            .database
            .native_origin_context()
            .check_control_head(key, encoded, &catalog, &incarnation, &leadership)
    }

    pub(crate) fn begin_command_prefix_capture(&self, budget: usize) -> Result<(), StorageError> {
        self.command_prefix_capture
            .try_borrow_mut()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
            .begin(budget)
    }

    pub(crate) fn finish_command_prefix_capture(
        &self,
    ) -> Result<Vec<riffdb_storage_api::AuthoritativeMutationV3>, StorageError> {
        self.command_prefix_capture
            .try_borrow_mut()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
            .finish()
    }

    pub(crate) fn capture_logical_command_mutation(
        &self,
        mutation: &crate::journal::JournalMutation,
    ) -> Result<(), StorageError> {
        self.command_prefix_capture
            .try_borrow_mut()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
            .record(mutation)
    }

    fn record_command_mutation(
        &self,
        mutation: &crate::journal::JournalMutation,
    ) -> Result<(), StorageError> {
        self.capture_logical_command_mutation(mutation)
    }

    pub(crate) fn prepare_command_segment_capsules(
        &self,
        capsules: Vec<riffdb_storage_api::StoredCommandCapsuleV2>,
        wire_version: riffdb_storage_api::CommandCapsuleWireVersionV1,
    ) -> Result<
        (
            Vec<riffdb_storage_api::StoredCommandCapsuleV2>,
            Option<Vec<riffdb_storage_api::PreparedCommandSegmentCapsuleV1>>,
        ),
        StorageError,
    > {
        self.shared
            .command_segment_preparation
            .prepare(capsules, wire_version)
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))
    }

    /// The mutation lease fixes this exact private predecessor. Sealed FIFO
    /// frames belong to its immutable directory; unsealed commands remain in
    /// this epoch's explicit deltas until their admitted successor is sealed.
    pub(crate) fn command_locator_generation(&self) -> Result<LocatorGeneration, StorageError> {
        let capability = match self.ownership.as_ref() {
            Some(RedbWriteOwnership::Direct { predecessor, .. }) => {
                predecessor.locator_capability()
            }
            Some(RedbWriteOwnership::Epoch(epoch)) => {
                epoch.composite_predecessor.locator_capability()
            }
            Some(RedbWriteOwnership::ServiceAudit { .. }) => self
                .composite_predecessor
                .as_ref()
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
                .locator_capability(),
            None => return Err(storage_error(StorageErrorKind::InvariantViolation)),
        };
        // Pending refuses; it cannot establish absence for the drained source.
        Ok(capability.require_complete()?.clone())
    }

    pub(crate) fn command_segment_tail(
        &self,
    ) -> Result<Option<Option<(CommitSequence, CommandSegmentDigestV1)>>, StorageError> {
        let earlier = self.command_locator_generation()?.tail();
        let epoch = self
            .ownership
            .as_ref()
            .and_then(|ownership| match ownership {
                RedbWriteOwnership::Epoch(epoch) => epoch
                    .transient_deltas
                    .last()
                    .and_then(TransientIndexDelta::command_segment)
                    .map(|segment| (segment.first_commit_sequence(), segment.segment_digest())),
                RedbWriteOwnership::Direct { .. } | RedbWriteOwnership::ServiceAudit { .. } => None,
            });
        if let (Some(earlier), Some(epoch)) = (earlier, epoch)
            && epoch.0 <= earlier.0
        {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        Ok(Some(epoch.or(earlier)))
    }

    pub(crate) fn command_derived_key_exists(
        &self,
        kind: riffdb_storage_api::CommandDerivedIndexKindV1,
        exact_key: &[u8],
    ) -> Result<bool, StorageError> {
        self.command_derived_member(kind, exact_key)
            .map(|value| value.is_some())
    }

    /// True when the transient population indexes are dormant, which is what a
    /// bounded clean-close start leaves them.
    ///
    /// A write-path caller cannot warm them: it already holds the mutation
    /// lease and `ExclusiveGate` is a non-reentrant ticket lock. So a caller
    /// that must not manufacture absence uses this to select a durable fallback
    /// for the dormant case ONLY, leaving the warm case -- where an index miss
    /// is a real, meaningful answer such as "not published yet" -- untouched.
    pub(crate) fn transient_indexes_dormant(&self) -> Result<bool, StorageError> {
        let state = self
            .shared
            .transient_indexes
            .read()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        Ok(matches!(*state, TransientIndexState::Dormant))
    }

    pub(crate) const fn retains_journal_mutations(&self) -> bool {
        self.journal_mutations.is_some()
    }

    pub(crate) fn record_journal_mutations(
        &self,
        mutations: Vec<crate::journal::JournalMutation>,
    ) -> Result<(), StorageError> {
        let Some(retained) = self.journal_mutations.as_ref() else {
            return Ok(());
        };
        if let Some(stage) = self.composite_stage.as_ref() {
            let mut stage = stage
                .try_borrow_mut()
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
            for mutation in &mutations {
                stage.apply(mutation)?;
            }
        }
        retained
            .try_borrow_mut()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
            .extend(mutations)
            .map_err(journal_storage_error)?;
        Ok(())
    }

    fn record_observed_journal_mutation(
        &self,
        mutation: crate::journal::JournalMutation,
        observed_current: Option<&[u8]>,
    ) -> Result<(), StorageError> {
        let Some(retained) = self.journal_mutations.as_ref() else {
            return Ok(());
        };
        if let Some(stage) = self.composite_stage.as_ref() {
            stage
                .try_borrow_mut()
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
                .apply_with_observed_current(&mutation, observed_current)?;
        }
        retained
            .try_borrow_mut()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
            .extend([mutation])
            .map_err(journal_storage_error)
    }

    pub(crate) fn put_proven_command_value(
        &self,
        table: crate::journal::JournalTable,
        key: Vec<u8>,
        proven_current: Option<Vec<u8>>,
        value: riffdb_storage_api::CanonicalStoredEnvelopeV1,
    ) -> Result<(), StorageError> {
        let mutation = match proven_current.as_deref() {
            Some(prior) => {
                crate::journal::JournalMutation::replace(table, key, prior, value.into_bytes())
            }
            None => crate::journal::JournalMutation::put(table, key, value.into_bytes()),
        }
        .map_err(journal_storage_error)?;
        self.record_command_mutation(&mutation)?;
        if let Some(transaction) = self.transaction.as_ref() {
            transaction.apply_journal_mutation(&mutation)?;
        }
        if let Some(stage) = self.composite_stage.as_ref() {
            stage
                .try_borrow_mut()
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
                .apply_with_proven_current(&mutation, proven_current.as_deref())?;
        }
        if let Some(retained) = self.journal_mutations.as_ref() {
            retained
                .try_borrow_mut()
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
                .extend([mutation])
                .map_err(journal_storage_error)?;
        }
        Ok(())
    }

    pub(crate) fn delete_proven_command_value(
        &self,
        table: crate::journal::JournalTable,
        key: Vec<u8>,
        proven_current: Vec<u8>,
    ) -> Result<(), StorageError> {
        let mutation =
            crate::journal::JournalMutation::delete_matching(table, key, &proven_current)
                .map_err(journal_storage_error)?;
        self.record_command_mutation(&mutation)?;
        if let Some(transaction) = self.transaction.as_ref() {
            transaction.apply_journal_mutation(&mutation)?;
        }
        if let Some(stage) = self.composite_stage.as_ref() {
            stage
                .try_borrow_mut()
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
                .apply_with_proven_current(&mutation, Some(&proven_current))?;
        }
        if let Some(retained) = self.journal_mutations.as_ref() {
            retained
                .try_borrow_mut()
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
                .extend([mutation])
                .map_err(journal_storage_error)?;
        }
        Ok(())
    }

    pub(crate) fn transaction(&self) -> Result<&OperationalWriteTransaction, StorageError> {
        self.transaction
            .as_deref()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))
    }

    pub(crate) fn read_command_value(
        &self,
        table: crate::journal::JournalTable,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, StorageError> {
        if let Some(stage) = self.composite_stage.as_ref() {
            return stage
                .try_borrow()
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
                .resolve_point(table.composite(), key);
        }
        self.transaction()?
            .read_command_value(table, key)
            .map_err(journal_io_error)
    }

    pub(crate) fn read_command_capability_bytes(
        &self,
        capability_id: riffdb_types::CapabilityId,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        let key = crate::keys::encode_capability_key(capability_id);
        if let Some(stage) = self.composite_stage.as_ref() {
            return stage
                .try_borrow()
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
                .read_capability_bytes(key.as_slice());
        }
        let table = self
            .transaction()?
            .open_table(crate::layout::CAPABILITIES)
            .map_err(table_error)?;
        table
            .get(key.as_slice())
            .map_err(precommit_storage_error)
            .map(|value| value.map(|value| value.value().to_vec()))
    }

    pub(crate) fn put_command_value(
        &self,
        table: crate::journal::JournalTable,
        key: Vec<u8>,
        value: Vec<u8>,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        let prior = self.read_command_value(table, &key)?;
        let mutation = match prior.as_deref() {
            Some(prior) => crate::journal::JournalMutation::replace(table, key, prior, value),
            None => crate::journal::JournalMutation::put(table, key, value),
        }
        .map_err(journal_storage_error)?;
        self.record_command_mutation(&mutation)?;
        if let Some(transaction) = self.transaction.as_ref() {
            transaction.apply_journal_mutation(&mutation)?;
        }
        self.record_observed_journal_mutation(mutation, prior.as_deref())?;
        Ok(prior)
    }

    pub(crate) fn delete_command_value(
        &self,
        table: crate::journal::JournalTable,
        key: Vec<u8>,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        let Some(prior) = self.read_command_value(table, &key)? else {
            return Ok(None);
        };
        let mutation = crate::journal::JournalMutation::delete_matching(table, key, &prior)
            .map_err(journal_storage_error)?;
        self.record_command_mutation(&mutation)?;
        if let Some(transaction) = self.transaction.as_ref() {
            transaction.apply_journal_mutation(&mutation)?;
        }
        self.record_observed_journal_mutation(mutation, Some(&prior))?;
        Ok(Some(prior))
    }

    pub(crate) fn put_command_segment_value(
        &self,
        key: Vec<u8>,
        value: riffdb_storage_api::CanonicalStoredEnvelopeV1,
        summary: crate::history_stub::SegmentSummary,
        locator_rows: &[crate::command_locators::LocatorRow],
        command_count: usize,
        raw_envelope_bytes: usize,
    ) -> Result<bool, StorageError> {
        if self
            .read_command_value(crate::journal::JournalTable::Commits, &key)?
            .is_some()
        {
            return Ok(false);
        }
        let value = value.into_bytes();
        let mutation = crate::journal::JournalMutation::put(
            crate::journal::JournalTable::Commits,
            key.clone(),
            value.clone(),
        )
        .map_err(journal_storage_error)?;
        self.record_command_mutation(&mutation)?;
        if let Some(transaction) = self.transaction.as_ref() {
            transaction.apply_journal_mutation(&mutation)?;
        }
        if let Some(stage) = self.composite_stage.as_ref() {
            let mut stage = stage
                .try_borrow_mut()
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
            stage.apply_with_proven_current(&mutation, None)?;
            stage.note_staged_segment(summary);
            stage.stage_locator_rows(locator_rows)?;
        }
        if let Some(retained) = self.journal_mutations.as_ref() {
            retained
                .try_borrow_mut()
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
                .push_command_segment(key, value, command_count, raw_envelope_bytes)
                .map_err(journal_storage_error)?;
        }
        Ok(true)
    }

    pub(crate) fn read_command_range(
        &self,
        table: crate::journal::JournalTable,
        start_inclusive: &[u8],
        end_exclusive: &[u8],
        max_rows: usize,
    ) -> Result<Vec<riffdb_storage_api::CompositeRow>, StorageError> {
        if max_rows == 0 {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        if let Some(stage) = self.composite_stage.as_ref() {
            return stage
                .try_borrow()
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
                .merge_bounded(
                    table.composite(),
                    start_inclusive,
                    Some(end_exclusive),
                    max_rows,
                    max_rows,
                )
                .map(|page| page.rows().to_vec());
        }
        let definition = crate::journal::byte_table_definition(table)
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        let table = self
            .transaction()?
            .open_table(definition)
            .map_err(table_error)?;
        table
            .range::<&[u8]>((
                std::ops::Bound::Included(start_inclusive),
                std::ops::Bound::Excluded(end_exclusive),
            ))
            .map_err(precommit_storage_error)?
            .take(max_rows)
            .map(|row| {
                row.map(|(key, value)| {
                    (
                        key.value().to_vec().into_boxed_slice(),
                        value.value().to_vec().into_boxed_slice(),
                    )
                })
                .map_err(precommit_storage_error)
            })
            .collect()
    }

    pub(crate) fn read_checkpoint_byte_value(
        &self,
        definition: TableDefinition<'static, &'static [u8], &'static [u8]>,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, StorageError> {
        if let Some(stage) = self.composite_stage.as_ref() {
            return stage
                .try_borrow()
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
                .read_checkpoint_bytes(definition, key);
        }
        self.transaction()?
            .open_table(definition)
            .map_err(table_error)?
            .get(key)
            .map_err(precommit_storage_error)
            .map(|value| value.map(|value| value.value().to_vec()))
    }

    pub(crate) fn commit(self) -> Result<(), StorageError> {
        self.commit_for(RedbTestOperation::CommandBatch)
    }

    pub(crate) fn commit_for(self, operation: RedbTestOperation) -> Result<(), StorageError> {
        self.commit_with_observations(operation, None, 0)
    }

    /// Commits one execution-failure terminalization, counting the terminal
    /// `ExecutionFailed` row it adds to `IDEMPOTENCY`.
    ///
    /// The census must advance under the same mutation lease that made the row
    /// durable: a validated-prefix checkpoint write acquires that lease, and one
    /// acquired between the commit and the increment would read the new row from
    /// redb's row count without its census entry and record an
    /// `idempotency_count` one too high. Because this is the only lane that
    /// writes such a row, this is the only counting site.
    pub(crate) fn commit_execution_failure(self) -> Result<(), StorageError> {
        self.commit_with_observations(RedbTestOperation::ExecutionFailure, None, 1)
    }

    pub(crate) fn commit_for_with_delta(
        self,
        operation: RedbTestOperation,
        delta: Option<TransientIndexDelta>,
    ) -> Result<(), StorageError> {
        self.commit_with_observations(operation, delta, 0)
    }

    /// The redb-`Immediate` control-plane commit lane.
    ///
    /// With V3 roots this seals an exact captured receipt before the existing
    /// commit and durable-frontier refresh. It does not notify the legacy
    /// ADR-0100 frame observer; WP-746's V3-only publication integration must
    /// consume these durable receipts rather than treating V1/V2 as complete.
    fn commit_with_observations(
        mut self,
        operation: RedbTestOperation,
        delta: Option<TransientIndexDelta>,
        execution_failure_rows: u64,
    ) -> Result<(), StorageError> {
        let _commit_span = self.shared.outbox_stage_census.measure(
            self.direct_changelog_attribution,
            crate::outbox_stage_census::Stage::CommitFinish,
        );
        if !matches!(
            self.ownership.as_ref(),
            Some(RedbWriteOwnership::Direct { .. })
        ) || self.direct_changelog_attribution.is_none()
        {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        if let Some(controller) = &self.shared.test_controller {
            controller.before_commit(operation)?;
        }
        let locator_class = if matches!(&delta, Some(TransientIndexDelta::HistoryPruned { .. })) {
            LocatorAllocationClass::Maintenance
        } else {
            LocatorAllocationClass::Ordinary
        };
        let pending_metadata = delta.is_none()
            && execution_failure_rows == 0
            && matches!(
                self.direct_changelog_attribution,
                Some(
                    riffdb_storage_api::ChangelogAttributionV3::EventConsumerTransition
                        | riffdb_storage_api::ChangelogAttributionV3::OutboxTransition
                        | riffdb_storage_api::ChangelogAttributionV3::ColumnarProjectionControl
                )
            );
        let generation = {
            let state = self
                .shared
                .transient_indexes
                .read()
                .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
            match &*state {
                TransientIndexState::Ready(indexes) => Some(match &delta {
                    Some(delta) => indexes.prepare_locator_delta(delta, locator_class)?,
                    None => indexes.locator_generation()?,
                }),
                TransientIndexState::Dormant if pending_metadata => None,
                TransientIndexState::Dormant | TransientIndexState::Invalid => {
                    return Err(storage_error(StorageErrorKind::Unavailable));
                }
            }
        };
        let capability = generation
            .as_ref()
            .map(|generation| {
                crate::locator_capability::LocatorCapability::try_complete(
                    generation.clone(),
                    locator_class,
                )
            })
            .transpose()?;
        let transaction = self
            .transaction
            .take()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        let prepared = transaction.finish().inspect_err(|_| {
            // Receipt refusal drops/aborts this transaction before any commit.
            // No transient delta has been applied; keep the valid published
            // indexes and let Drop restore the original journal source.
        })?;
        let committed = match capability {
            Some(capability) => prepared.commit_with_locator(&self.shared, capability),
            None => prepared.commit_pending_metadata(&self.shared),
        };
        if let Err(error) = committed {
            self.invalidate_transient_indexes();
            // `commit_durable` fences writes on any commit error, and a fenced
            // handle can no longer pass `ensure_writable`, so no checkpoint is
            // ever built from the census after a commit whose rows may or may
            // not have landed.
            return Err(error);
        }
        // The engine committed the carried hold advances: they are recorded
        // now, before any post-commit step that can fail, so the offers'
        // persisted bytes match the store even when a later step fences
        // writes (`ADR-0413` Amendment 2).
        if let Some(carried) = self.carried_holds.take() {
            carried.committed_now(&self.shared.hold_advance_offers);
        }
        if let Err(error) = self.shared.refresh_durable_read_frontier() {
            self.shared.fence_writes(error.capacity_refusal());
            self.invalidate_transient_indexes();
            return Err(error);
        }
        if let Some(runtime) = self.journal_checkpoint.take()
            && let Err(error) = self.shared.finish_journal_checkpoint(runtime)
        {
            self.shared.fence_writes(error.capacity_refusal());
            self.invalidate_transient_indexes();
            return Err(error);
        }
        for _ in 0..execution_failure_rows {
            self.shared.note_terminal_execution_failure_row();
        }
        let mut state = self
            .shared
            .transient_indexes
            .write()
            .map_err(|_| storage_error(StorageErrorKind::CommitStatusUnknown))?;
        let remains_pending = generation.is_none();
        if let Some(generation) = generation {
            state.install_locator_generation(generation)?;
        }
        if let Some(delta) = delta {
            state.apply_disposable_delta(delta)?;
        }
        drop(state);
        if let Some(controller) = &self.shared.test_controller
            && let Err(error) = controller.after_commit(operation)
        {
            self.shared.write_fenced.store(true, Ordering::Release);
            return Err(error);
        }
        self.shared.observe_changelog_checkpoint_v3();
        if remains_pending
            && let Ok(access) = self.shared.begin_composite_operational_read()
            && access.locator_capability().is_pending()
        {
            // Metadata durability is already known. Request construction of
            // this exact successor without waiting or claiming completion. If
            // disposable admission is pressured, the capability stays Pending
            // and the existing indexed-access path can request it again.
            let _ = crate::locator_builder::start_locator_builder(
                access,
                Some(Arc::clone(&self.shared)),
            );
        }
        Ok(())
    }

    pub(crate) fn apply_unpublished(
        mut self,
        applied: riffdb_storage_api::UnpublishedAuditedBatchV1,
        metrics: riffdb_storage_api::StagedBatchMetrics,
        delta: Option<TransientIndexDelta>,
    ) -> Result<RedbDurabilityEpoch, StorageError> {
        let Some(RedbWriteOwnership::Epoch(epoch)) = self.ownership.take() else {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        };
        let mut epoch = *epoch;
        let journal_mutations = self
            .journal_mutations
            .take()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
            .into_inner();
        let composite_stage = self
            .composite_stage
            .take()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
            .into_inner();
        if journal_mutations.mutation_count() == self.journal_mutation_start {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        if usize::try_from(journal_mutations.mutation_count()).ok()
            != Some(composite_stage.mutation_count())
        {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        if epoch
            .last_sequence
            .is_some_and(|prior| prior.checked_next() != Some(applied.first_commit_sequence()))
        {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let (next_count, next_semantic, next_reserved) = checked_epoch_totals(
            epoch.command_count,
            epoch.semantic_bytes,
            epoch.reserved_encoded_bytes,
            applied.command_count(),
            metrics,
        )?;
        if let Some(controller) = &self.shared.test_controller {
            controller.before_commit(RedbTestOperation::DeferredCommandBatch)?;
        }
        if self.transaction.take().is_some() {
            self.shared.fence_writes(None);
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        if let Some(controller) = &self.shared.test_controller
            && let Err(error) = controller.after_commit(RedbTestOperation::DeferredCommandBatch)
        {
            self.shared.fence_writes(error.capacity_refusal());
            return Err(error);
        }
        epoch.command_count = next_count;
        epoch.last_sequence = Some(applied.last_commit_sequence());
        epoch.semantic_bytes = next_semantic;
        epoch.reserved_encoded_bytes = next_reserved;
        epoch.journal_mutations = journal_mutations;
        epoch.composite_stage = Some(composite_stage);
        epoch.journal_mutation_groups = epoch
            .journal_mutation_groups
            .checked_add(1)
            .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
        epoch.applied.push(applied);
        if let Some(delta) = delta {
            epoch.transient_deltas.push(delta);
        }
        Ok(epoch)
    }

    fn invalidate_transient_indexes(&self) {
        if let Ok(mut state) = self.shared.transient_indexes.write() {
            *state = TransientIndexState::Invalid;
        }
    }

    pub(crate) fn abort(mut self) -> Result<(), StorageError> {
        if let Some(transaction) = self.transaction.take() {
            transaction.abort().map_err(precommit_storage_error)?;
        }
        if let Some(runtime) = self.journal_checkpoint.take() {
            self.shared.restore_journal_runtime(runtime)?;
        }
        Ok(())
    }

    /// Seals this direct write's exact receipt and aborts it (`ADR-0380`
    /// decision 7): the receipt and the history it would reach are returned
    /// and nothing becomes durable.
    pub(crate) fn compose_and_abort(
        mut self,
    ) -> Result<
        (
            riffdb_storage_api::AuthoritativeTransactionV3,
            riffdb_storage_api::ChangelogHistoryStateV3,
        ),
        StorageError,
    > {
        if !matches!(
            self.ownership.as_ref(),
            Some(RedbWriteOwnership::Direct { .. })
        ) || self.direct_changelog_attribution.is_none()
        {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let transaction = self
            .transaction
            .take()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        let composed = transaction.compose_and_abort();
        if let Some(runtime) = self.journal_checkpoint.take() {
            self.shared.restore_journal_runtime(runtime)?;
        }
        composed
    }
}

impl Drop for RedbWriteAccess {
    fn drop(&mut self) {
        if let Some(runtime) = self.journal_checkpoint.take()
            && self.shared.restore_journal_runtime(runtime).is_err()
        {
            self.shared.fence_writes(None);
        }
    }
}

fn checked_epoch_totals(
    command_count: usize,
    semantic_bytes: usize,
    reserved_encoded_bytes: usize,
    added_commands: usize,
    added: riffdb_storage_api::StagedBatchMetrics,
) -> Result<(usize, usize, usize), StorageError> {
    let next_count = command_count
        .checked_add(added_commands)
        .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
    let next_semantic = semantic_bytes
        .checked_add(added.semantic_bytes())
        .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
    let next_reserved = reserved_encoded_bytes
        .checked_add(added.reserved_encoded_bytes())
        .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
    if next_count > riffdb_storage_api::MAX_STAGED_COMMANDS
        || next_semantic > riffdb_storage_api::MAX_STAGED_WRITE_BYTES
        || next_reserved > riffdb_storage_api::MAX_STAGED_WRITE_BYTES
    {
        crate::journal::record_epoch_seal_reason(true);
        return Err(storage_error(StorageErrorKind::LimitExceeded));
    }
    Ok((next_count, next_semantic, next_reserved))
}

impl RedbDurabilityEpoch {
    /// Proves that the private logical frontier accumulated by this epoch is
    /// exactly the bounded command sequence that will be encoded and applied.
    ///
    /// This is deliberately a whole-epoch proof: commands are joined in
    /// admission order, every adjacent subgroup must be contiguous, and the
    /// independently retained command/mutation counts must agree before the
    /// durability lane can observe the epoch.
    fn private_frontier_is_equivalent(&self) -> bool {
        let mut command_count = 0usize;
        let mut prior_last = None;
        for batch in &self.applied {
            if batch.command_count() == 0
                || prior_last.is_some_and(|prior: CommitSequence| {
                    prior.checked_next() != Some(batch.first_commit_sequence())
                })
            {
                return false;
            }
            let Some(next_count) = command_count.checked_add(batch.command_count()) else {
                return false;
            };
            command_count = next_count;
            prior_last = Some(batch.last_commit_sequence());
        }
        command_count == self.command_count
            && prior_last == self.last_sequence
            && self.journal_mutation_groups == self.applied.len()
            && self.journal_mutations.mutation_count() != 0
            && self.composite_stage.as_ref().is_some_and(|stage| {
                usize::try_from(self.journal_mutations.mutation_count()).ok()
                    == Some(stage.mutation_count())
            })
    }

    fn has_unpublished_state(&self) -> bool {
        !self.applied.is_empty()
            || !self.transient_deltas.is_empty()
            || self.command_count != 0
            || self.last_sequence.is_some()
            || self.semantic_bytes != 0
            || self.reserved_encoded_bytes != 0
            || self.journal_mutations.mutation_count() != 0
            || self.journal_mutation_groups != 0
            || self
                .composite_stage
                .as_ref()
                .is_some_and(|stage| stage.mutation_count() != 0)
    }

    pub(crate) fn begin_write(mut self) -> Result<RedbWriteAccess, StorageError> {
        if self.completed
            || self.lease.is_none()
            || self.shared.write_fenced.load(Ordering::Acquire)
        {
            return Err(self.shared.fenced_write_refusal());
        }
        let shared = Arc::clone(&self.shared);
        let journal_mutations = std::mem::take(&mut self.journal_mutations);
        let journal_mutation_start = journal_mutations.mutation_count();
        let composite_stage = self.composite_stage.take();
        Ok(RedbWriteAccess {
            shared,
            transaction: None,
            ownership: Some(RedbWriteOwnership::Epoch(Box::new(self))),
            direct_changelog_attribution: None,
            journal_mutations: Some(RefCell::new(journal_mutations)),
            journal_mutation_start,
            journal_checkpoint: None,
            carried_holds: None,
            composite_predecessor: None,
            composite_stage: composite_stage.map(RefCell::new),
            command_prefix_capture: RefCell::default(),
        })
    }

    pub(crate) fn seal(mut self) -> Result<RedbSubmittedCommandFence, StorageError> {
        if self.applied.is_empty() || self.lease.is_none() || self.completed {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        self.shared
            .before_test_commit(RedbTestOperation::CommandEpochTail)?;
        if !self.private_frontier_is_equivalent() {
            self.shared.fence_writes(None);
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let changelog_predecessor = self.shared.stage_changelog_allocator(
            &mut self.journal_mutations,
            self.composite_stage
                .as_mut()
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?,
        )?;
        let prospective_encoded_bytes = self
            .journal_mutations
            .encoded_frame_len()
            .map_err(journal_storage_error)?;
        let prospective_physical_bytes =
            crate::journal::extent_frame_bytes(prospective_encoded_bytes)
                .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
        let checkpoint_rebased = self
            .shared
            .ensure_journal_frame_headroom(
                self.command_count,
                prospective_encoded_bytes,
                prospective_physical_bytes,
            )?
            .rebased;
        if checkpoint_rebased {
            self.composite_predecessor = self.shared.capture_or_initialize_composite_view()?;
        }
        let first_sequence = self
            .applied
            .first()
            .map(riffdb_storage_api::UnpublishedAuditedBatchV1::first_commit_sequence)
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        let last_sequence = self
            .last_sequence
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        let last_administration_sequence = self
            .applied
            .last()
            .map(riffdb_storage_api::UnpublishedAuditedBatchV1::last_administration_sequence);
        let mutations = std::mem::take(&mut self.journal_mutations);
        let mut composite_stage = self
            .composite_stage
            .take()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        let progress_note;
        let (
            receipt,
            encoded_bytes,
            audit_count,
            predecessor_administration_sequence,
            journaled,
            mut composite_successor,
        ) = {
            let (checkpoint_transitions, checkpoint_bytes) =
                self.shared.async_checkpoint_charge()?;
            let mut runtime_guard = self.shared.journal_runtime()?;
            let runtime = runtime_guard
                .as_mut()
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
            if next_commit_sequence(runtime.last_sequence) != Some(first_sequence) {
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
            let command_count = u16::try_from(self.command_count)
                .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?;
            // Derive the receipt binding before encoding so the frame records it
            // (ADR-0263 Amendment 2 B4). The stage holds exactly the mutations
            // its seal below validates and returns.
            let changelog_successor = runtime.prepare_changelog_successor(
                changelog_predecessor,
                riffdb_storage_api::ChangelogAttributionV3::JournaledApplicationGroup,
                DualFrontier::new(Some(last_sequence), last_administration_sequence),
                composite_stage.staged_mutations(),
            )?;
            let frame = crate::journal::JournalFrame::encode_buffered_command(
                runtime.database_id,
                runtime.last_sequence,
                Some(last_sequence),
                runtime.last_administration_sequence,
                last_administration_sequence,
                command_count,
                runtime.last_hash,
                mutations,
                frame_changelog_binding(changelog_successor.as_ref()),
            )
            .map_err(journal_storage_error)?;
            let encoded_bytes = frame.as_bytes().len();
            if encoded_bytes != prospective_encoded_bytes {
                self.shared.fence_writes(None);
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
            if checkpoint_rebased {
                let segments = composite_stage.take_segments();
                composite_stage = self
                    .shared
                    .rebuild_composite_stage_for_frame(&self.composite_predecessor, &frame)?;
                composite_stage.restore_segments(segments);
            }
            // Admit the exact immutable successor before submitting any bytes.
            // The captured private predecessor includes every earlier FIFO frame,
            // even when its public durability fence has not completed yet.
            let mut locator_generation = self
                .composite_predecessor
                .locator_capability()
                .require_complete()?
                .clone();
            for delta in &self.transient_deltas {
                locator_generation =
                    locator_generation.prepare_delta(delta, LocatorAllocationClass::Ordinary)?;
            }
            composite_stage.set_locator_generation(locator_generation)?;
            let physical_bytes = crate::journal::extent_frame_bytes(encoded_bytes)
                .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
            let audit_count = usize::from(frame.audit_count());
            let next_transitions = runtime
                .suffix_transitions
                .checked_add(self.command_count)
                .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
            let next_commands = runtime
                .suffix_commands
                .checked_add(self.command_count)
                .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
            let next_audits = runtime
                .suffix_audits
                .checked_add(audit_count)
                .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
            let next_bytes = runtime
                .suffix_bytes
                .checked_add(encoded_bytes)
                .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
            let next_physical_bytes = runtime
                .suffix_physical_bytes
                .checked_add(physical_bytes)
                .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
            let next_unpublished_commands = runtime
                .unpublished_commands
                .checked_add(self.command_count)
                .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
            let next_unpublished_transitions = runtime
                .unpublished_transitions
                .checked_add(self.command_count)
                .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
            let next_unpublished_audits = runtime
                .unpublished_audits
                .checked_add(audit_count)
                .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
            let next_unpublished_bytes = runtime
                .unpublished_bytes
                .checked_add(encoded_bytes)
                .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
            if checkpoint_transitions.saturating_add(next_transitions)
                > crate::journal::MAX_JOURNAL_SUFFIX_TRANSITIONS
                || checkpoint_bytes.saturating_add(next_bytes)
                    > crate::journal::MAX_JOURNAL_SUFFIX_BYTES
                || !crate::journal::frame_and_footer_fit(
                    self.shared.extent_profile,
                    runtime.suffix_physical_bytes,
                    runtime.extent_frames,
                    physical_bytes,
                )
                || next_unpublished_transitions > crate::journal::MAX_JOURNAL_TRANSITIONS
                || next_unpublished_bytes > self.shared.extent_profile.max_frame_bytes()
            {
                return Err(storage_error(StorageErrorKind::LimitExceeded));
            } else {
                let frame_hash = frame.frame_hash();
                let predecessor_sequence = runtime.last_sequence;
                let predecessor_administration_sequence = runtime.last_administration_sequence;
                let previous_hash = runtime.last_hash;
                let placement =
                    crate::journal::frame_placement_after(runtime.suffix_physical_bytes, &frame)
                        .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
                // The overlay holds each segment's history stub; the frame and
                // its checkpoint keep the segment (ADR-0263 Decision 4).
                let segment_summaries =
                    composite_stage.represent_segments(crate::history_stub::StubLocator {
                        database_id: runtime.database_id,
                        generation: runtime.lane.generation(),
                        placement,
                    })?;
                let (mut composite_successor, checkpoint_mutations) = composite_stage
                    .seal_encoded_frame_with_mutations(
                        riffdb_storage_api::CompositeFrameKindV1::Command,
                        runtime.database_id,
                        predecessor_sequence,
                        Some(last_sequence),
                        predecessor_administration_sequence,
                        last_administration_sequence,
                        command_count,
                        encoded_bytes,
                        previous_hash,
                        frame_hash,
                    )?;
                let checkpoint_mutations = crate::changelog_v3_cursor::SourceMutations::try_new(
                    checkpoint_mutations,
                    LocatorAllocationClass::Ordinary,
                )?;
                self.shared.note_pending_frame(
                    runtime.database_id,
                    frame_hash,
                    &checkpoint_mutations,
                );
                // A stage rebuilt after a checkpoint rebase re-derives its
                // mutations from the frame; the recorded binding must still match.
                if checkpoint_rebased
                    && runtime.prepare_changelog_successor(
                        changelog_predecessor,
                        riffdb_storage_api::ChangelogAttributionV3::JournaledApplicationGroup,
                        DualFrontier::new(Some(last_sequence), last_administration_sequence),
                        &checkpoint_mutations,
                    )? != changelog_successor
                {
                    self.shared.fence_writes(None);
                    return Err(storage_error(StorageErrorKind::InvariantViolation));
                }
                composite_successor.append_changelog_source(
                    changelog_successor,
                    riffdb_storage_api::ChangelogAttributionV3::JournaledApplicationGroup,
                    checkpoint_mutations.clone(),
                    encoded_bytes,
                )?;
                let composite_successor = OwnedCapacitySharedV1::new(composite_successor);
                let retained_frame = frame.clone();
                if changelog_successor.is_none()
                    || !crate::source_continuation::SourceContinuationFootprint::composite(
                        predecessor_administration_sequence,
                        &checkpoint_mutations,
                    )
                    .is_append_only()
                {
                    self.shared.invalidate_source_continuation();
                }
                crate::source_usage_footprint::SourceUsageFootprint::require_no_source_overlay(
                    &checkpoint_mutations,
                )?;
                let receipt = runtime.lane.submit(frame).map_err(journal_io_error)?;
                runtime.changelog_history = changelog_successor.map(|(_, history)| history);
                runtime.last_sequence = Some(last_sequence);
                runtime.last_administration_sequence = last_administration_sequence;
                runtime.last_hash = frame_hash;
                runtime.suffix_transitions = next_transitions;
                runtime.suffix_commands = next_commands;
                runtime.suffix_audits = next_audits;
                runtime.suffix_bytes = next_bytes;
                runtime.suffix_physical_bytes = next_physical_bytes;
                runtime.extent_frames = runtime.extent_frames.saturating_add(1);
                runtime.suffix_frames.push(ValidatedCheckpointFrame {
                    source_reclamation: None,
                    segment_summaries: Arc::from(segment_summaries),
                    extent_generation: runtime.lane.generation(),
                    placement,
                    database_id: runtime.database_id,
                    predecessor_sequence,
                    covered_sequence: Some(last_sequence),
                    predecessor_administration_sequence,
                    covered_administration_sequence: last_administration_sequence,
                    previous_hash,
                    frame_hash,
                    transition_count: command_count,
                    command_count,
                    audit_count: u16::try_from(audit_count)
                        .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?,
                    encoded: retained_frame,
                    mutations: checkpoint_mutations,
                    changelog_binding: changelog_successor.map(|(binding, _)| binding),
                });
                runtime.unpublished_transitions = next_unpublished_transitions;
                runtime.unpublished_commands = next_unpublished_commands;
                runtime.unpublished_audits = next_unpublished_audits;
                runtime.unpublished_bytes = next_unpublished_bytes;
                progress_note = self.shared.journal_progress_note(runtime);
                (
                    Some(receipt),
                    encoded_bytes,
                    audit_count,
                    predecessor_administration_sequence,
                    true,
                    Some(composite_successor),
                )
            }
        };
        // Progress is published at each frame append (ADR-0317 Amendment 2
        // item 4); starting a preparation never fails the admission.
        if let Some((progress, spare_header)) = progress_note {
            let _ = self.shared.note_journal_progress(progress, spare_header);
        }
        if let Some(composite_successor) = composite_successor.as_ref()
            && let Err(error) = self.shared.install_private_composite_successor(
                &self.composite_predecessor,
                composite_successor,
            )
        {
            self.shared.fence_writes(error.capacity_refusal());
            return Err(error);
        }
        let successor = self.composite_predecessor.checkpoint_root_shared();
        let publication_ticket = if journaled {
            let journal_receipt = receipt
                .as_ref()
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
                .clone();
            let published = composite_successor
                .take()
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
            let payload = PendingPublicationPayload::Command(CommandPublication {
                successor: (successor).clone(),
                transient_deltas: std::mem::take(&mut self.transient_deltas),
                command_count: self.command_count,
                encoded_bytes,
                first_sequence,
                last_sequence,
                predecessor_administration_sequence,
                last_administration_sequence,
                audit_count,
                composite_predecessor: (self.composite_predecessor).clone(),
                composite_successor: published,
            });
            Some(
                match self.shared.register_publication(journal_receipt, payload) {
                    Ok(ticket) => ticket,
                    Err(error) => {
                        self.shared.fence_writes(error.capacity_refusal());
                        return Err(error);
                    }
                },
            )
        } else {
            None
        };
        // Registration is part of sealing: releasing the sole-writer lease
        // first would let a later service-audit frame enter the publication
        // queue ahead of this already-submitted command frame.
        let pipeline_drain_required = self.shared.async_checkpoint_installation_pending()?;
        self.shared.finish_source_requested_publication()?;
        let reached_ceiling = self.command_count
            >= riffdb_storage_api::MAX_GROUPED_WRITE_TRANSITIONS
            || self.semantic_bytes >= riffdb_storage_api::MAX_STAGED_WRITE_BYTES
            || self.reserved_encoded_bytes >= riffdb_storage_api::MAX_STAGED_WRITE_BYTES
            || encoded_bytes >= riffdb_storage_api::MAX_STAGED_WRITE_BYTES;
        crate::journal::record_epoch_seal_reason(reached_ceiling);
        self.completed = true;
        drop(self.lease.take());
        #[cfg(feature = "test-fixtures")]
        if let Some(controller) = &self.shared.test_controller {
            controller
                .checkpoint_test_pause(crate::hooks::RedbCheckpointTestPoint::AfterCommandSeal);
        }
        Ok(RedbSubmittedCommandFence {
            shared: Arc::clone(&self.shared),
            receipt,
            successor,
            applied: std::mem::take(&mut self.applied),
            transient_deltas: std::mem::take(&mut self.transient_deltas),
            command_count: self.command_count,
            last_sequence,
            predecessor_administration_sequence,
            last_administration_sequence,
            journaled,
            pipeline_drain_required,
            publication_ticket,
            completed: false,
        })
    }
}

impl SharedRedb {
    pub(crate) fn derived_if_open(&self) -> Option<&OwnedCapacitySharedV1<EngineOwner<Database>>> {
        self.derived.get()
    }

    pub(crate) fn checkpoint_published_journal_suffix_for_barrier(
        self: &Arc<Self>,
    ) -> Result<(), StorageError> {
        self.poll_async_checkpoint_locked(true)?;
        self.materialize_published_suffix_for_barrier(false)
    }

    fn materialize_published_suffix_for_barrier(
        self: &Arc<Self>,
        online_source: bool,
    ) -> Result<(), StorageError> {
        let Some(runtime) = self.take_published_journal_suffix_locked(true)? else {
            return Ok(());
        };
        // This barrier owns a quiescent, fully published suffix. Materializing
        // those same frames changes their location, never their membership.
        let locator_capability = match (|| {
            let covered = self.capture_or_initialize_composite_view()?;
            crate::locator_capability::LocatorCapability::try_complete_from_source(
                covered.locator_capability().require_complete()?.clone(),
                covered.locator_capability(),
                LocatorAllocationClass::Maintenance,
            )
        })() {
            Ok(capability) => capability,
            Err(error) => {
                self.restore_journal_runtime(runtime)?;
                return Err(error);
            }
        };
        let mut transaction = match self.database.begin_write() {
            Ok(transaction) => transaction,
            Err(error) => {
                self.restore_journal_runtime(runtime)?;
                return Err(transaction_error(error));
            }
        };
        transaction.set_two_phase_commit(true);
        transaction.set_quick_repair(true);
        if transaction.set_durability(Durability::Immediate).is_err() {
            let _ = transaction.abort();
            self.restore_journal_runtime(runtime)?;
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let footprint = match self.apply_published_journal_suffix_with_limits(
            &transaction,
            &runtime,
            online_source,
        ) {
            Ok(footprint) => footprint,
            Err(error) => {
                let _ = transaction.abort();
                self.restore_journal_runtime(runtime)?;
                return Err(error);
            }
        };
        // ADR-0413 Amendment 2: the barrier drain carries the due follower
        // hold advances after the suffix's last frame.
        let mut footprint = footprint;
        let carried = match self.stage_carried_hold_advances(&transaction) {
            Ok(carried) => carried,
            Err(error) => {
                let _ = transaction.abort();
                self.restore_journal_runtime(runtime)?;
                return Err(error);
            }
        };
        footprint.combine(self.carried_hold_footprint(&carried));
        if let Some(max_seq) = runtime.last_sequence
            && let Err(error) = crate::derived::checkpoint::flush_shared_to_primary_write(
                self,
                &transaction,
                max_seq,
                false,
            )
        {
            let _ = transaction.abort();
            self.restore_journal_runtime(runtime)?;
            return Err(error);
        }
        if online_source {
            changelog_source_control::crash_edge("source-drain-staged");
        }
        #[cfg(test)]
        crate::changelog_v3_journal::recovery_crash_edge("checkpoint-staged");
        self.commit_with_source_footprint_and_locator(transaction, footprint, locator_capability)?;
        carried.committed_now(&self.hold_advance_offers);
        #[cfg(test)]
        crate::changelog_v3_journal::recovery_crash_edge("checkpoint-committed");
        if online_source {
            changelog_source_control::crash_edge("source-drain-committed");
        }
        if let Err(error) = self.refresh_durable_read_frontier() {
            self.fence_writes(error.capacity_refusal());
            return Err(error);
        }
        if let Err(error) = self.finish_journal_checkpoint(runtime) {
            self.fence_writes(error.capacity_refusal());
            return Err(error);
        }
        if online_source {
            changelog_source_control::crash_edge("source-drain-anchored");
        }
        Ok(())
    }

    fn capture_or_initialize_composite_view(
        &self,
    ) -> Result<OwnedCapacitySharedV1<RedbCompositeReadView>, StorageError> {
        if let Some(private) = self
            .private_composite_frontier
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
            .as_ref()
            .cloned()
        {
            return Ok(private);
        }
        let published_hash = {
            let mut runtime = self.journal_runtime()?;
            runtime
                .as_mut()
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
                .published_hash
        };
        let mut publication = self
            .composite_publication
            .write()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        if publication.is_none() {
            let root = self
                .durable_read_frontier
                .read()
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
                .as_ref()
                .cloned()
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
            let initial =
                crate::composite_view::RedbCompositeViewBuilder::from_root(root, published_hash)?
                    .freeze();
            *publication = Some(crate::composite_view::RedbCompositePublication::new(
                initial,
            ));
        }
        let captured = publication
            .as_ref()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
            .capture()?;
        *self
            .private_composite_frontier
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))? =
            Some((captured).clone());
        Ok(captured)
    }

    fn install_private_composite_successor(
        &self,
        expected: &OwnedCapacitySharedV1<RedbCompositeReadView>,
        successor: &OwnedCapacitySharedV1<RedbCompositeReadView>,
    ) -> Result<(), StorageError> {
        let mut private = self
            .private_composite_frontier
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        if private
            .as_ref()
            .is_none_or(|current| !current.same_allocation(expected))
        {
            self.fence_writes(None);
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        *private = Some(successor.clone());
        Ok(())
    }

    fn publish_composite_successor(
        &self,
        expected: &OwnedCapacitySharedV1<RedbCompositeReadView>,
        successor: OwnedCapacitySharedV1<RedbCompositeReadView>,
    ) -> Result<(), StorageError> {
        let publication = self
            .composite_publication
            .read()
            .map_err(|_| storage_error(StorageErrorKind::CommitStatusUnknown))?;
        publication
            .as_ref()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
            .publish_successor(expected, successor)?;
        Ok(())
    }

    fn register_publication(
        &self,
        receipt: crate::journal::JournalFenceReceipt,
        payload: PendingPublicationPayload,
    ) -> Result<PublicationTicket, StorageError> {
        let id = self
            .next_publication_ticket
            .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                current.checked_add(1)
            })
            .map_err(|_| storage_error(StorageErrorKind::SequenceExhausted))?;
        let ticket = PublicationTicket {
            id,
            result: Arc::new(Mutex::new(None)),
        };
        let mut queue = self
            .publication_queue
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::CommitStatusUnknown))?;
        if queue.pending.len() >= crate::journal::MAX_JOURNAL_TRANSITIONS {
            self.fence_writes(None);
            return Err(storage_error(StorageErrorKind::LimitExceeded));
        }
        queue.pending.push_back(PendingPublication {
            ticket: ticket.clone(),
            receipt,
            payload,
            registered_at: Instant::now(),
        });
        Ok(ticket)
    }

    /// Publishes the complete already-submitted journal prefix before a direct
    /// redb transition checkpoints it.
    ///
    /// The caller owns the mutation gate, so no later journal frame can enter
    /// the queue between selecting the tail and publishing through it. Fence
    /// results remain retained on their tickets for the original callers.
    pub(crate) fn publish_pending_journal_prefix(&self) -> Result<(), StorageError> {
        let tail = self
            .publication_queue
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::CommitStatusUnknown))?
            .pending
            .back()
            .map(|pending| pending.ticket.clone());
        match tail {
            Some(tail) => self.publish_through(&tail),
            None => Ok(()),
        }
    }

    /// Publishes every durable predecessor through `target` while holding one
    /// process-local sequencing gate. Journal completion is shared between the
    /// original fence and this queue, so a later waiter can advance an earlier
    /// frame without consuming that earlier caller's typed result.
    fn publish_through(&self, target: &PublicationTicket) -> Result<(), StorageError> {
        if let Some(result) = target.result()? {
            return Ok(result);
        }
        let mut queue = self
            .publication_queue
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::CommitStatusUnknown))?;
        if let Some(result) = target.result()? {
            return Ok(result);
        }
        loop {
            let Some(pending) = queue.pending.pop_front() else {
                self.fence_writes(None);
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            };
            let id = pending.ticket.id;
            let command_publication =
                matches!(&pending.payload, PendingPublicationPayload::Command(_));
            let receipt_started = Instant::now();
            let fenced = pending.receipt.wait().map_err(journal_receipt_error);
            let receipt_elapsed = receipt_started.elapsed();
            let durable_at = fenced.as_ref().ok().map(|fence| fence.durable_at);
            let publication_started = Instant::now();
            let publication = fenced.and_then(|fence| self.publish_pending(pending.payload, fence));
            let publication_elapsed = publication_started.elapsed();
            if command_publication && publication.is_ok() {
                let _ = COMMAND_PUBLICATION_COUNT.try_update(
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                    |current| Some(current.saturating_add(1)),
                );
                record_publication_duration(
                    &COMMAND_PUBLICATION_RESIDENCE_MICROS,
                    &COMMAND_PUBLICATION_RESIDENCE_MAX_MICROS,
                    pending.registered_at.elapsed(),
                );
                record_publication_duration(
                    &COMMAND_RECEIPT_BLOCK_MICROS,
                    &COMMAND_RECEIPT_BLOCK_MAX_MICROS,
                    receipt_elapsed,
                );
                if let Some(durable_at) = durable_at {
                    record_publication_duration(
                        &COMMAND_DURABLE_TO_PUBLISH_MICROS,
                        &COMMAND_DURABLE_TO_PUBLISH_MAX_MICROS,
                        durable_at.elapsed(),
                    );
                }
                record_publication_duration(
                    &COMMAND_PUBLICATION_WORK_MICROS,
                    &COMMAND_PUBLICATION_WORK_MAX_MICROS,
                    publication_elapsed,
                );
            }
            pending.ticket.complete(publication.clone());
            if let Err(error) = publication {
                self.fence_writes(error.capacity_refusal());
                for unpublished in queue.pending.drain(..) {
                    unpublished.ticket.complete(Err(error.clone()));
                }
                return Err(error);
            }
            if id == target.id {
                return Ok(());
            }
            if id > target.id {
                self.fence_writes(None);
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
        }
    }

    fn publish_pending(
        &self,
        payload: PendingPublicationPayload,
        fence: crate::journal::JournalFence,
    ) -> Result<(), StorageError> {
        match payload {
            PendingPublicationPayload::Command(command) => {
                self.publish_pending_command(command, fence)
            }
            PendingPublicationPayload::ServiceAudit(audit) => {
                self.publish_pending_service_audit(audit, fence)
            }
        }
    }

    fn publish_pending_command(
        &self,
        mut publication: CommandPublication,
        fence: crate::journal::JournalFence,
    ) -> Result<(), StorageError> {
        if fence.covered_sequence != Some(publication.last_sequence)
            || fence.covered_administration_sequence != publication.last_administration_sequence
        {
            self.fence_writes(None);
            return Err(storage_error(StorageErrorKind::CommitStatusUnknown));
        }
        #[cfg(feature = "test-fixtures")]
        if let Some(controller) = &self.test_controller {
            controller
                .checkpoint_test_pause(crate::hooks::RedbCheckpointTestPoint::BeforePublication);
        }
        self.after_test_commit(RedbTestOperation::CommandEpochTail)?;
        let published_snapshot = (publication.composite_successor).clone();
        let mut transient = self
            .transient_indexes
            .write()
            .map_err(|_| storage_error(StorageErrorKind::CommitStatusUnknown))?;
        let prepared_generation = publication
            .composite_successor
            .locator_capability()
            .require_complete()?
            .clone();
        transient.install_locator_generation(prepared_generation)?;
        for delta in publication.transient_deltas.drain(..) {
            transient.apply_disposable_delta(delta)?;
        }
        if let Err(error) = self.publish_composite_successor(
            &publication.composite_predecessor,
            publication.composite_successor,
        ) {
            *transient = TransientIndexState::Invalid;
            self.fence_writes(error.capacity_refusal());
            return Err(error);
        }
        let mut frontier = match self.durable_read_frontier.write() {
            Ok(frontier) => frontier,
            Err(poisoned) => {
                drop(poisoned.into_inner());
                *transient = TransientIndexState::Invalid;
                self.fence_writes(None);
                return Err(storage_error(StorageErrorKind::CommitStatusUnknown));
            }
        };
        if frontier.is_none() {
            *transient = TransientIndexState::Invalid;
            self.fence_writes(None);
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        *frontier = Some((publication.successor).clone());
        drop(frontier);
        drop(transient);

        let predecessor_application;
        {
            let mut runtime_guard = self.journal_runtime()?;
            let runtime = runtime_guard
                .as_mut()
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
            if next_commit_sequence(runtime.published_sequence) != Some(publication.first_sequence)
                || runtime.published_administration_sequence
                    != publication.predecessor_administration_sequence
                || runtime.unpublished_transitions < publication.command_count
                || runtime.unpublished_commands < publication.command_count
                || runtime.unpublished_audits < publication.audit_count
                || runtime.unpublished_bytes < publication.encoded_bytes
            {
                self.fence_writes(None);
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
            predecessor_application = runtime.published_sequence;
            runtime.published_sequence = Some(publication.last_sequence);
            runtime.published_administration_sequence = publication.last_administration_sequence;
            runtime.published_hash = fence.frame_hash;
            runtime.unpublished_transitions -= publication.command_count;
            runtime.unpublished_commands -= publication.command_count;
            runtime.unpublished_audits -= publication.audit_count;
            runtime.unpublished_bytes -= publication.encoded_bytes;
            if runtime.unpublished_transitions == 0
                && runtime.unpublished_bytes == 0
                && (runtime.published_sequence != runtime.last_sequence
                    || runtime.published_administration_sequence
                        != runtime.last_administration_sequence
                    || runtime.published_hash != runtime.last_hash)
            {
                self.fence_writes(None);
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
        }
        self.observe_changelog_publication(
            riffdb_types::DualFrontier::new(
                predecessor_application,
                publication.predecessor_administration_sequence,
            ),
            riffdb_types::DualFrontier::new(
                Some(publication.last_sequence),
                publication.last_administration_sequence,
            ),
            fence.frame_hash,
            publication.command_count,
            true,
            RedbReadAccess::Composite(published_snapshot),
        );
        Ok(())
    }

    fn publish_pending_service_audit(
        &self,
        publication: ServiceAuditPublication,
        fence: crate::journal::JournalFence,
    ) -> Result<(), StorageError> {
        if fence.covered_sequence != publication.covered_sequence
            || fence.covered_administration_sequence != publication.covered_administration_sequence
        {
            self.fence_writes(None);
            return Err(storage_error(StorageErrorKind::CommitStatusUnknown));
        }
        self.after_test_commit(publication.operation)?;
        let prepared_generation = publication
            .composite_successor
            .locator_capability()
            .require_complete()?
            .clone();
        let mut transient = self
            .transient_indexes
            .write()
            .map_err(|_| storage_error(StorageErrorKind::CommitStatusUnknown))?;
        transient.install_locator_generation(prepared_generation)?;
        if let Some(delta) = publication.transient_delta {
            transient.apply_disposable_delta(delta)?;
        }
        if let Some(prune) = publication.prune {
            self.publish_retention_watermark(prune.through.get());
            transient.apply_disposable_delta(TransientIndexDelta::HistoryPruned {
                through: prune.through,
                segments: prune.segments,
            })?;
        }
        drop(transient);
        if publication.source_reclamation {
            changelog_source_control::crash_edge("reclamation-before-publication");
        }
        let published_snapshot = (publication.composite_successor).clone();
        if let Err(error) = self.publish_composite_successor(
            &publication.composite_predecessor,
            publication.composite_successor,
        ) {
            self.fence_writes(error.capacity_refusal());
            return Err(error);
        }
        let mut frontier = match self.durable_read_frontier.write() {
            Ok(frontier) => frontier,
            Err(poisoned) => {
                drop(poisoned.into_inner());
                self.fence_writes(None);
                return Err(storage_error(StorageErrorKind::CommitStatusUnknown));
            }
        };
        if frontier.is_none() {
            self.fence_writes(None);
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        *frontier = Some((publication.successor).clone());
        drop(frontier);
        {
            let mut runtime_guard = self.journal_runtime()?;
            let runtime = runtime_guard
                .as_mut()
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
            if runtime.published_sequence != publication.predecessor_sequence
                || runtime.published_administration_sequence
                    != publication.predecessor_administration_sequence
                || runtime.unpublished_transitions < publication.transition_count
                || runtime.unpublished_audits < publication.audit_count
                || runtime.unpublished_bytes < publication.encoded_bytes
            {
                self.fence_writes(None);
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
            runtime.published_sequence = publication.covered_sequence;
            runtime.published_administration_sequence = publication.covered_administration_sequence;
            runtime.published_hash = fence.frame_hash;
            runtime.unpublished_transitions -= publication.transition_count;
            runtime.unpublished_audits -= publication.audit_count;
            runtime.unpublished_bytes -= publication.encoded_bytes;
            if runtime.unpublished_transitions == 0
                && runtime.unpublished_bytes == 0
                && (runtime.published_sequence != runtime.last_sequence
                    || runtime.published_administration_sequence
                        != runtime.last_administration_sequence
                    || runtime.published_hash != runtime.last_hash)
            {
                self.fence_writes(None);
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
        }
        self.observe_changelog_publication(
            riffdb_types::DualFrontier::new(
                publication.predecessor_sequence,
                publication.predecessor_administration_sequence,
            ),
            riffdb_types::DualFrontier::new(
                publication.covered_sequence,
                publication.covered_administration_sequence,
            ),
            fence.frame_hash,
            publication.transition_count,
            true,
            RedbReadAccess::Composite(published_snapshot),
        );
        Ok(())
    }

    fn clear_composite_publication(&self) -> Result<(), StorageError> {
        if !self
            .publication_queue
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::CommitStatusUnknown))?
            .pending
            .is_empty()
        {
            self.fence_writes(None);
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        *self
            .composite_publication
            .write()
            .map_err(|_| storage_error(StorageErrorKind::CommitStatusUnknown))? = None;
        *self
            .private_composite_frontier
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::CommitStatusUnknown))? = None;
        Ok(())
    }

    fn async_checkpoint_charge(&self) -> Result<(usize, usize), StorageError> {
        let checkpoint = self
            .journal_checkpoint
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        Ok(checkpoint.as_ref().map_or((0, 0), |checkpoint| {
            (
                checkpoint.batch.transition_count,
                checkpoint.batch.encoded_bytes,
            )
        }))
    }

    fn async_checkpoint_in_flight(&self) -> Result<bool, StorageError> {
        self.journal_checkpoint
            .lock()
            .map(|checkpoint| checkpoint.is_some())
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))
    }

    /// Materialization does not change the published view or reclaim its
    /// extent. Keep bounded pipelining until the epoch-opening poll observes
    /// completion; installation then needs the existing ordered drain. The
    /// poll refuses failed completions before opening another epoch. Completion
    /// racing this seal is observed at the next epoch open.
    fn async_checkpoint_installation_pending(&self) -> Result<bool, StorageError> {
        self.journal_checkpoint
            .lock()
            .map(|checkpoint| {
                checkpoint
                    .as_ref()
                    .is_some_and(|state| state.result.is_some())
            })
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))
    }

    /// Reserves exact capacity for one already-staged frame.
    ///
    /// A checkpoint can be slower than the foreground writer. Reaching its
    /// reserved headroom is bounded backpressure, not a semantic limit error:
    /// finish the covered checkpoint, rotate the newer suffix when needed,
    /// and only then admit the frame. The caller holds the sole mutation lease,
    /// so no sibling can consume the proven capacity between this check and
    /// frame submission.
    fn ensure_journal_frame_headroom(
        self: &Arc<Self>,
        transitions: usize,
        bytes: usize,
        physical_bytes: usize,
    ) -> Result<FrameHeadroom, StorageError> {
        if transitions == 0
            || transitions > crate::journal::MAX_JOURNAL_TRANSITIONS
            || bytes == 0
            || bytes > self.extent_profile.max_frame_bytes()
            || physical_bytes == 0
            || physical_bytes > self.extent_profile.extent_data_bytes()
        {
            return Err(storage_error(StorageErrorKind::LimitExceeded));
        }
        let mut rebased = false;
        // At most: publish the pending prefix, finish the covered checkpoint,
        // start and finish a checkpoint of its newer suffix, admit the frame.
        for attempt in 0..5 {
            let (checkpoint_transitions, checkpoint_bytes) = self.async_checkpoint_charge()?;
            let charge = {
                let runtime = self.journal_runtime()?;
                let runtime = runtime
                    .as_ref()
                    .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
                JournalCapacityCharge {
                    checkpoint_transitions,
                    checkpoint_bytes,
                    suffix_transitions: runtime.suffix_transitions,
                    suffix_bytes: runtime.suffix_bytes,
                    suffix_physical_bytes: runtime.suffix_physical_bytes,
                    extent_frames: runtime.extent_frames,
                    unpublished_transitions: runtime.unpublished_transitions,
                    unpublished_bytes: runtime.unpublished_bytes,
                }
            };
            if charge.admits_for_profile(self.extent_profile, transitions, bytes, physical_bytes) {
                return Ok(FrameHeadroom {
                    rebased,
                    backpressured: attempt != 0,
                });
            }
            if charge.unpublished_transitions != 0 || charge.unpublished_bytes != 0 {
                // This caller holds the sole mutation lease. Publish only the
                // already-submitted FIFO prefix; the staged frame is not in it.
                // Otherwise a ready checkpoint cannot install and capacity
                // retries cannot make progress. The original completion owner
                // retains its ticket and still releases results in order.
                self.publish_pending_journal_prefix()?;
                continue;
            }
            if self.async_checkpoint_in_flight()? {
                self.poll_async_checkpoint_locked(true)?;
                rebased = true;
                continue;
            }
            self.maybe_start_async_checkpoint()?;
            if !self.async_checkpoint_in_flight()? {
                return Err(storage_error(StorageErrorKind::LimitExceeded));
            }
        }
        self.fence_writes(None);
        Err(storage_error(StorageErrorKind::InvariantViolation))
    }

    fn rebuild_composite_stage_for_frame(
        &self,
        predecessor: &OwnedCapacitySharedV1<RedbCompositeReadView>,
        frame: &crate::journal::EncodedJournalFrame,
    ) -> Result<crate::composite_view::RedbCompositeMutationStage, StorageError> {
        let (decoded, decoded_hash) = crate::journal::JournalFrame::decode(frame.as_bytes())
            .map_err(journal_storage_error)?;
        if decoded_hash != frame.frame_hash() {
            self.fence_writes(None);
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let class = if decoded.kind() == crate::journal::JournalFrameKind::Command {
            LocatorAllocationClass::Ordinary
        } else {
            LocatorAllocationClass::Maintenance
        };
        let mut stage =
            crate::composite_view::RedbCompositeMutationStage::from_published_with_class(
                predecessor,
                class,
            )?;
        for mutation in decoded.mutations() {
            if decoded.kind() == crate::journal::JournalFrameKind::RetentionPrune {
                stage.apply_prune(mutation)?;
            } else {
                stage.apply(mutation)?;
            }
        }
        Ok(stage)
    }

    fn poll_async_checkpoint_locked(self: &Arc<Self>, wait: bool) -> Result<(), StorageError> {
        {
            let mut checkpoint = match self.journal_checkpoint.lock() {
                Ok(checkpoint) => checkpoint,
                Err(poisoned) => {
                    drop(poisoned.into_inner());
                    self.fence_writes(None);
                    return Err(storage_error(StorageErrorKind::CommitStatusUnknown));
                }
            };
            let Some(checkpoint) = checkpoint.as_mut() else {
                return Ok(());
            };
            if checkpoint.completion.is_some() {
                let receiver = checkpoint
                    .completion
                    .as_ref()
                    .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
                let result = receiver.poll(wait);
                if let Some(result) = result {
                    checkpoint.completion = None;
                    checkpoint.result = Some(result);
                }
            }
            if let Some(Err(error)) = &checkpoint.result {
                // Quiescence is required to install a successful checkpoint,
                // not to notice failure. Pending publication must not hide an
                // observed I/O failure from the next authoritative apply.
                self.fence_writes(error.capacity_refusal());
                if error.capacity_refusal().is_some() {
                    // The writer that observes it has staged nothing yet.
                    return Err(self.fenced_write_refusal());
                }
                return Err(error.clone());
            }
        }
        self.finish_async_checkpoint_if_quiescent()
    }

    /// Makes an uncheckpointed frame's segments resolvable in memory before
    /// its overlay stubs become visible (ADR-0263 Decision 4).
    pub(super) fn note_pending_frame(
        &self,
        database_id: DatabaseId,
        frame_hash: [u8; 32],
        mutations: &crate::changelog_v3_cursor::SharedSourceMutations,
    ) {
        self.register_history_resolver(database_id);
        if let Some(resolver) = self.history_resolver.get() {
            resolver.note_pending_frame(frame_hash, mutations);
        }
    }

    /// Makes this store's retained extents resolvable for its history stubs.
    pub(super) fn register_history_resolver(&self, database_id: DatabaseId) {
        self.history_resolver.get_or_init(|| {
            crate::history_stub::HistoryResolver::register(
                database_id,
                &self.path,
                Arc::clone(&self.journal_media),
            )
        });
    }

    /// Waits for the background sealer, if one is running. A spare
    /// preparation it carries is marked urgent first, so it makes no further
    /// paced pauses (ADR-0317 Amendment 1 item 4).
    pub(super) fn join_journal_sealer(&self) {
        let handle = match self.journal_sealer.lock() {
            Ok(mut sealer) => sealer.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        };
        if let Some(handle) = handle {
            if let Some(pacing) = &handle.pacing {
                pacing.mark_urgent();
            }
            let _ = handle.handle.join();
        }
    }

    /// Whether a spare extent is published at the spare name.
    pub(super) fn journal_spare_published(&self) -> Result<bool, StorageError> {
        let spare_path = crate::journal::spare_journal_path(&self.path);
        let _spare_guard = self
            .journal_spare
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        self.journal_media
            .try_exists(&spare_path)
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))
    }

    /// Publishes the active extent's fullness and, once it reaches a quarter
    /// with no spare published or being prepared, starts the paced
    /// preparation of the next spare (ADR-0317 Amendment 1 items 1 and 2 as
    /// amended by ADR-0417). Fullness only grows within one active extent;
    /// the rotation that installs the next one resets it.
    pub(super) fn note_journal_progress(
        &self,
        progress: crate::journal::CheckpointProgress,
        spare_header: crate::journal::JournalFileHeader,
    ) -> Result<(), StorageError> {
        self.journal_progress
            .fetch_max(progress.millionths(), Ordering::AcqRel);
        if !progress.reaches_spare_preparation()
            || self.journal_spare_ready.load(Ordering::Acquire)
            || self.journal_spare_published()?
        {
            return Ok(());
        }
        self.ensure_journal_spare(spare_header)
    }

    /// A fullness or reanchor rotation that finds no published spare
    /// completes one before it takes the journal runtime (ADR-0317 Amendment
    /// 1 item 4, Amendment 2 item 3): it marks the preparation in flight
    /// urgent and joins it, then, if no spare was published, prepares one by
    /// the same scratch-name preparation, unpaced. A failed fill refuses this
    /// admission with a typed retryable error; the runtime is untouched.
    pub(super) fn complete_spare_for_rotation(
        &self,
        spare_header: &crate::journal::JournalFileHeader,
        trigger: crate::journal::RotationTrigger,
    ) -> Result<(), StorageError> {
        crate::journal::record_spare_rotation_wait(trigger);
        self.join_journal_sealer();
        if self.journal_spare_published()? {
            return Ok(());
        }
        let outcome = crate::journal::prepare_spare_extent_with_media_and_capacity(
            self.journal_media.as_ref(),
            &self.path,
            spare_header,
            &self.journal_spare,
            self.extent_profile.extent_data_bytes(),
            None,
        );
        crate::journal::record_spare_outcome(outcome.clone());
        match outcome {
            Ok(_) if self.journal_spare_published()? => {
                self.journal_spare_ready.store(true, Ordering::Release);
                Ok(())
            }
            Ok(_) => Err(storage_error(StorageErrorKind::Unavailable)),
            Err(failure) => {
                crate::journal::record_spare_fill_refusal();
                Err(rotation_preparation_refusal(failure))
            }
        }
    }

    /// Retires the installed checkpoint extent, if any, seals the extent
    /// waiting at the sealing name, and prepares the next spare, all off the
    /// writer's path. The thread first waits for the previous one, so at most
    /// one retires or seals at a time. A failure leaves the extent at its name;
    /// the next rotation or open resumes it, and a missing spare is created by
    /// the next checkpoint start instead.
    #[cfg(test)]
    pub(super) fn start_journal_sealer(
        &self,
        spare_header: crate::journal::JournalFileHeader,
    ) -> Result<(), StorageError> {
        self.start_journal_sealer_job(spare_header, SealerJob::SealAndPrepare)
    }

    pub(super) fn start_journal_sealer_job(
        &self,
        spare_header: crate::journal::JournalFileHeader,
        job: SealerJob,
    ) -> Result<(), StorageError> {
        let sealer = self
            .journal_sealer
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        self.start_journal_sealer_locked(spare_header, job, sealer)
    }

    /// Preparation demand creates no new extent-publication obligation. Reuse
    /// an unfinished job with a preparation in its chain instead of growing a
    /// chain of threads waiting for it; an unfinished job that only seals is
    /// followed by one preparing job. Rotation resets a completed spare to
    /// its actual successor header before consuming it, so repeated demand
    /// need not queue intermediate headers.
    pub(super) fn ensure_journal_spare(
        &self,
        spare_header: crate::journal::JournalFileHeader,
    ) -> Result<(), StorageError> {
        let sealer = self
            .journal_sealer
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        if sealer
            .as_ref()
            .is_some_and(|job| job.pacing.is_some() && !job.handle.is_finished())
        {
            return Ok(());
        }
        self.start_journal_sealer_locked(spare_header, SealerJob::Preparation, sealer)
    }

    fn start_journal_sealer_locked(
        &self,
        spare_header: crate::journal::JournalFileHeader,
        job: SealerJob,
        mut sealer: std::sync::MutexGuard<'_, Option<JournalSealer>>,
    ) -> Result<(), StorageError> {
        let prepare_spare = job.prepares();
        let seals = job.seals();
        let media = Arc::clone(&self.journal_media);
        let path = self.path.clone();
        let spare_lock = Arc::clone(&self.journal_spare);
        let spare_ready = Arc::clone(&self.journal_spare_ready);
        let database_id = spare_header.database_id();
        let extent_data_bytes = self.extent_profile.extent_data_bytes();
        #[cfg(feature = "test-fixtures")]
        let controller = self.test_controller.clone();
        #[cfg(feature = "test-fixtures")]
        let maintenance = controller
            .is_none()
            .then(crate::journal::ExtentMaintenanceGuard::enter);
        #[cfg(not(feature = "test-fixtures"))]
        let maintenance = Some(crate::journal::ExtentMaintenanceGuard::enter());
        crate::journal::record_extent_maintenance_job();
        let own_pacing = prepare_spare.then(|| {
            let pacing = Arc::new(crate::media::ExtentPreparationPacing::new(Arc::clone(
                &self.journal_progress,
            )));
            crate::journal::record_spare_preparation_start(pacing.start_progress());
            pacing
        });
        let job_pacing = own_pacing.clone();
        let previous = sealer.take();
        // A job chained behind a preparation keeps it reachable, so a later
        // joiner or deferral can hasten it. Only a preparing successor ends
        // its pacing; a seal-only job behind it does not (ADR-0317 Amendment
        // 2 item 4).
        let previous_pacing = previous.as_ref().and_then(|job| job.pacing.clone());
        if prepare_spare && let Some(previous_pacing) = &previous_pacing {
            previous_pacing.mark_urgent();
        }
        let pacing = own_pacing.or(previous_pacing);
        // A job that does not seal publishes no extent of its own: its seal
        // publication is the previous job's.
        let publication_complete = Arc::new(AtomicBool::new(
            !seals
                && previous
                    .as_ref()
                    .is_none_or(|job| job.publication_complete.load(Ordering::Acquire)),
        ));
        let published = Arc::clone(&publication_complete);
        let finished = Arc::new(CheckpointCompletion::default());
        let completion = CheckpointPublisher(Arc::clone(&finished));
        let handle = std::thread::Builder::new()
            .name("riffdb-journal-seal".to_string())
            .stack_size(crate::PRODUCTION_THREAD_STACK_BYTES)
            .spawn(move || {
                let _maintenance = maintenance;
                let previous_published = previous.is_none_or(|previous| {
                    let _ = previous.handle.join();
                    previous.publication_complete.load(Ordering::Acquire)
                });
                if seals {
                    #[cfg(feature = "test-fixtures")]
                    if let Some(controller) = &controller {
                        controller.checkpoint_test_pause(
                            crate::hooks::RedbCheckpointTestPoint::BeforeSealPublication,
                        );
                    }
                    let outcome = crate::journal::retire_checkpoint_extent_with_media(
                        media.as_ref(),
                        &path,
                        database_id,
                    )
                    .and_then(|()| {
                        crate::journal::seal_extent_with_media(media.as_ref(), &path, database_id)
                    });
                    if outcome.is_ok() {
                        published.store(true, Ordering::Release);
                    }
                    crate::journal::record_seal_outcome(outcome);
                } else {
                    // A preparation never retires: the extent at the
                    // checkpoint name may belong to a checkpoint still in
                    // flight, which only its installation retires.
                    published.store(previous_published, Ordering::Release);
                }
                #[cfg(feature = "test-fixtures")]
                if let Some(controller) = &controller {
                    controller.checkpoint_test_pause(
                        crate::hooks::RedbCheckpointTestPoint::BeforeSparePreparation,
                    );
                }
                if let Some(pacing) = &job_pacing {
                    let outcome = crate::journal::prepare_spare_extent_with_media_and_capacity(
                        media.as_ref(),
                        &path,
                        &spare_header,
                        &spare_lock,
                        extent_data_bytes,
                        Some(pacing),
                    );
                    if outcome.is_ok() {
                        spare_ready.store(true, Ordering::Release);
                    }
                    crate::journal::record_spare_outcome(outcome);
                }
                drop(_maintenance);
                completion.publish(Ok(()));
            })
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        *sealer = Some(JournalSealer {
            handle,
            publication_complete,
            finished,
            pacing,
        });
        Ok(())
    }

    /// Makes the checkpoint name free for the next rotation: waits for the
    /// sealer and, if a background retirement failed, retires the installed
    /// extent here.
    /// Whether an extent waits at the checkpoint or the sealing name, which a
    /// rotation must free before it takes the runtime.
    pub(super) fn journal_rotation_names_occupied(&self) -> Result<bool, StorageError> {
        for path in [
            crate::journal::checkpoint_journal_path(&self.path),
            crate::journal::sealing_journal_path(&self.path),
        ] {
            if self
                .journal_media
                .try_exists(&path)
                .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Frees the checkpoint and sealing names before a rotation takes the
    /// runtime: waits for the sealer, then retires and seals what remains. A
    /// refusal is typed and fences nothing (ADR-0417 Amendment 1 item 3): a
    /// seal past the extent file is `LimitExceeded`, an I/O failure
    /// `Unavailable`, and the extent stays at its name for the next attempt.
    pub(super) fn free_rotation_names(&self, database_id: DatabaseId) -> Result<(), StorageError> {
        self.join_journal_sealer();
        let outcome = crate::journal::retire_checkpoint_extent_with_media(
            self.journal_media.as_ref(),
            &self.path,
            database_id,
        );
        match outcome {
            Ok(()) => Ok(()),
            Err(crate::journal::JournalIoError::Corrupt) => {
                Err(storage_error(StorageErrorKind::CorruptData))
            }
            Err(failure) => {
                crate::journal::record_seal_outcome(Err(failure.clone()));
                Err(rotation_preparation_refusal(failure))
            }
        }
    }

    pub(super) fn free_checkpoint_name(&self, database_id: DatabaseId) -> Result<(), StorageError> {
        self.join_journal_sealer();
        crate::journal::retire_checkpoint_extent_with_media(
            self.journal_media.as_ref(),
            &self.path,
            database_id,
        )
        .map_err(journal_io_error)
    }

    #[cfg(test)]
    fn apply_published_journal_suffix(
        &self,
        transaction: &WriteTransaction,
        runtime: &JournalRuntime,
    ) -> Result<crate::source_continuation::SourceContinuationFootprint, StorageError> {
        self.apply_published_journal_suffix_with_limits(transaction, runtime, false)
    }

    fn apply_published_journal_suffix_with_limits(
        &self,
        transaction: &WriteTransaction,
        runtime: &JournalRuntime,
        bounded_direct: bool,
    ) -> Result<crate::source_continuation::SourceContinuationFootprint, StorageError> {
        let v3 = crate::changelog_v3_journal::has_write_recovery_roots(transaction)?;
        let mut footprint = if v3 {
            crate::source_continuation::SourceContinuationFootprint::fresh()
        } else {
            crate::source_continuation::SourceContinuationFootprint::unknown()
        };
        // The drained frames become history stubs, which must resolve.
        self.register_history_resolver(runtime.database_id);
        // `visit` may run for no frame at all; the chain then has nothing to
        // bind. A chained frame defers its root post-check to `finish` below.
        let chain = std::cell::RefCell::new(
            crate::changelog_v3_journal::ChainedFrameMaterialization::default(),
        );
        let visit = |frame: &crate::journal::JournalFrame,
                     locator: Option<crate::history_stub::StubLocator>| {
            if v3 || crate::changelog_v3_journal::has_receipt_source(frame) {
                let (_, checked) = chain
                    .borrow_mut()
                    .materialize_for_continuation(transaction, frame, locator)
                    .map_err(|_| crate::journal::JournalIoError::Corrupt)?;
                footprint.combine(checked);
            } else {
                chain
                    .borrow_mut()
                    .break_chain(transaction)
                    .map_err(|_| crate::journal::JournalIoError::Corrupt)?;
                for mutation in frame.mutations() {
                    crate::journal::apply_located_mutation(transaction, mutation, locator)?;
                }
            }
            Ok(())
        };
        let scanned = if bounded_direct {
            crate::journal::scan_online_source_suffix_with_media(
                self.journal_media.as_ref(),
                &crate::journal::journal_path(&self.path),
                runtime.database_id,
                visit,
            )
        } else {
            crate::journal::scan_located_journal_with_media(
                self.journal_media.as_ref(),
                &crate::journal::journal_path(&self.path),
                runtime.database_id,
                visit,
            )
        }
        .map_err(journal_io_error)?
        .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        let (header, tail) = scanned;
        if header.database_id() != runtime.database_id
            || tail.incomplete_tail
            || tail.last_sequence != runtime.last_sequence
            || tail.last_administration_sequence != runtime.last_administration_sequence
            || tail.last_hash != runtime.last_hash
            || tail.transition_count != runtime.suffix_transitions
            || tail.command_count != runtime.suffix_commands
            || tail.audit_count != runtime.suffix_audits
        {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        chain.into_inner().finish(transaction)?;
        Ok(footprint)
    }

    fn take_published_journal_suffix_locked(
        &self,
        force: bool,
    ) -> Result<Option<JournalRuntime>, StorageError> {
        let mut runtime = self
            .journal_runtime
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        let Some(current) = runtime.as_ref() else {
            return Ok(None);
        };
        if current.unpublished_transitions != 0 || current.unpublished_bytes != 0 {
            if force {
                // Another lane can acquire the mutation gate after private
                // staging releases it but before the journal fence publishes.
                // The predecessor remains authoritative, so this is bounded
                // transient backpressure rather than an integrity failure.
                return Err(storage_error(StorageErrorKind::Unavailable));
            }
            return Ok(None);
        }
        let overlay_bytes = if current.suffix_transitions == 0 {
            0
        } else {
            self.published_overlay_charged_bytes()?
        };
        if !force
            && !current.reanchor_required
            && current.suffix_transitions < journal_checkpoint_start_transitions()
            && current.suffix_bytes < JOURNAL_CHECKPOINT_START_BYTES
            && overlay_bytes < JOURNAL_CHECKPOINT_START_OVERLAY_BYTES
        {
            return Ok(None);
        }
        Ok(runtime.take())
    }

    fn finish_journal_checkpoint(&self, runtime: JournalRuntime) -> Result<(), StorageError> {
        let checkpoint = self.capture_checkpoint_root()?;
        let checkpoint_database_id = read_identity_from_read_transaction(&checkpoint)?;
        let checkpoint_sequence = read_commit_tail(&checkpoint)?;
        let checkpoint_administration_sequence = read_administration_tail(&checkpoint)?;
        if checkpoint_database_id != runtime.database_id
            || checkpoint_sequence < runtime.last_sequence
            || checkpoint_administration_sequence < runtime.last_administration_sequence
        {
            self.fence_writes(None);
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        if let Err(error) = crate::journal::advance_journal_anchor_with_media(
            self.journal_media.as_ref(),
            &crate::journal::journal_path(&self.path),
            &crate::journal::JournalFileHeader::with_frontiers(
                runtime.database_id,
                checkpoint_sequence,
                checkpoint_administration_sequence,
                runtime.last_hash,
            ),
        ) {
            // A full device names the fence's cause (`ADR-0420` decision 8).
            let error = journal_io_error(error);
            self.fence_writes(error.capacity_refusal());
            return Err(error);
        }
        let mut frontier = match self.durable_read_frontier.write() {
            Ok(frontier) => frontier,
            Err(poisoned) => {
                drop(poisoned.into_inner());
                self.fence_writes(None);
                return Err(storage_error(StorageErrorKind::CommitStatusUnknown));
            }
        };
        if frontier.is_none() {
            self.fence_writes(None);
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        *frontier = Some(checkpoint);
        drop(frontier);
        self.clear_composite_publication()?;
        // The direct writer published every submitted fence before taking
        // this runtime. Its complete anchor update leaves the physical cursor
        // unchanged. Keep only that cursor's owner; semantic state is discarded
        // and must be reconstructed by the ordinary fully checked open path.
        if Arc::strong_count(&runtime.lane) == 1
            && runtime
                .lane
                .owns_current_file(
                    self.journal_media.as_ref(),
                    &crate::journal::journal_path(&self.path),
                )
                .map_err(journal_io_error)?
        {
            let mut idle = self
                .idle_journal_lane
                .lock()
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
            if idle.is_some() {
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
            *idle = Some(IdleJournalLane {
                lane: runtime.lane,
                database_id: runtime.database_id,
                physical_bytes: runtime.suffix_physical_bytes,
                extent_frames: runtime.extent_frames,
            });
        }
        self.note_journal_checkpoint_finished();
        crate::locator_snapshot::schedule_persist_for_shared(self);
        Ok(())
    }

    pub(crate) fn refresh_durable_read_frontier(&self) -> Result<(), StorageError> {
        let mut frontier = self
            .durable_read_frontier
            .write()
            .map_err(|_| storage_error(StorageErrorKind::CommitStatusUnknown))?;
        if frontier.is_some() {
            *frontier = Some(self.capture_checkpoint_root()?);
        }
        Ok(())
    }

    fn restore_journal_runtime(&self, runtime: JournalRuntime) -> Result<(), StorageError> {
        let mut current = self
            .journal_runtime
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        if current.is_some() {
            self.fence_writes(None);
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        *current = Some(runtime);
        Ok(())
    }
}

pub(crate) fn read_commit_tail(
    transaction: &ReadTransaction,
) -> Result<Option<CommitSequence>, StorageError> {
    read_commit_tail_profiled(transaction).map(|(head, _)| head)
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct CommitTailProfileV1 {
    pub(crate) physical_bytes: u64,
    pub(crate) logical_commands: u64,
}

fn read_commit_tail_profiled(
    transaction: &ReadTransaction,
) -> Result<(Option<CommitSequence>, CommitTailProfileV1), StorageError> {
    let commits = transaction.open_table(COMMITS).map_err(table_error)?;
    let events = transaction.open_table(EVENTS).map_err(table_error)?;
    let retained = crate::command_authority::command_authority_head_profiled(&commits, &events)?;
    let profile = CommitTailProfileV1 {
        physical_bytes: retained.physical_bytes,
        logical_commands: retained.logical_commands,
    };
    let watermark = crate::retention::load_watermark(transaction)?
        .map(|watermark| watermark.watermark_sequence())
        .unwrap_or(0);
    if watermark == 0 {
        return Ok((retained.head, profile));
    }
    let pruned = CommitSequence::new(watermark)
        .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
    let head = match retained.head {
        Some(retained) if retained <= pruned => Err(storage_error(StorageErrorKind::CorruptData)),
        Some(retained) => Ok(Some(retained)),
        None => Ok(Some(pruned)),
    }?;
    Ok((head, profile))
}

pub(crate) fn read_administration_tail(
    transaction: &ReadTransaction,
) -> Result<Option<AdministrationSequence>, StorageError> {
    let physical = transaction
        .open_table(AUDIT)
        .map_err(table_error)?
        .last()
        .map_err(precommit_storage_error)?
        .map(|(key, _)| crate::keys::decode_audit_key(key.value()))
        .transpose()
        .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
    let commits = transaction.open_table(COMMITS).map_err(table_error)?;
    let command = match commits.last().map_err(precommit_storage_error)? {
        None => None,
        Some((_, encoded)) => match crate::history_stub::decode_segment_value(encoded.value()) {
            Ok(segment) => Some(segment.value().last_administration_sequence()),
            Err(error)
                if error.kind()
                    == riffdb_storage_api::DurableCodecErrorKind::UnexpectedRecordType =>
            {
                None
            }
            Err(error) => return Err(crate::error::codec_error(error)),
        },
    };
    match (physical, command) {
        (Some(physical), Some(command)) if physical == command => {
            Err(storage_error(StorageErrorKind::CorruptData))
        }
        (Some(physical), Some(command)) => Ok(Some(physical.max(command))),
        (Some(sequence), None) | (None, Some(sequence)) => Ok(Some(sequence)),
        (None, None) => Ok(None),
    }
}

fn next_commit_sequence(sequence: Option<CommitSequence>) -> Option<CommitSequence> {
    sequence.map_or(Some(CommitSequence::first()), CommitSequence::checked_next)
}

fn journal_storage_error(error: crate::journal::JournalCodecError) -> StorageError {
    let kind = if error == crate::journal::JournalCodecError::LimitExceeded {
        StorageErrorKind::LimitExceeded
    } else {
        StorageErrorKind::InvariantViolation
    };
    storage_error(kind)
}

/// A legacy durability journal is another release's format (`ADR-0407`
/// decision 4, `ADR-0399` decision 3): refused with this release's only
/// remedy for an earlier format, never migrated, and never naming a path.
/// A legacy (pre-extent) durability journal is another release's format
/// (`ADR-0407` decision 4, `ADR-0399` decision 3), wherever it is read.
pub(crate) fn legacy_journal_error() -> StorageError {
    StorageError::incompatible_format(
        riffdb_storage_api::FormatRemedy::CreateNewDatabase,
        riffdb_storage_api::FormatRefusalCause::EarlierRelease,
    )
}

pub(crate) fn journal_io_error(error: crate::journal::JournalIoError) -> StorageError {
    match error {
        crate::journal::JournalIoError::Corrupt => storage_error(StorageErrorKind::CorruptData),
        crate::journal::JournalIoError::LegacyFormat => legacy_journal_error(),
        crate::journal::JournalIoError::Capacity => storage_error(StorageErrorKind::LimitExceeded),
        crate::journal::JournalIoError::StorageExhausted => {
            StorageError::capacity_refused(StorageCapacityRefusal::StorageExhausted)
        }
        crate::journal::JournalIoError::Io | crate::journal::JournalIoError::Stopped => {
            storage_error(StorageErrorKind::CommitStatusUnknown)
        }
    }
}

/// A frame's group-sync failure, read from its receipt. The frame may be on
/// media, so its outcome is unknown; exhausted storage is why when the device
/// was full (`ADR-0420` decision 8), and the fence it causes refuses later
/// writes as such.
pub(crate) fn journal_receipt_error(error: crate::journal::JournalIoError) -> StorageError {
    match error {
        crate::journal::JournalIoError::StorageExhausted => {
            storage_error(StorageErrorKind::CommitStatusUnknown)
                .with_capacity_refusal(StorageCapacityRefusal::StorageExhausted)
        }
        other => journal_io_error(other),
    }
}

pub(crate) fn recovery_journal_error(error: crate::journal::JournalIoError) -> StorageError {
    match error {
        crate::journal::JournalIoError::Corrupt => storage_error(StorageErrorKind::CorruptData),
        crate::journal::JournalIoError::LegacyFormat => legacy_journal_error(),
        crate::journal::JournalIoError::Capacity => storage_error(StorageErrorKind::LimitExceeded),
        crate::journal::JournalIoError::StorageExhausted => {
            StorageError::capacity_refused(StorageCapacityRefusal::StorageExhausted)
        }
        crate::journal::JournalIoError::Io | crate::journal::JournalIoError::Stopped => {
            storage_error(StorageErrorKind::Unavailable)
        }
    }
}

impl DeferredCommandFence for RedbSubmittedCommandFence {
    fn requires_pipeline_drain(&self) -> bool {
        command_fence_requires_pipeline_drain(self.journaled, self.pipeline_drain_required)
    }

    fn try_wait(
        &mut self,
    ) -> Result<Option<Vec<riffdb_storage_api::AuditedCommittedBatchV1>>, StorageError> {
        (|| {
            if !self.journaled {
                return self.publish_direct().map(Some);
            }
            let fenced = self
                .receipt
                .as_ref()
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
                .try_wait()
                .map_err(journal_receipt_error)?;
            let Some(fenced) = fenced else {
                return Ok(None);
            };
            self.receipt.take();
            self.publish_fenced(fenced).map(Some)
        })()
    }

    fn wait(mut self) -> Result<Vec<riffdb_storage_api::AuditedCommittedBatchV1>, StorageError> {
        if !self.journaled {
            return self.publish_direct();
        }
        let fenced = self
            .receipt
            .take()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
            .wait()
            .map_err(journal_receipt_error)?;
        self.publish_fenced(fenced)
    }
}

const fn command_fence_requires_pipeline_drain(
    journaled: bool,
    checkpoint_installation_pending: bool,
) -> bool {
    !journaled || checkpoint_installation_pending
}

impl RedbSubmittedCommandFence {
    fn publish_direct(
        &mut self,
    ) -> Result<Vec<riffdb_storage_api::AuditedCommittedBatchV1>, StorageError> {
        self.publish_successor(true)?;
        self.shared.clear_composite_publication()?;
        let predecessor_application;
        {
            let mut runtime_guard = self.shared.journal_runtime()?;
            let runtime = runtime_guard
                .as_mut()
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
            let first_sequence = self
                .applied
                .first()
                .map(riffdb_storage_api::UnpublishedAuditedBatchV1::first_commit_sequence);
            if runtime.unpublished_transitions != 0
                || runtime.unpublished_bytes != 0
                || runtime.published_sequence != runtime.last_sequence
                || runtime.published_administration_sequence != runtime.last_administration_sequence
                || runtime.published_hash != runtime.last_hash
                || next_commit_sequence(runtime.published_sequence) != first_sequence
                || runtime.published_administration_sequence
                    != self.predecessor_administration_sequence
            {
                self.shared.fence_writes(None);
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
            predecessor_application = runtime.published_sequence;
            runtime.last_sequence = Some(self.last_sequence);
            runtime.published_sequence = Some(self.last_sequence);
            runtime.last_administration_sequence = self.last_administration_sequence;
            runtime.published_administration_sequence = self.last_administration_sequence;
            runtime.reanchor_required = true;
        }
        // ADR-0100 §1: the direct `Immediate` singleton path publishes a
        // single-group frame with no covering journal flush.
        self.shared.observe_changelog_publication(
            riffdb_types::DualFrontier::new(
                predecessor_application,
                self.predecessor_administration_sequence,
            ),
            riffdb_types::DualFrontier::new(
                Some(self.last_sequence),
                self.last_administration_sequence,
            ),
            [0; 32],
            self.command_count,
            false,
            RedbReadAccess::Durable((self.successor).clone()),
        );
        self.finish_applied()
    }

    fn publish_fenced(
        &mut self,
        fenced: crate::journal::JournalFence,
    ) -> Result<Vec<riffdb_storage_api::AuditedCommittedBatchV1>, StorageError> {
        if fenced.covered_sequence != Some(self.last_sequence)
            || fenced.covered_administration_sequence != self.last_administration_sequence
        {
            self.shared.fence_writes(None);
            return Err(storage_error(StorageErrorKind::CommitStatusUnknown));
        }
        let ticket = self
            .publication_ticket
            .as_ref()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        self.shared.publish_through(ticket)?;
        self.finish_applied()
    }

    fn publish_successor(&mut self, run_test_hook: bool) -> Result<(), StorageError> {
        if run_test_hook {
            self.shared
                .after_test_commit(RedbTestOperation::CommandEpochTail)?;
        }
        let mut transient = self
            .shared
            .transient_indexes
            .write()
            .map_err(|_| storage_error(StorageErrorKind::CommitStatusUnknown))?;
        transient.install_locator_generation(
            self.successor
                .locator_capability()
                .require_complete()?
                .clone(),
        )?;
        let mut frontier = self
            .shared
            .durable_read_frontier
            .write()
            .map_err(|_| storage_error(StorageErrorKind::CommitStatusUnknown))?;
        if frontier.is_none() {
            self.shared.fence_writes(None);
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        *frontier = Some((self.successor).clone());
        drop(frontier);
        for delta in self.transient_deltas.drain(..) {
            transient.apply_disposable_delta(delta)?;
        }
        Ok(())
    }

    fn finish_applied(
        &mut self,
    ) -> Result<Vec<riffdb_storage_api::AuditedCommittedBatchV1>, StorageError> {
        let mut committed = Vec::with_capacity(self.applied.len());
        for batch in self.applied.drain(..) {
            let (outcomes, terminals) = batch.into_parts();
            let durability = outcomes
                .first()
                .map(riffdb_storage_api::StoredOutcomeV1::durability_mode)
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
            let batch = riffdb_storage_api::CommittedBatchV1::new(outcomes, durability)
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
            committed.push(
                riffdb_storage_api::AuditedCommittedBatchV1::new(batch, terminals)
                    .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?,
            );
        }
        self.completed = true;
        Ok(committed)
    }
}

impl Drop for RedbSubmittedCommandFence {
    fn drop(&mut self) {
        if !self.completed {
            self.shared.fence_writes(None);
            if let Ok(mut state) = self.shared.transient_indexes.write() {
                *state = TransientIndexState::Invalid;
            }
        }
    }
}

impl riffdb_storage_api::DeferredServiceAuditFence for RedbSubmittedServiceAuditFence {
    fn try_wait(
        &mut self,
    ) -> Result<Option<Vec<riffdb_storage_api::ServiceAuditAppendResult>>, StorageError> {
        let fenced = self
            .receipt
            .as_ref()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
            .try_wait()
            .map_err(journal_receipt_error)?;
        let Some(fenced) = fenced else {
            return Ok(None);
        };
        self.receipt.take();
        self.publish_fenced(fenced).map(Some)
    }

    fn wait(
        mut self: Box<Self>,
    ) -> Result<Vec<riffdb_storage_api::ServiceAuditAppendResult>, StorageError> {
        let fenced = self
            .receipt
            .take()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
            .wait()
            .map_err(journal_receipt_error)?;
        self.publish_fenced(fenced)
    }
}

impl RedbSubmittedServiceAuditFence {
    pub(crate) fn source_successor(
        &self,
    ) -> Option<(OwnedCapacitySharedV1<RedbCompositeReadView>, u64)> {
        self.source_successor.clone()
    }

    /// Waits for the group sync, then publishes through this frame. A
    /// labelled `ADR-0418` transition reaches its group-sync kill point
    /// between the two.
    pub(crate) fn wait_labelled(
        mut self,
        label: Option<crate::journal::transition_kill::TransitionLabel>,
    ) -> Result<(), StorageError> {
        let fenced = self
            .receipt
            .take()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
            .wait()
            .map_err(journal_receipt_error)?;
        if let Some(label) = label {
            crate::journal::transition_kill::reach(
                label,
                crate::journal::transition_kill::TransitionKillStep::AfterGroupSync,
            );
        }
        self.publish_fenced(fenced).map(|_| ())
    }

    fn publish_fenced(
        &mut self,
        fenced: crate::journal::JournalFence,
    ) -> Result<Vec<riffdb_storage_api::ServiceAuditAppendResult>, StorageError> {
        if fenced.covered_sequence != self.covered_sequence
            || fenced.covered_administration_sequence != self.covered_administration_sequence
        {
            self.shared.fence_writes(None);
            return Err(storage_error(StorageErrorKind::CommitStatusUnknown));
        }
        self.shared.publish_through(&self.publication_ticket)?;
        self.completed = true;
        self.results
            .take()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))
    }
}

impl Drop for RedbSubmittedServiceAuditFence {
    fn drop(&mut self) {
        if !self.completed {
            self.shared.fence_writes(None);
        }
    }
}

impl Drop for RedbDurabilityEpoch {
    fn drop(&mut self) {
        if !self.completed && self.has_unpublished_state() {
            self.shared.fence_writes(None);
            if let Ok(mut state) = self.shared.transient_indexes.write() {
                *state = TransientIndexState::Invalid;
            }
        }
    }
}

impl RedbWriteAccess {
    /// Refuses unless this store's catalog is V3, the only one whose saga rows
    /// are V2 and whose pinned compensations write the V8 capsule
    /// (`ADR-0381` decisions 1 and 10).
    pub(crate) fn require_catalog_v3_saga_rows(&self) -> Result<(), StorageError> {
        match crate::saga::saga_row_format_for_shared(&self.shared)? {
            riffdb_types::SagaRowFormatV1::V2 => Ok(()),
            riffdb_types::SagaRowFormatV1::V1 => {
                Err(storage_error(StorageErrorKind::InvariantViolation))
            }
        }
    }

    pub(crate) fn service_audit_sequences(
        &self,
        request_id: riffdb_types::RequestId,
    ) -> Result<Vec<riffdb_types::AdministrationSequence>, StorageError> {
        let mut ids = std::collections::BTreeSet::new();
        ids.insert(request_id);
        Ok(self
            .service_audit_sequences_for(&ids)?
            .remove(&request_id)
            .unwrap_or_default())
    }

    /// Loads durable service-audit sequences for many request ids with one snapshot.
    pub(crate) fn service_audit_sequences_for(
        &self,
        request_ids: &std::collections::BTreeSet<riffdb_types::RequestId>,
    ) -> Result<
        std::collections::BTreeMap<
            riffdb_types::RequestId,
            Vec<riffdb_types::AdministrationSequence>,
        >,
        StorageError,
    > {
        self.shared.note_audit_sequence_begin_read();
        let mut sequences = std::collections::BTreeMap::new();
        for &request_id in request_ids {
            let prefix = encode_audit_by_request_prefix(request_id);
            let upper = exclusive_byte_prefix_end(&prefix)
                .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
            let rows = self.read_command_range(
                crate::journal::JournalTable::AuditByRequest,
                &prefix,
                &upper,
                3,
            )?;
            let mut found = Vec::new();
            for (key, value) in rows {
                let (decoded_request, sequence) = decode_audit_by_request_key(&key)
                    .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
                let index = decode_service_audit_request_index_v1(&value)?
                    .into_parts()
                    .0;
                if decoded_request != request_id
                    || index.request_id() != request_id
                    || index.administration_sequence() != sequence
                    || found.last().is_some_and(|prior| prior >= &sequence)
                {
                    return Err(storage_error(StorageErrorKind::CorruptData));
                }
                found.push(sequence);
            }
            if found.len() > 2 {
                return Err(storage_error(StorageErrorKind::CorruptData));
            }
            sequences.insert(request_id, found);
        }
        let derived = self
            .command_locator_generation()?
            .command_audit_sequences_for(request_ids)?;
        merge_audit_sequences(&mut sequences, derived)?;
        if let Some(RedbWriteOwnership::Epoch(epoch)) = self.ownership.as_ref() {
            let mut derived = std::collections::BTreeMap::new();
            for delta in &epoch.transient_deltas {
                delta.command_audit_sequences_for(request_ids, &mut derived)?;
            }
            merge_audit_sequences(&mut sequences, derived)?;
        }
        Ok(sequences)
    }

    pub(crate) fn ensure_outbox_indexes_available(&self) -> Result<(), StorageError> {
        self.shared.pending_outbox_page(None, 0)?;
        self.shared.undelivered_outbox_page(None, 0).map(|_| ())
    }
}

fn merge_audit_sequences(
    target: &mut std::collections::BTreeMap<
        riffdb_types::RequestId,
        Vec<riffdb_types::AdministrationSequence>,
    >,
    source: std::collections::BTreeMap<
        riffdb_types::RequestId,
        Vec<riffdb_types::AdministrationSequence>,
    >,
) -> Result<(), StorageError> {
    const MAX_SERVICE_AUDIT_RECORDS_PER_REQUEST: usize = 2;
    for (request_id, source_sequences) in source {
        let sequences = target.entry(request_id).or_default();
        for sequence in source_sequences {
            if !sequences.contains(&sequence) {
                sequences.push(sequence);
            }
        }
        sequences.sort_unstable();
        if sequences.len() > MAX_SERVICE_AUDIT_RECORDS_PER_REQUEST {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
    }
    Ok(())
}

impl SharedRedb {
    fn note_audit_sequence_begin_read(&self) {
        if let Some(controller) = &self.test_controller {
            controller.observe_audit_sequence_begin_read();
        }
    }

    pub(crate) fn ensure_command_derived_indexes_ready(
        self: &Arc<Self>,
    ) -> Result<(), StorageError> {
        let access = self.begin_composite_operational_read()?;
        if access.locator_capability().is_pending() {
            crate::locator_builder::start_locator_builder(access, Some(Arc::clone(self)))?;
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        access.locator_capability().require_complete().map(|_| ())
    }

    pub(crate) fn ensure_command_derived_indexes_ready_under_mutation_lease(
        self: &Arc<Self>,
    ) -> Result<(), StorageError> {
        self.ensure_command_derived_indexes_ready()
    }

    pub(crate) fn complete_locator_indexes(
        self: &Arc<Self>,
        access: &RedbReadAccess,
        indexes: TransientIndexes,
    ) -> Result<(), StorageError> {
        let generation = indexes.locator_generation()?;
        generation.validate_source(access)?;
        if crate::locator_builder::source_construction_cancelled(access)? {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        #[cfg(feature = "test-fixtures")]
        if let Some(controller) = &self.test_controller {
            controller.checkpoint_test_pause(
                crate::hooks::RedbCheckpointTestPoint::BeforeLocatorPublicationLease,
            );
        }
        let _lease = self.mutation_gate.acquire()?;
        if crate::locator_builder::source_construction_cancelled(access)? {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        access.locator_capability().install_generation(generation)?;
        let current = self.begin_composite_operational_read()?;
        let same_source = match (access, &current) {
            (
                RedbReadAccess::Current(old) | RedbReadAccess::Durable(old),
                RedbReadAccess::Current(new) | RedbReadAccess::Durable(new),
            ) => old.same_allocation(new),
            (RedbReadAccess::Composite(old), RedbReadAccess::Composite(new)) => {
                old.same_allocation(new)
            }
            _ => false,
        };
        if same_source {
            let mut state = self
                .transient_indexes
                .write()
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
            if matches!(*state, TransientIndexState::Dormant) {
                *state = TransientIndexState::Ready(indexes);
            }
            drop(state);
            drop(_lease);
            crate::locator_snapshot::persist_for_shared(self);
            return Ok(());
        }
        // Completion remains valid for its original protected source. It must
        // not attach ancillary status derived from that source to a newer one.
        drop(_lease);
        if current.locator_capability().is_pending() {
            crate::locator_builder::start_locator_builder(current, Some(Arc::clone(self)))?;
        }
        Ok(())
    }

    pub(crate) fn ensure_transient_indexes_ready(self: &Arc<Self>) -> Result<(), StorageError> {
        {
            let state = self
                .transient_indexes
                .read()
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
            match &*state {
                TransientIndexState::Ready(_) => return Ok(()),
                TransientIndexState::Invalid => {
                    return Err(storage_error(StorageErrorKind::Unavailable));
                }
                TransientIndexState::Dormant => {}
            }
        }
        // Ancillary membership is derived from the same captured source by
        // the admitted startup worker. An indexed operation cannot turn its
        // first access into a population scan or publish an incomplete index.
        let access = self.begin_composite_operational_read()?;
        if access.locator_capability().is_pending() {
            crate::locator_builder::start_locator_builder(access, Some(Arc::clone(self)))?;
        }
        Err(storage_error(StorageErrorKind::Unavailable))
    }

    pub(crate) fn is_native_file_backend_for_snapshot(&self) -> bool {
        self.source_native_file_backend && !self.open_mode.is_private_validation()
    }

    pub(crate) fn database_path_for_snapshot(&self) -> &Path {
        &self.path
    }

    pub(crate) fn transient_indexes_read_for_snapshot(
        &self,
    ) -> Result<std::sync::RwLockReadGuard<'_, TransientIndexState>, StorageError> {
        self.transient_indexes
            .read()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))
    }

    pub(crate) fn install_snapshot_completed_indexes(
        &self,
        access: &RedbReadAccess,
        capability: &crate::locator_capability::LocatorCapability,
        indexes: TransientIndexes,
    ) -> Result<(), StorageError> {
        if matches!(
            access,
            RedbReadAccess::Current(_) | RedbReadAccess::Durable(_)
        ) {
            let epoch = self.stable_durable_root_version()?;
            *self
                .durable_locator_capability
                .write()
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))? =
                Some((epoch, capability.clone()));
        }
        let mut state = self
            .transient_indexes
            .write()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        if !matches!(*state, TransientIndexState::Dormant) {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        *state = TransientIndexState::Ready(indexes);
        Ok(())
    }

    fn pending_outbox_page(
        self: &Arc<Self>,
        after: Option<riffdb_types::EventId>,
        limit: usize,
    ) -> Result<(Vec<riffdb_types::EventId>, bool), StorageError> {
        if limit == 0 {
            return Ok((Vec::new(), false));
        }
        self.ensure_transient_indexes_ready()?;
        let state = self
            .transient_indexes
            .read()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        match &*state {
            TransientIndexState::Ready(indexes) => indexes
                .pending_outbox_page(after, limit)
                .ok_or_else(|| storage_error(StorageErrorKind::Unavailable)),
            TransientIndexState::Dormant | TransientIndexState::Invalid => {
                Err(storage_error(StorageErrorKind::Unavailable))
            }
        }
    }

    fn undelivered_outbox_page(
        self: &Arc<Self>,
        after: Option<riffdb_types::EventId>,
        limit: usize,
    ) -> Result<(Vec<riffdb_types::EventId>, bool), StorageError> {
        if limit == 0 {
            return Ok((Vec::new(), false));
        }
        self.ensure_transient_indexes_ready()?;
        let state = self
            .transient_indexes
            .read()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        match &*state {
            TransientIndexState::Ready(indexes) => indexes
                .undelivered_outbox_page(after, limit)
                .ok_or_else(|| storage_error(StorageErrorKind::Unavailable)),
            TransientIndexState::Dormant | TransientIndexState::Invalid => {
                Err(storage_error(StorageErrorKind::Unavailable))
            }
        }
    }
}

fn exclusive_byte_prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut end = prefix.to_vec();
    let position = end.iter().rposition(|byte| *byte != u8::MAX)?;
    end[position] = end[position].checked_add(1)?;
    end.truncate(position + 1);
    Some(end)
}

impl TransientIndexState {
    fn install_locator_generation(
        &mut self,
        generation: LocatorGeneration,
    ) -> Result<(), StorageError> {
        let Self::Ready(indexes) = self else {
            return Err(storage_error(StorageErrorKind::Unavailable));
        };
        indexes.install_locator_generation(generation);
        Ok(())
    }

    fn apply_disposable_delta(&mut self, delta: TransientIndexDelta) -> Result<(), StorageError> {
        let Self::Ready(indexes) = self else {
            return Err(storage_error(StorageErrorKind::Unavailable));
        };
        indexes.apply_disposable_delta(delta);
        Ok(())
    }
}

impl std::fmt::Debug for RedbStore {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("RedbStore([DORMANT])")
    }
}

impl std::fmt::Debug for RedbDormantPorts {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("RedbDormantPorts([STRUCTURALLY_OPENED])")
    }
}

impl std::fmt::Debug for RedbOperationalPorts {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("RedbOperationalPorts([OPERATIONAL])")
    }
}

impl DatabaseIdentityProbePort for RedbStore {
    fn probe_database_identity(&self) -> Result<DatabaseIdentityProbe, StorageError> {
        let transaction = self
            .shared
            .database
            .begin_read()
            .map_err(transaction_error)?;
        match classify_read_layout(&transaction)? {
            LayoutState::Empty => Ok(DatabaseIdentityProbe::NeedsInitialization),
            LayoutState::Initialized
            | LayoutState::InitializedWithoutValidatedPrefixEntityHeads => {
                read_identity_from_read_transaction(&transaction)
                    .map(DatabaseIdentityProbe::Existing)
            }
        }
    }
}

fn classify_read_layout(transaction: &redb::ReadTransaction) -> Result<LayoutState, StorageError> {
    let tables = transaction
        .list_tables()
        .map_err(precommit_storage_error)?
        .map(|table| table.name().to_owned())
        .collect::<BTreeSet<_>>();
    let multimaps = transaction
        .list_multimap_tables()
        .map_err(precommit_storage_error)?
        .map(|table| table.name().to_owned())
        .collect::<BTreeSet<_>>();
    if let Some(layout) = v3_layout::classify_read(transaction, &tables, &multimaps)? {
        return Ok(layout);
    }
    classify_table_names(tables, multimaps)
}

fn classify_write_layout(
    transaction: &redb::WriteTransaction,
) -> Result<LayoutState, StorageError> {
    let tables = transaction
        .list_tables()
        .map_err(precommit_storage_error)?
        .map(|table| table.name().to_owned())
        .collect::<BTreeSet<_>>();
    let multimaps = transaction
        .list_multimap_tables()
        .map_err(precommit_storage_error)?
        .map(|table| table.name().to_owned())
        .collect::<BTreeSet<_>>();
    if let Some(layout) = v3_layout::classify_write(transaction, &tables, &multimaps)? {
        return Ok(layout);
    }
    classify_table_names(tables, multimaps)
}

fn classify_table_names(
    tables: BTreeSet<String>,
    multimaps: BTreeSet<String>,
) -> Result<LayoutState, StorageError> {
    if tables.is_empty() && multimaps.is_empty() {
        return Ok(LayoutState::Empty);
    }
    if !multimaps.is_empty() {
        return Err(storage_error(StorageErrorKind::IncompatibleFormat));
    }

    let mut tables = tables;
    // ADR-0420 command locators are engine-derived rows outside the
    // authoritative catalog; they are classified beside the retired tables.
    for retired in [
        "idempotency_locators",
        "provenance_locators",
        "audit_by_request_locators",
        "command_locators",
    ] {
        tables.remove(retired);
    }
    let expected = TABLE_NAMES
        .iter()
        .map(|name| (*name).to_owned())
        .collect::<BTreeSet<_>>();
    // The newest additive tables are empty on install and carry no history, so
    // their absence is normalized while classifying the already-enumerated
    // predecessor layouts below. The vector and common columnar control tables
    // are installed by their registry migrations before the successor digest.
    // ADR-0244's retired locator tables were excluded explicitly above.
    // Only these exact names are normalized. No other missing or extra table is
    // hidden.
    let mut with_newest_additive = tables.clone();
    for name in [
        "vector_projection_controls",
        "columnar_projection_controls",
        "application_export_page_commitments",
    ] {
        with_newest_additive.insert(name.to_owned());
    }
    let matches =
        |candidate: &BTreeSet<String>| tables == *candidate || with_newest_additive == *candidate;
    if matches(&expected) {
        return Ok(LayoutState::Initialized);
    }
    // The immediate predecessor lacks only the authoritative reciprocal
    // evidence index. Its registry is advanced only after this empty table is
    // installed. The same migration transaction is idempotent for databases
    // that already installed vector observations before a crash.
    let mut pre_vector_index = expected.clone();
    pre_vector_index.remove("vector_evidence_index");
    if matches(&pre_vector_index) {
        return Ok(LayoutState::Initialized);
    }
    // The earlier predecessor lacks observations and their reciprocal index.
    let mut pre_vector_observations = pre_vector_index;
    pre_vector_observations.remove("vector_observations");
    if matches(&pre_vector_observations) {
        return Ok(LayoutState::Initialized);
    }
    // The earlier predecessor lacks authoritative vector evidence and
    // observations. Its registry advances only after each empty table is installed.
    let mut pre_vector_evidence = pre_vector_observations;
    pre_vector_evidence.remove("vector_evidence");
    if matches(&pre_vector_evidence) {
        return Ok(LayoutState::Initialized);
    }
    // The immediate predecessor lacks only the additive checkpoint-head proof
    // table. It is installed before startup validation without a registry
    // rotation because its values reuse the frozen EntityChainHeadV1 codec.
    let mut pre_checkpoint_entity_heads = pre_vector_evidence.clone();
    pre_checkpoint_entity_heads.remove("validated_prefix_entity_heads");
    if matches(&pre_checkpoint_entity_heads) {
        return Ok(LayoutState::InitializedWithoutValidatedPrefixEntityHeads);
    }
    // The WP-575 predecessor lacks only durable application-export operation
    // checkpoints. The table is installed before the registry advances.
    // Accept the same registry predecessor with the additive proof table
    // already installed as well: table installation and registry publication
    // are separate crash boundaries.
    let mut pre_application_export_with_checkpoint_heads = pre_vector_evidence;
    pre_application_export_with_checkpoint_heads.remove("application_export_operations");
    if matches(&pre_application_export_with_checkpoint_heads) {
        return Ok(LayoutState::Initialized);
    }
    let mut pre_application_export = pre_checkpoint_entity_heads;
    pre_application_export.remove("application_export_operations");
    if matches(&pre_application_export) {
        return Ok(LayoutState::InitializedWithoutValidatedPrefixEntityHeads);
    }
    // The immediate predecessor lacks only delete-aware entity-chain heads.
    let mut pre_entity_transitions = pre_application_export;
    pre_entity_transitions.remove("entity_chain_heads");
    if matches(&pre_entity_transitions) {
        return Ok(LayoutState::InitializedWithoutValidatedPrefixEntityHeads);
    }
    // Pre-retention layout: missing history_tombstones is migration-eligible.
    let mut pre_retention = pre_entity_transitions;
    pre_retention.remove("history_tombstones");
    if matches(&pre_retention) {
        return Ok(LayoutState::InitializedWithoutValidatedPrefixEntityHeads);
    }
    // Pre-audit-request-index layout: exactly the 21-table predecessor is
    // migration-eligible and treated as initialized for open/identity probe.
    // ensure_current_storage_format creates audit_by_request before any write path.
    let mut pre_event_route = pre_retention;
    pre_event_route.remove("event_routes");
    if matches(&pre_event_route) {
        return Ok(LayoutState::InitializedWithoutValidatedPrefixEntityHeads);
    }
    let mut pre_audit_request_index = pre_event_route;
    pre_audit_request_index.remove("audit_by_request");
    if matches(&pre_audit_request_index) {
        return Ok(LayoutState::InitializedWithoutValidatedPrefixEntityHeads);
    }
    if tables.iter().any(|name| !expected.contains(name)) {
        return Err(storage_error(StorageErrorKind::IncompatibleFormat));
    }
    Err(storage_error(StorageErrorKind::CorruptData))
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod locator_publication_tests;

#[cfg(test)]
#[path = "store_follower_tests.rs"]
mod follower_tests;

/// The binding a journaled frame records for its receipt (ADR-0263 Amendment 2
/// B4), from the successor [`JournalRuntime::prepare_changelog_successor`]
/// derived for that frame.
fn frame_changelog_binding(
    successor: Option<&(
        riffdb_storage_api::AuthoritativeTransactionBindingV3,
        riffdb_storage_api::ChangelogHistoryStateV3,
    )>,
) -> Option<crate::journal::FrameChangelogBinding> {
    successor.map(|(binding, history)| {
        crate::journal::FrameChangelogBinding::new(binding, history.lineage().catalog_digest())
    })
}

impl Drop for SharedRedb {
    fn drop(&mut self) {
        if self.bounded_startup.load(Ordering::Acquire) {
            let _ = self.drain_locator_builders_before_close(Instant::now());
        }
        drop(
            self.idle_journal_lane
                .get_mut()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take(),
        );
        // The sealer holds only the media port and paths, but a store that
        // outlived its sealing work would leave the next open to finish it.
        self.join_journal_sealer();
    }
}

#[cfg(test)]
#[path = "locator_close_preflight_tests.rs"]
mod locator_close_preflight_tests;

#[cfg(test)]
#[path = "store/retention_rotation_fixture.rs"]
mod retention_rotation_fixture;

mod configured_source_open;
pub(crate) use configured_source_open::{
    open_configured_current, read_identity_from_read_transaction,
};
use configured_source_open::{
    read_identity_from_read_transaction_for_recovery, read_identity_from_write_transaction,
};

#[path = "store/source_usage_commit.rs"]
mod source_usage_commit;
#[path = "source_usage_domain.rs"]
pub(crate) mod source_usage_domain;
#[path = "store/stage_local_write.rs"]
mod stage_local_write;
pub(crate) use stage_local_write::StageLocalWriteTransaction;
