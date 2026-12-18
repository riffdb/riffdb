//! ADR-0422 Standard follower journal runtime, pre-sync composite-view
//! validation, continuous in-place checkpoint worker, suffix backpressure,
//! extent fullness rotation, immediate extent retirement, and boot recovery.

use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread;
use std::time::{Duration, Instant};

use redb::{Durability, ReadableDatabase, ReadableTable};
use riffdb_storage_api::{
    AuthoritativeNamespaceV1 as N, AuthoritativeTransactionV3, ChangelogAttributionV3,
    ChangelogFrameV3, ChangelogHistoryPointV3, ChangelogHistoryStateV3, MAX_STAGED_COMMANDS,
    StorageError, StorageErrorKind, proto_codec::decode_replication_follower_state_v3,
};

use super::super::{
    JOURNAL_CHECKPOINT_START_BYTES, RedbCommitProfile, SharedRedb,
    journal_checkpoint_start_transitions, journal_io_error,
};
use super::{key, note_durable_transaction, stage_roots};
use crate::changelog_v3_write::{apply_mutation, check_predecessor, table_inventory, value_error};
use crate::error::{precommit_storage_error, storage_error, table_error, transaction_error};
use crate::follower_validation_view::{
    AuthoritativeReadView, FollowerOverlayView, OverlayKey, OverlayMap, check_predecessor_on_view,
    mutation_to_overlay_entry, overlay_entry_bytes, table_inventory_read,
    validate_derived_index_mutation_on_view_with_segments,
};
use crate::journal::{
    COMPACT_EXTENT_DATA_BYTES, EXTENT_DATA_OFFSET, EncodedJournalFrame, FramePlacement,
    InPlaceAnchorPoint, InPlaceCut, InPlaceTrigger, JournalFileHeader, JournalFrame,
    JournalFrameKind, JournalLane, MAX_JOURNAL_TRANSITIONS,
    advance_journal_anchor_to_cut_with_media, advance_journal_anchor_with_media,
    checkpoint_journal_path, extent_frames_upper_bound, extent_used_bytes, frame_placement_after,
    journal_path, prepare_spare_extent_with_media_and_capacity, reach_in_place_anchor_point,
    received_receipts, reset_journal_after_with_media_and_capacity, scan_extent_journal_with_media,
    sealing_journal_path, spare_journal_path,
};
use crate::layout::{
    META, META_ADMINISTRATION_SEQUENCE, META_APPLICATION_SEQUENCE, META_CLEAN_CLOSE_LIFECYCLE,
};
use crate::media::JournalMedia;

/// Result of attempting a Standard follower journaled batch apply.
pub(super) enum FollowerJournalApplyOutcome {
    /// Batch passed every Decision 3 check and was synced in the follower journal.
    Synced(ChangelogHistoryPointV3),
    /// A single receipt exceeded the profile's journal frame ceiling (e.g. a
    /// Compact follower of a Standard primary, ADR-0422 decision 2) and must
    /// take the Hardened path alone after draining the journal.
    NeedsHardenedSingleReceipt,
}

/// Overlay entry tagged with the monotonic frame id that last wrote it, so
/// checkpoint completion trims only keys not overwritten by later suffix frames.
struct VersionedOverlay {
    map: OverlayMap,
    versions: BTreeMap<OverlayKey, u64>,
    bytes: usize,
}

impl VersionedOverlay {
    fn new() -> Self {
        Self {
            map: OverlayMap::new(),
            versions: BTreeMap::new(),
            bytes: 0,
        }
    }

    fn apply_staged(&mut self, frame_id: u64, staged: OverlayMap) {
        for (k, v) in staged {
            if let Some(prev) = self.map.insert(k.clone(), v) {
                self.bytes = self.bytes.saturating_sub(overlay_entry_bytes(&k, &prev));
            }
            if let Some(cur) = self.map.get(&k) {
                self.bytes = self.bytes.saturating_add(overlay_entry_bytes(&k, cur));
            }
            self.versions.insert(k, frame_id);
        }
    }

    fn trim_through(&mut self, materialized_frame_id: u64, keys: &[OverlayKey]) {
        for k in keys {
            if self
                .versions
                .get(k)
                .is_some_and(|&ver| ver <= materialized_frame_id)
            {
                self.versions.remove(k);
                if let Some(prev) = self.map.remove(k) {
                    self.bytes = self.bytes.saturating_sub(overlay_entry_bytes(k, &prev));
                }
            }
        }
    }

    fn bytes(&self) -> usize {
        self.bytes
    }
}

struct PendingFollowerFrame {
    frame_id: u64,
    receipts: Vec<AuthoritativeTransactionV3>,
    covered_history: ChangelogHistoryStateV3,
    placement: FramePlacement,
    extent_generation: u64,
    transition_count: usize,
    encoded_bytes: usize,
    touched_keys: Vec<OverlayKey>,
}

struct FollowerJournalInner {
    materialized_history: ChangelogHistoryStateV3,
    journal_tail_history: ChangelogHistoryStateV3,
    last_journal_frame_hash: [u8; 32],
    pending_frames: VecDeque<PendingFollowerFrame>,
    pending_transitions: usize,
    pending_frame_bytes: usize,
    checkpoint_in_flight: bool,
    checkpoint_error: Option<StorageErrorKind>,
    drain_waiters: usize,
    stopping: bool,
    next_frame_id: u64,
    spare_preparing: bool,
}

struct FollowerJournalShared {
    inner: Mutex<FollowerJournalInner>,
    changed: Condvar,
    overlay: RwLock<VersionedOverlay>,
    materialized_version: AtomicU64,
    materialized_waker: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    suffix_segment_events: Mutex<BTreeMap<Box<[u8]>, bool>>,
}

impl FollowerJournalShared {
    fn current_overlay_bytes(&self) -> usize {
        self.overlay.read().map_or(0, |guard| guard.bytes())
    }
}

/// Live Standard follower journal runtime owned by `RedbFollowerApplier`.
pub(super) struct FollowerJournalRuntime {
    shared: Arc<SharedRedb>,
    state: Arc<FollowerJournalShared>,
    lane: Option<JournalLane>,
    extent_generation: u64,
    extent_next_position: usize,
    extent_frame_count: usize,
    checkpoint_worker: Option<thread::JoinHandle<()>>,
    bundle_memo: crate::command_prefix::BundleMemo,
}

/// Primary's live scheduled checkpoint overlay trigger (ADR-0435 decision 4),
/// respecting `RIFFDB_TEST_STANDARD_OVERLAY_CEILING_BYTES` when lowered.
fn follower_suffix_overlay_ceiling_bytes() -> usize {
    let base = super::super::journal_runtime::checkpoint_start_overlay_bytes();
    #[cfg(feature = "test-fixtures")]
    {
        if let Some(lowered) = crate::capacity_fixture::standard_overlay_ceiling_bytes() {
            return base.min(lowered);
        }
    }
    base
}

fn follower_suffix_transitions_ceiling() -> usize {
    journal_checkpoint_start_transitions()
}

fn follower_suffix_frame_bytes_ceiling() -> usize {
    JOURNAL_CHECKPOINT_START_BYTES
}

impl FollowerJournalRuntime {
    /// Opens the follower's active journal extent (already recovered at open)
    /// and starts the dedicated continuous in-place checkpoint worker.
    pub(super) fn open(
        shared: Arc<SharedRedb>,
        initial_history: ChangelogHistoryStateV3,
    ) -> Result<Self, StorageError> {
        let active_path = journal_path(&shared.path);
        let db_id = initial_history.lineage().database_id();
        let frontier = initial_history.tail().frontier();
        let initial_hash = initial_history.tail().history_hash();

        // Ensure an active extent exists and inspect its current anchor hash.
        let header = if shared
            .journal_media
            .try_exists(&active_path)
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
        {
            let (_, tail) = scan_extent_journal_with_media(
                shared.journal_media.as_ref(),
                &active_path,
                db_id,
                |_, _| Ok(()),
            )
            .map_err(journal_io_error)?;
            JournalFileHeader::with_frontiers(
                db_id,
                frontier.application(),
                frontier.administration(),
                tail.last_hash,
            )
        } else {
            let header = JournalFileHeader::with_frontiers(
                db_id,
                frontier.application(),
                frontier.administration(),
                initial_hash,
            );
            received_receipts::reanchor_follower_journal_in_fresh_extent_with_media(
                shared.journal_media.as_ref(),
                &shared.path,
                shared.extent_profile,
                &header,
            )
            .map_err(journal_io_error)?;
            header
        };

        let lane = JournalLane::open_with_media_and_capacity(
            shared.journal_media.as_ref(),
            &active_path,
            &header,
            shared.extent_profile.extent_data_bytes(),
            #[cfg(feature = "test-fixtures")]
            shared.test_controller.clone(),
        )
        .map_err(journal_io_error)?;
        let extent_generation = lane.generation();
        let extent_next_position = lane.initial_next_position();
        let extent_frame_count = extent_frames_upper_bound(extent_used_bytes(extent_next_position));

        let state = Arc::new(FollowerJournalShared {
            inner: Mutex::new(FollowerJournalInner {
                materialized_history: initial_history,
                journal_tail_history: initial_history,
                last_journal_frame_hash: header.checkpoint_frame_hash(),
                pending_frames: VecDeque::new(),
                pending_transitions: 0,
                pending_frame_bytes: 0,
                checkpoint_in_flight: false,
                checkpoint_error: None,
                drain_waiters: 0,
                stopping: false,
                next_frame_id: 1,
                spare_preparing: false,
            }),
            changed: Condvar::new(),
            overlay: RwLock::new(VersionedOverlay::new()),
            materialized_version: AtomicU64::new(0),
            materialized_waker: Mutex::new(None),
            suffix_segment_events: Mutex::new(BTreeMap::new()),
        });

        let worker_shared = Arc::clone(&shared);
        let worker_state = Arc::clone(&state);
        let checkpoint_worker = thread::Builder::new()
            .name("riffdb-follower-checkpoint".to_string())
            .stack_size(crate::PRODUCTION_THREAD_STACK_BYTES)
            .spawn(move || follower_checkpoint_loop(worker_shared, worker_state))
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;

        Ok(Self {
            shared,
            state,
            lane: Some(lane),
            extent_generation,
            extent_next_position,
            extent_frame_count,
            checkpoint_worker: Some(checkpoint_worker),
            bundle_memo: crate::command_prefix::BundleMemo::default(),
        })
    }

    /// ADR-0422 decision 4: the synced journal tail (never reads redb).
    pub(super) fn journal_tail_history(&self) -> Result<ChangelogHistoryStateV3, StorageError> {
        let guard = self
            .state
            .inner
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        if let Some(kind) = guard.checkpoint_error {
            return Err(storage_error(kind));
        }
        Ok(guard.journal_tail_history)
    }

    /// ADR-0422 decision 4: the materialized redb point.
    pub(super) fn materialized_history(&self) -> Result<ChangelogHistoryStateV3, StorageError> {
        let guard = self
            .state
            .inner
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        if let Some(kind) = guard.checkpoint_error {
            return Err(storage_error(kind));
        }
        Ok(guard.materialized_history)
    }

    /// Registers a zero-polling wakeup hook called whenever an in-place
    /// follower checkpoint commits to redb.
    pub(super) fn set_materialized_waker(&self, waker: Arc<dyn Fn() + Send + Sync>) {
        if let Ok(mut slot) = self.state.materialized_waker.lock() {
            *slot = Some(waker);
        }
    }

    /// Monotonic counter incremented every time an in-place follower checkpoint
    /// commits to redb.
    pub(super) fn materialized_version(&self) -> u64 {
        self.state.materialized_version.load(Ordering::Acquire)
    }

    /// Waits up to `timeout` for `materialized_version` to advance past `since`.
    pub(super) fn wait_materialized_change(&self, since: u64, timeout: Duration) -> u64 {
        let current = self.state.materialized_version.load(Ordering::Acquire);
        if current != since {
            return current;
        }
        let Ok(guard) = self.state.inner.lock() else {
            return current;
        };
        let _ = self.state.changed.wait_timeout_while(guard, timeout, |g| {
            !g.stopping
                && g.checkpoint_error.is_none()
                && self.state.materialized_version.load(Ordering::Acquire) == since
        });
        self.state.materialized_version.load(Ordering::Acquire)
    }

    /// Blocks until every synced journal frame is materialized into redb
    /// (used before promotion, crossings, Hardened single-receipt fallback,
    /// online migration stage swaps, and extent rotation).
    pub(super) fn drain_journal(&mut self) -> Result<ChangelogHistoryStateV3, StorageError> {
        let mut guard = self
            .state
            .inner
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        guard.drain_waiters = guard.drain_waiters.saturating_add(1);
        self.state.changed.notify_all();
        while !guard.pending_frames.is_empty() || guard.checkpoint_in_flight {
            if let Some(kind) = guard.checkpoint_error {
                guard.drain_waiters = guard.drain_waiters.saturating_sub(1);
                return Err(storage_error(kind));
            }
            guard = self
                .state
                .changed
                .wait(guard)
                .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        }
        guard.drain_waiters = guard.drain_waiters.saturating_sub(1);
        if let Some(kind) = guard.checkpoint_error {
            return Err(storage_error(kind));
        }
        Ok(guard.materialized_history)
    }

    /// Advances/reanchors the journal after a Hardened single-receipt commit
    /// moved redb past the journal's current anchor (ADR-0422 decision 2).
    pub(super) fn sync_after_hardened_commit(
        &mut self,
        new_history: ChangelogHistoryStateV3,
    ) -> Result<(), StorageError> {
        // Drop the active lane while reanchoring the extent header.
        self.lane.take();
        let active_path = journal_path(&self.shared.path);
        let db_id = new_history.lineage().database_id();
        let frontier = new_history.tail().frontier();
        let last_hash = {
            let guard = self
                .state
                .inner
                .lock()
                .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
            guard.last_journal_frame_hash
        };
        let header = JournalFileHeader::with_frontiers(
            db_id,
            frontier.application(),
            frontier.administration(),
            last_hash,
        );
        advance_journal_anchor_with_media(
            self.shared.journal_media.as_ref(),
            &active_path,
            &header,
        )
        .map_err(journal_io_error)?;
        let lane = JournalLane::open_with_media_and_capacity(
            self.shared.journal_media.as_ref(),
            &active_path,
            &header,
            self.shared.extent_profile.extent_data_bytes(),
            #[cfg(feature = "test-fixtures")]
            self.shared.test_controller.clone(),
        )
        .map_err(journal_io_error)?;
        self.extent_generation = lane.generation();
        self.extent_next_position = lane.initial_next_position();
        self.extent_frame_count =
            extent_frames_upper_bound(extent_used_bytes(self.extent_next_position));
        self.lane = Some(lane);
        let mut guard = self
            .state
            .inner
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        guard.materialized_history = new_history;
        guard.journal_tail_history = new_history;
        self.state
            .materialized_version
            .fetch_add(1, Ordering::AcqRel);
        self.state.changed.notify_all();
        Ok(())
    }

    /// Validates `decoded` against the follower's composite view (Decision 3),
    /// enforces suffix ceilings (Decision 9), syncs one or more `ReceivedReceipts`
    /// frames in a single journal flush (Decision 2), updates the suffix overlay,
    /// and wakes the in-place checkpoint worker (Decision 5).
    pub(super) fn apply_batch(
        &mut self,
        decoded: &[(ChangelogFrameV3, [u8; 32])],
        prior_frame_hash: &mut [u8; 32],
        last_frame_hash: &mut Option<[u8; 32]>,
    ) -> Result<FollowerJournalApplyOutcome, StorageError> {
        let corrupt = || storage_error(StorageErrorKind::CorruptData);
        let max_frame_bytes = self.shared.extent_profile.max_frame_bytes();

        // Decision 2: if any single valid V3 receipt (up to
        // `MAX_CHANGELOG_FRAME_BYTES` = 32 MiB) exceeds the profile's journal
        // frame ceiling (`max_frame_bytes` <= `MAX_JOURNAL_FRAME_BYTES` = 16 MiB)
        // or `MAX_JOURNAL_TRANSITIONS`, drain the journal and take the Hardened
        // path alone instead of fusing the follower.
        let mut encoded_receipts: Vec<(AuthoritativeTransactionV3, Box<[u8]>)> = Vec::new();
        for (frame, _) in decoded {
            for receipt in frame.receipts() {
                let raw = receipt.encode().map_err(value_error)?.into_boxed_slice();
                if raw.is_empty() {
                    return Err(corrupt());
                }
                let fits_journal_frame = raw.len() <= max_frame_bytes
                    && receipt.transition_count() <= MAX_JOURNAL_TRANSITIONS as u64
                    && received_receipts::encoded_len_for_slices(&[&raw])
                        .is_ok_and(|single_len| single_len <= max_frame_bytes);
                if !fits_journal_frame {
                    return Ok(FollowerJournalApplyOutcome::NeedsHardenedSingleReceipt);
                }
                encoded_receipts.push((receipt.clone(), raw));
            }
        }

        // Decision 9: backpressure ONLY at suffix ceilings (32,768 transitions,
        // 64 MiB frames, 32 MiB overlay per ADR-0435 / ADR-0422).
        {
            let max_transitions = follower_suffix_transitions_ceiling();
            let max_frames = follower_suffix_frame_bytes_ceiling();
            let max_overlay = follower_suffix_overlay_ceiling_bytes();
            let mut guard = self
                .state
                .inner
                .lock()
                .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
            while guard.pending_transitions >= max_transitions
                || guard.pending_frame_bytes >= max_frames
                || self.state.current_overlay_bytes() >= max_overlay
            {
                if let Some(kind) = guard.checkpoint_error {
                    return Err(storage_error(kind));
                }
                self.state.changed.notify_all();
                guard = self
                    .state
                    .changed
                    .wait(guard)
                    .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
            }
            if let Some(kind) = guard.checkpoint_error {
                return Err(storage_error(kind));
            }
        }

        // Capture journal tail & run EVERY Decision 3 check against the
        // follower's composite view (staged -> suffix -> materialized redb).
        let (history, mut prev_journal_hash) = {
            let guard = self
                .state
                .inner
                .lock()
                .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
            if let Some(kind) = guard.checkpoint_error {
                return Err(storage_error(kind));
            }
            (guard.journal_tail_history, guard.last_journal_frame_hash)
        };

        // Acquire `overlay.read()` BEFORE `begin_read()`: the checkpoint worker
        // commits materialized frames to redb BEFORE acquiring `overlay.write()`
        // to trim them from the suffix overlay, so holding `overlay.read()`
        // across `begin_read()` guarantees every received frame is visible in
        // either `suffix_guard` or `read_tx` (never dropped in the gap between).
        let suffix_guard = self
            .state
            .overlay
            .read()
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        let read_tx = self
            .shared
            .database
            .begin_read()
            .map_err(transaction_error)?;
        let tables = table_inventory_read(&read_tx)?;

        // Check follower attached state & absence of META_CLEAN_CLOSE_LIFECYCLE.
        {
            let empty_staged = OverlayMap::new();
            let initial_view = FollowerOverlayView::new(&read_tx, &suffix_guard.map, &empty_staged);
            let retained = initial_view
                .get_meta_row(key(N::ReplicationFollowerState)?)?
                .ok_or_else(corrupt)?;
            let state = *decode_replication_follower_state_v3(&retained)
                .map_err(crate::error::codec_error)?
                .value();
            let (lineage, _, _) = state.attached_state().ok_or_else(corrupt)?;
            if initial_view
                .get_meta_row(META_CLEAN_CLOSE_LIFECYCLE)?
                .is_some()
                || lineage.database_id() != history.lineage().database_id()
                || lineage.history_incarnation() != history.lineage().history_incarnation()
            {
                return Err(corrupt());
            }
        }

        let lineage = history.lineage();
        let applied = history.tail();
        for (frame, _) in decoded {
            if frame.binding().database_id() != lineage.database_id()
                || frame.binding().history_incarnation() != lineage.history_incarnation()
                || frame.binding().leadership_epoch() < lineage.leadership_epoch().get()
                || frame.binding().catalog_digest() != lineage.catalog_digest()
            {
                return Err(corrupt());
            }
        }

        let (first_frame, first_checksum) = decoded.first().ok_or_else(corrupt)?;
        let first = first_frame.receipts().first().ok_or_else(corrupt)?;
        let first_covered = ChangelogHistoryPointV3::from_receipt(
            first_frame.receipts().last().ok_or_else(corrupt)?,
        )
        .map_err(value_error)?;
        if first_covered == applied {
            if decoded.len() != 1 {
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
            if last_frame_hash.map_or(
                first_frame.binding().prior_frame_hash() != first.binding().prior_history_hash,
                |previous| previous != *first_checksum,
            ) {
                return Err(corrupt());
            }
            *prior_frame_hash = *first_checksum;
            *last_frame_hash = Some(*first_checksum);
            return Ok(FollowerJournalApplyOutcome::Synced(applied));
        }

        let mut successor = history;
        let mut next_prior_frame_hash = *prior_frame_hash;
        let mut staged = OverlayMap::new();
        let prior_segment_events = self
            .state
            .suffix_segment_events
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
            .clone();
        let mut staged_segment_events = prior_segment_events.clone();
        type StagedReceiptDelta = Vec<(OverlayKey, Option<Box<[u8]>>)>;
        struct StagedReceiptState {
            receipt: AuthoritativeTransactionV3,
            raw: Box<[u8]>,
            covered: ChangelogHistoryStateV3,
            delta: StagedReceiptDelta,
        }
        let mut per_receipt_states: Vec<StagedReceiptState> =
            Vec::with_capacity(encoded_receipts.len());
        let mut receipt_iter = encoded_receipts.into_iter();

        for (frame, checksum) in decoded {
            if frame.binding().prior_frame_hash() != next_prior_frame_hash {
                return Err(corrupt());
            }
            next_prior_frame_hash = *checksum;
            for receipt in frame.receipts() {
                let (cloned_receipt, raw_bytes) = receipt_iter.next().ok_or_else(corrupt)?;
                if matches!(
                    receipt.attribution(),
                    ChangelogAttributionV3::Promotion | ChangelogAttributionV3::RestoreAnchor
                ) {
                    return Err(corrupt());
                }
                successor = if receipt.attribution() == ChangelogAttributionV3::EpochStep {
                    let step = super::super::changelog_source_control::epoch_step::step_of_receipt(
                        receipt,
                    )?;
                    if step.to_epoch().get() > frame.binding().leadership_epoch() {
                        return Err(corrupt());
                    }
                    successor
                        .advance_epoch_step(receipt, &step)
                        .map_err(value_error)?
                } else {
                    successor.advance(receipt).map_err(value_error)?
                };
                let decoded_segments = {
                    let view = FollowerOverlayView::new(&read_tx, &suffix_guard.map, &staged);
                    let decoded_segments =
                        crate::command_prefix::validate_received_prefixes_on_view_with_memo(
                            &view,
                            &tables,
                            receipt,
                            Some(&self.bundle_memo),
                        )?;
                    crate::application_export_ledger::validate_received_on_view(
                        &view, &tables, receipt,
                    )?;
                    for mutation in receipt.mutations() {
                        if !tables.contains(mutation.namespace().table()) {
                            return Err(corrupt());
                        }
                        check_predecessor_on_view(&view, mutation)?;
                    }
                    decoded_segments
                };
                let mut receipt_delta = Vec::with_capacity(receipt.mutations().len());
                for mutation in receipt.mutations() {
                    {
                        let view = FollowerOverlayView::new(&read_tx, &suffix_guard.map, &staged);
                        validate_derived_index_mutation_on_view_with_segments(
                            &view,
                            mutation,
                            &mut staged_segment_events,
                            &decoded_segments,
                        )?;
                    }
                    let (ok, ov) = mutation_to_overlay_entry(mutation);
                    staged.insert(ok.clone(), ov.clone());
                    receipt_delta.push((ok, ov));
                }
                {
                    let view = FollowerOverlayView::new(&read_tx, &suffix_guard.map, &staged);
                    let app = view
                        .get_meta_row(META_APPLICATION_SEQUENCE)?
                        .ok_or_else(corrupt)?;
                    let admin = view
                        .get_meta_row(META_ADMINISTRATION_SEQUENCE)?
                        .ok_or_else(corrupt)?;
                    if crate::changelog_v3_roots::decode_physical_frontier(&app, &admin)?
                        != successor.tail().frontier()
                    {
                        return Err(corrupt());
                    }
                }
                per_receipt_states.push(StagedReceiptState {
                    receipt: cloned_receipt,
                    raw: raw_bytes,
                    covered: successor,
                    delta: receipt_delta,
                });
            }
        }
        let batch_segment_events: Vec<(Box<[u8]>, bool)> = staged_segment_events
            .into_iter()
            .filter(|(k, v)| prior_segment_events.get(k) != Some(v))
            .collect();
        drop(suffix_guard);
        drop(read_tx);

        // Enforce 256 MiB hard overlay ceiling before writing anything.
        let batch_overlay_bytes: usize =
            staged.iter().map(|(k, v)| overlay_entry_bytes(k, v)).sum();
        if self
            .state
            .current_overlay_bytes()
            .saturating_add(batch_overlay_bytes)
            > riffdb_storage_api::MAX_COMPOSITE_OVERLAY_BYTES
        {
            self.drain_journal()?;
        }

        // OBL-0422-1 kill step 1: after checks pass, before journal append.
        #[cfg(feature = "test-fixtures")]
        received_receipts::FollowerJournalFailpoint::AfterChecksBeforeAppend.trigger_if_armed();

        // Partition receipts into one or more ReceivedReceipts frames fitting
        // `max_frame_bytes` and `MAX_JOURNAL_TRANSITIONS`.
        struct StagedFrameGroup {
            receipts: Vec<AuthoritativeTransactionV3>,
            raws: Vec<Box<[u8]>>,
            pred: ChangelogHistoryStateV3,
            cov: ChangelogHistoryStateV3,
            trans: u16,
            overlay_map: OverlayMap,
        }
        let mut frame_groups: Vec<StagedFrameGroup> = Vec::new();
        let mut group_pred = history;
        let mut group_receipts: Vec<AuthoritativeTransactionV3> = Vec::new();
        let mut group_raws: Vec<Box<[u8]>> = Vec::new();
        let mut group_cov = history;
        let mut group_transitions: usize = 0;
        let mut group_payload_bytes: usize = 4; // receipt_count_u32
        let mut group_overlay = OverlayMap::new();
        let frame_overhead =
            crate::journal::FRAME_HEADER_BYTES + crate::journal::FRAME_FOOTER_BYTES;

        for StagedReceiptState {
            receipt,
            raw,
            covered: cov,
            delta,
        } in per_receipt_states
        {
            let r_trans = usize::try_from(receipt.transition_count())
                .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?;
            let r_entry_bytes = 4_usize
                .checked_add(raw.len())
                .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
            let would_exceed = !group_receipts.is_empty()
                && (frame_overhead
                    .saturating_add(group_payload_bytes)
                    .saturating_add(r_entry_bytes)
                    > max_frame_bytes
                    || group_transitions.saturating_add(r_trans) > MAX_JOURNAL_TRANSITIONS
                    || group_receipts.len() >= MAX_STAGED_COMMANDS);
            if would_exceed {
                frame_groups.push(StagedFrameGroup {
                    receipts: std::mem::take(&mut group_receipts),
                    raws: std::mem::take(&mut group_raws),
                    pred: group_pred,
                    cov: group_cov,
                    trans: u16::try_from(group_transitions)
                        .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?,
                    overlay_map: std::mem::take(&mut group_overlay),
                });
                group_pred = group_cov;
                group_transitions = 0;
                group_payload_bytes = 4;
            }
            group_receipts.push(receipt);
            group_raws.push(raw);
            group_cov = cov;
            group_transitions = group_transitions.saturating_add(r_trans);
            group_payload_bytes = group_payload_bytes.saturating_add(r_entry_bytes);
            for (k, v) in delta {
                group_overlay.insert(k, v);
            }
        }
        if !group_receipts.is_empty() {
            frame_groups.push(StagedFrameGroup {
                receipts: group_receipts,
                raws: group_raws,
                pred: group_pred,
                cov: group_cov,
                trans: u16::try_from(group_transitions)
                    .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?,
                overlay_map: group_overlay,
            });
        }

        // Encode all frames in the group and check if the active extent needs
        // fullness rotation before submitting.
        let mut encoded_frames: Vec<(
            EncodedJournalFrame,
            Vec<AuthoritativeTransactionV3>,
            ChangelogHistoryStateV3,
            OverlayMap,
        )> = Vec::with_capacity(frame_groups.len());
        let mut total_physical_add: usize = 0;
        for StagedFrameGroup {
            receipts,
            raws,
            pred,
            cov,
            trans,
            overlay_map,
        } in frame_groups
        {
            let jf = JournalFrame::received_receipts_frame(
                lineage.database_id(),
                pred.tail().frontier().application(),
                cov.tail().frontier().application(),
                pred.tail().frontier().administration(),
                cov.tail().frontier().administration(),
                trans,
                prev_journal_hash,
                raws,
            )
            .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?;
            let encoded = jf
                .encode()
                .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?;
            let placement_len = frame_placement_after(0, &encoded)
                .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?
                .padded_len;
            total_physical_add = total_physical_add.saturating_add(placement_len);
            prev_journal_hash = encoded.frame_hash();
            encoded_frames.push((encoded, receipts, cov, overlay_map));
        }

        // Fullness rotation check (ADR-0417 decision 3 / ADR-0422 decision 2).
        let extent_end =
            crate::journal::extent_file_bytes(self.shared.extent_profile.extent_data_bytes());
        let next_frames_total = self.extent_frame_count.saturating_add(encoded_frames.len());
        let used_after =
            extent_used_bytes(self.extent_next_position).saturating_add(total_physical_add);
        if self.extent_next_position.saturating_add(total_physical_add) > extent_end
            || self
                .shared
                .extent_profile
                .extent_is_full(used_after, next_frames_total)
        {
            self.rotate_extent()?;
            // Re-encode with the rotated extent's anchor hash!
            let rotated_hash = {
                let guard = self
                    .state
                    .inner
                    .lock()
                    .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
                guard.last_journal_frame_hash
            };
            prev_journal_hash = rotated_hash;
            let mut reencoded = Vec::with_capacity(encoded_frames.len());
            for (old_enc, receipts, cov, overlay_map) in encoded_frames {
                let (decoded_jf, _) = JournalFrame::decode(old_enc.as_bytes())
                    .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
                let jf = JournalFrame::received_receipts_frame(
                    decoded_jf.database_id(),
                    decoded_jf.predecessor_sequence(),
                    decoded_jf.covered_sequence(),
                    decoded_jf.predecessor_administration_sequence(),
                    decoded_jf.covered_administration_sequence(),
                    decoded_jf.transition_count(),
                    prev_journal_hash,
                    decoded_jf.received_receipts().to_vec(),
                )
                .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?;
                let encoded = jf
                    .encode()
                    .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?;
                prev_journal_hash = encoded.frame_hash();
                reencoded.push((encoded, receipts, cov, overlay_map));
            }
            encoded_frames = reencoded;
        }

        // Compute deterministic placements and submit ALL frames in ONE group sync!
        let mut placements = Vec::with_capacity(encoded_frames.len());
        let mut cursor_pos = self.extent_next_position;
        let mut to_submit = Vec::with_capacity(encoded_frames.len());
        for (enc, _, _, _) in &encoded_frames {
            let placement = frame_placement_after(extent_used_bytes(cursor_pos), enc)
                .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
            cursor_pos = placement
                .position
                .checked_add(placement.padded_len)
                .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
            placements.push(placement);
            to_submit.push(enc.clone());
        }

        let lane = self
            .lane
            .as_ref()
            .ok_or_else(|| storage_error(StorageErrorKind::Unavailable))?;
        let receipt = lane.submit_batch(to_submit).map_err(journal_io_error)?;
        receipt.wait().map_err(journal_io_error)?;

        self.extent_next_position = cursor_pos;
        self.extent_frame_count = self.extent_frame_count.saturating_add(placements.len());

        // Publish into suffix overlay and queue for continuous in-place checkpointing.
        {
            let mut guard = self
                .state
                .inner
                .lock()
                .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
            let mut overlay_guard = self
                .state
                .overlay
                .write()
                .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
            for ((enc, receipts, cov, overlay_map), placement) in
                encoded_frames.into_iter().zip(placements)
            {
                let frame_id = guard.next_frame_id;
                guard.next_frame_id = guard.next_frame_id.saturating_add(1);
                let touched_keys: Vec<OverlayKey> = overlay_map.keys().cloned().collect();
                overlay_guard.apply_staged(frame_id, overlay_map);
                let trans = usize::from(enc.transition_count());
                let enc_bytes = enc.as_bytes().len();
                guard.pending_transitions = guard.pending_transitions.saturating_add(trans);
                guard.pending_frame_bytes = guard.pending_frame_bytes.saturating_add(enc_bytes);
                guard.last_journal_frame_hash = enc.frame_hash();
                guard.journal_tail_history = cov;
                guard.pending_frames.push_back(PendingFollowerFrame {
                    frame_id,
                    receipts,
                    covered_history: cov,
                    placement,
                    extent_generation: self.extent_generation,
                    transition_count: trans,
                    encoded_bytes: enc_bytes,
                    touched_keys,
                });
            }
            if let Ok(mut seg_events) = self.state.suffix_segment_events.lock() {
                for (k, v) in batch_segment_events {
                    seg_events.insert(k, v);
                }
            }
            self.state.changed.notify_all();
        }

        // Start lazy spare extent preparation once active extent crosses 25%.
        self.maybe_prepare_spare_extent();

        let covered = successor.tail();
        note_durable_transaction(covered);
        *prior_frame_hash = next_prior_frame_hash;
        *last_frame_hash = Some(next_prior_frame_hash);

        // OBL-0422-1 kill step 3: after journal sync, before acknowledgement is sent.
        #[cfg(feature = "test-fixtures")]
        received_receipts::FollowerJournalFailpoint::AfterSyncBeforeAck.trigger_if_armed();

        Ok(FollowerJournalApplyOutcome::Synced(covered))
    }

    fn maybe_prepare_spare_extent(&self) {
        let data_bytes = self.shared.extent_profile.extent_data_bytes();
        if extent_used_bytes(self.extent_next_position) < data_bytes / 4 {
            return;
        }
        let spare = spare_journal_path(&self.shared.path);
        if self.shared.journal_media.try_exists(&spare).unwrap_or(true) {
            return;
        }
        let Ok(mut guard) = self.state.inner.lock() else {
            return;
        };
        if guard.spare_preparing {
            return;
        }
        guard.spare_preparing = true;
        drop(guard);

        let header = {
            let Ok(guard) = self.state.inner.lock() else {
                return;
            };
            JournalFileHeader::with_frontiers(
                guard.journal_tail_history.lineage().database_id(),
                guard.journal_tail_history.tail().frontier().application(),
                guard
                    .journal_tail_history
                    .tail()
                    .frontier()
                    .administration(),
                guard.last_journal_frame_hash,
            )
        };
        let shared = Arc::clone(&self.shared);
        let state = Arc::clone(&self.state);
        let _ = thread::Builder::new()
            .name("riffdb-follower-spare".to_string())
            .stack_size(crate::PRODUCTION_THREAD_STACK_BYTES)
            .spawn(move || {
                let _ = prepare_spare_extent_with_media_and_capacity(
                    shared.journal_media.as_ref(),
                    &shared.path,
                    &header,
                    &shared.journal_spare,
                    shared.extent_profile.extent_data_bytes(),
                    None,
                );
                if let Ok(mut guard) = state.inner.lock() {
                    guard.spare_preparing = false;
                }
            });
    }

    fn rotate_extent(&mut self) -> Result<(), StorageError> {
        let materialized = self.drain_journal()?;
        // Close current lane so its file handle is released before renaming.
        self.lane.take();
        let active = journal_path(&self.shared.path);
        let checkpoint = checkpoint_journal_path(&self.shared.path);
        let spare = spare_journal_path(&self.shared.path);
        let media = self.shared.journal_media.as_ref();
        let db_id = materialized.lineage().database_id();
        let frontier = materialized.tail().frontier();
        let anchor_hash = {
            let guard = self
                .state
                .inner
                .lock()
                .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
            guard.last_journal_frame_hash
        };
        let header = JournalFileHeader::with_frontiers(
            db_id,
            frontier.application(),
            frontier.administration(),
            anchor_hash,
        );

        // Reuse the prepared spare (or allocate one) at generation + 1, move
        // active aside to `.checkpoint`, promote spare -> active, sync parent,
        // then immediately retire `.checkpoint` (Decision 10).
        let _spare_guard = self
            .shared
            .journal_spare
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        if media
            .try_exists(&active)
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
        {
            reset_journal_after_with_media_and_capacity(
                media,
                &spare,
                &header,
                &active,
                self.shared.extent_profile.extent_data_bytes(),
            )
            .map_err(journal_io_error)?;
            media
                .rename(&active, &checkpoint)
                .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
            media
                .rename(&spare, &active)
                .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
            media
                .sync_parent_all(&active)
                .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
            received_receipts::retire_follower_extent_with_media(media, &self.shared.path)
                .map_err(journal_io_error)?;
        } else {
            received_receipts::reanchor_follower_journal_in_fresh_extent_with_media(
                media,
                &self.shared.path,
                self.shared.extent_profile,
                &header,
            )
            .map_err(journal_io_error)?;
        }
        drop(_spare_guard);

        let lane = JournalLane::open_with_media_and_capacity(
            media,
            &active,
            &header,
            self.shared.extent_profile.extent_data_bytes(),
            #[cfg(feature = "test-fixtures")]
            self.shared.test_controller.clone(),
        )
        .map_err(journal_io_error)?;
        self.extent_generation = lane.generation();
        self.extent_next_position = lane.initial_next_position();
        self.extent_frame_count =
            extent_frames_upper_bound(extent_used_bytes(self.extent_next_position));
        self.lane = Some(lane);
        Ok(())
    }
}

impl Drop for FollowerJournalRuntime {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.state.inner.lock() {
            guard.stopping = true;
            self.state.changed.notify_all();
        }
        if let Some(worker) = self.checkpoint_worker.take() {
            let _ = worker.join();
        }
        self.lane.take();
    }
}

/// Minimum inter-checkpoint spacing under sustained load (ADR-0422 Amendment 1
/// decision 2). After at least this interval without a checkpoint, the next
/// arriving batch starts materializing immediately; explicit drains, shutdown,
/// and the immediate-trigger thresholds below bypass the spacing immediately.
const FOLLOWER_CHECKPOINT_MIN_INTERVAL: Duration = Duration::from_millis(50);
const FOLLOWER_CHECKPOINT_IMMEDIATE_TRANSITIONS: usize = 4_096;
const FOLLOWER_CHECKPOINT_IMMEDIATE_BYTES: usize = 16 * 1024 * 1024;

/// Dedicated background worker implementing ADR-0422 decision 5 and Amendment 1
/// decision 2: materializes the whole published suffix in-place using ADR-0417
/// decisions 4 to 7, pacing consecutive checkpoints under sustained load while
/// waking immediately after idle, at the immediate suffix triggers, or on drain.
fn follower_checkpoint_loop(shared: Arc<SharedRedb>, state: Arc<FollowerJournalShared>) {
    let mut last_finished: Option<Instant> = None;
    loop {
        let batch_snapshot: Vec<(
            u64,
            Vec<AuthoritativeTransactionV3>,
            ChangelogHistoryStateV3,
            FramePlacement,
            u64,
        )> = {
            let Ok(mut guard) = state.inner.lock() else {
                return;
            };
            loop {
                while guard.pending_frames.is_empty() && !guard.stopping {
                    let Ok(next) = state.changed.wait(guard) else {
                        return;
                    };
                    guard = next;
                }
                if guard.pending_frames.is_empty() && guard.stopping {
                    return;
                }
                if guard.checkpoint_error.is_some() {
                    return;
                }
                let urgent = guard.stopping
                    || guard.drain_waiters > 0
                    || guard.pending_transitions >= FOLLOWER_CHECKPOINT_IMMEDIATE_TRANSITIONS
                    || guard.pending_frame_bytes >= FOLLOWER_CHECKPOINT_IMMEDIATE_BYTES;
                if urgent {
                    break;
                }
                if let Some(finished) = last_finished {
                    let elapsed = finished.elapsed();
                    if elapsed < FOLLOWER_CHECKPOINT_MIN_INTERVAL {
                        let remaining = FOLLOWER_CHECKPOINT_MIN_INTERVAL - elapsed;
                        let Ok((next, _)) = state.changed.wait_timeout(guard, remaining) else {
                            return;
                        };
                        guard = next;
                        continue;
                    }
                }
                break;
            }
            guard.checkpoint_in_flight = true;
            guard
                .pending_frames
                .iter()
                .map(|f| {
                    (
                        f.frame_id,
                        f.receipts.clone(),
                        f.covered_history,
                        f.placement,
                        f.extent_generation,
                    )
                })
                .collect()
        };

        let mut batch_snapshot = batch_snapshot;
        if let Some(first_prune_idx) = batch_snapshot.iter().position(|(_, receipts, _, _, _)| {
            crate::derived::follower_prune::receipts_contain_prune_or_gc(receipts)
        }) && first_prune_idx > 0
        {
            batch_snapshot.truncate(first_prune_idx);
        }
        let count = batch_snapshot.len();
        let result = materialize_follower_checkpoint_batch(&shared, &batch_snapshot);
        last_finished = Some(Instant::now());

        match result {
            Ok((cut_history, last_frame_id)) => {
                if let Ok(mut guard) = state.inner.lock() {
                    let mut touched = Vec::new();
                    for _ in 0..count {
                        if let Some(popped) = guard.pending_frames.pop_front() {
                            guard.pending_transitions = guard
                                .pending_transitions
                                .saturating_sub(popped.transition_count);
                            guard.pending_frame_bytes = guard
                                .pending_frame_bytes
                                .saturating_sub(popped.encoded_bytes);
                            touched.extend(popped.touched_keys);
                        }
                    }
                    if let Ok(mut overlay_guard) = state.overlay.write() {
                        overlay_guard.trim_through(last_frame_id, &touched);
                    }
                    if guard.pending_frames.is_empty()
                        && let Ok(mut seg_events) = state.suffix_segment_events.lock()
                    {
                        seg_events.clear();
                    }
                    guard.materialized_history = cut_history;
                    guard.checkpoint_in_flight = false;
                    state.materialized_version.fetch_add(1, Ordering::AcqRel);
                    state.changed.notify_all();
                    let waker = state
                        .materialized_waker
                        .lock()
                        .ok()
                        .and_then(|slot| slot.clone());
                    let stopping = guard.stopping;
                    drop(guard);
                    if let Some(waker) = waker {
                        waker();
                    }
                    if stopping {
                        return;
                    }
                }
            }
            Err(error) => {
                // ADR-0422 decision 3: a materialization failure is typed
                // corruption that fences the store; never revokes an ack.
                shared.fence_writes(None);
                if let Ok(mut guard) = state.inner.lock() {
                    guard.checkpoint_error = Some(error.kind());
                    guard.checkpoint_in_flight = false;
                    state.changed.notify_all();
                }
                return;
            }
        }
    }
}

fn materialize_follower_checkpoint_batch(
    shared: &Arc<SharedRedb>,
    batch: &[(
        u64,
        Vec<AuthoritativeTransactionV3>,
        ChangelogHistoryStateV3,
        FramePlacement,
        u64,
    )],
) -> Result<(ChangelogHistoryStateV3, u64), StorageError> {
    materialize_follower_checkpoint_batch_inner(shared, batch, true)
}

fn materialize_follower_checkpoint_batch_inner(
    shared: &Arc<SharedRedb>,
    batch: &[(
        u64,
        Vec<AuthoritativeTransactionV3>,
        ChangelogHistoryStateV3,
        FramePlacement,
        u64,
    )],
    advance_anchor: bool,
) -> Result<(ChangelogHistoryStateV3, u64), StorageError> {
    #[cfg(feature = "test-fixtures")]
    crate::capacity_fixture::hold_checkpoint_while_requested();

    // If the first frame packs non-prune receipts (such as a covering
    // `ProjectionSourcePublish`) ahead of a prune/GC receipt, commit the
    // prefix receipts to redb first WITHOUT advancing the journal anchor header
    // so `prepare_sidecar_for_replicated_prune` observes the covering source
    // already committed in redb while keeping crash recovery exact (`ADR-0392` D11).
    if let Some((frame_id, receipts, expected_cov, placement, extent_generation)) = batch.first()
        && let Some(receipt_idx) =
            crate::derived::follower_prune::first_prune_or_gc_receipt_index(receipts)
        && receipt_idx > 0
    {
        let corrupt = || storage_error(StorageErrorKind::CorruptData);
        let read = shared.database.begin_read().map_err(transaction_error)?;
        let mut prefix_history =
            crate::changelog_v3_roots::read_checkpoint_roots(&read)?.ok_or_else(corrupt)?;
        drop(read);
        for receipt in &receipts[..receipt_idx] {
            prefix_history = if receipt.attribution() == ChangelogAttributionV3::EpochStep {
                let step =
                    super::super::changelog_source_control::epoch_step::step_of_receipt(receipt)?;
                prefix_history
                    .advance_epoch_step(receipt, &step)
                    .map_err(value_error)?
            } else {
                prefix_history.advance(receipt).map_err(value_error)?
            };
        }
        let prefix_batch = [(
            *frame_id,
            receipts[..receipt_idx].to_vec(),
            prefix_history,
            *placement,
            *extent_generation,
        )];
        materialize_follower_checkpoint_batch_inner(shared, &prefix_batch, false)?;
        let mut suffix_batch = Vec::with_capacity(batch.len());
        suffix_batch.push((
            *frame_id,
            receipts[receipt_idx..].to_vec(),
            *expected_cov,
            *placement,
            *extent_generation,
        ));
        suffix_batch.extend_from_slice(&batch[1..]);
        return materialize_follower_checkpoint_batch_inner(shared, &suffix_batch, advance_anchor);
    }

    let mut prune_intent = crate::derived::follower_prune::ReplicatedPruneIntent::default();
    for (_, receipts, _, _, _) in batch {
        for receipt in receipts {
            prune_intent.observe_receipt(receipt);
        }
    }
    if prune_intent.is_prune_or_gc() {
        crate::derived::follower_prune::prepare_sidecar_for_replicated_prune(shared, &prune_intent);
    }

    let corrupt = || storage_error(StorageErrorKind::CorruptData);
    let _lease = shared.mutation_gate.acquire()?;
    let mut write = shared.database.begin_write().map_err(transaction_error)?;
    write.set_two_phase_commit(true);
    write
        .set_durability(Durability::Immediate)
        .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
    let history =
        crate::changelog_v3_roots::read_checkpoint_roots_for_write(&write)?.ok_or_else(corrupt)?;
    let meta = write.open_table(META).map_err(table_error)?;
    let retained = meta
        .get(key(N::ReplicationFollowerState)?)
        .map_err(precommit_storage_error)?
        .ok_or_else(corrupt)?;
    let state = *decode_replication_follower_state_v3(retained.value())
        .map_err(crate::error::codec_error)?
        .value();
    let (lineage, applied, _) = state.attached_state().ok_or_else(corrupt)?;
    if history.lineage() != lineage
        || history.tail() != applied
        || meta
            .get(META_CLEAN_CLOSE_LIFECYCLE)
            .map_err(precommit_storage_error)?
            .is_some()
    {
        return Err(corrupt());
    }
    drop(retained);
    drop(meta);

    let tables = table_inventory(&write)?;
    let mut successor = history;
    let mut source_usage =
        crate::source_usage_footprint::SourceUsageFootprint::fixed_source_absent();

    for (_, receipts, expected_cov, _, _) in batch {
        for receipt in receipts {
            source_usage.combine(
                crate::source_usage_footprint::SourceUsageFootprint::captured(receipt.mutations()),
            );
            successor = if receipt.attribution() == ChangelogAttributionV3::EpochStep {
                let step =
                    super::super::changelog_source_control::epoch_step::step_of_receipt(receipt)?;
                successor
                    .advance_epoch_step(receipt, &step)
                    .map_err(value_error)?
            } else {
                successor.advance(receipt).map_err(value_error)?
            };
            for mutation in receipt.mutations() {
                if !tables.contains(mutation.namespace().table()) {
                    return Err(corrupt());
                }
                check_predecessor(&write, mutation)?;
            }
            for mutation in receipt.mutations() {
                apply_mutation(&write, mutation)?;
            }
            let meta = write.open_table(META).map_err(table_error)?;
            let app = meta
                .get(META_APPLICATION_SEQUENCE)
                .map_err(precommit_storage_error)?
                .ok_or_else(corrupt)?;
            let admin = meta
                .get(META_ADMINISTRATION_SEQUENCE)
                .map_err(precommit_storage_error)?
                .ok_or_else(corrupt)?;
            if crate::changelog_v3_roots::decode_physical_frontier(app.value(), admin.value())?
                != successor.tail().frontier()
            {
                return Err(corrupt());
            }
            drop(app);
            drop(admin);
            drop(meta);
        }
        if successor != *expected_cov {
            return Err(corrupt());
        }
    }

    let covered = successor.tail();
    // ADR-0422 decision 4: follower state row's recorded acknowledgement is
    // written at each materialization at the materialized point (statistics-only).
    stage_roots(
        &write,
        successor,
        state
            .reattached(successor.lineage(), covered, Some(covered))
            .map_err(value_error)?,
    )?;
    if crate::changelog_v3_roots::read_checkpoint_roots_for_write(&write)? != Some(successor) {
        return Err(corrupt());
    }
    source_usage.combine(
        crate::source_usage_footprint::SourceUsageFootprint::lineage_transition(history, successor),
    );

    // OBL-0422-1 kill step 5: mid-checkpoint before redb commit.
    reach_in_place_anchor_point(InPlaceAnchorPoint::BeforeCommit, InPlaceTrigger::Scheduled);

    shared.commit_with_source_usage_footprint(
        write,
        crate::source_continuation::SourceContinuationFootprint::unknown(),
        source_usage,
    )?;
    if prune_intent.is_prune_or_gc() {
        crate::derived::follower_prune::follower_prune_edge("follower-prune-applied");
    }

    // OBL-0422-1 kill step 6: after redb commit, before header write.
    reach_in_place_anchor_point(InPlaceAnchorPoint::BeforeHeader, InPlaceTrigger::Scheduled);

    // Advance the active extent's anchor header to the last frame of this batch
    // (also exercises OBL-0422-1 kill step 7: TornHeader), skipping anchor
    // advancement on intermediate pre-prune receipt-prefix commits.
    let (last_frame_id, _, _, last_placement, last_generation) =
        batch.last().ok_or_else(corrupt)?;
    if advance_anchor {
        let cut_header = JournalFileHeader::with_frontiers(
            successor.lineage().database_id(),
            covered.frontier().application(),
            covered.frontier().administration(),
            last_placement.frame_hash,
        );
        let cut = InPlaceCut {
            header: cut_header,
            generation: *last_generation,
            last_frame: *last_placement,
            trigger: InPlaceTrigger::Scheduled,
        };
        advance_journal_anchor_to_cut_with_media(
            shared.journal_media.as_ref(),
            &journal_path(&shared.path),
            &cut,
        )
        .map_err(journal_io_error)?;
    }

    Ok((successor, *last_frame_id))
}

/// ADR-0422 decision 6: Standard follower journal recovery at open.
/// Verifies retained frames at or below redb's tail against the history roots,
/// replays any later `ReceivedReceipts` frames through Decision 3 checks into
/// one `Immediate` transaction, discards a torn tail at the last valid
/// checksum, anchors at the recovered tail, and immediately removes any
/// retired follower `.checkpoint` / `.sealing` extents (decision 10).
pub(in crate::store) fn recover_follower_durability_journal(
    shared: &SharedRedb,
) -> Result<(), StorageError> {
    if shared.application_commit_profile != RedbCommitProfile::Standard {
        return Ok(());
    }
    let corrupt = || storage_error(StorageErrorKind::CorruptData);
    let media = shared.journal_media.as_ref();
    let active_path = journal_path(&shared.path);
    let checkpoint_path = checkpoint_journal_path(&shared.path);
    let sealing_path = sealing_journal_path(&shared.path);

    let history = {
        let read = shared.database.begin_read().map_err(transaction_error)?;
        crate::changelog_v3_roots::read_checkpoint_roots(&read)?.ok_or_else(corrupt)?
    };
    let db_id = history.lineage().database_id();
    let has_any = media
        .try_exists(&active_path)
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
        || media
            .try_exists(&checkpoint_path)
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
        || media
            .try_exists(&sealing_path)
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;

    if !has_any {
        // Freshly bootstrapped archive before first Standard follower open:
        // create an empty journal extent anchored at its fence.
        let header = JournalFileHeader::with_frontiers(
            db_id,
            history.tail().frontier().application(),
            history.tail().frontier().administration(),
            history.tail().history_hash(),
        );
        received_receipts::reanchor_follower_journal_in_fresh_extent_with_media(
            media,
            &shared.path,
            shared.extent_profile,
            &header,
        )
        .map_err(journal_io_error)?;
        return Ok(());
    }

    // Scan `.checkpoint` (if present from an interrupted rotation) and then
    // active `.riffjournal`, collecting all `ReceivedReceipts` frames.
    let mut recovered_frames: Vec<JournalFrame> = Vec::new();
    let mut last_active_hash: Option<[u8; 32]> = None;
    if media
        .try_exists(&checkpoint_path)
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
    {
        scan_extent_journal_with_media(media, &checkpoint_path, db_id, |frame, _| {
            recovered_frames.push(frame.clone());
            Ok(())
        })
        .map_err(journal_io_error)?;
    }
    if media
        .try_exists(&active_path)
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
    {
        let (_, tail) = scan_extent_journal_with_media(media, &active_path, db_id, |frame, _| {
            recovered_frames.push(frame.clone());
            Ok(())
        })
        .map_err(journal_io_error)?;
        last_active_hash = Some(tail.last_hash);
    }

    // Collect receipts from all recovered ReceivedReceipts frames, verifying
    // any already-materialized receipts against redb's tail.
    let mut to_replay: Vec<AuthoritativeTransactionV3> = Vec::new();
    let redb_tail = history.tail();
    let mut expected_next_seq = redb_tail.sequence().get().saturating_add(1);

    for frame in &recovered_frames {
        if frame.kind() != JournalFrameKind::ReceivedReceipts {
            return Err(corrupt());
        }
        if frame.database_id() != db_id {
            return Err(corrupt());
        }
        for raw in frame.received_receipts() {
            let receipt = AuthoritativeTransactionV3::decode(raw).map_err(value_error)?;
            let seq = receipt.binding().sequence.get();
            if seq <= redb_tail.sequence().get() {
                if receipt.binding().database_id != db_id
                    || receipt.binding().history_incarnation
                        != history.lineage().history_incarnation()
                {
                    return Err(corrupt());
                }
                if seq == redb_tail.sequence().get() {
                    let point =
                        ChangelogHistoryPointV3::from_receipt(&receipt).map_err(value_error)?;
                    if point != redb_tail {
                        return Err(corrupt());
                    }
                }
            } else {
                if seq != expected_next_seq {
                    return Err(corrupt());
                }
                expected_next_seq = expected_next_seq.saturating_add(1);
                to_replay.push(receipt);
            }
        }
    }

    let final_history = if !to_replay.is_empty() {
        let mut write = shared.database.begin_write().map_err(transaction_error)?;
        write.set_two_phase_commit(true);
        write
            .set_durability(Durability::Immediate)
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        let current = crate::changelog_v3_roots::read_checkpoint_roots_for_write(&write)?
            .ok_or_else(corrupt)?;
        let meta = write.open_table(META).map_err(table_error)?;
        let retained = meta
            .get(key(N::ReplicationFollowerState)?)
            .map_err(precommit_storage_error)?
            .ok_or_else(corrupt)?;
        let state = *decode_replication_follower_state_v3(retained.value())
            .map_err(crate::error::codec_error)?
            .value();
        let (lineage, applied, _) = state.attached_state().ok_or_else(corrupt)?;
        if current.lineage() != lineage
            || current.tail() != applied
            || meta
                .get(META_CLEAN_CLOSE_LIFECYCLE)
                .map_err(precommit_storage_error)?
                .is_some()
        {
            return Err(corrupt());
        }
        drop(retained);
        drop(meta);

        let tables = table_inventory(&write)?;
        let mut successor = current;
        let mut source_usage =
            crate::source_usage_footprint::SourceUsageFootprint::fixed_source_absent();

        for receipt in &to_replay {
            source_usage.combine(
                crate::source_usage_footprint::SourceUsageFootprint::captured(receipt.mutations()),
            );
            if matches!(
                receipt.attribution(),
                ChangelogAttributionV3::Promotion | ChangelogAttributionV3::RestoreAnchor
            ) {
                return Err(corrupt());
            }
            successor = if receipt.attribution() == ChangelogAttributionV3::EpochStep {
                let step =
                    super::super::changelog_source_control::epoch_step::step_of_receipt(receipt)?;
                successor
                    .advance_epoch_step(receipt, &step)
                    .map_err(value_error)?
            } else {
                successor.advance(receipt).map_err(value_error)?
            };
            crate::command_prefix::validate_received_prefixes(&write, &tables, receipt)?;
            crate::application_export_ledger::validate_received(&write, &tables, receipt)?;
            for mutation in receipt.mutations() {
                if !tables.contains(mutation.namespace().table()) {
                    return Err(corrupt());
                }
                check_predecessor(&write, mutation)?;
            }
            for mutation in receipt.mutations() {
                apply_mutation(&write, mutation)?;
            }
            let meta = write.open_table(META).map_err(table_error)?;
            let app = meta
                .get(META_APPLICATION_SEQUENCE)
                .map_err(precommit_storage_error)?
                .ok_or_else(corrupt)?;
            let admin = meta
                .get(META_ADMINISTRATION_SEQUENCE)
                .map_err(precommit_storage_error)?
                .ok_or_else(corrupt)?;
            if crate::changelog_v3_roots::decode_physical_frontier(app.value(), admin.value())?
                != successor.tail().frontier()
            {
                return Err(corrupt());
            }
            drop(app);
            drop(admin);
            drop(meta);
        }

        let covered = successor.tail();
        stage_roots(
            &write,
            successor,
            state
                .reattached(successor.lineage(), covered, Some(covered))
                .map_err(value_error)?,
        )?;
        if crate::changelog_v3_roots::read_checkpoint_roots_for_write(&write)? != Some(successor) {
            return Err(corrupt());
        }
        source_usage.combine(
            crate::source_usage_footprint::SourceUsageFootprint::lineage_transition(
                current, successor,
            ),
        );
        // OBL-0422-2 mid-replay kill hook: aborts during journal recovery/promotion
        // replay before committing the replay transaction so boot recovery must
        // replay the entire suffix cleanly.
        #[cfg(feature = "test-fixtures")]
        if std::env::var_os("RIFFDB_TEST_FOLLOWER_REPLAY_ABORT").is_some() {
            if let Some(marker) = std::env::var_os("RIFFDB_TEST_FOLLOWER_KILL_MARKER") {
                let _ = std::fs::write(&marker, b"mid_replay");
            }
            crate::hooks::abort_without_core_dump();
        }
        shared.commit_with_source_usage_footprint(
            write,
            crate::source_continuation::SourceContinuationFootprint::unknown(),
            source_usage,
        )?;
        successor
    } else {
        history
    };

    // Anchor active extent at the recovered tail (clearing any torn bytes past
    // the last valid checksum) and immediately remove retired follower extents.
    if let Some(active_hash) = last_active_hash {
        let anchor_header = JournalFileHeader::with_frontiers(
            db_id,
            final_history.tail().frontier().application(),
            final_history.tail().frontier().administration(),
            active_hash,
        );
        if advance_journal_anchor_with_media(media, &active_path, &anchor_header).is_err() {
            // If recovery only had a `.checkpoint` extent or anchor hash mismatch
            // after an interrupted rotation, install a fresh extent anchored at
            // the recovered tail.
            received_receipts::reanchor_follower_journal_in_fresh_extent_with_media(
                media,
                &shared.path,
                shared.extent_profile,
                &anchor_header,
            )
            .map_err(journal_io_error)?;
        }
    } else {
        let fresh = JournalFileHeader::with_frontiers(
            db_id,
            final_history.tail().frontier().application(),
            final_history.tail().frontier().administration(),
            final_history.tail().history_hash(),
        );
        received_receipts::reanchor_follower_journal_in_fresh_extent_with_media(
            media,
            &shared.path,
            shared.extent_profile,
            &fresh,
        )
        .map_err(journal_io_error)?;
    }
    received_receipts::retire_follower_extent_with_media(media, &shared.path)
        .map_err(journal_io_error)?;
    Ok(())
}

/// Materializes any unmaterialized Standard follower journal frames at `path`
/// before offline promotion recovery (Decision 7) or fork crossing/truncation
/// (Decision 8). No-op when no follower journal sidecars exist.
fn infer_follower_extent_profile(path: &Path) -> crate::journal::JournalExtentProfile {
    for candidate in [
        journal_path(path),
        checkpoint_journal_path(path),
        sealing_journal_path(path),
        spare_journal_path(path),
    ] {
        if let Ok(meta) = std::fs::metadata(&candidate)
            && usize::try_from(meta.len()).ok()
                == Some(EXTENT_DATA_OFFSET + COMPACT_EXTENT_DATA_BYTES)
        {
            return crate::journal::JournalExtentProfile::Compact;
        }
    }
    crate::journal::JournalExtentProfile::Standard
}

pub(crate) fn materialize_follower_journal_if_present(path: &Path) -> Result<(), StorageError> {
    let media = crate::media::RealJournalMedia;
    let active = journal_path(path);
    let has_active = media
        .try_exists(&active)
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
    let has_pending_sidecar = media
        .try_exists(&checkpoint_journal_path(path))
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
        || media
            .try_exists(&sealing_journal_path(path))
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
    if !has_active && !has_pending_sidecar {
        return Ok(());
    }
    // When only an active extent exists, inspect it read-only first: an empty
    // cleanly-anchored extent has nothing to materialize, so refused cutovers
    // or anchor checks never open redb writable or rewrite a byte of `.redb`.
    if has_active && !has_pending_sidecar {
        let db_id = crate::journal::read_extent_database_id_with_media(&media, &active)?;
        let (_, tail) = scan_extent_journal_with_media(&media, &active, db_id, |_, _| Ok(()))
            .map_err(journal_io_error)?;
        if tail.transition_count == 0 && !tail.incomplete_tail {
            return Ok(());
        }
    }
    let extent_profile = infer_follower_extent_profile(path);
    let _recovered = super::RedbFollowerStore::open_with_profile_and_extent_profile(
        path,
        RedbCommitProfile::Standard,
        extent_profile,
    )?;
    Ok(())
}

/// After an offline promotion cutover commits to redb (Decision 7), advances
/// the existing follower journal extent's anchor to the promoted tail so the
/// promoted primary continues in the same extent after the anchor.
pub(crate) fn advance_follower_journal_anchor_after_promotion(
    path: &Path,
    promoted: ChangelogHistoryStateV3,
) -> Result<(), StorageError> {
    let media = crate::media::RealJournalMedia;
    let active = journal_path(path);
    if !media
        .try_exists(&active)
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
    {
        return Ok(());
    }
    let db_id = promoted.lineage().database_id();
    let (_, tail) = scan_extent_journal_with_media(&media, &active, db_id, |_, _| Ok(()))
        .map_err(journal_io_error)?;
    let header = JournalFileHeader::with_frontiers(
        db_id,
        promoted.tail().frontier().application(),
        promoted.tail().frontier().administration(),
        tail.last_hash,
    );
    advance_journal_anchor_with_media(&media, &active, &header).map_err(journal_io_error)?;
    received_receipts::retire_follower_extent_with_media(&media, path).map_err(journal_io_error)?;
    Ok(())
}

/// ADR-0422 decision 8: after a fork anchor crossing or accepted-loss
/// truncation commits at `anchor`, reanchors the follower journal in a fresh
/// synced extent at `anchor` so no journaled frame past the anchor survives.
pub(crate) fn reanchor_follower_journal_after_crossing(
    path: &Path,
    anchor: ChangelogHistoryStateV3,
    extent_profile: Option<crate::journal::JournalExtentProfile>,
) -> Result<(), StorageError> {
    let media = crate::media::RealJournalMedia;
    let has_any = media
        .try_exists(&journal_path(path))
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
        || media
            .try_exists(&checkpoint_journal_path(path))
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
        || media
            .try_exists(&sealing_journal_path(path))
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
        || media
            .try_exists(&spare_journal_path(path))
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
    if !has_any {
        return Ok(());
    }
    let extent_profile = extent_profile.unwrap_or_else(|| infer_follower_extent_profile(path));
    let header = JournalFileHeader::with_frontiers(
        anchor.lineage().database_id(),
        anchor.tail().frontier().application(),
        anchor.tail().frontier().administration(),
        anchor.tail().history_hash(),
    );
    received_receipts::reanchor_follower_journal_in_fresh_extent_with_media(
        &media,
        path,
        extent_profile,
        &header,
    )
    .map_err(journal_io_error)
}

/// Reconciles an active `.riffjournal` after a promotion cutover or retirement
/// commit (`ADR-0422` decision 7): refuses any `.checkpoint`/`.sealing` sidecar
/// or non-empty suffix, permits an empty anchored extent whose header frontier
/// is at or before `history` (covering a crash between the redb commit and
/// `advance_follower_journal_anchor_after_promotion`), and idempotently
/// advances the anchor header to `history`.
pub(crate) fn reconcile_journal_empty_at_or_before_frontier(
    path: &Path,
    history: ChangelogHistoryStateV3,
) -> Result<(), StorageError> {
    let media = crate::media::RealJournalMedia;
    for forbidden in [checkpoint_journal_path(path), sealing_journal_path(path)] {
        if media
            .try_exists(&forbidden)
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
        {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
    }
    let active = journal_path(path);
    if !media
        .try_exists(&active)
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
    {
        return Ok(());
    }
    let db_id = history.lineage().database_id();
    let (header, tail) = scan_extent_journal_with_media(&media, &active, db_id, |_, _| Ok(()))
        .map_err(journal_io_error)?;
    let target_app = history.tail().frontier().application();
    let target_admin = history.tail().frontier().administration();
    if tail.transition_count != 0
        || tail.incomplete_tail
        || header.database_id() != db_id
        || header.checkpoint_sequence() > target_app
        || header.checkpoint_administration_sequence() > target_admin
    {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    if header.checkpoint_sequence() != target_app
        || header.checkpoint_administration_sequence() != target_admin
    {
        let advanced =
            JournalFileHeader::with_frontiers(db_id, target_app, target_admin, tail.last_hash);
        advance_journal_anchor_with_media(&media, &active, &advanced).map_err(journal_io_error)?;
    }
    Ok(())
}

/// Verifies that no unmaterialized follower journal suffix exists beside `path`
/// and that any active `.riffjournal` extent is anchored at `history`'s exact
/// frontier with zero suffix frames (`ADR-0422` decision 7).
pub(crate) fn verify_journal_empty_at_frontier(
    path: &Path,
    history: ChangelogHistoryStateV3,
) -> Result<(), StorageError> {
    verify_journal_empty_at_frontier_with_media(&crate::media::RealJournalMedia, path, history)
}

pub(super) fn verify_journal_empty_at_frontier_with_media(
    media: &dyn JournalMedia,
    path: &Path,
    history: ChangelogHistoryStateV3,
) -> Result<(), StorageError> {
    for forbidden in [checkpoint_journal_path(path), sealing_journal_path(path)] {
        if media
            .try_exists(&forbidden)
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
        {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
    }
    let active = journal_path(path);
    if !media
        .try_exists(&active)
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
    {
        return Ok(());
    }
    let db_id = history.lineage().database_id();
    let (header, tail) = scan_extent_journal_with_media(media, &active, db_id, |_, _| Ok(()))
        .map_err(journal_io_error)?;
    if tail.transition_count != 0
        || tail.incomplete_tail
        || header.database_id() != db_id
        || header.checkpoint_sequence() != history.tail().frontier().application()
        || header.checkpoint_administration_sequence() != history.tail().frontier().administration()
    {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    Ok(())
}

/// Read-only inspection of a closed follower store's journal tail (`ADR-0422`
/// decisions 4 and 8). Advances `redb_history` over any `ReceivedReceipts`
/// frames present in `.checkpoint` / `.riffjournal` past `redb_history.tail()`,
/// refusing any non-follower frame kind, without writing to disk.
pub(crate) fn journal_tail_history_from_disk(
    path: &Path,
    redb_history: ChangelogHistoryStateV3,
) -> Result<ChangelogHistoryStateV3, StorageError> {
    let corrupt = || storage_error(StorageErrorKind::CorruptData);
    let media = crate::media::RealJournalMedia;
    let active = journal_path(path);
    let checkpoint = checkpoint_journal_path(path);
    let sealing = sealing_journal_path(path);
    if media
        .try_exists(&sealing)
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
    {
        return Err(corrupt());
    }
    let db_id = redb_history.lineage().database_id();
    let mut frames: Vec<JournalFrame> = Vec::new();
    for extent in [&checkpoint, &active] {
        if media
            .try_exists(extent)
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
        {
            scan_extent_journal_with_media(&media, extent, db_id, |frame, _| {
                frames.push(frame.clone());
                Ok(())
            })
            .map_err(journal_io_error)?;
        }
    }
    let mut current = redb_history;
    let redb_seq = redb_history.tail().sequence().get();
    for frame in &frames {
        if frame.kind() != JournalFrameKind::ReceivedReceipts || frame.database_id() != db_id {
            return Err(corrupt());
        }
        for raw in frame.received_receipts() {
            let receipt = AuthoritativeTransactionV3::decode(raw).map_err(value_error)?;
            let seq = receipt.binding().sequence.get();
            if seq <= redb_seq {
                if receipt.binding().database_id != db_id
                    || receipt.binding().history_incarnation
                        != redb_history.lineage().history_incarnation()
                {
                    return Err(corrupt());
                }
                if seq == redb_seq
                    && ChangelogHistoryPointV3::from_receipt(&receipt).map_err(value_error)?
                        != redb_history.tail()
                {
                    return Err(corrupt());
                }
                continue;
            }
            if matches!(
                receipt.attribution(),
                ChangelogAttributionV3::Promotion | ChangelogAttributionV3::RestoreAnchor
            ) {
                return Err(corrupt());
            }
            current = if receipt.attribution() == ChangelogAttributionV3::EpochStep {
                let step =
                    super::super::changelog_source_control::epoch_step::step_of_receipt(&receipt)?;
                current
                    .advance_epoch_step(&receipt, &step)
                    .map_err(value_error)?
            } else {
                current.advance(&receipt).map_err(value_error)?
            };
        }
    }
    Ok(current)
}
