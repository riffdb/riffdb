//! Existing shared-store journal runtime and checkpoint extent rotation.
//! Extraction keeps the original publication, media and writer ownership intact.

use super::*;

/// The overlay bytes a write may stage over (`ADR-0417`); zero while the
/// `test-fixtures` overlay ceiling hook is armed.
pub(crate) fn overlay_stage_bound() -> usize {
    #[cfg(feature = "test-fixtures")]
    {
        if crate::capacity_fixture::overlay_ceiling_armed() {
            return 0;
        }
        if let Some(ceiling) = crate::capacity_fixture::standard_overlay_ceiling_bytes() {
            return ceiling * 3 / 4;
        }
    }
    JOURNAL_STAGE_OVERLAY_MAX_PREDECESSOR_BYTES
}

pub(crate) fn checkpoint_start_overlay_bytes() -> usize {
    #[cfg(feature = "test-fixtures")]
    if let Some(ceiling) = crate::capacity_fixture::standard_overlay_ceiling_bytes() {
        return ceiling / 2;
    }
    JOURNAL_CHECKPOINT_START_OVERLAY_BYTES
}

/// Progress steps one admission takes under the writer lease (publishing the
/// pending prefix, installing a finished checkpoint, starting one) before it
/// waits off the lease for the in-flight checkpoint.
const OVERLAY_ADMISSION_PASSES: usize = 5;

/// How often a cancellable admission wait looks for its request's
/// cancellation while it waits for the in-flight checkpoint.
const ADMISSION_CANCELLATION_SLICE: Duration = Duration::from_millis(20);

/// What a write above the overlay admission bound does next, decided under
/// the writer lease (`ADR-0420` decision 8).
pub(super) enum OverlayAdmission {
    /// Proceed under the lease when the overlay has room, or finish the
    /// headroom check when retirement belongs to the write's own admission.
    Proceed,
    /// Release the lease and wait for this in-flight checkpoint, then retry.
    AwaitCheckpoint(Arc<CheckpointCompletion>),
}

/// Waits, holding no storage lock, lease or gate, for `completion` until
/// `wait` ends. A wait that ends first, or whose request is cancelled, is the
/// write's refusal before durability as retryable overload (`ADR-0420`
/// decision 8).
pub(super) fn await_checkpoint_for_admission(
    completion: &CheckpointCompletion,
    wait: &riffdb_storage_api::WriteAdmissionWait,
) -> Result<(), StorageError> {
    // The wait's observer, the sole command writer's intake, learns that the
    // writer now waits, and keeps answering its queued work meanwhile.
    let _awaiting = wait.awaiting();
    loop {
        if wait.is_over() {
            return Err(StorageError::capacity_refused(
                StorageCapacityRefusal::OverlayCeiling,
            ));
        }
        let until = if wait.is_cancellable() {
            wait.ends_at()
                .min(Instant::now() + ADMISSION_CANCELLATION_SLICE)
        } else {
            wait.ends_at()
        };
        if completion.wait_until(until) {
            return Ok(());
        }
    }
}

enum JournalRuntimePurpose {
    Writer,
    GracefulClose,
}

/// What one asynchronous checkpoint start did.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum CheckpointStart {
    /// No checkpoint was due or possible now.
    Unchanged,
    /// A checkpoint is in flight: in place, or a rotation onto a published
    /// spare.
    Started,
    /// The write's own admission must retire the previous extent.
    RotationNeedsRetirement,
    /// A fullness or reanchor rotation freed the checkpoint and sealing
    /// names, completed its missing spare, or both, before taking the
    /// runtime; it rotates on its next attempt. Carries whether the rotation
    /// was forced by a test fixture.
    RotationPrepared(FixtureRotation),
}

/// A test-fixtures checkpoint request that rotates whatever the fullness,
/// carried from the attempt that consumed it to the retry. Outside
/// `test-fixtures` builds it has no field and reads false, so no production
/// path can rotate an extent that is neither full nor reanchoring
/// (ADR-0417 decision 1).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) struct FixtureRotation {
    #[cfg(feature = "test-fixtures")]
    requested: bool,
}

impl FixtureRotation {
    /// Whether a test fixture forced this rotation; always false outside
    /// `test-fixtures` builds.
    pub(super) const fn requested(self) -> bool {
        #[cfg(feature = "test-fixtures")]
        {
            self.requested
        }
        #[cfg(not(feature = "test-fixtures"))]
        {
            false
        }
    }

    #[cfg(feature = "test-fixtures")]
    const fn from_request(requested: bool) -> Self {
        Self { requested }
    }
}

/// Whether an asynchronous checkpoint start may rotate the active extent.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RotationRule {
    /// Only at fullness or on a required reanchor (ADR-0417 decision 1).
    WhenRequired,
    /// Headroom may rotate only when no previous extent needs retirement.
    NamesAlreadyFree,
    /// Test fixtures that exercise sealing and retirement rotate whenever a
    /// suffix exists.
    #[cfg(test)]
    Forced,
}

/// Fences writes when a rotation stops part-way, with the capacity cause of
/// the failure that stopped it, if any (`ADR-0420` decision 8).
struct JournalRotationFailureFence<'a>(Option<&'a SharedRedb>, Option<StorageCapacityRefusal>);

impl JournalRotationFailureFence<'_> {
    /// Keeps `error`'s capacity cause for the fence and returns it.
    fn record(&mut self, error: StorageError) -> StorageError {
        self.1 = self.1.or(error.capacity_refusal());
        error
    }
}

impl Drop for JournalRotationFailureFence<'_> {
    fn drop(&mut self) {
        if let Some(shared) = self.0 {
            shared.fence_writes(self.1);
        }
    }
}

impl SharedRedb {
    pub(super) fn journal_runtime(
        &self,
    ) -> Result<std::sync::MutexGuard<'_, Option<JournalRuntime>>, StorageError> {
        self.initialize_journal_runtime(JournalRuntimePurpose::Writer)
    }

    /// Closing still needs the exact active extent, but no capacity for future
    /// writes. Existing sealing jobs are joined by the ordinary close barrier.
    pub(super) fn journal_runtime_for_graceful_close(
        &self,
    ) -> Result<std::sync::MutexGuard<'_, Option<JournalRuntime>>, StorageError> {
        self.initialize_journal_runtime(JournalRuntimePurpose::GracefulClose)
    }

    fn initialize_journal_runtime(
        &self,
        purpose: JournalRuntimePurpose,
    ) -> Result<std::sync::MutexGuard<'_, Option<JournalRuntime>>, StorageError> {
        let mut runtime = self
            .journal_runtime
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        if runtime.is_none() {
            let frontier = self
                .durable_read_frontier
                .read()
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
            let predecessor = frontier
                .as_ref()
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
            let database_id = read_identity_from_read_transaction(predecessor)?;
            let checkpoint_sequence = read_commit_tail(predecessor)?;
            let checkpoint_administration_sequence = read_administration_tail(predecessor)?;
            let changelog_history = if crate::changelog_v3_journal::has_recovery_roots(predecessor)?
            {
                Some(
                    crate::changelog_v3_roots::read_checkpoint_roots(predecessor)?
                        .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?,
                )
            } else {
                None
            };
            drop(frontier);
            let path = crate::journal::journal_path(&self.path);
            let (mut header, mut tail) = match crate::journal::scan_journal_with_media(
                self.journal_media.as_ref(),
                &path,
                database_id,
                |_| Ok(()),
            )
            .map_err(journal_io_error)?
            {
                Some((header, tail)) => (header, tail),
                None => (
                    crate::journal::JournalFileHeader::with_frontiers(
                        database_id,
                        checkpoint_sequence,
                        checkpoint_administration_sequence,
                        [0; 32],
                    ),
                    crate::journal::JournalScanTail {
                        last_sequence: checkpoint_sequence,
                        last_administration_sequence: checkpoint_administration_sequence,
                        last_hash: [0; 32],
                        incomplete_tail: false,
                        complete_bytes: 0,
                        transition_count: 0,
                        command_count: 0,
                        audit_count: 0,
                    },
                ),
            };
            let empty_tail_matches_header = header.database_id() == database_id
                && tail.last_sequence == header.checkpoint_sequence()
                && tail.last_administration_sequence == header.checkpoint_administration_sequence()
                && !tail.incomplete_tail
                && tail.transition_count == 0
                && tail.command_count == 0
                && tail.audit_count == 0;
            if empty_tail_matches_header
                && header.checkpoint_sequence() <= checkpoint_sequence
                && header.checkpoint_administration_sequence() <= checkpoint_administration_sequence
                && (header.checkpoint_sequence() != checkpoint_sequence
                    || header.checkpoint_administration_sequence()
                        != checkpoint_administration_sequence)
            {
                let checkpoint_hash = tail.last_hash;
                header = crate::journal::JournalFileHeader::with_frontiers(
                    database_id,
                    checkpoint_sequence,
                    checkpoint_administration_sequence,
                    checkpoint_hash,
                );
                crate::journal::advance_journal_anchor_with_media(
                    self.journal_media.as_ref(),
                    &path,
                    &header,
                )
                .map_err(journal_io_error)?;
                tail = crate::journal::JournalScanTail {
                    last_sequence: checkpoint_sequence,
                    last_administration_sequence: checkpoint_administration_sequence,
                    last_hash: checkpoint_hash,
                    incomplete_tail: false,
                    complete_bytes: tail.complete_bytes,
                    transition_count: 0,
                    command_count: 0,
                    audit_count: 0,
                };
            }
            if header.database_id() != database_id
                || header.checkpoint_sequence() != checkpoint_sequence
                || header.checkpoint_administration_sequence() != checkpoint_administration_sequence
                || tail.last_sequence != checkpoint_sequence
                || tail.last_administration_sequence != checkpoint_administration_sequence
                || tail.incomplete_tail
                || tail.transition_count != 0
            {
                return Err(storage_error(StorageErrorKind::CorruptData));
            }
            let spare_header = crate::journal::JournalFileHeader::with_frontiers(
                database_id,
                tail.last_sequence,
                tail.last_administration_sequence,
                tail.last_hash,
            );
            let idle = self
                .idle_journal_lane
                .lock()
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
                .take();
            let physical_bytes = crate::journal::extent_used_bytes(tail.complete_bytes);
            // The lane this store's own drain left keeps its frame count;
            // frames already in an extent the store opens are bounded by
            // their bytes, reading nothing (ADR-0417 Amendment 1 item 2).
            let (lane, extent_frames) = match idle {
                Some(idle)
                    if idle.database_id == database_id
                        && idle.physical_bytes == physical_bytes
                        && Arc::strong_count(&idle.lane) == 1
                        && idle
                            .lane
                            .can_reuse_cursor(
                                self.journal_media.as_ref(),
                                &path,
                                &header,
                                physical_bytes,
                            )
                            .map_err(journal_io_error)? =>
                {
                    (idle.lane, idle.extent_frames)
                }
                other => {
                    drop(other);
                    let lane = Arc::new(
                        crate::journal::JournalLane::open_with_media_and_capacity(
                            self.journal_media.as_ref(),
                            &path,
                            &header,
                            self.extent_profile.extent_data_bytes(),
                            #[cfg(feature = "test-fixtures")]
                            self.test_controller.clone(),
                        )
                        .map_err(journal_io_error)?,
                    );
                    (
                        lane,
                        crate::journal::extent_frames_upper_bound(physical_bytes),
                    )
                }
            };
            if matches!(purpose, JournalRuntimePurpose::Writer) {
                // Refresh an existing spare's generation now. A missing one (the
                // last rotation consumed it, or recovery removed it) is prepared
                // off the writer's path only once extent fullness reaches a
                // quarter (ADR-0317 Amendment 1 item 2 as amended by ADR-0417).
                let spare_path = crate::journal::spare_journal_path(&self.path);
                let spare_guard = self
                    .journal_spare
                    .lock()
                    .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
                if self
                    .journal_media
                    .try_exists(&spare_path)
                    .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
                {
                    crate::journal::reset_journal_after_with_media_and_capacity(
                        self.journal_media.as_ref(),
                        &spare_path,
                        &spare_header,
                        &path,
                        self.extent_profile.extent_data_bytes(),
                    )
                    .map_err(journal_io_error)?;
                    self.journal_spare_ready.store(true, Ordering::Release);
                    drop(spare_guard);
                } else {
                    drop(spare_guard);
                    let progress =
                        self.journal_checkpoint_progress(physical_bytes, extent_frames)?;
                    self.note_journal_progress(progress, spare_header)?;
                }
            }
            *runtime = Some(JournalRuntime {
                changelog_history,
                lane,
                database_id,
                last_sequence: checkpoint_sequence,
                last_administration_sequence: checkpoint_administration_sequence,
                last_hash: header.checkpoint_frame_hash(),
                published_sequence: checkpoint_sequence,
                published_administration_sequence: checkpoint_administration_sequence,
                published_hash: header.checkpoint_frame_hash(),
                suffix_transitions: 0,
                suffix_commands: 0,
                suffix_audits: 0,
                suffix_bytes: 0,
                // Frames before the anchor stay in the extent (ADR-0263), so
                // physical capacity starts from the retained prefix.
                suffix_physical_bytes: physical_bytes,
                extent_frames,
                suffix_frames: Vec::new(),
                unpublished_transitions: 0,
                unpublished_commands: 0,
                unpublished_audits: 0,
                unpublished_bytes: 0,
                reanchor_required: false,
            });
        }
        Ok(runtime)
    }

    /// The active extent's fullness: physical bytes in use over the rotation
    /// threshold (ADR-0317 Amendment 1 item 1 as amended by ADR-0417).
    /// Spare preparation reads it; rotation decisions compare the bytes.
    pub(super) fn journal_checkpoint_progress(
        &self,
        physical_bytes: usize,
        frames: usize,
    ) -> Result<crate::journal::CheckpointProgress, StorageError> {
        let threshold = self
            .extent_profile
            .rotation_threshold_bytes(frames)
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        Ok(crate::journal::CheckpointProgress::of(
            physical_bytes,
            threshold,
        ))
    }

    /// The progress to note after a frame append, from the physical byte
    /// count the writer has just updated under the runtime lock (ADR-0317
    /// Amendment 2 item 4). Noted with [`Self::note_journal_progress`] once
    /// that lock is released, it starts a preparation past the threshold even
    /// while a checkpoint is in flight or a suffix is unpublished. A failure
    /// to start one is not the admission's failure: the next note retries it.
    pub(super) fn journal_progress_note(
        &self,
        runtime: &JournalRuntime,
    ) -> Option<(
        crate::journal::CheckpointProgress,
        crate::journal::JournalFileHeader,
    )> {
        let progress = self
            .journal_checkpoint_progress(runtime.suffix_physical_bytes, runtime.extent_frames)
            .ok()?;
        Some((
            progress,
            crate::journal::JournalFileHeader::with_frontiers(
                runtime.database_id,
                runtime.last_sequence,
                runtime.last_administration_sequence,
                runtime.last_hash,
            ),
        ))
    }

    fn standard_deferred_rows_bytes(&self) -> Result<usize, StorageError> {
        if !self.deferred_rows.checkpoints_defer() || self.deferred_rows.enabled() {
            return Ok(0);
        }
        Ok(self.deferred_rows.current()?.bytes())
    }

    pub(super) fn published_overlay_charged_bytes(&self) -> Result<usize, StorageError> {
        let overlay = self
            .composite_publication
            .read()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
            .as_ref()
            .map(crate::composite_view::RedbCompositePublication::overlay_charged_bytes)
            .transpose()?
            .unwrap_or(0);
        Ok(overlay.saturating_add(self.standard_deferred_rows_bytes()?))
    }

    pub(super) fn private_overlay_charged_bytes(&self) -> Result<usize, StorageError> {
        if let Some(private) = self
            .private_composite_frontier
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
            .as_ref()
        {
            return Ok(private
                .overlay()
                .charged_bytes()
                .saturating_add(self.standard_deferred_rows_bytes()?));
        }
        self.published_overlay_charged_bytes()
    }

    pub(super) fn drain_pending_prefix_for_checkpoint_if_needed(
        self: &Arc<Self>,
    ) -> Result<(), StorageError> {
        let profile = self.extent_profile;
        let overlay_bytes = self.private_overlay_charged_bytes()?;
        let should_drain = {
            let checkpoint = self
                .journal_checkpoint
                .lock()
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
            let runtime = self
                .journal_runtime
                .lock()
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
            let Some(runtime) = runtime.as_ref() else {
                return Ok(());
            };
            if (runtime.unpublished_transitions == 0 && runtime.unpublished_bytes == 0)
                || checkpoint.is_some()
            {
                false
            } else {
                runtime.reanchor_required
                    || runtime.suffix_transitions >= journal_checkpoint_start_transitions()
                    || runtime.suffix_bytes >= JOURNAL_CHECKPOINT_START_BYTES
                    || profile.extent_is_full(runtime.suffix_physical_bytes, runtime.extent_frames)
                    || (runtime.suffix_transitions != 0
                        && self.mutation_gate.source_checkpoint_requested()?)
                    || overlay_bytes >= checkpoint_start_overlay_bytes()
            }
        };
        if should_drain {
            self.publish_pending_journal_prefix()?;
        }
        Ok(())
    }

    /// Under the writer lease: admits a stage only below the overlay bound.
    /// Above it this publishes the pending prefix, installs a finished
    /// checkpoint or starts one, and otherwise names the in-flight checkpoint
    /// the caller waits for off the lease (`ADR-0420` decision 8). When no
    /// checkpoint can start to drain the stage the write is refused with the
    /// prior non-retryable `LimitExceeded`, or for exhausted storage when
    /// that is why it could not start.
    pub(super) fn overlay_stage_admission(
        self: &Arc<Self>,
        admission: JournalAdmission,
    ) -> Result<OverlayAdmission, StorageError> {
        let bound = overlay_stage_bound();
        for _ in 0..OVERLAY_ADMISSION_PASSES {
            if self.private_overlay_charged_bytes()? <= bound {
                return Ok(OverlayAdmission::Proceed);
            }
            let has_unpublished = {
                let runtime = self.journal_runtime()?;
                runtime.as_ref().is_some_and(|runtime| {
                    runtime.unpublished_transitions != 0 || runtime.unpublished_bytes != 0
                })
            };
            if has_unpublished {
                self.publish_pending_journal_prefix()?;
                continue;
            }
            if self.async_checkpoint_in_flight()? {
                // Installs a finished checkpoint; an observed failure fences
                // writes with its cause and refuses this one.
                self.poll_async_checkpoint_locked(false)?;
                if let Some(completion) = self.in_flight_checkpoint_completion()? {
                    return Ok(OverlayAdmission::AwaitCheckpoint(completion));
                }
                continue;
            }
            // A start that fails for exhausted storage refuses as such.
            if self.start_checkpoint_for_admission(admission)?
                == CheckpointStart::RotationNeedsRetirement
            {
                return Ok(OverlayAdmission::Proceed);
            }
            if !self.async_checkpoint_in_flight()? {
                #[cfg(feature = "test-fixtures")]
                let ceiling_forced_zero = crate::capacity_fixture::overlay_ceiling_armed();
                #[cfg(not(feature = "test-fixtures"))]
                let ceiling_forced_zero = false;
                if !ceiling_forced_zero && self.fold_standard_deferred_through(u64::MAX)? {
                    continue;
                }
                return Err(storage_error(StorageErrorKind::LimitExceeded));
            }
        }
        match self.in_flight_checkpoint_completion()? {
            Some(completion) => Ok(OverlayAdmission::AwaitCheckpoint(completion)),
            None => Err(StorageError::capacity_refused(
                StorageCapacityRefusal::OverlayCeiling,
            )),
        }
    }

    /// Without the writer lease, and changing nothing: whether a journal
    /// frame begun now might have to wait for capacity (`ADR-0420` decision
    /// 8), as far as the current state shows it. `false` admits it without
    /// taking the lease: its overlay is within the bound, and no in-flight
    /// checkpoint holds a full extent's rotation.
    pub(super) fn journaled_admission_may_wait(&self) -> Result<bool, StorageError> {
        if self.private_overlay_charged_bytes()? > overlay_stage_bound() {
            return Ok(true);
        }
        if self.in_flight_checkpoint_completion()?.is_none() {
            return Ok(false);
        }
        let profile = self.extent_profile;
        let rotation_due = self
            .journal_runtime
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
            .as_ref()
            .is_some_and(|runtime| {
                runtime.reanchor_required
                    || profile.extent_is_full(runtime.suffix_physical_bytes, runtime.extent_frames)
            });
        Ok(rotation_due)
    }

    /// The completion of the checkpoint still materializing, if one is.
    pub(in crate::store) fn in_flight_checkpoint_completion(
        &self,
    ) -> Result<Option<Arc<CheckpointCompletion>>, StorageError> {
        Ok(self
            .journal_checkpoint
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
            .as_ref()
            .and_then(|state| state.completion.clone()))
    }

    pub(super) fn maybe_start_async_checkpoint(self: &Arc<Self>) -> Result<(), StorageError> {
        self.start_async_checkpoint(false, RotationRule::WhenRequired)
            .map(drop)
    }

    pub(super) fn start_checkpoint_for_admission(
        self: &Arc<Self>,
        admission: JournalAdmission,
    ) -> Result<CheckpointStart, StorageError> {
        let rule = match admission {
            JournalAdmission::Headroom => RotationRule::NamesAlreadyFree,
            JournalAdmission::Begin => RotationRule::WhenRequired,
        };
        self.start_async_checkpoint(false, rule)
    }

    /// A checkpoint started now whatever the schedule: in place, unless the
    /// extent is full or must reanchor (ADR-0417 decision 2). Only tests and
    /// fixtures start one directly; production starts through the schedule
    /// or a source request.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub(super) fn start_async_checkpoint_for_direct_write(
        self: &Arc<Self>,
    ) -> Result<CheckpointStart, StorageError> {
        self.start_async_checkpoint(true, RotationRule::WhenRequired)
    }

    /// Test fixtures that need a sealed extent rotate whatever the fullness.
    #[cfg(test)]
    pub(super) fn start_forced_rotation_for_test(
        self: &Arc<Self>,
    ) -> Result<CheckpointStart, StorageError> {
        self.start_async_checkpoint(true, RotationRule::Forced)
    }

    fn start_async_checkpoint(
        self: &Arc<Self>,
        direct_write: bool,
        rule: RotationRule,
    ) -> Result<CheckpointStart, StorageError> {
        match self.start_async_checkpoint_once(direct_write, rule, FixtureRotation::default())? {
            // The rotation freed its extent names and completed its missing
            // spare before taking the runtime; it now finds both ready.
            CheckpointStart::RotationPrepared(forced) => {
                match self.start_async_checkpoint_once(direct_write, rule, forced)? {
                    CheckpointStart::RotationPrepared(_) => {
                        Err(storage_error(StorageErrorKind::Unavailable))
                    }
                    started => Ok(started),
                }
            }
            started => Ok(started),
        }
    }

    /// Under the writer lease, before an admission that appends a frame:
    /// when the active extent is full, or must reanchor, while a checkpoint
    /// still owns the slot, the rotation can start only once it installs
    /// (ADR-0417 decisions 3 and 6). A finished checkpoint is installed here,
    /// publishing the pending prefix it waits for; an unfinished one's
    /// completion is returned, and the caller releases the lease, waits for
    /// it, and retries, so a frame never crosses capacity.
    pub(super) fn rotation_wait_for_checkpoint(
        self: &Arc<Self>,
    ) -> Result<Option<Arc<CheckpointCompletion>>, StorageError> {
        let profile = self.extent_profile;
        for _ in 0..2 {
            let completion = {
                let checkpoint = self
                    .journal_checkpoint
                    .lock()
                    .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
                let Some(state) = checkpoint.as_ref() else {
                    return Ok(None);
                };
                let rotation_due = self
                    .journal_runtime
                    .lock()
                    .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
                    .as_ref()
                    .is_some_and(|runtime| {
                        runtime.reanchor_required
                            || profile.extent_is_full(
                                runtime.suffix_physical_bytes,
                                runtime.extent_frames,
                            )
                    });
                if !rotation_due {
                    return Ok(None);
                }
                state.completion.clone()
            };
            if completion.is_some() {
                crate::journal::record_checkpoint_rotation_wait();
                return Ok(completion);
            }
            // Finished but not installed: installation waits for the pending
            // prefix to publish.
            self.publish_pending_journal_prefix()?;
            self.poll_async_checkpoint_locked(false)?;
        }
        Err(storage_error(StorageErrorKind::Unavailable))
    }

    /// One attempt to start a checkpoint. `fixture` carries a test-fixtures
    /// checkpoint request that an earlier attempt consumed.
    fn start_async_checkpoint_once(
        self: &Arc<Self>,
        direct_write: bool,
        rule: RotationRule,
        fixture: FixtureRotation,
    ) -> Result<CheckpointStart, StorageError> {
        let forced = fixture.requested();
        if self.mutation_gate.source_publication_requested()? {
            // The ordinary writer owns this lease. Complete only its existing
            // submitted FIFO prefix, retaining results for original owners.
            self.publish_pending_journal_prefix()?;
        }
        let mut checkpoint_guard = self
            .journal_checkpoint
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        // One checkpoint in flight per database; a rotation also waits for the
        // slot to be free (ADR-0417 decision 6).
        if checkpoint_guard.is_some() {
            return Ok(CheckpointStart::Unchanged);
        }
        let mut runtime_guard = self
            .journal_runtime
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        let Some(runtime) = runtime_guard.as_ref() else {
            return Ok(CheckpointStart::Unchanged);
        };
        if runtime.unpublished_transitions != 0 || runtime.unpublished_bytes != 0 {
            return Ok(CheckpointStart::Unchanged);
        }
        #[cfg(feature = "test-fixtures")]
        let forced = forced
            || (runtime.suffix_transitions != 0
                && self
                    .test_controller
                    .as_ref()
                    .is_some_and(RedbTestController::take_checkpoint_test_request));
        let on_demand = runtime.suffix_transitions != 0
            && (direct_write || self.mutation_gate.source_checkpoint_requested()?);
        let overlay_bytes = if runtime.suffix_transitions == 0 {
            0
        } else {
            self.published_overlay_charged_bytes()?
        };
        let scheduled = runtime.suffix_transitions >= journal_checkpoint_start_transitions()
            || runtime.suffix_bytes >= JOURNAL_CHECKPOINT_START_BYTES
            || overlay_bytes >= checkpoint_start_overlay_bytes();
        let full = self
            .extent_profile
            .extent_is_full(runtime.suffix_physical_bytes, runtime.extent_frames);
        let rotation = if runtime.reanchor_required {
            Some(crate::journal::RotationTrigger::Reanchor)
        } else if full || (forced && runtime.suffix_transitions != 0) {
            // A test-fixtures checkpoint request exercises the rotation,
            // install and seal protocol whatever the fullness; production
            // rotates only a full extent.
            Some(crate::journal::RotationTrigger::Fullness)
        } else {
            match rule {
                RotationRule::WhenRequired | RotationRule::NamesAlreadyFree => None,
                #[cfg(test)]
                RotationRule::Forced => (runtime.suffix_transitions != 0)
                    .then_some(crate::journal::RotationTrigger::Fullness),
            }
        };
        if rotation.is_none() && !scheduled && !on_demand && !forced {
            let progress = self.journal_checkpoint_progress(
                runtime.suffix_physical_bytes,
                runtime.extent_frames,
            )?;
            let spare_header = crate::journal::JournalFileHeader::with_frontiers(
                runtime.database_id,
                runtime.last_sequence,
                runtime.last_administration_sequence,
                runtime.last_hash,
            );
            drop(runtime_guard);
            drop(checkpoint_guard);
            self.note_journal_progress(progress, spare_header)?;
            return Ok(CheckpointStart::Unchanged);
        }
        let checkpoint_triggers = [
            runtime.suffix_transitions >= journal_checkpoint_start_transitions(),
            runtime.suffix_bytes >= JOURNAL_CHECKPOINT_START_BYTES
                || overlay_bytes >= checkpoint_start_overlay_bytes(),
            full,
            runtime.reanchor_required,
        ];
        if let Some(trigger) = rotation {
            // A rotation takes the runtime only once the checkpoint and
            // sealing names are free and a spare is published. It first
            // retires and seals any extent still at those names; a refused
            // seal leaves its extent at the sealing name and refuses this
            // admission typed, fencing nothing (ADR-0417 Amendment 1 item
            // 3). It then completes a missing spare, unpaced (ADR-0317
            // Amendment 1 item 4), and refuses this admission if the fill
            // failed, fencing nothing (Amendment 2 item 3).
            let names_occupied = self.journal_rotation_names_occupied()?;
            if names_occupied && rule == RotationRule::NamesAlreadyFree {
                #[cfg(feature = "test-fixtures")]
                if forced && let Some(controller) = &self.test_controller {
                    controller.restore_checkpoint_test_request();
                }
                return Ok(CheckpointStart::RotationNeedsRetirement);
            }
            if names_occupied || !self.journal_spare_published()? {
                let database_id = runtime.database_id;
                let spare_header = crate::journal::JournalFileHeader::with_frontiers(
                    runtime.database_id,
                    runtime.last_sequence,
                    runtime.last_administration_sequence,
                    runtime.last_hash,
                );
                drop(runtime_guard);
                drop(checkpoint_guard);
                if names_occupied {
                    self.free_rotation_names(database_id)?;
                }
                if !self.journal_spare_published()? {
                    self.complete_spare_for_rotation(&spare_header, trigger)?;
                }
                #[cfg(feature = "test-fixtures")]
                let fixture = FixtureRotation::from_request(forced);
                return Ok(CheckpointStart::RotationPrepared(fixture));
            }
        } else if runtime.suffix_transitions == 0 {
            return Ok(CheckpointStart::Unchanged);
        }
        let covered_view = self
            .composite_publication
            .read()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
            .as_ref()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
            .capture()?;
        if covered_view.overlay().published_application() != runtime.last_sequence
            || covered_view.overlay().published_administration()
                != runtime.last_administration_sequence
            || covered_view.overlay().terminal_frame_hash() != runtime.last_hash
        {
            self.fence_writes(None);
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        if covered_view.overlay().transition_count() != runtime.suffix_transitions
            || covered_view.overlay().encoded_frame_bytes() != runtime.suffix_bytes
        {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let overlay_charge = covered_view.overlay().charged_bytes();
        let prepared = PreparedCheckpoint {
            covered_view,
            overlay_charge,
            checkpoint_triggers,
        };
        let Some(trigger) = rotation else {
            // ADR-0417 decision 7: without V3 recovery roots, recovery accepts
            // redb only at the anchor or the tail, so an in-place checkpoint
            // would be unrecoverable after a crash between its commit and its
            // header. Every store a release opens is Fresh V3 (ADR-0399).
            if runtime.changelog_history.is_none() {
                self.fence_writes(None);
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
            let in_place = if on_demand && !scheduled && !forced {
                crate::journal::InPlaceTrigger::OnDemand
            } else {
                crate::journal::InPlaceTrigger::Scheduled
            };
            let runtime = runtime_guard
                .as_mut()
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
            return self.start_in_place_checkpoint(
                runtime,
                &mut checkpoint_guard,
                prepared,
                in_place,
            );
        };
        crate::journal::record_rotation(trigger);
        let runtime = runtime_guard
            .take()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        // No writer may treat the vacant slot as an empty journal after a
        // failed rotation. Reopen resolves which extent owns the prefix.
        let mut failure_fence = JournalRotationFailureFence(Some(self), None);
        drop(runtime_guard);
        if Arc::strong_count(&runtime.lane) != 1 {
            self.restore_journal_runtime(runtime)?;
            failure_fence.0 = None;
            return Ok(CheckpointStart::Unchanged);
        }
        drop(runtime.lane);

        let active_path = crate::journal::journal_path(&self.path);
        let checkpoint_path = crate::journal::checkpoint_journal_path(&self.path);
        let spare_path = crate::journal::spare_journal_path(&self.path);
        if self
            .journal_media
            .try_exists(&checkpoint_path)
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))
            .map_err(|error| failure_fence.record(error))?
        {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        let covered_overlay = prepared.covered_view.overlay();
        let batch = JournalCheckpointBatch {
            database_id: runtime.database_id,
            checkpoint_sequence: covered_overlay.checkpoint().application_frontier(),
            checkpoint_administration_sequence: covered_overlay
                .checkpoint()
                .administration_frontier(),
            checkpoint_hash: covered_overlay.checkpoint().terminal_frame_hash(),
            last_sequence: runtime.last_sequence,
            last_administration_sequence: runtime.last_administration_sequence,
            last_hash: runtime.last_hash,
            transition_count: runtime.suffix_transitions,
            command_count: runtime.suffix_commands,
            audit_count: runtime.suffix_audits,
            encoded_bytes: runtime.suffix_bytes,
            frames: runtime.suffix_frames,
        };
        let next_header = crate::journal::JournalFileHeader::with_frontiers(
            runtime.database_id,
            runtime.last_sequence,
            runtime.last_administration_sequence,
            runtime.last_hash,
        );
        // The previous checkpoint extent must have left the checkpoint name.
        self.free_checkpoint_name(runtime.database_id)
            .map_err(|error| failure_fence.record(error))?;
        let media = self.journal_media.as_ref();
        // The spare name moves under the lock the background preparation takes,
        // so a preparation that finishes now never replaces the spare being used.
        let spare_guard = self
            .journal_spare
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))
            .map_err(|error| failure_fence.record(error))?;
        crate::journal::reset_journal_after_with_media_and_capacity(
            media,
            &spare_path,
            &next_header,
            &active_path,
            self.extent_profile.extent_data_bytes(),
        )
        .map_err(journal_io_error)
        .map_err(|error| failure_fence.record(error))?;
        media
            .rename(&active_path, &checkpoint_path)
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))
            .map_err(|error| failure_fence.record(error))?;
        // Persist removal of the old active name before the prepared spare is
        // allowed to replace it. A crash between these two syncs leaves the
        // complete checkpoint extent authoritative and no active suffix.
        crate::journal::sync_parent_directory_with_media(media, &active_path)
            .map_err(journal_io_error)
            .map_err(|error| failure_fence.record(error))?;
        self.journal_spare_ready.store(false, Ordering::Release);
        media
            .rename(&spare_path, &active_path)
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))
            .map_err(|error| failure_fence.record(error))?;
        crate::journal::sync_parent_directory_with_media(media, &active_path)
            .map_err(journal_io_error)
            .map_err(|error| failure_fence.record(error))?;
        drop(spare_guard);
        // The new active extent is empty; no spare is prepared for it until
        // its own fullness reaches a quarter.
        self.journal_progress.store(0, Ordering::Release);
        let lane = Arc::new(
            crate::journal::JournalLane::open_with_media_and_capacity(
                media,
                &active_path,
                &next_header,
                self.extent_profile.extent_data_bytes(),
                #[cfg(feature = "test-fixtures")]
                self.test_controller.clone(),
            )
            .map_err(journal_io_error)
            .map_err(|error| failure_fence.record(error))?,
        );
        *self
            .journal_runtime
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))
            .map_err(|error| failure_fence.record(error))? = Some(JournalRuntime {
            changelog_history: runtime.changelog_history,
            lane,
            database_id: runtime.database_id,
            last_sequence: runtime.last_sequence,
            last_administration_sequence: runtime.last_administration_sequence,
            last_hash: runtime.last_hash,
            published_sequence: runtime.published_sequence,
            published_administration_sequence: runtime.published_administration_sequence,
            published_hash: runtime.published_hash,
            suffix_transitions: 0,
            suffix_commands: 0,
            suffix_audits: 0,
            suffix_bytes: 0,
            suffix_physical_bytes: 0,
            extent_frames: 0,
            suffix_frames: Vec::new(),
            unpublished_transitions: 0,
            unpublished_commands: 0,
            unpublished_audits: 0,
            unpublished_bytes: 0,
            reanchor_required: false,
        });
        let started = self.spawn_checkpoint_worker(&mut checkpoint_guard, batch, prepared, None);
        if started.is_ok() {
            failure_fence.0 = None;
        }
        started
    }

    /// Cuts the published suffix in place (ADR-0417 decision 4): its frames
    /// and counters become the batch, the cut records the batch's last frame,
    /// frontier and hash, and the runtime keeps its lane, generation and
    /// physical byte count while writers keep appending to the same extent.
    fn start_in_place_checkpoint(
        self: &Arc<Self>,
        runtime: &mut JournalRuntime,
        checkpoint_guard: &mut std::sync::MutexGuard<'_, Option<AsyncJournalCheckpoint>>,
        prepared: PreparedCheckpoint,
        trigger: crate::journal::InPlaceTrigger,
    ) -> Result<CheckpointStart, StorageError> {
        let last_frame = runtime
            .suffix_frames
            .last()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        if last_frame.extent_generation != runtime.lane.generation()
            || last_frame.frame_hash != runtime.last_hash
        {
            self.fence_writes(None);
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let cut = crate::journal::InPlaceCut {
            header: crate::journal::JournalFileHeader::with_frontiers(
                runtime.database_id,
                runtime.last_sequence,
                runtime.last_administration_sequence,
                runtime.last_hash,
            ),
            generation: runtime.lane.generation(),
            last_frame: last_frame.placement,
            trigger,
        };
        let covered_overlay = prepared.covered_view.overlay();
        let batch = JournalCheckpointBatch {
            database_id: runtime.database_id,
            checkpoint_sequence: covered_overlay.checkpoint().application_frontier(),
            checkpoint_administration_sequence: covered_overlay
                .checkpoint()
                .administration_frontier(),
            checkpoint_hash: covered_overlay.checkpoint().terminal_frame_hash(),
            last_sequence: runtime.last_sequence,
            last_administration_sequence: runtime.last_administration_sequence,
            last_hash: runtime.last_hash,
            transition_count: runtime.suffix_transitions,
            command_count: runtime.suffix_commands,
            audit_count: runtime.suffix_audits,
            encoded_bytes: runtime.suffix_bytes,
            frames: std::mem::take(&mut runtime.suffix_frames),
        };
        runtime.suffix_transitions = 0;
        runtime.suffix_commands = 0;
        runtime.suffix_audits = 0;
        runtime.suffix_bytes = 0;
        crate::journal::record_in_place_checkpoint(trigger);
        self.spawn_checkpoint_worker(checkpoint_guard, batch, prepared, Some(cut))
    }

    /// Publishes the checkpoint slot's state and starts its worker. An
    /// in-place checkpoint's worker advances the active extent's anchor to
    /// `cut` after its redb commit and before it publishes completion
    /// (ADR-0417 decision 5); a rotation's extent is sealed after install.
    fn spawn_checkpoint_worker(
        self: &Arc<Self>,
        checkpoint_guard: &mut std::sync::MutexGuard<'_, Option<AsyncJournalCheckpoint>>,
        batch: JournalCheckpointBatch,
        prepared: PreparedCheckpoint,
        cut: Option<crate::journal::InPlaceCut>,
    ) -> Result<CheckpointStart, StorageError> {
        let PreparedCheckpoint {
            covered_view,
            overlay_charge,
            checkpoint_triggers,
        } = prepared;
        let receiver = Arc::new(CheckpointCompletion::default());
        let sender = CheckpointPublisher(Arc::clone(&receiver));
        **checkpoint_guard = Some(AsyncJournalCheckpoint {
            batch: batch.clone(),
            covered_view,
            completion: Some(receiver),
            result: None,
            rotates: cut.is_none(),
        });
        crate::checkpoint_census::overlay_charge(overlay_charge);
        crate::checkpoint_census::CHECKPOINTS.started(
            batch.transition_count,
            batch.command_count,
            batch.encoded_bytes,
            checkpoint_triggers,
        );
        let worker_shared = Arc::clone(self);
        if std::thread::Builder::new()
            .name("riffdb-checkpoint".to_string())
            .stack_size(crate::PRODUCTION_THREAD_STACK_BYTES)
            .spawn(move || {
                #[cfg(feature = "test-fixtures")]
                if cut.is_none() {
                    crate::journal::hold_first_checkpoint(
                        worker_shared.journal_media.as_ref(),
                        &worker_shared.path,
                    );
                }
                #[cfg(feature = "test-fixtures")]
                crate::capacity_fixture::hold_checkpoint_while_requested();
                if let Some(cut) = &cut {
                    crate::journal::reach_in_place_anchor_point(
                        crate::journal::InPlaceAnchorPoint::BeforeCommit,
                        cut.trigger,
                    );
                }
                let result = worker_shared
                    .materialize_checkpoint_batch(&batch)
                    .and_then(|()| match &cut {
                        Some(cut) => worker_shared.anchor_in_place_checkpoint(cut),
                        None => Ok(()),
                    });
                if result.is_ok() {
                    crate::checkpoint_census::CHECKPOINTS.materialized();
                } else {
                    crate::checkpoint_census::CHECKPOINTS.failed();
                }
                #[cfg(feature = "test-fixtures")]
                let controller = worker_shared.test_controller.clone();
                sender.publish(result);
                drop(worker_shared);
                #[cfg(feature = "test-fixtures")]
                if let Some(controller) = controller {
                    controller
                        .checkpoint_test_pause(crate::hooks::RedbCheckpointTestPoint::Materialized);
                }
            })
            .is_err()
        {
            crate::checkpoint_census::CHECKPOINTS.failed();
            let error = storage_error(StorageErrorKind::Unavailable);
            if let Some(checkpoint) = checkpoint_guard.as_mut() {
                checkpoint.completion = None;
                checkpoint.result = Some(Err(error.clone()));
            }
            return Err(error);
        }
        self.mutation_gate.clear_source_checkpoint_request()?;
        Ok(CheckpointStart::Started)
    }

    /// Writes an in-place checkpoint's anchored header once its batch is
    /// durable in redb (ADR-0417 decision 5).
    fn anchor_in_place_checkpoint(
        &self,
        cut: &crate::journal::InPlaceCut,
    ) -> Result<(), StorageError> {
        crate::journal::reach_in_place_anchor_point(
            crate::journal::InPlaceAnchorPoint::BeforeHeader,
            cut.trigger,
        );
        crate::journal::advance_journal_anchor_to_cut_with_media(
            self.journal_media.as_ref(),
            &crate::journal::journal_path(&self.path),
            cut,
        )
        .map_err(journal_io_error)?;
        crate::journal::reach_in_place_anchor_point(
            crate::journal::InPlaceAnchorPoint::AfterHeader,
            cut.trigger,
        );
        Ok(())
    }

    /// Rebuilds the published composite overlay from its journal frames without
    /// stubbing command segments, leaving redb and the journal files untouched.
    #[cfg(feature = "test-fixtures")]
    pub(crate) fn hydrate_overlay_commits_for_test(self: &Arc<Self>) -> Result<(), StorageError> {
        use crate::journal::JournalFrameKind;
        use riffdb_storage_api::CompositeFrameKindV1;

        let _lease = self.mutation_gate.acquire()?;
        self.publish_pending_journal_prefix()?;
        let frames = {
            let runtime = self
                .journal_runtime
                .lock()
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
            let Some(runtime) = runtime.as_ref() else {
                return Ok(());
            };
            runtime.suffix_frames.clone()
        };
        let current = self
            .composite_publication
            .read()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
            .as_ref()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
            .capture()?;
        let previous = self.stable_durable_root_version()?;
        let next_version = previous
            .checked_add(2)
            .ok_or_else(|| storage_error(StorageErrorKind::SequenceExhausted))?;
        self.durable_root_publication
            .compare_exchange(
                previous,
                next_version - 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        self.retire_current_read_root();
        self.durable_root_publication
            .store(next_version, Ordering::Release);
        self.durable_root_publication_changed.notify_all();
        let root = self.capture_checkpoint_root()?;
        let mut view = OwnedCapacitySharedV1::new(
            crate::composite_view::RedbCompositeViewBuilder::from_root(
                root,
                current.overlay().checkpoint().terminal_frame_hash(),
            )?
            .freeze(),
        );
        for frame in &frames {
            let kind = match frame.encoded.kind() {
                JournalFrameKind::Command => CompositeFrameKindV1::Command,
                JournalFrameKind::RetentionPrune => CompositeFrameKindV1::RetentionPrune,
                JournalFrameKind::SourceReclamation => CompositeFrameKindV1::SourceReclamation,
                JournalFrameKind::ServiceAudit => CompositeFrameKindV1::ServiceAudit,
                JournalFrameKind::SagaTransition => CompositeFrameKindV1::SagaTransition,
                JournalFrameKind::OutboxTransition => CompositeFrameKindV1::OutboxTransition,
                JournalFrameKind::EventConsumerTransition => {
                    CompositeFrameKindV1::EventConsumerTransition
                }
                JournalFrameKind::ReceivedReceipts => {
                    return Err(storage_error(StorageErrorKind::CorruptData));
                }
            };
            let stage = self.rebuild_composite_stage_for_frame(&view, &frame.encoded)?;
            let (next, _) = stage.seal_encoded_frame_with_mutations(
                kind,
                frame.database_id,
                frame.predecessor_sequence,
                frame.covered_sequence,
                frame.predecessor_administration_sequence,
                frame.covered_administration_sequence,
                frame.transition_count,
                frame.encoded.as_bytes().len(),
                frame.previous_hash,
                frame.frame_hash,
            )?;
            view = OwnedCapacitySharedV1::new(next);
        }
        let hydrated = crate::composite_view::PreparedRedbCompositeRebase::from_parts_for_test(
            current.changelog_suffix().clone(),
            view.checkpoint_root_shared(),
            view.overlay().clone(),
        )
        .finish();
        let mut private = self
            .private_composite_frontier
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        let successor = {
            let publication = self
                .composite_publication
                .read()
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
            let publication = publication
                .as_ref()
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
            publication.publish_rebased(&current, OwnedCapacitySharedV1::new(hydrated))?
        };
        *private = Some(successor);
        Ok(())
    }
}

/// What a checkpoint start prepared before choosing in place or rotation.
struct PreparedCheckpoint {
    covered_view: OwnedCapacitySharedV1<RedbCompositeReadView>,
    overlay_charge: usize,
    checkpoint_triggers: [bool; 4],
}

#[cfg(test)]
mod admission_wait_tests {
    use super::*;

    fn is_overlay_refusal(result: Result<(), StorageError>) -> bool {
        result.is_err_and(|error| {
            error.capacity_refusal() == Some(StorageCapacityRefusal::OverlayCeiling)
        })
    }

    // req: TXN-042
    #[test]
    fn an_admission_wait_ends_at_its_deadline_as_an_overlay_refusal() {
        let completion = CheckpointCompletion::default();
        let started = Instant::now();
        let wait = riffdb_storage_api::WriteAdmissionWait::until(
            started + riffdb_storage_api::WRITE_ADMISSION_REFUSAL_LEAD + Duration::from_millis(30),
        );
        assert!(is_overlay_refusal(await_checkpoint_for_admission(
            &completion,
            &wait
        )));
        assert!(Instant::now() >= wait.ends_at());
        // A deadline already passed refuses without waiting at all.
        let passed = riffdb_storage_api::WriteAdmissionWait::until(started);
        assert!(is_overlay_refusal(await_checkpoint_for_admission(
            &completion,
            &passed
        )));
    }

    // req: TXN-042
    #[test]
    fn a_cancelled_admission_wait_ends_before_its_deadline() {
        let completion = CheckpointCompletion::default();
        let cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let far = Instant::now() + Duration::from_secs(3_600);
        let wait = riffdb_storage_api::WriteAdmissionWait::until(far)
            .cancelled_by(Arc::clone(&cancelled) as _);
        cancelled.store(true, Ordering::Release);
        assert!(is_overlay_refusal(await_checkpoint_for_admission(
            &completion,
            &wait
        )));
        assert!(Instant::now() < far);
    }

    // req: TXN-042
    #[test]
    fn a_finished_checkpoint_admits_the_waiting_write() {
        let completion = Arc::new(CheckpointCompletion::default());
        CheckpointPublisher(Arc::clone(&completion)).publish(Ok(()));
        let wait = riffdb_storage_api::WriteAdmissionWait::until(
            Instant::now() + Duration::from_secs(3_600),
        );
        assert!(await_checkpoint_for_admission(&completion, &wait).is_ok());
    }
}
