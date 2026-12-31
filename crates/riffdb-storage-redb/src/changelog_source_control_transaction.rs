//! Transaction/lease owner for the closed crate-private source-control lanes.
//! Drop aborts and releases non-durable capabilities; nothing is exported.

use super::*;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum AdmissionYield {
    BusyWriter,
    PendingJournal,
    CheckpointPublication,
    ChangedQualification,
    CatchupPageBound,
}

impl AdmissionYield {
    pub(super) const fn index(self) -> usize {
        match self {
            Self::BusyWriter => 0,
            Self::PendingJournal => 1,
            Self::CheckpointPublication => 2,
            Self::ChangedQualification => 3,
            Self::CatchupPageBound => 4,
        }
    }
}

pub(super) enum AdmissionAttempt<T> {
    Admitted(T),
    Yielded(AdmissionYield),
}

pub(super) struct Barrier {
    shared: Arc<SharedRedb>,
    _lease: ExclusiveLease,
    pub(super) root: crate::checkpoint_root::CheckpointRootOwner,
    observation: Observation,
    paged_validation: bool,
}

impl Barrier {
    #[cfg(test)]
    pub(super) fn try_validation_root(
        shared: &Arc<SharedRedb>,
    ) -> Result<Option<crate::checkpoint_root::CheckpointRootOwner>, StorageError> {
        Ok(Self::try_validation_capture(shared)?.map(|(root, _)| root))
    }

    #[cfg(test)]
    pub(super) fn try_validation_capture(
        shared: &Arc<SharedRedb>,
    ) -> Result<Option<(crate::checkpoint_root::CheckpointRootOwner, u64)>, StorageError> {
        Ok(match Self::try_validation_capture_observed(shared)? {
            AdmissionAttempt::Admitted(captured) => Some(captured),
            AdmissionAttempt::Yielded(_) => None,
        })
    }

    pub(super) fn try_validation_capture_observed(
        shared: &Arc<SharedRedb>,
    ) -> Result<AdmissionAttempt<(crate::checkpoint_root::CheckpointRootOwner, u64)>, StorageError>
    {
        let Some(_lease) = shared.mutation_gate.acquire_source()? else {
            return Ok(AdmissionAttempt::Yielded(AdmissionYield::BusyWriter));
        };
        if shared.is_follower_mode() {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        if shared.write_fenced.load(Ordering::Acquire) {
            return Err(shared.fenced_write_refusal());
        }
        if shared.source_continuation_epoch.load(Ordering::Acquire) == u64::MAX {
            return Ok(AdmissionAttempt::Yielded(
                AdmissionYield::ChangedQualification,
            ));
        }
        if let Some(reason) = prepare_online_source_root(shared)? {
            return Ok(AdmissionAttempt::Yielded(reason));
        }
        let epoch = shared.source_continuation_epoch.load(Ordering::Acquire);
        if epoch == u64::MAX {
            return Ok(AdmissionAttempt::Yielded(
                AdmissionYield::ChangedQualification,
            ));
        }
        Ok(AdmissionAttempt::Admitted((
            shared.capture_checkpoint_root()?,
            epoch,
        )))
    }
    pub(super) fn acquire(shared: Arc<SharedRedb>) -> Result<Self, StorageError> {
        Self::acquire_admitting(shared, false)
    }

    /// The barrier of a primary fence: admitted while a cutover is
    /// `Proposed`, since a fence ends the attempt by design, and refused once
    /// it is `Activating` (`ADR-0380` decisions 5 and 10).
    pub(super) fn acquire_for_primary_fence(shared: Arc<SharedRedb>) -> Result<Self, StorageError> {
        Self::acquire_admitting(shared, true)
    }

    fn acquire_admitting(
        shared: Arc<SharedRedb>,
        admits_proposed: bool,
    ) -> Result<Self, StorageError> {
        loop {
            let lease = shared.mutation_gate.acquire()?;
            let sealed = if admits_proposed {
                shared.cutover_activating()
            } else {
                shared.cutover_sealed()
            };
            if sealed {
                return Err(storage_error(StorageErrorKind::Unavailable));
            }
            if shared.write_fenced.load(Ordering::Acquire) {
                return Err(shared.fenced_write_refusal());
            }
            // No drain or write may follow final CLEAN, even through a retained handle.
            {
                let root = shared.capture_checkpoint_root()?;
                crate::changelog_v3_roots::validate_retained_history(&root)?
                    .ok_or_else(|| storage_error(StorageErrorKind::IncompatibleFormat))?;
                let meta = root.open_table(META).map_err(table_error)?;
                if let Some(row) = meta
                    .get(META_CLEAN_CLOSE_LIFECYCLE)
                    .map_err(precommit_storage_error)?
                {
                    let lifecycle = crate::clean_close::CleanCloseLifecycle::decode(row.value())
                        .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
                    if matches!(
                        lifecycle.state(),
                        crate::clean_close::CleanCloseState::Clean(_)
                    ) {
                        return Err(storage_error(StorageErrorKind::Unavailable));
                    }
                }
            }
            shared.publish_pending_journal_prefix()?;
            // ADR-0420 decision 8: never hold `mutation_gate` while blocking on
            // an in-flight asynchronous checkpoint. Install if finished; if still
            // in flight, release the lease and wait off-lease before retrying so
            // foreground write-admission headroom and deadlines never stall.
            if shared.async_checkpoint_in_flight()? {
                shared.poll_async_checkpoint_locked(false)?;
                if shared.async_checkpoint_in_flight()? {
                    let completion = shared.in_flight_checkpoint_completion()?;
                    drop(lease);
                    if let Some(completion) = completion {
                        let _ = completion.poll(true);
                    }
                    continue;
                }
            }
            shared.checkpoint_published_journal_suffix_for_barrier()?;
            let root = shared.capture_checkpoint_root()?;
            let history = crate::changelog_v3_roots::validate_retained_history(&root)?
                .ok_or_else(|| storage_error(StorageErrorKind::IncompatibleFormat))?;
            let observation = Observation {
                publication: root.identity(),
                durable_epoch: shared.durable_commit_epoch(),
                history,
            };
            return Ok(Self {
                shared,
                _lease: lease,
                root,
                observation,
                paged_validation: false,
            });
        }
    }

    /// Admit only the exact root exhaustively validated outside the gate.
    /// A queued writer, checkpoint, or unpublished suffix causes a yield;
    /// this path never drains or waits for another maintenance operation.
    #[cfg(test)]
    pub(super) fn try_from_validated(
        shared: Arc<SharedRedb>,
        proof: crate::changelog_v3_retained_validation::ValidatedRetainedHistory,
    ) -> Result<Option<Self>, StorageError> {
        let Some(lease) = shared.mutation_gate.try_acquire()? else {
            return Ok(None);
        };
        if shared.is_follower_mode() {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        if shared.write_fenced.load(Ordering::Acquire) {
            return Err(shared.fenced_write_refusal());
        }
        if !drained_for_validation(&shared)? {
            return Ok(None);
        }
        let root = shared.capture_checkpoint_root()?;
        if root.identity() != proof.root().identity() {
            return Ok(None);
        }
        Self::finish_validated(shared, lease, root, proof)
    }

    pub(super) fn try_from_continuation_observed(
        shared: Arc<SharedRedb>,
        walk: &mut crate::changelog_v3_retained_validation::RetainedHistoryValidation,
    ) -> Result<AdmissionAttempt<Self>, StorageError> {
        let Some(lease) = shared.mutation_gate.acquire_source()? else {
            return Ok(AdmissionAttempt::Yielded(AdmissionYield::BusyWriter));
        };
        if shared.is_follower_mode() {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        if shared.write_fenced.load(Ordering::Acquire) {
            return Err(shared.fenced_write_refusal());
        }
        // `ADR-0380` decision 5: a continuation that meets the cutover store
        // flag yields like a busy writer, so neither a follower
        // acknowledgement nor history reclamation is stopped by it.
        if shared.cutover_sealed() {
            return Ok(AdmissionAttempt::Yielded(AdmissionYield::BusyWriter));
        }
        let epoch = shared.source_continuation_epoch.load(Ordering::Acquire);
        if !walk.is_complete() || !walk.qualifies(epoch) {
            #[cfg(feature = "test-fixtures")]
            qualification_evidence::mark(if walk.is_complete() {
                qualification_evidence::Branch::Epoch
            } else {
                qualification_evidence::Branch::Incomplete
            });
            return Ok(AdmissionAttempt::Yielded(
                AdmissionYield::ChangedQualification,
            ));
        }
        if let Some(reason) = prepare_online_source_root(&shared)? {
            return Ok(AdmissionAttempt::Yielded(reason));
        }
        let epoch = shared.source_continuation_epoch.load(Ordering::Acquire);
        walk.release_completed_pin();
        let root = shared.capture_checkpoint_root()?;
        // `ADR-0413` Amendment 2 decision 4: the drain above may have carried
        // hold advances whose commit alone moved the epoch. The owner's other
        // evidence is rebased by its next turn. A failed rebase leaves the
        // walk qualified for no epoch, and the caller retires it.
        if walk.is_complete()
            && !walk.qualifies(epoch)
            && let Some(outcomes) = shared.hold_advance_offers.rebase_at(epoch)
        {
            walk.rebase_carried_hold_advance(
                crate::source_validation_pin::ValidationSource::Checkpoint(root.clone()),
                &outcomes,
                epoch,
            )?;
        }
        if walk.is_complete() && !walk.continue_on((root).clone(), epoch)? {
            #[cfg(feature = "test-fixtures")]
            qualification_evidence::mark(if walk.qualifies(epoch) {
                qualification_evidence::Branch::Continuation
            } else {
                qualification_evidence::Branch::Epoch
            });
            return Ok(AdmissionAttempt::Yielded(
                AdmissionYield::ChangedQualification,
            ));
        }
        if !walk.qualifies(epoch) || walk.root_identity() != root.identity() {
            #[cfg(feature = "test-fixtures")]
            qualification_evidence::mark(if walk.qualifies(epoch) {
                qualification_evidence::Branch::Root
            } else {
                qualification_evidence::Branch::Epoch
            });
            return Ok(AdmissionAttempt::Yielded(
                AdmissionYield::ChangedQualification,
            ));
        }
        if !walk.close_suffix_page()? {
            return Ok(AdmissionAttempt::Yielded(AdmissionYield::CatchupPageBound));
        }
        Self::finish_validated(shared, lease, root, walk.proof()?).map(|barrier| {
            barrier.map_or_else(
                || {
                    #[cfg(feature = "test-fixtures")]
                    qualification_evidence::mark(qualification_evidence::Branch::Finish);
                    AdmissionAttempt::Yielded(AdmissionYield::ChangedQualification)
                },
                AdmissionAttempt::Admitted,
            )
        })
    }

    fn finish_validated(
        shared: Arc<SharedRedb>,
        lease: ExclusiveLease,
        root: crate::checkpoint_root::CheckpointRootOwner,
        proof: crate::changelog_v3_retained_validation::ValidatedRetainedHistory,
    ) -> Result<Option<Self>, StorageError> {
        let history = crate::changelog_v3_roots::read_checkpoint_roots(&root)?
            .ok_or_else(|| storage_error(StorageErrorKind::IncompatibleFormat))?;
        if history != proof.history()
            || root.identity() != proof.root().identity()
            || proof.independent_sequence() > history.tail().sequence().get()
        {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        let meta = root.open_table(META).map_err(table_error)?;
        if let Some(row) = meta
            .get(META_CLEAN_CLOSE_LIFECYCLE)
            .map_err(precommit_storage_error)?
        {
            let lifecycle = crate::clean_close::CleanCloseLifecycle::decode(row.value())
                .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
            if matches!(
                lifecycle.state(),
                crate::clean_close::CleanCloseState::Clean(_)
            ) {
                return Err(storage_error(StorageErrorKind::Unavailable));
            }
        }
        drop(meta);
        let holds = root.open_table(SOURCE_HOLDS).map_err(table_error)?;
        let receipts = root.open_table(HISTORY).map_err(table_error)?;
        crate::changelog_v3_roots::validate_source_holds(&holds, history, &receipts)?;
        drop(holds);
        drop(receipts);
        // An installed asynchronous checkpoint can retain an empty composite
        // publication over its old base. With no suffix or unpublished work,
        // retire that internal cache exactly as the existing drained barrier
        // does. Captured readers keep their own pins; no frame is drained and
        // the authoritative application/administration frontiers do not move.
        shared.clear_composite_publication()?;
        let observation = Observation {
            publication: root.identity(),
            durable_epoch: shared.durable_commit_epoch(),
            history,
        };
        Ok(Some(Self {
            shared,
            _lease: lease,
            root,
            observation,
            paged_validation: true,
        }))
    }

    /// Closed acknowledgement owner. This consumes the admitted barrier and
    /// exposes no raw transaction or caller-selected mutation inventory.
    pub(super) fn acknowledge_follower(
        self,
        hold: Hold,
        expected_before: &[u8],
    ) -> Result<Option<AcknowledgementPublication>, Refusal> {
        if self.shared.is_follower_mode() {
            return Err(storage_error(StorageErrorKind::Unavailable).into());
        }
        if self.shared.write_fenced.load(Ordering::Acquire) {
            return Err(self.shared.fenced_write_refusal().into());
        }
        if self
            .shared
            .source_continuation_epoch
            .load(Ordering::Acquire)
            >= u64::MAX - 1
        {
            return Err(storage_error(StorageErrorKind::SequenceExhausted).into());
        }
        if !self.paged_validation || hold.kind() != Kind::FollowerAcknowledgement {
            return Err(Refusal::InvalidPosition);
        }
        drop(crate::changelog_v3_cursor::open_exact(
            &RedbReadAccess::Durable((self.root).clone()),
            hold.lineage(),
            hold.fence(),
        )?);

        let before = self.root.open_table(SOURCE_HOLDS).map_err(table_error)?;
        let row = before
            .get(hold.storage_key().as_slice())
            .map_err(precommit_storage_error)?
            .ok_or(Refusal::InvalidPosition)?;
        if row.value() != expected_before {
            return Ok(None);
        }
        let state = *decode_replication_source_hold(row.value())
            .map_err(crate::error::codec_error)?
            .value();
        let is_delta_switchover_attach = matches!(
            state,
            State::Registered(policy)
                if registered_ack::permits_delta_switchover_attach(
                    policy,
                    hold,
                    self.observation.history,
                )
        );
        let prior = match state {
            State::Legacy(prior) => prior,
            State::Registered(policy)
                if policy.phase() == Phase::Attached || is_delta_switchover_attach =>
            {
                policy.hold()
            }
            State::Registered(_) => return Err(Refusal::InvalidPosition),
        };
        // A point on an earlier epoch of this incarnation, which the
        // registered lineage continues past its epoch steps, is a point of
        // this published history (`open_exact` checked it above): the hold
        // keeps its registered lineage (ADR-0403 decision 6).
        let hold = registered_ack::on_registered_lineage(prior, hold);
        if prior.id() != hold.id() || !prior.lineage().continues_into(hold.lineage()) {
            return Err(Refusal::InvalidPosition);
        }
        if prior == hold && !is_delta_switchover_attach {
            return Ok(Some(AcknowledgementPublication { successor: None }));
        }
        if !is_delta_switchover_attach && prior.fence().sequence() >= hold.fence().sequence() {
            return Err(Refusal::InvalidPosition);
        }
        let encoded = match state {
            State::Legacy(_) => encode_replication_source_hold_v1(hold),
            State::Registered(policy) => encode_replication_source_hold_v2(
                registered_ack::advance(policy, hold, self.observation.history)
                    .map_err(value_error)?,
            ),
        }
        .map_err(crate::error::codec_error)?;

        let validated = (self.root).clone();
        let predecessor = self.observation.history;
        drop(row);
        drop(before);
        let write = self.begin()?;

        // `begin` has checked the transaction's exact predecessor roots. Only
        // this owner writes: one hold, one canonical receipt and its roots.
        let (receipt, successor) = prepare_control_receipt(
            write.transaction()?,
            predecessor,
            Source::ReplicationSourceHold,
        )?;

        {
            let mut table = write
                .transaction()?
                .open_table(SOURCE_HOLDS)
                .map_err(table_error)?;
            let row = table
                .get(hold.storage_key().as_slice())
                .map_err(precommit_storage_error)?
                .ok_or(Refusal::InvalidPosition)?;
            if row.value() != expected_before {
                return Ok(None);
            }
            drop(row);
            table
                .insert(hold.storage_key().as_slice(), encoded.as_bytes())
                .map_err(precommit_storage_error)?;
        }
        crash_edge("hold-staged");
        receipt.stage(write.transaction()?)?;

        // Compare the entire bounded hold set with its admitted pin. No
        // registration, removal, generation or unrelated hold can ride along.
        let before = validated.open_table(SOURCE_HOLDS).map_err(table_error)?;
        let after = write
            .transaction()?
            .open_table(SOURCE_HOLDS)
            .map_err(table_error)?;
        if before.len().map_err(precommit_storage_error)?
            != after.len().map_err(precommit_storage_error)?
            || after.len().map_err(precommit_storage_error)? > MAX_REPLICATION_SOURCE_HOLDS_V1
        {
            return Err(storage_error(StorageErrorKind::CorruptData).into());
        }
        for entry in before.iter().map_err(precommit_storage_error)? {
            let (key, old) = entry.map_err(precommit_storage_error)?;
            let actual = after
                .get(key.value())
                .map_err(precommit_storage_error)?
                .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
            let expected = if key.value() == hold.storage_key() {
                encoded.as_bytes()
            } else {
                old.value()
            };
            if actual.value() != expected {
                return Err(storage_error(StorageErrorKind::CorruptData).into());
            }
        }
        let receipts = write
            .transaction()?
            .open_table(HISTORY)
            .map_err(table_error)?;
        crate::changelog_v3_roots::validate_source_holds(&after, successor, &receipts)?;
        drop(receipts);
        drop(after);
        let actual =
            crate::changelog_v3_roots::read_checkpoint_roots_for_write(write.transaction()?)?
                .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        if actual != successor {
            return Err(storage_error(StorageErrorKind::CorruptData).into());
        }
        drop(before);
        drop(validated);
        crash_edge("hold-receipted");
        let (_, root, qualification) = write.commit_published(None, None)?;
        crash_edge("hold-committed");
        #[cfg(feature = "test-fixtures")]
        hold_evidence::record(
            successor.tail().sequence().get(),
            hold.fence().sequence().get(),
        );
        Ok(Some(AcknowledgementPublication {
            successor: Some(AcknowledgementSuccessor {
                predecessor,
                successor,
                root,
                qualification,
            }),
        }))
    }

    pub(super) fn observation(&self) -> Observation {
        self.observation
    }

    pub(super) fn begin(self) -> Result<ControlWrite, StorageError> {
        let raw = match self.shared.database.begin_write() {
            Ok(raw) => raw,
            Err(error) => {
                return Err(transaction_error(error));
            }
        };
        let mut write = ControlWrite {
            barrier: self,
            raw: Some(raw),
        };
        let raw = write
            .raw
            .as_mut()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        raw.set_two_phase_commit(true);
        raw.set_durability(Durability::Immediate)
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        let history = if write.barrier.paged_validation {
            crate::changelog_v3_roots::read_checkpoint_roots_for_write(write.transaction()?)?
        } else {
            crate::changelog_v3_roots::validate_retained_history_for_write(write.transaction()?)?
        };
        if history != Some(write.history()) {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        Ok(write)
    }
}

fn prepare_online_source_root(
    shared: &Arc<SharedRedb>,
) -> Result<Option<AdmissionYield>, StorageError> {
    match shared.prepare_online_source_root()? {
        SourceDrainReadiness::Ready => validation_drain_yield(shared),
        SourceDrainReadiness::PendingJournal => Ok(Some(AdmissionYield::PendingJournal)),
        SourceDrainReadiness::CheckpointPublication => {
            Ok(Some(AdmissionYield::CheckpointPublication))
        }
    }
}

pub(crate) fn drained_for_validation(shared: &SharedRedb) -> Result<bool, StorageError> {
    validation_drain_yield(shared).map(|reason| reason.is_none())
}

fn validation_drain_yield(shared: &SharedRedb) -> Result<Option<AdmissionYield>, StorageError> {
    if shared.async_checkpoint_in_flight()? {
        return Ok(Some(AdmissionYield::CheckpointPublication));
    }
    if shared.journal_suffix_activity()?.1 != 0 {
        return Ok(Some(AdmissionYield::PendingJournal));
    }
    // Materialization publication precedes off-gate extent sealing. Starting
    // a walk during that rename window can select a locator whose durable
    // filename is still being published. Yield rather than join under gate.
    Ok(shared
        .journal_seal_publication_pending()?
        .then_some(AdmissionYield::CheckpointPublication))
}

/// Constructed only after the closed acknowledgement owner durably commits
/// its complete checked mutation set. Other control writes cannot mint this.
struct AcknowledgementSuccessor {
    predecessor: History,
    successor: History,
    root: crate::checkpoint_root::CheckpointRootOwner,
    qualification: u64,
}
pub(crate) struct AcknowledgementPublication {
    successor: Option<AcknowledgementSuccessor>,
}
impl AcknowledgementPublication {
    pub(crate) fn successor(
        &self,
    ) -> Option<(
        History,
        History,
        &crate::checkpoint_root::CheckpointRootOwner,
        u64,
    )> {
        self.successor.as_ref().map(|checked| {
            (
                checked.predecessor,
                checked.successor,
                &checked.root,
                checked.qualification,
            )
        })
    }
}

pub(crate) struct ControlWrite {
    barrier: Barrier,
    raw: Option<WriteTransaction>,
}

impl ControlWrite {
    // Visible only to this closed owner, never a public or arbitrary callback.
    pub(crate) fn transaction(&self) -> Result<&WriteTransaction, StorageError> {
        self.raw
            .as_ref()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))
    }
    pub(super) fn history(&self) -> History {
        self.barrier.observation.history
    }
    pub(crate) fn validate(&self) -> Result<(), StorageError> {
        let history = if self.barrier.paged_validation {
            // Only bounded receipt deletion can construct this owner. The
            // exact immutable preimage was fully validated before admission;
            // stage preserves every surviving row and checks each removal.
            crate::changelog_v3_roots::read_checkpoint_roots_for_write(self.transaction()?)?
        } else {
            crate::changelog_v3_roots::validate_retained_history_for_write(self.transaction()?)?
        };
        history.ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        Ok(())
    }
    pub(super) fn commit(self) -> Result<Observation, StorageError> {
        self.commit_with_test_operation(None)
    }
    pub(super) fn commit_retention(self) -> Result<Observation, StorageError> {
        self.commit_with_test_operation(Some(RedbTestOperation::RetentionHold))
    }
    pub(crate) fn commit_primary_fence(self) -> Result<(), StorageError> {
        self.commit_with_test_operation(Some(RedbTestOperation::PrimaryFence))?;
        Ok(())
    }
    /// Commits one staged epoch step (ADR-0403) and publishes its successor.
    pub(crate) fn commit_epoch_step(
        self,
        to_epoch: riffdb_types::LeadershipEpochV1,
        encoded_leadership: &[u8],
    ) -> Result<(), StorageError> {
        self.commit_published(None, Some((to_epoch, encoded_leadership)))?;
        Ok(())
    }
    pub(super) fn commit_reclamation(
        self,
    ) -> Result<
        (
            Observation,
            crate::checkpoint_root::CheckpointRootOwner,
            u64,
        ),
        StorageError,
    > {
        self.commit_published(None, None)
    }

    fn commit_with_test_operation(
        self,
        operation: Option<RedbTestOperation>,
    ) -> Result<Observation, StorageError> {
        self.commit_published(operation, None)
            .map(|(observation, _, _)| observation)
    }

    fn commit_published(
        mut self,
        operation: Option<RedbTestOperation>,
        epoch_step: Option<(riffdb_types::LeadershipEpochV1, &[u8])>,
    ) -> Result<
        (
            Observation,
            crate::checkpoint_root::CheckpointRootOwner,
            u64,
        ),
        StorageError,
    > {
        if let Some(operation) = operation {
            self.barrier.shared.before_test_commit(operation)?;
        }
        let raw = self
            .raw
            .take()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        let shared = &self.barrier.shared;
        if let Err(error) = shared.commit_with_source_footprint(
            raw,
            crate::source_continuation::SourceContinuationFootprint::unknown(),
        ) {
            shared.fence_writes(error.capacity_refusal());
            return Err(error);
        }
        if let Some((to_epoch, encoded_leadership)) = epoch_step
            && let Err(error) = shared
                .database
                .native_origin_context()
                .advance_leadership_epoch(to_epoch, encoded_leadership)
        {
            shared.fence_writes(error.capacity_refusal());
            return Err(storage_error(StorageErrorKind::CommitStatusUnknown));
        }
        if let Some(operation) = operation
            && let Err(error) = shared.after_test_commit(operation)
        {
            shared.fence_writes(error.capacity_refusal());
            return Err(error);
        }
        let published = finish_publication(shared, self.barrier.observation.history);
        if published.is_err() {
            shared.fence_writes(None);
            return Err(storage_error(StorageErrorKind::CommitStatusUnknown));
        }
        // The original drained writer lease remains held while binding this
        // exact durable successor and invalidation epoch for its sole owner.
        let (observation, root) = published?;
        Ok((
            observation,
            root,
            shared.source_continuation_epoch.load(Ordering::Acquire),
        ))
    }
}

fn finish_publication(
    shared: &SharedRedb,
    predecessor: History,
) -> Result<(Observation, crate::checkpoint_root::CheckpointRootOwner), StorageError> {
    shared.refresh_durable_read_frontier()?;
    let root = shared.capture_checkpoint_root()?;
    let history = crate::changelog_v3_roots::read_checkpoint_roots(&root)?
        .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
    finish_publication_from_checked_root(shared, predecessor, root, history)
}

/// The existing publication recipe after a closed owner checked its exact
/// successor on this actual root. Source history preparation supplies fixed
/// canonical postimages; it never reruns terminal payload hashing under gate.
#[cfg(any(test, feature = "projection-source-driver"))]
pub(crate) fn finish_source_publication_from_checked_root(
    shared: &SharedRedb,
    predecessor: History,
    root: crate::checkpoint_root::CheckpointRootOwner,
    history: History,
) -> Result<(), StorageError> {
    finish_publication_from_checked_root(shared, predecessor, root, history).map(|_| ())
}

fn finish_publication_from_checked_root(
    shared: &SharedRedb,
    predecessor: History,
    root: crate::checkpoint_root::CheckpointRootOwner,
    history: History,
) -> Result<(Observation, crate::checkpoint_root::CheckpointRootOwner), StorageError> {
    shared.refresh_drained_journal_source(predecessor, history)?;
    shared.observe_changelog_snapshot_v3(RedbReadAccess::Durable((root).clone()));
    Ok((
        Observation {
            publication: root.identity(),
            durable_epoch: shared.durable_commit_epoch(),
            history,
        },
        root,
    ))
}

impl Drop for ControlWrite {
    fn drop(&mut self) {
        if let Some(raw) = self.raw.take() {
            let shared = &self.barrier.shared;
            if raw.abort().is_err() {
                shared.fence_writes(None);
            }
        }
    }
}

/// Test-only evidence for `ADR-0416` decision 5: why a prepared follower
/// acknowledgement's submission yielded `ChangedQualification`, by closed
/// cause. A daemon built with test fixtures and run with
/// `RIFFDB_TEST_QUALIFICATION_YIELDS=<file>` rewrites that file with the
/// totals after each yield; nothing else reads it.
#[cfg(feature = "test-fixtures")]
pub(crate) mod qualification_evidence {
    use std::cell::Cell;
    use std::sync::atomic::{AtomicU64, Ordering};

    /// The admission branch that yielded, on this thread.
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub(crate) enum Branch {
        /// The validation walk was not complete.
        Incomplete,
        /// The qualification epoch moved since the walk was bound.
        Epoch,
        /// The walk could not continue onto the current root.
        Continuation,
        /// The walk's root is not the captured root.
        Root,
        /// The validated barrier could not be finished.
        Finish,
    }

    /// The closed causes the totals are kept by.
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub(crate) enum Cause {
        WalkIncomplete,
        /// One reclamation step past the walk, with nothing else: the
        /// lineage and anchor equal, `minimum_resume` advanced by at most
        /// one bounded page and the tail by exactly one receipt, which
        /// `rebase_own_deletion`'s checks accept.
        EpochMovedByOneRebasableReclamation,
        EpochMovedWithHistoryReclaimed,
        EpochMovedWithoutReclamation,
        OwnReclamationNotRebased,
        HistoryReplaced,
        ContinuationRefusedOther,
        RootChanged,
        FinishUnvalidated,
        WalkRetiredBeforeSubmission,
    }

    const CAUSES: [Cause; 10] = [
        Cause::WalkIncomplete,
        Cause::EpochMovedByOneRebasableReclamation,
        Cause::EpochMovedWithHistoryReclaimed,
        Cause::EpochMovedWithoutReclamation,
        Cause::OwnReclamationNotRebased,
        Cause::HistoryReplaced,
        Cause::ContinuationRefusedOther,
        Cause::RootChanged,
        Cause::FinishUnvalidated,
        Cause::WalkRetiredBeforeSubmission,
    ];

    static TOTALS: [AtomicU64; 10] = [const { AtomicU64::new(0) }; 10];

    thread_local! {
        static LAST: Cell<Option<Branch>> = const { Cell::new(None) };
    }

    pub(crate) fn mark(branch: Branch) {
        LAST.with(|last| last.set(Some(branch)));
    }

    /// Classifies the yield this thread last marked against the walk's
    /// history and the current composite history (checkpoint root plus
    /// journal suffix).
    pub(crate) fn acknowledgement_yielded(
        walk: Option<riffdb_storage_api::ChangelogHistoryStateV3>,
        current: Option<riffdb_storage_api::ChangelogHistoryStateV3>,
    ) {
        let Some(branch) = LAST.with(Cell::take) else {
            return;
        };
        let reclaimed = match (walk, current) {
            (Some(walk), Some(current)) => {
                current.minimum_resume().sequence() > walk.minimum_resume().sequence()
            }
            _ => false,
        };
        let rebasable = match (walk, current) {
            (Some(walk), Some(current)) => {
                current.lineage() == walk.lineage()
                    && current.anchor() == walk.anchor()
                    && current.minimum_resume().sequence() > walk.minimum_resume().sequence()
                    && current.minimum_resume().sequence().get()
                        - walk.minimum_resume().sequence().get()
                        <= 256
                    && walk.tail().sequence().get().checked_add(1)
                        == Some(current.tail().sequence().get())
            }
            _ => false,
        };
        let replaced = match (walk, current) {
            (Some(walk), Some(current)) => {
                current.lineage() != walk.lineage() || current.anchor() != walk.anchor()
            }
            _ => false,
        };
        record(match branch {
            Branch::Incomplete => Cause::WalkIncomplete,
            Branch::Epoch if rebasable => Cause::EpochMovedByOneRebasableReclamation,
            Branch::Epoch if reclaimed => Cause::EpochMovedWithHistoryReclaimed,
            Branch::Epoch => Cause::EpochMovedWithoutReclamation,
            Branch::Continuation if replaced => Cause::HistoryReplaced,
            Branch::Continuation if reclaimed => Cause::OwnReclamationNotRebased,
            Branch::Continuation => Cause::ContinuationRefusedOther,
            Branch::Root => Cause::RootChanged,
            Branch::Finish => Cause::FinishUnvalidated,
        });
    }

    pub(crate) fn record(cause: Cause) {
        let Some(index) = CAUSES.iter().position(|known| *known == cause) else {
            return;
        };
        TOTALS[index].fetch_add(1, Ordering::Relaxed);
        publish();
    }

    /// Whether the totals file has been written by this process.
    static PUBLISHED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

    /// Writes the totals once, all zero, at the first acknowledgement
    /// submission, so a test reads an existing file even when nothing
    /// yielded and can tell a fixture daemon from one without the counter.
    pub(crate) fn publish_initial() {
        if !PUBLISHED.load(Ordering::Acquire) {
            publish();
        }
    }

    fn publish() {
        let Some(path) = std::env::var_os("RIFFDB_TEST_QUALIFICATION_YIELDS") else {
            return;
        };
        let mut lines = String::new();
        for (cause, total) in CAUSES.iter().zip(&TOTALS) {
            lines.push_str(&format!("{cause:?}\t{}\n", total.load(Ordering::Relaxed)));
        }
        lines.push_str(&format!(
            "IndependentOnlyWindows\t{}\n",
            INDEPENDENT_ONLY.load(Ordering::Relaxed)
        ));
        lines.push_str(&format!(
            "WindowsOverflowed\t{}\n",
            WINDOWS_OVERFLOWED.load(Ordering::Relaxed)
        ));
        lines.push_str(&format!(
            "FusedConsumerFramesObserved\t{}\n",
            FUSED_CONSUMER_FRAMES_OBSERVED.load(Ordering::Relaxed)
        ));
        lines.push_str(&format!(
            "FusedConsumerEpochMoves\t{}\n",
            FUSED_CONSUMER_EPOCH_MOVES.load(Ordering::Relaxed)
        ));
        if let Ok(windows) = WINDOWS.lock() {
            for ((database, label), (yields, receipts)) in windows.iter() {
                lines.push_str(&format!(
                    "window\tdb{database}\t{label}\t{yields}\t{receipts}\n"
                ));
            }
        }
        if std::fs::write(path, lines).is_ok() {
            PUBLISHED.store(true, Ordering::Release);
        }
    }

    /// The receipts one yield's window may read: far above the writes one
    /// acknowledgement turn can see, and a bound on the evidence's cost.
    const WINDOW_RECEIPTS: usize = 512;
    /// The distinct (database, label) entries kept; a label past this bound
    /// is counted in `WINDOWS_OVERFLOWED` instead, so the evidence never
    /// grows without bound in a long-lived daemon.
    const MAX_WINDOW_ENTRIES: usize = 1_024;
    /// The databases kept by index; any later database shares one index.
    const MAX_DATABASES: usize = 64;

    /// Per database (by order of first yield) and window label: the yields
    /// whose window held it, and its receipts across them.
    static WINDOWS: std::sync::Mutex<std::collections::BTreeMap<(usize, String), (u64, u64)>> =
        std::sync::Mutex::new(std::collections::BTreeMap::new());
    static DATABASES: std::sync::Mutex<Vec<riffdb_types::DatabaseId>> =
        std::sync::Mutex::new(Vec::new());
    /// Window labels not kept because `WINDOWS` was full.
    static WINDOWS_OVERFLOWED: AtomicU64 = AtomicU64::new(0);
    /// Yields whose window moved the epoch yet held only `Independent`
    /// writes and continuation's appends (`ADR-0416` Amendment 1).
    static INDEPENDENT_ONLY: AtomicU64 = AtomicU64::new(0);
    /// Fused consumer acknowledgement frames observed (`ADR-0421` decision 6).
    static FUSED_CONSUMER_FRAMES_OBSERVED: AtomicU64 = AtomicU64::new(0);
    /// Epoch moves recorded across fused consumer acknowledgement frames or
    /// their materialization (`ADR-0421` decision 6, `OBL-0421-8`).
    static FUSED_CONSUMER_EPOCH_MOVES: AtomicU64 = AtomicU64::new(0);

    pub(crate) fn observe_fused_consumer_frame(epoch_moved: bool) {
        FUSED_CONSUMER_FRAMES_OBSERVED.fetch_add(1, Ordering::Relaxed);
        if epoch_moved {
            FUSED_CONSUMER_EPOCH_MOVES.fetch_add(1, Ordering::Relaxed);
        }
        publish();
    }

    pub(crate) fn observe_fused_consumer_materialization_epoch_move() {
        FUSED_CONSUMER_EPOCH_MOVES.fetch_add(1, Ordering::Relaxed);
        publish();
    }

    /// One receipt's window label, by attribution and the strongest source
    /// dependence of its mutations, and whether it could have kept the
    /// epoch: only `Independent` writes and continuation's appends.
    fn receipt_label(receipt: &riffdb_storage_api::AuthoritativeTransactionV3) -> (String, bool) {
        use crate::source_continuation::{SourceDependence, source_dependence};
        use riffdb_storage_api::AuthoritativeNamespaceV1 as N;
        let mut appended = false;
        for mutation in receipt.mutations() {
            if source_dependence(mutation.namespace()) == SourceDependence::Independent {
                continue;
            }
            let append = match mutation.namespace().as_v1() {
                Some(N::Audit | N::AuditByRequest) => {
                    mutation.expected_hash().is_none() && mutation.value().is_some()
                }
                Some(N::NextChangelogTransaction) => true,
                _ => false,
            };
            if !append {
                return (
                    format!(
                        "{:?}:RetainedHistory:{:?}",
                        receipt.attribution(),
                        mutation.namespace()
                    ),
                    false,
                );
            }
            appended = true;
        }
        let class = if appended { "Append" } else { "Independent" };
        (format!("{:?}:{class}", receipt.attribution()), true)
    }

    /// Charges one `ChangedQualification` yield with its own database's
    /// window: the receipts committed after the walk's validated tail, read
    /// from that database's composite history, and the epoch moves since the
    /// walk was bound. A window that moved the epoch but holds only
    /// `Independent` writes and appends is counted apart.
    pub(crate) fn window(
        shared: &crate::store::SharedRedb,
        walk: Option<(Option<u64>, riffdb_storage_api::ChangelogHistoryStateV3)>,
    ) {
        let now = shared.source_continuation_epoch.load(Ordering::Acquire);
        let mut labels = std::collections::BTreeMap::<String, u64>::new();
        let mut independent = true;
        let database = walk.map(|(_, history)| history.lineage().database_id());
        match walk {
            None => {
                labels.insert("no walk".into(), 0);
                independent = false;
            }
            Some((bound, history)) => {
                let moves = bound.map(|bound| now.saturating_sub(bound));
                labels.insert(format!("epoch moves {moves:?}"), 0);
                let cursor = shared
                    .begin_composite_operational_read()
                    .ok()
                    .and_then(|access| {
                        crate::changelog_v3_cursor::open_exact(
                            &access,
                            history.lineage(),
                            history.tail(),
                        )
                        .ok()
                    });
                let Some(mut cursor) = cursor else {
                    labels.insert("window unreadable".into(), 0);
                    return charge(database, labels, false);
                };
                let mut read = 0;
                loop {
                    if read == WINDOW_RECEIPTS {
                        labels.insert("window truncated".into(), 0);
                        independent = false;
                        break;
                    }
                    match cursor.next_receipt() {
                        Ok(Some(receipt)) => {
                            read += 1;
                            let (label, kept) = receipt_label(&receipt);
                            independent &= kept;
                            *labels.entry(label).or_default() += 1;
                        }
                        Ok(None) => break,
                        Err(_) => {
                            labels.insert("window unreadable".into(), 0);
                            independent = false;
                            break;
                        }
                    }
                }
                // A writer moves the epoch before its commit is durable, so
                // a window may close before its receipt is published. Such a
                // window, or one whose move has no changelog successor, is
                // never counted as Independent-only.
                if read == 0 {
                    labels.insert("no published receipt".into(), 0);
                }
                independent &= read > 0 && moves.is_some_and(|moves| moves > 0);
            }
        }
        charge(database, labels, independent);
    }

    fn charge(
        database: Option<riffdb_types::DatabaseId>,
        labels: std::collections::BTreeMap<String, u64>,
        independent: bool,
    ) {
        if independent {
            INDEPENDENT_ONLY.fetch_add(1, Ordering::Relaxed);
        }
        let index = database.map_or(usize::MAX, |database| {
            let Ok(mut known) = DATABASES.lock() else {
                return usize::MAX;
            };
            known
                .iter()
                .position(|known| *known == database)
                .unwrap_or_else(|| {
                    if known.len() == MAX_DATABASES {
                        return usize::MAX;
                    }
                    known.push(database);
                    known.len() - 1
                })
        });
        let Ok(mut windows) = WINDOWS.lock() else {
            return;
        };
        for (label, receipts) in labels {
            let key = (index, label);
            if windows.len() >= MAX_WINDOW_ENTRIES && !windows.contains_key(&key) {
                WINDOWS_OVERFLOWED.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            let entry = windows.entry(key).or_default();
            entry.0 += 1;
            entry.1 += receipts;
        }
    }

    // req: REP-006
    /// The window evidence stays bounded however many labels and databases a
    /// long-lived daemon charges.
    #[cfg(test)]
    #[test]
    fn the_window_evidence_is_bounded() {
        for database in 0..(MAX_DATABASES as u64 + 8) {
            let id = riffdb_types::DatabaseId::from_unix_milliseconds_and_random(
                1_700_000_000_000 + database,
                [0x5b; 10],
            )
            .unwrap();
            let labels = (0..64)
                .map(|label| (format!("epoch moves Some({label})"), 1))
                .collect();
            charge(Some(id), labels, false);
        }
        assert!(WINDOWS.lock().unwrap().len() <= MAX_WINDOW_ENTRIES);
        assert!(DATABASES.lock().unwrap().len() <= MAX_DATABASES);
        assert!(WINDOWS_OVERFLOWED.load(Ordering::Relaxed) > 0);
    }
}

/// Test-only evidence for exact acknowledgement checks: with
/// `RIFFDB_TEST_HOLD_ADVANCES=<file>`, each committed follower
/// acknowledgement appends one line, the sequence of its hold receipt and the
/// acknowledged sequence its hold row now records. A hold receipt carries no
/// mutation (`ReplicationSourceHolds` is source-only), so a real-daemon test
/// reads the recorded position here. Absent from default builds.
#[cfg(feature = "test-fixtures")]
pub(crate) mod hold_evidence {
    use std::sync::atomic::{AtomicU64, Ordering};

    /// Lines appended per process; the last one says the record is
    /// truncated, so the file stays bounded.
    const MAX_LINES: u64 = 262_144;
    static LINES: AtomicU64 = AtomicU64::new(0);

    pub(crate) fn record(receipt: u64, acknowledged: u64) {
        use std::io::Write as _;
        let Some(path) = std::env::var_os("RIFFDB_TEST_HOLD_ADVANCES") else {
            return;
        };
        let line = LINES.fetch_add(1, Ordering::Relaxed);
        let text = match line.cmp(&MAX_LINES) {
            std::cmp::Ordering::Less => format!("{receipt}\t{acknowledged}\n"),
            std::cmp::Ordering::Equal => "truncated\n".to_owned(),
            std::cmp::Ordering::Greater => return,
        };
        if let Ok(mut file) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
        {
            let _ = file.write_all(text.as_bytes());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: STO-030, STO-031, STO-032, END-007, END-008, REC-001
    #[test]
    fn admission_observations_preserve_busy_writer_state_and_reset_per_step() {
        let (_scope, ports, _) = crate::changelog_v3_control_tests::fixture();
        // Validate the fixed source FIFO at capture, before a certificate can
        // bypass needless admission when no independent progress exists.
        let mut first = ports.replication_source_control();
        let lease = ports.shared.mutation_gate.acquire().unwrap();
        assert_eq!(first.reclaim_history_online().unwrap().0, 0);
        assert_eq!(first.validation_phases()[3], 1);
        assert_eq!(first.admission_yields(), [1, 0, 0, 0, 0]);
        drop(lease);
        let mut control = ports.replication_source_control();
        for _ in 0..32 {
            control.reclaim_history_online().unwrap();
            if !control.receipt_validation_pending() {
                break;
            }
        }
        assert!(!control.receipt_validation_pending());
        let before = crate::changelog_v3_roots::validate_retained_history(
            &ports.shared.capture_checkpoint_root().unwrap(),
        )
        .unwrap();
        let epoch = ports.shared.durable_commit_epoch();
        let lease = ports.shared.mutation_gate.acquire().unwrap();
        assert_eq!(control.reclaim_history_online().unwrap().0, 0);
        assert_eq!(control.validation_phases()[3], 0);
        assert_eq!(control.admission_yields(), [0; 5]);
        assert_eq!(ports.shared.durable_commit_epoch(), epoch);
        assert!(ports.shared.mutation_gate.is_held());
        drop(lease);
        assert_eq!(control.reclaim_history_online().unwrap().0, 0);
        assert_eq!(control.validation_phases()[3], 0);
        assert_eq!(control.admission_yields(), [0; 5]);
        assert!(!ports.shared.mutation_gate.is_held());
        assert_eq!(
            crate::changelog_v3_roots::validate_retained_history(
                &ports.shared.capture_checkpoint_root().unwrap()
            )
            .unwrap(),
            before
        );
    }

    // req: STO-030, STO-031, STO-032, REC-001
    #[test]
    fn online_validation_capture_and_admission_yield_until_extent_sealing_finishes() {
        let (_scope, ports, _) = crate::changelog_v3_control_tests::fixture();
        let mut walk = crate::changelog_v3_retained_validation::RetainedHistoryValidation::new(
            Barrier::try_validation_root(&ports.shared)
                .unwrap()
                .unwrap(),
        )
        .unwrap()
        .unwrap();
        while !walk
            .advance(riffdb_storage_api::EvidencePageLimit::new(1).unwrap())
            .unwrap()
        {}
        let proof = walk.complete().unwrap();
        let (entered, entry) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel();
        let finished = Arc::new(crate::store::CheckpointCompletion::default());
        let completion = crate::store::CheckpointPublisher(Arc::clone(&finished));
        let worker = std::thread::spawn(move || {
            entered.send(()).unwrap();
            released.recv().unwrap();
            completion.publish(Ok(()));
        });
        *ports.shared.journal_sealer.lock().unwrap() = Some(crate::store::JournalSealer {
            handle: worker,
            publication_complete: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            finished,
            pacing: None,
        });
        entry.recv().unwrap();
        let epoch = ports.shared.durable_commit_epoch();
        let mut initial = ports.replication_source_control();
        assert_eq!(initial.reclaim_history_online().unwrap().0, 0);
        assert_eq!(initial.admission_yields(), [0, 0, 1, 0, 0]);
        assert!(!initial.receipt_validation_pending());
        assert!(
            ports
                .shared
                .source_checkpoint_publication_pending()
                .unwrap()
        );
        assert_eq!(
            validation_drain_yield(&ports.shared).unwrap(),
            Some(AdmissionYield::CheckpointPublication)
        );
        assert!(
            Barrier::try_validation_root(&ports.shared)
                .unwrap()
                .is_none()
        );
        assert!(
            Barrier::try_from_validated(Arc::clone(&ports.shared), proof)
                .unwrap()
                .is_none()
        );
        assert!(!ports.shared.mutation_gate.is_held());
        assert_eq!(ports.shared.durable_commit_epoch(), epoch);
        release.send(()).unwrap();
        ports.shared.join_journal_sealer();
        assert!(
            !ports
                .shared
                .source_checkpoint_publication_pending()
                .unwrap()
        );
        assert_eq!(initial.reclaim_history_online().unwrap().0, 0);
        assert_eq!(initial.admission_yields(), [0; 5]);
        assert!(initial.receipt_validation_pending());
        assert_eq!(validation_drain_yield(&ports.shared).unwrap(), None);
        assert!(
            Barrier::try_validation_root(&ports.shared)
                .unwrap()
                .is_some()
        );
        assert!(!ports.shared.mutation_gate.is_held());
    }

    // req: STO-030, STO-031, STO-032, REC-001
    #[cfg(feature = "test-fixtures")]
    #[test]
    fn validated_source_admission_uses_publication_without_waiting_for_spare() {
        use crate::hooks::RedbCheckpointTestPoint as Point;
        let (controller, schedule) = crate::RedbTestController::checkpoint_schedule();
        let (_scope, ports, states) =
            crate::changelog_v3_control_tests::fixture_with_controller(controller);
        let mut walk = crate::changelog_v3_retained_validation::RetainedHistoryValidation::new(
            Barrier::try_validation_root(&ports.shared)
                .unwrap()
                .unwrap(),
        )
        .unwrap()
        .unwrap();
        while !walk
            .advance(riffdb_storage_api::EvidencePageLimit::new(1).unwrap())
            .unwrap()
        {}
        let proof = walk.complete().unwrap();
        schedule.arm(Point::BeforeSparePreparation);
        ports
            .shared
            .start_journal_sealer(crate::journal::JournalFileHeader::new(
                states[0].lineage().database_id(),
                None,
                [0; 32],
            ))
            .unwrap();
        schedule.wait(Point::BeforeSparePreparation);
        let epoch = ports.shared.durable_commit_epoch();
        let drained = drained_for_validation(&ports.shared);
        let admitted = Barrier::try_from_validated(Arc::clone(&ports.shared), proof);
        let epoch_after = ports.shared.durable_commit_epoch();
        schedule.release(Point::BeforeSparePreparation);
        ports.shared.join_journal_sealer();
        assert!(drained.unwrap());
        assert!(admitted.unwrap().is_some());
        assert_eq!(epoch_after, epoch);
    }

    // req: STO-030, STO-031, STO-032, REC-001
    #[test]
    fn completed_online_proof_cannot_admit_after_a_hold_changes_its_publication() {
        let (_scope, ports, states) = crate::changelog_v3_control_tests::fixture();
        let mut walk = crate::changelog_v3_retained_validation::RetainedHistoryValidation::new(
            ports.shared.capture_checkpoint_root().unwrap(),
        )
        .unwrap()
        .unwrap();
        while !walk
            .advance(riffdb_storage_api::EvidencePageLimit::new(1).unwrap())
            .unwrap()
        {}
        let proof = walk.complete().unwrap();
        let root = proof.root().identity();
        let bootstrap = Hold::new(
            riffdb_storage_api::ReplicationSourceHoldIdV1::new([0x63; 16]).unwrap(),
            Kind::Bootstrap,
            states[1].lineage(),
            states[1].tail(),
        );
        ports
            .replication_source_control()
            .register(bootstrap)
            .unwrap();
        assert_ne!(
            root,
            ports.shared.capture_checkpoint_root().unwrap().identity()
        );
        let epoch = ports.shared.durable_commit_epoch();
        assert!(
            Barrier::try_from_validated(Arc::clone(&ports.shared), proof)
                .unwrap()
                .is_none()
        );
        assert_eq!(ports.shared.durable_commit_epoch(), epoch);
        assert!(!ports.shared.mutation_gate.is_held());
        assert_eq!(
            crate::changelog_v3_roots::validate_retained_history(
                &ports.shared.capture_checkpoint_root().unwrap()
            )
            .unwrap()
            .unwrap()
            .minimum_resume(),
            states[0].tail()
        );
    }
    #[test]
    // req: REP-003, REC-001, PERF-007, STO-012
    fn cancelled_source_control_aborts_complete_staged_state_and_releases_its_lease() {
        let (_scope, ports, states) = crate::changelog_v3_control_tests::fixture();
        let epoch = ports.shared.durable_commit_epoch();
        let before = crate::changelog_v3_roots::validate_retained_history(
            &ports.shared.database.begin_read().unwrap(),
        )
        .unwrap();
        let fence = Hold::new(
            riffdb_storage_api::ReplicationSourceHoldIdV1::new([0x52; 16]).unwrap(),
            Kind::Bootstrap,
            states[0].lineage(),
            states[0].tail(),
        );
        let write = Barrier::acquire(Arc::clone(&ports.shared))
            .unwrap()
            .begin()
            .unwrap();
        let (receipt, _) = prepare_control_receipt(
            write.transaction().unwrap(),
            write.history(),
            Source::ReplicationSourceHold,
        )
        .unwrap();
        let encoded = encode_replication_source_hold_v1(fence).unwrap();
        write
            .transaction()
            .unwrap()
            .open_table(SOURCE_HOLDS)
            .unwrap()
            .insert(fence.storage_key().as_slice(), encoded.as_bytes())
            .unwrap();
        receipt.stage(write.transaction().unwrap()).unwrap();
        write.validate().unwrap();
        assert!(ports.shared.mutation_gate.is_held());
        drop(write);
        assert!(!ports.shared.mutation_gate.is_held());
        assert_eq!(ports.shared.durable_commit_epoch(), epoch);
        let pin = ports.shared.database.begin_read().unwrap();
        assert_eq!(
            crate::changelog_v3_roots::validate_retained_history(&pin).unwrap(),
            before
        );
        assert!(pin.open_table(SOURCE_HOLDS).unwrap().is_empty().unwrap());
    }

    // req: STO-030, STO-031, STO-032, REC-001
    #[test]
    fn continued_admission_rechecks_registration_and_never_discards_a_bootstrap_hold() {
        let (_scope, ports, states) = crate::changelog_v3_control_tests::fixture();
        let (root, epoch) = Barrier::try_validation_capture(&ports.shared)
            .unwrap()
            .unwrap();
        let mut walk =
            crate::changelog_v3_retained_validation::RetainedHistoryValidation::new(root)
                .unwrap()
                .unwrap();
        walk.bind_qualification(epoch);
        while !walk
            .advance(riffdb_storage_api::EvidencePageLimit::new(64).unwrap())
            .unwrap()
        {}
        walk.release_completed_pin();
        let bootstrap = Hold::new(
            riffdb_storage_api::ReplicationSourceHoldIdV1::new([0x64; 16]).unwrap(),
            Kind::Bootstrap,
            states[1].lineage(),
            states[1].tail(),
        );
        ports
            .replication_source_control()
            .register(bootstrap)
            .unwrap();
        let before = ports.shared.durable_commit_epoch();
        assert!(matches!(
            Barrier::try_from_continuation_observed(Arc::clone(&ports.shared), &mut walk).unwrap(),
            AdmissionAttempt::Yielded(AdmissionYield::ChangedQualification)
        ));
        assert_eq!(ports.shared.durable_commit_epoch(), before);
        assert!(!ports.shared.mutation_gate.is_held());
        let read = ports.shared.capture_checkpoint_root().unwrap();
        crate::changelog_v3_roots::validate_retained_history(&read)
            .unwrap()
            .unwrap();
        let holds = read.open_table(SOURCE_HOLDS).unwrap();
        let retained = holds
            .get(bootstrap.storage_key().as_slice())
            .unwrap()
            .unwrap();
        assert_eq!(
            *decode_replication_source_hold_v1(retained.value())
                .unwrap()
                .value(),
            bootstrap
        );
    }

    // `ADR-0380` decision 5: a continued source-control admission (a
    // follower acknowledgement or online history reclamation) that meets the
    // cutover store flag yields like a busy writer: nothing commits, the
    // lease is released, and the lane is not stopped.
    #[test]
    fn continued_admission_yields_to_the_cutover_store_flag() {
        let (_scope, ports, _states) = crate::changelog_v3_control_tests::fixture();
        let (root, epoch) = Barrier::try_validation_capture(&ports.shared)
            .unwrap()
            .unwrap();
        let mut walk =
            crate::changelog_v3_retained_validation::RetainedHistoryValidation::new(root)
                .unwrap()
                .unwrap();
        walk.bind_qualification(epoch);
        while !walk
            .advance(riffdb_storage_api::EvidencePageLimit::new(64).unwrap())
            .unwrap()
        {}
        ports.shared_ports().seal_for_cutover_proposal();
        let before = ports.shared.durable_commit_epoch();
        assert!(matches!(
            Barrier::try_from_continuation_observed(Arc::clone(&ports.shared), &mut walk).unwrap(),
            AdmissionAttempt::Yielded(AdmissionYield::BusyWriter)
        ));
        assert_eq!(ports.shared.durable_commit_epoch(), before);
        assert!(!ports.shared.mutation_gate.is_held());
        ports.shared_ports().release_cutover_seal();
        assert!(matches!(
            Barrier::try_from_continuation_observed(Arc::clone(&ports.shared), &mut walk).unwrap(),
            AdmissionAttempt::Admitted(_)
        ));
    }
}
