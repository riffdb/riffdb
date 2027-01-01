//! Closed administration and retention submission through the existing journal lane.

use super::*;
use crate::journal::transition_kill::{TransitionKillStep, TransitionLabel};

enum MaintenancePruneReservation<'a> {
    Prune(&'a mut crate::source_prefix_pin::PruneReservation),
    ReceiptPrune(&'a mut crate::source_prefix_pin::ReceiptPruneReservation),
}

impl MaintenancePruneReservation<'_> {
    fn submission_started(self) {
        match self {
            Self::Prune(reservation) => reservation.submission_started(),
            Self::ReceiptPrune(reservation) => reservation.submission_started(),
        }
    }
}

impl RedbWriteAccess {
    pub(crate) fn stage_retention_mutation(
        &self,
        mutation: &crate::journal::JournalMutation,
    ) -> Result<(), StorageError> {
        if self.transaction.is_some()
            || !matches!(
                self.ownership,
                Some(RedbWriteOwnership::ServiceAudit { .. })
            )
        {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        self.composite_stage
            .as_ref()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
            .try_borrow_mut()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
            .apply_prune(mutation)?;
        self.journal_mutations
            .as_ref()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
            .try_borrow_mut()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
            .extend([mutation.clone()])
            .map_err(journal_storage_error)
    }

    pub(crate) fn submit_service_audit(
        self,
        results: Vec<riffdb_storage_api::ServiceAuditAppendResult>,
    ) -> Result<RedbSubmittedServiceAuditFence, StorageError> {
        self.submit_maintenance(results, None, None, None, None)
    }

    pub(crate) fn submit_retention_prune(
        self,
        through: CommitSequence,
        reservation: &mut crate::source_prefix_pin::PruneReservation,
    ) -> Result<RedbSubmittedServiceAuditFence, StorageError> {
        self.submit_maintenance(
            Vec::new(),
            Some(RetentionPrunePublication { through }),
            None,
            None,
            Some(MaintenancePruneReservation::Prune(reservation)),
        )
    }

    pub(crate) fn submit_source_reclamation(
        self,
        proof: crate::journal::SourceReclamationProof,
        reservation: &mut crate::source_prefix_pin::ReceiptPruneReservation,
    ) -> Result<RedbSubmittedServiceAuditFence, StorageError> {
        self.submit_maintenance(
            Vec::new(),
            None,
            Some(proof),
            None,
            Some(MaintenancePruneReservation::ReceiptPrune(reservation)),
        )
    }

    pub(crate) fn saga_put_fits(&self, key: &[u8], value: &[u8]) -> Result<bool, StorageError> {
        let Some(mutations) = &self.journal_mutations else {
            return Ok(true);
        };
        use riffdb_storage_api::AuthoritativeNamespaceV1 as N;
        let history = self
            .shared
            .journal_runtime()?
            .as_ref()
            .and_then(|runtime| runtime.changelog_history)
            .ok_or_else(|| storage_error(StorageErrorKind::IncompatibleFormat))?;
        let (_, successor) = history
            .expected_allocator()
            .allocate_one()
            .map_err(crate::changelog_v3_write::value_error)?;
        let allocator =
            riffdb_storage_api::proto_codec::encode_changelog_transaction_allocator_v3(successor)
                .map_err(crate::error::codec_error)?;
        let allocator_key = N::NextChangelogTransaction
            .metadata_key()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        mutations
            .try_borrow()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
            .fits_saga_put(
                key.len(),
                value.len(),
                allocator_key.len() + allocator.as_bytes().len(),
                self.shared.extent_profile.max_frame_bytes(),
            )
            .map_err(journal_storage_error)
    }

    pub(crate) fn submit_saga_transitions(self, count: usize) -> Result<(), StorageError> {
        self.submit_journaled_transition(JournaledTransition::Saga(count))
    }

    /// Submits one closed journaled transition frame and returns once it is
    /// durable by the group sync and its successor is published (`ADR-0263`
    /// decision 5, `ADR-0418` decision 4).
    pub(crate) fn submit_journaled_transition(
        self,
        transition: JournaledTransition,
    ) -> Result<(), StorageError> {
        self.submit_journaled_transition_with_audits(Vec::new(), transition)
    }

    /// Submits one closed journaled transition frame carrying `results`
    /// service-audit records (`ADR-0421` decision 5) and returns once it is
    /// durable by the group sync and its successor is published.
    pub(crate) fn submit_journaled_transition_with_audits(
        self,
        results: Vec<riffdb_storage_api::ServiceAuditAppendResult>,
        transition: JournaledTransition,
    ) -> Result<(), StorageError> {
        let label = transition.label();
        let outbox_frame = matches!(transition, JournaledTransition::Outbox { .. });
        let fence = self.submit_maintenance(results, None, None, Some(transition), None)?;
        let waiting = std::time::Instant::now();
        fence.wait_labelled(label)?;
        if outbox_frame {
            crate::outbox_frame_census::FRAMES.span(
                crate::outbox_frame_census::Phase::Wait,
                waiting,
                std::time::Instant::now(),
            );
        }
        if let Some(label) = label {
            crate::journal::transition_kill::reach(label, TransitionKillStep::AfterReturn);
        }
        Ok(())
    }

    /// The composite view this write sequences against: every frame sequenced
    /// ahead of it, durable or not (`ADR-0418` decision 3).
    pub(crate) fn sequenced_view(&self) -> Result<RedbReadAccess, StorageError> {
        if !matches!(
            self.ownership,
            Some(RedbWriteOwnership::ServiceAudit { .. })
        ) {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        self.composite_predecessor
            .clone()
            .map(RedbReadAccess::Composite)
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))
    }

    fn submit_maintenance(
        mut self,
        results: Vec<riffdb_storage_api::ServiceAuditAppendResult>,
        prune: Option<RetentionPrunePublication>,
        source_cut: Option<crate::journal::SourceReclamationProof>,
        transition: Option<JournaledTransition>,
        reservation: Option<MaintenancePruneReservation<'_>>,
    ) -> Result<RedbSubmittedServiceAuditFence, StorageError> {
        let began = std::time::Instant::now();
        let sealed_at;
        let outbox_frame = matches!(transition, Some(JournaledTransition::Outbox { .. }));
        let saga_count = match &transition {
            Some(JournaledTransition::Saga(count)) => Some(*count),
            Some(JournaledTransition::Outbox { .. } | JournaledTransition::EventConsumer(_))
            | None => None,
        };
        let ownership = self
            .ownership
            .take()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        if !matches!(ownership, RedbWriteOwnership::ServiceAudit { .. }) {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let audit_count = results
            .iter()
            .filter(|result| {
                matches!(
                    result,
                    riffdb_storage_api::ServiceAuditAppendResult::Appended(_)
                )
            })
            .count();
        let transition_count = transition.as_ref().map_or_else(
            || {
                if prune.is_some() || source_cut.is_some() {
                    1
                } else {
                    audit_count
                }
            },
            JournaledTransition::count,
        );
        let operation = if let Some(transition) = &transition {
            transition.operation()
        } else if prune.is_some() {
            RedbTestOperation::OnlineRetentionStep
        } else {
            RedbTestOperation::ServiceAudit
        };
        let attribution = if let Some(transition) = &transition {
            transition.attribution()
        } else if source_cut.is_some() {
            riffdb_storage_api::ChangelogAttributionV3::HistoryReclamation
        } else if prune.is_some() {
            riffdb_storage_api::ChangelogAttributionV3::RetentionPrune
        } else {
            riffdb_storage_api::ChangelogAttributionV3::JournaledServiceAudit
        };
        let kind = if let Some(transition) = &transition {
            transition.composite_kind()
        } else if source_cut.is_some() {
            riffdb_storage_api::CompositeFrameKindV1::SourceReclamation
        } else if prune.is_some() {
            riffdb_storage_api::CompositeFrameKindV1::RetentionPrune
        } else {
            riffdb_storage_api::CompositeFrameKindV1::ServiceAudit
        };
        if transition_count == 0
            || transition_count > riffdb_storage_api::MAX_GROUPED_WRITE_TRANSITIONS
        {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let changelog_predecessor = self.shared.stage_changelog_allocator(
            &mut self
                .journal_mutations
                .as_ref()
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
                .borrow_mut(),
            &mut self
                .composite_stage
                .as_ref()
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
                .borrow_mut(),
        )?;
        // ADR-0408 decision 7: refuse new journaled maintenance frames once the
        // persisted vote moves above the store's lineage epoch. Already-durable
        // frames in the journal still drain cleanly (ADR-0387 decision 6(a)).
        if (prune.is_some() || source_cut.is_some() || transition.is_some())
            && let Some(history) = changelog_predecessor
            && !crate::vote_fence::permits_for_database(
                history.lineage().database_id(),
                history.lineage().leadership_epoch(),
            )
        {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        let mut prospective_encoded_bytes = self
            .journal_mutations
            .as_ref()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
            .borrow()
            .encoded_frame_len()
            .map_err(journal_storage_error)?;
        if let Some(proof) = &source_cut {
            prospective_encoded_bytes = prospective_encoded_bytes
                .checked_add(4)
                .and_then(|n| n.checked_add(proof.encode().ok()?.len()))
                .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
        }
        let prospective_physical_bytes =
            crate::journal::extent_frame_bytes(prospective_encoded_bytes)
                .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
        let checkpoint_rebased = if source_cut.is_some() {
            if !self.shared.has_journal_frame_headroom(
                transition_count,
                prospective_encoded_bytes,
                prospective_physical_bytes,
            )? {
                return Err(storage_error(StorageErrorKind::LimitExceeded));
            }
            false
        } else {
            let headroom = self.shared.ensure_journal_frame_headroom(
                transition_count,
                prospective_encoded_bytes,
                prospective_physical_bytes,
            )?;
            if headroom.backpressured && transition.is_some() {
                // ADR-0418 Amendment 1: the ceiling backpressure every
                // journaled write takes; steady-state delivery never meets it.
                crate::outbox_frame_census::FRAMES.ceiling_wait();
            }
            headroom.rebased
        };
        if checkpoint_rebased {
            self.composite_predecessor = Some(self.shared.capture_or_initialize_composite_view()?);
        }
        let mutations = self
            .journal_mutations
            .take()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
            .into_inner();
        let mut composite_stage = self
            .composite_stage
            .take()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
            .into_inner();
        let composite_predecessor = self
            .composite_predecessor
            .take()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        if transition.is_some() {
            if self.shared.is_follower_mode() {
                return Err(storage_error(StorageErrorKind::Unavailable));
            }
            let root = composite_predecessor.checkpoint_root_shared();
            let meta = root.open_table(crate::layout::META).map_err(table_error)?;
            crate::primary_admission_roots::require_unfenced(&meta)?;
        }
        if mutations.mutation_count() == self.journal_mutation_start {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        if usize::try_from(mutations.mutation_count()).ok()
            != Some(composite_stage.mutation_count())
        {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        if transition.is_none()
            && let Some(controller) = &self.shared.test_controller
        {
            controller.before_commit(operation)?;
        }
        if self.transaction.take().is_some() {
            self.shared.fence_writes(None);
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let covered_sequence = composite_predecessor.overlay().published_application();
        let covered_administration_sequence = if audit_count == 0 {
            composite_predecessor.overlay().published_administration()
        } else {
            results
                .iter()
                .filter_map(|result| match result {
                    riffdb_storage_api::ServiceAuditAppendResult::Appended(record) => {
                        Some(record.administration_sequence())
                    }
                    riffdb_storage_api::ServiceAuditAppendResult::PhaseConflict
                    | riffdb_storage_api::ServiceAuditAppendResult::MatchingStart => None,
                })
                .next_back()
        };
        let (
            receipt,
            encoded_bytes,
            predecessor_sequence,
            predecessor_administration_sequence,
            composite_successor,
            progress_note,
        ) = {
            let (checkpoint_transitions, checkpoint_bytes) =
                self.shared.async_checkpoint_charge()?;
            let mut runtime_guard = self.shared.journal_runtime()?;
            let runtime = runtime_guard
                .as_mut()
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
            if covered_sequence != runtime.last_sequence {
                self.shared.fence_writes(None);
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
            let audit_count = u16::try_from(audit_count)
                .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?;
            let predecessor_sequence = runtime.last_sequence;
            let predecessor_administration_sequence = runtime.last_administration_sequence;
            // Derive the receipt binding before encoding so the frame records it
            // (ADR-0263 Amendment 2 B4). The stage holds exactly the mutations
            // its seal below validates and returns.
            let changelog_successor = runtime.prepare_changelog_successor(
                changelog_predecessor,
                attribution,
                DualFrontier::new(covered_sequence, covered_administration_sequence),
                composite_stage.staged_mutations(),
            )?;
            let frame = if let Some(proof) = &source_cut {
                if Some(proof.predecessor()) != changelog_predecessor {
                    return Err(storage_error(StorageErrorKind::CorruptData));
                }
                let frame = crate::journal::JournalFrame::source_reclamation(
                    proof.clone(),
                    runtime.last_hash,
                )
                .map_err(journal_storage_error)?;
                let exact = frame
                    .mutations()
                    .iter()
                    .map(|mutation| mutation.composite())
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
                if exact.as_slice() != composite_stage.staged_mutations()
                    || mutations.mutation_count() != 1
                {
                    return Err(storage_error(StorageErrorKind::CorruptData));
                }
                frame.encode().map_err(journal_storage_error)?
            } else if saga_count.is_some() {
                crate::journal::JournalFrame::encode_buffered_saga(
                    runtime.database_id,
                    predecessor_sequence,
                    predecessor_administration_sequence,
                    u16::try_from(transition_count)
                        .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?,
                    runtime.last_hash,
                    mutations,
                    frame_changelog_binding(changelog_successor.as_ref())
                        .ok_or_else(|| storage_error(StorageErrorKind::IncompatibleFormat))?,
                )
                .map_err(journal_storage_error)?
            } else if let Some(frame_kind) = transition
                .as_ref()
                .and_then(JournaledTransition::frame_kind)
            {
                crate::journal::JournalFrame::encode_buffered_transition_with_audits(
                    frame_kind,
                    runtime.database_id,
                    predecessor_sequence,
                    predecessor_administration_sequence,
                    covered_administration_sequence,
                    u16::try_from(transition_count)
                        .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?,
                    audit_count,
                    runtime.last_hash,
                    mutations,
                    frame_changelog_binding(changelog_successor.as_ref())
                        .ok_or_else(|| storage_error(StorageErrorKind::IncompatibleFormat))?,
                )
                .map_err(journal_storage_error)?
            } else if prune.is_some() {
                crate::journal::JournalFrame::encode_buffered_retention_prune(
                    runtime.database_id,
                    predecessor_sequence,
                    predecessor_administration_sequence,
                    runtime.last_hash,
                    mutations,
                    frame_changelog_binding(changelog_successor.as_ref()),
                )
                .map_err(journal_storage_error)?
            } else {
                crate::journal::JournalFrame::encode_buffered_service_audit(
                    runtime.database_id,
                    predecessor_sequence,
                    predecessor_administration_sequence,
                    covered_administration_sequence,
                    audit_count,
                    runtime.last_hash,
                    mutations,
                    frame_changelog_binding(changelog_successor.as_ref()),
                )
                .map_err(journal_storage_error)?
            };
            let encoded_bytes = frame.as_bytes().len();
            if encoded_bytes != prospective_encoded_bytes {
                self.shared.fence_writes(None);
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
            if checkpoint_rebased {
                composite_stage = self
                    .shared
                    .rebuild_composite_stage_for_frame(&composite_predecessor, &frame)?;
            }
            let physical_bytes = frame
                .physical_frame_bytes()
                .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
            let next_transitions = runtime
                .suffix_transitions
                .checked_add(transition_count)
                .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
            let next_audits = runtime
                .suffix_audits
                .checked_add(usize::from(audit_count))
                .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
            let next_bytes = runtime
                .suffix_bytes
                .checked_add(encoded_bytes)
                .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
            let next_physical_bytes = runtime
                .suffix_physical_bytes
                .checked_add(physical_bytes)
                .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
            let next_unpublished_transitions = runtime
                .unpublished_transitions
                .checked_add(transition_count)
                .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
            let next_unpublished_audits = runtime
                .unpublished_audits
                .checked_add(usize::from(audit_count))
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
            }
            let frame_hash = frame.frame_hash();
            let previous_hash = runtime.last_hash;
            let (mut composite_successor, checkpoint_mutations) = composite_stage
                .seal_encoded_frame_with_mutations(
                    kind,
                    runtime.database_id,
                    predecessor_sequence,
                    predecessor_sequence,
                    predecessor_administration_sequence,
                    covered_administration_sequence,
                    u16::try_from(transition_count)
                        .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?,
                    encoded_bytes,
                    previous_hash,
                    frame_hash,
                )?;
            let checkpoint_mutations =
                crate::changelog_v3_cursor::SourceMutations::try_new(checkpoint_mutations)?;
            composite_successor.append_changelog_source(
                changelog_successor,
                attribution,
                checkpoint_mutations.clone(),
                encoded_bytes,
            )?;
            if let Some(proof) = &source_cut {
                composite_successor.apply_source_cut(proof)?;
            }
            let composite_successor = riffdb_types::OwnedCapacitySharedV1::new(composite_successor);
            let retained_frame = frame.clone();
            let predecessor = RedbReadAccess::Composite(composite_predecessor.clone());
            let footprint =
                crate::source_continuation::SourceContinuationFootprint::composite_checked(
                    predecessor_administration_sequence,
                    &checkpoint_mutations,
                    |mutation| {
                        predecessor.read_value(crate::journal::JournalTable::Audit, mutation.key())
                    },
                    |sequence| {
                        let end = crate::keys::encode_application_sequence_key(
                            sequence.checked_next().ok_or_else(|| {
                                storage_error(StorageErrorKind::SequenceExhausted)
                            })?,
                        );
                        Ok(predecessor
                            .read_range_reverse(
                                crate::journal::JournalTable::Commits,
                                &[],
                                &end,
                                1,
                            )?
                            .pop()
                            .map(|(key, value)| (key.into_vec(), value.into_vec())))
                    },
                )?;
            // ADR-0408 decision 7: re-check the vote fence inside
            // `runtime_guard` after any headroom wait/rebase and immediately
            // before invalidating continuation state or appending to the
            // journal lane. Any refusal here is guaranteed pre-submission, so
            // prune/receipt reservations roll back cleanly.
            if (prune.is_some() || source_cut.is_some() || transition.is_some())
                && let Some(history) = changelog_predecessor
                && !crate::vote_fence::permits_for_database(
                    history.lineage().database_id(),
                    history.lineage().leadership_epoch(),
                )
            {
                return Err(storage_error(StorageErrorKind::Unavailable));
            }
            #[cfg(feature = "test-fixtures")]
            let epoch_before = self
                .shared
                .source_continuation_epoch
                .load(Ordering::Acquire);
            if source_cut.is_some() || changelog_successor.is_none() || !footprint.is_append_only()
            {
                self.shared.invalidate_source_continuation();
            }
            #[cfg(feature = "test-fixtures")]
            if matches!(transition, Some(JournaledTransition::EventConsumer(_))) && audit_count == 2
            {
                let epoch_after = self
                    .shared
                    .source_continuation_epoch
                    .load(Ordering::Acquire);
                crate::store::changelog_source_control::transaction::qualification_evidence::observe_fused_consumer_frame(
                    epoch_after != epoch_before,
                );
            }
            crate::source_usage_footprint::SourceUsageFootprint::require_no_source_overlay(
                &checkpoint_mutations,
            )?;
            if transition.is_some() {
                if saga_count.is_some() {
                    self.shared.ensure_saga_journal_reader_fenced()?;
                }
                if let Some(controller) = &self.shared.test_controller {
                    controller.before_commit(operation)?;
                }
            }
            let kill_label = transition.as_ref().and_then(JournaledTransition::label);
            if let Some(label) = kill_label {
                crate::journal::transition_kill::reach(label, TransitionKillStep::AfterStaging);
            }
            if let Some(reservation) = reservation {
                reservation.submission_started();
            }
            sealed_at = std::time::Instant::now();
            let receipt = runtime.lane.submit(frame).map_err(journal_io_error)?;
            if let Some(label) = kill_label {
                crate::journal::transition_kill::note_appended(label, frame_hash);
                crate::journal::transition_kill::reach(label, TransitionKillStep::AfterLaneAppend);
            }
            runtime.changelog_history = if source_cut.is_some() {
                crate::changelog_v3_cursor::history(&RedbReadAccess::Composite(
                    composite_successor.clone(),
                ))
                .map(Some)
                .map_err(|_| storage_error(StorageErrorKind::CorruptData))?
            } else {
                changelog_successor.map(|(_, history)| history)
            };
            runtime.last_administration_sequence = covered_administration_sequence;
            runtime.last_hash = frame_hash;
            runtime.suffix_transitions = next_transitions;
            runtime.suffix_audits = next_audits;
            runtime.suffix_bytes = next_bytes;
            runtime.suffix_physical_bytes = next_physical_bytes;
            runtime.extent_frames = runtime.extent_frames.saturating_add(1);
            let placement = crate::journal::frame_placement_after(
                next_physical_bytes - physical_bytes,
                &retained_frame,
            )
            .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
            runtime.suffix_frames.push(ValidatedCheckpointFrame {
                source_reclamation: source_cut.as_ref().map(|proof| Arc::new(proof.clone())),
                segment_summaries: Arc::from(Vec::new()),
                extent_generation: runtime.lane.generation(),
                placement,
                database_id: runtime.database_id,
                predecessor_sequence,
                covered_sequence: predecessor_sequence,
                predecessor_administration_sequence,
                covered_administration_sequence,
                previous_hash,
                frame_hash,
                transition_count: u16::try_from(transition_count)
                    .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?,
                command_count: 0,
                audit_count,
                encoded: retained_frame,
                mutations: checkpoint_mutations,
                changelog_binding: changelog_successor.map(|(binding, _)| binding),
            });
            runtime.unpublished_transitions = next_unpublished_transitions;
            runtime.unpublished_audits = next_unpublished_audits;
            runtime.unpublished_bytes = next_unpublished_bytes;
            (
                receipt,
                encoded_bytes,
                predecessor_sequence,
                predecessor_administration_sequence,
                composite_successor,
                self.shared.journal_progress_note(runtime),
            )
        };
        // Progress is published at each frame append (ADR-0317 Amendment 2
        // item 4); starting a preparation never fails the admission.
        if let Some((progress, spare_header)) = progress_note {
            let _ = self.shared.note_journal_progress(progress, spare_header);
        }
        if let Err(error) = self
            .shared
            .install_private_composite_successor(&composite_predecessor, &composite_successor)
        {
            self.shared.fence_writes(error.capacity_refusal());
            return Err(error);
        }
        let successor = composite_predecessor.checkpoint_root_shared();
        let source_successor = source_cut.as_ref().map(|_| {
            (
                composite_successor.clone(),
                self.shared
                    .source_continuation_epoch
                    .load(Ordering::Acquire),
            )
        });
        let publication_payload =
            PendingPublicationPayload::ServiceAudit(ServiceAuditPublication {
                operation,
                successor: (successor).clone(),
                transition_count,
                audit_count,
                prune,
                source_reclamation: source_cut.is_some(),
                encoded_bytes,
                predecessor_sequence,
                covered_sequence,
                predecessor_administration_sequence,
                covered_administration_sequence,
                composite_predecessor: composite_predecessor.clone(),
                composite_successor,
            });
        let publication_ticket = match self
            .shared
            .register_publication(receipt.clone(), publication_payload)
        {
            Ok(ticket) => ticket,
            Err(error) => {
                self.shared.fence_writes(error.capacity_refusal());
                return Err(error);
            }
        };
        let fence = RedbSubmittedServiceAuditFence {
            shared: Arc::clone(&self.shared),
            receipt: Some(receipt),
            results: Some(results),
            covered_sequence,
            covered_administration_sequence,
            publication_ticket,
            completed: false,
            source_successor,
        };
        self.shared.finish_source_requested_publication()?;
        drop(ownership);
        if outbox_frame {
            let census = &crate::outbox_frame_census::FRAMES;
            census.span(crate::outbox_frame_census::Phase::Seal, began, sealed_at);
            census.span(
                crate::outbox_frame_census::Phase::Submit,
                sealed_at,
                std::time::Instant::now(),
            );
        }
        Ok(fence)
    }
}

/// One closed transition frame submitted through the maintenance writer.
pub(crate) enum JournaledTransition {
    /// `count` saga row transitions (`ADR-0354`).
    Saga(usize),
    /// `count` outbox status transitions (`ADR-0418`); their pending-outbox
    /// rows are derived overlay entries of the same frame (ADR-0420
    /// Amendment 1).
    Outbox {
        count: usize,
        label: TransitionLabel,
    },
    /// One event-consumer transition (`ADR-0418`).
    EventConsumer(TransitionLabel),
}

impl JournaledTransition {
    fn count(&self) -> usize {
        match self {
            Self::Saga(count) | Self::Outbox { count, .. } => *count,
            Self::EventConsumer(_) => 1,
        }
    }

    const fn label(&self) -> Option<TransitionLabel> {
        match self {
            Self::Saga(_) => None,
            Self::Outbox { label, .. } | Self::EventConsumer(label) => Some(*label),
        }
    }

    const fn operation(&self) -> RedbTestOperation {
        match self {
            Self::Saga(_) => RedbTestOperation::ApplicationInstallationCampaign,
            Self::Outbox { .. } => RedbTestOperation::OutboxTransition,
            Self::EventConsumer(_) => RedbTestOperation::EventConsumerTransition,
        }
    }

    const fn attribution(&self) -> riffdb_storage_api::ChangelogAttributionV3 {
        match self {
            Self::Saga(_) => {
                riffdb_storage_api::ChangelogAttributionV3::ApplicationInstallationCampaign
            }
            Self::Outbox { .. } => riffdb_storage_api::ChangelogAttributionV3::OutboxTransition,
            Self::EventConsumer(_) => {
                riffdb_storage_api::ChangelogAttributionV3::EventConsumerTransition
            }
        }
    }

    const fn composite_kind(&self) -> riffdb_storage_api::CompositeFrameKindV1 {
        match self {
            Self::Saga(_) => riffdb_storage_api::CompositeFrameKindV1::SagaTransition,
            Self::Outbox { .. } => riffdb_storage_api::CompositeFrameKindV1::OutboxTransition,
            Self::EventConsumer(_) => {
                riffdb_storage_api::CompositeFrameKindV1::EventConsumerTransition
            }
        }
    }

    /// The version 7 frame kind; a saga encodes its own version 6 frame.
    const fn frame_kind(&self) -> Option<crate::journal::JournalFrameKind> {
        match self {
            Self::Saga(_) => None,
            Self::Outbox { .. } => Some(crate::journal::JournalFrameKind::OutboxTransition),
            Self::EventConsumer(_) => {
                Some(crate::journal::JournalFrameKind::EventConsumerTransition)
            }
        }
    }
}

impl SharedRedb {
    fn ensure_saga_journal_reader_fenced(&self) -> Result<(), StorageError> {
        if !self.saga_journal_reader_fenced.load(Ordering::Relaxed) {
            crate::format_preflight::fence_saga_journal_reader(
                self.journal_media.as_ref(),
                &self.path,
            )
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
            self.saga_journal_reader_fenced
                .store(true, Ordering::Relaxed);
        }
        Ok(())
    }

    pub(super) fn published_source_identity(
        &self,
    ) -> Result<Option<crate::source_validation_pin::SourceIdentity>, StorageError> {
        let published = self
            .composite_publication
            .read()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        if let Some(published) = published.as_ref() {
            return published.source_identity().map(Some);
        }
        drop(published);
        let publication = self.durable_root_publication.load(Ordering::Acquire);
        Ok(publication.is_multiple_of(2).then_some(
            crate::source_validation_pin::SourceIdentity::Checkpoint(publication),
        ))
    }

    pub(super) fn capture_source_validation_pin(
        &self,
    ) -> Result<crate::source_validation_pin::ValidationSource, StorageError> {
        let published = self
            .composite_publication
            .read()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        if let Some(published) = published.as_ref() {
            return published
                .capture()
                .map(crate::source_validation_pin::ValidationSource::Composite);
        }
        drop(published);
        // A validation capture must not populate the reusable application cache.
        self.capture_checkpoint_root()
            .map(crate::source_validation_pin::ValidationSource::Checkpoint)
    }

    /// The checkpoint root bound to the current composite publication: the
    /// installed checkpoint a source pin captured now reads. An engine root
    /// that has committed but awaits installation is not it.
    pub(super) fn installed_checkpoint_root(
        &self,
    ) -> Result<crate::checkpoint_root::CheckpointRootOwner, StorageError> {
        Ok(self
            .capture_source_validation_pin()?
            .checkpoint_pin()
            .clone())
    }

    pub(super) fn source_composite_for_write(
        self: &Arc<Self>,
        source: crate::source_validation_pin::ValidationSource,
    ) -> Result<
        riffdb_types::OwnedCapacitySharedV1<crate::composite_view::RedbCompositeReadView>,
        StorageError,
    > {
        if let crate::source_validation_pin::ValidationSource::Composite(view) = source {
            return Ok(view);
        }
        // A legal source cut can precede the first application journal write.
        // Initialize the same closed lane under the granted sole-writer lease;
        // this performs no suffix drain and its full residence is charged.
        let mut frontier = self
            .durable_read_frontier
            .write()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        if frontier.is_none() {
            *frontier = Some(source.checkpoint_pin().clone());
        }
        self.retire_current_read_root();
        drop(frontier);
        drop(self.journal_runtime()?);
        self.capture_or_initialize_composite_view()
    }

    pub(super) fn has_journal_frame_headroom(
        &self,
        transitions: usize,
        bytes: usize,
        physical_bytes: usize,
    ) -> Result<bool, StorageError> {
        let (checkpoint_transitions, checkpoint_bytes) = self.async_checkpoint_charge()?;
        let runtime = self.journal_runtime()?;
        let runtime = runtime
            .as_ref()
            .ok_or_else(|| storage_error(StorageErrorKind::Unavailable))?;
        Ok(JournalCapacityCharge {
            checkpoint_transitions,
            checkpoint_bytes,
            suffix_transitions: runtime.suffix_transitions,
            suffix_bytes: runtime.suffix_bytes,
            suffix_physical_bytes: runtime.suffix_physical_bytes,
            extent_frames: runtime.extent_frames,
            unpublished_transitions: runtime.unpublished_transitions,
            unpublished_bytes: runtime.unpublished_bytes,
        }
        .admits_for_profile(self.extent_profile, transitions, bytes, physical_bytes))
    }

    pub(super) fn begin_source_journal_write(
        self: &Arc<Self>,
        lease: ExclusiveLease,
        predecessor: riffdb_types::OwnedCapacitySharedV1<
            crate::composite_view::RedbCompositeReadView,
        >,
    ) -> Result<RedbWriteAccess, StorageError> {
        if self.write_fenced.load(Ordering::Acquire) {
            return Err(self.fenced_write_refusal());
        }
        if self.is_follower_mode() || self.application_commit_profile != RedbCommitProfile::Standard
        {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        // The source owner supplied its ordinarily granted FIFO lease and exact
        // acknowledged pin. No checkpoint polling, headroom drain or lane creation.
        let stage =
            crate::composite_view::RedbCompositeMutationStage::from_published(&predecessor)?;
        Ok(RedbWriteAccess {
            shared: Arc::clone(self),
            transaction: None,
            ownership: Some(RedbWriteOwnership::ServiceAudit { _lease: lease }),
            direct_changelog_attribution: None,
            journal_mutations: Some(RefCell::new(
                crate::journal::JournalMutationBuffer::default(),
            )),
            journal_mutation_start: 0,
            journal_checkpoint: None,
            carried_holds: None,
            composite_predecessor: Some(predecessor),
            composite_stage: Some(RefCell::new(stage)),
            command_prefix_capture: RefCell::default(),
            mutated_entity_partitions: RefCell::default(),
        })
    }

    pub(super) fn finish_source_requested_publication(&self) -> Result<(), StorageError> {
        if self.mutation_gate.source_publication_requested()? {
            self.publish_pending_journal_prefix()?;
        }
        Ok(())
    }

    pub(crate) fn uses_journaled_retention(&self) -> bool {
        self.application_commit_profile == RedbCommitProfile::Standard
    }
}
