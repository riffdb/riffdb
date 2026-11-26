//! Owned handoff across the separate structural/catalog proof join. Dropping
//! this dormant capability releases exclusivity without changing durable bytes.

use super::*;
use riffdb_storage_api::{AdministrationSequenceAllocator, ChangelogLineageV3, LeadershipEpochV1};
use riffdb_types::{AdministrationSequence, DualFrontier};

pub(crate) struct PendingV3Activation {
    lease: ExclusiveLease,
    durable_commit_epoch: u64,
    retained: RetainedMetadataV1,
    terminal_execution_failure_rows: u64,
    registry_completion: Option<CompleteRegistryValidation>,
}

impl PendingV3Activation {
    // Only the parent structural session can mint this after both walks end
    // without findings and without any CLEAN or validated-prefix shortcut.
    pub(super) fn from_finished_session(
        lease: ExclusiveLease,
        durable_commit_epoch: u64,
        retained: RetainedMetadataV1,
        terminal_execution_failure_rows: u64,
        registry_completion: Option<CompleteRegistryValidation>,
    ) -> Self {
        Self {
            lease,
            durable_commit_epoch,
            retained,
            terminal_execution_failure_rows,
            registry_completion,
        }
    }

    pub(crate) fn activate(self, shared: &SharedRedb) -> Result<ExclusiveLease, StorageError> {
        Self::install_compatible_history(
            shared,
            self.durable_commit_epoch,
            &self.retained,
            self.registry_completion.as_ref(),
        )?;

        // These are the existing post-validation prefix and DIRTY transactions,
        // now after activation so both have their exact V3 receipt. The exclusive
        // lease is returned to the operational handoff, never released between.
        shared.seed_terminal_execution_failure_rows(self.terminal_execution_failure_rows);
        shared.set_startup_validation_clean(true);
        if crate::validated_prefix::write_validated_prefix_checkpoint(
            shared,
            &self.retained,
            crate::validated_prefix::CheckpointPurpose::StartupValidation,
        )
        .is_err()
        {
            shared.note_checkpoint_write_failure();
        }
        shared.advance_dirty_lifecycle_before_activation(
            self.retained.database_id(),
            self.retained.history_incarnation(),
            None,
        )?;
        shared.bounded_clean_startup.store(false, Ordering::Release);
        Ok(self.lease)
    }
    /// The existing first transaction only; no operational activation follows.
    pub(crate) fn install_compatible_history(
        shared: &SharedRedb,
        durable_commit_epoch: u64,
        retained: &RetainedMetadataV1,
        registry_completion: Option<&CompleteRegistryValidation>,
    ) -> Result<(), StorageError> {
        if shared.durable_commit_epoch() != durable_commit_epoch {
            return Err(corrupt());
        }
        let lineage = ChangelogLineageV3::new(
            retained.database_id(),
            retained.history_incarnation(),
            LeadershipEpochV1::initial(),
        )
        .map_err(|_| corrupt())?;
        let application = match retained.application_sequence() {
            ApplicationSequenceAllocator::Next(next) => CommitSequence::new(next.get() - 1),
            ApplicationSequenceAllocator::Exhausted => CommitSequence::new(u64::MAX),
        };
        let administration = match retained.administration_sequence() {
            AdministrationSequenceAllocator::Next(next) => {
                AdministrationSequence::new(next.get() - 1)
            }
            AdministrationSequenceAllocator::Exhausted => AdministrationSequence::new(u64::MAX),
        };
        let mut transaction = shared.database.begin_write().map_err(transaction_error)?;
        if let Some(proof) = registry_completion {
            proof.check_epoch(shared)?;
            crate::changelog_v3_activation::stage_validated_completed(
                &mut transaction,
                lineage,
                DualFrontier::new(application, administration),
                proof,
                shared.database_path_for_snapshot(),
            )?;
        } else {
            crate::changelog_v3_activation::stage_validated_at(
                &mut transaction,
                lineage,
                DualFrontier::new(application, administration),
                shared.database_path_for_snapshot(),
            )?;
        }
        shared.commit_durable(transaction)?;
        crate::changelog_v3_activation::activation_edge("committed");

        Ok(())
    }
}
