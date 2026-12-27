//! Full ordinary source evidence under a promotion-specific fenced owner.
use super::*;
use crate::maintenance::PromotionValidationBinding;

/// Crate-private proof that an in-process complete `OfflineIntegrityScrub`
/// validated the initial cutover roots of a committed promotion with zero
/// findings, no V1 index rows, and a current `META_RECORD_REGISTRY` digest
/// (`ADR-0441` decision 2).
pub(crate) struct PromotionRegistryCompletionProof {
    database_id: DatabaseId,
    history_incarnation: u64,
    terminal_execution_failure_rows: u64,
}

impl PromotionRegistryCompletionProof {
    pub(super) const fn new(
        database_id: DatabaseId,
        history_incarnation: u64,
        terminal_execution_failure_rows: u64,
    ) -> Self {
        Self {
            database_id,
            history_incarnation,
            terminal_execution_failure_rows,
        }
    }
}

pub(crate) fn validate_committed_promotion(
    path: &Path,
    file: &std::fs::File,
    binding: Arc<PromotionValidationBinding>,
    inputs: StartupValidationInputs,
    cancellation: Arc<AtomicBool>,
) -> Result<Option<PromotionRegistryCompletionProof>, StorageError> {
    if cancellation.load(Ordering::Acquire) {
        return Err(storage_error(StorageErrorKind::Unavailable));
    }
    let store = RedbStore::open_private_promotion(path, file, binding)?;
    let mut session =
        store.begin_structural_evidence_for(inputs, EvidenceOpenPurpose::OfflineIntegrityScrub)?;
    session.set_cancellation(cancellation);
    RedbOfflineIntegrityScrub::validate_complete_session(session)?.into_promotion_registry_proof()
}

/// Persists `CompleteRegistryValidation` on a freshly retired promoted primary
/// immediately after `ADR-0379` `PromotionRetirement` (`ADR-0441` decision 2),
/// so `complete_promoted_redb_startup` qualifies for bounded dirty startup on
/// the newly promoted `history_incarnation` without repeating the complete walk.
pub(crate) fn stamp_validated_promotion_registry(
    database_file: &Path,
    store: &RedbStore,
    proof: PromotionRegistryCompletionProof,
) -> Result<(), StorageError> {
    if store.shared.is_follower_mode() {
        return Err(invariant());
    }
    let current_digest = riffdb_storage_api::current_record_registry_digest();
    let (retained_metadata, prior_registry) = {
        let read = store
            .shared
            .database
            .begin_read()
            .map_err(transaction_error)?;
        if crate::changelog_v3_roots::read_checkpoint_roots(&read)?.is_none() {
            return Ok(());
        }
        let retained_metadata = read_retained_metadata(&read)?;
        if retained_metadata.database_id() != proof.database_id
            || retained_metadata.history_incarnation() != proof.history_incarnation
        {
            return Err(corrupt());
        }
        let meta = read.open_table(META).map_err(table_error)?;
        let Some(prior) = meta
            .get(META_RECORD_REGISTRY)
            .map_err(precommit_storage_error)?
        else {
            return Ok(());
        };
        let registry = riffdb_storage_api::decode_record_registry(prior.value())
            .map_err(crate::error::codec_error)?;
        if registry.value().digest() != current_digest {
            return Err(corrupt());
        }
        if registry.value().completed_for(
            proof.database_id,
            proof.history_incarnation,
            current_digest,
        ) {
            // Continue switchovers preserve an incarnation already certified.
            return Ok(());
        }
        (retained_metadata, prior.value().to_vec())
    };
    let complete_proof = CompleteRegistryValidation {
        prior_registry,
        database_id: proof.database_id,
        history_incarnation: proof.history_incarnation,
        durable_commit_epoch: store.shared.durable_commit_epoch(),
    };
    store
        .shared
        .seed_terminal_execution_failure_rows(proof.terminal_execution_failure_rows);
    store.shared.set_startup_validation_clean(true);
    let written = crate::validated_prefix::write_completed_registry_checkpoint(
        &store.shared,
        &retained_metadata,
        complete_proof,
    );
    store.shared.set_startup_validation_clean(false);
    written?;
    let read = store
        .shared
        .database
        .begin_read()
        .map_err(transaction_error)?;
    if let Some(after) = crate::changelog_v3_roots::read_checkpoint_roots(&read)? {
        crate::RedbFollowerStore::advance_journal_anchor_after_promotion(database_file, after)?;
    }
    Ok(())
}

/// Even a terminal external phase is not a substitute for current validation.
/// Keep the source private until the full post-recovery snapshot is checked.
pub(crate) fn validate_reconciled_promotion(
    store: RedbStore,
    inputs: StartupValidationInputs,
    cancellation: Arc<AtomicBool>,
) -> Result<RedbStore, StorageError> {
    let shared = Arc::clone(&store.shared);
    let mut session =
        store.begin_structural_evidence_for(inputs, EvidenceOpenPurpose::OfflineIntegrityScrub)?;
    session.set_cancellation(cancellation);
    RedbOfflineIntegrityScrub::validate_session(session)?;
    Ok(RedbStore { shared })
}
