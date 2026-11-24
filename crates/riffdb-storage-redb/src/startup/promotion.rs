//! Full ordinary source evidence under a promotion-specific fenced owner.
use super::*;
use crate::maintenance::PromotionValidationBinding;

pub(crate) fn validate_committed_promotion(
    path: &Path,
    file: &std::fs::File,
    binding: Arc<PromotionValidationBinding>,
    inputs: StartupValidationInputs,
    cancellation: Arc<AtomicBool>,
) -> Result<(), StorageError> {
    if cancellation.load(Ordering::Acquire) {
        return Err(storage_error(StorageErrorKind::Unavailable));
    }
    let store = RedbStore::open_private_promotion(path, file, binding)?;
    let mut session =
        store.begin_structural_evidence_for(inputs, EvidenceOpenPurpose::OfflineIntegrityScrub)?;
    session.set_cancellation(cancellation);
    RedbOfflineIntegrityScrub::validate_session(session)?;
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

/// The complete ordinary source validation of a store the conversion host
/// holds (`ADR-0384` decision 10 (iii)), opened in place with repair refused.
pub(crate) fn validate_for_conversion(
    path: &Path,
    promotion: Option<(&std::fs::File, Arc<PromotionValidationBinding>)>,
    inputs: StartupValidationInputs,
    cancellation: Arc<AtomicBool>,
) -> Result<(), StorageError> {
    // An unretired promotion is validated as the promoted source it is, even
    // when its external receipt is already `Succeeded` (`ADR-0379` decision 12).
    if let Some((file, binding)) = promotion {
        return validate_committed_promotion(path, file, binding, inputs, cancellation);
    }
    let store = RedbStore::open_for_conversion_validation(path)?;
    let mut session =
        store.begin_structural_evidence_for(inputs, EvidenceOpenPurpose::OfflineIntegrityScrub)?;
    session.set_cancellation(cancellation);
    RedbOfflineIntegrityScrub::validate_session(session)?;
    Ok(())
}
