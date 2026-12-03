//! Promotion-specific opens; decoded phase metadata cannot construct a binding.
use super::*;
use crate::maintenance::PromotionValidationBinding;

impl SharedRedb {
    pub(crate) fn is_private_validation(&self) -> bool {
        self.open_mode.is_private_validation()
    }

    pub(crate) fn can_run_background_scrub(&self) -> bool {
        self.open_mode.is_source()
    }
}

impl RedbStore {
    pub(crate) fn open_restored_source(
        path: &Path,
        file: &std::fs::File,
        profile: RedbCommitProfile,
        extent_profile: crate::journal::JournalExtentProfile,
        publication: Arc<dyn riffdb_storage_api::ChangelogPublicationPort>,
    ) -> Result<Self, StorageError> {
        Self::open_promotion_file(
            path,
            file,
            OpenMode::Source,
            profile,
            extent_profile,
            publication,
        )
    }

    pub(crate) fn open_private_promotion(
        path: &Path,
        file: &std::fs::File,
        binding: Arc<PromotionValidationBinding>,
    ) -> Result<Self, StorageError> {
        // Hardened private validation runs no journal, so its extent profile
        // is never used.
        Self::open_promotion_file(
            path,
            file,
            OpenMode::PrivatePromotion(binding),
            RedbCommitProfile::Hardened,
            crate::journal::JournalExtentProfile::Standard,
            default_changelog_port(),
        )
    }

    pub(crate) fn open_reconciled_promotion(
        path: &Path,
        file: &std::fs::File,
        binding: Arc<PromotionValidationBinding>,
        profile: RedbCommitProfile,
        extent_profile: crate::journal::JournalExtentProfile,
        publication: Arc<dyn riffdb_storage_api::ChangelogPublicationPort>,
    ) -> Result<Self, StorageError> {
        Self::open_promotion_file(
            path,
            file,
            OpenMode::ReconciledPromotion(binding),
            profile,
            extent_profile,
            publication,
        )
    }

    fn open_promotion_file(
        path: &Path,
        file: &std::fs::File,
        mode: OpenMode,
        profile: RedbCommitProfile,
        extent_profile: crate::journal::JournalExtentProfile,
        publication: Arc<dyn riffdb_storage_api::ChangelogPublicationPort>,
    ) -> Result<Self, StorageError> {
        let backend = redb::backends::FileBackend::new(
            file.try_clone()
                .map_err(|_| storage_error(StorageErrorKind::Unavailable))?,
        )
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        Self::open_after_format_preflight_with_source_domain_and_extent_profile(
            mode,
            path,
            profile,
            extent_profile,
            None,
            publication,
            None,
            Some(Box::new(backend)),
            Arc::new(RealJournalMedia),
            engine_open::EngineRepairPolicy::Recover,
            None,
        )
    }
}
