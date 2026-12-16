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
        let pinned = file
            .try_clone()
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        Self::open_pinned_file_after_format_preflight_with_extent_profile(
            mode,
            path,
            pinned,
            profile,
            extent_profile,
            publication,
            Arc::new(RealJournalMedia),
            engine_open::EngineRepairPolicy::Recover,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: REC-003, PRJ-004, REP-005
    #[test]
    fn open_restored_source_enables_native_file_backend_for_source_capture() {
        let dir = crate::test_path::ScopedDirectory::new("store-promotion-native-file-backend");
        let db_path = dir.join("database.redb");
        let database = riffdb_types::DatabaseId::from_unix_milliseconds_and_random(
            1_700_000_000_000,
            [0x76; 10],
        )
        .unwrap();
        {
            let mut store = RedbStore::open(&db_path).unwrap();
            store
                .initialize_projection_source_fixture(database)
                .unwrap();
        }
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&db_path)
            .unwrap();
        let restored = RedbStore::open_restored_source(
            &db_path,
            &file,
            RedbCommitProfile::Standard,
            crate::journal::JournalExtentProfile::Standard,
            default_changelog_port(),
        )
        .unwrap();
        assert!(
            restored.shared.source_native_file_backend,
            "promoted/restored primary must mint native file-backend evidence for source capture"
        );
    }
}
