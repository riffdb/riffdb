//! Shared engine construction and mode-specific recovery admission.
use super::*;

#[cfg(test)]
#[path = "store_creation_sync_tests.rs"]
mod creation_sync_tests;

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum EngineRepairPolicy {
    Recover,
    Refuse,
}

/// Exact engine construction state carried into the existing native store join.
/// Keeps backend rewrite observation and repair state bound to their engine.
pub(crate) struct OwnedEngineOpen {
    database: Database,
    checkpoint_rewrite: Arc<crate::checkpoint_rewrite::CheckpointRewrite>,
    evidence: Arc<crate::evidence_outlet::StorageEvidenceOutlet>,
    repair_observed: Arc<AtomicBool>,
    refuse_repair: bool,
    restore_integrity: Option<crate::maintenance::RestoreIntegrityBinding>,
    // Minted only by this owner's concrete FileBackend construction arm.
    source_native_file_backend: bool,
    source_working_domain: Option<crate::source_working_domain::SourceWorkingDomain>,
}

enum EngineMedium<'a> {
    File(&'a Path),
    PinnedFile(std::fs::File),
    Backend(Box<dyn redb::StorageBackend>),
}

impl OwnedEngineOpen {
    pub(crate) fn from_private_restore_backend(
        backend: crate::maintenance::RestoreEngineBackend,
    ) -> Result<Self, StorageError> {
        let binding = backend.integrity_binding()?;
        let mut engine = Self::create(
            EngineMedium::Backend(Box::new(backend)),
            true,
            crate::RedbCacheProfile::Standard,
        )?;
        engine.restore_integrity = Some(binding);
        Ok(engine)
    }

    fn create(
        medium: EngineMedium<'_>,
        refuse_repair: bool,
        cache_profile: crate::RedbCacheProfile,
    ) -> Result<Self, StorageError> {
        let repair_observed = Arc::new(AtomicBool::new(false));
        let repair_observed_callback = Arc::clone(&repair_observed);
        let mut builder = Builder::new();
        builder.set_cache_size(cache_profile.primary_redb_cache_bytes());
        builder.set_repair_callback(move |session| {
            repair_observed_callback.store(true, Ordering::Release);
            if refuse_repair {
                session.abort();
            }
            // Bounded progress telemetry when redb repairs a file whose last
            // commit left no persisted allocator state table.
            let progress = session.progress();
            let basis_points = ((progress * 10_000.0) as u64).min(10_000);
            LAST_REPAIR_PROGRESS_BPS.store(basis_points, Ordering::Relaxed);
        });
        // The builder configuration above is shared by both arms; only the
        // storage medium differs (ADR-0113 backend-parameterized open).
        // Sidecar durability follows the primary path, not the backend
        // wrapper: a FileBackend kill-barrier still has to observe the
        // sidecar after process death (ADR-0240 two-store crash).
        let checkpoint_rewrite = Arc::new(crate::checkpoint_rewrite::CheckpointRewrite::default());
        let evidence = Arc::new(crate::evidence_outlet::StorageEvidenceOutlet::default());
        let source_native_file_backend =
            matches!(&medium, EngineMedium::File(_) | EngineMedium::PinnedFile(_));
        let database = match medium {
            EngineMedium::Backend(backend) => builder.create_with_backend(
                crate::checkpoint_rewrite::CheckpointRewriteBackend::new(
                    DynStorageBackend(backend),
                    Arc::clone(&checkpoint_rewrite),
                    Arc::clone(&evidence),
                ),
            ),
            EngineMedium::PinnedFile(file) => {
                let backend = redb::backends::FileBackend::new(file);
                builder.create_with_backend(
                    crate::checkpoint_rewrite::CheckpointRewriteBackend::new(
                        backend,
                        Arc::clone(&checkpoint_rewrite),
                        Arc::clone(&evidence),
                    ),
                )
            }
            EngineMedium::File(path) => {
                crate::store_identity_probe::refuse_undecodable_follower_record(path)?;
                // Preserve Builder::create's exact opening and exclusive-lock
                // behavior; the wrapper only compares checkpoint commit writes.
                let file = std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create(true)
                    .truncate(false)
                    .open(path)
                    .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
                let backend = redb::backends::FileBackend::new(file);
                builder.create_with_backend(
                    crate::checkpoint_rewrite::CheckpointRewriteBackend::new(
                        backend,
                        Arc::clone(&checkpoint_rewrite),
                        Arc::clone(&evidence),
                    ),
                )
            }
        };
        if refuse_repair && repair_observed.load(Ordering::Acquire) {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        let database = database.map_err(database_error)?;
        Ok(Self {
            database,
            checkpoint_rewrite,
            evidence,
            repair_observed,
            refuse_repair,
            restore_integrity: None,
            source_native_file_backend,
            source_working_domain: None,
        })
    }

    pub(crate) fn database(&self) -> &Database {
        &self.database
    }

    pub(crate) fn check_owned_restore_integrity(&mut self) -> Result<(), StorageError> {
        if !self.refuse_repair || self.repair_observed.load(Ordering::Acquire) {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        self.restore_integrity
            .as_mut()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
            .check_integrity(&mut self.database)
    }

    pub(crate) fn into_database_for_controlled_preparation(self) -> Result<Database, StorageError> {
        Ok(self.into_archive_preparation_engine()?.database)
    }

    pub(crate) fn into_archive_preparation_engine(mut self) -> Result<Self, StorageError> {
        if !self.refuse_repair
            || self.restore_integrity.is_none()
            || self.repair_observed.load(Ordering::Acquire)
        {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        // The native backend still retains continuous custody. No immutable
        // validation proof exists during the known archive preparation writes.
        self.restore_integrity = None;
        Ok(self)
    }

    #[cfg(test)]
    pub(crate) fn checkpoint_observer(&self) -> Arc<crate::checkpoint_rewrite::CheckpointRewrite> {
        Arc::clone(&self.checkpoint_rewrite)
    }
}

impl SharedRedb {
    pub(crate) fn permits_owned_source_compatibility(&self) -> bool {
        self.open_mode == OpenMode::OfflineSource && self.restore_integrity.is_some()
    }

    /// The unique native restore owner has consumed all authorization reads.
    /// This retires its physical-generation proof before the known stamp; the
    /// caller must close this engine and construct a fresh final content seal.
    pub(crate) fn take_receipt_authorized_restore_binding(
        &mut self,
    ) -> Result<crate::maintenance::RestoreIntegrityBinding, StorageError> {
        if self.open_mode != OpenMode::OfflineSource
            || !self.write_fenced.load(Ordering::Acquire)
            || self.engine_repaired_at_open
        {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        self.restore_integrity
            .as_ref()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
            .verify()?;
        // The stamp consumes this binding after transaction-current preflight,
        // before the first classified mutation. No unrelated caller retains it.
        self.restore_integrity
            .take()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))
    }

    pub(crate) fn verify_private_restore_integrity(&self) -> Result<(), StorageError> {
        match &self.restore_integrity {
            Some(binding) => binding.verify(),
            None => Ok(()),
        }
    }
}

impl RedbStore {
    pub(crate) fn from_owned_archive_integrity_engine(
        path: &Path,
        mut engine: OwnedEngineOpen,
    ) -> Result<Self, StorageError> {
        engine.check_owned_restore_integrity()?;
        Self::finish_owned_engine_open(
            OpenMode::OfflineFollower,
            path,
            RedbCommitProfile::Hardened,
            None,
            default_changelog_port(),
            None,
            Arc::new(RealJournalMedia),
            engine,
        )
    }

    pub(crate) fn from_owned_private_archive_integrity_engine(
        path: &Path,
        mut engine: OwnedEngineOpen,
        binding: crate::maintenance::PrivateArchiveValidationBinding,
    ) -> Result<Self, StorageError> {
        engine.check_owned_restore_integrity()?;
        Self::finish_owned_engine_open(
            OpenMode::PrivateRestore(Arc::new(binding)),
            path,
            RedbCommitProfile::Hardened,
            None,
            default_changelog_port(),
            None,
            Arc::new(RealJournalMedia),
            engine,
        )
    }

    pub(crate) fn from_owned_archive_source_integrity_engine(
        path: &Path,
        mut engine: OwnedEngineOpen,
    ) -> Result<Self, StorageError> {
        engine.check_owned_restore_integrity()?;
        Self::finish_owned_engine_open(
            OpenMode::OfflineSource,
            path,
            RedbCommitProfile::Hardened,
            None,
            default_changelog_port(),
            None,
            Arc::new(RealJournalMedia),
            engine,
        )
    }

    pub(crate) fn from_owned_archive_follower_engine(
        path: &Path,
        engine: OwnedEngineOpen,
    ) -> Result<Self, StorageError> {
        Self::finish_owned_engine_open(
            OpenMode::Follower,
            path,
            RedbCommitProfile::Hardened,
            None,
            default_changelog_port(),
            None,
            Arc::new(RealJournalMedia),
            engine.into_archive_preparation_engine()?,
        )
    }

    /// Join the same private engine without source preparation or readiness.
    /// This is not a public open mode and grants no publication capability.
    pub(crate) fn from_owned_restore_engine(
        path: &Path,
        engine: OwnedEngineOpen,
        manifest: &riffdb_storage_api::OfflineBackupManifestV1,
    ) -> Result<Self, StorageError> {
        Self::from_owned_restore_engine_with_media(
            path,
            engine,
            manifest,
            Arc::new(RealJournalMedia),
        )
    }

    pub(crate) fn from_owned_restore_engine_with_media(
        path: &Path,
        engine: OwnedEngineOpen,
        manifest: &riffdb_storage_api::OfflineBackupManifestV1,
        journal_media: Arc<dyn JournalMedia>,
    ) -> Result<Self, StorageError> {
        // Derive the existing private-promotion binding from the actual owned
        // engine and immutable manifest, never a supplied authority override.
        let mode = {
            let read = engine.database.begin_read().map_err(transaction_error)?;
            match crate::maintenance::PromotionValidationBinding::for_verified_backup(
                &read, manifest,
            )? {
                Some(binding) => OpenMode::PrivatePromotion(Arc::new(binding)),
                None => OpenMode::OfflineSource,
            }
        };
        Self::finish_owned_engine_open(
            mode,
            path,
            RedbCommitProfile::Hardened,
            None,
            default_changelog_port(),
            None,
            journal_media,
            engine,
        )
    }

    /// The existing source preparation order, without operational admission.
    /// Called before the first validation pin exists; unique native ownership
    /// permits a complete physical pass after all preparation writes finish.
    pub(crate) fn prepare_owned_restore_before_validation(&mut self) -> Result<(), StorageError> {
        if !matches!(
            self.shared.open_mode,
            OpenMode::OfflineSource | OpenMode::PrivatePromotion(_)
        ) || !self.shared.write_fenced.load(Ordering::Acquire)
            || Arc::get_mut(&mut self.shared).is_none()
        {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        if self.shared.open_mode == OpenMode::OfflineSource {
            self.ensure_current_storage_format()?;
            self.recover_durability_journal()?;
        }
        // Private promotion retains the existing no-source-preparation path.
        // Its copied binding cannot authorize operational source machinery.
        let shared = Arc::get_mut(&mut self.shared)
            .ok_or_else(|| storage_error(StorageErrorKind::Unavailable))?;
        // Closed preparation owns this fenced SharedRedb exclusively. A known
        // migration may have cached its exact predecessor for locator reuse;
        // withdraw that internal reader before requiring mutable engine
        // ownership. Escaped roots still retain their actual engine Arc and
        // continue to make the uniqueness check below refuse preparation.
        shared
            .current_read_root
            .get_mut()
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
            .take();
        shared
            .current_read_root_live
            .store(false, Ordering::Release);
        shared
            .restore_integrity
            .as_mut()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
            .check_integrity(
                shared
                    .database
                    .get_mut()
                    .ok_or_else(|| storage_error(StorageErrorKind::Unavailable))?,
            )?;
        if shared.engine_repaired_at_open {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        self.cache_verified_retention_watermark()
    }

    /// One complete predecessor proof, after replay/compatibility/physical
    /// checks. Equal retries preserve it; real watermark writes retire it and
    /// require a fresh physical check and complete retained-chain validation.
    pub(crate) fn prepare_owned_restore_watermark(
        &mut self,
        watermark: Option<u64>,
    ) -> Result<crate::restore_history::CompleteRestoreHistory, StorageError> {
        use crate::restore_history::CompleteRestoreHistory;
        let capture = |shared: &SharedRedb| {
            let read = shared.database.begin_read().map_err(transaction_error)?;
            shared.register_history_resolver(crate::store::read_identity_from_read_transaction(
                &read,
            )?);
            CompleteRestoreHistory::capture_with_resolver(
                &read,
                shared
                    .restore_integrity
                    .as_ref()
                    .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?,
                shared.history_resolver.get().map(std::sync::Arc::as_ref),
            )?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))
        };
        let mut proof = Some(capture(&self.shared)?);
        if let Some(watermark) = watermark.filter(|value| *value != 0) {
            for requested in [Some(watermark), None] {
                let target = match requested {
                    Some(value) => Some(value),
                    None => {
                        crate::backup::restored_retention_watermark_target_for_validated_history(
                            &self.shared.database,
                            proof.as_ref().ok_or_else(|| {
                                storage_error(StorageErrorKind::InvariantViolation)
                            })?,
                            self.shared.restore_integrity.as_ref().ok_or_else(|| {
                                storage_error(StorageErrorKind::InvariantViolation)
                            })?,
                        )?
                    }
                };
                let Some(target) = target else {
                    continue;
                };
                let current = {
                    let read = self
                        .shared
                        .database
                        .begin_read()
                        .map_err(transaction_error)?;
                    crate::retention::load_watermark(&read)?.map(|value| value.watermark_sequence())
                };
                if current == Some(target) {
                    crate::backup::verify_equal_restore_watermark(
                        &self.shared.database,
                        target,
                        proof
                            .as_ref()
                            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?,
                        self.shared
                            .restore_integrity
                            .as_ref()
                            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?,
                    )?;
                } else {
                    drop(proof.take());
                    let shared = Arc::get_mut(&mut self.shared)
                        .ok_or_else(|| storage_error(StorageErrorKind::Unavailable))?;
                    let binding = shared
                        .restore_integrity
                        .as_mut()
                        .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
                    binding.begin_controlled_preparation()?;
                    crate::backup::stamp_retention_watermark_on_database(&shared.database, target)?;
                    binding.check_integrity(
                        shared
                            .database
                            .get_mut()
                            .ok_or_else(|| storage_error(StorageErrorKind::Unavailable))?,
                    )?;
                    proof = Some(capture(shared)?);
                }
            }
        }
        self.cache_verified_retention_watermark()?;
        proof.ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn open_after_format_preflight(
        open_mode: OpenMode,
        path: &Path,
        application_commit_profile: RedbCommitProfile,
        test_controller: Option<RedbTestController>,
        changelog_port: Arc<dyn riffdb_storage_api::ChangelogPublicationPort>,
        initialize_marker_witness: Option<RedbDurableFormatPreflight>,
        engine_backend: Option<Box<dyn redb::StorageBackend>>,
        journal_media: Arc<dyn JournalMedia>,
    ) -> Result<Self, StorageError> {
        Self::open_after_format_preflight_with_repair_policy(
            open_mode,
            path,
            application_commit_profile,
            test_controller,
            changelog_port,
            initialize_marker_witness,
            engine_backend,
            journal_media,
            EngineRepairPolicy::Recover,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn open_after_format_preflight_with_repair_policy(
        open_mode: OpenMode,
        path: &Path,
        application_commit_profile: RedbCommitProfile,
        test_controller: Option<RedbTestController>,
        changelog_port: Arc<dyn riffdb_storage_api::ChangelogPublicationPort>,
        initialize_marker_witness: Option<RedbDurableFormatPreflight>,
        engine_backend: Option<Box<dyn redb::StorageBackend>>,
        journal_media: Arc<dyn JournalMedia>,
        repair_policy: EngineRepairPolicy,
    ) -> Result<Self, StorageError> {
        Self::open_after_format_preflight_with_source_domain(
            open_mode,
            path,
            application_commit_profile,
            test_controller,
            changelog_port,
            initialize_marker_witness,
            engine_backend,
            journal_media,
            repair_policy,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn open_after_format_preflight_with_source_domain(
        open_mode: OpenMode,
        path: &Path,
        application_commit_profile: RedbCommitProfile,
        test_controller: Option<RedbTestController>,
        changelog_port: Arc<dyn riffdb_storage_api::ChangelogPublicationPort>,
        initialize_marker_witness: Option<RedbDurableFormatPreflight>,
        engine_backend: Option<Box<dyn redb::StorageBackend>>,
        journal_media: Arc<dyn JournalMedia>,
        repair_policy: EngineRepairPolicy,
        source_working_domain: Option<crate::source_working_domain::SourceWorkingDomain>,
    ) -> Result<Self, StorageError> {
        Self::open_after_format_preflight_with_source_domain_and_extent_profile(
            open_mode,
            path,
            application_commit_profile,
            crate::journal::JournalExtentProfile::Standard,
            test_controller,
            changelog_port,
            initialize_marker_witness,
            engine_backend,
            journal_media,
            repair_policy,
            source_working_domain,
        )
    }

    /// Opens a primary store with explicit commit, journal extent, cache profile,
    /// and changelog publication port (`ADR-0446` Decision 1).
    pub fn open_with_commit_profile_and_changelog_port_profiles(
        path: impl AsRef<Path>,
        application_commit_profile: RedbCommitProfile,
        extent_profile: crate::journal::JournalExtentProfile,
        cache_profile: crate::RedbCacheProfile,
        changelog_port: Arc<dyn riffdb_storage_api::ChangelogPublicationPort>,
    ) -> Result<Self, StorageError> {
        configured_source_open::open_with_repair_policy_and_profiles(
            path.as_ref(),
            application_commit_profile,
            extent_profile,
            cache_profile,
            None,
            changelog_port,
            None,
            engine_open::EngineRepairPolicy::Recover,
            None,
        )
    }

    /// Configured cache sizing profile of this store (`Standard` or `Compact`).
    #[must_use]
    pub fn cache_profile(&self) -> crate::RedbCacheProfile {
        self.shared.cache_profile
    }

    /// Bytes currently charged in the positive locator cache for this store's scope.
    #[must_use]
    pub fn locator_cache_charged_bytes(&self) -> usize {
        crate::command_locator_read::locator_cache_scope_charged_bytes(
            self.shared.locator_cache_scope,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn open_after_format_preflight_with_source_domain_and_extent_profile(
        open_mode: OpenMode,
        path: &Path,
        application_commit_profile: RedbCommitProfile,
        extent_profile: crate::journal::JournalExtentProfile,
        test_controller: Option<RedbTestController>,
        changelog_port: Arc<dyn riffdb_storage_api::ChangelogPublicationPort>,
        initialize_marker_witness: Option<RedbDurableFormatPreflight>,
        engine_backend: Option<Box<dyn redb::StorageBackend>>,
        journal_media: Arc<dyn JournalMedia>,
        repair_policy: EngineRepairPolicy,
        source_working_domain: Option<crate::source_working_domain::SourceWorkingDomain>,
    ) -> Result<Self, StorageError> {
        Self::open_after_format_preflight_with_source_domain_and_profiles(
            open_mode,
            path,
            application_commit_profile,
            extent_profile,
            crate::RedbCacheProfile::Standard,
            test_controller,
            changelog_port,
            initialize_marker_witness,
            engine_backend,
            journal_media,
            repair_policy,
            source_working_domain,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn open_after_format_preflight_with_source_domain_and_profiles(
        open_mode: OpenMode,
        path: &Path,
        application_commit_profile: RedbCommitProfile,
        extent_profile: crate::journal::JournalExtentProfile,
        cache_profile: crate::RedbCacheProfile,
        test_controller: Option<RedbTestController>,
        changelog_port: Arc<dyn riffdb_storage_api::ChangelogPublicationPort>,
        initialize_marker_witness: Option<RedbDurableFormatPreflight>,
        engine_backend: Option<Box<dyn redb::StorageBackend>>,
        journal_media: Arc<dyn JournalMedia>,
        repair_policy: EngineRepairPolicy,
        source_working_domain: Option<crate::source_working_domain::SourceWorkingDomain>,
    ) -> Result<Self, StorageError> {
        if let Some(witness) = initialize_marker_witness {
            publish_initialized_current_marker_with_media(journal_media.as_ref(), path, witness)
                .map_err(format_preflight_storage_error)?;
        }
        let refuse_repair =
            open_mode.is_private_validation() || repair_policy == EngineRepairPolicy::Refuse;
        let medium = match engine_backend {
            Some(backend) => EngineMedium::Backend(backend),
            None => EngineMedium::File(path),
        };
        let mut engine = OwnedEngineOpen::create(medium, refuse_repair, cache_profile)?;
        engine.source_working_domain = source_working_domain;
        Self::finish_owned_engine_open_with_profiles(
            open_mode,
            path,
            application_commit_profile,
            extent_profile,
            cache_profile,
            test_controller,
            changelog_port,
            initialize_marker_witness,
            journal_media,
            engine,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn open_pinned_file_after_format_preflight_with_extent_profile(
        open_mode: OpenMode,
        path: &Path,
        file: std::fs::File,
        application_commit_profile: RedbCommitProfile,
        extent_profile: crate::journal::JournalExtentProfile,
        changelog_port: Arc<dyn riffdb_storage_api::ChangelogPublicationPort>,
        journal_media: Arc<dyn JournalMedia>,
        repair_policy: EngineRepairPolicy,
    ) -> Result<Self, StorageError> {
        let refuse_repair =
            open_mode.is_private_validation() || repair_policy == EngineRepairPolicy::Refuse;
        let engine = OwnedEngineOpen::create(
            EngineMedium::PinnedFile(file),
            refuse_repair,
            crate::RedbCacheProfile::Standard,
        )?;
        Self::finish_owned_engine_open_with_profiles(
            open_mode,
            path,
            application_commit_profile,
            extent_profile,
            crate::RedbCacheProfile::Standard,
            None,
            changelog_port,
            None,
            journal_media,
            engine,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_owned_engine_open(
        open_mode: OpenMode,
        path: &Path,
        application_commit_profile: RedbCommitProfile,
        test_controller: Option<RedbTestController>,
        changelog_port: Arc<dyn riffdb_storage_api::ChangelogPublicationPort>,
        initialize_marker_witness: Option<RedbDurableFormatPreflight>,
        journal_media: Arc<dyn JournalMedia>,
        engine: OwnedEngineOpen,
    ) -> Result<Self, StorageError> {
        Self::finish_owned_engine_open_with_profiles(
            open_mode,
            path,
            application_commit_profile,
            crate::journal::JournalExtentProfile::Standard,
            crate::RedbCacheProfile::Standard,
            test_controller,
            changelog_port,
            initialize_marker_witness,
            journal_media,
            engine,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_owned_engine_open_with_profiles(
        open_mode: OpenMode,
        path: &Path,
        application_commit_profile: RedbCommitProfile,
        extent_profile: crate::journal::JournalExtentProfile,
        cache_profile: crate::RedbCacheProfile,
        test_controller: Option<RedbTestController>,
        changelog_port: Arc<dyn riffdb_storage_api::ChangelogPublicationPort>,
        initialize_marker_witness: Option<RedbDurableFormatPreflight>,
        journal_media: Arc<dyn JournalMedia>,
        engine: OwnedEngineOpen,
    ) -> Result<Self, StorageError> {
        let OwnedEngineOpen {
            database,
            checkpoint_rewrite,
            evidence,
            repair_observed,
            refuse_repair,
            restore_integrity,
            source_native_file_backend,
            source_working_domain,
        } = engine;
        // Preserve source directory sync, binding/follower admission, resolver
        // registration and every required preparation in their original order.
        if open_mode == OpenMode::Source {
            // redb synchronizes file contents, not first-creation directory
            // publication. Recheck on reopen too: a prior failed sync may have
            // left this otherwise valid file and its CURRENT marker behind.
            journal_media
                .sync_parent_all(path)
                .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        }
        // Source-mode construction cannot reinterpret attached follower state
        // as a writable primary. Refuse before locator installation, journal
        // recovery, or preparation workers. Promotion owns detachment.
        if let OpenMode::PrivateRestore(binding) = &open_mode {
            binding.validate(&database.begin_read().map_err(transaction_error)?)?;
        }
        if let OpenMode::PrivatePromotion(binding) | OpenMode::ReconciledPromotion(binding) =
            &open_mode
        {
            let read = database.begin_read().map_err(transaction_error)?;
            let _resolver = crate::history_stub::HistoryResolver::register_beside(path, &read);
            binding.validate(&read)?;
        }
        // ADR-0399 decision 2: the marker pair matched before this open; the
        // store is served only as catalog V3 with a FreshV3 origin, decided
        // before any logical change.
        crate::native_source_fresh::require_fresh_v3_origin(
            &database.begin_read().map_err(transaction_error)?,
        )?;
        let attached = crate::follower_lifecycle::is_attached(
            &database.begin_read().map_err(transaction_error)?,
        )?;
        if attached != open_mode.is_follower() {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        if matches!(open_mode, OpenMode::Source | OpenMode::OfflineSource) {
            crate::promotion_cutover::require_reconciled_source_open(
                &database.begin_read().map_err(transaction_error)?,
            )?;
        }
        if open_mode.is_follower() {
            if open_mode.is_offline_scrub() {
                follower::validate_offline_scrub_open(&database, path, journal_media.as_ref())?;
            } else {
                follower::validate_open(
                    &database,
                    path,
                    journal_media.as_ref(),
                    application_commit_profile,
                )?;
            }
        }
        let command_segment_preparation =
            crate::command_segment_preparation::CommandSegmentPreparationPool::new(
                if open_mode.is_private_validation() { 0 } else {
                    crate::command_segment_preparation::CommandSegmentPreparationPool::production_worker_count()
                },
            )
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        let extent_roots = RootTracking::new();
        let primary_cache_bytes = cache_profile.primary_redb_cache_bytes();
        let store = Self {
            shared: Arc::new(SharedRedb {
                extent_roots,
                locator_cache_scope: crate::command_locator_read::next_cache_scope_with_profile(
                    cache_profile,
                ),
                extent_scrubs: std::sync::atomic::AtomicUsize::new(0),
                extent_cursor: Mutex::new(crate::store::extent_reclamation::Cursor::default()),
                derived_source_pins: Arc::default(),
                open_mode: open_mode.clone(),
                follower_namespace: Mutex::new(None),
                database: match source_working_domain {
                    Some(domain) => {
                        EngineOwner::try_new_configured(database, primary_cache_bytes, domain)?
                    }
                    None => EngineOwner::try_new(database, primary_cache_bytes)?,
                },
                checkpoint_rewrite,
                evidence,
                restore_integrity,
                source_native_file_backend,
                outbox_stage_census: crate::outbox_stage_census::Census::default(),
                derived: std::sync::OnceLock::new(),
                empty_derived: std::sync::OnceLock::new(),
                derived_open: std::sync::Mutex::new(()),
                derived_in_memory: false,
                derived_absent: AtomicBool::new(false),
                derived_binding_written: AtomicBool::new(false),
                source_pins: crate::source_pins::SourcePins::new(),
                retention_rollover_demand: AtomicU64::new(0),
                module_version_cache: Mutex::new(
                    crate::administration::ModuleVersionCache::default(),
                ),
                path: path.to_path_buf(),
                journal_media,
                application_commit_profile,
                saga_journal_reader_fenced: AtomicBool::new(false),
                extent_profile,
                cache_profile,
                mutation_gate: ExclusiveGate::default(),
                write_fenced: AtomicBool::new(open_mode.is_private_validation()),
                write_fenced_for_capacity: AtomicBool::new(false),
                cutover_seal: std::sync::atomic::AtomicU8::new(crate::store::CUTOVER_SEAL_OPEN),
                engine_repaired_at_open: repair_observed.load(Ordering::Acquire)
                    | initialize_marker_witness.is_some()
                    | (!refuse_repair && take_engine_repaired_by_prior_open(path)),
                engine_initialized_at_open: initialize_marker_witness.is_some(),
                bounded_startup: AtomicBool::new(false),
                durable_commit_epoch: AtomicU64::new(0),
                source_continuation_epoch: AtomicU64::new(0),
                source_control_owner: Mutex::new(std::sync::Weak::new()),
                hold_advance_offers: crate::store::HoldAdvanceOffers::default(),
                durable_root_publication: AtomicU64::new(0),
                durable_root_publication_wait: Mutex::new(()),
                durable_root_publication_changed: Condvar::new(),
                durable_read_frontier: RwLock::new(None),
                current_read_root: RwLock::new(None),
                current_read_root_live: AtomicBool::new(false),
                composite_publication: RwLock::new(None),
                entity_mutation_tracker:
                    crate::entity_mutation_tracker::EntityMutationTracker::default(),
                private_composite_frontier: Mutex::new(None),
                publication_queue: Mutex::new(PublicationQueue::default()),
                next_publication_ticket: AtomicU64::new(1),
                journal_runtime: Mutex::new(None),
                idle_journal_lane: Mutex::new(None),
                journal_checkpoint: Mutex::new(None),
                journal_spare: Arc::new(Mutex::new(())),
                journal_progress: Arc::new(std::sync::atomic::AtomicU32::new(0)),
                journal_spare_ready: Arc::new(AtomicBool::new(false)),
                journal_sealer: Mutex::new(None),
                history_resolver: std::sync::OnceLock::new(),
                snapshot_history_resolver: std::sync::OnceLock::new(),
                command_segment_preparation,
                test_controller,
                startup_validation_clean: AtomicBool::new(false),
                checkpoint_write_failures: AtomicU64::new(0),
                checkpoint_ignored: [(); 10].map(|()| AtomicU64::new(0)),
                clean_close_write_failures: AtomicU64::new(0),
                clean_close_declined: [(); 8].map(|()| AtomicU64::new(0)),
                outbox_delivering_proven_absent: AtomicBool::new(false),
                retention_watermark: AtomicU64::new(0),
                journal_checkpoints_finished: std::sync::Mutex::new(0),
                journal_checkpoint_finished: std::sync::Condvar::new(),
                terminal_execution_failure_rows: AtomicU64::new(0),
                checkpoint_count_rows_walked: AtomicU64::new(0),
                deferred_rows: crate::deferred_rows::DeferredRows::default(),
                changelog_port,
            }),
        };
        // History stubs (ADR-0263 Amendment 3) must resolve for every open-time
        // reader, so an initialized database registers its extents first.
        {
            let transaction = store
                .shared
                .database
                .begin_read()
                .map_err(transaction_error)?;
            // Layout classification itself reads history, so the identity is
            // read directly; an empty or unreadable one is left to the checks below.
            if let Ok(database_id) = read_identity_from_read_transaction(&transaction) {
                store.shared.register_history_resolver(database_id);
            }
        }
        if open_mode.is_source() {
            store.ensure_current_storage_format()?;
            store.recover_durability_journal()?;
        }
        store.cache_verified_retention_watermark()?;
        // ADR-0420 Amendments 5 and 6: rows past the fold watermark.
        store.shared.open_deferred_rows()?;
        // ADR-0392 D9: validate or discard `<db>.derived` against `(database_id,
        // history_incarnation)`, application head, and retention watermark before
        // any operational reader or worker touches the sidecar.
        if open_mode.is_source() && !store.shared.derived_in_memory {
            crate::derived::binding::validate_or_discard_sidecar_on_open(
                path,
                &store.shared.database,
                store.shared.retention_watermark.load(Ordering::Acquire),
            )?;
        }
        Ok(store)
    }
}
