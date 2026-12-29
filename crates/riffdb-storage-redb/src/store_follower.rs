//! Separate follower construction and the sole frame-transaction owner.
//! No application, administration, journal, or maintenance writer is released.

#[path = "store_follower_journal.rs"]
pub(super) mod journal;
#[path = "store_follower_projection.rs"]
mod projection;
pub use projection::RedbFollowerProjectionPorts;
#[path = "store_follower_recovery.rs"]
mod recovery;
pub use recovery::{RedbFollowerProjectionRecovery, RedbFollowerRecoveryCatalogSession};

use super::*;
use crate::changelog_v3_activation::{HISTORY, SOURCE_HOLDS};
use crate::changelog_v3_write::{apply_mutation, check_predecessor, table_inventory, value_error};
use riffdb_storage_api::{
    AuthoritativeNamespaceV1 as N, ChangelogAttributionV3, ChangelogFrameV3,
    ChangelogHistoryPointV3, ChangelogHistoryStateV3, ReplicationFollowerStateV3,
    StartupValidationInputs, StructuralEvidenceOpen,
    proto_codec::{
        decode_replication_follower_state_v3, encode_changelog_history_state_v3,
        encode_changelog_transaction_allocator_v3, encode_leadership_epoch_v1,
        encode_replication_follower_state_v3,
    },
};

/// Dormant follower open: only the unchanged structural validation session can
/// be started. There is no conversion into a source store or write-port bundle.
pub struct RedbFollowerStore(pub(super) RedbStore);

impl RedbFollowerStore {
    /// Uses the unchanged follower evidence driver with cooperative cancellation
    /// between evidence reads. Cancellation cannot produce a startup proof.
    pub fn begin_structural_evidence_cancellable(
        self,
        inputs: StartupValidationInputs,
        cancellation: Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<crate::RedbStructuralEvidenceSession, StorageError> {
        if cancellation.load(Ordering::Acquire) {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        let mut session = self.0.begin_structural_evidence(inputs)?;
        session.set_cancellation(cancellation);
        Ok(session)
    }

    pub(crate) fn begin_offline_bootstrap_scrub(
        self,
        inputs: StartupValidationInputs,
    ) -> Result<crate::RedbStructuralEvidenceSession, StorageError> {
        crate::startup::begin_follower_bootstrap_scrub(self.0, inputs)
    }

    /// Opens an already attached follower whose marker pair is exactly this
    /// release's (`ADR-0399` decision 2); every other store is the typed
    /// unsupported-format refusal and no marker is advanced. Creation and
    /// offline staged bootstrap have separate owners; this never initializes
    /// or repairs missing replication metadata, replays a source journal, or
    /// promotes. Uses the production `Standard` commit and extent profiles.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        Self::open_with_profile_and_extent_profile(
            path,
            RedbCommitProfile::Standard,
            crate::journal::JournalExtentProfile::Standard,
        )
    }

    /// Reads the drained follower's exact history roots, attached follower
    /// state, and optional capability / online-migration prepare row after
    /// materializing any unmaterialized Standard follower journal. Grants no
    /// serving or promotion authority: promotion cutover and reconciliation
    /// still perform complete structural and catalog validation before
    /// activating a primary.
    pub fn read_drained_promotion_state(
        path: &Path,
        commit_profile: RedbCommitProfile,
        extent_profile: crate::journal::JournalExtentProfile,
        capability: Option<riffdb_types::CapabilityId>,
        dropped_cutover_op: Option<riffdb_types::ContractMigrationOperationId>,
    ) -> Result<
        (
            ChangelogHistoryStateV3,
            ReplicationFollowerStateV3,
            Option<riffdb_storage_api::StoredCapabilityRecordV1>,
            Option<riffdb_types::ContractBundleHash>,
        ),
        StorageError,
    > {
        use riffdb_storage_api::CapabilityReader as _;
        Self::materialize_journal_if_present(path)?;
        let store =
            Self::open_with_profile_and_extent_profile(path, commit_profile, extent_profile)?;
        let read = store
            .0
            .shared
            .database
            .begin_read()
            .map_err(transaction_error)?;
        let history = crate::changelog_v3_roots::read_checkpoint_roots(&read)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        let state = {
            let meta = read.open_table(META).map_err(table_error)?;
            let state_key = N::ReplicationFollowerState
                .metadata_key()
                .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
            let bytes = meta
                .get(state_key)
                .map_err(precommit_storage_error)?
                .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
            *decode_replication_follower_state_v3(bytes.value())
                .map_err(crate::error::codec_error)?
                .value()
        };
        if !matches!(
            state.attached_state(),
            Some((lineage, applied, _)) if lineage == history.lineage() && applied == history.tail()
        ) {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        let candidate_hash = if let Some(operation_id) = dropped_cutover_op {
            match read.open_table(crate::layout::CONTRACT_MIGRATION_JOURNAL) {
                Ok(table) => {
                    let key = crate::keys::encode_online_migration_sync_key(operation_id);
                    match table
                        .get(key.as_slice())
                        .map_err(crate::error::precommit_storage_error)?
                    {
                        Some(guard) => {
                            match riffdb_storage_api::OnlineMigrationReplicationEventV1::decode_canonical(
                                guard.value(),
                            )
                            .map_err(|_| storage_error(StorageErrorKind::CorruptData))?
                            {
                                riffdb_storage_api::OnlineMigrationReplicationEventV1::Prepare(
                                    prepare,
                                ) => Some(prepare.artifacts().candidate()),
                                _ => None,
                            }
                        }
                        None => None,
                    }
                }
                Err(redb::TableError::TableDoesNotExist(_)) => None,
                Err(err) => return Err(table_error(err)),
            }
        } else {
            None
        };
        let current = if let Some(capability_id) = capability {
            let snapshot = crate::owned_snapshot::RedbOwnedSnapshot::from_read_access(
                RedbReadAccess::Durable(crate::checkpoint_root::CheckpointRootOwner::new(
                    crate::checkpoint_root::CheckpointRoot::new(read, 0)?,
                )),
            );
            snapshot.read_capability(capability_id)?
        } else {
            drop(read);
            None
        };
        drop(store);
        Ok((history, state, current, candidate_hash))
    }

    /// Opens an already attached follower with an explicit commit profile and
    /// the standard journal extent profile.
    pub fn open_with_commit_profile(
        path: impl AsRef<Path>,
        commit_profile: RedbCommitProfile,
    ) -> Result<Self, StorageError> {
        Self::open_with_profile_and_extent_profile(
            path,
            commit_profile,
            crate::journal::JournalExtentProfile::Standard,
        )
    }

    /// Opens an already attached follower with explicit commit and journal
    /// extent profiles (`ADR-0422` decision 1 and decision 2).
    pub fn open_with_profile_and_extent_profile(
        path: impl AsRef<Path>,
        commit_profile: RedbCommitProfile,
        extent_profile: crate::journal::JournalExtentProfile,
    ) -> Result<Self, StorageError> {
        Self::open_with_profiles(
            path,
            commit_profile,
            extent_profile,
            crate::RedbCacheProfile::Standard,
        )
    }

    /// Opens an already attached follower with explicit commit, journal extent,
    /// and cache sizing profiles (`ADR-0446` Decision 1).
    pub fn open_with_profiles(
        path: impl AsRef<Path>,
        commit_profile: RedbCommitProfile,
        extent_profile: crate::journal::JournalExtentProfile,
        cache_profile: crate::RedbCacheProfile,
    ) -> Result<Self, StorageError> {
        let path = path.as_ref();
        crate::complete_interrupted_follower_online_migration_cutover_if_needed(path)?;
        let preflight =
            preflight_durable_format_path(path).map_err(format_preflight_storage_error)?;
        if preflight != RedbDurableFormatPreflight::OpenCurrent {
            return Err(StorageError::incompatible_format(
                riffdb_storage_api::FormatRemedy::CreateNewDatabase,
                riffdb_storage_api::FormatRefusalCause::EarlierRelease,
            ));
        }
        let (namespace, backend) = crate::maintenance::FollowerNamespace::open_with_backend(path)?;
        Self::open_with_namespace_and_backend(
            path,
            namespace,
            backend,
            commit_profile,
            extent_profile,
            cache_profile,
            engine_open::EngineRepairPolicy::Recover,
        )
    }

    /// Closed first-party archive preparation; no recovering open may precede
    /// complete private validation or make a repaired copy publication input.
    pub(crate) fn open_private_archive(path: &Path) -> Result<Self, StorageError> {
        if preflight_durable_format_path(path).map_err(format_preflight_storage_error)?
            != RedbDurableFormatPreflight::OpenCurrent
        {
            return Err(storage_error(StorageErrorKind::IncompatibleFormat));
        }
        let namespace = crate::maintenance::FollowerNamespace::open(path)?;
        Self::open_with_namespace(
            path,
            namespace,
            RedbCommitProfile::Hardened,
            crate::journal::JournalExtentProfile::Standard,
            engine_open::EngineRepairPolicy::Refuse,
        )
    }

    pub(crate) fn from_owned_archive_preparation(
        path: &Path,
        backend: crate::maintenance::RestoreEngineBackend,
    ) -> Result<Self, StorageError> {
        if preflight_durable_format_path(path).map_err(format_preflight_storage_error)?
            != RedbDurableFormatPreflight::OpenCurrent
        {
            return Err(storage_error(StorageErrorKind::IncompatibleFormat));
        }
        let namespace = crate::maintenance::FollowerNamespace::open(path)?;
        let engine = OwnedEngineOpen::from_private_restore_backend(backend)?;
        let store = RedbStore::from_owned_archive_follower_engine(path, engine)?;
        Self::finish_with_namespace(store, namespace)
    }

    #[cfg(test)]
    pub(crate) fn open_with_failed_namespace_sync(path: &Path) -> Result<Self, StorageError> {
        let mut namespace = crate::maintenance::FollowerNamespace::open(path)?;
        namespace.fail_directory_sync();
        Self::open_with_namespace(
            path,
            namespace,
            RedbCommitProfile::Standard,
            crate::journal::JournalExtentProfile::Standard,
            engine_open::EngineRepairPolicy::Recover,
        )
    }

    fn open_with_namespace(
        path: &Path,
        namespace: crate::maintenance::FollowerNamespace,
        commit_profile: RedbCommitProfile,
        extent_profile: crate::journal::JournalExtentProfile,
        repair_policy: engine_open::EngineRepairPolicy,
    ) -> Result<Self, StorageError> {
        let backend = namespace.backend()?;
        Self::open_with_namespace_and_backend(
            path,
            namespace,
            backend,
            commit_profile,
            extent_profile,
            crate::RedbCacheProfile::Standard,
            repair_policy,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn open_with_namespace_and_backend(
        path: &Path,
        namespace: crate::maintenance::FollowerNamespace,
        backend: redb::backends::FileBackend,
        commit_profile: RedbCommitProfile,
        extent_profile: crate::journal::JournalExtentProfile,
        cache_profile: crate::RedbCacheProfile,
        repair_policy: engine_open::EngineRepairPolicy,
    ) -> Result<Self, StorageError> {
        let store = RedbStore::open_after_format_preflight_with_source_domain_and_profiles(
            OpenMode::Follower,
            path,
            commit_profile,
            extent_profile,
            cache_profile,
            None,
            default_changelog_port(),
            None,
            Some(Box::new(backend)),
            Arc::new(RealJournalMedia),
            repair_policy,
            None,
        )?;
        Self::finish_with_namespace(store, namespace)
    }

    fn finish_with_namespace(
        store: RedbStore,
        mut namespace: crate::maintenance::FollowerNamespace,
    ) -> Result<Self, StorageError> {
        // The actual engine lock remains held during both syncs. A publisher's
        // lost/failed final sync can never be mistaken for a durable pathname.
        namespace.synchronize()?;
        if store.shared.open_mode == OpenMode::Follower
            && store.shared.application_commit_profile == RedbCommitProfile::Standard
        {
            journal::recover_follower_durability_journal(&store.shared)?;
            store.cache_verified_retention_watermark()?;
            store.shared.open_deferred_rows()?;
        }
        // ADR-0392 D9/D10: validate or discard the follower's `<db>.derived`
        // sidecar after journal recovery and watermark verification.
        if store.shared.open_mode == OpenMode::Follower && !store.shared.derived_in_memory {
            crate::derived::binding::validate_or_discard_sidecar_on_open(
                &store.shared.path,
                &store.shared.database,
                store.shared.retention_watermark.load(Ordering::Acquire),
            )?;
        }
        *store
            .shared
            .follower_namespace
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))? = Some(namespace);
        Ok(Self(store))
    }

    pub(crate) fn materialize_journal_if_present(path: &Path) -> Result<(), StorageError> {
        journal::materialize_follower_journal_if_present(path)
    }

    pub(crate) fn advance_journal_anchor_after_promotion(
        path: &Path,
        promoted: ChangelogHistoryStateV3,
    ) -> Result<(), StorageError> {
        journal::advance_follower_journal_anchor_after_promotion(path, promoted)
    }

    pub(crate) fn reanchor_journal_after_crossing(
        path: &Path,
        anchor: ChangelogHistoryStateV3,
        extent_profile: Option<crate::journal::JournalExtentProfile>,
    ) -> Result<(), StorageError> {
        journal::reanchor_follower_journal_after_crossing(path, anchor, extent_profile)
    }

    pub(crate) fn verify_journal_empty_at_frontier(
        path: &Path,
        history: ChangelogHistoryStateV3,
    ) -> Result<(), StorageError> {
        journal::verify_journal_empty_at_frontier(path, history)
    }

    pub(crate) fn reconcile_journal_empty_at_or_before_frontier(
        path: &Path,
        history: ChangelogHistoryStateV3,
    ) -> Result<(), StorageError> {
        journal::reconcile_journal_empty_at_or_before_frontier(path, history)
    }

    pub(crate) fn journal_tail_history_from_disk(
        path: &Path,
        redb_history: ChangelogHistoryStateV3,
    ) -> Result<ChangelogHistoryStateV3, StorageError> {
        journal::journal_tail_history_from_disk(path, redb_history)
    }
}

impl StructuralEvidenceOpen for RedbFollowerStore {
    type Session = crate::RedbStructuralEvidenceSession;

    fn begin_structural_evidence(
        self,
        inputs: StartupValidationInputs,
    ) -> Result<Self::Session, StorageError> {
        self.0.begin_structural_evidence(inputs)
    }
}

pub(crate) fn validate_open(
    database: &impl ReadableDatabase,
    path: &Path,
    media: &dyn JournalMedia,
    commit_profile: RedbCommitProfile,
) -> Result<(), StorageError> {
    validate_open_inner(database, path, media, false, commit_profile)
}

pub(crate) fn validate_offline_scrub_open(
    database: &impl ReadableDatabase,
    path: &Path,
    media: &dyn JournalMedia,
) -> Result<(), StorageError> {
    validate_open_inner(database, path, media, true, RedbCommitProfile::Hardened)
}

fn validate_open_inner(
    database: &impl ReadableDatabase,
    path: &Path,
    media: &dyn JournalMedia,
    offline_scrub: bool,
    commit_profile: RedbCommitProfile,
) -> Result<(), StorageError> {
    let read = database.begin_read().map_err(transaction_error)?;
    // The physical schema is shared; source-only populations are not.
    if !read
        .open_table(HISTORY)
        .map_err(table_error)?
        .is_empty()
        .map_err(precommit_storage_error)?
        || !read
            .open_table(SOURCE_HOLDS)
            .map_err(table_error)?
            .is_empty()
            .map_err(precommit_storage_error)?
    {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    let history = crate::changelog_v3_roots::read_checkpoint_roots(&read)?
        .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
    if !crate::follower_lifecycle::preserve_attached_lifecycle(
        &read,
        history.lineage().database_id(),
        history.lineage().history_incarnation(),
    )? {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    // Under Hardened (and private archive validation), followers keep no
    // journal. Under Standard, follower journal sidecars carrying
    // `ReceivedReceipts` frames are recovered immediately after open
    // (ADR-0422 decisions 1 and 6), where any source journal frame is refused.
    // Offline integrity scrubs (`OfflineFollower`) permit an empty anchored
    // Standard follower extent and refuse any unmaterialized or source journal.
    if offline_scrub {
        journal::verify_journal_empty_at_frontier_with_media(media, path, history)?;
    } else if commit_profile == RedbCommitProfile::Hardened {
        for journal in [
            crate::journal::journal_path(path),
            crate::journal::checkpoint_journal_path(path),
            crate::journal::spare_journal_path(path),
        ] {
            if media
                .try_exists(&journal)
                .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
            {
                return Err(storage_error(StorageErrorKind::CorruptData));
            }
        }
    }
    Ok(())
}

impl RedbDormantPorts {
    /// Server composition must first match its separate catalog-owned proof.
    /// Consumes the dormant bundle and releases exactly one non-cloneable
    /// follower applier, never source command or maintenance ports.
    pub fn into_follower_after_catalog_validation(
        self,
    ) -> Result<RedbFollowerApplier, StorageError> {
        self.into_follower_after_catalog_validation_cancellable(
            &std::sync::atomic::AtomicBool::new(false),
        )
    }

    /// Hands the validated follower to its sole applier; no population work
    /// precedes it. The separate catalog proof remains a prerequisite owned by
    /// composition.
    pub fn into_follower_after_catalog_validation_cancellable(
        self,
        cancellation: &std::sync::atomic::AtomicBool,
    ) -> Result<RedbFollowerApplier, StorageError> {
        if cancellation.load(Ordering::Acquire) {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        if self.shared.open_mode != OpenMode::Follower
            || (!self.shared.startup_validation_clean()
                && !self.shared.bounded_startup.load(Ordering::Acquire))
        {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        // Command locators are durable rows read through each view (ADR-0420
        // decision 9): the applier needs no startup directory. Outbox
        // membership is built lazily on its first use.
        RedbFollowerApplier::from_validated_shared(self.shared)
    }
}

/// Sole, move-only follower writer. Under `Standard` (`ADR-0422`), one batch
/// of complete received frames is checked against the composite view and synced
/// in the follower's journal, then materialized into redb by in-place
/// checkpoints. Under `Hardened` (`ADR-0415`), one batch is one immediate redb
/// transaction. Any failure aborts the whole batch and fuses this handle.
pub struct RedbFollowerApplier {
    pub(super) shared: Arc<SharedRedb>,
    journal: Option<journal::FollowerJournalRuntime>,
    prior_frame_hash: [u8; 32],
    last_frame_hash: Option<[u8; 32]>,
    failed: bool,
}

impl RedbFollowerApplier {
    #[cfg(test)]
    pub(crate) fn from_isolated_test_store(store: RedbFollowerStore) -> Result<Self, StorageError> {
        Self::from_validated_shared(store.0.shared)
    }

    #[cfg(test)]
    pub(crate) fn local_commit_epoch_for_test(&self) -> u64 {
        self.shared.durable_commit_epoch()
    }

    /// Reclaims only the configured receiver's completed bootstrap scratch.
    /// The receiver calls this after authenticated attachment succeeds. Live
    /// database and marker descriptors remain pinned under the engine owner;
    /// cleanup unlinks scratch names without opening or mutating that engine.
    pub fn retire_bootstrap_scratch(
        &mut self,
        repository: &crate::RedbBootstrapReceiverRepository,
    ) -> Result<(), StorageError> {
        let history = self.journal_tail_history()?;
        let mut namespace = self
            .shared
            .follower_namespace
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        repository.retire_attached(
            history,
            namespace
                .as_mut()
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?,
        )
    }

    /// Pins an MVCC read snapshot of the follower store at its current
    /// materialized redb root so a parallel online contract migration stage
    /// can be materialized asynchronously off the replication apply thread.
    pub fn capture_online_migration_snapshot(
        &self,
    ) -> Result<crate::FollowerMigrationSnapshotHandle, StorageError> {
        self.ensure_live()?;
        let read_tx = self
            .shared
            .database
            .begin_read()
            .map_err(transaction_error)?;
        Ok(crate::FollowerMigrationSnapshotHandle::new(
            self.database_path().to_path_buf(),
            Arc::clone(&self.shared),
            read_tx,
        ))
    }

    /// Reads any persisted `OnlineMigrationPrepareV1` sync record for `operation_id`
    /// so a follower restarted between `Prepare` and `Cutover` can reconstruct its
    /// stage on cutover (`MIG-023`, `ADR-0353`).
    pub fn read_online_migration_prepare_sync(
        &self,
        operation_id: riffdb_types::ContractMigrationOperationId,
    ) -> Result<Option<riffdb_storage_api::OnlineMigrationPrepareV1>, StorageError> {
        let read = self
            .shared
            .database
            .begin_read()
            .map_err(transaction_error)?;
        let table = match read.open_table(crate::layout::CONTRACT_MIGRATION_JOURNAL) {
            Ok(table) => table,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
            Err(err) => return Err(crate::error::table_error(err)),
        };
        let key = crate::keys::encode_online_migration_sync_key(operation_id);
        let Some(guard) = table
            .get(key.as_slice())
            .map_err(crate::error::precommit_storage_error)?
        else {
            return Ok(None);
        };
        match riffdb_storage_api::OnlineMigrationReplicationEventV1::decode_canonical(guard.value())
            .map_err(|_| storage_error(StorageErrorKind::CorruptData))?
        {
            riffdb_storage_api::OnlineMigrationReplicationEventV1::Prepare(prepare) => {
                Ok(Some(prepare))
            }
            _ => Ok(None),
        }
    }

    /// Reads all active `OnlineMigrationPrepareV1` sync records currently
    /// persisted in `CONTRACT_MIGRATION_JOURNAL` so follower startup can sweep
    /// orphaned stages and resume bounded incremental backfill after restart (F-48).
    pub fn read_active_online_migration_prepares_sync(
        &self,
    ) -> Result<Vec<riffdb_storage_api::OnlineMigrationPrepareV1>, StorageError> {
        let read = self
            .shared
            .database
            .begin_read()
            .map_err(transaction_error)?;
        let table = match read.open_table(crate::layout::CONTRACT_MIGRATION_JOURNAL) {
            Ok(table) => table,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
            Err(err) => return Err(crate::error::table_error(err)),
        };
        let mut prepares = Vec::new();
        for entry in table
            .iter()
            .map_err(crate::error::precommit_storage_error)?
        {
            let (key, value) = entry.map_err(crate::error::precommit_storage_error)?;
            if !crate::keys::is_online_migration_sync_key(key.value()) {
                continue;
            }
            if let riffdb_storage_api::OnlineMigrationReplicationEventV1::Prepare(prepare) =
                riffdb_storage_api::OnlineMigrationReplicationEventV1::decode_canonical(
                    value.value(),
                )
                .map_err(|_| storage_error(StorageErrorKind::CorruptData))?
            {
                prepares.push(prepare);
            }
        }
        Ok(prepares)
    }

    /// Returns whether any offline V1 `CONTRACT_MIGRATION_JOURNAL` row is still
    /// in an intermediate step (`step != Complete`). While true, a follower has
    /// applied one or more `ContractMigrationBatch` frames ahead of
    /// `ContractMigrationCutover` and must defer read-view publication and
    /// projection replay until the cutover completes the journal (`ADR-0380`
    /// decision 20, `MIG-023`).
    pub fn has_incomplete_offline_migration_journal(&self) -> Result<bool, StorageError> {
        self.ensure_live()?;
        let read = self
            .shared
            .database
            .begin_read()
            .map_err(transaction_error)?;
        let table = match read.open_table(crate::layout::CONTRACT_MIGRATION_JOURNAL) {
            Ok(table) => table,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(false),
            Err(err) => return Err(crate::error::table_error(err)),
        };
        for entry in table
            .iter()
            .map_err(crate::error::precommit_storage_error)?
        {
            let (key, value) = entry.map_err(crate::error::precommit_storage_error)?;
            let raw_key = key.value();
            if crate::keys::is_online_migration_sync_key(raw_key)
                || crate::keys::is_contract_migration_journal_v2_key(raw_key)
            {
                continue;
            }
            let decoded = riffdb_storage_api::proto_codec::decode_contract_migration_journal_v1(
                value.value(),
            )
            .map_err(crate::error::codec_error)?;
            if decoded.value().step()
                != riffdb_storage_api::ContractMigrationJournalStepV1::Complete
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(super) fn from_validated_shared(shared: Arc<SharedRedb>) -> Result<Self, StorageError> {
        if shared.open_mode != OpenMode::Follower {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let read = shared.database.begin_read().map_err(transaction_error)?;
        let history = crate::changelog_v3_roots::read_checkpoint_roots(&read)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        crate::follower_lifecycle::preserve_attached_lifecycle(
            &read,
            history.lineage().database_id(),
            history.lineage().history_incarnation(),
        )?;
        drop(read);
        let journal = if shared.application_commit_profile == RedbCommitProfile::Standard {
            Some(journal::FollowerJournalRuntime::open(
                Arc::clone(&shared),
                history,
            )?)
        } else {
            None
        };
        Ok(Self {
            shared,
            journal,
            prior_frame_hash: history.tail().history_hash(),
            last_frame_hash: None,
            failed: false,
        })
    }

    /// ADR-0422 decision 4: synced journal tail position (or materialized redb
    /// position under `Hardened`). Acknowledgements, frontier reports, resume
    /// handshakes, vote-mapped frozen frontiers, and bootstrap fences read only
    /// this point.
    pub fn journal_tail_position(&self) -> Result<ChangelogHistoryPointV3, StorageError> {
        Ok(self.journal_tail_history()?.tail())
    }

    /// ADR-0422 decision 4: materialized redb position. Follower reads, causal
    /// waits (`REP-004`), projection replay, and read-view publication read
    /// only this point.
    pub fn materialized_position(&self) -> Result<ChangelogHistoryPointV3, StorageError> {
        Ok(self.materialized_history()?.tail())
    }

    pub(crate) fn verify_database_file(&self, file: &std::fs::File) -> Result<(), StorageError> {
        self.ensure_live()?;
        self.shared
            .follower_namespace
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
            .as_mut()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
            .verify_database_file(file)
    }

    /// ADR-0422 decision 4: exact lineage and synced journal tail history roots.
    pub fn journal_tail_history(&self) -> Result<ChangelogHistoryStateV3, StorageError> {
        self.ensure_live()?;
        if let Some(ref journal) = self.journal {
            return journal.journal_tail_history();
        }
        self.read_redb_history()
    }

    /// ADR-0422 decision 4: exact lineage and materialized redb history roots.
    pub fn materialized_history(&self) -> Result<ChangelogHistoryStateV3, StorageError> {
        self.ensure_live()?;
        if let Some(ref journal) = self.journal {
            return journal.materialized_history();
        }
        self.read_redb_history()
    }

    /// Registers a wakeup callback invoked whenever an in-place follower
    /// checkpoint commits to redb.
    pub fn set_materialized_waker(&self, waker: Arc<dyn Fn() + Send + Sync>) {
        if let Some(ref journal) = self.journal {
            journal.set_materialized_waker(waker);
        }
    }

    /// Monotonic version counter that advances on each materialization into redb.
    pub fn materialized_version(&self) -> u64 {
        if let Some(ref journal) = self.journal {
            journal.materialized_version()
        } else {
            self.shared.durable_commit_epoch()
        }
    }

    /// Blocks up to `timeout` waiting for `materialized_version()` to advance
    /// past `since`.
    pub fn wait_materialized_change(&self, since: u64, timeout: std::time::Duration) -> u64 {
        if let Some(ref journal) = self.journal {
            journal.wait_materialized_change(since, timeout)
        } else {
            self.shared.durable_commit_epoch()
        }
    }

    /// Configured commit profile of this follower applier (`Standard` or `Hardened`).
    #[must_use]
    pub fn commit_profile(&self) -> RedbCommitProfile {
        self.shared.application_commit_profile
    }

    /// Configured journal extent profile of this follower applier (`Standard` or `Compact`).
    #[must_use]
    pub fn extent_profile(&self) -> crate::journal::JournalExtentProfile {
        self.shared.extent_profile
    }

    /// Configured cache sizing profile of this follower applier (`Standard` or `Compact`).
    #[must_use]
    pub fn cache_profile(&self) -> crate::RedbCacheProfile {
        self.shared.cache_profile
    }

    /// Maximum logical journal frame size admitted under this follower's profile,
    /// or `None` under `Hardened` (which keeps no journal).
    #[must_use]
    pub fn journal_max_frame_bytes(&self) -> Option<usize> {
        self.journal
            .as_ref()
            .map(|_| self.shared.extent_profile.max_frame_bytes())
    }

    /// Blocks until every frame synced in the follower's journal has been
    /// materialized into redb (`ADR-0422` decisions 7 and 8). No-op on Hardened.
    pub fn drain_journal(&mut self) -> Result<ChangelogHistoryStateV3, StorageError> {
        self.ensure_live()?;
        if let Some(ref mut journal) = self.journal {
            journal.drain_journal()
        } else {
            self.read_redb_history()
        }
    }

    /// Drains any pending follower journal frames, shuts down the asynchronous
    /// follower journal runtime, and removes empty follower journal sidecars so
    /// private offline archive replay materializes every frame synchronously
    /// into redb with no leftover sidecars.
    pub(crate) fn disable_journal_for_synchronous_replay(&mut self) -> Result<(), StorageError> {
        self.ensure_live()?;
        let Some(mut journal) = self.journal.take() else {
            return Ok(());
        };
        journal.drain_journal()?;
        drop(journal);
        let media = self.shared.journal_media.as_ref();
        for sidecar in [
            crate::journal::journal_path(&self.shared.path),
            crate::journal::checkpoint_journal_path(&self.shared.path),
            crate::journal::spare_journal_path(&self.shared.path),
            crate::journal::sealing_journal_path(&self.shared.path),
        ] {
            if media
                .try_exists(&sidecar)
                .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
            {
                media
                    .remove_file(&sidecar)
                    .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
            }
        }
        media
            .sync_parent_all(&self.shared.path)
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        Ok(())
    }

    fn read_redb_history(&self) -> Result<ChangelogHistoryStateV3, StorageError> {
        let read = self
            .shared
            .database
            .begin_read()
            .map_err(transaction_error)?;
        let history = crate::changelog_v3_roots::read_checkpoint_roots(&read)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        crate::follower_lifecycle::preserve_attached_lifecycle(
            &read,
            history.lineage().database_id(),
            history.lineage().history_incarnation(),
        )?;
        Ok(history)
    }

    /// Starts a new frame chain at the exact durable journal tail position used
    /// in the next authenticated source handshake. No local receipt is allocated.
    pub fn resume_stream(&mut self) -> Result<ChangelogHistoryPointV3, StorageError> {
        let position = self.journal_tail_position()?;
        self.prior_frame_hash = position.history_hash();
        self.last_frame_hash = None;
        Ok(position)
    }

    /// Applies one received frame as a batch of one ([`Self::apply_batch`]).
    pub fn apply_frame(&mut self, bytes: &[u8]) -> Result<ChangelogHistoryPointV3, StorageError> {
        self.apply_batch(&[bytes])
    }

    /// The most received frames one durable transaction applies.
    pub const MAX_BATCH_FRAMES: usize = 32;

    /// Checks each of a run of consecutive received frames in order, with
    /// bounded bytes, the frame chain, complete receipt chaining, exact
    /// pre-images and physical frontiers, then makes them all durable in one
    /// hardened transaction that also records the follower-local
    /// acknowledgement at the new applied point. Any failure aborts the
    /// whole batch and fuses the handle; only the committed applied position
    /// is returned. A batch of more than one frame holds at most
    /// [`Self::MAX_BATCH_FRAMES`] frames of one header epoch whose bytes,
    /// receipts and transitions fit the ceilings of one frame, and carries
    /// no epoch step and no exact retry: those are applied alone. Exact
    /// retries bound by the durable terminal receipt hash perform no write.
    pub fn apply_batch(
        &mut self,
        frames: &[&[u8]],
    ) -> Result<ChangelogHistoryPointV3, StorageError> {
        self.ensure_live()?;
        self.failed = true;
        let result = self.apply_inner(frames);
        if result.is_ok() {
            self.failed = false;
        }
        result
    }

    /// Decodes every frame of a batch in order and checks the batch bounds.
    fn decode_batch(frames: &[&[u8]]) -> Result<Vec<(ChangelogFrameV3, [u8; 32])>, StorageError> {
        let corrupt = || storage_error(StorageErrorKind::CorruptData);
        let limit = || storage_error(StorageErrorKind::LimitExceeded);
        if frames.is_empty() || frames.len() > Self::MAX_BATCH_FRAMES {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        if frames.len() > 1
            && frames
                .iter()
                .try_fold(0_usize, |total, bytes| total.checked_add(bytes.len()))
                .is_none_or(|total| total > riffdb_storage_api::MAX_CHANGELOG_FRAME_BYTES)
        {
            return Err(limit());
        }
        let mut decoded = Vec::with_capacity(frames.len());
        let (mut receipts, mut transitions) = (0_usize, 0_u64);
        for bytes in frames {
            // ADR-0399: a peer's frame naming exactly the reserved catalog V1
            // or V2 is another release's format: the typed format refusal, in
            // every build, before the frame is decoded. Any other digest is
            // decoded, so a damaged V3 header fails its checksum as corruption.
            if ChangelogFrameV3::declares_reserved_catalog(bytes) {
                return Err(StorageError::incompatible_format(
                    riffdb_storage_api::FormatRemedy::CreateNewDatabase,
                    riffdb_storage_api::FormatRefusalCause::EarlierRelease,
                ));
            }
            let frame = ChangelogFrameV3::decode(bytes).map_err(value_error)?;
            let checksum = *bytes.last_chunk::<32>().ok_or_else(corrupt)?;
            receipts = receipts.saturating_add(frame.receipts().len());
            for receipt in frame.receipts() {
                transitions = transitions.saturating_add(receipt.transition_count());
            }
            decoded.push((frame, checksum));
        }
        if decoded.len() > 1 {
            if receipts > riffdb_storage_api::MAX_STAGED_COMMANDS
                || transitions > riffdb_storage_api::MAX_STAGED_COMMANDS as u64
            {
                return Err(limit());
            }
            // An epoch step or a change of header epoch is applied alone.
            let epoch = decoded[0].0.binding().leadership_epoch();
            if decoded.iter().any(|(frame, _)| {
                frame.binding().leadership_epoch() != epoch
                    || frame
                        .receipts()
                        .iter()
                        .any(|receipt| receipt.attribution() == ChangelogAttributionV3::EpochStep)
            }) {
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
        }
        Ok(decoded)
    }

    fn apply_inner(&mut self, frames: &[&[u8]]) -> Result<ChangelogHistoryPointV3, StorageError> {
        if self.journal.is_some() {
            let decoded = Self::decode_batch(frames)?;
            let outcome = self
                .journal
                .as_mut()
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
                .apply_batch(
                    &decoded,
                    &mut self.prior_frame_hash,
                    &mut self.last_frame_hash,
                )?;
            match outcome {
                journal::FollowerJournalApplyOutcome::Synced(covered) => return Ok(covered),
                journal::FollowerJournalApplyOutcome::NeedsHardenedSingleReceipt => {
                    // ADR-0422 decision 2: a single receipt larger than the
                    // follower's journal frame ceiling drains the journal and
                    // takes the Hardened path alone.
                    if let Some(ref mut j) = self.journal {
                        j.drain_journal()?;
                    }
                    let covered = self.apply_hardened_inner(frames)?;
                    let new_history = self.read_redb_history()?;
                    if let Some(ref mut j) = self.journal {
                        j.sync_after_hardened_commit(new_history)?;
                    }
                    return Ok(covered);
                }
            }
        }
        self.apply_hardened_inner(frames)
    }

    fn apply_hardened_inner(
        &mut self,
        frames: &[&[u8]],
    ) -> Result<ChangelogHistoryPointV3, StorageError> {
        let corrupt = || storage_error(StorageErrorKind::CorruptData);
        let decoded = Self::decode_batch(frames)?;
        if let Some(first_prune_idx) = decoded.iter().position(|(frame, _)| {
            crate::derived::follower_prune::receipts_contain_prune_or_gc(frame.receipts())
        }) && first_prune_idx > 0
        {
            self.apply_hardened_inner(&frames[..first_prune_idx])?;
            return self.apply_hardened_inner(&frames[first_prune_idx..]);
        }
        if let Some((first_frame, first_checksum)) = decoded.first()
            && let Some(receipt_idx) =
                crate::derived::follower_prune::first_prune_or_gc_receipt_index(
                    first_frame.receipts(),
                )
            && receipt_idx > 0
            && first_frame.binding().prior_frame_hash() == self.prior_frame_hash
        {
            let binding = first_frame.binding();
            let real_first_checksum = *first_checksum;
            let prefix_frame =
                ChangelogFrameV3::new(binding, first_frame.receipts()[..receipt_idx].to_vec())
                    .map_err(|_| corrupt())?;
            let prefix_bytes = prefix_frame.encode().map_err(|_| corrupt())?;
            self.apply_hardened_inner(&[prefix_bytes.as_slice()])?;
            let suffix_binding = riffdb_storage_api::ChangelogFrameBindingV3::new(
                binding.database_id(),
                binding.history_incarnation(),
                binding.leadership_epoch(),
                binding.catalog_digest(),
                self.prior_frame_hash,
            )
            .map_err(|_| corrupt())?;
            let suffix_frame = ChangelogFrameV3::new(
                suffix_binding,
                first_frame.receipts()[receipt_idx..].to_vec(),
            )
            .map_err(|_| corrupt())?;
            let suffix_bytes = suffix_frame.encode().map_err(|_| corrupt())?;
            let suffix_covered = self.apply_hardened_inner(&[suffix_bytes.as_slice()])?;
            self.prior_frame_hash = real_first_checksum;
            self.last_frame_hash = Some(real_first_checksum);
            return if frames.len() > 1 {
                self.apply_hardened_inner(&frames[1..])
            } else {
                Ok(suffix_covered)
            };
        }
        let mut prune_intent = crate::derived::follower_prune::ReplicatedPruneIntent::default();
        for (frame, _) in &decoded {
            for receipt in frame.receipts() {
                prune_intent.observe_receipt(receipt);
            }
        }
        if prune_intent.is_prune_or_gc() {
            crate::derived::follower_prune::prepare_sidecar_for_replicated_prune(
                &self.shared,
                &prune_intent,
            );
        }
        let _lease = self.shared.mutation_gate.acquire()?;
        let mut write = self
            .shared
            .database
            .begin_write()
            .map_err(transaction_error)?;
        write.set_two_phase_commit(true);
        write
            .set_durability(Durability::Immediate)
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        let history = crate::changelog_v3_roots::read_checkpoint_roots_for_write(&write)?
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
        for (frame, _) in &decoded {
            if frame.binding().database_id() != lineage.database_id()
                || frame.binding().history_incarnation() != lineage.history_incarnation()
                // ADR-0403 decision 6: the header carries the sender's lineage
                // epoch, which may exceed the epoch of the receipts it carries;
                // a frame below this store's lineage epoch is refused.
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
            // An exact retry is applied alone.
            if decoded.len() != 1 {
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
            // On reconnect, only a frame seeded at its exact prior receipt can
            // be retried without a process-local previous-frame witness.
            if self.last_frame_hash.map_or(
                first_frame.binding().prior_frame_hash() != first.binding().prior_history_hash,
                |previous| previous != *first_checksum,
            ) {
                return Err(corrupt());
            }
            // ChangelogHistoryPointV3::from_receipt hashes the complete last
            // canonical receipt, including its predecessor's receipt hash.
            // Frame decoding already checked every prior receipt in this frame.
            // Equality with the durable applied point therefore binds every
            // repeated receipt byte, position and frontier without copying the
            // source-only history population into a follower database.
            write.abort().map_err(precommit_storage_error)?;
            self.prior_frame_hash = *first_checksum;
            self.last_frame_hash = Some(*first_checksum);
            return Ok(applied);
        }
        let tables = table_inventory(&write)?;
        // Outbox membership is tracked only while it is built or building.
        // This sole applier holds the mutation gate, so no build captures a
        // view between this check and the publication below.
        let mut successor = history;
        let mut prior_frame_hash = self.prior_frame_hash;
        let mut source_usage =
            crate::source_usage_footprint::SourceUsageFootprint::fixed_source_absent();
        for (frame, checksum) in &decoded {
            // The frame chain: each frame names the one before it, and the
            // first the previous batch's last frame or the resume point.
            if frame.binding().prior_frame_hash() != prior_frame_hash {
                return Err(corrupt());
            }
            prior_frame_hash = *checksum;
            for receipt in frame.receipts() {
                source_usage.combine(
                    crate::source_usage_footprint::SourceUsageFootprint::captured(
                        receipt.mutations(),
                    ),
                );
                // ADR-0403 decision 6: a promotion or restore anchor is
                // crossed only by the anchor advance or a bootstrap, never
                // inside a frame.
                if matches!(
                    receipt.attribution(),
                    ChangelogAttributionV3::Promotion | ChangelogAttributionV3::RestoreAnchor
                ) {
                    return Err(corrupt());
                }
                successor = if receipt.attribution() == ChangelogAttributionV3::EpochStep {
                    // The lineage changes only by applying a step that leaves
                    // the lineage epoch, to an epoch not above the frame's
                    // (ADR-0403 decision 6).
                    let step =
                        super::changelog_source_control::epoch_step::step_of_receipt(receipt)?;
                    if step.to_epoch().get() > frame.binding().leadership_epoch() {
                        return Err(corrupt());
                    }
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
                // A later receipt cannot hide a false intermediate frontier.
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
                crash_edge("receipt");
            }
            crash_edge("frame");
        }
        let covered = successor.tail();
        // The follower-local acknowledgement rides in this transaction: the
        // acknowledged point is the new applied point (ADR-0415 decision 3).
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
        crash_edge("roots");
        source_usage.combine(
            crate::source_usage_footprint::SourceUsageFootprint::lineage_transition(
                history, successor,
            ),
        );
        self.shared.commit_with_source_usage_footprint(
            write,
            crate::source_continuation::SourceContinuationFootprint::unknown(),
            source_usage,
        )?;
        crash_edge("committed");
        if prune_intent.is_prune_or_gc() {
            crate::derived::follower_prune::follower_prune_edge("follower-prune-applied");
        }
        note_durable_transaction(covered);
        self.prior_frame_hash = prior_frame_hash;
        self.last_frame_hash = Some(prior_frame_hash);
        Ok(covered)
    }

    /// The acknowledged point the follower state records, read without
    /// writing. After every apply it is the applied point (ADR-0415
    /// decision 3).
    pub fn recorded_acknowledgement(
        &self,
    ) -> Result<Option<ChangelogHistoryPointV3>, StorageError> {
        self.ensure_live()?;
        let corrupt = || storage_error(StorageErrorKind::CorruptData);
        let read = self
            .shared
            .database
            .begin_read()
            .map_err(transaction_error)?;
        let meta = read.open_table(META).map_err(table_error)?;
        let row = meta
            .get(key(N::ReplicationFollowerState)?)
            .map_err(precommit_storage_error)?
            .ok_or_else(corrupt)?;
        let state = *decode_replication_follower_state_v3(row.value())
            .map_err(crate::error::codec_error)?
            .value();
        let (_, _, acknowledged) = state.attached_state().ok_or_else(corrupt)?;
        Ok(acknowledged)
    }

    /// Durably records the exact applied position before it may be offered as
    /// an acknowledgement. This is follower-local metadata only; it neither
    /// allocates a source receipt nor claims the source received the message.
    /// Repeating an already recorded acknowledgement is read-only.
    pub fn acknowledge_durable_position(
        &mut self,
    ) -> Result<ChangelogHistoryPointV3, StorageError> {
        self.ensure_live()?;
        if self.journal.is_some() {
            // ADR-0422 decisions 1 and 4: under Standard, the synced journal
            // tail is already durable; no redb write occurs on reconnect.
            return self.journal_tail_position();
        }
        self.failed = true;
        let result = self.acknowledge_inner();
        if result.is_ok() {
            self.failed = false;
        }
        result
    }

    fn acknowledge_inner(&self) -> Result<ChangelogHistoryPointV3, StorageError> {
        let corrupt = || storage_error(StorageErrorKind::CorruptData);
        let _lease = self.shared.mutation_gate.acquire()?;
        let mut write = self
            .shared
            .database
            .begin_write()
            .map_err(transaction_error)?;
        write.set_two_phase_commit(true);
        write
            .set_durability(Durability::Immediate)
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        let history = crate::changelog_v3_roots::read_checkpoint_roots_for_write(&write)?
            .ok_or_else(corrupt)?;
        let mut meta = write.open_table(META).map_err(table_error)?;
        let row = meta
            .get(key(N::ReplicationFollowerState)?)
            .map_err(precommit_storage_error)?
            .ok_or_else(corrupt)?;
        let state = *decode_replication_follower_state_v3(row.value())
            .map_err(crate::error::codec_error)?
            .value();
        let (lineage, applied, acknowledged) = state.attached_state().ok_or_else(corrupt)?;
        if lineage != history.lineage()
            || applied != history.tail()
            || meta
                .get(META_CLEAN_CLOSE_LIFECYCLE)
                .map_err(precommit_storage_error)?
                .is_some()
        {
            return Err(corrupt());
        }
        drop(row);
        if acknowledged == Some(applied) {
            drop(meta);
            write.abort().map_err(precommit_storage_error)?;
            return Ok(applied);
        }
        let next = state
            .reattached(lineage, applied, Some(applied))
            .map_err(value_error)?;
        meta.insert(
            key(N::ReplicationFollowerState)?,
            encode_replication_follower_state_v3(next)
                .map_err(crate::error::codec_error)?
                .as_bytes(),
        )
        .map_err(precommit_storage_error)?;
        drop(meta);
        // Only the attached acknowledgement changes.
        crash_edge("acknowledgement");
        self.shared.commit_with_source_footprint(
            write,
            crate::source_continuation::SourceContinuationFootprint::unknown(),
        )?;
        crash_edge("acknowledgement-committed");
        note_durable_transaction(applied);
        Ok(applied)
    }

    fn ensure_live(&self) -> Result<(), StorageError> {
        if self.failed || self.shared.write_fenced.load(Ordering::Acquire) {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        Ok(())
    }

    /// Consumes the applier after its synchronous durability boundary has
    /// drained. No source journal, checkpoint, CLEAN row or sequence is written.
    pub fn close(self) -> Result<(), StorageError> {
        self.ensure_live()
    }
}

impl riffdb_storage_api::ChangelogFollowerApplyPortV3 for RedbFollowerApplier {
    fn apply_batch(&mut self, frames: &[&[u8]]) -> Result<ChangelogHistoryPointV3, StorageError> {
        RedbFollowerApplier::apply_batch(self, frames)
    }
    fn resume_stream(&mut self) -> Result<ChangelogHistoryPointV3, StorageError> {
        RedbFollowerApplier::resume_stream(self)
    }
    fn acknowledge_durable_position(&mut self) -> Result<ChangelogHistoryPointV3, StorageError> {
        RedbFollowerApplier::acknowledge_durable_position(self)
    }
    fn close(self: Box<Self>) -> Result<(), StorageError> {
        RedbFollowerApplier::close(*self)
    }
}

fn key(namespace: N) -> Result<&'static str, StorageError> {
    namespace
        .metadata_key()
        .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))
}

fn stage_roots(
    write: &WriteTransaction,
    history: ChangelogHistoryStateV3,
    follower: ReplicationFollowerStateV3,
) -> Result<(), StorageError> {
    let mut meta = write.open_table(META).map_err(table_error)?;
    for (namespace, value) in [
        (
            N::ChangelogHistoryState,
            encode_changelog_history_state_v3(history),
        ),
        (
            N::NextChangelogTransaction,
            encode_changelog_transaction_allocator_v3(history.expected_allocator()),
        ),
        (
            N::ReplicationFollowerState,
            encode_replication_follower_state_v3(follower),
        ),
        // An applied epoch step moves the lineage epoch in this same
        // transaction (ADR-0403 decision 1); otherwise this rewrites it.
        (
            N::LeadershipEpoch,
            encode_leadership_epoch_v1(history.lineage().leadership_epoch()),
        ),
    ] {
        meta.insert(
            key(namespace)?,
            value.map_err(crate::error::codec_error)?.as_bytes(),
        )
        .map_err(precommit_storage_error)?;
    }
    Ok(())
}

/// Test fixtures only: appends one line, the applied application frontier,
/// for each durable transaction this applier commits, to the file named by
/// `RIFFDB_TEST_FOLLOWER_TRANSACTIONS`, so a real-daemon test can count them.
fn note_durable_transaction(_applied: ChangelogHistoryPointV3) {
    #[cfg(feature = "test-fixtures")]
    if let Some(path) = std::env::var_os("RIFFDB_TEST_FOLLOWER_TRANSACTIONS")
        && let Ok(mut file) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
    {
        use std::io::Write as _;
        let _ = writeln!(
            file,
            "{}",
            _applied
                .frontier()
                .application()
                .map_or(0, |value| value.get())
        );
    }
}

fn crash_edge(_edge: &str) {
    #[cfg(test)]
    if std::env::var("RIFFDB_FOLLOWER_APPLY_EDGE").as_deref() == Ok(_edge) {
        std::process::exit(93);
    }
}

impl std::fmt::Debug for RedbFollowerStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RedbFollowerStore([DORMANT])")
    }
}
impl std::fmt::Debug for RedbFollowerApplier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RedbFollowerApplier([redacted])")
    }
}
