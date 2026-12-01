//! Separate follower construction and the sole frame-transaction owner.
//! No application, administration, journal, or maintenance writer is released.

#[path = "store_follower_projection.rs"]
mod projection;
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
    /// promotes.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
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
        Self::open_with_namespace(path, namespace, engine_open::EngineRepairPolicy::Refuse)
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
        Self::open_with_namespace(path, namespace, engine_open::EngineRepairPolicy::Recover)
    }

    fn open_with_namespace(
        path: &Path,
        namespace: crate::maintenance::FollowerNamespace,
        repair_policy: engine_open::EngineRepairPolicy,
    ) -> Result<Self, StorageError> {
        let backend = namespace.backend()?;
        Self::open_with_namespace_and_backend(path, namespace, backend, repair_policy)
    }

    fn open_with_namespace_and_backend(
        path: &Path,
        namespace: crate::maintenance::FollowerNamespace,
        backend: redb::backends::FileBackend,
        repair_policy: engine_open::EngineRepairPolicy,
    ) -> Result<Self, StorageError> {
        let store = RedbStore::open_after_format_preflight_with_repair_policy(
            OpenMode::Follower,
            path,
            RedbCommitProfile::Hardened,
            None,
            default_changelog_port(),
            None,
            Some(Box::new(backend)),
            Arc::new(RealJournalMedia),
            repair_policy,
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
        *store
            .shared
            .follower_namespace
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))? = Some(namespace);
        Ok(Self(store))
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
    // Followers commit frames directly. A source suffix cannot be replayed or
    // discarded as part of this open: bootstrap must publish a complete engine.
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

    /// Rebuilds the same transient indexes with cancellation between records.
    /// The separate catalog proof remains a prerequisite owned by composition.
    pub fn into_follower_after_catalog_validation_cancellable(
        self,
        cancellation: &std::sync::atomic::AtomicBool,
    ) -> Result<RedbFollowerApplier, StorageError> {
        if cancellation.load(Ordering::Acquire) {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        if self.shared.open_mode != OpenMode::Follower
            || !self.shared.startup_validation_clean()
            || self.shared.bounded_startup.load(Ordering::Acquire)
        {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        // The applier consumes this exact source capability. Populating only
        // the ancillary maps would leave its authoritative reads Pending and
        // make the first real replay fail before durability.
        let access = self.shared.begin_composite_operational_read()?;
        let capability = access.locator_capability();
        let (indexes, rows) = TransientIndexes::rebuild_from_access_with_owner(
            &access,
            capability.construction_owner()?,
            LocatorAllocationClass::Ordinary,
            || cancellation.load(Ordering::Acquire),
        )?;
        let generation = indexes.locator_generation()?;
        generation.validate_source(&access)?;
        let mut state = self
            .shared
            .transient_indexes
            .write()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        if !matches!(*state, TransientIndexState::Dormant) {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        if cancellation.load(Ordering::Acquire) {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        capability.install_generation(generation)?;
        if matches!(
            &access,
            RedbReadAccess::Current(_) | RedbReadAccess::Durable(_)
        ) {
            let epoch = self.shared.stable_durable_root_version()?;
            *self
                .shared
                .durable_locator_capability
                .write()
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))? =
                Some((epoch, capability.clone()));
        }
        *state = TransientIndexState::Ready(indexes);
        drop(state);
        self.shared.note_transient_index_rebuild(rows);
        RedbFollowerApplier::from_validated_shared(self.shared)
    }
}

/// Sole, move-only follower writer. One batch of complete received frames is
/// one hardened Immediate transaction; cancellation or an error cannot
/// publish a partial prefix or a partly applied batch.
/// The in-memory frame chain is connection-local; durable receipt hashes bind
/// the shared history across reconnects. Any apply failure fences this handle.
pub struct RedbFollowerApplier {
    pub(super) shared: Arc<SharedRedb>,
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
        let history = self.durable_history()?;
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
        Ok(Self {
            shared,
            prior_frame_hash: history.tail().history_hash(),
            last_frame_hash: None,
            failed: false,
        })
    }

    /// Locally durable applied position, without claiming an upstream
    /// acknowledgement or serving readiness. Fenced handles release no progress.
    pub fn durable_position(&self) -> Result<ChangelogHistoryPointV3, StorageError> {
        Ok(self.durable_history()?.tail())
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

    /// Exact durable lineage and applied history roots for startup/handshake
    /// binding. This does not grant source allocation or retention authority.
    pub fn durable_history(&self) -> Result<ChangelogHistoryStateV3, StorageError> {
        self.ensure_live()?;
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

    /// Starts a new frame chain at the exact durable receipt position used in
    /// the next authenticated source handshake. No local receipt is allocated.
    pub fn resume_stream(&mut self) -> Result<ChangelogHistoryPointV3, StorageError> {
        let position = self.durable_position()?;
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
        let corrupt = || storage_error(StorageErrorKind::CorruptData);
        let decoded = Self::decode_batch(frames)?;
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
        let mut indexes = self.take_indexes_for_frames(&decoded)?;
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
                if let Some(indexes) = &mut indexes {
                    indexes.apply_follower_receipt(&write, receipt.mutations())?;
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
        // The entire received batch and its exact locator successor are
        // private until this single hardened fence. Metadata-only batches
        // inherit the exact predecessor membership, never a head hint.
        let locator_generation = match &indexes {
            Some(indexes) => indexes.locator_generation()?,
            None => self
                .shared
                .capture_checkpoint_root()?
                .locator_capability()
                .require_complete()?
                .clone(),
        };
        let locator_capability = crate::locator_capability::LocatorCapability::try_complete(
            locator_generation,
            LocatorAllocationClass::Maintenance,
        )?;
        source_usage.combine(
            crate::source_usage_footprint::SourceUsageFootprint::lineage_transition(
                history, successor,
            ),
        );
        self.shared.commit_with_source_usage_footprint_and_locator(
            write,
            crate::source_continuation::SourceContinuationFootprint::unknown(),
            source_usage,
            locator_capability,
        )?;
        crash_edge("committed");
        note_durable_transaction(covered);
        if let Some(indexes) = indexes {
            let mut state = self
                .shared
                .transient_indexes
                .write()
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
            if !matches!(*state, TransientIndexState::Invalid) {
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
            *state = TransientIndexState::Ready(indexes);
            drop(state);
            crash_edge("indexes-published");
        }
        self.prior_frame_hash = prior_frame_hash;
        self.last_frame_hash = Some(prior_frame_hash);
        Ok(covered)
    }

    fn take_indexes_for_frames(
        &self,
        frames: &[(ChangelogFrameV3, [u8; 32])],
    ) -> Result<Option<TransientIndexes>, StorageError> {
        if !frames
            .iter()
            .flat_map(|(frame, _)| frame.receipts())
            .flat_map(|receipt| receipt.mutations())
            .any(|mutation| crate::transient::follower::affects_indexes(mutation.namespace()))
        {
            return Ok(None);
        }
        let mut state = self
            .shared
            .transient_indexes
            .write()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        // Private opaque-row transaction tests intentionally do not run startup.
        // No production applier is released before its full cache rebuild.
        #[cfg(test)]
        if matches!(*state, TransientIndexState::Dormant) && !self.shared.startup_validation_clean()
        {
            return Ok(None);
        }
        match std::mem::replace(&mut *state, TransientIndexState::Invalid) {
            TransientIndexState::Ready(indexes) => Ok(Some(indexes)),
            TransientIndexState::Dormant | TransientIndexState::Invalid => {
                Err(storage_error(StorageErrorKind::Unavailable))
            }
        }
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
        // Only the attached acknowledgement changes. Retain the exact command
        // directory with its successor source rather than making the next frame
        // depend on an unscheduled population rebuild. Pending still refuses
        // before this transaction reaches its durability boundary.
        let generation = self
            .shared
            .capture_checkpoint_root()?
            .locator_capability()
            .require_complete()?
            .clone();
        let capability = crate::locator_capability::LocatorCapability::try_complete(
            generation,
            LocatorAllocationClass::Maintenance,
        )?;
        crash_edge("acknowledgement");
        self.shared.commit_with_source_footprint_and_locator(
            write,
            crate::source_continuation::SourceContinuationFootprint::unknown(),
            capability,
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
