//! Offline retention watermark, fencing, prune, and tombstone verification (ADR-0085 A2).

#[cfg(test)]
#[path = "retention_v3_tests.rs"]
mod v3_tests;

use std::collections::BTreeSet;
use std::ops::Bound::{Included, Unbounded};
use std::path::{Path, PathBuf};

use redb::{
    Database, Durability, ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition,
    WriteTransaction as RawWriteTransaction,
};
use riffdb_storage_api::{
    HISTORY_INCARNATION_INITIAL, HistoryTombstoneContentDigest, HistoryTombstoneHash,
    RetentionAdministrationAction, RetentionFenceBinding, RetentionFencingInputs,
    RetentionHoldKind, RetentionHoldV1, StorageError, StorageErrorKind,
    StoredAdministrationAuditRecordV1, StoredHistoryTombstoneV1, StoredOutboxStatusV1,
    StoredRetentionAdministrationV1, StoredRetentionHoldsV1, StoredRetentionWatermarkV1,
    compute_max_permissible_watermark, history_tombstone_chain_root,
    proto_codec::{
        current_record_registry_digest, decode_columnar_projection_control_v1,
        decode_history_tombstone_v1, decode_projection_control_v1, decode_retention_holds_v1,
        decode_retention_watermark_v1, encode_history_tombstone_v1, encode_retention_holds_v1,
        encode_retention_watermark_v1,
    },
};
use riffdb_types::{
    CommitSequence, ContentHasher, FrontierPosition, HashDomain, ProjectionId, SchemaHash,
    Timestamp,
};

use crate::codec;
use crate::consumer::retention_low_water_from_table;
use crate::error::{
    database_error, precommit_storage_error, storage_error, table_error, transaction_error,
};
use crate::hooks::{RedbTestController, RedbTestOperation};
use crate::keys::{
    decode_application_sequence_key, decode_event_key, encode_application_sequence_key,
    encode_audit_by_request_key, encode_audit_key, encode_event_route_key, encode_idempotency_key,
    encode_provenance_key,
};
use crate::layout::{
    COMMITS, CONTRACT_MIGRATION_JOURNAL, EVENT_CONSUMERS, EVENTS, HISTORY_TOMBSTONES, META,
    META_APPLICATION_SEQUENCE, META_DATABASE_ID, META_HISTORY_INCARNATION, META_RETENTION_HOLDS,
    META_RETENTION_WATERMARK, META_VALIDATED_PREFIX_CHECKPOINT, OUTBOX, OUTBOX_STATUS,
    PROJECTION_FRONTIER,
};
use crate::store::OperationalWriteTransaction as WriteTransaction;
use crate::store::RedbStore;

#[path = "retention/prepared.rs"]
pub(crate) mod prepared;
#[path = "retention/retained_views.rs"]
mod retained_views;
use retained_views::{DirectRetainedViews, RetainedViewAccess};

#[path = "retention/eligible_bytes.rs"]
mod eligible_bytes;

#[path = "retention/online.rs"]
mod online;
pub(crate) use online::collect_online_fencing_inputs;
pub use online::{
    ONLINE_RETENTION_STEP_SEQUENCES, OnlineRetentionHold, OnlineRetentionPhases,
    OnlineRetentionStep, RedbOnlineRetentionLane,
};

#[cfg(test)]
fn prune_crash_edge(edge: &str) {
    if std::env::var("RIFFDB_V3_PRUNE_EDGE").ok().as_deref() == Some(edge) {
        std::process::exit(93);
    }
}

/// Inclusive commit sequences pruned per offline sub-range transaction.
pub(crate) const RETENTION_PRUNE_SUBRANGE_SEQUENCES: u64 = 1_024;

/// Status snapshot for offline retention inspection.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RetentionStatusV1 {
    /// Current watermark sequence (0 = unpruned).
    pub watermark_sequence: u64,
    /// History incarnation bound on the watermark (or live incarnation when absent).
    pub history_incarnation: u64,
    /// Max permissible inclusive watermark under current fencing, if computable.
    pub max_permissible_watermark: Option<u64>,
    /// Which fencing input binds the max, when any.
    pub fence_binding: RetentionFenceBinding,
    /// Operator holds currently stored.
    pub holds: StoredRetentionHoldsV1,
    /// Number of history tombstone rows.
    pub tombstone_count: u64,
}

/// Offline exclusive retention maintenance over a closed database file.
pub struct RedbOfflineRetention {
    database_path: PathBuf,
    test_controller: Option<RedbTestController>,
    /// Upper bound on what status's replay writes into the engine's view.
    status_view_limit_bytes: u64,
}

/// A recovered status view kept open, with the store's shared lock held,
/// until it drops (test fixtures only).
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub struct OfflineStatusViewHold {
    _engine: Database,
    _history: std::sync::Arc<crate::history_stub::HistoryResolver>,
    _custody: StatusViewCustody,
}

impl RedbOfflineRetention {
    /// Binds one offline database file for exclusive retention maintenance.
    pub fn bind(database_path: impl AsRef<Path>) -> Self {
        Self {
            database_path: database_path.as_ref().to_path_buf(),
            test_controller: None,
            status_view_limit_bytes: STATUS_VIEW_LIMIT_BYTES,
        }
    }

    /// Lowers the bound on status's in-memory view (test fixtures only).
    #[cfg(feature = "test-fixtures")]
    #[doc(hidden)]
    #[must_use]
    pub fn with_status_view_limit_for_test(mut self, limit_bytes: u64) -> Self {
        self.status_view_limit_bytes = limit_bytes;
        self
    }

    /// Recovers the status view and keeps it, with the store's shared lock,
    /// until the returned hold drops (test fixtures only).
    #[cfg(feature = "test-fixtures")]
    #[doc(hidden)]
    pub fn hold_status_view_for_test(&self) -> Result<OfflineStatusViewHold, StorageError> {
        let (engine, history, custody) = self.recovered_view()?;
        Ok(OfflineStatusViewHold {
            _engine: engine,
            _history: history,
            _custody: custody,
        })
    }

    /// Binds with a process-test failpoint controller.
    #[doc(hidden)]
    pub fn bind_with_test_controller(
        database_path: impl AsRef<Path>,
        controller: RedbTestController,
    ) -> Self {
        Self {
            database_path: database_path.as_ref().to_path_buf(),
            test_controller: Some(controller),
            status_view_limit_bytes: STATUS_VIEW_LIMIT_BYTES,
        }
    }

    /// Reads retention status and writes nothing: no engine, sidecar,
    /// journal, marker or sibling byte changes.
    ///
    /// Status reads the same authority a prune does, the redb checkpoint plus
    /// its journal suffix: outbox and event-consumer transitions are journal
    /// frames (`ADR-0418` decision 1), so the engine alone can omit a
    /// delivered status or an acknowledged consumer checkpoint that the
    /// journal already holds durably. The engine and the derived sidecar open
    /// over copy-on-write views of their files, and the checkpointing and
    /// active extents replay into the engine's view without materializing,
    /// sealing, renaming or normalizing anything on disk.
    ///
    /// The view is held in memory, at most 1 GiB. A store whose repair or
    /// suffix replay would outgrow it is refused as `LimitExceeded`, not as
    /// corrupt or unavailable: the store is intact. Remedy: start the daemon
    /// once and stop it, so it recovers and checkpoints the suffix into the
    /// engine, then run status again.
    pub fn status(&self) -> Result<RetentionStatusV1, StorageError> {
        let (engine, _history, _custody) = self.recovered_view()?;
        let transaction = engine.begin_read().map_err(transaction_error)?;
        let _history = crate::history_stub::HistoryResolver::register_beside(
            &self.database_path,
            &transaction,
        );
        let watermark = load_watermark(&transaction)?;
        let holds = load_holds(&transaction)?;
        let incarnation = load_history_incarnation(&transaction)?;
        let derived = view_derived_sidecar(&self.database_path)?;
        let derived_read = derived
            .as_ref()
            .map(|database| database.begin_read().map_err(transaction_error))
            .transpose()?;
        let fencing = collect_fencing_inputs(&transaction, derived_read.as_ref(), &holds)?;
        let (max_perm, binding) = compute_max_permissible_watermark(&fencing);
        let tombstones = transaction
            .open_table(HISTORY_TOMBSTONES)
            .map_err(table_error)?;
        let tombstone_count = tombstones.len().map_err(precommit_storage_error)?;
        Ok(RetentionStatusV1 {
            watermark_sequence: watermark
                .as_ref()
                .map(|w| w.watermark_sequence())
                .unwrap_or(0),
            history_incarnation: watermark
                .as_ref()
                .map(|w| w.history_incarnation())
                .unwrap_or(incarnation),
            max_permissible_watermark: max_perm,
            fence_binding: binding,
            holds,
            tombstone_count,
        })
    }

    /// The store's recovered checkpoint-plus-suffix state in an engine opened
    /// over a copy-on-write view of its file, which nothing writes. It
    /// refuses another release's store before reading it, and returns the
    /// store's shared lock, which the caller holds while it reads so a daemon's
    /// exclusive open refuses it: a shared read-only open of a cleanly closed
    /// engine, or a shared lock over the whole file of one a killed daemon
    /// left to be repaired. A view that outgrows its bound in the open, the
    /// repair or the replay is refused as `LimitExceeded`: the store is
    /// intact, and starting the daemon once recovers and checkpoints it.
    fn recovered_view(
        &self,
    ) -> Result<
        (
            Database,
            std::sync::Arc<crate::history_stub::HistoryResolver>,
            StatusViewCustody,
        ),
        StorageError,
    > {
        let media = crate::media::RealJournalMedia;
        match crate::format_preflight::preflight_durable_format_path_with_media(
            &media,
            &self.database_path,
        )
        .map_err(crate::store::format_preflight_storage_error)?
        {
            crate::format_preflight::RedbDurableFormatPreflight::OpenCurrent => {}
            _ => return Err(storage_error(StorageErrorKind::Unavailable)),
        }
        let custody = match redb::ReadOnlyDatabase::open(&self.database_path) {
            Ok(database) => StatusViewCustody::Closed { _open: database },
            // An engine that was not closed cleanly has no live writer; its
            // view repairs it in memory, under the same shared lock.
            Err(redb::DatabaseError::RepairAborted) => {
                StatusViewCustody::lock_unrepaired(&self.database_path)?
            }
            Err(error) => return Err(database_error(error)),
        };
        let (engine, bound) = crate::store_identity_probe::open_engine_view_bounded(
            &self.database_path,
            STATUS_VIEW_CACHE_BYTES,
            self.status_view_limit_bytes,
        )?;
        let database_id = {
            let read = engine.begin_read().map_err(transaction_error)?;
            crate::store::read_identity_from_read_transaction(&read)?
        };
        // Replay writes command segments as history stubs over the extents
        // beside the store, as the store's own recovery does.
        let history = crate::history_stub::HistoryResolver::register(
            database_id,
            &self.database_path,
            std::sync::Arc::new(crate::media::RealJournalMedia),
        );
        for extent in [
            crate::journal::checkpoint_journal_path(&self.database_path),
            crate::journal::journal_path(&self.database_path),
        ] {
            let present = crate::media::JournalMedia::try_exists(&media, &extent)
                .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
            if present {
                crate::journal::view_journal_path_with_media(&media, &engine, &extent, database_id)
                    .map_err(|error| bound.classify(crate::store::recovery_journal_error(error)))?;
            }
        }
        Ok((engine, history, custody))
    }

    /// Adds or replaces one operator hold (canonical order preserved).
    ///
    /// Refuses to replace a projection-detach hold row: those carry a
    /// different kind and are only removed by the audited reattach action.
    pub fn add_hold(
        &self,
        hold_id: impl Into<String>,
        sequence: u64,
        reason: impl Into<String>,
    ) -> Result<(), StorageError> {
        let hold = RetentionHoldV1::new(hold_id, sequence, reason)
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        let store = RedbStore::open_offline_in_recorded_profile(&self.database_path)?;
        let preparation = store.prepare_offline_retention()?;
        let write = crate::store::OperationalWriteTransaction::from_drained(
            begin_durable_write(preparation.database())?,
            riffdb_storage_api::ChangelogAttributionV3::RetentionHold,
        )?;
        {
            let mut meta = write.open_table(META).map_err(table_error)?;
            let existing = read_holds_meta(&meta)?;
            let mut list = existing.holds().to_vec();
            if let Some(slot) = list.iter_mut().find(|h| h.hold_id() == hold.hold_id()) {
                if slot.kind() != RetentionHoldKind::Operator {
                    return Err(storage_error(StorageErrorKind::InvariantViolation));
                }
                *slot = hold;
            } else {
                list.push(hold);
                list.sort_by(|a, b| a.hold_id().cmp(b.hold_id()));
            }
            let holds = StoredRetentionHoldsV1::new(list)
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
            let encoded = encode_retention_holds_v1(&holds).map_err(crate::error::codec_error)?;
            meta.insert(META_RETENTION_HOLDS, encoded.as_bytes())
                .map_err(precommit_storage_error)?;
        }
        self.before_commit(RedbTestOperation::RetentionHold)?;
        write.finish()?.commit(&store.shared)?;
        self.after_commit(RedbTestOperation::RetentionHold)
    }

    /// Removes one OPERATOR hold by id. Missing is a no-op success; a
    /// projection-detach row with this id refuses (audited reattach only).
    pub fn remove_hold(&self, hold_id: &str) -> Result<(), StorageError> {
        let store = RedbStore::open_offline_in_recorded_profile(&self.database_path)?;
        let preparation = store.prepare_offline_retention()?;
        let write = crate::store::OperationalWriteTransaction::from_drained(
            begin_durable_write(preparation.database())?,
            riffdb_storage_api::ChangelogAttributionV3::RetentionHold,
        )?;
        {
            let mut meta = write.open_table(META).map_err(table_error)?;
            let existing = read_holds_meta(&meta)?;
            if existing
                .holds()
                .iter()
                .any(|h| h.hold_id() == hold_id && h.kind() != RetentionHoldKind::Operator)
            {
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
            let list: Vec<_> = existing
                .holds()
                .iter()
                .filter(|h| h.hold_id() != hold_id)
                .cloned()
                .collect();
            let holds = StoredRetentionHoldsV1::new(list)
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
            let encoded = encode_retention_holds_v1(&holds).map_err(crate::error::codec_error)?;
            meta.insert(META_RETENTION_HOLDS, encoded.as_bytes())
                .map_err(precommit_storage_error)?;
        }
        self.before_commit(RedbTestOperation::RetentionHold)?;
        write.finish()?.commit(&store.shared)?;
        self.after_commit(RedbTestOperation::RetentionHold)
    }

    /// Detaches a projection identity from the fencing minimum.
    ///
    /// An audited administration action (ADR-0085 A2): the typed detach hold
    /// row and one retention administration audit record commit atomically
    /// through the shared administration sequence space. The timestamp is
    /// operator-supplied; this offline layer holds no clock.
    pub fn detach_projection(
        &self,
        projection_id: ProjectionId,
        reason: &str,
        timestamp: Timestamp,
    ) -> Result<(), StorageError> {
        self.administer_projection_hold(
            projection_id,
            reason,
            timestamp,
            RetentionAdministrationAction::ProjectionDetach,
        )
    }

    /// Reattaches a previously detached projection to the fencing minimum.
    ///
    /// The inverse audited administration action; refuses when the projection
    /// is not currently detached.
    pub fn reattach_projection(
        &self,
        projection_id: ProjectionId,
        reason: &str,
        timestamp: Timestamp,
    ) -> Result<(), StorageError> {
        self.administer_projection_hold(
            projection_id,
            reason,
            timestamp,
            RetentionAdministrationAction::ProjectionReattach,
        )
    }

    fn administer_projection_hold(
        &self,
        projection_id: ProjectionId,
        reason: &str,
        timestamp: Timestamp,
        action: RetentionAdministrationAction,
    ) -> Result<(), StorageError> {
        let store = RedbStore::open_offline_in_recorded_profile(&self.database_path)?;
        let preparation = store.prepare_offline_retention()?;
        let write = crate::store::OperationalWriteTransaction::from_drained(
            begin_durable_write(preparation.database())?,
            riffdb_storage_api::ChangelogAttributionV3::RetentionHold,
        )?;
        let already_detached = {
            let mut meta = write.open_table(META).map_err(table_error)?;
            let existing = read_holds_meta(&meta)?;
            let mut list = existing.holds().to_vec();
            let hold_id = projection_id.get().to_string();
            let position = list.iter().position(|h| h.hold_id() == hold_id);
            let mut idempotent = false;
            match action {
                RetentionAdministrationAction::ProjectionDetach => {
                    if let Some(index) = position {
                        // Already detached is idempotent; an operator hold
                        // under the same id refuses (kind conflict).
                        if list[index].kind() != RetentionHoldKind::ProjectionDetach {
                            return Err(storage_error(StorageErrorKind::InvariantViolation));
                        }
                        idempotent = true;
                    } else {
                        let hold = RetentionHoldV1::new_projection_detach(projection_id, reason)
                            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
                        list.push(hold);
                        list.sort_by(|a, b| a.hold_id().cmp(b.hold_id()));
                    }
                }
                RetentionAdministrationAction::ProjectionReattach => {
                    let Some(index) = position else {
                        return Err(storage_error(StorageErrorKind::InvariantViolation));
                    };
                    if list[index].kind() != RetentionHoldKind::ProjectionDetach {
                        return Err(storage_error(StorageErrorKind::InvariantViolation));
                    }
                    list.remove(index);
                }
            }
            if !idempotent {
                let holds = StoredRetentionHoldsV1::new(list)
                    .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
                let encoded =
                    encode_retention_holds_v1(&holds).map_err(crate::error::codec_error)?;
                meta.insert(META_RETENTION_HOLDS, encoded.as_bytes())
                    .map_err(precommit_storage_error)?;
            }
            idempotent
        };
        if already_detached {
            return write.abort().map_err(precommit_storage_error);
        }
        // Audited administration action: allocate the next administration
        // sequence and append the retention record in the SAME transaction.
        {
            let allocator = crate::administration::read_administration_allocator(&write)?;
            let next = allocator
                .allocate_consecutive(1)
                .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?;
            let sequence = next.assigned()[0];
            let record = StoredRetentionAdministrationV1::new(
                sequence,
                action,
                projection_id,
                reason,
                timestamp,
            )
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
            crate::administration::append_audit_record(
                &write,
                &StoredAdministrationAuditRecordV1::Retention(record),
            )?;
            crate::administration::write_administration_allocator(&write, allocator, next.next())?;
        }
        self.before_commit(RedbTestOperation::RetentionHold)?;
        write.finish()?.commit(&store.shared)?;
        self.after_commit(RedbTestOperation::RetentionHold)
    }

    /// Offline prune of commits/events/outbox/outbox_status up to `target_inclusive`.
    ///
    /// Refuses unless the fencing computation authorizes the exact target and
    /// the existing watermark/tombstone state verifies. Every sub-range
    /// commits atomically {delete rows, append chained tombstone, advance
    /// watermark}; the tombstone chain roots at the registry digest current
    /// at ROOTING, recorded durably in the watermark record (ADR-0085 A2).
    pub fn prune_to(&self, target_inclusive: u64) -> Result<RetentionStatusV1, StorageError> {
        if target_inclusive == 0 {
            return self.status();
        }
        // Opening the ordinary store first is the non-bypassable ADR-0085 A4
        // barrier: it recovers the complete checkpoint-plus-suffix authority,
        // rebases the active extent, and removes only proven scratch state.
        // The preparation value borrows that same exclusive redb handle, so no
        // prune write can exist before the storage-internal witness.
        let store = RedbStore::open_offline_in_recorded_profile(&self.database_path)?;
        let preparation = store.prepare_offline_retention()?;
        let database = preparation.database();
        // Document projection frontiers live in the ADR-0240 sidecar.
        let derived = open_derived_sidecar(&self.database_path)?;

        // Pre-verification: refuse to extend a watermark/chain state that
        // does not verify (fail toward NOT deleting). Also fixes the chain
        // rooting digest for this run: carried from the recorded value, or —
        // first rooting only — the digest current right now.
        let chain_root_digest = {
            let transaction = database.begin_read().map_err(transaction_error)?;
            let watermark = load_watermark(&transaction)?;
            let (current, recorded_root) = match watermark.as_ref() {
                None => (0, None),
                Some(wm) => (wm.watermark_sequence(), wm.chain_root_registry_digest()),
            };
            verify_tombstone_chain(&transaction, current, recorded_root)?;
            recorded_root.unwrap_or_else(current_record_registry_digest)
        };

        // First exclusive transaction: delete validated-prefix checkpoint.
        {
            let write = WriteTransaction::from_drained(
                begin_durable_write(database)?,
                riffdb_storage_api::ChangelogAttributionV3::RetentionPrune,
            )?;
            {
                let mut meta = write.open_table(META).map_err(table_error)?;
                let _ = meta
                    .remove(META_VALIDATED_PREFIX_CHECKPOINT)
                    .map_err(precommit_storage_error)?;
            }
            self.before_commit(RedbTestOperation::RetentionPruneCheckpointDelete)?;
            let write = write.finish()?;
            #[cfg(test)]
            prune_crash_edge("checkpoint-staged");
            write.commit(&store.shared)?;
            #[cfg(test)]
            prune_crash_edge("checkpoint-committed");
            self.after_commit(RedbTestOperation::RetentionPruneCheckpointDelete)?;
        }

        let initial_read = database.begin_read().map_err(transaction_error)?;
        let initial_current = load_watermark(&initial_read)?
            .map(|w| w.watermark_sequence())
            .unwrap_or(0);
        if initial_current < target_inclusive {
            // Offline retention prune holds exclusive ownership over the
            // database and derived projection store for the entire operation,
            // so holds, fencing inputs, incarnation, and segment-aligned
            // ceiling are invariant across subrange batches.
            let holds = load_holds(&initial_read)?;
            let derived_read = derived
                .as_ref()
                .map(|database| database.begin_read().map_err(transaction_error))
                .transpose()?;
            let fencing = collect_fencing_inputs(&initial_read, derived_read.as_ref(), &holds)?;
            let (max_perm, _) = compute_max_permissible_watermark(&fencing);
            let Some(max_perm) = max_perm else {
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            };
            if target_inclusive > max_perm {
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
            let incarnation = load_history_incarnation(&initial_read)?;
            let ceiling = align_prune_ceiling_down_to_segment_boundary(
                &initial_read,
                target_inclusive.min(max_perm),
            )?;
            drop(initial_read);

            let mut current = initial_current;
            while current < target_inclusive && current < ceiling {
                let first = current.saturating_add(1);
                if first > target_inclusive {
                    break;
                }
                let raw_last = first
                    .saturating_add(RETENTION_PRUNE_SUBRANGE_SEQUENCES.saturating_sub(1))
                    .min(ceiling);
                let (last, previous_hash) = {
                    let transaction = database.begin_read().map_err(transaction_error)?;
                    let last = align_prune_subrange_to_segment_boundary(
                        &transaction,
                        first,
                        raw_last,
                        ceiling,
                    )?;
                    let previous_hash = load_last_tombstone_hash(&transaction)?;
                    (last, previous_hash)
                };
                if last < first {
                    break;
                }

                let mut write = WriteTransaction::from_drained(
                    begin_durable_write(database)?,
                    riffdb_storage_api::ChangelogAttributionV3::RetentionPrune,
                )?;
                let (content_digest, counts) = digest_and_count_range(&write, first, last)?;
                // Pre-delete verification: the fencing head guarantees every
                // sequence in [first, last] committed, so exactly one commit row
                // per sequence must be present. A shortfall is pre-existing
                // corruption — refuse rather than launder it into "verified
                // pruned" (fail toward NOT deleting).
                let range_size = last
                    .checked_sub(first)
                    .and_then(|span| span.checked_add(1))
                    .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
                if counts.commits != range_size {
                    return Err(storage_error(StorageErrorKind::CorruptData));
                }
                materialize_retained_command_views(&write, first, last)?;
                delete_event_routes_for_range(&write, first, last)?;
                rewrite_pruned_command_segments(&mut write, first, last)?;
                delete_event_keyed_range(&write, EVENTS, first, last)?;
                delete_event_keyed_range(&write, OUTBOX, first, last)?;
                delete_event_keyed_range(&write, OUTBOX_STATUS, first, last)?;
                // ADR-0420 Amendment 1 decision 5: any pending-outbox row
                // that remains for a pruned event, in this transaction.
                crate::outbox_pending::remove_sequence_range(
                    write.command_locator_transaction(),
                    first,
                    last,
                )?;

                let prev = match previous_hash {
                    Some(hash) => Some(hash),
                    None if first == 1 => Some(history_tombstone_chain_root(chain_root_digest)),
                    None => return Err(storage_error(StorageErrorKind::InvariantViolation)),
                };
                let tombstone = StoredHistoryTombstoneV1::new(
                    first,
                    last,
                    counts.commits,
                    counts.events,
                    counts.outbox,
                    counts.outbox_status,
                    content_digest,
                    prev,
                    incarnation,
                )
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
                {
                    let mut tombstones =
                        write.open_table(HISTORY_TOMBSTONES).map_err(table_error)?;
                    let key = encode_application_sequence_key(
                        CommitSequence::new(first)
                            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?,
                    );
                    let encoded = encode_history_tombstone_v1(&tombstone)
                        .map_err(crate::error::codec_error)?;
                    tombstones
                        .insert(key.as_slice(), encoded.as_bytes())
                        .map_err(precommit_storage_error)?;
                }
                {
                    let mut meta = write.open_table(META).map_err(table_error)?;
                    let watermark =
                        StoredRetentionWatermarkV1::new(last, incarnation, Some(chain_root_digest))
                            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
                    let encoded = encode_retention_watermark_v1(&watermark)
                        .map_err(crate::error::codec_error)?;
                    meta.insert(META_RETENTION_WATERMARK, encoded.as_bytes())
                        .map_err(precommit_storage_error)?;
                }
                self.before_commit(RedbTestOperation::RetentionPruneSubrange)?;
                let write = write.finish()?;
                #[cfg(test)]
                prune_crash_edge("subrange-staged");
                write.commit(&store.shared)?;
                #[cfg(test)]
                prune_crash_edge("subrange-committed");
                self.after_commit(RedbTestOperation::RetentionPruneSubrange)?;
                current = last;
            }
            drop(derived_read);
        } else {
            drop(initial_read);
        }
        // The RedbStore remains the sole owner for the entire prune. Its
        // preparation borrow ends after the final write above.
        // Status reopens both files. Release the exclusive derived engine as
        // well as the primary before that read-only post-commit observation.
        drop(derived);
        drop(store);
        self.status()
    }

    fn before_commit(&self, operation: RedbTestOperation) -> Result<(), StorageError> {
        if let Some(controller) = &self.test_controller {
            controller.before_commit(operation)?;
        }
        Ok(())
    }

    fn after_commit(&self, operation: RedbTestOperation) -> Result<(), StorageError> {
        if let Some(controller) = &self.test_controller {
            controller.after_commit(operation)?;
        }
        Ok(())
    }
}

/// Re-materializes the two application views that ADR-0085 retains beyond the
/// prunable commit body. A live capsule is their sole owner, but once retention
/// removes that capsule the idempotency retry contract and provenance lookup
/// must remain complete rather than becoming dangling locators.
///
/// The replacements happen in the same transaction and before the capsule and
/// event rows are deleted. Any absent, substituted, or non-locator peer fails
/// closed and leaves the complete sub-range unchanged.
fn materialize_retained_command_views(
    write: &WriteTransaction,
    first: u64,
    last: u64,
) -> Result<(), StorageError> {
    let commits = write.open_table(COMMITS).map_err(table_error)?;
    let events = write.open_table(EVENTS).map_err(table_error)?;
    let mut views = DirectRetainedViews::new(write)?;
    let first_key = encode_application_sequence_key(
        CommitSequence::new(first)
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?,
    );
    let last_key = encode_application_sequence_key(
        CommitSequence::new(last)
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?,
    );

    for entry in commits
        .range((
            Included(first_key.as_slice()),
            Included(last_key.as_slice()),
        ))
        .map_err(precommit_storage_error)?
    {
        let (physical_key, value) = entry.map_err(precommit_storage_error)?;
        let sequence = decode_application_sequence_key(physical_key.value())
            .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
        match crate::history_stub::decode_segment_value(value.value()) {
            Ok(segment) => {
                let segment = segment.into_parts().0;
                if segment.first_commit_sequence() != sequence {
                    return Err(storage_error(StorageErrorKind::CorruptData));
                }
                for command in segment.commands() {
                    let command_sequence = command.commit_sequence();
                    if command_sequence.get() >= first && command_sequence.get() <= last {
                        materialize_retained_capsule_views(
                            &mut views,
                            command.base(),
                            command.events(),
                        )?;
                    }
                }
                continue;
            }
            Err(error)
                if error.kind()
                    == riffdb_storage_api::DurableCodecErrorKind::UnexpectedRecordType => {}
            Err(error) => return Err(crate::error::codec_error(error)),
        }
        let is_capsule = match riffdb_storage_api::decode_command_capsule_v2(value.value()) {
            Ok(_) => true,
            Err(error)
                if error.kind()
                    == riffdb_storage_api::DurableCodecErrorKind::UnexpectedRecordType =>
            {
                match riffdb_storage_api::decode_command_capsule_event_references(value.value()) {
                    Ok(_) => true,
                    Err(error)
                        if error.kind()
                            == riffdb_storage_api::DurableCodecErrorKind::UnexpectedRecordType =>
                    {
                        false
                    }
                    Err(error) => return Err(crate::error::codec_error(error)),
                }
            }
            Err(error) => return Err(crate::error::codec_error(error)),
        };
        if !is_capsule {
            continue;
        }
        let capsule = codec::decode_command_capsule_with_event_table(value.value(), &events)?
            .into_parts()
            .0;
        if capsule.commit_sequence() != sequence {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        materialize_retained_capsule_views(&mut views, &capsule, &[])?;
    }
    Ok(())
}

fn materialize_retained_capsule_views(
    views: &mut impl RetainedViewAccess,
    capsule: &riffdb_storage_api::StoredCommandCapsuleV1,
    _events: &[riffdb_storage_api::StoredDurableEventV1],
) -> Result<(), StorageError> {
    let sequence = capsule.commit_sequence();
    let identity_key = capsule
        .outcome()
        .identity()
        .storage_key()
        .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
    let idempotency_key = encode_idempotency_key(&identity_key);
    if let Some(stored_outcome) =
        views.get(crate::journal::JournalTable::Idempotency, idempotency_key)?
    {
        match riffdb_storage_api::decode_command_locator_v1(stored_outcome.as_slice()) {
            Ok(locator) if locator.value().commit_sequence() == sequence => {}
            Err(error)
                if error.kind()
                    == riffdb_storage_api::DurableCodecErrorKind::UnexpectedRecordType =>
            {
                let outcome =
                    riffdb_storage_api::decode_stored_outcome_v1(stored_outcome.as_slice());
                if !matches!(outcome, Ok(ref outcome) if outcome.value() == capsule.outcome()) {
                    return Err(storage_error(StorageErrorKind::CorruptData));
                }
            }
            Ok(_) | Err(_) => return Err(storage_error(StorageErrorKind::CorruptData)),
        }
    }
    let encoded_outcome = codec::encode_stored_outcome_v1(capsule.outcome())?;
    let _ = views.put(
        crate::journal::JournalTable::Idempotency,
        idempotency_key,
        encoded_outcome.as_bytes(),
    )?;

    let provenance_key = encode_provenance_key(capsule.provenance().provenance_id());
    if let Some(stored_provenance) = views.get(
        crate::journal::JournalTable::Provenance,
        provenance_key.as_slice(),
    )? {
        match riffdb_storage_api::decode_command_locator_v1(stored_provenance.as_slice()) {
            Ok(locator) if locator.value().commit_sequence() == sequence => {}
            Err(error)
                if error.kind()
                    == riffdb_storage_api::DurableCodecErrorKind::UnexpectedRecordType =>
            {
                let retained =
                    riffdb_storage_api::decode_provenance_record_v1(stored_provenance.as_slice())
                        .map_err(crate::error::codec_error)?;
                if retained.value() != capsule.provenance() {
                    return Err(storage_error(StorageErrorKind::CorruptData));
                }
            }
            Ok(_) | Err(_) => return Err(storage_error(StorageErrorKind::CorruptData)),
        }
    }
    let encoded_provenance = codec::encode_provenance_record_v1(capsule.provenance())?;
    let _ = views.put(
        crate::journal::JournalTable::Provenance,
        provenance_key.as_slice(),
        encoded_provenance.as_bytes(),
    )?;

    for (member, record) in [
        (
            riffdb_storage_api::StoredCommandAuditMemberV1::Started,
            capsule.started_audit(),
        ),
        (
            riffdb_storage_api::StoredCommandAuditMemberV1::Terminal,
            capsule.terminal_audit(),
        ),
    ] {
        let audit_key = encode_audit_key(record.administration_sequence());
        if let Some(stored_audit) =
            views.get(crate::journal::JournalTable::Audit, audit_key.as_slice())?
        {
            match riffdb_storage_api::decode_command_audit_locator_v1(stored_audit.as_slice()) {
                Ok(locator)
                    if locator.value().commit_sequence() == sequence
                        && locator.value().member() == member => {}
                Err(error)
                    if error.kind()
                        == riffdb_storage_api::DurableCodecErrorKind::UnexpectedRecordType =>
                {
                    let retained =
                        riffdb_storage_api::decode_service_audit_record(stored_audit.as_slice())
                            .map_err(crate::error::codec_error)?;
                    if retained.value() != record {
                        return Err(storage_error(StorageErrorKind::CorruptData));
                    }
                }
                Ok(_) | Err(_) => return Err(storage_error(StorageErrorKind::CorruptData)),
            }
        }
        let encoded_audit = codec::encode_administration_audit_record_v1(
            &StoredAdministrationAuditRecordV1::Service(record.clone()),
        )?;
        let _ = views.put(
            crate::journal::JournalTable::Audit,
            audit_key.as_slice(),
            encoded_audit.as_bytes(),
        )?;
        let request_key =
            encode_audit_by_request_key(record.request_id(), record.administration_sequence());
        let request_row = riffdb_storage_api::StoredServiceAuditRequestIndexV1::new(
            record.request_id(),
            record.administration_sequence(),
        );
        let encoded_request = codec::encode_service_audit_request_index_v1(request_row)?;
        if let Some(prior) = views.put(
            crate::journal::JournalTable::AuditByRequest,
            request_key.as_slice(),
            encoded_request.as_bytes(),
        )? && prior.as_slice() != encoded_request.as_bytes()
        {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
    }
    Ok(())
}

/// Deletes `EVENT_ROUTES` entries belonging to every pruned command in
/// `[first, last]` before `COMMITS` and `EVENTS` are removed (ADR-0371 / P-10).
///
/// Computing route keys from the commits and events already inside `[first, last]`
/// reclaims `EVENT_ROUTES` in O(#pruned_events) without scanning the table.
fn delete_event_routes_for_range(
    write: &WriteTransaction,
    first: u64,
    last: u64,
) -> Result<(), StorageError> {
    let mut keys_to_delete = Vec::new();
    {
        let commits = write.open_table(COMMITS).map_err(table_error)?;
        let events = write.open_table(EVENTS).map_err(table_error)?;
        let first_key = encode_application_sequence_key(
            CommitSequence::new(first)
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?,
        );
        let last_key = encode_application_sequence_key(
            CommitSequence::new(last)
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?,
        );
        for entry in commits
            .range((
                Included(first_key.as_slice()),
                Included(last_key.as_slice()),
            ))
            .map_err(precommit_storage_error)?
        {
            let (_, value) = entry.map_err(precommit_storage_error)?;
            match crate::history_stub::decode_segment_value(value.value()) {
                Ok(segment) => {
                    for command in segment.into_parts().0.commands() {
                        let sequence = command.commit_sequence().get();
                        if sequence >= first && sequence <= last {
                            let partition_hash = command.base().commit().partition_hash();
                            for event in command.events() {
                                keys_to_delete
                                    .push(encode_event_route_key(partition_hash, event.event_id()));
                            }
                        }
                    }
                    continue;
                }
                Err(error)
                    if error.kind()
                        == riffdb_storage_api::DurableCodecErrorKind::UnexpectedRecordType => {}
                Err(error) => return Err(crate::error::codec_error(error)),
            }
            let commit = codec::decode_commit_with_event_table(value.value(), &events)?
                .into_parts()
                .0;
            let partition_hash = commit.partition_hash();
            for event in commit.events() {
                keys_to_delete.push(encode_event_route_key(partition_hash, event.event_id()));
            }
        }
    }
    if keys_to_delete.is_empty() {
        return Ok(());
    }
    let mut routes = write
        .open_table(crate::layout::EVENT_ROUTES)
        .map_err(table_error)?;
    for key in keys_to_delete {
        let _ = routes
            .remove(key.as_slice())
            .map_err(precommit_storage_error)?;
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct RangeCounts {
    commits: u64,
    events: u64,
    outbox: u64,
    outbox_status: u64,
}

/// Opens the stopped database's ADR-0240 derived-state sidecar when one
/// exists. It is never created here: an absent sidecar holds no projection.
/// Page cache and in-memory overlay bound of status's engine view. The
/// overlay holds the pages that replaying the journal suffix writes, which
/// the suffix ceiling (`MAX_JOURNAL_SUFFIX_BYTES`, 256 MiB of frames) bounds;
/// a view that would exceed it refuses rather than grow.
const STATUS_VIEW_CACHE_BYTES: usize = 64 << 20;
const STATUS_VIEW_LIMIT_BYTES: u64 = 1 << 30;
/// The store's shared lock while status reads it, which a daemon's exclusive
/// open refuses.
enum StatusViewCustody {
    /// A shared read-only open of a cleanly closed engine.
    Closed { _open: redb::ReadOnlyDatabase },
    /// A shared lock over the whole file of an engine a killed daemon left to
    /// be repaired, which a read-only open refuses to repair.
    Unrepaired {
        _locked: redb::backends::FileBackend,
    },
}

impl StatusViewCustody {
    fn lock_unrepaired(path: &Path) -> Result<Self, StorageError> {
        let file =
            std::fs::File::open(path).map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        let backend = redb::backends::FileBackend::new(file);
        match redb::StorageBackend::try_lock_shared_range(
            &backend,
            std::ops::Bound::Unbounded,
            std::ops::Bound::Unbounded,
        ) {
            Ok(true) => Ok(Self::Unrepaired { _locked: backend }),
            // A live writer holds it, or the platform cannot lock it.
            Ok(false) | Err(_) => Err(storage_error(StorageErrorKind::Unavailable)),
        }
    }
}
/// The derived sidecar's view writes only what redb's open writes.
const SIDECAR_VIEW_LIMIT_BYTES: u64 = 64 << 20;

/// The derived sidecar over a copy-on-write view of its file, if it exists.
fn view_derived_sidecar(database_path: &Path) -> Result<Option<Database>, StorageError> {
    let sidecar = crate::store::derived_store_path(database_path);
    match std::fs::symlink_metadata(&sidecar) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(storage_error(StorageErrorKind::Unavailable)),
        Ok(metadata) if !metadata.file_type().is_file() => {
            Err(storage_error(StorageErrorKind::CorruptData))
        }
        Ok(_) => crate::store_identity_probe::open_engine_view(
            &sidecar,
            STATUS_VIEW_CACHE_BYTES,
            SIDECAR_VIEW_LIMIT_BYTES,
        )
        .map(Some),
    }
}

fn open_derived_sidecar(database_path: &Path) -> Result<Option<Database>, StorageError> {
    let sidecar = crate::store::derived_store_path(database_path);
    match std::fs::symlink_metadata(&sidecar) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(storage_error(StorageErrorKind::Unavailable)),
        Ok(metadata) if !metadata.file_type().is_file() => {
            Err(storage_error(StorageErrorKind::CorruptData))
        }
        Ok(_) => Database::open(&sidecar).map(Some).map_err(database_error),
    }
}

fn begin_durable_write(database: &Database) -> Result<RawWriteTransaction, StorageError> {
    let mut write = database.begin_write().map_err(transaction_error)?;
    write.set_two_phase_commit(true);
    write.set_quick_repair(true);
    write
        .set_durability(Durability::Immediate)
        .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
    Ok(write)
}

pub(crate) fn load_watermark(
    transaction: &redb::ReadTransaction,
) -> Result<Option<StoredRetentionWatermarkV1>, StorageError> {
    let meta = transaction.open_table(META).map_err(table_error)?;
    let Some(encoded) = meta
        .get(META_RETENTION_WATERMARK)
        .map_err(precommit_storage_error)?
    else {
        return Ok(None);
    };
    let item = decode_retention_watermark_v1(encoded.value()).map_err(crate::error::codec_error)?;
    Ok(Some(item.into_parts().0))
}

pub(crate) fn load_holds(
    transaction: &redb::ReadTransaction,
) -> Result<StoredRetentionHoldsV1, StorageError> {
    let meta = transaction.open_table(META).map_err(table_error)?;
    read_holds_meta(&meta)
}

fn read_holds_meta(
    meta: &impl ReadableTable<&'static str, &'static [u8]>,
) -> Result<StoredRetentionHoldsV1, StorageError> {
    let Some(encoded) = meta
        .get(META_RETENTION_HOLDS)
        .map_err(precommit_storage_error)?
    else {
        return Ok(StoredRetentionHoldsV1::empty());
    };
    let item = decode_retention_holds_v1(encoded.value()).map_err(crate::error::codec_error)?;
    Ok(item.into_parts().0)
}

fn load_history_incarnation(transaction: &redb::ReadTransaction) -> Result<u64, StorageError> {
    let meta = transaction.open_table(META).map_err(table_error)?;
    let encoded = meta
        .get(META_HISTORY_INCARNATION)
        .map_err(precommit_storage_error)?
        .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
    let incarnation = *codec::decode_history_incarnation_v1(encoded.value())?.value();
    if incarnation < HISTORY_INCARNATION_INITIAL {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    Ok(incarnation)
}

fn load_last_tombstone_hash(
    transaction: &redb::ReadTransaction,
) -> Result<Option<HistoryTombstoneHash>, StorageError> {
    let table = transaction
        .open_table(HISTORY_TOMBSTONES)
        .map_err(table_error)?;
    let Some((_, value)) = table.last().map_err(precommit_storage_error)? else {
        return Ok(None);
    };
    let item = decode_history_tombstone_v1(value.value()).map_err(crate::error::codec_error)?;
    Ok(Some(item.into_parts().0.tombstone_hash()))
}

/// Collect fencing inputs. Any unreadable fencing source refuses (error).
/// `derived` is the ADR-0240 derived-state sidecar's read pin, where document
/// projection frontiers live. Omitting it when the sidecar exists would drop
/// every live projection from the fence.
pub(crate) fn collect_fencing_inputs(
    transaction: &redb::ReadTransaction,
    derived: Option<&redb::ReadTransaction>,
    holds: &StoredRetentionHoldsV1,
) -> Result<RetentionFencingInputs, StorageError> {
    collect_fencing_inputs_with(transaction, derived, holds, OutboxFence::Scan)
}

/// How the undelivered-outbox fence is established.
#[derive(Clone, Copy, Eq, PartialEq)]
enum OutboxFence {
    /// Scan the whole retained history for its lowest undelivered event.
    Scan,
    /// The caller proves delivery of every event in its own bounded sub-range.
    StepLocal,
}

fn collect_fencing_inputs_with(
    transaction: &redb::ReadTransaction,
    derived: Option<&redb::ReadTransaction>,
    holds: &StoredRetentionHoldsV1,
    outbox: OutboxFence,
) -> Result<RetentionFencingInputs, StorageError> {
    collect_fencing_inputs_checked(transaction, derived, holds, outbox, None)
}

/// Native restore only: the constructor already checked every retained receipt,
/// source hold, registration link, admission and cutover on this exact state.
/// All projection, operator, outbox, migration, consumer and follower minima
/// are still collected; this proof replaces only the repeated full chain walk.
pub(crate) fn collect_restore_fencing_inputs(
    transaction: &redb::ReadTransaction,
    holds: &StoredRetentionHoldsV1,
    history: &crate::restore_history::CompleteRestoreHistory,
    binding: &crate::maintenance::RestoreIntegrityBinding,
) -> Result<RetentionFencingInputs, StorageError> {
    history.verify_read(transaction, binding)?;
    let inputs = collect_fencing_inputs_checked(
        transaction,
        None,
        holds,
        OutboxFence::Scan,
        Some((history, binding)),
    )?;
    history.verify_read(transaction, binding)?;
    Ok(inputs)
}

fn collect_fencing_inputs_checked(
    transaction: &redb::ReadTransaction,
    derived: Option<&redb::ReadTransaction>,
    holds: &StoredRetentionHoldsV1,
    outbox: OutboxFence,
    restore: Option<(
        &crate::restore_history::CompleteRestoreHistory,
        &crate::maintenance::RestoreIntegrityBinding,
    )>,
) -> Result<RetentionFencingInputs, StorageError> {
    let detached = detached_projection_ids(holds);
    let primary_projection = min_projection_durable_frontier(transaction, &detached)?;
    let derived_projection = derived
        .map(|derived| derived_projection_durable_frontier(derived, &detached))
        .transpose()?
        .flatten();
    let min_projection = match (primary_projection, derived_projection) {
        (Some(primary), Some(derived)) => Some(primary.min(derived)),
        (primary, derived) => primary.or(derived),
    };
    let min_hold = holds
        .holds()
        .iter()
        .filter(|h| h.kind() == RetentionHoldKind::Operator)
        .map(RetentionHoldV1::sequence)
        .min();
    let undelivered = match outbox {
        OutboxFence::Scan => undelivered_outbox_low_water(transaction)?,
        OutboxFence::StepLocal => None,
    };
    let staged = staged_migration_frozen_frontier(transaction)?;
    let head = durable_application_head(transaction)?;
    let meta = transaction.open_table(META).map_err(table_error)?;
    let database_id = {
        let database_id = meta
            .get(META_DATABASE_ID)
            .map_err(precommit_storage_error)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        *codec::decode_database_identity_v1(database_id.value())?.value()
    };
    drop(meta);
    let consumers = transaction
        .open_table(EVENT_CONSUMERS)
        .map_err(table_error)?;
    let consumer_low_water = retention_low_water_from_table(&consumers, database_id)?;
    let min_source_closure = min_projection_source_closure(transaction, &detached)?;
    Ok(RetentionFencingInputs {
        durable_application_head: Some(head),
        min_projection_durable_frontier: min_projection,
        min_projection_source_closure: min_source_closure,
        min_operator_hold_sequence: min_hold,
        undelivered_outbox_low_water: undelivered,
        staged_migration_frozen_frontier: staged,
        consumer_low_water,
        follower_low_water: match restore {
            Some((history, binding)) => {
                history.verify_read(transaction, binding)?;
                let source_holds = transaction
                    .open_table(crate::changelog_v3_activation::SOURCE_HOLDS)
                    .map_err(table_error)?;
                let minimum = follower_acknowledgement_minimum(&source_holds)?;
                history.verify_read(transaction, binding)?;
                minimum
            }
            None => follower_low_water(transaction, outbox)?,
        },
    })
}

/// Independently reads the active catalog from primary storage and computes the
/// minimum published authoritative source frontier across every non-detached
/// active history projection (`ADR-0324` D11 / `ADR-0392` D6).
///
/// Returns `Ok(None)` when no active catalog exists or the active catalog defines
/// no non-detached history projections. Returns `Ok(Some(0))` when any active
/// non-detached history projection lacks a valid selected published source.
pub(crate) fn min_projection_source_closure(
    transaction: &redb::ReadTransaction,
    detached: &BTreeSet<String>,
) -> Result<Option<u64>, StorageError> {
    let active_table = transaction
        .open_table(crate::layout::CATALOG_ACTIVE)
        .map_err(table_error)?;
    let Some(active_value) = active_table
        .get(crate::layout::CATALOG_ACTIVE_KEY.as_slice())
        .map_err(precommit_storage_error)?
    else {
        return Ok(None);
    };
    let pointer = crate::codec::decode_active_catalog_pointer_v1(active_value.value())?
        .into_parts()
        .0;
    drop(active_value);
    drop(active_table);
    let bundles_table = transaction
        .open_table(crate::layout::CONTRACT_BUNDLES)
        .map_err(table_error)?;
    let stored_bundle = crate::administration::read_contract_bundle_from_table(
        &bundles_table,
        pointer.lineage(),
        pointer.contract_version(),
    )?
    .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
    drop(bundles_table);
    if !pointer.matches_bundle(&stored_bundle) {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    let identities = crate::startup::non_detached_projection_identities_from_bundle_bytes(
        stored_bundle.canonical_bytes(),
        detached,
    )?;
    if identities.is_empty() {
        return Ok(None);
    }
    let budget = riffdb_types::ProjectionSourceWorkingBudgetV1::new();
    let mut min_closure: Option<u64> = None;
    for identity in &identities {
        let closure =
            match crate::source_reader::read_selected_source(transaction, identity, &budget)? {
                Some((_root, object)) => object.descriptor().applied_through().get(),
                None => 0,
            };
        min_closure = Some(min_closure.map_or(closure, |existing| existing.min(closure)));
    }
    Ok(min_closure)
}

/// Minimum persisted `GenerationSourceBaseV1::applied_through` (0 if unseeded)
/// across all non-detached published generations in the derived sidecar.
pub(crate) fn derived_projection_live_base_floor(
    derived: &redb::ReadTransaction,
    detached: &BTreeSet<String>,
    budget: &riffdb_types::ProjectionSourceWorkingBudgetV1,
) -> Result<Option<u64>, StorageError> {
    let controls = derived
        .open_table(PROJECTION_FRONTIER)
        .map_err(table_error)?;
    let mut min_base: Option<u64> = None;
    for entry in controls.iter().map_err(precommit_storage_error)? {
        let (_, encoded) = entry.map_err(precommit_storage_error)?;
        let control = decode_projection_control_v1(encoded.value())
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
            .into_parts()
            .0;
        let id_key = control.identity().projection_id().get().to_string();
        if detached.contains(&id_key) {
            continue;
        }
        if let Some(published) = control.published() {
            let base_seq = crate::derived::source_base::read_read(
                derived,
                control.identity(),
                published.generation(),
                published.frontier(),
                budget,
            )?
            .map_or(0, |base| base.applied_through().get());
            min_base = Some(min_base.map_or(base_seq, |cur| cur.min(base_seq)));
        }
    }
    Ok(min_base)
}

/// Lookahead window (commits) before the projection source closure fence at
/// which online retention requests a source rollover. Requesting rollover only
/// when `closure <= current + RETENTION_ROLLOVER_LOOKAHEAD` prevents continuous
/// source/checkpoint thrashing while the live closure is already far ahead of
/// the current retention watermark.
const RETENTION_ROLLOVER_LOOKAHEAD: u64 = 256;

/// Applies in-process generation-closure pins and persisted live generation
/// bases to `fences.min_projection_source_closure` for online retention, and
/// records `retention_rollover_demand` when `target` exceeds the current
/// closure and `current` is approaching or held by that closure.
pub(crate) fn apply_online_source_closure_pins(
    shared: &crate::store::SharedRedb,
    derived: &redb::ReadTransaction,
    holds: &StoredRetentionHoldsV1,
    incarnation: u64,
    current: u64,
    target: u64,
    fences: &mut RetentionFencingInputs,
) -> Result<(), StorageError> {
    if let Some(pin_floor) = shared.source_pins.min_generation_tail_floor(incarnation) {
        fences.min_projection_source_closure = Some(
            fences
                .min_projection_source_closure
                .map_or(pin_floor, |cur| cur.min(pin_floor)),
        );
    }
    if fences.min_projection_source_closure.is_some() {
        let detached = detached_projection_ids(holds);
        let budget = shared.database.source_working_budget();
        if let Some(base_floor) = derived_projection_live_base_floor(derived, &detached, budget)? {
            fences.min_projection_source_closure = Some(
                fences
                    .min_projection_source_closure
                    .map_or(base_floor, |cur| cur.min(base_floor)),
            );
        }
    }
    if let Some(closure) = fences.min_projection_source_closure
        && target > closure
        && closure <= current.saturating_add(RETENTION_ROLLOVER_LOOKAHEAD)
    {
        shared.retention_rollover_demand.fetch_max(
            closure.saturating_add(1),
            std::sync::atomic::Ordering::Release,
        );
    }
    Ok(())
}

/// A decoded acknowledgement alone is not a retention permit. Validate its
/// identity, key, ancestry and exact dual frontier with the retained chain from
/// this same read pin. Unknown or corrupt hold kinds cannot be ignored while
/// selecting the follower subset. The existing validator enforces 4096 holds.
///
/// The retained-chain validation walks the whole V3 history. The offline
/// operation always runs it; an online step (`OutboxFence::StepLocal`) runs it
/// only when a live follower acknowledgement exists to validate, so a
/// database without followers does not pay a history walk per step. Every
/// hold row is still decoded strictly either way.
fn follower_low_water(
    transaction: &redb::ReadTransaction,
    scope: OutboxFence,
) -> Result<Option<u64>, StorageError> {
    if crate::changelog_v3_roots::read_checkpoint_roots(transaction)?.is_none() {
        return Ok(None);
    }
    let holds = transaction
        .open_table(crate::changelog_v3_activation::SOURCE_HOLDS)
        .map_err(table_error)?;
    let minimum = follower_acknowledgement_minimum(&holds)?;
    if matches!(scope, OutboxFence::StepLocal) && minimum.is_none() {
        return Ok(None);
    }
    if crate::changelog_v3_roots::validate_retained_history(transaction)?.is_none() {
        return Ok(None);
    }
    Ok(minimum)
}

fn follower_acknowledgement_minimum(
    holds: &impl ReadableTable<&'static [u8], &'static [u8]>,
) -> Result<Option<u64>, StorageError> {
    use riffdb_storage_api::{
        ReplicationSourceHoldKindV1, proto_codec::decode_replication_source_hold,
    };
    let mut minimum: Option<u64> = None;
    for row in holds.iter().map_err(precommit_storage_error)? {
        let (_, value) = row.map_err(precommit_storage_error)?;
        let state = *decode_replication_source_hold(value.value())
            .map_err(crate::error::codec_error)?
            .value();
        let hold = match state {
            riffdb_storage_api::ReplicationSourceHoldStateV1::Legacy(hold) => hold,
            riffdb_storage_api::ReplicationSourceHoldStateV1::Registered(policy) => {
                if policy.phase() == riffdb_storage_api::FollowerRegistrationPhaseV1::Retired {
                    continue;
                }
                policy.hold()
            }
        };
        if matches!(
            hold.kind(),
            ReplicationSourceHoldKindV1::FollowerAcknowledgement
                | ReplicationSourceHoldKindV1::ArchiveAcknowledgement
        ) {
            let acknowledged = hold
                .fence()
                .frontier()
                .application()
                .map_or(0, CommitSequence::get);
            minimum = Some(minimum.map_or(acknowledged, |prior| prior.min(acknowledged)));
        }
    }
    Ok(minimum)
}

pub(crate) fn detached_projection_ids(holds: &StoredRetentionHoldsV1) -> BTreeSet<String> {
    holds
        .holds()
        .iter()
        .filter(|h| h.kind() == RetentionHoldKind::ProjectionDetach)
        .map(|h| h.hold_id().to_owned())
        .collect()
}

/// Last committed application sequence from the durable allocator
/// (`Next(n)` ⇒ `n - 1`, `Exhausted` ⇒ `u64::MAX`, absent row ⇒ 0).
///
/// The allocator is authoritative even when the commits table is empty:
/// after a full prune the rows are gone but the head is not, and the
/// watermark must never pass it (sequences committed later would otherwise
/// be born below the watermark).
pub(crate) fn durable_application_head(
    transaction: &redb::ReadTransaction,
) -> Result<u64, StorageError> {
    let meta = transaction.open_table(META).map_err(table_error)?;
    let Some(encoded) = meta
        .get(META_APPLICATION_SEQUENCE)
        .map_err(precommit_storage_error)?
    else {
        return Ok(0);
    };
    let allocator = codec::decode_application_sequence_allocator_v1(encoded.value())?
        .into_parts()
        .0;
    Ok(match allocator {
        riffdb_storage_api::ApplicationSequenceAllocator::Next(next) => {
            next.get().saturating_sub(1)
        }
        riffdb_storage_api::ApplicationSequenceAllocator::Exhausted => u64::MAX,
    })
}

/// Minimum published frontier over the derived sidecar's document projection
/// controls (ADR-0240), or `None` when it holds none.
pub(crate) fn derived_projection_durable_frontier(
    derived: &redb::ReadTransaction,
    detached: &BTreeSet<String>,
) -> Result<Option<u64>, StorageError> {
    let controls = derived
        .open_table(PROJECTION_FRONTIER)
        .map_err(table_error)?;
    let mut min_frontier: Option<u64> = None;
    let any = fold_projection_controls(&controls, detached, &mut min_frontier)?;
    Ok(if any { min_frontier } else { None })
}

fn fold_projection_controls(
    controls: &impl ReadableTable<&'static [u8], &'static [u8]>,
    detached: &BTreeSet<String>,
    min_frontier: &mut Option<u64>,
) -> Result<bool, StorageError> {
    let mut any = false;
    for entry in controls.iter().map_err(precommit_storage_error)? {
        let (_, encoded) = entry.map_err(precommit_storage_error)?;
        let control = decode_projection_control_v1(encoded.value())
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
            .into_parts()
            .0;
        let id_key = control.identity().projection_id().get().to_string();
        if detached.contains(&id_key) {
            continue;
        }
        any = true;
        let frontier = control
            .published()
            .map(|p| match p.frontier() {
                FrontierPosition::BeforeFirst => 0,
                FrontierPosition::AppliedThrough(seq) => seq.get(),
            })
            .unwrap_or(0);
        *min_frontier = Some(match *min_frontier {
            None => frontier,
            Some(existing) => existing.min(frontier),
        });
    }
    Ok(any)
}

pub(crate) fn min_projection_durable_frontier(
    transaction: &redb::ReadTransaction,
    detached: &BTreeSet<String>,
) -> Result<Option<u64>, StorageError> {
    let controls = transaction
        .open_table(PROJECTION_FRONTIER)
        .map_err(table_error)?;
    let mut min_frontier: Option<u64> = None;
    let mut any = fold_projection_controls(&controls, detached, &mut min_frontier)?;
    let columnar_controls = transaction
        .open_table(crate::layout::COLUMNAR_PROJECTION_CONTROLS)
        .map_err(table_error)?;
    let mut columnar_count = 0_usize;
    for entry in columnar_controls.iter().map_err(precommit_storage_error)? {
        columnar_count = columnar_count.saturating_add(1);
        if columnar_count > 256 {
            return Err(storage_error(StorageErrorKind::LimitExceeded));
        }
        let (key, encoded) = entry.map_err(precommit_storage_error)?;
        let source = crate::keys::decode_columnar_projection_control_key(key.value())
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        let control = decode_columnar_projection_control_v1(encoded.value())
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
            .into_parts()
            .0;
        if control.source() != &source {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        if let Some(frontier) = control.retention_frontier() {
            any = true;
            let frontier = match frontier {
                FrontierPosition::BeforeFirst => 0,
                FrontierPosition::AppliedThrough(sequence) => sequence.get(),
            };
            min_frontier = Some(min_frontier.map_or(frontier, |existing| existing.min(frontier)));
        }
    }
    Ok(if any { min_frontier } else { None })
}

/// Lowest commit sequence carrying an undelivered outbox intent, minus one.
///
fn is_outbox_event_delivered(
    statuses: &redb::ReadOnlyTable<&[u8], &[u8]>,
    event_id: riffdb_types::EventId,
) -> Result<bool, StorageError> {
    let key = event_id.to_be_bytes();
    match statuses
        .get(key.as_slice())
        .map_err(precommit_storage_error)?
    {
        None => Ok(false),
        Some(value) => {
            let status: StoredOutboxStatusV1 = codec::decode_outbox_status_v1(value.value())
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?
                .into_parts()
                .0;
            Ok(matches!(
                status.state(),
                riffdb_storage_api::OutboxDeliveryStateV1::Delivered { .. }
            ))
        }
    }
}

/// Canonical undelivered semantics (matching the recovery scan in
/// `derived.rs::scan_undelivered_outbox_statuses`): iterate OUTBOX intents;
/// an intent with an ABSENT status row is undelivered (the initial state), and
/// only a present `Delivered` status counts as delivered — pending and
/// dead-letter both fence. Scanning statuses alone is fail-open: never-claimed
/// intents have no status row and would be invisible to the fence.
fn undelivered_outbox_low_water(
    transaction: &redb::ReadTransaction,
) -> Result<Option<u64>, StorageError> {
    let intents = transaction.open_table(OUTBOX).map_err(table_error)?;
    let statuses = transaction.open_table(OUTBOX_STATUS).map_err(table_error)?;
    let commits = transaction.open_table(COMMITS).map_err(table_error)?;
    let mut min_undelivered: Option<u64> = None;
    let mut prev_segment_max_seq: u64 = 0;
    let mut segment_seen = BTreeSet::new();
    let mut record_segment_events = |events: &[riffdb_types::EventId]| -> Result<(), StorageError> {
        segment_seen.clear();
        let mut segment_max_seq = prev_segment_max_seq;
        for &event_id in events {
            let seq = event_id.commit_sequence().get();
            if seq <= prev_segment_max_seq || !segment_seen.insert(event_id) {
                return Err(storage_error(StorageErrorKind::CorruptData));
            }
            if seq > segment_max_seq {
                segment_max_seq = seq;
            }
            let candidate = seq.saturating_sub(1);
            if min_undelivered.is_none_or(|current| candidate < current)
                && !is_outbox_event_delivered(&statuses, event_id)?
            {
                min_undelivered = Some(candidate);
            }
        }
        prev_segment_max_seq = segment_max_seq;
        Ok(())
    };
    #[cfg(all(unix, not(test)))]
    {
        const BATCH_ROWS: usize = 2048;
        const BATCH_MAX_BYTES: usize = 32 * 1024 * 1024;
        let mut batch_bytes: Vec<u8> = Vec::with_capacity(8 * 1024 * 1024);
        let mut batch_ranges: Vec<(usize, usize)> = Vec::with_capacity(BATCH_ROWS);
        let mut iter = commits.iter().map_err(precommit_storage_error)?;
        let mut stub_events = Vec::new();
        loop {
            batch_bytes.clear();
            batch_ranges.clear();
            let mut deferred_stub_events: Option<Vec<riffdb_types::EventId>> = None;
            while batch_ranges.len() < BATCH_ROWS && batch_bytes.len() < BATCH_MAX_BYTES {
                let Some(entry) = iter.next() else {
                    break;
                };
                let (_, value) = entry.map_err(precommit_storage_error)?;
                let val_bytes = value.value();
                if crate::history_stub::HistoryStub::decode(val_bytes)?.is_some() {
                    match crate::history_stub::decode_segment_value(val_bytes) {
                        Ok(segment) => {
                            stub_events.clear();
                            for command in segment.value().commands() {
                                for event in command.events() {
                                    stub_events.push(event.event_id());
                                }
                            }
                            if batch_ranges.is_empty() {
                                record_segment_events(&stub_events)?;
                            } else {
                                deferred_stub_events = Some(std::mem::take(&mut stub_events));
                                break;
                            }
                        }
                        Err(error)
                            if error.kind()
                                == riffdb_storage_api::DurableCodecErrorKind::UnexpectedRecordType => {}
                        Err(error) => return Err(crate::error::codec_error(error)),
                    }
                } else {
                    let start = batch_bytes.len();
                    batch_bytes.extend_from_slice(val_bytes);
                    let end = batch_bytes.len();
                    batch_ranges.push((start, end));
                }
            }
            if batch_ranges.is_empty() && deferred_stub_events.is_none() {
                break;
            }
            if batch_ranges.len() >= 64 {
                let bytes_ref = batch_bytes.as_slice();
                let chunk_size = batch_ranges.len().div_ceil(8).max(16);
                let chunks: Vec<&[(usize, usize)]> = batch_ranges.chunks(chunk_size).collect();
                let mut results: Vec<Result<Vec<Vec<riffdb_types::EventId>>, StorageError>> =
                    (0..chunks.len()).map(|_| Ok(Vec::new())).collect();
                std::thread::scope(|scope| {
                    for (chunk, out_slot) in chunks.into_iter().zip(&mut results) {
                        scope.spawn(move || {
                            let mut chunk_segments = Vec::with_capacity(chunk.len());
                            for &(start, end) in chunk {
                                match riffdb_storage_api::decode_command_segment_v1(
                                    &bytes_ref[start..end],
                                ) {
                                    Ok(segment) => {
                                        let mut seg_events = Vec::new();
                                        for command in segment.value().commands() {
                                            for event in command.events() {
                                                seg_events.push(event.event_id());
                                            }
                                        }
                                        chunk_segments.push(seg_events);
                                    }
                                    Err(error)
                                        if error.kind()
                                            == riffdb_storage_api::DurableCodecErrorKind::UnexpectedRecordType => {}
                                    Err(error) => {
                                        *out_slot = Err(crate::error::codec_error(error));
                                        return;
                                    }
                                }
                            }
                            *out_slot = Ok(chunk_segments);
                        });
                    }
                });
                for res in results {
                    for seg_events in res? {
                        record_segment_events(&seg_events)?;
                    }
                }
            } else {
                let mut seg_events = Vec::new();
                for &(start, end) in &batch_ranges {
                    match riffdb_storage_api::decode_command_segment_v1(&batch_bytes[start..end]) {
                        Ok(segment) => {
                            seg_events.clear();
                            for command in segment.value().commands() {
                                for event in command.events() {
                                    seg_events.push(event.event_id());
                                }
                            }
                            record_segment_events(&seg_events)?;
                        }
                        Err(error)
                            if error.kind()
                                == riffdb_storage_api::DurableCodecErrorKind::UnexpectedRecordType => {}
                        Err(error) => return Err(crate::error::codec_error(error)),
                    }
                }
            }
            if let Some(events) = deferred_stub_events {
                record_segment_events(&events)?;
            }
        }
    }
    #[cfg(not(all(unix, not(test))))]
    {
        let mut seg_events = Vec::new();
        for entry in commits.iter().map_err(precommit_storage_error)? {
            let (_, value) = entry.map_err(precommit_storage_error)?;
            match crate::history_stub::decode_segment_value(value.value()) {
                Ok(segment) => {
                    seg_events.clear();
                    for command in segment.value().commands() {
                        for event in command.events() {
                            seg_events.push(event.event_id());
                        }
                    }
                    record_segment_events(&seg_events)?;
                }
                Err(error)
                    if error.kind()
                        == riffdb_storage_api::DurableCodecErrorKind::UnexpectedRecordType => {}
                Err(error) => return Err(crate::error::codec_error(error)),
            }
        }
    }
    for entry in intents.iter().map_err(precommit_storage_error)? {
        let (key, _) = entry.map_err(precommit_storage_error)?;
        let event_id = decode_event_key(key.value())
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        let candidate = event_id.commit_sequence().get().saturating_sub(1);
        if min_undelivered.is_some_and(|current| candidate >= current) {
            // OUTBOX iterates in ascending (sequence, index) order, so no
            // remaining intent can produce a lower undelivered sequence.
            break;
        }
        if !is_outbox_event_delivered(&statuses, event_id)? {
            return Ok(Some(candidate));
        }
    }
    Ok(min_undelivered)
}

fn staged_migration_frozen_frontier(
    transaction: &redb::ReadTransaction,
) -> Result<Option<u64>, StorageError> {
    let journal = transaction
        .open_table(CONTRACT_MIGRATION_JOURNAL)
        .map_err(table_error)?;
    let mut terminal_operations = BTreeSet::new();
    let mut open_frontiers: Vec<(riffdb_types::ContractMigrationOperationId, u64)> = Vec::new();
    for entry in journal.iter().map_err(precommit_storage_error)? {
        let (key, value) = entry.map_err(precommit_storage_error)?;
        if crate::keys::is_contract_migration_journal_v2_key(key.value()) {
            let row = riffdb_storage_api::StoredContractMigrationJournalV2::decode_canonical(
                value.value(),
            )
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
            if row.step() == riffdb_storage_api::ContractMigrationJournalStepV1::Complete
                || matches!(
                    row.online_phase(),
                    riffdb_storage_api::OnlineMigrationPhaseV1::Complete
                        | riffdb_storage_api::OnlineMigrationPhaseV1::FailedClosed
                        | riffdb_storage_api::OnlineMigrationPhaseV1::Aborted
                )
            {
                terminal_operations.insert(row.operation_id());
            } else if let Some(frontier) = row.frozen_application_frontier() {
                open_frontiers.push((row.operation_id(), frontier.get()));
            }
        } else if crate::keys::is_online_migration_sync_key(key.value()) {
            let sync = riffdb_storage_api::OnlineMigrationReplicationEventV1::decode_canonical(
                value.value(),
            )
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
            match sync {
                riffdb_storage_api::OnlineMigrationReplicationEventV1::Prepare(prepare) => {
                    if let Some(frontier) = prepare.anchor_v3_point().frontier().application() {
                        open_frontiers.push((prepare.operation_id(), frontier.get()));
                    }
                }
                riffdb_storage_api::OnlineMigrationReplicationEventV1::Cutover(cutover) => {
                    terminal_operations.insert(cutover.operation_id());
                }
                riffdb_storage_api::OnlineMigrationReplicationEventV1::Abort(abort) => {
                    terminal_operations.insert(abort.operation_id());
                }
            }
        } else {
            let item = riffdb_storage_api::proto_codec::decode_contract_migration_journal_v1(
                value.value(),
            )
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
            let row = item.into_parts().0;
            if row.step() == riffdb_storage_api::ContractMigrationJournalStepV1::Complete {
                terminal_operations.insert(row.operation_id());
            } else if let Some(frontier) = row.frozen_application_frontier() {
                open_frontiers.push((row.operation_id(), frontier.get()));
            }
        }
    }
    Ok(open_frontiers
        .into_iter()
        .filter(|(operation_id, _)| !terminal_operations.contains(operation_id))
        .map(|(_, seq)| seq)
        .min())
}

fn digest_and_count_range(
    write: &WriteTransaction,
    first: u64,
    last: u64,
) -> Result<(HistoryTombstoneContentDigest, RangeCounts), StorageError> {
    // The immutable v1 hash frame puts length before payload. Measure and hash
    // the same transaction-current rows without retaining the preimage.
    let mut length = 0;
    let counts = walk_tombstone_preimage(write, first, last, TombstoneSink::Measure(&mut length))?;
    let mut hasher = ContentHasher::new(HashDomain::Schema, length);
    let hashed_counts =
        walk_tombstone_preimage(write, first, last, TombstoneSink::Hash(&mut hasher))?;
    if counts != hashed_counts {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    let digest = hasher
        .finish()
        .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
    Ok((
        HistoryTombstoneContentDigest::from_bytes(*digest.as_bytes()),
        counts,
    ))
}

enum TombstoneSink<'a> {
    Measure(&'a mut u64),
    Hash(&'a mut ContentHasher),
}

impl TombstoneSink<'_> {
    fn append(&mut self, bytes: &[u8]) -> Result<(), StorageError> {
        match self {
            Self::Measure(length) => {
                **length = length
                    .checked_add(
                        u64::try_from(bytes.len())
                            .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?,
                    )
                    .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
                Ok(())
            }
            Self::Hash(hasher) => hasher
                .update(bytes)
                .map_err(|_| storage_error(StorageErrorKind::CorruptData)),
        }
    }
}

fn walk_tombstone_preimage(
    write: &WriteTransaction,
    first: u64,
    last: u64,
    preimage: TombstoneSink<'_>,
) -> Result<RangeCounts, StorageError> {
    let commits = write.open_table(COMMITS).map_err(table_error)?;
    let (lower, upper) = tombstone_commit_bounds(&commits, first, last)?;
    let commit_rows = commits
        .range((Included(lower.as_slice()), Included(upper.as_slice())))
        .map_err(precommit_storage_error)?
        .map(|row| {
            row.map(|(key, value)| (key.value().to_vec(), value.value().to_vec()))
                .map_err(precommit_storage_error)
        });
    let events = write.open_table(EVENTS).map_err(table_error)?;
    let outbox = write.open_table(OUTBOX).map_err(table_error)?;
    let statuses = write.open_table(OUTBOX_STATUS).map_err(table_error)?;
    let (lower, upper) = event_keyed_range_bounds(first, last);
    let additional_rows = [
        (
            "events",
            events
                .range((Included(lower.as_slice()), Included(upper.as_slice())))
                .map_err(precommit_storage_error)?,
        ),
        (
            "outbox",
            outbox
                .range((Included(lower.as_slice()), Included(upper.as_slice())))
                .map_err(precommit_storage_error)?,
        ),
        (
            "outbox_status",
            statuses
                .range((Included(lower.as_slice()), Included(upper.as_slice())))
                .map_err(precommit_storage_error)?,
        ),
    ]
    .into_iter()
    .flat_map(|(label, rows)| {
        rows.map(move |row| {
            row.map(|(key, value)| (label, key.value().to_vec(), value.value().to_vec()))
                .map_err(precommit_storage_error)
        })
    });
    walk_tombstone_preimage_rows(first, last, commit_rows, additional_rows, preimage)
}

fn walk_tombstone_preimage_rows(
    first: u64,
    last: u64,
    commits: impl IntoIterator<Item = Result<(Vec<u8>, Vec<u8>), StorageError>>,
    additional: impl IntoIterator<Item = Result<(&'static str, Vec<u8>, Vec<u8>), StorageError>>,
    mut preimage: TombstoneSink<'_>,
) -> Result<RangeCounts, StorageError> {
    preimage.append(b"riffdb.history-tombstone-content/v1\0")?;
    preimage.append(&first.to_be_bytes())?;
    preimage.append(&last.to_be_bytes())?;
    let mut counts = RangeCounts::default();
    let mut segment_event_ids = BTreeSet::new();

    for row in commits {
        let (key, value) = row?;
        let physical_sequence = decode_application_sequence_key(key.as_slice())
            .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
        match crate::history_stub::decode_segment_value(value.as_slice()) {
            Ok(segment) => {
                let segment = segment.into_parts().0;
                if segment.first_commit_sequence() != physical_sequence {
                    return Err(storage_error(StorageErrorKind::CorruptData));
                }
                for command in segment.commands() {
                    let sequence = command.commit_sequence().get();
                    if sequence < first || sequence > last {
                        continue;
                    }
                    let encoded = riffdb_storage_api::encode_command_capsule_v2(command)
                        .map_err(crate::error::codec_error)?;
                    append_tombstone_member(
                        &mut preimage,
                        b"commits",
                        &command.commit_sequence().to_be_bytes(),
                        encoded.as_bytes(),
                    )?;
                    counts.commits = counts
                        .commits
                        .checked_add(1)
                        .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
                    for event in command.events() {
                        if segment_event_ids.len()
                            >= riffdb_storage_api::MAX_CHANGELOG_FRAME_ENTRIES
                        {
                            return Err(storage_error(StorageErrorKind::LimitExceeded));
                        }
                        if !segment_event_ids.insert(event.event_id()) {
                            return Err(storage_error(StorageErrorKind::CorruptData));
                        }
                        let event_bytes = riffdb_storage_api::encode_durable_event_v1(event)
                            .map_err(crate::error::codec_error)?;
                        append_tombstone_member(
                            &mut preimage,
                            b"events",
                            &event.event_id().to_be_bytes(),
                            event_bytes.as_bytes(),
                        )?;
                        let intent = riffdb_storage_api::StoredOutboxIntentV1::new(event.clone());
                        let outbox_bytes = riffdb_storage_api::encode_outbox_intent_v1(&intent)
                            .map_err(crate::error::codec_error)?;
                        append_tombstone_member(
                            &mut preimage,
                            b"outbox",
                            &event.event_id().to_be_bytes(),
                            outbox_bytes.as_bytes(),
                        )?;
                        counts.events = counts
                            .events
                            .checked_add(1)
                            .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
                        counts.outbox = counts
                            .outbox
                            .checked_add(1)
                            .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
                    }
                }
            }
            Err(error)
                if error.kind()
                    == riffdb_storage_api::DurableCodecErrorKind::UnexpectedRecordType =>
            {
                let sequence = physical_sequence.get();
                if sequence < first || sequence > last {
                    continue;
                }
                append_tombstone_member(
                    &mut preimage,
                    b"commits",
                    key.as_slice(),
                    value.as_slice(),
                )?;
                counts.commits = counts
                    .commits
                    .checked_add(1)
                    .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
            }
            Err(error) => return Err(crate::error::codec_error(error)),
        }
    }
    for row in additional {
        let (label, key, value) = row?;
        let counter = match label {
            "events" => &mut counts.events,
            "outbox" => &mut counts.outbox,
            "outbox_status" => &mut counts.outbox_status,
            _ => return Err(storage_error(StorageErrorKind::InvariantViolation)),
        };
        let event_id = decode_event_key(key.as_slice())
            .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
        if label != "outbox_status" && segment_event_ids.contains(&event_id) {
            continue;
        }
        append_tombstone_member(
            &mut preimage,
            label.as_bytes(),
            key.as_slice(),
            value.as_slice(),
        )?;
        *counter = counter
            .checked_add(1)
            .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
    }
    Ok(counts)
}

fn tombstone_commit_bounds(
    commits: &impl ReadableTable<&'static [u8], &'static [u8]>,
    first: u64,
    last: u64,
) -> Result<([u8; 8], [u8; 8]), StorageError> {
    let first = CommitSequence::new(first)
        .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
    let last = CommitSequence::new(last)
        .filter(|last| *last >= first)
        .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
    let first_key = encode_application_sequence_key(first);
    let last_key = encode_application_sequence_key(last);
    // A segment is keyed by its first command, which may precede this subrange.
    // The exclusive offline gate and subsequent whole-table rewrite validation
    // still reject corrupt history before deletion is committed.
    let predecessor = commits
        .range((Unbounded, Included(first_key.as_slice())))
        .map_err(precommit_storage_error)?
        .next_back()
        .transpose()
        .map_err(precommit_storage_error)?;
    let lower = match predecessor {
        Some((key, _)) => encode_application_sequence_key(
            decode_application_sequence_key(key.value())
                .map_err(|_| storage_error(StorageErrorKind::CorruptData))?,
        ),
        None => first_key,
    };
    Ok((lower, last_key))
}

fn append_tombstone_member(
    preimage: &mut TombstoneSink<'_>,
    label: &[u8],
    key: &[u8],
    value: &[u8],
) -> Result<(), StorageError> {
    preimage.append(label)?;
    preimage.append(b"\0")?;
    preimage.append(key)?;
    preimage.append(
        &u64::try_from(value.len())
            .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?
            .to_be_bytes(),
    )?;
    preimage.append(value)
}

#[derive(Default)]
struct RetainedPrunePlanBudget {
    entries: usize,
    bytes: usize,
}

impl RetainedPrunePlanBudget {
    fn charge(&mut self, bytes: usize) -> Result<(), StorageError> {
        let entries = self
            .entries
            .checked_add(1)
            .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
        let bytes = self
            .bytes
            .checked_add(bytes)
            .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
        if entries > riffdb_storage_api::MAX_CHANGELOG_FRAME_ENTRIES
            || bytes > riffdb_storage_api::MAX_CHANGELOG_FRAME_BYTES
        {
            return Err(storage_error(StorageErrorKind::LimitExceeded));
        }
        self.entries = entries;
        self.bytes = bytes;
        Ok(())
    }
}

/// Aligns a prune ceiling down to `seg_first - 1` whenever `ceiling` falls
/// strictly inside a multi-command segment `[seg_first..=seg_last]` (`F-64`),
/// matching online retention and never splitting segments mid-way.
fn align_prune_ceiling_down_to_segment_boundary(
    read: &redb::ReadTransaction,
    ceiling: u64,
) -> Result<u64, StorageError> {
    let Some(ceiling_seq) = CommitSequence::new(ceiling) else {
        return Ok(ceiling);
    };
    let table = match read.open_table(COMMITS) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(ceiling),
        Err(error) => return Err(table_error(error)),
    };
    let end_key = encode_application_sequence_key(ceiling_seq);
    let Some(entry) = table
        .range(..=end_key.as_slice())
        .map_err(precommit_storage_error)?
        .next_back()
    else {
        return Ok(ceiling);
    };
    let (key, value) = entry.map_err(precommit_storage_error)?;
    let physical_sequence = decode_application_sequence_key(key.value())
        .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
    match crate::history_stub::decode_segment_value(value.value()) {
        Ok(segment) => {
            let segment = segment.into_parts().0;
            if segment.first_commit_sequence() != physical_sequence {
                return Err(storage_error(StorageErrorKind::CorruptData));
            }
            let seg_first = segment.first_commit_sequence().get();
            let seg_last = segment.last_commit_sequence().get();
            if seg_first <= ceiling && ceiling < seg_last {
                Ok(seg_first.saturating_sub(1))
            } else {
                Ok(ceiling)
            }
        }
        Err(error)
            if error.kind() == riffdb_storage_api::DurableCodecErrorKind::UnexpectedRecordType =>
        {
            Ok(ceiling)
        }
        Err(error) => Err(crate::error::codec_error(error)),
    }
}

fn align_prune_subrange_to_segment_boundary(
    read: &redb::ReadTransaction,
    first: u64,
    raw_last: u64,
    ceiling: u64,
) -> Result<u64, StorageError> {
    let Some(last_seq) = CommitSequence::new(raw_last) else {
        return Ok(raw_last);
    };
    let table = match read.open_table(COMMITS) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(raw_last),
        Err(error) => return Err(table_error(error)),
    };
    let end_key = encode_application_sequence_key(last_seq);
    let Some(entry) = table
        .range(..=end_key.as_slice())
        .map_err(precommit_storage_error)?
        .next_back()
    else {
        return Ok(raw_last);
    };
    let (key, value) = entry.map_err(precommit_storage_error)?;
    let physical_sequence = decode_application_sequence_key(key.value())
        .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
    match crate::history_stub::decode_segment_value(value.value()) {
        Ok(segment) => {
            let segment = segment.into_parts().0;
            if segment.first_commit_sequence() != physical_sequence {
                return Err(storage_error(StorageErrorKind::CorruptData));
            }
            let seg_first = segment.first_commit_sequence().get();
            let seg_last = segment.last_commit_sequence().get();
            if seg_first <= raw_last && raw_last < seg_last {
                // Avoid splitting a command segment across subrange chunks: a mid-segment
                // split forces rewriting every downstream segment's predecessor digest.
                if seg_last <= ceiling {
                    return Ok(seg_last);
                }
                if seg_first > first {
                    return Ok(seg_first - 1);
                }
            }
            Ok(raw_last)
        }
        Err(error)
            if error.kind() == riffdb_storage_api::DurableCodecErrorKind::UnexpectedRecordType =>
        {
            Ok(raw_last)
        }
        Err(error) => Err(crate::error::codec_error(error)),
    }
}

fn rewrite_pruned_command_segments(
    write: &mut WriteTransaction,
    first: u64,
    last: u64,
) -> Result<(), StorageError> {
    let mut table = write.open_table(COMMITS).map_err(table_error)?;
    let mut deletes = Vec::new();
    let mut replacements = Vec::new();
    // ADR-0420 decision 7: each removed or rewritten segment's locator rows
    // are deleted (and a rewrite's inserted) as the walk reaches it, so no
    // buffer grows with the pruned range.
    let mut budget = RetainedPrunePlanBudget::default();
    let mut rewritten_predecessor = None;
    let start_key = match CommitSequence::new(first) {
        Some(first_seq) => {
            let first_key = encode_application_sequence_key(first_seq);
            match table
                .range(..=first_key.as_slice())
                .map_err(precommit_storage_error)?
                .next_back()
            {
                Some(entry) => {
                    let (key, _) = entry.map_err(precommit_storage_error)?;
                    key.value().to_vec()
                }
                None => first_key.to_vec(),
            }
        }
        None => Vec::new(),
    };
    for entry in table
        .range(start_key.as_slice()..)
        .map_err(precommit_storage_error)?
    {
        let (key, value) = entry.map_err(precommit_storage_error)?;
        let physical_sequence = decode_application_sequence_key(key.value())
            .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
        match crate::history_stub::decode_segment_value(value.value()) {
            Ok(segment) => {
                let segment = segment.into_parts().0;
                if segment.first_commit_sequence() != physical_sequence {
                    return Err(storage_error(StorageErrorKind::CorruptData));
                }
                if segment.last_commit_sequence().get() < first {
                    continue;
                }
                if segment.last_commit_sequence().get() <= last {
                    budget.charge(key.value().len())?;
                    deletes.push(key.value().to_vec());
                    crate::command_locators::delete_segment_rows(
                        write.command_locator_transaction(),
                        &crate::command_locators::segment_rows(&segment)?,
                    )?;
                    continue;
                }
                let commands = if segment.first_commit_sequence().get() <= last {
                    segment
                        .commands()
                        .iter()
                        .filter(|command| command.commit_sequence().get() > last)
                        .cloned()
                        .collect::<Vec<_>>()
                } else if rewritten_predecessor.is_some() {
                    segment.commands().to_vec()
                } else {
                    break;
                };
                let predecessor =
                    rewritten_predecessor.or_else(|| segment.predecessor_segment_digest());
                let first_retained = commands
                    .first()
                    .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?
                    .commit_sequence();
                let manifest =
                    crate::application::build_command_segment_manifest(&commands, first_retained)?;
                let draft = riffdb_storage_api::StoredCommandSegmentV1::new(
                    segment.database_id(),
                    segment.history_incarnation(),
                    predecessor,
                    commands.clone(),
                    manifest.clone(),
                    riffdb_storage_api::CommandSegmentDigestV1::from_bytes([0; 32]),
                )
                .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
                let digest = riffdb_storage_api::command_segment_digest_v1(&draft);
                let rewritten = riffdb_storage_api::StoredCommandSegmentV1::new(
                    segment.database_id(),
                    segment.history_incarnation(),
                    predecessor,
                    commands,
                    manifest,
                    digest,
                )
                .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
                let encoded = riffdb_storage_api::encode_command_segment_v1(&rewritten)
                    .map_err(crate::error::codec_error)?;
                budget.charge(key.value().len())?;
                budget.charge(
                    8usize
                        .checked_add(encoded.as_bytes().len())
                        .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?,
                )?;
                deletes.push(key.value().to_vec());
                crate::command_locators::delete_segment_rows(
                    write.command_locator_transaction(),
                    &crate::command_locators::segment_rows(&segment)?,
                )?;
                crate::command_locators::insert_segment_rows(
                    write.command_locator_transaction(),
                    &crate::command_locators::segment_rows(&rewritten)?,
                )?;
                replacements.push((
                    encode_application_sequence_key(first_retained).to_vec(),
                    encoded.into_bytes(),
                ));
                rewritten_predecessor = Some(digest);
            }
            Err(error)
                if error.kind()
                    == riffdb_storage_api::DurableCodecErrorKind::UnexpectedRecordType =>
            {
                if physical_sequence.get() > last && rewritten_predecessor.is_none() {
                    break;
                }
                if physical_sequence.get() >= first && physical_sequence.get() <= last {
                    budget.charge(key.value().len())?;
                    deletes.push(key.value().to_vec());
                }
            }
            Err(error) => return Err(crate::error::codec_error(error)),
        }
    }
    for key in deletes {
        let _ = table
            .remove(key.as_slice())
            .map_err(precommit_storage_error)?;
    }
    for (key, value) in replacements {
        if table
            .insert(key.as_slice(), value.as_slice())
            .map_err(precommit_storage_error)?
            .is_some()
        {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
    }
    Ok(())
}

/// Exact inclusive bounds over 12-byte event keys `(sequence: u64, index: u32)`
/// for `[first, last]`. A 16-byte bound would sort every `(first, 0)` key BELOW
/// the lower bound (shorter keys with equal prefix sort first), silently
/// excluding index-0 rows from digest, count, and deletion.
fn event_keyed_range_bounds(first: u64, last: u64) -> ([u8; 12], [u8; 12]) {
    let mut lower = [0u8; 12];
    lower[..8].copy_from_slice(&first.to_be_bytes());
    let mut upper = [0xffu8; 12];
    upper[..8].copy_from_slice(&last.to_be_bytes());
    (lower, upper)
}

fn delete_event_keyed_range(
    write: &WriteTransaction,
    definition: TableDefinition<'_, &'static [u8], &'static [u8]>,
    first: u64,
    last: u64,
) -> Result<(), StorageError> {
    let mut table = write.open_table(definition).map_err(table_error)?;
    let (lower, upper) = event_keyed_range_bounds(first, last);
    let mut keys = Vec::new();
    let mut budget = RetainedPrunePlanBudget::default();
    for entry in table
        .range((Included(lower.as_slice()), Included(upper.as_slice())))
        .map_err(precommit_storage_error)?
    {
        let (key, _) = entry.map_err(precommit_storage_error)?;
        budget.charge(key.value().len())?;
        keys.push(key.value().to_vec());
    }
    for key in keys {
        let _ = table
            .remove(key.as_slice())
            .map_err(precommit_storage_error)?;
    }
    Ok(())
}

/// Verifies the tombstone chain covers `[1, watermark]` contiguously.
///
/// `chain_root_registry_digest` is the digest RECORDED in the watermark
/// record at rooting (ADR-0085 A2) — never the process's current digest.
/// Verifies: hash chain from the recorded root, contiguity, abutment at the
/// watermark, and count arithmetic (each range pruned exactly one commit per
/// sequence, so per-tombstone `commits_count == last - first + 1` and the
/// chain total equals the watermark).
pub(crate) fn verify_tombstone_chain(
    transaction: &redb::ReadTransaction,
    watermark: u64,
    chain_root_registry_digest: Option<SchemaHash>,
) -> Result<(), StorageError> {
    let table = transaction
        .open_table(HISTORY_TOMBSTONES)
        .map_err(table_error)?;
    if watermark == 0 {
        if table.len().map_err(precommit_storage_error)? != 0 {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        return Ok(());
    }
    // A pruned watermark without a recorded rooting digest cannot verify.
    let Some(root_digest) = chain_root_registry_digest else {
        return Err(storage_error(StorageErrorKind::CorruptData));
    };
    let mut expected_previous = Some(history_tombstone_chain_root(root_digest));
    let mut expected_first = 1u64;
    let mut last_seen = 0u64;
    let mut total_commits = 0u64;
    for entry in table.iter().map_err(precommit_storage_error)? {
        let (key, value) = entry.map_err(precommit_storage_error)?;
        let first_key = decode_application_sequence_key(key.value())
            .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
        let tombstone = decode_history_tombstone_v1(value.value())
            .map_err(crate::error::codec_error)?
            .into_parts()
            .0;
        if tombstone.first_sequence() != first_key.get()
            || tombstone.first_sequence() != expected_first
            || tombstone.previous_tombstone_hash() != expected_previous
        {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        let computed = tombstone
            .computed_hash()
            .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
        if computed != tombstone.tombstone_hash() {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        let range_size = tombstone
            .last_sequence()
            .checked_sub(tombstone.first_sequence())
            .and_then(|span| span.checked_add(1))
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        if tombstone.commits_count() != range_size {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        total_commits = total_commits
            .checked_add(range_size)
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        expected_previous = Some(tombstone.tombstone_hash());
        expected_first = tombstone
            .last_sequence()
            .checked_add(1)
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        last_seen = tombstone.last_sequence();
    }
    if last_seen != watermark || total_commits != watermark {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    Ok(())
}

/// The durable retention watermark inside one composite read view, 0 when
/// nothing was ever pruned. Scans classify their start against the view they
/// read, so an absent pruned row is typed pruned rather than corrupt.
pub(crate) fn watermark_at_access(
    access: &crate::store::RedbReadAccess,
) -> Result<u64, StorageError> {
    let Some(encoded) = access.read_value(
        crate::journal::JournalTable::Meta,
        META_RETENTION_WATERMARK.as_bytes(),
    )?
    else {
        return Ok(0);
    };
    let item = decode_retention_watermark_v1(&encoded).map_err(crate::error::codec_error)?;
    Ok(item.into_parts().0.watermark_sequence())
}

/// The durable retention watermark in one `META` table view, 0 when nothing
/// was ever pruned.
pub(crate) fn watermark_in_meta(
    meta: &impl ReadableTable<&'static str, &'static [u8]>,
) -> Result<u64, StorageError> {
    let Some(encoded) = meta
        .get(META_RETENTION_WATERMARK)
        .map_err(precommit_storage_error)?
    else {
        return Ok(0);
    };
    let item = decode_retention_watermark_v1(encoded.value()).map_err(crate::error::codec_error)?;
    Ok(item.into_parts().0.watermark_sequence())
}

/// Returns true when `sequence` is covered by the watermark (below-or-equal).
#[must_use]
pub(crate) const fn sequence_covered_by_watermark(sequence: u64, watermark: u64) -> bool {
    sequence > 0 && sequence <= watermark
}

#[cfg(test)]
mod tests {
    use super::sequence_covered_by_watermark;

    #[test]
    fn coverage_predicate_is_exact_below_or_equal_watermark() {
        // The single arbiter of "absence is tombstone-covered". Accepting
        // uncovered absence here would launder corruption into pruned truth.
        assert!(sequence_covered_by_watermark(1, 1));
        assert!(sequence_covered_by_watermark(1, 2));
        assert!(!sequence_covered_by_watermark(2, 1));
        assert!(!sequence_covered_by_watermark(1, 0));
        assert!(!sequence_covered_by_watermark(0, 5));
        assert!(!sequence_covered_by_watermark(0, 0));
    }
}
