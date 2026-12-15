//! Sealed logical Source transport over one actual admitted native observation.
//! Overlay precedence is used only by logical application/meta reads. Checkpoint
//! root validation always sees the unchanged checkpoint, never mixed frontiers.
#![allow(clippy::let_and_return)]
use super::*;
use crate::store::source_native_read::{OriginalNativeBase, SourceNativeReadTransaction};
use redb::TableHandle;
use riffdb_storage_api::{BorrowedOverlayPointV1, ProjectionSourceCommandReadV1};
#[cfg(any(test, feature = "projection-source-driver"))]
use riffdb_storage_api::{ChangelogHistoryStateV3, NativeCatalogOriginReferenceV1};

pub(crate) struct ScalarBytes {
    bytes: [u8; 512],
    len: usize,
}
impl ScalarBytes {
    fn copy(bytes: &[u8]) -> Result<Self, StorageError> {
        if bytes.len() > 512 {
            return Err(storage_error(StorageErrorKind::LimitExceeded));
        }
        let mut result = Self {
            bytes: [0; 512],
            len: bytes.len(),
        };
        result.bytes[..bytes.len()].copy_from_slice(bytes);
        Ok(result)
    }
    pub(crate) fn value(&self) -> &[u8] {
        &self.bytes[..self.len]
    }
}
pub(crate) struct OriginalLogicalRead<'read, 'context, 'ports> {
    native: SourceNativeReadTransaction<'read>,
    base: &'read OriginalNativeBase<'context, 'ports>,
    visits: u32,
}
impl Drop for OriginalLogicalRead<'_, '_, '_> {
    fn drop(&mut self) {}
}
impl<'context, 'ports> OriginalNativeBase<'context, 'ports> {
    pub(in crate::store) fn logical(
        &self,
    ) -> Result<OriginalLogicalRead<'_, 'context, 'ports>, StorageError> {
        Ok(OriginalLogicalRead {
            native: self.open()?,
            base: self,
            visits: 0,
        })
    }
}
impl OriginalLogicalRead<'_, '_, '_> {
    fn visit(&mut self) -> Result<(), StorageError> {
        // All loops outside this reader remain bounded by their existing role
        // inventories. This counts physical point/range probes, not DTOs.
        self.visits = self.visits.checked_add(1).ok_or_else(corrupt)?;
        Ok(())
    }
    pub(crate) fn context(&self) -> &OriginalSourceReadContext<'_> {
        self.base.context()
    }
    pub(crate) fn checkpoint_meta(
        &mut self,
        key: &str,
    ) -> Result<Option<ScalarBytes>, StorageError> {
        self.visit()?;
        let mut table = self.native.open_str_table(META.name())?;
        let result = table
            .get(key)?
            .map(|row| ScalarBytes::copy(row.value()))
            .transpose();
        result
    }
    #[cfg(any(test, feature = "projection-source-driver"))]
    pub(crate) fn checkpoint_meta_present(&mut self, key: &str) -> Result<bool, StorageError> {
        self.visit()?;
        let mut table = self.native.open_str_table(META.name())?;
        Ok(table.get(key)?.is_some())
    }
    #[cfg(any(test, feature = "projection-source-driver"))]
    pub(crate) fn checkpoint_table_present(&mut self, name: &str) -> Result<bool, StorageError> {
        self.visit()?;
        Ok(self.native.optional_bytes_table(name)?.is_some())
    }
    #[cfg(any(test, feature = "projection-source-driver"))]
    pub(crate) fn checkpoint_table_empty(&mut self, name: &str) -> Result<bool, StorageError> {
        self.visit()?;
        let mut table = self.native.open_bytes_table(name)?;
        let mut range = table.range_from(None)?;
        Ok(range.next()?.is_none())
    }
    fn required_meta(&mut self, key: &str) -> Result<ScalarBytes, StorageError> {
        self.checkpoint_meta(key)?.ok_or_else(corrupt)
    }
    fn logical_meta(&mut self, key: &str) -> Result<Option<ScalarBytes>, StorageError> {
        if let Some(view) = self.base.composite() {
            match view.overlay().borrowed_provider_point_v1(
                riffdb_storage_api::CompositeTableV1::Meta,
                key.as_bytes(),
            ) {
                BorrowedOverlayPointV1::Tombstone => return Ok(None),
                BorrowedOverlayPointV1::Value(value) => return ScalarBytes::copy(value).map(Some),
                BorrowedOverlayPointV1::Checkpoint => {}
            }
        }
        self.checkpoint_meta(key)
    }
    #[cfg(any(test, feature = "projection-source-driver"))]
    pub(in crate::store) fn selected_source_object(
        &mut self,
        identity: &riffdb_types::ProjectionIdentity,
    ) -> Result<
        Option<(
            riffdb_storage_api::ProjectionSourceRootV1,
            riffdb_storage_api::ProjectionSourceObjectV1,
        )>,
        StorageError,
    > {
        let budget = self.context().budget();
        if let Some(access) = self.base.read_access() {
            return crate::source_reader::read_selected_source(access.deref(), identity, budget);
        }
        let access = self.context().ports().begin_composite_read()?;
        crate::source_reader::read_selected_source(access.deref(), identity, budget)
    }
    pub(in crate::store) fn watermark(&mut self) -> Result<u64, StorageError> {
        self.logical_meta(crate::layout::META_RETENTION_WATERMARK)?
            .map(|row| {
                riffdb_storage_api::proto_codec::decode_retention_watermark_v1(row.value())
                    .map(|d| d.value().watermark_sequence())
                    .map_err(crate::error::codec_error)
            })
            .transpose()
            .map(|v| v.unwrap_or(0))
    }
    #[cfg(any(test, feature = "projection-source-driver"))]
    pub(in crate::store) fn history_position(
        &mut self,
    ) -> Result<ChangelogHistoryStateV3, StorageError> {
        if let Some(view) = self.base.composite() {
            return crate::changelog_v3_cursor::capture_history_position_v1_from_composite(view);
        }
        let key = riffdb_storage_api::AuthoritativeNamespaceV1::ChangelogHistoryState
            .metadata_key()
            .ok_or_else(corrupt)?;
        riffdb_storage_api::proto_codec::decode_changelog_history_state_v3(
            self.required_meta(key)?.value(),
        )
        .map(|d| *d.value())
        .map_err(crate::error::codec_error)
    }
    #[cfg(any(test, feature = "projection-source-driver"))]
    pub(in crate::store) fn verified_history(
        &mut self,
    ) -> Result<ChangelogHistoryStateV3, StorageError> {
        let checkpoint =
            crate::changelog_v3_roots::read_native_source_roots(self)?.ok_or_else(corrupt)?;
        if let Some(view) = self.base.composite() {
            crate::changelog_v3_cursor::validate_source_composite_suffix_v1(
                view,
                checkpoint,
                self.context(),
            )
        } else {
            Ok(checkpoint)
        }
    }
    #[cfg(any(test, feature = "projection-source-driver"))]
    pub(in crate::store) fn tentative_locator(
        &mut self,
        history: ChangelogHistoryStateV3,
    ) -> Result<riffdb_types::ProjectionSourceLocatorV1, StorageError> {
        let key = riffdb_storage_api::AuthoritativeNamespaceV3::ProjectionSourceAllocator
            .metadata_key()
            .ok_or_else(corrupt)?;
        let row = self.logical_meta(key)?.ok_or_else(unavailable)?;
        let value=*riffdb_storage_api::proto_codec::decode_projection_checkpoint_ordinal_allocator_inline_v1(row.value())
            .map_err(crate::error::codec_error)?.value();
        let incarnation = history.lineage().history_incarnation();
        if value.allocation_history_incarnation() != incarnation {
            return Err(unavailable());
        }
        let riffdb_storage_api::ProjectionCheckpointOrdinalPositionV1::Next(ordinal) =
            value.position()
        else {
            return Err(unavailable());
        };
        riffdb_types::ProjectionSourceLocatorV1::new(
            history.lineage().database_id(),
            incarnation,
            ordinal,
        )
        .ok_or_else(unavailable)
    }
    #[cfg(any(test, feature = "projection-source-driver"))]
    pub(in crate::store) fn pointer(
        &mut self,
        admitted: riffdb_storage_api::proto_codec::ProjectionSourceActiveCatalogDecodeAdmissionV1,
    ) -> Result<
        riffdb_types::ProjectionSourceWorkAllocationV1<riffdb_storage_api::ActiveCatalogPointerV1>,
        StorageError,
    > {
        self.visit()?;
        let mut table = self
            .native
            .open_bytes_table(crate::layout::CATALOG_ACTIVE.name())?;
        let row = table
            .get(crate::layout::CATALOG_ACTIVE_KEY.as_slice())?
            .ok_or_else(unavailable)?;
        admitted
            .decode(row.value())
            .map(|d| d.into_parts().0)
            .map_err(super::source_original_metadata::source_record_error)
    }
    #[cfg(any(test, feature = "projection-source-driver"))]
    pub(in crate::store) fn checked_origin(
        &mut self,
    ) -> Result<NativeCatalogOriginReferenceV1, StorageError> {
        // The owner is selected only from this context; never from IDs/arguments.
        let base = self.base;
        let owner = &base.context().ports().shared.database;
        let key = crate::native_source_fresh::source_origin_anchor_key_v1(owner)?;
        let catalog = self.required_meta(
            riffdb_storage_api::AuthoritativeNamespaceV1::AuthoritativeStateCatalog
                .metadata_key()
                .ok_or_else(corrupt)?,
        )?;
        let incarnation = self.required_meta(META_HISTORY_INCARNATION)?;
        let epoch = self.required_meta(
            riffdb_storage_api::AuthoritativeNamespaceV1::LeadershipEpoch
                .metadata_key()
                .ok_or_else(corrupt)?,
        )?;
        self.visit()?;
        let mut table = self.native.open_bytes_table(crate::layout::AUDIT.name())?;
        let row = table.get(&key)?.ok_or_else(corrupt)?;
        // Existing context verifies exact canonical original artifact/stamps.
        // This read cannot install a context or transfer one to another engine.
        crate::native_source_fresh::checked_source_origin_controls_v1(
            owner,
            &key,
            row.value(),
            catalog.value(),
            incarnation.value(),
            epoch.value(),
        )
    }
    #[cfg(any(test, feature = "projection-source-driver"))]
    pub(crate) fn validate_checkpoint_source_allocator(
        &mut self,
        catalog: [u8; 32],
        incarnation: u64,
    ) -> Result<(), StorageError> {
        let key = riffdb_storage_api::AuthoritativeNamespaceV3::ProjectionSourceAllocator
            .metadata_key()
            .ok_or_else(corrupt)?;
        self.visit()?;
        let mut table = self.native.open_str_table(META.name())?;
        let row = table.get(key)?;
        crate::changelog_v3_roots::validate_source_allocator_value(
            catalog,
            incarnation,
            row.as_ref().map(|v| v.value()),
        )
    }
    #[cfg(any(test, feature = "projection-source-driver"))]
    pub(crate) fn checkpoint_admission(
        &mut self,
    ) -> Result<Option<riffdb_storage_api::ReplicationPrimaryAdmissionV1>, StorageError> {
        self.visit()?;
        let mut table = self.native.open_str_table(META.name())?;
        let result = table
            .get(crate::primary_admission_roots::key()?)?
            .map(|row| {
                riffdb_storage_api::proto_codec::decode_replication_primary_admission(row.value())
                    .map(|d| d.value().clone())
                    .map_err(crate::error::codec_error)
            })
            .transpose();
        result
    }
    #[cfg(any(test, feature = "projection-source-driver"))]
    pub(crate) fn validate_checkpoint_terminal(
        &mut self,
        history: ChangelogHistoryStateV3,
    ) -> Result<(), StorageError> {
        self.visit()?;
        let source = self.base.context();
        let mut table = self
            .native
            .open_bytes_table(crate::changelog_v3_activation::HISTORY.name())?;
        let row = table
            .get(history.tail().sequence().get().to_be_bytes().as_slice())?
            .ok_or_else(corrupt)?;
        source.validate_terminal(row.value(), history)
    }
    pub(in crate::store) fn validate_cursor_origin(
        &mut self,
        prefix: &OriginalPrefixRetentionLease,
    ) -> Result<(), StorageError> {
        let ports = self.base.context().ports();
        if !prefix.belongs_to_ports(ports)
            || !ports.shared.is_source_mode()
            || ports.shared.write_fenced.load(Ordering::Acquire)
        {
            return Err(unavailable());
        }
        let lineage = prefix.captured_history().lineage();
        let database = *crate::codec::decode_database_identity_v1(
            self.required_meta(META_DATABASE_ID)?.value(),
        )?
        .value();
        let incarnation = *crate::codec::decode_history_incarnation_v1(
            self.required_meta(META_HISTORY_INCARNATION)?.value(),
        )?
        .value();
        let epoch = *riffdb_storage_api::proto_codec::decode_leadership_epoch_v1(
            self.required_meta(
                riffdb_storage_api::AuthoritativeNamespaceV1::LeadershipEpoch
                    .metadata_key()
                    .ok_or_else(corrupt)?,
            )?
            .value(),
        )
        .map_err(crate::error::codec_error)?
        .value();
        let catalog = crate::primary_admission_roots::catalog_digest(
            self.required_meta(
                riffdb_storage_api::AuthoritativeNamespaceV1::AuthoritativeStateCatalog
                    .metadata_key()
                    .ok_or_else(corrupt)?,
            )?
            .value(),
        )?;
        if database != lineage.database_id()
            || incarnation != lineage.history_incarnation()
            || epoch != lineage.leadership_epoch()
            || catalog != lineage.catalog_digest()
        {
            return Err(unavailable());
        }
        if self.watermark()? > prefix.base_through() {
            return Err(storage_error(StorageErrorKind::HistoryPruned));
        }
        Ok(())
    }
    pub(in crate::store) fn command_covering(
        &mut self,
        target: CommitSequence,
    ) -> Result<(CommitSequence, ProjectionSourceCommandReadV1), StorageError> {
        let upper = target.get().saturating_add(1).to_be_bytes();
        let owned_access;
        let access = match self.base.read_access() {
            Some(access) => access,
            None => {
                owned_access = self.context().ports().begin_composite_read()?;
                &owned_access
            }
        };
        let mut rows =
            access.read_range_reverse(crate::journal::JournalTable::Commits, &[], &upper, 1)?;
        let (raw_key, raw_value) = rows.pop().ok_or_else(corrupt)?;
        let physical =
            crate::keys::decode_application_sequence_key(&raw_key).map_err(|_| corrupt())?;
        if physical > target {
            return Err(corrupt());
        }
        let graph = self.context().decode_command_at(&raw_value, physical)?;
        Ok((physical, graph))
    }
    pub(in crate::store) fn command(
        &mut self,
        physical: CommitSequence,
    ) -> Result<ProjectionSourceCommandReadV1, StorageError> {
        let key = crate::keys::encode_application_sequence_key(physical);
        if let Some(view) = self.base.composite() {
            match view
                .overlay()
                .borrowed_provider_point_v1(riffdb_storage_api::CompositeTableV1::Commits, &key)
            {
                BorrowedOverlayPointV1::Tombstone => return Err(corrupt()),
                BorrowedOverlayPointV1::Value(value) => {
                    return self.context().decode_command_at(value, physical);
                }
                BorrowedOverlayPointV1::Checkpoint => {}
            }
        }
        self.visit()?;
        let mut table = self
            .native
            .open_bytes_table(crate::layout::COMMITS.name())?;
        let mut range = table.range_from(Some(&key))?;
        let row = range.next()?.ok_or_else(corrupt)?;
        if row.key() != key {
            return Err(corrupt());
        }
        self.base.context().decode_command_at(row.value(), physical)
    }
    pub(in crate::store) fn join_event(
        &mut self,
        graph: &mut ProjectionSourceCommandReadV1,
        index: usize,
    ) -> Result<(), StorageError> {
        let key = crate::keys::encode_event_key(graph.required_events()[index].event_id());
        if let Some(view) = self.base.composite() {
            match view
                .overlay()
                .borrowed_provider_point_v1(riffdb_storage_api::CompositeTableV1::Events, &key)
            {
                BorrowedOverlayPointV1::Tombstone => return Err(corrupt()),
                BorrowedOverlayPointV1::Value(value) => {
                    return graph.accept_event_canonical(value).map_err(source_error);
                }
                BorrowedOverlayPointV1::Checkpoint => {}
            }
        }
        self.visit()?;
        let mut table = self.native.open_bytes_table(crate::layout::EVENTS.name())?;
        let row = table.get(&key)?.ok_or_else(corrupt)?;
        graph
            .accept_event_canonical(row.value())
            .map_err(source_error)
    }

    /// Returns `true` when authoritative `HISTORY_TOMBSTONES` contiguously cover
    /// `(after_exclusive + 1)..=through_inclusive` and every covering tombstone
    /// records `events_count == 0` (`ADR-0392` D7).
    #[cfg(any(test, feature = "projection-source-driver"))]
    pub(in crate::store) fn pruned_range_is_event_free(
        &mut self,
        after_exclusive: u64,
        through_inclusive: u64,
    ) -> Result<bool, StorageError> {
        if through_inclusive <= after_exclusive {
            return Ok(true);
        }
        let owned_access;
        let access = match self.base.read_access() {
            Some(access) => access,
            None => {
                owned_access = self.context().ports().begin_composite_read()?;
                &owned_access
            }
        };
        pruned_range_is_event_free_access(access, after_exclusive, through_inclusive)
    }
}

/// Returns `true` when authoritative `HISTORY_TOMBSTONES` in `access` contiguously
/// cover `(after_exclusive + 1)..=through_inclusive` and every covering tombstone
/// records `events_count == 0` (`ADR-0392` D7).
pub(crate) fn pruned_range_is_event_free_access(
    access: &crate::store::RedbReadAccess,
    after_exclusive: u64,
    through_inclusive: u64,
) -> Result<bool, StorageError> {
    const PAGE_ROWS: usize = 64;
    if through_inclusive <= after_exclusive {
        return Ok(true);
    }
    let Some(first_needed) = after_exclusive.checked_add(1) else {
        return Ok(false);
    };
    let mut covered = after_exclusive;
    let mut lower_bound = first_needed;

    if after_exclusive > 0 {
        let Some(reverse_upper) = first_needed.checked_add(1) else {
            return Ok(false);
        };
        let rows = access.read_range_reverse(
            crate::journal::JournalTable::HistoryTombstones,
            &[],
            &reverse_upper.to_be_bytes(),
            1,
        )?;
        if let Some((row_key, row_value)) = rows.first() {
            let tombstone =
                riffdb_storage_api::proto_codec::decode_history_tombstone_v1(row_value.as_ref())
                    .map_err(crate::error::codec_error)?
                    .into_parts()
                    .0;
            if row_key.as_ref() != tombstone.first_sequence().to_be_bytes() {
                return Err(corrupt());
            }
            if tombstone.last_sequence() >= first_needed {
                if tombstone.events_count() != 0 {
                    return Ok(false);
                }
                covered = tombstone.last_sequence();
                if covered >= through_inclusive {
                    return Ok(true);
                }
                let Some(next) = covered.checked_add(1) else {
                    return Ok(false);
                };
                lower_bound = next;
            }
        }
    }

    let Some(end_exclusive) = through_inclusive.checked_add(1) else {
        return Ok(false);
    };
    let end_bytes = end_exclusive.to_be_bytes();
    while covered < through_inclusive {
        let rows = access.read_range(
            crate::journal::JournalTable::HistoryTombstones,
            &lower_bound.to_be_bytes(),
            &end_bytes,
            PAGE_ROWS,
        )?;
        if rows.is_empty() {
            return Ok(false);
        }
        for (row_key, row_value) in rows {
            let tombstone =
                riffdb_storage_api::proto_codec::decode_history_tombstone_v1(row_value.as_ref())
                    .map_err(crate::error::codec_error)?
                    .into_parts()
                    .0;
            if row_key.as_ref() != tombstone.first_sequence().to_be_bytes() {
                return Err(corrupt());
            }
            let Some(expected_first) = covered.checked_add(1) else {
                return Ok(false);
            };
            if tombstone.first_sequence() != expected_first {
                return Ok(false);
            }
            if tombstone.events_count() != 0 {
                return Ok(false);
            }
            covered = tombstone.last_sequence();
            if covered >= through_inclusive {
                return Ok(true);
            }
        }
        let Some(next) = covered.checked_add(1) else {
            return Ok(false);
        };
        lower_bound = next;
    }
    Ok(true)
}
fn corrupt() -> StorageError {
    storage_error(StorageErrorKind::CorruptData)
}
fn unavailable() -> StorageError {
    storage_error(StorageErrorKind::Unavailable)
}
fn source_error(e: riffdb_storage_api::ProjectionSourceRecordDecodeErrorV1) -> StorageError {
    if matches!(
        e,
        riffdb_storage_api::ProjectionSourceRecordDecodeErrorV1::AdmissionUnavailable
    ) {
        unavailable()
    } else {
        corrupt()
    }
}
