//! Closed, disposable canonical staging. No evaluation or publication authority.
//!
//! The named whole-redb reservation is tied to the pinned implementation census.
//! Raw database/transaction/backend/page handles never leave this module family.

use super::{SourceOwnedStagingBackend, SourceStagingDiskOwner, integrity, limit, unavailable};
use crate::store::OriginalPrefixRetentionLease;
use redb::{Database, Durability, TableDefinition};
use riffdb_storage_api::{
    CheckedProjectionSchema, EncodedPageItem, ProjectionSourceRowV1, StorageError,
};
use riffdb_types::{
    CommitSequence, ProjectionGeneration, ProjectionGroupKey, ProjectionSourceLocatorV1,
    ProjectionSourceWorkAllocationV1, ProjectionSourceWorkReservationV1,
    ProjectionSourceWorkingBudgetV1,
};
use std::{marker::PhantomData, rc::Rc, sync::atomic::Ordering};

#[cfg(all(test, feature = "projection-source-driver"))]
#[path = "source_staging_map_evaluate.rs"]
mod test_evaluate;
#[cfg(all(test, feature = "projection-source-driver"))]
pub(crate) use test_evaluate::SourceStageEvaluationError;
#[path = "source_staging_map_update.rs"]
mod update;
pub(crate) use update::SourceStageUpdate;
#[path = "source_staging_map_cursor.rs"]
mod cursor;
pub(crate) use cursor::{SourceStageCursor, SourceStagedRow};

pub(crate) const REDB_WORKING_BYTES: u64 = 40 * 1024 * 1024;
const CACHE_BYTES: usize = 8 * 1024 * 1024;
const ROWS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("source_rows_v1");
const PROGRESS: TableDefinition<u8, u64> = TableDefinition::new("source_progress_v1");

pub(crate) struct SourceStageMap<'stage, 'work, 'schema> {
    // Physical destruction order is part of admission: redb/cache before disk
    // cleanup, and the complete redb reservation last. No alias can escape.
    database: Option<Database>,
    disk: SourceStagingDiskOwner<'stage, 'work>,
    schema: &'schema CheckedProjectionSchema,
    prefix: &'work OriginalPrefixRetentionLease,
    tentative_locator: ProjectionSourceLocatorV1,
    budget: ProjectionSourceWorkingBudgetV1,
    applied: Option<CommitSequence>,
    rows: u32,
    #[cfg(test)]
    partial_finishes: u32,
    encoded_bytes: u64,
    // One executing worker/thread, including drop. This is not a timer or task.
    _single_thread: PhantomData<Rc<()>>,
    _memory: ProjectionSourceWorkReservationV1,
}

impl<'stage, 'work, 'schema> SourceStageMap<'stage, 'work, 'schema> {
    pub(crate) fn new(
        owned: SourceOwnedStagingBackend<'stage, 'work>,
        schema: &'schema CheckedProjectionSchema,
        prefix: &'work OriginalPrefixRetentionLease,
    ) -> Result<Self, StorageError> {
        let tentative = prefix.tentative_source_locator().ok_or_else(unavailable)?;
        Self::create(owned, schema, prefix, tentative)
    }

    // Structural-map qualification only. Old pre-activation fixtures have no
    // allocator; this cannot mint a worker candidate or assigned locator.
    #[cfg(test)]
    pub(crate) fn new_structural(
        owned: SourceOwnedStagingBackend<'stage, 'work>,
        schema: &'schema CheckedProjectionSchema,
        prefix: &'work OriginalPrefixRetentionLease,
        tentative: ProjectionSourceLocatorV1,
    ) -> Result<Self, StorageError> {
        Self::create(owned, schema, prefix, tentative)
    }

    fn create(
        owned: SourceOwnedStagingBackend<'stage, 'work>,
        schema: &'schema CheckedProjectionSchema,
        prefix: &'work OriginalPrefixRetentionLease,
        tentative_locator: ProjectionSourceLocatorV1,
    ) -> Result<Self, StorageError> {
        // Exact capture-object binding is stronger than coincident lineage or
        // budget limits. Check before any redb reservation or construction.
        match &owned.disk._job._admission {
            super::StageAdmission::Combined { _slot: slot } if slot.matches_prefix(prefix) => {}
            _ => return Err(integrity()),
        }
        let history = prefix.captured_history();
        if history.lineage().database_id() != tentative_locator.database_id()
            || history.lineage().history_incarnation()
                != tentative_locator.allocation_history_incarnation()
            || history.tail().frontier().application() != Some(prefix.captured_through())
        {
            return Err(integrity());
        }
        super::cancelled(&owned.disk._job.cancellation)?;
        let budget = owned.disk._job.budget.clone();
        // This must precede Builder, Database, tables, cache or redb file writes.
        // Locals also destroy a failed/partial Database and custody before memory.
        let memory = budget
            .reserve(REDB_WORKING_BYTES)
            .map_err(|_| unavailable())?;
        let SourceOwnedStagingBackend { backend, disk } = owned;
        let mut builder = Database::builder();
        builder.set_cache_size(CACHE_BYTES);
        let database = builder
            .create_with_backend(backend)
            .map_err(|_| unavailable())?;
        {
            let mut write = database.begin_write().map_err(|_| unavailable())?;
            write
                .set_durability(Durability::None)
                .map_err(|_| unavailable())?;
            {
                let _rows = write.open_table(ROWS).map_err(|_| unavailable())?;
                let mut progress = write.open_table(PROGRESS).map_err(|_| unavailable())?;
                for key in [0_u8, 1, 2] {
                    progress.insert(key, 0).map_err(|_| unavailable())?;
                }
            }
            write.commit().map_err(|_| unavailable())?;
        }
        Ok(Self {
            database: Some(database),
            disk,
            schema,
            prefix,
            tentative_locator,
            budget,
            applied: None,
            rows: 0,
            #[cfg(test)]
            partial_finishes: 0,
            encoded_bytes: 0,
            _single_thread: PhantomData,
            _memory: memory,
        })
    }

    /// Preloads all canonical rows of a verified prior published source object
    /// into this empty staging map in bounded 128-row / 4 MiB pages, verifying
    /// the prior object's complete `ProjectionSourceRowRootV1` before advancing
    /// the staging map's applied frontier to `prior.descriptor().applied_through()`.
    pub(crate) fn preload_prior_source_rows(
        &mut self,
        ports: &crate::RedbOperationalPorts,
        prior: &riffdb_storage_api::ProjectionSourceObjectV1,
    ) -> Result<(), StorageError> {
        use std::ops::Deref as _;
        if self.applied.is_some() || self.rows != 0 || self.encoded_bytes != 0 {
            return Err(integrity());
        }
        let descriptor = prior.descriptor();
        if prior.lifecycle() != riffdb_storage_api::ProjectionSourceLifecycleV1::Published
            || descriptor.reference().identity() != self.schema.identity()
            || descriptor.applied_through() > self.prefix.captured_through()
        {
            return Err(integrity());
        }
        let access = ports.begin_composite_read()?;
        // Verify complete integrity of the prior source object before trusting
        // any of its rows to seed the next incremental candidate (ADR-0324 D6).
        crate::source_reader::verify_source_object_integrity(
            access.deref(),
            descriptor,
            self.schema,
            &self.budget,
        )?;
        let mut after: Option<Vec<u8>> = None;
        loop {
            let page = crate::source_reader::scan_source_rows_page(
                access.deref(),
                descriptor,
                self.schema,
                &self.budget,
                after.as_deref(),
                usize::from(riffdb_storage_api::MAX_PROJECTION_SOURCE_STEP_ROWS),
                usize::try_from(riffdb_storage_api::MAX_PROJECTION_SOURCE_STEP_BYTES)
                    .unwrap_or(4 * 1024 * 1024),
            )?;
            if !page.rows.is_empty() {
                let schema = self.schema;
                let tentative_locator = self.tentative_locator;
                let budget = self.budget.clone();
                let mut update = self.begin_update()?;
                for entry in &page.rows {
                    let raw_key = schema
                        .group_key(ProjectionGeneration::first(), entry.row.group_values())
                        .map_err(|_| integrity())?;
                    // Reparse group keys into fresh Source-owned storage so no
                    // foreign catalog Arc backing is settled into the working budget.
                    let key_for_row = ProjectionGroupKey::from_bytes(raw_key.as_bytes().to_vec())
                        .map_err(|_| integrity())?;
                    let key_for_put = ProjectionGroupKey::from_bytes(raw_key.as_bytes().to_vec())
                        .map_err(|_| integrity())?;
                    let restamped = ProjectionSourceRowV1::new(
                        schema,
                        tentative_locator,
                        descriptor.applied_through(),
                        key_for_row,
                        entry.row.measures().clone(),
                        entry.row.last_changed_sequence(),
                    )
                    .map_err(|_| integrity())?;
                    let key_bytes_bound = riffdb_types::owned_allocation_capacity_bound_v1(
                        raw_key.as_bytes().len(),
                        std::mem::align_of::<u8>(),
                    )
                    .map_err(|_| unavailable())?;
                    let row_bound = ProjectionSourceRowV1::stored_parts_work_bound_v1(
                        restamped.group_values(),
                        restamped.measures(),
                    )
                    .map_err(|_| unavailable())?
                    .checked_add(riffdb_types::OWNED_CAPACITY_INSPECTION_SCRATCH_BYTES_V1)
                    .and_then(|n| {
                        n.checked_add(std::mem::size_of::<ProjectionSourceRowV1>() as u64)
                    })
                    .and_then(|n| n.checked_add(key_bytes_bound))
                    .and_then(|n| n.checked_add(4096))
                    .ok_or_else(unavailable)?;
                    let work = budget.reserve(row_bound).map_err(|_| unavailable())?;
                    let allocated = work
                        .settle_shared_value(restamped)
                        .map_err(|_| unavailable())?;
                    let key_work = ProjectionSourceRowV1::stored_parts_work_bound_v1(
                        allocated.group_values(),
                        allocated.measures(),
                    )
                    .map_err(|_| unavailable())?
                    .checked_add(riffdb_types::OWNED_CAPACITY_INSPECTION_SCRATCH_BYTES_V1)
                    .and_then(|n| n.checked_add(std::mem::size_of::<ProjectionGroupKey>() as u64))
                    .and_then(|n| n.checked_add(key_bytes_bound))
                    .and_then(|n| n.checked_add(4096))
                    .ok_or_else(unavailable)?;
                    let key_res = budget.reserve(key_work).map_err(|_| unavailable())?;
                    let key_alloc = key_res
                        .settle_shared_value(key_for_put)
                        .map_err(|_| unavailable())?;
                    if !update.can_fit_put(&key_alloc, &allocated)? {
                        update.finish(None)?;
                        update = self.begin_update()?;
                    }
                    update.put(&allocated)?;
                }
                update.finish(None)?;
            }
            if page.complete {
                break;
            }
            after = page.rows.last().map(|r| r.raw_key.clone());
        }
        // Record the preloaded prior source frontier in PROGRESS.
        let applied = descriptor.applied_through();
        {
            let mut write = self.active()?.begin_write().map_err(|_| unavailable())?;
            write
                .set_durability(Durability::None)
                .map_err(|_| unavailable())?;
            {
                let mut progress = write.open_table(PROGRESS).map_err(|_| unavailable())?;
                progress
                    .insert(0, applied.get())
                    .map_err(|_| unavailable())?;
                progress
                    .insert(1, u64::from(self.rows))
                    .map_err(|_| unavailable())?;
                progress
                    .insert(2, self.encoded_bytes)
                    .map_err(|_| unavailable())?;
            }
            write.commit().map_err(|_| unavailable())?;
        }
        self.applied = Some(applied);
        Ok(())
    }

    /// Advances the staging map's applied frontier across a verified zero-event
    /// pruned prefix (`ADR-0392` D7) whose authoritative tombstones record
    /// `events_count == 0`, so no projection group changes occurred in that range.
    pub(crate) fn advance_event_free_pruned_prefix(
        &mut self,
        base_through: CommitSequence,
    ) -> Result<(), StorageError> {
        if base_through > self.prefix.captured_through()
            || self.applied.is_some_and(|current| current >= base_through)
        {
            return Err(integrity());
        }
        let mut write = self.active()?.begin_write().map_err(|_| unavailable())?;
        write
            .set_durability(Durability::None)
            .map_err(|_| unavailable())?;
        {
            let mut progress = write.open_table(PROGRESS).map_err(|_| unavailable())?;
            progress
                .insert(0, base_through.get())
                .map_err(|_| unavailable())?;
            progress
                .insert(1, u64::from(self.rows))
                .map_err(|_| unavailable())?;
            progress
                .insert(2, self.encoded_bytes)
                .map_err(|_| unavailable())?;
        }
        write.commit().map_err(|_| unavailable())?;
        self.applied = Some(base_through);
        Ok(())
    }

    pub(crate) fn begin_update(
        &mut self,
    ) -> Result<SourceStageUpdate<'_, 'stage, 'work, 'schema>, StorageError> {
        let result = self
            .active()
            .and_then(|database| database.begin_write().map_err(|_| unavailable()))
            .and_then(|mut transaction| {
                transaction
                    .set_durability(Durability::None)
                    .map_err(|_| unavailable())?;
                Ok(transaction)
            });
        match result {
            Ok(transaction) => Ok(SourceStageUpdate::new(transaction, self)),
            Err(error) => {
                self.retire();
                Err(error)
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn partial_finishes_for_test(&self) -> u32 {
        self.partial_finishes
    }

    #[cfg(test)]
    pub(crate) fn applied_for_test(&self) -> Option<CommitSequence> {
        self.applied
    }

    pub(crate) fn freeze(
        mut self,
    ) -> Result<SourceFrozenStage<'stage, 'work, 'schema>, StorageError> {
        if self.active().is_err() || self.applied != Some(self.prefix.captured_through()) {
            self.retire();
            return Err(integrity());
        }
        Ok(SourceFrozenStage { map: self })
    }

    fn active(&self) -> Result<&Database, StorageError> {
        if self.disk._job.cancellation.load(Ordering::Acquire) {
            return Err(unavailable());
        }
        self.database.as_ref().ok_or_else(unavailable)
    }

    fn retire(&mut self) {
        // Caller must drop transaction/range/page owners first. They are sealed
        // inside this module family and never returned to evaluation code.
        drop(self.database.take());
    }

    fn checked_key(&self, key: &ProjectionGroupKey) -> Result<(), StorageError> {
        if key.identity() != self.schema.identity()
            || key.generation() != ProjectionGeneration::first()
        {
            return Err(integrity());
        }
        self.schema.validate_group_key(key).map_err(|_| integrity())
    }

    fn decode_row(
        &self,
        bytes: &[u8],
        key: &ProjectionGroupKey,
    ) -> Result<
        EncodedPageItem<ProjectionSourceWorkAllocationV1<ProjectionSourceRowV1>>,
        StorageError,
    > {
        self.checked_key(key)?;
        let item = riffdb_storage_api::proto_codec::decode_projection_source_row_admitted_v1(
            bytes,
            self.schema,
            self.tentative_locator,
            self.prefix.captured_through(),
            &self.budget,
        )
        .map_err(decode_error)?;
        if item.value().group_values() != key.components() {
            return Err(integrity());
        }
        Ok(item)
    }
}

fn decode_error(
    error: riffdb_storage_api::proto_codec::ProjectionSourceRecordDecodeErrorV1,
) -> StorageError {
    match error {
        riffdb_storage_api::proto_codec::ProjectionSourceRecordDecodeErrorV1::AdmissionUnavailable => unavailable(),
        riffdb_storage_api::proto_codec::ProjectionSourceRecordDecodeErrorV1::Codec(_) => integrity(),
    }
}

pub(crate) struct SourceFrozenStage<'stage, 'work, 'schema> {
    map: SourceStageMap<'stage, 'work, 'schema>,
}

impl<'stage, 'work, 'schema> SourceFrozenStage<'stage, 'work, 'schema> {
    pub(crate) fn rows(&self) -> u32 {
        self.map.rows
    }
    pub(crate) fn encoded_bytes(&self) -> u64 {
        self.map.encoded_bytes
    }
    pub(crate) fn cursor(
        &mut self,
    ) -> Result<SourceStageCursor<'_, 'stage, 'work, 'schema>, StorageError> {
        SourceStageCursor::new(&mut self.map)
    }

    pub(crate) fn readonly_cursor(
        &self,
    ) -> Result<cursor::SourceReadonlyStageCursor<'_, 'stage, 'work, 'schema>, StorageError> {
        cursor::SourceReadonlyStageCursor::new(&self.map)
    }

    pub(crate) fn cursor_after(
        &mut self,
        after: Option<&[u8]>,
    ) -> Result<SourceStageCursor<'_, 'stage, 'work, 'schema>, StorageError> {
        SourceStageCursor::new_after(&mut self.map, after)
    }
}
