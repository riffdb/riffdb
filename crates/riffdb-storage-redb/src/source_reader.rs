//! Authoritative projection source metadata reader and paged row reader (ADR-0324 D12/D14, ADR-0392 D2/D5/D6).
//!
//! Reads only committed authoritative source tables (`ProjectionSourceRoots`,
//! `ProjectionSourceObjects`, `ProjectionSourceRows`) and validates exact
//! descriptor/root/row integrity including streaming `ProjectionSourceRowRootV1`.

use std::ops::Bound::{Excluded, Included};

use redb::{ReadableTable, TableDefinition};
use riffdb_storage_api::proto_codec::{
    ProjectionSourceRecordDecodeErrorV1, decode_projection_source_object_admitted_v1,
    decode_projection_source_root_admitted_v1, decode_projection_source_row_admitted_v1,
};
use riffdb_storage_api::{
    AuthoritativeNamespaceV3 as N, CheckedProjectionSchema, GenerationSourceBaseV1,
    MAX_PROJECTION_SOURCE_STEP_BYTES, MAX_PROJECTION_SOURCE_STEP_ROWS,
    ProjectionSourceDescriptorV1, ProjectionSourceLifecycleV1, ProjectionSourceObjectV1,
    ProjectionSourceRootV1, ProjectionSourceRowRootV1, ProjectionSourceRowV1, StorageError,
    StorageErrorKind, projection_source_row_preimage_bytes_v1,
    projection_source_row_scratch_bytes_v1,
};
#[cfg(any(test, feature = "projection-source-driver"))]
use riffdb_types::ProjectionSourceLocatorV1;
use riffdb_types::{
    MAX_KEY_BYTES, ProjectionGeneration, ProjectionGroupKey, ProjectionIdentity,
    ProjectionSourceWorkingBudgetV1,
};

use crate::error::{precommit_storage_error, storage_error, table_error};
use crate::source_keys::{
    check_source_root_key, check_source_row_key, encode_source_root_identity_prefix_into,
    source_object_key, source_row_prefix,
};

const ROOTS: TableDefinition<&[u8], &[u8]> = TableDefinition::new(N::ProjectionSourceRoots.table());
const OBJECTS: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new(N::ProjectionSourceObjects.table());
const ROWS: TableDefinition<&[u8], &[u8]> = TableDefinition::new(N::ProjectionSourceRows.table());

/// One decoded authoritative source row with its physical key and canonical order key.
pub(crate) struct SourcePageRow {
    pub(crate) raw_key: Vec<u8>,
    pub(crate) order_key: ProjectionGroupKey,
    pub(crate) row: ProjectionSourceRowV1,
    pub(crate) encoded_value_bytes: usize,
}

/// One bounded page of authoritative source rows (<= 128 rows / <= 4 MiB).
pub(crate) struct SourceRowPage {
    pub(crate) rows: Vec<SourcePageRow>,
    pub(crate) complete: bool,
}

/// Reads the currently selected published `(ProjectionSourceRootV1, ProjectionSourceObjectV1)`
/// for `identity` from committed primary source tables, verifying exact key,
/// lifecycle, and `root.matches_published_object(&object)`.
pub(crate) fn read_selected_source(
    transaction: &redb::ReadTransaction,
    identity: &ProjectionIdentity,
    budget: &ProjectionSourceWorkingBudgetV1,
) -> Result<Option<(ProjectionSourceRootV1, ProjectionSourceObjectV1)>, StorageError> {
    let roots_table = match transaction.open_table(ROOTS) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(error) => return Err(table_error(error)),
    };
    let mut prefix = Vec::with_capacity(MAX_KEY_BYTES);
    encode_source_root_identity_prefix_into(&mut prefix, identity).map_err(|_| corrupt())?;
    let mut range = roots_table
        .range(prefix.as_slice()..)
        .map_err(precommit_storage_error)?;
    let Some(first) = range.next().transpose().map_err(precommit_storage_error)? else {
        return Ok(None);
    };
    if !first.0.value().starts_with(&prefix) {
        return Ok(None);
    }
    let root = (*decode_projection_source_root_admitted_v1(first.1.value(), budget)
        .map_err(decode_error)?
        .into_parts()
        .0)
        .clone();
    check_source_root_key(first.0.value(), identity, root.reference().locator())
        .map_err(|_| corrupt())?;
    if root.reference().identity() != identity {
        return Err(corrupt());
    }
    // Enforce at most one selected root per projection identity.
    if let Some((next_key, _)) = range.next().transpose().map_err(precommit_storage_error)?
        && next_key.value().starts_with(&prefix)
    {
        return Err(corrupt());
    }
    drop(first);
    drop(range);
    drop(roots_table);

    let objects_table = transaction.open_table(OBJECTS).map_err(table_error)?;
    let obj_key = source_object_key(root.reference().locator());
    let encoded_obj = objects_table
        .get(obj_key.as_slice())
        .map_err(precommit_storage_error)?
        .ok_or_else(corrupt)?;
    let object = (*decode_projection_source_object_admitted_v1(encoded_obj.value(), budget)
        .map_err(decode_error)?
        .into_parts()
        .0)
        .clone();
    if object.lifecycle() != ProjectionSourceLifecycleV1::Published
        || !root.matches_published_object(&object)
    {
        return Err(corrupt());
    }
    Ok(Some((root, object)))
}

/// Reads the retained (`Published` or `Superseded`) `ProjectionSourceObjectV1`
/// referenced by a persisted `GenerationSourceBaseV1`.
/// Returns `Ok(None)` if the object is absent or already `Collecting`/`Removed`
/// (closure broken -> caller takes D20), or `Err(CorruptData)` if the stored
/// object disagrees with the base's digest/origin/applied_through.
pub(crate) fn read_retained_source_for_base(
    transaction: &redb::ReadTransaction,
    base: &GenerationSourceBaseV1,
    budget: &ProjectionSourceWorkingBudgetV1,
) -> Result<Option<ProjectionSourceObjectV1>, StorageError> {
    let objects_table = match transaction.open_table(OBJECTS) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(error) => return Err(table_error(error)),
    };
    let obj_key = source_object_key(base.reference().locator());
    let Some(encoded_obj) = objects_table
        .get(obj_key.as_slice())
        .map_err(precommit_storage_error)?
    else {
        return Ok(None);
    };
    let object = (*decode_projection_source_object_admitted_v1(encoded_obj.value(), budget)
        .map_err(decode_error)?
        .into_parts()
        .0)
        .clone();
    if matches!(
        object.lifecycle(),
        ProjectionSourceLifecycleV1::Collecting | ProjectionSourceLifecycleV1::Removed
    ) {
        return Ok(None);
    }
    if !base.matches_retained_object(&object) {
        return Err(corrupt());
    }
    Ok(Some(object))
}

/// Scans one bounded page (`<= max_rows` capped at 128, `<= max_bytes` capped at 4 MiB)
/// of canonical rows for `descriptor` strictly after `after_key`.
pub(crate) fn scan_source_rows_page(
    transaction: &redb::ReadTransaction,
    descriptor: &ProjectionSourceDescriptorV1,
    schema: &CheckedProjectionSchema,
    budget: &ProjectionSourceWorkingBudgetV1,
    after_key: Option<&[u8]>,
    max_rows: usize,
    max_bytes: usize,
) -> Result<SourceRowPage, StorageError> {
    let locator = descriptor.reference().locator();
    if schema.identity() != descriptor.reference().identity() {
        return Err(corrupt());
    }
    let rows_table = match transaction.open_table(ROWS) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => {
            return Ok(SourceRowPage {
                rows: Vec::new(),
                complete: true,
            });
        }
        Err(error) => return Err(table_error(error)),
    };
    let prefix = source_row_prefix(locator);
    let max_rows = max_rows.clamp(1, usize::from(MAX_PROJECTION_SOURCE_STEP_ROWS));
    let max_bytes = max_bytes.clamp(
        1,
        usize::try_from(MAX_PROJECTION_SOURCE_STEP_BYTES).unwrap_or(4 * 1024 * 1024),
    );
    let upper = prefix_upper_bound(&prefix);
    let mut range = match (after_key, upper.as_deref()) {
        (Some(after), Some(upper)) => rows_table.range((Excluded(after), Excluded(upper))),
        (Some(after), None) => rows_table.range((Excluded(after), std::ops::Bound::Unbounded)),
        (None, Some(upper)) => rows_table.range((Included(prefix.as_slice()), Excluded(upper))),
        (None, None) => rows_table.range((Included(prefix.as_slice()), std::ops::Bound::Unbounded)),
    }
    .map_err(precommit_storage_error)?;

    let mut page = Vec::new();
    let mut page_bytes = 0_usize;
    let mut complete = true;
    for entry in &mut range {
        let (key_guard, value_guard) = entry.map_err(precommit_storage_error)?;
        let raw_key = key_guard.value();
        let raw_value = value_guard.value();
        if !raw_key.starts_with(&prefix) {
            break;
        }
        let row_bytes = raw_key
            .len()
            .checked_add(raw_value.len())
            .ok_or_else(corrupt)?;
        if !page.is_empty()
            && (page.len() >= max_rows || page_bytes.saturating_add(row_bytes) > max_bytes)
        {
            complete = false;
            break;
        }
        let decoded = (*decode_projection_source_row_admitted_v1(
            raw_value,
            schema,
            locator,
            descriptor.applied_through(),
            budget,
        )
        .map_err(decode_error)?
        .into_parts()
        .0)
            .clone();
        let order_key = schema
            .group_key(ProjectionGeneration::first(), decoded.group_values())
            .map_err(|_| corrupt())?;
        check_source_row_key(raw_key, locator, &order_key).map_err(|_| corrupt())?;
        page_bytes = page_bytes.saturating_add(row_bytes);
        page.push(SourcePageRow {
            raw_key: raw_key.to_vec(),
            order_key,
            row: decoded,
            encoded_value_bytes: raw_value.len(),
        });
    }
    Ok(SourceRowPage {
        rows: page,
        complete,
    })
}

/// Independently verifies that the stored rows of `descriptor` match its exact
/// `row_count`, `canonical_row_bytes`, and `row_root` in bounded working memory
/// (streaming two-pass over pages, no full row set in RAM).
pub(crate) fn verify_source_object_integrity(
    transaction: &redb::ReadTransaction,
    descriptor: &ProjectionSourceDescriptorV1,
    schema: &CheckedProjectionSchema,
    budget: &ProjectionSourceWorkingBudgetV1,
) -> Result<(), StorageError> {
    let mut row_count = 0_u32;
    let mut canonical_bytes = 0_u64;
    let mut semantic_bytes = 0_u64;
    let mut max_scratch = 0_usize;
    let mut after: Option<Vec<u8>> = None;
    loop {
        let page = scan_source_rows_page(
            transaction,
            descriptor,
            schema,
            budget,
            after.as_deref(),
            usize::from(MAX_PROJECTION_SOURCE_STEP_ROWS),
            usize::try_from(MAX_PROJECTION_SOURCE_STEP_BYTES).unwrap_or(4 * 1024 * 1024),
        )?;
        for entry in &page.rows {
            row_count = row_count.checked_add(1).ok_or_else(corrupt)?;
            let kv_bytes = (entry.raw_key.len() as u64)
                .checked_add(entry.encoded_value_bytes as u64)
                .ok_or_else(corrupt)?;
            canonical_bytes = canonical_bytes.checked_add(kv_bytes).ok_or_else(corrupt)?;
            semantic_bytes = semantic_bytes
                .checked_add(
                    projection_source_row_preimage_bytes_v1(&entry.row).map_err(|_| corrupt())?,
                )
                .ok_or_else(corrupt)?;
            max_scratch = max_scratch
                .max(projection_source_row_scratch_bytes_v1(&entry.row).map_err(|_| corrupt())?);
            if row_count > descriptor.row_count()
                || canonical_bytes > descriptor.canonical_row_bytes()
            {
                return Err(corrupt());
            }
        }
        if page.complete {
            break;
        }
        after = page.rows.last().map(|r| r.raw_key.clone());
    }
    if row_count != descriptor.row_count() || canonical_bytes != descriptor.canonical_row_bytes() {
        return Err(corrupt());
    }
    let locator = descriptor.reference().locator();
    let mut hasher = ProjectionSourceRowRootV1::new(
        descriptor.reference().identity(),
        Some(locator),
        descriptor.applied_through(),
        row_count,
        semantic_bytes,
    )
    .map_err(|_| corrupt())?;
    let mut scratch = Vec::with_capacity(max_scratch);
    let mut after: Option<Vec<u8>> = None;
    loop {
        let page = scan_source_rows_page(
            transaction,
            descriptor,
            schema,
            budget,
            after.as_deref(),
            usize::from(MAX_PROJECTION_SOURCE_STEP_ROWS),
            usize::try_from(MAX_PROJECTION_SOURCE_STEP_BYTES).unwrap_or(4 * 1024 * 1024),
        )?;
        for entry in &page.rows {
            hasher
                .append(&entry.order_key, &entry.row, &mut scratch)
                .map_err(|_| corrupt())?;
        }
        if page.complete {
            break;
        }
        after = page.rows.last().map(|r| r.raw_key.clone());
    }
    let computed = hasher.finish().map_err(|_| corrupt())?;
    if computed != descriptor.row_root() {
        return Err(corrupt());
    }
    Ok(())
}

/// Lists every `ProjectionSourceObjectV1` locator in `Superseded` or `Copying`/`Aborting`/`Collecting`
/// lifecycle for bounded D10 maintenance (aborting orphaned candidates and collecting unpinned
/// superseded objects).
#[cfg(any(test, feature = "projection-source-driver"))]
pub(crate) fn scan_collectible_or_aborted_objects(
    transaction: &redb::ReadTransaction,
    budget: &ProjectionSourceWorkingBudgetV1,
    limit: usize,
) -> Result<Vec<ProjectionSourceObjectV1>, StorageError> {
    let objects_table = match transaction.open_table(OBJECTS) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
        Err(error) => return Err(table_error(error)),
    };
    let mut found = Vec::new();
    for entry in objects_table.iter().map_err(precommit_storage_error)? {
        if found.len() >= limit {
            break;
        }
        let (_, encoded) = entry.map_err(precommit_storage_error)?;
        let object = (*decode_projection_source_object_admitted_v1(encoded.value(), budget)
            .map_err(decode_error)?
            .into_parts()
            .0)
            .clone();
        if matches!(
            object.lifecycle(),
            ProjectionSourceLifecycleV1::Copying
                | ProjectionSourceLifecycleV1::Aborting
                | ProjectionSourceLifecycleV1::Superseded
                | ProjectionSourceLifecycleV1::Collecting
        ) {
            found.push(object);
        }
    }
    Ok(found)
}

/// Collects every `ProjectionSourceLocatorV1` currently referenced by any live
/// persisted `GenerationSourceBaseV1` in `<db>.derived`'s `BASES` table.
#[cfg(any(test, feature = "projection-source-driver"))]
pub(crate) fn live_derived_base_locators(
    derived: &redb::ReadTransaction,
    budget: &ProjectionSourceWorkingBudgetV1,
) -> Result<std::collections::BTreeSet<ProjectionSourceLocatorV1>, StorageError> {
    let mut locators = std::collections::BTreeSet::new();
    let table = match derived.open_table(crate::derived::source_base::BASES) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(locators),
        Err(error) => return Err(table_error(error)),
    };
    for entry in table.iter().map_err(precommit_storage_error)? {
        let (_, encoded) = entry.map_err(precommit_storage_error)?;
        let base =
            riffdb_storage_api::decode_generation_source_base_admitted_v1(encoded.value(), budget)
                .map_err(decode_error)?
                .into_parts()
                .0;
        locators.insert(base.reference().locator());
    }
    Ok(locators)
}

fn prefix_upper_bound(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut upper = prefix.to_vec();
    for byte in upper.iter_mut().rev() {
        if *byte != u8::MAX {
            *byte += 1;
            return Some(upper);
        }
    }
    None
}

fn corrupt() -> StorageError {
    storage_error(StorageErrorKind::CorruptData)
}

fn decode_error(error: ProjectionSourceRecordDecodeErrorV1) -> StorageError {
    match error {
        ProjectionSourceRecordDecodeErrorV1::AdmissionUnavailable => {
            storage_error(StorageErrorKind::Unavailable)
        }
        ProjectionSourceRecordDecodeErrorV1::Codec(error) => crate::error::codec_error(error),
    }
}
