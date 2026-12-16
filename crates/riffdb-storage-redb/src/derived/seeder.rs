//! Paged authoritative source seeder, source-base reader, and bounded retired-generation collector
//! (ADR-0324 D12, D14, D16, D17; ADR-0392 D3, D5).

use std::ops::Deref as _;

use redb::{ReadableTable, TableDefinition};
use riffdb_storage_api::proto_codec::decode_projection_source_row_admitted_v1;
use riffdb_storage_api::{
    AuthoritativeNamespaceV3 as N, CheckedProjectionSchema, GenerationSourceBaseV1,
    MAX_PROJECTION_SOURCE_STEP_BYTES, MAX_PROJECTION_SOURCE_STEP_ROWS, ProjectionControlResult,
    ProjectionSeedResult, ProjectionSourceSeedRowPageV1, StorageError, StorageErrorKind,
    StoredProjectionControlV1, StoredProjectionStateV1, encode_generation_source_base_v1,
    evaluate_projection_source_seed_control,
};
use riffdb_types::{
    CommitSequence, FrontierPosition, ProjectionGeneration, ProjectionGroupKey, ProjectionIdentity,
};

use super::*;
use crate::source_keys::{
    check_source_row_key, encode_generation_source_base_key_slice_into, encode_source_row_key_into,
    source_row_key_len,
};
use crate::source_reader::{
    read_retained_source_for_base, read_selected_source, scan_source_rows_page,
    verify_source_object_integrity,
};

const SOURCE_ROWS: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new(N::ProjectionSourceRows.table());

/// Seeds `expected`'s `BeforeFirst` candidate generation from the projection
/// identity's currently selected published authoritative source in bounded
/// 128-row / 4 MiB pages, then atomically commits `GenerationSourceBaseV1` and
/// the updated control record (`ADR-0324` D12, `ADR-0392` D3/D5).
pub(super) fn seed_candidate_from_authoritative_source(
    ports: &impl DerivedSidecarHost,
    schema: &CheckedProjectionSchema,
    expected: &StoredProjectionControlV1,
) -> Result<ProjectionSeedResult, StorageError> {
    if expected.identity() != schema.identity() {
        return Err(storage_error(StorageErrorKind::InvariantViolation));
    }
    let Some(candidate) = expected.candidate() else {
        return Ok(ProjectionSeedResult::StateChanged);
    };
    if candidate.frontier() != FrontierPosition::BeforeFirst {
        return Ok(ProjectionSeedResult::StateChanged);
    }
    let generation = candidate.generation();
    let budget = ports.source_working_budget();

    // 1. Read selected published source metadata and pin it against D10 collection.
    let primary = ports.begin_composite_read()?;
    let Some((root, object)) = read_selected_source(primary.deref(), schema.identity(), budget)?
    else {
        return Ok(ProjectionSeedResult::NoSource);
    };
    let locator = object.descriptor().reference().locator();
    let incarnation = crate::changelog_v3_roots::read_checkpoint_roots(primary.deref())?
        .map_or_else(
            || locator.allocation_history_incarnation(),
            |history| history.lineage().history_incarnation(),
        );
    let _closure_pin = ports.source_pins().map(|pins| {
        pins.pin_generation_closure(
            incarnation,
            object.descriptor().applied_through().get(),
            Some(locator),
        )
    });

    // 2. Independently verify complete source integrity (count, bytes, row root)
    //    in bounded streaming passes before trusting any row to seed the cache.
    verify_source_object_integrity(primary.deref(), object.descriptor(), schema, budget)?;
    drop(primary);

    // 3. Remove any partial unpublished rows/markers/base left by a crashed prior
    //    seed attempt for this exact candidate generation.
    clear_unpublished_generation_rows(ports, schema.identity(), generation, expected)?;

    // 4. Stream authoritative source rows in bounded 128-row / 4 MiB pages into
    //    `<db>.derived`'s `PROJECTION_STATE` under `generation`.
    let mut after: Option<Vec<u8>> = None;
    loop {
        let page = {
            let primary = ports.begin_composite_read()?;
            scan_source_rows_page(
                primary.deref(),
                object.descriptor(),
                schema,
                budget,
                after.as_deref(),
                usize::from(MAX_PROJECTION_SOURCE_STEP_ROWS),
                usize::try_from(MAX_PROJECTION_SOURCE_STEP_BYTES).unwrap_or(4 * 1024 * 1024),
            )?
        };
        if !page.rows.is_empty() {
            let access = ports.begin_derived_write()?;
            let transaction = access.transaction()?;
            let current = {
                let controls = transaction
                    .open_table(PROJECTION_FRONTIER)
                    .map_err(table_error)?;
                read_projection_control(&controls, schema.identity())?
            };
            if current.as_ref() != Some(expected) {
                access.abort()?;
                return Ok(ProjectionSeedResult::StateChanged);
            }
            {
                let mut rows = transaction
                    .open_table(PROJECTION_STATE)
                    .map_err(table_error)?;
                for entry in &page.rows {
                    let key = schema
                        .group_key(generation, entry.row.group_values())
                        .map_err(|_| corrupt())?;
                    let state = StoredProjectionStateV1::new(
                        schema,
                        key.clone(),
                        entry.row.measures().clone(),
                        entry.row.last_changed_sequence(),
                    )
                    .map_err(stored_value_error)?;
                    let encoded = encode_projection_state_v1(&state)?;
                    let physical = encode_projection_group_key(&key);
                    rows.insert(physical, encoded.as_bytes())
                        .map_err(precommit_storage_error)?;
                }
            }
            access.commit_for(RedbTestOperation::ProjectionMutation)?;
        }
        if page.complete {
            break;
        }
        after = page.rows.last().map(|r| r.raw_key.clone());
    }

    // 5. Atomically bind `GenerationSourceBaseV1` and advance `candidate.frontier`
    //    from `BeforeFirst` to `AppliedThrough(base.applied_through())` (D12).
    let base = GenerationSourceBaseV1::new(
        generation,
        root.reference().clone(),
        object.descriptor().applied_through(),
    );
    let encoded_base =
        encode_generation_source_base_v1(&base).map_err(crate::error::codec_error)?;
    let mut base_key = [0_u8; riffdb_types::MAX_KEY_BYTES];
    let base_key_len =
        encode_generation_source_base_key_slice_into(&mut base_key, schema.identity(), generation)
            .map_err(|_| corrupt())?;

    let access = ports.begin_derived_write()?;
    let primary = ports.begin_composite_read()?;
    let primary_head = overlay_head(&primary)?;
    let transaction = access.transaction()?;
    let current = {
        let controls = transaction
            .open_table(PROJECTION_FRONTIER)
            .map_err(table_error)?;
        read_projection_control(&controls, schema.identity())?
    };
    let result = evaluate_projection_source_seed_control(
        current.as_ref(),
        expected,
        &root,
        &object,
        &base,
        primary_head,
    )
    .map_err(request_value_error)?;
    match result {
        ProjectionControlResult::Updated(updated) => {
            let encoded_control = encode_projection_control_v1(&updated)?;
            let frontier_key = ProjectionFrontierKey::new(schema.identity().clone());
            let control_key = encode_projection_frontier_key(&frontier_key);
            {
                let mut bases = transaction
                    .open_table(source_base::BASES)
                    .map_err(table_error)?;
                bases
                    .insert(&base_key[..base_key_len], encoded_base.as_bytes())
                    .map_err(precommit_storage_error)?;
            }
            {
                let mut controls = transaction
                    .open_table(PROJECTION_FRONTIER)
                    .map_err(table_error)?;
                controls
                    .insert(control_key, encoded_control.as_bytes())
                    .map_err(precommit_storage_error)?;
            }
            access.commit_for(RedbTestOperation::ProjectionMutation)?;
            Ok(ProjectionSeedResult::Seeded {
                control: updated,
                applied_through: base.applied_through(),
            })
        }
        ProjectionControlResult::StateChanged => {
            access.abort()?;
            Ok(ProjectionSeedResult::StateChanged)
        }
        _ => {
            access.abort()?;
            Err(storage_error(StorageErrorKind::InvariantViolation))
        }
    }
}

fn clear_unpublished_generation_rows(
    ports: &impl DerivedSidecarHost,
    identity: &ProjectionIdentity,
    generation: ProjectionGeneration,
    expected: &StoredProjectionControlV1,
) -> Result<(), StorageError> {
    let state_prefix = projection_state_namespace_prefix(identity, generation);
    let marker_prefix = projection_marker_namespace_prefix(identity, generation);
    loop {
        let access = ports.begin_derived_write()?;
        let transaction = access.transaction()?;
        let current = {
            let controls = transaction
                .open_table(PROJECTION_FRONTIER)
                .map_err(table_error)?;
            read_projection_control(&controls, identity)?
        };
        if current.as_ref() != Some(expected) {
            access.abort()?;
            return Ok(());
        }
        let mut removed = 0_usize;
        removed += delete_prefix_chunk(
            transaction,
            PROJECTION_STATE,
            &state_prefix,
            usize::from(MAX_PROJECTION_SOURCE_STEP_ROWS),
        )?;
        if removed == 0 {
            removed += delete_prefix_chunk(
                transaction,
                PROJECTION_APPLIED,
                &marker_prefix,
                usize::from(MAX_PROJECTION_SOURCE_STEP_ROWS),
            )?;
        }
        if removed == 0 {
            access.abort()?;
            return Ok(());
        }
        access.commit_for(RedbTestOperation::ProjectionMutation)?;
    }
}

/// Boundedly deletes rows, markers, and `BASES` entries belonging to retired
/// generations of `identity` (neither `published` nor `candidate`, D16/D17).
/// Returns `Ok(true)` when no retired generation data remains.
pub(super) fn collect_retired_projection_generations(
    ports: &impl DerivedSidecarHost,
    identity: &ProjectionIdentity,
) -> Result<bool, StorageError> {
    let access = ports.begin_derived_write()?;
    let transaction = access.transaction()?;
    let current = {
        let controls = transaction
            .open_table(PROJECTION_FRONTIER)
            .map_err(table_error)?;
        read_projection_control(&controls, identity)?
    };
    let Some(control) = current else {
        access.abort()?;
        return Ok(true);
    };
    let published_gen = control.published().map(|p| p.generation());
    let candidate_gen = control.candidate().map(|p| p.generation());
    let highest = control.highest_allocated_generation().get();
    let max_step = usize::from(MAX_PROJECTION_SOURCE_STEP_ROWS);
    let mut removed = 0_usize;
    let mut has_more = false;

    for raw_gen in 1..=highest {
        let Some(generation) = ProjectionGeneration::new(raw_gen) else {
            continue;
        };
        if Some(generation) == published_gen || Some(generation) == candidate_gen {
            continue;
        }
        if removed >= max_step {
            has_more = true;
            break;
        }
        let state_prefix = projection_state_namespace_prefix(identity, generation);
        let state_deleted = delete_prefix_chunk(
            transaction,
            PROJECTION_STATE,
            &state_prefix,
            max_step - removed,
        )?;
        removed += state_deleted;
        if removed >= max_step {
            has_more = true;
            break;
        }
        let marker_prefix = projection_marker_namespace_prefix(identity, generation);
        let marker_deleted = delete_prefix_chunk(
            transaction,
            PROJECTION_APPLIED,
            &marker_prefix,
            max_step - removed,
        )?;
        removed += marker_deleted;
        if removed >= max_step {
            has_more = true;
            break;
        }
        if source_base::exists_write(transaction, identity, generation)? {
            let mut key = [0_u8; riffdb_types::MAX_KEY_BYTES];
            let len = encode_generation_source_base_key_slice_into(&mut key, identity, generation)
                .map_err(|_| corrupt())?;
            let mut bases = transaction
                .open_table(source_base::BASES)
                .map_err(table_error)?;
            if bases
                .remove(&key[..len])
                .map_err(precommit_storage_error)?
                .is_some()
            {
                removed += 1;
            }
        }
    }
    if removed == 0 {
        access.abort()?;
        return Ok(true);
    }
    access.commit_for(RedbTestOperation::ProjectionMutation)?;
    Ok(!has_more)
}

fn delete_prefix_chunk(
    transaction: &redb::WriteTransaction,
    definition: TableDefinition<&[u8], &[u8]>,
    prefix: &[u8],
    limit: usize,
) -> Result<usize, StorageError> {
    if limit == 0 {
        return Ok(0);
    }
    let mut table = transaction.open_table(definition).map_err(table_error)?;
    let mut keys = Vec::new();
    {
        let mut range = table.range(prefix..).map_err(precommit_storage_error)?;
        for entry in &mut range {
            if keys.len() >= limit {
                break;
            }
            let (key, _) = entry.map_err(precommit_storage_error)?;
            if !key.value().starts_with(prefix) {
                break;
            }
            keys.push(key.value().to_vec());
        }
    }
    let count = keys.len();
    for key in keys {
        table
            .remove(key.as_slice())
            .map_err(precommit_storage_error)?;
    }
    Ok(count)
}

/// Reads and verifies the `GenerationSourceBaseV1` bound to `(schema, generation)`
/// plus its retained authoritative source object integrity (`ADR-0324` D14).
pub(super) fn read_generation_source_base(
    ports: &impl DerivedSidecarHost,
    schema: &CheckedProjectionSchema,
    generation: ProjectionGeneration,
) -> Result<Option<GenerationSourceBaseV1>, StorageError> {
    let derived = ports.begin_derived_read()?;
    let control = read_projection_control(
        &derived
            .transaction
            .open_table(PROJECTION_FRONTIER)
            .map_err(table_error)?,
        schema.identity(),
    )?;
    let Some(control) = control else {
        return Ok(None);
    };
    let Some(frontier) = control.frontier_for(generation) else {
        return Ok(None);
    };
    let budget = ports.source_working_budget();
    let Some(base) = source_base::read_read(
        &derived.transaction,
        schema.identity(),
        generation,
        frontier,
        budget,
    )?
    else {
        return Ok(None);
    };
    let base = (*base).clone();
    drop(derived);

    let _pin = ports
        .source_pins()
        .map(|pins| pins.pin_source_object(base.reference().locator()));
    let primary = ports.begin_composite_read()?;
    let Some(object) = read_retained_source_for_base(primary.deref(), &base, budget)? else {
        return Err(storage_error(StorageErrorKind::HistoryPruned));
    };
    verify_source_object_integrity(primary.deref(), object.descriptor(), schema, budget)?;
    Ok(Some(base))
}

/// Reads only the persisted `applied_through` frontier of `GenerationSourceBaseV1`
/// from `<db>.derived` without scanning or hashing the authoritative source rows.
pub(super) fn read_generation_source_base_frontier(
    ports: &impl DerivedSidecarHost,
    schema: &CheckedProjectionSchema,
    generation: ProjectionGeneration,
) -> Result<Option<CommitSequence>, StorageError> {
    let derived = ports.begin_derived_read()?;
    let control = read_projection_control(
        &derived
            .transaction
            .open_table(PROJECTION_FRONTIER)
            .map_err(table_error)?,
        schema.identity(),
    )?;
    let Some(control) = control else {
        return Ok(None);
    };
    let Some(frontier) = control.frontier_for(generation) else {
        return Ok(None);
    };
    let budget = ports.source_working_budget();
    let Some(base) = source_base::read_read(
        &derived.transaction,
        schema.identity(),
        generation,
        frontier,
        budget,
    )?
    else {
        return Ok(None);
    };
    Ok(Some(base.applied_through()))
}

/// Point-reads one group row from the authoritative source bound to `(schema, generation)`.
pub(super) fn read_generation_source_row(
    ports: &impl DerivedSidecarHost,
    schema: &CheckedProjectionSchema,
    generation: ProjectionGeneration,
    key: &ProjectionGroupKey,
) -> Result<Option<StoredProjectionStateV1>, StorageError> {
    if key.identity() != schema.identity() || key.generation() != generation {
        return Err(storage_error(StorageErrorKind::InvariantViolation));
    }
    let derived = ports.begin_derived_read()?;
    let control = read_projection_control(
        &derived
            .transaction
            .open_table(PROJECTION_FRONTIER)
            .map_err(table_error)?,
        schema.identity(),
    )?;
    let Some(control) = control else {
        return Ok(None);
    };
    let Some(frontier) = control.frontier_for(generation) else {
        return Ok(None);
    };
    let budget = ports.source_working_budget();
    let Some(base) = source_base::read_read(
        &derived.transaction,
        schema.identity(),
        generation,
        frontier,
        budget,
    )?
    else {
        return Ok(None);
    };
    let base = (*base).clone();
    drop(derived);

    let locator = base.reference().locator();
    let _pin = ports
        .source_pins()
        .map(|pins| pins.pin_source_object(locator));
    let primary = ports.begin_composite_read()?;
    let Some(object) = read_retained_source_for_base(primary.deref(), &base, budget)? else {
        return Err(storage_error(StorageErrorKind::HistoryPruned));
    };
    let order_key = schema
        .group_key(ProjectionGeneration::first(), key.components())
        .map_err(|_| corrupt())?;
    let key_len = source_row_key_len(&order_key).map_err(|_| corrupt())?;
    let mut raw_key = Vec::with_capacity(key_len);
    encode_source_row_key_into(&mut raw_key, locator, &order_key).map_err(|_| corrupt())?;
    let rows_table = match primary.open_table(SOURCE_ROWS) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(error) => return Err(table_error(error)),
    };
    let Some(encoded) = rows_table
        .get(raw_key.as_slice())
        .map_err(precommit_storage_error)?
    else {
        return Ok(None);
    };
    let decoded = decode_projection_source_row_admitted_v1(
        encoded.value(),
        schema,
        locator,
        object.descriptor().applied_through(),
        budget,
    )
    .map_err(|error| match error {
        riffdb_storage_api::ProjectionSourceRecordDecodeErrorV1::AdmissionUnavailable => {
            storage_error(StorageErrorKind::Unavailable)
        }
        riffdb_storage_api::ProjectionSourceRecordDecodeErrorV1::Codec(error) => {
            crate::error::codec_error(error)
        }
    })?
    .into_parts()
    .0;
    let decoded_key = schema
        .group_key(ProjectionGeneration::first(), decoded.group_values())
        .map_err(|_| corrupt())?;
    check_source_row_key(&raw_key, locator, &decoded_key).map_err(|_| corrupt())?;
    let state = StoredProjectionStateV1::new(
        schema,
        key.clone(),
        decoded.measures().clone(),
        decoded.last_changed_sequence(),
    )
    .map_err(stored_value_error)?;
    Ok(Some(state))
}

/// Scans one bounded page (`<= 128` rows / `<= 4 MiB`) of canonical rows from
/// the authoritative source bound to `(schema, generation)` for streaming D14 validation.
pub(super) fn scan_generation_source_rows_page(
    ports: &impl DerivedSidecarHost,
    schema: &CheckedProjectionSchema,
    generation: ProjectionGeneration,
    after_raw_key: Option<&[u8]>,
) -> Result<ProjectionSourceSeedRowPageV1, StorageError> {
    let derived = ports.begin_derived_read()?;
    let control = read_projection_control(
        &derived
            .transaction
            .open_table(PROJECTION_FRONTIER)
            .map_err(table_error)?,
        schema.identity(),
    )?;
    let Some(control) = control else {
        return Ok(ProjectionSourceSeedRowPageV1::empty());
    };
    let Some(frontier) = control.frontier_for(generation) else {
        return Ok(ProjectionSourceSeedRowPageV1::empty());
    };
    let budget = ports.source_working_budget();
    let Some(base) = source_base::read_read(
        &derived.transaction,
        schema.identity(),
        generation,
        frontier,
        budget,
    )?
    else {
        return Ok(ProjectionSourceSeedRowPageV1::empty());
    };
    let base = (*base).clone();
    drop(derived);

    let _pin = ports
        .source_pins()
        .map(|pins| pins.pin_source_object(base.reference().locator()));
    let primary = ports.begin_composite_read()?;
    let Some(object) = read_retained_source_for_base(primary.deref(), &base, budget)? else {
        return Err(storage_error(StorageErrorKind::HistoryPruned));
    };
    let page = scan_source_rows_page(
        primary.deref(),
        object.descriptor(),
        schema,
        budget,
        after_raw_key,
        usize::from(MAX_PROJECTION_SOURCE_STEP_ROWS),
        usize::try_from(MAX_PROJECTION_SOURCE_STEP_BYTES).unwrap_or(4 * 1024 * 1024),
    )?;
    let last_raw_key = page.rows.last().map(|r| r.raw_key.clone());
    let mut rows = Vec::with_capacity(page.rows.len());
    for entry in page.rows {
        let key = schema
            .group_key(generation, entry.row.group_values())
            .map_err(|_| corrupt())?;
        let state = StoredProjectionStateV1::new(
            schema,
            key,
            entry.row.measures().clone(),
            entry.row.last_changed_sequence(),
        )
        .map_err(stored_value_error)?;
        rows.push(state);
    }
    Ok(ProjectionSourceSeedRowPageV1 {
        rows,
        last_raw_key,
        complete: page.complete,
    })
}

/// Reads the `applied_through` frontier of the selected published authoritative
/// source for `identity`, if any.
pub(super) fn read_selected_source_applied_through(
    ports: &impl DerivedSidecarHost,
    identity: &ProjectionIdentity,
) -> Result<Option<CommitSequence>, StorageError> {
    let primary = ports.begin_composite_read()?;
    let budget = ports.source_working_budget();
    Ok(read_selected_source(primary.deref(), identity, budget)?
        .map(|(_, object)| object.descriptor().applied_through()))
}
