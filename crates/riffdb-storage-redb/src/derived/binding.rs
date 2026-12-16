//! Sidecar binding (`sidecar_binding/v1`) and open-time validation/discard (`ADR-0392` D9).
//!
//! `<db>.derived` records the authoritative store's `(database_id, history_incarnation)`.
//! On open:
//! - A sidecar whose binding is absent, malformed, or differs from the primary is
//!   discarded whole.
//! - A sidecar with any projection control ahead of the primary's application head is
//!   discarded whole.
//! - When `retention_watermark > 0`, any projection identity whose retained generation
//!   lacks a valid `GenerationSourceBaseV1` covering `retention_watermark` is discarded
//!   so startup rebuilds it from the authoritative source (D20).
//! - Unreadable rows inside a legitimately bound sidecar are left intact for startup
//!   validation and retention fencing to report as typed findings/refusals.

use std::path::Path;

use redb::{Builder, Database, Durability, ReadableDatabase, ReadableTable};
use riffdb_storage_api::{
    StorageError, StorageErrorKind, StoredSidecarBindingV1, decode_sidecar_binding_v1,
    encode_sidecar_binding_v1,
};
use riffdb_types::{
    CommitSequence, FrontierPosition, ProjectionFrontierKey, ProjectionGeneration,
    ProjectionIdentity, ProjectionSourceWorkingBudgetV1,
};

use super::source_base;
use super::{corrupt, projection_marker_namespace_prefix, projection_state_namespace_prefix};
use crate::codec::{
    decode_application_sequence_allocator_v1, decode_database_identity_v1,
    decode_history_incarnation_v1, decode_projection_control_v1,
};
use crate::error::{
    commit_error, precommit_storage_error, storage_error, table_error, transaction_error,
};
use crate::keys::{decode_projection_frontier_key, encode_projection_frontier_key};
use crate::layout::{
    META, META_APPLICATION_SEQUENCE, META_DATABASE_ID, META_HISTORY_INCARNATION,
    META_SIDECAR_BINDING, PROJECTION_APPLIED, PROJECTION_FRONTIER, PROJECTION_STATE,
};
use crate::store::{REDB_CACHE_SIZE_BYTES, derived_store_path, discard_replaced_derived_sidecar};

/// Reads `(database_id, history_incarnation)` from an authoritative primary database.
///
/// Returns `Ok(None)` when the primary database is empty / uninitialized.
pub(crate) fn read_primary_binding(
    database: &Database,
) -> Result<Option<StoredSidecarBindingV1>, StorageError> {
    Ok(read_primary_binding_and_head(database)?.map(|(binding, _)| binding))
}

/// Reads `(binding, application_head)` from an authoritative primary database.
///
/// Returns `Ok(None)` when the primary database is empty / uninitialized.
pub(crate) fn read_primary_binding_and_head(
    database: &Database,
) -> Result<Option<(StoredSidecarBindingV1, FrontierPosition)>, StorageError> {
    let read = database.begin_read().map_err(transaction_error)?;
    let meta = match read.open_table(META) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(error) => return Err(table_error(error)),
    };
    let Some(raw_id) = meta
        .get(META_DATABASE_ID)
        .map_err(precommit_storage_error)?
    else {
        return Ok(None);
    };
    let Some(raw_incarnation) = meta
        .get(META_HISTORY_INCARNATION)
        .map_err(precommit_storage_error)?
    else {
        return Ok(None);
    };
    let database_id = *decode_database_identity_v1(raw_id.value())?.value();
    let history_incarnation = *decode_history_incarnation_v1(raw_incarnation.value())?.value();
    let application_head = match meta
        .get(META_APPLICATION_SEQUENCE)
        .map_err(precommit_storage_error)?
    {
        None => FrontierPosition::BeforeFirst,
        Some(encoded) => {
            let allocator = *decode_application_sequence_allocator_v1(encoded.value())?.value();
            match allocator {
                riffdb_storage_api::ApplicationSequenceAllocator::Next(next) => next
                    .get()
                    .checked_sub(1)
                    .and_then(CommitSequence::new)
                    .map_or(
                        FrontierPosition::BeforeFirst,
                        FrontierPosition::AppliedThrough,
                    ),
                riffdb_storage_api::ApplicationSequenceAllocator::Exhausted => {
                    FrontierPosition::AppliedThrough(
                        CommitSequence::new(u64::MAX).ok_or_else(corrupt)?,
                    )
                }
            }
        }
    };
    Ok(Some((
        StoredSidecarBindingV1::new(database_id, history_incarnation).map_err(|_| corrupt())?,
        application_head,
    )))
}

/// Reads the persisted `sidecar_binding/v1` record from `<db>.derived`.
pub(crate) fn read_sidecar_binding(
    read: &redb::ReadTransaction,
) -> Result<Option<StoredSidecarBindingV1>, StorageError> {
    let meta = match read.open_table(META) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(error) => return Err(table_error(error)),
    };
    let Some(encoded) = meta
        .get(META_SIDECAR_BINDING)
        .map_err(precommit_storage_error)?
    else {
        return Ok(None);
    };
    decode_sidecar_binding_v1(encoded.value())
        .map(Some)
        .map_err(|_| corrupt())
}

/// Writes `sidecar_binding/v1` into an open `<db>.derived` write transaction.
pub(crate) fn write_sidecar_binding(
    write: &redb::WriteTransaction,
    binding: StoredSidecarBindingV1,
) -> Result<(), StorageError> {
    let encoded = encode_sidecar_binding_v1(binding);
    let mut meta = write.open_table(META).map_err(table_error)?;
    meta.insert(META_SIDECAR_BINDING, encoded.as_slice())
        .map_err(precommit_storage_error)?;
    Ok(())
}

/// Ensures `<db>.derived` holds `binding` in its `META` table, committing with
/// immediate durability only when no binding is recorded yet. Fails closed if
/// an existing sidecar carries a foreign or corrupt binding.
pub(crate) fn ensure_sidecar_binding_written(
    derived: &Database,
    binding: StoredSidecarBindingV1,
) -> Result<(), StorageError> {
    let read = derived.begin_read().map_err(transaction_error)?;
    match read_sidecar_binding(&read) {
        Ok(Some(existing)) if existing == binding => return Ok(()),
        Ok(None) => {}
        Ok(Some(_)) | Err(_) => return Err(corrupt()),
    }
    drop(read);

    let mut write = derived.begin_write().map_err(transaction_error)?;
    write
        .set_durability(Durability::Immediate)
        .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
    write_sidecar_binding(&write, binding)?;
    write.commit().map_err(commit_error)?;
    Ok(())
}

/// Rewrites `<db>.derived`'s binding after an incarnation-changing primary commit
/// (`Fork` promotion, restore, or follower `Fork` anchor re-attachment).
///
/// If `<db>.derived` is absent, this is a no-op. If `<db>.derived` is unreadable
/// or does not match `expected_previous` (nor already `next`), it is discarded
/// so the next open rebuilds cleanly from authoritative sources.
pub(crate) fn rewrite_sidecar_binding_if_present(
    database_path: &Path,
    expected_previous: Option<StoredSidecarBindingV1>,
    next: StoredSidecarBindingV1,
) -> Result<(), StorageError> {
    let sidecar_path = derived_store_path(database_path);
    if !sidecar_path.exists() {
        return Ok(());
    }
    let mut builder = Builder::new();
    builder.set_cache_size(REDB_CACHE_SIZE_BYTES);
    let Ok(derived) = builder.open(&sidecar_path) else {
        return discard_replaced_derived_sidecar(database_path);
    };
    let existing = {
        let Ok(read) = derived.begin_read() else {
            drop(derived);
            return discard_replaced_derived_sidecar(database_path);
        };
        read_sidecar_binding(&read)
    };
    match existing {
        Ok(Some(current)) if current == next => return Ok(()),
        Ok(Some(current)) if expected_previous.is_none_or(|expected| expected == current) => {}
        _ => {
            drop(derived);
            return discard_replaced_derived_sidecar(database_path);
        }
    }
    let mut write = derived.begin_write().map_err(transaction_error)?;
    write
        .set_durability(Durability::Immediate)
        .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
    write_sidecar_binding(&write, next)?;
    write.commit().map_err(commit_error)?;
    Ok(())
}

/// Validates an existing `<db>.derived` sidecar against the primary store on open,
/// discarding it whole or per identity when binding, frontier, or base+tail
/// closure does not match (`ADR-0392` D9).
pub(crate) fn validate_or_discard_sidecar_on_open(
    primary_path: &Path,
    primary: &Database,
    retention_watermark: u64,
) -> Result<(), StorageError> {
    let sidecar_path = derived_store_path(primary_path);
    if !sidecar_path.exists() {
        return Ok(());
    }
    let Some((expected_binding, application_head)) = read_primary_binding_and_head(primary)? else {
        // An empty/uninitialized primary cannot own a pre-existing sidecar.
        return discard_replaced_derived_sidecar(primary_path);
    };
    let mut builder = Builder::new();
    builder.set_cache_size(REDB_CACHE_SIZE_BYTES);
    let Ok(derived) = builder.open(&sidecar_path) else {
        return discard_replaced_derived_sidecar(primary_path);
    };

    let action = {
        let Ok(read) = derived.begin_read() else {
            drop(derived);
            return discard_replaced_derived_sidecar(primary_path);
        };
        let binding_ok = matches!(
            read_sidecar_binding(&read),
            Ok(Some(binding)) if binding == expected_binding
        );
        if !binding_ok {
            SidecarInspectionAction::DiscardWhole
        } else {
            let primary_read = primary.begin_read().map_err(transaction_error)?;
            inspect_sidecar_controls(&primary_read, &read, application_head, retention_watermark)?
        }
    };

    match action {
        SidecarInspectionAction::Keep => Ok(()),
        SidecarInspectionAction::DiscardWhole => {
            drop(derived);
            discard_replaced_derived_sidecar(primary_path)
        }
        SidecarInspectionAction::DiscardIdentities(identities) => {
            discard_sidecar_identities(&derived, &identities)?;
            Ok(())
        }
    }
}

fn inspect_sidecar_controls(
    primary_read: &redb::ReadTransaction,
    read: &redb::ReadTransaction,
    application_head: FrontierPosition,
    retention_watermark: u64,
) -> Result<SidecarInspectionAction, StorageError> {
    let controls = match read.open_table(PROJECTION_FRONTIER) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => {
            return Ok(SidecarInspectionAction::DiscardWhole);
        }
        Err(error) => return Err(table_error(error)),
    };
    let source_objects = primary_read
        .open_table(redb::TableDefinition::<&[u8], &[u8]>::new(
            riffdb_storage_api::AuthoritativeNamespaceV3::ProjectionSourceObjects.table(),
        ))
        .ok();
    let budget = ProjectionSourceWorkingBudgetV1::new();
    let mut stale_identities = Vec::new();
    for entry in controls.iter().map_err(precommit_storage_error)? {
        let (raw_key, raw_value) = entry.map_err(precommit_storage_error)?;
        // Leave unreadable rows in a legitimately bound sidecar for startup
        // validation and retention fencing to report as typed findings/refusals.
        let Ok(frontier_key) = decode_projection_frontier_key(raw_key.value()) else {
            continue;
        };
        let Ok(decoded) = decode_projection_control_v1(raw_value.value()) else {
            continue;
        };
        let control = decoded.into_parts().0;
        if control.identity() != frontier_key.identity() {
            continue;
        }
        let any_ahead = [control.published(), control.candidate()]
            .into_iter()
            .flatten()
            .any(|position| position.frontier() > application_head);
        if any_ahead {
            return Ok(SidecarInspectionAction::DiscardWhole);
        }
        let lacks_base_closure = [control.published(), control.candidate()]
            .into_iter()
            .flatten()
            .filter(|position| position.frontier() != FrontierPosition::BeforeFirst)
            .any(|position| {
                match source_base::read_read(
                    read,
                    control.identity(),
                    position.generation(),
                    position.frontier(),
                    &budget,
                ) {
                    Ok(Some(base)) => {
                        let missing_object = source_objects.as_ref().is_none_or(|table| {
                            let key =
                                crate::source_keys::source_object_key(base.reference().locator());
                            !matches!(table.get(key.as_slice()), Ok(Some(_)))
                        });
                        missing_object
                            || (retention_watermark > 0
                                && base.applied_through().get() < retention_watermark)
                    }
                    Ok(None) => retention_watermark > 0,
                    Err(_) => retention_watermark > 0,
                }
            });
        if lacks_base_closure {
            stale_identities.push(control.identity().clone());
        }
    }
    if stale_identities.is_empty() {
        Ok(SidecarInspectionAction::Keep)
    } else {
        Ok(SidecarInspectionAction::DiscardIdentities(stale_identities))
    }
}

enum SidecarInspectionAction {
    Keep,
    DiscardWhole,
    DiscardIdentities(Vec<ProjectionIdentity>),
}

pub(super) fn discard_sidecar_identities(
    derived: &Database,
    identities: &[ProjectionIdentity],
) -> Result<(), StorageError> {
    let mut write = derived.begin_write().map_err(transaction_error)?;
    write
        .set_durability(Durability::Immediate)
        .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
    for identity in identities {
        let frontier_key = ProjectionFrontierKey::new(identity.clone());
        write
            .open_table(PROJECTION_FRONTIER)
            .map_err(table_error)?
            .remove(encode_projection_frontier_key(&frontier_key))
            .map_err(precommit_storage_error)?;

        let state_prefix = identity_state_prefix(identity);
        write
            .open_table(PROJECTION_STATE)
            .map_err(table_error)?
            .retain(|key, _| !key.starts_with(state_prefix.as_slice()))
            .map_err(precommit_storage_error)?;

        let marker_prefix = identity_marker_prefix(identity);
        write
            .open_table(PROJECTION_APPLIED)
            .map_err(table_error)?
            .retain(|key, _| !key.starts_with(marker_prefix.as_slice()))
            .map_err(precommit_storage_error)?;

        source_base::delete_identity_bases(&write, identity)?;
    }
    write.commit().map_err(commit_error)?;
    Ok(())
}

fn identity_state_prefix(identity: &ProjectionIdentity) -> Vec<u8> {
    let mut prefix = projection_state_namespace_prefix(identity, ProjectionGeneration::first());
    prefix.truncate(prefix.len().saturating_sub(std::mem::size_of::<u64>()));
    prefix
}

fn identity_marker_prefix(identity: &ProjectionIdentity) -> Vec<u8> {
    let mut prefix = projection_marker_namespace_prefix(identity, ProjectionGeneration::first());
    prefix.truncate(prefix.len().saturating_sub(std::mem::size_of::<u64>()));
    prefix
}
