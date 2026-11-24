//! Row transform, pin derivation and `.sagalog` fold for the offline saga
//! conversion (`ADR-0381` decisions 12 and 13).
//!
//! These are the pieces ADR-0384's conversion (WP-976) registers on the
//! `riffdbd --convert-storage` host and runs after the catalog cut. Nothing
//! here runs in a running server, and nothing here commits: the host writes
//! each converted row in its own bounded commits under the direct attribution
//! `StorageFormatMigration`, skipping rows already in the V2 layout, then
//! removes the `.sagalog`. The conversion alone keeps the V1 decoder.

use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::path::Path;

use redb::{ReadTransaction, ReadableTable};
use riffdb_storage_api::{
    AuditPrincipalV1, StorageError, StorageErrorKind, StoredAdministrationAuditRecordV1,
};
use riffdb_types::{
    CapabilityId, CommittedSagaStepRecordV1, SagaId, SagaRetainedAuthorityV1, SagaRowFormatV1,
    ServiceAuditPhaseV1, StepAuthorityPinV1, StoredSagaInstanceV2, convert_saga_row_v1_to_v2,
    derive_saga_step_request_id,
};

use crate::error::{precommit_storage_error, storage_error, table_error};

/// Upper bound on the audit rows one step request id may carry (its started
/// and terminal phases, with room for a retried lifecycle).
const MAX_STEP_AUDIT_ROWS: usize = 8;

/// Derives the pin of one committed ledger entry (`ADR-0381` decision 12).
///
/// The pin names a capability by its identity, never by revision equality:
/// first the principal of the step commit's own audit row when it is
/// retained, otherwise the saga's retained authority, which under the
/// `ADR-0377` subset rule is never wider than what authorised an earlier step.
/// The named capability record must exist; when no evidence names an existing
/// one, the entry is `Underivable`.
pub fn derive_saga_step_authority_pin(
    step_commit_principal: Option<&AuditPrincipalV1>,
    retained: &SagaRetainedAuthorityV1,
    mut capability_exists: impl FnMut(CapabilityId) -> Result<bool, StorageError>,
) -> Result<StepAuthorityPinV1, StorageError> {
    let candidates: [Option<(CapabilityId, NonZeroU64)>; 2] = [
        step_commit_principal
            .map(|principal| (principal.capability_id(), principal.capability_revision())),
        Some((retained.capability_id(), retained.capability_revision())),
    ];
    for (capability_id, capability_revision) in candidates.into_iter().flatten() {
        if capability_exists(capability_id)? {
            return Ok(StepAuthorityPinV1::Pinned {
                capability_id,
                capability_revision,
            });
        }
    }
    Ok(StepAuthorityPinV1::Underivable)
}

/// Reads the principal of the step commit's own audit row: the audit rows
/// keyed by the step command's request id, the terminal phase preferred.
/// `None` when no such row is retained.
pub fn read_saga_step_commit_principal(
    read: &ReadTransaction,
    saga_id: SagaId,
    entry: &CommittedSagaStepRecordV1,
) -> Result<Option<AuditPrincipalV1>, StorageError> {
    let request_id = derive_saga_step_request_id(saga_id, entry.step_index(), entry.direction())
        .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
    let index = read
        .open_table(crate::layout::AUDIT_BY_REQUEST)
        .map_err(table_error)?;
    let audit = read.open_table(crate::layout::AUDIT).map_err(table_error)?;
    let commits = read
        .open_table(crate::layout::COMMITS)
        .map_err(table_error)?;
    let events = read
        .open_table(crate::layout::EVENTS)
        .map_err(table_error)?;
    let prefix = crate::keys::encode_audit_by_request_prefix(request_id);
    let mut started = None;
    for row in index
        .range::<&[u8]>(prefix.as_slice()..)
        .map_err(precommit_storage_error)?
        .take(MAX_STEP_AUDIT_ROWS)
    {
        let (key, _) = row.map_err(precommit_storage_error)?;
        if !key.value().starts_with(prefix.as_slice()) {
            break;
        }
        let (_, sequence) = crate::keys::decode_audit_by_request_key(key.value())
            .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
        let Some(encoded) = audit
            .get(crate::keys::encode_audit_key(sequence).as_slice())
            .map_err(precommit_storage_error)?
        else {
            continue;
        };
        let record = crate::codec::decode_administration_audit_with_command_tables(
            encoded.value(),
            &commits,
            &events,
        )?
        .into_parts()
        .0;
        let StoredAdministrationAuditRecordV1::Service(service) = record else {
            continue;
        };
        let Some(principal) = service.principal().cloned() else {
            continue;
        };
        if service.phase() == ServiceAuditPhaseV1::Started {
            started.get_or_insert(principal);
        } else {
            return Ok(Some(principal));
        }
    }
    Ok(started)
}

/// Converts one saga row for the offline conversion: a V1 row is rewritten as
/// V2 with a pin derived for every ledger entry from the evidence in `read`;
/// a V2 row is returned unchanged (`ADR-0381` decision 13: idempotent per
/// row, decided by the row's own form).
pub fn convert_saga_row_for_conversion(
    read: &ReadTransaction,
    row: StoredSagaInstanceV2,
) -> Result<StoredSagaInstanceV2, StorageError> {
    if row.row_format() == SagaRowFormatV1::V2 {
        return Ok(row);
    }
    let capabilities = read
        .open_table(crate::layout::CAPABILITIES)
        .map_err(table_error)?;
    let mut failure = None;
    let converted = convert_saga_row_v1_to_v2(row, |saga, entry| {
        let pin =
            read_saga_step_commit_principal(read, saga.saga_id(), entry).and_then(|principal| {
                derive_saga_step_authority_pin(
                    principal.as_ref(),
                    saga.retained_authority(),
                    |capability_id| {
                        capabilities
                            .get(crate::keys::encode_capability_key(capability_id).as_slice())
                            .map(|row| row.is_some())
                            .map_err(precommit_storage_error)
                    },
                )
            });
        pin.unwrap_or_else(|error| {
            failure.get_or_insert(error);
            StepAuthorityPinV1::Underivable
        })
    })
    .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
    match failure {
        Some(error) => Err(error),
        None => Ok(converted),
    }
}

/// Reads every saga of a stopped store as the conversion keeps it: each saga
/// row in either layout, folded with the `.sagalog` beside `database_path`,
/// keeping for each saga the higher revision of row and log (`ADR-0381`
/// decision 12). An installation campaign row is skipped.
pub fn read_sagas_for_conversion(
    read: &ReadTransaction,
    database_path: &Path,
) -> Result<BTreeMap<SagaId, StoredSagaInstanceV2>, StorageError> {
    let table = read
        .open_table(crate::layout::APPLICATION_INSTALLATION_CAMPAIGNS)
        .map_err(table_error)?;
    let mut sagas = BTreeMap::new();
    for row in table.iter().map_err(precommit_storage_error)? {
        let (key, value) = row.map_err(precommit_storage_error)?;
        if let Some(saga) = crate::saga::decode_saga_row_if_present(key.value(), value.value())? {
            sagas.insert(saga.saga_id(), saga);
        }
    }
    for logged in crate::saga::read_legacy_saga_log(database_path)? {
        if sagas
            .get(&logged.saga_id())
            .is_none_or(|row| row.revision() < logged.revision())
        {
            sagas.insert(logged.saga_id(), logged);
        }
    }
    Ok(sagas)
}

/// The key and value bytes of one saga row as the shared campaign table
/// stores it, for the conversion's commit.
pub fn encode_saga_row_for_conversion(
    row: &StoredSagaInstanceV2,
) -> Result<(Vec<u8>, Vec<u8>), StorageError> {
    let envelope = crate::saga::encode_saga_envelope(row)?;
    let encoded = crate::codec::encode_application_installation_campaign_v1(&envelope)?;
    Ok((
        row.saga_id().as_bytes().to_vec(),
        encoded.as_bytes().to_vec(),
    ))
}

/// Deletes the `.sagalog` beside `database_path`, if any, and syncs its
/// directory. Idempotent; the conversion runs it after every row is V2.
pub fn remove_legacy_saga_log(database_path: &Path) -> Result<(), StorageError> {
    let path = crate::saga::saga_wal_path(database_path);
    match std::fs::remove_file(&path) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(_) => return Err(storage_error(StorageErrorKind::Unavailable)),
    }
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    std::fs::File::open(parent)
        .and_then(|directory| directory.sync_all())
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))
}
