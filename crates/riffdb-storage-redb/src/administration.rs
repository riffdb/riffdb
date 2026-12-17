//! Redb catalog, audit, and capability administration ports.

#[cfg(test)]
#[path = "administration_v3_retention_tests.rs"]
mod v3_retention_tests;

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use redb::{ReadableTable, ReadableTableMetadata};
use riffdb_storage_api::{
    ActiveCatalogPointerV1, ActiveQueryModulePointerV1, AdministrationAuditReader,
    AdministrationAuditScan, AdministrationAuditScanRequest, AdministrationSequenceAllocator,
    AuditPrincipalV1, AuditedAdmissionRepository, AuditedAdmissionRequestV1,
    AuditedAdmissionResultV1, CapabilityAdministrationOperationV1,
    CapabilityAdministrationTransactionPort, CapabilityBootstrapAdministrationRepository,
    CapabilityBootstrapIntentV1, CapabilityBootstrapMarkerV1, CapabilityBootstrapResult,
    CapabilityCreateAwaitingDecision, CapabilityCreateCandidateTransaction,
    CapabilityCreateCandidateV1, CapabilityCreateIntentV1, CapabilityCreateResult,
    CapabilityInventoryPageV1, CapabilityInventoryReader, CapabilityLifecycleV1,
    CapabilityLookupResult, CapabilityMutationCurrentStateV1, CapabilityReader,
    CapabilityRevokeAwaitingDecision, CapabilityRevokeCandidateTransaction,
    CapabilityRevokeCandidateV1, CapabilityRevokeIntentV1, CapabilityRevokeResult,
    CapabilityTokenLookupV1, CatalogActivationIntentV1, CatalogActivationResult,
    CatalogAdministrationRepository, CatalogRepository, CommandServiceAuditTransitionV1,
    EncodedPageItem, MAX_READABLE_DIGEST_KEYS, MAX_RETAINED_QUERY_MODULES,
    MAX_RETAINED_REACTIVE_MODULES, MAX_SCAN_PAGE_BYTES, QueryModuleActivationIntentV1,
    QueryModuleActivationResult, QueryModuleActiveExpectationV1,
    QueryModuleAdministrationRepository, QueryModuleRepository,
    ReactiveModuleAdministrationRepository, ReactiveModulePublicationIntentV1,
    ReactiveModulePublicationResult, ReactiveModuleRepository, SequenceAllocationError,
    ServiceAuditAppendIntentV1, ServiceAuditAppendRepository, ServiceAuditAppendResult,
    StagedCommandAuditLinkEvidenceV1, StorageError, StorageErrorKind, StorageScanLimit,
    StoredAdministrationAuditRecordV1, StoredCapabilityAdministrationV1, StoredCapabilityRecordV1,
    StoredCatalogAdministrationV1, StoredContractBundleV1, StoredContractMigrationEdgeV1,
    StoredContractMigrationRecordV1, StoredQueryModuleAdministrationV1, StoredQueryModuleV1,
    StoredReactiveModuleAdministrationV1, StoredReactiveModuleV1, StoredServiceAuditRecordV1,
    TransactionCurrentCapabilityObservationV1,
};
use riffdb_types::{
    AdministrationSequence, CapabilityId, CapabilityTokenDigest, ContractBundleHash,
    ContractLineage, ContractVersion, MigrationBundleHash, QueryModuleHash, ReactiveModuleHash,
    RequestId, ServiceAuditLinkV1, ServiceAuditPhaseV1, ServiceAuditTargetV1, ServiceOperationV1,
};

use crate::application::stage_admission_group;
use crate::codec::{
    decode_active_catalog_pointer_v1, decode_administration_audit_record_v1,
    decode_administration_audit_with_command_tables, decode_administration_sequence_allocator_v1,
    decode_capability_bootstrap_marker_v1, decode_capability_record_v1,
    decode_capability_token_lookup_v1, decode_commit_with_event_table, decode_contract_bundle_v1,
    decode_database_identity_v1, decode_provenance_record_v1,
    decode_query_module_administration_v1, decode_query_module_v1, decode_reactive_module_v1,
    encode_active_catalog_pointer_v1, encode_administration_audit_record_v1,
    encode_administration_sequence_allocator_v1, encode_capability_bootstrap_marker_v1,
    encode_capability_record_v1, encode_capability_token_lookup_v1, encode_contract_bundle_v1,
    encode_query_module_administration_v1, encode_query_module_v1, encode_reactive_module_v1,
};
use crate::command_authority::{command_member_at, command_member_at_access};
use crate::error::{precommit_storage_error, storage_error, table_error};
use crate::hooks::RedbTestOperation;
use crate::journal::{JournalMutation, JournalTable};
use crate::keys::{
    decode_audit_key, decode_capability_key, decode_catalog_serving_floor_value,
    decode_contract_migration_bundle_value, decode_contract_migration_operation_key,
    encode_active_query_module_key, encode_application_sequence_key, encode_audit_key,
    encode_capability_key, encode_capability_token_key, encode_catalog_serving_floor_key,
    encode_catalog_serving_floor_value, encode_contract_bundle_key,
    encode_contract_migration_bundle_key, encode_contract_migration_operation_key,
    encode_contract_write_retirement_key, encode_provenance_key, encode_query_module_key,
    encode_reactive_module_key, is_contract_migration_bundle_key,
};
use crate::layout::{
    APPLICATION_INSTALLATION_CAMPAIGNS, AUDIT, CAPABILITIES, CAPABILITY_TOKENS, CATALOG_ACTIVE,
    CATALOG_ACTIVE_KEY, COMMITS, CONTRACT_BUNDLES, CONTRACT_MIGRATIONS, CONTRACT_WRITE_RETIREMENTS,
    EVENTS, META, META_ADMINISTRATION_SEQUENCE, META_CAPABILITY_BOOTSTRAP, META_DATABASE_ID,
    PROVENANCE, QUERY_MODULE_ACTIVE, QUERY_MODULES, REACTIVE_MODULES,
};
use crate::store::{RedbOperationalPorts, RedbReadAccess, RedbWriteAccess};

fn decoded_value<T>(item: EncodedPageItem<T>) -> T {
    item.into_parts().0
}

fn corrupt() -> StorageError {
    storage_error(StorageErrorKind::CorruptData)
}

fn invariant() -> StorageError {
    storage_error(StorageErrorKind::InvariantViolation)
}

fn sequence_error(error: SequenceAllocationError) -> StorageError {
    match error {
        SequenceAllocationError::Exhausted => storage_error(StorageErrorKind::SequenceExhausted),
        SequenceAllocationError::ZeroCount | SequenceAllocationError::TooMany => invariant(),
    }
}

fn read_database_id(
    transaction: &crate::store::OperationalWriteTransaction,
) -> Result<riffdb_types::DatabaseId, StorageError> {
    let table = transaction.open_table(META).map_err(table_error)?;
    let value = table
        .get(META_DATABASE_ID)
        .map_err(precommit_storage_error)?
        .ok_or_else(corrupt)?;
    Ok(*decode_database_identity_v1(value.value())?.value())
}

pub(crate) fn read_database_id_readonly(
    transaction: &redb::ReadTransaction,
) -> Result<riffdb_types::DatabaseId, StorageError> {
    let table = transaction.open_table(META).map_err(table_error)?;
    let value = table
        .get(META_DATABASE_ID)
        .map_err(precommit_storage_error)?
        .ok_or_else(corrupt)?;
    Ok(*decode_database_identity_v1(value.value())?.value())
}

pub(crate) fn read_administration_allocator(
    transaction: &crate::store::OperationalWriteTransaction,
) -> Result<AdministrationSequenceAllocator, StorageError> {
    let table = transaction.open_table(META).map_err(table_error)?;
    let value = table
        .get(META_ADMINISTRATION_SEQUENCE)
        .map_err(precommit_storage_error)?
        .ok_or_else(corrupt)?;
    decode_administration_sequence_allocator_v1(value.value()).map(decoded_value)
}

fn read_administration_allocator_readonly(
    transaction: &redb::ReadTransaction,
) -> Result<AdministrationSequenceAllocator, StorageError> {
    let table = transaction.open_table(META).map_err(table_error)?;
    let value = table
        .get(META_ADMINISTRATION_SEQUENCE)
        .map_err(precommit_storage_error)?
        .ok_or_else(corrupt)?;
    decode_administration_sequence_allocator_v1(value.value()).map(decoded_value)
}

fn read_administration_allocator_access(
    access: &RedbReadAccess,
) -> Result<AdministrationSequenceAllocator, StorageError> {
    let encoded = access
        .read_value(JournalTable::Meta, META_ADMINISTRATION_SEQUENCE.as_bytes())?
        .ok_or_else(corrupt)?;
    decode_administration_sequence_allocator_v1(&encoded).map(decoded_value)
}

fn decode_native_operator_audit(
    ports: &RedbOperationalPorts,
    encoded: &[u8],
) -> Result<Option<EncodedPageItem<StoredAdministrationAuditRecordV1>>, StorageError> {
    riffdb_storage_api::decode_native_control_audit_admitted_v1(
        encoded,
        ports.shared.database.source_working_budget(),
    )
    .map_err(|error| match error {
        riffdb_storage_api::ProjectionSourceRecordDecodeErrorV1::AdmissionUnavailable => {
            storage_error(StorageErrorKind::Unavailable)
        }
        riffdb_storage_api::ProjectionSourceRecordDecodeErrorV1::Codec(error) => {
            crate::error::codec_error(error)
        }
    })
}

pub(crate) fn read_administration_record_access(
    ports: &RedbOperationalPorts,
    access: &RedbReadAccess,
    sequence: AdministrationSequence,
) -> Result<StoredAdministrationAuditRecordV1, StorageError> {
    let key = encode_audit_key(sequence);
    let physical = access
        .read_value(JournalTable::Audit, key.as_slice())?
        .map(|encoded| {
            if let Some(item) = decode_native_operator_audit(ports, &encoded)? {
                return Ok(decoded_value(item));
            }
            match riffdb_storage_api::decode_command_audit_locator_v1(&encoded) {
                Ok(locator) => {
                    let locator = locator.into_parts().0;
                    let command = command_member_at_access(access, locator.commit_sequence())?
                        .ok_or_else(corrupt)?;
                    let base = command.base();
                    let audit = match locator.member() {
                        riffdb_storage_api::StoredCommandAuditMemberV1::Started => {
                            base.started_audit()
                        }
                        riffdb_storage_api::StoredCommandAuditMemberV1::Terminal => {
                            base.terminal_audit()
                        }
                    };
                    Ok(StoredAdministrationAuditRecordV1::Service(audit.clone()))
                }
                Err(_) => Ok(decoded_value(decode_administration_audit_record_v1(
                    &encoded,
                )?)),
            }
        })
        .transpose()?;
    let derived = ports
        .indexed_command_audit_at_access(access, sequence)?
        .map(StoredAdministrationAuditRecordV1::Service);
    let record = match (physical, derived) {
        (Some(physical), Some(derived)) if physical == derived => physical,
        (Some(record), None) | (None, Some(record)) => record,
        (None, None) | (Some(_), Some(_)) => return Err(corrupt()),
    };
    if record.administration_sequence() != sequence {
        return Err(corrupt());
    }
    Ok(record)
}

fn validate_administration_stream_access(
    ports: &RedbOperationalPorts,
    access: &RedbReadAccess,
) -> Result<AdministrationSequenceAllocator, StorageError> {
    let allocator = read_administration_allocator_access(access)?;
    let mut current = AdministrationSequence::first();
    loop {
        let present = match allocator {
            AdministrationSequenceAllocator::Next(next) => current < next,
            AdministrationSequenceAllocator::Exhausted => true,
        };
        if !present {
            return Ok(allocator);
        }
        read_administration_record_access(ports, access, current)?;
        let Some(next) = current.checked_next() else {
            return if allocator == AdministrationSequenceAllocator::Exhausted {
                Ok(allocator)
            } else {
                Err(corrupt())
            };
        };
        current = next;
    }
}

fn read_administration_record_readonly(
    ports: &RedbOperationalPorts,
    transaction: &RedbReadAccess,
    sequence: AdministrationSequence,
) -> Result<StoredAdministrationAuditRecordV1, StorageError> {
    let table = transaction.open_table(AUDIT).map_err(table_error)?;
    let commits = transaction.open_table(COMMITS).map_err(table_error)?;
    let events = transaction.open_table(EVENTS).map_err(table_error)?;
    let key = encode_audit_key(sequence);
    let physical = table
        .get(key.as_slice())
        .map_err(precommit_storage_error)?
        .map(|value| {
            if let Some(item) = decode_native_operator_audit(ports, value.value())? {
                return Ok(decoded_value(item));
            }
            decode_administration_audit_with_command_tables(value.value(), &commits, &events)
                .map(decoded_value)
        })
        .transpose()?;
    // Resolve derived command audits through this reader's own pinned snapshot
    // so concurrent online retention (which materializes AUDIT rows and deletes
    // COMMAND_LOCATORS in one transaction) cannot tear two snapshots apart.
    let derived = ports
        .indexed_command_audit_at_access(transaction, sequence)?
        .map(StoredAdministrationAuditRecordV1::Service);
    let record = match (physical, derived) {
        (Some(physical), Some(derived)) if physical == derived => physical,
        (Some(record), None) | (None, Some(record)) => record,
        (None, None) | (Some(_), Some(_)) => return Err(corrupt()),
    };
    if record.administration_sequence() != sequence {
        return Err(corrupt());
    }
    Ok(record)
}

pub(crate) fn validate_administration_tail(
    access: &crate::store::RedbWriteAccess,
) -> Result<AdministrationSequenceAllocator, StorageError> {
    let allocator_bytes = access
        .read_command_value(JournalTable::Meta, META_ADMINISTRATION_SEQUENCE.as_bytes())?
        .ok_or_else(corrupt)?;
    let allocator = decoded_value(decode_administration_sequence_allocator_v1(
        &allocator_bytes,
    )?);
    let expected_last = match allocator {
        AdministrationSequenceAllocator::Next(next) => {
            AdministrationSequence::new(next.get().saturating_sub(1))
        }
        AdministrationSequenceAllocator::Exhausted => AdministrationSequence::new(u64::MAX),
    };
    let Some(expected_last) = expected_last else {
        if !access
            .read_command_range(JournalTable::Audit, &[0], &[u8::MAX; 9], 1)?
            .is_empty()
        {
            return Err(corrupt());
        }
        return Ok(allocator);
    };
    let key = encode_audit_key(expected_last);
    // A command's service audits live inside its command segment and have no
    // physical AUDIT row. Its audit-sequence locator row, read through this
    // writer's own view (staged and sealed commands included), answers; its
    // absence is authoritative for that view (ADR-0420 decision 4).
    let derived = access
        .command_audit_record(expected_last)?
        .map(StoredAdministrationAuditRecordV1::Service);
    let physical_bytes = access.read_command_value(JournalTable::Audit, key.as_slice())?;
    let native_origin = physical_bytes
        .as_deref()
        .and_then(|encoded| riffdb_proto::envelope::inspect_readable_record_role_v1(encoded).ok())
        .is_some_and(|role| {
            matches!(
                role,
                "riffdb.storage.v1.StoredAuthoritativeCatalogTransitionV1"
                    | "riffdb.storage.v1.StoredSourceInheritanceAdministrationV1"
            )
        });
    if native_origin {
        // Canonical bytes were fully validated by this actual engine's Empty
        // owner. The ordinary append checks exact immutable evidence only;
        // background Source capacity can never refuse this command.
        if derived.is_some() {
            return Err(corrupt());
        }
        let encoded = physical_bytes.as_deref().ok_or_else(corrupt)?;
        if access.validate_native_origin_head(key.as_slice(), encoded)? != expected_last {
            return Err(corrupt());
        }
        validate_no_later_audit_row(access, expected_last)?;
        return Ok(allocator);
    }
    let physical = physical_bytes
        .map(
            |value| match decode_administration_audit_record_v1(&value) {
                Ok(record) => Ok(Some(decoded_value(record))),
                Err(_) if riffdb_storage_api::decode_command_audit_locator_v1(&value).is_ok() => {
                    Ok(None)
                }
                Err(error) => Err(error),
            },
        )
        .transpose()?
        .flatten();
    let exact = match (physical, derived) {
        (Some(physical), Some(derived)) if physical == derived => physical,
        (Some(physical), None) | (None, Some(physical)) => physical,
        (None, None) | (Some(_), Some(_)) => return Err(corrupt()),
    };
    if exact.administration_sequence() != expected_last {
        return Err(corrupt());
    }
    validate_no_later_audit_row(access, expected_last)?;
    Ok(allocator)
}

fn validate_no_later_audit_row(
    access: &crate::store::RedbWriteAccess,
    expected_last: AdministrationSequence,
) -> Result<(), StorageError> {
    let next_key = expected_last.checked_next().map(encode_audit_key);
    if let Some(next_key) = next_key
        && !access
            .read_command_range(JournalTable::Audit, next_key.as_slice(), &[u8::MAX; 9], 1)?
            .is_empty()
    {
        return Err(corrupt());
    }
    Ok(())
}

fn command_audit_at_transaction_tail<T>(
    commits: &T,
    sequence: AdministrationSequence,
) -> Result<Option<StoredServiceAuditRecordV1>, StorageError>
where
    T: ReadableTable<&'static [u8], &'static [u8]>,
{
    let Some((_, value)) = commits.last().map_err(precommit_storage_error)? else {
        return Ok(None);
    };
    let Ok(segment) = crate::history_stub::decode_segment_value(value.value()) else {
        return Ok(None);
    };
    let Some(command) = segment.value().commands().last() else {
        return Err(corrupt());
    };
    for record in [
        command.base().started_audit(),
        command.base().terminal_audit(),
    ] {
        if record.administration_sequence() == sequence {
            return Ok(Some(record.clone()));
        }
    }
    Ok(None)
}

/// Proves the audit tail agrees with the allocator in O(1) table probes.
///
/// Startup and every public read validate the complete contiguous stream. Once
/// that proof holds, typed writes preserve it inductively: the only audit
/// mutation appends exactly the allocator-owned next sequence and atomically
/// advances the allocator. Checking count plus the exact decoded tail therefore
/// rejects a lost, duplicated, reordered, or allocator-skewed transition
/// without rescanning all retained history for every append.
///
/// Shared verbatim by the write path and by the read-transaction republish
/// probe so the two can never disagree about which streams are admissible.
fn validate_administration_tail_readonly(
    ports: &RedbOperationalPorts,
    transaction: &RedbReadAccess,
) -> Result<AdministrationSequenceAllocator, StorageError> {
    let allocator = read_administration_allocator_readonly(transaction)?;
    let audit = transaction.open_table(AUDIT).map_err(table_error)?;
    let expected_last = match allocator {
        AdministrationSequenceAllocator::Next(next) => {
            AdministrationSequence::new(next.get().saturating_sub(1))
        }
        AdministrationSequenceAllocator::Exhausted => AdministrationSequence::new(u64::MAX),
    };
    let Some(expected_last) = expected_last else {
        if audit.last().map_err(precommit_storage_error)?.is_some() {
            return Err(corrupt());
        }
        return Ok(allocator);
    };
    let key = encode_audit_key(expected_last);
    let (physical, native_origin) =
        match audit.get(key.as_slice()).map_err(precommit_storage_error)? {
            Some(value) => {
                if crate::native_source_fresh::checked_origin_row(
                    &ports.shared.database,
                    transaction,
                    key.as_slice(),
                    value.value(),
                )? {
                    (None, true)
                } else {
                    let commits = transaction.open_table(COMMITS).map_err(table_error)?;
                    let events = transaction.open_table(EVENTS).map_err(table_error)?;
                    (
                        Some(decoded_value(
                            decode_administration_audit_with_command_tables(
                                value.value(),
                                &commits,
                                &events,
                            )?,
                        )),
                        false,
                    )
                }
            }
            None => (None, false),
        };
    let derived = match ports.indexed_command_audit_at_access(transaction, expected_last)? {
        Some(indexed) => Some(indexed),
        None => {
            let commits = transaction.open_table(COMMITS).map_err(table_error)?;
            command_audit_at_transaction_tail(&commits, expected_last)?
        }
    }
    .map(StoredAdministrationAuditRecordV1::Service);
    if native_origin {
        // The republish probe uses the same actual-owner fixed origin evidence
        // as the write twin. It never takes Source decode admission.
        if derived.is_some() {
            return Err(corrupt());
        }
    } else {
        let exact = match (physical, derived) {
            (Some(physical), Some(derived)) if physical == derived => physical,
            (Some(record), None) | (None, Some(record)) => record,
            (None, None) | (Some(_), Some(_)) => return Err(corrupt()),
        };
        if exact.administration_sequence() != expected_last {
            return Err(corrupt());
        }
    }
    if let Some((last_key, _)) = audit.last().map_err(precommit_storage_error)?
        && decode_audit_key(last_key.value()).map_err(|_| corrupt())? > expected_last
    {
        return Err(corrupt());
    }
    Ok(allocator)
}

fn validate_administration_stream_readonly(
    ports: &RedbOperationalPorts,
    transaction: &RedbReadAccess,
) -> Result<(), StorageError> {
    let allocator = read_administration_allocator_readonly(transaction)?;
    let mut current = AdministrationSequence::first();
    loop {
        let present = match allocator {
            AdministrationSequenceAllocator::Next(next) => current < next,
            AdministrationSequenceAllocator::Exhausted => true,
        };
        if !present {
            return Ok(());
        }
        read_administration_record_readonly(ports, transaction, current)?;
        let Some(next) = current.checked_next() else {
            return if allocator == AdministrationSequenceAllocator::Exhausted {
                Ok(())
            } else {
                Err(corrupt())
            };
        };
        current = next;
    }
}

pub(crate) fn allocate_sequences(
    allocator: AdministrationSequenceAllocator,
    count: u16,
) -> Result<(Vec<AdministrationSequence>, AdministrationSequenceAllocator), StorageError> {
    let allocation = allocator
        .allocate_consecutive(count)
        .map_err(sequence_error)?;
    Ok((allocation.assigned().to_vec(), allocation.next()))
}

pub(crate) fn write_administration_allocator(
    transaction: &crate::store::OperationalWriteTransaction,
    expected: AdministrationSequenceAllocator,
    next: AdministrationSequenceAllocator,
) -> Result<(), StorageError> {
    let encoded = encode_administration_sequence_allocator_v1(next)?;
    let mut table = transaction.open_table(META).map_err(table_error)?;
    let current = table
        .get(META_ADMINISTRATION_SEQUENCE)
        .map_err(precommit_storage_error)?
        .ok_or_else(corrupt)?;
    let decoded = decoded_value(decode_administration_sequence_allocator_v1(
        current.value(),
    )?);
    drop(current);
    if decoded != expected {
        return Err(invariant());
    }
    table
        .insert(META_ADMINISTRATION_SEQUENCE, encoded.as_bytes())
        .map_err(precommit_storage_error)?;
    Ok(())
}

fn write_administration_allocator_in_permitted_access(
    access: &RedbWriteAccess,
    expected: AdministrationSequenceAllocator,
    next: AdministrationSequenceAllocator,
) -> Result<(), StorageError> {
    write_administration_allocator(access.transaction()?, expected, next)
}

fn write_administration_allocator_in_access(
    access: &RedbWriteAccess,
    expected: AdministrationSequenceAllocator,
    next: AdministrationSequenceAllocator,
) -> Result<(), StorageError> {
    let current = access
        .read_command_value(JournalTable::Meta, META_ADMINISTRATION_SEQUENCE.as_bytes())?
        .ok_or_else(corrupt)?;
    if decoded_value(decode_administration_sequence_allocator_v1(&current)?) != expected {
        return Err(invariant());
    }
    let encoded = encode_administration_sequence_allocator_v1(next)?;
    let replaced = access.put_command_value(
        JournalTable::Meta,
        META_ADMINISTRATION_SEQUENCE.as_bytes().to_vec(),
        encoded.into_bytes(),
    )?;
    if replaced.as_deref() != Some(current.as_slice()) {
        return Err(invariant());
    }
    Ok(())
}

fn write_service_audit_request_index(
    transaction: &crate::store::OperationalWriteTransaction,
    request_id: riffdb_types::RequestId,
    sequence: AdministrationSequence,
) -> Result<(), StorageError> {
    let index_key = crate::keys::encode_audit_by_request_key(request_id, sequence);
    let index_value = crate::codec::encode_service_audit_request_index_v1(
        riffdb_storage_api::StoredServiceAuditRequestIndexV1::new(request_id, sequence),
    )?;
    let mut index = transaction
        .open_table(crate::layout::AUDIT_BY_REQUEST)
        .map_err(table_error)?;
    if index
        .insert(index_key.as_slice(), index_value.as_bytes())
        .map_err(precommit_storage_error)?
        .is_some()
    {
        return Err(corrupt());
    }
    Ok(())
}

pub(crate) fn append_audit_record(
    transaction: &crate::store::OperationalWriteTransaction,
    record: &StoredAdministrationAuditRecordV1,
) -> Result<(), StorageError> {
    let key = encode_audit_key(record.administration_sequence());
    let encoded = encode_administration_audit_record_v1(record)?;
    let mut table = transaction.open_table(AUDIT).map_err(table_error)?;
    if table
        .insert(key.as_slice(), encoded.as_bytes())
        .map_err(precommit_storage_error)?
        .is_some()
    {
        return Err(corrupt());
    }
    drop(table);
    if let StoredAdministrationAuditRecordV1::Service(service) = record {
        write_service_audit_request_index(
            transaction,
            service.request_id(),
            service.administration_sequence(),
        )?;
    }
    Ok(())
}

fn append_audit_record_in_permitted_access(
    access: &RedbWriteAccess,
    record: &StoredAdministrationAuditRecordV1,
) -> Result<(), StorageError> {
    append_audit_record(access.transaction()?, record)
}

fn read_audit_record<T, C, E>(
    table: &T,
    commits: &C,
    events: &E,
    sequence: AdministrationSequence,
) -> Result<StoredAdministrationAuditRecordV1, StorageError>
where
    T: ReadableTable<&'static [u8], &'static [u8]>,
    C: ReadableTable<&'static [u8], &'static [u8]>,
    E: ReadableTable<&'static [u8], &'static [u8]>,
{
    let key = encode_audit_key(sequence);
    let value = table
        .get(key.as_slice())
        .map_err(precommit_storage_error)?
        .ok_or_else(corrupt)?;
    let record = decoded_value(decode_administration_audit_with_command_tables(
        value.value(),
        commits,
        events,
    )?);
    if record.administration_sequence() != sequence {
        return Err(corrupt());
    }
    Ok(record)
}

/// Returns the shared administration sequence of the one publication that
/// installed this exact immutable reactive module, if the stream retains it.
///
/// Reactive-module rows carry no administration sequence and the frozen durable
/// layout has no module-hash reverse index, so the authoritative stream is the
/// only source of the original publication's identity. Scanning it is bounded by
/// the stream itself, which is append-only, contiguous, and never pruned
/// (`validate_administration_tail`), and this runs only on the rare idempotent
/// republish transition, never on a publication that writes. Two records naming
/// one module hash is corruption: publication is immutable and single-writer.
fn published_reactive_module_sequence<T, C, E>(
    audit: &T,
    commits: &C,
    events: &E,
    module_hash: ReactiveModuleHash,
) -> Result<Option<AdministrationSequence>, StorageError>
where
    T: ReadableTable<&'static [u8], &'static [u8]>,
    C: ReadableTable<&'static [u8], &'static [u8]>,
    E: ReadableTable<&'static [u8], &'static [u8]>,
{
    let mut found = None;
    for entry in audit.iter().map_err(precommit_storage_error)? {
        let (_, value) = entry.map_err(precommit_storage_error)?;
        if crate::codec::is_catalog_fact_audit_row(value.value()) {
            continue;
        }
        let record = decoded_value(decode_administration_audit_with_command_tables(
            value.value(),
            commits,
            events,
        )?);
        if let StoredAdministrationAuditRecordV1::ReactiveModule(published) = record
            && published.module_hash() == module_hash
            && found.replace(published.administration_sequence()).is_some()
        {
            return Err(corrupt());
        }
    }
    Ok(found)
}

fn find_audit_record<T, C, E>(
    table: &T,
    commits: &C,
    events: &E,
    sequence: AdministrationSequence,
) -> Result<Option<StoredAdministrationAuditRecordV1>, StorageError>
where
    T: ReadableTable<&'static [u8], &'static [u8]>,
    C: ReadableTable<&'static [u8], &'static [u8]>,
    E: ReadableTable<&'static [u8], &'static [u8]>,
{
    let key = encode_audit_key(sequence);
    let Some(value) = table.get(key.as_slice()).map_err(precommit_storage_error)? else {
        return Ok(None);
    };
    let record = decoded_value(decode_administration_audit_with_command_tables(
        value.value(),
        commits,
        events,
    )?);
    if record.administration_sequence() != sequence {
        return Err(corrupt());
    }
    Ok(Some(record))
}

fn active_catalog_from_table<T>(table: &T) -> Result<Option<ActiveCatalogPointerV1>, StorageError>
where
    T: ReadableTable<&'static [u8], &'static [u8]>,
{
    let mut active = None;
    for entry in table.iter().map_err(precommit_storage_error)? {
        let (key, value) = entry.map_err(precommit_storage_error)?;
        if key.value() != CATALOG_ACTIVE_KEY {
            return Err(corrupt());
        }
        if active.is_some() {
            return Err(corrupt());
        }
        active = Some(decoded_value(decode_active_catalog_pointer_v1(
            value.value(),
        )?));
    }
    Ok(active)
}

fn read_active_catalog_write(
    transaction: &crate::store::OperationalWriteTransaction,
) -> Result<Option<ActiveCatalogPointerV1>, StorageError> {
    let table = transaction
        .open_table(CATALOG_ACTIVE)
        .map_err(table_error)?;
    active_catalog_from_table(&table)
}

pub(crate) fn read_contract_bundle_from_table<T>(
    table: &T,
    lineage: &ContractLineage,
    version: ContractVersion,
) -> Result<Option<StoredContractBundleV1>, StorageError>
where
    T: ReadableTable<&'static [u8], &'static [u8]>,
{
    let key = encode_contract_bundle_key(lineage, version).map_err(|_| invariant())?;
    let Some(value) = table.get(key.as_slice()).map_err(precommit_storage_error)? else {
        return Ok(None);
    };
    let bundle = decoded_value(decode_contract_bundle_v1(value.value())?);
    if bundle.lineage() != lineage || bundle.contract_version() != version {
        return Err(corrupt());
    }
    Ok(Some(bundle))
}

fn last_catalog_activation<T, C, E>(
    ports: &RedbOperationalPorts,
    table: &T,
    commits: &C,
    events: &E,
) -> Result<Option<StoredCatalogAdministrationV1>, StorageError>
where
    T: ReadableTable<&'static [u8], &'static [u8]>,
    C: ReadableTable<&'static [u8], &'static [u8]>,
    E: ReadableTable<&'static [u8], &'static [u8]>,
{
    let mut last = None;
    for entry in table.iter().map_err(precommit_storage_error)? {
        let (key, value) = entry.map_err(precommit_storage_error)?;
        let sequence = decode_audit_key(key.value()).map_err(|_| corrupt())?;
        let record = match decode_native_operator_audit(ports, value.value())? {
            Some(item) => decoded_value(item),
            None => decoded_value(decode_administration_audit_with_command_tables(
                value.value(),
                commits,
                events,
            )?),
        };
        if record.administration_sequence() != sequence {
            return Err(corrupt());
        }
        if let StoredAdministrationAuditRecordV1::Catalog(record) = record {
            last = Some(record);
        }
    }
    Ok(last)
}

fn last_contract_migration<T>(
    table: &T,
) -> Result<Option<StoredContractMigrationRecordV1>, StorageError>
where
    T: ReadableTable<&'static [u8], &'static [u8]>,
{
    let mut last = None;
    for entry in table.iter().map_err(precommit_storage_error)? {
        let (key, value) = entry.map_err(precommit_storage_error)?;
        if is_contract_migration_bundle_key(key.value()) {
            continue;
        }
        let operation =
            decode_contract_migration_operation_key(key.value()).map_err(|_| corrupt())?;
        let record =
            riffdb_storage_api::proto_codec::decode_contract_migration_record_v1(value.value())
                .map_err(|_| corrupt())?
                .into_parts()
                .0;
        if record.operation_id() != operation {
            return Err(corrupt());
        }
        if last
            .as_ref()
            .is_none_or(|prior: &StoredContractMigrationRecordV1| {
                prior.administration_sequence() < record.administration_sequence()
            })
        {
            last = Some(record);
        }
    }
    Ok(last)
}

fn active_authority_sequence(
    pointer: &ActiveCatalogPointerV1,
    catalog: Option<&StoredCatalogAdministrationV1>,
    migration: Option<&StoredContractMigrationRecordV1>,
) -> Result<AdministrationSequence, StorageError> {
    match (catalog, migration) {
        (Some(catalog), Some(migration))
            if catalog.administration_sequence() > migration.administration_sequence() =>
        {
            (catalog.activated() == pointer)
                .then_some(catalog.administration_sequence())
                .ok_or_else(corrupt)
        }
        (Some(catalog), Some(migration))
            if migration.administration_sequence() > catalog.administration_sequence() =>
        {
            (migration.artifacts().candidate() == pointer.bundle_hash())
                .then_some(migration.administration_sequence())
                .ok_or_else(corrupt)
        }
        (Some(catalog), None) => (catalog.activated() == pointer)
            .then_some(catalog.administration_sequence())
            .ok_or_else(corrupt),
        (None, Some(migration)) => (migration.artifacts().candidate() == pointer.bundle_hash())
            .then_some(migration.administration_sequence())
            .ok_or_else(corrupt),
        (Some(_), Some(_)) | (None, None) => Err(corrupt()),
    }
}

impl CatalogRepository for RedbOperationalPorts {
    fn read_active_catalog(&self) -> Result<Option<ActiveCatalogPointerV1>, StorageError> {
        let transaction = self.begin_read()?;
        validate_administration_stream_readonly(self, &transaction)?;
        let active_table = transaction
            .open_table(CATALOG_ACTIVE)
            .map_err(table_error)?;
        let active = active_catalog_from_table(&active_table)?;
        drop(active_table);
        let audit = transaction.open_table(AUDIT).map_err(table_error)?;
        let commits = transaction.open_table(COMMITS).map_err(table_error)?;
        let events = transaction.open_table(EVENTS).map_err(table_error)?;
        let last = last_catalog_activation(self, &audit, &commits, &events)?;
        drop(audit);
        let migrations = transaction
            .open_table(CONTRACT_MIGRATIONS)
            .map_err(table_error)?;
        let last_migration = last_contract_migration(&migrations)?;
        drop(migrations);
        match (&active, last.as_ref(), last_migration.as_ref()) {
            (None, None, None) => Ok(None),
            (Some(pointer), catalog, migration) => {
                active_authority_sequence(pointer, catalog, migration)?;
                let bundles = transaction
                    .open_table(CONTRACT_BUNDLES)
                    .map_err(table_error)?;
                let bundle = read_contract_bundle_from_table(
                    &bundles,
                    pointer.lineage(),
                    pointer.contract_version(),
                )?
                .ok_or_else(corrupt)?;
                if !pointer.matches_bundle(&bundle) {
                    return Err(corrupt());
                }
                Ok(active)
            }
            _ => Err(corrupt()),
        }
    }

    fn read_contract_bundle(
        &self,
        lineage: &ContractLineage,
        contract_version: ContractVersion,
    ) -> Result<Option<StoredContractBundleV1>, StorageError> {
        let transaction = self.begin_read()?;
        read_database_id_readonly(&transaction)?;
        let table = transaction
            .open_table(CONTRACT_BUNDLES)
            .map_err(table_error)?;
        read_contract_bundle_from_table(&table, lineage, contract_version)
    }

    fn read_contract_migration_edge(
        &self,
        predecessor: ContractBundleHash,
    ) -> Result<Option<StoredContractMigrationEdgeV1>, StorageError> {
        let transaction = self.begin_read()?;
        read_database_id_readonly(&transaction)?;
        read_contract_migration_edge_at(&transaction, predecessor)
    }

    fn read_contract_migration_bundle(
        &self,
        migration: MigrationBundleHash,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        let transaction = self.begin_read()?;
        read_database_id_readonly(&transaction)?;
        read_contract_migration_bundle_at(&transaction, migration)
    }

    fn read_serving_floor_version(
        &self,
        lineage: &ContractLineage,
    ) -> Result<Option<ContractVersion>, StorageError> {
        let transaction = self.begin_read()?;
        read_database_id_readonly(&transaction)?;
        read_serving_floor_version_at(&transaction, lineage)
    }
}

impl RedbOperationalPorts {
    /// Publishes and checkpoints any pending/published journal suffix under
    /// the mutation gate and folds any deferred `COMMAND_LOCATORS` and
    /// `OUTBOX_PENDING` rows (ADR-0420 Amendments 5-7) so migration witnesses
    /// and private stages observe complete durable history and direct stage
    /// `apply_mutation` replays never meet an unfolded row.
    pub(crate) fn checkpoint_journal_suffix_for_migration(&self) -> Result<(), StorageError> {
        let _lease = self.shared.mutation_gate.acquire()?;
        if self
            .shared
            .write_fenced
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(self.shared.fenced_write_refusal());
        }
        self.shared.publish_pending_journal_prefix()?;
        self.shared
            .checkpoint_published_journal_suffix_for_barrier()?;
        if self.shared.deferred_rows.checkpoints_defer() && !self.shared.deferred_rows.enabled() {
            let _ = self.shared.fold_standard_deferred_through(u64::MAX)?;
        } else {
            self.shared.fold_all_deferred_rows_under_lease()?;
        }
        Ok(())
    }

    /// Refreshes the cached in-memory retention watermark from committed `META`
    /// after replaying a `RetentionPrune` delta onto an open migration stage.
    pub(crate) fn sync_retention_watermark_from_meta(&self) -> Result<(), StorageError> {
        let read = self.begin_read()?;
        let watermark = crate::retention::watermark_at_access(&read)?;
        let _ = self.shared.publish_retention_watermark(watermark);
        Ok(())
    }
}

impl crate::store::RedbWriteAccess {
    pub(crate) fn has_valid_contract_migration_authority(
        &self,
        administration_sequence: AdministrationSequence,
        migration_audit: &StoredServiceAuditRecordV1,
        deploy_targets: &riffdb_types::ServiceAuditTargetsV1,
    ) -> Result<bool, StorageError> {
        if let Some(stage) = self.composite_stage.as_ref() {
            let guard = stage.try_borrow().map_err(|_| invariant())?;
            let migrations = guard
                .root_transaction()
                .open_table(CONTRACT_MIGRATIONS)
                .map_err(table_error)?;
            return contract_migration_authority_link_is_valid(
                &migrations,
                migration_audit,
                deploy_targets,
                administration_sequence,
            );
        }
        let migrations = self
            .transaction()?
            .open_table(CONTRACT_MIGRATIONS)
            .map_err(table_error)?;
        contract_migration_authority_link_is_valid(
            &migrations,
            migration_audit,
            deploy_targets,
            administration_sequence,
        )
    }
}

pub(crate) fn read_contract_migration_bundle_at(
    transaction: &RedbReadAccess,
    migration: MigrationBundleHash,
) -> Result<Option<Vec<u8>>, StorageError> {
    let migrations = transaction
        .open_table(CONTRACT_MIGRATIONS)
        .map_err(table_error)?;
    let key = encode_contract_migration_bundle_key(migration);
    let Some(value) = migrations
        .get(key.as_slice())
        .map_err(precommit_storage_error)?
    else {
        return Ok(None);
    };
    decode_contract_migration_bundle_value(migration, value.value())
        .map(Some)
        .map_err(|_| corrupt())
}

pub(crate) fn read_serving_floor_version_at(
    transaction: &RedbReadAccess,
    lineage: &ContractLineage,
) -> Result<Option<ContractVersion>, StorageError> {
    let retirements = transaction
        .open_table(CONTRACT_WRITE_RETIREMENTS)
        .map_err(table_error)?;
    let key = encode_catalog_serving_floor_key(lineage).map_err(|_| corrupt())?;
    let Some(value) = retirements
        .get(key.as_slice())
        .map_err(precommit_storage_error)?
    else {
        return Ok(None);
    };
    decode_catalog_serving_floor_value(lineage, value.value())
        .map(|(version, _)| Some(version))
        .map_err(|_| corrupt())
}

pub(crate) fn read_serving_floor_from_table<T>(
    retirements: &T,
    lineage: &ContractLineage,
) -> Result<Option<(ContractVersion, ContractBundleHash)>, StorageError>
where
    T: ReadableTable<&'static [u8], &'static [u8]>,
{
    let key = encode_catalog_serving_floor_key(lineage).map_err(|_| corrupt())?;
    let Some(value) = retirements
        .get(key.as_slice())
        .map_err(precommit_storage_error)?
    else {
        return Ok(None);
    };
    decode_catalog_serving_floor_value(lineage, value.value())
        .map(Some)
        .map_err(|_| corrupt())
}

pub(crate) fn read_contract_migration_edge_at(
    transaction: &RedbReadAccess,
    predecessor: ContractBundleHash,
) -> Result<Option<StoredContractMigrationEdgeV1>, StorageError> {
    let retirements = transaction
        .open_table(CONTRACT_WRITE_RETIREMENTS)
        .map_err(table_error)?;
    let retirement_key = encode_contract_write_retirement_key(predecessor);
    let Some(retirement) = retirements
        .get(retirement_key.as_slice())
        .map_err(precommit_storage_error)?
    else {
        return Ok(None);
    };
    let retirement = decoded_value(
        riffdb_storage_api::proto_codec::decode_contract_write_retirement_v1(retirement.value())
            .map_err(|_| corrupt())?,
    );
    if retirement.artifacts().parent() != predecessor {
        return Err(corrupt());
    }
    let migrations = transaction
        .open_table(CONTRACT_MIGRATIONS)
        .map_err(table_error)?;
    let operation_key = encode_contract_migration_operation_key(retirement.operation_id());
    let migration = migrations
        .get(operation_key.as_slice())
        .map_err(precommit_storage_error)?
        .ok_or_else(corrupt)?;
    let migration = decoded_value(
        riffdb_storage_api::proto_codec::decode_contract_migration_record_v1(migration.value())
            .map_err(|_| corrupt())?,
    );
    StoredContractMigrationEdgeV1::new(retirement, migration)
        .map(Some)
        .map_err(|_| corrupt())
}
impl AdministrationAuditReader for RedbOperationalPorts {
    fn scan_administration_audit(
        &self,
        request: AdministrationAuditScanRequest,
    ) -> Result<AdministrationAuditScan, StorageError> {
        let transaction = self.begin_composite_read()?;
        let allocator = validate_administration_stream_access(self, &transaction)?;
        let mut records = Vec::new();
        let mut bytes = 0usize;
        let mut has_more = false;
        let mut next = match request.after() {
            Some(after) => after.checked_next(),
            None => Some(AdministrationSequence::first()),
        };
        while let Some(sequence) = next {
            let present = match allocator {
                AdministrationSequenceAllocator::Next(frontier) => sequence < frontier,
                AdministrationSequenceAllocator::Exhausted => true,
            };
            if !present {
                break;
            }
            let record = read_administration_record_access(self, &transaction, sequence)?;
            let charge = match &record {
                StoredAdministrationAuditRecordV1::NativeCatalogTransition(value) => {
                    value.encoded_content_charge()
                }
                StoredAdministrationAuditRecordV1::SourceInheritance(value) => {
                    value.encoded_content_charge()
                }
                _ => encode_administration_audit_record_v1(&record)?.encoded_content_charge(),
            };
            let item = EncodedPageItem::new(record, charge);
            let next_bytes = bytes
                .checked_add(item.encoded_content_charge().get())
                .ok_or_else(corrupt)?;
            if records.len() == usize::from(request.limit().get())
                || next_bytes > MAX_SCAN_PAGE_BYTES
            {
                has_more = true;
                break;
            }
            bytes = next_bytes;
            records.push(item);
            next = sequence.checked_next();
        }
        if records.is_empty() && has_more {
            return Err(corrupt());
        }
        AdministrationAuditScan::page(request, records, has_more).map_err(|_| corrupt())
    }
}

impl CatalogAdministrationRepository for RedbOperationalPorts {
    fn activate_catalog(
        &mut self,
        intent: &CatalogActivationIntentV1,
    ) -> Result<CatalogActivationResult, StorageError> {
        let access = self.begin_attributed_write(
            riffdb_storage_api::ChangelogAttributionV3::CatalogAdministration,
        )?;
        let transaction = access.transaction()?;
        if intent.verify_authorizing_capability()
            && !verify_deploy_principal_in_write(
                transaction,
                intent.principal(),
                intent.timestamp(),
            )?
        {
            access.abort()?;
            return Ok(CatalogActivationResult::AuthorizationDenied);
        }
        let allocator = validate_administration_tail(&access)?;
        let bundles = transaction
            .open_table(CONTRACT_BUNDLES)
            .map_err(table_error)?;
        let existing = read_contract_bundle_from_table(
            &bundles,
            intent.bundle().lineage(),
            intent.bundle().contract_version(),
        )?;
        drop(bundles);
        if existing
            .as_ref()
            .is_some_and(|bundle| bundle != intent.bundle())
        {
            access.abort()?;
            return Ok(CatalogActivationResult::BundleConflict);
        }

        let active = read_active_catalog_write(transaction)?;
        let requested = intent.requested_active();
        let needs_floor_lookup = active.is_some()
            && (active.as_ref() != Some(&requested)
                || intent.retire_serving_versions_before().is_some());
        let persisted_floor = if needs_floor_lookup {
            let retirements = transaction
                .open_table(CONTRACT_WRITE_RETIREMENTS)
                .map_err(table_error)?;
            read_serving_floor_from_table(&retirements, requested.lineage())?
        } else {
            None
        };
        let current_floor = match &active {
            Some(prior) if prior.lineage() == requested.lineage() => {
                persisted_floor.map_or(prior.contract_version(), |(version, _)| version)
            }
            _ => requested.contract_version(),
        };
        let in_place_floor_advance = active.as_ref() == Some(&requested)
            && intent
                .retire_serving_versions_before()
                .is_some_and(|retire_before| retire_before > current_floor);
        if active.as_ref() == Some(&requested) && !in_place_floor_advance {
            let audit = transaction.open_table(AUDIT).map_err(table_error)?;
            let commits = transaction.open_table(COMMITS).map_err(table_error)?;
            let events = transaction.open_table(EVENTS).map_err(table_error)?;
            let last = last_catalog_activation(self, &audit, &commits, &events)?;
            drop(audit);
            let migrations = transaction
                .open_table(CONTRACT_MIGRATIONS)
                .map_err(table_error)?;
            let last_migration = last_contract_migration(&migrations)?;
            drop(migrations);
            let sequence =
                active_authority_sequence(&requested, last.as_ref(), last_migration.as_ref())?;
            drop(events);
            drop(commits);
            access.abort()?;
            return Ok(CatalogActivationResult::AlreadyActive {
                active: requested,
                administration_sequence: sequence,
            });
        }

        let actual = active
            .as_ref()
            .map(ActiveCatalogPointerV1::contract_version);
        if actual != intent.expected_active_version() {
            access.abort()?;
            return Ok(CatalogActivationResult::ExpectedActiveVersionMismatch { actual });
        }

        // ADR-0324 D22 / ADR-0392 D15: activating a new or changed projection
        // identity after a non-event-free retention prune requires a covering
        // exact authoritative source; otherwise refuse with SourceUnavailable
        // before any catalog mutation.
        {
            let read_access =
                crate::store::RedbReadAccess::Durable(self.shared.capture_checkpoint_root()?);
            let watermark = match read_access.read_value(
                crate::journal::JournalTable::Meta,
                crate::layout::META_RETENTION_WATERMARK.as_bytes(),
            )? {
                None => 0_u64,
                Some(encoded) => {
                    riffdb_storage_api::proto_codec::decode_retention_watermark_v1(&encoded)
                        .map_err(crate::error::codec_error)?
                        .into_parts()
                        .0
                        .watermark_sequence()
                }
            };
            if watermark > 0
                && !crate::store::pruned_range_is_event_free_access(&read_access, 0, watermark)?
            {
                let empty_detached = std::collections::BTreeSet::new();
                let candidate_identities =
                    match crate::startup::non_detached_projection_identities_from_bundle_bytes(
                        intent.bundle().canonical_bytes(),
                        &empty_detached,
                    ) {
                        Ok(identities) => identities,
                        Err(error) => {
                            drop(read_access);
                            access.abort()?;
                            return Err(error);
                        }
                    };
                #[expect(
                    clippy::mutable_key_type,
                    reason = "ProjectionIdentity orders by immutable lineage, projection ID, and plan hash."
                )]
                let mut existing_active_identities = std::collections::BTreeSet::new();
                if let Some(prior) = active.as_ref() {
                    let bundles = transaction
                        .open_table(CONTRACT_BUNDLES)
                        .map_err(table_error)?;
                    if let Some(prior_bundle) = read_contract_bundle_from_table(
                        &bundles,
                        prior.lineage(),
                        prior.contract_version(),
                    )? {
                        let prior_ids = match crate::startup::non_detached_projection_identities_from_bundle_bytes(
                            prior_bundle.canonical_bytes(),
                            &empty_detached,
                        ) {
                            Ok(identities) => identities,
                            Err(error) => {
                                drop(bundles);
                                drop(read_access);
                                access.abort()?;
                                return Err(error);
                            }
                        };
                        existing_active_identities.extend(prior_ids);
                    }
                }
                let budget = self.shared.database.source_working_budget();
                for identity in &candidate_identities {
                    if existing_active_identities.contains(identity) {
                        continue;
                    }
                    let covered = crate::source_reader::read_selected_source(
                        std::ops::Deref::deref(&read_access),
                        identity,
                        budget,
                    )?
                    .is_some_and(|(_, obj)| obj.descriptor().applied_through().get() >= watermark);
                    if !covered {
                        drop(read_access);
                        access.abort()?;
                        return Err(storage_error(StorageErrorKind::SourceUnavailable));
                    }
                }
            }
        }

        if let Some(retire_before) = intent.retire_serving_versions_before()
            && retire_before > requested.contract_version()
        {
            return Err(invariant());
        }
        let max_window_span = u64::try_from(riffdb_storage_api::MAX_ACTIVE_SERVING_VERSIONS)
            .unwrap_or(8)
            .saturating_sub(1);
        let window_min = ContractVersion::new(
            requested
                .contract_version()
                .get()
                .saturating_sub(max_window_span)
                .max(1),
        )
        .unwrap_or(requested.contract_version());
        let base_floor = match &active {
            Some(prior)
                if prior.lineage() == requested.lineage()
                    && (in_place_floor_advance || intent.preserves_serving_floor())
                    && current_floor <= requested.contract_version() =>
            {
                current_floor.max(window_min)
            }
            _ => requested.contract_version(),
        };
        let new_floor = intent
            .retire_serving_versions_before()
            .map_or(base_floor, |retire_before| base_floor.max(retire_before))
            .min(requested.contract_version());

        if active
            .as_ref()
            .is_some_and(|prior| prior.lineage() == requested.lineage())
            && new_floor > current_floor
        {
            let database_id = read_database_id(transaction)?;
            let saga_format = crate::saga::saga_row_format_from_meta(
                &transaction
                    .open_table(crate::layout::META)
                    .map_err(table_error)?,
            )?;
            let campaigns = transaction
                .open_table(APPLICATION_INSTALLATION_CAMPAIGNS)
                .map_err(table_error)?;
            if crate::saga::has_non_terminal_saga_before_version(
                &campaigns,
                saga_format,
                database_id,
                requested.lineage(),
                new_floor,
            )? {
                drop(campaigns);
                access.abort()?;
                return Ok(CatalogActivationResult::RetirementBlockedByPendingWork);
            }
        }

        let floor_bundle_hash = if new_floor == requested.contract_version() {
            intent.bundle().bundle_hash()
        } else {
            let bundles = transaction
                .open_table(CONTRACT_BUNDLES)
                .map_err(table_error)?;
            read_contract_bundle_from_table(&bundles, requested.lineage(), new_floor)?
                .ok_or_else(corrupt)?
                .bundle_hash()
        };
        let floor_key =
            encode_catalog_serving_floor_key(requested.lineage()).map_err(|_| invariant())?;
        let floor_value =
            encode_catalog_serving_floor_value(requested.lineage(), new_floor, floor_bundle_hash);

        let (assigned, next) = allocate_sequences(allocator, 1)?;
        let sequence = assigned[0];
        let record =
            StoredCatalogAdministrationV1::from_committed_intent(sequence, intent, active.clone())
                .map_err(|_| corrupt())?;
        let encoded_bundle = encode_contract_bundle_v1(intent.bundle())?;
        let encoded_active = encode_active_catalog_pointer_v1(&requested)?;
        let audit_record = StoredAdministrationAuditRecordV1::Catalog(record);

        if existing.is_none() {
            let key = encode_contract_bundle_key(
                intent.bundle().lineage(),
                intent.bundle().contract_version(),
            )
            .map_err(|_| invariant())?;
            let mut table = transaction
                .open_table(CONTRACT_BUNDLES)
                .map_err(table_error)?;
            if table
                .insert(key.as_slice(), encoded_bundle.as_bytes())
                .map_err(precommit_storage_error)?
                .is_some()
            {
                return Err(invariant());
            }
        }
        {
            let mut table = transaction
                .open_table(CATALOG_ACTIVE)
                .map_err(table_error)?;
            let prior = table
                .insert(CATALOG_ACTIVE_KEY.as_slice(), encoded_active.as_bytes())
                .map_err(precommit_storage_error)?;
            let prior = prior
                .map(|value| decode_active_catalog_pointer_v1(value.value()).map(decoded_value))
                .transpose()?;
            if prior != active {
                return Err(invariant());
            }
        }
        if new_floor < requested.contract_version() || persisted_floor.is_some() {
            let mut retirements = transaction
                .open_table(CONTRACT_WRITE_RETIREMENTS)
                .map_err(table_error)?;
            retirements
                .insert(floor_key.as_slice(), floor_value.as_slice())
                .map_err(precommit_storage_error)?;
        }
        append_audit_record_in_permitted_access(&access, &audit_record)?;
        write_administration_allocator_in_permitted_access(&access, allocator, next)?;
        access.commit_for(RedbTestOperation::CatalogAdministration)?;
        Ok(CatalogActivationResult::Activated {
            active: requested,
            administration_sequence: sequence,
        })
    }
}

/// Loads every active query-module pointer together with its stored module body.
pub(crate) fn load_active_query_modules(
    ports: &RedbOperationalPorts,
) -> Result<Vec<(ActiveQueryModulePointerV1, StoredQueryModuleV1)>, StorageError> {
    let transaction = ports.begin_read()?;
    let active_table = transaction
        .open_table(QUERY_MODULE_ACTIVE)
        .map_err(table_error)?;
    let modules_table = transaction.open_table(QUERY_MODULES).map_err(table_error)?;
    let mut loaded = Vec::new();
    let mut count = 0usize;
    for entry in active_table.iter().map_err(precommit_storage_error)? {
        let (key, value) = entry.map_err(precommit_storage_error)?;
        count = count.checked_add(1).ok_or_else(corrupt)?;
        if count > MAX_RETAINED_QUERY_MODULES {
            return Err(corrupt());
        }
        let record = decoded_value(decode_query_module_administration_v1(value.value())?);
        let pointer = record.activated().clone();
        // Self-check key identity.
        let expected = encode_active_query_module_key(
            pointer.contract_lineage(),
            pointer.contract_version(),
            pointer.contract_bundle_hash(),
        )
        .map_err(|_| corrupt())?;
        if key.value() != expected.as_slice() {
            return Err(corrupt());
        }
        let module =
            query_module_from_table(&modules_table, pointer.module_hash())?.ok_or_else(corrupt)?;
        if !pointer.matches_module(&module) {
            return Err(corrupt());
        }
        loaded.push((pointer, module));
    }
    Ok(loaded)
}

pub(crate) fn query_module_from_table<T>(
    table: &T,
    module_hash: QueryModuleHash,
) -> Result<Option<StoredQueryModuleV1>, StorageError>
where
    T: ReadableTable<&'static [u8], &'static [u8]>,
{
    let key = encode_query_module_key(module_hash);
    let Some(value) = table.get(key.as_slice()).map_err(precommit_storage_error)? else {
        return Ok(None);
    };
    let module = decoded_value(decode_query_module_v1(value.value())?);
    if module.module_hash() != module_hash {
        return Err(corrupt());
    }
    Ok(Some(module))
}

fn active_query_module_from_table<T>(
    table: &T,
    lineage: &ContractLineage,
    version: ContractVersion,
    bundle_hash: ContractBundleHash,
) -> Result<Option<StoredQueryModuleAdministrationV1>, StorageError>
where
    T: ReadableTable<&'static [u8], &'static [u8]>,
{
    let key =
        encode_active_query_module_key(lineage, version, bundle_hash).map_err(|_| invariant())?;
    let Some(value) = table.get(key.as_slice()).map_err(precommit_storage_error)? else {
        return Ok(None);
    };
    let record = decoded_value(decode_query_module_administration_v1(value.value())?);
    let active = record.activated();
    if active.contract_lineage() != lineage
        || active.contract_version() != version
        || active.contract_bundle_hash() != bundle_hash
    {
        return Err(corrupt());
    }
    Ok(Some(record))
}

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
struct ModuleVersionKey {
    contract_lineage: String,
    contract_version: ContractVersion,
    contract_bundle_hash: ContractBundleHash,
    module_name: String,
    module_version: String,
}

impl ModuleVersionKey {
    fn from_query_module(module: &StoredQueryModuleV1) -> Self {
        Self {
            contract_lineage: module.contract_lineage().as_str().to_owned(),
            contract_version: module.contract_version(),
            contract_bundle_hash: module.contract_bundle_hash(),
            module_name: module.module_name().as_str().to_owned(),
            module_version: module.module_version().to_string(),
        }
    }

    fn from_reactive_module(module: &StoredReactiveModuleV1) -> Self {
        Self {
            contract_lineage: module.contract_lineage().as_str().to_owned(),
            contract_version: module.contract_version(),
            contract_bundle_hash: module.contract_bundle_hash(),
            module_name: module.module_name().to_owned(),
            module_version: module.module_version().to_string(),
        }
    }
}

/// Bounded in-memory cache of deployed query/reactive module versions keyed by
/// exact `(contract_lineage, contract_version, contract_bundle_hash, name, version)`.
/// Self-invalidates whenever the underlying redb table length diverges from the
/// cached count (e.g., follower apply, restore, or out-of-band test writes).
#[derive(Default)]
pub(crate) struct ModuleVersionCache {
    query: Option<(
        u64,
        std::collections::BTreeMap<ModuleVersionKey, QueryModuleHash>,
    )>,
    reactive: Option<(
        u64,
        std::collections::BTreeMap<ModuleVersionKey, ReactiveModuleHash>,
    )>,
}

impl ModuleVersionCache {
    fn query_version_conflicts<T>(
        &mut self,
        table: &T,
        candidate: &StoredQueryModuleV1,
    ) -> Result<(bool, u64), StorageError>
    where
        T: ReadableTable<&'static [u8], &'static [u8]>,
    {
        let table_len = table.len().map_err(precommit_storage_error)?;
        let max_retained = u64::try_from(MAX_RETAINED_QUERY_MODULES).map_err(|_| invariant())?;
        if table_len > max_retained {
            return Err(corrupt());
        }
        let needs_rebuild = !matches!(self.query, Some((len, _)) if len == table_len);
        if needs_rebuild {
            let mut map = std::collections::BTreeMap::new();
            let mut count = 0usize;
            for entry in table.iter().map_err(precommit_storage_error)? {
                let (key, value) = entry.map_err(precommit_storage_error)?;
                count = count.checked_add(1).ok_or_else(corrupt)?;
                if count > MAX_RETAINED_QUERY_MODULES {
                    return Err(corrupt());
                }
                let module = decoded_value(decode_query_module_v1(value.value())?);
                if key.value() != encode_query_module_key(module.module_hash()) {
                    return Err(corrupt());
                }
                map.insert(
                    ModuleVersionKey::from_query_module(&module),
                    module.module_hash(),
                );
            }
            self.query = Some((table_len, map));
        }
        let key = ModuleVersionKey::from_query_module(candidate);
        let conflict = self.query.as_ref().is_some_and(|(_, map)| {
            map.get(&key)
                .is_some_and(|existing| *existing != candidate.module_hash())
        });
        Ok((conflict, table_len))
    }

    fn record_committed_query_module(&mut self, prev_table_len: u64, module: &StoredQueryModuleV1) {
        if let Some((cached_len, map)) = self.query.as_mut()
            && *cached_len == prev_table_len
        {
            *cached_len = cached_len.saturating_add(1);
            map.insert(
                ModuleVersionKey::from_query_module(module),
                module.module_hash(),
            );
        } else {
            self.query = None;
        }
    }

    fn reactive_version_conflicts<T>(
        &mut self,
        table: &T,
        candidate: &StoredReactiveModuleV1,
    ) -> Result<(bool, u64), StorageError>
    where
        T: ReadableTable<&'static [u8], &'static [u8]>,
    {
        let table_len = table.len().map_err(precommit_storage_error)?;
        let max_retained = u64::try_from(MAX_RETAINED_REACTIVE_MODULES).map_err(|_| invariant())?;
        if table_len > max_retained {
            return Err(corrupt());
        }
        let needs_rebuild = !matches!(self.reactive, Some((len, _)) if len == table_len);
        if needs_rebuild {
            let mut map = std::collections::BTreeMap::new();
            let mut count = 0usize;
            for entry in table.iter().map_err(precommit_storage_error)? {
                let (key, value) = entry.map_err(precommit_storage_error)?;
                count = count.checked_add(1).ok_or_else(corrupt)?;
                if count > MAX_RETAINED_REACTIVE_MODULES {
                    return Err(corrupt());
                }
                let module = decoded_value(decode_reactive_module_v1(value.value())?);
                if key.value() != encode_reactive_module_key(module.module_hash()) {
                    return Err(corrupt());
                }
                map.insert(
                    ModuleVersionKey::from_reactive_module(&module),
                    module.module_hash(),
                );
            }
            self.reactive = Some((table_len, map));
        }
        let key = ModuleVersionKey::from_reactive_module(candidate);
        let conflict = self.reactive.as_ref().is_some_and(|(_, map)| {
            map.get(&key)
                .is_some_and(|existing| *existing != candidate.module_hash())
        });
        Ok((conflict, table_len))
    }

    fn record_committed_reactive_module(
        &mut self,
        prev_table_len: u64,
        module: &StoredReactiveModuleV1,
    ) {
        if let Some((cached_len, map)) = self.reactive.as_mut()
            && *cached_len == prev_table_len
        {
            *cached_len = cached_len.saturating_add(1);
            map.insert(
                ModuleVersionKey::from_reactive_module(module),
                module.module_hash(),
            );
        } else {
            self.reactive = None;
        }
    }
}

impl QueryModuleRepository for RedbOperationalPorts {
    fn read_query_module(
        &self,
        module_hash: QueryModuleHash,
    ) -> Result<Option<StoredQueryModuleV1>, StorageError> {
        let transaction = self.begin_read()?;
        read_database_id_readonly(&transaction)?;
        let modules = transaction.open_table(QUERY_MODULES).map_err(table_error)?;
        query_module_from_table(&modules, module_hash)
    }

    fn read_active_query_module(
        &self,
        lineage: &ContractLineage,
        contract_version: ContractVersion,
        contract_bundle_hash: ContractBundleHash,
    ) -> Result<Option<ActiveQueryModulePointerV1>, StorageError> {
        let transaction = self.begin_read()?;
        validate_administration_stream_readonly(self, &transaction)?;
        read_active_query_module_at(
            &transaction,
            lineage,
            contract_version,
            contract_bundle_hash,
        )
    }
}

/// Exact bounded pointer, audit, and module cross-links from one pinned root.
pub(crate) fn read_active_query_module_at(
    transaction: &crate::store::RedbReadAccess,
    lineage: &ContractLineage,
    contract_version: ContractVersion,
    contract_bundle_hash: ContractBundleHash,
) -> Result<Option<ActiveQueryModulePointerV1>, StorageError> {
    let active_table = transaction
        .open_table(QUERY_MODULE_ACTIVE)
        .map_err(table_error)?;
    let active = active_query_module_from_table(
        &active_table,
        lineage,
        contract_version,
        contract_bundle_hash,
    )?;
    let Some(record) = active else {
        return Ok(None);
    };
    let audit = transaction.open_table(AUDIT).map_err(table_error)?;
    let key = encode_audit_key(record.administration_sequence());
    let durable = audit
        .get(key.as_slice())
        .map_err(precommit_storage_error)?
        .ok_or_else(corrupt)?;
    let commits = transaction.open_table(COMMITS).map_err(table_error)?;
    let events = transaction.open_table(EVENTS).map_err(table_error)?;
    let durable = decoded_value(decode_administration_audit_with_command_tables(
        durable.value(),
        &commits,
        &events,
    )?);
    if durable != StoredAdministrationAuditRecordV1::QueryModule(record.clone()) {
        return Err(corrupt());
    }
    let modules = transaction.open_table(QUERY_MODULES).map_err(table_error)?;
    let module =
        query_module_from_table(&modules, record.activated().module_hash())?.ok_or_else(corrupt)?;
    if !record.activated().matches_module(&module) {
        return Err(corrupt());
    }
    Ok(Some(record.activated().clone()))
}

impl QueryModuleAdministrationRepository for RedbOperationalPorts {
    fn activate_query_module(
        &mut self,
        intent: &QueryModuleActivationIntentV1,
    ) -> Result<QueryModuleActivationResult, StorageError> {
        let access = self.begin_attributed_write(
            riffdb_storage_api::ChangelogAttributionV3::QueryModuleAdministration,
        )?;
        let transaction = access.transaction()?;
        if intent.verify_authorizing_capability()
            && !verify_deploy_principal_in_write(
                transaction,
                intent.principal(),
                intent.timestamp(),
            )?
        {
            access.abort()?;
            return Ok(QueryModuleActivationResult::AuthorizationDenied);
        }
        let allocator = validate_administration_tail(&access)?;

        let bundles = transaction
            .open_table(CONTRACT_BUNDLES)
            .map_err(table_error)?;
        let contract = read_contract_bundle_from_table(
            &bundles,
            intent.module().contract_lineage(),
            intent.module().contract_version(),
        )?;
        drop(bundles);
        if !contract
            .is_some_and(|bundle| bundle.bundle_hash() == intent.module().contract_bundle_hash())
        {
            access.abort()?;
            return Ok(QueryModuleActivationResult::ContractUnavailable);
        }

        let modules = transaction.open_table(QUERY_MODULES).map_err(table_error)?;
        let existing = query_module_from_table(&modules, intent.module().module_hash())?;
        if existing
            .as_ref()
            .is_some_and(|module| module != intent.module())
        {
            return Err(corrupt());
        }
        let (version_conflict, prev_query_module_count) = self
            .shared
            .module_version_cache
            .lock()
            .map_err(|_| invariant())?
            .query_version_conflicts(&modules, intent.module())?;
        if version_conflict {
            drop(modules);
            access.abort()?;
            return Ok(QueryModuleActivationResult::ModuleVersionConflict);
        }
        let inserted_new_module = existing.is_none();
        drop(modules);

        let active_table = transaction
            .open_table(QUERY_MODULE_ACTIVE)
            .map_err(table_error)?;
        let active_record = active_query_module_from_table(
            &active_table,
            intent.module().contract_lineage(),
            intent.module().contract_version(),
            intent.module().contract_bundle_hash(),
        )?;
        drop(active_table);
        let active = active_record
            .as_ref()
            .map(|record| record.activated().clone());
        let requested = intent.requested_active();
        if active.as_ref() == Some(&requested) {
            let sequence = active_record
                .as_ref()
                .map(StoredQueryModuleAdministrationV1::administration_sequence)
                .ok_or_else(corrupt)?;
            access.abort()?;
            return Ok(QueryModuleActivationResult::AlreadyActive {
                active: requested,
                administration_sequence: sequence,
            });
        }

        let expectation_matches = match intent.expectation() {
            QueryModuleActiveExpectationV1::Any => true,
            QueryModuleActiveExpectationV1::Absent => active.is_none(),
            QueryModuleActiveExpectationV1::Exact(expected) => {
                active.as_ref().map(ActiveQueryModulePointerV1::module_hash) == Some(expected)
            }
        };
        if !expectation_matches {
            let actual = active.as_ref().map(ActiveQueryModulePointerV1::module_hash);
            access.abort()?;
            return Ok(QueryModuleActivationResult::ExpectedActiveMismatch { actual });
        }

        let (assigned, next) = allocate_sequences(allocator, 1)?;
        let sequence = assigned[0];
        let record =
            StoredQueryModuleAdministrationV1::from_committed_intent(sequence, intent, active);
        let encoded_module = encode_query_module_v1(intent.module())?;
        let encoded_active = encode_query_module_administration_v1(&record)?;
        let audit_record = StoredAdministrationAuditRecordV1::QueryModule(record.clone());
        if existing.is_none() {
            let key = encode_query_module_key(intent.module().module_hash());
            let mut table = transaction.open_table(QUERY_MODULES).map_err(table_error)?;
            if table.len().map_err(precommit_storage_error)? >= MAX_RETAINED_QUERY_MODULES as u64 {
                return Err(StorageError::new(StorageErrorKind::LimitExceeded, None));
            }
            if table
                .insert(key.as_slice(), encoded_module.as_bytes())
                .map_err(precommit_storage_error)?
                .is_some()
            {
                return Err(invariant());
            }
        }
        {
            let key = encode_active_query_module_key(
                intent.module().contract_lineage(),
                intent.module().contract_version(),
                intent.module().contract_bundle_hash(),
            )
            .map_err(|_| invariant())?;
            let mut table = transaction
                .open_table(QUERY_MODULE_ACTIVE)
                .map_err(table_error)?;
            let prior = table
                .insert(key.as_slice(), encoded_active.as_bytes())
                .map_err(precommit_storage_error)?
                .map(|value| {
                    decode_query_module_administration_v1(value.value()).map(decoded_value)
                })
                .transpose()?;
            if prior != active_record {
                return Err(invariant());
            }
        }
        append_audit_record_in_permitted_access(&access, &audit_record)?;
        write_administration_allocator_in_permitted_access(&access, allocator, next)?;
        access.commit_for(RedbTestOperation::QueryModuleAdministration)?;
        if inserted_new_module && let Ok(mut cache) = self.shared.module_version_cache.lock() {
            cache.record_committed_query_module(prev_query_module_count, intent.module());
        }
        Ok(QueryModuleActivationResult::Activated {
            active: requested,
            administration_sequence: sequence,
        })
    }
}

pub(crate) fn reactive_module_from_table<T>(
    table: &T,
    module_hash: ReactiveModuleHash,
) -> Result<Option<StoredReactiveModuleV1>, StorageError>
where
    T: ReadableTable<&'static [u8], &'static [u8]>,
{
    let key = encode_reactive_module_key(module_hash);
    let Some(value) = table.get(key.as_slice()).map_err(precommit_storage_error)? else {
        return Ok(None);
    };
    let module = decoded_value(decode_reactive_module_v1(value.value())?);
    if module.module_hash() != module_hash {
        return Err(corrupt());
    }
    Ok(Some(module))
}

/// True when the exact contract artifact a reactive module compiled against is
/// still retained. Shared by the write path and the read-transaction probe.
fn reactive_contract_is_retained<T>(
    bundles: &T,
    candidate: &StoredReactiveModuleV1,
) -> Result<bool, StorageError>
where
    T: ReadableTable<&'static [u8], &'static [u8]>,
{
    Ok(read_contract_bundle_from_table(
        bundles,
        candidate.contract_lineage(),
        candidate.contract_version(),
    )?
    .is_some_and(|bundle| bundle.bundle_hash() == candidate.contract_bundle_hash()))
}

/// True when one exact query-module dependency is retained against the same
/// contract artifact. Shared by the write path and the read-transaction probe.
fn reactive_dependency_is_retained<T>(
    query_modules: &T,
    candidate: &StoredReactiveModuleV1,
    dependency: QueryModuleHash,
) -> Result<bool, StorageError>
where
    T: ReadableTable<&'static [u8], &'static [u8]>,
{
    Ok(
        query_module_from_table(query_modules, dependency)?.is_some_and(|module| {
            module.contract_lineage() == candidate.contract_lineage()
                && module.contract_version() == candidate.contract_version()
                && module.contract_bundle_hash() == candidate.contract_bundle_hash()
        }),
    )
}

impl ReactiveModuleRepository for RedbOperationalPorts {
    /// Returns the retained row without re-checking that the stream still holds
    /// its publication record, unlike the memory backend's equivalent. Ruled
    /// asymmetry, not an oversight.
    ///
    /// `inspect_reactive_module_row` proves row-presence implies
    /// publication-record for EVERY retained row at open, unconditionally: the
    /// reactive-module count is an additive structural count, which the
    /// validated-prefix checkpoint guard does not exempt from inspection. The
    /// sole writer then commits the row, its audit record, and the allocator
    /// advance in one transaction, and nothing anywhere removes either
    /// (`retention.rs` never touches `AUDIT`), so the property is preserved
    /// inductively. A per-read check is therefore entailed by its own
    /// precondition — zero detection power in any reachable state — while
    /// costing an unbounded `AUDIT` decode scan on the hottest consumer path
    /// (every consume, acknowledge, negative-acknowledge, seek, retire, and
    /// status RPC, with no cache), over a stream those same RPCs lengthen.
    fn read_reactive_module(
        &self,
        module_hash: ReactiveModuleHash,
    ) -> Result<Option<StoredReactiveModuleV1>, StorageError> {
        let transaction = self.begin_read()?;
        read_database_id_readonly(&transaction)?;
        let table = transaction
            .open_table(REACTIVE_MODULES)
            .map_err(table_error)?;
        reactive_module_from_table(&table, module_hash)
    }
}

impl RedbOperationalPorts {
    /// Answers an idempotent reactive-module republish without the write lock.
    ///
    /// The republish outcome writes nothing durable, so the entire answer is a
    /// pure read: the allocator/tail proof, the preconditions the write path
    /// evaluates ahead of the presence probe, the presence probe itself, and
    /// the original publication's sequence. Running it under `begin_read` keeps
    /// the unbounded `AUDIT` walk off the redb write lock, which one writer
    /// holds against every other writer — commands included — for its duration.
    ///
    /// `Ok(None)` means "not answerable here", never "publish is admissible":
    /// the module is absent, a precondition the write path reports as its own
    /// outcome is unmet, or the retained row disagrees with the candidate.
    /// Every such case falls through to the write path, which re-evaluates the
    /// identical checks in the identical order under the write transaction and
    /// owns the whole result taxonomy. Answering only the one no-write outcome
    /// is what makes this probe observably invisible.
    fn republished_reactive_module_sequence(
        &self,
        candidate: &StoredReactiveModuleV1,
    ) -> Result<Option<AdministrationSequence>, StorageError> {
        let transaction = self.begin_read()?;
        validate_administration_tail_readonly(self, &transaction)?;
        let audit = transaction.open_table(AUDIT).map_err(table_error)?;
        let commits = transaction.open_table(COMMITS).map_err(table_error)?;
        let events = transaction.open_table(EVENTS).map_err(table_error)?;

        let bundles = transaction
            .open_table(CONTRACT_BUNDLES)
            .map_err(table_error)?;
        let contract_retained = reactive_contract_is_retained(&bundles, candidate)?;
        drop(bundles);
        if !contract_retained {
            return Ok(None);
        }

        let query_modules = transaction.open_table(QUERY_MODULES).map_err(table_error)?;
        for dependency in candidate.query_module_hashes() {
            if !reactive_dependency_is_retained(&query_modules, candidate, *dependency)? {
                drop(query_modules);
                return Ok(None);
            }
        }
        drop(query_modules);

        let modules = transaction
            .open_table(REACTIVE_MODULES)
            .map_err(table_error)?;
        if modules.len().map_err(precommit_storage_error)?
            > u64::try_from(MAX_RETAINED_REACTIVE_MODULES).map_err(|_| invariant())?
        {
            return Ok(None);
        }
        let existing = reactive_module_from_table(&modules, candidate.module_hash())?;
        drop(modules);
        if existing.as_ref() != Some(candidate) {
            return Ok(None);
        }

        // Fail closed exactly as the write path does: a retained module with no
        // publication record in the stream is corruption, not a republish.
        Ok(Some(
            published_reactive_module_sequence(&audit, &commits, &events, candidate.module_hash())?
                .ok_or_else(corrupt)?,
        ))
    }

    /// Publishes under the exclusive mutation gate.
    ///
    /// Reached only when the read-transaction probe declined to answer. It
    /// re-probes presence under the write transaction because a racing publish
    /// can land between that read and `begin_write`; on a lost race it serves
    /// the republish answer from here rather than retaking the read path, so
    /// the caller sees one consistent outcome. That rare branch does walk
    /// `AUDIT` under the lock — the bounded-probability exception the fast path
    /// exists to avoid on the common republish.
    fn publish_reactive_module_locked(
        &mut self,
        intent: &ReactiveModulePublicationIntentV1,
    ) -> Result<ReactiveModulePublicationResult, StorageError> {
        let access = self.begin_attributed_write(
            riffdb_storage_api::ChangelogAttributionV3::ReactiveModuleAdministration,
        )?;
        let transaction = access.transaction()?;
        if intent.verify_authorizing_capability()
            && !verify_deploy_principal_in_write(
                transaction,
                intent.principal(),
                intent.timestamp(),
            )?
        {
            access.abort()?;
            return Ok(ReactiveModulePublicationResult::AuthorizationDenied);
        }
        let allocator = validate_administration_tail(&access)?;
        let candidate = intent.module();

        let bundles = transaction
            .open_table(CONTRACT_BUNDLES)
            .map_err(table_error)?;
        let contract_retained = reactive_contract_is_retained(&bundles, candidate)?;
        drop(bundles);
        if !contract_retained {
            access.abort()?;
            return Ok(ReactiveModulePublicationResult::ContractUnavailable);
        }

        let query_modules = transaction.open_table(QUERY_MODULES).map_err(table_error)?;
        for dependency in candidate.query_module_hashes() {
            if !reactive_dependency_is_retained(&query_modules, candidate, *dependency)? {
                drop(query_modules);
                access.abort()?;
                return Ok(ReactiveModulePublicationResult::QueryModuleUnavailable {
                    module_hash: *dependency,
                });
            }
        }
        drop(query_modules);

        let modules = transaction
            .open_table(REACTIVE_MODULES)
            .map_err(table_error)?;
        if modules.len().map_err(precommit_storage_error)?
            > u64::try_from(MAX_RETAINED_REACTIVE_MODULES).map_err(|_| invariant())?
        {
            return Err(corrupt());
        }
        if let Some(existing) = reactive_module_from_table(&modules, candidate.module_hash())? {
            drop(modules);
            if existing != *candidate {
                access.abort()?;
                return Err(corrupt());
            }
            // Read the original publication's own sequence before releasing the
            // transaction: an idempotent republish must record a success linked
            // to that publication, not a linkless failure.
            let audit = transaction.open_table(AUDIT).map_err(table_error)?;
            let commits = transaction.open_table(COMMITS).map_err(table_error)?;
            let events = transaction.open_table(EVENTS).map_err(table_error)?;
            let administration_sequence = published_reactive_module_sequence(
                &audit,
                &commits,
                &events,
                candidate.module_hash(),
            )?
            .ok_or_else(corrupt)?;
            drop(audit);
            drop(events);
            drop(commits);
            access.abort()?;
            return Ok(ReactiveModulePublicationResult::AlreadyPublished {
                module_hash: candidate.module_hash(),
                administration_sequence,
            });
        }
        let (conflict, prev_reactive_module_count) = self
            .shared
            .module_version_cache
            .lock()
            .map_err(|_| invariant())?
            .reactive_version_conflicts(&modules, candidate)?;
        if conflict {
            drop(modules);
            access.abort()?;
            return Ok(ReactiveModulePublicationResult::ModuleVersionConflict);
        }
        if prev_reactive_module_count
            == u64::try_from(MAX_RETAINED_REACTIVE_MODULES).map_err(|_| invariant())?
        {
            drop(modules);
            access.abort()?;
            return Err(storage_error(StorageErrorKind::LimitExceeded));
        }
        drop(modules);

        let (assigned, next) = allocate_sequences(allocator, 1)?;
        let sequence = assigned[0];
        let record = StoredReactiveModuleAdministrationV1::from_committed_intent(sequence, intent);
        let encoded = encode_reactive_module_v1(candidate)?;
        let key = encode_reactive_module_key(candidate.module_hash());
        let audit_record = StoredAdministrationAuditRecordV1::ReactiveModule(record);
        let mut modules = transaction
            .open_table(REACTIVE_MODULES)
            .map_err(table_error)?;
        if modules
            .insert(key.as_slice(), encoded.as_bytes())
            .map_err(precommit_storage_error)?
            .is_some()
        {
            return Err(invariant());
        }
        drop(modules);
        append_audit_record_in_permitted_access(&access, &audit_record)?;
        write_administration_allocator_in_permitted_access(&access, allocator, next)?;
        access.commit_for(RedbTestOperation::ReactiveModuleAdministration)?;
        if let Ok(mut cache) = self.shared.module_version_cache.lock() {
            cache.record_committed_reactive_module(prev_reactive_module_count, candidate);
        }
        Ok(ReactiveModulePublicationResult::Published {
            module_hash: candidate.module_hash(),
            administration_sequence: sequence,
        })
    }
}

impl ReactiveModuleAdministrationRepository for RedbOperationalPorts {
    fn publish_reactive_module(
        &mut self,
        intent: &ReactiveModulePublicationIntentV1,
    ) -> Result<ReactiveModulePublicationResult, StorageError> {
        let candidate = intent.module();
        if !intent.verify_authorizing_capability()
            && let Some(administration_sequence) =
                self.republished_reactive_module_sequence(candidate)?
        {
            return Ok(ReactiveModulePublicationResult::AlreadyPublished {
                module_hash: candidate.module_hash(),
                administration_sequence,
            });
        }
        self.publish_reactive_module_locked(intent)
    }
}

fn verify_deploy_principal_in_write(
    transaction: &crate::store::OperationalWriteTransaction,
    principal: &AuditPrincipalV1,
    now: riffdb_types::Timestamp,
) -> Result<bool, StorageError> {
    let Some(record) = capability_from_write(transaction, principal.capability_id())? else {
        return Ok(false);
    };
    Ok(matches!(record.lifecycle(), CapabilityLifecycleV1::Active)
        && record.revision() == principal.capability_revision()
        && record.principal_id() == principal.principal_id()
        && record.actor_kind() == principal.actor_kind()
        && now < record.expires_at())
}

/// Reads one capability row and checks the identities carried inside it.
///
/// The reciprocal token-lookup link is deliberately not checked here;
/// [`capability_from_tables`] adds it. A caller that has already read and
/// decoded the exact lookup row this record names uses this directly rather
/// than decoding that row a second time.
fn capability_record_from_table<C>(
    capabilities: &C,
    database_id: riffdb_types::DatabaseId,
    capability_id: CapabilityId,
) -> Result<Option<StoredCapabilityRecordV1>, StorageError>
where
    C: ReadableTable<&'static [u8], &'static [u8]>,
{
    let key = encode_capability_key(capability_id);
    let Some(value) = capabilities
        .get(key.as_slice())
        .map_err(precommit_storage_error)?
    else {
        return Ok(None);
    };
    let record = decoded_value(decode_capability_record_v1(value.value())?);
    if record.capability_id() != capability_id || record.database_id() != database_id {
        return Err(corrupt());
    }
    Ok(Some(record))
}

pub(crate) fn capability_from_tables<C, L>(
    capabilities: &C,
    lookups: &L,
    database_id: riffdb_types::DatabaseId,
    capability_id: CapabilityId,
) -> Result<Option<StoredCapabilityRecordV1>, StorageError>
where
    C: ReadableTable<&'static [u8], &'static [u8]>,
    L: ReadableTable<&'static [u8], &'static [u8]>,
{
    let Some(record) = capability_record_from_table(capabilities, database_id, capability_id)?
    else {
        return Ok(None);
    };
    let lookup_key = encode_capability_token_key(record.token_digest());
    let lookup = lookups
        .get(lookup_key.as_slice())
        .map_err(precommit_storage_error)?
        .ok_or_else(corrupt)?;
    let lookup = decoded_value(decode_capability_token_lookup_v1(lookup.value())?);
    if lookup.capability_id() != capability_id {
        return Err(corrupt());
    }
    Ok(Some(record))
}

fn capability_from_write(
    transaction: &crate::store::OperationalWriteTransaction,
    capability_id: CapabilityId,
) -> Result<Option<StoredCapabilityRecordV1>, StorageError> {
    let database_id = read_database_id(transaction)?;
    let capabilities = transaction.open_table(CAPABILITIES).map_err(table_error)?;
    let lookups = transaction
        .open_table(CAPABILITY_TOKENS)
        .map_err(table_error)?;
    capability_from_tables(&capabilities, &lookups, database_id, capability_id)
}

fn capability_observation(
    transaction: &crate::store::OperationalWriteTransaction,
    capability_id: CapabilityId,
) -> Result<Option<TransactionCurrentCapabilityObservationV1>, StorageError> {
    Ok(capability_from_write(transaction, capability_id)?
        .as_ref()
        .map(TransactionCurrentCapabilityObservationV1::from_record))
}

fn resolve_capability_digests_write(
    transaction: &crate::store::OperationalWriteTransaction,
    candidates: &[CapabilityTokenDigest],
) -> Result<CapabilityLookupResult, StorageError> {
    let database_id = read_database_id(transaction)?;
    let capabilities = transaction.open_table(CAPABILITIES).map_err(table_error)?;
    let lookups = transaction
        .open_table(CAPABILITY_TOKENS)
        .map_err(table_error)?;
    resolve_capability_digests_from_tables(&capabilities, &lookups, database_id, candidates)
}

pub(crate) fn resolve_capability_digests_from_tables<C, L>(
    capabilities: &C,
    lookups: &L,
    database_id: riffdb_types::DatabaseId,
    candidates: &[CapabilityTokenDigest],
) -> Result<CapabilityLookupResult, StorageError>
where
    C: ReadableTable<&'static [u8], &'static [u8]>,
    L: ReadableTable<&'static [u8], &'static [u8]>,
{
    if candidates.is_empty() {
        return Err(invariant());
    }
    if candidates.len() > MAX_READABLE_DIGEST_KEYS {
        return Err(storage_error(StorageErrorKind::LimitExceeded));
    }
    let mut ordered = candidates.to_vec();
    ordered.sort_unstable();
    if ordered.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(invariant());
    }

    let mut matched = None;
    for digest in candidates {
        let key = encode_capability_token_key(*digest);
        let Some(value) = lookups
            .get(key.as_slice())
            .map_err(precommit_storage_error)?
        else {
            continue;
        };
        let lookup = decoded_value(decode_capability_token_lookup_v1(value.value())?);
        let capability_id = lookup.capability_id();
        let record = capability_record_from_table(capabilities, database_id, capability_id)?
            .ok_or_else(corrupt)?;
        if record.token_digest() != *digest {
            // Broken reciprocal link. Run the complete cross-check the shared
            // helper performs so a corrupt database keeps exactly the failure
            // disposition it had, then reject as before.
            capability_from_tables(capabilities, lookups, database_id, capability_id)?;
            return Err(corrupt());
        }
        // The digests are equal, so the row `capability_from_tables` would read
        // and decode is `value`, already decoded above into `lookup`, and the
        // reciprocal identity it checks is `lookup.capability_id() ==
        // capability_id`, which holds by construction. Both are proved, so the
        // second read and decode of the same row is skipped.
        if matched.is_some() {
            return Ok(CapabilityLookupResult::MultipleMatches);
        }
        matched = Some(record);
    }
    Ok(matched.map_or(CapabilityLookupResult::NotFound, |record| {
        CapabilityLookupResult::Found(Box::new(record))
    }))
}

impl CapabilityReader for RedbOperationalPorts {
    fn read_capability(
        &self,
        capability_id: CapabilityId,
    ) -> Result<Option<StoredCapabilityRecordV1>, StorageError> {
        let transaction = self.begin_read()?;
        let database_id = read_database_id_readonly(&transaction)?;
        let capabilities = transaction.open_table(CAPABILITIES).map_err(table_error)?;
        let lookups = transaction
            .open_table(CAPABILITY_TOKENS)
            .map_err(table_error)?;
        capability_from_tables(&capabilities, &lookups, database_id, capability_id)
    }

    fn resolve_capability_digests(
        &self,
        candidates: &[CapabilityTokenDigest],
    ) -> Result<CapabilityLookupResult, StorageError> {
        let transaction = self.begin_read()?;
        let database_id = read_database_id_readonly(&transaction)?;
        let capabilities = transaction.open_table(CAPABILITIES).map_err(table_error)?;
        let lookups = transaction
            .open_table(CAPABILITY_TOKENS)
            .map_err(table_error)?;
        resolve_capability_digests_from_tables(&capabilities, &lookups, database_id, candidates)
    }

    fn read_saga_for_authority(
        &self,
        saga_id: riffdb_storage_api::SagaId,
    ) -> Result<Option<riffdb_storage_api::StoredSagaInstanceV2>, StorageError> {
        riffdb_storage_api::SagaCoordinationRepository::read_saga(self, saga_id)
    }
}

impl CapabilityInventoryReader for RedbOperationalPorts {
    fn scan_capabilities(
        &self,
        after: Option<CapabilityId>,
        limit: StorageScanLimit,
    ) -> Result<CapabilityInventoryPageV1, StorageError> {
        let transaction = self.begin_read()?;
        read_database_id_readonly(&transaction)?;
        let table = transaction.open_table(CAPABILITIES).map_err(table_error)?;
        let mut records = Vec::new();
        let mut bytes = 0usize;
        let mut has_more = false;
        let after_key = after.map(encode_capability_key);
        let lower = after_key
            .as_ref()
            .map_or(std::ops::Bound::Unbounded, |key| {
                std::ops::Bound::Excluded(key.as_slice())
            });
        for entry in table
            .range((lower, std::ops::Bound::Unbounded))
            .map_err(precommit_storage_error)?
        {
            let (key, value) = entry.map_err(precommit_storage_error)?;
            if records.len() == usize::from(limit.get()) {
                has_more = true;
                break;
            }
            let capability_id = decode_capability_key(key.value()).map_err(|_| corrupt())?;
            let record = decoded_value(decode_capability_record_v1(value.value())?);
            if record.capability_id() != capability_id {
                return Err(corrupt());
            }
            let next_bytes = bytes
                .checked_add(record.semantic_bytes().map_err(|_| corrupt())?)
                .ok_or_else(corrupt)?;
            if next_bytes > MAX_SCAN_PAGE_BYTES {
                has_more = true;
                break;
            }
            bytes = next_bytes;
            records.push(record);
        }
        CapabilityInventoryPageV1::new(after, limit, records, has_more).map_err(|_| corrupt())
    }
}

fn read_bootstrap_marker_readonly(
    transaction: &redb::ReadTransaction,
) -> Result<Option<CapabilityBootstrapMarkerV1>, StorageError> {
    let table = transaction.open_table(META).map_err(table_error)?;
    table
        .get(META_CAPABILITY_BOOTSTRAP)
        .map_err(precommit_storage_error)?
        .map(|value| decode_capability_bootstrap_marker_v1(value.value()).map(decoded_value))
        .transpose()
}

/// Non-secret summary of a stored capability record for offline CLI inventory and inspection.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OfflineCapabilitySummaryV1 {
    /// Stable capability UUIDv7.
    pub capability_id: CapabilityId,
    /// Nonzero lifecycle revision (`1` for active, `2` for revoked).
    pub revision: u64,
    /// Permanent database identity.
    pub database_id: riffdb_types::DatabaseId,
    /// Configured environment name.
    pub environment: String,
    /// Target principal ID.
    pub principal_id: String,
    /// Actor class (`"human"`, `"agent"`, or `"service"`).
    pub actor_kind: &'static str,
    /// Whether this capability is the database's one-time bootstrap capability.
    pub is_bootstrap: bool,
    /// Lifecycle status (`"active"` or `"revoked"`).
    pub status: &'static str,
    /// Issued timestamp in UTC seconds.
    pub issued_at_unix_seconds: i64,
    /// Not-before timestamp in UTC seconds.
    pub not_before_unix_seconds: i64,
    /// Exclusive expiry timestamp in UTC seconds.
    pub expires_at_unix_seconds: i64,
    /// Creating administration sequence.
    pub created_administration_sequence: u64,
    /// Latest updating administration sequence (creation or revocation).
    pub updated_administration_sequence: u64,
    /// Creating invocation request ID.
    pub creation_request_id: RequestId,
    /// Revoked timestamp in UTC seconds when revoked.
    pub revoked_at_unix_seconds: Option<i64>,
    /// Revoking administration sequence when revoked.
    pub revocation_sequence: Option<u64>,
    /// Closed revocation reason when revoked.
    pub revocation_reason: Option<&'static str>,
    /// Configured audiences in canonical order.
    pub audiences: Vec<String>,
    /// Tenant scope (`"global"` or `"tenant:<id>"`).
    pub tenant_scope: String,
    /// Maximum scan rows permitted by the grant.
    pub max_scan_rows: u16,
    /// Number of granted permissions.
    pub permission_count: usize,
    /// Canonical permission descriptions.
    pub permissions: Vec<String>,
    /// Number of field-visibility entries.
    pub field_visibility_count: usize,
    /// Number of approval-required permission kinds.
    pub approval_required_count: usize,
    /// Number of row-policy bindings.
    pub row_policy_count: usize,
    /// Number of export application grants.
    pub export_application_count: usize,
    /// Whether reimport is granted.
    pub reimport_granted: bool,
    /// Number of vector-inspection targets.
    pub vector_inspection_target_count: usize,
}

impl OfflineCapabilitySummaryV1 {
    /// Builds a non-secret summary from a durable capability record.
    #[must_use]
    pub fn from_record(record: &StoredCapabilityRecordV1, is_bootstrap: bool) -> Self {
        let actor_kind = match record.actor_kind() {
            riffdb_types::ActorKind::Human => "human",
            riffdb_types::ActorKind::Agent => "agent",
            riffdb_types::ActorKind::Service => "service",
        };
        let (status, revoked_at_unix_seconds, revocation_sequence, revocation_reason) =
            match record.lifecycle() {
                CapabilityLifecycleV1::Active => ("active", None, None, None),
                CapabilityLifecycleV1::Revoked {
                    revoked_at,
                    administration_sequence,
                    reason,
                } => (
                    "revoked",
                    Some(revoked_at.seconds()),
                    Some(administration_sequence.get()),
                    Some(match reason {
                        riffdb_types::RevocationReasonCodeV1::Requested => "requested",
                        riffdb_types::RevocationReasonCodeV1::Replaced => "replaced",
                        riffdb_types::RevocationReasonCodeV1::SuspectedCompromise => {
                            "suspected_compromise"
                        }
                        riffdb_types::RevocationReasonCodeV1::PolicyChange => "policy_change",
                    }),
                ),
            };
        let tenant_scope = match record.grant().tenant_scope() {
            riffdb_types::TenantScope::Global => "global".to_owned(),
            riffdb_types::TenantScope::Tenant(tenant_id) => {
                format!("tenant:{}", tenant_id.as_str())
            }
        };
        let permissions = record
            .grant()
            .permissions()
            .as_slice()
            .iter()
            .map(|permission| format!("{permission:?}"))
            .collect::<Vec<_>>();
        let created_sequence = record.creation_sequence().get();
        let updated_sequence = revocation_sequence.unwrap_or(created_sequence);
        let grant = record.grant();
        Self {
            capability_id: record.capability_id(),
            revision: record.revision().get(),
            database_id: record.database_id(),
            environment: record.environment().as_str().to_owned(),
            principal_id: record.principal_id().as_str().to_owned(),
            actor_kind,
            is_bootstrap,
            status,
            issued_at_unix_seconds: record.issued_at().seconds(),
            not_before_unix_seconds: record.issued_at().seconds(),
            expires_at_unix_seconds: record.expires_at().seconds(),
            created_administration_sequence: created_sequence,
            updated_administration_sequence: updated_sequence,
            creation_request_id: record.creation_request_id(),
            revoked_at_unix_seconds,
            revocation_sequence,
            revocation_reason,
            audiences: record
                .audiences()
                .iter()
                .map(|audience| audience.as_str().to_owned())
                .collect(),
            tenant_scope,
            max_scan_rows: grant.max_scan_rows().get(),
            permission_count: permissions.len(),
            permissions,
            field_visibility_count: grant.field_visibility().len(),
            approval_required_count: grant.approval_required().len(),
            row_policy_count: grant
                .internal_row_policy()
                .map_or(0, |row_policy| row_policy.bindings().len()),
            export_application_count: grant
                .internal_export()
                .map_or(0, |export| export.applications().len()),
            reimport_granted: grant.internal_reimport().is_some(),
            vector_inspection_target_count: grant
                .internal_vector_inspection()
                .map_or(0, |inspection| inspection.targets().len()),
        }
    }
}

/// Offline capability inventory page returned by [`RedbOfflineCapabilityInventory::list`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OfflineCapabilityListPageV1 {
    /// Permanent database identity.
    pub database_id: riffdb_types::DatabaseId,
    /// Bootstrap capability ID when capability bootstrap has occurred.
    pub bootstrap_capability_id: Option<CapabilityId>,
    /// Bounded page of non-secret capability summaries in ascending capability ID order.
    pub capabilities: Vec<OfflineCapabilitySummaryV1>,
    /// Whether additional capabilities remain after this page.
    pub has_more: bool,
    /// Last examined capability ID when `has_more` is true, even for an empty filtered page.
    pub next_after: Option<CapabilityId>,
}

/// Offline capability inspection record returned by [`RedbOfflineCapabilityInventory::show`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OfflineCapabilityInspectionV1 {
    /// Permanent database identity.
    pub database_id: riffdb_types::DatabaseId,
    /// Whether this capability was issued by one-time capability bootstrap.
    pub is_bootstrap: bool,
    /// Non-secret summary view.
    pub summary: OfflineCapabilitySummaryV1,
    /// Canonical permission descriptions.
    pub permissions: Vec<String>,
    /// Complete non-secret durable capability record.
    pub record: StoredCapabilityRecordV1,
}

/// Read-only offline capability inventory over a closed redb database file.
pub struct RedbOfflineCapabilityInventory {
    database_path: std::path::PathBuf,
}

impl RedbOfflineCapabilityInventory {
    /// Binds an offline database file for capability inventory and inspection.
    #[must_use]
    pub fn bind(database_path: impl AsRef<std::path::Path>) -> Self {
        Self {
            database_path: database_path.as_ref().to_path_buf(),
        }
    }

    /// Scans a bounded page of capability records in ascending capability ID order.
    pub fn list(
        database_path: impl AsRef<std::path::Path>,
        after: Option<CapabilityId>,
        limit: u16,
        status_filter: Option<&str>,
        principal_filter: Option<&str>,
    ) -> Result<OfflineCapabilityListPageV1, StorageError> {
        Self::bind(database_path).list_page(after, limit, status_filter, principal_filter)
    }

    /// Reads one capability record by capability ID from a quiescent database path.
    pub fn show(
        database_path: impl AsRef<std::path::Path>,
        capability_id: CapabilityId,
    ) -> Result<Option<OfflineCapabilityInspectionV1>, StorageError> {
        Self::bind(database_path).get(capability_id)
    }

    /// Scans at most `limit` capability records in ascending capability ID order.
    /// Filters can leave a page empty; resume with `next_after` whenever it is present.
    pub fn list_page(
        &self,
        after: Option<CapabilityId>,
        limit: u16,
        status_filter: Option<&str>,
        principal_filter: Option<&str>,
    ) -> Result<OfflineCapabilityListPageV1, StorageError> {
        let scan_limit = StorageScanLimit::new(limit)
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        let store = crate::store::RedbStore::open(&self.database_path)?;
        let ports = RedbOperationalPorts {
            shared: std::sync::Arc::clone(&store.shared),
        };
        let transaction = ports.begin_read()?;
        let database_id = read_database_id_readonly(&transaction)?;
        let bootstrap_capability_id =
            read_bootstrap_marker_readonly(&transaction)?.map(|marker| marker.capability_id());
        let table = transaction.open_table(CAPABILITIES).map_err(table_error)?;
        let lookups = transaction
            .open_table(CAPABILITY_TOKENS)
            .map_err(table_error)?;
        let mut capabilities = Vec::new();
        let mut bytes = 0usize;
        let mut has_more = false;
        let mut last_examined = None;
        let after_key = after.map(encode_capability_key);
        let lower = after_key
            .as_ref()
            .map_or(std::ops::Bound::Unbounded, |key| {
                std::ops::Bound::Excluded(key.as_slice())
            });
        for (examined, entry) in table
            .range((lower, std::ops::Bound::Unbounded))
            .map_err(precommit_storage_error)?
            .enumerate()
        {
            let (key, value) = entry.map_err(precommit_storage_error)?;
            // Look ahead only for existence; never decode another record after
            // this page has consumed its physical row budget.
            if examined == usize::from(scan_limit.get()) {
                has_more = true;
                break;
            }
            let capability_id = decode_capability_key(key.value()).map_err(|_| corrupt())?;
            let record = decoded_value(decode_capability_record_v1(value.value())?);
            if record.capability_id() != capability_id || record.database_id() != database_id {
                return Err(corrupt());
            }
            let lookup_key = encode_capability_token_key(record.token_digest());
            let Some(lookup) = lookups
                .get(lookup_key.as_slice())
                .map_err(precommit_storage_error)?
            else {
                return Err(corrupt());
            };
            let lookup = decoded_value(decode_capability_token_lookup_v1(lookup.value())?);
            if lookup != CapabilityTokenLookupV1::new(capability_id) {
                return Err(corrupt());
            }
            // Filtered rows consume the same bounded scan work and bytes as
            // returned rows. Continuation follows the scanned key, not a match.
            let next_bytes = bytes
                .checked_add(record.semantic_bytes().map_err(|_| corrupt())?)
                .ok_or_else(corrupt)?;
            if next_bytes > MAX_SCAN_PAGE_BYTES {
                has_more = true;
                break;
            }
            bytes = next_bytes;
            last_examined = Some(capability_id);
            let summary = OfflineCapabilitySummaryV1::from_record(
                &record,
                bootstrap_capability_id == Some(capability_id),
            );
            if status_filter.is_some_and(|expected| summary.status != expected) {
                continue;
            }
            if principal_filter.is_some_and(|expected| summary.principal_id != expected) {
                continue;
            }
            capabilities.push(summary);
        }
        let next_after = has_more.then_some(last_examined).flatten();
        Ok(OfflineCapabilityListPageV1 {
            database_id,
            bootstrap_capability_id,
            capabilities,
            has_more,
            next_after,
        })
    }

    /// Reads one capability record by capability ID.
    pub fn get(
        &self,
        capability_id: CapabilityId,
    ) -> Result<Option<OfflineCapabilityInspectionV1>, StorageError> {
        let store = crate::store::RedbStore::open(&self.database_path)?;
        let ports = RedbOperationalPorts {
            shared: std::sync::Arc::clone(&store.shared),
        };
        let transaction = ports.begin_read()?;
        let database_id = read_database_id_readonly(&transaction)?;
        let bootstrap_capability_id =
            read_bootstrap_marker_readonly(&transaction)?.map(|marker| marker.capability_id());
        drop(transaction);
        let record = ports.read_capability(capability_id)?;
        Ok(record.map(|record| {
            let is_bootstrap = bootstrap_capability_id == Some(capability_id);
            let summary = OfflineCapabilitySummaryV1::from_record(&record, is_bootstrap);
            let permissions = summary.permissions.clone();
            OfflineCapabilityInspectionV1 {
                database_id,
                is_bootstrap,
                summary,
                permissions,
                record,
            }
        }))
    }
}

#[derive(Clone)]
enum ServiceLifecycle {
    Standalone,
    Started {
        record: StoredServiceAuditRecordV1,
        terminal: bool,
    },
}

/// Whether `intent` may follow its request's `lifecycle`: a `Started` or a
/// standalone refusal opens a request, and one terminal that repeats the
/// start's identity closes an open one.
fn service_phase_allowed(
    lifecycle: Option<&ServiceLifecycle>,
    intent: &ServiceAuditAppendIntentV1,
) -> bool {
    match lifecycle {
        None => match intent.phase() {
            ServiceAuditPhaseV1::Started
            | ServiceAuditPhaseV1::Denied
            | ServiceAuditPhaseV1::Cancelled
            | ServiceAuditPhaseV1::Failed => {
                intent.principal().is_some() && intent.link() == ServiceAuditLinkV1::None
            }
            _ => false,
        },
        Some(ServiceLifecycle::Standalone | ServiceLifecycle::Started { terminal: true, .. }) => {
            false
        }
        Some(ServiceLifecycle::Started {
            record: started,
            terminal: false,
        }) => {
            intent.phase() != ServiceAuditPhaseV1::Started
                && started.request_id() == intent.request_id()
                && started.operation() == intent.operation()
                && started.principal() == intent.principal()
                && started.ingress() == intent.ingress()
                && started.targets() == intent.targets()
                && started.approval_id() == intent.approval_id()
                && (started.principal().is_some()
                    || (intent.phase() == ServiceAuditPhaseV1::Succeeded
                        && intent.link() == started.link()))
        }
    }
}

/// Whether a `Started` intent names exactly the request's existing `Started`
/// row (open or terminated): the same operation, principal, ingress, targets
/// and approval. Only such a start may be replayed.
fn is_matching_start(
    lifecycle: Option<&ServiceLifecycle>,
    intent: &ServiceAuditAppendIntentV1,
) -> bool {
    intent.phase() == ServiceAuditPhaseV1::Started
        && intent.principal().is_some()
        && matches!(
            lifecycle,
            Some(ServiceLifecycle::Started { record: started, .. })
                if started.request_id() == intent.request_id()
                    && started.operation() == intent.operation()
                    && started.principal() == intent.principal()
                    && started.ingress() == intent.ingress()
                    && started.targets() == intent.targets()
                    && started.approval_id() == intent.approval_id()
        )
}

/// The result of an intent that appended nothing.
const fn conflict(matching: bool) -> ServiceAuditAppendResult {
    if matching {
        ServiceAuditAppendResult::MatchingStart
    } else {
        ServiceAuditAppendResult::PhaseConflict
    }
}

fn service_common_matches(
    started: &StoredServiceAuditRecordV1,
    terminal: &StoredServiceAuditRecordV1,
) -> bool {
    started.request_id() == terminal.request_id()
        && started.operation() == terminal.operation()
        && started.principal() == terminal.principal()
        && started.ingress() == terminal.ingress()
        && started.targets() == terminal.targets()
        && started.approval_id() == terminal.approval_id()
        && (started.principal().is_some()
            || (terminal.phase() == ServiceAuditPhaseV1::Succeeded
                && terminal.link() == started.link()))
}

fn service_lifecycle<T, C, E>(
    table: &T,
    commits: &C,
    events: &E,
    request_id: RequestId,
    sequences: &[AdministrationSequence],
) -> Result<Option<ServiceLifecycle>, StorageError>
where
    T: ReadableTable<&'static [u8], &'static [u8]>,
    C: ReadableTable<&'static [u8], &'static [u8]>,
    E: ReadableTable<&'static [u8], &'static [u8]>,
{
    let mut lifecycle = None;
    for sequence in sequences {
        let StoredAdministrationAuditRecordV1::Service(record) =
            read_audit_record(table, commits, events, *sequence)?
        else {
            return Err(corrupt());
        };
        if record.request_id() != request_id {
            return Err(corrupt());
        }
        lifecycle = Some(match lifecycle {
            None if record.phase() == ServiceAuditPhaseV1::Started => ServiceLifecycle::Started {
                record,
                terminal: false,
            },
            None if record.principal().is_some()
                && record.link() == ServiceAuditLinkV1::None
                && matches!(
                    record.phase(),
                    ServiceAuditPhaseV1::Denied
                        | ServiceAuditPhaseV1::Cancelled
                        | ServiceAuditPhaseV1::Failed
                ) =>
            {
                ServiceLifecycle::Standalone
            }
            Some(ServiceLifecycle::Started {
                record: started,
                terminal: false,
            }) if record.phase() != ServiceAuditPhaseV1::Started
                && service_common_matches(&started, &record) =>
            {
                ServiceLifecycle::Started {
                    record: started,
                    terminal: true,
                }
            }
            _ => return Err(corrupt()),
        });
    }
    Ok(lifecycle)
}

/// Resolves a command-owned service audit record from its ADR-0165
/// `audit_by_request_locators` row.
///
/// A write access cannot warm the transient index -- it holds the mutation
/// lease and `ExclusiveGate` is a non-reentrant ticket lock -- so a dormant
/// index would otherwise make a present audit record read as absent. The
/// locator row carries the owning commit sequence, which is exactly the durable
/// map from an allocator-derived administration sequence to its segment that no
/// other table provides.
fn service_lifecycle_in_write<T>(
    access: &RedbWriteAccess,
    table: &T,
    request_id: RequestId,
    sequences: &[AdministrationSequence],
) -> Result<Option<ServiceLifecycle>, StorageError>
where
    T: ReadableTable<&'static [u8], &'static [u8]>,
{
    if sequences.is_empty() {
        return Ok(None);
    }
    let transaction = access.transaction()?;
    let commits = transaction.open_table(COMMITS).map_err(table_error)?;
    let events = transaction.open_table(EVENTS).map_err(table_error)?;
    let mut lifecycle = None;
    for sequence in sequences {
        let key = encode_audit_key(*sequence);
        let physical = table
            .get(key.as_slice())
            .map_err(precommit_storage_error)?
            .map(|value| {
                decode_administration_audit_with_command_tables(value.value(), &commits, &events)
                    .map(decoded_value)
            })
            .transpose()?;
        let derived = access
            .command_audit_record(*sequence)?
            .map(StoredAdministrationAuditRecordV1::Service);
        let record = match (physical, derived) {
            (Some(physical), Some(derived)) if physical == derived => physical,
            (Some(record), None) | (None, Some(record)) => record,
            (None, None) | (Some(_), Some(_)) => return Err(corrupt()),
        };
        let StoredAdministrationAuditRecordV1::Service(record) = record else {
            return Err(corrupt());
        };
        if record.request_id() != request_id {
            return Err(corrupt());
        }
        lifecycle = Some(match lifecycle {
            None if record.phase() == ServiceAuditPhaseV1::Started => ServiceLifecycle::Started {
                record,
                terminal: false,
            },
            None if record.principal().is_some()
                && record.link() == ServiceAuditLinkV1::None
                && matches!(
                    record.phase(),
                    ServiceAuditPhaseV1::Denied
                        | ServiceAuditPhaseV1::Cancelled
                        | ServiceAuditPhaseV1::Failed
                ) =>
            {
                ServiceLifecycle::Standalone
            }
            Some(ServiceLifecycle::Started {
                record: started,
                terminal: false,
            }) if record.phase() != ServiceAuditPhaseV1::Started
                && service_common_matches(&started, &record) =>
            {
                ServiceLifecycle::Started {
                    record: started,
                    terminal: true,
                }
            }
            _ => return Err(corrupt()),
        });
    }
    Ok(lifecycle)
}

impl RedbOperationalPorts {
    /// The capability and revision on the audit lifecycle of the command
    /// committed under `request_id`, or `None` when no completed command
    /// lifecycle with a principal is retained under it (`ADR-0381` decision
    /// 2). It reads through a write access that it aborts, so it sees every
    /// journaled and command-owned audit row and writes nothing.
    pub(crate) fn command_commit_capability(
        &self,
        request_id: RequestId,
    ) -> Result<Option<(riffdb_types::CapabilityId, NonZeroU64)>, StorageError> {
        let access = if self.standard_writer_journal_enabled() {
            self.begin_deferred_service_audit_write()?
        } else {
            self.begin_attributed_write(
                riffdb_storage_api::ChangelogAttributionV3::DirectApplicationOrServiceAuditGroup,
            )?
        };
        let lifecycle = access
            .service_audit_sequences_for(&BTreeSet::from([request_id]))
            .and_then(|sequences| {
                service_lifecycle_in_access(
                    &access,
                    request_id,
                    sequences.get(&request_id).map(Vec::as_slice).unwrap_or(&[]),
                )
            });
        access.abort()?;
        Ok(match lifecycle? {
            Some(ServiceLifecycle::Started {
                record,
                terminal: true,
            }) if record.operation() == ServiceOperationV1::ExecuteCommand => record
                .principal()
                .map(|principal| (principal.capability_id(), principal.capability_revision())),
            _ => None,
        })
    }
}

fn service_lifecycle_in_access(
    access: &RedbWriteAccess,
    request_id: RequestId,
    sequences: &[AdministrationSequence],
) -> Result<Option<ServiceLifecycle>, StorageError> {
    let mut lifecycle = None;
    for sequence in sequences {
        let key = encode_audit_key(*sequence);
        let derived = access
            .command_audit_record(*sequence)?
            .map(StoredAdministrationAuditRecordV1::Service);
        let physical = access
            .read_command_value(JournalTable::Audit, key.as_slice())?
            .map(
                |value| match decode_administration_audit_record_v1(&value) {
                    Ok(record) => Ok(Some(decoded_value(record))),
                    Err(_)
                        if riffdb_storage_api::decode_command_audit_locator_v1(&value).is_ok() =>
                    {
                        Ok(None)
                    }
                    Err(error) => Err(error),
                },
            )
            .transpose()?
            .flatten();
        let record = match (physical, derived) {
            (Some(physical), Some(derived)) if physical == derived => physical,
            (Some(record), None) | (None, Some(record)) => record,
            (None, None) | (Some(_), Some(_)) => return Err(corrupt()),
        };
        let StoredAdministrationAuditRecordV1::Service(record) = record else {
            return Err(corrupt());
        };
        if record.request_id() != request_id {
            return Err(corrupt());
        }
        lifecycle = Some(match lifecycle {
            None if record.phase() == ServiceAuditPhaseV1::Started => ServiceLifecycle::Started {
                record,
                terminal: false,
            },
            None if record.principal().is_some()
                && record.link() == ServiceAuditLinkV1::None
                && matches!(
                    record.phase(),
                    ServiceAuditPhaseV1::Denied
                        | ServiceAuditPhaseV1::Cancelled
                        | ServiceAuditPhaseV1::Failed
                ) =>
            {
                ServiceLifecycle::Standalone
            }
            Some(ServiceLifecycle::Started {
                record: started,
                terminal: false,
            }) if record.phase() != ServiceAuditPhaseV1::Started
                && service_common_matches(&started, &record) =>
            {
                ServiceLifecycle::Started {
                    record: started,
                    terminal: true,
                }
            }
            _ => return Err(corrupt()),
        });
    }
    Ok(lifecycle)
}

fn service_link_is_valid(
    transaction: &crate::store::OperationalWriteTransaction,
    intent: &ServiceAuditAppendIntentV1,
) -> Result<bool, StorageError> {
    match intent.link() {
        ServiceAuditLinkV1::None => Ok(true),
        ServiceAuditLinkV1::Command {
            commit_sequence,
            provenance_id,
        } => {
            let retention_watermark = crate::retention::watermark_in_meta(
                &transaction.open_table(META).map_err(table_error)?,
            )?;
            let commits = transaction.open_table(COMMITS).map_err(table_error)?;
            let events = transaction.open_table(EVENTS).map_err(table_error)?;
            let provenance = transaction.open_table(PROVENANCE).map_err(table_error)?;
            command_service_link_is_valid(
                &commits,
                &events,
                &provenance,
                retention_watermark,
                commit_sequence,
                provenance_id,
            )
        }
        ServiceAuditLinkV1::ControlPlane {
            administration_sequence,
        } => {
            let audit = transaction.open_table(AUDIT).map_err(table_error)?;
            // A catalog fact (the Fresh origin, a source inheritance fact) is
            // never a principal's act, so no service result links to it.
            let key = encode_audit_key(administration_sequence);
            if audit
                .get(key.as_slice())
                .map_err(precommit_storage_error)?
                .is_some_and(|row| crate::codec::is_catalog_fact_audit_row(row.value()))
            {
                return Ok(false);
            }
            let commits = transaction.open_table(COMMITS).map_err(table_error)?;
            let events = transaction.open_table(EVENTS).map_err(table_error)?;
            let Some(target) =
                find_audit_record(&audit, &commits, &events, administration_sequence)?
            else {
                return Ok(false);
            };
            Ok(match (intent.operation(), target) {
                (operation, StoredAdministrationAuditRecordV1::Replication(record)) => {
                    record.matches_service_result(operation, intent.targets())
                }
                (operation, StoredAdministrationAuditRecordV1::Promotion(record)) => {
                    record.matches_service_result(operation, intent.targets())
                }
                (operation, StoredAdministrationAuditRecordV1::PrimaryFence(record)) => record
                    .matches_service_result(
                        operation,
                        intent.targets(),
                        intent.principal(),
                        intent.approval_id(),
                    ),
                (
                    ServiceOperationV1::DeployContract,
                    StoredAdministrationAuditRecordV1::Catalog(_),
                ) => true,
                (
                    ServiceOperationV1::DeployContract,
                    StoredAdministrationAuditRecordV1::Service(migration_audit),
                ) => {
                    drop(events);
                    drop(commits);
                    drop(audit);
                    let migrations = transaction
                        .open_table(CONTRACT_MIGRATIONS)
                        .map_err(table_error)?;
                    contract_migration_authority_link_is_valid(
                        &migrations,
                        &migration_audit,
                        intent.targets(),
                        administration_sequence,
                    )?
                }
                (
                    ServiceOperationV1::DeployQueryModule,
                    StoredAdministrationAuditRecordV1::QueryModule(_),
                ) => true,
                (
                    ServiceOperationV1::DeployReactiveModule,
                    StoredAdministrationAuditRecordV1::ReactiveModule(_),
                ) => true,
                (
                    ServiceOperationV1::CreateCapability,
                    StoredAdministrationAuditRecordV1::Capability(record),
                ) => {
                    matches!(
                        record.operation(),
                        CapabilityAdministrationOperationV1::Bootstrap
                            | CapabilityAdministrationOperationV1::Create
                    ) && intent
                        .targets()
                        .as_slice()
                        .contains(&ServiceAuditTargetV1::Capability(
                            record.target_capability_id(),
                        ))
                }
                (
                    ServiceOperationV1::RevokeCapability,
                    StoredAdministrationAuditRecordV1::Capability(record),
                ) => {
                    record.operation() == CapabilityAdministrationOperationV1::Revoke
                        && intent
                            .targets()
                            .as_slice()
                            .contains(&ServiceAuditTargetV1::Capability(
                                record.target_capability_id(),
                            ))
                }
                _ => false,
            })
        }
    }
}

fn service_link_is_valid_access(
    access: &RedbWriteAccess,
    intent: &ServiceAuditAppendIntentV1,
) -> Result<bool, StorageError> {
    match intent.link() {
        ServiceAuditLinkV1::None => Ok(true),
        ServiceAuditLinkV1::Command {
            commit_sequence,
            provenance_id,
        } => {
            let provenance_key = encode_provenance_key(provenance_id);
            if let Some((located, locator)) = access.command_derived_member(
                riffdb_storage_api::CommandDerivedIndexKindV1::Provenance,
                provenance_key.as_slice(),
            )? {
                if locator.member != riffdb_storage_api::CommandDerivedMemberV1::Command
                    || locator.member_ordinal != 0
                {
                    return Err(corrupt());
                }
                let command = located.command();
                return Ok(command.commit_sequence() == commit_sequence
                    && command.base().provenance().provenance_id() == provenance_id
                    && command.base().provenance().commit_sequence() == commit_sequence);
            }
            let Some(encoded_provenance) =
                access.read_command_value(JournalTable::Provenance, provenance_key.as_slice())?
            else {
                return Ok(false);
            };
            let provenance = decoded_value(decode_provenance_record_v1(&encoded_provenance)?);
            if provenance.provenance_id() != provenance_id
                || provenance.commit_sequence() != commit_sequence
            {
                return Ok(false);
            }
            // A pruned command's retained provenance row alone proves the link.
            let retention_watermark = match access.read_command_value(
                JournalTable::Meta,
                crate::layout::META_RETENTION_WATERMARK.as_bytes(),
            )? {
                Some(encoded) => {
                    riffdb_storage_api::proto_codec::decode_retention_watermark_v1(&encoded)
                        .map_err(crate::error::codec_error)?
                        .into_parts()
                        .0
                        .watermark_sequence()
                }
                None => 0,
            };
            if crate::retention::sequence_covered_by_watermark(
                commit_sequence.get(),
                retention_watermark,
            ) {
                return Ok(true);
            }
            let commit_key = encode_application_sequence_key(commit_sequence);
            Ok(access
                .read_command_value(JournalTable::Commits, commit_key.as_slice())?
                .is_some())
        }
        ServiceAuditLinkV1::ControlPlane {
            administration_sequence,
        } => {
            let key = encode_audit_key(administration_sequence);
            let Some(encoded) = access.read_command_value(JournalTable::Audit, key.as_slice())?
            else {
                return Ok(false);
            };
            // A catalog fact (the Fresh origin, a source inheritance fact) is
            // never a principal's act, so no service result links to it.
            if crate::codec::is_catalog_fact_audit_row(&encoded) {
                return Ok(false);
            }
            let target = decoded_value(decode_administration_audit_record_v1(&encoded)?);
            Ok(match (intent.operation(), target) {
                (operation, StoredAdministrationAuditRecordV1::Replication(record)) => {
                    record.matches_service_result(operation, intent.targets())
                }
                (operation, StoredAdministrationAuditRecordV1::Promotion(record)) => {
                    record.matches_service_result(operation, intent.targets())
                }
                (operation, StoredAdministrationAuditRecordV1::PrimaryFence(record)) => record
                    .matches_service_result(
                        operation,
                        intent.targets(),
                        intent.principal(),
                        intent.approval_id(),
                    ),
                (
                    ServiceOperationV1::DeployContract,
                    StoredAdministrationAuditRecordV1::Catalog(_),
                )
                | (
                    ServiceOperationV1::DeployQueryModule,
                    StoredAdministrationAuditRecordV1::QueryModule(_),
                )
                | (
                    ServiceOperationV1::DeployReactiveModule,
                    StoredAdministrationAuditRecordV1::ReactiveModule(_),
                ) => true,
                (
                    ServiceOperationV1::DeployContract,
                    StoredAdministrationAuditRecordV1::Service(migration_audit),
                ) => access.has_valid_contract_migration_authority(
                    administration_sequence,
                    &migration_audit,
                    intent.targets(),
                )?,
                (
                    ServiceOperationV1::CreateCapability,
                    StoredAdministrationAuditRecordV1::Capability(record),
                ) => {
                    matches!(
                        record.operation(),
                        CapabilityAdministrationOperationV1::Bootstrap
                            | CapabilityAdministrationOperationV1::Create
                    ) && intent
                        .targets()
                        .as_slice()
                        .contains(&ServiceAuditTargetV1::Capability(
                            record.target_capability_id(),
                        ))
                }
                (
                    ServiceOperationV1::RevokeCapability,
                    StoredAdministrationAuditRecordV1::Capability(record),
                ) => {
                    record.operation() == CapabilityAdministrationOperationV1::Revoke
                        && intent
                            .targets()
                            .as_slice()
                            .contains(&ServiceAuditTargetV1::Capability(
                                record.target_capability_id(),
                            ))
                }
                _ => false,
            })
        }
    }
}

pub(crate) fn contract_migration_authority_link_is_valid<T>(
    migrations: &T,
    migration_audit: &riffdb_storage_api::StoredServiceAuditRecordV1,
    deploy_targets: &riffdb_types::ServiceAuditTargetsV1,
    administration_sequence: AdministrationSequence,
) -> Result<bool, StorageError>
where
    T: ReadableTable<&'static [u8], &'static [u8]>,
{
    if migration_audit.administration_sequence() != administration_sequence
        || migration_audit.operation() != ServiceOperationV1::ApplyContractMigration
        || migration_audit.phase() != ServiceAuditPhaseV1::Succeeded
        || migration_audit.link()
            != (ServiceAuditLinkV1::ControlPlane {
                administration_sequence,
            })
        || !deploy_targets
            .as_slice()
            .iter()
            .all(|target| migration_audit.targets().as_slice().contains(target))
    {
        return Ok(false);
    }
    let Some(principal) = migration_audit.principal() else {
        return Ok(false);
    };
    let mut matching = 0_u8;
    for row in migrations.iter().map_err(precommit_storage_error)? {
        let (key, encoded) = row.map_err(precommit_storage_error)?;
        if is_contract_migration_bundle_key(key.value()) {
            continue;
        }
        let Ok(record) =
            riffdb_storage_api::proto_codec::decode_contract_migration_record_v1(encoded.value())
        else {
            return Ok(false);
        };
        let record = record.value();
        if record.administration_sequence() == administration_sequence {
            matching = matching.saturating_add(1);
            if matching != 1
                || record.principal() != principal
                || record.approval_id() != migration_audit.approval_id()
            {
                return Ok(false);
            }
        }
    }
    Ok(matching == 1)
}

fn command_service_link_is_valid<C, E, P>(
    commits: &C,
    events: &E,
    provenance: &P,
    retention_watermark: u64,
    commit_sequence: riffdb_types::CommitSequence,
    provenance_id: riffdb_types::ProvenanceId,
) -> Result<bool, StorageError>
where
    C: ReadableTable<&'static [u8], &'static [u8]>,
    E: ReadableTable<&'static [u8], &'static [u8]>,
    P: ReadableTable<&'static [u8], &'static [u8]>,
{
    // A pruned command keeps its materialized provenance row (ADR-0085
    // Amendment 2) while its commit is gone: the retained row alone proves
    // the link, so a pruned command's replay stays auditable.
    if crate::retention::sequence_covered_by_watermark(commit_sequence.get(), retention_watermark) {
        return retained_provenance_matches(provenance, commit_sequence, provenance_id);
    }
    // ADR-0102: a committed command is a member of a bounded segment keyed by the
    // segment's first commit sequence, and its provenance record is carried inside
    // that member rather than in an independent `provenance` row. Resolve the
    // logical sequence through the shared segmented lookup, which proves the
    // requested sequence lies inside the canonical segment, and take both halves of
    // the link from the one canonical member. `known_command_and_control_plane_replays_keep_the_exact_succeeded_link`
    // goes red if this degrades back to an exact-key commit row read.
    //
    // A link naming a sequence that no retained segment covers is an unprovable
    // link, not a corrupt database: the predecessor segment simply does not
    // contain it, and no independent row can exist at that key either, because a
    // row there would have been the predecessor. Classify that miss as "not
    // valid" so a stale or forged link stays a refused append, exactly as the
    // pre-segmentation absent-row branch did. This mirrors the same
    // CorruptData-to-absence mapping `startup::get_commit` already applies.
    let member = match command_member_at(commits, events, commit_sequence) {
        Ok(member) => member,
        Err(error) if error.kind() == StorageErrorKind::CorruptData => return Ok(false),
        Err(error) => return Err(error),
    };
    if let Some(member) = member {
        let base = member.base();
        let commit = base.commit();
        let provenance = base.provenance();
        return Ok(commit.commit_sequence() == commit_sequence
            && commit.provenance_id() == provenance_id
            && provenance.provenance_id() == provenance_id
            && provenance.commit_sequence() == commit_sequence);
    }
    // Pre-segmentation history keeps an independent commit row and provenance row.
    let key = encode_application_sequence_key(commit_sequence);
    let Some(commit_guard) = commits
        .get(key.as_slice())
        .map_err(precommit_storage_error)?
    else {
        return Ok(false);
    };
    let commit = decoded_value(decode_commit_with_event_table(
        commit_guard.value(),
        events,
    )?);
    drop(commit_guard);
    if commit.commit_sequence() != commit_sequence || commit.provenance_id() != provenance_id {
        return Ok(false);
    }
    retained_provenance_matches(provenance, commit_sequence, provenance_id)
}

fn retained_provenance_matches<P>(
    provenance: &P,
    commit_sequence: riffdb_types::CommitSequence,
    provenance_id: riffdb_types::ProvenanceId,
) -> Result<bool, StorageError>
where
    P: ReadableTable<&'static [u8], &'static [u8]>,
{
    let key = encode_provenance_key(provenance_id);
    let Some(provenance) = provenance
        .get(key.as_slice())
        .map_err(precommit_storage_error)?
    else {
        return Ok(false);
    };
    let provenance = decoded_value(decode_provenance_record_v1(provenance.value())?);
    Ok(provenance.provenance_id() == provenance_id
        && provenance.commit_sequence() == commit_sequence)
}

/// Whether every intent is a `FenceReplicationPrimary` operation's own
/// service audit: the only audits a `Proposed` cutover's store flag admits,
/// since the fence is admitted whole (`ADR-0380` Amendment 1).
fn only_primary_fence_audits<'a>(
    mut intents: impl Iterator<Item = &'a ServiceAuditAppendIntentV1>,
) -> bool {
    intents.all(|intent| {
        intent.operation() == riffdb_types::ServiceOperationV1::FenceReplicationPrimary
    })
}

/// Under a `Proposed` store flag, whether `intent`, a primary fence's own
/// audit, belongs to a fence that is performed (`ADR-0380` Amendment 1): its
/// `Started` row, written only once the fence is authorized, or a terminal
/// row closing that request's open `Started` row. A standalone `Denied`,
/// `Failed` or `Cancelled` fence row performs no fence and is refused
/// retryably, as every other audit is.
fn performed_fence_audit(
    lifecycle: Option<&ServiceLifecycle>,
    intent: &ServiceAuditAppendIntentV1,
) -> bool {
    intent.phase() == ServiceAuditPhaseV1::Started
        || matches!(
            lifecycle,
            Some(ServiceLifecycle::Started {
                record,
                terminal: false,
            }) if record.operation() == riffdb_types::ServiceOperationV1::FenceReplicationPrimary
        )
}

impl RedbOperationalPorts {
    /// The direct write of a service-audit group, admitted past a `Proposed`
    /// cutover's store flag only when it holds a primary fence's own audits
    /// and nothing else (`ADR-0380` Amendment 1). The second value is set
    /// when that flag admitted it, so each intent must then be part of a
    /// performed fence ([`performed_fence_audit`]).
    fn begin_service_audit_write(
        &self,
        intents: &[&ServiceAuditAppendIntentV1],
    ) -> Result<(RedbWriteAccess, bool), StorageError> {
        // ADR-0420 decision 8: a wait for an in-flight checkpoint ends with
        // the earliest request deadline of the group.
        let wait = riffdb_storage_api::service_audit_admission_wait(intents.iter().copied());
        if only_primary_fence_audits(intents.iter().copied()) {
            let access = self.begin_primary_fence_audit_write(&wait)?;
            Ok((access, self.proposal_sealed()))
        } else {
            self.begin_attributed_write_within(
                riffdb_storage_api::ChangelogAttributionV3::DirectApplicationOrServiceAuditGroup,
                &wait,
            )
            .map(|access| (access, false))
        }
    }

    /// Whether a `Proposed` cutover's store flag is set; read under the
    /// mutation lease the caller's write holds.
    fn proposal_sealed(&self) -> bool {
        self.shared.cutover_sealed() && !self.shared.cutover_activating()
    }
}

/// Refuses, retryably and writing nothing, a fence audit group a `Proposed`
/// store flag admitted whose intent is not part of a performed fence.
fn refuse_unperformed_fence_audit<T>(access: RedbWriteAccess) -> Result<T, StorageError> {
    access.abort()?;
    Err(storage_error(StorageErrorKind::Unavailable))
}

impl RedbOperationalPorts {
    /// Appends `intents` in their order in one transaction, judging each
    /// against its request's lifecycle as the earlier intents of this call
    /// leave it, so one request may open and close inside the call. This is
    /// the drain of a proposal's write-ahead audit intents (`ADR-0380`
    /// decision 6): each intent appends exactly as it would alone, in the
    /// same order, and one already committed appends nothing.
    pub(crate) fn append_service_audit_sequence(
        &mut self,
        intents: &[ServiceAuditAppendIntentV1],
    ) -> Result<Vec<ServiceAuditAppendResult>, StorageError> {
        if intents.is_empty() || intents.len() > riffdb_storage_api::MAX_GROUPED_WRITE_TRANSITIONS {
            return Err(storage_error(StorageErrorKind::LimitExceeded));
        }
        let (access, fence_only) =
            self.begin_service_audit_write(&intents.iter().collect::<Vec<_>>())?;
        let transaction = access.transaction()?;
        let allocator = validate_administration_tail(&access)?;
        let distinct_requests = intents
            .iter()
            .map(ServiceAuditAppendIntentV1::request_id)
            .collect::<BTreeSet<_>>();
        let sequences_by_request = access.service_audit_sequences_for(&distinct_requests)?;
        let mut lifecycles = BTreeMap::new();
        for request in &distinct_requests {
            let audit = transaction.open_table(AUDIT).map_err(table_error)?;
            let sequences = sequences_by_request
                .get(request)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            lifecycles.insert(
                *request,
                service_lifecycle_in_write(&access, &audit, *request, sequences)?,
            );
        }
        let mut next = allocator;
        let mut appended = false;
        let mut results = Vec::with_capacity(intents.len());
        for intent in intents {
            let lifecycle = lifecycles
                .get_mut(&intent.request_id())
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
            if fence_only && !performed_fence_audit(lifecycle.as_ref(), intent) {
                return refuse_unperformed_fence_audit(access);
            }
            if !service_phase_allowed(lifecycle.as_ref(), intent)
                || !service_link_is_valid(transaction, intent)?
            {
                results.push(conflict(is_matching_start(lifecycle.as_ref(), intent)));
                continue;
            }
            let (assigned, after) = allocate_sequences(next, 1)?;
            let sequence = assigned
                .first()
                .copied()
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
            next = after;
            let record = StoredServiceAuditRecordV1::from_intent(sequence, intent);
            append_audit_record_in_permitted_access(
                &access,
                &StoredAdministrationAuditRecordV1::Service(record.clone()),
            )?;
            *lifecycle = Some(match lifecycle.take() {
                Some(ServiceLifecycle::Started {
                    record: started,
                    terminal: false,
                }) => ServiceLifecycle::Started {
                    record: started,
                    terminal: true,
                },
                _ if intent.phase() == ServiceAuditPhaseV1::Started => ServiceLifecycle::Started {
                    record: record.clone(),
                    terminal: false,
                },
                _ => ServiceLifecycle::Standalone,
            });
            appended = true;
            results.push(ServiceAuditAppendResult::Appended(record));
        }
        if !appended {
            access.abort()?;
            return Ok(results);
        }
        write_administration_allocator_in_permitted_access(&access, allocator, next)?;
        access.commit_for(RedbTestOperation::ServiceAudit)?;
        Ok(results)
    }
}

impl ServiceAuditAppendRepository for RedbOperationalPorts {
    fn append_service_audit(
        &mut self,
        intent: &ServiceAuditAppendIntentV1,
    ) -> Result<ServiceAuditAppendResult, StorageError> {
        let mut results = self.append_service_audit_group(std::slice::from_ref(intent))?;
        results
            .pop()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))
    }

    fn append_service_audit_fused_pair(
        &mut self,
        started: &ServiceAuditAppendIntentV1,
        terminal: &ServiceAuditAppendIntentV1,
    ) -> Result<ServiceAuditAppendResult, StorageError> {
        #[cfg(feature = "test-fixtures")]
        let _seal_fixture = crate::journal::ServiceAuditSealFixture::enter();
        if self.standard_writer_journal_enabled() {
            let intents = [started.clone(), terminal.clone()];
            let wait = riffdb_storage_api::service_audit_admission_wait(&intents);
            let (access, fence_only) = if only_primary_fence_audits(intents.iter()) {
                let access = self.begin_deferred_primary_fence_audit_write(&wait)?;
                (access, self.proposal_sealed())
            } else {
                (
                    self.begin_deferred_service_audit_write_within(&wait)?,
                    false,
                )
            };
            if fence_only
                && (started.phase() != ServiceAuditPhaseV1::Started
                    || started.request_id() != terminal.request_id())
            {
                return refuse_unperformed_fence_audit(access);
            }
            if started.phase() == ServiceAuditPhaseV1::Started
                && started.request_id() == terminal.request_id()
            {
                let distinct = BTreeSet::from([started.request_id()]);
                let sequences_by_request = access.service_audit_sequences_for(&distinct)?;
                if sequences_by_request
                    .get(&started.request_id())
                    .is_some_and(|sequences| !sequences.is_empty())
                {
                    access.abort()?;
                    return Ok(ServiceAuditAppendResult::PhaseConflict);
                }
            }
            let pair_shape_valid = started.phase() == ServiceAuditPhaseV1::Started
                && terminal.phase() != ServiceAuditPhaseV1::Started
                && started.request_id() == terminal.request_id()
                && started.operation() == terminal.operation()
                && started.principal() == terminal.principal()
                && started.ingress() == terminal.ingress()
                && started.targets() == terminal.targets()
                && started.approval_id() == terminal.approval_id()
                && started.timestamp() <= terminal.timestamp()
                && service_link_is_valid_access(&access, started)?
                && service_link_is_valid_access(&access, terminal)?;
            if !pair_shape_valid {
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
            let records = stage_checked_service_audit_records_in_write(&access, &intents)?;
            let Some(terminal_record) = records.last().cloned() else {
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            };
            let results = records
                .into_iter()
                .map(ServiceAuditAppendResult::Appended)
                .collect();
            let fence = access.submit_service_audit(results)?;
            let _ = riffdb_storage_api::DeferredServiceAuditFence::wait(Box::new(fence))?;
            return Ok(ServiceAuditAppendResult::Appended(terminal_record));
        }

        let (access, fence_only) = self.begin_service_audit_write(&[started, terminal])?;
        if fence_only
            && (started.phase() != ServiceAuditPhaseV1::Started
                || started.request_id() != terminal.request_id())
        {
            return refuse_unperformed_fence_audit(access);
        }
        // A reused client request_id already carrying any durable service-audit
        // lifecycle is a call-scoped phase conflict, not a storage invariant
        // breach (ADR-0370).
        if started.phase() == ServiceAuditPhaseV1::Started
            && started.request_id() == terminal.request_id()
        {
            let distinct = BTreeSet::from([started.request_id()]);
            let sequences_by_request = access.service_audit_sequences_for(&distinct)?;
            if sequences_by_request
                .get(&started.request_id())
                .is_some_and(|sequences| !sequences.is_empty())
            {
                return Ok(ServiceAuditAppendResult::PhaseConflict);
            }
        }
        let mut records =
            stage_service_audit_group_in_write(&access, &[started.clone(), terminal.clone()])?;
        let terminal_record = records
            .pop()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        access.commit_for(RedbTestOperation::ServiceAudit)?;
        Ok(ServiceAuditAppendResult::Appended(terminal_record))
    }

    fn append_service_audit_group(
        &mut self,
        intents: &[ServiceAuditAppendIntentV1],
    ) -> Result<Vec<ServiceAuditAppendResult>, StorageError> {
        if intents.is_empty()
            || intents.len() > riffdb_storage_api::MAX_GROUPED_WRITE_TRANSITIONS
            || intents
                .iter()
                .map(ServiceAuditAppendIntentV1::request_id)
                .collect::<BTreeSet<_>>()
                .len()
                != intents.len()
        {
            return Err(storage_error(StorageErrorKind::LimitExceeded));
        }
        let (access, fence_only) =
            self.begin_service_audit_write(&intents.iter().collect::<Vec<_>>())?;
        let transaction = access.transaction()?;
        let allocator = validate_administration_tail(&access)?;
        let distinct_requests = intents
            .iter()
            .map(ServiceAuditAppendIntentV1::request_id)
            .collect::<BTreeSet<_>>();
        let sequences_by_request = access.service_audit_sequences_for(&distinct_requests)?;
        let mut allowed = Vec::with_capacity(intents.len());
        let mut matching = Vec::with_capacity(intents.len());
        for intent in intents {
            let audit = transaction.open_table(AUDIT).map_err(table_error)?;
            let sequences = sequences_by_request
                .get(&intent.request_id())
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let lifecycle =
                service_lifecycle_in_write(&access, &audit, intent.request_id(), sequences)?;
            drop(audit);
            if fence_only && !performed_fence_audit(lifecycle.as_ref(), intent) {
                return refuse_unperformed_fence_audit(access);
            }
            matching.push(is_matching_start(lifecycle.as_ref(), intent));
            let phase_allowed = service_phase_allowed(lifecycle.as_ref(), intent);
            allowed.push(phase_allowed && service_link_is_valid(transaction, intent)?);
        }

        let append_count = u16::try_from(allowed.iter().filter(|allowed| **allowed).count())
            .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?;
        if append_count == 0 {
            access.abort()?;
            return Ok(matching
                .iter()
                .map(|matching| conflict(*matching))
                .collect());
        }
        let (assigned, next) = allocate_sequences(allocator, append_count)?;
        let mut assigned = assigned.into_iter();
        let mut records = Vec::with_capacity(intents.len());
        for (intent, allowed) in intents.iter().zip(&allowed) {
            records.push(if *allowed {
                Some(StoredServiceAuditRecordV1::from_intent(
                    assigned
                        .next()
                        .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?,
                    intent,
                ))
            } else {
                None
            });
        }
        if assigned.next().is_some() {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let mut results = Vec::with_capacity(intents.len());
        for (record, matching) in records.into_iter().zip(&matching) {
            let Some(record) = record else {
                results.push(conflict(*matching));
                continue;
            };
            append_audit_record_in_permitted_access(
                &access,
                &StoredAdministrationAuditRecordV1::Service(record.clone()),
            )?;
            results.push(ServiceAuditAppendResult::Appended(record));
        }
        write_administration_allocator_in_permitted_access(&access, allocator, next)?;
        access.commit_for(RedbTestOperation::ServiceAudit)?;
        Ok(results)
    }

    fn submit_service_audit_group(
        &mut self,
        intents: &[ServiceAuditAppendIntentV1],
    ) -> Result<riffdb_storage_api::ServiceAuditGroupAppend, StorageError> {
        #[cfg(feature = "test-fixtures")]
        let _seal_fixture = crate::journal::ServiceAuditSealFixture::enter();
        if !self.standard_writer_journal_enabled() {
            return self
                .append_service_audit_group(intents)
                .map(riffdb_storage_api::ServiceAuditGroupAppend::Complete);
        }
        if intents.is_empty()
            || intents.len() > riffdb_storage_api::MAX_GROUPED_WRITE_TRANSITIONS
            || intents
                .iter()
                .map(ServiceAuditAppendIntentV1::request_id)
                .collect::<BTreeSet<_>>()
                .len()
                != intents.len()
        {
            return Err(storage_error(StorageErrorKind::LimitExceeded));
        }
        let wait = riffdb_storage_api::service_audit_admission_wait(intents);
        let (access, fence_only) = if only_primary_fence_audits(intents.iter()) {
            let access = self.begin_deferred_primary_fence_audit_write(&wait)?;
            (access, self.proposal_sealed())
        } else {
            (
                self.begin_deferred_service_audit_write_within(&wait)?,
                false,
            )
        };
        validate_administration_tail(&access)?;
        let distinct_requests = intents
            .iter()
            .map(ServiceAuditAppendIntentV1::request_id)
            .collect::<BTreeSet<_>>();
        let sequences_by_request = access.service_audit_sequences_for(&distinct_requests)?;
        let mut allowed = Vec::with_capacity(intents.len());
        let mut matching = Vec::with_capacity(intents.len());
        for intent in intents {
            let sequences = sequences_by_request
                .get(&intent.request_id())
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let lifecycle = service_lifecycle_in_access(&access, intent.request_id(), sequences)?;
            if fence_only && !performed_fence_audit(lifecycle.as_ref(), intent) {
                return refuse_unperformed_fence_audit(access);
            }
            matching.push(is_matching_start(lifecycle.as_ref(), intent));
            let phase_allowed = service_phase_allowed(lifecycle.as_ref(), intent);
            allowed.push(phase_allowed && service_link_is_valid_access(&access, intent)?);
        }
        let selected = intents
            .iter()
            .zip(&allowed)
            .filter(|(_, allowed)| **allowed)
            .map(|(intent, _)| intent.clone())
            .collect::<Vec<_>>();
        if selected.is_empty() {
            access.abort()?;
            return Ok(riffdb_storage_api::ServiceAuditGroupAppend::Complete(
                matching
                    .iter()
                    .map(|matching| conflict(*matching))
                    .collect(),
            ));
        }
        let records = stage_checked_standalone_service_audit_group_in_write(&access, &selected)?;
        if records.len() != selected.len() {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let mut records = records.into_iter();
        let mut results = Vec::with_capacity(intents.len());
        for (allowed, matching) in allowed.into_iter().zip(&matching) {
            if allowed {
                let record = records
                    .next()
                    .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
                results.push(ServiceAuditAppendResult::Appended(record));
            } else {
                results.push(conflict(*matching));
            }
        }
        if records.next().is_some() {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        access
            .submit_service_audit(results)
            .map(|fence| riffdb_storage_api::ServiceAuditGroupAppend::Submitted(Box::new(fence)))
    }
}

impl AuditedAdmissionRepository for RedbOperationalPorts {
    fn admit_or_resolve_audited_group(
        &self,
        requests: Vec<AuditedAdmissionRequestV1>,
    ) -> Result<Vec<AuditedAdmissionResultV1>, StorageError> {
        let request_ids = requests
            .iter()
            .map(|request| request.started().request_id())
            .collect::<BTreeSet<_>>();
        if requests.is_empty()
            || requests.len() > riffdb_storage_api::MAX_GROUPED_WRITE_TRANSITIONS
            || request_ids.len() != requests.len()
        {
            return Err(storage_error(StorageErrorKind::LimitExceeded));
        }

        let access = self.begin_attributed_write(
            riffdb_storage_api::ChangelogAttributionV3::DirectApplicationOrServiceAuditGroup,
        )?;
        let transaction = access.transaction()?;
        let allocator = validate_administration_tail(&access)?;
        let sequences_by_request = access.service_audit_sequences_for(&request_ids)?;
        let audit = transaction.open_table(AUDIT).map_err(table_error)?;

        for request in &requests {
            let sequences = sequences_by_request
                .get(&request.started().request_id())
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let lifecycle = service_lifecycle_in_write(
                &access,
                &audit,
                request.started().request_id(),
                sequences,
            )?;
            if lifecycle.is_some()
                || request.started().phase() != ServiceAuditPhaseV1::Started
                || request.started().principal().is_none()
                || request.started().link() != ServiceAuditLinkV1::None
                || !service_link_is_valid(transaction, request.started())?
            {
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
        }
        drop(audit);

        let count = u16::try_from(requests.len())
            .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?;
        let (assigned, next) = allocate_sequences(allocator, count)?;
        let started_records = requests
            .iter()
            .zip(&assigned)
            .map(|(request, &sequence)| {
                StoredServiceAuditRecordV1::from_intent(sequence, request.started())
            })
            .collect::<Vec<_>>();
        let admissions =
            stage_admission_group(&access, requests.iter().map(|request| request.admission()))?;
        let mut outputs = Vec::with_capacity(requests.len());
        for ((request, started), (admission, created)) in
            requests.iter().zip(started_records).zip(admissions)
        {
            if created
                && request.started().request_id()
                    != request
                        .admission()
                        .proposed_pending()
                        .admission_request_id()
            {
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
            append_audit_record_in_permitted_access(
                &access,
                &StoredAdministrationAuditRecordV1::Service(started.clone()),
            )?;
            outputs.push(
                AuditedAdmissionResultV1::new(admission, started)
                    .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?,
            );
        }
        write_administration_allocator_in_permitted_access(&access, allocator, next)?;
        access.commit_for(RedbTestOperation::Admission)?;
        Ok(outputs)
    }
}

/// Stages one all-or-nothing terminal-audit group in an existing authoritative
/// command transaction.
///
/// The administration stream tail and allocator are validated once for the
/// complete bounded group. Each lifecycle and authoritative result link is
/// still checked independently before any audit row is appended.
pub(crate) fn stage_service_audit_group_in_write(
    access: &crate::store::RedbWriteAccess,
    intents: &[ServiceAuditAppendIntentV1],
) -> Result<Vec<StoredServiceAuditRecordV1>, StorageError> {
    stage_service_audit_group_with_command_evidence(access, intents.to_vec(), None)
}

/// Writes a nonempty subset whose independent lifecycle and link checks were
/// just completed against this same write transaction by the standalone group
/// adapter. Unlike the command helper, a lone `Started` is a complete
/// standalone transition and is not required to have a terminal sibling.
fn stage_checked_standalone_service_audit_group_in_write(
    access: &crate::store::RedbWriteAccess,
    intents: &[ServiceAuditAppendIntentV1],
) -> Result<Vec<StoredServiceAuditRecordV1>, StorageError> {
    if intents.is_empty()
        || intents.len() > riffdb_storage_api::MAX_GROUPED_WRITE_TRANSITIONS
        || intents
            .iter()
            .map(ServiceAuditAppendIntentV1::request_id)
            .collect::<BTreeSet<_>>()
            .len()
            != intents.len()
    {
        return Err(storage_error(StorageErrorKind::LimitExceeded));
    }
    stage_checked_service_audit_records_in_write(access, intents)
}

fn stage_checked_service_audit_records_in_write(
    access: &crate::store::RedbWriteAccess,
    intents: &[ServiceAuditAppendIntentV1],
) -> Result<Vec<StoredServiceAuditRecordV1>, StorageError> {
    let allocator = validate_administration_tail(access)?;
    let count =
        u16::try_from(intents.len()).map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?;
    let (assigned, next) = allocate_sequences(allocator, count)?;
    let mut records = Vec::with_capacity(intents.len());
    for (intent, sequence) in intents.iter().zip(assigned) {
        let record = StoredServiceAuditRecordV1::from_intent(sequence, intent);
        let encoded = encode_administration_audit_record_v1(
            &StoredAdministrationAuditRecordV1::Service(record.clone()),
        )?;
        let key = encode_audit_key(sequence);
        if access
            .put_command_value(
                JournalTable::Audit,
                key.to_vec(),
                encoded.as_bytes().to_vec(),
            )?
            .is_some()
        {
            return Err(corrupt());
        }
        records.push(record);
    }
    for record in &records {
        let key = crate::keys::encode_audit_by_request_key(
            record.request_id(),
            record.administration_sequence(),
        );
        let value = crate::codec::encode_service_audit_request_index_v1(
            riffdb_storage_api::StoredServiceAuditRequestIndexV1::new(
                record.request_id(),
                record.administration_sequence(),
            ),
        )?;
        if access
            .put_command_value(
                JournalTable::AuditByRequest,
                key.to_vec(),
                value.as_bytes().to_vec(),
            )?
            .is_some()
        {
            return Err(corrupt());
        }
    }
    let prior_allocator = encode_administration_sequence_allocator_v1(allocator)?;
    let encoded_allocator = encode_administration_sequence_allocator_v1(next)?;
    let prior = access.put_command_value(
        JournalTable::Meta,
        META_ADMINISTRATION_SEQUENCE.as_bytes().to_vec(),
        encoded_allocator.as_bytes().to_vec(),
    )?;
    if prior.as_deref() != Some(prior_allocator.as_bytes()) {
        return Err(corrupt());
    }
    Ok(records)
}

/// Stages linked command audit rows using evidence that can only be produced
/// by consuming complete command graphs already written to this transaction.
pub(crate) struct StagedCommandAuditRecordsV1 {
    predecessor: Option<AdministrationSequence>,
    started: StoredServiceAuditRecordV1,
    terminal: StoredServiceAuditRecordV1,
}

impl StagedCommandAuditRecordsV1 {
    pub(crate) fn into_parts(
        self,
    ) -> (
        StoredServiceAuditRecordV1,
        StoredServiceAuditRecordV1,
        Option<AdministrationSequence>,
    ) {
        (self.started, self.terminal, self.predecessor)
    }
}

pub(crate) fn stage_command_service_audit_group_in_write(
    access: &crate::store::RedbWriteAccess,
    transitions: Vec<CommandServiceAuditTransitionV1>,
    staged_commands: &[StagedCommandAuditLinkEvidenceV1],
) -> Result<Vec<StagedCommandAuditRecordsV1>, StorageError> {
    if transitions.is_empty()
        || transitions.len() > riffdb_storage_api::MAX_GROUPED_WRITE_TRANSITIONS
        || transitions.len() != staged_commands.len()
    {
        return Err(storage_error(StorageErrorKind::LimitExceeded));
    }

    // Command transitions are already a closed typed lifecycle. Retain the
    // durable request lookup here so a fresh fused start cannot reuse an audit
    // identity, but avoid flattening the transitions and rebuilding a generic
    // lifecycle state machine for every command in the group.
    let request_ids = transitions
        .iter()
        .map(|transition| transition.terminal().request_id())
        .collect::<BTreeSet<_>>();
    if request_ids.len() != transitions.len() {
        return Err(storage_error(StorageErrorKind::RequestConflict));
    }
    let sequences_by_request = access.service_audit_sequences_for(&request_ids)?;
    let allocator = validate_administration_tail(access)?;
    let mut prior_starts = Vec::with_capacity(transitions.len());
    for (transition, evidence) in transitions.iter().zip(staged_commands) {
        let terminal = transition.terminal();
        let ServiceAuditLinkV1::Command {
            commit_sequence,
            provenance_id,
        } = terminal.link()
        else {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        };
        if !evidence.matches(commit_sequence, provenance_id) {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let sequences = sequences_by_request
            .get(&terminal.request_id())
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let lifecycle = if sequences.is_empty() {
            None
        } else {
            service_lifecycle_in_access(access, terminal.request_id(), sequences)?
        };
        match (transition, lifecycle) {
            (CommandServiceAuditTransitionV1::StartedAndTerminal { started, terminal }, None)
                if started.request_id() == terminal.request_id()
                    && started.operation() == terminal.operation()
                    && started.principal() == terminal.principal()
                    && started.ingress() == terminal.ingress()
                    && started.targets() == terminal.targets()
                    && started.approval_id() == terminal.approval_id()
                    && started.principal().is_some()
                    && started.phase() == ServiceAuditPhaseV1::Started
                    && started.link() == ServiceAuditLinkV1::None
                    && terminal.phase() == ServiceAuditPhaseV1::Succeeded =>
            {
                prior_starts.push(None);
            }
            (
                CommandServiceAuditTransitionV1::TerminalOnly(terminal),
                Some(ServiceLifecycle::Started {
                    record: started,
                    terminal: false,
                }),
            ) if started.request_id() == terminal.request_id()
                && started.operation() == terminal.operation()
                && started.principal() == terminal.principal()
                && started.ingress() == terminal.ingress()
                && started.targets() == terminal.targets()
                && started.approval_id() == terminal.approval_id()
                && started.principal().is_some()
                && terminal.phase() == ServiceAuditPhaseV1::Succeeded =>
            {
                prior_starts.push(Some(started));
            }
            (
                CommandServiceAuditTransitionV1::StartedAndTerminal { started, terminal },
                Some(_),
            ) if started.request_id() == terminal.request_id()
                && started.operation() == terminal.operation()
                && started.principal() == terminal.principal()
                && started.ingress() == terminal.ingress()
                && started.targets() == terminal.targets()
                && started.approval_id() == terminal.approval_id()
                && started.principal().is_some()
                && started.phase() == ServiceAuditPhaseV1::Started
                && started.link() == ServiceAuditLinkV1::None
                && terminal.phase() == ServiceAuditPhaseV1::Succeeded =>
            {
                return Err(storage_error(StorageErrorKind::RequestConflict));
            }
            _ => return Err(storage_error(StorageErrorKind::InvariantViolation)),
        }
    }

    let row_count = transitions
        .iter()
        .try_fold(0_usize, |count, transition| {
            count.checked_add(match transition {
                CommandServiceAuditTransitionV1::TerminalOnly(_) => 1,
                CommandServiceAuditTransitionV1::StartedAndTerminal { .. } => 2,
            })
        })
        .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
    let count =
        u16::try_from(row_count).map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?;
    let (assigned, next) = allocate_sequences(allocator, count)?;
    let mut assigned = assigned.into_iter();
    let mut records = Vec::with_capacity(transitions.len());
    for (transition, prior_start) in transitions.into_iter().zip(prior_starts) {
        match transition {
            CommandServiceAuditTransitionV1::TerminalOnly(terminal) => {
                let sequence = assigned
                    .next()
                    .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
                let terminal = StoredServiceAuditRecordV1::from_owned_intent(sequence, terminal);
                records.push(StagedCommandAuditRecordsV1 {
                    predecessor: AdministrationSequence::new(sequence.get() - 1),
                    started: prior_start
                        .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?,
                    terminal,
                });
            }
            CommandServiceAuditTransitionV1::StartedAndTerminal { started, terminal } => {
                if prior_start.is_some() {
                    return Err(storage_error(StorageErrorKind::InvariantViolation));
                }
                let started_sequence = assigned
                    .next()
                    .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
                let terminal_sequence = assigned
                    .next()
                    .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
                records.push(StagedCommandAuditRecordsV1 {
                    predecessor: AdministrationSequence::new(started_sequence.get() - 1),
                    started: StoredServiceAuditRecordV1::from_owned_intent(
                        started_sequence,
                        started,
                    ),
                    terminal: StoredServiceAuditRecordV1::from_owned_intent(
                        terminal_sequence,
                        terminal,
                    ),
                });
            }
        }
    }
    if assigned.next().is_some() {
        return Err(storage_error(StorageErrorKind::InvariantViolation));
    }

    write_administration_allocator_in_access(access, allocator, next)?;
    Ok(records)
}

fn stage_service_audit_group_with_command_evidence(
    access: &crate::store::RedbWriteAccess,
    intents: Vec<ServiceAuditAppendIntentV1>,
    staged_commands: Option<&[StagedCommandAuditLinkEvidenceV1]>,
) -> Result<Vec<StoredServiceAuditRecordV1>, StorageError> {
    let command_owned_audits = staged_commands.is_some();
    let maximum_rows = riffdb_storage_api::MAX_GROUPED_WRITE_TRANSITIONS
        .checked_mul(2)
        .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
    let distinct_requests = intents
        .iter()
        .map(ServiceAuditAppendIntentV1::request_id)
        .collect::<BTreeSet<_>>();
    if intents.is_empty()
        || intents.len() > maximum_rows
        || distinct_requests.len() > riffdb_storage_api::MAX_GROUPED_WRITE_TRANSITIONS
    {
        return Err(storage_error(StorageErrorKind::LimitExceeded));
    }
    let sequences_by_request = access.service_audit_sequences_for(&distinct_requests)?;
    let transaction = access.transaction()?;
    let allocator = validate_administration_tail(access)?;
    let mut audit = transaction.open_table(AUDIT).map_err(table_error)?;
    // Independently submitted links retain the complete table decode. The
    // command path instead supplies move-only evidence produced only after the
    // complete graph was checked, encoded, and inserted in this transaction.
    let authoritative_command_tables = if staged_commands.is_none()
        && intents
            .iter()
            .any(|intent| matches!(intent.link(), ServiceAuditLinkV1::Command { .. }))
    {
        Some((
            transaction.open_table(COMMITS).map_err(table_error)?,
            transaction.open_table(EVENTS).map_err(table_error)?,
            transaction.open_table(PROVENANCE).map_err(table_error)?,
            crate::retention::watermark_in_meta(
                &transaction.open_table(META).map_err(table_error)?,
            )?,
        ))
    } else {
        None
    };
    let mut staged_commands = staged_commands.unwrap_or(&[]).iter();
    let mut fused_starts: BTreeMap<riffdb_types::RequestId, usize> = BTreeMap::new();
    for (intent_index, intent) in intents.iter().enumerate() {
        let sequences = sequences_by_request
            .get(&intent.request_id())
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let lifecycle = service_lifecycle_in_write(access, &audit, intent.request_id(), sequences)?;
        let had_fused_start = fused_starts.contains_key(&intent.request_id());
        let allowed = if let Some(started_index) = fused_starts.get(&intent.request_id()) {
            let started = &intents[*started_index];
            intent.phase() != ServiceAuditPhaseV1::Started
                && started.request_id() == intent.request_id()
                && started.operation() == intent.operation()
                && started.principal() == intent.principal()
                && started.ingress() == intent.ingress()
                && started.targets() == intent.targets()
                && started.approval_id() == intent.approval_id()
                && started.timestamp() <= intent.timestamp()
        } else {
            match lifecycle {
                Some(ServiceLifecycle::Started {
                    record: started,
                    terminal: false,
                }) => {
                    intent.phase() != ServiceAuditPhaseV1::Started
                        && started.request_id() == intent.request_id()
                        && started.operation() == intent.operation()
                        && started.principal() == intent.principal()
                        && started.ingress() == intent.ingress()
                        && started.targets() == intent.targets()
                        && started.approval_id() == intent.approval_id()
                        && started.principal().is_some()
                }
                None if intent.phase() == ServiceAuditPhaseV1::Started => {
                    fused_starts.insert(intent.request_id(), intent_index);
                    true
                }
                None
                | Some(ServiceLifecycle::Standalone)
                | Some(ServiceLifecycle::Started { .. }) => false,
            }
        };
        if had_fused_start && allowed {
            fused_starts.remove(&intent.request_id());
        }
        let link_is_valid = match intent.link() {
            ServiceAuditLinkV1::Command {
                commit_sequence,
                provenance_id,
            } => {
                if let Some(evidence) = staged_commands.next() {
                    evidence.matches(commit_sequence, provenance_id)
                } else if let Some((commits, events, provenance, retention_watermark)) =
                    authoritative_command_tables.as_ref()
                {
                    command_service_link_is_valid(
                        commits,
                        events,
                        provenance,
                        *retention_watermark,
                        commit_sequence,
                        provenance_id,
                    )?
                } else {
                    false
                }
            }
            ServiceAuditLinkV1::None | ServiceAuditLinkV1::ControlPlane { .. } => {
                service_link_is_valid(transaction, intent)?
            }
        };
        if !allowed || !link_is_valid {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
    }
    if !fused_starts.is_empty() || staged_commands.next().is_some() {
        return Err(storage_error(StorageErrorKind::InvariantViolation));
    }
    let count =
        u16::try_from(intents.len()).map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?;
    let (assigned, next) = allocate_sequences(allocator, count)?;
    let records = intents
        .into_iter()
        .zip(assigned)
        .map(|(intent, sequence)| StoredServiceAuditRecordV1::from_owned_intent(sequence, intent))
        .collect::<Vec<_>>();
    let mut journal_mutations =
        Vec::with_capacity(records.len().saturating_mul(2).saturating_add(1));
    for record in &records {
        if !command_owned_audits {
            let encoded = encode_administration_audit_record_v1(
                &StoredAdministrationAuditRecordV1::Service(record.clone()),
            )?;
            let key = encode_audit_key(record.administration_sequence());
            if audit
                .insert(key.as_slice(), encoded.as_bytes())
                .map_err(precommit_storage_error)?
                .is_some()
            {
                return Err(corrupt());
            }
            journal_mutations.push(
                JournalMutation::put(
                    JournalTable::Audit,
                    key.to_vec(),
                    encoded.as_bytes().to_vec(),
                )
                .map_err(|_| invariant())?,
            );
        }
    }
    drop(audit);
    drop(authoritative_command_tables);
    // Successful command request locators are rebuilt exactly from the owning
    // segment manifest. Standalone service-audit rows retain their durable
    // request index because no command segment owns them.
    if !command_owned_audits {
        let mut request_index = transaction
            .open_table(crate::layout::AUDIT_BY_REQUEST)
            .map_err(table_error)?;
        for record in &records {
            let index_key = crate::keys::encode_audit_by_request_key(
                record.request_id(),
                record.administration_sequence(),
            );
            let index_value = crate::codec::encode_service_audit_request_index_v1(
                riffdb_storage_api::StoredServiceAuditRequestIndexV1::new(
                    record.request_id(),
                    record.administration_sequence(),
                ),
            )?;
            if request_index
                .insert(index_key.as_slice(), index_value.as_bytes())
                .map_err(precommit_storage_error)?
                .is_some()
            {
                return Err(corrupt());
            }
            journal_mutations.push(
                JournalMutation::put(
                    JournalTable::AuditByRequest,
                    index_key.to_vec(),
                    index_value.as_bytes().to_vec(),
                )
                .map_err(|_| invariant())?,
            );
        }
        drop(request_index);
    }
    let prior_allocator = encode_administration_sequence_allocator_v1(allocator)?;
    let encoded_allocator = encode_administration_sequence_allocator_v1(next)?;
    write_administration_allocator_in_permitted_access(access, allocator, next)?;
    journal_mutations.push(
        JournalMutation::replace(
            JournalTable::Meta,
            META_ADMINISTRATION_SEQUENCE.as_bytes().to_vec(),
            prior_allocator.as_bytes(),
            encoded_allocator.as_bytes().to_vec(),
        )
        .map_err(|_| invariant())?,
    );
    access.record_journal_mutations(journal_mutations)?;
    Ok(records)
}

fn principal_matches_observation(
    principal: &AuditPrincipalV1,
    observation: Option<&TransactionCurrentCapabilityObservationV1>,
) -> bool {
    observation.is_some_and(|current| {
        current.capability_id() == principal.capability_id()
            && current.revision() == principal.capability_revision()
            && current.principal_id() == principal.principal_id()
            && current.actor_kind() == principal.actor_kind()
    })
}

fn current_create_state(
    transaction: &crate::store::OperationalWriteTransaction,
    candidate: &CapabilityCreateCandidateV1,
) -> Result<CapabilityMutationCurrentStateV1, StorageError> {
    CapabilityMutationCurrentStateV1::for_create(
        candidate,
        capability_observation(transaction, candidate.initiator().capability_id())?,
        capability_observation(transaction, candidate.capability_id())?,
    )
    .map_err(|_| corrupt())
}

fn current_revoke_state(
    transaction: &crate::store::OperationalWriteTransaction,
    candidate: &CapabilityRevokeCandidateV1,
) -> Result<CapabilityMutationCurrentStateV1, StorageError> {
    CapabilityMutationCurrentStateV1::for_revoke(
        candidate,
        capability_observation(transaction, candidate.initiator().capability_id())?,
        capability_observation(transaction, candidate.capability_id())?,
    )
    .map_err(|_| corrupt())
}

/// Redb create candidate holding the exclusive write transaction.
pub struct RedbCapabilityCreateCandidate {
    access: RedbWriteAccess,
    candidate: CapabilityCreateCandidateV1,
}

/// Redb create candidate after transaction-current facts have been frozen.
pub struct RedbCapabilityCreateAwaiting {
    access: RedbWriteAccess,
    candidate: CapabilityCreateCandidateV1,
    current: CapabilityMutationCurrentStateV1,
}

/// Redb revoke candidate holding the exclusive write transaction.
pub struct RedbCapabilityRevokeCandidate {
    access: RedbWriteAccess,
    candidate: CapabilityRevokeCandidateV1,
}

/// Redb revoke candidate after transaction-current facts have been frozen.
pub struct RedbCapabilityRevokeAwaiting {
    access: RedbWriteAccess,
    candidate: CapabilityRevokeCandidateV1,
    current: CapabilityMutationCurrentStateV1,
}

impl CapabilityAdministrationTransactionPort for RedbOperationalPorts {
    type CreateCandidate = RedbCapabilityCreateCandidate;
    type RevokeCandidate = RedbCapabilityRevokeCandidate;

    fn begin_capability_create(
        &self,
        candidate: CapabilityCreateCandidateV1,
    ) -> Result<Self::CreateCandidate, StorageError> {
        Ok(RedbCapabilityCreateCandidate {
            access: self.begin_attributed_write(
                riffdb_storage_api::ChangelogAttributionV3::CapabilityAdministration,
            )?,
            candidate,
        })
    }

    fn begin_capability_revoke(
        &self,
        candidate: CapabilityRevokeCandidateV1,
    ) -> Result<Self::RevokeCandidate, StorageError> {
        Ok(RedbCapabilityRevokeCandidate {
            access: self.begin_attributed_write(
                riffdb_storage_api::ChangelogAttributionV3::CapabilityAdministration,
            )?,
            candidate,
        })
    }
}

impl CapabilityCreateCandidateTransaction for RedbCapabilityCreateCandidate {
    type AwaitingDecision = RedbCapabilityCreateAwaiting;

    fn read_transaction_current(
        self,
    ) -> Result<(Self::AwaitingDecision, CapabilityMutationCurrentStateV1), StorageError> {
        let current = current_create_state(self.access.transaction()?, &self.candidate)?;
        Ok((
            RedbCapabilityCreateAwaiting {
                access: self.access,
                candidate: self.candidate,
                current: current.clone(),
            },
            current,
        ))
    }

    fn abandon(self) -> CapabilityCreateCandidateV1 {
        self.candidate
    }
}

impl CapabilityCreateAwaitingDecision for RedbCapabilityCreateAwaiting {
    fn commit_create(
        self,
        intent: CapabilityCreateIntentV1,
    ) -> Result<CapabilityCreateResult, StorageError> {
        if !intent.matches_candidate(&self.candidate)
            || !principal_matches_observation(intent.initiator(), self.current.authorizing())
        {
            return Err(invariant());
        }
        let observed = current_create_state(self.access.transaction()?, &self.candidate)?;
        if observed != self.current {
            return Err(invariant());
        }
        commit_capability_create(self.access, &intent)
    }

    fn abandon(self) -> CapabilityCreateCandidateV1 {
        self.candidate
    }
}

fn commit_capability_create(
    access: RedbWriteAccess,
    intent: &CapabilityCreateIntentV1,
) -> Result<CapabilityCreateResult, StorageError> {
    let transaction = access.transaction()?;
    let allocator = validate_administration_tail(&access)?;
    if intent.requested().database_id() != read_database_id(transaction)? {
        return Err(invariant());
    }
    if let Some(record) = capability_from_write(transaction, intent.capability_id())? {
        let result = if record.matches_requested(intent.requested())
            && record.predecessor_capability_id() == intent.rotates_capability_id()
        {
            CapabilityCreateResult::AlreadyCreated {
                capability_id: record.capability_id(),
                revision: record.revision(),
                administration_sequence: record.creation_sequence(),
            }
        } else {
            CapabilityCreateResult::CapabilityIdConflict
        };
        access.abort()?;
        return Ok(result);
    }
    let predecessor_rotation = if let Some(predecessor_id) = intent.rotates_capability_id() {
        if predecessor_id == intent.capability_id() {
            access.abort()?;
            return Ok(CapabilityCreateResult::InvalidPredecessor);
        }
        let Some(predecessor) = capability_from_write(transaction, predecessor_id)? else {
            access.abort()?;
            return Ok(CapabilityCreateResult::InvalidPredecessor);
        };
        let lifecycle_rotatable = matches!(
            predecessor.lifecycle(),
            CapabilityLifecycleV1::Active
                | CapabilityLifecycleV1::Revoked {
                    reason: riffdb_storage_api::RevocationReasonCodeV1::Replaced,
                    ..
                }
        );
        if !lifecycle_rotatable
            || predecessor.successor_capability_id().is_some()
            || predecessor.database_id() != intent.requested().database_id()
            || predecessor.environment() != intent.requested().environment()
            || predecessor.principal_id() != intent.requested().principal_id()
            || predecessor.actor_kind() != intent.requested().actor_kind()
            || predecessor.grant() != intent.requested().grant()
        {
            access.abort()?;
            return Ok(CapabilityCreateResult::InvalidPredecessor);
        }
        let updated_predecessor = predecessor
            .with_successor(intent.capability_id())
            .map_err(|_| invariant())?;
        let encoded_predecessor = encode_capability_record_v1(&updated_predecessor)?;
        Some((predecessor, encoded_predecessor))
    } else {
        None
    };
    match resolve_capability_digests_write(transaction, &[intent.token_digest()])? {
        CapabilityLookupResult::NotFound => {}
        CapabilityLookupResult::Found(_) => {
            access.abort()?;
            return Ok(CapabilityCreateResult::TokenDigestCollision);
        }
        CapabilityLookupResult::MultipleMatches => return Err(corrupt()),
    }

    let (assigned, next) = allocate_sequences(allocator, 1)?;
    let sequence = assigned[0];
    let capability = if let Some((ref predecessor, _)) = predecessor_rotation {
        StoredCapabilityRecordV1::active_rotated(
            intent.capability_id(),
            intent.token_digest(),
            intent.requested().clone(),
            intent.issued_at(),
            intent.expires_at(),
            sequence,
            intent.request_id(),
            predecessor.lineage_id(),
            predecessor.capability_id(),
        )
        .map_err(|_| invariant())?
    } else {
        StoredCapabilityRecordV1::active(
            intent.capability_id(),
            intent.token_digest(),
            intent.requested().clone(),
            intent.issued_at(),
            intent.expires_at(),
            sequence,
            intent.request_id(),
        )
        .map_err(|_| invariant())?
    };
    let audit = StoredCapabilityAdministrationV1::new(
        sequence,
        intent.request_id(),
        CapabilityAdministrationOperationV1::Create,
        intent.issued_at(),
        Some(intent.initiator().clone()),
        intent.capability_id(),
        NonZeroU64::MIN,
        intent.approval_id().cloned(),
        None,
    )
    .map_err(|_| invariant())?;
    let encoded_capability = encode_capability_record_v1(&capability)?;
    let lookup = CapabilityTokenLookupV1::new(intent.capability_id());
    let encoded_lookup = encode_capability_token_lookup_v1(lookup)?;
    let audit_record = StoredAdministrationAuditRecordV1::Capability(audit);
    {
        let mut table = transaction.open_table(CAPABILITIES).map_err(table_error)?;
        if let Some((predecessor, encoded_predecessor)) = predecessor_rotation {
            let pred_key = encode_capability_key(predecessor.capability_id());
            let prior = table
                .insert(pred_key.as_slice(), encoded_predecessor.as_bytes())
                .map_err(precommit_storage_error)?
                .ok_or_else(invariant)?;
            let prior = decoded_value(decode_capability_record_v1(prior.value())?);
            if prior != predecessor {
                return Err(invariant());
            }
        }
        let key = encode_capability_key(intent.capability_id());
        if table
            .insert(key.as_slice(), encoded_capability.as_bytes())
            .map_err(precommit_storage_error)?
            .is_some()
        {
            return Err(invariant());
        }
    }
    {
        let key = encode_capability_token_key(intent.token_digest());
        let mut table = transaction
            .open_table(CAPABILITY_TOKENS)
            .map_err(table_error)?;
        if table
            .insert(key.as_slice(), encoded_lookup.as_bytes())
            .map_err(precommit_storage_error)?
            .is_some()
        {
            return Err(invariant());
        }
    }
    append_audit_record_in_permitted_access(&access, &audit_record)?;
    write_administration_allocator_in_permitted_access(&access, allocator, next)?;
    access.commit_for(RedbTestOperation::CapabilityAdministration)?;
    Ok(CapabilityCreateResult::Created {
        capability_id: intent.capability_id(),
        revision: NonZeroU64::MIN,
        administration_sequence: sequence,
    })
}

impl CapabilityRevokeCandidateTransaction for RedbCapabilityRevokeCandidate {
    type AwaitingDecision = RedbCapabilityRevokeAwaiting;

    fn read_transaction_current(
        self,
    ) -> Result<(Self::AwaitingDecision, CapabilityMutationCurrentStateV1), StorageError> {
        let current = current_revoke_state(self.access.transaction()?, &self.candidate)?;
        Ok((
            RedbCapabilityRevokeAwaiting {
                access: self.access,
                candidate: self.candidate,
                current: current.clone(),
            },
            current,
        ))
    }

    fn abandon(self) -> CapabilityRevokeCandidateV1 {
        self.candidate
    }
}

impl CapabilityRevokeAwaitingDecision for RedbCapabilityRevokeAwaiting {
    fn commit_revoke(
        self,
        intent: CapabilityRevokeIntentV1,
    ) -> Result<CapabilityRevokeResult, StorageError> {
        if !intent.matches_candidate(&self.candidate)
            || !principal_matches_observation(intent.initiator(), self.current.authorizing())
            || self
                .current
                .target()
                .is_some_and(|target| target.revision() != intent.expected_revision())
        {
            return Err(invariant());
        }
        let observed = current_revoke_state(self.access.transaction()?, &self.candidate)?;
        if observed != self.current {
            return Err(invariant());
        }
        commit_capability_revoke(self.access, &intent)
    }

    fn abandon(self) -> CapabilityRevokeCandidateV1 {
        self.candidate
    }
}

fn commit_capability_revoke(
    access: RedbWriteAccess,
    intent: &CapabilityRevokeIntentV1,
) -> Result<CapabilityRevokeResult, StorageError> {
    let transaction = access.transaction()?;
    let allocator = validate_administration_tail(&access)?;
    let Some(record) = capability_from_write(transaction, intent.capability_id())? else {
        access.abort()?;
        return Ok(CapabilityRevokeResult::CapabilityNotFound);
    };
    if record.revision() != intent.expected_revision() {
        return Err(invariant());
    }
    if let CapabilityLifecycleV1::Revoked {
        administration_sequence,
        ..
    } = record.lifecycle()
    {
        let result = CapabilityRevokeResult::AlreadyRevoked {
            capability_id: record.capability_id(),
            revision: record.revision(),
            administration_sequence: *administration_sequence,
        };
        access.abort()?;
        return Ok(result);
    }

    let (assigned, next) = allocate_sequences(allocator, 1)?;
    let sequence = assigned[0];
    let revoked = record
        .revoked(
            intent.expected_revision(),
            intent.revoked_at(),
            sequence,
            intent.reason(),
        )
        .map_err(|_| invariant())?;
    let audit = StoredCapabilityAdministrationV1::new(
        sequence,
        intent.request_id(),
        CapabilityAdministrationOperationV1::Revoke,
        intent.revoked_at(),
        Some(intent.initiator().clone()),
        intent.capability_id(),
        revoked.revision(),
        intent.approval_id().cloned(),
        Some(intent.reason()),
    )
    .map_err(|_| invariant())?;
    let encoded = encode_capability_record_v1(&revoked)?;
    let audit_record = StoredAdministrationAuditRecordV1::Capability(audit);
    {
        let key = encode_capability_key(intent.capability_id());
        let mut table = transaction.open_table(CAPABILITIES).map_err(table_error)?;
        let prior = table
            .insert(key.as_slice(), encoded.as_bytes())
            .map_err(precommit_storage_error)?
            .ok_or_else(invariant)?;
        let prior = decoded_value(decode_capability_record_v1(prior.value())?);
        if prior != record {
            return Err(invariant());
        }
    }
    append_audit_record_in_permitted_access(&access, &audit_record)?;
    write_administration_allocator_in_permitted_access(&access, allocator, next)?;
    access.commit_for(RedbTestOperation::CapabilityAdministration)?;
    Ok(CapabilityRevokeResult::Revoked {
        capability_id: intent.capability_id(),
        revision: revoked.revision(),
        administration_sequence: sequence,
    })
}

fn read_bootstrap_marker(
    transaction: &crate::store::OperationalWriteTransaction,
) -> Result<Option<CapabilityBootstrapMarkerV1>, StorageError> {
    let table = transaction.open_table(META).map_err(table_error)?;
    table
        .get(META_CAPABILITY_BOOTSTRAP)
        .map_err(precommit_storage_error)?
        .map(|value| decode_capability_bootstrap_marker_v1(value.value()).map(decoded_value))
        .transpose()
}

fn table_is_empty<T>(table: &T) -> Result<bool, StorageError>
where
    T: ReadableTable<&'static [u8], &'static [u8]>,
{
    Ok(table.len().map_err(precommit_storage_error)? == 0)
}

/// Capability bootstrap's emptiness premise (ADR-0384 decision 2): no Audit row
/// other than this store's exact catalog-origin fact. The one admitted row is
/// the Audit key this actual engine's origin context names, whose bytes and
/// lineage stamps that context checks exactly; a mismatch there is corruption.
/// Any other row, or a row on a store without an origin context, is a
/// principal's act and the premise fails.
fn audit_holds_only_catalog_origin(access: &RedbWriteAccess) -> Result<bool, StorageError> {
    let transaction = access.transaction()?;
    let audit = transaction.open_table(AUDIT).map_err(table_error)?;
    let origin = match audit.len().map_err(precommit_storage_error)? {
        0 => return Ok(true),
        1 => match access.native_origin_anchor_key() {
            Some(key) => audit
                .get(key.as_slice())
                .map_err(precommit_storage_error)?
                .map(|row| (key, row.value().to_vec())),
            None => None,
        },
        _ => None,
    };
    drop(audit);
    let Some((key, encoded)) = origin else {
        return Ok(false);
    };
    if access.validate_native_origin_head(key.as_slice(), &encoded)?
        != AdministrationSequence::first()
    {
        return Err(corrupt());
    }
    Ok(true)
}

fn validate_bootstrap_graph(
    access: &RedbWriteAccess,
    marker: CapabilityBootstrapMarkerV1,
) -> Result<StoredCapabilityRecordV1, StorageError> {
    let transaction = access.transaction()?;
    if marker.database_id() != read_database_id(transaction)? {
        return Err(corrupt());
    }
    let capability =
        capability_from_write(transaction, marker.capability_id())?.ok_or_else(corrupt)?;
    if capability.creation_sequence() != marker.administration_sequence() {
        return Err(corrupt());
    }
    let audit = transaction.open_table(AUDIT).map_err(table_error)?;
    let commits = transaction.open_table(COMMITS).map_err(table_error)?;
    let events = transaction.open_table(EVENTS).map_err(table_error)?;
    let StoredAdministrationAuditRecordV1::Capability(transition) =
        read_audit_record(&audit, &commits, &events, marker.administration_sequence())?
    else {
        return Err(corrupt());
    };
    if transition.operation() != CapabilityAdministrationOperationV1::Bootstrap
        || transition.request_id() != capability.creation_request_id()
        || transition.timestamp() != capability.issued_at()
        || transition.target_capability_id() != capability.capability_id()
        || transition.resulting_revision().get() != 1
    {
        return Err(corrupt());
    }
    let started_sequence = marker
        .administration_sequence()
        .get()
        .checked_sub(1)
        .and_then(AdministrationSequence::new)
        .ok_or_else(corrupt)?;
    let StoredAdministrationAuditRecordV1::Service(started) =
        read_audit_record(&audit, &commits, &events, started_sequence)?
    else {
        return Err(corrupt());
    };
    let sequences = access.service_audit_sequences(started.request_id())?;
    let lifecycle_valid = matches!(
        service_lifecycle(
            &audit,
            &commits,
            &events,
            started.request_id(),
            &sequences,
        )?,
        Some(ServiceLifecycle::Started { record, .. }) if record == started
    );
    if started.request_id() != transition.request_id()
        || started.timestamp() != transition.timestamp()
        || started.operation() != ServiceOperationV1::CreateCapability
        || started.phase() != ServiceAuditPhaseV1::Started
        || started.principal().is_some()
        || transition.initiator().is_some()
        || started.approval_id() != transition.approval_id()
        || started.link()
            != (ServiceAuditLinkV1::ControlPlane {
                administration_sequence: marker.administration_sequence(),
            })
        || !started
            .targets()
            .as_slice()
            .contains(&ServiceAuditTargetV1::Capability(marker.capability_id()))
        || !lifecycle_valid
    {
        return Err(corrupt());
    }
    Ok(capability)
}

impl CapabilityBootstrapAdministrationRepository for RedbOperationalPorts {
    fn bootstrap_capability(
        &mut self,
        intent: &CapabilityBootstrapIntentV1,
    ) -> Result<CapabilityBootstrapResult, StorageError> {
        let access = self.begin_attributed_write(
            riffdb_storage_api::ChangelogAttributionV3::CapabilityBootstrap,
        )?;
        let transaction = access.transaction()?;
        let allocator = validate_administration_tail(&access)?;
        let database_id = read_database_id(transaction)?;
        if intent.requested().database_id() != database_id
            || !intent
                .start()
                .targets()
                .as_slice()
                .contains(&ServiceAuditTargetV1::Capability(intent.capability_id()))
        {
            access.abort()?;
            return Ok(CapabilityBootstrapResult::BootstrapConflict);
        }

        if let Some(marker) = read_bootstrap_marker(transaction)? {
            return bootstrap_replay(access, allocator, intent, marker);
        }

        let capabilities = transaction.open_table(CAPABILITIES).map_err(table_error)?;
        let capabilities_empty = table_is_empty(&capabilities)?;
        drop(capabilities);
        let lookups = transaction
            .open_table(CAPABILITY_TOKENS)
            .map_err(table_error)?;
        let lookups_empty = table_is_empty(&lookups)?;
        drop(lookups);
        let audit_empty = audit_holds_only_catalog_origin(&access)?;
        let commits = transaction.open_table(COMMITS).map_err(table_error)?;
        let commits_empty = table_is_empty(&commits)?;
        drop(commits);
        let active_empty = read_active_catalog_write(transaction)?.is_none();
        if !(capabilities_empty && lookups_empty && audit_empty && commits_empty && active_empty) {
            access.abort()?;
            return Ok(CapabilityBootstrapResult::BootstrapConflict);
        }

        let (assigned, next) = allocate_sequences(allocator, 2)?;
        let started_sequence = assigned[0];
        let transition_sequence = assigned[1];
        let started = StoredServiceAuditRecordV1::from_bootstrap_start(
            started_sequence,
            intent.start(),
            transition_sequence,
        )
        .map_err(|_| invariant())?;
        let capability = StoredCapabilityRecordV1::active(
            intent.capability_id(),
            intent.digests().current_write(),
            intent.requested().clone(),
            intent.issued_at(),
            intent.expires_at(),
            transition_sequence,
            intent.start().request_id(),
        )
        .map_err(|_| invariant())?;
        let capability_audit = StoredCapabilityAdministrationV1::new(
            transition_sequence,
            intent.start().request_id(),
            CapabilityAdministrationOperationV1::Bootstrap,
            intent.issued_at(),
            None,
            intent.capability_id(),
            NonZeroU64::MIN,
            intent.start().approval_id().cloned(),
            None,
        )
        .map_err(|_| invariant())?;
        let marker = CapabilityBootstrapMarkerV1::new(
            database_id,
            intent.capability_id(),
            transition_sequence,
        );
        let encoded_capability = encode_capability_record_v1(&capability)?;
        let encoded_lookup = encode_capability_token_lookup_v1(CapabilityTokenLookupV1::new(
            intent.capability_id(),
        ))?;
        let encoded_marker = encode_capability_bootstrap_marker_v1(marker)?;
        let started_audit = StoredAdministrationAuditRecordV1::Service(started);
        let capability_audit = StoredAdministrationAuditRecordV1::Capability(capability_audit);
        {
            let key = encode_capability_key(intent.capability_id());
            let mut table = transaction.open_table(CAPABILITIES).map_err(table_error)?;
            if table
                .insert(key.as_slice(), encoded_capability.as_bytes())
                .map_err(precommit_storage_error)?
                .is_some()
            {
                return Err(invariant());
            }
        }
        {
            let key = encode_capability_token_key(intent.digests().current_write());
            let mut table = transaction
                .open_table(CAPABILITY_TOKENS)
                .map_err(table_error)?;
            if table
                .insert(key.as_slice(), encoded_lookup.as_bytes())
                .map_err(precommit_storage_error)?
                .is_some()
            {
                return Err(invariant());
            }
        }
        {
            let mut table = transaction.open_table(META).map_err(table_error)?;
            if table
                .insert(META_CAPABILITY_BOOTSTRAP, encoded_marker.as_bytes())
                .map_err(precommit_storage_error)?
                .is_some()
            {
                return Err(invariant());
            }
        }
        append_audit_record_in_permitted_access(&access, &started_audit)?;
        append_audit_record_in_permitted_access(&access, &capability_audit)?;
        write_administration_allocator_in_permitted_access(&access, allocator, next)?;
        access.commit_for(RedbTestOperation::CapabilityBootstrap)?;
        Ok(CapabilityBootstrapResult::BootstrapCreated {
            capability_id: intent.capability_id(),
            revision: NonZeroU64::MIN,
            administration_sequence: transition_sequence,
            invocation_started_sequence: started_sequence,
        })
    }
}

fn bootstrap_replay(
    access: RedbWriteAccess,
    allocator: AdministrationSequenceAllocator,
    intent: &CapabilityBootstrapIntentV1,
    marker: CapabilityBootstrapMarkerV1,
) -> Result<CapabilityBootstrapResult, StorageError> {
    let transaction = access.transaction()?;
    let capability = validate_bootstrap_graph(&access, marker)?;
    let digest_matches =
        match resolve_capability_digests_write(transaction, intent.digests().candidates())? {
            CapabilityLookupResult::Found(record) => {
                record.capability_id() == marker.capability_id()
            }
            CapabilityLookupResult::NotFound | CapabilityLookupResult::MultipleMatches => false,
        };
    let audit = transaction.open_table(AUDIT).map_err(table_error)?;
    let sequences = access.service_audit_sequences(intent.start().request_id())?;
    let request_is_unused =
        service_lifecycle_in_write(&access, &audit, intent.start().request_id(), &sequences)?
            .is_none();
    drop(audit);
    if marker.capability_id() != intent.capability_id()
        || !capability.matches_requested(intent.requested())
        || !digest_matches
        || !request_is_unused
    {
        access.abort()?;
        return Ok(CapabilityBootstrapResult::BootstrapConflict);
    }

    let (assigned, next) = allocate_sequences(allocator, 1)?;
    let started_sequence = assigned[0];
    let started = StoredServiceAuditRecordV1::from_bootstrap_replay_start(
        started_sequence,
        intent.start(),
        marker.administration_sequence(),
    )
    .map_err(|_| corrupt())?;
    let started_audit = StoredAdministrationAuditRecordV1::Service(started);
    append_audit_record_in_permitted_access(&access, &started_audit)?;
    write_administration_allocator_in_permitted_access(&access, allocator, next)?;
    access.commit_for(RedbTestOperation::CapabilityBootstrap)?;
    Ok(CapabilityBootstrapResult::BootstrapReplayed {
        capability_id: capability.capability_id(),
        revision: capability.revision(),
        administration_sequence: marker.administration_sequence(),
        invocation_started_sequence: started_sequence,
    })
}

#[cfg(test)]
mod tests {
    mod fenced_runtime {
        include!("primary_fenced_runtime_tests.rs");
    }
    mod audit_generations {
        include!("service_audit_generation_tests.rs");
    }
    mod replication_writes {
        include!("replication_administration_write_tests.rs");
    }
    use std::num::{NonZeroU16, NonZeroU32};
    use std::path::PathBuf;

    use redb::ReadableDatabase;
    use riffdb_storage_api::{
        BootstrapDigestCandidatesV1, BootstrapServiceAuditStartV1,
        CapabilityCreateAwaitingDecision, CapabilityCreateCandidateTransaction, CapabilityGrantV1,
        CapabilityPermissionKindV1, CapabilityPermissionV1, CapabilityPermissionsV1,
        CapabilityRequestedRecordV1, CapabilityRevokeAwaitingDecision,
        CapabilityRevokeCandidateTransaction, DatabaseInitializationResult, PartitionScopeV1,
        RevocationReasonCodeV1, StorageScanLimit,
    };
    use riffdb_types::{
        ActorId, ActorKind, Audience, ContractBundleHash, DatabaseId, DigestKeyId, Environment,
        QueryModuleHash, QueryModuleName, QueryModuleVersion, ServiceAuditTargetsV1,
        ServiceIngressKindV1, TenantScope, Timestamp, hash_reactive_module, hash_reactive_source,
    };

    use super::*;
    use crate::store::RedbStore;

    /// Whole-directory scope: the database and every side file it grows
    /// (journal, checkpoint, spare, rewrite, …) live in one
    /// [`crate::test_path::ScopedDirectory`] removed on drop — pass, fail, or
    /// panic — so cleanup never depends on a hand-maintained file list.
    struct TestPath(
        PathBuf,
        // Held only so `Drop` removes the whole scope.
        #[expect(
            dead_code,
            reason = "RAII guard keeps scoped test directory alive until Drop"
        )]
        crate::test_path::ScopedDirectory,
    );

    impl TestPath {
        fn new(label: &str) -> Self {
            let scope = crate::test_path::ScopedDirectory::new(label);
            Self(scope.join("db.redb"), scope)
        }
    }

    fn uuid_bytes(seed: u8) -> [u8; 16] {
        let mut bytes = [seed; 16];
        bytes[6] = 0x70 | (seed & 0x0f);
        bytes[8] = 0x80 | (seed & 0x3f);
        bytes
    }

    pub(super) fn database_id() -> DatabaseId {
        DatabaseId::from_bytes(uuid_bytes(1)).expect("database ID")
    }

    fn capability_id(seed: u8) -> CapabilityId {
        CapabilityId::from_bytes(uuid_bytes(seed)).expect("capability ID")
    }

    fn request_id(seed: u8) -> RequestId {
        RequestId::from_bytes(uuid_bytes(seed)).expect("request ID")
    }

    fn digest(seed: u8) -> CapabilityTokenDigest {
        CapabilityTokenDigest::from_hmac_bytes(
            DigestKeyId::new(u32::from(seed)).expect("digest key ID"),
            [seed; 32],
        )
    }

    fn principal(capability_id: CapabilityId) -> AuditPrincipalV1 {
        AuditPrincipalV1::new(
            ActorId::new("operator").expect("actor ID"),
            ActorKind::Human,
            capability_id,
            NonZeroU64::MIN,
        )
    }

    fn requested_record(database_id: DatabaseId, actor: &str) -> CapabilityRequestedRecordV1 {
        let permissions = CapabilityPermissionsV1::new(vec![
            CapabilityPermissionV1::unparameterized(
                CapabilityPermissionKindV1::AdministerCapabilities,
            )
            .expect("permission"),
        ])
        .expect("permissions");
        let grant = CapabilityGrantV1::new(
            TenantScope::Global,
            PartitionScopeV1::All,
            permissions,
            Vec::new(),
            NonZeroU16::MIN,
            Vec::new(),
        )
        .expect("grant");
        CapabilityRequestedRecordV1::new(
            database_id,
            Environment::new("test").expect("environment"),
            ActorId::new(actor).expect("actor"),
            ActorKind::Human,
            NonZeroU32::new(60).expect("duration"),
            vec![Audience::new("riffdb-test").expect("audience")],
            grant,
        )
        .expect("requested record")
    }

    fn initialized_ports(label: &str) -> (TestPath, RedbOperationalPorts) {
        let path = TestPath::new(label);
        let mut store = RedbStore::open(&path.0).expect("open test database");
        assert_eq!(
            store
                .initialize_database(database_id())
                .expect("initialize test database"),
            DatabaseInitializationResult::Installed(database_id())
        );
        let dormant = crate::store::RedbDormantPorts {
            shared: store.shared,
        };
        let ports = dormant
            .into_operational_after_catalog_validation()
            .expect("activate test ports");
        (path, ports)
    }

    fn bundle(lineage: &str, version: u64, hash: u8) -> StoredContractBundleV1 {
        StoredContractBundleV1::new(
            ContractLineage::new(lineage).expect("lineage"),
            ContractVersion::new(version).expect("version"),
            ContractBundleHash::from_bytes([hash; 32]),
            vec![hash],
        )
        .expect("bundle")
    }

    fn catalog_intent(
        expected: Option<ContractVersion>,
        bundle: StoredContractBundleV1,
        request: u8,
    ) -> CatalogActivationIntentV1 {
        CatalogActivationIntentV1::new(
            expected,
            bundle,
            request_id(request),
            principal(capability_id(2)),
            Timestamp::new(i64::from(request), 0).expect("timestamp"),
            None,
        )
    }

    fn query_module(
        contract: &StoredContractBundleV1,
        version: u64,
        hash: u8,
    ) -> StoredQueryModuleV1 {
        StoredQueryModuleV1::new(
            QueryModuleName::new("ticketdesk").expect("module name"),
            QueryModuleVersion::new(version).expect("module version"),
            QueryModuleHash::from_bytes([hash; 32]),
            contract.lineage().clone(),
            contract.contract_version(),
            contract.bundle_hash(),
            vec![hash, 1, 2, 3],
        )
        .expect("stored module")
    }

    fn query_module_intent(
        expectation: QueryModuleActiveExpectationV1,
        module: StoredQueryModuleV1,
        request: u8,
    ) -> QueryModuleActivationIntentV1 {
        QueryModuleActivationIntentV1::new(
            expectation,
            module,
            request_id(request),
            principal(capability_id(2)),
            Timestamp::new(i64::from(request), 0).expect("timestamp"),
            None,
        )
    }

    fn reactive_module(
        contract: &StoredContractBundleV1,
        source: &[u8],
        artifact: &[u8],
    ) -> StoredReactiveModuleV1 {
        StoredReactiveModuleV1::new(
            "streamdesk".to_owned(),
            1,
            hash_reactive_module(artifact),
            contract.lineage().clone(),
            contract.contract_version(),
            contract.bundle_hash(),
            hash_reactive_source(source),
            Vec::new(),
            source.to_vec(),
            artifact.to_vec(),
        )
        .expect("stored reactive module")
    }

    fn reactive_intent(
        module: StoredReactiveModuleV1,
        request: u8,
    ) -> ReactiveModulePublicationIntentV1 {
        ReactiveModulePublicationIntentV1::new(
            module,
            request_id(request),
            principal(capability_id(2)),
            Timestamp::new(i64::from(request), 0).expect("timestamp"),
            None,
        )
    }

    /// Publishes one reactive module against a freshly activated contract and
    /// returns the ports, the module, and the publication's own sequence.
    fn published_reactive_module(
        label: &str,
    ) -> (
        TestPath,
        RedbOperationalPorts,
        StoredReactiveModuleV1,
        AdministrationSequence,
    ) {
        let (path, mut ports) = initialized_ports(label);
        let contract = bundle("reactive-hygiene", 1, 0x51);
        assert!(matches!(
            ports
                .activate_catalog(&catalog_intent(None, contract.clone(), 70))
                .expect("activate the contract the module compiles against"),
            CatalogActivationResult::Activated { .. }
        ));
        let module = reactive_module(&contract, b"republish source", b"republish artifact");
        let publication = ports
            .publish_reactive_module(&reactive_intent(module.clone(), 71))
            .expect("publish the immutable module");
        let ReactiveModulePublicationResult::Published {
            administration_sequence,
            ..
        } = publication
        else {
            panic!("a first publication must publish, got {publication:?}");
        };
        (path, ports, module, administration_sequence)
    }

    fn bootstrap_intent(
        request: u8,
        capability_id: CapabilityId,
        token_digest: CapabilityTokenDigest,
        issued_seconds: i64,
    ) -> CapabilityBootstrapIntentV1 {
        let issued_at = Timestamp::new(issued_seconds, 0).expect("issued at");
        let start = BootstrapServiceAuditStartV1::new(
            request_id(request),
            issued_at,
            ServiceIngressKindV1::Grpc,
            ServiceAuditTargetsV1::new([ServiceAuditTargetV1::Capability(capability_id)])
                .expect("targets"),
            None,
        )
        .expect("bootstrap start");
        CapabilityBootstrapIntentV1::new(
            capability_id,
            requested_record(database_id(), "operator"),
            BootstrapDigestCandidatesV1::new(vec![token_digest], token_digest)
                .expect("digest candidates"),
            issued_at,
            Timestamp::new(issued_seconds + 60, 0).expect("expiry"),
            start,
        )
        .expect("bootstrap intent")
    }

    fn audit_count(ports: &RedbOperationalPorts) -> usize {
        let scan = ports
            .scan_administration_audit(AdministrationAuditScanRequest::new(
                None,
                StorageScanLimit::new(64).expect("scan limit"),
            ))
            .expect("scan audit");
        let AdministrationAuditScan::ExactEnd { records } = scan else {
            panic!("small test stream must reach exact end");
        };
        assert!(
            records
                .iter()
                .all(|item| item.encoded_content_charge().get() > 0)
        );
        records.len() - catalog_fact_count(&records)
    }

    /// Catalog facts a store's creation recipe wrote before any principal's
    /// act: the Fresh V3 origin at administration sequence 1, none on V2.
    fn catalog_fact_count(records: &[EncodedPageItem<StoredAdministrationAuditRecordV1>]) -> usize {
        records
            .iter()
            .filter(|item| {
                matches!(
                    item.value(),
                    StoredAdministrationAuditRecordV1::NativeCatalogTransition(_)
                        | StoredAdministrationAuditRecordV1::SourceInheritance(_)
                )
            })
            .count()
    }

    /// The administration sequence of a store's `n`th principal record, after
    /// the catalog origin its creation recipe wrote at sequence 1, if any.
    fn principal_sequence(ports: &RedbOperationalPorts, n: u64) -> u64 {
        let scan = ports
            .scan_administration_audit(AdministrationAuditScanRequest::new(
                None,
                StorageScanLimit::new(1).expect("scan limit"),
            ))
            .expect("scan audit");
        let (AdministrationAuditScan::ExactEnd { records }
        | AdministrationAuditScan::Page { records, .. }) = scan;
        n + u64::try_from(catalog_fact_count(&records)).expect("fact count")
    }

    pub(super) fn denied_audit(request: u8) -> ServiceAuditAppendIntentV1 {
        ServiceAuditAppendIntentV1::new(
            request_id(request),
            Timestamp::new(i64::from(request), 0).expect("timestamp"),
            ServiceOperationV1::GetHealth,
            ServiceAuditPhaseV1::Denied,
            principal(capability_id(2)),
            ServiceIngressKindV1::Grpc,
            ServiceAuditTargetsV1::empty(),
            None,
            ServiceAuditLinkV1::None,
        )
        .expect("audit intent")
    }

    #[test]
    // req: REP-003, REC-001, STO-012
    fn hardened_service_audit_materializes_one_receipt_in_its_existing_transaction() {
        let path = TestPath::new("v3-hardened-service-audit-receipt");
        let mut store =
            RedbStore::open_with_commit_profile(&path.0, crate::store::RedbCommitProfile::Hardened)
                .unwrap();
        let anchor = store.initialize_fresh_v3_fixture(database_id()).unwrap();
        let mut ports = crate::store::RedbDormantPorts {
            shared: store.shared,
        }
        .into_operational_after_catalog_validation()
        .unwrap();
        let epoch = ports.shared.durable_commit_epoch();
        let result = ports
            .submit_service_audit_group(&[denied_audit(80), denied_audit(81)])
            .unwrap();
        assert_eq!(ports.shared.durable_commit_epoch(), epoch + 1);
        let riffdb_storage_api::ServiceAuditGroupAppend::Complete(results) = result else {
            panic!("hardened submission must complete in its direct transaction");
        };
        assert_eq!(results.len(), 2);
        assert_eq!(audit_count(&ports), 2);
        let root = ports.shared.database.begin_read().unwrap();
        let history = root
            .open_table(crate::changelog_v3_activation::HISTORY)
            .unwrap();
        let row = history.get(2u64.to_be_bytes().as_slice()).unwrap();
        assert!(
            row.is_some(),
            "the existing direct commit must materialize its V3 receipt"
        );
        let receipt =
            riffdb_storage_api::AuthoritativeTransactionV3::decode(row.unwrap().value()).unwrap();
        assert_eq!(
            receipt.attribution(),
            riffdb_storage_api::ChangelogAttributionV3::DirectApplicationOrServiceAuditGroup
        );
        assert_eq!(
            receipt.binding().predecessor,
            Some(anchor.tail().sequence())
        );
        assert_eq!(
            receipt
                .binding()
                .covered_frontier
                .administration()
                .unwrap()
                .get(),
            3
        );
        assert!(!receipt.mutations().is_empty());
        let exact = receipt.encode().unwrap();
        for mutation in receipt.mutations() {
            let actual = if let Some(key) = mutation.namespace().metadata_key() {
                root.open_table(META)
                    .unwrap()
                    .get(key)
                    .unwrap()
                    .unwrap()
                    .value()
                    .to_vec()
            } else {
                let definition: redb::TableDefinition<&[u8], &[u8]> =
                    redb::TableDefinition::new(mutation.namespace().table());
                root.open_table(definition)
                    .unwrap()
                    .get(mutation.key())
                    .unwrap()
                    .unwrap()
                    .value()
                    .to_vec()
            };
            assert_eq!(mutation.value(), Some(actual.as_slice()));
        }
        let duplicate = ports
            .append_service_audit_group(&[denied_audit(80)])
            .unwrap();
        assert!(matches!(
            duplicate.as_slice(),
            [ServiceAuditAppendResult::PhaseConflict]
        ));
        assert_eq!(ports.shared.durable_commit_epoch(), epoch + 1);
        let latest = ports.shared.database.begin_read().unwrap();
        let latest_history = crate::changelog_v3_roots::validate_retained_history(&latest)
            .unwrap()
            .unwrap();
        assert_eq!(latest_history.tail().sequence().get(), 2);
        assert_eq!(
            latest
                .open_table(crate::changelog_v3_activation::HISTORY)
                .unwrap()
                .get(2u64.to_be_bytes().as_slice())
                .unwrap()
                .unwrap()
                .value(),
            exact
        );
    }

    #[test]
    // req: REP-003, REC-001, STO-012
    fn direct_capture_abort_restores_drained_journal_source_before_exact_retry() {
        let path = TestPath::new("v3-direct-abort-drained-source");
        let mut store = RedbStore::open(&path.0).unwrap();
        let anchor = store.initialize_fresh_v3_fixture(database_id()).unwrap();
        let mut ports = crate::store::RedbDormantPorts {
            shared: store.shared,
        }
        .into_operational_after_catalog_validation()
        .unwrap();
        let riffdb_storage_api::ServiceAuditGroupAppend::Submitted(fence) = ports
            .submit_service_audit_group(&[denied_audit(80)])
            .unwrap()
        else {
            panic!("standard submission must remain journal sourced");
        };
        fence.wait().unwrap();
        let pinned = ports.begin_composite_read().unwrap();
        let mut cursor =
            crate::changelog_v3_cursor::open(&pinned, anchor.lineage(), anchor.tail()).unwrap();
        let original = cursor.next_receipt().unwrap().unwrap().encode().unwrap();
        let epoch = ports.shared.durable_commit_epoch();
        let access = ports
            .begin_attributed_write(
                riffdb_storage_api::ChangelogAttributionV3::CatalogAdministration,
            )
            .unwrap();
        {
            // Physical capture refusal, not a valid application command: stage
            // one candidate row, then poison capture with an unknown namespace.
            access
                .transaction()
                .unwrap()
                .open_table(crate::layout::ENTITIES)
                .unwrap()
                .insert(b"abort-candidate".as_slice(), b"must-not-commit".as_slice())
                .unwrap();
            assert!(
                access
                    .transaction()
                    .unwrap()
                    .open_table(META)
                    .unwrap()
                    .insert("unknown-v3-control", b"refuse".as_slice())
                    .is_err()
            );
        }
        assert_eq!(
            access.commit().unwrap_err().kind(),
            StorageErrorKind::CorruptData
        );
        assert_eq!(ports.shared.durable_commit_epoch(), epoch);
        {
            let root = ports.shared.database.begin_read().unwrap();
            assert_eq!(
                root.open_table(crate::changelog_v3_activation::HISTORY)
                    .unwrap()
                    .len()
                    .unwrap(),
                1
            );
            // Only the catalog origin's audit row.
            assert_eq!(root.open_table(AUDIT).unwrap().len().unwrap(), 1);
            assert!(
                root.open_table(crate::layout::ENTITIES)
                    .unwrap()
                    .get(b"abort-candidate".as_slice())
                    .unwrap()
                    .is_none()
            );
        }
        assert_eq!(audit_count(&ports), 1);
        ports
            .append_service_audit_group(&[denied_audit(81)])
            .unwrap();
        assert_eq!(ports.shared.durable_commit_epoch(), epoch + 1);
        assert_eq!(audit_count(&ports), 2);
        let root = ports.shared.database.begin_read().unwrap();
        let history = crate::changelog_v3_roots::validate_retained_history(&root)
            .unwrap()
            .unwrap();
        assert_eq!(history.tail().sequence().get(), 3);
        let rows = root
            .open_table(crate::changelog_v3_activation::HISTORY)
            .unwrap();
        // The drained receipt is a history stub resolving to the original.
        assert_eq!(
            crate::history_stub::resolve_history_value(
                rows.get(2u64.to_be_bytes().as_slice())
                    .unwrap()
                    .unwrap()
                    .value()
            )
            .unwrap()
            .as_ref(),
            original.as_slice()
        );
        let direct = riffdb_storage_api::AuthoritativeTransactionV3::decode(
            rows.get(3u64.to_be_bytes().as_slice())
                .unwrap()
                .unwrap()
                .value(),
        )
        .unwrap();
        assert_eq!(
            direct.attribution(),
            riffdb_storage_api::ChangelogAttributionV3::DirectApplicationOrServiceAuditGroup
        );
        assert_eq!(
            direct
                .binding()
                .predecessor_frontier
                .administration()
                .unwrap()
                .get(),
            2
        );
        assert_eq!(
            direct
                .binding()
                .covered_frontier
                .administration()
                .unwrap()
                .get(),
            3
        );
        assert!(cursor.next_receipt().unwrap().is_none());
    }

    #[test]
    // req: REP-003, REC-001, STO-012
    fn real_direct_service_audit_process_child() {
        let Some(path) = std::env::var_os("RIFFDB_V3_REAL_DIRECT_PATH") else {
            return;
        };
        let mut store =
            RedbStore::open_with_commit_profile(path, crate::store::RedbCommitProfile::Hardened)
                .unwrap();
        store.initialize_fresh_v3_fixture(database_id()).unwrap();
        let mut ports = crate::store::RedbDormantPorts {
            shared: store.shared,
        }
        .into_operational_after_catalog_validation()
        .unwrap();
        ports
            .append_service_audit_group(&[denied_audit(80), denied_audit(81)])
            .unwrap();
        panic!("the requested direct commit crash edge was not reached");
    }

    #[test]
    // req: REP-003, REC-001, STO-012
    fn real_direct_service_audit_process_crashes_preserve_atomic_rows_and_receipt() {
        for edge in ["mutations", "receipt", "roots", "committed"] {
            let scope = crate::test_path::ScopedDirectory::new("v3-real-direct-crash");
            let path = scope.join("db.redb");
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "administration::tests::real_direct_service_audit_process_child",
                    "--nocapture",
                ])
                .env("RIFFDB_V3_REAL_DIRECT_PATH", &path)
                .env("RIFFDB_V3_DIRECT_EDGE", edge)
                .status()
                .unwrap();
            assert_eq!(status.code(), Some(93), "edge {edge}");
            let mut prior = None;
            for _ in 0..2 {
                let database = redb::Database::open(&path).unwrap();
                let root = database.begin_read().unwrap();
                let history = crate::changelog_v3_roots::validate_retained_history(&root)
                    .unwrap()
                    .unwrap();
                let committed = edge == "committed";
                assert_eq!(
                    history.tail().sequence().get(),
                    if committed { 2 } else { 1 }
                );
                assert_eq!(
                    root.open_table(AUDIT).unwrap().len().unwrap(),
                    // The catalog origin holds one audit row.
                    if committed { 3 } else { 1 }
                );
                let receipts = root
                    .open_table(crate::changelog_v3_activation::HISTORY)
                    .unwrap();
                let observed = receipts
                    .get(2u64.to_be_bytes().as_slice())
                    .unwrap()
                    .map(|row| row.value().to_vec());
                assert_eq!(observed.is_some(), committed);
                if let Some(bytes) = &observed {
                    let receipt =
                        riffdb_storage_api::AuthoritativeTransactionV3::decode(bytes).unwrap();
                    assert_eq!(receipt.attribution(), riffdb_storage_api::ChangelogAttributionV3::DirectApplicationOrServiceAuditGroup);
                    assert_eq!(
                        receipt
                            .binding()
                            .covered_frontier
                            .administration()
                            .unwrap()
                            .get(),
                        3
                    );
                }
                if let Some(prior) = &prior {
                    assert_eq!(&observed, prior);
                }
                prior = Some(observed);
            }
        }
    }

    #[test]
    // req: REP-003, REC-001, STO-012
    fn submitted_service_audit_allocates_one_v3_source_before_publication() {
        let path = TestPath::new("v3-real-service-audit-source");
        let mut store = RedbStore::open(&path.0).unwrap();
        let history = store.initialize_fresh_v3_fixture(database_id()).unwrap();
        let mut ports = crate::store::RedbDormantPorts {
            shared: store.shared,
        }
        .into_operational_after_catalog_validation()
        .unwrap();
        for request in 30..33 {
            let result = ports
                .submit_service_audit_group(&[denied_audit(request)])
                .unwrap();
            let riffdb_storage_api::ServiceAuditGroupAppend::Submitted(fence) = result else {
                panic!("standard audit must use the journal fence");
            };
            assert_eq!(fence.wait().unwrap().len(), 1);
        }
        let duplicate = ports
            .submit_service_audit_group(&[denied_audit(30)])
            .unwrap();
        let riffdb_storage_api::ServiceAuditGroupAppend::Complete(duplicate) = duplicate else {
            panic!("a phase conflict must not allocate another source");
        };
        assert!(matches!(
            duplicate.as_slice(),
            [ServiceAuditAppendResult::PhaseConflict]
        ));
        let mut sources = Vec::new();
        crate::journal::scan_journal(
            &crate::journal::journal_path(&path.0),
            database_id(),
            |frame| {
                assert!(crate::changelog_v3_journal::has_receipt_source(frame));
                sources.push(frame.clone());
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(sources.len(), 3);
        let mut expected_history = history;
        let mut expected_receipts = Vec::new();
        for source in &sources {
            let allocations: Vec<_> = source
                .mutations()
                .iter()
                .filter(|m| {
                    m.key()
                        == riffdb_storage_api::AuthoritativeNamespaceV1::NextChangelogTransaction
                            .metadata_key()
                            .unwrap()
                            .as_bytes()
                })
                .collect();
            assert_eq!(allocations.len(), 1);
            let sequence =
                crate::changelog_v3::journal_allocator_assignment(allocations[0]).unwrap();
            assert_eq!(
                sequence,
                expected_history
                    .expected_allocator()
                    .allocate_one()
                    .unwrap()
                    .0
            );
            let receipt = crate::changelog_v3::receipt_from_journal(
                source,
                riffdb_storage_api::AuthoritativeTransactionBindingV3 {
                    database_id: database_id(),
                    history_incarnation: 1,
                    predecessor: Some(expected_history.tail().sequence()),
                    sequence,
                    predecessor_frontier: expected_history.tail().frontier(),
                    covered_frontier: riffdb_types::DualFrontier::new(
                        source.covered_sequence(),
                        source.covered_administration_sequence(),
                    ),
                    prior_history_hash: expected_history.tail().history_hash(),
                },
            )
            .unwrap();
            assert_eq!(
                receipt.attribution(),
                riffdb_storage_api::ChangelogAttributionV3::JournaledServiceAudit
            );
            expected_history = expected_history.advance(&receipt).unwrap();
            expected_receipts.push(receipt);
        }
        // The source is durable, while its redb checkpoint is still the anchor.
        assert_eq!(
            crate::changelog_v3_roots::read_checkpoint_roots(
                &ports.shared.database.begin_read().unwrap()
            )
            .unwrap(),
            Some(history)
        );
        assert_eq!(audit_count(&ports), 3);
        drop(ports);
        let database = redb::Database::open(&path.0).unwrap();
        // Recovery writes history stubs; resolve them as an open store would.
        let _resolver = crate::history_stub::HistoryResolver::register(
            database_id(),
            &path.0,
            std::sync::Arc::new(crate::media::RealJournalMedia),
        );
        for _ in 0..2 {
            crate::journal::recover_journal(&database, &path.0, database_id()).unwrap();
            let pin = database.begin_read().unwrap();
            assert_eq!(
                crate::changelog_v3_roots::validate_retained_history(&pin).unwrap(),
                Some(expected_history)
            );
            for (source, expected) in sources.iter().zip(&expected_receipts) {
                let materialized =
                    crate::changelog_v3_journal::verify_materialized_frame(&pin, source).unwrap();
                assert_eq!(materialized.encode().unwrap(), expected.encode().unwrap());
            }
        }
    }

    #[test]
    // req: REP-003, REC-001, STO-012
    fn submitted_service_audit_refuses_partial_malformed_and_unknown_v3_metadata() {
        use riffdb_storage_api::AuthoritativeNamespaceV1 as N;
        for fault in 0..3 {
            let path = TestPath::new("v3-service-audit-metadata-refusal");
            let mut store = RedbStore::open(&path.0).unwrap();
            store.initialize_fresh_v3_fixture(database_id()).unwrap();
            let mut ports = crate::store::RedbDormantPorts {
                shared: store.shared,
            }
            .into_operational_after_catalog_validation()
            .unwrap();
            // Corruption after a valid handoff must still refuse audit admission.
            let transaction = ports.shared.database.begin_write().unwrap();
            {
                let mut meta = transaction.open_table(crate::layout::META).unwrap();
                match fault {
                    0 => {
                        meta.remove(N::LeadershipEpoch.metadata_key().unwrap())
                            .unwrap();
                    }
                    1 => {
                        meta.insert(
                            N::NextChangelogTransaction.metadata_key().unwrap(),
                            b"malformed".as_slice(),
                        )
                        .unwrap();
                    }
                    _ => {
                        meta.insert("unknown_v3_control", b"unknown".as_slice())
                            .unwrap();
                    }
                }
            }
            ports.shared.commit_durable(transaction).unwrap();
            assert!(
                ports
                    .submit_service_audit_group(&[denied_audit(30)])
                    .is_err()
            );
            assert!(
                crate::journal::scan_journal(
                    &crate::journal::journal_path(&path.0),
                    database_id(),
                    |_| {
                        panic!("refused metadata cannot publish a source");
                    }
                )
                .unwrap()
                .is_none()
            );
            let pin = ports.shared.database.begin_read().unwrap();
            // Only the catalog origin's audit row.
            assert_eq!(
                pin.open_table(crate::layout::AUDIT).unwrap().len().unwrap(),
                1
            );
            assert_eq!(
                pin.open_table(crate::changelog_v3_activation::HISTORY)
                    .unwrap()
                    .len()
                    .unwrap(),
                1
            );
        }
    }

    #[test]
    // req: REP-003, REC-001, PERF-007
    fn published_v3_cursor_keeps_its_exact_service_audit_prefix_after_later_publication() {
        #[derive(Debug)]
        struct Observer(
            std::sync::mpsc::SyncSender<riffdb_storage_api::PublishedFrontierAdvancement>,
        );
        impl riffdb_storage_api::ChangelogPublicationPort for Observer {
            fn observe_published_advancement(
                &self,
                advancement: riffdb_storage_api::PublishedFrontierAdvancement,
            ) {
                let _ = self.0.try_send(advancement);
            }
        }
        let path = TestPath::new("v3-published-cursor");
        let (sender, receiver) = std::sync::mpsc::sync_channel(4);
        let mut store = RedbStore::open_with_changelog_publication_port(
            &path.0,
            crate::store::RedbCommitProfile::Standard,
            std::sync::Arc::new(Observer(sender)),
        )
        .unwrap();
        let anchor = store.initialize_fresh_v3_fixture(database_id()).unwrap();
        let lineage = anchor.lineage();
        let mut ports = crate::store::RedbDormantPorts {
            shared: store.shared,
        }
        .into_operational_after_catalog_validation()
        .unwrap();
        let mut pins = Vec::new();
        for request in 90..92 {
            let riffdb_storage_api::ServiceAuditGroupAppend::Submitted(fence) = ports
                .submit_service_audit_group(&[denied_audit(request)])
                .unwrap()
            else {
                panic!("expected journal admission");
            };
            fence.wait().unwrap();
            pins.push(receiver.try_recv().unwrap());
        }
        let mut old = pins[0]
            .snapshot()
            .changelog_receipts_v3(lineage, anchor.tail())
            .unwrap();
        assert_eq!(old.history().tail().sequence().get(), 2);
        let first = old.next_receipt().unwrap().unwrap();
        assert_eq!(first.binding().sequence.get(), 2);
        assert_eq!(
            first.attribution(),
            riffdb_storage_api::ChangelogAttributionV3::JournaledServiceAudit
        );
        assert!(old.next_receipt().unwrap().is_none());
        assert!(old.next_receipt().unwrap().is_none());
        let mut latest = pins[1]
            .snapshot()
            .changelog_receipts_v3(lineage, anchor.tail())
            .unwrap();
        assert_eq!(latest.history().tail().sequence().get(), 3);
        assert_eq!(
            latest.next_receipt().unwrap().unwrap().encode().unwrap(),
            first.encode().unwrap()
        );
        assert_eq!(
            latest
                .next_receipt()
                .unwrap()
                .unwrap()
                .binding()
                .sequence
                .get(),
            3
        );
        assert!(latest.next_receipt().unwrap().is_none());
        use riffdb_storage_api::{
            ChangelogCursorErrorV3 as CursorError, ChangelogHistoryPointV3, ChangelogLineageV3,
            LeadershipEpochV1,
        };
        let foreign = ChangelogLineageV3::new_with_catalog(
            database_id(),
            2,
            LeadershipEpochV1::initial(),
            riffdb_storage_api::AuthoritativeStateCatalogV3.digest(),
        )
        .unwrap();
        assert!(matches!(
            pins[0]
                .snapshot()
                .changelog_receipts_v3(foreign, anchor.tail()),
            Err(CursorError::ForeignLineage)
        ));
        let stale = ChangelogLineageV3::new_with_catalog(
            database_id(),
            1,
            LeadershipEpochV1::new(2).unwrap(),
            riffdb_storage_api::AuthoritativeStateCatalogV3.digest(),
        )
        .unwrap();
        assert!(matches!(
            pins[0]
                .snapshot()
                .changelog_receipts_v3(stale, anchor.tail()),
            Err(CursorError::StaleEpoch)
        ));
        let substitute = ChangelogHistoryPointV3::new(
            anchor.tail().sequence(),
            [0x97; 32],
            anchor.tail().frontier(),
        );
        assert!(matches!(
            pins[0]
                .snapshot()
                .changelog_receipts_v3(lineage, substitute),
            Err(CursorError::InvalidPosition)
        ));
        assert!(matches!(
            pins[0]
                .snapshot()
                .changelog_receipts_v3(lineage, latest.history().tail()),
            Err(CursorError::InvalidPosition)
        ));
        // Drain using the existing direct-write barrier, then publish a newer
        // source. The new pin reads a materialized prefix plus its own suffix.
        ports
            .begin_attributed_write(
                riffdb_storage_api::ChangelogAttributionV3::CatalogAdministration,
            )
            .unwrap()
            .commit()
            .unwrap();
        let riffdb_storage_api::ServiceAuditGroupAppend::Submitted(fence) = ports
            .submit_service_audit_group(&[denied_audit(92)])
            .unwrap()
        else {
            panic!("expected journal admission after checkpoint");
        };
        fence.wait().unwrap();
        let after_checkpoint = receiver.try_recv().unwrap();
        let mut combined = after_checkpoint
            .snapshot()
            .changelog_receipts_v3(lineage, anchor.tail())
            .unwrap();
        assert_eq!(combined.history().tail().sequence().get(), 4);
        assert_eq!(
            combined.next_receipt().unwrap().unwrap().encode().unwrap(),
            first.encode().unwrap()
        );
        assert_eq!(
            combined
                .next_receipt()
                .unwrap()
                .unwrap()
                .binding()
                .sequence
                .get(),
            3
        );
        assert_eq!(
            combined
                .next_receipt()
                .unwrap()
                .unwrap()
                .binding()
                .sequence
                .get(),
            4
        );
        assert!(combined.next_receipt().unwrap().is_none());
        // A held writer lease cannot block an already published cursor.
        let _write = ports
            .begin_attributed_write(
                riffdb_storage_api::ChangelogAttributionV3::CatalogAdministration,
            )
            .unwrap();
        let mut independent = pins[0]
            .snapshot()
            .changelog_receipts_v3(lineage, anchor.tail())
            .unwrap();
        assert_eq!(
            independent
                .next_receipt()
                .unwrap()
                .unwrap()
                .binding()
                .sequence
                .get(),
            2
        );
    }

    fn command_audit(
        request: u16,
        phase: ServiceAuditPhaseV1,
        seconds: i64,
    ) -> ServiceAuditAppendIntentV1 {
        let seed = u8::try_from(request % 256).expect("bounded request seed");
        let mut request_bytes = uuid_bytes(seed);
        request_bytes[..2].copy_from_slice(&request.to_be_bytes());
        ServiceAuditAppendIntentV1::new(
            RequestId::from_bytes(request_bytes).expect("request ID"),
            Timestamp::new(seconds, 0).expect("timestamp"),
            ServiceOperationV1::ExecuteCommand,
            phase,
            principal(capability_id(2)),
            ServiceIngressKindV1::Grpc,
            ServiceAuditTargetsV1::empty(),
            None,
            ServiceAuditLinkV1::None,
        )
        .expect("command audit intent")
    }

    #[test]
    fn service_audit_group_assigns_fifo_sequences_in_one_transition() {
        let (_path, mut ports) = initialized_ports("audit-group");
        let intents = [denied_audit(10), denied_audit(11), denied_audit(12)];

        let results = ports
            .append_service_audit_group(&intents)
            .expect("append audit group");

        let sequences = results
            .into_iter()
            .zip(&intents)
            .map(|(result, intent)| match result {
                ServiceAuditAppendResult::Appended(record) => {
                    assert_eq!(record.request_id(), intent.request_id());
                    record.administration_sequence().get()
                }
                ServiceAuditAppendResult::PhaseConflict
                | ServiceAuditAppendResult::MatchingStart => panic!("fresh request must append"),
            })
            .collect::<Vec<_>>();
        let first = principal_sequence(&ports, 1);
        assert_eq!(sequences, vec![first, first + 1, first + 2]);
        assert_eq!(audit_count(&ports), 3);
    }

    #[test]
    fn deferred_service_audit_group_is_invisible_until_fenced_and_reopens_exactly() {
        let (path, mut ports) = initialized_ports("deferred-audit-group");
        let intents = [denied_audit(20), denied_audit(21)];
        let submitted = ports
            .submit_service_audit_group(&intents)
            .expect("submit deferred audit group");
        let riffdb_storage_api::ServiceAuditGroupAppend::Submitted(fence) = submitted else {
            panic!("standard redb must submit a journal fence");
        };
        assert_eq!(audit_count(&ports), 0, "unfenced roots remain private");
        let results = fence.wait().expect("fence audit group");
        assert_eq!(results.len(), intents.len());
        assert!(
            results
                .iter()
                .all(|result| { matches!(result, ServiceAuditAppendResult::Appended(_)) })
        );
        assert_eq!(audit_count(&ports), 2);
        drop(ports);

        let store = RedbStore::open(&path.0).expect("recover journal suffix");
        let dormant = crate::store::RedbDormantPorts {
            shared: store.shared,
        };
        let reopened = dormant
            .into_operational_after_catalog_validation()
            .expect("activate recovered ports");
        assert_eq!(audit_count(&reopened), 2);
    }

    #[test]
    fn later_durable_audit_fence_cannot_publish_before_its_predecessor() {
        let (_path, mut ports) = initialized_ports("deferred-audit-publication-order");
        let first = ports
            .submit_service_audit_group(&[denied_audit(30)])
            .expect("submit first deferred audit group");
        let second = ports
            .submit_service_audit_group(&[denied_audit(31)])
            .expect("submit second deferred audit group");
        let riffdb_storage_api::ServiceAuditGroupAppend::Submitted(first) = first else {
            panic!("standard redb must submit the first journal fence");
        };
        let riffdb_storage_api::ServiceAuditGroupAppend::Submitted(second) = second else {
            panic!("standard redb must submit the second journal fence");
        };

        // Both frames may share one durability flush, and independent
        // coordinators are allowed to observe the later receipt first. The
        // storage publication boundary must retain journal order rather than
        // fencing the database because its caller happened to wake first.
        let second_results = second
            .wait()
            .expect("later durable fence must preserve predecessor publication order");
        let first_results = first.wait().expect("first durable fence publishes");

        assert_eq!(first_results.len(), 1);
        assert_eq!(second_results.len(), 1);
        assert_eq!(audit_count(&ports), 2);
    }

    #[test]
    fn staged_audit_group_uses_exactly_one_begin_read_for_sequence_lookup() {
        let path = TestPath::new("audit-group-one-begin-read");
        let controller = crate::hooks::RedbTestController::count_audit_sequence_begin_reads();
        let mut store = RedbStore::open_with_test_controller(&path.0, controller.clone())
            .expect("open controlled database");
        store
            .initialize_database(database_id())
            .expect("initialize");
        let dormant = crate::store::RedbDormantPorts {
            shared: store.shared,
        };
        let ports = dormant
            .into_operational_after_catalog_validation()
            .expect("activate");
        let intents = [
            command_audit(1, ServiceAuditPhaseV1::Started, 1),
            command_audit(1, ServiceAuditPhaseV1::Failed, 2),
            command_audit(2, ServiceAuditPhaseV1::Started, 3),
            command_audit(2, ServiceAuditPhaseV1::Failed, 4),
            command_audit(3, ServiceAuditPhaseV1::Started, 5),
            command_audit(3, ServiceAuditPhaseV1::Failed, 6),
        ];
        let before = controller.audit_sequence_begin_reads();
        let access = ports.begin_write().expect("begin write");
        let records =
            stage_service_audit_group_in_write(&access, &intents).expect("stage fused group");
        assert_eq!(records.len(), 6);
        assert_eq!(
            controller
                .audit_sequence_begin_reads()
                .saturating_sub(before),
            1,
            "grouped sequence lookup must open exactly one read snapshot"
        );
        access.abort().expect("abort uncommitted staging");
    }

    #[test]
    fn service_audit_group_uses_exactly_one_begin_read_for_sequence_lookup() {
        let path = TestPath::new("audit-group-append-one-begin-read");
        let controller = crate::hooks::RedbTestController::count_audit_sequence_begin_reads();
        let mut store = RedbStore::open_with_test_controller(&path.0, controller.clone())
            .expect("open controlled database");
        store
            .initialize_database(database_id())
            .expect("initialize");
        let dormant = crate::store::RedbDormantPorts {
            shared: store.shared,
        };
        let mut ports = dormant
            .into_operational_after_catalog_validation()
            .expect("activate");
        let intents = [denied_audit(20), denied_audit(21), denied_audit(22)];
        let before = controller.audit_sequence_begin_reads();
        ports
            .append_service_audit_group(&intents)
            .expect("append group");
        assert_eq!(
            controller
                .audit_sequence_begin_reads()
                .saturating_sub(before),
            1,
            "group append must open exactly one sequence-lookup snapshot"
        );
    }

    #[test]
    fn fused_pair_appends_both_rows_in_one_transaction() {
        let (_path, mut ports) = initialized_ports("fused-pair-happy");
        let started = command_audit(1, ServiceAuditPhaseV1::Started, 1);
        let terminal = command_audit(1, ServiceAuditPhaseV1::Failed, 2);
        ports
            .append_service_audit_fused_pair(&started, &terminal)
            .expect("fused pair");
        assert_eq!(audit_count(&ports), 2);
    }

    #[test]
    fn fused_pair_against_an_existing_started_fails_closed_and_writes_nothing() {
        let (_path, mut ports) = initialized_ports("fused-pair-conflict");
        let started = command_audit(2, ServiceAuditPhaseV1::Started, 1);
        ports
            .append_service_audit(&started)
            .expect("standalone started");
        let before = audit_count(&ports);
        let again_started = command_audit(2, ServiceAuditPhaseV1::Started, 3);
        let terminal = command_audit(2, ServiceAuditPhaseV1::Failed, 4);
        let result = ports
            .append_service_audit_fused_pair(&again_started, &terminal)
            .expect("pair against existing Started must classify as PhaseConflict");
        assert_eq!(result, ServiceAuditAppendResult::PhaseConflict);
        assert_eq!(audit_count(&ports), before);
    }

    #[test]
    fn fused_maximum_command_group_allocates_two_audit_rows_per_command() {
        let (_path, ports) = initialized_ports("fused-audit-maximum");
        let group_bound = riffdb_storage_api::MAX_GROUPED_WRITE_TRANSITIONS;
        let mut intents = Vec::with_capacity(group_bound * 2);
        for request in 1..=u16::try_from(group_bound).expect("group bound") {
            intents.push(command_audit(
                request,
                ServiceAuditPhaseV1::Started,
                i64::from(request) * 2,
            ));
            intents.push(command_audit(
                request,
                ServiceAuditPhaseV1::Failed,
                i64::from(request) * 2 + 1,
            ));
        }

        let first = principal_sequence(&ports, 1);
        let access = ports
            .begin_write()
            .expect("begin fused command transaction");
        let records =
            stage_service_audit_group_in_write(&access, &intents).expect("stage fused audit rows");

        assert_eq!(records.len(), group_bound * 2);
        assert_eq!(
            records
                .first()
                .expect("first record")
                .administration_sequence()
                .get(),
            first
        );
        assert_eq!(
            records
                .last()
                .expect("last record")
                .administration_sequence()
                .get(),
            first - 1 + u64::try_from(group_bound * 2).expect("bounded audit sequence")
        );
        access.abort().expect("abort uncommitted test transaction");
    }

    #[test]
    fn administration_write_rejects_allocator_tail_skew_before_append() {
        let (_path, mut ports) = initialized_ports("audit-tail-skew");
        ports
            .append_service_audit(&denied_audit(10))
            .expect("append first audit");
        let skewed = principal_sequence(&ports, 3);

        let transaction = ports
            .shared
            .database
            .begin_write()
            .expect("begin raw corruption transaction");
        let allocator = AdministrationSequenceAllocator::next(
            AdministrationSequence::new(skewed).expect("sequence three"),
        );
        let encoded =
            encode_administration_sequence_allocator_v1(allocator).expect("encode allocator");
        transaction
            .open_table(META)
            .expect("open metadata")
            .insert(META_ADMINISTRATION_SEQUENCE, encoded.as_bytes())
            .expect("skew allocator");
        transaction.commit().expect("commit test corruption");

        let error = ports
            .append_service_audit(&denied_audit(11))
            .expect_err("allocator/tail skew must fail closed");
        assert_eq!(error.kind(), StorageErrorKind::CorruptData);
        let transaction = ports
            .shared
            .database
            .begin_read()
            .expect("begin verification read");
        // The first audit, plus the catalog-origin fact of a Fresh V3 store.
        assert_eq!(
            transaction
                .open_table(AUDIT)
                .expect("open audit")
                .len()
                .expect("audit length"),
            2
        );
    }

    #[test]
    fn full_read_validation_still_rejects_corrupt_retained_history() {
        let (_path, mut ports) = initialized_ports("audit-retained-corruption");
        for request in 20..23 {
            ports
                .append_service_audit(&denied_audit(request))
                .expect("append audit");
        }

        let transaction = ports
            .shared
            .database
            .begin_write()
            .expect("begin raw corruption transaction");
        let mut audit = transaction.open_table(AUDIT).expect("open audit");
        let first = audit
            .get(encode_audit_key(AdministrationSequence::first()).as_slice())
            .expect("read first")
            .expect("first audit")
            .value()
            .to_vec();
        audit
            .insert(
                encode_audit_key(AdministrationSequence::new(2).expect("sequence two")).as_slice(),
                first.as_slice(),
            )
            .expect("corrupt middle record");
        drop(audit);
        transaction.commit().expect("commit test corruption");

        let error = ports
            .scan_administration_audit(AdministrationAuditScanRequest::new(
                None,
                StorageScanLimit::new(8).expect("scan limit"),
            ))
            .expect_err("full public read validation must reject corrupt history");
        assert_eq!(error.kind(), StorageErrorKind::CorruptData);
    }

    // req: OUT-001, OUT-002, TXN-042
    #[test]
    fn catalog_and_service_audit_share_one_contiguous_stream() {
        let (_path, mut ports) = initialized_ports("catalog-audit");
        let deployed = bundle("budget", 1, 7);
        let activated = ports
            .activate_catalog(&catalog_intent(None, deployed.clone(), 10))
            .expect("activate catalog");
        assert!(matches!(
            activated,
            CatalogActivationResult::Activated {
                administration_sequence,
                ..
            } if administration_sequence.get() == principal_sequence(&ports, 1)
        ));
        assert_eq!(
            ports
                .read_contract_bundle(deployed.lineage(), deployed.contract_version())
                .expect("read bundle"),
            Some(deployed.clone())
        );
        assert_eq!(
            ports.read_active_catalog().expect("read active catalog"),
            Some(ActiveCatalogPointerV1::from_bundle(&deployed))
        );

        let denied = ServiceAuditAppendIntentV1::new(
            request_id(11),
            Timestamp::new(11, 0).expect("timestamp"),
            ServiceOperationV1::GetHealth,
            ServiceAuditPhaseV1::Denied,
            principal(capability_id(2)),
            ServiceIngressKindV1::Grpc,
            ServiceAuditTargetsV1::empty(),
            None,
            ServiceAuditLinkV1::None,
        )
        .expect("audit intent");
        assert!(matches!(
            ports
                .append_service_audit(&denied)
                .expect("append denied audit"),
            ServiceAuditAppendResult::Appended(record)
                if record.administration_sequence()
                    == AdministrationSequence::new(principal_sequence(&ports, 2)).expect("sequence two")
        ));

        let replay = ports
            .activate_catalog(&catalog_intent(None, deployed.clone(), 12))
            .expect("replay catalog activation");
        assert!(matches!(
            replay,
            CatalogActivationResult::AlreadyActive {
                administration_sequence,
                ..
            } if administration_sequence.get() == principal_sequence(&ports, 1)
        ));
        let conflict = ports
            .activate_catalog(&catalog_intent(None, bundle("budget", 1, 9), 13))
            .expect("detect bundle conflict");
        assert_eq!(conflict, CatalogActivationResult::BundleConflict);
        assert_eq!(audit_count(&ports), 2);
    }

    // req: OUT-001, OUT-002, TXN-042
    #[test]
    fn query_module_activation_is_atomic_cas_audited_and_restart_safe() {
        let (path, mut ports) = initialized_ports("query-module");
        let contract = bundle("ticketdesk", 1, 7);
        ports
            .activate_catalog(&catalog_intent(None, contract.clone(), 30))
            .expect("activate exact contract");
        let module = query_module(&contract, 1, 8);
        let activated = ports
            .activate_query_module(&query_module_intent(
                QueryModuleActiveExpectationV1::Absent,
                module.clone(),
                31,
            ))
            .expect("activate query module");
        assert!(matches!(
            activated,
            QueryModuleActivationResult::Activated {
                administration_sequence,
                ..
            } if administration_sequence.get() == principal_sequence(&ports, 2)
        ));
        assert_eq!(
            ports
                .read_query_module(module.module_hash())
                .expect("read module"),
            Some(module.clone())
        );
        assert_eq!(
            ports
                .read_active_query_module(
                    contract.lineage(),
                    contract.contract_version(),
                    contract.bundle_hash(),
                )
                .expect("read active module"),
            Some(ActiveQueryModulePointerV1::from_module(&module))
        );
        assert!(matches!(
            ports
                .activate_query_module(&query_module_intent(
                    QueryModuleActiveExpectationV1::Exact(QueryModuleHash::from_bytes([1; 32])),
                    module.clone(),
                    32,
                ))
                .expect("idempotent exact replay"),
            QueryModuleActivationResult::AlreadyActive {
                administration_sequence,
                ..
            } if administration_sequence.get() == principal_sequence(&ports, 2)
        ));
        assert_eq!(audit_count(&ports), 2);

        drop(ports);
        let store = RedbStore::open(&path.0).expect("reopen database");
        let dormant = crate::store::RedbDormantPorts {
            shared: store.shared,
        };
        let reopened = dormant
            .into_operational_after_catalog_validation()
            .expect("reactivate ports");
        assert_eq!(
            reopened
                .read_active_query_module(
                    contract.lineage(),
                    contract.contract_version(),
                    contract.bundle_hash(),
                )
                .expect("read active after restart"),
            Some(ActiveQueryModulePointerV1::from_module(&module))
        );
    }

    // req: OUT-001, OUT-002, TXN-042
    #[test]
    fn bootstrap_replay_appends_only_a_new_linked_start() {
        let (_path, mut ports) = initialized_ports("bootstrap");
        let base = principal_sequence(&ports, 0);
        let seq = |n: u64| AdministrationSequence::new(base + n).expect("sequence");
        let root = capability_id(3);
        let root_digest = digest(1);
        let first = bootstrap_intent(20, root, root_digest, 10);
        assert_eq!(
            ports
                .bootstrap_capability(&first)
                .expect("create bootstrap capability"),
            CapabilityBootstrapResult::BootstrapCreated {
                capability_id: root,
                revision: NonZeroU64::MIN,
                administration_sequence: seq(2),
                invocation_started_sequence: seq(1),
            }
        );
        assert_eq!(
            ports
                .read_capability(root)
                .expect("read bootstrap capability")
                .map(|record| record.capability_id()),
            Some(root)
        );
        assert!(matches!(
            ports
                .resolve_capability_digests(&[root_digest])
                .expect("resolve bootstrap digest"),
            CapabilityLookupResult::Found(record) if record.capability_id() == root
        ));
        let inventory = CapabilityInventoryReader::scan_capabilities(
            &ports,
            None,
            StorageScanLimit::new(1).expect("inventory limit"),
        )
        .expect("scan capability inventory");
        assert_eq!(inventory.records().len(), 1);
        assert_eq!(inventory.records()[0].capability_id(), root);
        assert!(!inventory.has_more());

        let replay = bootstrap_intent(21, root, root_digest, 20);
        assert_eq!(
            ports
                .bootstrap_capability(&replay)
                .expect("replay bootstrap capability"),
            CapabilityBootstrapResult::BootstrapReplayed {
                capability_id: root,
                revision: NonZeroU64::MIN,
                administration_sequence: seq(2),
                invocation_started_sequence: seq(3),
            }
        );
        let conflict = bootstrap_intent(22, root, digest(2), 30);
        assert_eq!(
            ports
                .bootstrap_capability(&conflict)
                .expect("reject bootstrap conflict"),
            CapabilityBootstrapResult::BootstrapConflict
        );
        assert_eq!(audit_count(&ports), 3);

        let terminal = ServiceAuditAppendIntentV1::for_bootstrap_succeeded(
            replay.start(),
            Timestamp::new(21, 0).expect("terminal timestamp"),
            seq(2),
        )
        .expect("bootstrap terminal");
        assert!(matches!(
            ports
                .append_service_audit(&terminal)
                .expect("append bootstrap terminal"),
            ServiceAuditAppendResult::Appended(_)
        ));
        assert_eq!(audit_count(&ports), 4);
    }

    // req: SEC-001, SEC-002, SEC-003
    #[test]
    fn offline_capability_filters_preserve_bounded_scan_continuations() {
        let (path, mut ports) = initialized_ports("offline-capability-bounded-filter");
        let root = capability_id(4);
        ports
            .bootstrap_capability(&bootstrap_intent(30, root, digest(3), 10))
            .expect("bootstrap root");
        let authorizer = principal(root);
        for seed in [5, 6] {
            let child = capability_id(seed);
            let requested = requested_record(database_id(), "delegate");
            let candidate = CapabilityCreateCandidateV1::new(
                child,
                request_id(seed),
                requested.clone(),
                digest(seed),
                authorizer.clone(),
                None,
            );
            let (awaiting, _) = ports
                .begin_capability_create(candidate)
                .expect("begin create")
                .read_transaction_current()
                .expect("read create current state");
            let intent = CapabilityCreateIntentV1::new(
                child,
                request_id(seed),
                requested,
                digest(seed),
                Timestamp::new(20, 0).expect("issued"),
                Timestamp::new(80, 0).expect("expires"),
                authorizer.clone(),
                None,
            )
            .expect("create intent");
            assert!(matches!(
                awaiting.commit_create(intent).expect("commit create"),
                CapabilityCreateResult::Created { .. }
            ));
        }
        for (after, expected, more) in [
            (None, root, true),
            (Some(root), capability_id(5), true),
            (Some(capability_id(5)), capability_id(6), false),
        ] {
            let page = ports
                .scan_capabilities(after, StorageScanLimit::new(1).unwrap())
                .expect("bounded operational capability page");
            assert_eq!(page.records().len(), 1);
            assert_eq!(page.records()[0].capability_id(), expected);
            assert_eq!(page.has_more(), more);
        }
        drop(ports);

        let inventory = RedbOfflineCapabilityInventory::bind(&path.0);
        let first = inventory
            .list_page(None, 1, Some("active"), Some("delegate"))
            .expect("bounded filtered first page");
        assert!(first.capabilities.is_empty());
        assert!(first.has_more);
        assert_eq!(first.next_after, Some(root));

        let second = inventory
            .list_page(first.next_after, 1, Some("active"), Some("delegate"))
            .expect("bounded filtered second page");
        assert_eq!(second.capabilities.len(), 1);
        assert_eq!(second.capabilities[0].capability_id, capability_id(5));
        assert!(second.has_more);
        assert_eq!(second.next_after, Some(capability_id(5)));

        let last = inventory
            .list_page(second.next_after, 1, Some("active"), Some("delegate"))
            .expect("bounded filtered last page");
        assert_eq!(last.capabilities.len(), 1);
        assert_eq!(last.capabilities[0].capability_id, capability_id(6));
        assert!(!last.has_more);
        assert_eq!(last.next_after, None);
        let exhausted = inventory
            .list_page(Some(capability_id(6)), 1, None, None)
            .expect("exclusive cursor after the final capability");
        assert!(exhausted.capabilities.is_empty());
        assert!(!exhausted.has_more);
        assert_eq!(exhausted.next_after, None);
    }

    // req: OUT-001, OUT-002, TXN-042
    #[test]
    fn consuming_create_and_revoke_transactions_are_atomic_and_replay_safe() {
        let (_path, mut ports) = initialized_ports("capability-transactions");
        let root = capability_id(4);
        ports
            .bootstrap_capability(&bootstrap_intent(30, root, digest(3), 10))
            .expect("bootstrap root");
        let child = capability_id(5);
        let requested = requested_record(database_id(), "delegate");
        let authorizer = principal(root);
        let candidate = CapabilityCreateCandidateV1::new(
            child,
            request_id(31),
            requested.clone(),
            digest(4),
            authorizer.clone(),
            None,
        );
        let candidate = ports
            .begin_capability_create(candidate.clone())
            .expect("begin create");
        let (awaiting, current) = candidate
            .read_transaction_current()
            .expect("read create current state");
        assert!(current.authorizing().is_some());
        assert!(current.target().is_none());
        let intent = CapabilityCreateIntentV1::new(
            child,
            request_id(31),
            requested.clone(),
            digest(4),
            Timestamp::new(20, 0).expect("issued"),
            Timestamp::new(80, 0).expect("expires"),
            authorizer.clone(),
            None,
        )
        .expect("create intent");
        assert!(matches!(
            awaiting.commit_create(intent).expect("commit create"),
            CapabilityCreateResult::Created {
                administration_sequence,
                ..
            } if administration_sequence == AdministrationSequence::new(principal_sequence(&ports, 3)).expect("sequence three")
        ));
        assert!(matches!(
            ports
                .resolve_capability_digests(&[digest(4)])
                .expect("resolve child"),
            CapabilityLookupResult::Found(record) if record.capability_id() == child
        ));

        let revoke_candidate = CapabilityRevokeCandidateV1::new(
            child,
            request_id(32),
            authorizer.clone(),
            None,
            RevocationReasonCodeV1::Requested,
        );
        let candidate = ports
            .begin_capability_revoke(revoke_candidate.clone())
            .expect("begin revoke");
        let (awaiting, current) = candidate
            .read_transaction_current()
            .expect("read revoke current state");
        let revision = current.target().expect("target capability").revision();
        let revoke = CapabilityRevokeIntentV1::new(
            child,
            revision,
            request_id(32),
            Timestamp::new(30, 0).expect("revoked at"),
            authorizer.clone(),
            None,
            RevocationReasonCodeV1::Requested,
        );
        assert!(matches!(
            awaiting.commit_revoke(revoke).expect("commit revoke"),
            CapabilityRevokeResult::Revoked {
                revision,
                administration_sequence,
                ..
            } if revision.get() == 2
                && administration_sequence
                    == AdministrationSequence::new(principal_sequence(&ports, 4)).expect("sequence four")
        ));

        let replay = ports
            .begin_capability_revoke(CapabilityRevokeCandidateV1::new(
                child,
                request_id(33),
                authorizer,
                None,
                RevocationReasonCodeV1::Requested,
            ))
            .expect("begin revoke replay");
        let (awaiting, current) = replay
            .read_transaction_current()
            .expect("read revoke replay state");
        let replay_intent = CapabilityRevokeIntentV1::new(
            child,
            current.target().expect("revoked target").revision(),
            request_id(33),
            Timestamp::new(40, 0).expect("replay time"),
            principal(root),
            None,
            RevocationReasonCodeV1::Requested,
        );
        assert!(matches!(
            awaiting
                .commit_revoke(replay_intent)
                .expect("replay revoke"),
            CapabilityRevokeResult::AlreadyRevoked {
                administration_sequence,
                ..
            } if administration_sequence == AdministrationSequence::new(principal_sequence(&ports, 4)).expect("sequence four")
        ));
        assert_eq!(audit_count(&ports), 4);
    }

    #[test]
    fn catalog_commit_failpoint_reports_uncertainty_after_atomic_commit() {
        let path = TestPath::new("catalog-unknown");
        let controller = crate::hooks::RedbTestController::return_unknown_after_commit(
            RedbTestOperation::CatalogAdministration,
        );
        let mut store = RedbStore::open_with_test_controller(&path.0, controller.clone())
            .expect("open controlled database");
        store
            .initialize_database(database_id())
            .expect("initialize controlled database");
        let dormant = crate::store::RedbDormantPorts {
            shared: store.shared,
        };
        let mut ports = dormant
            .into_operational_after_catalog_validation()
            .expect("activate controlled ports");
        let deployed = bundle("uncertain", 1, 8);
        let error = ports
            .activate_catalog(&catalog_intent(None, deployed.clone(), 50))
            .expect_err("post-commit failpoint must return uncertainty");
        assert_eq!(error.kind(), StorageErrorKind::CommitStatusUnknown);
        assert_eq!(
            ports
                .read_active_catalog()
                .expect("resolve committed state"),
            Some(ActiveCatalogPointerV1::from_bundle(&deployed))
        );
        assert_eq!(audit_count(&ports), 1);
        assert!(controller.events().iter().any(|event| {
            event.operation() == RedbTestOperation::CatalogAdministration
                && event.phase() == crate::hooks::RedbTestPhase::AfterEngineCommit
        }));
        let unavailable = ports
            .append_service_audit(
                &ServiceAuditAppendIntentV1::new(
                    request_id(51),
                    Timestamp::new(51, 0).expect("timestamp"),
                    ServiceOperationV1::GetHealth,
                    ServiceAuditPhaseV1::Denied,
                    principal(capability_id(2)),
                    ServiceIngressKindV1::Grpc,
                    ServiceAuditTargetsV1::empty(),
                    None,
                    ServiceAuditLinkV1::None,
                )
                .expect("service audit intent"),
            )
            .expect_err("uncertain commit must fence later writes");
        assert_eq!(unavailable.kind(), StorageErrorKind::Unavailable);
    }

    #[test]
    fn fused_service_audit_writes_request_index_and_rejects_reuse() {
        let (_path, mut ports) = initialized_ports("fused-audit-index-gate");
        let request = request_id(0x61);
        let started = ServiceAuditAppendIntentV1::new(
            request,
            Timestamp::new(10, 0).expect("timestamp"),
            ServiceOperationV1::GetHealth,
            ServiceAuditPhaseV1::Started,
            principal(capability_id(1)),
            ServiceIngressKindV1::Grpc,
            ServiceAuditTargetsV1::empty(),
            None,
            ServiceAuditLinkV1::None,
        )
        .expect("started");
        let failed = ServiceAuditAppendIntentV1::new(
            request,
            Timestamp::new(11, 0).expect("timestamp"),
            ServiceOperationV1::GetHealth,
            ServiceAuditPhaseV1::Failed,
            principal(capability_id(1)),
            ServiceIngressKindV1::Grpc,
            ServiceAuditTargetsV1::empty(),
            None,
            ServiceAuditLinkV1::None,
        )
        .expect("failed");
        let access = ports.begin_write().expect("begin write");
        let staged =
            stage_service_audit_group_in_write(&access, &[started.clone(), failed.clone()])
                .expect("stage fused");
        assert_eq!(staged.len(), 2);
        access
            .commit_for(RedbTestOperation::ServiceAudit)
            .expect("commit fused");

        // Index rows exist for both sequences under the durable secondary index.
        let read = ports.shared.database.begin_read().expect("read");
        let index = read
            .open_table(crate::layout::AUDIT_BY_REQUEST)
            .expect("index table");
        let prefix = crate::keys::encode_audit_by_request_prefix(request);
        let count = index
            .range((
                std::ops::Bound::Included(prefix.as_slice()),
                std::ops::Bound::Unbounded,
            ))
            .expect("range")
            .filter(|entry| {
                entry
                    .as_ref()
                    .ok()
                    .is_some_and(|(key, _)| key.value().starts_with(prefix.as_slice()))
            })
            .count();
        assert_eq!(count, 2);

        // Same RequestId cannot be re-admitted as a new Started lifecycle.
        // The identical start is reported as matching its recorded row, and
        // still appends nothing.
        let reuse = ports
            .append_service_audit(&started)
            .expect("reuse attempt returns a conflict, not success");
        assert!(matches!(reuse, ServiceAuditAppendResult::MatchingStart));
    }
    // req: REC-001, END-008, REP-002
    #[test]
    fn shared_reactive_reader_preserves_exact_module_and_absence_without_mutation() {
        let (_path, ports, module, _) = published_reactive_module("reactive-shared-exact-read");
        let reader = ports.shared_ports();
        let records_before = audit_count(&ports);
        let tickets_before = ports.mutation_gate_tickets();
        assert_eq!(
            reader.read_reactive_module(module.module_hash()).unwrap(),
            Some(module.clone())
        );
        let absent = ReactiveModuleHash::from_bytes([0xab; 32]);
        assert_ne!(absent, module.module_hash());
        assert_eq!(reader.read_reactive_module(absent).unwrap(), None);
        assert_eq!(ports.mutation_gate_tickets(), tickets_before);
        assert_eq!(audit_count(&ports), records_before);
    }

    // req: OUT-001, OUT-002, TXN-042
    #[test]
    fn redb_reactive_republish_answers_without_taking_the_write_lock() {
        let (_path, mut ports, module, administration_sequence) =
            published_reactive_module("reactive-republish-read");
        let records_before = audit_count(&ports);

        // The exclusive mutation gate is the operationally significant cost:
        // redb admits one writer at a time, so an unbounded AUDIT walk held
        // under it stalls every other writer, commands included. `begin_write`
        // and `acquire_indexed_read_lease` each take exactly one ticket; an
        // unchanged ticket count proves this republish took neither.
        let tickets_before = ports.mutation_gate_tickets();
        let republished = ports
            .publish_reactive_module(&reactive_intent(module.clone(), 72))
            .expect("republish the identical module");
        let tickets_after = ports.mutation_gate_tickets();

        assert_eq!(
            republished,
            ReactiveModulePublicationResult::AlreadyPublished {
                module_hash: module.module_hash(),
                administration_sequence,
            },
            "a republish must name the original publication's transition"
        );
        assert_eq!(
            tickets_after, tickets_before,
            "an idempotent republish must answer from a read transaction, never under the write lock"
        );
        assert_eq!(
            audit_count(&ports),
            records_before,
            "a republish writes nothing durable"
        );
    }

    #[test]
    fn redb_reactive_republish_under_the_write_lock_serves_the_original_sequence() {
        let (_path, mut ports, module, administration_sequence) =
            published_reactive_module("reactive-republish-locked");
        let records_before = audit_count(&ports);

        // Simulates the lost race at the API level: a racing publish landed
        // between the read probe's "absent" answer and `begin_write`, so the
        // locked path is entered for an already-present module. Driving that
        // path directly is the deterministic construction of the interleave —
        // the write path must re-probe presence and serve the same republish
        // answer rather than publishing a duplicate.
        let republished = ports
            .publish_reactive_module_locked(&reactive_intent(module.clone(), 73))
            .expect("serve the republish answer from under the write transaction");

        assert_eq!(
            republished,
            ReactiveModulePublicationResult::AlreadyPublished {
                module_hash: module.module_hash(),
                administration_sequence,
            },
            "the write-path re-check must serve the original publication's transition"
        );
        assert_eq!(
            audit_count(&ports),
            records_before,
            "losing the race still writes nothing durable"
        );
    }

    #[test]
    fn redb_reactive_republish_fails_closed_on_an_allocator_skewed_stream() {
        let (_path, mut ports, module, _sequence) =
            published_reactive_module("reactive-republish-skew");

        // Skew the allocator one ahead of the stream it owns. The write path has
        // always refused this through `validate_administration_tail` before
        // reaching the presence probe, so the read-transaction fast path must
        // refuse it too — otherwise moving the republish answer off the write
        // lock would have quietly weakened fail-closed behaviour instead of
        // merely relocating a scan.
        let access = ports.begin_write().expect("write access");
        {
            let transaction = access.transaction().expect("transaction");
            let AdministrationSequenceAllocator::Next(next) =
                read_administration_allocator(transaction).expect("read the allocator")
            else {
                panic!("a small test stream is never exhausted");
            };
            let skewed = AdministrationSequenceAllocator::next(
                next.checked_next().expect("skewed successor"),
            );
            let encoded =
                encode_administration_sequence_allocator_v1(skewed).expect("encode the allocator");
            let mut meta = transaction.open_table(META).expect("meta table");
            meta.insert(META_ADMINISTRATION_SEQUENCE, encoded.as_bytes())
                .expect("skew the administration allocator");
        }
        access
            .commit_for(RedbTestOperation::QueryModuleAdministration)
            .expect("commit the skewed allocator");

        let refused = ports
            .publish_reactive_module(&reactive_intent(module, 76))
            .expect_err("an allocator-skewed stream must be refused, not republished");
        assert_eq!(refused.kind(), StorageErrorKind::CorruptData);
    }

    #[test]
    fn redb_reactive_republish_fails_closed_without_a_publication_record() {
        let (_path, mut ports) = initialized_ports("reactive-republish-orphan");
        let contract = bundle("reactive-hygiene", 1, 0x52);
        assert!(matches!(
            ports
                .activate_catalog(&catalog_intent(None, contract.clone(), 74))
                .expect("activate the contract"),
            CatalogActivationResult::Activated { .. }
        ));
        let module = reactive_module(&contract, b"orphan source", b"orphan artifact");

        // Install the retained row with NO publication record in the stream.
        let access = ports.begin_write().expect("write access");
        {
            let transaction = access.transaction().expect("transaction");
            let mut modules = transaction
                .open_table(REACTIVE_MODULES)
                .expect("reactive module table");
            let encoded = encode_reactive_module_v1(&module).expect("encode module");
            modules
                .insert(
                    encode_reactive_module_key(module.module_hash()).as_slice(),
                    encoded.as_bytes(),
                )
                .expect("install orphan module row");
        }
        access
            .commit_for(RedbTestOperation::QueryModuleAdministration)
            .expect("commit orphan module row");

        // The read-transaction fast path must fail closed exactly as the write
        // path did: a retained module with no publication record is corruption.
        let refused = ports
            .publish_reactive_module(&reactive_intent(module, 75))
            .expect_err("a module with no publication record must be refused");
        assert_eq!(refused.kind(), StorageErrorKind::CorruptData);
    }

    // req: OQ-040, PRJ-004
    #[test]
    fn provider_catalog_reads_admit_records_and_keep_the_captured_catalog() {
        use riffdb_storage_api::OwnedSnapshotReader;
        use riffdb_types::exact_provider_budget_v1::ProviderBudget;
        let (_path, mut ports) = initialized_ports("provider-catalog-root");
        let budget = ProviderBudget::new();
        let empty = ports.open_owned_snapshot().unwrap();
        assert!(
            empty
                .read_provider_active_catalog_v1(&budget)
                .unwrap()
                .is_none()
        );
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
        let first = bundle("example", 1, 7);
        ports
            .activate_catalog(&catalog_intent(None, first.clone(), 80))
            .unwrap();
        let pinned = ports.open_owned_snapshot().unwrap();
        let second = bundle("example", 2, 8);
        ports
            .activate_catalog(&catalog_intent(
                Some(first.contract_version()),
                second.clone(),
                81,
            ))
            .unwrap();
        let pointer = pinned
            .read_provider_active_catalog_v1(&budget)
            .unwrap()
            .unwrap();
        assert_eq!(&*pointer, &pinned.read_active_catalog().unwrap().unwrap());
        assert!(pointer.matches_bundle(&first));
        let record = pinned
            .read_provider_contract_bundle_v1(first.lineage(), first.contract_version(), &budget)
            .unwrap()
            .unwrap();
        assert_eq!(&*record, &first);
        assert!(
            pinned
                .read_provider_contract_bundle_v1(
                    second.lineage(),
                    second.contract_version(),
                    &budget
                )
                .unwrap()
                .is_none()
        );
        let current = ports.open_owned_snapshot().unwrap();
        let latest = current
            .read_provider_active_catalog_v1(&budget)
            .unwrap()
            .unwrap();
        assert!(latest.matches_bundle(&second));
        drop(latest);
        drop(pointer);
        let lineage = record.lineage().clone();
        drop(record);
        assert!(budget.observation().unwrap().owned_bytes > 0);
        drop(lineage);
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
        assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
    }

    // req: OQ-040, PRJ-004
    #[test]
    fn provider_catalog_reads_refuse_pressure_and_preserve_bundle_identity_checks() {
        use riffdb_storage_api::OwnedSnapshotReader;
        use riffdb_types::exact_provider_budget_v1::{EXACT_PROVIDER_BUDGET_BYTES, ProviderBudget};
        let (_path, mut ports) = initialized_ports("provider-catalog-validation");
        let first = StoredContractBundleV1::new(
            ContractLineage::new("example").unwrap(),
            ContractVersion::new(1).unwrap(),
            ContractBundleHash::from_bytes([7; 32]),
            vec![7; 1024 * 1024],
        )
        .unwrap();
        ports
            .activate_catalog(&catalog_intent(None, first.clone(), 82))
            .unwrap();
        let pinned = ports.open_owned_snapshot().unwrap();
        let budget = ProviderBudget::new();
        let blocker = budget
            .reserve(
                EXACT_PROVIDER_BUDGET_BYTES - budget.observation().unwrap().fixed_owner_bytes - 1,
            )
            .unwrap();
        assert!(
            matches!(pinned.read_provider_active_catalog_v1(&budget), Err(error) if error.kind() == StorageErrorKind::Unavailable)
        );
        assert!(
            matches!(pinned.read_provider_contract_bundle_v1(first.lineage(), first.contract_version(), &budget), Err(error) if error.kind() == StorageErrorKind::Unavailable)
        );
        assert_eq!(budget.observation().unwrap().reservations, 1);
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
        drop(blocker);
        // Pointer reconstruction can fit while its required bundle cannot.
        // Failure must destroy the provisional pointer and release its lineage.
        let blocker = budget
            .reserve(
                EXACT_PROVIDER_BUDGET_BYTES
                    - budget.observation().unwrap().fixed_owner_bytes
                    - riffdb_types::OWNED_CAPACITY_INSPECTION_SCRATCH_BYTES_V1
                    - 128 * 1024,
            )
            .unwrap();
        assert!(
            matches!(pinned.read_provider_active_catalog_v1(&budget), Err(error) if error.kind() == StorageErrorKind::Unavailable)
        );
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
        assert_eq!(budget.observation().unwrap().reservations, 1);
        drop(blocker);
        // A checksum-valid row at the right physical key with the wrong identity
        // must fail the same checks as the ordinary captured reader.
        let wrong = bundle("different", 1, 9);
        let encoded = encode_contract_bundle_v1(&wrong).unwrap();
        let write = ports.begin_write().unwrap();
        write
            .transaction()
            .unwrap()
            .open_table(CONTRACT_BUNDLES)
            .unwrap()
            .insert(
                encode_contract_bundle_key(first.lineage(), first.contract_version())
                    .unwrap()
                    .as_slice(),
                encoded.as_bytes(),
            )
            .unwrap();
        write
            .commit_for(RedbTestOperation::CatalogAdministration)
            .unwrap();
        let corrupt = ports.open_owned_snapshot().unwrap();
        let ordinary = corrupt
            .read_contract_bundle(first.lineage(), first.contract_version())
            .unwrap_err();
        assert!(
            matches!(corrupt.read_provider_contract_bundle_v1(first.lineage(), first.contract_version(), &budget), Err(error) if error.kind() == ordinary.kind())
        );
        let ordinary = corrupt.read_active_catalog().unwrap_err();
        assert!(
            matches!(corrupt.read_provider_active_catalog_v1(&budget), Err(error) if error.kind() == ordinary.kind())
        );
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
        assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
        // The corruption was committed after this pin; its valid root remains valid.
        let original = pinned
            .read_provider_active_catalog_v1(&budget)
            .unwrap()
            .unwrap();
        assert!(original.matches_bundle(&first));
        drop(original);
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
    }

    // req: OQ-040, PRJ-004
    #[test]
    fn provider_catalog_migration_joins_keep_the_pin_and_refuse_substitution() {
        use riffdb_storage_api::OwnedSnapshotReader;
        use riffdb_types::exact_provider_budget_v1::{EXACT_PROVIDER_BUDGET_BYTES, ProviderBudget};
        let record =
            include_bytes!("../../../fixtures/migrations/durable/v1/migration-record-v1.bin");
        let fence =
            include_bytes!("../../../fixtures/migrations/durable/v1/write-retirement-v1.bin");
        let migration = riffdb_storage_api::decode_contract_migration_record_v1(record)
            .unwrap()
            .into_parts()
            .0;
        let retirement = riffdb_storage_api::decode_contract_write_retirement_v1(fence)
            .unwrap()
            .into_parts()
            .0;
        let parent = retirement.artifacts().parent();
        let expected =
            riffdb_storage_api::StoredContractMigrationEdgeV1::new(retirement, migration).unwrap();
        for compact in [false, true] {
            let (_path, ports) = initialized_ports("provider-catalog-migration-pin");
            let budget = ProviderBudget::new();
            let empty = ports.open_owned_snapshot().unwrap();
            assert!(
                empty
                    .read_provider_contract_migration_edge_v1(parent, &budget)
                    .unwrap()
                    .is_none()
            );
            let record = if compact {
                riffdb_storage_api::transcode_durable_record_to_v2(record)
                    .unwrap()
                    .into_bytes()
            } else {
                record.to_vec()
            };
            let fence = if compact {
                riffdb_storage_api::transcode_durable_record_to_v2(fence)
                    .unwrap()
                    .into_bytes()
            } else {
                fence.to_vec()
            };
            let write = ports.begin_write().unwrap();
            let transaction = write.transaction().unwrap();
            transaction
                .open_table(CONTRACT_WRITE_RETIREMENTS)
                .unwrap()
                .insert(
                    encode_contract_write_retirement_key(parent).as_slice(),
                    fence.as_slice(),
                )
                .unwrap();
            transaction
                .open_table(CONTRACT_MIGRATIONS)
                .unwrap()
                .insert(
                    encode_contract_migration_operation_key(retirement.operation_id()).as_slice(),
                    record.as_slice(),
                )
                .unwrap();
            write
                .commit_for(RedbTestOperation::CatalogAdministration)
                .unwrap();
            let pinned = ports.open_owned_snapshot().unwrap();
            let admitted = pinned
                .read_provider_contract_migration_edge_v1(parent, &budget)
                .unwrap()
                .unwrap();
            assert_eq!(&*admitted, &expected);
            assert_eq!(
                &*admitted,
                &pinned
                    .read_contract_migration_edge(parent)
                    .unwrap()
                    .unwrap()
            );
            assert!(
                empty
                    .read_provider_contract_migration_edge_v1(parent, &budget)
                    .unwrap()
                    .is_none()
            );
            let actor = admitted.migration().principal().principal_id().clone();
            drop(admitted);
            assert!(budget.observation().unwrap().owned_bytes > 0);
            drop(actor);
            assert_eq!(budget.observation().unwrap().owned_bytes, 0);
            let blocker = budget
                .reserve(
                    EXACT_PROVIDER_BUDGET_BYTES
                        - budget.observation().unwrap().fixed_owner_bytes
                        - 1,
                )
                .unwrap();
            assert!(
                matches!(pinned.read_provider_contract_migration_edge_v1(parent, &budget), Err(error) if error.kind() == StorageErrorKind::Unavailable)
            );
            assert_eq!(budget.observation().unwrap().reservations, 1);
            drop(blocker);
            let artifacts = retirement.artifacts();
            let wrong_parent = riffdb_storage_api::ContractMigrationArtifactsV1::new(
                ContractBundleHash::from_bytes([0xee; 32]),
                artifacts.candidate(),
                artifacts.migration(),
            );
            let wrong_candidate = riffdb_storage_api::ContractMigrationArtifactsV1::new(
                parent,
                ContractBundleHash::from_bytes([0xee; 32]),
                artifacts.migration(),
            );
            let absent_operation =
                riffdb_types::ContractMigrationOperationId::from_unix_milliseconds_and_random(
                    9, [0xee; 10],
                )
                .unwrap();
            let wrongs = [
                riffdb_storage_api::StoredContractWriteRetirementV1::new(
                    artifacts,
                    retirement.operation_id(),
                    AdministrationSequence::new(2).unwrap(),
                ),
                riffdb_storage_api::StoredContractWriteRetirementV1::new(
                    wrong_parent,
                    retirement.operation_id(),
                    retirement.administration_sequence(),
                ),
                riffdb_storage_api::StoredContractWriteRetirementV1::new(
                    wrong_candidate,
                    retirement.operation_id(),
                    retirement.administration_sequence(),
                ),
                riffdb_storage_api::StoredContractWriteRetirementV1::new(
                    artifacts,
                    absent_operation,
                    retirement.administration_sequence(),
                ),
            ];
            let mut corrupt_encodings = wrongs
                .into_iter()
                .map(|wrong| {
                    riffdb_storage_api::encode_contract_write_retirement_v1(wrong)
                        .unwrap()
                        .into_bytes()
                })
                .collect::<Vec<_>>();
            let mut incompatible =
                riffdb_storage_api::encode_contract_write_retirement_v1(retirement)
                    .unwrap()
                    .into_bytes();
            incompatible[4] = u8::MAX;
            corrupt_encodings.push(incompatible);
            for bytes in corrupt_encodings {
                let write = ports.begin_write().unwrap();
                write
                    .transaction()
                    .unwrap()
                    .open_table(CONTRACT_WRITE_RETIREMENTS)
                    .unwrap()
                    .insert(
                        encode_contract_write_retirement_key(parent).as_slice(),
                        bytes.as_slice(),
                    )
                    .unwrap();
                write
                    .commit_for(RedbTestOperation::CatalogAdministration)
                    .unwrap();
                let corrupt = ports.open_owned_snapshot().unwrap();
                let ordinary = corrupt.read_contract_migration_edge(parent).unwrap_err();
                assert!(
                    matches!(corrupt.read_provider_contract_migration_edge_v1(parent, &budget), Err(error) if error.kind() == ordinary.kind())
                );
                assert_eq!(budget.observation().unwrap().owned_bytes, 0);
                assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
            }
            let original = pinned
                .read_provider_contract_migration_edge_v1(parent, &budget)
                .unwrap()
                .unwrap();
            assert_eq!(&*original, &expected);
            drop(original);
            assert_eq!(budget.observation().unwrap().owned_bytes, 0);
        }
    }
}
