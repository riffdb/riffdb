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
    crate::saga::visit_legacy_saga_log(database_path, |logged| {
        if sagas
            .get(&logged.saga_id())
            .is_none_or(|row| row.revision() < logged.revision())
        {
            sagas.insert(logged.saga_id(), logged);
        }
        Ok(())
    })?;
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
    // A removal a crash interrupted before its directory sync is synced by
    // the rerun, which finds the file already gone.
    match std::fs::remove_file(&path) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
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

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use redb::ReadableDatabase;
    use riffdb_storage_api::AuditPrincipalV1;
    use riffdb_types::{
        ActorId, ActorKind, Audience, CapabilityId, ContractBundleHash, ContractLineage,
        ContractVersion, DatabaseId, Environment, HashDomain, IdempotencyKey, PlanHash,
        SagaFencingToken, SagaId, SagaLifecycleStatusV1, SagaRetainedAuthorityV1, SagaRevision,
        SagaStepDirectionV1, StepAuthorityPinV1, StoredSagaInstanceV2, TenantScope, Timestamp,
        format_saga_delegated_actor_id, hash,
    };

    use super::{
        derive_saga_step_authority_pin, encode_saga_row_for_conversion, read_sagas_for_conversion,
        remove_legacy_saga_log,
    };

    fn uuid(seed: u8) -> [u8; 16] {
        let mut bytes = [seed; 16];
        bytes[6] = 0x70 | (seed & 0x0f);
        bytes[8] = 0x80 | (seed & 0x3f);
        bytes
    }

    fn capability(seed: u8) -> CapabilityId {
        CapabilityId::from_bytes(uuid(seed)).expect("capability")
    }

    fn revision(value: u64) -> NonZeroU64 {
        NonZeroU64::new(value).expect("revision")
    }

    fn retained(seed: u8) -> SagaRetainedAuthorityV1 {
        SagaRetainedAuthorityV1::new(
            capability(seed),
            revision(2),
            ActorId::new("user:alice").expect("actor"),
            ActorKind::Human,
            Audience::new("riffdb:OrderDesk").expect("audience"),
            TenantScope::Global,
            Timestamp::new(1_700_000_000, 0).expect("time"),
        )
    }

    fn principal(seed: u8) -> AuditPrincipalV1 {
        AuditPrincipalV1::new(
            ActorId::new("user:alice").expect("actor"),
            ActorKind::Human,
            capability(seed),
            revision(5),
        )
    }

    /// A saga row at `revisions` successive revisions past the first.
    fn saga(seed: u8, revisions: u8) -> StoredSagaInstanceV2 {
        let lineage = ContractLineage::new("OrderDesk").expect("lineage");
        let delegated = format_saga_delegated_actor_id(&lineage, "PlaceOrder", "CheckoutService")
            .expect("delegated");
        let now = Timestamp::new(1_700_000_000, 0).expect("time");
        let mut row = StoredSagaInstanceV2::new(
            SagaId::from_bytes(uuid(seed)).expect("saga"),
            DatabaseId::from_bytes(uuid(1)).expect("database"),
            Environment::new("prod").expect("environment"),
            TenantScope::Global,
            lineage,
            ContractVersion::new(1).expect("version"),
            ContractBundleHash::from_bytes([0x11; 32]),
            PlanHash::from_bytes([0x22; 32]),
            "PlaceOrder",
            "CheckoutService",
            delegated,
            7,
            IdempotencyKey::new(format!("saga-{seed}")).expect("key"),
            retained(0x21),
            SagaRevision::first(),
            SagaFencingToken::first(),
            SagaLifecycleStatusV1::RunningForward,
            0,
            false,
            0,
            now,
            None,
            Vec::new(),
            None,
            Vec::new(),
            None,
            None,
            now,
            now,
        )
        .expect("saga row");
        for _ in 0..revisions {
            let mut parts = row.to_parts();
            parts.revision = parts.revision.checked_next().expect("next revision");
            row = StoredSagaInstanceV2::from_parts(parts).expect("next row");
        }
        row
    }

    fn sagalog_frame(row: &StoredSagaInstanceV2) -> Vec<u8> {
        let (_, payload) = encode_saga_row_for_conversion(row).expect("encode");
        let mut frame = b"RDBSAGA1".to_vec();
        frame.extend_from_slice(&u32::try_from(payload.len()).expect("len").to_le_bytes());
        frame.extend_from_slice(hash(HashDomain::CanonicalValue, &payload).as_bytes());
        frame.extend_from_slice(&payload);
        frame
    }

    // req: SGC-012
    #[test]
    fn the_pin_prefers_the_step_commit_principal_then_the_retained_authority() {
        let retained = retained(0x21);
        let committed = principal(0x31);
        let pinned =
            |capability_id: CapabilityId, capability_revision| StepAuthorityPinV1::Pinned {
                capability_id,
                capability_revision,
            };
        // The commit's own principal, when its record exists.
        assert_eq!(
            derive_saga_step_authority_pin(Some(&committed), &retained, |_| Ok(true)),
            Ok(pinned(capability(0x31), revision(5)))
        );
        // A principal naming a missing record falls back to the retained one.
        assert_eq!(
            derive_saga_step_authority_pin(Some(&committed), &retained, |id| Ok(
                id == capability(0x21)
            )),
            Ok(pinned(capability(0x21), revision(2)))
        );
        // No retained audit row: the retained authority.
        assert_eq!(
            derive_saga_step_authority_pin(None, &retained, |_| Ok(true)),
            Ok(pinned(capability(0x21), revision(2)))
        );
        // No evidence names an existing record.
        assert_eq!(
            derive_saga_step_authority_pin(Some(&committed), &retained, |_| Ok(false)),
            Ok(StepAuthorityPinV1::Underivable)
        );
        assert_eq!(
            derive_saga_step_authority_pin(None, &retained, |_| Ok(false)),
            Ok(StepAuthorityPinV1::Underivable)
        );
    }

    #[test]
    fn the_conversion_derives_the_step_request_id_the_executor_audits() {
        // The service derives the step command's request id with the same
        // function, so the conversion finds that command's audit rows.
        let saga_id = SagaId::from_bytes(uuid(0x41)).expect("saga");
        let forward =
            riffdb_types::derive_saga_step_request_id(saga_id, 1, SagaStepDirectionV1::Forward)
                .expect("forward");
        let compensate =
            riffdb_types::derive_saga_step_request_id(saga_id, 1, SagaStepDirectionV1::Compensate)
                .expect("compensate");
        assert_ne!(forward, compensate);
        assert_eq!(
            forward,
            riffdb_types::derive_saga_step_request_id(saga_id, 1, SagaStepDirectionV1::Forward)
                .expect("stable")
        );
    }

    // req: SGC-012
    #[test]
    fn the_sagalog_fold_keeps_the_higher_revision_and_removal_is_idempotent() {
        let scope = crate::test_path::ScopedDirectory::new("saga-conversion");
        let path = scope.join("db.redb");
        let database = redb::Database::create(&path).expect("database");
        let row_newer = saga(0x51, 3);
        let row_only = saga(0x52, 1);
        let logged_newer = saga(0x53, 4);
        {
            let write = database.begin_write().expect("write");
            {
                let mut table = write
                    .open_table(crate::layout::APPLICATION_INSTALLATION_CAMPAIGNS)
                    .expect("table");
                for row in [&saga(0x53, 1), &row_newer, &row_only] {
                    let (key, value) = encode_saga_row_for_conversion(row).expect("encode");
                    table
                        .insert(key.as_slice(), value.as_slice())
                        .expect("insert");
                }
            }
            write.commit().expect("commit");
        }
        let log_only = saga(0x54, 0);
        let mut log = Vec::new();
        for row in [&saga(0x51, 2), &logged_newer, &log_only] {
            log.extend_from_slice(&sagalog_frame(row));
        }
        let log_path = crate::saga::saga_wal_path(&path);
        std::fs::write(&log_path, &log).expect("write sagalog");

        let read = database.begin_read().expect("read");
        let folded = read_sagas_for_conversion(&read, &path).expect("fold");
        let revisions = folded
            .values()
            .map(|row| (row.saga_id(), row.revision()))
            .collect::<Vec<_>>();
        assert_eq!(
            revisions,
            vec![
                (row_newer.saga_id(), row_newer.revision()),
                (row_only.saga_id(), row_only.revision()),
                (logged_newer.saga_id(), logged_newer.revision()),
                (log_only.saga_id(), log_only.revision()),
            ],
            "each saga keeps the higher revision of its row and its log frame"
        );
        assert_eq!(folded[&logged_newer.saga_id()], logged_newer);

        remove_legacy_saga_log(&path).expect("remove");
        assert!(!log_path.exists());
        remove_legacy_saga_log(&path).expect("a second removal is a no-op");
        assert_eq!(
            read_sagas_for_conversion(&read, &path)
                .expect("fold without a log")
                .len(),
            3
        );
    }
}
