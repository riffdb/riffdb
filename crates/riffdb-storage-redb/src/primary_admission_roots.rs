//! Catalog-aware source admission evidence on the caller's immutable root.
//! Consistency is not an application writer or promotion permit.

use redb::{ReadableDatabase, ReadableTable};
use riffdb_storage_api::{
    AuthoritativeNamespaceV2, ChangelogHistoryStateV3, DurableCodecErrorKind,
    ReplicationPrimaryAdmissionV1, StorageError, StorageErrorKind, proto_codec::*,
};

use crate::error::{codec_error, precommit_storage_error, storage_error};

impl riffdb_storage_api::ReplicationPrimaryAdmissionReadPort for crate::RedbOperationalPorts {
    fn read_replication_primary_admission(
        &self,
    ) -> Result<ReplicationPrimaryAdmissionV1, StorageError> {
        if self.shared.is_follower_mode() {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        let transaction = self
            .shared
            .database
            .begin_read()
            .map_err(crate::error::transaction_error)?;
        read_source_admission(&transaction)
    }
}

pub(crate) fn read_source_admission(
    transaction: &redb::ReadTransaction,
) -> Result<ReplicationPrimaryAdmissionV1, StorageError> {
    let history = crate::changelog_v3_roots::read_checkpoint_roots(transaction)?
        .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
    let meta = transaction
        .open_table(crate::layout::META)
        .map_err(crate::error::table_error)?;
    let admission = read(&meta)?.ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
    if admission.lineage() != history.lineage() {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    Ok(admission)
}

pub(crate) fn key() -> Result<&'static str, StorageError> {
    AuthoritativeNamespaceV2::ReplicationPrimaryAdmission
        .metadata_key()
        .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))
}

/// Reads the declared catalog root. Only the catalog V3 record is read
/// (ADR-0399); a reserved catalog V1 or V2 root in an opened store is
/// corrupt data, never decoded.
pub(crate) fn catalog_digest(bytes: &[u8]) -> Result<[u8; 32], StorageError> {
    match decode_authoritative_state_catalog_v3(bytes) {
        Ok(catalog) => Ok(catalog.value().digest()),
        Err(error) if error.kind() == DurableCodecErrorKind::UnexpectedRecordType => {
            Err(storage_error(StorageErrorKind::CorruptData))
        }
        Err(error) => Err(codec_error(error)),
    }
}

pub(crate) fn read(
    meta: &impl ReadableTable<&'static str, &'static [u8]>,
) -> Result<Option<ReplicationPrimaryAdmissionV1>, StorageError> {
    meta.get(key()?)
        .map_err(precommit_storage_error)?
        .map(|row| {
            // The codec checks its closed envelope bound before allocating.
            decode_replication_primary_admission(row.value())
                .map(|decoded| decoded.value().clone())
                .map_err(codec_error)
        })
        .transpose()
}

/// Additional check at the writer-bearing operational handoff, after complete
/// validation. This neither treats absent state as Active nor validates a root.
pub(crate) fn require_unfenced(
    meta: &impl ReadableTable<&'static str, &'static [u8]>,
) -> Result<(), StorageError> {
    if read(meta)?.is_some_and(|admission| admission.fence().is_some()) {
        return Err(storage_error(StorageErrorKind::Unavailable));
    }
    Ok(())
}

/// Defense at the physical receipt owner, independent of coordinator admission.
/// The operation owner still validates the audit/control semantics. Fenced state
/// admits only audit mutations and non-mutating lifecycle/drain receipts here.
pub(crate) fn validate_write_receipt(
    meta: &impl ReadableTable<&'static str, &'static [u8]>,
    history: ChangelogHistoryStateV3,
    receipt: &riffdb_storage_api::AuthoritativeTransactionV3,
) -> Result<(), StorageError> {
    validate_write_receipt_with_origin(meta, history, receipt, false)
}

pub(crate) fn validate_drained_journal_receipt(
    meta: &impl ReadableTable<&'static str, &'static [u8]>,
    history: ChangelogHistoryStateV3,
    receipt: &riffdb_storage_api::AuthoritativeTransactionV3,
) -> Result<(), StorageError> {
    validate_write_receipt_with_origin(meta, history, receipt, true)
}

fn validate_write_receipt_with_origin(
    meta: &impl ReadableTable<&'static str, &'static [u8]>,
    history: ChangelogHistoryStateV3,
    receipt: &riffdb_storage_api::AuthoritativeTransactionV3,
    drained_journal: bool,
) -> Result<(), StorageError> {
    use riffdb_storage_api::AuthoritativeNamespaceV1 as N;
    validate_write_receipt_fields(
        meta,
        history,
        receipt.binding(),
        receipt.attribution(),
        receipt.mutations().is_empty(),
        receipt.mutations().iter().all(|mutation| {
            matches!(
                mutation.namespace().as_v1(),
                Some(
                    N::Audit
                        | N::AuditByRequest
                        | N::AuditByRequestLocators
                        | N::NextAdministrationSequence
                )
            )
        }),
        drained_journal,
    )
}

pub(crate) fn validate_drained_journal_receipt_summary(
    meta: &impl ReadableTable<&'static str, &'static [u8]>,
    history: ChangelogHistoryStateV3,
    summary: &crate::changelog_v3::ValidatedReceiptSummaryV3,
) -> Result<(), StorageError> {
    validate_write_receipt_fields(
        meta,
        history,
        summary.binding(),
        summary.attribution(),
        summary.is_empty(),
        summary.all_audit_fenced_namespaces(),
        true,
    )
}

fn validate_write_receipt_fields(
    meta: &impl ReadableTable<&'static str, &'static [u8]>,
    history: ChangelogHistoryStateV3,
    binding: riffdb_storage_api::AuthoritativeTransactionBindingV3,
    attribution: riffdb_storage_api::ChangelogAttributionV3,
    is_empty: bool,
    all_audit_fenced_namespaces: bool,
    drained_journal: bool,
) -> Result<(), StorageError> {
    use riffdb_storage_api::ChangelogAttributionV3 as A;
    // Every receipt this node writes itself, whatever its kind, is fenced
    // here by its persisted vote (ADR-0408 decision 7), while already-durable
    // journal frames remain drainable after a vote moves (ADR-0387 decision 6(a)).
    crate::vote_fence::require_permitted_for_origin_and_database(
        history.lineage().database_id(),
        attribution,
        history.lineage().leadership_epoch(),
        drained_journal,
    )?;
    if !crate::catalog_dispatch::requires_primary_admission(history.lineage().catalog_digest())? {
        return Ok(());
    }
    let admission = read(meta)?.ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
    if admission.lineage() != history.lineage() {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    // ADR-0387 Amendment 2 item 1 and Amendment 4 item 1: a row handed off
    // at this lineage admits no frame at its epoch past `S_handoff`; every
    // receipt is refused, and the lifecycle receipts are deferred before
    // they reach this check.
    if admission.handoff().is_some() {
        #[cfg(feature = "test-fixtures")]
        let allow_past_handoff = crate::seam_storage_neg_controls::write_past_handoff()
            && attribution == A::DirtyActivation
            && is_empty;
        #[cfg(not(feature = "test-fixtures"))]
        let allow_past_handoff = false;
        if !allow_past_handoff {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
    }
    let Some(fence) = admission.fence() else {
        return Ok(());
    };
    let allowed = match attribution {
        A::JournaledServiceAudit | A::DirectApplicationOrServiceAuditGroup => {
            all_audit_fenced_namespaces
        }
        A::CleanClose | A::DirtyActivation | A::ReplicationSourceHold => is_empty,
        _ => false,
    };
    if !allowed
        || binding.predecessor_frontier.application() != fence.final_application_head()
        || binding.covered_frontier.application() != fence.final_application_head()
    {
        return Err(storage_error(StorageErrorKind::Unavailable));
    }
    Ok(())
}

/// Bounded source/follower binding and exact point lookups. Complete startup
/// additionally scans all fence records to detect omitted or duplicate evidence.
pub(crate) fn validate_with_admission(
    meta: &impl ReadableTable<&'static str, &'static [u8]>,
    history: ChangelogHistoryStateV3,
    attached: bool,
    audit: Option<&impl ReadableTable<&'static [u8], &'static [u8]>>,
    receipts: &impl ReadableTable<&'static [u8], &'static [u8]>,
    budget: Option<&riffdb_types::exact_provider_budget_v1::ProviderBudget>,
) -> Result<(), StorageError> {
    let corrupt = || storage_error(StorageErrorKind::CorruptData);
    let Some(admission) =
        validate_admission_presence(read(meta)?, history, attached, audit.is_some())?
    else {
        return Ok(());
    };
    let audit = audit.ok_or_else(corrupt)?;
    let retained = if let Some(fence) = admission.fence() {
        let row = audit
            .get(crate::keys::encode_audit_key(fence.administration_sequence()).as_slice())
            .map_err(precommit_storage_error)?
            .ok_or_else(corrupt)?;
        let retained = decode_primary_fence_administration(row.value()).map_err(codec_error)?;
        crate::primary_fence_write::state::validate_fence_receipt_with_admission(
            history,
            retained.value(),
            receipts,
            budget,
        )?;
        Some(retained.value().clone())
    } else {
        None
    };
    admission
        .validate_source_evidence(
            history.lineage(),
            history.tail().frontier().application(),
            retained.as_ref(),
        )
        .map_err(|_| corrupt())
}

// Sole catalog/presence policy, shared by ordinary and sealed Source transports.
fn validate_admission_presence(
    admission: Option<ReplicationPrimaryAdmissionV1>,
    history: ChangelogHistoryStateV3,
    attached: bool,
    audit_present: bool,
) -> Result<Option<ReplicationPrimaryAdmissionV1>, StorageError> {
    let corrupt = || storage_error(StorageErrorKind::CorruptData);
    if attached {
        return if admission.is_none() {
            Ok(None)
        } else {
            Err(corrupt())
        };
    }
    if !crate::catalog_dispatch::requires_primary_admission(history.lineage().catalog_digest())? {
        return Err(storage_error(StorageErrorKind::IncompatibleFormat));
    }
    let admission = admission.ok_or_else(corrupt)?;
    if !audit_present {
        return Err(corrupt());
    }
    Ok(Some(admission))
}
#[cfg(any(test, feature = "projection-source-driver"))]
pub(crate) fn validate_unfenced_source_admission_v1(
    admission: Option<ReplicationPrimaryAdmissionV1>,
    history: ChangelogHistoryStateV3,
    attached: bool,
    audit_present: bool,
) -> Result<(), StorageError> {
    // Preserve Source's existing fenced refusal BEFORE retained-fence decoding.
    if admission.as_ref().is_some_and(|a| a.fence().is_some()) {
        return Err(storage_error(StorageErrorKind::Unavailable));
    }
    let Some(admission) = validate_admission_presence(admission, history, attached, audit_present)?
    else {
        return Ok(());
    };
    admission
        .validate_source_evidence(
            history.lineage(),
            history.tail().frontier().application(),
            None,
        )
        .map_err(|_| storage_error(StorageErrorKind::CorruptData))
}
