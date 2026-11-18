//! Exact physical promotion evidence. This module grants no runtime authority.
use crate::error::{codec_error, precommit_storage_error, storage_error};
use crate::source_validation_read::{PointRead, ReceiptRead};
use riffdb_storage_api::{
    AuthoritativeMutationV3 as Mutation, AuthoritativeNamespaceV1 as N,
    AuthoritativeTransactionBindingV3, AuthoritativeTransactionV3, ChangelogAttributionV3,
    ChangelogHistoryPointV3, ChangelogHistoryStateV3, ChangelogTransactionSequence,
    DurableCodecErrorKind, StorageError, StorageErrorKind,
    StoredPromotionAdministrationV1 as Record, proto_codec::*,
};

pub(crate) fn corrupt() -> StorageError {
    storage_error(StorageErrorKind::CorruptData)
}

/// Until the runtime supplies exact external reconciliation, a current-lineage
/// promotion is never an ordinary source-open path. This check precedes journal
/// recovery and writer construction, including when all ledger files were lost.
pub(crate) fn require_reconciled_source_open(
    transaction: &redb::ReadTransaction,
) -> Result<(), StorageError> {
    if current_record(transaction)?.is_some() {
        return Err(storage_error(StorageErrorKind::Unavailable));
    }
    Ok(())
}

/// Bounded original-control discovery only. The returned decoded record does
/// not prove the external attempt, current source validity or readiness.
pub(crate) fn current_record(
    transaction: &redb::ReadTransaction,
) -> Result<Option<Record>, StorageError> {
    use crate::{
        error::table_error,
        layout::{AUDIT, META},
    };
    let meta = match transaction.open_table(META) {
        Ok(meta) => meta,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(error) => return Err(table_error(error)),
    };
    let Some(row) = meta
        .get(
            N::ChangelogHistoryState
                .metadata_key()
                .ok_or_else(corrupt)?,
        )
        .map_err(precommit_storage_error)?
    else {
        return Ok(None);
    };
    let current = *decode_changelog_history_state_v3(row.value())
        .map_err(codec_error)?
        .value();
    if current.lineage().catalog_digest()
        != riffdb_storage_api::AuthoritativeStateCatalogV2.digest()
    {
        return Ok(None);
    }
    // A promotion's anchor covers exactly start/control/success, so its control
    // key is determined by the retained anchor even after history reclamation.
    // This is one bounded lookup, preserving the existing V1 CLEAN open path.
    let Some(sequence) = current
        .anchor()
        .frontier()
        .administration()
        .filter(|last| last.get() >= 3)
        .and_then(|last| riffdb_types::AdministrationSequence::new(last.get() - 1))
    else {
        return Ok(None);
    };
    let audit = transaction.open_table(AUDIT).map_err(table_error)?;
    let Some(value) = audit
        .get(crate::keys::encode_audit_key(sequence).as_slice())
        .map_err(precommit_storage_error)?
    else {
        return Ok(None);
    };
    match decode_promotion_administration_v1(value.value()) {
        Ok(record) if history(record.value())?.lineage() == current.lineage() => {
            return Ok(Some(record.value().clone()));
        }
        Ok(_) => {}
        Err(error) if error.kind() == DurableCodecErrorKind::UnexpectedRecordType => {}
        Err(error) => return Err(codec_error(error)),
    }
    Ok(None)
}

/// Reconstructs every new administration row and secondary index. The lineage
/// stamp and watermark rebind establish the anchor's initial snapshot through
/// the existing offline stamp path; they are not predecessor-lineage replay.
pub(crate) fn receipt(record: &Record) -> Result<AuthoritativeTransactionV3, StorageError> {
    let selection = record.attempt().selection().ok_or_else(corrupt)?;
    let lineage = selection.published_lineage();
    let mut mutations = Vec::with_capacity(6);
    let control = encode_promotion_administration_v1(record).map_err(codec_error)?;
    mutations.push(
        Mutation::put(
            N::Audit,
            &crate::keys::encode_audit_key(record.administration_sequence()),
            None,
            control.as_bytes(),
        )
        .map_err(|_| corrupt())?,
    );
    for audit in record.service_audits().map_err(|_| corrupt())? {
        let encoded = encode_service_audit_record_v3(&audit).map_err(codec_error)?;
        mutations.push(
            Mutation::put(
                N::Audit,
                &crate::keys::encode_audit_key(audit.administration_sequence()),
                None,
                encoded.as_bytes(),
            )
            .map_err(|_| corrupt())?,
        );
        let index = encode_service_audit_request_index_v1(StoredServiceAuditRequestIndexV1::new(
            audit.request_id(),
            audit.administration_sequence(),
        ))
        .map_err(codec_error)?;
        mutations.push(
            Mutation::put(
                N::AuditByRequest,
                &crate::keys::encode_audit_by_request_key(
                    audit.request_id(),
                    audit.administration_sequence(),
                ),
                None,
                index.as_bytes(),
            )
            .map_err(|_| corrupt())?,
        );
    }
    let before = encode_administration_sequence_allocator_v1(
        riffdb_storage_api::AdministrationSequenceAllocator::next(record.started_sequence()),
    )
    .map_err(codec_error)?;
    let after = encode_administration_sequence_allocator_v1(record.next_administration())
        .map_err(codec_error)?;
    mutations.push(
        Mutation::replace(
            N::NextAdministrationSequence,
            crate::layout::META_ADMINISTRATION_SEQUENCE.as_bytes(),
            before.as_bytes(),
            after.as_bytes(),
        )
        .map_err(|_| corrupt())?,
    );
    mutations.sort_by(|a, b| (a.namespace(), a.key()).cmp(&(b.namespace(), b.key())));
    let (predecessor, sequence, prior_history_hash) = if selection.is_lossless_switchover() {
        (
            Some(selection.applied().sequence()),
            selection
                .applied()
                .sequence()
                .checked_next()
                .ok_or_else(corrupt)?,
            selection.applied().history_hash(),
        )
    } else {
        (
            None,
            ChangelogTransactionSequence::new(1).ok_or_else(corrupt)?,
            [0; 32],
        )
    };
    AuthoritativeTransactionV3::new_for_catalog(
        AuthoritativeTransactionBindingV3 {
            database_id: lineage.database_id(),
            history_incarnation: lineage.history_incarnation(),
            predecessor,
            sequence,
            predecessor_frontier: selection.applied().frontier(),
            covered_frontier: record.covered_frontier(),
            prior_history_hash,
        },
        ChangelogAttributionV3::Promotion,
        mutations,
        lineage.catalog_digest(),
    )
    .map_err(|_| corrupt())
}

/// Encodes the canonical `AuthoritativeTransactionV3` anchor receipt and point
/// produced by a committed promotion (`ADR-0353` Decision 3 lossless handoff).
pub fn encode_committed_promotion_anchor_receipt(
    record: &Record,
) -> Result<(ChangelogHistoryPointV3, Vec<u8>), StorageError> {
    let tx = receipt(record)?;
    let point = ChangelogHistoryPointV3::from_receipt(&tx).map_err(|_| corrupt())?;
    let encoded = tx.encode().map_err(|_| corrupt())?;
    Ok((point, encoded))
}

pub(crate) fn history(record: &Record) -> Result<ChangelogHistoryStateV3, StorageError> {
    let point = ChangelogHistoryPointV3::from_receipt(&receipt(record)?).map_err(|_| corrupt())?;
    ChangelogHistoryStateV3::new(
        record
            .attempt()
            .selection()
            .ok_or_else(corrupt)?
            .published_lineage(),
        point,
        point,
        point,
    )
    .map_err(|_| corrupt())
}

/// Complete audit reciprocity is retained even when the physical anchor is
/// below the minimum resume point. The original anchor hash remains in roots.
pub(crate) fn validate_record(
    record: &Record,
    retained: ChangelogHistoryStateV3,
    audit: &impl PointRead,
    indexes: &impl PointRead,
    receipts: &impl ReceiptRead,
) -> Result<(), StorageError> {
    let expected = history(record)?;
    if expected.lineage().database_id() != retained.lineage().database_id()
        || (
            expected.lineage().history_incarnation(),
            expected.lineage().leadership_epoch(),
        ) > (
            retained.lineage().history_incarnation(),
            retained.lineage().leadership_epoch(),
        )
        || Some(record.succeeded_sequence()) > retained.tail().frontier().administration()
    {
        return Err(corrupt());
    }
    for row in record.service_audits().map_err(|_| corrupt())? {
        let encoded = encode_service_audit_record_v3(&row).map_err(codec_error)?;
        if audit
            .point(crate::keys::encode_audit_key(row.administration_sequence()).as_slice())?
            .ok_or_else(corrupt)?
            .as_slice()
            != encoded.as_bytes()
        {
            return Err(corrupt());
        }
        let index = encode_service_audit_request_index_v1(StoredServiceAuditRequestIndexV1::new(
            row.request_id(),
            row.administration_sequence(),
        ))
        .map_err(codec_error)?;
        if indexes
            .point(
                crate::keys::encode_audit_by_request_key(
                    row.request_id(),
                    row.administration_sequence(),
                )
                .as_slice(),
            )?
            .ok_or_else(corrupt)?
            .as_slice()
            != index.as_bytes()
        {
            return Err(corrupt());
        }
    }
    if (
        expected.lineage().history_incarnation(),
        expected.lineage().leadership_epoch(),
    ) == (
        retained.lineage().history_incarnation(),
        retained.lineage().leadership_epoch(),
    ) {
        if expected.lineage() != retained.lineage() || expected.anchor() != retained.anchor() {
            return Err(corrupt());
        }
        if retained.minimum_resume() == retained.anchor()
            && let Some(actual) = receipts.receipt(retained.anchor().sequence(), None)?
            && actual.encode().map_err(|_| corrupt())?
                != receipt(record)?.encode().map_err(|_| corrupt())?
        {
            return Err(corrupt());
        }
    }
    Ok(())
}

/// Does not certify a partial census; finish requires the exact audit end.
#[derive(Default)]
pub(crate) struct PromotionValidation {
    current: bool,
}

impl PromotionValidation {
    pub(crate) fn observe(
        &mut self,
        row: (&[u8], &[u8]),
        retained: ChangelogHistoryStateV3,
        audit: &impl PointRead,
        indexes: &impl PointRead,
        receipts: &impl ReceiptRead,
    ) -> Result<(), StorageError> {
        let (key, encoded) = row;
        if crate::source_validation_pin::ValidationSource::is_service_audit_v3_compact_header(
            encoded,
        ) || riffdb_proto::durable::readable_record_registry()
            .peek_compact_record_type(encoded)
            .is_some_and(|record_type| {
                record_type != "riffdb.storage.v1.StoredPromotionAdministrationV1"
            })
        {
            return Ok(());
        }
        let decoded = match decode_promotion_administration_v1(encoded) {
            Ok(decoded) => decoded,
            Err(error) if error.kind() == DurableCodecErrorKind::UnexpectedRecordType => {
                return Ok(());
            }
            Err(error) => return Err(codec_error(error)),
        };
        let record = decoded.value();
        if key != crate::keys::encode_audit_key(record.administration_sequence()) {
            return Err(corrupt());
        }
        validate_record(record, retained, audit, indexes, receipts)?;
        if history(record)?.lineage() == retained.lineage() {
            if self.current {
                return Err(corrupt());
            }
            self.current = true;
        }
        Ok(())
    }

    pub(crate) fn finish(
        &self,
        retained: ChangelogHistoryStateV3,
        receipts: &impl ReceiptRead,
    ) -> Result<(), StorageError> {
        // An orphan Promotion anchor is corruption, including erasure of its control row.
        if retained.minimum_resume() == retained.anchor()
            && let Some(row) = receipts.receipt(retained.anchor().sequence(), None)?
            && row.attribution() == ChangelogAttributionV3::Promotion
            && !self.current
        {
            return Err(corrupt());
        }
        Ok(())
    }
}

/// Result of inspecting a candidate online-upgrade stage store for durable promotion evidence.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StagePromotionInspection {
    /// Store file is absent or opened read-only with no committed promotion record.
    Unpromoted,
    /// Store contains a committed `StoredPromotionAdministrationV1` record.
    Promoted,
    /// Store could not be deterministically inspected (locked, unreadable, or corrupt).
    Ambiguous,
}

/// Inspects `database_path` read-only for durable promotion evidence without mutating bytes.
#[must_use]
pub fn inspect_stage_promotion_evidence(
    database_path: &std::path::Path,
) -> StagePromotionInspection {
    use redb::ReadableDatabase as _;
    match std::fs::symlink_metadata(database_path) {
        Ok(meta) if meta.file_type().is_file() => {}
        Ok(_) => return StagePromotionInspection::Ambiguous,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return StagePromotionInspection::Unpromoted;
        }
        Err(_) => return StagePromotionInspection::Ambiguous,
    }
    let Ok(database) = redb::ReadOnlyDatabase::open(database_path) else {
        return StagePromotionInspection::Ambiguous;
    };
    let Ok(read) = database.begin_read() else {
        return StagePromotionInspection::Ambiguous;
    };
    let _resolver = crate::history_stub::HistoryResolver::register_beside(database_path, &read);
    match current_record(&read) {
        Ok(Some(_)) => StagePromotionInspection::Promoted,
        Ok(None) => match crate::follower_lifecycle::is_attached(&read) {
            Ok(_) => StagePromotionInspection::Unpromoted,
            Err(_) => StagePromotionInspection::Ambiguous,
        },
        Err(_) => StagePromotionInspection::Ambiguous,
    }
}
