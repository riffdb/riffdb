//! Complete V2 source evidence under the closed physical fence transaction.
//! This reader grants neither a general writer nor production startup readiness.
use super::*;
use crate::source_validation_read::ReceiptRead;
use crate::{
    changelog_v3_activation::{HISTORY, SOURCE_HOLDS},
    changelog_v3_write::table_inventory,
    error::{precommit_storage_error, table_error},
    layout::{AUDIT, META},
};
use redb::{ReadableTable, WriteTransaction};
use riffdb_storage_api::PrimaryFenceRefusalV1 as Refusal;
use riffdb_storage_api::{
    AuthoritativeNamespaceV2, DurableCodecErrorKind, ReplicationSourceHoldKindV1,
    ReplicationSourceHoldStateV1, ReplicationSourceHoldV1, proto_codec::*,
};
use std::ops::ControlFlow;

pub(super) struct SourceState {
    pub history: ChangelogHistoryStateV3,
    pub admission: ReplicationPrimaryAdmissionV1,
    pub registration: ReplicationSourceHoldV2,
    pub allocator: AdministrationSequenceAllocator,
}

impl SourceState {
    pub(super) fn read(
        transaction: &WriteTransaction,
        request: PrimaryFenceRequestV1,
    ) -> Result<ControlFlow<Refusal, Self>, StorageError> {
        let tables = table_inventory(transaction)?;
        for namespace in [
            N::Audit,
            N::ChangelogHistory,
            N::ReplicationSourceHolds,
            N::NextAdministrationSequence,
        ] {
            if !tables.contains(namespace.table()) {
                return Err(corrupt());
            }
        }
        let meta = transaction.open_table(META).map_err(table_error)?;
        let history = *decode_changelog_history_state_v3(
            meta.get(key(N::ChangelogHistoryState)?)
                .map_err(precommit_storage_error)?
                .ok_or_else(corrupt)?
                .value(),
        )
        .map_err(codec_error)?
        .value();
        let admission_key = AuthoritativeNamespaceV2::ReplicationPrimaryAdmission
            .metadata_key()
            .ok_or_else(corrupt)?;
        let admission = decode_replication_primary_admission(
            meta.get(admission_key)
                .map_err(precommit_storage_error)?
                .ok_or_else(corrupt)?
                .value(),
        )
        .map_err(codec_error)?
        .value()
        .clone();
        let allocator = history.tail().frontier().administration().map_or(
            AdministrationSequenceAllocator::initial(),
            |head| {
                head.checked_next().map_or(
                    AdministrationSequenceAllocator::Exhausted,
                    AdministrationSequenceAllocator::next,
                )
            },
        );
        let lineage = history.lineage();
        let target = request.target();
        if !super::admission_governed(lineage)? || admission.lineage() != lineage {
            return Err(corrupt());
        }
        // Compare canonical bounded envelopes directly, without copying unchecked
        // metadata. Includes registry, catalog, both allocators and detached mode.
        for (key, expected) in transaction::source_metadata(history, allocator, &admission)? {
            let row = meta
                .get(key)
                .map_err(precommit_storage_error)?
                .ok_or_else(corrupt)?;
            transaction::validate_source_metadata_row(
                key,
                row.value(),
                expected.as_bytes(),
                lineage,
            )?;
        }
        transaction::validate_detached_follower_state(&meta)?;
        let holds = transaction.open_table(SOURCE_HOLDS).map_err(table_error)?;
        let receipts = transaction.open_table(HISTORY).map_err(table_error)?;
        let audit = transaction.open_table(AUDIT).map_err(table_error)?;
        crate::changelog_v3_roots::validate_retained_rows(history, &receipts, &holds)?;
        crate::replication_registration_links::validate(&holds, &audit, history, &receipts)?;
        validate_fences(history, &admission, &audit, &receipts)?;
        // Only a completely validated source can return a request refusal.
        // Caller-selected lineage must never turn healthy stored evidence into
        // corruption or conceal contradictory retained authority.
        if target.database_id() != lineage.database_id()
            || target.history_incarnation() != lineage.history_incarnation()
            || target.leadership_epoch() != lineage.leadership_epoch()
        {
            return Ok(ControlFlow::Break(Refusal::LineageMismatch));
        }
        let hold_key = ReplicationSourceHoldV1::storage_key_for(
            target.hold_id(),
            ReplicationSourceHoldKindV1::FollowerAcknowledgement,
        );
        let Some(row) = holds
            .get(hold_key.as_slice())
            .map_err(precommit_storage_error)?
        else {
            return Ok(ControlFlow::Break(Refusal::RegistrationMissingOrStale));
        };
        let ReplicationSourceHoldStateV1::Registered(registration) =
            *decode_replication_source_hold(row.value())
                .map_err(codec_error)?
                .value()
        else {
            return Ok(ControlFlow::Break(Refusal::RegistrationMissingOrStale));
        };
        if registration.generation() != request.generation()
            || registration.phase() == FollowerRegistrationPhaseV1::Retired
        {
            return Ok(ControlFlow::Break(Refusal::RegistrationMissingOrStale));
        }
        Ok(ControlFlow::Continue(Self {
            history,
            admission,
            registration,
            allocator,
        }))
    }
}

pub(crate) fn validate_fences(
    history: ChangelogHistoryStateV3,
    admission: &ReplicationPrimaryAdmissionV1,
    audit: &impl ReadableTable<&'static [u8], &'static [u8]>,
    receipts: &impl ReceiptRead,
) -> Result<(), StorageError> {
    let mut validation = FenceValidation::new(history, admission.clone());
    for row in audit.iter().map_err(precommit_storage_error)? {
        let (key, encoded) = row.map_err(precommit_storage_error)?;
        validation.observe(key.value(), encoded.value(), receipts)?;
    }
    validation.finish()
}

/// Same exhaustive fence census, advanced by bounded external audit pages.
pub(crate) struct FenceValidation {
    history: ChangelogHistoryStateV3,
    admission: ReplicationPrimaryAdmissionV1,
    retained: Option<StoredPrimaryFenceAdministrationV1>,
}

impl FenceValidation {
    pub(crate) fn new(
        history: ChangelogHistoryStateV3,
        admission: ReplicationPrimaryAdmissionV1,
    ) -> Self {
        Self {
            history,
            admission,
            retained: None,
        }
    }

    /// Rebind only the unchanged, completely validated native admission state.
    pub(crate) fn rebind_unchanged(
        &mut self,
        history: ChangelogHistoryStateV3,
        admission: ReplicationPrimaryAdmissionV1,
    ) -> Result<(), StorageError> {
        if history.lineage() != self.history.lineage() || admission != self.admission {
            return Err(corrupt());
        }
        self.history = history;
        Ok(())
    }

    pub(crate) fn observe(
        &mut self,
        key: &[u8],
        encoded: &[u8],
        receipts: &impl ReceiptRead,
    ) -> Result<(), StorageError> {
        let history = self.history;
        if crate::source_validation_pin::ValidationSource::is_service_audit_v3_compact_header(
            encoded,
        ) || riffdb_proto::durable::readable_record_registry()
            .peek_compact_record_type(encoded)
            .is_some_and(|record_type| !super::is_fence_record_type(record_type))
        {
            return Ok(());
        }
        let decoded = match decode_primary_fence_administration(encoded) {
            Ok(decoded) => decoded,
            Err(error) if error.kind() == DurableCodecErrorKind::UnexpectedRecordType => {
                return Ok(());
            }
            Err(error) => return Err(codec_error(error)),
        };
        let record = decoded.value();
        let lineage = history.lineage();
        if key != crate::keys::encode_audit_key(record.administration_sequence())
            || record.lineage().database_id() != lineage.database_id()
            || Some(record.administration_sequence()) > history.tail().frontier().administration()
        {
            return Err(corrupt());
        }
        if record.lineage() != lineage {
            if (
                record.lineage().history_incarnation(),
                record.lineage().leadership_epoch(),
            ) >= (lineage.history_incarnation(), lineage.leadership_epoch())
            {
                return Err(corrupt());
            }
            return Ok(());
        }
        if self.retained.is_some() {
            return Err(corrupt());
        }
        validate_fence_receipt(history, record, receipts)?;
        self.retained = Some(record.clone());
        Ok(())
    }

    pub(crate) fn finish(&self) -> Result<(), StorageError> {
        self.admission
            .validate_source_evidence(
                self.history.lineage(),
                self.history.tail().frontier().application(),
                self.retained.as_ref(),
            )
            .map_err(|_| corrupt())
    }
}

pub(crate) fn validate_fence_receipt(
    history: ChangelogHistoryStateV3,
    record: &StoredPrimaryFenceAdministrationV1,
    receipts: &impl ReceiptRead,
) -> Result<(), StorageError> {
    validate_fence_receipt_with_admission(history, record, receipts, None)
}

pub(crate) fn validate_fence_receipt_with_admission(
    history: ChangelogHistoryStateV3,
    record: &StoredPrimaryFenceAdministrationV1,
    receipts: &impl ReceiptRead,
    budget: Option<&riffdb_types::exact_provider_budget_v1::ProviderBudget>,
) -> Result<(), StorageError> {
    if record.lineage() != history.lineage()
        || Some(record.administration_sequence()) > history.tail().frontier().administration()
        || !record.observed().precedes_or_equals(history.tail())
    {
        return Err(corrupt());
    }
    crate::replication_registration_links::validate_point_with_admission(
        record.observed(),
        history,
        receipts,
        budget,
    )?;
    let expected = receipt::reconstruct(record)?;
    let actual = receipts
        .receipt(expected.binding().sequence, budget)?
        .ok_or_else(corrupt)?;
    // The same complete canonical receipt, including every mutation/preimage.
    if actual.encode().map_err(|_| corrupt())? != expected.encode().map_err(|_| corrupt())? {
        return Err(corrupt());
    }
    Ok(())
}

/// The closed shape of a receipt under the `PrimaryFence` attribution (WP-996),
/// checked for every such retained receipt as the retained walk meets it,
/// whether or not the audit census reaches a fence row: its one Audit put
/// decodes as a fence of exactly the retained chain's database, incarnation
/// and leadership epoch (ADR-0397 decision 4), and the receipt is exactly that
/// fence's canonical receipt (ADR-0260 decision 2), every mutation and
/// preimage included. The only writer is the closed fence transaction, which
/// commits a fence only in its own lineage, and every lineage change
/// re-anchors the chain, so no valid chain holds another lineage's fence. The
/// walker refuses a second fence in the same chain.
pub(crate) fn validate_retained_fence_receipt(
    receipt: &AuthoritativeTransactionV3,
    retained: ChangelogHistoryStateV3,
) -> Result<(), StorageError> {
    if receipt.attribution() != ChangelogAttributionV3::PrimaryFence {
        return Err(corrupt());
    }
    let audit = riffdb_storage_api::AuthoritativeNamespaceV3::from(N::Audit);
    let mut puts = receipt
        .mutations()
        .iter()
        .filter(|mutation| mutation.namespace() == audit);
    let (Some(put), None) = (puts.next(), puts.next()) else {
        return Err(corrupt());
    };
    let decoded = decode_primary_fence_administration(put.value().ok_or_else(corrupt)?)
        .map_err(|_| corrupt())?;
    let record = decoded.value();
    let lineage = record.lineage();
    let chain = retained.lineage();
    if lineage.database_id() != chain.database_id()
        || lineage.history_incarnation() != chain.history_incarnation()
        || lineage.leadership_epoch() != chain.leadership_epoch()
    {
        return Err(corrupt());
    }
    let expected = receipt::reconstruct(record)?;
    if receipt.encode().map_err(|_| corrupt())? != expected.encode().map_err(|_| corrupt())? {
        return Err(corrupt());
    }
    Ok(())
}

fn key(namespace: N) -> Result<&'static str, StorageError> {
    namespace.metadata_key().ok_or_else(corrupt)
}
