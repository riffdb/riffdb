//! The one closed promotion retirement transaction (`ADR-0379`) and the two
//! steps that reach it: promotion completion (writer one, wired by WP-968) and
//! the offline catalog conversion (writer two, wired by WP-976). No path here
//! can perform a cutover, choose a frontier, or change an external receipt.
use super::*;
use crate::{
    changelog_v3_activation::HISTORY,
    changelog_v3_write::{apply_mutation, check_predecessor, table_inventory},
    error::{codec_error, commit_error, precommit_storage_error, table_error, transaction_error},
    layout::{META, META_CLEAN_CLOSE_LIFECYCLE},
    promotion_cutover::{corrupt, decode_control, retirement_of, retirement_receipt},
};
use redb::{Durability, ReadableDatabase, ReadableTable};
use riffdb_storage_api::{
    AuthoritativeNamespaceV1 as N, PromotionReceiptEvidenceV1,
    ReplicationPromotionPhaseV1 as Phase, StoredPromotionAdministrationV1 as Record,
    StoredPromotionRetirementAdministrationV1 as Retirement, proto_codec::*,
};

/// What a retirement step found and did.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PromotionRetirementOutcomeV1 {
    /// The retirement was written by this call.
    Retired,
    /// The exact retirement was already durable; nothing was written.
    AlreadyRetired,
}

/// Proof that the complete source validation of a committed catalog V3
/// promotion passed in this process under this exclusive owner (`ADR-0379`
/// decision 4). It is minted only inside this crate, at the point where
/// `reconcile_committed_promotion` has completed that validation, and it is
/// consumed by [`RedbMaintenanceStorage::retire_validated_promotion`]. No
/// decoded phase, configuration or earlier process can construct it.
pub struct ValidatedPromotionSourceV1 {
    pub(in crate::maintenance) record: Record,
}

/// Where the retirement transaction may land.
#[derive(Clone, Copy)]
pub(in crate::maintenance) enum Placement {
    /// Writer one: the roots are exactly the promotion's initial cutover state,
    /// so the retirement is the first transaction after the anchor.
    InitialCutover,
}

impl RedbMaintenanceStorage {
    /// Writer one (`ADR-0379` decision 4): retires a catalog V3 promotion whose
    /// complete source validation passed in this process, before readiness.
    ///
    /// The external attempt must be durably `Succeeded` and match the control
    /// row, the binding must validate, the roots must still be exactly the
    /// initial cutover state with no journal file, and path custody must hold.
    /// An exact existing retirement is reported unchanged, so a retry never
    /// writes a second record. Only a catalog V3 promotion is retired
    /// (ADR-0399).
    pub fn retire_validated_promotion(
        &mut self,
        validated: ValidatedPromotionSourceV1,
    ) -> Result<PromotionRetirementOutcomeV1, StorageError> {
        let record = validated.record;
        self.verify_path_custody()?;
        if record
            .attempt()
            .selection()
            .ok_or_else(corrupt)?
            .published_lineage()
            .catalog_digest()
            != riffdb_storage_api::AuthoritativeStateCatalogV3.digest()
        {
            return Err(invariant());
        }
        let inventory = self.promotion_receipts()?;
        if !inventory.receipts().iter().any(|receipt| {
            receipt.request_id() == record.attempt().request_id()
                && receipt.phase() == Phase::Succeeded
                && receipt.monotonically_extends(record.attempt())
        }) {
            return Err(corrupt());
        }
        let (retirement, outcome) = self.write_promotion_retirement(
            &record,
            PromotionReceiptEvidenceV1::Joined,
            Placement::InitialCutover,
        )?;
        // The receipt was just joined: this owner holds the retired promotion
        // with no standing finding (`ADR-0379` decision 11).
        self.promotion_receipt_finding.set_present(
            super::promotion_reconciliation::RetiredPromotionV1 {
                control: record,
                retirement,
            },
        );
        Ok(outcome)
    }

    /// The closed retirement commit (`ADR-0379` decisions 2 to 4): one durable
    /// engine commit of exactly the Audit row, its request-index row and the
    /// administration allocator under attribution `PromotionRetirement`, with
    /// its complete receipt and the advanced history roots.
    fn write_promotion_retirement(
        &self,
        record: &Record,
        evidence: PromotionReceiptEvidenceV1,
        placement: Placement,
    ) -> Result<(Retirement, PromotionRetirementOutcomeV1), StorageError> {
        let (file, marker) = self.open_promotion_files()?;
        let inspection = InspectionEngine::open(&file)?;
        self.verify_promotion_files(&file, &marker)?;
        // The tail read below must be the store's complete recovered tail:
        // permit a Standard promoted follower's empty anchored journal extent,
        // and refuse any non-empty/unrecovered journal as Unavailable.
        {
            let read = inspection.begin_read()?;
            let history = crate::changelog_v3_roots::read_checkpoint_roots(&read)?
                .ok_or_else(|| storage_error(StorageErrorKind::Unavailable))?;
            crate::RedbFollowerStore::reconcile_journal_empty_at_or_before_frontier(
                &self.database_file,
                history,
            )
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        }
        let database = inspection.into_writable(&file)?;
        let (retirement, outcome) =
            commit_promotion_retirement(&database, record, evidence, placement, &|| {
                self.verify_promotion_files(&file, &marker)
            })?;
        if matches!(outcome, PromotionRetirementOutcomeV1::Retired) {
            let read = database.begin_read().map_err(transaction_error)?;
            if let Some(after) = crate::changelog_v3_roots::read_checkpoint_roots(&read)? {
                crate::RedbFollowerStore::advance_journal_anchor_after_promotion(
                    &self.database_file,
                    after,
                )?;
            }
        }
        Ok((retirement, outcome))
    }
}

/// The retirement transaction on an engine the caller holds exclusively;
/// `verify` re-checks the caller's file custody before and after the commit.
pub(in crate::maintenance) fn commit_promotion_retirement(
    database: &redb::Database,
    record: &Record,
    evidence: PromotionReceiptEvidenceV1,
    placement: Placement,
    verify: &dyn Fn() -> Result<(), StorageError>,
) -> Result<(Retirement, PromotionRetirementOutcomeV1), StorageError> {
    let lineage = Retirement::lineage_for_control(record).map_err(|_| corrupt())?;
    let mut transaction = database.begin_write().map_err(transaction_error)?;
    transaction.set_two_phase_commit(true);
    transaction
        .set_durability(Durability::Immediate)
        .map_err(|_| invariant())?;
    retirement_edge("opened");
    let before = crate::changelog_v3_roots::validate_retained_history_for_write(&transaction)?
        .ok_or_else(corrupt)?;
    if before.lineage() != lineage {
        return Err(corrupt());
    }
    if matches!(placement, Placement::InitialCutover)
        && before
            != crate::promotion_cutover::history_in(
                record,
                &transaction
                    .open_table(crate::layout::AUDIT)
                    .map_err(table_error)?,
            )?
    {
        return Err(corrupt());
    }
    let tables = table_inventory(&transaction)?;
    let (existing, stored_control) = {
        let audit = transaction
            .open_table(crate::layout::AUDIT)
            .map_err(table_error)?;
        let index = transaction
            .open_table(crate::layout::AUDIT_BY_REQUEST)
            .map_err(table_error)?;
        let stored_control = audit
            .get(crate::keys::encode_audit_key(record.administration_sequence()).as_slice())
            .map_err(precommit_storage_error)?
            .ok_or_else(corrupt)?
            .value()
            .to_vec();
        if decode_control(&stored_control)?.as_ref() != Some(record) {
            return Err(corrupt());
        }
        (retirement_of(record, &audit, &index)?, stored_control)
    };
    if let Some(existing) = existing {
        transaction.abort().map_err(precommit_storage_error)?;
        return Ok((existing, PromotionRetirementOutcomeV1::AlreadyRetired));
    }
    let retirement = Retirement::for_control(record, &stored_control, before.tail(), evidence)
        .map_err(|_| corrupt())?;
    let receipt = retirement_receipt(&retirement)?;
    for mutation in receipt.mutations() {
        if !tables.contains(mutation.namespace().table()) {
            return Err(corrupt());
        }
        check_predecessor(&transaction, mutation)?;
    }
    // Freeze every encoded root before touching authority.
    let after = before.advance(&receipt).map_err(|_| corrupt())?;
    let encoded_receipt = receipt.encode().map_err(|_| corrupt())?;
    let encoded_history = encode_changelog_history_state_v3(after).map_err(codec_error)?;
    let allocator = encode_changelog_transaction_allocator_v3(after.expected_allocator())
        .map_err(codec_error)?;
    for mutation in receipt.mutations() {
        apply_mutation(&transaction, mutation)?;
    }
    retirement_edge("audit");
    {
        let mut history = transaction.open_table(HISTORY).map_err(table_error)?;
        if history
            .insert(
                receipt.binding().sequence.get().to_be_bytes().as_slice(),
                encoded_receipt.as_slice(),
            )
            .map_err(precommit_storage_error)?
            .is_some()
        {
            return Err(corrupt());
        }
    }
    {
        let mut meta = transaction.open_table(META).map_err(table_error)?;
        for (key, value) in [
            (N::ChangelogHistoryState, encoded_history.as_bytes()),
            (N::NextChangelogTransaction, allocator.as_bytes()),
        ] {
            meta.insert(key.metadata_key().ok_or_else(corrupt)?, value)
                .map_err(precommit_storage_error)?;
        }
        // A certificate of the earlier clean close no longer describes
        // these roots; the next open takes the complete validation.
        meta.remove(META_CLEAN_CLOSE_LIFECYCLE)
            .map_err(precommit_storage_error)?;
    }
    if crate::changelog_v3_roots::validate_retained_history_for_write(&transaction)? != Some(after)
    {
        return Err(corrupt());
    }
    retirement_edge("roots");
    verify()?;
    transaction.commit().map_err(commit_error)?;
    retirement_edge("committed");
    verify()?;
    Ok((retirement, PromotionRetirementOutcomeV1::Retired))
}

fn retirement_edge(_name: &str) {
    #[cfg(any(test, feature = "test-fixtures"))]
    if std::env::var("RIFFDB_PROMOTION_RETIREMENT_CRASH_EDGE")
        .ok()
        .as_deref()
        == Some(_name)
    {
        crate::hooks::abort_without_core_dump();
    }
}
