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
use redb::{Durability, ReadableTable};
use riffdb_storage_api::{
    AuthoritativeNamespaceV1 as N, PromotionReceiptEvidenceV1,
    ReplicationPromotionPhaseV1 as Phase, StoredPromotionAdministrationV1 as Record,
    StoredPromotionRetirementAdministrationV1 as Retirement, proto_codec::*,
};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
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
    /// Writer two: at the tail of the converted catalog V3 lineage.
    Tail,
}

impl RedbMaintenanceStorage {
    /// Writer one (`ADR-0379` decision 4): retires a catalog V3 promotion whose
    /// complete source validation passed in this process, before readiness.
    ///
    /// The external attempt must be durably `Succeeded` and match the control
    /// row, the binding must validate, the roots must still be exactly the
    /// initial cutover state with no journal file, and path custody must hold.
    /// An exact existing retirement is reported unchanged, so a retry never
    /// writes a second record. A catalog V2 promotion is refused: it keeps its
    /// earlier behaviour until ADR-0384's conversion retires it.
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
        // The tail read below must be the store's complete recovered tail.
        for path in [
            crate::journal::journal_path(&self.database_file),
            crate::journal::checkpoint_journal_path(&self.database_file),
            crate::journal::spare_journal_path(&self.database_file),
        ] {
            if path.try_exists().map_err(io_unavailable)? {
                return Err(storage_error(StorageErrorKind::Unavailable));
            }
        }
        let (file, marker) = self.open_promotion_files()?;
        let inspection = InspectionEngine::open(&file)?;
        self.verify_promotion_files(&file, &marker)?;
        let database = inspection.into_writable(&file)?;
        commit_promotion_retirement(&database, record, evidence, placement, &|| {
            self.verify_promotion_files(&file, &marker)
        })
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

impl RedbMaintenanceStorage {}

/// What the pre-cut promotion step of ADR-0384's conversion found.
pub enum PreparedPromotionConversionV1 {
    /// No database exists, the store is an attached follower, or its lineage
    /// was not created by a promotion: there is nothing to retire.
    NotApplicable,
    /// The current promotion already holds its exact retirement.
    AlreadyRetired,
    /// Joined (or accepted as lost) and completely validated in this process;
    /// ready for its retirement after the cut.
    Ready(Box<ReadyPromotionConversionV1>),
}

/// A catalog V2 promotion that passed the complete source validation in this
/// owner and whose receipt evidence was established before the cut. Held only
/// between the conversion's preparation and its post-cut commit; never
/// constructed outside this crate.
pub struct ReadyPromotionConversionV1 {
    record: Record,
    evidence: PromotionReceiptEvidenceV1,
}

impl ReadyPromotionConversionV1 {
    /// How the external receipt was established before the cut.
    #[must_use]
    pub const fn receipt_evidence(&self) -> PromotionReceiptEvidenceV1 {
        self.evidence
    }
}

impl RedbMaintenanceStorage {
    /// The pre-cut promotion step of ADR-0384's offline conversion (`ADR-0379`
    /// decisions 12 and 13). The node is stopped and this is its exclusive
    /// maintenance owner. Writes no logical row and no marker.
    ///
    /// For an unretired catalog V2 promotion it joins the exact `Succeeded`
    /// receipt, or, only when `accept_missing_receipt` is the operator's
    /// explicit acceptance and no promotion receipt of any kind is present,
    /// records the evidence as `AbsentAccepted`. It then runs the complete
    /// source validation itself, in this process, whatever phase the receipt
    /// names. A present receipt is joined or it refuses; it is never ignored.
    pub fn prepare_promotion_conversion(
        &mut self,
        inputs: StartupValidationInputs,
        cancellation: Arc<AtomicBool>,
        accept_missing_receipt: bool,
    ) -> Result<PreparedPromotionConversionV1, StorageError> {
        use crate::promotion_cutover::CurrentPromotion;
        self.reconciled_promotion = None;
        self.verify_path_custody()?;
        match fs::symlink_metadata(&self.database_file) {
            Ok(metadata) if metadata.file_type().is_file() && metadata.len() > 0 => {}
            Ok(metadata) if metadata.file_type().is_file() => {
                return Ok(PreparedPromotionConversionV1::NotApplicable);
            }
            Ok(_) => return Err(corrupt()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(PreparedPromotionConversionV1::NotApplicable);
            }
            Err(error) => return Err(io_unavailable(error)),
        }
        let publication =
            super::native_publication::IntentInventory::read(&self.receipts_directory_guard)?;
        if publication.current.is_some() || publication.temporary_name().is_some() {
            // An unfinished native publication owns the next engine open.
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        if !matches!(
            crate::format_preflight::preflight_durable_format_path(&self.database_file),
            Ok(crate::RedbDurableFormatPreflight::OpenCurrent
                | crate::RedbDurableFormatPreflight::OnlineCompatibleAdvance { .. })
        ) {
            return Err(storage_error(StorageErrorKind::IncompatibleFormat));
        }
        let (file, marker) = self.open_admissible_promotion_files()?;
        let record = {
            let database = InspectionEngine::open(&file)?;
            self.verify_admissible_promotion_files(&file, &marker)?;
            let read = database.begin_read()?;
            let _resolver =
                crate::history_stub::HistoryResolver::register_beside(&self.database_file, &read);
            if crate::follower_lifecycle::is_attached(&read)? {
                return Ok(PreparedPromotionConversionV1::NotApplicable);
            }
            let record = match crate::promotion_cutover::current_promotion(&read)? {
                CurrentPromotion::None => {
                    return Ok(PreparedPromotionConversionV1::NotApplicable);
                }
                CurrentPromotion::Retired(..) => {
                    return Ok(PreparedPromotionConversionV1::AlreadyRetired);
                }
                CurrentPromotion::Unretired(record) => record,
            };
            // An unretired catalog V3 promotion is completed by its own
            // writer, never by a conversion.
            if record
                .attempt()
                .selection()
                .ok_or_else(corrupt)?
                .published_lineage()
                .catalog_digest()
                != riffdb_storage_api::AuthoritativeStateCatalogV2.digest()
            {
                return Err(storage_error(StorageErrorKind::Unavailable));
            }
            PromotionValidationBinding {
                record: record.clone(),
            }
            .validate(&read)?;
            record
        };
        self.verify_admissible_promotion_files(&file, &marker)?;
        let evidence = self.conversion_receipt_evidence(&record, accept_missing_receipt)?;
        if cancellation.load(Ordering::Acquire) {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        // The complete source validation, in this process, while the store
        // stays privately bound to its promotion (`ADR-0379` decision 12).
        {
            let binding = Arc::new(PromotionValidationBinding {
                record: record.clone(),
            });
            let store = crate::RedbStore::open_reconciled_promotion(
                &self.database_file,
                &file,
                binding,
                crate::RedbCommitProfile::Hardened,
                crate::store::default_changelog_port(),
            )?;
            drop(crate::startup::validate_reconciled_promotion(
                store,
                inputs,
                Arc::clone(&cancellation),
            )?);
        }
        self.verify_admissible_promotion_files(&file, &marker)?;
        if cancellation.load(Ordering::Acquire) {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        Ok(PreparedPromotionConversionV1::Ready(Box::new(
            ReadyPromotionConversionV1 { record, evidence },
        )))
    }

    /// The post-cut promotion step of ADR-0384's conversion: writes the
    /// retirement of a prepared promotion at the tail of the converted catalog
    /// V3 lineage, which must equal the promotion's lineage with the catalog V3
    /// digest. The receipt evidence established before the cut must still
    /// hold. For `AbsentAccepted` the loss acknowledgement is then written.
    /// The format marker must be current. A repeated call reports
    /// `AlreadyRetired` and completes the acknowledgement.
    pub fn commit_promotion_conversion(
        &mut self,
        prepared: ReadyPromotionConversionV1,
    ) -> Result<PromotionRetirementOutcomeV1, StorageError> {
        self.verify_path_custody()?;
        if !matches!(
            crate::format_preflight::preflight_durable_format_path(&self.database_file),
            Ok(crate::RedbDurableFormatPreflight::OpenCurrent)
        ) {
            return Err(storage_error(StorageErrorKind::IncompatibleFormat));
        }
        if self.conversion_receipt_evidence(
            &prepared.record,
            prepared.evidence == PromotionReceiptEvidenceV1::AbsentAccepted,
        )? != prepared.evidence
        {
            return Err(corrupt());
        }
        let (retirement, outcome) =
            self.write_promotion_retirement(&prepared.record, prepared.evidence, Placement::Tail)?;
        if retirement.receipt_evidence() == PromotionReceiptEvidenceV1::AbsentAccepted {
            self.write_receipt_loss_acknowledgement(&retirement)?;
        }
        Ok(outcome)
    }

    /// The receipt evidence of a conversion: the exact `Succeeded` receipt
    /// joined, or, only on explicit acceptance with no promotion receipt of
    /// any kind present, `AbsentAccepted`. Anything else refuses.
    pub(in crate::maintenance) fn conversion_receipt_evidence(
        &self,
        record: &Record,
        accept_missing_receipt: bool,
    ) -> Result<PromotionReceiptEvidenceV1, StorageError> {
        let inventory = self.promotion_receipts()?;
        if inventory.receipts().is_empty() {
            return if accept_missing_receipt {
                Ok(PromotionReceiptEvidenceV1::AbsentAccepted)
            } else {
                Err(corrupt())
            };
        }
        if accept_missing_receipt {
            // A present receipt is joined or it fences; it is never waived.
            return Err(invariant());
        }
        let attempt = inventory
            .receipts()
            .iter()
            .find(|receipt| receipt.request_id() == record.attempt().request_id())
            .filter(|receipt| receipt.monotonically_extends(record.attempt()))
            .ok_or_else(corrupt)?;
        // Every other attempt must be terminal, and none may be another
        // promotion's success: that promotion is unreconciled against this
        // store, which the conversion host (WP-956) does not check itself.
        if inventory.receipts().iter().any(|other| {
            !other.is_terminal()
                || (other.request_id() != record.attempt().request_id()
                    && other.phase() == Phase::Succeeded)
        }) {
            return Err(corrupt());
        }
        if attempt.phase() != Phase::Succeeded {
            // An interrupted promotion is finished by the earlier release's
            // own recovery, which publishes the remaining external phases.
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        Ok(PromotionReceiptEvidenceV1::Joined)
    }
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
