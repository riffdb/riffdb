//! Closed offline transaction under the existing exclusive maintenance owner.
use super::*;
use crate::{
    changelog_v3_activation::{HISTORY, SOURCE_HOLDS},
    changelog_v3_write::{apply_mutation, check_predecessor, table_inventory},
    error::{codec_error, commit_error, precommit_storage_error, table_error, transaction_error},
    layout::META,
    promotion_cutover::{corrupt, history_of, receipt_with},
};
use redb::{Durability, ReadableTable};
use riffdb_storage_api::{
    AuthoritativeNamespaceV1 as N, AuthoritativeStateCatalogV3, ChangelogHistoryStateV3,
    NativeTransitionEnvelopeBytesV1, ReplicationAuthorityClassV1, ReplicationPrimaryAdmissionV1,
    ReplicationPromotionReceiptV1, ReplicationTransferV1, SourceInheritanceAdministrationPartsV1,
    SourceInheritanceAdministrationV1, SourceInheritanceCauseV1,
    SourceInheritancePredecessorScalarsV1, StoredPromotionAdministrationV1, proto_codec::*,
};
use riffdb_types::{ProjectionSourceWorkingBudgetV1, ServiceIngressKindV1, Timestamp};

impl RedbMaintenanceStorage {
    /// The exact control record of a promotion attempt whose selection is
    /// recorded, derived by this native owner (ADR-0395 decision 3). A catalog
    /// V3 lossless switchover carries a reference to the fact that minted its
    /// incarnation, read from this store's Audit rows at the source history's
    /// anchor and checked by digest; every other promotion's record is a pure
    /// function of the attempt. No caller supplies the item count or the
    /// reference. Reads only; grants no cutover. A record the attempt cannot
    /// assign, such as one past the administration allocator, is reported as
    /// `SequenceExhausted`.
    pub fn promotion_record(
        &self,
        attempt: ReplicationPromotionReceiptV1,
        timestamp: Timestamp,
        ingress: ServiceIngressKindV1,
    ) -> Result<StoredPromotionAdministrationV1, StorageError> {
        let selection = attempt.selection().ok_or_else(corrupt)?;
        let published = selection.published_lineage();
        if published.catalog_digest() != AuthoritativeStateCatalogV3.digest()
            || !selection.is_lossless_switchover()
        {
            return StoredPromotionAdministrationV1::new(attempt, timestamp, ingress)
                .map_err(|_| storage_error(StorageErrorKind::SequenceExhausted));
        }
        self.verify_path_custody()?;
        let (file, marker) = self.open_admissible_promotion_files()?;
        let reference = {
            let engine = InspectionEngine::open(&file)?;
            self.verify_admissible_promotion_files(&file, &marker)?;
            let read = engine.begin_read()?;
            let audit = read.open_table(crate::layout::AUDIT).map_err(table_error)?;
            switchover_reference(&audit, selection)?
        };
        self.verify_admissible_promotion_files(&file, &marker)?;
        StoredPromotionAdministrationV1::new_catalog_bound(
            attempt,
            timestamp,
            ingress,
            Some(reference),
        )
        .map_err(|_| storage_error(StorageErrorKind::SequenceExhausted))
    }

    /// Storage-internal cutover only: the server must already own fresh policy,
    /// authenticated source proof and a drained receiver with all readers closed.
    /// Decoded attempt metadata provides none of those capabilities. This owner
    /// changes no external phase and grants no application readiness. Ordinary
    /// source opens remain refused until committed receipt reconciliation exists.
    pub fn apply_promotion_cutover(
        &mut self,
        record: &StoredPromotionAdministrationV1,
    ) -> Result<(), StorageError> {
        self.verify_path_custody()?;
        let inventory = self.promotion_receipts()?;
        if inventory
            .receipts()
            .iter()
            .find(|r| r.request_id() == record.attempt().request_id())
            != Some(record.attempt())
        {
            return Err(corrupt());
        }
        for attempt in inventory.receipts() {
            use riffdb_storage_api::ReplicationPromotionPhaseV1 as Phase;
            if matches!(
                attempt.phase(),
                Phase::CutoverCommitted | Phase::Validated | Phase::Succeeded
            ) || (!attempt.is_terminal()
                && attempt.request().operation_id() != record.attempt().request().operation_id())
            {
                return Err(corrupt());
            }
        }
        let name = self.database_file.file_name().ok_or_else(invariant)?;
        let file = self
            .database_parent_guard
            .open_file_read_write(name)?
            .into_std();
        let marker_path = crate::durable_format_marker_path(&self.database_file);
        let marker_name = marker_path.file_name().ok_or_else(invariant)?;
        let mut marker = self
            .database_parent_guard
            .open_file(marker_name)?
            .into_std();
        super::super::path_guard::check_current_marker(&mut marker)?;
        if !self
            .database_parent_guard
            .regular_file_matches(name, &file)?
        {
            return Err(corrupt());
        }
        // ADR-0422 decision 7: replay any unmaterialized Standard follower
        // journal frames before checking cutover state or writing the promotion
        // receipt.
        crate::RedbFollowerStore::materialize_journal_if_present(&self.database_file)?;
        if !self
            .database_parent_guard
            .regular_file_matches(name, &file)?
        {
            return Err(corrupt());
        }
        // Every refusal is decided before the store is opened for writing: a
        // cleanly closed store is inspected read-only and a refusal writes no
        // byte of it; only a store needing engine repair is opened writable
        // first, and that repair rebuilds allocator state only.
        let inspection = InspectionEngine::open(&file)?;
        if !self
            .database_parent_guard
            .regular_file_matches(name, &file)?
        {
            return Err(corrupt());
        }
        let (inspected, fact) = inspect_cutover(&inspection, &self.database_file, record)?;
        let catalog = inspected.lineage().catalog_digest();
        // create_file consumes an already pinned existing file. It cannot create
        // or follow a substituted database pathname.
        let database = inspection.into_writable(&file)?;
        let mut transaction = database.begin_write().map_err(transaction_error)?;
        transaction.set_two_phase_commit(true);
        transaction
            .set_durability(Durability::Immediate)
            .map_err(|_| invariant())?;
        edge("opened");
        // This owner holds the maintenance `owner.lock`, which riffdbd and every
        // other maintenance owner take before writing the store, so no writer
        // runs between inspection and this transaction. The pin does not
        // exclude writers. Bind the inspected state by its roots rather than
        // repeating the full history, audit and segment scans.
        if crate::changelog_v3_roots::read_checkpoint_roots_for_write(&transaction)?
            != Some(inspected)
        {
            return Err(corrupt());
        }
        edge("roots-read");
        // The commit itself reads the referenced fact and checks it on this
        // transaction (ADR-0395 decision 3), not only on the inspection.
        if fact.is_none() && catalog == AuthoritativeStateCatalogV3.digest() {
            let audit = transaction
                .open_table(crate::layout::AUDIT)
                .map_err(table_error)?;
            check_switchover_reference(&audit, record)?;
        }
        edge("follower-checked");
        let tables = table_inventory(&transaction)?;
        let receipt = receipt_with(record, fact.as_deref())?;
        edge("receipt-built");
        let after = history_of(record, &receipt)?;
        // Only a catalog V3 store is promoted (ADR-0399).
        if after.lineage().catalog_digest() != AuthoritativeStateCatalogV3.digest() {
            return Err(corrupt());
        }
        // Predecessor checks stay with the writes they guard.
        for mutation in receipt.mutations() {
            if !tables.contains(mutation.namespace().table()) {
                return Err(corrupt());
            }
            check_predecessor(&transaction, mutation)?;
        }
        // Freeze every encoded new root before touching authority.
        let encoded_receipt = receipt.encode().map_err(|_| corrupt())?;
        let encoded_history = encode_changelog_history_state_v3(after).map_err(codec_error)?;
        let allocator = encode_changelog_transaction_allocator_v3(after.expected_allocator())
            .map_err(codec_error)?;
        // The promoted store keeps its instance identity (ADR-0398 decision 3).
        let detached = encode_replication_follower_state_v3(
            crate::follower_lifecycle::current_for_write(&transaction)?.into_detached(),
        )
        .map_err(codec_error)?;
        // Catalog V3 writes Active admission revision 2 (ADR-0325 decision 9).
        let admission = encode_replication_primary_admission(
            &ReplicationPrimaryAdmissionV1::active_catalog_bound(after.lineage())
                .map_err(|_| corrupt())?,
        )
        .map_err(codec_error)?;
        let epoch =
            encode_leadership_epoch_v1(after.lineage().leadership_epoch()).map_err(codec_error)?;
        edge("preflight");
        // A catalog V3 anchor attributes every stamp it changes in its own
        // mutations: a promotion that mints an incarnation carries the
        // incarnation, source allocator and watermark stamps, and a lossless
        // switchover changes none (ADR-0395 decision 2).
        edge("incarnation");
        for mutation in receipt.mutations() {
            apply_mutation(&transaction, mutation)?;
        }
        edge("audit");
        if !transaction.delete_table(HISTORY).map_err(table_error)?
            || !transaction
                .delete_table(SOURCE_HOLDS)
                .map_err(table_error)?
        {
            return Err(corrupt());
        }
        drop(transaction.open_table(SOURCE_HOLDS).map_err(table_error)?);
        {
            let mut meta = transaction.open_table(META).map_err(table_error)?;
            for namespace in N::ALL {
                if namespace.class()
                    == ReplicationAuthorityClassV1::ReplicationControl(
                        ReplicationTransferV1::SourceOnly,
                    )
                    && let Some(key) = namespace.metadata_key()
                {
                    meta.remove(key).map_err(precommit_storage_error)?;
                }
            }
            for (key, value) in [
                (key(N::ReplicationFollowerState)?, detached.as_bytes()),
                (crate::primary_admission_roots::key()?, admission.as_bytes()),
                (key(N::LeadershipEpoch)?, epoch.as_bytes()),
                (key(N::ChangelogHistoryState)?, encoded_history.as_bytes()),
                (key(N::NextChangelogTransaction)?, allocator.as_bytes()),
            ] {
                meta.insert(key, value).map_err(precommit_storage_error)?;
            }
        }
        edge("lineage");
        let anchor_key = after.anchor().sequence().get().to_be_bytes();
        transaction
            .open_table(HISTORY)
            .map_err(table_error)?
            .insert(anchor_key.as_slice(), encoded_receipt.as_slice())
            .map_err(precommit_storage_error)?;
        if crate::changelog_v3_roots::read_checkpoint_roots_for_write(&transaction)? != Some(after)
        {
            return Err(corrupt());
        }
        edge("anchor");
        self.verify_path_custody()?;
        if !self
            .database_parent_guard
            .regular_file_matches(name, &file)?
        {
            return Err(corrupt());
        }
        super::super::path_guard::check_current_marker(&mut marker)?;
        if !self
            .database_parent_guard
            .regular_file_matches(marker_name, &marker)?
        {
            return Err(corrupt());
        }
        transaction.commit().map_err(commit_error)?;
        // ADR-0422 decision 7: advance the existing follower journal extent's
        // anchor to the promoted tail so the promoted primary continues in the
        // same extent after the anchor.
        crate::RedbFollowerStore::advance_journal_anchor_after_promotion(
            &self.database_file,
            after,
        )?;
        // ADR-0392 D9: a Fork promotion changes history_incarnation; rewrite an
        // existing sidecar's binding after the commit (Continue keeps both).
        if after.lineage().history_incarnation() != inspected.lineage().history_incarnation() {
            let prev_binding = riffdb_storage_api::StoredSidecarBindingV1::new(
                inspected.lineage().database_id(),
                inspected.lineage().history_incarnation(),
            )
            .map_err(|_| corrupt())?;
            let next_binding = riffdb_storage_api::StoredSidecarBindingV1::new(
                after.lineage().database_id(),
                after.lineage().history_incarnation(),
            )
            .map_err(|_| corrupt())?;
            crate::derived::binding::rewrite_sidecar_binding_if_present(
                &self.database_file,
                Some(prev_binding),
                next_binding,
            )?;
        }
        edge("committed");
        self.verify_path_custody()?;
        if !self
            .database_parent_guard
            .regular_file_matches(name, &file)?
        {
            return Err(corrupt());
        }
        super::super::path_guard::check_current_marker(&mut marker)?;
        if !self
            .database_parent_guard
            .regular_file_matches(marker_name, &marker)?
        {
            return Err(corrupt());
        }
        Ok(())
    }
}

/// Decides every refusal of a promotion cutover on a read transaction and
/// returns the inspected history roots the write phase binds to and, for a
/// catalog V3 promotion that mints an incarnation, its encoded inheritance fact.
fn inspect_cutover(
    engine: &InspectionEngine,
    path: &Path,
    record: &StoredPromotionAdministrationV1,
) -> Result<(ChangelogHistoryStateV3, Option<Vec<u8>>), StorageError> {
    engine.validate_follower_open(path, crate::RedbCommitProfile::Standard)?;
    let transaction = engine.begin_read()?;
    let before =
        crate::changelog_v3_roots::read_checkpoint_roots_for_registry_completion(&transaction)?
            .ok_or_else(corrupt)?;
    crate::RedbFollowerStore::verify_journal_empty_at_frontier(path, before)?;
    let selected = record.attempt().selection().ok_or_else(corrupt)?;
    let catalog = before.lineage().catalog_digest();
    if before.lineage() != selected.evidence().source_history().lineage()
        || before.tail() != selected.applied()
        || catalog != AuthoritativeStateCatalogV3.digest()
    {
        return Err(corrupt());
    }
    let fact = if selected.is_lossless_switchover() {
        // The reference is copied or derived from the predecessor anchor and
        // its target read and checked here; a decoded reference alone confers
        // nothing (ADR-0395 decision 3).
        let audit = transaction
            .open_table(crate::layout::AUDIT)
            .map_err(table_error)?;
        check_switchover_reference(&audit, record)?;
        None
    } else {
        Some(promotion_inheritance_fact(&transaction, before, record)?)
    };
    let deferred_watermark = {
        let meta = transaction.open_table(META).map_err(table_error)?;
        let follower = decode_replication_follower_state_v3(
            meta.get(key(N::ReplicationFollowerState)?)
                .map_err(precommit_storage_error)?
                .ok_or_else(corrupt)?
                .value(),
        )
        .map_err(codec_error)?;
        if !matches!(follower.value().attached_state(), Some((lineage, applied, _))
            if lineage == before.lineage() && applied == before.tail())
            || crate::primary_admission_roots::read(&meta)?.is_some()
        {
            return Err(corrupt());
        }
        crate::deferred_rows::read_watermark(&meta)?
    };
    let tables = table_inventory(&transaction)?;
    // A request ID must never acquire another lifecycle, including command
    // audits represented by command segments instead of physical audit rows.
    let prefix = crate::keys::encode_audit_by_request_prefix(record.attempt().request_id());
    if !tables.contains(redb::TableHandle::name(&crate::layout::AUDIT_BY_REQUEST))
        || !tables.contains(redb::TableHandle::name(&crate::layout::COMMITS))
        || !tables.contains(redb::TableHandle::name(&crate::layout::COMMAND_LOCATORS))
    {
        return Err(corrupt());
    }
    {
        let table = transaction
            .open_table(crate::layout::AUDIT_BY_REQUEST)
            .map_err(table_error)?;
        if let Some(row) = table
            .range(prefix.as_slice()..)
            .map_err(precommit_storage_error)?
            .next()
        {
            let (key, _) = row.map_err(precommit_storage_error)?;
            if key.value().starts_with(&prefix) {
                return Err(corrupt());
            }
        }
    }
    {
        let locator_prefix = crate::command_locators::encode_key(
            riffdb_storage_api::CommandDerivedIndexKindV1::AuditRequest,
            &prefix,
        );
        let locators = transaction
            .open_table(crate::layout::COMMAND_LOCATORS)
            .map_err(table_error)?;
        if let Some(row) = locators
            .range(locator_prefix.as_slice()..)
            .map_err(precommit_storage_error)?
            .next()
        {
            let (key, _) = row.map_err(precommit_storage_error)?;
            if key.value().starts_with(&locator_prefix) {
                return Err(corrupt());
            }
        }
    }
    if let Some(first) = deferred_watermark
        .and_then(|watermark| watermark.checked_add(1))
        .and_then(riffdb_types::CommitSequence::new)
    {
        let start = crate::keys::encode_application_sequence_key(first);
        let commits = transaction
            .open_table(crate::layout::COMMITS)
            .map_err(table_error)?;
        for entry in commits
            .range(start.as_slice()..)
            .map_err(precommit_storage_error)?
        {
            let (_, value) = entry.map_err(precommit_storage_error)?;
            let resolved = crate::history_stub::resolve_commits_value(value.value())?;
            if let Some(segment) = crate::command_locators::decode_commits_segment(&resolved)?
                && segment.manifest().entries().iter().any(|row| {
                    row.kind() == riffdb_storage_api::CommandDerivedIndexKindV1::AuditRequest
                        && row.exact_key().starts_with(&prefix)
                })
            {
                return Err(corrupt());
            }
        }
    }
    let receipt = receipt_with(record, fact.as_deref())?;
    history_of(record, &receipt)?;
    for mutation in receipt.mutations() {
        if !tables.contains(mutation.namespace().table()) {
            return Err(corrupt());
        }
        check_predecessor(&transaction, mutation)?;
    }
    Ok((before, fact))
}

/// A catalog V3 lossless switchover record's field 17 must equal the
/// reference this store's Audit rows derive for its selection.
fn check_switchover_reference(
    audit: &impl redb::ReadableTable<&'static [u8], &'static [u8]>,
    record: &StoredPromotionAdministrationV1,
) -> Result<(), StorageError> {
    let selected = record.attempt().selection().ok_or_else(corrupt)?;
    if !selected.is_lossless_switchover()
        || record.incarnation_fact() != Some(switchover_reference(audit, selected)?)
    {
        return Err(corrupt());
    }
    Ok(())
}

/// The field-17 reference of a catalog V3 lossless switchover: the fact that
/// minted the source history's incarnation, resolved from its anchor with at
/// most four point reads and checked by digest (ADR-0395 decision 3).
fn switchover_reference(
    audit: &impl redb::ReadableTable<&'static [u8], &'static [u8]>,
    selection: &riffdb_storage_api::ReplicationPromotionSelectionV1,
) -> Result<riffdb_storage_api::PromotionIncarnationFactReferenceV1, StorageError> {
    let source = selection.evidence().source_history();
    let fact = crate::native_source_fresh::inheritance::read_minting_fact(
        audit,
        source.anchor(),
        &ProjectionSourceWorkingBudgetV1::new(),
    )
    .map_err(|_| corrupt())?;
    if fact.database_id != source.lineage().database_id()
        || fact.history_incarnation != source.lineage().history_incarnation()
    {
        return Err(corrupt());
    }
    Ok(fact.reference)
}

/// The promotion inheritance fact of a catalog V3 failover (ADR-0326 decisions
/// 11 to 15, ADR-0395 decision 1, ADR-0392 decision 14), built from the store
/// as found: the exact predecessor history, the original catalog origin reached
/// from its anchor, the selection commitment, an empty witness list and the
/// exact predecessor scalars. Inherited projection source namespaces remain
/// intact without rewriting source IDs, while `Fork` installs `Next(1)` for the
/// new incarnation.
fn promotion_inheritance_fact(
    transaction: &redb::ReadTransaction,
    before: ChangelogHistoryStateV3,
    record: &StoredPromotionAdministrationV1,
) -> Result<Vec<u8>, StorageError> {
    use crate::native_source_fresh::inheritance as recipe;
    let selection = record.attempt().selection().ok_or_else(corrupt)?;
    let budget = ProjectionSourceWorkingBudgetV1::new();
    let read = |key: &str| -> Result<Option<Box<[u8]>>, StorageError> {
        let meta = transaction.open_table(META).map_err(table_error)?;
        Ok(meta
            .get(key)
            .map_err(precommit_storage_error)?
            .map(|value| Box::<[u8]>::from(value.value())))
    };
    let source_allocator = read("projection_checkpoint_ordinal/v1")?.ok_or_else(corrupt)?;
    let incarnation = read(crate::layout::META_HISTORY_INCARNATION)?.ok_or_else(corrupt)?;
    let registry = read(crate::layout::META_RECORD_REGISTRY)?.ok_or_else(corrupt)?;
    let watermark = read(crate::layout::META_RETENTION_WATERMARK)?;
    let original_origin = {
        let audit = transaction
            .open_table(crate::layout::AUDIT)
            .map_err(table_error)?;
        let minted =
            recipe::read_minting_fact(&audit, before.anchor(), &budget).map_err(|_| corrupt())?;
        if minted.database_id != before.lineage().database_id()
            || minted.history_incarnation != before.lineage().history_incarnation()
        {
            return Err(corrupt());
        }
        minted.original_origin
    };
    // The anchor binding is the promotion receipt's own, without recursion.
    let binding = riffdb_storage_api::AuthoritativeTransactionBindingV3 {
        database_id: selection.published_lineage().database_id(),
        history_incarnation: selection.published_lineage().history_incarnation(),
        predecessor: None,
        sequence: riffdb_storage_api::ChangelogTransactionSequence::new(1).ok_or_else(corrupt)?,
        predecessor_frontier: selection.applied().frontier(),
        covered_frontier: record.covered_frontier(),
        prior_history_hash: [0; 32],
    };
    let fact = SourceInheritanceAdministrationV1::new(SourceInheritanceAdministrationPartsV1 {
        administration_sequence: record.inheritance_sequence().ok_or_else(corrupt)?,
        cause: SourceInheritanceCauseV1::Promotion,
        predecessor_history: before,
        successor_lineage: selection.published_lineage(),
        anchor_binding: binding,
        original_origin,
        authorized_selection: recipe::promotion_selection_commitment(selection)?,
        witnesses: Box::new([]),
        predecessor_scalars: SourceInheritancePredecessorScalarsV1 {
            source_allocator: Some(
                NativeTransitionEnvelopeBytesV1::new(source_allocator).map_err(|_| corrupt())?,
            ),
            incarnation: Some(
                NativeTransitionEnvelopeBytesV1::new(incarnation).map_err(|_| corrupt())?,
            ),
            registry: Some(NativeTransitionEnvelopeBytesV1::new(registry).map_err(|_| corrupt())?),
            watermark: watermark
                .map(NativeTransitionEnvelopeBytesV1::new)
                .transpose()
                .map_err(|_| corrupt())?,
        },
    })
    .map_err(|_| corrupt())?;
    let fact = budget
        .reserve(recipe::inheritance_work_bound()?)
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?
        .settle_owned_value(fact)
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
    let encoded = encode_source_inheritance_admitted_v1(&fact, &budget)
        .map_err(recipe::source_decode_error)?;
    Ok(encoded.as_bytes().to_vec())
}

fn key(namespace: N) -> Result<&'static str, StorageError> {
    namespace.metadata_key().ok_or_else(corrupt)
}
fn edge(_name: &str) {
    #[cfg(test)]
    if std::env::var_os("RIFFDB_PROMOTION_CUTOVER_TRACE").is_some() {
        eprintln!("promotion edge: {_name}");
    }
    #[cfg(any(test, feature = "test-fixtures"))]
    if std::env::var("RIFFDB_PROMOTION_CUTOVER_CRASH_EDGE")
        .ok()
        .as_deref()
        == Some(_name)
    {
        crate::hooks::abort_without_core_dump();
    }
}
