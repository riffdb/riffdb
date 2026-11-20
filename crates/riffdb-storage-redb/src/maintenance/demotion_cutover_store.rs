//! Closed offline conversion of a drained primary database into an attached
//! follower at the lossless switchover handoff anchor (`ADR-0353` Decision 3).

use super::*;
use crate::{
    changelog_v3_activation::{HISTORY, SOURCE_HOLDS},
    changelog_v3_write::{apply_mutation, check_predecessor, table_inventory},
    error::{
        codec_error, commit_error, database_error, precommit_storage_error, table_error,
        transaction_error,
    },
    layout::{
        AUDIT, AUDIT_BY_REQUEST, AUDIT_BY_REQUEST_LOCATORS, COMMITS, META,
        META_ADMINISTRATION_SEQUENCE, META_CLEAN_CLOSE_LIFECYCLE, META_VALIDATED_PREFIX_CHECKPOINT,
        VALIDATED_PREFIX_ENTITY_HEADS,
    },
    promotion_cutover::corrupt,
};
use redb::{Durability, ReadableDatabase, ReadableTable};
use riffdb_storage_api::{
    AdministrationSequenceAllocator, AuthoritativeNamespaceV1 as N, AuthoritativeNamespaceV3,
    AuthoritativeStateCatalogV2, AuthoritativeTransactionV3, ChangelogAttributionV3,
    ChangelogHistoryPointV3, ChangelogHistoryStateV3, ChangelogLineageV3,
    ReplicationAuthorityClassV1, ReplicationFollowerStateV3, ReplicationSourceHoldIdV1,
    ReplicationTransferV1, proto_codec::*,
};

impl RedbMaintenanceStorage {
    /// Converts a drained, closed former-primary database at `expected_handoff`
    /// into an attached follower at the promoted successor primary's `anchor_point`
    /// (`S_handoff.sequence() + 1`) without wiping disk or re-bootstrapping
    /// (`ADR-0353` Decision 3).
    pub fn apply_demotion_to_attached_follower(
        &mut self,
        expected_handoff: ChangelogHistoryPointV3,
        new_lineage: ChangelogLineageV3,
        _hold_id: ReplicationSourceHoldIdV1,
        encoded_promotion_anchor_receipt: &[u8],
    ) -> Result<ChangelogHistoryPointV3, StorageError> {
        self.verify_path_custody()?;

        // If the closed former primary used Standard (Group) commit profile and
        // still has an uncheckpointed journal suffix, replay and checkpoint it
        // into redb tables via Hardened open before opening raw Database::builder().
        let has_journal_sidecar = [
            crate::journal::journal_path(&self.database_file),
            crate::journal::checkpoint_journal_path(&self.database_file),
            crate::journal::spare_journal_path(&self.database_file),
        ]
        .iter()
        .any(|p| p.exists());
        if has_journal_sidecar {
            let store = crate::RedbStore::open_with_commit_profile(
                &self.database_file,
                crate::RedbCommitProfile::Hardened,
            )?;
            drop(store);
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
        super::super::path_guard::check_admissible_marker(&mut marker)?;
        if !self
            .database_parent_guard
            .regular_file_matches(name, &file)?
        {
            return Err(corrupt());
        }
        let database = redb::Database::builder()
            .create_file(file.try_clone().map_err(io_unavailable)?)
            .map_err(database_error)?;
        let read_for_extents = database.begin_read().map_err(transaction_error)?;
        let _extent_resolver = crate::history_stub::HistoryResolver::register_beside(
            &self.database_file,
            &read_for_extents,
        );
        drop(read_for_extents);

        let mut transaction = database.begin_write().map_err(transaction_error)?;
        transaction.set_two_phase_commit(true);
        transaction
            .set_durability(Durability::Immediate)
            .map_err(|_| invariant())?;

        let before = crate::changelog_v3_roots::validate_retained_history_for_write(&transaction)?
            .ok_or_else(corrupt)?;
        if before.tail().sequence() < expected_handoff.sequence()
            || before.lineage().database_id() != new_lineage.database_id()
            || before.lineage().history_incarnation() != new_lineage.history_incarnation()
            || before.lineage().leadership_epoch().checked_next()
                != Some(new_lineage.leadership_epoch())
            || before.lineage().catalog_digest() != AuthoritativeStateCatalogV2.digest()
            || new_lineage.catalog_digest() != AuthoritativeStateCatalogV2.digest()
        {
            return Err(corrupt());
        }

        let promotion_receipt =
            AuthoritativeTransactionV3::decode(encoded_promotion_anchor_receipt)
                .map_err(|_| corrupt())?;
        let handoff_seq = promotion_receipt
            .binding()
            .predecessor
            .ok_or_else(corrupt)?;
        let handoff_point = ChangelogHistoryPointV3::new(
            handoff_seq,
            promotion_receipt.binding().prior_history_hash,
            promotion_receipt.binding().predecessor_frontier,
        );
        if promotion_receipt.attribution() != ChangelogAttributionV3::Promotion
            || promotion_receipt.binding().database_id != new_lineage.database_id()
            || promotion_receipt.binding().history_incarnation != new_lineage.history_incarnation()
            || promotion_receipt.binding().sequence
                != handoff_seq.checked_next().ok_or_else(corrupt)?
            || handoff_seq > before.tail().sequence()
            || handoff_point.frontier().application() != before.tail().frontier().application()
        {
            return Err(corrupt());
        }
        // F-08: Verify `promotion_receipt` is byte-for-byte identical to the
        // canonical `promotion_cutover::receipt(&record)` derived from its
        // `StoredPromotionAdministrationV1` record (blocking arbitrary entity,
        // capability, or contract mutations injected via Phase 2 demotion).
        let promotion_record = promotion_receipt
            .mutations()
            .iter()
            .filter(|mutation| mutation.namespace() == N::Audit)
            .find_map(|mutation| {
                mutation
                    .value()
                    .and_then(|bytes| decode_promotion_administration_v1(bytes).ok())
                    .map(|decoded| decoded.value().clone())
            })
            .ok_or_else(corrupt)?;
        let promotion_selection = promotion_record.attempt().selection().ok_or_else(corrupt)?;
        if !promotion_selection.is_lossless_switchover()
            || promotion_selection.published_lineage() != new_lineage
            || promotion_selection.applied() != handoff_point
        {
            return Err(corrupt());
        }
        let expected_promotion_receipt = crate::promotion_cutover::receipt(&promotion_record)?;
        if promotion_receipt != expected_promotion_receipt {
            return Err(corrupt());
        }

        // Rewind any fenced-only ServiceAudit / SourceOnly / lifecycle receipts appended
        // on the former primary after the promoted follower's handoff point (for example,
        // the stream-audit receipt of `authenticated_primary_fence` or `CleanClose`),
        // failing closed if any application, contract, or capability state changed.
        if before.tail().sequence() > handoff_seq {
            let mut audit_keys_to_remove = Vec::new();
            let mut audit_by_req_keys_to_remove = Vec::new();
            let mut audit_loc_keys_to_remove = Vec::new();
            let mut cursor_point = before.tail();
            {
                let history_tbl = transaction.open_table(HISTORY).map_err(table_error)?;
                let mut seq = before.tail().sequence().get();
                while seq > handoff_seq.get() {
                    let row = history_tbl
                        .get(seq.to_be_bytes().as_slice())
                        .map_err(precommit_storage_error)?
                        .ok_or_else(corrupt)?;
                    let resolved = crate::history_stub::resolve_history_value(row.value())?;
                    let rec =
                        AuthoritativeTransactionV3::decode(&resolved).map_err(|_| corrupt())?;
                    let rec_point =
                        ChangelogHistoryPointV3::from_receipt(&rec).map_err(|_| corrupt())?;
                    if rec_point != cursor_point
                        || rec_point.frontier().application()
                            != handoff_point.frontier().application()
                    {
                        return Err(corrupt());
                    }
                    for mutation in rec.mutations() {
                        match mutation.namespace() {
                            ns if ns == AuthoritativeNamespaceV3::from(N::Audit) => {
                                if mutation.expected_hash().is_some() {
                                    return Err(corrupt());
                                }
                                audit_keys_to_remove.push(mutation.key().to_vec());
                            }
                            ns if ns == AuthoritativeNamespaceV3::from(N::AuditByRequest) => {
                                if mutation.expected_hash().is_some() {
                                    return Err(corrupt());
                                }
                                audit_by_req_keys_to_remove.push(mutation.key().to_vec());
                            }
                            ns if ns
                                == AuthoritativeNamespaceV3::from(N::AuditByRequestLocators) =>
                            {
                                if mutation.expected_hash().is_some() {
                                    return Err(corrupt());
                                }
                                audit_loc_keys_to_remove.push(mutation.key().to_vec());
                            }
                            ns if ns
                                == AuthoritativeNamespaceV3::from(
                                    N::NextAdministrationSequence,
                                )
                                || ns
                                    == AuthoritativeNamespaceV3::from(
                                        N::NextChangelogTransaction,
                                    )
                                || ns
                                    == AuthoritativeNamespaceV3::from(N::ChangelogHistoryState) => {
                            }
                            ns if ns.class()
                                == ReplicationAuthorityClassV1::ReplicationControl(
                                    ReplicationTransferV1::SourceOnly,
                                )
                                || ns.table()
                                    == redb::TableHandle::name(&VALIDATED_PREFIX_ENTITY_HEADS)
                                || matches!(
                                    ns.metadata_key(),
                                    Some(
                                        META_CLEAN_CLOSE_LIFECYCLE
                                            | META_VALIDATED_PREFIX_CHECKPOINT
                                    )
                                ) => {}
                            _ => return Err(corrupt()),
                        }
                    }
                    let pred_seq = rec.binding().predecessor.ok_or_else(corrupt)?;
                    cursor_point = ChangelogHistoryPointV3::new(
                        pred_seq,
                        rec.binding().prior_history_hash,
                        rec.binding().predecessor_frontier,
                    );
                    seq -= 1;
                }
            }
            if cursor_point != handoff_point {
                return Err(corrupt());
            }
            if !audit_keys_to_remove.is_empty() {
                let mut audit = transaction.open_table(AUDIT).map_err(table_error)?;
                for key in &audit_keys_to_remove {
                    let _ = audit
                        .remove(key.as_slice())
                        .map_err(precommit_storage_error)?;
                }
            }
            if !audit_by_req_keys_to_remove.is_empty() {
                let mut audit_by_req = transaction
                    .open_table(AUDIT_BY_REQUEST)
                    .map_err(table_error)?;
                for key in &audit_by_req_keys_to_remove {
                    let _ = audit_by_req
                        .remove(key.as_slice())
                        .map_err(precommit_storage_error)?;
                }
            }
            if !audit_loc_keys_to_remove.is_empty()
                && table_inventory(&transaction)?
                    .contains(redb::TableHandle::name(&AUDIT_BY_REQUEST_LOCATORS))
            {
                let mut audit_loc = transaction
                    .open_table(AUDIT_BY_REQUEST_LOCATORS)
                    .map_err(table_error)?;
                for key in &audit_loc_keys_to_remove {
                    let _ = audit_loc
                        .remove(key.as_slice())
                        .map_err(precommit_storage_error)?;
                }
            }
            let handoff_alloc = match handoff_point.frontier().administration() {
                None => AdministrationSequenceAllocator::initial(),
                Some(last) => match last.checked_next() {
                    Some(next) => AdministrationSequenceAllocator::next(next),
                    None => AdministrationSequenceAllocator::Exhausted,
                },
            };
            let encoded_alloc =
                encode_administration_sequence_allocator_v1(handoff_alloc).map_err(codec_error)?;
            transaction
                .open_table(META)
                .map_err(table_error)?
                .insert(META_ADMINISTRATION_SEQUENCE, encoded_alloc.as_bytes())
                .map_err(precommit_storage_error)?;
        } else if before.tail() != handoff_point {
            return Err(corrupt());
        }
        let anchor_point =
            ChangelogHistoryPointV3::from_receipt(&promotion_receipt).map_err(|_| corrupt())?;
        let after =
            ChangelogHistoryStateV3::new(new_lineage, anchor_point, anchor_point, anchor_point)
                .map_err(|_| corrupt())?;

        // Materialize any Standard-profile HistoryStub rows in COMMITS inline
        // before retiring source-only sealed journal extents.
        let tables = table_inventory(&transaction)?;
        if tables.contains(redb::TableHandle::name(&COMMITS)) {
            let mut hydrated = Vec::new();
            {
                let commits = transaction.open_table(COMMITS).map_err(table_error)?;
                for entry in commits.iter().map_err(precommit_storage_error)? {
                    let (k, v) = entry.map_err(precommit_storage_error)?;
                    if crate::history_stub::HistoryStub::decode(v.value())?.is_some() {
                        let resolved = crate::history_stub::resolve_commits_value(v.value())?;
                        hydrated.push((k.value().to_vec(), resolved.into_owned()));
                    }
                }
            }
            if !hydrated.is_empty() {
                let mut commits = transaction.open_table(COMMITS).map_err(table_error)?;
                for (k, v) in hydrated {
                    commits
                        .insert(k.as_slice(), v.as_slice())
                        .map_err(precommit_storage_error)?;
                }
            }
        }

        for mutation in promotion_receipt.mutations() {
            if !tables.contains(mutation.namespace().table()) {
                return Err(corrupt());
            }
            check_predecessor(&transaction, mutation)?;
        }
        let encoded_history = encode_changelog_history_state_v3(after).map_err(codec_error)?;
        let allocator = encode_changelog_transaction_allocator_v3(after.expected_allocator())
            .map_err(codec_error)?;
        let attached = encode_replication_follower_state_v3(
            ReplicationFollowerStateV3::attached(new_lineage, anchor_point, Some(anchor_point))
                .map_err(|_| corrupt())?,
        )
        .map_err(codec_error)?;
        let epoch =
            encode_leadership_epoch_v1(new_lineage.leadership_epoch()).map_err(codec_error)?;

        for mutation in promotion_receipt.mutations() {
            apply_mutation(&transaction, mutation)?;
        }

        if tables.contains(redb::TableHandle::name(&HISTORY)) {
            let _ = transaction.delete_table(HISTORY).map_err(table_error)?;
        }
        drop(transaction.open_table(HISTORY).map_err(table_error)?);
        if tables.contains(redb::TableHandle::name(&SOURCE_HOLDS)) {
            let _ = transaction
                .delete_table(SOURCE_HOLDS)
                .map_err(table_error)?;
        }
        drop(transaction.open_table(SOURCE_HOLDS).map_err(table_error)?);
        if tables.contains(redb::TableHandle::name(&VALIDATED_PREFIX_ENTITY_HEADS)) {
            let _ = transaction
                .delete_table(VALIDATED_PREFIX_ENTITY_HEADS)
                .map_err(table_error)?;
        }
        drop(
            transaction
                .open_table(VALIDATED_PREFIX_ENTITY_HEADS)
                .map_err(table_error)?,
        );

        {
            let mut meta = transaction.open_table(META).map_err(table_error)?;
            for namespace in N::ALL {
                if namespace.class()
                    == ReplicationAuthorityClassV1::ReplicationControl(
                        ReplicationTransferV1::SourceOnly,
                    )
                    && let Some(meta_key) = namespace.metadata_key()
                {
                    meta.remove(meta_key).map_err(precommit_storage_error)?;
                }
            }
            meta.remove(crate::primary_admission_roots::key()?)
                .map_err(precommit_storage_error)?;
            meta.remove(META_CLEAN_CLOSE_LIFECYCLE)
                .map_err(precommit_storage_error)?;
            meta.remove(META_VALIDATED_PREFIX_CHECKPOINT)
                .map_err(precommit_storage_error)?;

            for (meta_key, value) in [
                (dest_key(N::ReplicationFollowerState)?, attached.as_bytes()),
                (dest_key(N::LeadershipEpoch)?, epoch.as_bytes()),
                (
                    dest_key(N::ChangelogHistoryState)?,
                    encoded_history.as_bytes(),
                ),
                (dest_key(N::NextChangelogTransaction)?, allocator.as_bytes()),
            ] {
                meta.insert(meta_key, value)
                    .map_err(precommit_storage_error)?;
            }
        }

        if crate::changelog_v3_roots::read_checkpoint_roots_for_write(&transaction)? != Some(after)
        {
            return Err(corrupt());
        }
        self.verify_path_custody()?;
        if !self
            .database_parent_guard
            .regular_file_matches(name, &file)?
        {
            return Err(corrupt());
        }
        super::super::path_guard::check_admissible_marker(&mut marker)?;
        transaction.commit().map_err(commit_error)?;

        // Retire source journal sidecars, sealed extents, and source locator snapshots
        // now that COMMITS is inline and the database is an attached follower.
        self.cleanup_demoted_follower_artifacts()?;

        crate::store::validate_follower_open(
            &database,
            &self.database_file,
            &crate::media::RealJournalMedia,
        )?;
        Ok(anchor_point)
    }

    fn cleanup_demoted_follower_artifacts(&mut self) -> Result<(), StorageError> {
        for sidecar in [
            crate::journal::journal_path(&self.database_file),
            crate::journal::checkpoint_journal_path(&self.database_file),
            crate::journal::spare_journal_path(&self.database_file),
        ] {
            if sidecar.exists() {
                let _ = fs::remove_file(sidecar);
            }
        }
        for (_, extent_path) in crate::backup::sealed_extents_beside(&self.database_file)? {
            let _ = fs::remove_file(extent_path);
        }
        let locator_snap = crate::locator_snapshot_path(&self.database_file);
        if locator_snap.exists() {
            let _ = fs::remove_file(locator_snap);
        }
        self.database_parent_guard.sync()?;

        // Clear any prior-epoch external primary promotion receipts from the
        // local maintenance directory; authoritative promotion history remains
        // permanently recorded in the replicated AUDIT table.
        self.reconciled_promotion = None;
        if let Some(directory) = &self.promotion_directory_guard {
            let mut names = Vec::new();
            directory.visit_entries_bounded(
                riffdb_storage_api::MAX_REPLICATION_PROMOTION_RECEIPTS_V1 + 2,
                |entry_name, is_dir| {
                    if !is_dir {
                        names.push(entry_name.to_os_string());
                    }
                    Ok(())
                },
            )?;
            for entry_name in names {
                let _ = directory.remove_file_if_present(&entry_name)?;
            }
            directory.sync()?;
        }
        Ok(())
    }

    /// Completes any interrupted post-commit cleanup after
    /// `apply_demotion_to_attached_follower` committed its redb transaction
    /// (`ADR-0359`, F-06), validates follower open invariants, and returns the
    /// attached follower's durable `ChangelogHistoryStateV3`.
    pub fn finalize_demoted_follower_post_commit_cleanup(
        &mut self,
    ) -> Result<Option<ChangelogHistoryStateV3>, StorageError> {
        self.verify_path_custody()?;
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
        super::super::path_guard::check_admissible_marker(&mut marker)?;
        if !self
            .database_parent_guard
            .regular_file_matches(name, &file)?
        {
            return Err(corrupt());
        }
        let database = redb::Database::builder()
            .create_file(file)
            .map_err(database_error)?;
        let history = {
            let read = database.begin_read().map_err(transaction_error)?;
            if !crate::follower_lifecycle::is_attached(&read)? {
                return Ok(None);
            }
            crate::changelog_v3_roots::read_checkpoint_roots(&read)?.ok_or_else(corrupt)?
        };
        self.cleanup_demoted_follower_artifacts()?;
        crate::store::validate_follower_open(
            &database,
            &self.database_file,
            &crate::media::RealJournalMedia,
        )?;
        Ok(Some(history))
    }

    /// Reads the durable `ChangelogHistoryStateV3` of an existing attached-follower
    /// database under pinned custody, returning `Ok(None)` if the database is not
    /// an attached follower.
    pub fn read_attached_follower_history_state(
        &self,
    ) -> Result<Option<ChangelogHistoryStateV3>, StorageError> {
        self.verify_path_custody()?;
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
        super::super::path_guard::check_admissible_marker(&mut marker)?;
        if !self
            .database_parent_guard
            .regular_file_matches(name, &file)?
        {
            return Err(corrupt());
        }
        let database = redb::Database::builder()
            .create_file(file)
            .map_err(database_error)?;
        let read = database.begin_read().map_err(transaction_error)?;
        if !crate::follower_lifecycle::is_attached(&read)? {
            return Ok(None);
        }
        crate::changelog_v3_roots::read_checkpoint_roots(&read)
    }

    /// Advances an existing attached-follower database from a predecessor
    /// `leadership_epoch` in the SAME `(database_id, history_incarnation)` across
    /// a lossless switchover `Promotion` anchor receipt (`ADR-0353`, `REP-011`)
    /// without wiping disk or re-bootstrapping.
    pub fn advance_attached_follower_to_switchover_anchor(
        &mut self,
        new_lineage: ChangelogLineageV3,
        encoded_promotion_anchor_receipt: &[u8],
    ) -> Result<ChangelogHistoryPointV3, StorageError> {
        self.verify_path_custody()?;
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
        super::super::path_guard::check_admissible_marker(&mut marker)?;
        if !self
            .database_parent_guard
            .regular_file_matches(name, &file)?
        {
            return Err(corrupt());
        }
        let database = redb::Database::builder()
            .create_file(file.try_clone().map_err(io_unavailable)?)
            .map_err(database_error)?;
        {
            let read = database.begin_read().map_err(transaction_error)?;
            if !crate::follower_lifecycle::is_attached(&read)? {
                return Err(corrupt());
            }
        }

        let mut transaction = database.begin_write().map_err(transaction_error)?;
        transaction.set_two_phase_commit(true);
        transaction
            .set_durability(Durability::Immediate)
            .map_err(|_| invariant())?;

        let before = crate::changelog_v3_roots::read_checkpoint_roots_for_write(&transaction)?
            .ok_or_else(corrupt)?;
        if before.lineage().database_id() != new_lineage.database_id()
            || before.lineage().history_incarnation() != new_lineage.history_incarnation()
            || before.lineage().leadership_epoch().checked_next()
                != Some(new_lineage.leadership_epoch())
            || before.lineage().catalog_digest() != AuthoritativeStateCatalogV2.digest()
            || new_lineage.catalog_digest() != AuthoritativeStateCatalogV2.digest()
        {
            return Err(corrupt());
        }

        let promotion_receipt =
            AuthoritativeTransactionV3::decode(encoded_promotion_anchor_receipt)
                .map_err(|_| corrupt())?;
        let handoff_seq = promotion_receipt
            .binding()
            .predecessor
            .ok_or_else(corrupt)?;
        let handoff_point = ChangelogHistoryPointV3::new(
            handoff_seq,
            promotion_receipt.binding().prior_history_hash,
            promotion_receipt.binding().predecessor_frontier,
        );
        if promotion_receipt.attribution() != ChangelogAttributionV3::Promotion
            || promotion_receipt.binding().database_id != new_lineage.database_id()
            || promotion_receipt.binding().history_incarnation != new_lineage.history_incarnation()
            || promotion_receipt.binding().sequence
                != handoff_seq.checked_next().ok_or_else(corrupt)?
            || handoff_seq > before.tail().sequence()
            || handoff_point.frontier().application() != before.tail().frontier().application()
        {
            return Err(corrupt());
        }
        // F-08: Verify `promotion_receipt` is byte-for-byte identical to the
        // canonical `promotion_cutover::receipt(&record)` derived from its
        // `StoredPromotionAdministrationV1` record (blocking arbitrary entity,
        // capability, or contract mutations injected via Phase 2 demotion).
        let promotion_record = promotion_receipt
            .mutations()
            .iter()
            .filter(|mutation| mutation.namespace() == N::Audit)
            .find_map(|mutation| {
                mutation
                    .value()
                    .and_then(|bytes| decode_promotion_administration_v1(bytes).ok())
                    .map(|decoded| decoded.value().clone())
            })
            .ok_or_else(corrupt)?;
        let promotion_selection = promotion_record.attempt().selection().ok_or_else(corrupt)?;
        if !promotion_selection.is_lossless_switchover()
            || promotion_selection.published_lineage() != new_lineage
            || promotion_selection.applied() != handoff_point
        {
            return Err(corrupt());
        }
        let expected_promotion_receipt = crate::promotion_cutover::receipt(&promotion_record)?;
        if promotion_receipt != expected_promotion_receipt {
            return Err(corrupt());
        }

        // If the sibling follower replicated post-fence source-only (`ServiceAudit`,
        // `Retention`, or `Replication` hold-maintenance) frames on the predecessor
        // primary's epoch after `handoff_point`, rewind ONLY those verified entries;
        // fail closed if any catalog, capability, fence, or promotion record exists
        // above `handoff_point.frontier().administration()`.
        if before.tail().sequence() > handoff_seq {
            if before
                .tail()
                .sequence()
                .get()
                .saturating_sub(handoff_seq.get())
                > 4_096
            {
                return Err(corrupt());
            }
            // M-1: When local `HISTORY` retains the tail receipts, prove exact
            // cryptographic hash-chain ancestry back to `handoff_point` before
            // rewinding source-only audit entries.
            if table_inventory(&transaction)?.contains(redb::TableHandle::name(&HISTORY)) {
                let history_tbl = transaction.open_table(HISTORY).map_err(table_error)?;
                let mut cursor_point = before.tail();
                let mut seq = before.tail().sequence().get();
                let mut walked_any = false;
                while seq > handoff_seq.get() {
                    let Some(row) = history_tbl
                        .get(seq.to_be_bytes().as_slice())
                        .map_err(precommit_storage_error)?
                    else {
                        if walked_any {
                            return Err(corrupt());
                        }
                        break;
                    };
                    walked_any = true;
                    let resolved = crate::history_stub::resolve_history_value(row.value())?;
                    let rec =
                        AuthoritativeTransactionV3::decode(&resolved).map_err(|_| corrupt())?;
                    let rec_point =
                        ChangelogHistoryPointV3::from_receipt(&rec).map_err(|_| corrupt())?;
                    if rec_point != cursor_point
                        || rec_point.frontier().application()
                            != handoff_point.frontier().application()
                    {
                        return Err(corrupt());
                    }
                    let pred_seq = rec.binding().predecessor.ok_or_else(corrupt)?;
                    cursor_point = ChangelogHistoryPointV3::new(
                        pred_seq,
                        rec.binding().prior_history_hash,
                        rec.binding().predecessor_frontier,
                    );
                    seq = pred_seq.get();
                }
                if walked_any && cursor_point != handoff_point {
                    return Err(corrupt());
                }
            }
            let start_key = match handoff_point.frontier().administration() {
                None => crate::keys::encode_audit_key(
                    riffdb_types::AdministrationSequence::new(1).ok_or_else(corrupt)?,
                ),
                Some(last) => {
                    crate::keys::encode_audit_key(last.checked_next().ok_or_else(corrupt)?)
                }
            };
            let mut audit_keys = Vec::new();
            let mut audit_req_keys = Vec::new();
            {
                let audit = transaction.open_table(AUDIT).map_err(table_error)?;
                for row in audit
                    .range(start_key.as_slice()..)
                    .map_err(precommit_storage_error)?
                {
                    let (k, v) = row.map_err(precommit_storage_error)?;
                    let decoded = crate::codec::decode_administration_audit_record_v1(v.value())?;
                    match decoded.value() {
                        riffdb_storage_api::StoredAdministrationAuditRecordV1::Service(rec) => {
                            if k.value()
                                != crate::keys::encode_audit_key(rec.administration_sequence())
                            {
                                return Err(corrupt());
                            }
                            audit_keys.push(k.value().to_vec());
                            audit_req_keys.push(
                                crate::keys::encode_audit_by_request_key(
                                    rec.request_id(),
                                    rec.administration_sequence(),
                                )
                                .to_vec(),
                            );
                        }
                        riffdb_storage_api::StoredAdministrationAuditRecordV1::Retention(rec) => {
                            if k.value()
                                != crate::keys::encode_audit_key(rec.administration_sequence())
                            {
                                return Err(corrupt());
                            }
                            audit_keys.push(k.value().to_vec());
                        }
                        riffdb_storage_api::StoredAdministrationAuditRecordV1::Replication(rec) => {
                            if k.value()
                                != crate::keys::encode_audit_key(rec.administration_sequence())
                            {
                                return Err(corrupt());
                            }
                            audit_keys.push(k.value().to_vec());
                        }
                        _ => return Err(corrupt()),
                    }
                }
            }
            if !audit_keys.is_empty() {
                let mut audit = transaction.open_table(AUDIT).map_err(table_error)?;
                for k in &audit_keys {
                    let _ = audit
                        .remove(k.as_slice())
                        .map_err(precommit_storage_error)?;
                }
            }
            if !audit_req_keys.is_empty() {
                let mut audit_by_req = transaction
                    .open_table(AUDIT_BY_REQUEST)
                    .map_err(table_error)?;
                for k in &audit_req_keys {
                    let _ = audit_by_req
                        .remove(k.as_slice())
                        .map_err(precommit_storage_error)?;
                }
                if table_inventory(&transaction)?
                    .contains(redb::TableHandle::name(&AUDIT_BY_REQUEST_LOCATORS))
                {
                    let mut audit_loc = transaction
                        .open_table(AUDIT_BY_REQUEST_LOCATORS)
                        .map_err(table_error)?;
                    for k in &audit_req_keys {
                        let _ = audit_loc
                            .remove(k.as_slice())
                            .map_err(precommit_storage_error)?;
                    }
                }
            }
            let handoff_alloc = match handoff_point.frontier().administration() {
                None => AdministrationSequenceAllocator::initial(),
                Some(last) => match last.checked_next() {
                    Some(next) => AdministrationSequenceAllocator::next(next),
                    None => AdministrationSequenceAllocator::Exhausted,
                },
            };
            let encoded_alloc =
                encode_administration_sequence_allocator_v1(handoff_alloc).map_err(codec_error)?;
            transaction
                .open_table(META)
                .map_err(table_error)?
                .insert(META_ADMINISTRATION_SEQUENCE, encoded_alloc.as_bytes())
                .map_err(precommit_storage_error)?;
        } else if before.tail() != handoff_point {
            return Err(corrupt());
        }

        let anchor_point =
            ChangelogHistoryPointV3::from_receipt(&promotion_receipt).map_err(|_| corrupt())?;
        let after =
            ChangelogHistoryStateV3::new(new_lineage, anchor_point, anchor_point, anchor_point)
                .map_err(|_| corrupt())?;
        let tables = table_inventory(&transaction)?;
        for mutation in promotion_receipt.mutations() {
            if !tables.contains(mutation.namespace().table()) {
                return Err(corrupt());
            }
            check_predecessor(&transaction, mutation)?;
        }
        let encoded_history = encode_changelog_history_state_v3(after).map_err(codec_error)?;
        let allocator = encode_changelog_transaction_allocator_v3(after.expected_allocator())
            .map_err(codec_error)?;
        let attached = encode_replication_follower_state_v3(
            ReplicationFollowerStateV3::attached(new_lineage, anchor_point, Some(anchor_point))
                .map_err(|_| corrupt())?,
        )
        .map_err(codec_error)?;
        let epoch =
            encode_leadership_epoch_v1(new_lineage.leadership_epoch()).map_err(codec_error)?;

        for mutation in promotion_receipt.mutations() {
            apply_mutation(&transaction, mutation)?;
        }
        {
            let mut meta = transaction.open_table(META).map_err(table_error)?;
            for (meta_key, value) in [
                (dest_key(N::ReplicationFollowerState)?, attached.as_bytes()),
                (dest_key(N::LeadershipEpoch)?, epoch.as_bytes()),
                (
                    dest_key(N::ChangelogHistoryState)?,
                    encoded_history.as_bytes(),
                ),
                (dest_key(N::NextChangelogTransaction)?, allocator.as_bytes()),
            ] {
                meta.insert(meta_key, value)
                    .map_err(precommit_storage_error)?;
            }
        }
        if crate::changelog_v3_roots::read_checkpoint_roots_for_write(&transaction)? != Some(after)
        {
            return Err(corrupt());
        }
        self.verify_path_custody()?;
        if !self
            .database_parent_guard
            .regular_file_matches(name, &file)?
        {
            return Err(corrupt());
        }
        super::super::path_guard::check_admissible_marker(&mut marker)?;
        transaction.commit().map_err(commit_error)?;

        crate::store::validate_follower_open(
            &database,
            &self.database_file,
            &crate::media::RealJournalMedia,
        )?;
        Ok(anchor_point)
    }
}

fn dest_key(namespace: N) -> Result<&'static str, StorageError> {
    namespace.metadata_key().ok_or_else(corrupt)
}
