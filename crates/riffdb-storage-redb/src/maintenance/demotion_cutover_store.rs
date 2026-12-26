//! Closed offline conversion of a drained primary database into an attached
//! follower at the lossless switchover handoff anchor (`ADR-0353` Decision 3).
//!
//! Every refusal is decided before the store is opened for writing, so a
//! refusal writes no byte of a cleanly closed store. A crashed store
//! (`RepairAborted`) has its engine allocator state repaired before inspection,
//! and a journal suffix the engine lacks is replayed first; neither changes
//! committed content. The anchor receipt is checked first, from its bytes
//! alone; the store is then inspected on an [`InspectionEngine`]; only an
//! operation that will proceed opens it writable, and the write transaction
//! binds itself to the inspected history roots.

use super::*;
use crate::{
    changelog_v3_activation::{HISTORY, SOURCE_HOLDS},
    changelog_v3_write::{apply_mutation, check_predecessor, table_inventory},
    error::{codec_error, commit_error, precommit_storage_error, table_error, transaction_error},
    layout::{
        AUDIT, AUDIT_BY_REQUEST, AUDIT_BY_REQUEST_LOCATORS, COMMITS, META,
        META_ADMINISTRATION_SEQUENCE, META_CLEAN_CLOSE_LIFECYCLE, META_VALIDATED_PREFIX_CHECKPOINT,
        VALIDATED_PREFIX_ENTITY_HEADS,
    },
    promotion_cutover::corrupt,
};
use redb::{Durability, ReadTransaction, ReadableTable, WriteTransaction};
use riffdb_storage_api::{
    AdministrationSequenceAllocator, AuthoritativeMutationV3, AuthoritativeNamespaceV1 as N,
    AuthoritativeNamespaceV3, AuthoritativeStateCatalogV3, AuthoritativeTransactionV3,
    ChangelogAttributionV3, ChangelogHistoryPointV3, ChangelogHistoryStateV3, ChangelogLineageV3,
    ReplicationAuthorityClassV1, ReplicationSourceHoldIdV1, ReplicationTransferV1, proto_codec::*,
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
        self.demote_across_switchover_anchor(
            expected_handoff,
            new_lineage,
            encoded_promotion_anchor_receipt,
        )
    }

    fn demote_across_switchover_anchor(
        &mut self,
        expected_handoff: ChangelogHistoryPointV3,
        new_lineage: ChangelogLineageV3,
        encoded_promotion_anchor_receipt: &[u8],
    ) -> Result<ChangelogHistoryPointV3, StorageError> {
        self.verify_path_custody()?;
        let anchor = SwitchoverAnchor::decode(new_lineage, encoded_promotion_anchor_receipt)?;
        let (file, marker) = self.pin_admissible_store()?;
        let inspection = self.inspect_pinned_store(&file)?;
        let (file, mut marker, inspection) =
            self.replay_unfolded_journal(file, marker, inspection)?;

        let (plan, _extent_resolver) = {
            let read = inspection.begin_read()?;
            let resolver =
                crate::history_stub::HistoryResolver::register_beside(&self.database_file, &read);
            (
                plan_demotion(&read, expected_handoff, new_lineage, &anchor)?,
                resolver,
            )
        };

        let database = inspection.into_writable(&file)?;
        let mut transaction = database.begin_write().map_err(transaction_error)?;
        transaction.set_two_phase_commit(true);
        transaction
            .set_durability(Durability::Immediate)
            .map_err(|_| invariant())?;
        // This owner holds the maintenance `owner.lock`, which riffdbd and every
        // other maintenance owner take before writing the store, so no writer
        // runs between inspection and this transaction. The pin does not
        // exclude writers. Bind the inspected state by its roots: a writer that
        // bypassed the lock and advanced the history is refused here.
        if crate::changelog_v3_roots::read_checkpoint_roots_for_write(&transaction)?
            != Some(plan.before)
        {
            return Err(corrupt());
        }
        // The commit reads the minting fact and checks the reference on this
        // transaction (ADR-0395 decision 3), not only on the inspection.
        anchor.verify_incarnation_fact(&transaction.open_table(AUDIT).map_err(table_error)?)?;
        plan.rewind.apply(&transaction)?;
        let after = anchor.follower_state(new_lineage)?;

        // Materialize any Standard-profile HistoryStub rows in COMMITS inline
        // before retiring source-only sealed journal extents.
        let tables = table_inventory(&transaction)?;
        if !plan.hydrated.is_empty() {
            let mut commits = transaction.open_table(COMMITS).map_err(table_error)?;
            for (k, v) in &plan.hydrated {
                commits
                    .insert(k.as_slice(), v.as_slice())
                    .map_err(precommit_storage_error)?;
            }
        }

        // Inspection decided these against the rewound state; they are repeated
        // here as the guard of the writes they precede.
        for mutation in anchor.receipt.mutations() {
            if !tables.contains(mutation.namespace().table()) {
                return Err(corrupt());
            }
            check_predecessor(&transaction, mutation)?;
        }
        let encoded_history = encode_changelog_history_state_v3(after).map_err(codec_error)?;
        let allocator = encode_changelog_transaction_allocator_v3(after.expected_allocator())
            .map_err(codec_error)?;
        // The demoted store keeps its instance identity (ADR-0398 decision 3).
        let attached = encode_replication_follower_state_v3(
            crate::follower_lifecycle::current_for_write(&transaction)?
                .reattached(new_lineage, anchor.point, Some(anchor.point))
                .map_err(|_| corrupt())?,
        )
        .map_err(codec_error)?;
        let epoch =
            encode_leadership_epoch_v1(new_lineage.leadership_epoch()).map_err(codec_error)?;

        for mutation in anchor.receipt.mutations() {
            apply_mutation(&transaction, mutation)?;
        }
        retire_source_state(&transaction, &tables, plan.validated_prefix)?;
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
        self.require_pinned_store(&file)?;
        super::super::path_guard::check_admissible_marker(&mut marker)?;
        edge("before-commit");
        transaction.commit().map_err(commit_error)?;
        edge("committed");

        // Retire source journal sidecars, sealed extents, and source locator snapshots
        // now that COMMITS is inline and the database is an attached follower.
        self.cleanup_demoted_follower_artifacts()?;

        crate::store::validate_follower_open(
            &database,
            &self.database_file,
            &crate::media::RealJournalMedia,
            crate::RedbCommitProfile::Hardened,
        )?;
        Ok(anchor.point)
    }

    /// Converts a deposed primary's closed store, whose tail is exactly a
    /// `Fork` anchor's predecessor tail, into a follower attached at the
    /// anchor in one durable transaction (ADR-0410 Amendment 9 decision 3).
    /// The anchor must be the canonical anchor of its promotion and its
    /// inheritance fact must name exactly this store's lineage and tail: a
    /// store holding any record past that tail, even a source-only one, is
    /// refused and left unchanged. After journal replay, which recovers only
    /// committed transactions, the write inlines history stubs, applies the
    /// anchor's mutations, drops the source-only population and installs the
    /// new lineage with the anchor as its tail and resume point, keeping the
    /// store's instance identity. After the commit it retires the primary's
    /// sidecars, sealed extents and promotion receipts, idempotently, as
    /// [`Self::finalize_demoted_follower_post_commit_cleanup`] does at the
    /// next open. Returns the new lineage.
    ///
    /// With `range_end`, the store is a deposed primary past the fork point
    /// by source-only frames, under its designee's suffix receipt (ADR-0410
    /// Amendment 10 decision 3): its tail must be exactly `range_end`, its
    /// frame at T must be the fact's T, and every frame from T + 1 through
    /// the tail must carry no mutation and advance no frontier. The range is
    /// dropped with the source-only population, the state at T is kept, and
    /// the store lands at the anchor as above. Any other store is refused
    /// unchanged.
    ///
    /// A lossless switchover anchor of the store's own incarnation, whose
    /// predecessor is the former primary's `S_handoff`, is crossed by
    /// ADR-0353's switchover demotion instead, at the lineage its promotion
    /// published (ADR-0387 Amendment 2 item 6, ADR-0410 Amendment 9 decision
    /// 1): the store's tail is `S_handoff`, or past it only by source-only
    /// frames that the demotion rewinds; a record past it that changed any
    /// replicated state is refused as corrupt, with the store unchanged.
    pub fn demote_primary_across_fork_anchor(
        &mut self,
        encoded_anchor_receipt: &[u8],
        range_end: Option<ChangelogHistoryPointV3>,
    ) -> Result<ChangelogLineageV3, StorageError> {
        self.verify_path_custody()?;
        let receipt =
            AuthoritativeTransactionV3::decode(encoded_anchor_receipt).map_err(|_| corrupt())?;
        if receipt.binding().predecessor.is_some() {
            if range_end.is_some() {
                return Err(corrupt());
            }
            let anchor = SwitchoverAnchor::decode_published(encoded_anchor_receipt)?;
            let new_lineage = anchor.published_lineage()?;
            self.demote_across_switchover_anchor(
                anchor.handoff,
                new_lineage,
                encoded_anchor_receipt,
            )?;
            return Ok(new_lineage);
        }
        let anchor = crate::promotion_cutover::fork_anchor(&receipt)?;
        let new_lineage = anchor.successor;
        let (file, marker) = self.pin_admissible_store()?;
        let inspection = self.inspect_pinned_store(&file)?;
        let (file, mut marker, inspection) =
            self.replay_unfolded_journal(file, marker, inspection)?;
        edge("replayed");
        let (plan, _extent_resolver) = {
            let read = inspection.begin_read()?;
            let resolver =
                crate::history_stub::HistoryResolver::register_beside(&self.database_file, &read);
            (
                plan_fork_demotion(&read, &anchor, &receipt, range_end)?,
                resolver,
            )
        };
        edge("anchor-checked");

        let database = inspection.into_writable(&file)?;
        let mut transaction = database.begin_write().map_err(transaction_error)?;
        transaction.set_two_phase_commit(true);
        transaction
            .set_durability(Durability::Immediate)
            .map_err(|_| invariant())?;
        // As the switchover demotion: the maintenance lock excludes writers,
        // and the inspected state is bound by its roots.
        if crate::changelog_v3_roots::read_checkpoint_roots_for_write(&transaction)?
            != Some(plan.before)
        {
            return Err(corrupt());
        }
        let after = ChangelogHistoryStateV3::new(
            new_lineage,
            anchor.point,
            anchor.point,
            anchor.point,
            new_lineage.leadership_epoch(),
        )
        .map_err(|_| corrupt())?;
        let tables = table_inventory(&transaction)?;
        if !plan.hydrated.is_empty() {
            let mut commits = transaction.open_table(COMMITS).map_err(table_error)?;
            for (k, v) in &plan.hydrated {
                commits
                    .insert(k.as_slice(), v.as_slice())
                    .map_err(precommit_storage_error)?;
            }
        }
        for mutation in receipt.mutations() {
            if !tables.contains(mutation.namespace().table()) {
                return Err(corrupt());
            }
            check_predecessor(&transaction, mutation)?;
        }
        let encoded_history = encode_changelog_history_state_v3(after).map_err(codec_error)?;
        let allocator = encode_changelog_transaction_allocator_v3(after.expected_allocator())
            .map_err(codec_error)?;
        // The store keeps its instance identity (ADR-0398 decision 3).
        let attached = encode_replication_follower_state_v3(
            crate::follower_lifecycle::current_for_write(&transaction)?
                .reattached(new_lineage, anchor.point, Some(anchor.point))
                .map_err(|_| corrupt())?,
        )
        .map_err(codec_error)?;
        let epoch =
            encode_leadership_epoch_v1(new_lineage.leadership_epoch()).map_err(codec_error)?;
        for mutation in receipt.mutations() {
            apply_mutation(&transaction, mutation)?;
        }
        // The state at T is the designee's at T: its replicated validated
        // prefix stays, so the designee's next validated-prefix receipt finds
        // the prior it names (ADR-0410 Amendment 9 decision 3, Amendment 10
        // decision 3).
        retire_source_state(&transaction, &tables, ValidatedPrefix::Keep)?;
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
        self.require_pinned_store(&file)?;
        super::super::path_guard::check_admissible_marker(&mut marker)?;
        edge("before-commit");
        transaction.commit().map_err(commit_error)?;
        edge("committed");
        self.cleanup_demoted_follower_artifacts()?;
        // ADR-0392 D9: a former primary crossing a Fork anchor changes
        // history_incarnation; rewrite an existing sidecar's binding after the
        // commit (open-time validation still discards controls ahead of head).
        if new_lineage.history_incarnation() != plan.before.lineage().history_incarnation() {
            let prev_binding = riffdb_storage_api::StoredSidecarBindingV1::new(
                plan.before.lineage().database_id(),
                plan.before.lineage().history_incarnation(),
            )
            .map_err(|_| corrupt())?;
            let next_binding = riffdb_storage_api::StoredSidecarBindingV1::new(
                new_lineage.database_id(),
                new_lineage.history_incarnation(),
            )
            .map_err(|_| corrupt())?;
            crate::derived::binding::rewrite_sidecar_binding_if_present(
                &self.database_file,
                Some(prev_binding),
                next_binding,
            )?;
        }
        edge("retired");
        crate::store::validate_follower_open(
            &database,
            &self.database_file,
            &crate::media::RealJournalMedia,
            crate::RedbCommitProfile::Hardened,
        )?;
        Ok(new_lineage)
    }

    /// Whether an inspected store is an attached follower. A journal replay
    /// never changes that: a conversion commits only after replaying the
    /// primary's journal, so the journal beside an attached store holds
    /// nothing it has not folded.
    fn inspected_attached(inspection: &InspectionEngine) -> Result<bool, StorageError> {
        crate::follower_lifecycle::is_attached(&inspection.begin_read()?)
    }

    /// Replays a closed former primary's uncheckpointed journal suffix into
    /// its engine tables before inspection decides anything. A store on the
    /// Standard (Group) profile may hold one, which a Hardened open replays.
    /// That replay is recovery: it materialises only transactions the store
    /// already committed. It runs only when the journal is not proven to sit
    /// at the engine's frontier, and before the state-dependent checks, which
    /// must see the replayed state.
    fn replay_unfolded_journal(
        &self,
        file: File,
        marker: File,
        inspection: InspectionEngine,
    ) -> Result<(File, File, InspectionEngine), StorageError> {
        let has_journal_sidecar = [
            crate::journal::journal_path(&self.database_file),
            crate::journal::checkpoint_journal_path(&self.database_file),
            crate::journal::spare_journal_path(&self.database_file),
            crate::journal::sealing_journal_path(&self.database_file),
        ]
        .iter()
        .any(|p| p.exists());
        if !has_journal_sidecar || inspection.journal_at_engine_frontier(&self.database_file)? {
            return Ok((file, marker, inspection));
        }
        // Release both `inspection` and the pinned `file` before opening
        // `RedbStore` by path: when `InspectionEngine` opened in `Repairing`
        // mode over `file.try_clone()`, the kernel `flock` is bound to the
        // shared open file description, so keeping `file` open would cause
        // `RedbStore::open_with_commit_profile` to fail with `Unavailable`.
        drop(inspection);
        drop(file);
        drop(marker);
        #[cfg(any(test, feature = "test-fixtures"))]
        if let Ok(mut replayed) = DEMOTION_JOURNAL_REPLAYS.lock() {
            replayed.push(self.database_file.clone());
        }
        let store = crate::RedbStore::open_with_commit_profile(
            &self.database_file,
            crate::RedbCommitProfile::Hardened,
        )?;
        drop(store);
        let (file, marker) = self.pin_admissible_store()?;
        let inspection = self.inspect_pinned_store(&file)?;
        Ok((file, marker, inspection))
    }

    fn cleanup_demoted_follower_artifacts(&mut self) -> Result<(), StorageError> {
        for sidecar in [
            crate::journal::journal_path(&self.database_file),
            crate::journal::checkpoint_journal_path(&self.database_file),
            crate::journal::spare_journal_path(&self.database_file),
            crate::journal::sealing_journal_path(&self.database_file),
            crate::journal::recycled_journal_path(&self.database_file),
            crate::journal::preparing_spare_journal_path(&self.database_file),
        ] {
            if sidecar.exists() {
                let _ = fs::remove_file(sidecar);
            }
        }
        for (_, extent_path) in crate::backup::sealed_extents_beside(&self.database_file)? {
            let _ = fs::remove_file(extent_path);
        }
        self.database_parent_guard.sync()?;

        // Clear any prior-epoch external primary promotion receipts from the
        // local maintenance directory; authoritative promotion history remains
        // permanently recorded in the replicated AUDIT table.
        self.clear_prior_primary_promotion_receipts()?;
        // ADR-0380 decision 14: a deposed primary discards its source stage,
        // proposal sidecar, and online migration receipts before re-attaching
        // as a follower.
        self.discard_all_online_contract_migration_state()?;
        Ok(())
    }

    /// Clears prior-epoch external primary promotion receipts from the local
    /// maintenance directory after a deposed primary re-attaches as a follower
    /// (in-place demotion or sibling-store rebuild). Authoritative promotion
    /// history remains permanently recorded in the replicated `AUDIT` table.
    pub fn clear_prior_primary_promotion_receipts(&mut self) -> Result<(), StorageError> {
        self.verify_path_custody()?;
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
    /// attached follower's durable `ChangelogHistoryStateV3`. A store that is
    /// not an attached follower is answered `None` without writing to it.
    pub fn finalize_demoted_follower_post_commit_cleanup(
        &mut self,
    ) -> Result<Option<ChangelogHistoryStateV3>, StorageError> {
        self.verify_path_custody()?;
        let (file, _marker) = self.pin_admissible_store()?;
        let inspection = self.inspect_pinned_store(&file)?;
        let history = {
            let read = inspection.begin_read()?;
            if !crate::follower_lifecycle::is_attached(&read)? {
                return Ok(None);
            }
            crate::changelog_v3_roots::read_checkpoint_roots(&read)?.ok_or_else(corrupt)?
        };
        self.cleanup_demoted_follower_artifacts()?;
        edge("retired");
        inspection
            .validate_follower_open(&self.database_file, crate::RedbCommitProfile::Hardened)?;
        Ok(Some(history))
    }

    /// The instance identity the store records under pinned custody, which
    /// every replication role state written for it records (`ADR-0398`
    /// decision 4). It writes no byte of a cleanly closed store.
    pub fn read_store_instance_id(&self) -> Result<riffdb_types::StoreInstanceId, StorageError> {
        self.verify_path_custody()?;
        let (file, _marker) = self.pin_admissible_store()?;
        let inspection = self.inspect_pinned_store(&file)?;
        let read = inspection.begin_read()?;
        crate::follower_lifecycle::required_store_instance(&read)
    }

    /// Reads the durable `ChangelogHistoryStateV3` of an existing attached-follower
    /// database under pinned custody, returning `Ok(None)` if the database is not
    /// an attached follower. It writes no byte of a cleanly closed store.
    pub fn read_attached_follower_history_state(
        &self,
    ) -> Result<Option<ChangelogHistoryStateV3>, StorageError> {
        self.verify_path_custody()?;
        let (file, _marker) = self.pin_admissible_store()?;
        let inspection = self.inspect_pinned_store(&file)?;
        let read = inspection.begin_read()?;
        if !crate::follower_lifecycle::is_attached(&read)? {
            return Ok(None);
        }
        let Some(redb_history) = crate::changelog_v3_roots::read_checkpoint_roots(&read)? else {
            return Ok(None);
        };
        drop(read);
        drop(inspection);
        drop(file);
        crate::RedbFollowerStore::journal_tail_history_from_disk(&self.database_file, redb_history)
            .map(Some)
    }

    /// The durable `ChangelogHistoryStateV3` of a closed primary store, read
    /// from its history roots under pinned custody after its uncheckpointed
    /// journal suffix, if any, is replayed (recovery of committed
    /// transactions only), so the tail is the store's own; `Ok(None)` if the
    /// database is an attached follower (ADR-0410 Amendment 9 decisions 4
    /// and 6).
    pub fn recover_primary_history_state(
        &self,
    ) -> Result<Option<ChangelogHistoryStateV3>, StorageError> {
        self.verify_path_custody()?;
        let (file, marker) = self.pin_admissible_store()?;
        let inspection = self.inspect_pinned_store(&file)?;
        // An attached follower is answered before any replay: a primary
        // journal beside it is a converted store's, awaiting retirement.
        if Self::inspected_attached(&inspection)? {
            return Ok(None);
        }
        let (_file, _marker, inspection) =
            self.replay_unfolded_journal(file, marker, inspection)?;
        let read = inspection.begin_read()?;
        // A killed primary's tail can be a stub over its sealed extents.
        let _resolver =
            crate::history_stub::HistoryResolver::register_beside(&self.database_file, &read);
        crate::changelog_v3_roots::read_checkpoint_roots(&read)
    }

    /// A closed primary store's own frames past `fork_sequence`, read under
    /// pinned custody after its uncheckpointed journal suffix, if any, is
    /// replayed (ADR-0410 Amendment 10 decision 3): its point at the fork
    /// point's sequence and whether every later frame is source-only,
    /// stopping at the first that is not. `Ok(None)` for an attached
    /// follower or a store whose tail is not past `fork_sequence`. It writes
    /// no byte of a cleanly closed store.
    pub fn read_primary_suffix(
        &self,
        fork_sequence: riffdb_storage_api::ChangelogTransactionSequence,
    ) -> Result<Option<PrimarySuffixV1>, StorageError> {
        self.verify_path_custody()?;
        let (file, marker) = self.pin_admissible_store()?;
        let inspection = self.inspect_pinned_store(&file)?;
        if Self::inspected_attached(&inspection)? {
            return Ok(None);
        }
        let (_file, _marker, inspection) =
            self.replay_unfolded_journal(file, marker, inspection)?;
        let read = inspection.begin_read()?;
        // A killed or cleanly-closed primary's tail can be a stub over its
        // sealed extents, so register the resolver before validating roots.
        let _resolver =
            crate::history_stub::HistoryResolver::register_beside(&self.database_file, &read);
        let Some(history) = crate::changelog_v3_roots::read_checkpoint_roots(&read)? else {
            return Ok(None);
        };
        if history.tail().sequence() <= fork_sequence {
            return Ok(None);
        }
        scan_primary_suffix(&read, fork_sequence, history.tail().sequence()).map(Some)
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
        let anchor = SwitchoverAnchor::decode(new_lineage, encoded_promotion_anchor_receipt)?;
        // ADR-0422 decision 8: decide crossing permission against the journal
        // tail by materializing any pending follower journal suffix first.
        crate::RedbFollowerStore::materialize_journal_if_present(&self.database_file)?;
        let (file, mut marker) = self.pin_admissible_store()?;
        let inspection = self.inspect_pinned_store(&file)?;
        let plan = plan_anchor_advance(&inspection.begin_read()?, new_lineage, &anchor)?;

        let database = inspection.into_writable(&file)?;
        let mut transaction = database.begin_write().map_err(transaction_error)?;
        transaction.set_two_phase_commit(true);
        transaction
            .set_durability(Durability::Immediate)
            .map_err(|_| invariant())?;
        // This owner holds the maintenance `owner.lock`, which riffdbd and every
        // other maintenance owner take before writing the store, so no writer
        // runs between inspection and this transaction. The pin does not
        // exclude writers. Bind the inspected state by its roots: a writer that
        // bypassed the lock and advanced the history is refused here.
        if crate::changelog_v3_roots::read_checkpoint_roots_for_write(&transaction)?
            != Some(plan.before)
        {
            return Err(corrupt());
        }
        // The commit reads the minting fact and checks the reference on this
        // transaction (ADR-0395 decision 3), not only on the inspection.
        anchor.verify_incarnation_fact(&transaction.open_table(AUDIT).map_err(table_error)?)?;
        plan.rewind.apply(&transaction)?;

        let after = anchor.follower_state(new_lineage)?;
        let tables = table_inventory(&transaction)?;
        // Inspection decided these against the rewound state; they are repeated
        // here as the guard of the writes they precede.
        for mutation in anchor.receipt.mutations() {
            if !tables.contains(mutation.namespace().table()) {
                return Err(corrupt());
            }
            check_predecessor(&transaction, mutation)?;
        }
        let encoded_history = encode_changelog_history_state_v3(after).map_err(codec_error)?;
        let allocator = encode_changelog_transaction_allocator_v3(after.expected_allocator())
            .map_err(codec_error)?;
        // The demoted store keeps its instance identity (ADR-0398 decision 3).
        let attached = encode_replication_follower_state_v3(
            crate::follower_lifecycle::current_for_write(&transaction)?
                .reattached(new_lineage, anchor.point, Some(anchor.point))
                .map_err(|_| corrupt())?,
        )
        .map_err(codec_error)?;
        let epoch =
            encode_leadership_epoch_v1(new_lineage.leadership_epoch()).map_err(codec_error)?;

        for mutation in anchor.receipt.mutations() {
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
        self.require_pinned_store(&file)?;
        super::super::path_guard::check_admissible_marker(&mut marker)?;
        transaction.commit().map_err(commit_error)?;
        // ADR-0422 decision 8: reanchor the follower journal at the anchor in a
        // fresh synced extent (preserving Compact vs Standard extent profile)
        // so no journaled frame past the anchor survives.
        crate::RedbFollowerStore::reanchor_journal_after_crossing(
            &self.database_file,
            after,
            None,
        )?;
        let post_profile = if crate::journal::journal_path(&self.database_file).exists() {
            crate::RedbCommitProfile::Standard
        } else {
            crate::RedbCommitProfile::Hardened
        };
        crate::store::validate_follower_open(
            &database,
            &self.database_file,
            &crate::media::RealJournalMedia,
            post_profile,
        )?;
        Ok(anchor.point)
    }

    /// Crosses an attached follower into the incarnation a `Fork` anchor
    /// starts, in place (ADR-0410 decision 2): the anchor must be the
    /// canonical anchor of its promotion, and its inheritance fact must name
    /// exactly this store's lineage and applied point as the predecessor
    /// tail. One durable transaction applies the anchor's mutations and
    /// installs the new lineage with the anchor as its tail and resume point.
    /// Any other store is refused and left unchanged. Returns the new lineage.
    ///
    /// A lossless switchover anchor of the store's own incarnation crosses
    /// by [`Self::advance_attached_follower_to_switchover_anchor`] at the
    /// lineage its promotion published (ADR-0387 Amendment 2 item 6).
    pub fn advance_attached_follower_across_fork_anchor(
        &mut self,
        encoded_anchor_receipt: &[u8],
    ) -> Result<ChangelogLineageV3, StorageError> {
        self.verify_path_custody()?;
        let receipt =
            AuthoritativeTransactionV3::decode(encoded_anchor_receipt).map_err(|_| corrupt())?;
        if receipt.binding().predecessor.is_some() {
            let new_lineage =
                SwitchoverAnchor::decode_published(encoded_anchor_receipt)?.published_lineage()?;
            self.advance_attached_follower_to_switchover_anchor(
                new_lineage,
                encoded_anchor_receipt,
            )?;
            return Ok(new_lineage);
        }
        let anchor = crate::promotion_cutover::fork_anchor(&receipt)?;
        let new_lineage = anchor.successor;
        // ADR-0422 decision 8: decide crossing permission against the journal
        // tail by materializing any pending follower journal suffix first.
        crate::RedbFollowerStore::materialize_journal_if_present(&self.database_file)?;
        let (file, mut marker) = self.pin_admissible_store()?;
        let inspection = self.inspect_pinned_store(&file)?;
        let before = {
            let read = inspection.begin_read()?;
            if !crate::follower_lifecycle::is_attached(&read)? {
                return Err(corrupt());
            }
            let before =
                crate::changelog_v3_roots::read_checkpoint_roots_for_registry_completion(&read)?
                    .ok_or_else(corrupt)?;
            let predecessor = anchor.predecessor.lineage();
            if before.lineage().database_id() != predecessor.database_id()
                || before.lineage().history_incarnation() != predecessor.history_incarnation()
                || before.lineage().catalog_digest() != new_lineage.catalog_digest()
                || before.tail() != anchor.predecessor.tail()
            {
                return Err(corrupt());
            }
            let tables = table_inventory(&read)?;
            let rewind = Rewind::default();
            for mutation in receipt.mutations() {
                if !tables.contains(mutation.namespace().table()) {
                    return Err(corrupt());
                }
                rewind.check_predecessor(&read, mutation)?;
            }
            before
        };

        let database = inspection.into_writable(&file)?;
        let mut transaction = database.begin_write().map_err(transaction_error)?;
        transaction.set_two_phase_commit(true);
        transaction
            .set_durability(Durability::Immediate)
            .map_err(|_| invariant())?;
        // As the switchover advance: the maintenance lock excludes writers,
        // and the inspected state is bound by its roots.
        if crate::changelog_v3_roots::read_checkpoint_roots_for_write(&transaction)? != Some(before)
        {
            return Err(corrupt());
        }
        let after = ChangelogHistoryStateV3::new(
            new_lineage,
            anchor.point,
            anchor.point,
            anchor.point,
            new_lineage.leadership_epoch(),
        )
        .map_err(|_| corrupt())?;
        let tables = table_inventory(&transaction)?;
        for mutation in receipt.mutations() {
            if !tables.contains(mutation.namespace().table()) {
                return Err(corrupt());
            }
            check_predecessor(&transaction, mutation)?;
        }
        let encoded_history = encode_changelog_history_state_v3(after).map_err(codec_error)?;
        let allocator = encode_changelog_transaction_allocator_v3(after.expected_allocator())
            .map_err(codec_error)?;
        // The store keeps its instance identity (ADR-0398 decision 3).
        let attached = encode_replication_follower_state_v3(
            crate::follower_lifecycle::current_for_write(&transaction)?
                .reattached(new_lineage, anchor.point, Some(anchor.point))
                .map_err(|_| corrupt())?,
        )
        .map_err(codec_error)?;
        let epoch =
            encode_leadership_epoch_v1(new_lineage.leadership_epoch()).map_err(codec_error)?;
        for mutation in receipt.mutations() {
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
        self.require_pinned_store(&file)?;
        super::super::path_guard::check_admissible_marker(&mut marker)?;
        transaction.commit().map_err(commit_error)?;
        // ADR-0422 decision 8: reanchor the follower journal at the fork anchor
        // in a fresh synced extent (preserving Compact vs Standard extent
        // profile) so no journaled frame past the anchor survives.
        crate::RedbFollowerStore::reanchor_journal_after_crossing(
            &self.database_file,
            after,
            None,
        )?;
        // ADR-0392 D9: a follower applying a Fork anchor changes history_incarnation;
        // rewrite an existing sidecar's binding after that commit.
        if new_lineage.history_incarnation() != before.lineage().history_incarnation() {
            let prev_binding = riffdb_storage_api::StoredSidecarBindingV1::new(
                before.lineage().database_id(),
                before.lineage().history_incarnation(),
            )
            .map_err(|_| corrupt())?;
            let next_binding = riffdb_storage_api::StoredSidecarBindingV1::new(
                new_lineage.database_id(),
                new_lineage.history_incarnation(),
            )
            .map_err(|_| corrupt())?;
            crate::derived::binding::rewrite_sidecar_binding_if_present(
                &self.database_file,
                Some(prev_binding),
                next_binding,
            )?;
        }
        let post_profile = if crate::journal::journal_path(&self.database_file).exists() {
            crate::RedbCommitProfile::Standard
        } else {
            crate::RedbCommitProfile::Hardened
        };
        crate::store::validate_follower_open(
            &database,
            &self.database_file,
            &crate::media::RealJournalMedia,
            post_profile,
        )?;
        Ok(new_lineage)
    }

    /// How many demotions of the store at `path` in this process replayed its
    /// journal before deciding their refusals. Keyed by store so concurrent
    /// tests in one process do not observe each other. Test evidence only.
    #[cfg(any(test, feature = "test-fixtures"))]
    #[doc(hidden)]
    #[must_use]
    pub fn demotion_journal_replays_for_test(path: &Path) -> usize {
        DEMOTION_JOURNAL_REPLAYS.lock().map_or(0, |replayed| {
            replayed.iter().filter(|p| p.as_path() == path).count()
        })
    }

    /// Pins the store file and its admissible format marker under custody.
    fn pin_admissible_store(&self) -> Result<(File, File), StorageError> {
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
        self.require_pinned_store(&file)?;
        Ok((file, marker))
    }

    fn require_pinned_store(&self, file: &File) -> Result<(), StorageError> {
        let name = self.database_file.file_name().ok_or_else(invariant)?;
        if !self
            .database_parent_guard
            .regular_file_matches(name, file)?
        {
            return Err(corrupt());
        }
        Ok(())
    }

    /// Opens the pinned store for inspection through its handle; the name must
    /// still denote that file afterwards (defence in depth).
    fn inspect_pinned_store(&self, file: &File) -> Result<InspectionEngine, StorageError> {
        let engine = InspectionEngine::open(file)?;
        self.require_pinned_store(file)?;
        Ok(engine)
    }
}

#[cfg(any(test, feature = "test-fixtures"))]
static DEMOTION_JOURNAL_REPLAYS: std::sync::Mutex<Vec<std::path::PathBuf>> =
    std::sync::Mutex::new(Vec::new());

/// A lossless switchover `Promotion` anchor receipt, checked from its bytes
/// alone: no store state is needed to refuse a malformed or non-canonical one.
struct SwitchoverAnchor {
    record: riffdb_storage_api::StoredPromotionAdministrationV1,
    receipt: AuthoritativeTransactionV3,
    handoff: ChangelogHistoryPointV3,
    point: ChangelogHistoryPointV3,
}

impl SwitchoverAnchor {
    /// Decodes and checks `encoded` against the lineage its own promotion
    /// record published, which every check of [`Self::decode`] then binds.
    fn decode_published(encoded: &[u8]) -> Result<Self, StorageError> {
        let receipt = AuthoritativeTransactionV3::decode(encoded).map_err(|_| corrupt())?;
        let published = receipt
            .mutations()
            .iter()
            .filter(|mutation| mutation.namespace() == N::Audit)
            .find_map(|mutation| {
                mutation
                    .value()
                    .and_then(|bytes| decode_promotion_administration(bytes).ok())
                    .and_then(|decoded| {
                        decoded
                            .value()
                            .attempt()
                            .selection()
                            .map(|selection| selection.published_lineage())
                    })
            })
            .ok_or_else(corrupt)?;
        Self::decode(published, encoded)
    }

    /// The lineage the anchor's promotion published.
    fn published_lineage(&self) -> Result<ChangelogLineageV3, StorageError> {
        Ok(self
            .record
            .attempt()
            .selection()
            .ok_or_else(corrupt)?
            .published_lineage())
    }

    fn decode(new_lineage: ChangelogLineageV3, encoded: &[u8]) -> Result<Self, StorageError> {
        let catalog = new_lineage.catalog_digest();
        if catalog != AuthoritativeStateCatalogV3.digest() {
            return Err(corrupt());
        }
        let receipt = AuthoritativeTransactionV3::decode(encoded).map_err(|_| corrupt())?;
        let handoff_seq = receipt.binding().predecessor.ok_or_else(corrupt)?;
        let handoff = ChangelogHistoryPointV3::new(
            handoff_seq,
            receipt.binding().prior_history_hash,
            receipt.binding().predecessor_frontier,
        );
        if receipt.attribution() != ChangelogAttributionV3::Promotion
            || receipt.binding().database_id != new_lineage.database_id()
            || receipt.binding().history_incarnation != new_lineage.history_incarnation()
            || receipt.binding().sequence != handoff_seq.checked_next().ok_or_else(corrupt)?
        {
            return Err(corrupt());
        }
        // F-08: Verify `receipt` is byte-for-byte identical to the canonical
        // `promotion_cutover::receipt(&record)` derived from its
        // `StoredPromotionAdministrationV1` record (blocking arbitrary entity,
        // capability, or contract mutations injected via Phase 2 demotion).
        let record = receipt
            .mutations()
            .iter()
            .filter(|mutation| mutation.namespace() == N::Audit)
            .find_map(|mutation| {
                mutation
                    .value()
                    .and_then(|bytes| decode_promotion_administration(bytes).ok())
                    .map(|decoded| decoded.value().clone())
            })
            .ok_or_else(corrupt)?;
        let selection = record.attempt().selection().ok_or_else(corrupt)?;
        if !selection.is_lossless_switchover()
            || selection.published_lineage() != new_lineage
            || selection.applied() != handoff
        {
            return Err(corrupt());
        }
        if receipt != crate::promotion_cutover::receipt(&record)? {
            return Err(corrupt());
        }
        let point = ChangelogHistoryPointV3::from_receipt(&receipt).map_err(|_| corrupt())?;
        Ok(Self {
            record,
            receipt,
            handoff,
            point,
        })
    }

    /// A catalog V3 switchover's field 17 must name the fact that minted the
    /// incarnation, as this store's own retained Audit rows resolve it from
    /// the source history's anchor (ADR-0395 decision 3); the decoded
    /// reference alone confers nothing. Catalog V2 carries no reference.
    fn verify_incarnation_fact(
        &self,
        audit: &impl ReadableTable<&'static [u8], &'static [u8]>,
    ) -> Result<(), StorageError> {
        let selection = self.record.attempt().selection().ok_or_else(corrupt)?;
        let source = selection.evidence().source_history();
        if source.lineage().catalog_digest() != AuthoritativeStateCatalogV3.digest() {
            return Ok(());
        }
        let fact = crate::native_source_fresh::inheritance::read_minting_fact(
            audit,
            source.anchor(),
            &riffdb_types::ProjectionSourceWorkingBudgetV1::new(),
        )
        .map_err(|_| corrupt())?;
        if fact.database_id != source.lineage().database_id()
            || fact.history_incarnation != source.lineage().history_incarnation()
            || self.record.incarnation_fact() != Some(fact.reference)
        {
            return Err(corrupt());
        }
        Ok(())
    }

    /// The store's roots must be of an epoch below `new_lineage`'s, which is
    /// the designated one and never derived (ADR-0403 decision 8), and hold
    /// the handoff point at or below their tail.
    fn admits(
        &self,
        before: ChangelogHistoryStateV3,
        new_lineage: ChangelogLineageV3,
    ) -> Result<(), StorageError> {
        if before.lineage().database_id() != new_lineage.database_id()
            || before.lineage().history_incarnation() != new_lineage.history_incarnation()
            || before.lineage().leadership_epoch() >= new_lineage.leadership_epoch()
            || before.lineage().catalog_digest() != new_lineage.catalog_digest()
            || self.handoff.sequence() > before.tail().sequence()
            || self.handoff.frontier().application() != before.tail().frontier().application()
        {
            return Err(corrupt());
        }
        Ok(())
    }

    fn follower_state(
        &self,
        new_lineage: ChangelogLineageV3,
    ) -> Result<ChangelogHistoryStateV3, StorageError> {
        // The demotion anchor is a boundary at the new lineage's epoch.
        ChangelogHistoryStateV3::new(
            new_lineage,
            self.point,
            self.point,
            self.point,
            new_lineage.leadership_epoch(),
        )
        .map_err(|_| corrupt())
    }

    /// The encoded administration allocator as it stood at the handoff point.
    fn handoff_allocator(&self) -> Result<Vec<u8>, StorageError> {
        let allocator = match self.handoff.frontier().administration() {
            None => AdministrationSequenceAllocator::initial(),
            Some(last) => match last.checked_next() {
                Some(next) => AdministrationSequenceAllocator::next(next),
                None => AdministrationSequenceAllocator::Exhausted,
            },
        };
        Ok(encode_administration_sequence_allocator_v1(allocator)
            .map_err(codec_error)?
            .as_bytes()
            .to_vec())
    }
}

/// The former epoch's source-only tail that a demotion or anchor advance
/// removes, decided on inspection and applied unchanged in the write.
#[derive(Default)]
struct Rewind {
    audit: Vec<Vec<u8>>,
    audit_by_request: Vec<Vec<u8>>,
    /// Populated only when the locator table exists.
    audit_locators: Vec<Vec<u8>>,
    /// The handoff administration allocator; present exactly when rewinding.
    administration_allocator: Option<Vec<u8>>,
}

impl Rewind {
    /// The value a row holds once this rewind is applied, or `None` when the
    /// rewind does not touch the mutation's row.
    fn prior(&self, mutation: &AuthoritativeMutationV3) -> Option<Option<&[u8]>> {
        let namespace = mutation.namespace();
        if let Some(allocator) = &self.administration_allocator
            && namespace.metadata_key() == Some(META_ADMINISTRATION_SEQUENCE)
        {
            return Some(Some(allocator.as_slice()));
        }
        let removed = if namespace == AuthoritativeNamespaceV3::from(N::Audit) {
            &self.audit
        } else if namespace == AuthoritativeNamespaceV3::from(N::AuditByRequest) {
            &self.audit_by_request
        } else if namespace == AuthoritativeNamespaceV3::from(N::AuditByRequestLocators) {
            &self.audit_locators
        } else {
            return None;
        };
        removed
            .iter()
            .any(|key| key.as_slice() == mutation.key())
            .then_some(None)
    }

    /// Checks `mutation`'s predecessor against the state this rewind leaves.
    fn check_predecessor(
        &self,
        read: &ReadTransaction,
        mutation: &AuthoritativeMutationV3,
    ) -> Result<(), StorageError> {
        if mutation.namespace().is_retired_locator_table() {
            return Err(corrupt());
        }
        match self.prior(mutation) {
            Some(prior) if mutation.matches_prior(prior) => Ok(()),
            Some(_) => Err(corrupt()),
            None => check_predecessor(read, mutation),
        }
    }

    /// Applies the rewind. Inspection proved every table it touches exists,
    /// so it creates none.
    fn apply(&self, transaction: &WriteTransaction) -> Result<(), StorageError> {
        for (definition, keys) in [
            (AUDIT, &self.audit),
            (AUDIT_BY_REQUEST, &self.audit_by_request),
            (AUDIT_BY_REQUEST_LOCATORS, &self.audit_locators),
        ] {
            if keys.is_empty() {
                continue;
            }
            let mut table = transaction.open_table(definition).map_err(table_error)?;
            for key in keys {
                let _ = table
                    .remove(key.as_slice())
                    .map_err(precommit_storage_error)?;
            }
        }
        if let Some(allocator) = &self.administration_allocator {
            transaction
                .open_table(META)
                .map_err(table_error)?
                .insert(META_ADMINISTRATION_SEQUENCE, allocator.as_slice())
                .map_err(precommit_storage_error)?;
        }
        Ok(())
    }

    /// Refuses a rewind whose rows name a table the store does not hold.
    fn require_tables(&self, tables: &BTreeSet<&'static str>) -> Result<(), StorageError> {
        for (definition, keys) in [
            (AUDIT, &self.audit),
            (AUDIT_BY_REQUEST, &self.audit_by_request),
            (AUDIT_BY_REQUEST_LOCATORS, &self.audit_locators),
        ] {
            if !keys.is_empty() && !tables.contains(redb::TableHandle::name(&definition)) {
                return Err(corrupt());
            }
        }
        Ok(())
    }
}

struct Plan {
    before: ChangelogHistoryStateV3,
    rewind: Rewind,
    /// COMMITS history stubs with their resolved segments, to inline.
    hydrated: Vec<(Vec<u8>, Vec<u8>)>,
    /// Keep replicated validated-prefix state when no rewound receipt past the
    /// handoff touched it, so a later failover's validated-prefix receipt finds
    /// the prior it names (ADR-0410 Amendment 9 decision 3).
    validated_prefix: ValidatedPrefix,
}

/// Decides every refusal of a demotion on a read transaction.
fn plan_demotion(
    read: &ReadTransaction,
    expected_handoff: ChangelogHistoryPointV3,
    new_lineage: ChangelogLineageV3,
    anchor: &SwitchoverAnchor,
) -> Result<Plan, StorageError> {
    let before =
        crate::changelog_v3_roots::validate_retained_history_for_registry_completion(read)?
            .ok_or_else(corrupt)?;
    if before.tail().sequence() < expected_handoff.sequence() {
        return Err(corrupt());
    }
    anchor.admits(before, new_lineage)?;
    anchor.verify_incarnation_fact(&read.open_table(AUDIT).map_err(table_error)?)?;
    let tables = table_inventory(read)?;
    let handoff = anchor.handoff;

    // Rewind any fenced-only ServiceAudit / SourceOnly / lifecycle receipts appended
    // on the former primary after the promoted follower's handoff point (for example,
    // the stream-audit receipt of `authenticated_primary_fence` or `CleanClose`),
    // failing closed if any application, contract, or capability state changed.
    let mut rewind = Rewind::default();
    let mut rewind_touched_validated_prefix = false;
    if before.tail().sequence() > handoff.sequence() {
        let mut audit_locators = Vec::new();
        let mut cursor_point = before.tail();
        let history_tbl = read.open_table(HISTORY).map_err(table_error)?;
        let mut seq = before.tail().sequence().get();
        while seq > handoff.sequence().get() {
            let row = history_tbl
                .get(seq.to_be_bytes().as_slice())
                .map_err(precommit_storage_error)?
                .ok_or_else(corrupt)?;
            let resolved = crate::history_stub::resolve_history_value(row.value())?;
            let rec = AuthoritativeTransactionV3::decode(&resolved).map_err(|_| corrupt())?;
            let rec_point = ChangelogHistoryPointV3::from_receipt(&rec).map_err(|_| corrupt())?;
            if rec_point != cursor_point
                || rec_point.frontier().application() != handoff.frontier().application()
            {
                return Err(corrupt());
            }
            for mutation in rec.mutations() {
                let ns = mutation.namespace();
                let removed = if ns == AuthoritativeNamespaceV3::from(N::Audit) {
                    Some(&mut rewind.audit)
                } else if ns == AuthoritativeNamespaceV3::from(N::AuditByRequest) {
                    Some(&mut rewind.audit_by_request)
                } else if ns == AuthoritativeNamespaceV3::from(N::AuditByRequestLocators) {
                    Some(&mut audit_locators)
                } else if ns.table() == redb::TableHandle::name(&VALIDATED_PREFIX_ENTITY_HEADS)
                    || ns.metadata_key() == Some(META_VALIDATED_PREFIX_CHECKPOINT)
                {
                    rewind_touched_validated_prefix = true;
                    None
                } else if ns == AuthoritativeNamespaceV3::from(N::NextAdministrationSequence)
                    || ns == AuthoritativeNamespaceV3::from(N::NextChangelogTransaction)
                    || ns == AuthoritativeNamespaceV3::from(N::ChangelogHistoryState)
                    || ns.class()
                        == ReplicationAuthorityClassV1::ReplicationControl(
                            ReplicationTransferV1::SourceOnly,
                        )
                    || ns.metadata_key() == Some(META_CLEAN_CLOSE_LIFECYCLE)
                {
                    None
                } else {
                    return Err(corrupt());
                };
                if let Some(removed) = removed {
                    if mutation.expected_hash().is_some() {
                        return Err(corrupt());
                    }
                    removed.push(mutation.key().to_vec());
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
        if cursor_point != handoff {
            return Err(corrupt());
        }
        if tables.contains(redb::TableHandle::name(&AUDIT_BY_REQUEST_LOCATORS)) {
            rewind.audit_locators = audit_locators;
        }
        rewind.administration_allocator = Some(anchor.handoff_allocator()?);
    } else if before.tail() != handoff {
        return Err(corrupt());
    }
    rewind.require_tables(&tables)?;
    let hydrated = hydrated_commits(read, &tables)?;
    for mutation in anchor.receipt.mutations() {
        if !tables.contains(mutation.namespace().table()) {
            return Err(corrupt());
        }
        rewind.check_predecessor(read, mutation)?;
    }
    let validated_prefix = if rewind_touched_validated_prefix {
        ValidatedPrefix::Retire
    } else {
        ValidatedPrefix::Keep
    };
    Ok(Plan {
        before,
        rewind,
        hydrated,
        validated_prefix,
    })
}

/// Whether a demotion retires the store's validated prefix, which is
/// replicated authoritative state.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ValidatedPrefix {
    /// A switchover demotion: its rewind cannot restore the prefix at the
    /// handoff (ADR-0353).
    Retire,
    /// A `Fork` conversion at T: the state at T is kept whole (ADR-0410
    /// Amendment 11).
    Keep,
}

/// Drops the source-only population a demoted store no longer holds: the
/// `HISTORY` and `SOURCE_HOLDS` tables, the source-only, admission-root and
/// lifecycle metadata, and, unless `validated_prefix` keeps them, the
/// validated-prefix rows.
fn retire_source_state(
    transaction: &WriteTransaction,
    tables: &BTreeSet<&'static str>,
    validated_prefix: ValidatedPrefix,
) -> Result<(), StorageError> {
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
    if validated_prefix == ValidatedPrefix::Retire
        && tables.contains(redb::TableHandle::name(&VALIDATED_PREFIX_ENTITY_HEADS))
    {
        let _ = transaction
            .delete_table(VALIDATED_PREFIX_ENTITY_HEADS)
            .map_err(table_error)?;
    }
    drop(
        transaction
            .open_table(VALIDATED_PREFIX_ENTITY_HEADS)
            .map_err(table_error)?,
    );
    let mut meta = transaction.open_table(META).map_err(table_error)?;
    for namespace in N::ALL {
        if namespace.class()
            == ReplicationAuthorityClassV1::ReplicationControl(ReplicationTransferV1::SourceOnly)
            && let Some(meta_key) = namespace.metadata_key()
        {
            meta.remove(meta_key).map_err(precommit_storage_error)?;
        }
    }
    meta.remove(crate::primary_admission_roots::key()?)
        .map_err(precommit_storage_error)?;
    meta.remove(META_CLEAN_CLOSE_LIFECYCLE)
        .map_err(precommit_storage_error)?;
    if validated_prefix == ValidatedPrefix::Retire {
        meta.remove(META_VALIDATED_PREFIX_CHECKPOINT)
            .map_err(precommit_storage_error)?;
    }
    Ok(())
}

/// One `COMMITS` key with its resolved segment.
type HydratedRow = (Vec<u8>, Vec<u8>);

/// The history stubs in `COMMITS`, each with its resolved segment, to inline
/// before the source's sealed extents are retired.
fn hydrated_commits(
    read: &ReadTransaction,
    tables: &BTreeSet<&'static str>,
) -> Result<Vec<HydratedRow>, StorageError> {
    let mut hydrated = Vec::new();
    if tables.contains(redb::TableHandle::name(&COMMITS)) {
        let commits = read.open_table(COMMITS).map_err(table_error)?;
        for entry in commits.iter().map_err(precommit_storage_error)? {
            let (k, v) = entry.map_err(precommit_storage_error)?;
            if crate::history_stub::HistoryStub::decode(v.value())?.is_some() {
                let resolved = crate::history_stub::resolve_commits_value(v.value())?;
                hydrated.push((k.value().to_vec(), resolved.into_owned()));
            }
        }
    }
    Ok(hydrated)
}

/// Decides every refusal of a deposed primary's `Fork` demotion on a read
/// transaction (ADR-0410 Amendment 9 decision 3): a primary store whose
/// retained history ends exactly at the anchor's predecessor tail, with no
/// rewind, and whose rows the anchor's mutations expect.
fn plan_fork_demotion(
    read: &ReadTransaction,
    anchor: &crate::promotion_cutover::ForkAnchor,
    receipt: &AuthoritativeTransactionV3,
    range_end: Option<ChangelogHistoryPointV3>,
) -> Result<Plan, StorageError> {
    if crate::follower_lifecycle::is_attached(read)? {
        return Err(corrupt());
    }
    let before =
        crate::changelog_v3_roots::validate_retained_history_for_registry_completion(read)?
            .ok_or_else(corrupt)?;
    let predecessor = anchor.predecessor.lineage();
    let fork_point = anchor.predecessor.tail();
    if before.lineage().database_id() != predecessor.database_id()
        || before.lineage().history_incarnation() != predecessor.history_incarnation()
        || before.lineage().catalog_digest() != anchor.successor.catalog_digest()
    {
        return Err(corrupt());
    }
    match range_end {
        None if before.tail() == fork_point => {}
        // Amendment 10 decision 3: the tail is the receipt's range end, the
        // frame at T is the fact's, and the range is source-only.
        Some(end) if before.tail() == end && end.sequence() > fork_point.sequence() => {
            let suffix = scan_primary_suffix(read, fork_point.sequence(), end.sequence())?;
            if suffix.fork_point != Some(fork_point) || !suffix.source_only() {
                return Err(corrupt());
            }
        }
        _ => return Err(corrupt()),
    }
    let tables = table_inventory(read)?;
    let rewind = Rewind::default();
    for mutation in receipt.mutations() {
        if !tables.contains(mutation.namespace().table()) {
            return Err(corrupt());
        }
        rewind.check_predecessor(read, mutation)?;
    }
    Ok(Plan {
        before,
        rewind,
        hydrated: hydrated_commits(read, &tables)?,
        validated_prefix: ValidatedPrefix::Keep,
    })
}

/// A primary store's own frames past a fork point (ADR-0410 Amendment 10
/// decision 3).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PrimarySuffixV1 {
    /// The store's point at the fork point's sequence, if it retains it.
    pub fork_point: Option<ChangelogHistoryPointV3>,
    /// The store's tail, or the first frame past the fork point that is not
    /// source-only.
    pub tail: ChangelogHistoryPointV3,
    /// The attribution of the first frame from the fork point's sequence + 1
    /// through the tail that carries a mutation or advances a frontier;
    /// `None` when every frame in the range is source-only.
    pub first_not_source_only: Option<ChangelogAttributionV3>,
}

impl PrimarySuffixV1 {
    /// Whether every frame from the fork point's sequence + 1 through the
    /// tail carries no mutation and advances no frontier.
    #[must_use]
    pub fn source_only(&self) -> bool {
        self.first_not_source_only.is_none()
    }
}

/// Whether `receipt` is a source-only frame: one that carries no mutation
/// and advances no frontier (`AuthoritativeTransactionV3` validation admits
/// these attributions only so).
fn source_only_frame(receipt: &AuthoritativeTransactionV3) -> bool {
    matches!(
        receipt.attribution(),
        ChangelogAttributionV3::CleanClose
            | ChangelogAttributionV3::DirtyActivation
            | ChangelogAttributionV3::V3Rotation
            | ChangelogAttributionV3::HistoryReclamation
            | ChangelogAttributionV3::ReplicationSourceHold
    ) && receipt.mutations().is_empty()
}

/// Reads the retained frame at `fork_sequence` and scans the frames after
/// it through `tail_sequence`, stopping at the first that is not
/// source-only. One bounded walk of the range.
fn scan_primary_suffix(
    read: &ReadTransaction,
    fork_sequence: riffdb_storage_api::ChangelogTransactionSequence,
    tail_sequence: riffdb_storage_api::ChangelogTransactionSequence,
) -> Result<PrimarySuffixV1, StorageError> {
    let rows = read.open_table(HISTORY).map_err(table_error)?;
    let frame = |sequence: u64| -> Result<Option<AuthoritativeTransactionV3>, StorageError> {
        let Some(row) = rows
            .get(sequence.to_be_bytes().as_slice())
            .map_err(precommit_storage_error)?
        else {
            return Ok(None);
        };
        let bytes = crate::history_stub::resolve_history_value(row.value())?;
        AuthoritativeTransactionV3::decode(&bytes)
            .map(Some)
            .map_err(|_| corrupt())
    };
    let fork_point = frame(fork_sequence.get())?
        .map(|receipt| ChangelogHistoryPointV3::from_receipt(&receipt).map_err(|_| corrupt()))
        .transpose()?;
    let mut tail = fork_point.ok_or_else(corrupt)?;
    let mut first_not_source_only = None;
    for sequence in fork_sequence.get().saturating_add(1)..=tail_sequence.get() {
        let receipt = frame(sequence)?.ok_or_else(corrupt)?;
        tail = ChangelogHistoryPointV3::from_receipt(&receipt).map_err(|_| corrupt())?;
        if !source_only_frame(&receipt) {
            first_not_source_only = Some(receipt.attribution());
            break;
        }
    }
    Ok(PrimarySuffixV1 {
        fork_point,
        tail,
        first_not_source_only,
    })
}

/// Decides every refusal of an attached follower's anchor advance on a read
/// transaction.
fn plan_anchor_advance(
    read: &ReadTransaction,
    new_lineage: ChangelogLineageV3,
    anchor: &SwitchoverAnchor,
) -> Result<Plan, StorageError> {
    if !crate::follower_lifecycle::is_attached(read)? {
        return Err(corrupt());
    }
    let before = crate::changelog_v3_roots::read_checkpoint_roots_for_registry_completion(read)?
        .ok_or_else(corrupt)?;
    anchor.admits(before, new_lineage)?;
    anchor.verify_incarnation_fact(&read.open_table(AUDIT).map_err(table_error)?)?;
    let tables = table_inventory(read)?;
    let handoff = anchor.handoff;

    // If the sibling follower replicated post-fence source-only (`ServiceAudit`,
    // `Retention`, or `Replication` hold-maintenance) frames on the predecessor
    // primary's epoch after `handoff_point`, rewind ONLY those verified entries;
    // fail closed if any catalog, capability, fence, or promotion record exists
    // above `handoff_point.frontier().administration()`.
    let mut rewind = Rewind::default();
    if before.tail().sequence() > handoff.sequence() {
        if before
            .tail()
            .sequence()
            .get()
            .saturating_sub(handoff.sequence().get())
            > 4_096
        {
            return Err(corrupt());
        }
        // M-1: When local `HISTORY` retains the tail receipts, prove exact
        // cryptographic hash-chain ancestry back to `handoff_point` before
        // rewinding source-only audit entries.
        if tables.contains(redb::TableHandle::name(&HISTORY)) {
            let history_tbl = read.open_table(HISTORY).map_err(table_error)?;
            let mut cursor_point = before.tail();
            let mut seq = before.tail().sequence().get();
            let mut walked_any = false;
            while seq > handoff.sequence().get() {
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
                let rec = AuthoritativeTransactionV3::decode(&resolved).map_err(|_| corrupt())?;
                let rec_point =
                    ChangelogHistoryPointV3::from_receipt(&rec).map_err(|_| corrupt())?;
                if rec_point != cursor_point
                    || rec_point.frontier().application() != handoff.frontier().application()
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
            if walked_any && cursor_point != handoff {
                return Err(corrupt());
            }
        }
        let start_key = match handoff.frontier().administration() {
            None => crate::keys::encode_audit_key(
                riffdb_types::AdministrationSequence::new(1).ok_or_else(corrupt)?,
            ),
            Some(last) => crate::keys::encode_audit_key(last.checked_next().ok_or_else(corrupt)?),
        };
        {
            let audit = read.open_table(AUDIT).map_err(table_error)?;
            for row in audit
                .range(start_key.as_slice()..)
                .map_err(precommit_storage_error)?
            {
                let (k, v) = row.map_err(precommit_storage_error)?;
                let decoded = crate::codec::decode_administration_audit_record_v1(v.value())?;
                let sequence = match decoded.value() {
                    riffdb_storage_api::StoredAdministrationAuditRecordV1::Service(rec) => {
                        rewind.audit_by_request.push(
                            crate::keys::encode_audit_by_request_key(
                                rec.request_id(),
                                rec.administration_sequence(),
                            )
                            .to_vec(),
                        );
                        rec.administration_sequence()
                    }
                    riffdb_storage_api::StoredAdministrationAuditRecordV1::Retention(rec) => {
                        rec.administration_sequence()
                    }
                    riffdb_storage_api::StoredAdministrationAuditRecordV1::Replication(rec) => {
                        rec.administration_sequence()
                    }
                    _ => return Err(corrupt()),
                };
                if k.value() != crate::keys::encode_audit_key(sequence) {
                    return Err(corrupt());
                }
                rewind.audit.push(k.value().to_vec());
            }
        }
        if tables.contains(redb::TableHandle::name(&AUDIT_BY_REQUEST_LOCATORS)) {
            rewind.audit_locators = rewind.audit_by_request.clone();
        }
        rewind.administration_allocator = Some(anchor.handoff_allocator()?);
    } else if before.tail() != handoff {
        return Err(corrupt());
    }
    rewind.require_tables(&tables)?;
    for mutation in anchor.receipt.mutations() {
        if !tables.contains(mutation.namespace().table()) {
            return Err(corrupt());
        }
        rewind.check_predecessor(read, mutation)?;
    }
    Ok(Plan {
        before,
        rewind,
        hydrated: Vec::new(),
        validated_prefix: ValidatedPrefix::Keep,
    })
}

fn dest_key(namespace: N) -> Result<&'static str, StorageError> {
    namespace.metadata_key().ok_or_else(corrupt)
}

/// A process cut around the demotion commit, for crash tests only.
fn edge(_name: &str) {
    #[cfg(any(test, feature = "test-fixtures"))]
    if std::env::var("RIFFDB_DEMOTION_CUTOVER_CRASH_EDGE")
        .ok()
        .as_deref()
        == Some(_name)
    {
        crate::hooks::abort_without_core_dump();
    }
}
