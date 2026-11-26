//! Prepared V3 lineage reset inside the existing offline incarnation transaction.

pub(crate) use crate::native_source_fresh::inheritance::RestoreSelectionIdentityV1;
use crate::{
    changelog_v3_activation::{HISTORY, SOURCE_HOLDS},
    changelog_v3_roots::validate_retained_history_for_write,
    error::{codec_error, precommit_storage_error, storage_error, table_error},
    layout::{META, META_HISTORY_INCARNATION},
};
use redb::{ReadableTable, ReadableTableMetadata, WriteTransaction};
use riffdb_storage_api::{
    AuthoritativeNamespaceV1 as N, AuthoritativeNamespaceV3, AuthoritativeStateCatalogV3,
    AuthoritativeTransactionBindingV3, AuthoritativeTransactionV3, ChangelogAttributionV3,
    ChangelogHistoryPointV3, ChangelogHistoryStateV3, ChangelogLineageV3,
    ChangelogTransactionAllocator, NativeTransitionEnvelopeBytesV1, ReplicationAuthorityClassV1,
    ReplicationFollowerStateV3, ReplicationTransferV1, SourceInheritanceAdministrationPartsV1,
    SourceInheritanceAdministrationV1, SourceInheritanceCauseV1,
    SourceInheritancePredecessorScalarsV1, StorageError, StorageErrorKind, proto_codec::*,
};
use riffdb_types::ProjectionSourceWorkingBudgetV1;

pub(super) struct PreparedRestoreAnchor {
    predecessor: ChangelogHistoryStateV3,
    successor: ChangelogHistoryStateV3,
    history: CanonicalStoredEnvelopeV1,
    allocator: CanonicalStoredEnvelopeV1,
    follower: CanonicalStoredEnvelopeV1,
    admission: Option<CanonicalStoredEnvelopeV1>,
    receipt: Vec<u8>,
    /// Catalog V3 only: the anchor transaction whose mutations carry the
    /// inheritance fact and every changed stamp (ADR-0326 decision 14).
    native: Option<AuthoritativeTransactionV3>,
}

impl PreparedRestoreAnchor {
    pub(super) fn prepare(
        transaction: &WriteTransaction,
        incarnation: u64,
        selection: RestoreSelectionIdentityV1,
        store_instance: riffdb_types::StoreInstanceId,
    ) -> Result<Option<Self>, StorageError> {
        // Same transitional routing as the existing journal and Immediate owners.
        // Final activation still must make total current-registry root erasure
        // unconditionally fatal. Any present V3 control already requires strict
        // validation; this is not permission to repair a partial V3 database.
        if !crate::changelog_v3_journal::has_write_recovery_roots(transaction)? {
            return Ok(None);
        }
        let corrupt = || storage_error(StorageErrorKind::CorruptData);
        let predecessor = validate_retained_history_for_write(transaction)?.ok_or_else(corrupt)?;
        Self::prepare_from_history(
            transaction,
            predecessor,
            incarnation,
            selection,
            store_instance,
        )
    }

    pub(super) fn prepare_validated_restore(
        transaction: &WriteTransaction,
        proof: &crate::restore_history::CompleteRestoreHistory,
        binding: &crate::maintenance::RestoreIntegrityBinding,
        incarnation: u64,
        selection: RestoreSelectionIdentityV1,
        store_instance: riffdb_types::StoreInstanceId,
    ) -> Result<Option<Self>, StorageError> {
        let predecessor = proof.history_for_stamp(transaction, binding)?;
        Self::prepare_from_history(
            transaction,
            predecessor,
            incarnation,
            selection,
            store_instance,
        )
    }

    fn prepare_from_history(
        transaction: &WriteTransaction,
        predecessor: ChangelogHistoryStateV3,
        incarnation: u64,
        selection: RestoreSelectionIdentityV1,
        store_instance: riffdb_types::StoreInstanceId,
    ) -> Result<Option<Self>, StorageError> {
        let corrupt = || storage_error(StorageErrorKind::CorruptData);
        {
            let meta = transaction.open_table(META).map_err(table_error)?;
            crate::primary_admission_roots::require_unfenced(&meta)?;
            if let Some(encoded) = meta
                .get(key(N::CleanCloseLifecycle)?)
                .map_err(precommit_storage_error)?
            {
                let lifecycle = crate::clean_close::CleanCloseLifecycle::decode(encoded.value())
                    .map_err(|_| corrupt())?;
                if lifecycle.database_id() != predecessor.lineage().database_id()
                    || lifecycle.history_incarnation()
                        != predecessor.lineage().history_incarnation()
                {
                    return Err(corrupt());
                }
            }
        }
        if incarnation < predecessor.lineage().history_incarnation() {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        if incarnation == predecessor.lineage().history_incarnation() {
            Self::check_equal_retry(transaction, predecessor)?;
            return Ok(None);
        }
        Self::at_frontier(
            transaction,
            predecessor,
            predecessor.tail().frontier(),
            incarnation,
            selection,
            store_instance,
        )
        .map(Some)
    }

    /// ADR-0326 decision 14: an equal-incarnation retry writes nothing, and on
    /// catalog V3 it is a no-op only over the successor a restore wrote. The
    /// current anchor's control fact must be the inheritance fact naming this
    /// exact lineage. The one exception is a store never restored: at the
    /// initial incarnation its anchor is its own catalog origin.
    fn check_equal_retry(
        transaction: &WriteTransaction,
        current: ChangelogHistoryStateV3,
    ) -> Result<(), StorageError> {
        use crate::native_source_fresh::inheritance as recipe;
        if current.lineage().catalog_digest() != AuthoritativeStateCatalogV3.digest() {
            return Ok(());
        }
        let audit = transaction
            .open_table(crate::layout::AUDIT)
            .map_err(table_error)?;
        let budget = ProjectionSourceWorkingBudgetV1::new();
        let control = recipe::read_anchor_control(&audit, current.anchor(), &budget)
            .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
        let admitted = match control {
            recipe::AnchorControlV1::Inheritance {
                successor_lineage, ..
            } => successor_lineage == current.lineage(),
            recipe::AnchorControlV1::Origin(_) => {
                current.lineage().history_incarnation()
                    == riffdb_storage_api::HISTORY_INCARNATION_INITIAL
            }
            // A promotion wrote this anchor, never a restore.
            recipe::AnchorControlV1::Promotion { .. } => false,
        };
        if admitted {
            Ok(())
        } else {
            Err(storage_error(StorageErrorKind::CorruptData))
        }
    }

    pub(super) fn prepare_private(
        transaction: &WriteTransaction,
        binding: crate::maintenance::PrivateArchiveValidationBinding,
        incarnation: u64,
        selection: RestoreSelectionIdentityV1,
        store_instance: riffdb_types::StoreInstanceId,
    ) -> Result<Self, StorageError> {
        binding.validate_for_write(transaction)?;
        crate::primary_admission_roots::require_unfenced(
            &transaction.open_table(META).map_err(table_error)?,
        )?;
        if incarnation <= binding.predecessor().lineage().history_incarnation() {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        Self::at_frontier(
            transaction,
            binding.predecessor(),
            binding.frontier(),
            incarnation,
            selection,
            store_instance,
        )
    }

    fn at_frontier(
        transaction: &WriteTransaction,
        predecessor: ChangelogHistoryStateV3,
        frontier: riffdb_types::DualFrontier,
        incarnation: u64,
        selection: RestoreSelectionIdentityV1,
        store_instance: riffdb_types::StoreInstanceId,
    ) -> Result<Self, StorageError> {
        let corrupt = || storage_error(StorageErrorKind::CorruptData);
        let lineage = ChangelogLineageV3::new_with_catalog(
            predecessor.lineage().database_id(),
            incarnation,
            predecessor.lineage().leadership_epoch(),
            predecessor.lineage().catalog_digest(),
        )
        .map_err(|_| corrupt())?;
        if lineage.catalog_digest() == AuthoritativeStateCatalogV3.digest() {
            return Self::native_at_frontier(
                transaction,
                predecessor,
                frontier,
                lineage,
                selection,
                store_instance,
            );
        }
        let (sequence, allocator) = ChangelogTransactionAllocator::initial()
            .allocate_one()
            .map_err(|_| storage_error(StorageErrorKind::SequenceExhausted))?;
        let receipt = AuthoritativeTransactionV3::new_for_catalog(
            AuthoritativeTransactionBindingV3 {
                database_id: lineage.database_id(),
                history_incarnation: incarnation,
                predecessor: None,
                sequence,
                predecessor_frontier: frontier,
                covered_frontier: frontier,
                prior_history_hash: [0; 32],
            },
            ChangelogAttributionV3::RestoreAnchor,
            vec![],
            lineage.catalog_digest(),
        )
        .map_err(|_| corrupt())?;
        let point = ChangelogHistoryPointV3::from_receipt(&receipt).map_err(|_| corrupt())?;
        let successor =
            ChangelogHistoryStateV3::new(lineage, point, point, point).map_err(|_| corrupt())?;
        Ok(Self {
            predecessor,
            successor,
            history: encode_changelog_history_state_v3(successor).map_err(codec_error)?,
            allocator: encode_changelog_transaction_allocator_v3(allocator).map_err(codec_error)?,
            // A restored store is a new store (ADR-0398 decision 3).
            follower: encode_replication_follower_state_v3(ReplicationFollowerStateV3::detached(
                store_instance,
            ))
            .map_err(codec_error)?,
            admission: if lineage.catalog_digest()
                == riffdb_storage_api::AuthoritativeStateCatalogV2.digest()
            {
                Some(
                    encode_replication_primary_admission_v1(
                        &riffdb_storage_api::ReplicationPrimaryAdmissionV1::active(lineage)
                            .map_err(|_| corrupt())?,
                    )
                    .map_err(codec_error)?,
                )
            } else {
                None
            },
            receipt: receipt.encode().map_err(|_| corrupt())?,
            native: None,
        })
    }

    /// Catalog V3 RestoreAnchor (ADR-0326 decision 14, ADR-0384 decision 5):
    /// one transaction inserts the inheritance fact at the next administration
    /// sequence, installs the new-incarnation source allocator at `Next(1)`,
    /// attributes every changed stamp and writes Active admission revision 2.
    /// The witness list is empty until sources publish; a predecessor holding
    /// any published source root refuses before any write.
    fn native_at_frontier(
        transaction: &WriteTransaction,
        predecessor: ChangelogHistoryStateV3,
        frontier: riffdb_types::DualFrontier,
        lineage: ChangelogLineageV3,
        selection: RestoreSelectionIdentityV1,
        store_instance: riffdb_types::StoreInstanceId,
    ) -> Result<Self, StorageError> {
        use crate::native_source_fresh::inheritance as recipe;
        let corrupt = || storage_error(StorageErrorKind::CorruptData);
        let budget = ProjectionSourceWorkingBudgetV1::new();
        let (source_allocator, incarnation, registry, watermark) = {
            let meta = transaction.open_table(META).map_err(table_error)?;
            let read = |key: &str| -> Result<Option<Box<[u8]>>, StorageError> {
                Ok(meta
                    .get(key)
                    .map_err(precommit_storage_error)?
                    .map(|value| Box::<[u8]>::from(value.value())))
            };
            (
                read("projection_checkpoint_ordinal/v1")?.ok_or_else(corrupt)?,
                read(META_HISTORY_INCARNATION)?.ok_or_else(corrupt)?,
                read(crate::layout::META_RECORD_REGISTRY)?.ok_or_else(corrupt)?,
                read(crate::layout::META_RETENTION_WATERMARK)?,
            )
        };
        // ADR-0326 decisions 12 and 16: the witness list is empty, a valid base
        // is never silently dropped, and no source candidate, object, row or
        // maintenance record resumes across an incarnation. Any populated
        // source namespace refuses before a write. An absent table is empty and
        // is not created here.
        {
            let present = transaction
                .list_tables()
                .map_err(precommit_storage_error)?
                .map(|handle| redb::TableHandle::name(&handle).to_owned())
                .collect::<Vec<_>>();
            for namespace in [
                AuthoritativeNamespaceV3::ProjectionSourceRows,
                AuthoritativeNamespaceV3::ProjectionSourceObjects,
                AuthoritativeNamespaceV3::ProjectionSourceRoots,
                AuthoritativeNamespaceV3::ProjectionSourceMaintenance,
            ] {
                if !present.iter().any(|name| name == namespace.table()) {
                    continue;
                }
                let table = transaction
                    .open_table(redb::TableDefinition::<&[u8], &[u8]>::new(
                        namespace.table(),
                    ))
                    .map_err(table_error)?;
                if !table.is_empty().map_err(precommit_storage_error)? {
                    return Err(storage_error(StorageErrorKind::Unavailable));
                }
            }
        }
        let original_origin = {
            let audit = transaction
                .open_table(crate::layout::AUDIT)
                .map_err(table_error)?;
            match recipe::read_anchor_control(&audit, predecessor.anchor(), &budget)? {
                recipe::AnchorControlV1::Origin(reference) => reference,
                recipe::AnchorControlV1::Inheritance {
                    original_origin,
                    successor_lineage,
                } => {
                    if successor_lineage != predecessor.lineage() {
                        return Err(corrupt());
                    }
                    original_origin
                }
                // A promoted predecessor (ADR-0395 decision 3): the minting
                // fact was checked against the anchor's incarnation by digest.
                recipe::AnchorControlV1::Promotion { original_origin } => original_origin,
            }
        };
        let first = match frontier.administration() {
            Some(previous) => previous
                .checked_next()
                .ok_or_else(|| storage_error(StorageErrorKind::SequenceExhausted))?,
            None => riffdb_types::AdministrationSequence::first(),
        };
        let (sequence, allocator) = ChangelogTransactionAllocator::initial()
            .allocate_one()
            .map_err(|_| storage_error(StorageErrorKind::SequenceExhausted))?;
        let fact = SourceInheritanceAdministrationV1::new(SourceInheritanceAdministrationPartsV1 {
            administration_sequence: first,
            cause: SourceInheritanceCauseV1::Restore,
            predecessor_history: predecessor,
            successor_lineage: lineage,
            anchor_binding: AuthoritativeTransactionBindingV3 {
                database_id: lineage.database_id(),
                history_incarnation: lineage.history_incarnation(),
                predecessor: None,
                sequence,
                predecessor_frontier: frontier,
                covered_frontier: riffdb_types::DualFrontier::new(
                    frontier.application(),
                    Some(first),
                ),
                prior_history_hash: [0; 32],
            },
            original_origin,
            authorized_selection: recipe::restore_selection_commitment(
                predecessor,
                frontier,
                lineage.history_incarnation(),
                selection,
            )?,
            witnesses: Box::new([]),
            predecessor_scalars: SourceInheritancePredecessorScalarsV1 {
                source_allocator: Some(
                    NativeTransitionEnvelopeBytesV1::new(source_allocator)
                        .map_err(|_| corrupt())?,
                ),
                incarnation: Some(
                    NativeTransitionEnvelopeBytesV1::new(incarnation).map_err(|_| corrupt())?,
                ),
                registry: Some(
                    NativeTransitionEnvelopeBytesV1::new(registry).map_err(|_| corrupt())?,
                ),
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
        let receipt = recipe::restore_anchor_receipt(&fact, encoded.as_bytes())?;
        drop(encoded);
        drop(fact);
        let point = ChangelogHistoryPointV3::from_receipt(&receipt).map_err(|_| corrupt())?;
        let successor =
            ChangelogHistoryStateV3::new(lineage, point, point, point).map_err(|_| corrupt())?;
        Ok(Self {
            predecessor,
            successor,
            history: encode_changelog_history_state_v3(successor).map_err(codec_error)?,
            allocator: encode_changelog_transaction_allocator_v3(allocator).map_err(codec_error)?,
            // A restored store is a new store (ADR-0398 decision 3).
            follower: encode_replication_follower_state_v3(ReplicationFollowerStateV3::detached(
                store_instance,
            ))
            .map_err(codec_error)?,
            admission: Some(
                encode_replication_primary_admission(
                    &riffdb_storage_api::ReplicationPrimaryAdmissionV1::active_catalog_bound(
                        lineage,
                    )
                    .map_err(|_| corrupt())?,
                )
                .map_err(codec_error)?,
            ),
            receipt: receipt.encode().map_err(|_| corrupt())?,
            native: Some(receipt),
        })
    }

    /// Catalog V3 attributes the incarnation and watermark stamps in its own
    /// anchor mutations, so the shared ADR-0072 metadata stamp must not run.
    pub(super) fn stamps_incarnation(&self) -> bool {
        self.native.is_some()
    }

    pub(super) fn stage(self, transaction: &WriteTransaction) -> Result<(), StorageError> {
        let corrupt = || storage_error(StorageErrorKind::CorruptData);
        if let Some(native) = &self.native {
            // Exact preimages: a stamp changed since preparation refuses.
            for mutation in native.mutations() {
                crate::changelog_v3_write::check_predecessor(transaction, mutation)?;
            }
            let meta = transaction.open_table(META).map_err(table_error)?;
            let old_history = meta
                .get(key(N::ChangelogHistoryState)?)
                .map_err(precommit_storage_error)?
                .ok_or_else(corrupt)?;
            if *decode_changelog_history_state_v3(old_history.value())
                .map_err(codec_error)?
                .value()
                != self.predecessor
            {
                return Err(corrupt());
            }
        } else {
            let meta = transaction.open_table(META).map_err(table_error)?;
            let incarnation = meta
                .get(META_HISTORY_INCARNATION)
                .map_err(precommit_storage_error)?
                .ok_or_else(corrupt)?;
            let old_history = meta
                .get(key(N::ChangelogHistoryState)?)
                .map_err(precommit_storage_error)?
                .ok_or_else(corrupt)?;
            if *decode_history_incarnation_v1(incarnation.value())
                .map_err(codec_error)?
                .value()
                != self.successor.lineage().history_incarnation()
                || *decode_changelog_history_state_v3(old_history.value())
                    .map_err(codec_error)?
                    .value()
                    != self.predecessor
            {
                return Err(corrupt());
            }
        }
        // Exact source-only table targets; no replicated-authoritative table
        // or surviving same-lineage receipt is rewritten by reclamation here.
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
            meta.insert(key(N::ReplicationFollowerState)?, self.follower.as_bytes())
                .map_err(precommit_storage_error)?;
            if let Some(admission) = &self.admission {
                meta.insert(crate::primary_admission_roots::key()?, admission.as_bytes())
                    .map_err(precommit_storage_error)?;
            }
        }
        if let Some(native) = &self.native {
            for mutation in native.mutations() {
                crate::changelog_v3_write::apply_mutation(transaction, mutation)?;
            }
        }
        edge("local-reset");
        {
            let mut meta = transaction.open_table(META).map_err(table_error)?;
            meta.insert(key(N::ChangelogHistoryState)?, self.history.as_bytes())
                .map_err(precommit_storage_error)?;
            meta.insert(key(N::NextChangelogTransaction)?, self.allocator.as_bytes())
                .map_err(precommit_storage_error)?;
        }
        transaction
            .open_table(HISTORY)
            .map_err(table_error)?
            .insert(
                self.successor
                    .tail()
                    .sequence()
                    .get()
                    .to_be_bytes()
                    .as_slice(),
                self.receipt.as_slice(),
            )
            .map_err(precommit_storage_error)?;
        if validate_retained_history_for_write(transaction)? != Some(self.successor) {
            return Err(corrupt());
        }
        edge("anchor");
        Ok(())
    }
}

/// The dual frontier a restore anchor covers for a selected stop. A catalog V3
/// anchor carries its inheritance fact at the next administration sequence
/// (ADR-0326 decision 14), so it covers one more administration item than the
/// stop; earlier catalogs keep their empty anchor at the stop itself.
pub(crate) fn restore_anchor_frontier(
    catalog: [u8; 32],
    stop: riffdb_types::DualFrontier,
) -> Result<riffdb_types::DualFrontier, StorageError> {
    riffdb_storage_api::restore_anchor_frontier_v1(catalog, stop)
        .map_err(|_| storage_error(StorageErrorKind::SequenceExhausted))
}

fn key(namespace: N) -> Result<&'static str, StorageError> {
    namespace
        .metadata_key()
        .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))
}

/// The offline watermark owner has no operational validation permit. Validate
/// the original write pin completely, including on a no-op retry. Final fresh
/// activation still owns removal of the shared transitional presence routing.
pub(super) fn watermark_history(
    transaction: &WriteTransaction,
) -> Result<Option<ChangelogHistoryStateV3>, StorageError> {
    if !crate::changelog_v3_journal::has_write_recovery_roots(transaction)? {
        return Ok(None);
    }
    let history = validate_retained_history_for_write(transaction)?
        .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
    Ok(Some(history))
}

/// Prepare the exact watermark before/after transition before its original
/// mutation. A retention normalization stays in the same lineage and therefore
/// cannot use RestoreAnchor or discard the old receipt chain.
pub(super) fn prepare_watermark_receipt(
    transaction: &WriteTransaction,
    history: Option<ChangelogHistoryStateV3>,
    encoded: &CanonicalStoredEnvelopeV1,
) -> Result<Option<crate::changelog_v3_write::PreparedHistoryAdvance>, StorageError> {
    use crate::changelog_v3_write::{PreparedHistoryAdvance, value_error};
    use riffdb_storage_api::AuthoritativeMutationV3;
    let Some(history) = history else {
        return Ok(None);
    };
    let key = key(N::RetentionWatermark)?;
    let mutation = {
        let meta = transaction.open_table(META).map_err(table_error)?;
        let before = meta.get(key).map_err(precommit_storage_error)?;
        match before {
            Some(before) => AuthoritativeMutationV3::replace(
                N::RetentionWatermark,
                key.as_bytes(),
                before.value(),
                encoded.as_bytes(),
            ),
            None => AuthoritativeMutationV3::put(
                N::RetentionWatermark,
                key.as_bytes(),
                None,
                encoded.as_bytes(),
            ),
        }
        .map_err(value_error)?
    };
    let receipt = AuthoritativeTransactionV3::new_for_catalog(
        AuthoritativeTransactionBindingV3 {
            database_id: history.lineage().database_id(),
            history_incarnation: history.lineage().history_incarnation(),
            predecessor: Some(history.tail().sequence()),
            sequence: history
                .expected_allocator()
                .allocate_one()
                .map_err(value_error)?
                .0,
            predecessor_frontier: history.tail().frontier(),
            covered_frontier: history.tail().frontier(),
            prior_history_hash: history.tail().history_hash(),
        },
        ChangelogAttributionV3::RetentionPrune,
        vec![mutation],
        history.lineage().catalog_digest(),
    )
    .map_err(value_error)?;
    PreparedHistoryAdvance::prepare(transaction, &receipt).map(Some)
}

pub(super) fn edge(_name: &str) {
    #[cfg(any(test, feature = "test-fixtures"))]
    if std::env::var("RIFFDB_WP772_RESTORE_CRASH").as_deref() == Ok(_name) {
        std::process::exit(93);
    }
}
