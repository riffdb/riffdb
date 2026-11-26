//! The closed `V2ToV3` cut recipe (`ADR-0326` decisions 3 and 5, `ADR-0384`
//! decision 11), shared by the conversion host's one cut commit and the
//! cold owner that reconstructs the cut anchor from its retained fact.
//!
//! The receipt's mutations are exactly: the fact's Audit row at its
//! administration sequence, the administration allocator advanced past it,
//! the record registry replaced from the fact's original envelope by the
//! target registry, and the source allocator installed at `Next(1)`, under
//! the direct attribution `StorageFormatMigration` (18). The catalog root,
//! the Active admission, the history state and the physical allocator are
//! control roots of the same commit and carry no mutation. Every mutation is
//! a function of the fact alone, so the anchor is reconstructed from the fact
//! after the predecessor rows below it are gone.
use super::*;
use crate::error::transaction_error;
use redb::ReadableTable as _;
use riffdb_types::SchemaHash;

/// Inputs of one cut read from the held catalog V2 store.
pub(crate) struct CutPredecessorV1 {
    /// The complete V2 history state at the tail.
    pub(crate) history: ChangelogHistoryStateV3,
    /// The exact stored record-registry envelope.
    pub(crate) original_registry: Vec<u8>,
    /// The exact stored Active admission envelope.
    pub(crate) original_admission: Vec<u8>,
    /// ADR-0326 decision 7's legacy-controls commitment, attested on this store.
    pub(crate) legacy_controls: NativeLegacyControlsCommitmentV1,
}

/// The cut receipt, the converted lineage and its history state.
pub(crate) struct StagedCutV1 {
    pub(crate) receipt: AuthoritativeTransactionV3,
    pub(crate) lineage: ChangelogLineageV3,
    pub(crate) history: ChangelogHistoryStateV3,
}

fn cut_parts(
    predecessor: &CutPredecessorV1,
    target_registry_digest: SchemaHash,
) -> Result<NativeCatalogTransitionPartsV1, StorageError> {
    let history = predecessor.history;
    let lineage = history.lineage();
    if lineage.catalog_digest() != AuthoritativeStateCatalogV2.digest() {
        return Err(storage_error(StorageErrorKind::IncompatibleFormat));
    }
    let tail = history.tail();
    let administration = match tail.frontier().administration() {
        Some(head) => head
            .checked_next()
            .ok_or_else(|| storage_error(StorageErrorKind::SequenceExhausted))?,
        None => AdministrationSequence::first(),
    };
    let binding = AuthoritativeTransactionBindingV3 {
        database_id: lineage.database_id(),
        history_incarnation: lineage.history_incarnation(),
        predecessor: Some(tail.sequence()),
        sequence: tail
            .sequence()
            .checked_next()
            .ok_or_else(|| storage_error(StorageErrorKind::SequenceExhausted))?,
        predecessor_frontier: tail.frontier(),
        covered_frontier: DualFrontier::new(tail.frontier().application(), Some(administration)),
        prior_history_hash: tail.history_hash(),
    };
    Ok(NativeCatalogTransitionPartsV1 {
        database_id: lineage.database_id(),
        administration_sequence: administration,
        publication_binding: binding,
        target_catalog_digest: AuthoritativeStateCatalogV3.digest(),
        target_registry_digest,
        initial_source_allocator: ProjectionCheckpointOrdinalAllocatorV1::initial(
            lineage.history_incarnation(),
        )
        .map_err(value_error)?,
        origin: NativeCatalogTransitionOriginV1::V2ToV3 {
            predecessor_history: Box::new(history),
            original_registry: NativeTransitionEnvelopeBytesV1::new(
                predecessor.original_registry.clone().into_boxed_slice(),
            )
            .map_err(value_error)?,
            original_active_admission: NativeTransitionEnvelopeBytesV1::new(
                predecessor.original_admission.clone().into_boxed_slice(),
            )
            .map_err(value_error)?,
            legacy_controls: predecessor.legacy_controls,
        },
    })
}

/// Builds the cut fact and receipt for `predecessor`, naming
/// `target_registry_digest` (the binary's current record registry in the
/// cut itself). Pure: nothing is read or written here.
pub(crate) fn stage_v2_to_v3_cut(
    predecessor: &CutPredecessorV1,
    target_registry_digest: SchemaHash,
    budget: &riffdb_types::ProjectionSourceWorkingBudgetV1,
) -> Result<StagedCutV1, StorageError> {
    let parts = cut_parts(predecessor, target_registry_digest)?;
    let lineage = ChangelogLineageV3::new_with_catalog(
        parts.database_id,
        parts.publication_binding.history_incarnation,
        predecessor.history.lineage().leadership_epoch(),
        AuthoritativeStateCatalogV3.digest(),
    )
    .map_err(value_error)?;
    type Allocation =
        riffdb_types::exact_provider_budget_v1::ProviderAllocation<NativeCatalogTransitionV1>;
    let input_bound = OWNED_CAPACITY_INSPECTION_SCRATCH_BYTES_V1
        + u64::try_from(
            size_of::<NativeCatalogTransitionV1>()
                + size_of::<ChangelogHistoryStateV3>()
                + 2 * size_of::<Allocation>()
                + 2 * align_of::<Allocation>()
                + predecessor.original_registry.len()
                + predecessor.original_admission.len()
                + 2048,
        )
        .map_err(value_error)?;
    let input_work = budget.reserve(input_bound).map_err(unavailable)?;
    let origin = NativeCatalogTransitionV1::new(parts).map_err(value_error)?;
    let origin = input_work.settle_owned_value(origin).map_err(unavailable)?;
    let origin_bytes = encode_native_catalog_transition_admitted_v1(&origin, budget)
        .map_err(value_error)?
        .as_bytes()
        .to_vec();
    if origin_bytes.len() > ORIGIN_CAP {
        return Err(storage_error(StorageErrorKind::LimitExceeded));
    }
    let receipt = v2_to_v3_cut_receipt(&origin, &origin_bytes)?;
    let point = ChangelogHistoryPointV3::from_receipt(&receipt).map_err(value_error)?;
    let history =
        ChangelogHistoryStateV3::new(lineage, point, point, point).map_err(value_error)?;
    Ok(StagedCutV1 {
        receipt,
        lineage,
        history,
    })
}

/// The exact cut receipt a `V2ToV3` fact determines.
pub(crate) fn v2_to_v3_cut_receipt(
    origin: &NativeCatalogTransitionV1,
    origin_encoded: &[u8],
) -> Result<AuthoritativeTransactionV3, StorageError> {
    let parts = origin.parts();
    let NativeCatalogTransitionOriginV1::V2ToV3 {
        original_registry, ..
    } = &parts.origin
    else {
        return Err(value_error(()));
    };
    let administration = parts.administration_sequence;
    let allocator_before = scalar_result(encode_administration_sequence_allocator_v1(
        AdministrationSequenceAllocator::Next(administration),
    ))?;
    let allocator_after = scalar_result(encode_administration_sequence_allocator_v1(
        AdministrationSequenceAllocator::Next(
            administration
                .checked_next()
                .ok_or_else(|| storage_error(StorageErrorKind::SequenceExhausted))?,
        ),
    ))?;
    let registry_after = scalar_result(encode_record_registry_v3(StoredRecordRegistry::pending(
        parts.target_registry_digest,
    )))?;
    let source_allocator = scalar_result(encode_projection_checkpoint_ordinal_allocator_v1(
        &parts.initial_source_allocator,
    ))?;
    let audit_key = crate::keys::encode_audit_key(administration);
    let mut mutations = vec![
        AuthoritativeMutationV3::put(
            AuthoritativeNamespaceV1::Audit,
            audit_key.as_slice(),
            None,
            origin_encoded,
        )
        .map_err(value_error)?,
        AuthoritativeMutationV3::replace(
            namespace(META_ADMINISTRATION_SEQUENCE)?,
            META_ADMINISTRATION_SEQUENCE.as_bytes(),
            &allocator_before,
            &allocator_after,
        )
        .map_err(value_error)?,
        AuthoritativeMutationV3::replace(
            namespace(META_RECORD_REGISTRY)?,
            META_RECORD_REGISTRY.as_bytes(),
            original_registry.as_bytes(),
            &registry_after,
        )
        .map_err(value_error)?,
        AuthoritativeMutationV3::put(
            namespace(SOURCE_ALLOCATOR_KEY)?,
            SOURCE_ALLOCATOR_KEY.as_bytes(),
            None,
            &source_allocator,
        )
        .map_err(value_error)?,
    ];
    mutations.sort_unstable_by(|left, right| {
        (left.namespace(), left.key()).cmp(&(right.namespace(), right.key()))
    });
    AuthoritativeTransactionV3::new_for_catalog(
        parts.publication_binding,
        ChangelogAttributionV3::StorageFormatMigration,
        mutations,
        parts.target_catalog_digest,
    )
    .map_err(value_error)
}

const SOURCE_ALLOCATOR_KEY: &str = "projection_checkpoint_ordinal/v1";

/// The anchor point a retained `V2ToV3` fact determines.
pub(crate) fn cut_anchor_point(
    origin: &NativeCatalogTransitionV1,
    origin_encoded: &[u8],
) -> Result<ChangelogHistoryPointV3, StorageError> {
    ChangelogHistoryPointV3::from_receipt(&v2_to_v3_cut_receipt(origin, origin_encoded)?)
        .map_err(value_error)
}

fn meta_bytes(
    meta: &redb::Table<&'static str, &'static [u8]>,
    key: &str,
) -> Result<Option<Vec<u8>>, StorageError> {
    Ok(meta
        .get(key)
        .map_err(precommit_storage_error)?
        .map(|value| value.value().to_vec()))
}

/// Writes the one cut commit (`ADR-0384` decision 11) on a stopped, fully
/// validated catalog V2 store whose markers the host has raised. In one
/// Immediate two-phase transaction: the closed receipt's mutations, the V3
/// catalog root, the catalog-bound Active admission, the history state whose
/// anchor, minimum resume and tail are the cut point, the physical allocator,
/// the four empty source tables, the removal of every validated Retired
/// registration and of the stale clean-close and validated-prefix proofs,
/// and the receipt's history row. Every preimage is checked against the
/// receipt before anything is written; any difference refuses.
pub(crate) fn commit_v2_to_v3_cut(
    database: &redb::Database,
    legacy_controls: NativeLegacyControlsCommitmentV1,
    edge: &dyn Fn(&'static str),
) -> Result<ChangelogHistoryStateV3, StorageError> {
    use AuthoritativeNamespaceV1 as Old;
    let budget = riffdb_types::ProjectionSourceWorkingBudgetV1::new();
    let mut transaction = database.begin_write().map_err(transaction_error)?;
    transaction.set_two_phase_commit(true);
    transaction
        .set_durability(redb::Durability::Immediate)
        .map_err(|_| invariant())?;
    let history = crate::changelog_v3_roots::read_checkpoint_roots_for_write(&transaction)?
        .ok_or_else(|| value_error(()))?;
    // The converted store is a detached source; the cut leaves its follower
    // state, and the instance identity in it, as they are.
    let follower = {
        let meta = transaction.open_table(META).map_err(table_error)?;
        meta_bytes(&meta, metadata_key(Old::ReplicationFollowerState)?)?
    };
    let detached = follower.is_some_and(|follower| {
        decode_replication_follower_state_v3(&follower)
            .is_ok_and(|state| state.value().attached_state().is_none())
    });
    if history.lineage().catalog_digest() != AuthoritativeStateCatalogV2.digest() || !detached {
        return Err(storage_error(StorageErrorKind::IncompatibleFormat));
    }
    let admission_key = crate::primary_admission_roots::key()?;
    let (original_registry, original_admission, physical) = {
        let meta = transaction.open_table(META).map_err(table_error)?;
        (
            meta_bytes(&meta, META_RECORD_REGISTRY)?.ok_or_else(|| value_error(()))?,
            meta_bytes(&meta, admission_key)?.ok_or_else(|| value_error(()))?,
            meta_bytes(&meta, metadata_key(Old::NextChangelogTransaction)?)?
                .ok_or_else(|| value_error(()))?,
        )
    };
    let admission =
        decode_replication_primary_admission(&original_admission).map_err(codec_error)?;
    if admission.value().fence().is_some() || admission.value().lineage() != history.lineage() {
        return Err(storage_error(StorageErrorKind::IncompatibleFormat));
    }
    let staged = stage_v2_to_v3_cut(
        &CutPredecessorV1 {
            history,
            original_registry,
            original_admission,
            legacy_controls,
        },
        current_record_registry_digest(),
        &budget,
    )?;
    let (allocated, physical_next) = decode_changelog_transaction_allocator_v3(&physical)
        .map_err(codec_error)?
        .value()
        .allocate_one()
        .map_err(value_error)?;
    if allocated != staged.receipt.binding().sequence {
        return Err(value_error(()));
    }
    // Every preimage is exactly the receipt's before value.
    for mutation in staged.receipt.mutations() {
        let prior = physical_prior(&transaction, mutation)?;
        if !mutation.matches_prior(prior.as_deref()) {
            return Err(value_error(()));
        }
    }
    edge("cut-preflight");
    // The cut installs the four source tables empty, with the allocator at
    // its initial value: a catalog V2 store holds no source row, and one found
    // here refuses before anything is written.
    for source in [
        AuthoritativeNamespaceV3::ProjectionSourceRows,
        AuthoritativeNamespaceV3::ProjectionSourceObjects,
        AuthoritativeNamespaceV3::ProjectionSourceRoots,
        AuthoritativeNamespaceV3::ProjectionSourceMaintenance,
    ] {
        let definition: TableDefinition<&[u8], &[u8]> = TableDefinition::new(source.table());
        let table = transaction.open_table(definition).map_err(table_error)?;
        if !redb::ReadableTableMetadata::is_empty(&table).map_err(precommit_storage_error)? {
            return Err(value_error(()));
        }
    }
    for mutation in staged.receipt.mutations() {
        crate::changelog_v3_write::apply_mutation(&transaction, mutation)?;
    }
    let admission =
        ReplicationPrimaryAdmissionV1::active_catalog_bound(staged.lineage).map_err(value_error)?;
    {
        let mut meta = transaction.open_table(META).map_err(table_error)?;
        for (key, value) in [
            (
                metadata_key(Old::AuthoritativeStateCatalog)?,
                scalar_result(encode_authoritative_state_catalog_v3(
                    AuthoritativeStateCatalogV3,
                ))?,
            ),
            (
                metadata_key(Old::ChangelogHistoryState)?,
                scalar_result(encode_changelog_history_state_v3(staged.history))?,
            ),
            (
                metadata_key(Old::NextChangelogTransaction)?,
                scalar_result(encode_changelog_transaction_allocator_v3(physical_next))?,
            ),
            (
                admission_key,
                scalar_result(encode_replication_primary_admission(&admission))?,
            ),
        ] {
            meta.insert(key, value.as_slice())
                .map_err(precommit_storage_error)?;
        }
        for stale in [META_CLEAN_CLOSE_LIFECYCLE, META_VALIDATED_PREFIX_CHECKPOINT] {
            meta.remove(stale).map_err(precommit_storage_error)?;
        }
    }
    {
        let mut holds = transaction
            .open_table(crate::changelog_v3_activation::SOURCE_HOLDS)
            .map_err(table_error)?;
        let mut retired = Vec::new();
        for row in holds.iter().map_err(precommit_storage_error)? {
            let (key, value) = row.map_err(precommit_storage_error)?;
            match *decode_replication_source_hold(value.value())
                .map_err(codec_error)?
                .value()
            {
                ReplicationSourceHoldStateV1::Registered(policy)
                    if policy.phase() == FollowerRegistrationPhaseV1::Retired =>
                {
                    retired.push(key.value().to_vec());
                }
                _ => return Err(storage_error(StorageErrorKind::IncompatibleFormat)),
            }
            if retired.len() > MAX_REPLICATION_SOURCE_HOLDS_V1 as usize {
                return Err(storage_error(StorageErrorKind::LimitExceeded));
            }
        }
        for key in retired {
            holds
                .remove(key.as_slice())
                .map_err(precommit_storage_error)?;
        }
    }
    edge("cut-roots");
    let encoded_receipt = staged.receipt.encode().map_err(value_error)?;
    transaction
        .open_table(crate::changelog_v3_activation::HISTORY)
        .map_err(table_error)?
        .insert(
            staged
                .receipt
                .binding()
                .sequence
                .get()
                .to_be_bytes()
                .as_slice(),
            encoded_receipt.as_slice(),
        )
        .map_err(precommit_storage_error)?;
    edge("cut-receipt");
    transaction.commit().map_err(crate::error::commit_error)?;
    Ok(staged.history)
}

/// The value a mutation's physical point holds before the cut.
fn physical_prior(
    transaction: &redb::WriteTransaction,
    mutation: &AuthoritativeMutationV3,
) -> Result<Option<Vec<u8>>, StorageError> {
    if let Some(key) = mutation.namespace().metadata_key() {
        let meta = transaction.open_table(META).map_err(table_error)?;
        return meta_bytes(&meta, key);
    }
    let definition: TableDefinition<&[u8], &[u8]> =
        TableDefinition::new(mutation.namespace().table());
    let table = transaction.open_table(definition).map_err(table_error)?;
    Ok(table
        .get(mutation.key())
        .map_err(precommit_storage_error)?
        .map(|value| value.value().to_vec()))
}

/// One direct post-cut commit under `StorageFormatMigration` (18) on a
/// converted store (`ADR-0384` decision 10 (v)): `mutations` at the tail,
/// with no frontier advance, each preimage checked against the receipt, the
/// history row and the advanced roots, in the caller's Immediate
/// transaction. Returns the advanced history state.
pub(crate) fn stage_storage_format_migration(
    transaction: &redb::WriteTransaction,
    history: ChangelogHistoryStateV3,
    mut mutations: Vec<AuthoritativeMutationV3>,
) -> Result<ChangelogHistoryStateV3, StorageError> {
    use AuthoritativeNamespaceV1 as Old;
    if history.lineage().catalog_digest() != AuthoritativeStateCatalogV3.digest()
        || mutations.is_empty()
    {
        return Err(invariant());
    }
    let tail = history.tail();
    let binding = AuthoritativeTransactionBindingV3 {
        database_id: history.lineage().database_id(),
        history_incarnation: history.lineage().history_incarnation(),
        predecessor: Some(tail.sequence()),
        sequence: tail
            .sequence()
            .checked_next()
            .ok_or_else(|| storage_error(StorageErrorKind::SequenceExhausted))?,
        predecessor_frontier: tail.frontier(),
        covered_frontier: tail.frontier(),
        prior_history_hash: tail.history_hash(),
    };
    mutations.sort_unstable_by(|left, right| {
        (left.namespace(), left.key()).cmp(&(right.namespace(), right.key()))
    });
    let receipt = AuthoritativeTransactionV3::new_for_catalog(
        binding,
        ChangelogAttributionV3::StorageFormatMigration,
        mutations,
        AuthoritativeStateCatalogV3.digest(),
    )
    .map_err(value_error)?;
    for mutation in receipt.mutations() {
        if !mutation.matches_prior(physical_prior(transaction, mutation)?.as_deref()) {
            return Err(value_error(()));
        }
    }
    let after = history.advance(&receipt).map_err(value_error)?;
    let encoded_receipt = receipt.encode().map_err(value_error)?;
    for mutation in receipt.mutations() {
        crate::changelog_v3_write::apply_mutation(transaction, mutation)?;
    }
    if transaction
        .open_table(crate::changelog_v3_activation::HISTORY)
        .map_err(table_error)?
        .insert(
            binding.sequence.get().to_be_bytes().as_slice(),
            encoded_receipt.as_slice(),
        )
        .map_err(precommit_storage_error)?
        .is_some()
    {
        return Err(value_error(()));
    }
    let mut meta = transaction.open_table(META).map_err(table_error)?;
    for (key, value) in [
        (
            metadata_key(Old::ChangelogHistoryState)?,
            scalar_result(encode_changelog_history_state_v3(after))?,
        ),
        (
            metadata_key(Old::NextChangelogTransaction)?,
            scalar_result(encode_changelog_transaction_allocator_v3(
                after.expected_allocator(),
            ))?,
        ),
    ] {
        meta.insert(key, value.as_slice())
            .map_err(precommit_storage_error)?;
    }
    meta.remove(META_CLEAN_CLOSE_LIFECYCLE)
        .map_err(precommit_storage_error)?;
    Ok(after)
}

/// The predecessor history the `V2ToV3` fact a converted store's anchor
/// names keeps, once the fact reconstructs that exact anchor; `None` for any
/// other store (`ADR-0384` decisions 11 and 12).
pub(crate) fn read_cut_predecessor(
    audit: &impl crate::source_validation_read::PointRead,
    history: ChangelogHistoryStateV3,
) -> Result<Option<ChangelogHistoryStateV3>, StorageError> {
    let Some(administration) = history.anchor().frontier().administration() else {
        return Ok(None);
    };
    if history.lineage().catalog_digest() != AuthoritativeStateCatalogV3.digest() {
        return Ok(None);
    }
    let Some(encoded) = audit.point(crate::keys::encode_audit_key(administration).as_slice())?
    else {
        return Ok(None);
    };
    let bytes = encoded.as_slice();
    if bytes.len() > ORIGIN_CAP
        || !matches!(
            riffdb_proto::envelope::inspect_readable_record_role_v1(bytes),
            Ok("riffdb.storage.v1.StoredAuthoritativeCatalogTransitionV1")
        )
    {
        return Ok(None);
    }
    let budget = riffdb_types::ProjectionSourceWorkingBudgetV1::new();
    let decoded = decode_native_catalog_transition_admitted_v1(bytes, &budget)
        .map_err(|_| value_error(()))?;
    let origin = decoded.value();
    let NativeCatalogTransitionOriginV1::V2ToV3 {
        predecessor_history,
        ..
    } = &origin.parts().origin
    else {
        return Ok(None);
    };
    if cut_anchor_point(origin, bytes)? != history.anchor()
        || origin.parts().database_id != history.lineage().database_id()
    {
        return Err(value_error(()));
    }
    Ok(Some(**predecessor_history))
}

#[cfg(test)]
mod tests {
    use super::*;
    use riffdb_types::{CommitSequence, DatabaseId};

    fn predecessor() -> CutPredecessorV1 {
        let database = DatabaseId::from_unix_milliseconds_and_random(1234, [1; 10]).unwrap();
        let lineage = ChangelogLineageV3::new_with_catalog(
            database,
            2,
            LeadershipEpochV1::new(7).unwrap(),
            AuthoritativeStateCatalogV2.digest(),
        )
        .unwrap();
        let anchor = ChangelogHistoryPointV3::new(
            ChangelogTransactionSequence::new(1).unwrap(),
            [1; 32],
            DualFrontier::new(None, None),
        );
        let tail = ChangelogHistoryPointV3::new(
            ChangelogTransactionSequence::new(9).unwrap(),
            [9; 32],
            DualFrontier::new(CommitSequence::new(11), AdministrationSequence::new(4)),
        );
        let history = ChangelogHistoryStateV3::new(lineage, anchor, tail, anchor).unwrap();
        CutPredecessorV1 {
            history,
            original_registry: encode_record_registry_v2(SchemaHash::from_bytes([6; 32]))
                .unwrap()
                .into_bytes(),
            original_admission: encode_replication_primary_admission_v1(
                &ReplicationPrimaryAdmissionV1::active(lineage).unwrap(),
            )
            .unwrap()
            .into_bytes(),
            legacy_controls: NativeLegacyControlsCommitmentV1::from_bytes([8; 32]),
        }
    }

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    // req: CVT-009
    /// The cut's `V2ToV3` fact and receipt for a fixed predecessor are frozen
    /// (`ADR-0384` decision 11): the fact is the receipt's only Audit put, at
    /// the next administration sequence, and the cold owner's reconstruction
    /// from the fact alone gives the staged anchor.
    #[test]
    fn the_cut_fact_and_receipt_match_their_frozen_vectors() {
        let budget = riffdb_types::ProjectionSourceWorkingBudgetV1::new();
        // A fixed target registry, as the transition codec vectors use, so
        // the vector does not move with the binary's record registry.
        let staged =
            stage_v2_to_v3_cut(&predecessor(), SchemaHash::from_bytes([7; 32]), &budget).unwrap();
        let receipt = staged.receipt.encode().unwrap();
        let fact = staged
            .receipt
            .mutations()
            .iter()
            .find(|mutation| {
                mutation.namespace()
                    == AuthoritativeNamespaceV3::from(AuthoritativeNamespaceV1::Audit)
            })
            .and_then(AuthoritativeMutationV3::value)
            .unwrap()
            .to_vec();
        let decoded = decode_native_catalog_transition_admitted_v1(&fact, &budget).unwrap();
        assert_eq!(
            cut_anchor_point(decoded.value(), &fact).unwrap(),
            staged.history.anchor()
        );
        assert_eq!(staged.history.anchor(), staged.history.tail());
        assert_eq!(
            staged.history.lineage().catalog_digest(),
            AuthoritativeStateCatalogV3.digest()
        );
        let actual = format!("{}\n{}\n", hex(&fact), hex(&receipt));
        let fixture =
            include_str!("../../../../fixtures/compatibility/catalog-v2-to-v3-cut-v1.hex");
        let frozen = fixture
            .lines()
            .filter(|line| !line.starts_with('#') && !line.is_empty())
            .map(|line| format!("{line}\n"))
            .collect::<String>();
        assert_eq!(frozen, actual);
    }
}
