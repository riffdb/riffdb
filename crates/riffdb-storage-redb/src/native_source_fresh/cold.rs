//! Closed FreshV3 canonical origin/anchor proof for one actual startup owner.
//! This proves fixed control evidence only, never population or Source closure.
use super::*;
use crate::{gate::ExclusiveLease, store::SharedRedb};
use redb::ReadableDatabase;
use riffdb_types::ProjectionSourceWorkingBudgetV1;
use sha2::Digest;

#[path = "cold/materialized.rs"]
mod materialized;
pub(crate) use materialized::install_actual_origin_complement;

/// Move-only complete bounded proof, retaining this owner's real mutation lease.
/// Only its consuming finish can install the fixed evidence into that owner.
pub(crate) struct ValidatedColdOriginV1<'engine, 'lease> {
    prepared: Option<PreparedOriginContextV1<'engine, Database>>,
    _lease: &'lease ExclusiveLease,
}
impl ValidatedColdOriginV1<'_, '_> {
    pub(crate) fn install_after_complete_bounded_validation(mut self) -> Result<(), StorageError> {
        match self.prepared.take() {
            Some(prepared) => context::install_prepared(prepared),
            None => Ok(()),
        }
    }
}

// The explicit destructor keeps the actual lease borrow live even when the
// caller never consumes or otherwise uses a successfully prepared candidate.
impl Drop for ValidatedColdOriginV1<'_, '_> {
    fn drop(&mut self) {}
}

/// A fields-private retained read minted only by the actual native engine.
/// No constructor accepts a caller-selected engine/read pair.
pub(crate) struct StartupOriginReadV1<'engine, 'capture_lease> {
    transaction: Option<redb::ReadTransaction>,
    actual_shared: Option<&'engine SharedRedb>,
    _capture_lease: Option<&'capture_lease ExclusiveLease>,
}
impl<'engine, 'capture_lease> StartupOriginReadV1<'engine, 'capture_lease> {
    pub(crate) fn from_engine(
        shared: &'engine SharedRedb,
        lease: &'capture_lease ExclusiveLease,
    ) -> Result<Self, StorageError> {
        shared.verify_mutation_lease_affinity(lease)?;
        let transaction = shared
            .database
            .begin_read()
            .map_err(crate::error::transaction_error)?;
        Ok(Self {
            transaction: Some(transaction),
            actual_shared: Some(shared),
            _capture_lease: Some(lease),
        })
    }
    // Background validation may retain the actual engine read without a
    // mutation lease, but that observation cannot mint a missing origin proof.
    pub(crate) fn from_engine_without_origin_authority(
        shared: &SharedRedb,
    ) -> Result<Self, StorageError> {
        let transaction = shared
            .database
            .begin_read()
            .map_err(crate::error::transaction_error)?;
        Ok(Self {
            transaction: Some(transaction),
            actual_shared: None,
            _capture_lease: None,
        })
    }
    // Existing verified materialization keeps its own meaning. It never gains
    // an actual-engine origin brand merely from equal IDs, hashes or bytes.
    pub(crate) fn from_materialized(history: crate::journal::VerifiedMaterializedHistory) -> Self {
        Self {
            transaction: Some(history.into_read()),
            actual_shared: None,
            _capture_lease: None,
        }
    }
    pub(crate) fn read(&self) -> Result<&redb::ReadTransaction, StorageError> {
        self.transaction.as_ref().ok_or_else(invariant)
    }
    pub(crate) fn into_read(mut self) -> Result<redb::ReadTransaction, StorageError> {
        self.transaction.take().ok_or_else(invariant)
    }
}
impl Drop for StartupOriginReadV1<'_, '_> {
    fn drop(&mut self) {}
}

pub(crate) fn validate_bounded_cold_origin<'engine, 'lease>(
    observation: &StartupOriginReadV1<'engine, '_>,
    lease: &'lease ExclusiveLease,
) -> Result<ValidatedColdOriginV1<'engine, 'lease>, StorageError> {
    let transaction = observation.read()?;
    let meta = transaction.open_table(META).map_err(table_error)?;
    let declared = crate::catalog_dispatch::declared_catalog(&meta)?;
    if declared != Some(AuthoritativeStateCatalogV3.digest()) {
        if let Some(shared) = observation.actual_shared {
            shared.verify_mutation_lease_affinity(lease)?;
            validate_same_owner_cold_origin(&shared.database, transaction)?;
        }
        return Ok(ValidatedColdOriginV1 {
            prepared: None,
            _lease: lease,
        });
    }
    let shared = observation
        .actual_shared
        .ok_or_else(|| storage_error(StorageErrorKind::Unavailable))?;
    shared.verify_mutation_lease_affinity(lease)?;
    let owner = &shared.database;
    if owner.native_origin_context().anchor_key().is_some() {
        validate_same_owner_cold_origin(owner, transaction)?;
        return Ok(ValidatedColdOriginV1 {
            prepared: None,
            _lease: lease,
        });
    }
    // These existing exact roots and the following fact share the actual native
    // owner's retained read. No caller selects an alternate owner or resolver.
    let history = match shared.private_restore_binding() {
        // A quarantined archive prefix has no history rows of its own until it
        // is stamped. Its exact predecessor history, which the binding checks
        // against these roots, names the anchor control fact it inherits.
        Some(binding) => {
            binding.validate(transaction)?;
            binding.predecessor()
        }
        None => crate::changelog_v3_roots::read_checkpoint_roots(transaction)?
            .ok_or_else(|| value_error(()))?,
    };
    let lineage = history.lineage();
    if lineage.catalog_digest() == AuthoritativeStateCatalogV3.digest()
        && anchor_names_promotion(transaction, history)?
    {
        let prepared = promotion_cold_origin(owner, transaction, history)?;
        return Ok(ValidatedColdOriginV1 {
            prepared: Some(prepared),
            _lease: lease,
        });
    }
    if lineage.catalog_digest() == AuthoritativeStateCatalogV3.digest()
        && anchor_names_inheritance(transaction, history)?
    {
        let prepared = inheritance_cold_origin(owner, transaction, history)?;
        return Ok(ValidatedColdOriginV1 {
            prepared: Some(prepared),
            _lease: lease,
        });
    }
    if lineage.catalog_digest() == AuthoritativeStateCatalogV3.digest()
        && anchor_names_cut(transaction, history, owner.source_working_budget())?
    {
        let prepared = cut_cold_origin(owner, transaction, &meta, history)?;
        return Ok(ValidatedColdOriginV1 {
            prepared: Some(prepared),
            _lease: lease,
        });
    }
    if lineage.catalog_digest() != AuthoritativeStateCatalogV3.digest()
        || lineage.history_incarnation() != 1
        || lineage.leadership_epoch() != LeadershipEpochV1::initial()
    {
        // Cut and inheritance need their actual native cold owners; neither a
        // decoded fact nor a familiar database identity substitutes for them.
        return Err(storage_error(StorageErrorKind::Unavailable));
    }
    let administration = history
        .anchor()
        .frontier()
        .administration()
        .ok_or_else(|| value_error(()))?;
    let key = crate::keys::encode_audit_key(administration);
    let audit = transaction.open_table(AUDIT).map_err(table_error)?;
    let encoded = audit
        .get(key.as_slice())
        .map_err(precommit_storage_error)?
        .ok_or_else(|| value_error(()))?;
    let budget = owner.source_working_budget();
    let decoded = decode_native_catalog_transition_admitted_v1(encoded.value(), budget)
        .map_err(source_decode_error)?;
    let origin = decoded.value();
    let parts = origin.parts();
    if !matches!(&parts.origin, NativeCatalogTransitionOriginV1::FreshV3) {
        return Err(storage_error(StorageErrorKind::Unavailable));
    }
    if parts.database_id != lineage.database_id()
        || parts.publication_binding.history_incarnation != lineage.history_incarnation()
        || parts.administration_sequence != administration
        || parts.target_catalog_digest != lineage.catalog_digest()
    {
        return Err(value_error(()));
    }
    // The same closed producer recipe retains its complete graph reservation
    // until after all metadata, mutations and the reconstructed receipt drop.
    // The original registry digest belongs to the fact, not this binary.
    let _work = budget.reserve(work_bound()?).map_err(unavailable)?;
    let metadata = fresh_initial_metadata(origin)?;
    let receipt = fresh_activation_receipt(origin, &metadata, encoded.value())?;
    let anchor = ChangelogHistoryPointV3::from_receipt(&receipt).map_err(value_error)?;
    if anchor != history.anchor() {
        return Err(value_error(()));
    }
    // The original frame may be reclaimed. The exact canonical fact plus the
    // sole net-ten recipe reconstructs the immutable anchor checked above.
    // Existing full retained-history and population scrub remain unchanged.
    let allocator_bytes = meta
        .get("projection_checkpoint_ordinal/v1")
        .map_err(precommit_storage_error)?
        .ok_or_else(|| value_error(()))?;
    let allocator =
        decode_projection_checkpoint_ordinal_allocator_inline_v1(allocator_bytes.value())
            .map_err(value_error)?;
    if allocator.value().allocation_history_incarnation() != lineage.history_incarnation() {
        return Err(value_error(()));
    }
    // Do not pin the current allocator ordinal, current tail or current registry
    // to their historical initial values: all may advance after installation.
    let catalog = meta
        .get(metadata_key(
            AuthoritativeNamespaceV1::AuthoritativeStateCatalog,
        )?)
        .map_err(precommit_storage_error)?
        .ok_or_else(|| value_error(()))?;
    let incarnation = meta
        .get(META_HISTORY_INCARNATION)
        .map_err(precommit_storage_error)?
        .ok_or_else(|| value_error(()))?;
    let leadership = meta
        .get(metadata_key(AuthoritativeNamespaceV1::LeadershipEpoch)?)
        .map_err(precommit_storage_error)?
        .ok_or_else(|| value_error(()))?;
    let stamps = LineageStampsV1::from_checked_postimages(
        catalog.value(),
        incarnation.value(),
        leadership.value(),
    )?;
    let digest = native_catalog_origin_envelope_digest_admitted_v1(encoded.value(), budget)
        .map_err(source_decode_error)?;
    let prepared = context::prepare(
        owner,
        CheckedOriginPostimagesV1 {
            lineage,
            original_origin: NativeCatalogOriginReferenceV1::new(administration, digest),
            anchor,
            predecessor_cut: None,
            stamps,
            administration,
            anchor_control: administration,
            key,
            role: ControlRoleV1::CatalogOrigin,
            encoded: encoded.value(),
        },
    )?;
    Ok(ValidatedColdOriginV1 {
        prepared: Some(prepared),
        _lease: lease,
    })
}

use super::inheritance::source_decode_error;

/// Whether the current anchor's administration frontier names an inheritance
/// fact. Only the role is inspected; the fact is validated by its cold owner.
fn anchor_names_inheritance(
    transaction: &redb::ReadTransaction,
    history: ChangelogHistoryStateV3,
) -> Result<bool, StorageError> {
    let Some(administration) = history.anchor().frontier().administration() else {
        return Ok(false);
    };
    let key = crate::keys::encode_audit_key(administration);
    let audit = transaction.open_table(AUDIT).map_err(table_error)?;
    let Some(encoded) = audit.get(key.as_slice()).map_err(precommit_storage_error)? else {
        return Ok(false);
    };
    Ok(matches!(
        riffdb_proto::envelope::inspect_readable_record_role_v1(encoded.value()),
        Ok("riffdb.storage.v1.StoredSourceInheritanceAdministrationV1")
    ))
}

/// Whether the current anchor is a Promotion anchor: its administration
/// frontier names a service audit (the success row) whose preceding row is a
/// promotion control record. Only the roles are inspected; the anchor is
/// validated by its cold owner.
fn anchor_names_promotion(
    transaction: &redb::ReadTransaction,
    history: ChangelogHistoryStateV3,
) -> Result<bool, StorageError> {
    let Some(administration) = history.anchor().frontier().administration() else {
        return Ok(false);
    };
    let Some(control) = administration
        .get()
        .checked_sub(1)
        .and_then(AdministrationSequence::new)
    else {
        return Ok(false);
    };
    let audit = transaction.open_table(AUDIT).map_err(table_error)?;
    let Some(encoded) = audit
        .get(crate::keys::encode_audit_key(control).as_slice())
        .map_err(precommit_storage_error)?
    else {
        return Ok(false);
    };
    Ok(matches!(
        riffdb_proto::envelope::inspect_readable_record_role_v1(encoded.value()),
        Ok("riffdb.storage.v1.StoredPromotionAdministrationV2")
    ))
}

/// Reconstructs the point of any catalog V3 anchor from the Audit rows its
/// frontier names: a FreshV3 origin, a restore inheritance fact, or a
/// promotion's success row with its control record and, for a promotion that
/// minted an incarnation, that promotion's inheritance fact. Bounded: at most
/// three Audit rows. A converted store's cut origin keeps its own cold owner.
fn anchor_point_of(
    audit: &redb::ReadOnlyTable<&'static [u8], &'static [u8]>,
    anchor: ChangelogHistoryPointV3,
    budget: &ProjectionSourceWorkingBudgetV1,
) -> Result<ChangelogHistoryPointV3, StorageError> {
    let administration = anchor
        .frontier()
        .administration()
        .ok_or_else(|| value_error(()))?;
    let row = |sequence: AdministrationSequence| -> Result<Vec<u8>, StorageError> {
        let encoded = audit
            .get(crate::keys::encode_audit_key(sequence).as_slice())
            .map_err(precommit_storage_error)?
            .ok_or_else(|| value_error(()))?;
        if encoded.value().len() > inheritance::INHERITANCE_CAP {
            return Err(value_error(()));
        }
        Ok(encoded.value().to_vec())
    };
    let named = row(administration)?;
    match riffdb_proto::envelope::inspect_readable_record_role_v1(&named) {
        Ok("riffdb.storage.v1.StoredAuthoritativeCatalogTransitionV1") => {
            if named.len() > super::ORIGIN_CAP {
                return Err(value_error(()));
            }
            let decoded = decode_native_catalog_transition_admitted_v1(&named, budget)
                .map_err(source_decode_error)?;
            let origin = decoded.value();
            if !matches!(
                &origin.parts().origin,
                NativeCatalogTransitionOriginV1::FreshV3
            ) {
                return Err(storage_error(StorageErrorKind::Unavailable));
            }
            fresh_anchor_point(origin, &named, budget)
        }
        Ok("riffdb.storage.v1.StoredSourceInheritanceAdministrationV1") => {
            inheritance_anchor_point(&named, budget).map(|(point, ..)| point)
        }
        _ => {
            let control_sequence = administration
                .get()
                .checked_sub(1)
                .and_then(AdministrationSequence::new)
                .ok_or_else(|| value_error(()))?;
            let control = crate::promotion_cutover::decode_control(&row(control_sequence)?)?
                .ok_or_else(|| value_error(()))?;
            if control.succeeded_sequence() != administration {
                return Err(value_error(()));
            }
            let receipt = crate::promotion_cutover::receipt_in(&control, audit)?;
            ChangelogHistoryPointV3::from_receipt(&receipt).map_err(value_error)
        }
    }
}

/// Cold-origin validation of a catalog V3 Promotion anchor (ADR-0326
/// decisions 15 and 16, ADR-0395 decision 3): the anchor is reconstructed
/// from its exact control record and, for a promotion that minted the
/// incarnation, its inheritance fact; the fact that minted the incarnation
/// and the original catalog origin are checked by their exact digests; and
/// the predecessor anchor the control record's source history names is
/// reconstructed from the facts its own frontier names. Bounded and
/// independent of the number of earlier switchovers.
fn promotion_cold_origin<'engine>(
    owner: &'engine crate::engine_owner::EngineOwner<Database>,
    transaction: &redb::ReadTransaction,
    history: ChangelogHistoryStateV3,
) -> Result<PreparedOriginContextV1<'engine, Database>, StorageError> {
    let lineage = history.lineage();
    let budget = owner.source_working_budget();
    let anchor_control = history
        .anchor()
        .frontier()
        .administration()
        .ok_or_else(|| value_error(()))?;
    let audit = transaction.open_table(AUDIT).map_err(table_error)?;
    let control_sequence = anchor_control
        .get()
        .checked_sub(1)
        .and_then(AdministrationSequence::new)
        .ok_or_else(|| value_error(()))?;
    let control = {
        let row = audit
            .get(crate::keys::encode_audit_key(control_sequence).as_slice())
            .map_err(precommit_storage_error)?
            .ok_or_else(|| value_error(()))?;
        crate::promotion_cutover::decode_control(row.value())?.ok_or_else(|| value_error(()))?
    };
    let selection = control
        .attempt()
        .selection()
        .ok_or_else(|| value_error(()))?;
    if selection.published_lineage() != lineage || control.succeeded_sequence() != anchor_control {
        return Err(value_error(()));
    }
    if anchor_point_of(&audit, history.anchor(), budget)? != history.anchor() {
        return Err(value_error(()));
    }
    // The fact that minted this incarnation, and the original origin, by
    // exact digest; then the original origin must be a FreshV3 fact.
    let minted = inheritance::read_minting_fact(&audit, history.anchor(), budget)?;
    if minted.database_id != lineage.database_id()
        || minted.history_incarnation != lineage.history_incarnation()
    {
        return Err(value_error(()));
    }
    let original = minted.original_origin;
    {
        let origin_bytes = audit
            .get(crate::keys::encode_audit_key(original.administration_sequence()).as_slice())
            .map_err(precommit_storage_error)?
            .ok_or_else(|| value_error(()))?;
        if origin_bytes.value().len() > super::ORIGIN_CAP {
            return Err(value_error(()));
        }
        let decoded = decode_native_catalog_transition_admitted_v1(origin_bytes.value(), budget)
            .map_err(source_decode_error)?;
        let origin = decoded.value();
        if !matches!(
            &origin.parts().origin,
            NativeCatalogTransitionOriginV1::FreshV3
        ) {
            // A converted store's cut origin has its own cold owner (WP-976).
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        if origin.parts().database_id != lineage.database_id() {
            return Err(value_error(()));
        }
    }
    // The predecessor anchor the promotion's source history names.
    let predecessor = selection.evidence().source_history();
    if anchor_point_of(&audit, predecessor.anchor(), budget)? != predecessor.anchor() {
        return Err(value_error(()));
    }
    let administration = minted.reference.administration_sequence();
    let key = crate::keys::encode_audit_key(administration);
    let encoded = audit
        .get(key.as_slice())
        .map_err(precommit_storage_error)?
        .ok_or_else(|| value_error(()))?
        .value()
        .to_vec();
    let role = if administration == original.administration_sequence() {
        ControlRoleV1::CatalogOrigin
    } else {
        ControlRoleV1::SourceInheritance
    };
    drop(audit);
    let meta = transaction.open_table(META).map_err(table_error)?;
    let allocator_bytes = meta
        .get("projection_checkpoint_ordinal/v1")
        .map_err(precommit_storage_error)?
        .ok_or_else(|| value_error(()))?;
    let allocator =
        decode_projection_checkpoint_ordinal_allocator_inline_v1(allocator_bytes.value())
            .map_err(value_error)?;
    if allocator.value().allocation_history_incarnation() != lineage.history_incarnation() {
        return Err(value_error(()));
    }
    let catalog = meta
        .get(metadata_key(
            AuthoritativeNamespaceV1::AuthoritativeStateCatalog,
        )?)
        .map_err(precommit_storage_error)?
        .ok_or_else(|| value_error(()))?;
    let incarnation = meta
        .get(META_HISTORY_INCARNATION)
        .map_err(precommit_storage_error)?
        .ok_or_else(|| value_error(()))?;
    let leadership = meta
        .get(metadata_key(AuthoritativeNamespaceV1::LeadershipEpoch)?)
        .map_err(precommit_storage_error)?
        .ok_or_else(|| value_error(()))?;
    let stamps = LineageStampsV1::from_checked_postimages(
        catalog.value(),
        incarnation.value(),
        leadership.value(),
    )?;
    context::prepare(
        owner,
        CheckedOriginPostimagesV1 {
            lineage,
            original_origin: original,
            anchor: history.anchor(),
            predecessor_cut: None,
            stamps,
            administration,
            anchor_control,
            key,
            role,
            encoded: &encoded,
        },
    )
}

/// The closed FreshV3 anchor point reconstructed from its exact origin fact.
fn fresh_anchor_point(
    origin: &NativeCatalogTransitionV1,
    encoded: &[u8],
    budget: &ProjectionSourceWorkingBudgetV1,
) -> Result<ChangelogHistoryPointV3, StorageError> {
    let _work = budget.reserve(work_bound()?).map_err(unavailable)?;
    let metadata = fresh_initial_metadata(origin)?;
    let receipt = fresh_activation_receipt(origin, &metadata, encoded)?;
    ChangelogHistoryPointV3::from_receipt(&receipt).map_err(value_error)
}

/// Decodes the restore inheritance fact at `key` and reconstructs its anchor
/// point through the sole restore recipe.
fn inheritance_anchor_point(
    encoded: &[u8],
    budget: &ProjectionSourceWorkingBudgetV1,
) -> Result<
    (
        ChangelogHistoryPointV3,
        NativeCatalogOriginReferenceV1,
        ChangelogLineageV3,
        ChangelogHistoryStateV3,
        AdministrationSequence,
    ),
    StorageError,
> {
    if encoded.is_empty() || encoded.len() > inheritance::INHERITANCE_CAP {
        return Err(value_error(()));
    }
    let decoded =
        decode_source_inheritance_admitted_v1(encoded, budget).map_err(source_decode_error)?;
    let fact = decoded.value();
    let parts = fact.parts();
    if parts.cause != SourceInheritanceCauseV1::Restore {
        // Promotion inheritance has its own closed owner (ADR-0326 decision 15).
        return Err(storage_error(StorageErrorKind::Unavailable));
    }
    let receipt = inheritance::restore_anchor_receipt(fact, encoded)?;
    let point = ChangelogHistoryPointV3::from_receipt(&receipt).map_err(value_error)?;
    Ok((
        point,
        parts.original_origin,
        parts.successor_lineage,
        parts.predecessor_history,
        parts.administration_sequence,
    ))
}

/// Cold-origin validation across incarnations (ADR-0326 decision 16): the
/// current anchor is reconstructed from its exact inheritance fact, the
/// original catalog-origin fact is checked by its exact digest, and the
/// predecessor anchor is reconstructed from the fact its own frontier names,
/// either that original origin or the previous inheritance fact. The walk is
/// bounded to three Audit rows; no unbounded discovery is performed.
fn inheritance_cold_origin<'engine>(
    owner: &'engine crate::engine_owner::EngineOwner<Database>,
    transaction: &redb::ReadTransaction,
    history: ChangelogHistoryStateV3,
) -> Result<PreparedOriginContextV1<'engine, Database>, StorageError> {
    let lineage = history.lineage();
    let budget = owner.source_working_budget();
    let administration = history
        .anchor()
        .frontier()
        .administration()
        .ok_or_else(|| value_error(()))?;
    let key = crate::keys::encode_audit_key(administration);
    let audit = transaction.open_table(AUDIT).map_err(table_error)?;
    // Each control row is read under its own role's cap: an inheritance fact
    // under the inheritance cap, the original catalog origin under the origin
    // cap, so an oversized row is refused before it is decoded.
    let read = |sequence: AdministrationSequence, cap: usize| -> Result<Vec<u8>, StorageError> {
        let row = audit
            .get(crate::keys::encode_audit_key(sequence).as_slice())
            .map_err(precommit_storage_error)?
            .ok_or_else(|| value_error(()))?;
        if row.value().len() > cap {
            return Err(value_error(()));
        }
        Ok(row.value().to_vec())
    };
    let encoded = read(administration, inheritance::INHERITANCE_CAP)?;
    let (anchor, original, successor, predecessor, sequence) =
        inheritance_anchor_point(&encoded, budget)?;
    if sequence != administration || successor != lineage || anchor != history.anchor() {
        return Err(value_error(()));
    }
    // The original catalog origin, by its exact canonical digest.
    let origin_bytes = read(original.administration_sequence(), super::ORIGIN_CAP)?;
    let origin_decoded = decode_native_catalog_transition_admitted_v1(&origin_bytes, budget)
        .map_err(source_decode_error)?;
    if NativeCatalogOriginEnvelopeDigestV1::from_bytes(sha2::Sha256::digest(&origin_bytes).into())
        != original.digest()
    {
        return Err(value_error(()));
    }
    let origin = origin_decoded.value();
    if !matches!(
        &origin.parts().origin,
        NativeCatalogTransitionOriginV1::FreshV3
    ) {
        // A converted store's cut origin has its own cold owner (WP-976).
        return Err(storage_error(StorageErrorKind::Unavailable));
    }
    if origin.parts().database_id != lineage.database_id()
        || origin.parts().administration_sequence != original.administration_sequence()
    {
        return Err(value_error(()));
    }
    // The predecessor anchor, reconstructed from the fact its frontier names.
    let predecessor_administration = predecessor
        .anchor()
        .frontier()
        .administration()
        .ok_or_else(|| value_error(()))?;
    let predecessor_anchor = if predecessor_administration == original.administration_sequence() {
        fresh_anchor_point(origin, &origin_bytes, budget)?
    } else if !matches!(
        riffdb_proto::envelope::inspect_readable_record_role_v1(&read(
            predecessor_administration,
            inheritance::INHERITANCE_CAP
        )?),
        Ok("riffdb.storage.v1.StoredSourceInheritanceAdministrationV1")
    ) {
        // A promoted predecessor: its anchor is its Promotion receipt, and
        // the fact that minted its incarnation names the same original origin.
        let minted = inheritance::read_minting_fact(&audit, predecessor.anchor(), budget)?;
        if minted.original_origin != original
            || minted.database_id != predecessor.lineage().database_id()
            || minted.history_incarnation != predecessor.lineage().history_incarnation()
        {
            return Err(value_error(()));
        }
        anchor_point_of(&audit, predecessor.anchor(), budget)?
    } else {
        let previous = read(predecessor_administration, inheritance::INHERITANCE_CAP)?;
        let (point, previous_original, previous_successor, _, previous_sequence) =
            inheritance_anchor_point(&previous, budget)?;
        if previous_original != original
            || previous_successor != predecessor.lineage()
            || previous_sequence != predecessor_administration
        {
            return Err(value_error(()));
        }
        point
    };
    if predecessor_anchor != predecessor.anchor() {
        return Err(value_error(()));
    }
    drop(origin_decoded);
    let meta = transaction.open_table(META).map_err(table_error)?;
    let allocator_bytes = meta
        .get("projection_checkpoint_ordinal/v1")
        .map_err(precommit_storage_error)?
        .ok_or_else(|| value_error(()))?;
    let allocator =
        decode_projection_checkpoint_ordinal_allocator_inline_v1(allocator_bytes.value())
            .map_err(value_error)?;
    if allocator.value().allocation_history_incarnation() != lineage.history_incarnation() {
        return Err(value_error(()));
    }
    let catalog = meta
        .get(metadata_key(
            AuthoritativeNamespaceV1::AuthoritativeStateCatalog,
        )?)
        .map_err(precommit_storage_error)?
        .ok_or_else(|| value_error(()))?;
    let incarnation = meta
        .get(META_HISTORY_INCARNATION)
        .map_err(precommit_storage_error)?
        .ok_or_else(|| value_error(()))?;
    let leadership = meta
        .get(metadata_key(AuthoritativeNamespaceV1::LeadershipEpoch)?)
        .map_err(precommit_storage_error)?
        .ok_or_else(|| value_error(()))?;
    let stamps = LineageStampsV1::from_checked_postimages(
        catalog.value(),
        incarnation.value(),
        leadership.value(),
    )?;
    context::prepare(
        owner,
        CheckedOriginPostimagesV1 {
            lineage,
            original_origin: original,
            anchor: history.anchor(),
            predecessor_cut: None,
            stamps,
            administration,
            anchor_control: administration,
            key,
            role: ControlRoleV1::SourceInheritance,
            encoded: &encoded,
        },
    )
}

/// Whether the current anchor's administration frontier names a `V2ToV3`
/// catalog fact (`ADR-0384` decision 11). Only the record role and origin
/// variant are inspected; the cut cold owner validates the fact.
fn anchor_names_cut(
    transaction: &redb::ReadTransaction,
    history: ChangelogHistoryStateV3,
    budget: &ProjectionSourceWorkingBudgetV1,
) -> Result<bool, StorageError> {
    let Some(administration) = history.anchor().frontier().administration() else {
        return Ok(false);
    };
    let audit = transaction.open_table(AUDIT).map_err(table_error)?;
    let Some(encoded) = audit
        .get(crate::keys::encode_audit_key(administration).as_slice())
        .map_err(precommit_storage_error)?
    else {
        return Ok(false);
    };
    if !matches!(
        riffdb_proto::envelope::inspect_readable_record_role_v1(encoded.value()),
        Ok("riffdb.storage.v1.StoredAuthoritativeCatalogTransitionV1")
    ) || encoded.value().len() > super::ORIGIN_CAP
    {
        return Ok(false);
    }
    let decoded = decode_native_catalog_transition_admitted_v1(encoded.value(), budget)
        .map_err(source_decode_error)?;
    Ok(matches!(
        &decoded.value().parts().origin,
        NativeCatalogTransitionOriginV1::V2ToV3 { .. }
    ))
}

/// The cold owner of a converted store (`ADR-0384` decisions 11 and 12): the
/// anchor names the `V2ToV3` fact, whose closed recipe reconstructs the exact
/// cut anchor; the fact binds this database, incarnation and epoch, the V3
/// catalog and a catalog V2 predecessor whose tail the cut directly follows.
fn cut_cold_origin<'engine>(
    owner: &'engine crate::engine_owner::EngineOwner<Database>,
    transaction: &redb::ReadTransaction,
    meta: &redb::ReadOnlyTable<&'static str, &'static [u8]>,
    history: ChangelogHistoryStateV3,
) -> Result<PreparedOriginContextV1<'engine, Database>, StorageError> {
    let lineage = history.lineage();
    let administration = history
        .anchor()
        .frontier()
        .administration()
        .ok_or_else(|| value_error(()))?;
    let key = crate::keys::encode_audit_key(administration);
    let audit = transaction.open_table(AUDIT).map_err(table_error)?;
    let encoded = audit
        .get(key.as_slice())
        .map_err(precommit_storage_error)?
        .ok_or_else(|| value_error(()))?;
    let budget = owner.source_working_budget();
    let decoded = decode_native_catalog_transition_admitted_v1(encoded.value(), budget)
        .map_err(source_decode_error)?;
    let origin = decoded.value();
    let parts = origin.parts();
    let NativeCatalogTransitionOriginV1::V2ToV3 {
        predecessor_history,
        ..
    } = &parts.origin
    else {
        return Err(value_error(()));
    };
    let predecessor = **predecessor_history;
    if parts.database_id != lineage.database_id()
        || parts.publication_binding.history_incarnation != lineage.history_incarnation()
        || parts.administration_sequence != administration
        || parts.target_catalog_digest != lineage.catalog_digest()
        || predecessor.lineage().leadership_epoch() != lineage.leadership_epoch()
    {
        return Err(value_error(()));
    }
    let anchor = super::cut::cut_anchor_point(origin, encoded.value())?;
    if anchor != history.anchor() {
        return Err(value_error(()));
    }
    let allocator_bytes = meta
        .get("projection_checkpoint_ordinal/v1")
        .map_err(precommit_storage_error)?
        .ok_or_else(|| value_error(()))?;
    let allocator =
        decode_projection_checkpoint_ordinal_allocator_inline_v1(allocator_bytes.value())
            .map_err(value_error)?;
    if allocator.value().allocation_history_incarnation() != lineage.history_incarnation() {
        return Err(value_error(()));
    }
    let catalog = meta
        .get(metadata_key(
            AuthoritativeNamespaceV1::AuthoritativeStateCatalog,
        )?)
        .map_err(precommit_storage_error)?
        .ok_or_else(|| value_error(()))?;
    let incarnation = meta
        .get(META_HISTORY_INCARNATION)
        .map_err(precommit_storage_error)?
        .ok_or_else(|| value_error(()))?;
    let leadership = meta
        .get(metadata_key(AuthoritativeNamespaceV1::LeadershipEpoch)?)
        .map_err(precommit_storage_error)?
        .ok_or_else(|| value_error(()))?;
    let stamps = LineageStampsV1::from_checked_postimages(
        catalog.value(),
        incarnation.value(),
        leadership.value(),
    )?;
    let digest = native_catalog_origin_envelope_digest_admitted_v1(encoded.value(), budget)
        .map_err(source_decode_error)?;
    context::prepare(
        owner,
        CheckedOriginPostimagesV1 {
            lineage,
            original_origin: NativeCatalogOriginReferenceV1::new(administration, digest),
            anchor,
            predecessor_cut: Some(predecessor),
            stamps,
            administration,
            anchor_control: administration,
            key,
            role: ControlRoleV1::CatalogOrigin,
            encoded: encoded.value(),
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use riffdb_types::DatabaseId;
    // req: REP-002, REP-003, REC-001, STO-012, PRJ-004
    fn reopen_genuine_fresh(root: &crate::test_path::ScopedDirectory) -> crate::RedbStore {
        let path = root.join("database.redb");
        {
            let mut store = crate::RedbStore::open(&path).unwrap();
            let database =
                DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x76; 10])
                    .unwrap();
            store
                .initialize_projection_source_fixture(database)
                .unwrap();
        }
        crate::RedbStore::open(path).unwrap()
    }

    #[test]
    // req: REP-002, REC-001, STO-012, PRJ-004
    fn new_engine_origin_candidate_is_nonauthoritative_until_complete_bounded_finish() {
        let root = crate::test_path::ScopedDirectory::new("cold-origin-consumption");
        let store = reopen_genuine_fresh(&root);
        let owner = &store.shared.database;
        let lease = store.acquire_mutation_lease().unwrap();
        let observation = StartupOriginReadV1::from_engine(&store.shared, &lease).unwrap();
        let read = observation.read().unwrap();
        assert!(owner.native_origin_context().anchor_key().is_none());
        {
            let candidate = validate_bounded_cold_origin(&observation, &lease).unwrap();
            assert!(owner.native_origin_context().anchor_key().is_none());
            drop(candidate);
            assert!(owner.native_origin_context().anchor_key().is_none());
        }
        validate_bounded_cold_origin(&observation, &lease)
            .unwrap()
            .install_after_complete_bounded_validation()
            .unwrap();
        validate_same_owner_cold_origin(owner, read).unwrap();
        let budget = owner.source_working_budget();
        let before = budget.observation().unwrap();
        let remaining = riffdb_types::PROJECTION_SOURCE_WORKING_MEMORY_BYTES
            - before.fixed_owner_bytes
            - before.owned_bytes
            - before.reserved_bytes;
        let pressure = budget.reserve(remaining).unwrap();
        let saturated = budget.observation().unwrap();
        validate_same_owner_cold_origin(owner, read).unwrap();
        assert_eq!(budget.observation().unwrap(), saturated);
        drop(pressure);
    }

    #[test]
    // req: REP-002, REC-001, STO-012, PRJ-004
    fn cold_origin_refuses_foreign_mutation_lease_without_installing_context() {
        let first = crate::test_path::ScopedDirectory::new("cold-origin-first-lease");
        let second = crate::test_path::ScopedDirectory::new("cold-origin-foreign-lease");
        let store = reopen_genuine_fresh(&first);
        let foreign = crate::RedbStore::open(second.join("database.redb")).unwrap();
        let foreign_lease = foreign.acquire_mutation_lease().unwrap();
        let owner = &store.shared.database;
        let lease = store.acquire_mutation_lease().unwrap();
        let observation = StartupOriginReadV1::from_engine(&store.shared, &lease).unwrap();
        let before = owner.source_working_budget().observation().unwrap();
        assert!(
            matches!(StartupOriginReadV1::from_engine(&store.shared, &foreign_lease),
            Err(error) if error.kind() == StorageErrorKind::InvariantViolation)
        );
        assert!(
            matches!(validate_bounded_cold_origin(&observation, &foreign_lease),
            Err(error) if error.kind() == StorageErrorKind::InvariantViolation)
        );
        assert!(owner.native_origin_context().anchor_key().is_none());
        assert_eq!(owner.source_working_budget().observation().unwrap(), before);
    }

    #[test]
    // req: REP-002, REC-001, STO-012, PRJ-004
    fn cold_origin_capacity_refusal_never_installs_partial_authority() {
        let root = crate::test_path::ScopedDirectory::new("cold-origin-capacity-refusal");
        let store = reopen_genuine_fresh(&root);
        let owner = &store.shared.database;
        let lease = store.acquire_mutation_lease().unwrap();
        let observation = StartupOriginReadV1::from_engine(&store.shared, &lease).unwrap();
        let budget = owner.source_working_budget();
        let before = budget.observation().unwrap();
        let remaining = riffdb_types::PROJECTION_SOURCE_WORKING_MEMORY_BYTES
            - before.fixed_owner_bytes
            - before.owned_bytes
            - before.reserved_bytes;
        let pressure = budget.reserve(remaining).unwrap();
        let saturated = budget.observation().unwrap();
        assert!(matches!(validate_bounded_cold_origin(&observation, &lease),
            Err(error) if error.kind() == StorageErrorKind::Unavailable));
        assert!(owner.native_origin_context().anchor_key().is_none());
        assert_eq!(budget.observation().unwrap(), saturated);
        drop(pressure);
        assert_eq!(budget.observation().unwrap(), before);
        validate_bounded_cold_origin(&observation, &lease)
            .unwrap()
            .install_after_complete_bounded_validation()
            .unwrap();
    }
    #[test]
    // req: REP-002, REC-001, STO-012, PRJ-004
    fn fresh_reconstruction_uses_original_registry_digest_and_pending_envelope() {
        let root = crate::test_path::ScopedDirectory::new("cold-origin-original-registry");
        let store = reopen_genuine_fresh(&root);
        let owner = &store.shared.database;
        let lease = store.acquire_mutation_lease().unwrap();
        let observation = StartupOriginReadV1::from_engine(&store.shared, &lease).unwrap();
        let read = observation.read().unwrap();
        let key = crate::keys::encode_audit_key(AdministrationSequence::first());
        let audit = read.open_table(AUDIT).unwrap();
        let bytes = audit.get(key.as_slice()).unwrap().unwrap();
        let original = decode_native_catalog_transition_admitted_v1(
            bytes.value(),
            owner.source_working_budget(),
        )
        .unwrap();
        let _work = owner
            .source_working_budget()
            .reserve(work_bound().unwrap())
            .unwrap();
        let original = original.value().parts();
        let historical_digest = riffdb_types::SchemaHash::from_bytes([0x79; 32]);
        assert_ne!(historical_digest, current_record_registry_digest());
        // Synthetic structural input tests the sole recipe, not a persisted
        // transition, origin installer or authority-acquisition constructor.
        let historical = NativeCatalogTransitionV1::new(NativeCatalogTransitionPartsV1 {
            database_id: original.database_id,
            administration_sequence: original.administration_sequence,
            publication_binding: original.publication_binding,
            target_catalog_digest: original.target_catalog_digest,
            target_registry_digest: historical_digest,
            initial_source_allocator: original.initial_source_allocator,
            origin: NativeCatalogTransitionOriginV1::FreshV3,
        })
        .unwrap();
        let metadata = fresh_initial_metadata(&historical).unwrap();
        let expected =
            encode_record_registry_v3(StoredRecordRegistry::pending(historical_digest)).unwrap();
        assert_eq!(metadata[4].as_slice(), expected.as_bytes());
        let current = encode_record_registry_v3(StoredRecordRegistry::pending(
            current_record_registry_digest(),
        ))
        .unwrap();
        assert_ne!(metadata[4].as_slice(), current.as_bytes());
        assert!(owner.native_origin_context().anchor_key().is_none());
    }
}
