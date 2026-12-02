//! The closed catalog V3 restore anchor recipe (ADR-0326 decisions 11 to 14,
//! ADR-0384 decision 5). One recipe produces the anchor transaction from the
//! inheritance fact and its exact predecessor scalars; the offline restore
//! writer and cold-origin validation share it, so a reclaimed anchor frame is
//! reconstructed rather than trusted.
use super::*;
use riffdb_types::ProjectionSourceWorkingBudgetV1;
use sha2::{Digest, Sha256};

/// Largest complete inheritance envelope (ADR-0326 decision 2).
pub(crate) const INHERITANCE_CAP: usize = 16 * 1024;
const SELECTION_DOMAIN: &[u8] = b"riffdb/source-inheritance-selection/v1";
const BACKUP_SELECTION_DOMAIN: &[u8] = b"riffdb/restore-selection/backup-manifest/v1";
const ARCHIVE_SELECTION_DOMAIN: &[u8] = b"riffdb/restore-selection/archive/v1";

/// The independently authorized immutable selection a restore stamp applies
/// (ADR-0326 decision 11), by the SHA-256 of its exact canonical identity.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RestoreSelectionIdentityV1 {
    /// The public offline stamp of an already restored file runs outside any
    /// maintenance operation, so it has no authorized selection to bind.
    Unbound,
    /// A maintenance receipt written before the publication fence records no
    /// selection although its operation authorized one; a catalog V3 anchor
    /// refuses it rather than bind none.
    PreFenceReceipt,
    /// The exact backup manifest identity a staged restore selected.
    Backup([u8; 32]),
    /// The exact archive selection a point-in-time restore authorized.
    Archive([u8; 32]),
}

impl RestoreSelectionIdentityV1 {
    /// Binds the manifest checksum, database and included application frontier.
    pub(crate) fn backup(
        identity: &riffdb_storage_api::OfflineBackupManifestIdentityV1,
    ) -> Result<Self, StorageError> {
        let checksum = identity.manifest_checksum().as_bytes();
        let mut hash = Sha256::new();
        hash.update(BACKUP_SELECTION_DOMAIN);
        hash.update([0]);
        hash.update(
            u64::try_from(checksum.len())
                .map_err(value_error)?
                .to_be_bytes(),
        );
        hash.update(checksum);
        hash.update(identity.database_id().as_bytes());
        match identity.included_application_frontier() {
            None => hash.update([0]),
            Some(sequence) => {
                hash.update([1]);
                hash.update(sequence.get().to_be_bytes());
            }
        }
        Ok(Self::Backup(hash.finalize().into()))
    }

    /// Binds the canonical receipt encoding of an archive selection.
    pub(crate) fn archive(encoded_selection: &[u8]) -> Result<Self, StorageError> {
        let mut hash = Sha256::new();
        hash.update(ARCHIVE_SELECTION_DOMAIN);
        hash.update([0]);
        hash.update(
            u64::try_from(encoded_selection.len())
                .map_err(value_error)?
                .to_be_bytes(),
        );
        hash.update(encoded_selection);
        Ok(Self::Archive(hash.finalize().into()))
    }
}

/// Fixed commitment to the authorized immutable selection a restore consumed:
/// the exact predecessor history (database, incarnation, epoch, catalog and
/// anchor, resume and tail hashes, which identify the selected backup or archive
/// prefix content), the selected stop frontier, the successor incarnation and,
/// when the stamp runs inside a maintenance operation, the identity of the
/// selection that operation authorized. It carries no wall-clock time, path or
/// external receipt bytes.
pub(crate) fn restore_selection_commitment(
    predecessor: ChangelogHistoryStateV3,
    frontier: DualFrontier,
    successor_incarnation: u64,
    selection: RestoreSelectionIdentityV1,
) -> Result<SourceInheritanceSelectionCommitmentV1, StorageError> {
    let history = encode_changelog_history_state_v3(predecessor).map_err(codec_error)?;
    let mut hash = Sha256::new();
    hash.update(SELECTION_DOMAIN);
    hash.update([0]);
    hash.update([1]); // Restore cause.
    hash.update(
        u64::try_from(history.as_bytes().len())
            .map_err(value_error)?
            .to_be_bytes(),
    );
    hash.update(history.as_bytes());
    hash.update(
        frontier
            .application()
            .map_or(0, |sequence| sequence.get())
            .to_be_bytes(),
    );
    hash.update(
        frontier
            .administration()
            .map_or(0, AdministrationSequence::get)
            .to_be_bytes(),
    );
    hash.update(successor_incarnation.to_be_bytes());
    match selection {
        RestoreSelectionIdentityV1::Unbound => hash.update([0]),
        RestoreSelectionIdentityV1::PreFenceReceipt => {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        RestoreSelectionIdentityV1::Backup(digest) => {
            hash.update([1]);
            hash.update(digest);
        }
        RestoreSelectionIdentityV1::Archive(digest) => {
            hash.update([2]);
            hash.update(digest);
        }
    }
    Ok(SourceInheritanceSelectionCommitmentV1::from_bytes(
        hash.finalize().into(),
    ))
}

/// Closed owned-capacity bound for one restore inheritance fact with an empty
/// witness list: its four predecessor scalar envelopes at their fixed maxima.
pub(crate) fn inheritance_work_bound() -> Result<u64, StorageError> {
    let mut bytes = OWNED_CAPACITY_INSPECTION_SCRATCH_BYTES_V1;
    for (requested, alignment) in [
        (160, align_of::<u8>()),
        (128, align_of::<u8>()),
        (256, align_of::<u8>()),
        (256, align_of::<u8>()),
        (0, align_of::<SourceInheritanceWitnessV1>()),
    ] {
        bytes = bytes
            .checked_add(
                owned_allocation_capacity_bound_v1(requested, alignment).map_err(value_error)?,
            )
            .ok_or_else(invariant)?;
    }
    // The settled allocation's inline owner, as the provider ledger charges it.
    type Allocation = riffdb_types::exact_provider_budget_v1::ProviderAllocation<
        SourceInheritanceAdministrationV1,
    >;
    bytes
        .checked_add(
            u64::try_from(
                size_of::<SourceInheritanceAdministrationV1>()
                    + 2 * size_of::<Allocation>()
                    + 2 * align_of::<Allocation>()
                    + 1024,
            )
            .map_err(value_error)?,
        )
        .ok_or_else(invariant)
}

/// Exact successor watermark for a present predecessor watermark: the same
/// rebinding the ADR-0072 stamp performs, carrying the chain-root digest
/// verbatim. `None` when the predecessor already names the successor.
pub(crate) fn rebound_watermark(
    before: &[u8],
    incarnation: u64,
) -> Result<Option<Vec<u8>>, StorageError> {
    let existing = decode_retention_watermark_v1(before)
        .map_err(codec_error)?
        .into_parts()
        .0;
    if existing.history_incarnation() == incarnation {
        return Ok(None);
    }
    let watermark = StoredRetentionWatermarkV1::new(
        existing.watermark_sequence(),
        incarnation,
        existing.chain_root_registry_digest(),
    )
    .map_err(|_| invariant())?;
    scalar_result(encode_retention_watermark_v1(&watermark)).map(Some)
}

/// The sole closed restore-anchor recipe. Its mutations are exactly: the
/// inheritance fact, the administration allocator, the new-incarnation stamp,
/// the source allocator at `Next(1)` and, when the predecessor carries one
/// naming another incarnation, the rebound retention watermark. The registry
/// is retained unchanged and is therefore not attributed.
pub(crate) fn restore_anchor_receipt(
    fact: &SourceInheritanceAdministrationV1,
    fact_encoded: &[u8],
) -> Result<AuthoritativeTransactionV3, StorageError> {
    let parts = fact.parts();
    if parts.cause != SourceInheritanceCauseV1::Restore {
        return Err(value_error(()));
    }
    let administration = parts.administration_sequence;
    let admin_before = scalar_result(encode_administration_sequence_allocator_v1(
        AdministrationSequenceAllocator::Next(administration),
    ))?;
    let admin_after = scalar_result(encode_administration_sequence_allocator_v1(
        administration
            .checked_next()
            .map_or(AdministrationSequenceAllocator::Exhausted, |next| {
                AdministrationSequenceAllocator::Next(next)
            }),
    ))?;
    let mut mutations = inheritance_anchor_mutations(fact, fact_encoded)?;
    mutations.push(
        AuthoritativeMutationV3::replace(
            namespace(META_ADMINISTRATION_SEQUENCE)?,
            META_ADMINISTRATION_SEQUENCE.as_bytes(),
            &admin_before,
            &admin_after,
        )
        .map_err(value_error)?,
    );
    mutations.sort_unstable_by(|left, right| {
        (left.namespace(), left.key()).cmp(&(right.namespace(), right.key()))
    });
    AuthoritativeTransactionV3::new_for_catalog(
        parts.anchor_binding,
        ChangelogAttributionV3::RestoreAnchor,
        mutations,
        parts.successor_lineage.catalog_digest(),
    )
    .map_err(value_error)
}

/// The mutations every new-incarnation anchor carries for its inheritance fact
/// (ADR-0326 decisions 13 to 15): the fact's Audit put, the incarnation stamp,
/// the source allocator at `Next(1)` and, when the predecessor carries one
/// naming another incarnation, the rebound retention watermark. Each preimage
/// is the fact's exact predecessor scalar, which must name the predecessor
/// lineage's incarnation. The administration allocator is the caller's, since
/// restore allocates one item and promotion four. Unsorted.
pub(crate) fn inheritance_anchor_mutations(
    fact: &SourceInheritanceAdministrationV1,
    fact_encoded: &[u8],
) -> Result<Vec<AuthoritativeMutationV3>, StorageError> {
    use AuthoritativeNamespaceV1 as Old;
    let parts = fact.parts();
    if fact_encoded.is_empty() || fact_encoded.len() > INHERITANCE_CAP {
        return Err(value_error(()));
    }
    let lineage = parts.successor_lineage;
    let incarnation = lineage.history_incarnation();
    let scalars = &parts.predecessor_scalars;
    let source_before = scalars
        .source_allocator
        .as_ref()
        .ok_or_else(|| value_error(()))?;
    let incarnation_before = scalars
        .incarnation
        .as_ref()
        .ok_or_else(|| value_error(()))?;
    if scalars.registry.is_none() {
        return Err(value_error(()));
    }
    // The predecessor scalars are the exact preimages of the predecessor
    // lineage: they must name its incarnation, never a synthesized one.
    let predecessor = parts.predecessor_history.lineage();
    if *decode_history_incarnation_v1(incarnation_before.as_bytes())
        .map_err(codec_error)?
        .value()
        != predecessor.history_incarnation()
        || decode_projection_checkpoint_ordinal_allocator_inline_v1(source_before.as_bytes())
            .map_err(codec_error)?
            .value()
            .allocation_history_incarnation()
            != predecessor.history_incarnation()
    {
        return Err(value_error(()));
    }
    let incarnation_after = scalar_result(encode_history_incarnation_v1(incarnation))?;
    let source_after = scalar_result(encode_projection_checkpoint_ordinal_allocator_v1(
        &ProjectionCheckpointOrdinalAllocatorV1::initial(incarnation).map_err(value_error)?,
    ))?;
    let replace = |key: &str, before: &[u8], after: &[u8]| {
        AuthoritativeMutationV3::replace(namespace(key)?, key.as_bytes(), before, after)
            .map_err(value_error)
    };
    let mut mutations = Vec::with_capacity(9);
    mutations.push(replace(
        META_HISTORY_INCARNATION,
        incarnation_before.as_bytes(),
        &incarnation_after,
    )?);
    mutations.push(replace(
        "projection_checkpoint_ordinal/v1",
        source_before.as_bytes(),
        &source_after,
    )?);
    if let Some(before) = &scalars.watermark
        && let Some(after) = rebound_watermark(before.as_bytes(), incarnation)?
    {
        mutations.push(replace(
            META_RETENTION_WATERMARK,
            before.as_bytes(),
            &after,
        )?);
    }
    let audit_key = crate::keys::encode_audit_key(parts.administration_sequence);
    mutations.push(
        AuthoritativeMutationV3::put(Old::Audit, audit_key.as_slice(), None, fact_encoded)
            .map_err(value_error)?,
    );
    Ok(mutations)
}

const PROMOTION_SELECTION_DOMAIN: &[u8] = b"riffdb/source-inheritance-selection/promotion/v1";

/// Fixed commitment to the immutable promotion selection a failover consumed
/// (ADR-0326 decision 11): the exact authenticated fence record, the drained
/// applied point, the source history, the published lineage and the RPO, all
/// of which the external attempt fixed before any mutation. It carries no
/// wall-clock time, path or external receipt bytes, so a retry reconstructs
/// the same commitment.
pub(crate) fn promotion_selection_commitment(
    selection: &ReplicationPromotionSelectionV1,
) -> Result<SourceInheritanceSelectionCommitmentV1, StorageError> {
    let fenced = match selection.evidence() {
        riffdb_storage_api::ReplicationPromotionEvidenceV1::PrimaryFence(fenced) => fenced,
        riffdb_storage_api::ReplicationPromotionEvidenceV1::Designation(designated) => {
            return designation_selection_commitment(selection, designated);
        }
    };
    let fence = fenced.encode_fence_record().map_err(value_error)?;
    let history =
        encode_changelog_history_state_v3(selection.source_history()).map_err(codec_error)?;
    let applied = selection.applied();
    let published = selection.published_lineage();
    let mut hash = Sha256::new();
    hash.update(PROMOTION_SELECTION_DOMAIN);
    hash.update([0]);
    hash.update([2]); // Promotion cause.
    hash.update(selection.request().operation_id().as_bytes());
    for bytes in [fence.as_slice(), history.as_bytes()] {
        hash.update(
            u64::try_from(bytes.len())
                .map_err(value_error)?
                .to_be_bytes(),
        );
        hash.update(bytes);
    }
    hash.update(applied.sequence().get().to_be_bytes());
    hash.update(applied.history_hash());
    hash.update(
        applied
            .frontier()
            .application()
            .map_or(0, |sequence| sequence.get())
            .to_be_bytes(),
    );
    hash.update(
        applied
            .frontier()
            .administration()
            .map_or(0, AdministrationSequence::get)
            .to_be_bytes(),
    );
    hash.update(published.history_incarnation().to_be_bytes());
    hash.update(published.leadership_epoch().get().to_be_bytes());
    hash.update(selection.application_rpo().to_be_bytes());
    Ok(SourceInheritanceSelectionCommitmentV1::from_bytes(
        hash.finalize().into(),
    ))
}

const DESIGNATION_SELECTION_DOMAIN: &[u8] = b"riffdb/source-inheritance-selection/designation/v1";

/// The selection commitment of a designation promotion (`ADR-0405` decision
/// 2), in its own domain: the operation id, the designation digest, the
/// designee, the hold, the source history, the applied point, the published
/// lineage and the RPO. Like the fence commitment it carries no time, path or
/// receipt bytes, so a retry reconstructs it.
fn designation_selection_commitment(
    selection: &ReplicationPromotionSelectionV1,
    designated: &riffdb_storage_api::DesignationFenceEvidenceV1,
) -> Result<SourceInheritanceSelectionCommitmentV1, StorageError> {
    let history =
        encode_changelog_history_state_v3(selection.source_history()).map_err(codec_error)?;
    let applied = selection.applied();
    let published = selection.published_lineage();
    let mut hash = Sha256::new();
    hash.update(DESIGNATION_SELECTION_DOMAIN);
    hash.update([0]);
    hash.update([2]); // Promotion cause.
    hash.update(selection.request().operation_id().as_bytes());
    hash.update(designated.designation_digest());
    hash.update(designated.designee().get().to_be_bytes());
    hash.update(designated.hold_id().as_bytes());
    let history = history.as_bytes();
    hash.update(
        u64::try_from(history.len())
            .map_err(value_error)?
            .to_be_bytes(),
    );
    hash.update(history);
    hash.update(applied.sequence().get().to_be_bytes());
    hash.update(applied.history_hash());
    hash.update(
        applied
            .frontier()
            .application()
            .map_or(0, |sequence| sequence.get())
            .to_be_bytes(),
    );
    hash.update(
        applied
            .frontier()
            .administration()
            .map_or(0, AdministrationSequence::get)
            .to_be_bytes(),
    );
    hash.update(published.history_incarnation().to_be_bytes());
    hash.update(published.leadership_epoch().get().to_be_bytes());
    hash.update(selection.application_rpo().to_be_bytes());
    Ok(SourceInheritanceSelectionCommitmentV1::from_bytes(
        hash.finalize().into(),
    ))
}

/// The fact that minted the incarnation of a catalog V3 anchor, found from the
/// anchor alone (ADR-0395 decision 3): the catalog origin or cut fact, or the
/// inheritance fact of the restore or promotion that minted it.
pub(crate) struct MintingFactV1 {
    /// The fixed reference a switchover control record carries in field 17.
    pub(crate) reference: PromotionIncarnationFactReferenceV1,
    /// The original catalog-origin fact the minting fact names or is.
    pub(crate) original_origin: NativeCatalogOriginReferenceV1,
    /// The database and incarnation the minting fact created; a switchover
    /// keeps them under a later epoch.
    pub(crate) database_id: riffdb_types::DatabaseId,
    pub(crate) history_incarnation: u64,
    /// The exact predecessor history, lineage and tail, an inheritance fact
    /// names (a `Fork`, or a restore stamp); `None` for an incarnation a
    /// catalog origin minted.
    pub(crate) predecessor_history: Option<ChangelogHistoryStateV3>,
}

/// Resolves the minting fact of `anchor`'s incarnation with at most four point
/// reads (the anchor row, a control row, the fact and its original origin), however many switchovers preceded it: the row the anchor's frontier
/// names is a catalog origin or an inheritance fact, which is itself the
/// minting fact, or a promotion's success row, whose control record is the
/// row before it and names the fact (a failover's own inheritance fact, or a
/// switchover's copied field 17). Every named fact is read and checked by its
/// exact digest; the original origin is verified the same way. A decoded
/// reference alone confers nothing. Grants no source authority.
pub(crate) fn read_minting_fact(
    audit: &impl redb::ReadableTable<&'static [u8], &'static [u8]>,
    anchor: ChangelogHistoryPointV3,
    budget: &ProjectionSourceWorkingBudgetV1,
) -> Result<MintingFactV1, StorageError> {
    let administration = anchor
        .frontier()
        .administration()
        .ok_or_else(|| value_error(()))?;
    let named = audit_row(audit, administration)?;
    minting_fact_named_by(audit, administration, &named, budget)
}

/// The predecessor lineage named by the inheritance fact that minted
/// `anchor`'s incarnation (ADR-0410 Amendment 4 decision 1), read from the
/// pinned snapshot by `row` with the same bounded walk and digest checks as
/// [`read_minting_fact`]; `None` for an incarnation a catalog origin minted.
pub(crate) fn read_minting_predecessor(
    row: &dyn Fn(AdministrationSequence) -> Result<Vec<u8>, StorageError>,
    anchor: ChangelogHistoryPointV3,
    budget: &ProjectionSourceWorkingBudgetV1,
) -> Result<Option<ChangelogLineageV3>, StorageError> {
    Ok(read_minting_predecessor_history(row, anchor, budget)?.map(|history| history.lineage()))
}

/// As [`read_minting_predecessor`], with the predecessor's exact tail: the
/// point a store of that lineage must not pass to be a prefix of the
/// minted incarnation (ADR-0410 decision 1).
pub(crate) fn read_minting_predecessor_history(
    row: &dyn Fn(AdministrationSequence) -> Result<Vec<u8>, StorageError>,
    anchor: ChangelogHistoryPointV3,
    budget: &ProjectionSourceWorkingBudgetV1,
) -> Result<Option<ChangelogHistoryStateV3>, StorageError> {
    let administration = anchor
        .frontier()
        .administration()
        .ok_or_else(|| value_error(()))?;
    let named = bounded_row(row, administration, INHERITANCE_CAP)?;
    let fact = minting_fact_by(row, administration, &named, budget)?;
    let origin = bounded_row(
        row,
        fact.original_origin.administration_sequence(),
        ORIGIN_CAP,
    )?;
    verify_native_catalog_origin_envelope_digest_admitted_v1(
        &origin,
        fact.original_origin.digest(),
        budget,
    )
    .map_err(source_decode_error)?;
    Ok(fact.predecessor_history)
}

/// One Audit row read by `row`, refused above `cap` bytes.
fn bounded_row(
    row: &dyn Fn(AdministrationSequence) -> Result<Vec<u8>, StorageError>,
    sequence: AdministrationSequence,
    cap: usize,
) -> Result<Vec<u8>, StorageError> {
    let encoded = row(sequence)?;
    if encoded.len() > cap {
        return Err(value_error(()));
    }
    Ok(encoded)
}

/// One bounded Audit row by sequence.
fn audit_row(
    audit: &impl redb::ReadableTable<&'static [u8], &'static [u8]>,
    sequence: AdministrationSequence,
) -> Result<Vec<u8>, StorageError> {
    let encoded = audit
        .get(crate::keys::encode_audit_key(sequence).as_slice())
        .map_err(precommit_storage_error)?
        .ok_or_else(|| value_error(()))?;
    if encoded.value().len() > INHERITANCE_CAP {
        return Err(value_error(()));
    }
    Ok(encoded.value().to_vec())
}

/// [`read_minting_fact`] from the anchor's already read control row `named`
/// at `administration`.
fn minting_fact_named_by(
    audit: &impl redb::ReadableTable<&'static [u8], &'static [u8]>,
    administration: AdministrationSequence,
    named: &[u8],
    budget: &ProjectionSourceWorkingBudgetV1,
) -> Result<MintingFactV1, StorageError> {
    let row = |sequence: AdministrationSequence| audit_row(audit, sequence);
    let fact = minting_fact_by(&row, administration, named, budget)?;
    verify_original_origin(audit, fact.original_origin, budget)?;
    Ok(fact)
}

/// The minting fact `named` at `administration` names, each further row read
/// by `row` (at most two), without the original origin's check.
fn minting_fact_by(
    row: &dyn Fn(AdministrationSequence) -> Result<Vec<u8>, StorageError>,
    administration: AdministrationSequence,
    named: &[u8],
    budget: &ProjectionSourceWorkingBudgetV1,
) -> Result<MintingFactV1, StorageError> {
    let fact = match riffdb_proto::envelope::inspect_readable_record_role_v1(named) {
        Ok(
            "riffdb.storage.v1.StoredAuthoritativeCatalogTransitionV1"
            | "riffdb.storage.v1.StoredSourceInheritanceAdministrationV1",
        ) => minting_fact_at(administration, named, budget)?,
        _ => {
            // A promotion anchor covers exactly through its success row.
            let control_sequence = AdministrationSequence::new(administration.get() - 1)
                .ok_or_else(|| value_error(()))?;
            let control = crate::promotion_cutover::decode_control(&row(control_sequence)?)?
                .ok_or_else(|| value_error(()))?;
            let selection = control
                .attempt()
                .selection()
                .ok_or_else(|| value_error(()))?;
            if control.succeeded_sequence() != administration
                || selection.published_lineage().catalog_digest()
                    != AuthoritativeStateCatalogV3.digest()
            {
                return Err(value_error(()));
            }
            let (sequence, expected) =
                match (control.incarnation_fact(), control.inheritance_sequence()) {
                    (Some(reference), None) => (
                        reference.administration_sequence(),
                        Some(reference.canonical_envelope_digest()),
                    ),
                    (None, Some(inheritance)) => (inheritance, None),
                    _ => return Err(value_error(())),
                };
            let encoded = row(sequence)?;
            let fact = minting_fact_at(sequence, &encoded, budget)?;
            if expected.is_some_and(|digest| digest != fact.reference.canonical_envelope_digest()) {
                return Err(value_error(()));
            }
            let published = selection.published_lineage();
            if fact.database_id != published.database_id()
                || fact.history_incarnation != published.history_incarnation()
            {
                return Err(value_error(()));
            }
            fact
        }
    };
    Ok(fact)
}

/// SHA-256 over one complete canonical stored envelope, the digest a
/// minting-fact or original-origin reference names. Only the switchover
/// forgery fixture computes one here; production derives it in its owner.
#[cfg(feature = "test-fixtures")]
pub(crate) fn canonical_envelope_digest(encoded: &[u8]) -> [u8; 32] {
    Sha256::digest(encoded).into()
}

/// Decodes the catalog fact `encoded` at `sequence` as a minting fact.
fn minting_fact_at(
    sequence: AdministrationSequence,
    encoded: &[u8],
    budget: &ProjectionSourceWorkingBudgetV1,
) -> Result<MintingFactV1, StorageError> {
    let digest: [u8; 32] = Sha256::digest(encoded).into();
    let decoded = decode_native_control_audit_admitted_v1(encoded, budget)
        .map_err(source_decode_error)?
        .ok_or_else(|| value_error(()))?;
    let fact = match decoded.value() {
        StoredAdministrationAuditRecordV1::NativeCatalogTransition(origin) => {
            let parts = origin.value().parts();
            if origin.administration_sequence() != sequence {
                return Err(value_error(()));
            }
            MintingFactV1 {
                reference: PromotionIncarnationFactReferenceV1::new(sequence, digest),
                original_origin: NativeCatalogOriginReferenceV1::new(
                    sequence,
                    NativeCatalogOriginEnvelopeDigestV1::from_bytes(digest),
                ),
                database_id: parts.database_id,
                history_incarnation: parts.publication_binding.history_incarnation,
                predecessor_history: None,
            }
        }
        StoredAdministrationAuditRecordV1::SourceInheritance(inheritance) => {
            let parts = inheritance.value().parts();
            if parts.administration_sequence != sequence {
                return Err(value_error(()));
            }
            MintingFactV1 {
                reference: PromotionIncarnationFactReferenceV1::new(sequence, digest),
                original_origin: parts.original_origin,
                database_id: parts.successor_lineage.database_id(),
                history_incarnation: parts.successor_lineage.history_incarnation(),
                predecessor_history: Some(parts.predecessor_history),
            }
        }
        _ => return Err(value_error(())),
    };
    Ok(fact)
}

/// What a catalog V3 anchor control row names: the original catalog origin
/// itself, an inheritance fact that carries a reference to it, or a
/// promotion's success row, whose minting fact carries or is that reference.
pub(crate) enum AnchorControlV1 {
    Origin(NativeCatalogOriginReferenceV1),
    Inheritance {
        original_origin: NativeCatalogOriginReferenceV1,
        successor_lineage: ChangelogLineageV3,
    },
    Promotion {
        original_origin: NativeCatalogOriginReferenceV1,
    },
}

/// Classifies the control row at a V3 anchor's administration frontier and
/// verifies the original origin row it names by exact digest. Bounded: two
/// Audit rows, or for a promotion anchor the minting-fact walk of
/// [`read_minting_fact`]. Grants no source authority.
pub(crate) fn read_anchor_control(
    audit: &impl redb::ReadableTable<&'static [u8], &'static [u8]>,
    anchor: ChangelogHistoryPointV3,
    budget: &ProjectionSourceWorkingBudgetV1,
) -> Result<AnchorControlV1, StorageError> {
    let administration = anchor
        .frontier()
        .administration()
        .ok_or_else(|| value_error(()))?;
    let key = crate::keys::encode_audit_key(administration);
    let encoded = audit
        .get(key.as_slice())
        .map_err(precommit_storage_error)?
        .ok_or_else(|| value_error(()))?;
    if encoded.value().len() > INHERITANCE_CAP {
        return Err(value_error(()));
    }
    if !matches!(
        riffdb_proto::envelope::inspect_readable_record_role_v1(encoded.value()),
        Ok("riffdb.storage.v1.StoredAuthoritativeCatalogTransitionV1"
            | "riffdb.storage.v1.StoredSourceInheritanceAdministrationV1")
    ) {
        // The anchor row already read is the promotion's success row; the
        // walk reuses it, so the whole check stays within four point reads.
        let named = encoded.value().to_vec();
        drop(encoded);
        let minted = minting_fact_named_by(audit, administration, &named, budget)?;
        return Ok(AnchorControlV1::Promotion {
            original_origin: minted.original_origin,
        });
    }
    let decoded = decode_native_control_audit_admitted_v1(encoded.value(), budget)
        .map_err(source_decode_error)?
        .ok_or_else(|| value_error(()))?;
    let control = match decoded.value() {
        StoredAdministrationAuditRecordV1::NativeCatalogTransition(origin) => {
            if origin.administration_sequence() != administration {
                return Err(value_error(()));
            }
            AnchorControlV1::Origin(NativeCatalogOriginReferenceV1::new(
                administration,
                NativeCatalogOriginEnvelopeDigestV1::from_bytes(
                    Sha256::digest(encoded.value()).into(),
                ),
            ))
        }
        StoredAdministrationAuditRecordV1::SourceInheritance(inheritance) => {
            let parts = inheritance.value().parts();
            if parts.administration_sequence != administration {
                return Err(value_error(()));
            }
            AnchorControlV1::Inheritance {
                original_origin: parts.original_origin,
                successor_lineage: parts.successor_lineage,
            }
        }
        _ => return Err(value_error(())),
    };
    drop(decoded);
    let original = match &control {
        AnchorControlV1::Origin(reference) => *reference,
        AnchorControlV1::Inheritance {
            original_origin, ..
        }
        | AnchorControlV1::Promotion { original_origin } => *original_origin,
    };
    verify_original_origin(audit, original, budget)?;
    Ok(control)
}

/// The original fact named by reference must still be present with exactly
/// the referenced canonical bytes and decode as a catalog origin.
pub(crate) fn verify_original_origin(
    audit: &impl redb::ReadableTable<&'static [u8], &'static [u8]>,
    reference: NativeCatalogOriginReferenceV1,
    budget: &ProjectionSourceWorkingBudgetV1,
) -> Result<(), StorageError> {
    let key = crate::keys::encode_audit_key(reference.administration_sequence());
    let encoded = audit
        .get(key.as_slice())
        .map_err(precommit_storage_error)?
        .ok_or_else(|| value_error(()))?;
    if encoded.value().len() > ORIGIN_CAP {
        return Err(value_error(()));
    }
    verify_native_catalog_origin_envelope_digest_admitted_v1(
        encoded.value(),
        reference.digest(),
        budget,
    )
    .map_err(source_decode_error)
}

pub(crate) fn source_decode_error(error: ProjectionSourceRecordDecodeErrorV1) -> StorageError {
    match error {
        ProjectionSourceRecordDecodeErrorV1::AdmissionUnavailable => {
            storage_error(StorageErrorKind::Unavailable)
        }
        ProjectionSourceRecordDecodeErrorV1::Codec(error) => codec_error(error),
    }
}

#[cfg(test)]
mod tests {
    // req: CVT-004
    use super::*;
    use riffdb_storage_api::{
        BackupIntegrityChecksumV1, ChangelogTransactionSequence, LeadershipEpochV1,
        OfflineBackupManifestIdentityV1,
    };
    use riffdb_types::{CommitSequence, DatabaseId};

    fn predecessor() -> ChangelogHistoryStateV3 {
        let lineage = ChangelogLineageV3::new_with_catalog(
            DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [3; 10]).unwrap(),
            1,
            LeadershipEpochV1::initial(),
            AuthoritativeStateCatalogV3.digest(),
        )
        .unwrap();
        let point = ChangelogHistoryPointV3::new(
            ChangelogTransactionSequence::new(1).unwrap(),
            [7; 32],
            DualFrontier::new(CommitSequence::new(2), AdministrationSequence::new(1)),
        );
        ChangelogHistoryStateV3::new_unstepped_for_test(lineage, point, point, point).unwrap()
    }

    fn backup(checksum: u8, frontier: Option<u64>) -> RestoreSelectionIdentityV1 {
        RestoreSelectionIdentityV1::backup(&OfflineBackupManifestIdentityV1::new(
            BackupIntegrityChecksumV1::new(vec![checksum; 32]).unwrap(),
            predecessor().lineage().database_id(),
            frontier.and_then(CommitSequence::new),
        ))
        .unwrap()
    }

    /// ADR-0326 decision 11: the commitment binds the authorized selection, so
    /// two restores of the same history at the same stop and incarnation under
    /// different selections, or under a selection and none, never share it.
    #[test]
    fn restore_selection_commitment_binds_the_authorized_selection() {
        let history = predecessor();
        let stop = history.tail().frontier();
        let commit = |selection| restore_selection_commitment(history, stop, 2, selection).unwrap();
        let commitments = [
            commit(RestoreSelectionIdentityV1::Unbound),
            commit(backup(1, Some(2))),
            commit(backup(2, Some(2))),
            commit(backup(1, None)),
            commit(RestoreSelectionIdentityV1::archive(b"selection-a").unwrap()),
            commit(RestoreSelectionIdentityV1::archive(b"selection-b").unwrap()),
        ];
        for (index, left) in commitments.iter().enumerate() {
            for right in &commitments[index + 1..] {
                assert_ne!(left, right);
            }
        }
        // Equal inputs commit identically, and a digest of equal bytes in the
        // backup and archive roles stays distinct by its role tag.
        assert_eq!(commit(backup(1, Some(2))), commitments[1]);
        let RestoreSelectionIdentityV1::Backup(digest) = backup(1, Some(2)) else {
            panic!("a backup identity");
        };
        assert_ne!(
            commit(RestoreSelectionIdentityV1::Archive(digest)),
            commitments[1]
        );
        // A pre-fence receipt has no selection to bind, so it commits to none.
        assert_eq!(
            restore_selection_commitment(
                history,
                stop,
                2,
                RestoreSelectionIdentityV1::PreFenceReceipt
            )
            .unwrap_err()
            .kind(),
            StorageErrorKind::InvariantViolation
        );
    }
}
