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
    use AuthoritativeNamespaceV1 as Old;
    let parts = fact.parts();
    if parts.cause != SourceInheritanceCauseV1::Restore
        || fact_encoded.is_empty()
        || fact_encoded.len() > INHERITANCE_CAP
    {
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
    let incarnation_after = scalar_result(encode_history_incarnation_v1(incarnation))?;
    let source_after = scalar_result(encode_projection_checkpoint_ordinal_allocator_v1(
        &ProjectionCheckpointOrdinalAllocatorV1::initial(incarnation).map_err(value_error)?,
    ))?;
    let replace = |key: &str, before: &[u8], after: &[u8]| {
        AuthoritativeMutationV3::replace(namespace(key)?, key.as_bytes(), before, after)
            .map_err(value_error)
    };
    let mut mutations = Vec::with_capacity(5);
    mutations.push(replace(
        META_ADMINISTRATION_SEQUENCE,
        &admin_before,
        &admin_after,
    )?);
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
    let audit_key = crate::keys::encode_audit_key(administration);
    mutations.push(
        AuthoritativeMutationV3::put(Old::Audit, audit_key.as_slice(), None, fact_encoded)
            .map_err(value_error)?,
    );
    mutations.sort_unstable_by(|left, right| {
        (left.namespace(), left.key()).cmp(&(right.namespace(), right.key()))
    });
    AuthoritativeTransactionV3::new_for_catalog(
        parts.anchor_binding,
        ChangelogAttributionV3::RestoreAnchor,
        mutations,
        lineage.catalog_digest(),
    )
    .map_err(value_error)
}

/// What a catalog V3 anchor control row names: the original catalog origin
/// itself, or an inheritance fact that carries a reference to it.
pub(crate) enum AnchorControlV1 {
    Origin(NativeCatalogOriginReferenceV1),
    Inheritance {
        original_origin: NativeCatalogOriginReferenceV1,
        successor_lineage: ChangelogLineageV3,
    },
}

/// Classifies the control row at a V3 anchor's administration frontier and
/// verifies the original origin row it names by exact digest. Bounded: two
/// Audit rows. Grants no source authority.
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
        } => *original_origin,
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
        ChangelogHistoryStateV3::new(lineage, point, point, point).unwrap()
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
