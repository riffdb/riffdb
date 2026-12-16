//! Exact engine-owned fixed evidence for an already validated native control head.
//! Only the enclosing actual Fresh/cut/cold owner may prepare or install it.
use std::sync::{OnceLock, RwLock};

use crate::engine_owner::EngineOwner;
use riffdb_storage_api::{
    ChangelogHistoryPointV3, ChangelogHistoryStateV3, ChangelogLineageV3,
    NativeCatalogOriginReferenceV1, StorageError, StorageErrorKind,
};
use riffdb_types::{AdministrationSequence, ProjectionSourceWorkReservationV1};
use sha2::{Digest, Sha256};

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum ControlRoleV1 {
    /// The anchor names the catalog-origin fact itself (FreshV3).
    CatalogOrigin,
    /// The anchor names a restore inheritance fact, which references the
    /// original catalog-origin fact (ADR-0326 decisions 10, 11 and 14).
    SourceInheritance,
}
impl ControlRoleV1 {
    // Complete canonical envelope maxima (ADR-0326 decision 2).
    pub(super) const fn maximum(self) -> usize {
        match self {
            Self::CatalogOrigin => 2048,
            Self::SourceInheritance => 16 * 1024,
        }
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) struct LineageStampsV1 {
    catalog: [u8; 32],
    incarnation: [u8; 32],
    leadership: [u8; 32],
}
impl LineageStampsV1 {
    // The enclosing owner supplies exact checked postimages. These hashes never
    // stand in for the full cold/offline canonical and lineage validation.
    pub(super) fn from_checked_postimages(
        catalog: &[u8],
        incarnation: &[u8],
        leadership: &[u8],
    ) -> Result<Self, StorageError> {
        if [catalog, incarnation, leadership]
            .iter()
            .any(|bytes| bytes.is_empty() || bytes.len() > 512)
        {
            return Err(corrupt());
        }
        Ok(Self {
            catalog: digest(catalog),
            incarnation: digest(incarnation),
            leadership: digest(leadership),
        })
    }
    // Fixed digests come only from the closed same-pin four-visit observer.
    pub(super) fn from_observed_digests(
        catalog: [u8; 32],
        incarnation: [u8; 32],
        leadership: [u8; 32],
    ) -> Self {
        Self {
            catalog,
            incarnation,
            leadership,
        }
    }
}

#[derive(Clone, Copy)]
struct ControlHeadV1 {
    /// The catalog fact that minted the current incarnation.
    administration: AdministrationSequence,
    /// The row the current anchor's administration frontier names: the head
    /// fact itself, or for a promotion anchor its success row, which sits
    /// above the head (ADR-0395 decision 3).
    anchor_control: AdministrationSequence,
    key: [u8; 9],
    role: ControlRoleV1,
    canonical_artifact: [u8; 32],
}
#[derive(Clone, Copy)]
struct OriginContextV1 {
    lineage: ChangelogLineageV3,
    original_origin: NativeCatalogOriginReferenceV1,
    original_publication_point: ChangelogHistoryPointV3,
    predecessor_cut: Option<ChangelogHistoryStateV3>,
    stamps: LineageStampsV1,
    head: ControlHeadV1,
}
struct AdmittedOriginContextV1 {
    value: OriginContextV1,
    /// Current valid leadership epoch and its canonical postimage digest,
    /// initialized from `value` and monotonically advanced only by an
    /// authorized in-process `EpochStep` commit (`ADR-0403` / `ADR-0392`).
    leadership: RwLock<(riffdb_types::LeadershipEpochV1, [u8; 32])>,
    // Fixed context bytes and accountant alias remain admitted until after data.
    _control: ProjectionSourceWorkReservationV1,
}

impl AdmittedOriginContextV1 {
    fn current_value(&self) -> Result<OriginContextV1, StorageError> {
        let mut value = self.value;
        let (epoch, leadership_digest) = *self
            .leadership
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if epoch != value.lineage.leadership_epoch() {
            value.lineage = ChangelogLineageV3::new_with_catalog(
                value.lineage.database_id(),
                value.lineage.history_incarnation(),
                epoch,
                value.lineage.catalog_digest(),
            )
            .map_err(|_| corrupt())?;
            value.stamps.leadership = leadership_digest;
        }
        Ok(value)
    }
}

/// Inline engine control; callers can check exact evidence but cannot assign it.
pub(crate) struct OriginContextCellV1(OnceLock<AdmittedOriginContextV1>);
impl OriginContextCellV1 {
    pub(crate) const fn new() -> Self {
        Self(OnceLock::new())
    }
    pub(crate) fn anchor_key(&self) -> Option<[u8; 9]> {
        self.0.get().map(|context| context.value.head.key)
    }
    /// Maximum complete envelope of the installed anchor control row.
    pub(crate) fn anchor_maximum(&self) -> Option<usize> {
        self.0
            .get()
            .map(|context| context.value.head.role.maximum())
    }

    pub(super) fn install<T>(
        &self,
        prepared: PreparedOriginContextV1<'_, T>,
    ) -> Result<(), StorageError> {
        if !std::ptr::eq(self, prepared.owner.native_origin_context()) {
            return Err(corrupt());
        }
        self.0.set(prepared.admitted).map_err(|_| corrupt())
    }

    /// Monotonically advances the installed leadership epoch and its canonical
    /// postimage stamp after an authorized in-process `EpochStep` commit
    /// (`ADR-0403` / `ADR-0392`). Never alters immutable catalog origin or
    /// incarnation evidence, and never downgrades.
    pub(crate) fn advance_leadership_epoch(
        &self,
        to_epoch: riffdb_types::LeadershipEpochV1,
        encoded_leadership: &[u8],
    ) -> Result<(), StorageError> {
        if encoded_leadership.is_empty() || encoded_leadership.len() > 512 {
            return Err(corrupt());
        }
        let decoded =
            *riffdb_storage_api::proto_codec::decode_leadership_epoch_v1(encoded_leadership)
                .map_err(|_| corrupt())?
                .value();
        if decoded != to_epoch {
            return Err(corrupt());
        }
        let next_digest = digest(encoded_leadership);
        let Some(context) = self.0.get() else {
            return Ok(());
        };
        let mut guard = context
            .leadership
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if to_epoch < guard.0 {
            return Err(corrupt());
        }
        if to_epoch == guard.0 {
            if guard.1 != next_digest {
                return Err(corrupt());
            }
            return Ok(());
        }
        *guard = (to_epoch, next_digest);
        Ok(())
    }

    /// Ordinary authoritative append performs only bounded fixed comparisons.
    /// Missing proof and any mismatch refuse; this does not reserve Source64.
    pub(crate) fn check_control_head(
        &self,
        key: &[u8],
        encoded: &[u8],
        catalog: &[u8],
        incarnation: &[u8],
        leadership: &[u8],
    ) -> Result<AdministrationSequence, StorageError> {
        let context = self.0.get().ok_or_else(corrupt)?;
        let maximum = context.value.head.role.maximum();
        // Preserve the existing borrowed size refusal before any content hash.
        if encoded.is_empty() || encoded.len() > maximum {
            return Err(corrupt());
        }
        let stamps = LineageStampsV1::from_checked_postimages(catalog, incarnation, leadership)?;
        self.check_control_head_observed(key, encoded.len(), digest(encoded), stamps)
            .map(|value| value.head.administration)
    }
    // Both byte-taking hot/cold callers and the bounded same-pin observer use
    // this one exact immutable control checker. It installs no context.
    fn check_control_head_observed(
        &self,
        key: &[u8],
        encoded_len: usize,
        artifact: [u8; 32],
        stamps: LineageStampsV1,
    ) -> Result<OriginContextV1, StorageError> {
        let context = self.0.get().ok_or_else(corrupt)?;
        let value = context.current_value()?;
        let maximum = value.head.role.maximum();
        // The origin head is the original fact itself; an inheritance head is
        // a later fact that references an earlier original origin.
        let origin_binding = match value.head.role {
            ControlRoleV1::CatalogOrigin => {
                value.original_origin.administration_sequence() == value.head.administration
                    && value.original_origin.digest().as_bytes() == &value.head.canonical_artifact
            }
            ControlRoleV1::SourceInheritance => {
                value.original_origin.administration_sequence() < value.head.administration
            }
        };
        if key != value.head.key
            || encoded_len == 0
            || encoded_len > maximum
            || artifact != value.head.canonical_artifact
            || stamps != value.stamps
            || value.lineage.catalog_digest()
                != riffdb_storage_api::AuthoritativeStateCatalogV3.digest()
            || !origin_binding
            || value.original_publication_point.frontier().administration()
                != Some(value.head.anchor_control)
            || value.head.anchor_control < value.head.administration
            // Only a Fresh V3 origin is read; a converted store's `V2ToV3`
            // predecessor cut belongs to a store this release refuses
            // (ADR-0399).
            || value.predecessor_cut.is_some()
        {
            return Err(corrupt());
        }
        Ok(value)
    }
    /// Checks a catalog fact retained below the installed head. The original
    /// origin must equal its referenced digest exactly; an earlier inheritance
    /// fact must decode canonically, sit below the head and name an earlier
    /// incarnation of this database with the same original origin. Neither
    /// grants authority; a store without an installed head refuses.
    pub(crate) fn check_historical_control(
        &self,
        key: &[u8],
        encoded: &[u8],
        budget: &riffdb_types::ProjectionSourceWorkingBudgetV1,
    ) -> Result<(), StorageError> {
        use riffdb_storage_api::proto_codec::decode_source_inheritance_admitted_v1;
        let context = self.0.get().ok_or_else(corrupt)?;
        let value = context.current_value()?;
        let sequence = crate::keys::decode_audit_key(key).map_err(|_| corrupt())?;
        if sequence >= value.head.administration || encoded.is_empty() {
            return Err(corrupt());
        }
        if sequence == value.original_origin.administration_sequence() {
            if encoded.len() > ControlRoleV1::CatalogOrigin.maximum()
                || &digest(encoded) != value.original_origin.digest().as_bytes()
            {
                return Err(corrupt());
            }
            return Ok(());
        }
        if encoded.len() > ControlRoleV1::SourceInheritance.maximum() {
            return Err(corrupt());
        }
        let decoded =
            decode_source_inheritance_admitted_v1(encoded, budget).map_err(
                |error| {
                    match error {
                riffdb_storage_api::ProjectionSourceRecordDecodeErrorV1::AdmissionUnavailable => {
                    unavailable()
                }
                riffdb_storage_api::ProjectionSourceRecordDecodeErrorV1::Codec(_) => corrupt(),
            }
                },
            )?;
        let parts = decoded.value().parts();
        if parts.administration_sequence != sequence
            || parts.original_origin != value.original_origin
            || parts.successor_lineage.database_id() != value.lineage.database_id()
            || parts.successor_lineage.history_incarnation() >= value.lineage.history_incarnation()
        {
            return Err(corrupt());
        }
        Ok(())
    }
    pub(super) fn checked_observed_origin(
        &self,
        key: &[u8],
        encoded_len: usize,
        artifact: [u8; 32],
        stamps: LineageStampsV1,
    ) -> Result<(NativeCatalogOriginReferenceV1, ChangelogLineageV3), StorageError> {
        let value = self.check_control_head_observed(key, encoded_len, artifact, stamps)?;
        Ok((value.original_origin, value.lineage))
    }
    #[cfg(any(test, feature = "projection-source-driver"))]
    pub(super) fn checked_origin_reference(
        &self,
        key: &[u8],
        encoded: &[u8],
        catalog: &[u8],
        incarnation: &[u8],
        leadership: &[u8],
    ) -> Result<NativeCatalogOriginReferenceV1, StorageError> {
        self.check_control_head(key, encoded, catalog, incarnation, leadership)?;
        self.0
            .get()
            .map(|context| context.value.original_origin)
            .ok_or_else(corrupt)
    }
}

/// Move-only preparation scoped by a borrow of the exact physical owner.
pub(super) struct PreparedOriginContextV1<'engine, T> {
    owner: &'engine EngineOwner<T>,
    admitted: AdmittedOriginContextV1,
}

// This constructor is private to the actual enclosing native source owner. It
// must only be called after full checked origin/control/receipt postimages.
pub(super) struct CheckedOriginPostimagesV1<'bytes> {
    pub(super) lineage: ChangelogLineageV3,
    pub(super) original_origin: NativeCatalogOriginReferenceV1,
    pub(super) anchor: ChangelogHistoryPointV3,
    pub(super) predecessor_cut: Option<ChangelogHistoryStateV3>,
    pub(super) stamps: LineageStampsV1,
    pub(super) administration: AdministrationSequence,
    /// The row the anchor's frontier names; equals `administration` except
    /// for a promotion anchor, whose success row follows its minting fact.
    pub(super) anchor_control: AdministrationSequence,
    pub(super) key: [u8; 9],
    pub(super) role: ControlRoleV1,
    pub(super) encoded: &'bytes [u8],
}
pub(super) fn prepare<'engine, T>(
    owner: &'engine EngineOwner<T>,
    postimages: CheckedOriginPostimagesV1<'_>,
) -> Result<PreparedOriginContextV1<'engine, T>, StorageError> {
    let CheckedOriginPostimagesV1 {
        lineage,
        original_origin,
        anchor,
        predecessor_cut,
        stamps,
        administration,
        anchor_control,
        key,
        role,
        encoded,
    } = postimages;
    let maximum = role.maximum();
    if encoded.is_empty()
        || encoded.len() > maximum
        || anchor.frontier().administration() != Some(anchor_control)
        || anchor_control < administration
    {
        return Err(corrupt());
    }
    let bytes =
        u64::try_from(std::mem::size_of::<AdmittedOriginContextV1>()).map_err(|_| unavailable())?;
    let control = owner
        .source_working_budget()
        .reserve(bytes)
        .map_err(|_| unavailable())?;
    let value = OriginContextV1 {
        lineage,
        original_origin,
        original_publication_point: anchor,
        predecessor_cut,
        stamps,
        head: ControlHeadV1 {
            administration,
            anchor_control,
            key,
            role,
            canonical_artifact: digest(encoded),
        },
    };
    Ok(PreparedOriginContextV1 {
        owner,
        admitted: AdmittedOriginContextV1 {
            value,
            leadership: RwLock::new((value.lineage.leadership_epoch(), value.stamps.leadership)),
            _control: control,
        },
    })
}
fn digest(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}
fn corrupt() -> StorageError {
    crate::error::storage_error(StorageErrorKind::CorruptData)
}
fn unavailable() -> StorageError {
    crate::error::storage_error(StorageErrorKind::Unavailable)
}

// Only the enclosing real native owner can call this after its durable commit.
pub(super) fn install_prepared<T>(
    prepared: PreparedOriginContextV1<'_, T>,
) -> Result<(), StorageError> {
    let cell = prepared.owner.native_origin_context();
    cell.install(prepared)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;

    #[test]
    // req: REP-002, REC-001, STO-012, PRJ-004
    fn concurrent_duplicate_origin_installation_never_replaces_evidence_or_leaks_admission() {
        let root = crate::test_path::ScopedDirectory::new("native-origin-once-schedule");
        let mut store = crate::RedbStore::open(root.join("database.redb")).unwrap();
        let database = riffdb_types::DatabaseId::from_unix_milliseconds_and_random(
            1_700_000_000_000,
            [0x74; 10],
        )
        .unwrap();
        store
            .initialize_projection_source_fixture(database)
            .unwrap();
        let owner = &store.shared.database;
        let cell = owner.native_origin_context();
        // Reuse only actual fully validated Fresh evidence from this exact
        // owner, never manufacture an origin or transferable writer proof.
        let original = cell.0.get().unwrap().value;
        let baseline = owner.source_working_budget().observation().unwrap();
        let prepare_again = || PreparedOriginContextV1 {
            owner,
            admitted: AdmittedOriginContextV1 {
                value: original,
                leadership: RwLock::new((
                    original.lineage.leadership_epoch(),
                    original.stamps.leadership,
                )),
                _control: owner
                    .source_working_budget()
                    .reserve(u64::try_from(std::mem::size_of::<AdmittedOriginContextV1>()).unwrap())
                    .unwrap(),
            },
        };
        let first = prepare_again();
        let second = prepare_again();
        let barrier = Barrier::new(3);
        std::thread::scope(|scope| {
            let barrier = &barrier;
            let a = scope.spawn(move || {
                barrier.wait();
                assert!(cell.install(first).is_err());
            });
            let b = scope.spawn(move || {
                barrier.wait();
                assert!(cell.install(second).is_err());
            });
            barrier.wait();
            assert_eq!(
                cell.0.get().unwrap().value.head.canonical_artifact,
                original.head.canonical_artifact
            );
            a.join().unwrap();
            b.join().unwrap();
        });
        assert_eq!(
            owner.source_working_budget().observation().unwrap(),
            baseline
        );
        let final_evidence = cell.0.get().unwrap().value;
        assert_eq!(final_evidence.lineage, original.lineage);
        assert_eq!(final_evidence.head.key, original.head.key);
        assert_eq!(
            final_evidence.head.canonical_artifact,
            original.head.canonical_artifact
        );
    }

    #[test]
    // req: REP-002, REC-001, PRJ-004
    fn advance_leadership_epoch_updates_stamps_monotonically_and_refuses_downgrade() {
        let root = crate::test_path::ScopedDirectory::new("native-origin-epoch-step");
        let mut store = crate::RedbStore::open(root.join("database.redb")).unwrap();
        let database = riffdb_types::DatabaseId::from_unix_milliseconds_and_random(
            1_700_000_000_000,
            [0x75; 10],
        )
        .unwrap();
        store
            .initialize_projection_source_fixture(database)
            .unwrap();
        let cell = store.shared.database.native_origin_context();
        let before = cell.0.get().unwrap().current_value().unwrap();
        let e1 = before.lineage.leadership_epoch();
        let e2 = riffdb_types::LeadershipEpochV1::new(e1.get() + 1).unwrap();
        let encoded_e2 = riffdb_storage_api::proto_codec::encode_leadership_epoch_v1(e2).unwrap();

        cell.advance_leadership_epoch(e2, encoded_e2.as_bytes())
            .unwrap();
        let after = cell.0.get().unwrap().current_value().unwrap();
        assert_eq!(after.lineage.leadership_epoch(), e2);
        assert_eq!(
            after.lineage.history_incarnation(),
            before.lineage.history_incarnation()
        );
        assert_eq!(after.original_origin, before.original_origin);
        assert_eq!(after.stamps.leadership, digest(encoded_e2.as_bytes()));

        // Same-epoch replay with identical bytes is idempotent.
        cell.advance_leadership_epoch(e2, encoded_e2.as_bytes())
            .unwrap();
        // Downgrade below current epoch fails closed.
        let encoded_e1 = riffdb_storage_api::proto_codec::encode_leadership_epoch_v1(e1).unwrap();
        assert_eq!(
            cell.advance_leadership_epoch(e1, encoded_e1.as_bytes())
                .unwrap_err()
                .kind(),
            StorageErrorKind::CorruptData
        );
        // Mismatched bytes for target epoch fail closed.
        assert_eq!(
            cell.advance_leadership_epoch(e2, encoded_e1.as_bytes())
                .unwrap_err()
                .kind(),
            StorageErrorKind::CorruptData
        );
    }
}
