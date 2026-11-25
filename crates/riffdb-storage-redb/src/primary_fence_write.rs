//! Closed primary-fence physical transaction; runtime integration remains gated.

use crate::error::{codec_error, storage_error};
use riffdb_storage_api::{
    AdministrationSequenceAllocator, AuditPrincipalV1, AuthoritativeMutationV3,
    AuthoritativeNamespaceV1 as N, AuthoritativeTransactionBindingV3, AuthoritativeTransactionV3,
    ChangelogAttributionV3, ChangelogHistoryStateV3, FollowerRegistrationPhaseV1,
    PrimaryFenceRequestV1, ReplicationPrimaryAdmissionV1, ReplicationSourceHoldV2, StorageError,
    StorageErrorKind, StoredPrimaryFenceAdministrationV1,
    proto_codec::{
        encode_administration_sequence_allocator_v1, encode_primary_fence_administration,
    },
};
use riffdb_types::{DualFrontier, Timestamp};

/// A checked recipe, not authorization, source proof, or a writer permit. The
/// coordinator must freshly authorize under its exclusive drained barrier. This
/// owner never accepts an arbitrary mutation plan and never grants an unfence.
pub(crate) struct PrimaryFencePlan {
    predecessor: ChangelogHistoryStateV3,
    before_admission: ReplicationPrimaryAdmissionV1,
    registration: ReplicationSourceHoldV2,
    before_administration: AdministrationSequenceAllocator,
    record: StoredPrimaryFenceAdministrationV1,
    admission: ReplicationPrimaryAdmissionV1,
    receipt: AuthoritativeTransactionV3,
    successor: ChangelogHistoryStateV3,
    next_administration: AdministrationSequenceAllocator,
}
impl std::fmt::Debug for PrimaryFencePlan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PrimaryFencePlan([REDACTED])")
    }
}
impl PrimaryFencePlan {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        history: ChangelogHistoryStateV3,
        admission: ReplicationPrimaryAdmissionV1,
        registration: ReplicationSourceHoldV2,
        request: PrimaryFenceRequestV1,
        principal: AuditPrincipalV1,
        timestamp: Timestamp,
        allocator: AdministrationSequenceAllocator,
    ) -> Result<Self, StorageError> {
        let lineage = history.lineage();
        let target = request.target();
        if !admission_governed(lineage)?
            || admission.lineage() != lineage
            || admission.fence().is_some()
            || registration.hold().lineage() != lineage
            || target.database_id() != lineage.database_id()
            || target.history_incarnation() != lineage.history_incarnation()
            || target.leadership_epoch() != lineage.leadership_epoch()
            || target.hold_id() != registration.hold().id()
            || request.generation() != registration.generation()
            || registration.phase() == FollowerRegistrationPhaseV1::Retired
            || !registration
                .registered_at()
                .precedes_or_equals(history.tail())
            || !registration
                .hold()
                .fence()
                .precedes_or_equals(history.tail())
            || registration.generation() > history.tail().sequence()
            || registration
                .degraded_at()
                .is_some_and(|p| !p.precedes_or_equals(history.tail()))
        {
            return Err(corrupt());
        }
        let allocated = allocator.allocate_one().map_err(|_| corrupt())?;
        // The record constructor checks exact administration succession, physical
        // headroom, and the unchanged application head. It cannot repair a root.
        let record = fence_record(
            lineage,
            allocated.assigned(),
            timestamp,
            request,
            principal,
            history.tail(),
        )?;
        let receipt = receipt::reconstruct(&record)?;
        let successor = history.advance(&receipt).map_err(|_| corrupt())?;
        Ok(Self {
            predecessor: history,
            before_admission: admission,
            registration,
            before_administration: allocator,
            admission: ReplicationPrimaryAdmissionV1::fenced(record.clone()),
            record,
            receipt,
            successor,
            next_administration: allocated.next(),
        })
    }
}
fn corrupt() -> StorageError {
    storage_error(StorageErrorKind::CorruptData)
}

/// The fence owner serves exactly the admission-governed catalogs. Each writes
/// its own record revision: catalog V2 revision 1, catalog V3 revision 2
/// (ADR-0325 decision 2, ADR-0384 decision 3); no caller selects one.
pub(crate) fn admission_governed(
    lineage: riffdb_storage_api::ChangelogLineageV3,
) -> Result<bool, StorageError> {
    let catalog = lineage.catalog_digest();
    Ok(
        catalog != riffdb_storage_api::AuthoritativeStateCatalogV1.digest()
            && crate::catalog_dispatch::requires_primary_admission(catalog)?,
    )
}

/// Both fence record revisions share one compact-type check for Audit scans.
pub(crate) fn is_fence_record_type(record_type: &str) -> bool {
    matches!(
        record_type,
        "riffdb.storage.v1.StoredPrimaryFenceAdministrationV1"
            | "riffdb.storage.v1.StoredPrimaryFenceAdministrationV2"
    )
}

/// Constructs the fence record bound to the source's exact lineage, catalog
/// included. The checked constructors refuse any other succession.
fn fence_record(
    lineage: riffdb_storage_api::ChangelogLineageV3,
    administration_sequence: riffdb_types::AdministrationSequence,
    timestamp: Timestamp,
    request: PrimaryFenceRequestV1,
    principal: AuditPrincipalV1,
    observed: riffdb_storage_api::ChangelogHistoryPointV3,
) -> Result<StoredPrimaryFenceAdministrationV1, StorageError> {
    let record =
        if lineage.catalog_digest() == riffdb_storage_api::AuthoritativeStateCatalogV3.digest() {
            StoredPrimaryFenceAdministrationV1::new_catalog_bound(
                lineage,
                administration_sequence,
                timestamp,
                request.operation_id(),
                request.request_id(),
                principal,
                None,
                request.target(),
                request.generation(),
                observed,
            )
        } else {
            StoredPrimaryFenceAdministrationV1::new(
                administration_sequence,
                timestamp,
                request.operation_id(),
                request.request_id(),
                principal,
                None,
                request.target(),
                request.generation(),
                observed,
            )
        }
        .map_err(|_| corrupt())?;
    if record.lineage() != lineage {
        return Err(corrupt());
    }
    Ok(record)
}

#[path = "primary_fence_transaction.rs"]
mod transaction;

#[path = "primary_fence_authority.rs"]
mod authority;
pub(crate) use authority::{PrimaryFenceAwaiting, PrimaryFenceCandidate, PrimaryFenceCompletion};

#[path = "primary_fence_owner.rs"]
mod owner;

#[path = "primary_fence_proof.rs"]
pub(crate) mod proof;

#[path = "primary_fence_receipt.rs"]
mod receipt;

/// The fence record's one canonical receipt: the only receipt any writer
/// commits under the closed `PrimaryFence` attribution (ADR-0260 decision 2).
#[cfg(any(test, feature = "test-fixtures"))]
pub(crate) fn canonical_receipt(
    record: &StoredPrimaryFenceAdministrationV1,
) -> Result<AuthoritativeTransactionV3, StorageError> {
    receipt::reconstruct(record)
}

#[path = "primary_fence_state.rs"]
pub(crate) mod state;

/// Fixture lowering only: production must own the coordinator barrier and policy.
#[cfg(test)]
pub(crate) fn commit_fixture_fence(
    database: &redb::Database,
    request: PrimaryFenceRequestV1,
    principal: AuditPrincipalV1,
    timestamp: Timestamp,
) -> Result<StoredPrimaryFenceAdministrationV1, StorageError> {
    let (awaiting, _) =
        authority::PrimaryFenceCandidate::begin(database, request, principal.clone())?
            .read_transaction_current()?;
    awaiting
        .stage(request, principal, timestamp)?
        .commit_for_test()
}

#[cfg(test)]
#[path = "primary_fence_write_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "primary_fence_receipt_shape_tests.rs"]
mod receipt_shape_tests;
