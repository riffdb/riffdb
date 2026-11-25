//! Test-only receipts under the closed `PrimaryFence` attribution for the
//! retained-chain validators (WP-996). Absent from default builds; call only on
//! a stopped store, of either catalog, at a later incarnation than its first,
//! with no journal sidecar.
//!
//! Every plant is a refusal case except `None`, and each is one complete
//! receipt at the tail of the store's current lineage, so the retained chain
//! stays exact. A genuine fence is written only by the closed fence
//! transaction; its acceptance is proven by the fence tests on genuine stores.
use std::path::Path;

use redb::{Database, ReadableDatabase};
use riffdb_storage_api::{
    AuditPrincipalV1, AuthoritativeMutationV3 as Mutation, AuthoritativeNamespaceV1 as N,
    AuthoritativeStateCatalogV3, AuthoritativeTransactionBindingV3, AuthoritativeTransactionV3,
    ChangelogAttributionV3, ChangelogHistoryPointV3, ChangelogHistoryStateV3, ChangelogLineageV3,
    ChangelogTransactionSequence, StorageError, StorageErrorKind,
    StoredAdministrationAuditRecordV1, StoredPrimaryFenceAdministrationV1,
    StoredServiceAuditRecordV1, StoredServiceAuditRequestIndexV1, proto_codec::*,
};
use riffdb_types::{
    ActorId, ActorKind, AdministrationSequence, CapabilityId, DualFrontier,
    ReplicationFenceOperationId, ReplicationFollowerAuditTargetV1, ReplicationSourceHoldIdV1,
    RequestId, ServiceAuditLinkV1, ServiceAuditPhaseV1, ServiceAuditTargetsV1,
    ServiceIngressKindV1, ServiceOperationV1, Timestamp,
};

use crate::error::{codec_error, database_error, storage_error, transaction_error};
use crate::promotion_retirement_fixtures::{commit_receipt, commit_rows};

/// Which receipt the fixture commits under the `PrimaryFence` attribution,
/// after one ordinary denied service audit.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PrimaryFenceAttributionPlantFixture {
    /// Only the ordinary service audit: the store is valid.
    None,
    /// A second ordinary service audit row and its request index committed
    /// under the closed fence attribution, with no fence record.
    ServiceAuditUnderFenceAttribution,
    /// The exact canonical mutations of an earlier incarnation's fence record,
    /// rebound into this incarnation's chain. No writer does this: a fence is
    /// committed only in its own lineage, by its own canonical receipt.
    EarlierIncarnationFenceRebound,
    /// That rebound fence's mutations plus one more: an identity replacement of
    /// the ordinary service audit row, so no row changes value.
    FenceWithExtraMutation,
}

fn invalid() -> StorageError {
    storage_error(StorageErrorKind::InvariantViolation)
}

/// Commits one ordinary service audit, then the chosen receipt under the
/// `PrimaryFence` attribution.
#[doc(hidden)]
pub fn plant_primary_fence_attribution_fixture(
    path: &Path,
    plant: PrimaryFenceAttributionPlantFixture,
) -> Result<(), StorageError> {
    for journal in [
        crate::journal::journal_path(path),
        crate::journal::checkpoint_journal_path(path),
        crate::journal::spare_journal_path(path),
    ] {
        if journal.try_exists().map_err(|_| invalid())? {
            return Err(invalid());
        }
    }
    let database = Database::open(path).map_err(database_error)?;
    let history = {
        let read = database.begin_read().map_err(transaction_error)?;
        crate::changelog_v3_roots::validate_retained_history(&read)?.ok_or_else(invalid)?
    };
    // A valid receipt first, so the store has an ordinary Audit row whatever
    // its creation recipe wrote.
    let (audited, history) = commit_service_audit(
        &database,
        history,
        ChangelogAttributionV3::DirectApplicationOrServiceAuditGroup,
        0x31,
        true,
    )?;
    match plant {
        PrimaryFenceAttributionPlantFixture::None => {}
        PrimaryFenceAttributionPlantFixture::ServiceAuditUnderFenceAttribution => {
            commit_service_audit(
                &database,
                history,
                ChangelogAttributionV3::PrimaryFence,
                0x32,
                false,
            )?;
        }
        PrimaryFenceAttributionPlantFixture::EarlierIncarnationFenceRebound => {
            commit_rebound_fence(&database, history, None)?;
        }
        PrimaryFenceAttributionPlantFixture::FenceWithExtraMutation => {
            commit_rebound_fence(&database, history, Some(audited))?;
        }
    }
    Ok(())
}

/// One Audit row's key and stored bytes.
type AuditRow = (Vec<u8>, Vec<u8>);

/// One denied service audit and its request index at the next administration
/// sequence, as one receipt under `attribution`. Returns the audit row.
fn commit_service_audit(
    database: &Database,
    history: ChangelogHistoryStateV3,
    attribution: ChangelogAttributionV3,
    seed: u8,
    checked: bool,
) -> Result<(AuditRow, ChangelogHistoryStateV3), StorageError> {
    let head = history.tail().frontier();
    let sequence = head
        .administration()
        .map_or(Some(AdministrationSequence::first()), |head| {
            head.checked_next()
        })
        .ok_or_else(invalid)?;
    let request = RequestId::from_unix_milliseconds_and_random(1_700_000_000_000, [seed; 10])
        .map_err(|_| invalid())?;
    let row = StoredServiceAuditRecordV1::from_stored_parts(
        sequence,
        request,
        Timestamp::new(1_700_000_000, 0).map_err(|_| invalid())?,
        ServiceOperationV1::GetHealth,
        ServiceAuditPhaseV1::Denied,
        Some(principal()?),
        ServiceIngressKindV1::Grpc,
        ServiceAuditTargetsV1::new(Vec::new()).map_err(|_| invalid())?,
        None,
        ServiceAuditLinkV1::None,
    )
    .map_err(|_| invalid())?;
    // The store's own audit encoding for this record.
    let audit = (
        crate::keys::encode_audit_key(sequence).to_vec(),
        crate::codec::encode_administration_audit_record_v1(
            &StoredAdministrationAuditRecordV1::Service(row),
        )?
        .as_bytes()
        .to_vec(),
    );
    let puts = [
        (N::Audit, audit.0.clone(), audit.1.clone()),
        (
            N::AuditByRequest,
            crate::keys::encode_audit_by_request_key(request, sequence).to_vec(),
            encode_service_audit_request_index_v1(StoredServiceAuditRequestIndexV1::new(
                request, sequence,
            ))
            .map_err(codec_error)?
            .as_bytes()
            .to_vec(),
        ),
    ];
    let history = commit_rows(
        database,
        history,
        attribution,
        &puts,
        DualFrontier::new(head.application(), Some(sequence)),
        checked,
    )?;
    Ok((audit, history))
}

/// The canonical receipt of a fence of this database's previous incarnation
/// at the next administration sequence, rebound to this chain's tail, with
/// `extra`'s identity replacement added when given.
fn commit_rebound_fence(
    database: &Database,
    history: ChangelogHistoryStateV3,
    extra: Option<AuditRow>,
) -> Result<(), StorageError> {
    let store = history.lineage();
    let head = history.tail().frontier();
    let head_admin = head.administration().ok_or_else(invalid)?;
    let earlier = ChangelogLineageV3::new_with_catalog(
        store.database_id(),
        store
            .history_incarnation()
            .checked_sub(1)
            .filter(|incarnation| *incarnation > 0)
            .ok_or_else(invalid)?,
        store.leadership_epoch(),
        store.catalog_digest(),
    )
    .map_err(|_| invalid())?;
    let target = ReplicationFollowerAuditTargetV1::new(
        earlier.database_id(),
        earlier.history_incarnation(),
        earlier.leadership_epoch(),
        ReplicationSourceHoldIdV1::new([0x62; 16]).ok_or_else(invalid)?,
    )
    .ok_or_else(invalid)?;
    let observed = ChangelogHistoryPointV3::new(
        ChangelogTransactionSequence::new(9).ok_or_else(invalid)?,
        [0x09; 32],
        DualFrontier::new(head.application(), Some(head_admin)),
    );
    let parts = (
        head_admin.checked_next().ok_or_else(invalid)?,
        Timestamp::new(1234, 0).map_err(|_| invalid())?,
        ReplicationFenceOperationId::from_bytes(uuid(0x61)).map_err(|_| invalid())?,
        RequestId::from_bytes(uuid(0x63)).map_err(|_| invalid())?,
        principal()?,
        ChangelogTransactionSequence::new(4).ok_or_else(invalid)?,
    );
    let record = if earlier.catalog_digest() == AuthoritativeStateCatalogV3.digest() {
        StoredPrimaryFenceAdministrationV1::new_catalog_bound(
            earlier, parts.0, parts.1, parts.2, parts.3, parts.4, None, target, parts.5, observed,
        )
    } else {
        StoredPrimaryFenceAdministrationV1::new(
            parts.0, parts.1, parts.2, parts.3, parts.4, None, target, parts.5, observed,
        )
    }
    .map_err(|_| invalid())?;
    let canonical = crate::primary_fence_write::canonical_receipt(&record)?;
    let mut mutations = canonical.mutations().to_vec();
    if let Some((key, value)) = extra {
        mutations.push(Mutation::replace(N::Audit, &key, &value, &value).map_err(|_| invalid())?);
        mutations.sort_by(|a, b| (a.namespace(), a.key()).cmp(&(b.namespace(), b.key())));
    }
    let tail = history.tail();
    // Rebound into this chain, which every writer's own validation refuses, so
    // never checked.
    let receipt = AuthoritativeTransactionV3::new_for_catalog(
        AuthoritativeTransactionBindingV3 {
            database_id: store.database_id(),
            history_incarnation: store.history_incarnation(),
            predecessor: Some(tail.sequence()),
            sequence: tail.sequence().checked_next().ok_or_else(invalid)?,
            predecessor_frontier: tail.frontier(),
            covered_frontier: canonical.binding().covered_frontier,
            prior_history_hash: tail.history_hash(),
        },
        ChangelogAttributionV3::PrimaryFence,
        mutations,
        store.catalog_digest(),
    )
    .map_err(|_| invalid())?;
    commit_receipt(database, history, &receipt, false)?;
    Ok(())
}

fn uuid(last: u8) -> [u8; 16] {
    [
        0x01, 0x9b, 0xf6, 0xaa, 0xa6, 0x40, 0x7d, 0xe6, 0x89, 0xc9, 0x8a, 0x7f, 0x70, 0xbb, 0xbd,
        last,
    ]
}

fn principal() -> Result<AuditPrincipalV1, StorageError> {
    Ok(AuditPrincipalV1::new(
        ActorId::new("fence-attribution-fixture").map_err(|_| invalid())?,
        ActorKind::Human,
        CapabilityId::from_bytes(uuid(0x64)).map_err(|_| invalid())?,
        std::num::NonZeroU64::MIN,
    ))
}
