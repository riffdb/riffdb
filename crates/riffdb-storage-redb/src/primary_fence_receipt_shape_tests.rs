//! The retained walk's closed `PrimaryFence` receipt shape (WP-996): on
//! canonical receipts without a store, and on planted stores through both the
//! complete walk and the paged walk the background scrub drives.
use super::state::validate_retained_fence_receipt;
use super::*;
use riffdb_storage_api::{
    AuthoritativeStateCatalogV3, ChangelogHistoryPointV3, ChangelogLineageV3,
    ChangelogTransactionSequence,
};
use riffdb_types::{
    ActorId, ActorKind, AdministrationSequence, CapabilityId, DatabaseId, DualFrontier,
    LeadershipEpochV1, ReplicationFenceOperationId, ReplicationFollowerAuditTargetV1,
    ReplicationSourceHoldIdV1, RequestId,
};

fn database() -> DatabaseId {
    DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [7; 10]).unwrap()
}

fn lineage(incarnation: u64, epoch: u64) -> ChangelogLineageV3 {
    ChangelogLineageV3::new_with_catalog(
        database(),
        incarnation,
        LeadershipEpochV1::new(epoch).unwrap(),
        AuthoritativeStateCatalogV3.digest(),
    )
    .unwrap()
}

fn point(sequence: u64, administration: u64) -> ChangelogHistoryPointV3 {
    ChangelogHistoryPointV3::new(
        ChangelogTransactionSequence::new(sequence).unwrap(),
        [sequence as u8; 32],
        DualFrontier::new(None, AdministrationSequence::new(administration)),
    )
}

/// A retained chain of `lineage` whose tail is just past the fence.
fn chain(lineage: ChangelogLineageV3) -> ChangelogHistoryStateV3 {
    let tail = point(21, 8);
    ChangelogHistoryStateV3::new_unstepped_for_test(lineage, tail, tail, tail).unwrap()
}

/// The fence of a primary of `lineage`, observed at sequence 20.
fn fence(lineage: ChangelogLineageV3) -> StoredPrimaryFenceAdministrationV1 {
    StoredPrimaryFenceAdministrationV1::new_catalog_bound(
        lineage,
        AdministrationSequence::new(8).unwrap(),
        Timestamp::new(1234, 0).unwrap(),
        ReplicationFenceOperationId::from_bytes([
            0x01, 0x9b, 0xf6, 0xaa, 0xa6, 0x40, 0x7d, 0xe6, 0x89, 0xc9, 0x8a, 0x7f, 0x70, 0xbb,
            0xbd, 0x51,
        ])
        .unwrap(),
        RequestId::from_unix_milliseconds_and_random(1234, [0x54; 10]).unwrap(),
        AuditPrincipalV1::new(
            ActorId::new("operator").unwrap(),
            ActorKind::Human,
            CapabilityId::from_unix_milliseconds_and_random(1234, [0x53; 10]).unwrap(),
            std::num::NonZeroU64::MIN,
        ),
        None,
        ReplicationFollowerAuditTargetV1::new(
            lineage.database_id(),
            lineage.history_incarnation(),
            lineage.leadership_epoch(),
            ReplicationSourceHoldIdV1::new([0x52; 16]).unwrap(),
        )
        .unwrap(),
        ChangelogTransactionSequence::new(4).unwrap(),
        point(20, 7),
    )
    .unwrap()
}

/// `receipt`'s binding with `mutations` in place of its own.
fn with_mutations(
    receipt: &AuthoritativeTransactionV3,
    incarnation: u64,
    mut mutations: Vec<AuthoritativeMutationV3>,
) -> AuthoritativeTransactionV3 {
    mutations.sort_by(|a, b| (a.namespace(), a.key()).cmp(&(b.namespace(), b.key())));
    AuthoritativeTransactionV3::new_for_catalog(
        AuthoritativeTransactionBindingV3 {
            history_incarnation: incarnation,
            ..receipt.binding()
        },
        ChangelogAttributionV3::PrimaryFence,
        mutations,
        AuthoritativeStateCatalogV3.digest(),
    )
    .unwrap()
}

fn refused(receipt: &AuthoritativeTransactionV3, chain: ChangelogHistoryStateV3) -> bool {
    validate_retained_fence_receipt(receipt, chain)
        .is_err_and(|error| error.kind() == StorageErrorKind::CorruptData)
}

// req: REP-005
#[test]
fn a_fence_receipt_is_its_records_canonical_receipt_of_the_chains_lineage() {
    let fenced = lineage(3, 2);
    let record = fence(fenced);
    let receipt = canonical_receipt(&record).unwrap();
    validate_retained_fence_receipt(&receipt, chain(fenced)).expect("the fence's own lineage");
    // ADR-0397 decision 4: every lineage change re-anchors the chain, so a
    // fence of an earlier epoch of the same incarnation is never retained.
    assert!(
        refused(&receipt, chain(lineage(3, 3))),
        "a fence of an earlier epoch"
    );
    assert!(
        refused(&receipt, chain(lineage(3, 1))),
        "a fence of a future epoch"
    );
    assert!(
        refused(
            &with_mutations(&receipt, 4, receipt.mutations().to_vec()),
            chain(lineage(4, 3))
        ),
        "an earlier incarnation's fence rebound into this chain"
    );
}

// req: REP-005
#[test]
fn any_other_mutation_under_the_fence_attribution_is_refused() {
    let fenced = lineage(3, 2);
    let record = fence(fenced);
    let receipt = canonical_receipt(&record).unwrap();
    let [audit, allocator] = receipt.mutations() else {
        panic!("the canonical fence receipt is one Audit put and the allocator advance");
    };
    let audit_namespace = riffdb_storage_api::AuthoritativeNamespaceV3::from(N::Audit);
    assert_eq!(audit.namespace(), audit_namespace);
    let other_key = crate::keys::encode_audit_key(AdministrationSequence::new(3).unwrap());
    let extra =
        AuthoritativeMutationV3::replace(N::Audit, &other_key, b"unchanged", b"unchanged").unwrap();
    let skipped = AdministrationSequenceAllocator::next(AdministrationSequence::new(10).unwrap());
    let skipped = AuthoritativeMutationV3::replace(
        N::NextAdministrationSequence,
        crate::layout::META_ADMINISTRATION_SEQUENCE.as_bytes(),
        encode_administration_sequence_allocator_v1(AdministrationSequenceAllocator::next(
            record.administration_sequence(),
        ))
        .unwrap()
        .as_bytes(),
        encode_administration_sequence_allocator_v1(skipped)
            .unwrap()
            .as_bytes(),
    )
    .unwrap();
    let service = AuthoritativeMutationV3::put(
        N::Audit,
        audit.key(),
        None,
        &crate::test_audit::canonical_denied_service_audit(record.administration_sequence()),
    )
    .unwrap();
    for (label, mutations) in [
        (
            "one more mutation",
            vec![audit.clone(), allocator.clone(), extra.clone()],
        ),
        ("no allocator advance", vec![audit.clone()]),
        ("another allocator advance", vec![audit.clone(), skipped]),
        (
            "an ordinary service audit in place of the fence",
            vec![service, allocator.clone()],
        ),
        ("no fence record", vec![allocator.clone(), extra]),
    ] {
        assert!(
            refused(&with_mutations(&receipt, 3, mutations), chain(fenced)),
            "{label}"
        );
    }
    let other = AuthoritativeTransactionV3::new_for_catalog(
        receipt.binding(),
        ChangelogAttributionV3::DirectApplicationOrServiceAuditGroup,
        receipt.mutations().to_vec(),
        AuthoritativeStateCatalogV3.digest(),
    )
    .unwrap();
    assert!(refused(&other, chain(fenced)), "another attribution");
}

/// The complete walk and the paged walk the background scrub drives, over
/// pinned reads of `path`. The paged walk runs in both of its forms: over a
/// checkpoint root, and over a composite view of that root (the source pin a
/// live Standard store captures); the two must decide alike.
#[cfg(feature = "test-fixtures")]
fn walks(path: &std::path::Path) -> (Result<bool, StorageErrorKind>, Result<(), StorageErrorKind>) {
    use crate::source_validation_pin::ValidationSource;
    use redb::ReadableDatabase;
    use riffdb_storage_api::EvidencePageLimit;
    let database = redb::Database::open(path).unwrap();
    let complete =
        crate::changelog_v3_roots::validate_retained_history(&database.begin_read().unwrap())
            .map(|history| history.is_some());
    let root = || {
        crate::checkpoint_root::CheckpointRootOwner::new(
            crate::checkpoint_root::CheckpointRoot::new(database.begin_read().unwrap(), 0).unwrap(),
        )
    };
    let paged = |source: ValidationSource| {
        let mut walk =
            crate::changelog_v3_retained_validation::RetainedHistoryValidation::new_source(source)
                .unwrap()
                .unwrap();
        loop {
            match walk.advance(EvidencePageLimit::new(1).unwrap()) {
                Ok(true) => break Ok(()),
                Ok(false) => {}
                Err(error) => break Err(error.kind()),
            }
        }
    };
    let checkpoint = paged(ValidationSource::Checkpoint(root()));
    let view = riffdb_types::OwnedCapacitySharedV1::new(
        crate::composite_view::RedbCompositeViewBuilder::from_root(root(), [0; 32])
            .unwrap()
            .freeze(),
    );
    let composite = paged(ValidationSource::Composite(view));
    assert_eq!(checkpoint, composite, "the paged walk's two forms agree");
    (complete.map_err(|error| error.kind()), composite)
}

/// A genuine store of the catalog V3 source recipe at a later incarnation.
#[cfg(feature = "test-fixtures")]
fn stamped_store(path: &std::path::Path) {
    let mut store = crate::RedbStore::open(path).unwrap();
    assert!(matches!(
        crate::initialize_projection_source_database_fixture(&mut store, database()).unwrap(),
        riffdb_storage_api::DatabaseInitializationResult::Installed(_)
    ));
    drop(store);
    crate::stamp_history_incarnation(
        path,
        3,
        riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10]).unwrap(),
    )
    .unwrap();
}

/// The paged walk applies the same closed attribution-36 shape as the
/// complete walk, so the background scrub refuses PRT-001's planted service
/// audit under the retirement attribution too.
#[cfg(feature = "test-fixtures")]
// req: PRT-001
#[test]
fn the_paged_walk_refuses_a_service_audit_under_the_retirement_attribution() {
    use crate::PromotionRetirementPlantFixture as Plant;
    for (plant, expected) in [
        (Plant::None, (Ok(true), Ok(()))),
        (
            Plant::ServiceAuditUnderRetirementAttribution,
            (
                Err(StorageErrorKind::CorruptData),
                Err(StorageErrorKind::CorruptData),
            ),
        ),
    ] {
        let scope = crate::test_path::ScopedDirectory::new("retirement-attribution-walks");
        let path = scope.join("db.redb");
        stamped_store(&path);
        crate::plant_promotion_retirement_fixture(&path, plant).unwrap();
        assert_eq!(walks(&path), expected, "{plant:?}");
    }
}

/// Both retained walks over the fixture's genuine store, created by the
/// catalog V3 source recipe and stamped to a later incarnation.
#[cfg(feature = "test-fixtures")]
// req: REP-005
#[test]
fn both_retained_walks_meet_and_refuse_each_planted_fence_attribution_receipt() {
    use crate::PrimaryFenceAttributionPlantFixture as Plant;
    for plant in [
        Plant::None,
        Plant::ServiceAuditUnderFenceAttribution,
        Plant::EarlierIncarnationFenceRebound,
        Plant::FenceWithExtraMutation,
    ] {
        let scope = crate::test_path::ScopedDirectory::new("primary-fence-attribution-walks");
        let path = scope.join("db.redb");
        stamped_store(&path);
        crate::plant_primary_fence_attribution_fixture(&path, plant).unwrap();
        let expected = if plant == Plant::None {
            (Ok(true), Ok(()))
        } else {
            (
                Err(StorageErrorKind::CorruptData),
                Err(StorageErrorKind::CorruptData),
            )
        };
        assert_eq!(walks(&path), expected, "{plant:?}");
    }
}

/// The shared retained-chain walker alone, without the audit census: the walk
/// the fence transaction runs over its predecessor chain.
#[cfg(feature = "test-fixtures")]
fn walker_only(path: &std::path::Path) -> Result<(), StorageErrorKind> {
    use redb::ReadableDatabase;
    let database = redb::Database::open(path).unwrap();
    let read = database.begin_read().unwrap();
    let history = crate::changelog_v3_roots::read_checkpoint_roots(&read)
        .unwrap()
        .unwrap();
    let receipts = read
        .open_table(crate::changelog_v3_activation::HISTORY)
        .unwrap();
    let holds = read
        .open_table(crate::changelog_v3_activation::SOURCE_HOLDS)
        .unwrap();
    crate::changelog_v3_roots::validate_retained_rows(history, &receipts, &holds)
        .map_err(|error| error.kind())
}

/// ADR-0397's plants, each one fence receipt at the tail of a genuine store,
/// are refused by the shared walker alone, by the complete walk and by the
/// paged walk in both of its forms; the genuine stores pass all of them.
#[cfg(feature = "test-fixtures")]
// req: REP-005
#[test]
fn every_retained_walk_refuses_a_second_or_foreign_lineage_fence() {
    use crate::PrimaryFenceLineagePlantFixture as Plant;
    let mut outcomes = Vec::new();
    for (promoted, plant) in [
        (false, Plant::None),
        (true, Plant::None),
        (false, Plant::SecondOwnLineageFence),
        (true, Plant::EarlierEpochFence),
        (true, Plant::EarlierIncarnationFence),
    ] {
        let scope = crate::test_path::ScopedDirectory::new("primary-fence-lineage-walks");
        let path = if promoted {
            let directory = scope.join("promoted");
            std::fs::create_dir_all(&directory).unwrap();
            crate::promoted_source_fixture(&directory).unwrap()
        } else {
            let path = scope.join("db.redb");
            crate::fenced_former_primary_fixture(&path).unwrap();
            path
        };
        crate::plant_primary_fence_lineage_fixture(&path, plant).unwrap();
        let expected = if plant == Plant::None {
            (Ok(true), Ok(()))
        } else {
            (
                Err(StorageErrorKind::CorruptData),
                Err(StorageErrorKind::CorruptData),
            )
        };
        let walker = walker_only(&path);
        let walked = walks(&path);
        let matched = walked == expected
            && walker
                == if plant == Plant::None {
                    Ok(())
                } else {
                    Err(StorageErrorKind::CorruptData)
                };
        outcomes.push((plant, matched, walker, walked));
    }
    assert!(
        outcomes.iter().all(|(_, matched, _, _)| *matched),
        "(plant, as expected, walker, (complete, paged)): {outcomes:#?}"
    );
}
