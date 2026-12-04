//! Numerical Source scan work on the actual native engine, without publication.
use super::*;
use riffdb_storage_api::proto_codec::*;
use riffdb_types::{
    CanonicalRecord, CanonicalValue, ContractLineage, FieldId, ProjectionCheckpointOrdinal,
    ProjectionId, ProjectionIdentity, ProjectionPlanHash, ProjectionSourceLocatorV1,
};

// req: PRJ-004, STO-020, REC-001
#[test]
fn maintenance_source_decode_ignores_worker_pressure_and_outlives_the_engine() {
    let root = crate::test_path::ScopedDirectory::new("source-maintenance-decode-pressure");
    let store = crate::RedbStore::open(root.join("db.redb")).unwrap();
    // A canonical structural fixture is not a published/evaluated source.
    let row = structural_row();
    let encoded = encode_projection_source_row_v1(&row).unwrap();
    let budget = store.shared.database.source_working_budget().clone();
    let observed = budget.observation().unwrap();
    let remaining = riffdb_types::PROJECTION_SOURCE_WORKING_MEMORY_BYTES
        - observed.fixed_owner_bytes
        - observed.owned_bytes
        - observed.reserved_bytes;
    let pressure = budget.reserve(remaining).unwrap();
    let saturated = budget.observation().unwrap();
    assert!(
        decode_projection_source_row_structural_admitted_v1(encoded.as_bytes(), &budget).is_err()
    );
    let decoded = decode(
        &store.shared,
        encoded.as_bytes(),
        inspect_projection_source_row_caller_decode_v1,
        decode_projection_source_row_with_caller_scratch_v1,
    )
    .unwrap();
    assert_eq!(decoded.value(), &row);
    assert_eq!(budget.observation().unwrap(), saturated);
    let weak = std::sync::Arc::downgrade(&store.shared);
    drop(store);
    assert!(weak.upgrade().is_none());
    assert_eq!(decoded.value(), &row);
    drop(decoded);
    drop(pressure);
}

// req: PRJ-004, STO-020, REC-001
#[test]
fn maintenance_raw_source_owner_keeps_copied_bytes_after_engine_drop() {
    let root = crate::test_path::ScopedDirectory::new("source-maintenance-raw-owner");
    let store = crate::RedbStore::open(root.join("db.redb")).unwrap();
    let row = structural_row();
    let encoded = encode_projection_source_row_v1(&row).unwrap();
    let raw =
        RawStructuralRowV1::source(&store.shared, 37, 0, b"structural-key", encoded.as_bytes())
            .unwrap();
    assert!(raw.source);
    let weak = std::sync::Arc::downgrade(&store.shared);
    drop(store);
    assert!(weak.upgrade().is_none());
    assert_eq!(
        raw.parts(),
        (37, 0, b"structural-key".as_slice(), encoded.as_bytes())
    );
    assert_eq!(
        raw.into_existing_parts().err().unwrap().kind(),
        StorageErrorKind::InvariantViolation,
        "a Source copy never leaves through the audit path"
    );
}

fn structural_row() -> riffdb_storage_api::ProjectionSourceRowV1 {
    riffdb_storage_api::ProjectionSourceRowV1::from_stored_parts(
        ProjectionIdentity::new(
            ContractLineage::new("maintenance_structural").unwrap(),
            ProjectionId::first(),
            ProjectionPlanHash::from_bytes([7; 32]),
        ),
        ProjectionSourceLocatorV1::new(
            DatabaseId::from_unix_milliseconds_and_random(42, [7; 10]).unwrap(),
            1,
            ProjectionCheckpointOrdinal::new(1).unwrap(),
        )
        .unwrap(),
        vec![CanonicalValue::U64(7)],
        CanonicalRecord::new(vec![(FieldId::first(), CanonicalValue::U64(1))]).unwrap(),
        CommitSequence::first(),
    )
    .unwrap()
}

static REFUSAL_MAPPER_CALLED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
fn refusal_mapper(
    _: &[u8],
    _: &mut Vec<u8>,
) -> Result<
    riffdb_storage_api::EncodedPageItem<riffdb_storage_api::ProjectionSourceRowV1>,
    ProjectionSourceRecordDecodeErrorV1,
> {
    REFUSAL_MAPPER_CALLED.store(true, std::sync::atomic::Ordering::SeqCst);
    Err(ProjectionSourceRecordDecodeErrorV1::AdmissionUnavailable)
}
// req: PRJ-004, STO-020, REC-001
#[test]
fn maintenance_source_decode_mapper_refusal_is_unavailable_and_leaves_source_budget() {
    let root = crate::test_path::ScopedDirectory::new("source-maintenance-mapper-refusal");
    let store = crate::RedbStore::open(root.join("db.redb")).unwrap();
    let row = structural_row();
    let encoded = encode_projection_source_row_v1(&row).unwrap();
    let source_before = store
        .shared
        .database
        .source_working_budget()
        .observation()
        .unwrap();
    REFUSAL_MAPPER_CALLED.store(false, std::sync::atomic::Ordering::SeqCst);
    let error = decode(
        &store.shared,
        encoded.as_bytes(),
        inspect_projection_source_row_caller_decode_v1,
        refusal_mapper,
    )
    .err()
    .unwrap();
    assert_eq!(error.kind(), StorageErrorKind::Unavailable);
    assert!(REFUSAL_MAPPER_CALLED.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(
        store
            .shared
            .database
            .source_working_budget()
            .observation()
            .unwrap(),
        source_before
    );
}
