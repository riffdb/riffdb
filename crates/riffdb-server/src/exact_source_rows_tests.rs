//! Private provider conversion buffers need admission through their final drop.
// req: OQ-040, PRJ-004
use super::*;
use riffdb_types::exact_provider_budget_v1::{EXACT_PROVIDER_BUDGET_BYTES, ProviderBudget};

#[test]
fn source_rows_work_refuses_growth_before_copy_at_budget_saturation() {
    let budget = ProviderBudget::new();
    let mut work = SourceRowsWork::new(&budget).unwrap();
    let before = budget.observation().unwrap();
    let pressure = budget
        .reserve(
            EXACT_PROVIDER_BUDGET_BYTES
                - before.fixed_owner_bytes
                - before.reserved_bytes
                - before.owned_bytes,
        )
        .unwrap();
    let before = budget.observation().unwrap();
    let fields = CanonicalRecord::new(vec![(
        FieldId::first(),
        CanonicalValue::string("synthetic payload").unwrap(),
    )])
    .unwrap();
    assert!(matches!(
        work.reserve_row(&fields, 2, 3, 64),
        Err(RebuildFailure::Transient)
    ));
    assert_eq!(budget.observation().unwrap(), before);
    drop(work);
    drop(pressure);
    assert_eq!(budget.observation().unwrap().owned_bytes, 0);
    assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
}

#[test]
fn source_rows_work_native_bounds_cover_conversion_forests_and_outlive_data_drop() {
    let budget = ProviderBudget::new();
    let mut work = SourceRowsWork::new(&budget).unwrap();
    let fields = CanonicalRecord::new(vec![(
        FieldId::first(),
        CanonicalValue::string("x".repeat(262144)).unwrap(),
    )])
    .unwrap();
    work.reserve_row(&fields, 1024, 1024, 4096).unwrap();
    let values = fields.fields().iter().cloned().collect::<BTreeMap<_, _>>();
    let output = fields.clone();
    let reference_fields = (1..=1024)
        .map(|id| (FieldId::new(id).unwrap(), ExactReferenceCellV1::Null))
        .collect::<BTreeMap<_, _>>();
    // Test-only numerical census: admit its complete scratch before traversal.
    let capacity_test_budget_1 = riffdb_types::exact_provider_budget_v1::ProviderBudget::new();
    let mut capacity_test_work_1 = capacity_test_budget_1
        .reserve(riffdb_types::OWNED_CAPACITY_INSPECTION_SCRATCH_BYTES_V1)
        .unwrap();
    let report = riffdb_types::OwnedCapacityInspectionV1::preview_with(
        capacity_test_work_1.inspection_scope().unwrap(),
        |inspection| {
            inspection.visit(&values)?;
            inspection.visit(&output)?;
            inspection.visit(&reference_fields)
        },
    )
    .unwrap();
    assert!(report.unshared_bytes() < budget.observation().unwrap().reserved_bytes);
    drop(values);
    drop(output);
    drop(reference_fields);
    struct DropProbe(ProviderBudget);
    impl Drop for DropProbe {
        fn drop(&mut self) {
            assert!(self.0.observation().unwrap().reserved_bytes > 0);
        }
    }
    let guarded = work.guard(DropProbe(budget.clone()));
    drop(guarded);
    assert_eq!(budget.observation().unwrap().owned_bytes, 0);
    assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
}

// req: FTS-007
#[test]
fn source_rows_work_classifies_whole_budget_overflow_as_capacity_and_other_work_as_transient() {
    let budget = ProviderBudget::new();
    let generation = ProjectionGeneration::first();
    let fields = CanonicalRecord::new(vec![(
        FieldId::first(),
        CanonicalValue::string("x".repeat(65_536)).unwrap(),
    )])
    .unwrap();

    // Case 1: Other live provider work leaves only 8 MiB free. Growing our
    // work past 8 MiB fails transiently because our own work fits inside the
    // whole 1 GiB provider budget.
    let other_work = budget
        .reserve(EXACT_PROVIDER_BUDGET_BYTES - 8 * 1024 * 1024)
        .unwrap();
    let mut pressured = SourceRowsWork::new_for_generation(&budget, generation, false).unwrap();
    let mut saw_transient = false;
    for _ in 0..64 {
        match pressured.reserve_tokenized_row(&fields, 1, 2, 36) {
            Ok(()) => {}
            Err(RebuildFailure::Transient) => {
                saw_transient = true;
                break;
            }
            Err(other) => panic!("expected Transient under other-work pressure, got {other:?}"),
        }
    }
    assert!(saw_transient, "expected transient refusal under 8 MiB free");
    drop(pressured);
    drop(other_work);

    // Case 2: No other work is present, and our single partition's own rows
    // exceed the whole 1 GiB provider budget -> classified as `Capacity(gen)`.
    let mut over_budget = SourceRowsWork::new_for_generation(&budget, generation, false).unwrap();
    let mut saw_capacity = false;
    for _ in 0..4_000 {
        match over_budget.reserve_tokenized_row(&fields, 1, 2, 36) {
            Ok(()) => {}
            Err(RebuildFailure::Capacity(found_gen)) => {
                assert_eq!(found_gen, generation);
                saw_capacity = true;
                break;
            }
            Err(other) => panic!("expected Capacity on whole-budget overflow, got {other:?}"),
        }
    }
    assert!(
        saw_capacity,
        "expected whole-budget overflow to classify as Capacity"
    );
    drop(over_budget);

    // Case 3: Sole rebuild holding its own pinned snapshot (`owned_bytes`,
    // plus the daemon's permanent `CUSTODY_WORK_BYTES` reservation, <= 1 active
    // owner, no prior epoch) whose combined snapshot + row work exceeds 1 GiB
    // -> classified as `Capacity`.
    let custody = budget
        .reserve(crate::exact_provider_checkpoint_custody::CUSTODY_WORK_BYTES)
        .unwrap();
    let sole_snapshot = budget.reserve(400 * 1024 * 1024).unwrap().commit().unwrap();
    let mut with_snapshot = SourceRowsWork::new_for_generation(&budget, generation, false).unwrap();
    let mut saw_sole_capacity = false;
    for _ in 0..3_000 {
        match with_snapshot.reserve_tokenized_row(&fields, 1, 2, 36) {
            Ok(()) => {}
            Err(RebuildFailure::Capacity(found_gen)) => {
                assert_eq!(found_gen, generation);
                saw_sole_capacity = true;
                break;
            }
            Err(other) => {
                panic!("expected Capacity for sole-rebuild snapshot+rows overflow, got {other:?}")
            }
        }
    }
    assert!(
        saw_sole_capacity,
        "expected sole-rebuild snapshot+rows overflow to classify as Capacity"
    );
    drop(with_snapshot);

    // Case 4: Same snapshot charge, but slot already holds a prior epoch
    // (`has_prior_epoch == true`), so failing below 1 GiB stays `Transient`.
    let mut with_prior = SourceRowsWork::new_for_generation(&budget, generation, true).unwrap();
    let mut saw_prior_transient = false;
    for _ in 0..3_000 {
        match with_prior.reserve_tokenized_row(&fields, 1, 2, 36) {
            Ok(()) => {}
            Err(RebuildFailure::Transient) => {
                saw_prior_transient = true;
                break;
            }
            Err(other) => {
                panic!("expected Transient while prior epoch holds owned bytes, got {other:?}")
            }
        }
    }
    assert!(saw_prior_transient);
    drop(with_prior);
    drop(sole_snapshot);
    drop(custody);
    assert_eq!(budget.observation().unwrap().owned_bytes, 0);
    assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
}

// req: FTS-007
#[test]
fn reserve_tokenized_row_bounds_native_memory_and_reaches_visible_cutoff() {
    let budget = ProviderBudget::new();
    let generation = ProjectionGeneration::first();
    let mut work = SourceRowsWork::new_for_generation(&budget, generation, false).unwrap();
    work.reserve_tree::<EntityKey, (Vec<(FieldId, String)>, CanonicalRecord)>(1)
        .unwrap();

    // 1. Verify conservative bound against actual `BTreeMap` + `Vec<TokenizedTextMutationV1>`
    // native allocations via `OwnedCapacityInspectionV1`.
    let big_fields = CanonicalRecord::new(vec![
        (
            FieldId::first(),
            CanonicalValue::string("a".repeat(2048)).unwrap(),
        ),
        (FieldId::new(2).unwrap(), CanonicalValue::U64(42)),
    ])
    .unwrap();
    let mut rows = BTreeMap::<EntityKey, (Vec<(FieldId, String)>, CanonicalRecord)>::new();
    for i in 0..64_u64 {
        let mut builder = riffdb_types::EntityKeyBuilder::new(riffdb_types::EntityTypeId::first());
        builder.push_uuid(&[0x11; 16]).unwrap();
        builder.push_u64(i).unwrap();
        let key = builder.finish().unwrap();
        work.reserve_tokenized_row(&big_fields, 1, 2, key.as_bytes().len())
            .unwrap();
        rows.insert(
            key,
            (
                vec![(FieldId::first(), "a".repeat(2048))],
                big_fields.clone(),
            ),
        );
    }
    let mutations: Vec<TokenizedTextMutationV1> = rows
        .iter()
        .map(|(k, (f, o))| {
            TokenizedTextMutationV1::upsert(k.clone(), f.clone(), o.clone()).unwrap()
        })
        .collect();
    let inspect_budget = ProviderBudget::new();
    let mut inspect_work = inspect_budget
        .reserve(riffdb_types::OWNED_CAPACITY_INSPECTION_SCRATCH_BYTES_V1)
        .unwrap();
    let report = riffdb_types::OwnedCapacityInspectionV1::preview_with(
        inspect_work.inspection_scope().unwrap(),
        |inspection| inspection.visit(&rows),
    )
    .unwrap();
    let mutation_vec_bytes =
        u64::try_from(mutations.capacity() * std::mem::size_of::<TokenizedTextMutationV1>())
            .unwrap();
    let total_actual = report.unshared_bytes() + mutation_vec_bytes;
    assert!(
        total_actual < budget.observation().unwrap().reserved_bytes,
        "reserved {} must strictly exceed actual native bytes {total_actual}",
        budget.observation().unwrap().reserved_bytes,
    );
    drop(mutations);
    drop(rows);
    drop(work);

    // 2. Verify 100,000 tiny rows (`MAX_PROJECTED_POLICY_CANDIDATES_V1`) fit
    // comfortably within the 1 GiB provider budget so the WP-1026 visible cutoff
    // is reachable.
    let small_fields = CanonicalRecord::new(vec![
        (FieldId::first(), CanonicalValue::U64(1)),
        (
            FieldId::new(2).unwrap(),
            CanonicalValue::string("a").unwrap(),
        ),
        (
            FieldId::new(3).unwrap(),
            CanonicalValue::string("a").unwrap(),
        ),
        (FieldId::new(4).unwrap(), CanonicalValue::I64(1)),
    ])
    .unwrap();
    let mut cutoff_work = SourceRowsWork::new_for_generation(&budget, generation, false).unwrap();
    cutoff_work
        .reserve_tree::<EntityKey, (Vec<(FieldId, String)>, CanonicalRecord)>(1)
        .unwrap();
    for _ in 0..MAX_PROJECTED_POLICY_CANDIDATES_V1 {
        cutoff_work
            .reserve_tokenized_row(&small_fields, 1, 2, 36)
            .expect("100,000 tiny visible rows must fit under 1 GiB provider budget");
    }
    let reserved = budget.observation().unwrap().reserved_bytes;
    assert!(
        reserved < (EXACT_PROVIDER_BUDGET_BYTES * 3) / 4,
        "100,000 tiny rows should reserve comfortably under 1 GiB, reserved={reserved}"
    );
    drop(cutoff_work);
    assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
}

// req: FTS-007
#[test]
fn classify_storage_admission_error_avoids_toctou_and_non_budget_false_positives() {
    let budget = ProviderBudget::new();
    let generation = ProjectionGeneration::first();
    let custody = budget
        .reserve(crate::exact_provider_checkpoint_custody::CUSTODY_WORK_BYTES)
        .unwrap();
    let unavailable = riffdb_storage_api::StorageError::new(
        riffdb_storage_api::StorageErrorKind::Unavailable,
        None,
    );

    // 1. Non-budget `StorageErrorKind::Unavailable` near the 1 GiB ceiling
    //    (965 MiB owned, zero `budget.reserve()` refusals since `before_seq`)
    //    must stay `Transient`.
    let near_full = budget.reserve(965 * 1024 * 1024).unwrap().commit().unwrap();
    let work = SourceRowsWork::new_for_generation(&budget, generation, false).unwrap();
    let before_seq = budget.budget_refusal_seq();
    assert!(matches!(
        work.classify_storage_admission_error(
            unavailable.clone(),
            generation,
            before_seq,
            64 * 1024
        ),
        RebuildFailure::Transient
    ));
    drop(work);
    drop(near_full);

    // 2. Transient competing reservation causes a `budget.reserve()` refusal
    //    and drops before `classify_storage_admission_error` runs (TOCTOU
    //    schedule): the atomic `BudgetRefusalSnapshot` captured under the
    //    `Accounting` lock recorded the competing reservation's bytes, so it
    //    stays `Transient` even after `competitor` drops!
    let work = SourceRowsWork::new_for_generation(&budget, generation, false).unwrap();
    let before_seq = budget.budget_refusal_seq();
    let competitor = budget
        .reserve(EXACT_PROVIDER_BUDGET_BYTES - 16 * 1024 * 1024)
        .unwrap();
    assert!(budget.reserve(32 * 1024 * 1024).is_err());
    drop(competitor);
    assert!(matches!(
        work.classify_storage_admission_error(
            unavailable.clone(),
            generation,
            before_seq,
            64 * 1024
        ),
        RebuildFailure::Transient
    ));
    drop(work);

    // 3. Genuine sole-rebuild exhaustion (only this rebuild's pinned snapshot +
    //    `row_work` + `CUSTODY_WORK_BYTES`) where `budget.reserve(32 MiB)`
    //    fails under sole ownership -> `Capacity`.
    let sole_snapshot = budget
        .reserve(EXACT_PROVIDER_BUDGET_BYTES - 16 * 1024 * 1024)
        .unwrap()
        .commit()
        .unwrap();
    let work = SourceRowsWork::new_for_generation(&budget, generation, false).unwrap();
    let before_seq = budget.budget_refusal_seq();
    assert!(budget.reserve(32 * 1024 * 1024).is_err());
    assert!(matches!(
        work.classify_storage_admission_error(unavailable, generation, before_seq, 64 * 1024),
        RebuildFailure::Capacity(found_gen) if found_gen == generation
    ));
    drop(work);
    drop(sole_snapshot);
    drop(custody);
    assert_eq!(budget.observation().unwrap().owned_bytes, 0);
    assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
}
