// req: REP-002, REP-003, REC-001, STO-012, PRJ-004
use super::*;

#[test]
fn genuine_v3_fresh_command_keeps_full_graph_and_audits_with_source_capacity_saturated() {
    let path = TestDatabasePath::new("genuine-native-v3-source-pressure");
    let mut store = RedbStore::open(&path.0).expect("open genuine empty source");
    assert!(matches!(
        riffdb_storage_redb::initialize_projection_source_database_fixture(&mut store,database_id()).expect("install actual Empty V3 source"),
        riffdb_storage_api::DatabaseInitializationResult::Installed(id) if id==database_id()
    ));
    // The normal complete startup owner validates catalog and structural history;
    // no fixture token pretends that completion has happened.
    let mut ports = open_operational_completed_fixture(store);
    let pressure = riffdb_storage_redb::occupy_source_working_capacity_fixture(&ports)
        .expect("occupy this actual engine's remaining Source capacity");
    let bundle = contract_bundle();
    assert!(matches!(
        ports.activate_catalog(&CatalogActivationIntentV1::new(
            None,bundle.clone(),RequestId::from_bytes(uuid_bytes(0x62)).unwrap(),
            catalog_principal(),Timestamp::new(1_700_000_000,0).unwrap(),None,
        )).expect("catalog activation must not decode native origin under Source quota"),
        CatalogActivationResult::Activated { active, .. } if active==riffdb_storage_api::ActiveCatalogPointerV1::from_bundle(&bundle)
    ));
    let fixture = command_fixture();
    try_commit_command_fixture_with_audit(&ports, &fixture, command_audit_transition(&fixture))
        .expect("real compiled command and coordinator commit while Source capacity is full");
    // Operator reads deliberately consume the source ledger for the immutable
    // native Audit DTO. Release worker pressure before proving the complete
    // graph through unchanged operator/query readers, including every audit row.
    drop(pressure);
    assert_postcommit_command_state(&ports, &fixture);
    let scan = ports
        .scan_administration_audit(AdministrationAuditScanRequest::new(
            None,
            StorageScanLimit::new(64).unwrap(),
        ))
        .expect("complete operator Audit stream includes origin");
    let AdministrationAuditScan::ExactEnd { records } = scan else {
        panic!("small complete stream")
    };
    let origin = records
        .first()
        .expect("actual origin at administration one");
    assert_eq!(
        origin.value().administration_sequence(),
        AdministrationSequence::first()
    );
    assert!(
        matches!(origin.value(),StoredAdministrationAuditRecordV1::NativeCatalogTransition(value) if matches!(value.value().parts().origin,riffdb_storage_api::NativeCatalogTransitionOriginV1::FreshV3))
    );
    assert_eq!(
        records
            .iter()
            .filter(|record| matches!(
                record.value(),
                StoredAdministrationAuditRecordV1::NativeCatalogTransition(_)
            ))
            .count(),
        1
    );
    assert_eq!(records.iter().filter(|record| matches!(record.value(),StoredAdministrationAuditRecordV1::Service(value) if value.operation()==ServiceOperationV1::ExecuteCommand)).count(),2);
}

#[test]
fn genuine_new_engine_cold_origin_keeps_full_graph_and_audits_with_source_capacity_saturated() {
    let path = TestDatabasePath::new("genuine-native-v3-cold-origin-pressure");
    let mut store = RedbStore::open(&path.0).expect("open genuine empty source");
    assert!(matches!(
        riffdb_storage_redb::initialize_projection_source_database_fixture(&mut store,database_id()).expect("install actual Empty V3 source"),
        riffdb_storage_api::DatabaseInitializationResult::Installed(id) if id==database_id()
    ));
    // Complete the original genuine startup/registry owner first. Its current
    // registry may now be Completed; the immutable origin still binds its
    // original Pending envelope, which cold reconstruction must preserve.
    let initialized_ports = open_operational_completed_fixture(store);
    drop(initialized_ports);
    // No original EngineOwner/context remains. The new actual startup owner
    // reconstructs bounded cold evidence from this genuine persisted database.
    let store = RedbStore::open(&path.0).expect("open new actual engine");
    // The normal complete startup owner validates catalog and structural history;
    // no fixture token pretends that completion has happened.
    let mut ports = open_operational_completed_fixture(store);
    let pressure = riffdb_storage_redb::occupy_source_working_capacity_fixture(&ports)
        .expect("occupy this actual engine's remaining Source capacity");
    let bundle = contract_bundle();
    assert!(matches!(
        ports.activate_catalog(&CatalogActivationIntentV1::new(
            None,bundle.clone(),RequestId::from_bytes(uuid_bytes(0x62)).unwrap(),
            catalog_principal(),Timestamp::new(1_700_000_000,0).unwrap(),None,
        )).expect("catalog activation must not decode native origin under Source quota"),
        CatalogActivationResult::Activated { active, .. } if active==riffdb_storage_api::ActiveCatalogPointerV1::from_bundle(&bundle)
    ));
    let fixture = command_fixture();
    try_commit_command_fixture_with_audit(&ports, &fixture, command_audit_transition(&fixture))
        .expect("real compiled command and coordinator commit while Source capacity is full");
    // Operator reads deliberately consume the source ledger for the immutable
    // native Audit DTO. Release worker pressure before proving the complete
    // graph through unchanged operator/query readers, including every audit row.
    drop(pressure);
    assert_postcommit_command_state(&ports, &fixture);
    let scan = ports
        .scan_administration_audit(AdministrationAuditScanRequest::new(
            None,
            StorageScanLimit::new(64).unwrap(),
        ))
        .expect("complete operator Audit stream includes origin");
    let AdministrationAuditScan::ExactEnd { records } = scan else {
        panic!("small complete stream")
    };
    let origin = records
        .first()
        .expect("actual origin at administration one");
    assert_eq!(
        origin.value().administration_sequence(),
        AdministrationSequence::first()
    );
    assert!(
        matches!(origin.value(),StoredAdministrationAuditRecordV1::NativeCatalogTransition(value) if matches!(value.value().parts().origin,riffdb_storage_api::NativeCatalogTransitionOriginV1::FreshV3))
    );
    assert_eq!(
        records
            .iter()
            .filter(|record| matches!(
                record.value(),
                StoredAdministrationAuditRecordV1::NativeCatalogTransition(_)
            ))
            .count(),
        1
    );
    assert_eq!(records.iter().filter(|record| matches!(record.value(),StoredAdministrationAuditRecordV1::Service(value) if value.operation()==ServiceOperationV1::ExecuteCommand)).count(),2);
}

// req: OUT-001, OUT-002, TXN-042, REC-004
/// ADR-0236 obligation three. With coverage gone, the bounded history fallback
/// is the only absence backstop, so both dimensions of its cost are evidence:
/// how often it runs and how many commit rows it reads.
///
/// This workload does not reach the backstop. Every absence is answered by the
/// exact locator read or the command-derived index, so the proof asserts that
/// the backstop stayed unused and that its two counters agree, and it bounds
/// what a scan may cover rather than exercising one. A workload that reaches
/// the backstop is the measurement to add if the bound is ever in doubt.
#[test]
fn bounded_history_fallback_remains_the_only_absence_backstop() {
    const PUBLICATIONS: u64 = 24;

    let path = TestDatabasePath::new("adr-0236-fallback-backstop");
    prepare_command_database(&path.0);
    let prepared = open_operational(RedbStore::open(&path.0).expect("validate fresh database"));
    let _clean = prepared.complete_graceful_close();
    drop(prepared);

    let controller = RedbTestController::observe_index_migration();
    let ports = open_operational(
        RedbStore::open_with_test_controller(&path.0, controller.clone())
            .expect("reopen fresh database"),
    );

    let mut fixtures = Vec::with_capacity(usize::try_from(PUBLICATIONS).expect("bounded proof"));
    for ordinal in 1..=PUBLICATIONS {
        let fixture = two_phase_command_fixture_at(ordinal);
        assert_eq!(
            ports
                .lookup_admission(fixture.candidates.clone())
                .expect("novel identity lookup"),
            AdmissionLookupResultV1::NotFound
        );
        let request = AdmissionRequestV1::new(fixture.candidates.clone(), &fixture.context)
            .expect("bounded admission request");
        assert_eq!(
            ports
                .admit_or_resolve(request)
                .unwrap_or_else(|error| panic!("admit {ordinal}: {error:?}")),
            AdmissionResultV1::Created(fixture.pending.clone())
        );
        fixtures.push(fixture);
    }
    for fixture in &fixtures {
        let epoch = ports
            .begin_deferred_command_epoch()
            .expect("begin command epoch");
        DeferredCommandEpoch::seal(apply_unpublished_command_fixture(epoch, fixture))
            .expect("seal command epoch")
            .wait()
            .expect("publish command");
    }
    for fixture in &fixtures {
        assert!(matches!(
            ports
                .lookup_admission(fixture.candidates.clone())
                .expect("published identity lookup"),
            AdmissionLookupResultV1::Found(_)
        ));
    }

    let scans = controller.fresh_locator_history_fallback_scans();
    let rows = controller.fresh_locator_history_fallback_rows();
    assert_eq!(
        scans, 0,
        "the exact locator read and the command-derived index answered every absence"
    );
    assert_eq!(
        rows, 0,
        "no scan ran, so no commit row was read by the backstop"
    );
    assert_eq!(
        scans == 0,
        rows == 0,
        "the scan count and the scanned-row count report the same event"
    );
    assert!(
        rows <= PUBLICATIONS,
        "a scan may cover at most the span from the checkpoint frontier to the captured frontier"
    );
    assert_eq!(
        controller.index_migration_observation().0,
        0,
        "the backstop carries the absence answer without rebuilding the transient index"
    );
}

// req: REC-001, REC-002, REC-004, REC-006
/// OBL-0182-2 proof (ADR-0182 Decision 2). A corrupt population row outside
/// the bounded readiness roots does not stop the bounded dirty startup from
/// reaching readiness; it fails closed with the existing typed corruption
/// outcome on first access, and is never reported as absence, a business
/// outcome, partial output, or repaired state. Repeated access keeps
/// refusing, and the refusal creates no authoritative advance.
#[test]
fn planted_row_corruption_fails_closed_on_first_access_after_dirty_startup() {
    let path = TestDatabasePath::new("dirty-planted-corruption");
    prepare_command_database(&path.0);
    {
        let ports = open_operational(RedbStore::open(&path.0).expect("open populated source"));
        for ordinal in 1..=4 {
            commit_command_fixture(&ports, &command_fixture_at(ordinal));
        }
        drop(ports);
    }

    let (target, _, _) = target_and_index_at(1, 1);
    {
        let raw = redb::Database::open(&path.0).expect("open raw for planting");
        let write = raw.begin_write().expect("begin planting");
        {
            let mut entities = write
                .open_table(ENTITIES_RAW)
                .expect("open entities for planting");
            let corrupted = {
                let original = entities
                    .first()
                    .expect("entity iter")
                    .expect("populated fixture has an entity row");
                let key = original.0.value().to_vec();
                let mut corrupted = original.1.value().to_vec();
                let last = corrupted.len().saturating_sub(1);
                corrupted[last] = corrupted[last].wrapping_add(1);
                (key, corrupted)
            };
            entities
                .insert(corrupted.0.as_slice(), corrupted.1.as_slice())
                .expect("plant corrupted entity bytes");
        }
        write.commit().expect("publish planted corruption");
        drop(raw);
    }

    let authority_before =
        riffdb_storage_redb::benchmark_support::recovery_authority_snapshot_v1(&path.0)
            .expect("authority before the dirty open");

    let store = RedbStore::open(&path.0).expect("dirty reopen with planted corruption");
    let session = store
        .begin_structural_evidence(startup_inputs())
        .expect("bounded dirty evidence with planted corruption");
    assert!(
        session.bounded_dirty_startup_path(),
        "the planted population row must not affect the bounded dirty path selection"
    );
    let opened = complete_structural_open_from(session);
    let (_, _, _, dormant) = opened.into_parts();
    let ports = dormant
        .into_operational_after_catalog_validation()
        .expect("readiness despite the planted row");

    use riffdb_storage_api::AuthoritativePointReader;
    let failure = ports
        .read_entity(&target)
        .expect_err("corrupt entity row must not produce an outcome or absence");
    assert_eq!(
        failure.kind(),
        riffdb_storage_api::StorageErrorKind::CorruptData,
        "first access of a corrupt row fails closed with the typed corruption outcome"
    );
    let failure_again = ports
        .read_entity(&target)
        .expect_err("repeat access must keep refusing");
    assert_eq!(
        failure_again.kind(),
        riffdb_storage_api::StorageErrorKind::CorruptData
    );
    terminal_fixture_locators(&ports);
    drop(ports);
    let authority_after =
        riffdb_storage_redb::benchmark_support::recovery_authority_snapshot_v1(&path.0)
            .expect("authority after first access");
    assert!(
        authority_before.same_authority(&authority_after),
        "the corruption refusal must create no authoritative advance"
    );
}
