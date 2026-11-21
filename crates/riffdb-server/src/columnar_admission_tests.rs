//! Bounded readonly admission and source/follower artifact separation.
use super::tests::{ADAPTER_BOARD_CONTRACT, board_runtime, production_vector_runtime};
use super::*;
use riffdb_storage_api::ColumnarProjectionArtifactV1;
use riffdb_types::ContractLineage;

// req: REP-004, PRJ-005, PRJ-006, PRJ-007, PRJ-008, PRJ-009
#[test]
fn follower_columnar_admission_matches_primary_without_source_artifact_authority() {
    use riffdb_storage_api::ColumnarProjectionFailureReasonV1;
    for (runtime, scope) in [
        board_runtime("follower-admission-scalar"),
        production_vector_runtime("follower-admission-vector"),
    ] {
        let configured = if runtime.control_bindings()[0].is_vector {
            Vec::new()
        } else {
            vec![ConfiguredProjection::for_test(
                "ticket_board",
                "Ticket",
                &["status", "title"],
                "organization_id",
            )]
        };
        let pin = runtime.storage().projection_reads().pin().unwrap();
        let active = ActiveCatalogSnapshot::read(&pin).unwrap().unwrap();
        let bindings =
            resolve_columnar_bindings(&configured, Some(active.bundle().bundle())).unwrap();
        assert_eq!(bindings.len(), runtime.control_bindings().len());
        for binding in &bindings {
            let primary = runtime.control_binding(binding.name()).unwrap();
            assert_eq!(binding.spec(), primary.spec());
            assert_eq!(
                binding.definition().fingerprint(),
                primary.definition().fingerprint()
            );
            assert_eq!(binding.is_vector, primary.is_vector);
        }
        let controls = pin.read_columnar_projection_controls().unwrap();
        assert!(controls[0].servable_generation().is_none());
        validate_follower_columnar_controls(&bindings, &controls, 1, FrontierPosition::BeforeFirst)
            .unwrap();
        let failed = controls[0]
            .clone()
            .record_candidate_failure(ColumnarProjectionFailureReasonV1::ArtifactInvalid)
            .unwrap();
        validate_follower_columnar_controls(&bindings, &[failed], 1, FrontierPosition::BeforeFirst)
            .unwrap();
        assert!(
            validate_follower_columnar_controls(&bindings, &[], 1, FrontierPosition::BeforeFirst)
                .is_err()
        );
        assert!(
            validate_follower_columnar_controls(
                &bindings,
                &controls,
                2,
                FrontierPosition::BeforeFirst
            )
            .is_err()
        );
        assert!(
            validate_follower_columnar_controls(
                &bindings,
                &controls,
                0,
                FrontierPosition::BeforeFirst
            )
            .is_err()
        );
        assert_eq!(pin.read_columnar_projection_controls().unwrap(), controls);
        assert_eq!(
            runtime
                .storage()
                .projection_reads()
                .pin()
                .unwrap()
                .read_columnar_projection_controls()
                .unwrap(),
            controls
        );
        assert_eq!(
            std::fs::read_dir(scope.path().join("projections"))
                .unwrap()
                .count(),
            0
        );
    }
}

// req: REP-004, PRJ-005, PRJ-009
#[test]
fn follower_columnar_admission_refuses_foreign_mismatched_and_excessive_controls() {
    let bundle = riffdb_contract_compiler::compile_contract_source(ADAPTER_BOARD_CONTRACT).unwrap();
    let configured = ConfiguredProjection::for_test(
        "ticket_board",
        "Ticket",
        &["status", "title"],
        "organization_id",
    );
    let bindings =
        resolve_columnar_bindings(std::slice::from_ref(&configured), Some(&bundle)).unwrap();
    let spec = bindings[0].spec();
    let make = |source, hash, limits| {
        FreshColumnarProjectionControlV1::new(
            source,
            spec.definition_fingerprint(),
            hash,
            limits,
            1,
        )
        .unwrap()
        .control()
        .clone()
    };
    let good = make(spec.source().clone(), spec.hash(), spec.replay_limits());
    let foreign = make(
        riffdb_types::ColumnarProjectionSourceV1::scalar(
            ContractLineage::new("ForeignBoard").unwrap(),
            spec.definition_fingerprint(),
        ),
        spec.hash(),
        spec.replay_limits(),
    );
    let hash = make(
        spec.source().clone(),
        riffdb_types::ColumnarProjectionSpecHashV1::from_bytes([0x71; 32]),
        spec.replay_limits(),
    );
    let limits = make(
        spec.source().clone(),
        spec.hash(),
        riffdb_types::ColumnarProjectionReplayLimitsV1::new(1, 1, 1).unwrap(),
    );
    for controls in [
        vec![foreign],
        vec![hash],
        vec![limits],
        vec![good.clone(); 2],
        vec![good; 257],
    ] {
        assert!(
            validate_follower_columnar_controls(
                &bindings,
                &controls,
                1,
                FrontierPosition::BeforeFirst
            )
            .is_err()
        );
    }
    let alias =
        ConfiguredProjection::for_test("alias", "Ticket", &["status", "title"], "organization_id");
    assert!(resolve_columnar_bindings(&[configured.clone(), alias], Some(&bundle)).is_err());
    assert!(resolve_columnar_bindings(&vec![configured; 257], Some(&bundle)).is_err());
    assert!(resolve_columnar_bindings(&[], None).unwrap().is_empty());
}

// req: REP-004, PRJ-005, PRJ-008, PRJ-009
#[test]
fn follower_columnar_admission_checks_source_frontier_and_v2_identity_without_selecting_it() {
    use riffdb_storage_api::{ColumnarProjectionGenerationRoleV1, ColumnarProjectionLifecycleV1};
    let bundle = riffdb_contract_compiler::compile_contract_source(ADAPTER_BOARD_CONTRACT).unwrap();
    let projection = ConfiguredProjection::for_test(
        "ticket_board",
        "Ticket",
        &["status", "title"],
        "organization_id",
    );
    let bindings = resolve_columnar_bindings(&[projection], Some(&bundle)).unwrap();
    let spec = bindings[0].spec();
    let head = FrontierPosition::AppliedThrough(CommitSequence::new(10).unwrap());
    let make = |physical| {
        let published = StoredColumnarProjectionGenerationV1::selected(
            ProjectionGeneration::first(),
            ColumnarProjectionLayoutV1::V2,
            head,
            1,
            ColumnarProjectionArtifactV1::new(100, [0x31; 32]).unwrap(),
            spec.definition_fingerprint(),
            spec.hash(),
            Some(physical),
            ColumnarProjectionGenerationRoleV1::Published,
        )
        .unwrap();
        StoredColumnarProjectionControlV1::new(
            spec.source().clone(),
            spec.definition_fingerprint(),
            spec.hash(),
            ProjectionGeneration::first(),
            Some(published),
            None,
            None,
            ColumnarProjectionLifecycleV1::Ready,
            None,
            spec.replay_limits(),
        )
        .unwrap()
    };
    let physical =
        *PhysicalGenerationFingerprintV1::compute(spec.definition_fingerprint()).as_bytes();
    let good = make(physical);
    let selected_failure = good.clone().record_published_failure().unwrap();
    assert!(selected_failure.servable_generation().is_none());
    for control in [good.clone(), selected_failure] {
        validate_follower_columnar_controls(&bindings, std::slice::from_ref(&control), 1, head)
            .unwrap();
        assert!(
            validate_follower_columnar_controls(
                &bindings,
                &[control],
                1,
                FrontierPosition::BeforeFirst
            )
            .is_err()
        );
    }
    assert!(validate_follower_columnar_controls(&bindings, &[make([0x42; 32])], 1, head).is_err());
    // Names resolve to the same source; a local name never changes source bytes.
    let renamed = ConfiguredProjection::for_test(
        "renamed",
        "Ticket",
        &["status", "title"],
        "organization_id",
    );
    let renamed = resolve_columnar_bindings(&[renamed], Some(&bundle)).unwrap();
    validate_follower_columnar_controls(&renamed, &[good], 1, head).unwrap();
}

#[test]
fn f197_follower_rebind_rejects_typos_and_skips_only_migration_dropped_projections() {
    struct MapRepo(Vec<riffdb_storage_api::StoredContractBundleV1>);
    impl riffdb_storage_api::CatalogRepository for MapRepo {
        fn read_active_catalog(
            &self,
        ) -> Result<
            Option<riffdb_storage_api::ActiveCatalogPointerV1>,
            riffdb_storage_api::StorageError,
        > {
            Ok(None)
        }
        fn read_contract_bundle(
            &self,
            lineage: &riffdb_types::ContractLineage,
            contract_version: riffdb_types::ContractVersion,
        ) -> Result<
            Option<riffdb_storage_api::StoredContractBundleV1>,
            riffdb_storage_api::StorageError,
        > {
            Ok(self
                .0
                .iter()
                .find(|b| b.lineage() == lineage && b.contract_version() == contract_version)
                .cloned())
        }
    }

    let v1_source = r#"
contract ColumnarDrop version 1 {
  entity Ticket {
    key (org_id: uuid, ticket_id: uuid)
    field title: string<64>
    field legacy_tag: string<32>
  }
  aggregate Tickets {
    root Ticket
    partition_by org_id
    conflict_key (org_id, ticket_id)
  }
}
"#;
    let v2_source = r#"
contract ColumnarDrop version 2 {
  entity Ticket {
    key (org_id: uuid, ticket_id: uuid)
    field title: string<64>
  }
  aggregate Tickets {
    root Ticket
    partition_by org_id
    conflict_key (org_id, ticket_id)
  }
}
"#;
    let v1 = riffdb_contract_compiler::compile_contract_source(v1_source).expect("v1 compiles");
    let v2 =
        riffdb_contract_compiler::compile_contract_successor(v2_source, &v1).expect("v2 compiles");
    let v1_stored = riffdb_storage_api::StoredContractBundleV1::new(
        v1.lineage().clone(),
        v1.contract_version(),
        v1.bundle_hash(),
        v1.canonical_bytes().to_vec(),
    )
    .expect("v1 stored");
    let v2_stored = riffdb_storage_api::StoredContractBundleV1::new(
        v2.lineage().clone(),
        v2.contract_version(),
        v2.bundle_hash(),
        v2.canonical_bytes().to_vec(),
    )
    .expect("v2 stored");
    let repo = MapRepo(vec![v1_stored, v2_stored]);

    // 1. A typo'd entity or field that NEVER existed in any ancestor MUST fail closed!
    let typo_entity = ConfiguredProjection::for_test("bad_ent", "Tikcet", &["title"], "org_id");
    assert!(
        crate::columnar_adapter::admission::resolve_columnar_bindings_for_rebind(
            &[typo_entity],
            Some(&v2),
            &repo
        )
        .is_err(),
        "typo'd entity name on follower must fail closed"
    );
    let typo_field = ConfiguredProjection::for_test("bad_fld", "Ticket", &["tltle"], "org_id");
    assert!(
        crate::columnar_adapter::admission::resolve_columnar_bindings_for_rebind(
            &[typo_field],
            Some(&v2),
            &repo
        )
        .is_err(),
        "typo'd field name on follower must fail closed"
    );

    // 2. A projection referencing `legacy_tag` that existed in ancestor `v1` and was dropped in
    //    `v2` skips cleanly while surviving projections remain bound!
    let surviving = ConfiguredProjection::for_test("live_proj", "Ticket", &["title"], "org_id");
    let dropped = ConfiguredProjection::for_test("old_proj", "Ticket", &["legacy_tag"], "org_id");
    let (bindings, dropped_names) =
        crate::columnar_adapter::admission::resolve_columnar_bindings_for_rebind(
            &[surviving, dropped],
            Some(&v2),
            &repo,
        )
        .expect("migration-dropped configured projection must skip cleanly on follower");
    assert_eq!(bindings.len(), 1);
    assert_eq!(bindings[0].name, "live_proj");
    assert_eq!(dropped_names, vec!["old_proj".to_owned()]);
}
