//! Derived replay, independent pure-engine validation, and process crashes over
//! isolated typed fixtures; complete catalog/startup integration is separate.
// req: REP-002, REP-003, PRJ-001, REC-001

#[cfg(test)]
mod tests {
    use super::super::*;
    use redb::ReadableDatabase;
    use riffdb_catalog::{ActiveCatalogSnapshot, ResolvedProjectionPlan, ValidatedContractBundle};
    use riffdb_projection::{
        ProjectionGenerationValidationOutcome, evaluate_and_prepare_projection_commit,
        validate_projection_generation,
    };
    use riffdb_storage_api::{
        ActiveCatalogPointerV1, AuthoritativeScanReader, CatalogRepository,
        CheckedProjectionSchema, CommitScanPageV1, CommitScanRequest, StorageScanLimit,
        StoredContractBundleV1,
    };

    struct ManualBootstrap {
        path: TestDatabasePath,
        ports: RedbOperationalPorts,
        candidate: crate::RedbBootstrapCandidate,
        expected: StoredProjectionControlV1,
        requests: Vec<ProjectionApplyRequestV1>,
    }

    fn manual_bootstrap() -> ManualBootstrap {
        use riffdb_storage_api::{
            ChangelogLineageV3, LeadershipEpochV1, ReplicationSourceHoldIdV1,
        };
        let (path, mut ports) = operational_fixture("bootstrap-projection-rebuild", true);
        for n in 1..=2 {
            seed_command(&ports, CommitSequence::new(n).unwrap(), 0);
        }
        let schema = recovery_projection_schema();
        let generation = ProjectionGeneration::first();
        let initial = StoredProjectionControlV1::new(
            schema.identity().clone(),
            generation,
            None,
            Some(riffdb_storage_api::ProjectionGenerationPosition::new(
                generation,
                FrontierPosition::BeforeFirst,
            )),
            None,
            ProjectionLifecycleV1::CatchingUp,
            None,
        )
        .unwrap();
        install_control(&ports, schema.identity(), &initial);
        let key = schema
            .group_key(generation, &[CanonicalValue::string("group-a").unwrap()])
            .unwrap();
        let mut requests = Vec::new();
        let mut expected = initial;
        for (n, count) in [(1, 1), (2, 3)] {
            let sequence = CommitSequence::new(n).unwrap();
            let prior = if n == 1 {
                ProjectionRowPrior::Absent
            } else {
                ProjectionRowPrior::Present(CommitSequence::first())
            };
            let request = ProjectionApplyRequestV1::new(
                schema.clone(),
                generation,
                sequence,
                if n == 1 {
                    FrontierPosition::BeforeFirst
                } else {
                    FrontierPosition::AppliedThrough(CommitSequence::first())
                },
                vec![
                    ProjectionRowUpdateV1::new(
                        &schema,
                        key.clone(),
                        prior,
                        recovery_measures(count),
                    )
                    .unwrap(),
                ],
            )
            .unwrap();
            let ProjectionApplyResult::Applied { control, .. } =
                ports.apply_projection(&request).unwrap()
            else {
                panic!("source projection apply");
            };
            expected = control;
            requests.push(request);
        }
        let command_directory = ports
            .begin_composite_read()
            .unwrap()
            .locator_capability()
            .require_complete()
            .unwrap()
            .clone();
        crate::changelog_v3_activation::activate_validated(
            ports.shared.database.begin_write().unwrap(),
            ChangelogLineageV3::new(database_id(), 1, LeadershipEpochV1::initial()).unwrap(),
            riffdb_types::DualFrontier::new(Some(CommitSequence::new(2).unwrap()), None),
        )
        .unwrap();
        bind_activated_fixture(&ports, command_directory);
        let directory = path.0.parent().unwrap();
        let source = ports
            .prepare_replication_bootstrap_v3(
                &directory.join("source-transfer"),
                ReplicationSourceHoldIdV1::new([0x79; 16]).unwrap(),
            )
            .unwrap();
        let manifest = source.manifest();
        let mut receiver =
            crate::RedbBootstrapStage::create(&directory.join("receiver-transfer"), manifest)
                .unwrap();
        for ordinal in 1..=manifest.page_count() {
            receiver
                .append(&source.read_page(ordinal).unwrap().encode().unwrap())
                .unwrap();
        }
        let mut materializer = crate::RedbBootstrapMaterializer::create(
            &directory.join("candidate"),
            receiver.into_materialization_input().unwrap(),
        )
        .unwrap();
        while materializer.copy_next_page().unwrap().is_some() {}
        let candidate = materializer
            .finish(
                riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                    .unwrap(),
            )
            .unwrap();
        ManualBootstrap {
            path,
            ports,
            candidate,
            expected,
            requests,
        }
    }

    #[test]
    fn bootstrap_projection_rebuild_preserves_source_controls_and_restores_exact_derived_rows() {
        let ManualBootstrap {
            path,
            ports,
            mut candidate,
            expected,
            requests,
        } = manual_bootstrap();
        let manifest = candidate.manifest();
        let directory = path.0.parent().unwrap();
        let schema = recovery_projection_schema();
        let generation = ProjectionGeneration::first();
        let key = schema
            .group_key(generation, &[CanonicalValue::string("group-a").unwrap()])
            .unwrap();
        let snapshot_request =
            ProjectionApplySnapshotRequest::new(schema.clone(), generation, vec![key.clone()])
                .unwrap();
        assert_eq!(
            candidate
                .read_apply_snapshot(&snapshot_request)
                .unwrap()
                .expected_frontier(),
            FrontierPosition::BeforeFirst
        );
        candidate
            .rebuild_projection_commit(&expected, &requests[0])
            .unwrap();
        drop(candidate);
        let input = crate::RedbBootstrapStage::open(&directory.join("receiver-transfer"), manifest)
            .unwrap()
            .into_materialization_input()
            .unwrap();
        let mut candidate =
            crate::RedbBootstrapMaterializer::open(&directory.join("candidate"), input)
                .unwrap()
                .finish(
                    riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                        .unwrap(),
                )
                .unwrap();
        assert_eq!(
            candidate
                .read_apply_snapshot(&snapshot_request)
                .unwrap()
                .expected_frontier(),
            FrontierPosition::AppliedThrough(CommitSequence::first())
        );
        let retry = candidate
            .rebuild_projection_commit(&expected, &requests[0])
            .unwrap();
        assert_eq!(retry.canonical_hash(), requests[0].apply_hash());
        candidate
            .rebuild_projection_commit(&expected, &requests[1])
            .unwrap();
        let snapshot = candidate.read_apply_snapshot(&snapshot_request).unwrap();
        let ProjectionApplyRowObservation::Present(row) = &snapshot.rows()[0] else {
            panic!("rebuilt group");
        };
        assert_eq!(row.measures(), &recovery_measures(3));
        drop(candidate);
        let follower = redb::Database::open(directory.join("candidate/follower.redb")).unwrap();
        let follower_read = follower.begin_read().unwrap();
        let source_read = ports
            .shared
            .derived_database()
            .unwrap()
            .begin_read()
            .unwrap();
        for definition in [PROJECTION_STATE, PROJECTION_APPLIED] {
            let values = |read: &redb::ReadTransaction| {
                read.open_table(definition)
                    .unwrap()
                    .iter()
                    .unwrap()
                    .map(|entry| {
                        let (k, v) = entry.unwrap();
                        (k.value().to_vec(), v.value().to_vec())
                    })
                    .collect::<Vec<_>>()
            };
            assert_eq!(values(&follower_read), values(&source_read));
        }
    }

    fn bind_activated_fixture(
        ports: &RedbOperationalPorts,
        generation: crate::transient::LocatorGeneration,
    ) {
        // This isolated fixture activates V3 with a raw transaction. Refresh
        // the exact source binding as the production activation owner does.
        ports
            .shared
            .bind_test_locator_generation(generation)
            .unwrap();
    }

    const EVALUATOR_CONTRACT: &str = r#"
contract ProjectionEvaluation version 1 {
  entity Row {
    key (id: i64)
    field seen: u64
  }

  event Added {
    group: i64
    amount: i64
  }

  aggregate Rows {
    root Row
    partition_by id
    conflict_key (id)
  }

  command Add {
    input request_key: string<128>
    input id: i64
    input group: i64
    input amount: i64
    idempotency_key request_key
    create Row(id) as row else Exists { id: id }
    set row.seen = 1
    emit Added { group: group, amount: amount }
    return AddedOutcome { row: row }
  }

  projection Totals {
    source event Added
    where group == 10
    key (group)
    measure item_count = count()
    measure total = sum(amount)
    frontier transactionally_ordered
  }
}
"#;

    struct ProjectionCatalogRepository {
        active: ActiveCatalogPointerV1,
        bundle: StoredContractBundleV1,
    }

    impl CatalogRepository for ProjectionCatalogRepository {
        fn read_active_catalog(&self) -> Result<Option<ActiveCatalogPointerV1>, StorageError> {
            Ok(Some(self.active.clone()))
        }

        fn read_contract_bundle(
            &self,
            lineage: &ContractLineage,
            version: riffdb_types::ContractVersion,
        ) -> Result<Option<StoredContractBundleV1>, StorageError> {
            Ok(
                (self.bundle.lineage() == lineage && self.bundle.contract_version() == version)
                    .then(|| self.bundle.clone()),
            )
        }
    }

    struct EvaluatorFixture {
        bundle: ValidatedContractBundle,
        resolved: ResolvedProjectionPlan,
        schema: CheckedProjectionSchema,
        group_field: FieldId,
        amount_field: FieldId,
        measure_fields: Vec<(FieldId, bool)>,
    }

    fn evaluator_fixture() -> EvaluatorFixture {
        let compiled = compile_contract_source(EVALUATOR_CONTRACT).expect("evaluator contract");
        let bundle = ValidatedContractBundle::from_compiler_bundle(compiled)
            .expect("validated catalog bundle");
        let stored = bundle.to_stored().expect("stored bundle");
        let repository = ProjectionCatalogRepository {
            active: ActiveCatalogPointerV1::from_bundle(&stored),
            bundle: stored,
        };
        let active = ActiveCatalogSnapshot::read(&repository)
            .expect("catalog read")
            .expect("active catalog");
        let projection = bundle
            .bundle()
            .projections()
            .first()
            .expect("projection plan");
        let identity = ProjectionIdentity::new(
            bundle.lineage().clone(),
            projection.projection_id(),
            projection.plan_hash(),
        );
        let resolved = active
            .resolve_projection(&identity)
            .expect("resolved projection");
        let schema = CheckedProjectionSchema::new(
            bundle
                .bundle()
                .bound_projection_group_schema(projection.projection_id())
                .expect("bound group schema"),
        );
        let event = bundle
            .bundle()
            .schema()
            .event(projection.source_event())
            .expect("source event");
        let field = |name: &str| {
            event
                .payload()
                .fields()
                .iter()
                .find(|field| field.name() == name)
                .map(|field| field.id())
                .expect("event field")
        };
        let group_field = field("group");
        let amount_field = field("amount");
        let count_field = projection
            .measures()
            .iter()
            .find(|measure| measure.expression().is_none())
            .expect("count")
            .field()
            .id();
        let measure_fields = projection
            .group_schema()
            .measures()
            .fields()
            .iter()
            .map(|field| (field.id(), field.id() == count_field))
            .collect();
        EvaluatorFixture {
            bundle,
            resolved,
            schema,
            group_field,
            amount_field,
            measure_fields,
        }
    }

    fn evaluator_uuid_bytes(seed: u8) -> [u8; 16] {
        let mut bytes = [seed; 16];
        bytes[6] = 0x70 | (seed & 0x0f);
        bytes[8] = 0x80 | (seed & 0x3f);
        bytes
    }

    fn evaluator_commit(
        fixture: &EvaluatorFixture,
        sequence: CommitSequence,
        values: &[(i64, i64)],
    ) -> StoredCommitRecordV1 {
        let command = fixture
            .bundle
            .bundle()
            .commands()
            .first()
            .expect("writer command");
        let plan = ExecutablePlanRef::new(
            fixture.bundle.lineage().clone(),
            fixture.bundle.contract_version(),
            fixture.bundle.bundle_hash(),
            command.command_id(),
            command.plan_hash(),
        );
        let events = values
            .iter()
            .enumerate()
            .map(|(ordinal, (group, amount))| {
                let event_id = EventId::new(
                    sequence,
                    u32::try_from(ordinal).expect("bounded event ordinal"),
                );
                let payload = CanonicalRecord::new(vec![
                    (fixture.group_field, CanonicalValue::I64(*group)),
                    (fixture.amount_field, CanonicalValue::I64(*amount)),
                ])
                .expect("event payload");
                let event_type = fixture.resolved.projection_plan().source_event();
                let event_hash =
                    derive_event_hash_v1(event_id, event_type, &payload).expect("event hash");
                StoredDurableEventV1::new(event_id, event_type, payload, event_hash)
                    .expect("stored event")
            })
            .collect::<Vec<_>>();
        let event_ids = events
            .iter()
            .map(StoredDurableEventV1::event_id)
            .collect::<Vec<_>>();
        let actor = AdmittedActorContext::new(
            ActorId::new("projection-worker-fixture").expect("actor"),
            ActorKind::Service,
            TenantScope::Global,
            None,
        );
        let mut partition = PartitionKeyBuilder::new(AggregateTypeId::first());
        partition.push_i64(1).expect("partition component");
        let partition_hash =
            hash_partition_key(partition.finish().expect("partition key").as_bytes());
        let dependencies = StoredReadDependenciesV1::from_live(
            &ReadDependencies::new(Vec::new()).expect("empty dependencies"),
        )
        .expect("stored dependencies");
        StoredCommitRecordV1::new(
            sequence,
            RequestId::from_bytes(evaluator_uuid_bytes(
                u8::try_from(sequence.get()).unwrap_or(0x21),
            ))
            .expect("request"),
            plan,
            CanonicalInputHash::from_bytes([0x41; 32]),
            actor,
            LogicalTime::new(Timestamp::new(2 * 86_400, 123).expect("logical time")),
            partition_hash,
            Vec::new(),
            dependencies,
            Vec::new(),
            events,
            DeclaredOutcome::new(
                OutcomeId::first(),
                CanonicalRecord::new(Vec::new()).expect("outcome payload"),
            )
            .expect("outcome"),
            ProvenanceId::from_bytes(evaluator_uuid_bytes(
                u8::try_from(sequence.get())
                    .unwrap_or(0x21)
                    .wrapping_add(0x40),
            ))
            .expect("provenance"),
            event_ids,
            DurabilityMode::Memory,
        )
        .expect("stored commit")
    }

    #[test]
    fn bootstrap_projection_replays_real_events_and_independently_validates_semantics() {
        use riffdb_storage_api::{
            ChangelogLineageV3, LeadershipEpochV1, ReplicationSourceHoldIdV1,
        };
        let fixture = evaluator_fixture();
        let (path, mut ports) = operational_fixture("bootstrap-projection-events", true);
        let generation = ProjectionGeneration::first();
        let initial = StoredProjectionControlV1::new(
            fixture.schema.identity().clone(),
            generation,
            None,
            Some(riffdb_storage_api::ProjectionGenerationPosition::new(
                generation,
                FrontierPosition::BeforeFirst,
            )),
            None,
            ProjectionLifecycleV1::CatchingUp,
            None,
        )
        .unwrap();
        install_control(&ports, fixture.schema.identity(), &initial);
        // Includes filtered events, a zero-update commit, repeated groups, and a
        // negative amount: byte equality alone cannot prove these semantics.
        let values: &[&[(i64, i64)]] = &[&[(10, 7), (20, 999)], &[], &[(10, -2), (10, 6)]];
        let mut expected = initial;
        for (index, values) in values.iter().enumerate() {
            let commit = evaluator_commit(
                &fixture,
                CommitSequence::new(index as u64 + 1).unwrap(),
                values,
            );
            seed_commit(&ports, &commit);
            let request = evaluate_and_prepare_projection_commit(
                &fixture.resolved,
                fixture.schema.clone(),
                generation,
                &commit,
                &ports,
            )
            .unwrap();
            let ProjectionApplyResult::Applied { control, .. } =
                ports.apply_projection(&request).unwrap()
            else {
                panic!("source apply");
            };
            expected = control;
        }
        let command_directory = ports
            .begin_composite_read()
            .unwrap()
            .locator_capability()
            .require_complete()
            .unwrap()
            .clone();
        crate::changelog_v3_activation::activate_validated(
            ports.shared.database.begin_write().unwrap(),
            ChangelogLineageV3::new(database_id(), 1, LeadershipEpochV1::initial()).unwrap(),
            riffdb_types::DualFrontier::new(Some(CommitSequence::new(3).unwrap()), None),
        )
        .unwrap();
        bind_activated_fixture(&ports, command_directory);
        let directory = path.0.parent().unwrap();
        let source = ports
            .prepare_replication_bootstrap_v3(
                &directory.join("source-transfer"),
                ReplicationSourceHoldIdV1::new([0x7a; 16]).unwrap(),
            )
            .unwrap();
        let manifest = source.manifest();
        let mut receiver =
            crate::RedbBootstrapStage::create(&directory.join("receiver-transfer"), manifest)
                .unwrap();
        for ordinal in 1..=manifest.page_count() {
            receiver
                .append(&source.read_page(ordinal).unwrap().encode().unwrap())
                .unwrap();
        }
        let mut materializer = crate::RedbBootstrapMaterializer::create(
            &directory.join("candidate"),
            receiver.into_materialization_input().unwrap(),
        )
        .unwrap();
        while materializer.copy_next_page().unwrap().is_some() {}
        let mut candidate = materializer
            .finish(
                riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                    .unwrap(),
            )
            .unwrap();
        let head = FrontierPosition::AppliedThrough(CommitSequence::new(3).unwrap());
        let limit = ProjectionRecoveryPageLimit::new(NonZeroU16::new(1).unwrap()).unwrap();
        assert!(matches!(
            validate_projection_generation(
                &candidate,
                &fixture.resolved,
                fixture.schema.clone(),
                &expected,
                head,
                generation,
                limit
            )
            .unwrap(),
            ProjectionGenerationValidationOutcome::Finding(_)
                | ProjectionGenerationValidationOutcome::FenceChanged
        ));
        let mut scan = CommitScanRequest::initial(StorageScanLimit::new(1).unwrap());
        loop {
            let page = candidate.scan_commits(scan).unwrap();
            for item in page.records() {
                let request = evaluate_and_prepare_projection_commit(
                    &fixture.resolved,
                    fixture.schema.clone(),
                    generation,
                    item.value(),
                    &candidate,
                )
                .unwrap();
                candidate
                    .rebuild_projection_commit(&expected, &request)
                    .unwrap();
            }
            match page {
                CommitScanPageV1::Page {
                    next_after,
                    inclusive_upper: FrontierPosition::AppliedThrough(upper),
                    ..
                } => scan = CommitScanRequest::continuing(next_after, upper, scan.limit()).unwrap(),
                CommitScanPageV1::ExactEnd { .. } => break,
                _ => panic!("nonempty page requires head"),
            }
        }
        assert!(matches!(
            validate_projection_generation(
                &candidate,
                &fixture.resolved,
                fixture.schema.clone(),
                &expected,
                head,
                generation,
                limit
            )
            .unwrap(),
            ProjectionGenerationValidationOutcome::Clean(_)
                | ProjectionGenerationValidationOutcome::FenceChanged
        ));
        let keys = [10, 20].map(|group| {
            fixture
                .schema
                .group_key(generation, &[CanonicalValue::I64(group)])
                .unwrap()
        });
        let snapshot = candidate
            .read_apply_snapshot(
                &ProjectionApplySnapshotRequest::new(
                    fixture.schema.clone(),
                    generation,
                    keys.to_vec(),
                )
                .unwrap(),
            )
            .unwrap();
        let ProjectionApplyRowObservation::Present(row) = &snapshot.rows()[0] else {
            panic!("group 10");
        };
        let expected_measures = CanonicalRecord::new(
            fixture
                .measure_fields
                .iter()
                .map(|(field, count)| {
                    (
                        *field,
                        if *count {
                            CanonicalValue::U64(3)
                        } else {
                            CanonicalValue::I64(11)
                        },
                    )
                })
                .collect(),
        )
        .unwrap();
        assert_eq!(row.measures(), &expected_measures);
        assert!(matches!(
            snapshot.rows()[1],
            ProjectionApplyRowObservation::Absent(_)
        ));
        drop(candidate);
        // A valid checksum and matching source frontier do not prove the measures.
        // Reopening construction still verifies authority; the independent engine
        // must refuse this otherwise well-formed derived row before publication.
        let database = redb::Database::open(directory.join("candidate/follower.redb")).unwrap();
        let write = database.begin_write().unwrap();
        let forged = StoredProjectionStateV1::new(
            &fixture.schema,
            keys[0].clone(),
            CanonicalRecord::new(
                fixture
                    .measure_fields
                    .iter()
                    .map(|(field, count)| {
                        (
                            *field,
                            if *count {
                                CanonicalValue::U64(3)
                            } else {
                                CanonicalValue::I64(999)
                            },
                        )
                    })
                    .collect(),
            )
            .unwrap(),
            CommitSequence::new(3).unwrap(),
        )
        .unwrap();
        write
            .open_table(PROJECTION_STATE)
            .unwrap()
            .insert(
                encode_projection_group_key(forged.key()),
                encode_projection_state_v1(&forged).unwrap().as_bytes(),
            )
            .unwrap();
        write.commit().unwrap();
        drop(database);
        let input = crate::RedbBootstrapStage::open(&directory.join("receiver-transfer"), manifest)
            .unwrap()
            .into_materialization_input()
            .unwrap();
        let candidate = crate::RedbBootstrapMaterializer::open(&directory.join("candidate"), input)
            .unwrap()
            .finish(
                riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                    .unwrap(),
            )
            .unwrap();
        assert!(matches!(
            validate_projection_generation(
                &candidate,
                &fixture.resolved,
                fixture.schema.clone(),
                &expected,
                head,
                generation,
                limit
            )
            .unwrap(),
            ProjectionGenerationValidationOutcome::Finding(_)
                | ProjectionGenerationValidationOutcome::FenceChanged
        ));
    }

    fn reopen_manual(directory: &std::path::Path) -> crate::RedbBootstrapCandidate {
        let manifest = riffdb_storage_api::ReplicationBootstrapManifestV1::decode(
            &std::fs::read(directory.join("manifest.bin")).unwrap(),
        )
        .unwrap();
        let input = crate::RedbBootstrapStage::open(&directory.join("receiver-transfer"), manifest)
            .unwrap()
            .into_materialization_input()
            .unwrap();
        crate::RedbBootstrapMaterializer::open(&directory.join("candidate"), input)
            .unwrap()
            .finish(
                riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                    .unwrap(),
            )
            .unwrap()
    }

    #[test]
    fn bootstrap_projection_process_child() {
        let Some(directory) = std::env::var_os("RIFFDB_BOOTSTRAP_PROJECTION_PATH") else {
            return;
        };
        let directory = std::path::Path::new(&directory);
        let expected = crate::codec::decode_projection_control_v1(
            &std::fs::read(directory.join("control.bin")).unwrap(),
        )
        .unwrap()
        .into_parts()
        .0;
        let mut candidate = reopen_manual(directory);
        let schema = recovery_projection_schema();
        let generation = ProjectionGeneration::first();
        let key = schema
            .group_key(generation, &[CanonicalValue::string("group-a").unwrap()])
            .unwrap();
        let request = ProjectionApplyRequestV1::new(
            schema.clone(),
            generation,
            CommitSequence::first(),
            FrontierPosition::BeforeFirst,
            vec![
                ProjectionRowUpdateV1::new(
                    &schema,
                    key,
                    ProjectionRowPrior::Absent,
                    recovery_measures(1),
                )
                .unwrap(),
            ],
        )
        .unwrap();
        candidate
            .rebuild_projection_commit(&expected, &request)
            .unwrap();
        panic!("requested rebuild crash did not fire");
    }

    #[test]
    fn bootstrap_projection_crashes_keep_rows_and_markers_atomic_and_resume_without_double_apply() {
        for edge in ["derived-staged", "derived-committed"] {
            let ManualBootstrap {
                path,
                ports,
                candidate,
                expected,
                requests,
            } = manual_bootstrap();
            let directory = path.0.parent().unwrap();
            std::fs::write(
                directory.join("manifest.bin"),
                candidate.manifest().encode().unwrap(),
            )
            .unwrap();
            std::fs::write(
                directory.join("control.bin"),
                encode_projection_control_v1(&expected).unwrap().as_bytes(),
            )
            .unwrap();
            drop(candidate);
            let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "derived::tests::bootstrap_projection::tests::bootstrap_projection_process_child",
                "--nocapture",
            ])
            .env("RIFFDB_BOOTSTRAP_PROJECTION_PATH", directory)
            .env("RIFFDB_BOOTSTRAP_PROJECTION_EDGE", edge)
            .status()
            .unwrap();
            assert_eq!(status.code(), Some(93), "edge {edge}");
            let mut candidate = reopen_manual(directory);
            let request = ProjectionApplySnapshotRequest::new(
                requests[0].schema().clone(),
                requests[0].generation(),
                vec![requests[0].row_updates()[0].key().clone()],
            )
            .unwrap();
            let snapshot = candidate.read_apply_snapshot(&request).unwrap();
            assert_eq!(
                snapshot.expected_frontier(),
                if edge == "derived-staged" {
                    FrontierPosition::BeforeFirst
                } else {
                    FrontierPosition::AppliedThrough(CommitSequence::first())
                }
            );
            assert_eq!(
                matches!(
                    snapshot.rows()[0],
                    ProjectionApplyRowObservation::Present(_)
                ),
                edge == "derived-committed"
            );
            candidate
                .rebuild_projection_commit(&expected, &requests[0])
                .unwrap();
            candidate
                .rebuild_projection_commit(&expected, &requests[1])
                .unwrap();
            let rebuilt = candidate.read_apply_snapshot(&request).unwrap();
            let source = ports.read_apply_snapshot(&request).unwrap();
            assert_eq!(rebuilt, source);
        }
    }

    #[test]
    fn bootstrap_projection_rejects_gaps_stale_controls_and_changed_retries_without_partial_writes()
    {
        for violation in ["gap", "control", "retry", "frontier", "prior"] {
            let ManualBootstrap {
                path,
                ports: _,
                mut candidate,
                expected,
                requests,
            } = manual_bootstrap();
            let directory = path.0.parent().unwrap();
            std::fs::write(
                directory.join("manifest.bin"),
                candidate.manifest().encode().unwrap(),
            )
            .unwrap();
            let mut wrong = requests[0].clone();
            let mut control = expected.clone();
            match violation {
                "gap" => wrong = requests[1].clone(),
                "control" => {
                    control = StoredProjectionControlV1::new(
                        expected.identity().clone(),
                        ProjectionGeneration::first(),
                        None,
                        Some(riffdb_storage_api::ProjectionGenerationPosition::new(
                            ProjectionGeneration::first(),
                            FrontierPosition::BeforeFirst,
                        )),
                        None,
                        ProjectionLifecycleV1::CatchingUp,
                        None,
                    )
                    .unwrap()
                }
                "retry" => {
                    candidate
                        .rebuild_projection_commit(&expected, &requests[0])
                        .unwrap();
                    wrong = ProjectionApplyRequestV1::new(
                        wrong.schema().clone(),
                        wrong.generation(),
                        wrong.sequence(),
                        wrong.expected_frontier(),
                        vec![
                            ProjectionRowUpdateV1::new(
                                wrong.schema(),
                                wrong.row_updates()[0].key().clone(),
                                ProjectionRowPrior::Absent,
                                recovery_measures(999),
                            )
                            .unwrap(),
                        ],
                    )
                    .unwrap();
                }
                "frontier" => {
                    wrong = ProjectionApplyRequestV1::new(
                        wrong.schema().clone(),
                        wrong.generation(),
                        CommitSequence::new(3).unwrap(),
                        FrontierPosition::AppliedThrough(CommitSequence::new(2).unwrap()),
                        vec![],
                    )
                    .unwrap()
                }
                "prior" => {
                    candidate
                        .rebuild_projection_commit(&expected, &requests[0])
                        .unwrap();
                    wrong = ProjectionApplyRequestV1::new(
                        wrong.schema().clone(),
                        wrong.generation(),
                        requests[1].sequence(),
                        requests[1].expected_frontier(),
                        vec![
                            ProjectionRowUpdateV1::new(
                                wrong.schema(),
                                wrong.row_updates()[0].key().clone(),
                                ProjectionRowPrior::Absent,
                                recovery_measures(999),
                            )
                            .unwrap(),
                        ],
                    )
                    .unwrap();
                }
                _ => unreachable!(),
            }
            assert_eq!(
                candidate
                    .rebuild_projection_commit(&control, &wrong)
                    .unwrap_err()
                    .kind(),
                StorageErrorKind::CorruptData,
                "{violation}"
            );
            assert!(
                candidate
                    .rebuild_projection_commit(&expected, &requests[0])
                    .is_err(),
                "failure fuses owner"
            );
            drop(candidate);
            let mut candidate = reopen_manual(directory);
            candidate
                .rebuild_projection_commit(&expected, &requests[0])
                .unwrap();
            candidate
                .rebuild_projection_commit(&expected, &requests[1])
                .unwrap();
        }
    }

    // req: PRJ-001, PRJ-002, PRJ-003, PRJ-004, PRJ-005
    #[test]
    fn event_projection_supports_min_max_mean_temporal_keys_and_trailing_range_scans() {
        use riffdb_storage_api::{ProjectionComponentBound, ProjectionComponentRange};

        const TRACE_ROLLUP_CONTRACT: &str = r#"
contract TraceRollupContract version 1 {
  entity Trace {
    key (org_id: i64, trace_id: i64)
    field seen: u64
  }

  event SpanRecorded {
    org_id: i64
    recorded_at: timestamp
    latency_ms: i64
  }

  aggregate Traces {
    root Trace
    partition_by org_id
    conflict_key (org_id, trace_id)
  }

  command RecordSpan {
    input request_key: string<128>
    input org_id: i64
    input trace_id: i64
    input recorded_at: timestamp
    input latency_ms: i64
    idempotency_key request_key
    create Trace(org_id, trace_id) as trace else Exists { trace_id: trace_id }
    set trace.seen = 1
    emit SpanRecorded { org_id: org_id, recorded_at: recorded_at, latency_ms: latency_ms }
    return Recorded { trace: trace }
  }

  projection HourlyLatency {
    source event SpanRecorded
    key (org_id, day(recorded_at), hour(recorded_at))
    measure span_count = count()
    measure total_latency = sum(latency_ms)
    measure min_latency = min(latency_ms)
    measure max_latency = max(latency_ms)
    measure mean_latency = mean(latency_ms)
    frontier transactionally_ordered
  }
}
"#;

        let compiled = compile_contract_source(TRACE_ROLLUP_CONTRACT).expect("rollup contract");
        let bundle = ValidatedContractBundle::from_compiler_bundle(compiled)
            .expect("validated rollup bundle");
        let stored = bundle.to_stored().expect("stored rollup bundle");
        let repository = ProjectionCatalogRepository {
            active: ActiveCatalogPointerV1::from_bundle(&stored),
            bundle: stored,
        };
        let active = ActiveCatalogSnapshot::read(&repository)
            .expect("catalog read")
            .expect("active catalog");
        let projection = bundle
            .bundle()
            .projections()
            .first()
            .expect("projection plan");
        let identity = ProjectionIdentity::new(
            bundle.lineage().clone(),
            projection.projection_id(),
            projection.plan_hash(),
        );
        let resolved = active
            .resolve_projection(&identity)
            .expect("resolved projection");
        let schema = CheckedProjectionSchema::new(
            bundle
                .bundle()
                .bound_projection_group_schema(projection.projection_id())
                .expect("bound group schema"),
        );
        let event = bundle
            .bundle()
            .schema()
            .event(projection.source_event())
            .expect("source event");
        let field = |name: &str| {
            event
                .payload()
                .fields()
                .iter()
                .find(|f| f.name() == name)
                .map(|f| f.id())
                .expect("event field")
        };
        let org_field = field("org_id");
        let recorded_at_field = field("recorded_at");
        let latency_field = field("latency_ms");

        let (_path, mut ports) = operational_fixture("event-projection-rollup-range", true);
        let generation = ProjectionGeneration::first();
        let initial = StoredProjectionControlV1::new(
            schema.identity().clone(),
            generation,
            None,
            Some(riffdb_storage_api::ProjectionGenerationPosition::new(
                generation,
                FrontierPosition::BeforeFirst,
            )),
            None,
            ProjectionLifecycleV1::CatchingUp,
            None,
        )
        .unwrap();
        install_control(&ports, schema.identity(), &initial);

        let command = bundle.bundle().commands().first().expect("command");
        let plan = ExecutablePlanRef::new(
            bundle.lineage().clone(),
            bundle.contract_version(),
            bundle.bundle_hash(),
            command.command_id(),
            command.plan_hash(),
        );
        let make_commit = |seq: u64, spans: &[(i64, i64, i64)]| {
            let sequence = CommitSequence::new(seq).unwrap();
            let events = spans
                .iter()
                .enumerate()
                .map(|(ordinal, (org, ts_sec, latency))| {
                    let event_id = EventId::new(sequence, u32::try_from(ordinal).unwrap());
                    let payload = CanonicalRecord::new(vec![
                        (org_field, CanonicalValue::I64(*org)),
                        (
                            recorded_at_field,
                            CanonicalValue::Timestamp(Timestamp::new(*ts_sec, 0).unwrap()),
                        ),
                        (latency_field, CanonicalValue::I64(*latency)),
                    ])
                    .unwrap();
                    let event_type = resolved.projection_plan().source_event();
                    let event_hash = derive_event_hash_v1(event_id, event_type, &payload).unwrap();
                    StoredDurableEventV1::new(event_id, event_type, payload, event_hash).unwrap()
                })
                .collect::<Vec<_>>();
            let event_ids = events
                .iter()
                .map(StoredDurableEventV1::event_id)
                .collect::<Vec<_>>();
            let actor = AdmittedActorContext::new(
                ActorId::new("projection-rollup-test").unwrap(),
                ActorKind::Service,
                TenantScope::Global,
                None,
            );
            let mut partition = PartitionKeyBuilder::new(AggregateTypeId::first());
            partition.push_i64(7).unwrap();
            let partition_hash = hash_partition_key(partition.finish().unwrap().as_bytes());
            let dependencies =
                StoredReadDependenciesV1::from_live(&ReadDependencies::new(Vec::new()).unwrap())
                    .unwrap();
            StoredCommitRecordV1::new(
                sequence,
                RequestId::from_bytes(evaluator_uuid_bytes(u8::try_from(seq).unwrap())).unwrap(),
                plan.clone(),
                CanonicalInputHash::from_bytes([0x42; 32]),
                actor,
                LogicalTime::new(Timestamp::new(1_767_323_700, 0).unwrap()),
                partition_hash,
                Vec::new(),
                dependencies,
                Vec::new(),
                events,
                DeclaredOutcome::new(
                    OutcomeId::first(),
                    CanonicalRecord::new(Vec::new()).unwrap(),
                )
                .unwrap(),
                ProvenanceId::from_bytes(evaluator_uuid_bytes(u8::try_from(seq + 32).unwrap()))
                    .unwrap(),
                event_ids,
                DurabilityMode::Memory,
            )
            .unwrap()
        };

        // 2026-01-02T03:00:00Z = 1_767_322_800, 04:00:00Z = 1_767_326_400, 05:00:00Z = 1_767_330_000
        let commit1 = make_commit(
            1,
            &[
                (7, 1_767_323_700, 10),
                (7, 1_767_324_000, 30),
                (7, 1_767_327_000, 50),
            ],
        );
        let commit2 = make_commit(2, &[(7, 1_767_325_500, 20), (7, 1_767_330_300, 100)]);

        let mut latest_control = initial;
        for commit in [&commit1, &commit2] {
            seed_commit(&ports, commit);
            let request = evaluate_and_prepare_projection_commit(
                &resolved,
                schema.clone(),
                generation,
                commit,
                &ports,
            )
            .unwrap();
            let ProjectionApplyResult::Applied { control, .. } =
                ports.apply_projection(&request).unwrap()
            else {
                panic!("projection apply must succeed");
            };
            latest_control = control;
        }

        let ProjectionControlResult::Updated(_) = ports
            .transition_projection_control(ProjectionControlOperation::PublishCandidate {
                expected: latest_control,
            })
            .unwrap()
        else {
            panic!("publish candidate must succeed");
        };

        let day_val = CanonicalValue::Timestamp(
            Timestamp::new(1_767_322_800_i64.div_euclid(86_400) * 86_400, 0).unwrap(),
        );
        let hour_03 = CanonicalValue::Timestamp(Timestamp::new(1_767_322_800, 0).unwrap());
        let hour_04 = CanonicalValue::Timestamp(Timestamp::new(1_767_326_400, 0).unwrap());
        let hour_05 = CanonicalValue::Timestamp(Timestamp::new(1_767_330_000, 0).unwrap());

        let range = ProjectionComponentRange::new(
            Some(ProjectionComponentBound::Included(hour_03.clone())),
            Some(ProjectionComponentBound::Excluded(hour_05)),
        )
        .unwrap();
        let selector = ProjectionQuerySelector::with_trailing_range(
            schema.clone(),
            vec![CanonicalValue::I64(7), day_val.clone()],
            range,
        )
        .unwrap();
        let query =
            ProjectionQueryRequest::new(selector, NonZeroU16::new(10).unwrap(), None).unwrap();
        let ProjectionQueryResult::Ready { rows, .. } = ports.query_projection(&query).unwrap()
        else {
            panic!("published projection must be ready");
        };
        assert_eq!(
            rows.len(),
            2,
            "only 03:00 and 04:00 buckets match [03:00, 05:00)"
        );

        let expected_key_03 = schema
            .group_key(
                generation,
                &[CanonicalValue::I64(7), day_val.clone(), hour_03],
            )
            .expect("encode key 03");
        assert_eq!(rows[0].value().key(), &expected_key_03);
        let measure_val = |row_idx: usize, name: &str| {
            let measure_id = projection
                .measures()
                .iter()
                .find(|m| m.field().name() == name)
                .expect("measure")
                .field()
                .id();
            rows[row_idx]
                .value()
                .measures()
                .fields()
                .iter()
                .find(|(id, _)| *id == measure_id)
                .map(|(_, v)| v.clone())
                .expect("measure value")
        };
        assert_eq!(measure_val(0, "span_count"), CanonicalValue::U64(3));
        assert_eq!(measure_val(0, "total_latency"), CanonicalValue::I64(60));
        assert_eq!(measure_val(0, "min_latency"), CanonicalValue::I64(10));
        assert_eq!(measure_val(0, "max_latency"), CanonicalValue::I64(30));
        assert_eq!(measure_val(0, "mean_latency"), CanonicalValue::I64(20));

        let expected_key_04 = schema
            .group_key(generation, &[CanonicalValue::I64(7), day_val, hour_04])
            .expect("encode key 04");
        assert_eq!(rows[1].value().key(), &expected_key_04);
        assert_eq!(measure_val(1, "span_count"), CanonicalValue::U64(1));
        assert_eq!(measure_val(1, "total_latency"), CanonicalValue::I64(50));
        assert_eq!(measure_val(1, "min_latency"), CanonicalValue::I64(50));
        assert_eq!(measure_val(1, "max_latency"), CanonicalValue::I64(50));
        assert_eq!(measure_val(1, "mean_latency"), CanonicalValue::I64(50));
    }

    // req: PRJ-001, PRJ-004
    #[test]
    fn projection_mean_accumulators_match_single_and_split_commits_reopen_and_refuse_legacy_v1() {
        const MEAN_ONLY_CONTRACT: &str = r#"
contract MeanOnlyRollup version 1 {
  entity Sample {
    key (org_id: i64, sample_id: i64)
    field seen: u64
  }

  event SampleRecorded {
    org_id: i64
    amount: i64
    rate: decimal<10,2>
    price: money<USD>
  }

  aggregate Samples {
    root Sample
    partition_by org_id
    conflict_key (org_id, sample_id)
  }

  command RecordSample {
    input request_key: string<128>
    input org_id: i64
    input sample_id: i64
    input amount: i64
    input rate: decimal<10,2>
    input price: money<USD>
    idempotency_key request_key
    create Sample(org_id, sample_id) as sample else Exists { sample_id: sample_id }
    set sample.seen = 1
    emit SampleRecorded { org_id: org_id, amount: amount, rate: rate, price: price }
    return Recorded { sample: sample }
  }

  projection OrgMeans {
    source event SampleRecorded
    key (org_id)
    measure avg_amount = mean(amount)
    measure avg_rate = mean(rate)
    measure avg_price = mean(price)
    frontier transactionally_ordered
  }
}
"#;
        let compiled = compile_contract_source(MEAN_ONLY_CONTRACT).expect("mean-only contract");
        let bundle = ValidatedContractBundle::from_compiler_bundle(compiled)
            .expect("validated mean-only bundle");
        let stored = bundle.to_stored().expect("stored mean-only bundle");
        let repository = ProjectionCatalogRepository {
            active: ActiveCatalogPointerV1::from_bundle(&stored),
            bundle: stored,
        };
        let active = ActiveCatalogSnapshot::read(&repository)
            .expect("catalog read")
            .expect("active catalog");
        let projection = bundle.bundle().projections().first().expect("projection");
        let identity = ProjectionIdentity::new(
            bundle.lineage().clone(),
            projection.projection_id(),
            projection.plan_hash(),
        );
        let resolved = active.resolve_projection(&identity).expect("resolved");
        let schema = CheckedProjectionSchema::new(
            bundle
                .bundle()
                .bound_projection_group_schema(projection.projection_id())
                .expect("bound group schema"),
        );
        let event = bundle
            .bundle()
            .schema()
            .event(projection.source_event())
            .expect("source event");
        let field = |name: &str| {
            event
                .payload()
                .fields()
                .iter()
                .find(|f| f.name() == name)
                .map(|f| f.id())
                .expect("event field")
        };
        let org_field = field("org_id");
        let amount_field = field("amount");
        let rate_field = field("rate");
        let price_field = field("price");
        let spec = riffdb_types::DecimalSpec::new(10, 2).unwrap();
        let money_spec = riffdb_types::DecimalSpec::new(38, 2).unwrap();
        let usd = riffdb_types::CurrencyCode::new("USD").unwrap();
        let command = bundle.bundle().commands().first().expect("command");
        let plan = ExecutablePlanRef::new(
            bundle.lineage().clone(),
            bundle.contract_version(),
            bundle.bundle_hash(),
            command.command_id(),
            command.plan_hash(),
        );
        let make_commit = |seq: u64, samples: &[(i64, i64, i128, i128)]| {
            let sequence = CommitSequence::new(seq).unwrap();
            let events = samples
                .iter()
                .enumerate()
                .map(|(ordinal, (org, amount, rate_coeff, price_coeff))| {
                    let event_id = EventId::new(sequence, u32::try_from(ordinal).unwrap());
                    let payload = CanonicalRecord::new(vec![
                        (org_field, CanonicalValue::I64(*org)),
                        (amount_field, CanonicalValue::I64(*amount)),
                        (
                            rate_field,
                            CanonicalValue::Decimal(
                                riffdb_types::Decimal::new(spec, *rate_coeff).unwrap(),
                            ),
                        ),
                        (
                            price_field,
                            CanonicalValue::Money(riffdb_types::Money::new(
                                usd,
                                riffdb_types::Decimal::new(money_spec, *price_coeff).unwrap(),
                            )),
                        ),
                    ])
                    .unwrap();
                    let event_type = resolved.projection_plan().source_event();
                    let event_hash = derive_event_hash_v1(event_id, event_type, &payload).unwrap();
                    StoredDurableEventV1::new(event_id, event_type, payload, event_hash).unwrap()
                })
                .collect::<Vec<_>>();
            let event_ids = events.iter().map(StoredDurableEventV1::event_id).collect();
            let actor = AdmittedActorContext::new(
                ActorId::new("mean-accumulator-test").unwrap(),
                ActorKind::Service,
                TenantScope::Global,
                None,
            );
            let mut partition = PartitionKeyBuilder::new(AggregateTypeId::first());
            partition.push_i64(1).unwrap();
            let partition_hash = hash_partition_key(partition.finish().unwrap().as_bytes());
            let dependencies =
                StoredReadDependenciesV1::from_live(&ReadDependencies::new(Vec::new()).unwrap())
                    .unwrap();
            StoredCommitRecordV1::new(
                sequence,
                RequestId::from_bytes(evaluator_uuid_bytes(u8::try_from(seq).unwrap())).unwrap(),
                plan.clone(),
                CanonicalInputHash::from_bytes([0x55; 32]),
                actor,
                LogicalTime::new(Timestamp::new(1_767_323_700, 0).unwrap()),
                partition_hash,
                Vec::new(),
                dependencies,
                Vec::new(),
                events,
                DeclaredOutcome::new(
                    OutcomeId::first(),
                    CanonicalRecord::new(Vec::new()).unwrap(),
                )
                .unwrap(),
                ProvenanceId::from_bytes(evaluator_uuid_bytes(u8::try_from(seq + 64).unwrap()))
                    .unwrap(),
                event_ids,
                DurabilityMode::Memory,
            )
            .unwrap()
        };

        let run_scenario = |label: &str, batches: &[&[(i64, i64, i128, i128)]]| {
            let (_path, mut ports) = operational_fixture(label, true);
            let generation = ProjectionGeneration::first();
            let initial = StoredProjectionControlV1::new(
                schema.identity().clone(),
                generation,
                None,
                Some(riffdb_storage_api::ProjectionGenerationPosition::new(
                    generation,
                    FrontierPosition::BeforeFirst,
                )),
                None,
                ProjectionLifecycleV1::CatchingUp,
                None,
            )
            .unwrap();
            install_control(&ports, schema.identity(), &initial);
            let mut latest_control = initial;
            for (idx, batch) in batches.iter().enumerate() {
                let commit = make_commit((idx as u64) + 1, batch);
                seed_commit(&ports, &commit);
                let request = evaluate_and_prepare_projection_commit(
                    &resolved,
                    schema.clone(),
                    generation,
                    &commit,
                    &ports,
                )
                .unwrap();
                let ProjectionApplyResult::Applied { control, .. } =
                    ports.apply_projection(&request).unwrap()
                else {
                    panic!("apply must succeed");
                };
                latest_control = control;
            }
            let ProjectionControlResult::Updated(_) = ports
                .transition_projection_control(ProjectionControlOperation::PublishCandidate {
                    expected: latest_control,
                })
                .unwrap()
            else {
                panic!("publish must succeed");
            };
            let selector = ProjectionQuerySelector::new(schema.clone(), vec![]).unwrap();
            let query =
                ProjectionQueryRequest::new(selector, NonZeroU16::new(16).unwrap(), None).unwrap();
            let ProjectionQueryResult::Ready { rows, .. } = ports.query_projection(&query).unwrap()
            else {
                panic!("projection must be ready");
            };
            rows.into_iter()
                .map(|item| item.value().clone())
                .collect::<Vec<_>>()
        };

        // Group 1: (1, 2, 3) -> 2; Group 2: (10, 10, 10, 40) -> 17; Group 3: (-1, -2, -2) -> -1
        let single_rows = run_scenario(
            "mean-single-commit",
            &[&[
                (1, 1, 1, 1001),
                (1, 2, 2, 1002),
                (1, 3, 3, 1003),
                (2, 10, 10, 1000),
                (2, 10, 10, 1000),
                (2, 10, 10, 1000),
                (2, 40, 40, 4000),
                (3, -1, -1, -101),
                (3, -2, -2, -102),
                (3, -2, -2, -102),
            ][..]],
        );
        let split_rows = run_scenario(
            "mean-split-commits",
            &[
                &[(1, 1, 1, 1001), (2, 10, 10, 1000), (3, -1, -1, -101)][..],
                &[(1, 2, 2, 1002), (2, 10, 10, 1000), (3, -2, -2, -102)][..],
                &[(1, 3, 3, 1003), (2, 10, 10, 1000), (3, -2, -2, -102)][..],
                &[(2, 40, 40, 4000)][..],
            ],
        );

        assert_eq!(single_rows.len(), 3);
        assert_eq!(split_rows.len(), 3);
        for (single, split) in single_rows.iter().zip(&split_rows) {
            assert_eq!(single.key(), split.key());
            assert_eq!(single.measures(), split.measures());
            assert_eq!(single.mean_accumulators(), split.mean_accumulators());
            assert_eq!(single.mean_accumulators().len(), 3);
        }
        let measure = |row: &StoredProjectionStateV1, name: &str| {
            let id = projection
                .measures()
                .iter()
                .find(|m| m.field().name() == name)
                .unwrap()
                .field()
                .id();
            row.measures()
                .fields()
                .iter()
                .find(|(f, _)| *f == id)
                .unwrap()
                .1
                .clone()
        };
        assert_eq!(
            measure(&split_rows[0], "avg_amount"),
            CanonicalValue::I64(2)
        );
        assert_eq!(
            measure(&split_rows[0], "avg_rate"),
            CanonicalValue::Decimal(riffdb_types::Decimal::new(spec, 2).unwrap())
        );
        assert_eq!(
            measure(&split_rows[0], "avg_price"),
            CanonicalValue::Money(riffdb_types::Money::new(
                usd,
                riffdb_types::Decimal::new(money_spec, 1002).unwrap()
            ))
        );
        assert_eq!(
            measure(&split_rows[1], "avg_amount"),
            CanonicalValue::I64(17)
        );
        assert_eq!(
            measure(&split_rows[2], "avg_amount"),
            CanonicalValue::I64(-1)
        );

        // Verify StoredProjectionStateV2 wire encoding and old-reader refusal (`ADR-0360`).
        let encoded_v2 =
            riffdb_storage_api::encode_projection_state_v1(&split_rows[0]).expect("encode v2");
        let old_schemas: Vec<_> = riffdb_proto::durable::READABLE_RECORD_SCHEMAS
            .iter()
            .copied()
            .filter(|s| s.record_type() != "riffdb.storage.v1.StoredProjectionStateV2")
            .collect();
        let old_registry = riffdb_proto::envelope::RecordRegistry::new(&old_schemas).unwrap();
        assert!(
            old_registry.decode(encoded_v2.as_bytes()).is_err(),
            "older readers without StoredProjectionStateV2 must fail closed"
        );
        let decoded_v2 =
            riffdb_storage_api::decode_projection_state_v1(encoded_v2.as_bytes(), &schema)
                .expect("current reader decodes V2");
        assert_eq!(decoded_v2.value(), &split_rows[0]);

        // Verify legacy V1 mean-bearing row (without exact accumulators) fails closed on incremental update.
        let legacy_v1_row = StoredProjectionStateV1::new(
            &schema,
            split_rows[0].key().clone(),
            split_rows[0].measures().clone(),
            CommitSequence::first(),
        )
        .expect("construct legacy V1 row without accumulators");
        let next_commit = make_commit(5, &[(1, 10, 10, 1010)]);
        let evaluated = riffdb_projection::evaluate_projection_commit(
            &resolved,
            schema.clone(),
            ProjectionGeneration::first(),
            &next_commit,
        )
        .unwrap();
        struct LegacySnapshotReader(StoredProjectionStateV1);
        impl riffdb_storage_api::ProjectionApplySnapshotReader for LegacySnapshotReader {
            fn read_apply_snapshot(
                &self,
                request: &riffdb_storage_api::ProjectionApplySnapshotRequest,
            ) -> Result<riffdb_storage_api::ProjectionApplySnapshot, StorageError> {
                riffdb_storage_api::ProjectionApplySnapshot::new(
                    request,
                    FrontierPosition::AppliedThrough(CommitSequence::first()),
                    vec![riffdb_storage_api::ProjectionApplyRowObservation::Present(
                        self.0.clone(),
                    )],
                )
                .map_err(|_| StorageError::new(StorageErrorKind::CorruptData, None))
            }
        }
        let err = riffdb_projection::prepare_projection_apply(
            &evaluated,
            &LegacySnapshotReader(legacy_v1_row),
        )
        .expect_err("legacy V1 mean row without accumulators must fail closed");
        assert_eq!(
            err.kind(),
            riffdb_projection::ProjectionEvaluationErrorKind::ProjectionStateIntegrity
        );
    }
}
