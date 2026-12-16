//! Scalar and production-vector views from a real replicated database over TLS.
// req: REP-004, PRJ-005, PRJ-006, PRJ-008, PRJ-009, REC-002

use super::support::*;
use riffdb_client_rust::{
    ApplicationContract, ApplicationUuid, ApplicationValue, BearerCredential, CallMetadata,
    NamedQuery, NamedQueryResult, ProjectedQuery, ProjectedQueryOutcome, ProjectedResponseEncoding,
    QueryOptions, RiffDbClient, StableApplicationClient, app_v1, v1,
};
use riffdb_types::{
    CanonicalVector, CommitSequence, CommitToken, FreshnessPolicy, FrontierPosition,
};
use std::{collections::BTreeMap, time::Duration};

const CONTRACT: &str = include_str!("../../fixtures/vector-exit/documents.riff");
const QUERY: &str = include_str!("../../fixtures/vector-exit/similar_documents.riffq");

pub(super) async fn deploy(client: &mut RiffDbClient, admin: &CallMetadata) -> [u8; 32] {
    let deployed = client
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: request_id(60),
                source: CONTRACT.into(),
                ..Default::default()
            },
            admin,
        )
        .await
        .unwrap();
    let Some(v1::deploy_contract_response::Result::Activated(contract)) = deployed.result else {
        panic!("contract not activated: {deployed:?}")
    };
    let module = client
        .deploy_query_module(
            app_v1::DeployQueryModuleRequest {
                request_id: request_id(61),
                contract: Some(app_v1::ContractSelector {
                    lineage: "VectorDocuments".into(),
                    version: 1,
                    bundle_hash: contract.bundle_hash,
                }),
                module_name: "vectors".into(),
                module_version: 1,
                queries: vec![app_v1::NamedQuerySource {
                    name: "SimilarDocuments".into(),
                    source: QUERY.into(),
                }],
                expected_active: Some(
                    app_v1::deploy_query_module_request::ExpectedActive::AbsentActive(true),
                ),
            },
            admin,
        )
        .await
        .unwrap();
    assert_eq!(
        module.outcome,
        app_v1::QueryModuleDeploymentOutcome::Activated as i32,
        "{module:?}"
    );
    module.module.unwrap().module_hash.try_into().unwrap()
}

pub(super) async fn authority(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    module: [u8; 32],
) -> CallMetadata {
    let bundle = riffdb_contract_compiler::compile_contract_source(CONTRACT).unwrap();
    let entity = &bundle.schema().entities()[0];
    let permission = |permission| v1::CapabilityPermission {
        permission: Some(permission),
    };
    let response = client
        .create_capability(
            v1::CreateCapabilityRequest {
                rotates_capability_id: None,
                request_id: request_id(62),
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: capability_id(62).as_bytes().to_vec(),
                principal_id: "columnar-reader".into(),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: 3600,
                audiences: vec!["replication-process-test".into()],
                grant: Some(v1::CapabilityGrant {
                    tenant_scope: Some(v1::TenantScope {
                        scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                    }),
                    partition_scope: Some(v1::PartitionScope {
                        scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                    }),
                    permissions: vec![
                        permission(v1::capability_permission::Permission::InvokeCommand(
                            v1::LineageScopedStableId {
                                contract_lineage: "VectorDocuments".into(),
                                stable_id: bundle.commands()[0].command_id().get(),
                            },
                        )),
                        permission(v1::capability_permission::Permission::ReadEntity(
                            v1::LineageScopedStableId {
                                contract_lineage: "VectorDocuments".into(),
                                stable_id: entity.id().get(),
                            },
                        )),
                        permission(v1::capability_permission::Permission::ExecuteAdHocQuery(
                            v1::Unit {},
                        )),
                        permission(v1::capability_permission::Permission::ExecuteNamedQuery(
                            v1::NamedQueryPermission {
                                contract_lineage: "VectorDocuments".into(),
                                query_module_hash: module.to_vec(),
                                query_name: "SimilarDocuments".into(),
                            },
                        )),
                        permission(
                            v1::capability_permission::Permission::ApplicationRoleIdentity(
                                vec![0x65; 32],
                            ),
                        ),
                    ],
                    field_visibility: vec![v1::EntityFieldVisibility {
                        contract_lineage: "VectorDocuments".into(),
                        entity_type_id: entity.id().get(),
                        field_ids: entity
                            .record()
                            .fields()
                            .iter()
                            .map(|f| f.id().get())
                            .collect(),
                        secret_field_ids: vec![],
                    }],
                    max_scan_rows: 1000,
                    ..Default::default()
                }),
            },
            admin,
        )
        .await
        .unwrap();
    let Some(v1::create_capability_response::Result::Normal(normal)) = response.result else {
        panic!("normal capability")
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = normal.result else {
        panic!("created capability")
    };
    CallMetadata::authenticated(BearerCredential::new(&created.token).unwrap())
}

pub(super) async fn write(
    client: &mut RiffDbClient,
    caller: &CallMetadata,
    id: u8,
    org: u8,
    title: &str,
    components: [f32; 4],
) -> u64 {
    let request = create_document(id, org, title, components);
    let response = client.execute(request.clone(), caller).await.unwrap();
    assert_eq!(response.outcome_type, "Created");
    assert_eq!(
        response.status,
        v1::execute_command_response::CompletionStatus::Committed as i32
    );
    assert!(!response.provenance_uri.is_empty());
    let mut retry = request;
    retry.request_id = request_id(id + 100);
    let replay = client.execute(retry, caller).await.unwrap();
    assert_eq!(
        replay.status,
        v1::execute_command_response::CompletionStatus::Replayed as i32
    );
    assert_eq!(replay.commit_sequence, response.commit_sequence);
    assert_eq!(replay.outcome, response.outcome);
    response.commit_sequence
}

/// One `CreateEmbeddedDocument` request for document `id` of `org`.
pub(super) fn create_document(
    id: u8,
    org: u8,
    title: &str,
    components: [f32; 4],
) -> v1::ExecuteCommandRequest {
    let mut fields = [
        (
            "idempotency_key",
            v1::value::Kind::StringValue(format!("document-{id}")),
        ),
        ("organization_id", v1::value::Kind::UuidValue(vec![org; 16])),
        ("document_id", v1::value::Kind::UuidValue(vec![id; 16])),
        ("title", v1::value::Kind::StringValue(title.into())),
        ("body", v1::value::Kind::StringValue("body".into())),
        (
            "embedding",
            v1::value::Kind::VectorValue(v1::VectorValue {
                components: components.to_vec(),
            }),
        ),
        (
            "submitted_model",
            v1::value::Kind::StringValue("embed-v1".into()),
        ),
        (
            "submitted_version",
            v1::value::Kind::StringValue("2026-08-21".into()),
        ),
    ]
    .into_iter()
    .map(|(name, kind)| v1::ValueField {
        name: name.into(),
        field_id: None,
        value: Some(v1::Value { kind: Some(kind) }),
    })
    .collect::<Vec<_>>();
    fields.sort_by(|left, right| left.name.cmp(&right.name));
    v1::ExecuteCommandRequest {
        request_id: request_id(id),
        command_name: "CreateEmbeddedDocument".into(),
        expected_contract_version: Some(1),
        input: Some(v1::Value {
            kind: Some(v1::value::Kind::RecordValue(v1::ValueRecord { fields })),
        }),
    }
}

pub(super) async fn nearest(
    client: &mut StableApplicationClient,
    caller: &CallMetadata,
    module: [u8; 32],
    head: u64,
) -> NamedQueryResult {
    let query = NamedQuery::new(
        ApplicationContract::Active,
        "SimilarDocuments",
        Some(module),
        BTreeMap::from([
            (
                "organization_id".into(),
                ApplicationValue::Uuid(ApplicationUuid::from_bytes([0x11; 16])),
            ),
            (
                "query_vector".into(),
                ApplicationValue::Vector(CanonicalVector::new(vec![1.0, 0.0, 0.0, 0.0]).unwrap()),
            ),
            ("k".into(), ApplicationValue::U64(10)),
        ]),
        None,
    )
    .unwrap()
    .with_options(
        QueryOptions::new()
            .read_after_commit(head)
            .at_least_admission_head(),
    )
    .unwrap();
    // The server waits for the token within the query's declared bound
    // (ADR-0412); the test does not retry a freshness refusal.
    client
        .execute_named_query(query, caller)
        .await
        .unwrap_or_else(|error| panic!("nearest read at {head} refused: {error:?}"))
}

pub(super) async fn scalar(
    client: &mut StableApplicationClient,
    caller: &CallMetadata,
    token: CommitToken,
) -> ProjectedQueryOutcome {
    let query = scalar_request(FreshnessPolicy::Causal {
        token,
        max_wait: Duration::from_secs(5),
    });
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let result = client
                .execute_projected_query(query.clone(), caller)
                .await
                .unwrap();
            match result {
                ProjectedQueryOutcome::Ready { .. } => break result,
                ProjectedQueryOutcome::Building { .. } | ProjectedQueryOutcome::Lagging { .. } => {
                    tokio::task::yield_now().await
                }
                other => panic!("unexpected scalar state: {other:?}"),
            }
        }
    })
    .await
    .expect("scalar view reaches applied head")
}

fn scalar_request(freshness: FreshnessPolicy) -> ProjectedQuery {
    ProjectedQuery::new(
        ApplicationContract::Active,
        "document_board",
        ApplicationValue::Uuid(ApplicationUuid::from_bytes([0x11; 16])),
    )
    .unwrap()
    .select(vec!["title".into()])
    .limit(Some(10))
    .encoding(ProjectedResponseEncoding::Packed)
    .freshness(freshness)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn follower_scalar_and_vector_views_match_primary_after_advance_and_restart() {
    run_scenario(false).await;
}

pub(super) async fn run_scenario(observe_wait: bool) {
    let fixture = Fixture::new();
    let mut initial = fixture.start("primary", None);
    stop(&mut initial);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    let baseline = super::oracle::baseline(&fixture.database("primary"));
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    let module = deploy(&mut client, &admin).await;
    let caller = authority(&mut client, &admin, module).await;
    write(
        &mut client,
        &caller,
        70,
        0x11,
        "closest",
        [1.0, 0.0, 0.0, 0.0],
    )
    .await;
    write(
        &mut client,
        &caller,
        71,
        0x11,
        "farther",
        [0.0, 1.0, 0.0, 0.0],
    )
    .await;
    let mut head = write(
        &mut client,
        &caller,
        72,
        0x22,
        "other tenant",
        [1.0, 0.0, 0.0, 0.0],
    )
    .await;
    stop(&mut primary);
    fixture.configure_document_projection("primary");
    primary = fixture.start("primary", None);
    client = fixture.client("primary").await;
    let mut primary_queries = fixture.application_client().await;
    let token = |head| {
        CommitToken::new_scoped(
            lineage.database_id(),
            lineage.history_incarnation(),
            CommitSequence::new(head).unwrap(),
        )
    };
    scalar(&mut primary_queries, &caller, token(head)).await;
    nearest(&mut primary_queries, &caller, module, head).await;
    let (foreign_database, foreign_token) = independently_issued_token(head).await;
    assert_ne!(foreign_database, lineage.database_id());
    assert_eq!(foreign_token.database_id(), Some(foreign_database));
    assert_eq!(
        foreign_token.history_incarnation(),
        lineage.history_incarnation()
    );
    assert_eq!(foreign_token.commit_sequence().get(), head);
    let proxy = super::proxy::Proxy::start(fixture.channel("primary").await).await;
    fixture.configure_follower_via(lineage, &replication, proxy.endpoint());
    fixture.configure_document_projection("follower");
    assert!(!fixture.projections("follower").exists());
    let mut follower = if observe_wait {
        fixture.start_wait_observed_follower()
    } else {
        fixture.start("follower", Some("follower"))
    };
    super::wait_for_commit(&fixture, &admin, head).await;
    let mut follower_queries = fixture.application_client_for("follower").await;
    for phase in 0..3 {
        if phase == 1 {
            let held = observe_wait.then(|| proxy.hold_after_commit(head));
            head = write(
                &mut client,
                &caller,
                73,
                0x11,
                "newest",
                [0.7, 0.7, 0.0, 0.0],
            )
            .await;
            if let Some((entered, release)) = held {
                tokio::time::timeout(Duration::from_secs(30), entered)
                    .await
                    .unwrap()
                    .unwrap();
                let primary_result = scalar(&mut primary_queries, &caller, token(head)).await;
                let ProjectedQueryOutcome::Ready {
                    commit_token: Some(actual_token),
                    ..
                } = &primary_result
                else {
                    panic!("primary returned no committed frontier token")
                };
                let mut causal_client = fixture.application_client_for("follower").await;
                for freshness in [
                    FreshnessPolicy::Available,
                    FreshnessPolicy::Bounded {
                        max_lag_sequences: 0,
                    },
                ] {
                    let observed = causal_client
                        .execute_projected_query(scalar_request(freshness), &caller)
                        .await
                        .unwrap();
                    let ProjectedQueryOutcome::Ready {
                        frontier,
                        head: local_head,
                        rows,
                        ..
                    } = observed
                    else {
                        panic!("warm view must stay available")
                    };
                    assert_eq!(frontier, local_head);
                    assert!(
                        frontier.position()
                            < FrontierPosition::AppliedThrough(CommitSequence::new(head).unwrap())
                    );
                    assert_eq!(rows.len(), 2);
                }
                let caller = caller.clone();
                let actual_token = actual_token.clone();
                let waiting = tokio::spawn(async move {
                    causal_client
                        .execute_projected_query(
                            scalar_request(FreshnessPolicy::Causal {
                                token: actual_token,
                                max_wait: Duration::from_secs(20),
                            }),
                            &caller,
                        )
                        .await
                        .unwrap()
                });
                follower
                    .wait_for_readiness(
                        "riffdb-columnar-wait-registered-v1",
                        Duration::from_secs(20),
                    )
                    .unwrap();
                assert!(
                    !waiting.is_finished(),
                    "registered read cannot finish below its token"
                );
                let refusal = fixture
                    .client("follower")
                    .await
                    .revoke_capability(
                        v1::RevokeCapabilityRequest {
                            request_id: request_id(95),
                            capability_id: capability_id(1).as_bytes().to_vec(),
                            reason: v1::RevocationReason::Requested as i32,
                        },
                        &admin,
                    )
                    .await
                    .unwrap_err();
                assert_eq!(
                    refusal.public_error().map(|error| error.kind()),
                    Some(riffdb_errors::PublicErrorKind::FollowerMode)
                );
                release.send(()).unwrap();
                let read = tokio::time::timeout(Duration::from_secs(20), waiting)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(read, primary_result);
            }
            super::wait_for_commit(&fixture, &admin, head).await;
        }
        if phase == 2 {
            stop(&mut follower);
            let poison = fixture
                .projections("follower")
                .join("follower-columnar/unexpected");
            std::fs::write(&poison, b"invalid local inventory").unwrap();
            follower = fixture.start("follower", Some("follower"));
            follower_queries = fixture.application_client_for("follower").await;
            // Cold startup must not inspect/adopt/repair optional derived files.
            assert_eq!(std::fs::read(&poison).unwrap(), b"invalid local inventory");
            let health = fixture
                .client("follower")
                .await
                .health(
                    v1::HealthRequest {
                        request_id: Some(request_id(96)),
                    },
                    &admin,
                )
                .await
                .unwrap();
            let Some(v1::health_response::Result::Authenticated(health)) = health.result else {
                panic!("authenticated health must remain available")
            };
            assert_eq!(
                health
                    .components
                    .iter()
                    .find(|component| component.component
                        == v1::HealthComponentKind::Projection as i32)
                    .unwrap()
                    .status,
                v1::HealthComponentStatus::Degraded as i32
            );
            assert_eq!(std::fs::read(&poison).unwrap(), b"invalid local inventory");
            tokio::time::timeout(Duration::from_secs(20), async {
                loop {
                    match follower_queries
                        .execute_projected_query(
                            scalar_request(FreshnessPolicy::Available),
                            &caller,
                        )
                        .await
                    {
                        Ok(ProjectedQueryOutcome::Building { .. }) => {
                            tokio::task::yield_now().await
                        }
                        Err(error) => {
                            assert_eq!(
                                error.semantic_error().map(|error| error.code()),
                                Some(riffdb_errors::ApplicationErrorCode::StorageUnavailable)
                            );
                            break;
                        }
                        other => panic!("invalid local files must never produce a view: {other:?}"),
                    }
                }
            })
            .await
            .expect("failed materialization must terminate as unavailable");
            std::fs::remove_file(&poison).unwrap();
            // Repairing the path alone never clears a failed process-owned slot.
            let failed = follower_queries
                .execute_projected_query(scalar_request(FreshnessPolicy::Available), &caller)
                .await
                .expect_err("failed view must remain closed until restart");
            assert_eq!(
                failed.semantic_error().map(|error| error.code()),
                Some(riffdb_errors::ApplicationErrorCode::StorageUnavailable)
            );
            stop(&mut follower);
            // An abandoned, corrupt generation is disposable input to cleanup,
            // never an artifact that startup may adopt as a published view.
            let area = poison.parent().unwrap();
            let build = area.join("build");
            let generation = build.join("generation-0000000000000001.tmp");
            for directory in [&build, &generation] {
                std::fs::create_dir(directory).unwrap();
                std::fs::set_permissions(directory, std::fs::metadata(area).unwrap().permissions())
                    .unwrap();
            }
            std::fs::write(generation.join("ROOT-V2"), b"corrupt abandoned material").unwrap();
            follower = fixture.start("follower", Some("follower"));
            follower_queries = fixture.application_client_for("follower").await;
            assert_eq!(
                std::fs::read(generation.join("ROOT-V2")).unwrap(),
                b"corrupt abandoned material"
            );
        }
        let expected = scalar(&mut primary_queries, &caller, token(head)).await;
        let actual = scalar(&mut follower_queries, &caller, token(head)).await;
        assert_eq!(actual, expected);
        for invalid_token in [
            foreign_token.clone(),
            CommitToken::new(
                lineage.history_incarnation(),
                CommitSequence::new(head).unwrap(),
            ),
        ] {
            let foreign_database_error = follower_queries
                .execute_projected_query(
                    scalar_request(FreshnessPolicy::Causal {
                        token: invalid_token,
                        max_wait: Duration::ZERO,
                    }),
                    &caller,
                )
                .await
                .expect_err("foreign and unbound tokens must be refused");
            assert_eq!(
                foreign_database_error
                    .semantic_error()
                    .map(|error| error.code()),
                Some(riffdb_errors::ApplicationErrorCode::HistoryIncarnationMismatch)
            );
        }
        let foreign = follower_queries
            .execute_projected_query(
                scalar_request(FreshnessPolicy::Causal {
                    token: CommitToken::new_scoped(
                        lineage.database_id(),
                        lineage.history_incarnation() + 1,
                        CommitSequence::new(head).unwrap(),
                    ),
                    max_wait: Duration::ZERO,
                }),
                &caller,
            )
            .await
            .expect_err("foreign-incarnation token must be a typed history refusal");
        assert_eq!(
            foreign.semantic_error().map(|error| error.code()),
            Some(riffdb_errors::ApplicationErrorCode::HistoryIncarnationMismatch)
        );
        let ProjectedQueryOutcome::Ready { rows, frontier, .. } = actual else {
            unreachable!()
        };
        assert_eq!(rows.len(), if phase == 0 { 2 } else { 3 });
        assert_eq!(
            frontier.position(),
            FrontierPosition::AppliedThrough(CommitSequence::new(head).unwrap())
        );
        let expected = nearest(&mut primary_queries, &caller, module, head).await;
        let actual = nearest(&mut follower_queries, &caller, module, head).await;
        assert_eq!(actual.fields, expected.fields);
        assert_eq!(actual.identity, expected.identity);
        assert_eq!(actual.application_head, head);
        assert_eq!(expected.application_head, head);
        let rows = &actual.fields["documents"].records;
        assert_eq!(rows.len(), if phase == 0 { 2 } else { 3 });
        assert_eq!(
            rows[0].fields["title"],
            ApplicationValue::String("closest".into())
        );
        assert!(rows.iter().all(|row| row.fields["organization_id"]
            == ApplicationValue::Uuid(ApplicationUuid::from_bytes([0x11; 16]))));
        // Both demanded sources have now installed this fixed frontier. A
        // scalar result alone need not mean the vector worker has drained.
        assert!(
            !fixture
                .projections("follower")
                .join("follower-columnar/build")
                .exists()
        );
    }
    stop(&mut follower);
    stop(&mut primary);
    proxy.shutdown().await;
    super::oracle::compare(
        baseline,
        &fixture.database("primary"),
        &fixture.database("follower"),
        head,
    );
}

async fn independently_issued_token(head: u64) -> (riffdb_types::DatabaseId, CommitToken) {
    let fixture = Fixture::new();
    let mut initial = fixture.start("primary", None);
    stop(&mut initial);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let module = deploy(&mut client, &admin).await;
    let caller = authority(&mut client, &admin, module).await;
    // Both independent databases have exactly three application commits. Control
    // records do not contribute to this sequence, and incarnation starts at one.
    for id in 70..73 {
        write(
            &mut client,
            &caller,
            id,
            0x11,
            "foreign",
            [1.0, 0.0, 0.0, 0.0],
        )
        .await;
    }
    stop(&mut primary);
    fixture.configure_document_projection("primary");
    primary = fixture.start("primary", None);
    let mut queries = fixture.application_client().await;
    let result = scalar(
        &mut queries,
        &caller,
        CommitToken::new(
            lineage.history_incarnation(),
            CommitSequence::new(head).unwrap(),
        ),
    )
    .await;
    let ProjectedQueryOutcome::Ready {
        commit_token: Some(token),
        ..
    } = result
    else {
        panic!("independent primary must issue a token")
    };
    stop(&mut primary);
    (lineage.database_id(), token)
}

/// ADR-0392 (`columnar-and-vector-survive-a-prune`):
/// A follower serving both a scalar columnar projection (`document_board`) and
/// a production vector projection (`SimilarDocuments`) survives a replicated
/// retention prune on the primary, restarts cleanly after the prune, continues
/// serving exact matching columnar and vector results, and applies subsequent
/// writes cleanly.
// req: REC-003, PRJ-003, PRJ-004, REP-005, REP-006
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn columnar_and_vector_follower_restarts_after_a_replicated_prune() {
    use std::fs::OpenOptions;
    use std::io::Write as _;

    fn sealed_extent_count(dir: &std::path::Path) -> usize {
        std::fs::read_dir(dir)
            .unwrap()
            .filter(|entry| {
                entry.as_ref().ok().is_some_and(|e| {
                    e.file_name()
                        .to_string_lossy()
                        .contains(".riffjournal.sealed.")
                })
            })
            .count()
    }

    fn create_padded_document(
        doc_uuid: [u8; 16],
        org: u8,
        idem: &str,
        body: &str,
    ) -> v1::ExecuteCommandRequest {
        let mut fields = [
            (
                "idempotency_key",
                v1::value::Kind::StringValue(idem.to_owned()),
            ),
            ("organization_id", v1::value::Kind::UuidValue(vec![org; 16])),
            ("document_id", v1::value::Kind::UuidValue(doc_uuid.to_vec())),
            ("title", v1::value::Kind::StringValue("filler".into())),
            ("body", v1::value::Kind::StringValue(body.to_owned())),
            (
                "embedding",
                v1::value::Kind::VectorValue(v1::VectorValue {
                    components: vec![0.0, 0.0, 0.0, 1.0],
                }),
            ),
            (
                "submitted_model",
                v1::value::Kind::StringValue("embed-v1".into()),
            ),
            (
                "submitted_version",
                v1::value::Kind::StringValue("2026-08-21".into()),
            ),
        ]
        .into_iter()
        .map(|(name, kind)| v1::ValueField {
            name: name.into(),
            field_id: None,
            value: Some(v1::Value { kind: Some(kind) }),
        })
        .collect::<Vec<_>>();
        fields.sort_by(|left, right| left.name.cmp(&right.name));
        v1::ExecuteCommandRequest {
            request_id: riffdb_client_rust::generate_request_id()
                .unwrap()
                .into_bytes()
                .to_vec(),
            command_name: "CreateEmbeddedDocument".into(),
            expected_contract_version: Some(1),
            input: Some(v1::Value {
                kind: Some(v1::value::Kind::RecordValue(v1::ValueRecord { fields })),
            }),
        }
    }

    let fixture = Fixture::new();
    let mut initial = fixture.start("primary", None);
    stop(&mut initial);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    let module = deploy(&mut client, &admin).await;
    let caller = authority(&mut client, &admin, module).await;

    // Capability with ReadCommit so we can observe retention pruning at the public boundary.
    let read_commit_caller = {
        let response = client
            .create_capability(
                v1::CreateCapabilityRequest {
                    rotates_capability_id: None,
                    request_id: request_id(63),
                    mode: v1::CapabilityCreateMode::Normal as i32,
                    capability_id: capability_id(63).as_bytes().to_vec(),
                    principal_id: "columnar-prune-observer".into(),
                    actor_kind: v1::ActorKind::Service as i32,
                    requested_lifetime_seconds: 3600,
                    audiences: vec!["replication-process-test".into()],
                    grant: Some(v1::CapabilityGrant {
                        tenant_scope: Some(v1::TenantScope {
                            scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                        }),
                        partition_scope: Some(v1::PartitionScope {
                            scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                        }),
                        permissions: vec![v1::CapabilityPermission {
                            permission: Some(v1::capability_permission::Permission::ReadCommit(
                                v1::Unit {},
                            )),
                        }],
                        max_scan_rows: 100,
                        ..Default::default()
                    }),
                },
                &admin,
            )
            .await
            .unwrap();
        let Some(v1::create_capability_response::Result::Normal(normal)) = response.result else {
            panic!("normal capability")
        };
        let Some(v1::normal_create_capability_result::Result::Created(created)) = normal.result
        else {
            panic!("created capability")
        };
        CallMetadata::authenticated(BearerCredential::new(&created.token).unwrap())
    };
    drop(client);
    stop(&mut primary);

    // Configure scalar columnar + vector projections on both nodes, and online
    // retention pruning on the primary (`retained_sequences = 4`).
    fixture.configure_document_projection("primary");
    {
        let mut file = OpenOptions::new()
            .append(true)
            .open(fixture.config("primary"))
            .unwrap();
        writeln!(
            file,
            "\n[maintenance.retention]\nretained_sequences = 4\nsequences_per_epoch = 256"
        )
        .unwrap();
    }
    fixture.configure_source_on(
        "follower",
        lineage,
        &replication,
        &fixture.endpoint("primary"),
    );
    fixture.configure_document_projection("follower");

    let mut primary = fixture.start("primary", None);
    let mut follower = fixture.start("follower", Some("follower"));
    let mut primary_client = fixture.client("primary").await;
    let mut primary_queries = fixture.application_client().await;
    let mut follower_queries = fixture.application_client_for("follower").await;

    let mut target_head = 0;
    for (id, title, vec4) in [
        (11_u8, "alpha", [1.0_f32, 0.0, 0.0, 0.0]),
        (12_u8, "beta", [0.8, 0.2, 0.0, 0.0]),
        (13_u8, "gamma", [0.5, 0.5, 0.0, 0.0]),
        (14_u8, "delta", [0.1, 0.9, 0.0, 0.0]),
    ] {
        target_head = write(&mut primary_client, &caller, id, 0x11, title, vec4).await;
    }

    // Write padded filler documents in a disjoint org (`0x22`) until the compact
    // journal extent rotates and seals, so commits 1..=target_head become eligible
    // for online retention pruning on Standard profile.
    let primary_dir = fixture.database("primary").parent().unwrap().to_path_buf();
    let before_sealed = sealed_extent_count(&primary_dir);
    let pad_body = "x".repeat(3500);
    let mut lanes = tokio::task::JoinSet::new();
    for lane in 0_u32..8 {
        let mut lane_client = fixture.client("primary").await;
        let lane_caller = caller.clone();
        let lane_dir = primary_dir.clone();
        let lane_body = pad_body.clone();
        lanes.spawn(async move {
            let mut max_seq = 0_u64;
            for idx in 0_u32..4096 {
                let mut uuid = [0_u8; 16];
                uuid[0..4].copy_from_slice(&lane.to_be_bytes());
                uuid[4..8].copy_from_slice(&idx.to_be_bytes());
                uuid[15] = 0x22;
                let req =
                    create_padded_document(uuid, 0x22, &format!("filler-{lane}-{idx}"), &lane_body);
                let resp = lane_client.execute(req, &lane_caller).await.unwrap();
                max_seq = max_seq.max(resp.commit_sequence);
                if idx % 16 == 15 && sealed_extent_count(&lane_dir) > before_sealed {
                    break;
                }
            }
            max_seq
        });
    }
    let mut head = target_head;
    while let Some(res) = lanes.join_next().await {
        head = head.max(res.unwrap());
    }
    assert!(
        sealed_extent_count(&primary_dir) > before_sealed,
        "compact extent must seal to enable online retention on Standard profile"
    );

    async fn nearest_ready(
        client: &mut StableApplicationClient,
        caller: &CallMetadata,
        module: [u8; 32],
        head: u64,
    ) -> NamedQueryResult {
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        loop {
            let query = NamedQuery::new(
                ApplicationContract::Active,
                "SimilarDocuments",
                Some(module),
                BTreeMap::from([
                    (
                        "organization_id".into(),
                        ApplicationValue::Uuid(ApplicationUuid::from_bytes([0x11; 16])),
                    ),
                    (
                        "query_vector".into(),
                        ApplicationValue::Vector(
                            CanonicalVector::new(vec![1.0, 0.0, 0.0, 0.0]).unwrap(),
                        ),
                    ),
                    ("k".into(), ApplicationValue::U64(10)),
                ]),
                None,
            )
            .unwrap()
            .with_options(
                QueryOptions::new()
                    .read_after_commit(head)
                    .at_least_admission_head(),
            )
            .unwrap();
            match client.execute_named_query(query, caller).await {
                Ok(result) => return result,
                Err(error)
                    if matches!(
                        &error,
                        riffdb_client_rust::ApplicationClientError::Client(client)
                            if client.application_error().map(|e| e.code())
                                == Some(riffdb_errors::ApplicationErrorCode::FreshnessUnsatisfied)
                    ) && std::time::Instant::now() < deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(other) => panic!("nearest read at {head} refused: {other:?}"),
            }
        }
    }

    // Query both scalar columnar and vector views on primary so their durable
    // retention frontiers advance past the prune target.
    let token_before_prune = CommitToken::new_scoped(
        lineage.database_id(),
        lineage.history_incarnation(),
        CommitSequence::new(head).unwrap(),
    );
    let primary_scalar_before =
        scalar(&mut primary_queries, &caller, token_before_prune.clone()).await;
    let primary_vector_before = nearest_ready(&mut primary_queries, &caller, module, head).await;

    // Wait for retention to actually prune commits 1..=target_head on the primary.
    let prune_deadline = std::time::Instant::now() + Duration::from_secs(60);
    loop {
        match primary_client
            .get_commit(
                v1::GetCommitRequest {
                    request_id: riffdb_client_rust::generate_request_id()
                        .unwrap()
                        .into_bytes()
                        .to_vec(),
                    commit_sequence: target_head,
                    observed_history_incarnation: None,
                },
                &read_commit_caller,
            )
            .await
        {
            Err(error)
                if error.public_error().map(|e| e.kind())
                    == Some(riffdb_errors::PublicErrorKind::HistoryPruned) =>
            {
                break;
            }
            Ok(_) => {}
            Err(other) => panic!("unexpected get_commit error: {other:?}"),
        }
        if std::time::Instant::now() >= prune_deadline {
            let health = primary_client
                .health(
                    v1::HealthRequest {
                        request_id: Some(
                            riffdb_client_rust::generate_request_id()
                                .unwrap()
                                .into_bytes()
                                .to_vec(),
                        ),
                    },
                    &admin,
                )
                .await;
            drop(primary_client);
            drop(primary_queries);
            drop(follower_queries);
            stop(&mut follower);
            stop(&mut primary);
            panic!("primary never pruned through sequence {target_head} (health: {health:?})");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Write a post-prune commit on the primary and wait for the follower to
    // apply it. Because replication delivers frames in strict commit/log order,
    // observing `post_prune_head` on the follower guarantees the preceding
    // `RetentionPrune` frame has been replicated and materialized.
    let post_prune_head = write(
        &mut primary_client,
        &caller,
        16,
        0x11,
        "zeta",
        [0.1, 0.2, 0.9, 0.0],
    )
    .await;
    let token_before_restart = CommitToken::new_scoped(
        lineage.database_id(),
        lineage.history_incarnation(),
        CommitSequence::new(post_prune_head).unwrap(),
    );
    let primary_scalar_before_restart =
        scalar(&mut primary_queries, &caller, token_before_restart.clone()).await;
    let primary_vector_before_restart =
        nearest_ready(&mut primary_queries, &caller, module, post_prune_head).await;
    assert_ne!(
        primary_scalar_before_restart, primary_scalar_before,
        "post-prune write must advance scalar projection"
    );
    assert_ne!(
        primary_vector_before_restart, primary_vector_before,
        "post-prune write must advance vector projection"
    );
    super::wait_for_commit(&fixture, &admin, post_prune_head).await;
    assert_eq!(
        scalar(&mut follower_queries, &caller, token_before_restart.clone()).await,
        primary_scalar_before_restart
    );
    assert_eq!(
        nearest_ready(&mut follower_queries, &caller, module, post_prune_head).await,
        primary_vector_before_restart
    );

    // Stop the follower and prove its durable retention watermark advanced
    // through `target_head` before restarting it.
    drop(follower_queries);
    stop(&mut follower);
    let follower_retention =
        riffdb_storage_redb::RedbOfflineRetention::bind(fixture.database("follower"))
            .status()
            .expect("follower retention status readable after replicated prune");
    assert!(
        follower_retention.watermark_sequence >= target_head,
        "follower durable retention watermark {} must be >= pruned primary target_head {}",
        follower_retention.watermark_sequence,
        target_head
    );
    follower = fixture.start("follower", Some("follower"));
    let mut follower_queries = fixture.application_client_for("follower").await;

    // Restarted follower must serve exact matching scalar columnar and vector views.
    assert_eq!(
        scalar(&mut follower_queries, &caller, token_before_restart).await,
        primary_scalar_before_restart,
        "restarted follower scalar columnar view must match primary after replicated prune"
    );
    assert_eq!(
        nearest_ready(&mut follower_queries, &caller, module, post_prune_head).await,
        primary_vector_before_restart,
        "restarted follower vector view must match primary after replicated prune"
    );

    // Write another document on the pruned primary and verify the restarted follower updates both views.
    let head2 = write(
        &mut primary_client,
        &caller,
        15,
        0x11,
        "epsilon",
        [0.95, 0.05, 0.0, 0.0],
    )
    .await;
    let token_after = CommitToken::new_scoped(
        lineage.database_id(),
        lineage.history_incarnation(),
        CommitSequence::new(head2).unwrap(),
    );
    let primary_scalar_after = scalar(&mut primary_queries, &caller, token_after.clone()).await;
    let primary_vector_after = nearest_ready(&mut primary_queries, &caller, module, head2).await;
    super::wait_for_commit(&fixture, &admin, head2).await;
    assert_eq!(
        scalar(&mut follower_queries, &caller, token_after).await,
        primary_scalar_after,
        "restarted follower scalar columnar view must advance after replicated prune"
    );
    assert_eq!(
        nearest_ready(&mut follower_queries, &caller, module, head2).await,
        primary_vector_after,
        "restarted follower vector view must advance after replicated prune"
    );

    stop(&mut follower);
    stop(&mut primary);
}

// req: REP-004, PRJ-005
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follower_bounded_columnar_named_query_reads_commit_metadata_while_catching_up() {
    const BOUNDED_CONTRACT: &str = r#"contract BoundedBoardDocuments version 1 {
  entity Document {
    key (organization_id: uuid, document_id: uuid)
    field tag: string<32>
    field title: string<128>
    index by_organization (organization_id, document_id)
  }

  columnar_projection document_board {
    source entity Document
    fields (tag, title)
  }

  aggregate Documents {
    root Document
    partition_by organization_id
    conflict_key (organization_id, document_id)
  }

  command CreateDocument {
    input idempotency_key: string<128>
    input organization_id: uuid
    input document_id: uuid
    input tag: string<32>
    input title: string<128>
    idempotency_key idempotency_key
    create Document(organization_id, document_id) as doc
      else DocumentExists { document_id: document_id }
    set doc.tag = tag
    set doc.title = title
    return Created { document_id: document_id }
  }
}
"#;
    const BOUNDED_QUERY: &str = r#"query BoundedDocuments(
    $organization_id: Document.organization_id,
    $tag: Document.tag,
) {
    source projected document_board
    freshness bounded max_lag_ms 60000

    many documents from Document
        where organization_id == $organization_id && tag == $tag
        order by document_id asc
        take 64

    return Found {
        documents: documents {
            document_id
            tag
            title
        }
    }
    outcomes Found
}
"#;

    const CAUSAL_QUERY: &str = r#"query CausalDocuments(
    $organization_id: Document.organization_id,
    $tag: Document.tag,
) {
    source projected document_board
    freshness causal inherit_session_commit true max_wait_ms 5000

    many documents from Document
        where organization_id == $organization_id && tag == $tag
        order by document_id asc
        take 64

    return Found {
        documents: documents {
            document_id
            tag
            title
        }
    }
    outcomes Found
}
"#;

    let fixture = Fixture::new();
    let mut initial = fixture.start("primary", None);
    stop(&mut initial);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;

    let deployed = client
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: request_id(90),
                source: BOUNDED_CONTRACT.into(),
                ..Default::default()
            },
            &admin,
        )
        .await
        .unwrap();
    let Some(v1::deploy_contract_response::Result::Activated(contract)) = deployed.result else {
        panic!("contract not activated: {deployed:?}")
    };
    let module = client
        .deploy_query_module(
            app_v1::DeployQueryModuleRequest {
                request_id: request_id(91),
                contract: Some(app_v1::ContractSelector {
                    lineage: "BoundedBoardDocuments".into(),
                    version: 1,
                    bundle_hash: contract.bundle_hash,
                }),
                module_name: "bounded_board".into(),
                module_version: 1,
                queries: vec![
                    app_v1::NamedQuerySource {
                        name: "BoundedDocuments".into(),
                        source: BOUNDED_QUERY.into(),
                    },
                    app_v1::NamedQuerySource {
                        name: "CausalDocuments".into(),
                        source: CAUSAL_QUERY.into(),
                    },
                ],
                expected_active: Some(
                    app_v1::deploy_query_module_request::ExpectedActive::AbsentActive(true),
                ),
            },
            &admin,
        )
        .await
        .unwrap();
    let module_hash: [u8; 32] = module.module.unwrap().module_hash.try_into().unwrap();
    let bundle = riffdb_contract_compiler::compile_contract_source(BOUNDED_CONTRACT).unwrap();
    let entity = &bundle.schema().entities()[0];
    let permission = |permission| v1::CapabilityPermission {
        permission: Some(permission),
    };
    let cap_resp = client
        .create_capability(
            v1::CreateCapabilityRequest {
                rotates_capability_id: None,
                request_id: request_id(92),
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: capability_id(92).as_bytes().to_vec(),
                principal_id: "bounded-columnar-reader".into(),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: 3600,
                audiences: vec!["replication-process-test".into()],
                grant: Some(v1::CapabilityGrant {
                    tenant_scope: Some(v1::TenantScope {
                        scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                    }),
                    partition_scope: Some(v1::PartitionScope {
                        scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                    }),
                    permissions: vec![
                        permission(v1::capability_permission::Permission::InvokeCommand(
                            v1::LineageScopedStableId {
                                contract_lineage: "BoundedBoardDocuments".into(),
                                stable_id: bundle.commands()[0].command_id().get(),
                            },
                        )),
                        permission(v1::capability_permission::Permission::ReadEntity(
                            v1::LineageScopedStableId {
                                contract_lineage: "BoundedBoardDocuments".into(),
                                stable_id: entity.id().get(),
                            },
                        )),
                        permission(v1::capability_permission::Permission::ExecuteNamedQuery(
                            v1::NamedQueryPermission {
                                contract_lineage: "BoundedBoardDocuments".into(),
                                query_module_hash: module_hash.to_vec(),
                                query_name: "CausalDocuments".into(),
                            },
                        )),
                        permission(v1::capability_permission::Permission::ExecuteNamedQuery(
                            v1::NamedQueryPermission {
                                contract_lineage: "BoundedBoardDocuments".into(),
                                query_module_hash: module_hash.to_vec(),
                                query_name: "BoundedDocuments".into(),
                            },
                        )),
                        permission(
                            v1::capability_permission::Permission::ApplicationRoleIdentity(
                                vec![0x66; 32],
                            ),
                        ),
                    ],
                    field_visibility: vec![v1::EntityFieldVisibility {
                        contract_lineage: "BoundedBoardDocuments".into(),
                        entity_type_id: entity.id().get(),
                        field_ids: {
                            let mut ids: Vec<u32> = entity
                                .record()
                                .fields()
                                .iter()
                                .map(|f| f.id().get())
                                .collect();
                            ids.sort_unstable();
                            ids
                        },
                        secret_field_ids: Vec::new(),
                    }],
                    max_scan_rows: 100,
                    ..Default::default()
                }),
            },
            &admin,
        )
        .await
        .unwrap();
    let Some(v1::create_capability_response::Result::Normal(normal)) = cap_resp.result else {
        panic!("normal capability expected")
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = normal.result else {
        panic!("created capability expected")
    };
    let caller = CallMetadata::authenticated(BearerCredential::new(&created.token).unwrap());

    let create_doc = |id: u8, title: &str| {
        let mut fields = [
            (
                "idempotency_key",
                v1::value::Kind::StringValue(format!("bounded-doc-{id}")),
            ),
            (
                "organization_id",
                v1::value::Kind::UuidValue(vec![0x11; 16]),
            ),
            ("document_id", v1::value::Kind::UuidValue(vec![id; 16])),
            ("tag", v1::value::Kind::StringValue("hot".into())),
            ("title", v1::value::Kind::StringValue(title.into())),
        ]
        .into_iter()
        .map(|(name, kind)| v1::ValueField {
            name: name.into(),
            field_id: None,
            value: Some(v1::Value { kind: Some(kind) }),
        })
        .collect::<Vec<_>>();
        fields.sort_by(|left, right| left.name.cmp(&right.name));
        v1::ExecuteCommandRequest {
            request_id: request_id(100 + id),
            command_name: "CreateDocument".into(),
            expected_contract_version: Some(1),
            input: Some(v1::Value {
                kind: Some(v1::value::Kind::RecordValue(v1::ValueRecord { fields })),
            }),
        }
    };

    let head = client
        .execute(create_doc(1, "seed"), &caller)
        .await
        .unwrap()
        .commit_sequence;
    drop(client);
    stop(&mut primary);
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let mut primary_queries = fixture.application_client().await;
    let causal_query = NamedQuery::new(
        ApplicationContract::Active,
        "CausalDocuments",
        Some(module_hash),
        BTreeMap::from([
            (
                "organization_id".to_owned(),
                ApplicationValue::Uuid(ApplicationUuid::from_bytes([0x11; 16])),
            ),
            ("tag".to_owned(), ApplicationValue::String("hot".to_owned())),
        ]),
        None,
    )
    .unwrap()
    .with_options(QueryOptions::new().read_after_commit(head))
    .unwrap();
    let _ = primary_queries
        .execute_named_query(causal_query.clone(), &caller)
        .await
        .unwrap();

    fixture.configure_follower(lineage, &replication);
    let mut follower = fixture.start("follower", Some("follower"));
    let mut follower_queries = fixture.application_client_for("follower").await;
    // Activate follower's local columnar view at `head`.
    let _ = follower_queries
        .execute_named_query(causal_query, &caller)
        .await
        .unwrap();

    // Drive a burst of writes on primary while concurrently executing the
    // RiffQL `freshness bounded max_lag_ms 60000` named query on the follower.
    // Whenever the follower's columnar snapshot trails its live applied head,
    // `trusted_columnar_commit_lag_ms` reads commit metadata; it MUST succeed
    // rather than failing with `RDB-STORAGE-0101` (`StorageUnavailable`).
    let mut follower_reader = fixture.application_client_for("follower").await;
    let caller_reader = caller.clone();
    let reader_task = tokio::spawn(async move {
        let mut params = BTreeMap::new();
        params.insert(
            "organization_id".to_owned(),
            ApplicationValue::Uuid(ApplicationUuid::from_bytes([0x11; 16])),
        );
        params.insert("tag".to_owned(), ApplicationValue::String("hot".to_owned()));
        let query = NamedQuery::new(
            ApplicationContract::Active,
            "BoundedDocuments",
            Some(module_hash),
            params,
            None,
        )
        .unwrap();
        for _ in 0..80 {
            let outcome = follower_reader
                .execute_named_query(query.clone(), &caller_reader)
                .await
                .unwrap_or_else(|err| {
                    panic!("follower BoundedDocuments named query must not fail while catching up: {err:?}")
                });
            assert_eq!(outcome.outcome, "Found");
            tokio::task::yield_now().await;
        }
    });

    for id in 2..=64_u8 {
        let _ = client
            .execute(create_doc(id, &format!("doc-{id}")), &caller)
            .await
            .unwrap();
    }
    reader_task.await.unwrap();

    drop(follower_queries);
    drop(primary_queries);
    drop(client);
    stop(&mut follower);
    stop(&mut primary);
}
