//! The read-index release gate over a real daemon (ADR-0387 decision 7,
//! annex 4.9, CPC-020): a linearizable read waits for the gate's
//! confirmation round, and reads under `Causal`, `Bounded` and `Available`
//! never do. The seed holds its gate by the fixture's explicit hook, a file
//! whose presence stops each round before it starts and which reports
//! `gate-held` once; the test removes the file to release it.

use super::*;
use riffdb_client_rust::{
    ApplicationContract, ApplicationUuid, ApplicationValue, BearerCredential, CallMetadata,
    ProjectedQuery, ProjectedQueryOutcome, RiffDbClient,
};
use riffdb_types::{CommitToken, EntityKeyBuilder, FreshnessPolicy};

/// The organization the test writes and reads.
const ORGANIZATION: [u8; 16] = [
    0x01, 0x8f, 0, 0, 0, 0, 0x70, 0, 0x80, 0, 0, 0, 0, 0, 0, 0x81,
];

/// The ticketdesk contract, whose `Organization` entity the test reads.
fn ticketdesk() -> riffdb_contract_ir::ContractBundle {
    riffdb_contract_compiler::compile_contract_source(include_str!(
        "../../examples/ticketdesk/riffdb/contract.riff"
    ))
    .unwrap()
}

macro_rules! organization {
    ($bundle:expr) => {
        $bundle
            .schema()
            .entities()
            .iter()
            .find(|entity| entity.name() == "Organization")
            .unwrap()
    };
}

/// A reader of every Organization field, by entity and ad hoc query.
async fn reader(client: &mut RiffDbClient, admin: &CallMetadata) -> CallMetadata {
    let bundle = ticketdesk();
    let entity = organization!(bundle);
    let permission = |permission| v1::CapabilityPermission {
        permission: Some(permission),
    };
    let result = client
        .create_capability(
            v1::CreateCapabilityRequest {
                rotates_capability_id: None,
                request_id: request_id(41),
                capability_id: capability_id(41).as_bytes().to_vec(),
                mode: v1::CapabilityCreateMode::Normal as i32,
                principal_id: "read-index-reader".into(),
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
                        permission(v1::capability_permission::Permission::ReadEntity(
                            v1::LineageScopedStableId {
                                contract_lineage: "TicketDesk".into(),
                                stable_id: entity.id().get(),
                            },
                        )),
                        permission(v1::capability_permission::Permission::ExecuteAdHocQuery(
                            v1::Unit {},
                        )),
                        permission(
                            v1::capability_permission::Permission::ApplicationRoleIdentity(
                                vec![0x5e; 32],
                            ),
                        ),
                    ],
                    field_visibility: vec![v1::EntityFieldVisibility {
                        contract_lineage: "TicketDesk".into(),
                        entity_type_id: entity.id().get(),
                        field_ids: entity
                            .record()
                            .fields()
                            .iter()
                            .map(|field| field.id().get())
                            .collect(),
                        secret_field_ids: vec![],
                    }],
                    max_scan_rows: 10,
                    ..Default::default()
                }),
            },
            admin,
        )
        .await
        .unwrap();
    let Some(v1::create_capability_response::Result::Normal(result)) = result.result else {
        panic!("normal read capability")
    };
    let Some(v1::normal_create_capability_result::Result::Created(result)) = result.result else {
        panic!("created read capability")
    };
    CallMetadata::authenticated(BearerCredential::new(&result.token).unwrap())
}

fn projected(freshness: FreshnessPolicy) -> ProjectedQuery {
    ProjectedQuery::new(
        ApplicationContract::Active,
        "organization_view",
        ApplicationValue::Uuid(ApplicationUuid::from_bytes(ORGANIZATION)),
    )
    .unwrap()
    .select(vec!["name".into()])
    .limit(Some(10))
    .freshness(freshness)
}

/// One projected read: its outcome, which must be `Ready`, and its token.
async fn ready(
    client: &mut riffdb_client_rust::StableApplicationClient,
    caller: &CallMetadata,
    freshness: FreshnessPolicy,
) -> Option<CommitToken> {
    match client
        .execute_projected_query(projected(freshness.clone()), caller)
        .await
        .unwrap()
    {
        ProjectedQueryOutcome::Ready { commit_token, .. } => commit_token,
        other => panic!("{freshness:?} answered {other:?}"),
    }
}

/// While the seed's gate is held, `get_entity` waits, and projected reads
/// under `Available`, `Bounded` and `Causal` answer at once; released, the
/// entity read answers. A locally acknowledged capability creation waits on
/// the gate the same way.
// req: CPC-020
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn causal_bounded_and_available_reads_never_wait_on_the_read_index_gate() {
    let fixture = Fixture::new();
    let certificates = issue(&fixture);
    let port = fixture.reserve_port();
    let deadline = Instant::now() + GROUP_TIMEOUT;
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    fixture.write_protected("replication.token", replication.as_bytes());
    workload::deploy(&mut client, &admin).await;
    let application = CallMetadata::authenticated(
        BearerCredential::new(&workload::authority_token_with_seed(&mut client, &admin, 46).await)
            .unwrap(),
    );
    let reader = reader(&mut client, &admin).await;
    drop(client);
    stop(&mut primary);
    // The projection the frontier-defined reads query.
    let mut config = std::fs::read_to_string(fixture.config("primary")).unwrap();
    config.push_str("\n[[projections]]\nname = \"organization_view\"\nentity = \"Organization\"\nprojected_fields = [\"name\"]\norg_scope_field = \"organization_id\"\n");
    std::fs::write(fixture.config("primary"), config).unwrap();

    let hold = fixture.root().join("gate.hold");
    let database = hex(lineage.database_id().as_bytes());
    let members = format!("1@https://127.0.0.1:{}", port.port());
    let seed = ChildProcessController::spawn(
        &spec(
            &fixture,
            &certificates,
            &certificates.nodes[0],
            "primary",
            1,
            port.port(),
            None,
            Some((database.as_str(), members.as_str())),
            None,
        )
        .env("RIFFDB_TEST_GATE_HOLD", &hold)
        .unwrap(),
    )
    .unwrap();
    // Designated, and every member registered, so it admits writes
    // (ADR-0410 decision 4).
    let (mut designated, mut registered) = (false, false);
    while !(designated && registered) {
        let line = expect_line(&seed, OBSERVED, deadline);
        designated |= line.starts_with(&format!("{OBSERVED}\tdesignation\t"))
            && line.ends_with("\tDesignated");
        registered |= line.starts_with(&format!("{OBSERVED}\tregistered\t"));
    }
    // A write, released through the open gate.
    let written = {
        use riffdb_ticketdesk::*;
        let mut ticketdesk = TicketDeskClient::new(
            fixture.application_client().await,
            application.clone(),
            riffdb_client_rust::AttemptBudget::new(2).unwrap(),
        );
        ticketdesk
            .create_organization(CreateOrganizationInput {
                name: "read index".into(),
                organization_id: riffdb_app_baseline_core::format_uuid(ORGANIZATION),
                idempotency_key: "read-index-organization".into(),
            })
            .await
            .unwrap()
            .commit_sequence
            .expect("a committed write")
    };
    let mut application_client = fixture.application_client().await;
    // The projection catches up to the write: a causal read on the write's
    // own position waits on the projection's frontier notification. Only a
    // projection still building its first publication answers at once, and
    // that is retried on a bounded backoff.
    let written = CommitToken::new_scoped(
        lineage.database_id(),
        lineage.history_incarnation(),
        riffdb_types::CommitSequence::new(written).unwrap(),
    );
    let mut backoff = Duration::from_millis(10);
    let token = loop {
        assert!(Instant::now() < deadline, "the projection never caught up");
        match application_client
            .execute_projected_query(
                projected(FreshnessPolicy::Causal {
                    token: written.clone(),
                    max_wait: Duration::from_secs(5),
                }),
                &reader,
            )
            .await
            .unwrap()
        {
            ProjectedQueryOutcome::Ready {
                commit_token: Some(token),
                rows,
                ..
            } => {
                assert!(!rows.is_empty(), "the causal read holds the write");
                break token;
            }
            ProjectedQueryOutcome::Building { .. } | ProjectedQueryOutcome::Lagging { .. } => {
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_millis(500));
            }
            other => panic!("{other:?}"),
        }
    };

    let bundle = ticketdesk();
    let entity = organization!(bundle);
    let mut key = EntityKeyBuilder::new(entity.id());
    key.push_uuid(&ORGANIZATION).unwrap();
    let request = v1::GetEntityRequest {
        request_id: request_id(242),
        contract: Some(v1::ContractSelection {
            selection: Some(v1::contract_selection::Selection::Active(v1::Unit {})),
        }),
        entity_type_id: entity.id().get(),
        entity_key: key.finish().unwrap().into_bytes(),
        fields: Some(v1::FieldSelection {
            field_ids: entity
                .record()
                .fields()
                .iter()
                .filter(|field| field.name() == "name")
                .map(|field| field.id().get())
                .collect(),
        }),
    };
    let mut entity_client = fixture.client("primary").await;
    // Through the open gate, the linearizable read answers.
    let open = entity_client
        .get_entity(request.clone(), &reader)
        .await
        .unwrap();
    assert!(
        matches!(open.result, Some(v1::get_entity_response::Result::Found(_))),
        "{open:?}"
    );
    // Hold the gate: the next round stops before it starts.
    std::fs::write(&hold, b"held").unwrap();
    let entity_reader = reader.clone();
    let linearizable =
        tokio::spawn(async move { entity_client.get_entity(request, &entity_reader).await });
    expect_line(&seed, &format!("{OBSERVED}\tgate-held"), deadline);
    // Every frontier-defined read answers while the round is held.
    for freshness in [
        FreshnessPolicy::Available,
        FreshnessPolicy::Bounded {
            max_lag_sequences: 1_000,
        },
        FreshnessPolicy::Causal {
            token,
            max_wait: Duration::from_secs(5),
        },
    ] {
        ready(&mut application_client, &reader, freshness).await;
    }
    assert!(
        !linearizable.is_finished(),
        "a linearizable read answered while its confirmation round was held"
    );
    // Released, the linearizable read answers.
    std::fs::remove_file(&hold).unwrap();
    let found = linearizable.await.unwrap().unwrap();
    assert!(
        matches!(
            found.result,
            Some(v1::get_entity_response::Result::Found(_))
        ),
        "{found:?}"
    );
    // A locally acknowledged administrative release waits on the gate too
    // (CPC-020): a capability token created under `local` acknowledgement
    // is handed out only after a round called after its write is durable.
    std::fs::write(&hold, b"held").unwrap();
    let mut admin_client = fixture.client("primary").await;
    let admin_caller = admin.clone();
    let created = tokio::spawn(async move {
        create_replication_capability_numbered(&mut admin_client, &admin_caller, 0x43).await
    });
    expect_line(&seed, &format!("{OBSERVED}\tgate-held"), deadline);
    assert!(
        !created.is_finished(),
        "a capability token was released while its confirmation round was held"
    );
    std::fs::remove_file(&hold).unwrap();
    assert!(!created.await.unwrap().is_empty());
    let mut seed = seed;
    stop(&mut seed);
}
