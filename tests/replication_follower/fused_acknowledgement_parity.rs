//! ADR-0421 decision 6 (`OBL-0421-8`) through real daemons: fused consumer
//! acknowledgement frames committed on a Standard primary derive one V3 receipt
//! (`EventConsumerTransition`) holding the `Started` and `Succeeded` audit puts
//! beside the consumer row and delivery deletes, reach a follower through its
//! one applier, leave consumer, delivery and audit rows and the receipt chain
//! equal to the primary's, and record zero epoch moves in the ADR-0416 counter.
// req: CON-002, CON-003, CON-004, CON-005, CON-007, CON-008, REP-002
use super::{oracle, support::*, wait_for_commit};
use riffdb_client_rust::generated::legal_spend::{
    AllocateBudget, Amount, CONTRACT_LINEAGE, CreateBudget,
};
use riffdb_client_rust::{
    AttemptBudget, BearerCredential, CallMetadata, RiffDbClient, generate_capability_id, v1,
};
use riffdb_storage_api::{
    AuthoritativeNamespaceV1 as N, ChangelogAttributionV3 as A, decode_service_audit_record,
};
use riffdb_types::{ServiceAuditPhaseV1, ServiceOperationV1};
use std::collections::BTreeMap;
use std::path::Path;

const CONTRACT: &str = include_str!("../grpc/fixtures/budget_streamable.riff");
const MODULE: &str = include_str!("../grpc/fixtures/budget_allocations.riffr");
const OPERATION: &str = "BudgetAllocations";
const CONSUMER: &str = "fused-acknowledgement-parity-consumer";
const ORGANIZATION: [u8; 16] = [0x73; 16];
const INITIAL_EVENTS: u64 = 20;
const FOLLOWUP_EVENTS: u64 = 4;

fn one_attempt() -> AttemptBudget {
    AttemptBudget::new(1).unwrap()
}

async fn execute_raw(
    client: &mut RiffDbClient,
    command: &impl riffdb_client_rust::generated::GeneratedCommand,
    metadata: &CallMetadata,
) -> v1::ExecuteCommandResponse {
    client
        .execute_with_retry(
            &command.idempotent_command().unwrap(),
            one_attempt(),
            metadata,
        )
        .await
        .unwrap()
}

fn allocation(ordinal: u64) -> AllocateBudget {
    let mut matter_id = [0x3c; 16];
    matter_id[8..].copy_from_slice(&ordinal.to_be_bytes());
    AllocateBudget {
        idempotency_key: format!("fused-ack-parity-{ordinal}"),
        organization_id: ORGANIZATION,
        fiscal_year: 2027,
        matter_id,
        amount: Amount::from_minor_units(1).unwrap(),
    }
}

fn selection(module_hash: &[u8]) -> v1::EventConsumerSelection {
    v1::EventConsumerSelection {
        reactive_module_hash: module_hash.to_vec(),
        operation_name: OPERATION.to_owned(),
        parameters: vec![v1::EventConsumerParameter {
            name: "organization_id".to_owned(),
            value: Some(v1::Value {
                kind: Some(v1::value::Kind::UuidValue(ORGANIZATION.to_vec())),
            }),
        }],
        consumer_name: CONSUMER.to_owned(),
    }
}

async fn deploy(client: &mut RiffDbClient, admin: &CallMetadata) -> (Vec<u8>, CallMetadata) {
    let deployment = client
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: request_id(211),
                source: CONTRACT.to_owned(),
                expected_active_version: None,
                expected_active_bundle_hash: Vec::new(),
                expected_candidate_bundle_hash: Vec::new(),
                retire_serving_versions_before: None,
            },
            admin,
        )
        .await
        .unwrap();
    let Some(v1::deploy_contract_response::Result::Activated(active)) = deployment.result else {
        panic!("the budget contract did not activate: {deployment:?}");
    };
    let module_hash = client
        .deploy_reactive_module(
            riffdb_client_rust::app_v1::DeployReactiveModuleRequest {
                contract: Some(riffdb_client_rust::app_v1::ContractSelector {
                    lineage: active.contract_lineage,
                    version: active.contract_version,
                    bundle_hash: active.bundle_hash,
                }),
                source: MODULE.to_owned(),
                query_module_hashes: Vec::new(),
                request_id: request_id(212),
            },
            admin,
        )
        .await
        .unwrap()
        .module
        .unwrap()
        .module_hash;
    use v1::capability_permission::Permission;
    let capability = client
        .create_capability(
            v1::CreateCapabilityRequest {
                request_id: request_id(213),
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: generate_capability_id().unwrap().into_bytes().to_vec(),
                principal_id: CONSUMER.to_owned(),
                actor_kind: v1::ActorKind::Human as i32,
                requested_lifetime_seconds: 86_400,
                audiences: vec![AUDIENCE.to_owned()],
                grant: Some(v1::CapabilityGrant {
                    tenant_scope: Some(v1::TenantScope {
                        scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                    }),
                    partition_scope: Some(v1::PartitionScope {
                        scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                    }),
                    permissions: vec![
                        v1::CapabilityPermission {
                            permission: Some(Permission::InvokeCommand(
                                v1::LineageScopedStableId {
                                    contract_lineage: CONTRACT_LINEAGE.to_owned(),
                                    stable_id: 1,
                                },
                            )),
                        },
                        v1::CapabilityPermission {
                            permission: Some(Permission::InvokeCommand(
                                v1::LineageScopedStableId {
                                    contract_lineage: CONTRACT_LINEAGE.to_owned(),
                                    stable_id: 2,
                                },
                            )),
                        },
                        v1::CapabilityPermission {
                            permission: Some(Permission::ReadHealth(v1::Unit {})),
                        },
                        v1::CapabilityPermission {
                            permission: Some(Permission::ConsumeEventStream(
                                v1::ReactiveOperationPermission {
                                    contract_lineage: CONTRACT_LINEAGE.to_owned(),
                                    reactive_module_hash: module_hash.clone(),
                                    operation_name: OPERATION.to_owned(),
                                },
                            )),
                        },
                    ],
                    field_visibility: vec![v1::EntityFieldVisibility {
                        contract_lineage: CONTRACT_LINEAGE.to_owned(),
                        entity_type_id: 1,
                        field_ids: vec![1, 2, 3, 4, 5],
                        secret_field_ids: Vec::new(),
                    }],
                    max_scan_rows: 100,
                    approval_required: Vec::new(),
                    row_policy: None,
                    export: None,
                    reimport: None,
                    vector_inspection: None,
                }),
                rotates_capability_id: None,
            },
            admin,
        )
        .await
        .unwrap();
    let Some(v1::create_capability_response::Result::Normal(result)) = capability.result else {
        panic!("normal capability expected");
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = result.result else {
        panic!("a fresh actor capability expected");
    };
    let actor = CallMetadata::authenticated(BearerCredential::new(&created.token).unwrap());
    let budget = execute_raw(
        client,
        &CreateBudget {
            idempotency_key: "fused-ack-parity-budget".to_owned(),
            organization_id: ORGANIZATION,
            fiscal_year: 2027,
            approved_amount: Amount::from_minor_units(1_000_000).unwrap(),
        },
        &actor,
    )
    .await;
    assert_eq!(
        budget.status,
        v1::execute_command_response::CompletionStatus::Committed as i32
    );
    (module_hash, actor)
}

async fn allocate(client: &mut RiffDbClient, actor: &CallMetadata, ordinal: u64) -> u64 {
    let response = execute_raw(client, &allocation(ordinal), actor).await;
    assert_eq!(
        response.status,
        v1::execute_command_response::CompletionStatus::Committed as i32
    );
    response.commit_sequence
}

fn parse_counter_file(path: &Path) -> BTreeMap<String, u64> {
    let text = std::fs::read_to_string(path).unwrap_or_else(|error| {
        panic!("the primary wrote no ADR-0416 qualification counter file at {path:?}: {error}")
    });
    let mut map = BTreeMap::new();
    for line in text.lines() {
        if let Some((label, value)) = line.split_once('\t')
            && let Ok(parsed) = value.trim().parse::<u64>()
        {
            map.insert(label.to_owned(), parsed);
        }
    }
    map
}

fn verify_fused_receipts(
    primary_path: &Path,
    baseline: &riffdb_testkit::model::AuthoritativeNamespaceModel,
    applied_requests: &[([u8; 16], usize)],
    noop_request: [u8; 16],
) {
    let primary = open_primary(primary_path);
    let source = primary.published_changelog_snapshot_v3().unwrap();
    let mut receipts = source
        .changelog_receipts_v3(baseline.lineage(), baseline.position())
        .unwrap();

    let mut fused_by_request: BTreeMap<[u8; 16], (usize, usize)> = BTreeMap::new();
    let mut standalone_ack_audits: BTreeMap<[u8; 16], Vec<ServiceAuditPhaseV1>> = BTreeMap::new();

    for _ in 0..4096 {
        let Some(receipt) = receipts.next_receipt().unwrap() else {
            break;
        };
        match receipt.attribution() {
            A::EventConsumerTransition => {
                let mut audits = Vec::new();
                let mut audit_index_puts = 0_usize;
                let mut consumer_puts = 0_usize;
                let mut delivery_deletes = 0_usize;
                let mut admin_meta = 0_usize;
                for mutation in receipt.mutations() {
                    match mutation.namespace().as_v1() {
                        Some(N::Audit) => {
                            let bytes = mutation.value().expect("audit put carries bytes");
                            let decoded =
                                decode_service_audit_record(bytes).unwrap().value().clone();
                            audits.push(decoded);
                        }
                        Some(N::AuditByRequest) => {
                            assert!(mutation.value().is_some());
                            audit_index_puts += 1;
                        }
                        Some(N::EventConsumers) => {
                            assert!(mutation.value().is_some());
                            consumer_puts += 1;
                        }
                        Some(N::EventConsumerDeliveries) => {
                            if mutation.value().is_none() {
                                delivery_deletes += 1;
                            }
                        }
                        Some(N::NextAdministrationSequence) => {
                            admin_meta += 1;
                        }
                        _ => {}
                    }
                }
                if !audits.is_empty() {
                    assert_eq!(audits.len(), 2, "fused consumer receipt carries two audits");
                    assert_eq!(audit_index_puts, 2);
                    assert_eq!(consumer_puts, 1);
                    assert_eq!(admin_meta, 1);
                    assert_eq!(
                        audits[0].operation(),
                        ServiceOperationV1::AcknowledgeEventStream
                    );
                    assert_eq!(
                        audits[1].operation(),
                        ServiceOperationV1::AcknowledgeEventStream
                    );
                    assert_eq!(audits[0].phase(), ServiceAuditPhaseV1::Started);
                    assert_eq!(audits[1].phase(), ServiceAuditPhaseV1::Succeeded);
                    assert_eq!(audits[0].request_id(), audits[1].request_id());
                    assert_eq!(
                        audits[0].administration_sequence().get() + 1,
                        audits[1].administration_sequence().get()
                    );
                    let previous = fused_by_request.insert(
                        *audits[0].request_id().as_bytes(),
                        (audits.len(), delivery_deletes),
                    );
                    assert!(
                        previous.is_none(),
                        "duplicate fused receipt for one acknowledgement request"
                    );
                }
            }
            A::JournaledServiceAudit | A::DirectApplicationOrServiceAuditGroup => {
                for mutation in receipt.mutations() {
                    if mutation.namespace().as_v1() == Some(N::Audit) {
                        let bytes = mutation.value().expect("audit put carries bytes");
                        let decoded = decode_service_audit_record(bytes).unwrap().value().clone();
                        if decoded.operation() == ServiceOperationV1::AcknowledgeEventStream {
                            standalone_ack_audits
                                .entry(*decoded.request_id().as_bytes())
                                .or_default()
                                .push(decoded.phase());
                        }
                    }
                }
            }
            _ => {}
        }
    }

    for (req_id, expected_deletes) in applied_requests {
        assert_eq!(
            fused_by_request.get(req_id).copied(),
            Some((2, *expected_deletes)),
            "applied acknowledgement {req_id:02x?} must commit one fused EventConsumerTransition \
             receipt carrying Started, Succeeded and {expected_deletes} delivery deletes \
             (observed fused={fused_by_request:?}, standalone={standalone_ack_audits:?})"
        );
        assert!(
            !standalone_ack_audits.contains_key(req_id),
            "applied acknowledgement {req_id:02x?} must write no separate audit frame/receipt"
        );
    }

    assert_eq!(
        standalone_ack_audits.get(&noop_request),
        Some(&vec![
            ServiceAuditPhaseV1::Started,
            ServiceAuditPhaseV1::Succeeded,
        ]),
        "a no-op acknowledgement must commit one fused Started+Succeeded audit pair"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn follower_applies_fused_acknowledgement_frames_as_ordinary_history() {
    let fixture = Fixture::new();
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    let baseline = oracle::baseline(&fixture.database("primary"));

    let yields = fixture.root().join("qualification-yields.tsv");
    primary = fixture.start_with_env(
        "primary",
        None,
        &[
            ("RIFFDB_TEST_QUALIFICATION_YIELDS", yields.to_str().unwrap()),
            ("RIFFDB_TEST_SCHEDULED_CHECKPOINT_TRANSITIONS", "1"),
        ],
    );
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    let (module_hash, actor) = deploy(&mut client, &admin).await;

    for ordinal in 0..INITIAL_EVENTS {
        allocate(&mut client, &actor, ordinal).await;
    }

    // Pull 16 leases, acknowledge 12 in one request and the remaining 4 in a
    // second request, retry those 4 as a no-op batch, then pull 4 more and
    // leave them leased so live delivery rows replicate alongside resolved
    // consumer state and fused audit rows.
    let pulled = client
        .consume_event_stream(
            v1::ConsumeEventStreamRequest {
                request_id: generate_capability_id().unwrap().into_bytes().to_vec(),
                selection: Some(selection(&module_hash)),
                batch_limit: 16,
                in_flight_limit: 16,
                lease_seconds: 600,
                maximum_wait_nanos: 0,
                progress_cursor: Vec::new(),
            },
            &actor,
        )
        .await
        .unwrap();
    assert_eq!(pulled.events.len(), 16);
    let history_incarnation = pulled
        .status
        .as_ref()
        .map_or(0, |status| status.history_incarnation);
    let leases: Vec<v1::EventLeaseEvidence> = pulled
        .events
        .into_iter()
        .map(|consumed| v1::EventLeaseEvidence {
            event_id: consumed.event.unwrap().event_id,
            lease_token: consumed.lease_token,
        })
        .collect();

    let ack_req_1 = *generate_capability_id().unwrap().as_bytes();
    let ack_1 = client
        .acknowledge_event_stream(
            v1::AcknowledgeEventStreamRequest {
                request_id: ack_req_1.to_vec(),
                selection: Some(selection(&module_hash)),
                history_incarnation,
                leases: leases[..12].to_vec(),
            },
            &actor,
        )
        .await
        .unwrap();
    assert!(
        ack_1
            .acknowledgements
            .iter()
            .all(|a| a.result == v1::EventConsumerMutationResult::Applied as i32)
    );

    let ack_req_2 = *generate_capability_id().unwrap().as_bytes();
    let ack_2 = client
        .acknowledge_event_stream(
            v1::AcknowledgeEventStreamRequest {
                request_id: ack_req_2.to_vec(),
                selection: Some(selection(&module_hash)),
                history_incarnation,
                leases: leases[12..].to_vec(),
            },
            &actor,
        )
        .await
        .unwrap();
    assert!(
        ack_2
            .acknowledgements
            .iter()
            .all(|a| a.result == v1::EventConsumerMutationResult::Applied as i32)
    );

    let noop_req = *generate_capability_id().unwrap().as_bytes();
    let noop_ack = client
        .acknowledge_event_stream(
            v1::AcknowledgeEventStreamRequest {
                request_id: noop_req.to_vec(),
                selection: Some(selection(&module_hash)),
                history_incarnation,
                leases: leases[12..].to_vec(),
            },
            &actor,
        )
        .await
        .unwrap();
    assert!(
        noop_ack
            .acknowledgements
            .iter()
            .all(|a| a.result == v1::EventConsumerMutationResult::AlreadyResolved as i32)
    );

    let remaining_pull = client
        .consume_event_stream(
            v1::ConsumeEventStreamRequest {
                request_id: generate_capability_id().unwrap().into_bytes().to_vec(),
                selection: Some(selection(&module_hash)),
                batch_limit: 16,
                in_flight_limit: 16,
                lease_seconds: 600,
                maximum_wait_nanos: 0,
                progress_cursor: Vec::new(),
            },
            &actor,
        )
        .await
        .unwrap();
    assert_eq!(remaining_pull.events.len(), 4);

    let mut last_commit = 0;
    for ordinal in INITIAL_EVENTS..INITIAL_EVENTS + FOLLOWUP_EVENTS {
        last_commit = allocate(&mut client, &actor, ordinal).await;
    }

    fixture.configure_follower(lineage, &replication);
    let mut follower = fixture.start("follower", Some("follower"));
    wait_for_commit(&fixture, &admin, last_commit).await;
    stop(&mut follower);
    drop(client);
    stop(&mut primary);

    verify_fused_receipts(
        &fixture.database("primary"),
        &baseline,
        &[(ack_req_1, 12), (ack_req_2, 4)],
        noop_req,
    );

    oracle::compare(
        baseline,
        &fixture.database("primary"),
        &fixture.database("follower"),
        last_commit,
    );

    let counters = parse_counter_file(&yields);
    assert!(
        counters
            .get("FusedConsumerFramesObserved")
            .copied()
            .unwrap_or(0)
            >= 2,
        "expected ADR-0416 counter to observe >= 2 fused consumer frames: {counters:?}"
    );
    assert_eq!(
        counters
            .get("FusedConsumerEpochMoves")
            .copied()
            .unwrap_or(u64::MAX),
        0,
        "fused consumer frames moved the ADR-0416 qualification epoch: {counters:?}"
    );
    assert_eq!(
        counters
            .get("IndependentOnlyWindows")
            .copied()
            .unwrap_or(u64::MAX),
        0,
        "an independent/append window moved the qualification epoch: {counters:?}"
    );
}
