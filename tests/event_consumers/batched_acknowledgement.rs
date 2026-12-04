#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Real-daemon proof that an event consumer acknowledges a pulled batch in
//! one request (`ADR-0421`), under production durability: one answer per
//! lease in request order, each decided by that lease alone, a retry after
//! an unknown outcome that resolves every lease once, and bounds refused on
//! gRPC, MCP and the CLI with nothing written.
// req: CON-002, CON-003, CON-004, CON-005, CON-007, CON-008
#[allow(
    dead_code,
    reason = "each journal daemon test uses part of the shared harness"
)]
#[path = "../storage_recovery/journal_daemon_support.rs"]
mod support;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Command;

use riffdb_client_rust::generated::legal_spend::{
    AllocateBudget, Amount, CONTRACT_LINEAGE, CreateBudget,
};
use riffdb_client_rust::{
    BearerCredential, CallMetadata, ClientError, RiffDbClient, generate_capability_id,
};
use riffdb_proto::v1;
use support::*;

const STREAMABLE_BUDGET_CONTRACT: &str = include_str!("../grpc/fixtures/budget_streamable.riff");
const BUDGET_STREAM_MODULE: &str = include_str!("../grpc/fixtures/budget_allocations.riffr");
const BUDGET_STREAM_OPERATION: &str = "BudgetAllocations";
const CONSUMER_NAME: &str = "batched-acknowledgement-consumer";
/// The largest pull batch, in-flight bound and acknowledgement batch.
const BATCH: u32 = 64;
const LEASE_SECONDS: u64 = 300;

const APPLIED: &str = "EVENT_CONSUMER_MUTATION_RESULT_APPLIED";
const STALE: &str = "EVENT_CONSUMER_MUTATION_RESULT_STALE_LEASE";
const NOT_FOUND: &str = "EVENT_CONSUMER_MUTATION_RESULT_NOT_FOUND";
const ALREADY_RESOLVED: &str = "EVENT_CONSUMER_MUTATION_RESULT_ALREADY_RESOLVED";
const INVALID: &str = "refused Validation";

const ORGANIZATION: [u8; 16] = [0x7b; 16];

fn budget() -> CreateBudget {
    budget_for(ORGANIZATION)
}

/// A budget outside the consumer's partition: a command whose commit the
/// stream does not select.
fn budget_for(organization_id: [u8; 16]) -> CreateBudget {
    CreateBudget {
        idempotency_key: format!("batched-acknowledgement-budget-{:02x}", organization_id[0]),
        organization_id,
        fiscal_year: 2027,
        approved_amount: Amount::from_minor_units(1_000_000_000)
            .expect("the approval fits the generated decimal"),
    }
}

fn allocation(ordinal: u64) -> AllocateBudget {
    let mut matter_id = [0x4e_u8; 16];
    matter_id[8..].copy_from_slice(&ordinal.to_be_bytes());
    AllocateBudget {
        idempotency_key: format!("batched-acknowledgement-allocation-{ordinal}"),
        organization_id: ORGANIZATION,
        fiscal_year: 2027,
        matter_id,
        amount: Amount::from_minor_units(2_000).expect("the amount fits the generated decimal"),
    }
}

/// One streamable database holding `allocations` stream events, the stream
/// module, and a consumer capability.
struct Fixture {
    daemon: Daemon,
    database: Database,
    address: SocketAddr,
    module_hash: Vec<u8>,
    consumer: CallMetadata,
    consumer_token: String,
    /// Commit sequence of each stream event, in stream order.
    sequences: Vec<u64>,
}

async fn fixture(label: &str, allocations: u64) -> TestResult<Fixture> {
    let mut database = Database::new(label, Profile::Standard)?;
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database
        .bootstrap_and_deploy_source(address, STREAMABLE_BUDGET_CONTRACT)
        .await?;
    let root = database.authenticated()?;
    let mut client = connect(address).await?;
    execute_raw(&mut client, &budget(), &root).await?;
    let mut sequences = Vec::new();
    for ordinal in 0..allocations {
        sequences.push(execute_raw(&mut client, &allocation(ordinal), &root).await?);
    }
    let (module_hash, consumer_token) = consumer_capability(&mut client, &root, true).await?;
    Ok(Fixture {
        daemon,
        database,
        address,
        module_hash,
        consumer: CallMetadata::authenticated(BearerCredential::new(&consumer_token)?),
        consumer_token,
        sequences,
    })
}

async fn execute_raw(
    client: &mut RiffDbClient,
    command: &impl riffdb_client_rust::generated::GeneratedCommand,
    metadata: &CallMetadata,
) -> TestResult<u64> {
    let command = command
        .idempotent_command()
        .map_err(|error| failure(format!("command shape: {error:?}")))?;
    let response = rpc(
        "command",
        client.execute_with_retry(&command, one_attempt(), metadata),
    )
    .await?;
    if response.status != v1::execute_command_response::CompletionStatus::Committed as i32 {
        return Err(failure(format!(
            "a command completed as {}",
            response.status
        )));
    }
    Ok(response.commit_sequence)
}

/// Publishes the stream module and mints a capability that may consume and
/// retire its consumers. Returns the module hash and the bearer token.
async fn consumer_capability(
    client: &mut RiffDbClient,
    root: &CallMetadata,
    consume: bool,
) -> TestResult<(Vec<u8>, String)> {
    let redeployment = rpc(
        "contract redeployment",
        client.deploy_contract(
            v1::DeployContractRequest {
                request_id: request_id()?,
                source: STREAMABLE_BUDGET_CONTRACT.to_owned(),
                expected_active_version: None,
                expected_active_bundle_hash: Vec::new(),
                expected_candidate_bundle_hash: Vec::new(),
                retire_serving_versions_before: None,
            },
            root,
        ),
    )
    .await?;
    let Some(v1::deploy_contract_response::Result::AlreadyActive(active)) = redeployment.result
    else {
        return Err(failure("the redeployment did not name the active contract"));
    };
    let publication = rpc(
        "stream module publication",
        client.deploy_reactive_module(
            riffdb_client_rust::app_v1::DeployReactiveModuleRequest {
                contract: Some(riffdb_client_rust::app_v1::ContractSelector {
                    lineage: active.contract_lineage,
                    version: active.contract_version,
                    bundle_hash: active.bundle_hash,
                }),
                source: BUDGET_STREAM_MODULE.to_owned(),
                query_module_hashes: Vec::new(),
                request_id: request_id()?,
            },
            root,
        ),
    )
    .await?;
    let module_hash = publication
        .module
        .ok_or_else(|| failure("the stream module was not published"))?
        .module_hash;
    use v1::capability_permission::Permission;
    let operation = v1::ReactiveOperationPermission {
        contract_lineage: CONTRACT_LINEAGE.to_owned(),
        reactive_module_hash: module_hash.clone(),
        operation_name: BUDGET_STREAM_OPERATION.to_owned(),
    };
    let mut permissions = vec![v1::CapabilityPermission {
        permission: Some(Permission::ReadHealth(v1::Unit {})),
    }];
    if consume {
        permissions.push(v1::CapabilityPermission {
            permission: Some(Permission::ConsumeEventStream(operation.clone())),
        });
    }
    permissions.push(v1::CapabilityPermission {
        permission: Some(Permission::SeekEventStreamConsumer(operation)),
    });
    let created = rpc(
        "consumer capability",
        client.create_capability(
            v1::CreateCapabilityRequest {
                request_id: request_id()?,
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: generate_capability_id()?.into_bytes().to_vec(),
                principal_id: if consume {
                    CONSUMER_NAME.to_owned()
                } else {
                    format!("{CONSUMER_NAME}-without-consume")
                },
                actor_kind: v1::ActorKind::Human as i32,
                requested_lifetime_seconds: CAPABILITY_LIFETIME_SECONDS,
                audiences: vec![AUDIENCE.to_owned()],
                grant: Some(v1::CapabilityGrant {
                    tenant_scope: Some(v1::TenantScope {
                        scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                    }),
                    partition_scope: Some(v1::PartitionScope {
                        scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                    }),
                    permissions,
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
            },
            root,
        ),
    )
    .await?;
    let Some(v1::create_capability_response::Result::Normal(result)) = created.result else {
        return Err(failure(
            "the consumer capability used the wrong result family",
        ));
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = result.result else {
        return Err(failure("the consumer capability was not created"));
    };
    Ok((module_hash, created.token))
}

fn selection(fixture: &Fixture) -> v1::EventConsumerSelection {
    v1::EventConsumerSelection {
        reactive_module_hash: fixture.module_hash.clone(),
        operation_name: BUDGET_STREAM_OPERATION.to_owned(),
        parameters: vec![v1::EventConsumerParameter {
            name: "organization_id".to_owned(),
            value: Some(v1::Value {
                kind: Some(v1::value::Kind::UuidValue(ORGANIZATION.to_vec())),
            }),
        }],
        consumer_name: CONSUMER_NAME.to_owned(),
    }
}

/// One leased event: its identifier and lease token.
#[derive(Clone)]
struct Leased {
    event_id: v1::EventId,
    token: Vec<u8>,
}

/// Pulls `batch` events and returns their leases and the history
/// incarnation they were leased under.
async fn pull(
    fixture: &Fixture,
    client: &mut RiffDbClient,
    batch: u32,
) -> TestResult<(Vec<Leased>, u64)> {
    let response = rpc(
        "consumer pull",
        client.consume_event_stream(
            v1::ConsumeEventStreamRequest {
                request_id: request_id()?,
                selection: Some(selection(fixture)),
                batch_limit: batch,
                in_flight_limit: BATCH,
                lease_seconds: LEASE_SECONDS,
                maximum_wait_nanos: 0,
                progress_cursor: Vec::new(),
            },
            &fixture.consumer,
        ),
    )
    .await
    .map_err(|error| failure(format!("{error}; daemon: {}", fixture.daemon.tail())))?;
    let mut incarnation = response
        .status
        .as_ref()
        .map_or(0, |status| status.history_incarnation);
    let leased = response
        .events
        .into_iter()
        .map(|consumed| {
            let event = consumed
                .event
                .ok_or_else(|| failure("a consumed event has no body"))?;
            incarnation = incarnation.max(event.history_incarnation);
            Ok(Leased {
                event_id: event
                    .event_id
                    .ok_or_else(|| failure("a consumed event has no id"))?,
                token: consumed.lease_token,
            })
        })
        .collect::<TestResult<Vec<_>>>()?;
    Ok((leased, incarnation))
}

fn request(
    fixture: &Fixture,
    request_id: Vec<u8>,
    leases: &[Leased],
    history_incarnation: u64,
) -> v1::AcknowledgeEventStreamRequest {
    v1::AcknowledgeEventStreamRequest {
        request_id,
        selection: Some(selection(fixture)),
        history_incarnation,
        leases: leases
            .iter()
            .map(|lease| v1::EventLeaseEvidence {
                event_id: Some(lease.event_id),
                lease_token: lease.token.clone(),
            })
            .collect(),
    }
}

/// The exact public answer of one acknowledgement request: each lease's
/// result name in request order, or the safe class of a refused call.
async fn send(
    fixture: &Fixture,
    client: &mut RiffDbClient,
    request: v1::AcknowledgeEventStreamRequest,
) -> TestResult<Vec<String>> {
    let event_ids = request
        .leases
        .iter()
        .map(|lease| lease.event_id)
        .collect::<Vec<_>>();
    let answer = tokio::time::timeout(
        RPC_TIMEOUT,
        client.acknowledge_event_stream(request, &fixture.consumer),
    )
    .await
    .map_err(|_| failure("an acknowledgement exceeded its deadline"))?;
    match answer {
        Ok(response) => {
            let answered = response
                .acknowledgements
                .iter()
                .map(|answer| answer.event_id)
                .collect::<Vec<_>>();
            if answered != event_ids {
                return Err(failure(format!(
                    "the answers name {answered:?}, not the request's {event_ids:?}"
                )));
            }
            Ok(response
                .acknowledgements
                .iter()
                .map(|answer| {
                    v1::EventConsumerMutationResult::try_from(answer.result).map_or_else(
                        |_| format!("result {}", answer.result),
                        |result| result.as_str_name().to_owned(),
                    )
                })
                .collect())
        }
        Err(ClientError::Public(error)) => Ok(vec![format!("refused {:?}", error.kind())]),
        Err(other) => Err(failure(format!("acknowledgement failed: {other:?}"))),
    }
}

async fn acknowledge(
    fixture: &Fixture,
    client: &mut RiffDbClient,
    leases: &[Leased],
    history_incarnation: u64,
) -> TestResult<Vec<String>> {
    let request = request(fixture, request_id()?, leases, history_incarnation);
    send(fixture, client, request).await
}

/// The consumer checkpoint's commit sequence, or `None` before the first
/// event.
async fn checkpoint(fixture: &Fixture, client: &mut RiffDbClient) -> TestResult<Option<u64>> {
    let status = rpc(
        "consumer status",
        client.get_event_stream_consumer_status(
            v1::GetEventStreamConsumerStatusRequest {
                request_id: request_id()?,
                selection: Some(selection(fixture)),
            },
            &fixture.consumer,
        ),
    )
    .await?;
    match status.result {
        Some(v1::get_event_stream_consumer_status_response::Result::Found(found)) => Ok(found
            .checkpoint
            .and_then(|checkpoint| checkpoint.position)
            .and_then(|position| match position {
                v1::event_consumer_checkpoint::Position::AfterEventId(event_id) => {
                    Some(event_id.commit_sequence)
                }
                v1::event_consumer_checkpoint::Position::BeforeFirst(_) => None,
            })),
        other => Err(failure(format!("the consumer status was {other:?}"))),
    }
}

fn repeated(answer: &str, count: usize) -> Vec<String> {
    vec![answer.to_owned(); count]
}

fn forged(lease: &Leased) -> Leased {
    Leased {
        event_id: lease.event_id,
        token: vec![0x5a; lease.token.len()],
    }
}

fn expect(label: &str, actual: &[String], expected: &[String]) -> TestResult<()> {
    if actual != expected {
        return Err(failure(format!(
            "{label}: answered {actual:#?}, expected {expected:#?}"
        )));
    }
    Ok(())
}

// req: CON-002, CON-003, CON-004, CON-005, CON-008
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pulled_batch_is_acknowledged_in_one_request_with_one_answer_per_lease() -> TestResult<()>
{
    let fixture = fixture("consumer-ack-batched", u64::from(BATCH) + 8).await?;
    let mut client = connect(fixture.address).await?;
    let root = fixture.database.authenticated()?;
    let before = execute_raw(&mut client, &budget_for([0x01; 16]), &root).await?;
    let (batch, incarnation) = pull(&fixture, &mut client, BATCH).await?;
    let leased = batch
        .iter()
        .map(|lease| lease.event_id.commit_sequence)
        .collect::<Vec<_>>();
    if leased != fixture.sequences[..BATCH as usize] {
        return Err(failure(format!("the pull leased {leased:?}")));
    }
    let answers = acknowledge(&fixture, &mut client, &batch, incarnation).await?;
    expect(
        "one 64-lease request",
        &answers,
        &repeated(APPLIED, BATCH as usize),
    )?;
    let through = checkpoint(&fixture, &mut client).await?;
    if through != Some(fixture.sequences[BATCH as usize - 1]) {
        return Err(failure(format!(
            "the checkpoint is {through:?} after the whole batch applied"
        )));
    }
    // The batch is resolved: the next pull leases the events after it.
    let (next, incarnation) = pull(&fixture, &mut client, 8).await?;
    let leased = next
        .iter()
        .map(|lease| lease.event_id.commit_sequence)
        .collect::<Vec<_>>();
    let tail = &fixture.sequences[BATCH as usize..];
    if leased != tail {
        return Err(failure(format!("the next pull leased {leased:?}")));
    }
    // A batch that skips events leaves exactly its sparse resolutions: the
    // checkpoint holds until the skipped events resolve, advances only
    // through the prefix each request reads, and then through every one.
    let skipping = [next[1].clone(), next[3].clone(), next[6].clone()];
    let answers = acknowledge(&fixture, &mut client, &skipping, incarnation).await?;
    expect("a skipping batch", &answers, &repeated(APPLIED, 3))?;
    if checkpoint(&fixture, &mut client).await? != Some(fixture.sequences[BATCH as usize - 1]) {
        return Err(failure("a skipping batch moved the checkpoint"));
    }
    let answers = acknowledge(&fixture, &mut client, &next[..1], incarnation).await?;
    expect("the first skipped event", &answers, &repeated(APPLIED, 1))?;
    if checkpoint(&fixture, &mut client).await? != Some(tail[0]) {
        return Err(failure("the checkpoint did not advance through its prefix"));
    }
    let rest = [
        next[2].clone(),
        next[4].clone(),
        next[5].clone(),
        next[7].clone(),
    ];
    let answers = acknowledge(&fixture, &mut client, &rest, incarnation).await?;
    expect(
        "the remaining skipped events",
        &answers,
        &repeated(APPLIED, 4),
    )?;
    if checkpoint(&fixture, &mut client).await? != Some(tail[7]) {
        return Err(failure("the checkpoint did not reach the pull's end"));
    }
    // Acknowledgements are operational metadata: they assigned no
    // application commit sequence, so the next command takes the next one.
    let after = execute_raw(&mut client, &budget_for([0x02; 16]), &root).await?;
    if after != before + 1 {
        return Err(failure(format!(
            "the command after the acknowledgements committed at {after}, not {}",
            before + 1
        )));
    }
    Ok(())
}

// req: CON-003, CON-004, CON-005, CON-007
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_batched_acknowledgement_answer_is_decided_per_lease() -> TestResult<()> {
    // 80 events: the 65-event window from the fourth event's checkpoint
    // ends before the 70th.
    let fixture = fixture("consumer-ack-per-lease", 80).await?;
    let sequences = fixture.sequences.clone();
    let mut client = connect(fixture.address).await?;
    let (batch, incarnation) = pull(&fixture, &mut client, 8).await?;
    if batch.len() != 8 {
        return Err(failure(format!("the pull leased {} events", batch.len())));
    }
    // A forged token between two live leases is refused on its own: the
    // first applies and advances the checkpoint, the third resolves sparsely.
    let answers = acknowledge(
        &fixture,
        &mut client,
        &[batch[0].clone(), forged(&batch[1]), batch[2].clone()],
        incarnation,
    )
    .await?;
    expect(
        "a forged middle lease",
        &answers,
        &[APPLIED.to_owned(), STALE.to_owned(), APPLIED.to_owned()],
    )?;
    if checkpoint(&fixture, &mut client).await? != Some(sequences[0]) {
        return Err(failure(
            "the checkpoint did not stop before the stale lease",
        ));
    }
    // An event behind the checkpoint and a sparse resolution answer already
    // resolved, whatever token they carry; the live leases apply, and the
    // checkpoint advances through the sparse one.
    let answers = acknowledge(
        &fixture,
        &mut client,
        &[
            forged(&batch[0]),
            batch[1].clone(),
            forged(&batch[2]),
            batch[3].clone(),
        ],
        incarnation,
    )
    .await?;
    expect(
        "resolved and live leases",
        &answers,
        &[
            ALREADY_RESOLVED.to_owned(),
            APPLIED.to_owned(),
            ALREADY_RESOLVED.to_owned(),
            APPLIED.to_owned(),
        ],
    )?;
    if checkpoint(&fixture, &mut client).await? != Some(sequences[3]) {
        return Err(failure("the checkpoint did not advance through the batch"));
    }
    // An entry that names no stream event refuses the whole request, and
    // nothing is written: the live lease before it still applies afterwards.
    let not_an_event = Leased {
        event_id: v1::EventId {
            commit_sequence: sequences[5],
            event_ordinal: 1,
        },
        token: forged(&batch[5]).token,
    };
    let answers = acknowledge(
        &fixture,
        &mut client,
        &[batch[4].clone(), not_an_event],
        incarnation,
    )
    .await?;
    expect("an entry naming no event", &answers, &[INVALID.to_owned()])?;
    if checkpoint(&fixture, &mut client).await? != Some(sequences[3]) {
        return Err(failure("a refused request moved the checkpoint"));
    }
    // An entry past the window refuses the whole request.
    let past_window = Leased {
        event_id: v1::EventId {
            commit_sequence: sequences[70],
            event_ordinal: 0,
        },
        token: forged(&batch[5]).token,
    };
    let answers = acknowledge(
        &fixture,
        &mut client,
        &[batch[4].clone(), past_window],
        incarnation,
    )
    .await?;
    expect("an entry past the window", &answers, &[INVALID.to_owned()])?;
    // A principal without consume authority is refused the whole request.
    let root = fixture.database.authenticated()?;
    let (_, token) = consumer_capability(&mut client, &root, false).await?;
    let unauthorized = CallMetadata::authenticated(BearerCredential::new(&token)?);
    let refused = client
        .acknowledge_event_stream(
            request(&fixture, request_id()?, &batch[4..], incarnation),
            &unauthorized,
        )
        .await;
    match refused {
        Err(ClientError::Public(error))
            if format!("{:?}", error.kind()) == "AuthorizationDenied" => {}
        other => {
            return Err(failure(format!(
                "an acknowledgement without consume authority answered {other:?}"
            )));
        }
    }
    if checkpoint(&fixture, &mut client).await? != Some(sequences[3]) {
        return Err(failure("a refused request moved the checkpoint"));
    }
    let answers = acknowledge(&fixture, &mut client, &batch[4..], incarnation).await?;
    expect("the remaining leases", &answers, &repeated(APPLIED, 4))?;
    // A retired consumer answers not found on every entry.
    let retired = rpc(
        "consumer retirement",
        client.retire_event_stream_consumer(
            v1::RetireEventStreamConsumerRequest {
                request_id: request_id()?,
                selection: Some(selection(&fixture)),
            },
            &fixture.consumer,
        ),
    )
    .await?;
    if retired.result != v1::EventConsumerMutationResult::Applied as i32 {
        return Err(failure(format!("retirement answered {}", retired.result)));
    }
    let answers = acknowledge(
        &fixture,
        &mut client,
        &[forged(&batch[6]), forged(&batch[7])],
        incarnation,
    )
    .await?;
    expect("a retired consumer", &answers, &repeated(NOT_FOUND, 2))
}

// req: CON-003, CON-005
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_retried_after_an_unknown_outcome_resolves_each_lease_once() -> TestResult<()> {
    let fixture = fixture("consumer-ack-retry", 8).await?;
    let sequences = fixture.sequences.clone();
    let mut client = connect(fixture.address).await?;
    let (batch, incarnation) = pull(&fixture, &mut client, 8).await?;
    if batch.len() != 8 {
        return Err(failure(format!("the pull leased {} events", batch.len())));
    }
    // The first request applies; its caller never learns so.
    let first = request(&fixture, request_id()?, &batch[..4], incarnation);
    let answers = send(&fixture, &mut client, first.clone()).await?;
    expect("the first attempt", &answers, &repeated(APPLIED, 4))?;
    // A retry that reuses the request identifier is refused, not replayed.
    let answers = send(&fixture, &mut client, first).await?;
    if answers.len() != 1 || !answers[0].starts_with("refused ") {
        return Err(failure(format!(
            "a reused request identifier answered {answers:?}"
        )));
    }
    // A retry under a new identifier resolves each lease once.
    let answers = acknowledge(&fixture, &mut client, &batch[..4], incarnation).await?;
    expect("the retry", &answers, &repeated(ALREADY_RESOLVED, 4))?;
    if checkpoint(&fixture, &mut client).await? != Some(sequences[3]) {
        return Err(failure("a retry moved the checkpoint"));
    }
    // Sparse resolutions above the checkpoint also answer already resolved.
    let sparse = [batch[5].clone(), batch[6].clone()];
    let answers = acknowledge(&fixture, &mut client, &sparse, incarnation).await?;
    expect("a sparse batch", &answers, &repeated(APPLIED, 2))?;
    let answers = acknowledge(&fixture, &mut client, &sparse, incarnation).await?;
    expect("a sparse retry", &answers, &repeated(ALREADY_RESOLVED, 2))?;
    if checkpoint(&fixture, &mut client).await? != Some(sequences[3]) {
        return Err(failure("a sparse batch moved the checkpoint"));
    }
    let answers = acknowledge(
        &fixture,
        &mut client,
        &[batch[4].clone(), batch[7].clone()],
        incarnation,
    )
    .await?;
    expect("the remaining leases", &answers, &repeated(APPLIED, 2))?;
    if checkpoint(&fixture, &mut client).await? != Some(sequences[7]) {
        return Err(failure("the checkpoint did not reach the batch's end"));
    }
    Ok(())
}

// req: CON-003, CON-008
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn client_acknowledges_a_pulled_batch_in_one_call() -> TestResult<()> {
    use riffdb_client_rust::{
        ApplicationEventConsumer, ApplicationEventId, ApplicationEventMutationResult,
        ApplicationReactiveOperation, ApplicationUuid, ApplicationValue, EventConsumerOptions,
        StableApplicationClient,
    };
    use std::collections::BTreeMap;

    let fixture = fixture("consumer-ack-sdk", 12).await?;
    let mut client = connect(fixture.address).await?;
    let mut sdk = StableApplicationClient::connect_uri(format!("http://{}", fixture.address))
        .await
        .map_err(|error| failure(format!("SDK connection: {error:?}")))?;
    let module_hash: [u8; 32] = fixture
        .module_hash
        .clone()
        .try_into()
        .map_err(|_| failure("the module hash is not 32 bytes"))?;
    let operation = ApplicationReactiveOperation::new(
        module_hash,
        BUDGET_STREAM_OPERATION,
        BTreeMap::from([(
            "organization_id".to_owned(),
            ApplicationValue::Uuid(ApplicationUuid::from_bytes(ORGANIZATION)),
        )]),
    )
    .map_err(|error| failure(format!("operation: {error:?}")))?;
    let consumer = ApplicationEventConsumer::new(operation, CONSUMER_NAME)
        .map_err(|error| failure(format!("consumer: {error:?}")))?;
    let options = EventConsumerOptions {
        batch_limit: 8,
        in_flight_limit: BATCH,
        lease_seconds: LEASE_SECONDS,
        maximum_wait_nanos: 0,
    };
    let pulled = sdk
        .consume_event_stream(&consumer, options, &fixture.consumer)
        .await
        .map_err(|error| failure(format!("SDK pull: {error:?}")))?;
    if pulled.events.len() != 8 {
        return Err(failure(format!("the SDK pulled {}", pulled.events.len())));
    }
    // The whole pull in one call, one typed answer per delivery in order.
    let answers = sdk
        .acknowledge_events(&consumer, &pulled.events, &fixture.consumer)
        .await
        .map_err(|error| failure(format!("SDK batch: {error:?}")))?;
    let expected = pulled
        .events
        .iter()
        .map(|delivery| delivery.event.id)
        .collect::<Vec<ApplicationEventId>>();
    if answers
        .iter()
        .map(|answer| answer.event_id)
        .collect::<Vec<_>>()
        != expected
        || answers
            .iter()
            .any(|answer| answer.result != ApplicationEventMutationResult::Applied)
    {
        return Err(failure(format!("the SDK batch answered {answers:?}")));
    }
    if checkpoint(&fixture, &mut client).await? != Some(fixture.sequences[7]) {
        return Err(failure("the SDK batch did not advance the checkpoint"));
    }
    // A retried delivery answers already resolved; the single-delivery
    // helper sends a batch of one.
    let again = sdk
        .acknowledge_event(&consumer, &pulled.events[0], &fixture.consumer)
        .await
        .map_err(|error| failure(format!("SDK single: {error:?}")))?;
    if again != ApplicationEventMutationResult::AlreadyResolved {
        return Err(failure(format!("a retried delivery answered {again:?}")));
    }
    let next = sdk
        .consume_event_stream(&consumer, options, &fixture.consumer)
        .await
        .map_err(|error| failure(format!("SDK pull: {error:?}")))?;
    let first = next
        .events
        .first()
        .ok_or_else(|| failure("the second pull leased nothing"))?;
    let single = sdk
        .acknowledge_event(&consumer, first, &fixture.consumer)
        .await
        .map_err(|error| failure(format!("SDK single: {error:?}")))?;
    if single != ApplicationEventMutationResult::Applied
        || checkpoint(&fixture, &mut client).await? != Some(fixture.sequences[8])
    {
        return Err(failure(format!(
            "the single acknowledgement answered {single:?}"
        )));
    }
    // The SDK refuses an empty or unordered batch before sending.
    let unordered = [next.events[2].clone(), next.events[1].clone()];
    for deliveries in [&[][..], &unordered[..]] {
        if sdk
            .acknowledge_events(&consumer, deliveries, &fixture.consumer)
            .await
            .is_ok()
        {
            return Err(failure("the SDK sent an empty or unordered batch"));
        }
    }
    Ok(())
}

/// The `riffdb` binary from this build, beside `riffdbd`, or built into an
/// isolated target directory when this run did not build it.
fn riffdb_cli(scratch: &Path) -> TestResult<PathBuf> {
    let riffdbd = PathBuf::from(env!("CARGO_BIN_EXE_riffdbd"));
    let sibling = riffdbd
        .parent()
        .ok_or_else(|| failure("riffdbd has no directory"))?
        .join("riffdb");
    if sibling.is_file() {
        return Ok(sibling);
    }
    let target = scratch.join("riffdb-cli-target");
    let status = Command::new(env!("CARGO"))
        .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."))
        .args([
            "build",
            "--locked",
            "--quiet",
            "-p",
            "riffdb-cli",
            "--bin",
            "riffdb",
        ])
        .arg("--target-dir")
        .arg(&target)
        .status()?;
    if !status.success() {
        return Err(failure("failed to build the riffdb CLI"));
    }
    Ok(target.join("debug/riffdb"))
}

fn lease_argument(lease: &Leased) -> String {
    let token = lease
        .token
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    format!(
        "{}:{}={token}",
        lease.event_id.commit_sequence, lease.event_id.event_ordinal
    )
}

/// Runs `riffdb event ack` with `leases`, returning its exit success and
/// standard output.
fn cli_ack(
    fixture: &Fixture,
    cli: &Path,
    leases: &[String],
    incarnation: u64,
    output: &str,
) -> TestResult<(bool, String)> {
    let module_hash = fixture
        .module_hash
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    let organization = "7b7b7b7b-7b7b-7b7b-7b7b-7b7b7b7b7b7b";
    let mut command = Command::new(cli);
    command
        .env_clear()
        .env("HOME", &fixture.database.root)
        .env("RIFFDB_CAPABILITY_TOKEN", &fixture.consumer_token)
        .args(["--endpoint", &format!("http://{}", fixture.address)])
        .args(["--output", output, "--max-attempts", "1"])
        .args(["event", "ack", "--module-hash", &module_hash])
        .args(["--operation", BUDGET_STREAM_OPERATION])
        .arg("--parameter")
        .arg(format!(
            "organization_id={{\"type\":\"uuid\",\"value\":\"{organization}\"}}"
        ))
        .args(["--consumer-name", CONSUMER_NAME])
        .args(["--history-incarnation", &incarnation.to_string()]);
    for lease in leases {
        command.arg("--lease").arg(lease);
    }
    let finished = command.output()?;
    Ok((
        finished.status.success(),
        String::from_utf8_lossy(&finished.stdout).into_owned(),
    ))
}

// req: CON-002, CON-005, CON-008
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn acknowledgement_batch_bounds_are_refused_on_grpc_mcp_and_cli() -> TestResult<()> {
    let fixture = fixture("consumer-ack-bounds", u64::from(BATCH) + 1).await?;
    let mut client = connect(fixture.address).await?;
    let (batch, incarnation) = pull(&fixture, &mut client, BATCH).await?;
    if batch.len() != BATCH as usize {
        return Err(failure(format!("the pull leased {} events", batch.len())));
    }
    // gRPC: an empty batch, 65 leases, a descending pair and a duplicate.
    // The SDK refuses each before sending; a raw caller's is refused by the
    // daemon itself.
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{}", fixture.address))?
        .connect()
        .await?;
    // A plain Protobuf codec: the generated clients validate outbound.
    let mut raw = tonic::client::Grpc::new(channel);
    let beyond = Leased {
        event_id: v1::EventId {
            commit_sequence: fixture.sequences[BATCH as usize],
            event_ordinal: 0,
        },
        token: forged(&batch[0]).token,
    };
    let mut oversized = batch.clone();
    oversized.push(beyond);
    for (label, leases) in [
        ("an empty batch", Vec::new()),
        ("65 leases", oversized),
        (
            "a descending pair",
            vec![batch[1].clone(), batch[0].clone()],
        ),
        (
            "a duplicate lease",
            vec![batch[0].clone(), batch[0].clone()],
        ),
    ] {
        let mut call = tonic::Request::new(request(&fixture, request_id()?, &leases, incarnation));
        call.metadata_mut().insert(
            "authorization",
            format!("Bearer {}", fixture.consumer_token).parse()?,
        );
        raw.ready().await?;
        let answered = raw
            .unary(
                call,
                tonic::codegen::http::uri::PathAndQuery::from_static(
                    "/riffdb.v1.EventService/AcknowledgeEventStream",
                ),
                tonic_prost::ProstCodec::<
                    v1::AcknowledgeEventStreamRequest,
                    v1::AcknowledgeEventStreamResponse,
                >::default(),
            )
            .await;
        match answered {
            Err(status) if status.code() == tonic::Code::InvalidArgument => {}
            other => {
                return Err(failure(format!(
                    "the daemon answered {label} with {other:?}; daemon: {}",
                    fixture.daemon.tail()
                )));
            }
        }
        let answers = acknowledge(&fixture, &mut client, &leases, incarnation).await;
        if !matches!(&answers, Err(error) if error.to_string().contains("InvalidOutboundMessage")) {
            return Err(failure(format!("the SDK sent {label}: {answers:?}")));
        }
    }
    // MCP advertises the same bound on the tool it validates input against.
    let tool = riffdb_api_mcp::fixed_tool_registry()
        .map_err(|error| failure(format!("fixed tool registry: {error:?}")))?
        .by_name("riffdb_event_ack")
        .ok_or_else(|| failure("riffdb_event_ack is not registered"))?;
    let schema: serde_json::Value = serde_json::from_str(tool.input_schema().canonical_json())?;
    let leases = &schema["properties"]["leases"];
    if leases["type"] != "array" || leases["minItems"] != 1 || leases["maxItems"] != 64 {
        return Err(failure(format!("the MCP leases schema is {leases}")));
    }
    // The CLI refuses the same shapes locally.
    let cli = riffdb_cli(&fixture.database.root)?;
    let arguments = batch.iter().map(lease_argument).collect::<Vec<_>>();
    let mut too_many = arguments.clone();
    too_many.push(lease_argument(&forged(&Leased {
        event_id: v1::EventId {
            commit_sequence: fixture.sequences[BATCH as usize],
            event_ordinal: 0,
        },
        token: batch[0].token.clone(),
    })));
    for (label, leases) in [
        ("no lease", Vec::new()),
        ("65 leases", too_many),
        (
            "a descending pair",
            vec![arguments[1].clone(), arguments[0].clone()],
        ),
        ("a malformed lease", vec!["1:0".to_owned()]),
    ] {
        let (succeeded, stdout) = cli_ack(&fixture, &cli, &leases, incarnation, "json")?;
        if succeeded {
            return Err(failure(format!("the CLI accepted {label}: {stdout}")));
        }
    }
    // Nothing was written: every lease is still live, and the CLI
    // acknowledges two of them in one request, one answer per line.
    if checkpoint(&fixture, &mut client).await?.is_some() {
        return Err(failure("a refused batch moved the checkpoint"));
    }
    let (succeeded, stdout) = cli_ack(&fixture, &cli, &arguments[..2], incarnation, "human")?;
    let expected = format!(
        "event.ack: updated\n{}:0 applied\n{}:0 applied\n",
        fixture.sequences[0], fixture.sequences[1]
    );
    if !succeeded || stdout != expected {
        return Err(failure(format!("the CLI batch printed {stdout:?}")));
    }
    let answers = acknowledge(&fixture, &mut client, &batch[2..], incarnation).await?;
    expect(
        "the remaining leases",
        &answers,
        &repeated(APPLIED, BATCH as usize - 2),
    )
}
