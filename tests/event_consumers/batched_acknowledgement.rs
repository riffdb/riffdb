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
    fixture_serving(label, allocations, None).await
}

/// As [`fixture`], with the daemon also serving hosted MCP on `mcp`; the
/// consumer capability then carries the MCP audience beside the gRPC one.
async fn fixture_serving(
    label: &str,
    allocations: u64,
    mcp: Option<SocketAddr>,
) -> TestResult<Fixture> {
    let mut database = Database::new(label, Profile::Standard)?;
    let listen = mcp.map(|address| address.to_string());
    let environment = listen
        .as_deref()
        .map(|address| ("RIFFDB_MCP_LISTEN", address))
        .into_iter()
        .collect::<Vec<_>>();
    let daemon = Daemon::spawn(&database, &environment)?;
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
    let (module_hash, consumer_token) =
        consumer_capability(&mut client, &root, true, &audiences(mcp)).await?;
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

/// The audiences a capability presents: gRPC, and hosted MCP when served.
fn audiences(mcp: Option<SocketAddr>) -> Vec<String> {
    let mut audiences = vec![AUDIENCE.to_owned()];
    audiences.extend(mcp.map(|address| format!("http://{address}/mcp")));
    // Capability audiences travel in canonical order.
    audiences.sort_unstable();
    audiences
}

/// Publishes the stream module and mints a capability that may consume and
/// retire its consumers. Returns the module hash and the bearer token.
async fn consumer_capability(
    client: &mut RiffDbClient,
    root: &CallMetadata,
    consume: bool,
    audiences: &[String],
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
                audiences: audiences.to_vec(),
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
                rotates_capability_id: None,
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
    send_as(&fixture.consumer, client, request).await
}

/// As [`send`], under `consumer`'s capability.
async fn send_as(
    consumer: &CallMetadata,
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
        client.acknowledge_event_stream(request, consumer),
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
    // A stream event this consumer never leased answers stale on its own.
    let unleased = Leased {
        event_id: v1::EventId {
            commit_sequence: sequences[9],
            event_ordinal: 0,
        },
        token: forged(&batch[5]).token,
    };
    let answers = acknowledge(
        &fixture,
        &mut client,
        &[
            forged(&batch[0]),
            batch[1].clone(),
            forged(&batch[2]),
            batch[3].clone(),
            unleased,
        ],
        incarnation,
    )
    .await?;
    expect(
        "resolved, live and unleased leases",
        &answers,
        &[
            ALREADY_RESOLVED.to_owned(),
            APPLIED.to_owned(),
            ALREADY_RESOLVED.to_owned(),
            APPLIED.to_owned(),
            STALE.to_owned(),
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
    let (_, token) = consumer_capability(&mut client, &root, false, &audiences(None)).await?;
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

/// The `riffdb` binary the nextest setup built, else the one from this build
/// beside `riffdbd`, else one built into an isolated target directory (a
/// plain `cargo test` run that did not build it).
fn riffdb_cli(scratch: &Path) -> TestResult<PathBuf> {
    // Built before the run by scripts/nextest-sibling-binaries.
    if let Some(built) = std::env::var_os("RIFFDB_TEST_RIFFDB_BIN") {
        return Ok(PathBuf::from(built));
    }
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

/// A row-policy-protected stream: each document's events are readable only
/// by its current owner, and a transfer changes the owner.
const PROTECTED_CONTRACT: &str = r#"
contract ProtectedBatch version 1 {
  entity Document {
    key (org_id: uuid, doc_id: uuid)
    field owner_id: uuid
  }
  event Added {
    partition_by (org_id)
    policy_anchor current Document(org_id: org_id, doc_id: doc_id)
    org_id: uuid
    doc_id: uuid
    amount: i64
  }
  aggregate Documents {
    root Document
    partition_by org_id
    conflict_key (org_id, doc_id)
  }
  row policy Ownership on Document {
    allow read when owner_id == principal.id
    allow create when true
    allow update when true
  }
  command CreateDocument {
    input request_key: string<128>
    input org_id: uuid
    input doc_id: uuid
    input owner_id: uuid
    idempotency_key request_key
    create Document(org_id, doc_id) as stored else Exists {}
    set stored.owner_id = owner_id
    emit Added { org_id: org_id, doc_id: doc_id, amount: 7 }
    return Created {}
  }
  command TransferDocument {
    input request_key: string<128>
    input org_id: uuid
    input doc_id: uuid
    input owner_id: uuid
    idempotency_key request_key
    mutate Document(org_id, doc_id) as stored else Missing {}
    overwrite stored.owner_id = owner_id
    return Transferred {}
  }
}
"#;
const PROTECTED_MODULE: &str = r#"
reactive DocumentActivity version 1 {
  stream DocumentAdded($org_id: Document.org_id) {
    partition (org_id = $org_id);
    event Added select (org_id, doc_id, amount);
  }
}
"#;
const PROTECTED_OPERATION: &str = "DocumentAdded";
const OWNER: &str = "018f0000-0000-7000-8000-000000000103";
const STRANGER: &str = "018f0000-0000-7000-8000-000000000104";
const STATE_CHANGED: &str = "EVENT_CONSUMER_MUTATION_RESULT_STATE_CHANGED";

/// Mints a capability for `principal` holding `permissions` (in canonical
/// order, naming the application role `role`), row policy `Ownership` for
/// `operations`, and every `Document` field.
async fn row_policy_capability(
    client: &mut RiffDbClient,
    root: &CallMetadata,
    bundle: &riffdb_contract_ir::ContractBundle,
    principal: &str,
    role: u8,
    permissions: Vec<v1::capability_permission::Permission>,
    operations: &[v1::CapabilityRowPolicyOperation],
) -> TestResult<CallMetadata> {
    let lineage = bundle.lineage().as_str().to_owned();
    let entity = &bundle.schema().entities()[0];
    let mut field_ids = entity
        .record()
        .fields()
        .iter()
        .map(|field| field.id().get())
        .collect::<Vec<_>>();
    field_ids.sort_unstable();
    let created = rpc(
        "row-policy capability",
        client.create_capability(
            v1::CreateCapabilityRequest {
                rotates_capability_id: None,
                request_id: request_id()?,
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: generate_capability_id()?.into_bytes().to_vec(),
                principal_id: principal.to_owned(),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: CAPABILITY_LIFETIME_SECONDS,
                audiences: vec![AUDIENCE.to_owned()],
                grant: Some(v1::CapabilityGrant {
                    tenant_scope: Some(v1::TenantScope {
                        scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                    }),
                    partition_scope: Some(v1::PartitionScope {
                        scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                    }),
                    permissions: permissions
                        .into_iter()
                        .map(|permission| v1::CapabilityPermission {
                            permission: Some(permission),
                        })
                        .collect(),
                    field_visibility: vec![v1::EntityFieldVisibility {
                        contract_lineage: lineage.clone(),
                        entity_type_id: entity.id().get(),
                        field_ids,
                        secret_field_ids: Vec::new(),
                    }],
                    max_scan_rows: 100,
                    row_policy: Some(v1::CapabilityRowPolicyGrant {
                        application_role_hash: vec![role; 32],
                        principal_facts: Vec::new(),
                        policies: vec![v1::CapabilityRowPolicyBinding {
                            contract_lineage: lineage,
                            policy_name: "Ownership".to_owned(),
                            entity_type_id: entity.id().get(),
                            operations: operations
                                .iter()
                                .map(|operation| *operation as i32)
                                .collect(),
                        }],
                    }),
                    ..Default::default()
                }),
            },
            root,
        ),
    )
    .await?;
    let Some(v1::create_capability_response::Result::Normal(result)) = created.result else {
        return Err(failure("the capability used the wrong result family"));
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = result.result else {
        return Err(failure("the capability was not created"));
    };
    Ok(CallMetadata::authenticated(BearerCredential::new(
        &created.token,
    )?))
}

// req: CON-003, CON-005, CON-007
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_protected_batch_revalidates_current_row_policy_per_request() -> TestResult<()> {
    use riffdb_client_rust::{
        ApplicationCommand, ApplicationUuid, ApplicationValue, StableApplicationClient,
    };
    use std::collections::BTreeMap;
    use v1::capability_permission::Permission;

    let mut database = Database::new("consumer-ack-protected", Profile::Standard)?;
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database
        .bootstrap_and_deploy_source(address, PROTECTED_CONTRACT)
        .await?;
    let root = database.authenticated()?;
    let mut client = connect(address).await?;
    let bundle = riffdb_contract_compiler::compile_contract_source(PROTECTED_CONTRACT)?;
    let lineage = bundle.lineage().as_str().to_owned();
    let redeployment = rpc(
        "contract redeployment",
        client.deploy_contract(
            v1::DeployContractRequest {
                request_id: request_id()?,
                source: PROTECTED_CONTRACT.to_owned(),
                expected_active_version: None,
                expected_active_bundle_hash: Vec::new(),
                expected_candidate_bundle_hash: Vec::new(),
                retire_serving_versions_before: None,
            },
            &root,
        ),
    )
    .await?;
    let Some(v1::deploy_contract_response::Result::AlreadyActive(active)) = redeployment.result
    else {
        return Err(failure("the redeployment did not name the active contract"));
    };
    let module_hash = rpc(
        "protected stream module publication",
        client.deploy_reactive_module(
            riffdb_client_rust::app_v1::DeployReactiveModuleRequest {
                contract: Some(riffdb_client_rust::app_v1::ContractSelector {
                    lineage: active.contract_lineage,
                    version: active.contract_version,
                    bundle_hash: active.bundle_hash,
                }),
                source: PROTECTED_MODULE.to_owned(),
                query_module_hashes: Vec::new(),
                request_id: request_id()?,
            },
            &root,
        ),
    )
    .await?
    .module
    .ok_or_else(|| failure("the protected stream module was not published"))?
    .module_hash;
    let command_id = |name: &str| -> TestResult<Permission> {
        let command = bundle
            .commands()
            .iter()
            .find(|command| command.name() == name)
            .ok_or_else(|| failure(format!("no command {name}")))?;
        Ok(Permission::InvokeCommand(v1::LineageScopedStableId {
            contract_lineage: lineage.clone(),
            stable_id: command.command_id().get(),
        }))
    };
    let writer = row_policy_capability(
        &mut client,
        &root,
        &bundle,
        OWNER,
        0x60,
        vec![
            command_id("CreateDocument")?,
            command_id("TransferDocument")?,
            Permission::ApplicationRoleIdentity(vec![0x60; 32]),
        ],
        &[
            v1::CapabilityRowPolicyOperation::Create,
            v1::CapabilityRowPolicyOperation::Update,
        ],
    )
    .await?;
    let operation = v1::ReactiveOperationPermission {
        contract_lineage: lineage.clone(),
        reactive_module_hash: module_hash.clone(),
        operation_name: PROTECTED_OPERATION.to_owned(),
    };
    let consumer = row_policy_capability(
        &mut client,
        &root,
        &bundle,
        OWNER,
        0x61,
        vec![
            Permission::ApplicationRoleIdentity(vec![0x61; 32]),
            Permission::ConsumeEventStream(operation),
        ],
        &[v1::CapabilityRowPolicyOperation::Read],
    )
    .await?;

    let organization = [0x31_u8; 16];
    let document = |ordinal: u8| {
        let mut bytes = [0x52_u8; 16];
        bytes[15] = ordinal;
        ApplicationValue::Uuid(ApplicationUuid::from_bytes(bytes))
    };
    let mut stable = StableApplicationClient::connect_uri(format!("http://{address}"))
        .await
        .map_err(|error| failure(format!("SDK connection: {error:?}")))?;
    let mut write = async |command: &str, key: String, ordinal: u8, owner: &str| {
        let written = stable
            .execute_command(
                ApplicationCommand::new(
                    command,
                    Some(1),
                    BTreeMap::from([
                        ("request_key".to_owned(), ApplicationValue::String(key)),
                        (
                            "org_id".to_owned(),
                            ApplicationValue::Uuid(ApplicationUuid::from_bytes(organization)),
                        ),
                        ("doc_id".to_owned(), document(ordinal)),
                        (
                            "owner_id".to_owned(),
                            ApplicationValue::Uuid(ApplicationUuid::from_text(owner)?),
                        ),
                    ]),
                )?,
                one_attempt(),
                &writer,
            )
            .await
            .map_err(|error| failure(format!("{command}: {error:?}")))?;
        if written.outcome.is_none() {
            return Err(failure(format!("{command} declared no outcome")));
        }
        TestResult::Ok(())
    };
    for ordinal in 0..4 {
        write(
            "CreateDocument",
            format!("create-{ordinal}"),
            ordinal,
            OWNER,
        )
        .await?;
    }

    let selection = v1::EventConsumerSelection {
        reactive_module_hash: module_hash.clone(),
        operation_name: PROTECTED_OPERATION.to_owned(),
        parameters: vec![v1::EventConsumerParameter {
            name: "org_id".to_owned(),
            value: Some(v1::Value {
                kind: Some(v1::value::Kind::UuidValue(organization.to_vec())),
            }),
        }],
        consumer_name: "protected-batch".to_owned(),
    };
    let pulled = rpc(
        "protected pull",
        client.consume_event_stream(
            v1::ConsumeEventStreamRequest {
                request_id: request_id()?,
                selection: Some(selection.clone()),
                batch_limit: 4,
                in_flight_limit: 4,
                lease_seconds: LEASE_SECONDS,
                maximum_wait_nanos: 0,
                progress_cursor: Vec::new(),
            },
            &consumer,
        ),
    )
    .await?;
    let mut incarnation = pulled
        .status
        .as_ref()
        .map_or(0, |status| status.history_incarnation);
    let leases = pulled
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
    if leases.len() != 4 {
        return Err(failure(format!("the owner pulled {} events", leases.len())));
    }
    let acknowledge = |leases: &[Leased]| v1::AcknowledgeEventStreamRequest {
        request_id: Vec::new(),
        selection: Some(selection.clone()),
        history_incarnation: incarnation,
        leases: leases
            .iter()
            .map(|lease| v1::EventLeaseEvidence {
                event_id: Some(lease.event_id),
                lease_token: lease.token.clone(),
            })
            .collect(),
    };
    let mut send_batch = async |label: &str, leases: &[Leased], expected: &[&str]| {
        let mut request = acknowledge(leases);
        request.request_id = request_id()?;
        let answers = send_as(&consumer, &mut client, request).await?;
        let expected = expected
            .iter()
            .map(|answer| (*answer).to_owned())
            .collect::<Vec<_>>();
        expect(label, &answers, &expected)
    };

    // Under permitting policy each lease is answered by its own state: the
    // live lease applies and a forged one is stale.
    send_batch(
        "a permitted batch",
        &[leases[0].clone(), forged(&leases[1])],
        &[APPLIED, STALE],
    )
    .await?;
    send_batch("the second lease", &leases[1..2], &[APPLIED]).await?;
    // Once current policy denies one entry above the checkpoint, the whole
    // request answers state changed and writes nothing.
    write("TransferDocument", "transfer-3".to_owned(), 3, STRANGER).await?;
    send_batch(
        "a batch the policy now denies",
        &leases[2..4],
        &[STATE_CHANGED, STATE_CHANGED],
    )
    .await?;
    send_batch("the permitted lease alone", &leases[2..3], &[APPLIED]).await?;
    send_batch("the denied lease alone", &leases[3..4], &[STATE_CHANGED]).await?;
    // An entry behind the checkpoint answers already resolved without
    // revalidation, though current policy now denies it too.
    write("TransferDocument", "transfer-0".to_owned(), 0, STRANGER).await?;
    send_batch(
        "entries behind the checkpoint",
        &[leases[0].clone(), forged(&leases[1]), leases[2].clone()],
        &[ALREADY_RESOLVED, ALREADY_RESOLVED, ALREADY_RESOLVED],
    )
    .await?;
    drop(stable);
    daemon.shutdown()?;
    Ok(())
}

/// One bounded hosted MCP request over loopback HTTP/1.1: the response's
/// HTTP status, its session header, and its JSON-RPC body.
fn mcp_post(
    address: SocketAddr,
    token: &str,
    session: Option<&str>,
    body: &serde_json::Value,
) -> TestResult<(u16, Option<String>, Option<serde_json::Value>)> {
    use std::io::{BufReader, Read, Write};
    const LIMIT: u64 = 4 * 1024 * 1024;
    let body = serde_json::to_vec(body)?;
    let mut stream = std::net::TcpStream::connect_timeout(&address, RPC_TIMEOUT)?;
    stream.set_read_timeout(Some(RPC_TIMEOUT))?;
    stream.set_write_timeout(Some(RPC_TIMEOUT))?;
    write!(
        stream,
        "POST /mcp HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer {token}\r\n\
         Content-Type: application/json\r\nAccept: application/json, text/event-stream\r\n\
         Mcp-Protocol-Version: {}\r\nContent-Length: {}\r\nConnection: close\r\n",
        riffdb_api_mcp::MCP_PROTOCOL_VERSION,
        body.len()
    )?;
    if let Some(session) = session {
        write!(stream, "Mcp-Session-Id: {session}\r\n")?;
    }
    stream.write_all(b"\r\n")?;
    stream.write_all(&body)?;
    stream.flush()?;
    let mut response = Vec::new();
    BufReader::new(stream)
        .take(LIMIT)
        .read_to_end(&mut response)?;
    let text = String::from_utf8(response)?;
    let (head, payload) = text
        .split_once("\r\n\r\n")
        .ok_or_else(|| failure("an MCP response has no header end"))?;
    let mut lines = head.lines();
    let status = lines
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .ok_or_else(|| failure("an MCP response has no status"))?
        .parse::<u16>()?;
    let mut session_id = None;
    let mut chunked = false;
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        if name.trim().eq_ignore_ascii_case("mcp-session-id") {
            session_id = Some(value.trim().to_owned());
        }
        if name.trim().eq_ignore_ascii_case("transfer-encoding")
            && value.to_ascii_lowercase().contains("chunked")
        {
            chunked = true;
        }
    }
    let mut decoded = String::new();
    if chunked {
        let mut rest = payload;
        while let Some((size, tail)) = rest.split_once("\r\n") {
            let size = usize::from_str_radix(size.split(';').next().unwrap_or("").trim(), 16)?;
            if size == 0 || tail.len() < size {
                break;
            }
            decoded.push_str(&tail[..size]);
            rest = tail[size..].strip_prefix("\r\n").unwrap_or(&tail[size..]);
        }
    } else {
        decoded.push_str(payload);
    }
    let json = decoded.lines().find_map(|line| {
        let line = line.strip_prefix("data:").unwrap_or(line).trim();
        line.starts_with('{')
            .then(|| serde_json::from_str::<serde_json::Value>(line).ok())
            .flatten()
    });
    Ok((status, session_id, json))
}

/// An initialized hosted MCP session under `token`.
fn mcp_session(address: SocketAddr, token: &str) -> TestResult<String> {
    let (status, session, _) = mcp_post(
        address,
        token,
        None,
        &serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": riffdb_api_mcp::MCP_PROTOCOL_VERSION,
                "capabilities": {},
                "clientInfo": {"name": "batched-acknowledgement", "version": "1.0"}
            }
        }),
    )?;
    let session = session
        .filter(|_| status == 200)
        .ok_or_else(|| failure(format!("MCP initialize answered HTTP {status}")))?;
    let (status, _, _) = mcp_post(
        address,
        token,
        Some(&session),
        &serde_json::json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
    )?;
    if !(200..300).contains(&status) {
        return Err(failure(format!("MCP initialized answered HTTP {status}")));
    }
    Ok(session)
}

/// The `riffdb_event_ack` arguments for `leases` of the fixture's consumer.
fn mcp_ack_arguments(fixture: &Fixture, leases: &[Leased], incarnation: u64) -> serde_json::Value {
    let module_hash = fixture
        .module_hash
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    let leases = leases
        .iter()
        .map(|lease| {
            serde_json::json!({
                "event_id": format!(
                    "{}:{}",
                    lease.event_id.commit_sequence, lease.event_id.event_ordinal
                ),
                "lease_token": lease
                    .token
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>(),
            })
        })
        .collect::<Vec<_>>();
    serde_json::json!({
        "module_hash": module_hash,
        "operation_name": BUDGET_STREAM_OPERATION,
        "parameters": {
            "organization_id": {"type": "uuid", "value": "7b7b7b7b-7b7b-7b7b-7b7b-7b7b7b7b7b7b"}
        },
        "consumer_name": CONSUMER_NAME,
        "leases": leases,
        "history_incarnation": incarnation.to_string(),
    })
}

fn mcp_call(arguments: serde_json::Value, id: u64) -> serde_json::Value {
    serde_json::json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "tools/call",
        "params": {"name": "riffdb_event_ack", "arguments": arguments}
    })
}

/// The structured `riffdb_event_ack` result each MCP surface answers for
/// `leases`, one `{event_id, result}` per lease in request order.
fn mcp_answer(leases: &[Leased], result: &str) -> serde_json::Value {
    serde_json::json!({
        "completed": {
            "acknowledgements": leases
                .iter()
                .map(|lease| serde_json::json!({
                    "event_id": format!(
                        "{}:{}",
                        lease.event_id.commit_sequence, lease.event_id.event_ordinal
                    ),
                    "result": result,
                }))
                .collect::<Vec<_>>()
        }
    })
}

/// A tool call refused before any acknowledgement: a JSON-RPC error or a
/// tool error result.
fn mcp_refused(response: &serde_json::Value) -> bool {
    response.get("error").is_some() || response["result"]["isError"] == serde_json::json!(true)
}

/// The `riffdb-mcp` stdio bridge the nextest setup built, else the one from
/// this build beside `riffdbd`, else one built into an isolated target
/// directory (a plain `cargo test` run that did not build it).
fn riffdb_mcp(scratch: &Path) -> TestResult<PathBuf> {
    // Built before the run by scripts/nextest-sibling-binaries.
    if let Some(built) = std::env::var_os("RIFFDB_TEST_RIFFDB_MCP_BIN") {
        return Ok(PathBuf::from(built));
    }
    let riffdbd = PathBuf::from(env!("CARGO_BIN_EXE_riffdbd"));
    let sibling = riffdbd
        .parent()
        .ok_or_else(|| failure("riffdbd has no directory"))?
        .join("riffdb-mcp");
    if sibling.is_file() {
        return Ok(sibling);
    }
    let target = scratch.join("riffdb-mcp-target");
    let status = Command::new(env!("CARGO"))
        .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."))
        .args([
            "build",
            "--locked",
            "--quiet",
            "-p",
            "riffdb-mcp-stdio",
            "--bin",
            "riffdb-mcp",
        ])
        .arg("--target-dir")
        .arg(&target)
        .status()?;
    if !status.success() {
        return Err(failure("failed to build riffdb-mcp"));
    }
    Ok(target.join("debug/riffdb-mcp"))
}

/// One `riffdb-mcp` stdio bridge to the fixture's daemon under `token`,
/// initialized, answering one `tools/call` per line.
struct StdioBridge {
    child: std::process::Child,
    stdin: std::process::ChildStdin,
    stdout: std::io::BufReader<std::process::ChildStdout>,
}

impl StdioBridge {
    fn spawn(fixture: &Fixture, token: &str) -> TestResult<Self> {
        Self::spawn_for(&fixture.database, fixture.address, token)
    }

    fn spawn_for(database: &Database, address: SocketAddr, token: &str) -> TestResult<Self> {
        use std::process::Stdio;
        let mut child = Command::new(riffdb_mcp(&database.root)?)
            .env_clear()
            .env("RIFFDB_MCP_ENDPOINT", format!("http://{address}"))
            .env("RIFFDB_MCP_CAPABILITY_TOKEN", token)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| failure("riffdb-mcp has no stdin"))?;
        let stdout = std::io::BufReader::new(
            child
                .stdout
                .take()
                .ok_or_else(|| failure("riffdb-mcp has no stdout"))?,
        );
        let mut bridge = Self {
            child,
            stdin,
            stdout,
        };
        let initialized = bridge.roundtrip(&serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": riffdb_api_mcp::MCP_PROTOCOL_VERSION,
                "capabilities": {},
                "clientInfo": {"name": "batched-acknowledgement-stdio", "version": "1.0"}
            }
        }))?;
        if initialized.get("error").is_some() {
            return Err(failure(format!("riffdb-mcp initialize: {initialized}")));
        }
        bridge
            .send(&serde_json::json!({"jsonrpc": "2.0", "method": "notifications/initialized"}))?;
        Ok(bridge)
    }

    fn send(&mut self, message: &serde_json::Value) -> TestResult<()> {
        use std::io::Write;
        serde_json::to_writer(&mut self.stdin, message)?;
        self.stdin.write_all(b"\n")?;
        self.stdin.flush()?;
        Ok(())
    }

    fn roundtrip(&mut self, message: &serde_json::Value) -> TestResult<serde_json::Value> {
        use std::io::{BufRead, Read};
        self.send(message)?;
        let mut line = Vec::new();
        (&mut self.stdout)
            .take(4 * 1024 * 1024)
            .read_until(b'\n', &mut line)?;
        if line.is_empty() {
            return Err(failure("riffdb-mcp closed its stdout"));
        }
        Ok(serde_json::from_slice(&line)?)
    }
}

impl Drop for StdioBridge {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

// req: CON-005, CON-007, CON-008
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn riffdb_event_ack_answers_each_lease_over_hosted_and_stdio_mcp() -> TestResult<()> {
    let reservation = std::net::TcpListener::bind("127.0.0.1:0")?;
    let mcp = reservation.local_addr()?;
    drop(reservation);
    let fixture = fixture_serving("consumer-ack-mcp", 8, Some(mcp)).await?;
    let mut client = connect(fixture.address).await?;
    let (batch, incarnation) = pull(&fixture, &mut client, 8).await?;
    if batch.len() != 8 {
        return Err(failure(format!("the pull leased {} events", batch.len())));
    }
    let registry = riffdb_api_mcp::fixed_tool_registry()
        .map_err(|error| failure(format!("fixed tool registry: {error:?}")))?;
    let tool = registry
        .by_name("riffdb_event_ack")
        .ok_or_else(|| failure("riffdb_event_ack is not registered"))?;
    if tool.result_schema().schema_id() != "riffdb.fixed-tool/riffdb_event_ack/result/v1" {
        return Err(failure("riffdb_event_ack names another result schema"));
    }

    // Hosted MCP acknowledges two leases in one call, one answer per lease.
    let session = mcp_session(mcp, &fixture.consumer_token)?;
    let call = mcp_call(mcp_ack_arguments(&fixture, &batch[..2], incarnation), 2);
    let (status, _, response) = mcp_post(mcp, &fixture.consumer_token, Some(&session), &call)?;
    let response = response.ok_or_else(|| failure(format!("hosted MCP answered HTTP {status}")))?;
    if response["result"]["structuredContent"] != mcp_answer(&batch[..2], "applied") {
        return Err(failure(format!("hosted MCP answered {response}")));
    }

    // The stdio bridge adapts the same service over gRPC.
    let mut bridge = StdioBridge::spawn(&fixture, &fixture.consumer_token)?;
    let response = bridge.roundtrip(&mcp_call(
        mcp_ack_arguments(&fixture, &batch[2..4], incarnation),
        2,
    ))?;
    if response["result"]["structuredContent"] != mcp_answer(&batch[2..4], "applied") {
        return Err(failure(format!("stdio MCP answered {response}")));
    }
    // A retry answers already resolved on each surface.
    let response = bridge.roundtrip(&mcp_call(
        mcp_ack_arguments(&fixture, &batch[..4], incarnation),
        3,
    ))?;
    if response["result"]["structuredContent"] != mcp_answer(&batch[..4], "already_resolved") {
        return Err(failure(format!("stdio MCP retry answered {response}")));
    }
    drop(bridge);
    if checkpoint(&fixture, &mut client).await? != Some(fixture.sequences[3]) {
        return Err(failure(
            "MCP acknowledgements did not advance the checkpoint",
        ));
    }

    // A principal without consume authority is refused on both surfaces,
    // and nothing is written.
    let root = fixture.database.authenticated()?;
    let (_, unauthorized) =
        consumer_capability(&mut client, &root, false, &audiences(Some(mcp))).await?;
    let session = mcp_session(mcp, &unauthorized)?;
    let call = mcp_call(mcp_ack_arguments(&fixture, &batch[4..], incarnation), 2);
    let (status, _, response) = mcp_post(mcp, &unauthorized, Some(&session), &call)?;
    let response = response.ok_or_else(|| failure(format!("hosted MCP answered HTTP {status}")))?;
    if !mcp_refused(&response) {
        return Err(failure(format!(
            "hosted MCP acknowledged without consume authority: {response}"
        )));
    }
    let mut bridge = StdioBridge::spawn(&fixture, &unauthorized)?;
    let response = bridge.roundtrip(&mcp_call(
        mcp_ack_arguments(&fixture, &batch[4..], incarnation),
        2,
    ))?;
    if !mcp_refused(&response) {
        return Err(failure(format!(
            "stdio MCP acknowledged without consume authority: {response}"
        )));
    }
    drop(bridge);
    if checkpoint(&fixture, &mut client).await? != Some(fixture.sequences[3]) {
        return Err(failure(
            "a refused MCP acknowledgement moved the checkpoint",
        ));
    }
    let answers = acknowledge(&fixture, &mut client, &batch[4..], incarnation).await?;
    expect("the remaining leases", &answers, &repeated(APPLIED, 4))
}

/// Why `response` is not a redacted, non-retryable validation refusal of
/// the caller's input: a tool error result whose public error names the
/// `invalid_argument` class and `correct_request`, never the retryable
/// internal `backend_response` error, and never echoing `submitted`.
fn validation_refusal_defect(response: &serde_json::Value, submitted: &[String]) -> Option<String> {
    if response.get("error").is_some() || response["result"]["isError"] != serde_json::json!(true) {
        return Some(format!("not a tool error result: {response}"));
    }
    let Some(text) = response["result"]["content"][0]["text"].as_str() else {
        return Some(format!("no error text: {response}"));
    };
    let Ok(error) = serde_json::from_str::<serde_json::Value>(text) else {
        return Some(format!("error text is not JSON: {text}"));
    };
    if error["class"] != "invalid_argument" || error["recovery_action"] != "correct_request" {
        return Some(format!("not the validation class: {text}"));
    }
    submitted
        .iter()
        .find(|value| text.contains(value.as_str()))
        .map(|value| format!("the refusal echoes {value:?}: {text}"))
}

// req: CON-008, MCP-023
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fixed_tool_decode_refusals_are_validation_over_hosted_and_stdio_mcp() -> TestResult<()> {
    let reservation = std::net::TcpListener::bind("127.0.0.1:0")?;
    let mcp = reservation.local_addr()?;
    drop(reservation);
    let fixture = fixture_serving("consumer-mcp-decode", 2, Some(mcp)).await?;
    let mut client = connect(fixture.address).await?;
    let (batch, incarnation) = pull(&fixture, &mut client, 2).await?;
    if batch.len() != 2 {
        return Err(failure(format!("the pull leased {} events", batch.len())));
    }
    // Each input passes its tool's input schema and fails fixed-tool
    // decoding or the service request's own checks.
    let zero = {
        let mut arguments = mcp_ack_arguments(&fixture, &batch[..1], incarnation);
        arguments["leases"][0]["event_id"] = serde_json::json!("0:0");
        arguments
    };
    let single = |event_id: &str| {
        let mut arguments = mcp_ack_arguments(&fixture, &batch[..1], incarnation);
        let lease = arguments["leases"][0].clone();
        let object = arguments
            .as_object_mut()
            .expect("tool arguments are an object");
        object.remove("leases");
        object.insert("event_id".to_owned(), serde_json::json!(event_id));
        object.insert("lease_token".to_owned(), lease["lease_token"].clone());
        arguments
    };
    let seek = {
        let mut arguments = mcp_ack_arguments(&fixture, &batch[..1], incarnation);
        let object = arguments
            .as_object_mut()
            .expect("tool arguments are an object");
        object.remove("leases");
        object.remove("history_incarnation");
        object.insert("checkpoint".to_owned(), serde_json::json!("0:0"));
        arguments
    };
    // A recognizable submitted value the refusal must not echo.
    let canary = "Y2FuYXJ5LWtleQ==";
    let token = lease_argument(&batch[0]);
    let token = token
        .split_once('=')
        .map_or(token.as_str(), |(_, token)| token)
        .to_owned();
    let calls = [
        (
            "a descending pair",
            "riffdb_event_ack",
            mcp_ack_arguments(&fixture, &[batch[1].clone(), batch[0].clone()], incarnation),
        ),
        (
            "a duplicate lease",
            "riffdb_event_ack",
            mcp_ack_arguments(&fixture, &[batch[0].clone(), batch[0].clone()], incarnation),
        ),
        ("event id 0:0", "riffdb_event_ack", zero),
        ("a nack of event id 0:0", "riffdb_event_nack", single("0:0")),
        (
            "a nack of a malformed event id",
            "riffdb_event_nack",
            single("x:y"),
        ),
        ("a seek to checkpoint 0:0", "riffdb_event_seek", seek),
        // Hosted refuses it building the service request; the stdio bridge
        // converts it to gRPC and the SDK refuses it before sending
        // (InvalidOutboundMessage), which must also read as the caller's.
        (
            "an empty contract lineage",
            "riffdb_entity_get",
            serde_json::json!({
                "contract": {"exact": {"contract_lineage": "", "contract_version": "1"}},
                "entity_type_id": 1,
                "entity_key": canary,
                "fields": [],
            }),
        ),
    ];
    let submitted = vec!["0:0".to_owned(), "x:y".to_owned(), canary.to_owned(), token];
    let call = |name: &str, arguments: &serde_json::Value, id: u64| {
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "tools/call",
            "params": {"name": name, "arguments": arguments}
        })
    };

    let session = mcp_session(mcp, &fixture.consumer_token)?;
    let mut bridge = StdioBridge::spawn(&fixture, &fixture.consumer_token)?;
    let mut defects = Vec::new();
    for (id, (label, name, arguments)) in (2_u64..).zip(&calls) {
        let message = call(name, arguments, id);
        let (status, _, hosted) = mcp_post(mcp, &fixture.consumer_token, Some(&session), &message)?;
        let hosted = hosted.ok_or_else(|| failure(format!("hosted MCP answered HTTP {status}")))?;
        if let Some(defect) = validation_refusal_defect(&hosted, &submitted) {
            defects.push(format!("hosted {name} with {label}: {defect}"));
        }
        let stdio = bridge.roundtrip(&message)?;
        if let Some(defect) = validation_refusal_defect(&stdio, &submitted) {
            defects.push(format!("stdio {name} with {label}: {defect}"));
        }
    }
    drop(bridge);
    if !defects.is_empty() {
        return Err(failure(defects.join("\n")));
    }
    // Nothing was written: both leases are still live.
    if checkpoint(&fixture, &mut client).await?.is_some() {
        return Err(failure("a refused MCP call moved the checkpoint"));
    }
    let answers = acknowledge(&fixture, &mut client, &batch, incarnation).await?;
    expect("the leases", &answers, &repeated(APPLIED, 2))
}

/// A contract with one indexed entity, so a named query over it can page.
const NOTE_CONTRACT_LINEAGE: &str = "McpArguments";
const NOTE_CONTRACT: &str = r#"
contract McpArguments version 1 {
  entity Note {
    key (organization_id: uuid, note_id: uuid)
    field title: string<64>
    index by_title (organization_id, title, note_id) text_key(title, binary_utf8_v1)
  }
  aggregate Notes {
    root Note
    partition_by organization_id
    conflict_key (organization_id, note_id)
  }
  command CreateNote {
    input request_key: uuid
    input organization_id: uuid
    input note_id: uuid
    input title: string<64>
    idempotency_key request_key
    create Note(organization_id, note_id) as note else Exists {}
    set note.title = title
    return Created {}
  }
}
"#;

/// A paginated named query, so its generated MCP tool takes a
/// compiler-declared cursor argument.
const NOTE_PAGE_QUERY_NAME: &str = "NotesByTitle";
const NOTE_PAGE_QUERY: &str = r#"
query NotesByTitle(
  $organization_id: Note.organization_id,
  $after: Cursor?,
) {
  many notes from Note
    where organization_id == $organization_id
    order by title asc, note_id asc
    take 1 after $after
  return Found { notes: notes { note_id title } }
  outcomes Found
}
"#;

/// Deploys [`NOTE_PAGE_QUERY`] over the active [`NOTE_CONTRACT`] and mints
/// a capability, for `audiences`, that may execute it. Returns the bearer
/// token.
async fn named_query_capability(
    client: &mut RiffDbClient,
    root: &CallMetadata,
    audiences: &[String],
) -> TestResult<String> {
    use riffdb_client_rust::app_v1;
    let redeployment = rpc(
        "contract redeployment",
        client.deploy_contract(
            v1::DeployContractRequest {
                request_id: request_id()?,
                source: NOTE_CONTRACT.to_owned(),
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
    let deployed = rpc(
        "query module deployment",
        client.deploy_query_module(
            app_v1::DeployQueryModuleRequest {
                request_id: request_id()?,
                contract: Some(app_v1::ContractSelector {
                    lineage: active.contract_lineage,
                    version: active.contract_version,
                    bundle_hash: active.bundle_hash,
                }),
                module_name: "note_pages".to_owned(),
                module_version: 1,
                queries: vec![app_v1::NamedQuerySource {
                    name: NOTE_PAGE_QUERY_NAME.to_owned(),
                    source: NOTE_PAGE_QUERY.to_owned(),
                }],
                expected_active: Some(
                    app_v1::deploy_query_module_request::ExpectedActive::AbsentActive(true),
                ),
            },
            root,
        ),
    )
    .await?;
    let module_hash = deployed
        .module
        .ok_or_else(|| failure("the query module was not deployed"))?
        .module_hash;
    use v1::capability_permission::Permission;
    let created = rpc(
        "named query capability",
        client.create_capability(
            v1::CreateCapabilityRequest {
                request_id: request_id()?,
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: generate_capability_id()?.into_bytes().to_vec(),
                principal_id: "note-page-reader".to_owned(),
                actor_kind: v1::ActorKind::Human as i32,
                requested_lifetime_seconds: CAPABILITY_LIFETIME_SECONDS,
                audiences: audiences.to_vec(),
                grant: Some(v1::CapabilityGrant {
                    tenant_scope: Some(v1::TenantScope {
                        scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                    }),
                    partition_scope: Some(v1::PartitionScope {
                        scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                    }),
                    permissions: [
                        Permission::ReadHealth(v1::Unit {}),
                        Permission::ExecuteNamedQuery(v1::NamedQueryPermission {
                            contract_lineage: NOTE_CONTRACT_LINEAGE.to_owned(),
                            query_module_hash: module_hash,
                            query_name: NOTE_PAGE_QUERY_NAME.to_owned(),
                        }),
                    ]
                    .into_iter()
                    .map(|permission| v1::CapabilityPermission {
                        permission: Some(permission),
                    })
                    .collect(),
                    field_visibility: vec![v1::EntityFieldVisibility {
                        contract_lineage: NOTE_CONTRACT_LINEAGE.to_owned(),
                        entity_type_id: 1,
                        field_ids: vec![1, 2, 3],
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
            root,
        ),
    )
    .await?;
    let Some(v1::create_capability_response::Result::Normal(result)) = created.result else {
        return Err(failure(
            "the named query capability used the wrong result family",
        ));
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = result.result else {
        return Err(failure("the named query capability was not created"));
    };
    Ok(created.token)
}

// req: MCP-023
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn generated_tool_argument_refusals_are_validation_over_hosted_and_stdio_mcp()
-> TestResult<()> {
    let reservation = std::net::TcpListener::bind("127.0.0.1:0")?;
    let mcp = reservation.local_addr()?;
    drop(reservation);
    let mut database = Database::new("generated-mcp-decode", Profile::Standard)?;
    let listen = mcp.to_string();
    let daemon = Daemon::spawn(&database, &[("RIFFDB_MCP_LISTEN", listen.as_str())])?;
    let address = daemon.address()?;
    database
        .bootstrap_and_deploy_source(address, NOTE_CONTRACT)
        .await?;
    let mut client = connect(address).await?;
    let root = database.authenticated()?;
    let token = named_query_capability(&mut client, &root, &audiences(Some(mcp))).await?;

    // The generated tool, as the hosted catalog lists it.
    let session = mcp_session(mcp, &token)?;
    let list = serde_json::json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list"});
    let (status, _, listed) = mcp_post(mcp, &token, Some(&session), &list)?;
    let listed = listed.ok_or_else(|| failure(format!("hosted MCP answered HTTP {status}")))?;
    let tool = listed["result"]["tools"]
        .as_array()
        .and_then(|tools| {
            tools.iter().find(|tool| {
                tool["inputSchema"]["x-riffdb-continuationParameter"].is_string()
                    && tool["inputSchema"]["properties"]
                        .get("organization_id")
                        .is_some()
            })
        })
        .ok_or_else(|| failure(format!("no paginated named-query tool is listed: {listed}")))?;
    let name = tool["name"]
        .as_str()
        .ok_or_else(|| failure("the tool has no name"))?
        .to_owned();
    let cursor = tool["inputSchema"]["x-riffdb-continuationParameter"]
        .as_str()
        .ok_or_else(|| failure("the tool names no cursor parameter"))?
        .to_owned();

    // 22 URL-safe characters pass the cursor schema, but the last one
    // carries nonzero padding bits, so no cursor encodes to it: generated
    // tool argument decoding refuses it on both surfaces.
    let noncanonical = "AAAAAAAAAAAAAAAAAAAAAB";
    let mut arguments = serde_json::json!({
        "organization_id": "7b7b7b7b-7b7b-7b7b-7b7b-7b7b7b7b7b7b",
    });
    arguments[cursor.as_str()] = serde_json::json!(noncanonical);
    let message = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 3,
        "method": "tools/call",
        "params": {"name": name, "arguments": arguments}
    });
    let submitted = [noncanonical.to_owned()];
    let mut defects = Vec::new();
    let (status, _, hosted) = mcp_post(mcp, &token, Some(&session), &message)?;
    let hosted = hosted.ok_or_else(|| failure(format!("hosted MCP answered HTTP {status}")))?;
    if let Some(defect) = validation_refusal_defect(&hosted, &submitted) {
        defects.push(format!("hosted {name}: {defect}"));
    }
    let mut bridge = StdioBridge::spawn_for(&database, address, &token)?;
    let stdio = bridge.roundtrip(&message)?;
    if let Some(defect) = validation_refusal_defect(&stdio, &submitted) {
        defects.push(format!("stdio {name}: {defect}"));
    }
    drop(bridge);
    drop(daemon);
    if defects.is_empty() {
        Ok(())
    } else {
        Err(failure(defects.join("\n")))
    }
}
