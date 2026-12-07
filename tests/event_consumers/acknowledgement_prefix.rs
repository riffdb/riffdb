#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Real-daemon proof that an event-consumer acknowledgement costs the
//! selected prefix it proves, not the consumer's whole 65-event window.
//!
//! A consumer leases a full 64-event batch under production durability and
//! acknowledges it one event at a time, in order, with more history behind
//! the batch so every acknowledgement's window is full. The whole batch
//! applies with [`LEASE_MARGIN`] of its 30 s lease to spare, at a median
//! under [`MAX_MEDIAN_ACKNOWLEDGEMENT`]. A second case pins the exact answer
//! of every refused acknowledgement shape: a forged token, an event past the
//! window, an identifier between two stream events, one beyond the
//! partition head, an already-acknowledged event, out-of-order sparse
//! acknowledgements and a retired consumer. A third filters the stream so
//! every window spans several route pages. Every acknowledgement is a batch
//! of one (`ADR-0421`), answered by its one per-lease result.
// req: CON-002, CON-003, CON-005, CON-007
#[allow(
    dead_code,
    reason = "each journal daemon test uses part of the shared harness"
)]
#[path = "../storage_recovery/journal_daemon_support.rs"]
mod support;

use std::net::SocketAddr;
use std::time::{Duration, Instant};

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
const CONSUMER_NAME: &str = "acknowledgement-prefix-consumer";
/// The largest pull batch and in-flight bound ADR-0080 permits.
const BATCH: u32 = 64;
/// Events behind the batch, so the 65-event window from every checkpoint
/// the in-order acknowledgements reach is full.
const TRAILING_EVENTS: u64 = 64;
/// Concurrent writers, the consumer's included, as in the paced load that
/// found the defect: their commits share commit groups, so each event read
/// decodes a segment that holds sibling partitions' commands too.
const SIBLING_WRITERS: u64 = 32;
/// The lease every acknowledgement must fit inside.
const LEASE_SECONDS: u32 = 30;
/// Lease the whole batch must leave unspent, so a debug build under
/// parallel test load still proves the batch fits. A window-sized
/// acknowledgement read took about 0.8 s here before the fix, and the
/// batch outlived its lease.
const LEASE_MARGIN: Duration = Duration::from_secs(5);
/// Median acknowledgement bound in a debug build; about 50 ms after the
/// fix, about 830 ms before it.
const MAX_MEDIAN_ACKNOWLEDGEMENT: Duration = Duration::from_millis(200);
/// The filtered stream selects allocations above this many minor units.
const MINIMUM_SELECTED_MINOR_UNITS: i16 = 1_000;

/// The consumer reads writer 0's organization; every other writer's
/// allocations share its commit groups as sibling partitions do under load.
fn organization(writer: u64) -> [u8; 16] {
    let mut organization_id = [0x7a_u8; 16];
    organization_id[..8].copy_from_slice(&writer.to_be_bytes());
    organization_id
}

fn budget(writer: u64) -> CreateBudget {
    CreateBudget {
        idempotency_key: format!("acknowledgement-prefix-budget-{writer}"),
        organization_id: organization(writer),
        fiscal_year: 2027,
        approved_amount: Amount::from_minor_units(1_000_000_000)
            .expect("the approval fits the generated decimal"),
    }
}

fn allocation(writer: u64, ordinal: u64, minor_units: i128) -> AllocateBudget {
    let mut matter_id = [0x4f_u8; 16];
    matter_id[..8].copy_from_slice(&writer.to_be_bytes());
    matter_id[8..].copy_from_slice(&ordinal.to_be_bytes());
    AllocateBudget {
        idempotency_key: format!("acknowledgement-prefix-allocation-{writer}-{ordinal}"),
        organization_id: organization(writer),
        fiscal_year: 2027,
        matter_id,
        amount: Amount::from_minor_units(minor_units)
            .expect("the amount fits the generated decimal"),
    }
}

/// The stream module: every allocation, or with `filtered` only those
/// above a minimum amount.
fn stream_module(filtered: bool) -> String {
    if !filtered {
        return BUDGET_STREAM_MODULE.to_owned();
    }
    BUDGET_STREAM_MODULE
        .replace(
            "$organization_id: Budget.organization_id",
            "$organization_id: Budget.organization_id, $minimum_amount: Budget.approved_amount",
        )
        .replace(
            "matter_id, amount);",
            "matter_id, amount);\n    where event.amount > $minimum_amount;",
        )
}

/// One consumer-partition allocation amount: with `filtered`, odd ordinals
/// are selected and even ones are not.
fn amount(filtered: bool, ordinal: u64) -> i128 {
    if filtered && ordinal.is_multiple_of(2) {
        1
    } else {
        2 * i128::from(MINIMUM_SELECTED_MINOR_UNITS)
    }
}

fn selection(fixture: &Fixture) -> v1::EventConsumerSelection {
    let mut parameters = vec![v1::EventConsumerParameter {
        name: "organization_id".to_owned(),
        value: Some(v1::Value {
            kind: Some(v1::value::Kind::UuidValue(organization(0).to_vec())),
        }),
    }];
    if fixture.filtered {
        parameters.insert(
            0,
            v1::EventConsumerParameter {
                name: "minimum_amount".to_owned(),
                value: Some(v1::Value {
                    kind: Some(v1::value::Kind::DecimalValue(v1::Decimal {
                        coefficient_twos_complement: MINIMUM_SELECTED_MINOR_UNITS
                            .to_be_bytes()
                            .to_vec(),
                        precision: Some(28),
                        scale: 2,
                    })),
                }),
            },
        );
    }
    v1::EventConsumerSelection {
        reactive_module_hash: fixture.module_hash.clone(),
        operation_name: BUDGET_STREAM_OPERATION.to_owned(),
        parameters,
        consumer_name: CONSUMER_NAME.to_owned(),
    }
}

/// Executes a generated command without decoding its outcome: the
/// streamable contract numbers its outcome types apart from the generated
/// budget contract. Returns the commit sequence.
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

/// One streamable database whose consumer partition holds `allocations`
/// events, written while `writers - 1` sibling partitions allocate as many
/// concurrently, with the stream module and a consumer capability.
struct Fixture {
    daemon: Daemon,
    /// Owns the scratch directory the daemon's store lives in.
    _database: Database,
    address: SocketAddr,
    module_hash: Vec<u8>,
    /// Whether the stream selects only odd consumer-partition allocations.
    filtered: bool,
    consumer: CallMetadata,
    /// Commit sequence of each consumer-partition allocation, in stream order.
    sequences: Vec<u64>,
    /// Commit sequences of one sibling partition's allocations.
    sibling_sequences: Vec<u64>,
}

async fn fixture(
    label: &str,
    writers: u64,
    allocations: u64,
    filtered: bool,
) -> TestResult<Fixture> {
    let mut database = Database::new(label, Profile::Standard)?;
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database
        .bootstrap_and_deploy_source(address, STREAMABLE_BUDGET_CONTRACT)
        .await?;
    let root = database.authenticated()?;
    let mut client = connect(address).await?;
    for writer in 0..writers {
        execute_raw(&mut client, &budget(writer), &root).await?;
    }
    let mut tasks = Vec::new();
    for writer in 0..writers {
        let root = root.clone();
        tasks.push(tokio::spawn(async move {
            let mut client = connect(address).await?;
            let mut sequences = Vec::new();
            for ordinal in 0..allocations {
                let minor_units = amount(filtered && writer == 0, ordinal);
                let command = allocation(writer, ordinal, minor_units);
                sequences.push(execute_raw(&mut client, &command, &root).await?);
            }
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(sequences)
        }));
    }
    let mut sequences = Vec::new();
    let mut sibling_sequences = Vec::new();
    for (writer, task) in tasks.into_iter().enumerate() {
        let written = task.await??;
        match writer {
            0 => sequences = written,
            1 => sibling_sequences = written,
            _ => {}
        }
    }
    let (module_hash, consumer) = consumer_capability(&mut client, &root, filtered).await?;
    Ok(Fixture {
        daemon,
        _database: database,
        address,
        module_hash,
        filtered,
        consumer,
        sequences,
        sibling_sequences,
    })
}

/// Publishes the stream module and mints a capability that may consume,
/// seek and retire its consumers.
async fn consumer_capability(
    client: &mut RiffDbClient,
    root: &CallMetadata,
    filtered: bool,
) -> TestResult<(Vec<u8>, CallMetadata)> {
    // Redeploying the active source names the active contract.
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
        return Err(failure(format!(
            "the redeployment answered {:?}",
            redeployment.result
        )));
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
                source: stream_module(filtered),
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
    let created = rpc(
        "consumer capability",
        client.create_capability(
            v1::CreateCapabilityRequest {
                request_id: request_id()?,
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: generate_capability_id()?.into_bytes().to_vec(),
                principal_id: CONSUMER_NAME.to_owned(),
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
                    permissions: vec![
                        v1::CapabilityPermission {
                            permission: Some(Permission::ReadHealth(v1::Unit {})),
                        },
                        v1::CapabilityPermission {
                            permission: Some(Permission::ConsumeEventStream(operation.clone())),
                        },
                        v1::CapabilityPermission {
                            permission: Some(Permission::SeekEventStreamConsumer(operation)),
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
    Ok((
        module_hash,
        CallMetadata::authenticated(BearerCredential::new(&created.token)?),
    ))
}

/// One leased event: its identifier, lease token and history incarnation.
struct Leased {
    event_id: v1::EventId,
    token: Vec<u8>,
    history_incarnation: u64,
}

async fn pull(fixture: &Fixture, client: &mut RiffDbClient, batch: u32) -> TestResult<Vec<Leased>> {
    let response = rpc(
        "consumer pull",
        client.consume_event_stream(
            v1::ConsumeEventStreamRequest {
                request_id: request_id()?,
                selection: Some(selection(fixture)),
                batch_limit: batch,
                in_flight_limit: BATCH,
                lease_seconds: u64::from(LEASE_SECONDS),
                maximum_wait_nanos: 0,
                progress_cursor: Vec::new(),
            },
            &fixture.consumer,
        ),
    )
    .await
    .map_err(|error| failure(format!("{error}; daemon: {}", fixture.daemon.tail())))?;
    let incarnation = response
        .status
        .as_ref()
        .map_or(0, |status| status.history_incarnation);
    response
        .events
        .into_iter()
        .map(|consumed| {
            let event = consumed
                .event
                .ok_or_else(|| failure("a consumed event has no body"))?;
            Ok(Leased {
                event_id: event
                    .event_id
                    .ok_or_else(|| failure("a consumed event has no id"))?,
                token: consumed.lease_token,
                history_incarnation: event.history_incarnation.max(incarnation),
            })
        })
        .collect()
}

/// The exact public answer of one acknowledgement, sent as a batch of one:
/// its one per-lease result's name, or the safe class of a refused call.
async fn acknowledge(
    fixture: &Fixture,
    client: &mut RiffDbClient,
    event_id: v1::EventId,
    token: Vec<u8>,
    history_incarnation: u64,
) -> TestResult<String> {
    let answer = tokio::time::timeout(
        RPC_TIMEOUT,
        client.acknowledge_event_stream(
            v1::AcknowledgeEventStreamRequest {
                request_id: request_id()?,
                selection: Some(selection(fixture)),
                history_incarnation,
                leases: vec![v1::EventLeaseEvidence {
                    event_id: Some(event_id),
                    lease_token: token,
                }],
            },
            &fixture.consumer,
        ),
    )
    .await
    .map_err(|_| failure("an acknowledgement exceeded its deadline"))?;
    Ok(match answer {
        Ok(response) => match response.acknowledgements.as_slice() {
            [answer] if answer.event_id == Some(event_id) => {
                v1::EventConsumerMutationResult::try_from(answer.result).map_or_else(
                    |_| format!("result {}", answer.result),
                    |result| result.as_str_name().to_owned(),
                )
            }
            other => format!("answers {other:?}"),
        },
        Err(ClientError::Public(error)) => format!("refused {:?}", error.kind()),
        Err(other) => return Err(failure(format!("acknowledgement failed: {other:?}"))),
    })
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

const APPLIED: &str = "EVENT_CONSUMER_MUTATION_RESULT_APPLIED";
const STALE: &str = "EVENT_CONSUMER_MUTATION_RESULT_STALE_LEASE";
const NOT_FOUND: &str = "EVENT_CONSUMER_MUTATION_RESULT_NOT_FOUND";
const ALREADY_RESOLVED: &str = "EVENT_CONSUMER_MUTATION_RESULT_ALREADY_RESOLVED";

fn event_at(sequence: u64) -> v1::EventId {
    v1::EventId {
        commit_sequence: sequence,
        event_ordinal: 0,
    }
}

/// Logs the acknowledgement latency distribution and returns the median.
fn report_latencies(latencies: &[Duration], total: Duration) -> Duration {
    let mut sorted = latencies.to_vec();
    sorted.sort_unstable();
    let percentile = |fraction: f64| {
        let index = ((sorted.len().saturating_sub(1)) as f64 * fraction).round() as usize;
        sorted.get(index).copied().unwrap_or_default()
    };
    eprintln!(
        "consumer-ack-timing\tacks={}\ttotal_ms={}\tmin_ms={:.1}\tp50_ms={:.1}\tp95_ms={:.1}\tmax_ms={:.1}",
        sorted.len(),
        total.as_millis(),
        percentile(0.0).as_secs_f64() * 1e3,
        percentile(0.5).as_secs_f64() * 1e3,
        percentile(0.95).as_secs_f64() * 1e3,
        percentile(1.0).as_secs_f64() * 1e3,
    );
    percentile(0.5)
}

// req: CON-002, CON-003, CON-005
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_batch_acknowledged_one_at_a_time_completes_inside_its_lease() -> TestResult<()> {
    let fixture = fixture(
        "consumer-ack-batch",
        SIBLING_WRITERS,
        u64::from(BATCH) + TRAILING_EVENTS,
        false,
    )
    .await?;
    let mut client = connect(fixture.address).await?;
    let leased_at = Instant::now();
    let batch = pull(&fixture, &mut client, BATCH).await?;
    if batch.len() != BATCH as usize {
        return Err(failure(format!("the pull leased {} events", batch.len())));
    }
    let mut latencies = Vec::with_capacity(batch.len());
    for leased in batch {
        let started = Instant::now();
        let answer = acknowledge(
            &fixture,
            &mut client,
            leased.event_id,
            leased.token,
            leased.history_incarnation,
        )
        .await?;
        latencies.push(started.elapsed());
        if answer != APPLIED {
            report_latencies(&latencies, leased_at.elapsed());
            return Err(failure(format!(
                "acknowledgement {} answered {answer} after {:?}",
                latencies.len(),
                leased_at.elapsed()
            )));
        }
    }
    let total = leased_at.elapsed();
    let median = report_latencies(&latencies, total);
    let budget = Duration::from_secs(u64::from(LEASE_SECONDS)) - LEASE_MARGIN;
    if total >= budget {
        return Err(failure(format!(
            "the batch took {total:?}, past {budget:?} of its {LEASE_SECONDS} s lease"
        )));
    }
    if median > MAX_MEDIAN_ACKNOWLEDGEMENT {
        return Err(failure(format!(
            "the median acknowledgement took {median:?}, over {MAX_MEDIAN_ACKNOWLEDGEMENT:?}"
        )));
    }
    Ok(())
}

// req: CON-003, CON-007
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_acknowledgement_answer_is_decided_by_its_selected_prefix() -> TestResult<()> {
    // 80 events: the 65-event window from before-first ends at the 65th.
    let fixture = fixture("consumer-ack-answers", SIBLING_WRITERS, 80, false).await?;
    let sequences = fixture.sequences.clone();
    let mut client = connect(fixture.address).await?;
    let batch = pull(&fixture, &mut client, 8).await?;
    let leased_ids = batch
        .iter()
        .map(|leased| leased.event_id.commit_sequence)
        .collect::<Vec<_>>();
    if leased_ids != sequences[..8] {
        return Err(failure(format!(
            "the pull leased {leased_ids:?}, not the first eight events"
        )));
    }
    let incarnation = batch[0].history_incarnation;
    let forged = vec![0x5a_u8; batch[0].token.len()];
    let mut answers = Vec::new();
    // A forged token on a leased event inside the window.
    answers.push(
        acknowledge(
            &fixture,
            &mut client,
            event_at(sequences[2]),
            forged.clone(),
            incarnation,
        )
        .await?,
    );
    // An unleased event inside the window.
    answers.push(
        acknowledge(
            &fixture,
            &mut client,
            event_at(sequences[20]),
            forged.clone(),
            incarnation,
        )
        .await?,
    );
    // The last event of the 65-event window, and the first one past it.
    answers.push(
        acknowledge(
            &fixture,
            &mut client,
            event_at(sequences[64]),
            forged.clone(),
            incarnation,
        )
        .await?,
    );
    answers.push(
        acknowledge(
            &fixture,
            &mut client,
            event_at(sequences[65]),
            forged.clone(),
            incarnation,
        )
        .await?,
    );
    // Identifiers that name no stream event: a second ordinal of a stream
    // commit, a sibling partition's event after the first stream event, and
    // one past the head.
    answers.push(
        acknowledge(
            &fixture,
            &mut client,
            v1::EventId {
                commit_sequence: sequences[3],
                event_ordinal: 1,
            },
            forged.clone(),
            incarnation,
        )
        .await?,
    );
    let sibling = fixture
        .sibling_sequences
        .iter()
        .copied()
        .find(|sequence| *sequence > sequences[0])
        .ok_or_else(|| failure("no sibling event follows the first stream event"))?;
    answers.push(
        acknowledge(
            &fixture,
            &mut client,
            event_at(sibling),
            forged.clone(),
            incarnation,
        )
        .await?,
    );
    answers.push(
        acknowledge(
            &fixture,
            &mut client,
            event_at(sequences[79] + 1_000),
            forged.clone(),
            incarnation,
        )
        .await?,
    );
    // Out of order: the fourth, then the second, then the first (which
    // advances the checkpoint over the contiguous first two), then the
    // first again (now behind the checkpoint, so outside every window),
    // then the third, whose prefix ends at itself: the checkpoint advances
    // through the third and the fourth stays a sparse resolution.
    let mut leased = batch.into_iter().map(Some).collect::<Vec<_>>();
    for index in [3_usize, 1, 0] {
        let event = leased[index]
            .take()
            .ok_or_else(|| failure("reused lease"))?;
        answers.push(
            acknowledge(
                &fixture,
                &mut client,
                event.event_id,
                event.token,
                event.history_incarnation,
            )
            .await?,
        );
    }
    answers.push(
        acknowledge(
            &fixture,
            &mut client,
            event_at(sequences[0]),
            forged.clone(),
            incarnation,
        )
        .await?,
    );
    let third = leased[2].take().ok_or_else(|| failure("reused lease"))?;
    answers.push(
        acknowledge(
            &fixture,
            &mut client,
            third.event_id,
            third.token,
            third.history_incarnation,
        )
        .await?,
    );
    let checkpoint = checkpoint(&fixture, &mut client).await?;
    // The remaining four leases resolve, then the retired consumer refuses.
    for event in leased.into_iter().flatten() {
        answers.push(
            acknowledge(
                &fixture,
                &mut client,
                event.event_id,
                event.token,
                event.history_incarnation,
            )
            .await?,
        );
    }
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
    answers.push(
        acknowledge(
            &fixture,
            &mut client,
            event_at(sequences[8]),
            forged,
            incarnation,
        )
        .await?,
    );

    // The answers the window-sized acknowledgement gave before the prefix
    // read, recorded on the unpatched daemon, except that an event at or
    // behind the checkpoint is already resolved (`ADR-0421`), where the
    // single-lease shape refused it as `refused Validation`.
    let invalid = "refused Validation".to_owned();
    let expected = vec![
        STALE.to_owned(),
        STALE.to_owned(),
        STALE.to_owned(),
        invalid.clone(),
        invalid.clone(),
        invalid.clone(),
        invalid.clone(),
        APPLIED.to_owned(),
        APPLIED.to_owned(),
        APPLIED.to_owned(),
        ALREADY_RESOLVED.to_owned(),
        APPLIED.to_owned(),
        APPLIED.to_owned(),
        APPLIED.to_owned(),
        APPLIED.to_owned(),
        APPLIED.to_owned(),
        NOT_FOUND.to_owned(),
    ];
    if answers != expected || checkpoint != Some(sequences[2]) {
        return Err(failure(format!(
            "answers {answers:#?} and checkpoint {checkpoint:?} differ from {expected:#?} and {:?}",
            sequences[2]
        )));
    }
    Ok(())
}

// req: CON-002, CON-003, CON-005
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_filtered_batch_whose_windows_span_route_pages_is_acknowledged_in_any_order()
-> TestResult<()> {
    // The stream selects every other allocation, so the 65-event window
    // from the checkpoint spans three 65-route pages.
    let fixture = fixture("consumer-ack-filtered", 4, 2 * 80, true).await?;
    let selected = fixture
        .sequences
        .iter()
        .skip(1)
        .step_by(2)
        .copied()
        .collect::<Vec<_>>();
    let mut client = connect(fixture.address).await?;
    let batch = pull(&fixture, &mut client, BATCH).await?;
    let leased_ids = batch
        .iter()
        .map(|leased| leased.event_id.commit_sequence)
        .collect::<Vec<_>>();
    if leased_ids != selected[..BATCH as usize] {
        return Err(failure(format!(
            "the pull leased {leased_ids:?}, not the first {BATCH} selected events"
        )));
    }
    let incarnation = batch[0].history_incarnation;
    let forged = vec![0x5a_u8; batch[0].token.len()];
    let mut answers = Vec::new();
    // A stream event the predicate does not select, between leased events.
    answers.push(
        acknowledge(
            &fixture,
            &mut client,
            event_at(fixture.sequences[2]),
            forged,
            incarnation,
        )
        .await?,
    );
    // The last leased event first, whose prefix spans the batch's route
    // pages, then the rest in order.
    let mut leased = batch.into_iter().map(Some).collect::<Vec<_>>();
    let last = leased
        .last_mut()
        .and_then(Option::take)
        .ok_or_else(|| failure("an empty batch"))?;
    answers.push(
        acknowledge(
            &fixture,
            &mut client,
            last.event_id,
            last.token,
            last.history_incarnation,
        )
        .await?,
    );
    if checkpoint(&fixture, &mut client).await?.is_some() {
        return Err(failure("a sparse acknowledgement advanced the checkpoint"));
    }
    for event in leased.into_iter().flatten() {
        answers.push(
            acknowledge(
                &fixture,
                &mut client,
                event.event_id,
                event.token,
                event.history_incarnation,
            )
            .await?,
        );
    }
    let mut expected = vec!["refused Validation".to_owned()];
    expected.extend(std::iter::repeat_n(APPLIED.to_owned(), BATCH as usize));
    // The checkpoint advances through each in-order acknowledgement's own
    // prefix, so it ends at the next-to-last leased event; the last one
    // stays a sparse resolution.
    let checkpoint = checkpoint(&fixture, &mut client).await?;
    let through = selected[BATCH as usize - 2];
    if answers != expected || checkpoint != Some(through) {
        return Err(failure(format!(
            "answers {answers:?} and checkpoint {checkpoint:?} differ from {expected:?} and \
             {through}"
        )));
    }
    Ok(())
}
