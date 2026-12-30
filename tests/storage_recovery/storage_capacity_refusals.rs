#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Real-daemon proof of ADR-0420 decision 8 (OBL-0420-6): a write refused
//! for overlay pressure reaches the SDK as `Overloaded`
//! (`RDB-CAPACITY-0101`) by its own deadline, one refused for exhausted
//! storage as `StorageCapacityExhausted` (`RDB-CAPACITY-0102`), never as
//! `StorageUnavailable`; refusals never stop readiness, each reason writes
//! one redacted, rate-limited `RDB-LOG-0311` line, and every acknowledged
//! write survives. Exhausted storage is injected where the file system
//! reports it: at the redb commit.
// req: TXN-042, REC-001
#[allow(
    dead_code,
    reason = "each journal daemon test uses part of the shared harness"
)]
#[path = "journal_daemon_support.rs"]
mod support;

use std::net::SocketAddr;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use riffdb_client_rust::{CallMetadata, ClientError, GeneratedExecutionError, RiffDbClient};
use riffdb_proto::v1;
use support::*;

const OVERLAY_CEILING_ARM: &str = "RIFFDB_TEST_OVERLAY_CEILING_ARM";
const CHECKPOINT_HOLD: &str = "RIFFDB_TEST_CHECKPOINT_HOLD";
const STORAGE_EXHAUSTED_ARM: &str = "RIFFDB_TEST_STORAGE_EXHAUSTED_ARM";
const STANDARD_OVERLAY_CEILING_BYTES: &str = "RIFFDB_TEST_STANDARD_OVERLAY_CEILING_BYTES";
/// A low scheduled checkpoint trigger, so the armed storage exhaustion is
/// reached by a few ordinary writes.
const SCHEDULED_TRANSITIONS: &str = "8";
/// Overlay refusals: more than the eight consecutive request-scoped audit
/// failures that would stop readiness, which a refusal must never count as.
const OVERLAY_REFUSALS: u64 = 9;
/// Exhausted-storage refusals: more than one, so the log line's
/// once-a-minute limit is observable.
const EXHAUSTED_REFUSALS: u64 = 3;
/// Bound on the writes that may still commit before a refusal is observed.
const MAX_WRITES_BEFORE_REFUSAL: u64 = 256;
/// Each refused write's own request deadline.
const REQUEST_BUDGET: Duration = Duration::from_secs(2);
/// Scheduling slack past the request deadline within which the refusal
/// must have arrived.
const ARRIVAL_SLACK: Duration = Duration::from_secs(2);
const OVERLOADED: &str = "RDB-CAPACITY-0101";
const STORAGE_CAPACITY_EXHAUSTED: &str = "RDB-CAPACITY-0102";
const STORAGE_UNAVAILABLE: &str = "RDB-STORAGE-0101";
const OUTCOME_UNKNOWN: &str = "RDB-UNCERTAIN-0101";
const CAPACITY_EVENT: &str = "RDB-LOG-0311";

// req: TXN-042, REC-001
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn storage_capacity_refusals_are_typed_and_logged() -> TestResult<()> {
    let mut database = Database::new("storage-capacity-refusals", Profile::Standard)?;
    let overlay_arm = database.root.join("overlay-ceiling.arm");
    let hold = database.root.join("checkpoint.hold");
    let exhausted_arm = database.root.join("storage-exhausted.arm");
    let daemon = Daemon::spawn(
        &database,
        &[
            (OVERLAY_CEILING_ARM, path_str(&overlay_arm)?),
            (CHECKPOINT_HOLD, path_str(&hold)?),
            (STORAGE_EXHAUSTED_ARM, path_str(&exhausted_arm)?),
            (SCHEDULED_CHECKPOINT_TRANSITIONS, SCHEDULED_TRANSITIONS),
        ],
    )?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    let mut acknowledged = database.write(address, 16, false).await?;

    // Overlay pressure: a checkpoint is held in flight until the test
    // releases it and the admission bound drops to zero, so each write waits
    // off the writer lease until its own deadline and is then refused as
    // retryable overload.
    hold_a_checkpoint(&mut database, address, &mut acknowledged, &hold).await?;
    std::fs::write(&overlay_arm, b"armed")?;
    let refusals = refuse(
        &mut database,
        address,
        &mut acknowledged,
        OVERLAY_REFUSALS,
        true,
    )
    .await?;
    assert_refusals(&refusals, &[OVERLOADED])?;
    // A refusal is not an audit outage: nine of them leave the daemon ready.
    assert_ready(address, &database.authenticated()?).await?;
    std::fs::remove_file(&overlay_arm)?;
    release_checkpoint(&hold)?;
    // The released checkpoint drains the overlay; writes commit again.
    acknowledged.extend(database.write(address, 16, false).await?);

    // Exhausted storage: the next redb commit, a checkpoint's, fails as a
    // full device reports it; every later write is refused for storage
    // capacity, an administration write included.
    std::fs::write(&exhausted_arm, b"armed")?;
    let refusals = refuse(
        &mut database,
        address,
        &mut acknowledged,
        EXHAUSTED_REFUSALS,
        false,
    )
    .await?;
    assert_refusals(&refusals, &[STORAGE_CAPACITY_EXHAUSTED])?;
    let administration = create_capability(address, &database.authenticated()?).await?;
    assert_refusals(&[administration], &[STORAGE_CAPACITY_EXHAUSTED])?;

    let stderr = daemon
        .stderr
        .lock()
        .map(|lines| lines.clone())
        .map_err(|_| failure("stderr lines"))?;
    assert_one_redacted_event(&stderr, "overlay_ceiling", &database)?;
    assert_one_redacted_event(&stderr, "storage_exhausted", &database)?;
    drop(daemon);

    std::fs::remove_file(&exhausted_arm)?;
    restart_and_verify(&mut database, &acknowledged).await
}

/// A write waiting for checkpoint headroom waits off the single writer: a
/// later write with an earlier deadline is refused as overload by its own
/// deadline while the first still waits, and the first is refused by its
/// own, later deadline. Neither outcome is unknown.
// req: TXN-042, REC-001
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_awaiting_checkpoint_headroom_does_not_stall_the_writer() -> TestResult<()> {
    awaiting_writes_keep_their_own_deadlines("storage-capacity-headroom", false, SUBMISSION_OFFSET)
        .await
}

/// As [`a_write_awaiting_checkpoint_headroom_does_not_stall_the_writer`],
/// with a third waiting write cancelled by its caller: the cancellation ends
/// only that write's wait, never a peer's.
// req: TXN-042, REC-001
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_waiting_write_leaves_its_peers_waiting() -> TestResult<()> {
    awaiting_writes_keep_their_own_deadlines("storage-capacity-cancelled", true, SUBMISSION_OFFSET)
        .await
}

/// Writes submitted together may form one command group. Each member still
/// waits for, and is refused at, its own deadline: the short write's
/// deadline never refuses the long one early.
// req: TXN-042, REC-001
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_submitted_together_keep_their_own_deadlines() -> TestResult<()> {
    awaiting_writes_keep_their_own_deadlines("storage-capacity-together", false, Duration::ZERO)
        .await
}

/// The long waiting write's deadline.
const LONG_BUDGET: Duration = Duration::from_secs(12);
/// When the short write is submitted after the long one: load shape only,
/// never synchronization.
const SUBMISSION_OFFSET: Duration = Duration::from_millis(500);

async fn awaiting_writes_keep_their_own_deadlines(
    label: &str,
    cancel_peer: bool,
    offset: Duration,
) -> TestResult<()> {
    let mut database = Database::new(label, Profile::Standard)?;
    let overlay_arm = database.root.join("overlay-ceiling.arm");
    let hold = database.root.join("checkpoint.hold");
    let daemon = Daemon::spawn(
        &database,
        &[
            (OVERLAY_CEILING_ARM, path_str(&overlay_arm)?),
            (CHECKPOINT_HOLD, path_str(&hold)?),
            (SCHEDULED_CHECKPOINT_TRANSITIONS, SCHEDULED_TRANSITIONS),
        ],
    )?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    let mut acknowledged = database.write(address, 16, false).await?;

    // Pressure: a checkpoint is held in flight, then the admission bound
    // drops to zero; the first write is refused as overload.
    hold_a_checkpoint(&mut database, address, &mut acknowledged, &hold).await?;
    std::fs::write(&overlay_arm, b"armed")?;
    let refusals = refuse(&mut database, address, &mut acknowledged, 1, true).await?;
    assert_refusals(&refusals, &[OVERLOADED])?;

    let authenticated = database.authenticated()?;
    let mut submit = |budget: Duration| {
        let index = database.next_command;
        database.next_command += 1;
        let metadata = authenticated.clone();
        tokio::spawn(async move {
            let mut client = connect(address).await?;
            let started = Instant::now();
            let metadata = metadata.with_request_deadline(started + budget);
            let answer = tokio::time::timeout(
                budget + ARRIVAL_SLACK,
                execute(
                    &mut client,
                    Workload::Create,
                    index,
                    one_attempt(),
                    &metadata,
                ),
            )
            .await
            .map_err(|_| failure(format!("write {index} was not answered by its deadline")))?;
            TestResult::Ok((
                answer.map(|_| ()).map_err(|error| codes(&error)),
                Instant::now(),
            ))
        })
    };
    let long_submitted = Instant::now();
    let long = submit(LONG_BUDGET);
    // The cancelled peer's caller gives up while the write waits; its RPC is
    // dropped, which is the cancellation the daemon observes.
    let cancelled = cancel_peer.then(|| submit(LONG_BUDGET));
    tokio::time::sleep(offset).await;
    if let Some(cancelled) = cancelled {
        cancelled.abort();
        let _ = cancelled.await;
    }
    let short_submitted = Instant::now();
    let short = submit(REQUEST_BUDGET).await??;
    let long = long.await??;

    for (name, (answer, _)) in [("short", &short), ("long", &long)] {
        match answer {
            Ok(()) => {
                return Err(failure(format!(
                    "the {name} write committed under pressure"
                )));
            }
            Err(codes) => assert_refusals(std::slice::from_ref(codes), &[OVERLOADED])?,
        }
    }
    let short_elapsed = short.1.duration_since(short_submitted);
    if short_elapsed > REQUEST_BUDGET + ARRIVAL_SLACK {
        return Err(failure(format!(
            "the short write was refused after {short_elapsed:?}, past its deadline"
        )));
    }
    if short.1 >= long.1 {
        return Err(failure("the short write waited behind the long one"));
    }
    // The long write waited for its own deadline, not a peer's.
    let long_elapsed = long.1.duration_since(long_submitted);
    if long_elapsed + ARRIVAL_SLACK < LONG_BUDGET || long_elapsed > LONG_BUDGET + ARRIVAL_SLACK {
        return Err(failure(format!(
            "the long write was refused after {long_elapsed:?}, not by its own deadline"
        )));
    }
    assert_ready(address, &authenticated).await?;

    std::fs::remove_file(&overlay_arm)?;
    release_checkpoint(&hold)?;
    acknowledged.extend(database.write(address, 8, false).await?);
    drop(daemon);
    restart_and_verify(&mut database, &acknowledged).await
}

/// A direct commit, the control-plane write of a capability creation, that
/// the file system refuses as full is never `StorageUnavailable`: its own
/// outcome is unknown or refused for capacity, and every later write is
/// refused for capacity while the daemon stays ready.
// req: TXN-042, REC-001
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn exhausted_storage_at_a_direct_commit_is_a_capacity_refusal() -> TestResult<()> {
    let mut database = Database::new("storage-capacity-direct", Profile::Standard)?;
    let exhausted_arm = database.root.join("storage-exhausted.arm");
    let daemon = Daemon::spawn(
        &database,
        &[(STORAGE_EXHAUSTED_ARM, path_str(&exhausted_arm)?)],
    )?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    let mut acknowledged = database.write(address, 8, false).await?;
    std::fs::write(&exhausted_arm, b"armed")?;
    let metadata = database.authenticated()?;
    let administration = create_capability(address, &metadata).await?;
    assert_refusals(
        &[administration],
        &[OUTCOME_UNKNOWN, STORAGE_CAPACITY_EXHAUSTED],
    )?;
    let refusals = refuse(
        &mut database,
        address,
        &mut acknowledged,
        EXHAUSTED_REFUSALS,
        false,
    )
    .await?;
    assert_refusals(&refusals, &[STORAGE_CAPACITY_EXHAUSTED])?;
    assert_serving(address, &metadata).await?;
    drop(daemon);
    std::fs::remove_file(&exhausted_arm)?;
    restart_and_verify(&mut database, &acknowledged).await
}

/// Under the `Hardened` profile a command commits synchronously; the full
/// device fails that commit, whose outcome is unknown unless proven not
/// committed, then refused for capacity; every later write is refused for
/// capacity and the daemon keeps serving.
// req: TXN-042, REC-001
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn exhausted_storage_at_a_hardened_commit_is_a_capacity_refusal() -> TestResult<()> {
    let mut database = Database::hardened("storage-capacity-hardened")?;
    let exhausted_arm = database.root.join("storage-exhausted.arm");
    let daemon = Daemon::spawn(
        &database,
        &[(STORAGE_EXHAUSTED_ARM, path_str(&exhausted_arm)?)],
    )?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    let mut acknowledged = database.write(address, 8, false).await?;
    std::fs::write(&exhausted_arm, b"armed")?;
    let refusals = refuse(
        &mut database,
        address,
        &mut acknowledged,
        EXHAUSTED_REFUSALS,
        false,
    )
    .await?;
    // The first refused commit may be reported as an unknown outcome; every
    // refusal after it is the typed capacity refusal.
    let (first, later) = refusals
        .split_first()
        .ok_or_else(|| failure("no refusal"))?;
    assert_refusals(
        std::slice::from_ref(first),
        &[OUTCOME_UNKNOWN, STORAGE_CAPACITY_EXHAUSTED],
    )?;
    assert_refusals(later, &[STORAGE_CAPACITY_EXHAUSTED])?;
    drop(daemon);
    std::fs::remove_file(&exhausted_arm)?;
    restart_and_verify(&mut database, &acknowledged).await
}

/// A regression guard: it passed before the fix it accompanies. An
/// event-consumer acknowledgement is a journaled transition (`ADR-0418`), not
/// a command. One that meets the write fence exhausted storage set is refused
/// for capacity like any write, never as `StorageUnavailable`, and the daemon
/// stays ready.
// req: TXN-042, REC-001
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_consumer_acknowledgement_under_a_capacity_fence_is_a_capacity_refusal() -> TestResult<()>
{
    let mut database = Database::new("storage-capacity-consumer", Profile::Standard)?;
    let exhausted_arm = database.root.join("storage-exhausted.arm");
    let daemon = Daemon::spawn(
        &database,
        &[
            (STORAGE_EXHAUSTED_ARM, path_str(&exhausted_arm)?),
            (SCHEDULED_CHECKPOINT_TRANSITIONS, SCHEDULED_TRANSITIONS),
        ],
    )?;
    let address = daemon.address()?;
    database
        .bootstrap_and_deploy_source(address, consumer::STREAMABLE_BUDGET_CONTRACT)
        .await?;
    let root = database.authenticated()?;
    let mut client = connect(address).await?;
    let mut ordinal = 0;
    consumer::create_budget(&mut client, &root).await?;
    while ordinal < 4 {
        consumer::allocate(&mut client, &root, ordinal)
            .await?
            .map_err(|codes| failure(format!("allocation {ordinal} refused: {codes:?}")))?;
        ordinal += 1;
    }
    let consumer = consumer::capability(&mut client, &root).await?;
    let leased = consumer::pull(&consumer, &mut client).await?;
    let first = leased
        .into_iter()
        .next()
        .ok_or_else(|| failure("the consumer leased no event"))?;

    // The stream's outbox has no destination here, so the daemon reports
    // degraded before any refusal; the refusal must not change it.
    let before = health_status(address, &root).await?;
    // Exhausted storage: a scheduled checkpoint's redb commit fails as a
    // full device reports it and fences writes with that cause.
    std::fs::write(&exhausted_arm, b"armed")?;
    let mut refused = None;
    while refused.is_none() {
        if ordinal >= MAX_WRITES_BEFORE_REFUSAL {
            return Err(failure("no allocation was refused on exhausted storage"));
        }
        refused = consumer::allocate(&mut client, &root, ordinal).await?.err();
        ordinal += 1;
    }
    let after = consumer::allocate(&mut client, &root, ordinal)
        .await?
        .err()
        .ok_or_else(|| failure("an allocation committed after a capacity refusal"))?;
    assert_refusals(&[after], &[STORAGE_CAPACITY_EXHAUSTED])?;

    let acknowledgement = consumer::acknowledge(&consumer, &mut client, first).await?;
    assert_refusals(&[acknowledgement], &[STORAGE_CAPACITY_EXHAUSTED])
        .map_err(|error| failure(format!("{error}; daemon: {}", daemon.tail())))?;
    let after = health_status(address, &root).await?;
    if after != before {
        return Err(failure(format!(
            "a capacity refusal changed health from {before:?} to {after:?}"
        )));
    }
    drop(daemon);
    std::fs::remove_file(&exhausted_arm)?;
    Ok(())
}

/// The streamable budget contract, its event stream and one consumer of it.
mod consumer {
    use riffdb_client_rust::generated::GeneratedCommand;
    use riffdb_client_rust::generated::legal_spend::{
        AllocateBudget, Amount, CONTRACT_LINEAGE, CreateBudget,
    };
    use riffdb_client_rust::{
        BearerCredential, CallMetadata, RiffDbClient, generate_capability_id,
    };
    use riffdb_proto::v1;

    use super::support::*;

    pub(super) const STREAMABLE_BUDGET_CONTRACT: &str =
        include_str!("../grpc/fixtures/budget_streamable.riff");
    const STREAM_MODULE: &str = include_str!("../grpc/fixtures/budget_allocations.riffr");
    const STREAM_OPERATION: &str = "BudgetAllocations";
    const NAME: &str = "capacity-consumer";
    const ORGANIZATION: [u8; 16] = [0x5c; 16];
    const LEASE_SECONDS: u64 = 30;

    pub(super) struct Consumer {
        module_hash: Vec<u8>,
        metadata: CallMetadata,
    }

    pub(super) struct Leased {
        event_id: v1::EventId,
        token: Vec<u8>,
        history_incarnation: u64,
    }

    pub(super) async fn create_budget(
        client: &mut RiffDbClient,
        root: &CallMetadata,
    ) -> TestResult<()> {
        let command = CreateBudget {
            idempotency_key: "capacity-consumer-budget".to_owned(),
            organization_id: ORGANIZATION,
            fiscal_year: 2027,
            approved_amount: Amount::from_minor_units(1_000_000_000)
                .ok_or_else(|| failure("the approval does not fit"))?,
        };
        execute(client, &command, root)
            .await?
            .map(drop)
            .map_err(|codes| failure(format!("the budget was refused: {codes:?}")))
    }

    /// One allocation: its commit sequence, or the refusal's SDK codes.
    pub(super) async fn allocate(
        client: &mut RiffDbClient,
        root: &CallMetadata,
        ordinal: u64,
    ) -> TestResult<Result<u64, Vec<String>>> {
        let mut matter_id = [0x4f_u8; 16];
        matter_id[8..].copy_from_slice(&ordinal.to_be_bytes());
        let command = AllocateBudget {
            idempotency_key: format!("capacity-consumer-allocation-{ordinal}"),
            organization_id: ORGANIZATION,
            fiscal_year: 2027,
            matter_id,
            amount: Amount::from_minor_units(100)
                .ok_or_else(|| failure("the amount does not fit"))?,
        };
        execute(client, &command, root).await
    }

    /// Executes a generated command without decoding its outcome: the
    /// streamable contract numbers its outcome types apart from the
    /// generated budget contract.
    async fn execute(
        client: &mut RiffDbClient,
        command: &impl GeneratedCommand,
        metadata: &CallMetadata,
    ) -> TestResult<Result<u64, Vec<String>>> {
        let command = command
            .idempotent_command()
            .map_err(|error| failure(format!("command shape: {error:?}")))?;
        let response = tokio::time::timeout(
            RPC_TIMEOUT,
            client.execute_with_retry(&command, one_attempt(), metadata),
        )
        .await
        .map_err(|_| failure("a command was neither committed nor refused"))?;
        match response {
            Ok(response)
                if response.status
                    == v1::execute_command_response::CompletionStatus::Committed as i32 =>
            {
                Ok(Ok(response.commit_sequence))
            }
            Ok(response) => Err(failure(format!(
                "a command completed as {}",
                response.status
            ))),
            Err(error) => Ok(Err(super::client_codes(&error))),
        }
    }

    fn selection(consumer: &Consumer) -> v1::EventConsumerSelection {
        v1::EventConsumerSelection {
            reactive_module_hash: consumer.module_hash.clone(),
            operation_name: STREAM_OPERATION.to_owned(),
            parameters: vec![v1::EventConsumerParameter {
                name: "organization_id".to_owned(),
                value: Some(v1::Value {
                    kind: Some(v1::value::Kind::UuidValue(ORGANIZATION.to_vec())),
                }),
            }],
            consumer_name: NAME.to_owned(),
        }
    }

    /// Publishes the stream module and mints a capability that may consume
    /// its stream.
    pub(super) async fn capability(
        client: &mut RiffDbClient,
        root: &CallMetadata,
    ) -> TestResult<Consumer> {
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
                    source: STREAM_MODULE.to_owned(),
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
            operation_name: STREAM_OPERATION.to_owned(),
        };
        let created = rpc(
            "consumer capability",
            client.create_capability(
                v1::CreateCapabilityRequest {
                    rotates_capability_id: None,
                    request_id: request_id()?,
                    mode: v1::CapabilityCreateMode::Normal as i32,
                    capability_id: generate_capability_id()?.into_bytes().to_vec(),
                    principal_id: NAME.to_owned(),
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
                                permission: Some(Permission::ConsumeEventStream(operation)),
                            },
                        ],
                        field_visibility: vec![v1::EntityFieldVisibility {
                            contract_lineage: CONTRACT_LINEAGE.to_owned(),
                            entity_type_id: 1,
                            field_ids: vec![1, 2, 3, 4, 5],
                            secret_field_ids: Vec::new(),
                        }],
                        max_scan_rows: 100,
                        ..Default::default()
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
        let Some(v1::normal_create_capability_result::Result::Created(created)) = result.result
        else {
            return Err(failure("the consumer capability was not created"));
        };
        Ok(Consumer {
            module_hash,
            metadata: CallMetadata::authenticated(BearerCredential::new(&created.token)?),
        })
    }

    /// Leases the stream's first events.
    pub(super) async fn pull(
        consumer: &Consumer,
        client: &mut RiffDbClient,
    ) -> TestResult<Vec<Leased>> {
        let response = rpc(
            "consumer pull",
            client.consume_event_stream(
                v1::ConsumeEventStreamRequest {
                    request_id: request_id()?,
                    selection: Some(selection(consumer)),
                    batch_limit: 4,
                    in_flight_limit: 4,
                    lease_seconds: LEASE_SECONDS,
                    maximum_wait_nanos: 0,
                    progress_cursor: Vec::new(),
                },
                &consumer.metadata,
            ),
        )
        .await?;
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

    /// Acknowledges `leased`; returns the refusal's SDK codes. An
    /// acknowledgement that is applied is a failure.
    pub(super) async fn acknowledge(
        consumer: &Consumer,
        client: &mut RiffDbClient,
        leased: Leased,
    ) -> TestResult<Vec<String>> {
        let answer = tokio::time::timeout(
            RPC_TIMEOUT,
            client.acknowledge_event_stream(
                v1::AcknowledgeEventStreamRequest {
                    request_id: request_id()?,
                    selection: Some(selection(consumer)),
                    history_incarnation: leased.history_incarnation,
                    leases: vec![v1::EventLeaseEvidence {
                        event_id: Some(leased.event_id),
                        lease_token: leased.token,
                    }],
                },
                &consumer.metadata,
            ),
        )
        .await
        .map_err(|_| failure("the acknowledgement was neither applied nor refused"))?;
        match answer {
            Ok(response) => Err(failure(format!(
                "an acknowledgement answered {:?} on exhausted storage",
                response.acknowledgements
            ))),
            Err(error) => Ok(super::client_codes(&error)),
        }
    }
}

/// Acknowledged writes are untouched: a restart without the fixture replays
/// every one of them at its original sequence, and new writes commit.
async fn restart_and_verify(
    database: &mut Database,
    acknowledged: &[Acknowledged],
) -> TestResult<()> {
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.verify_recovered(address, acknowledged).await?;
    let more = database.write(address, 8, false).await?;
    if more.len() != 8 {
        return Err(failure("the restarted daemon refused new writes"));
    }
    daemon.shutdown()?;
    Ok(())
}

/// Submits single writes, each with its own [`REQUEST_BUDGET`] deadline,
/// until `wanted` are refused, and returns each refused write's SDK-visible
/// codes. Every refusal must arrive by its deadline. A `transient` refusal
/// (overlay pressure) may be followed by commits; exhausted storage refuses
/// every later write.
async fn refuse(
    database: &mut Database,
    address: SocketAddr,
    acknowledged: &mut Vec<Acknowledged>,
    wanted: u64,
    transient: bool,
) -> TestResult<Vec<Vec<String>>> {
    let authenticated = database.authenticated()?;
    let mut client = connect(address).await?;
    let mut refusals = Vec::new();
    let mut written = 0;
    while u64::try_from(refusals.len())? < wanted {
        if written >= MAX_WRITES_BEFORE_REFUSAL {
            return Err(failure(format!(
                "no refusal after {written} writes: {refusals:?}"
            )));
        }
        let index = database.next_command;
        database.next_command += 1;
        written += 1;
        let started = Instant::now();
        let metadata = authenticated
            .clone()
            .with_request_deadline(started + REQUEST_BUDGET);
        let submitted = tokio::time::timeout(
            REQUEST_BUDGET + ARRIVAL_SLACK,
            execute(
                &mut client,
                Workload::Create,
                index,
                one_attempt(),
                &metadata,
            ),
        )
        .await
        .map_err(|_| {
            failure(format!(
                "write {index} was neither committed nor refused by its deadline"
            ))
        })?;
        match submitted {
            Ok((_, commit_sequence)) if refusals.is_empty() || transient => {
                acknowledged.push(Acknowledged {
                    workload: Workload::Create,
                    index,
                    commit_sequence,
                })
            }
            Ok(_) => {
                return Err(failure(format!(
                    "write {index} committed after a capacity refusal"
                )));
            }
            Err(error) => refusals.push(codes(&error)),
        }
    }
    Ok(refusals)
}

/// Creates a capability: an administration write through the control plane.
/// Returns the refusal's codes; a creation that succeeds is a failure.
async fn create_capability(
    address: SocketAddr,
    metadata: &CallMetadata,
) -> TestResult<Vec<String>> {
    use v1::capability_permission::Permission;

    let mut client = connect(address).await?;
    let request = v1::CreateCapabilityRequest {
        rotates_capability_id: None,
        request_id: request_id()?,
        mode: v1::CapabilityCreateMode::Normal as i32,
        capability_id: request_id()?,
        principal_id: "capacity-reader".to_owned(),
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
            permissions: vec![v1::CapabilityPermission {
                permission: Some(Permission::ReadHealth(v1::Unit {})),
            }],
            max_scan_rows: 100,
            ..Default::default()
        }),
    };
    let created = tokio::time::timeout(
        RPC_TIMEOUT,
        client.create_capability(request, &metadata.clone()),
    )
    .await
    .map_err(|_| failure("the capability creation was neither committed nor refused"))?;
    match created {
        Ok(_) => Err(failure("a capability was created on exhausted storage")),
        Err(error) => Ok(client_codes(&error)),
    }
}

async fn assert_ready(address: SocketAddr, metadata: &CallMetadata) -> TestResult<()> {
    let status = health_status(address, metadata).await?;
    if status.0 != v1::HealthStatus::Ready as i32 {
        return Err(failure(format!(
            "capacity refusals stopped readiness: {status:?}"
        )));
    }
    Ok(())
}

/// Exhausted storage leaves the daemon serving: it is not `NOT_READY`, and
/// its authoritative storage and commit coordinator stay healthy. A
/// projection that can no longer advance on the fenced store may honestly
/// report itself degraded, whenever it next tries.
async fn assert_serving(address: SocketAddr, metadata: &CallMetadata) -> TestResult<()> {
    let status = health_status(address, metadata).await?;
    let healthy = |kind: v1::HealthComponentKind| {
        status.1.iter().any(|(component, state)| {
            *component == kind as i32 && *state == v1::HealthComponentStatus::Healthy as i32
        })
    };
    if status.0 == v1::HealthStatus::NotReady as i32
        || !healthy(v1::HealthComponentKind::AuthoritativeStorage)
        || !healthy(v1::HealthComponentKind::CommitCoordinator)
    {
        return Err(failure(format!(
            "capacity refusals stopped the daemon serving: {status:?}"
        )));
    }
    Ok(())
}

/// The daemon's overall health status and each component's, in order.
async fn health_status(
    address: SocketAddr,
    metadata: &CallMetadata,
) -> TestResult<(i32, Vec<(i32, i32)>)> {
    let mut client: RiffDbClient = connect(address).await?;
    let health = client
        .health(
            v1::HealthRequest {
                request_id: Some(request_id()?),
            },
            metadata,
        )
        .await?;
    let Some(v1::health_response::Result::Authenticated(health)) = health.result else {
        return Err(failure("authenticated health"));
    };
    Ok((
        health.status,
        health
            .components
            .iter()
            .map(|component| (component.component, component.status))
            .collect(),
    ))
}

/// The registry codes an SDK caller can read from a refusal: the
/// application error's code and the public error's.
fn codes(error: &GeneratedExecutionError) -> Vec<String> {
    match error {
        GeneratedExecutionError::Client(client) => client_codes(client),
        other => vec![format!("{other:?}")],
    }
}

fn client_codes(client: &ClientError) -> Vec<String> {
    let mut codes = Vec::new();
    if let ClientError::Application(application) = client {
        codes.push(application.code().as_str().to_owned());
    }
    if let ClientError::OutcomeUnknown(_) = client {
        codes.push(OUTCOME_UNKNOWN.to_owned());
    }
    if let Some(public) = client.public_error() {
        codes.push(
            riffdb_client_rust::ApplicationErrorCode::from_public_kind(public.kind())
                .as_str()
                .to_owned(),
        );
    }
    if codes.is_empty() {
        codes.push(format!("{client:?}"));
    }
    codes
}

fn assert_refusals(refusals: &[Vec<String>], expected: &[&str]) -> TestResult<()> {
    for codes in refusals {
        if codes.iter().any(|code| code == STORAGE_UNAVAILABLE)
            || codes.iter().any(|code| !expected.contains(&code.as_str()))
        {
            return Err(failure(format!(
                "a capacity refusal reached the SDK as {codes:?}, not {expected:?}"
            )));
        }
    }
    Ok(())
}

/// Exactly one `RDB-LOG-0311` line names `reason` although several writes
/// were refused for it, and it carries only the database alias and the
/// closed reason: no key, value, path or principal.
fn assert_one_redacted_event(
    stderr: &[String],
    reason: &str,
    database: &Database,
) -> TestResult<()> {
    let records = stderr
        .iter()
        .filter(|line| line.contains(CAPACITY_EVENT))
        .filter(|line| line.contains(&format!("\"reason\":\"{reason}\"")))
        .collect::<Vec<_>>();
    if records.len() != 1 {
        return Err(failure(format!(
            "{} {CAPACITY_EVENT} lines name {reason}: {records:?}",
            records.len()
        )));
    }
    let line = records[0];
    if !line.contains(" WARN ") || !line.contains("[storage]") {
        return Err(failure(format!(
            "{CAPACITY_EVENT} is not a storage warning: {line}"
        )));
    }
    // The attributes object; the request span's correlation follows it.
    let start = line.find('{').ok_or_else(|| failure("no attributes"))?;
    let end = line.rfind('}').ok_or_else(|| failure("no attributes"))?;
    let attributes: serde_json::Value = serde_json::from_str(&line[start..=end])?;
    let keys = attributes
        .as_object()
        .ok_or_else(|| failure("attributes are not an object"))?
        .keys()
        .cloned()
        .collect::<Vec<_>>();
    if keys != ["database_alias", "reason"] {
        return Err(failure(format!("{CAPACITY_EVENT} carries {keys:?}")));
    }
    let token = database.token.as_deref().unwrap_or("no-token");
    for secret in [
        path_text(&database.root),
        "lazy-spare".to_owned(),
        "maintainer".to_owned(),
        token.to_owned(),
    ] {
        if line.contains(&secret) {
            return Err(failure(format!(
                "{CAPACITY_EVENT} discloses {secret}: {line}"
            )));
        }
    }
    Ok(())
}

/// Holds the next checkpoint in flight: creates the hold pipe, then commits
/// ordinary writes one at a time until a checkpoint has started and blocked
/// on it, which its `.held` marker shows. Overlay pressure armed after this
/// always finds an in-flight checkpoint to wait for, so a pressure write is
/// refused as overload and never as a limit no checkpoint can relieve.
async fn hold_a_checkpoint(
    database: &mut Database,
    address: SocketAddr,
    acknowledged: &mut Vec<Acknowledged>,
    hold: &Path,
) -> TestResult<()> {
    let mut held = hold.as_os_str().to_owned();
    held.push(".held");
    let held = std::path::PathBuf::from(held);
    if held.exists() {
        std::fs::remove_file(&held)?;
    }
    make_fifo(hold)?;
    let mut written = 0;
    while !held.exists() {
        if written >= MAX_WRITES_BEFORE_REFUSAL {
            return Err(failure(format!(
                "no checkpoint was held after {written} writes"
            )));
        }
        acknowledged.extend(database.write(address, 1, false).await?);
        written += 1;
    }
    Ok(())
}

/// Creates the named pipe that holds every checkpoint while it exists.
fn make_fifo(path: &Path) -> TestResult<()> {
    let made = Command::new("mkfifo").arg(path).status()?;
    if !made.success() {
        return Err(failure("mkfifo failed"));
    }
    Ok(())
}

/// Releases a held checkpoint and ends the hold: opening the pipe for
/// reading and writing never blocks, admits the checkpoint blocked opening
/// it, and closing it after the unlink ends that checkpoint's read. A
/// checkpoint that starts later finds no pipe.
fn release_checkpoint(hold: &Path) -> TestResult<()> {
    let pipe = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(hold)?;
    std::fs::remove_file(hold)?;
    drop(pipe);
    Ok(())
}

fn path_str(path: &Path) -> TestResult<&str> {
    path.to_str().ok_or_else(|| failure("non-UTF-8 test path"))
}

fn path_text(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

/// ADR-0420 Amendment 7 item 2 & decision 8: on a Standard store, unfolded
/// `deferred_rows` bytes count toward the 256-MiB overlay ceiling. When
/// `deferred_rows` + `composite_overlay` exceed the admission bound (even
/// while `composite_overlay` alone lies well below it), writes wait for the
/// in-flight checkpoint and refuse as `Overloaded` (`RDB-CAPACITY-0101`) at
/// their deadline; releasing the checkpoint folds `deferred_rows` and frees
/// headroom so later writes succeed.
// req: TXN-042, REC-001
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn standard_deferred_rows_count_toward_overlay_ceiling_and_fold_under_pressure()
-> TestResult<()> {
    let mut database = Database::new("standard-deferred-ceiling", Profile::Standard)?;
    let hold = database.root.join("checkpoint.hold");
    // 256 KiB ceiling -> 128 KiB checkpoint/fold start, 192 KiB stage admission bound.
    let daemon = Daemon::spawn(
        &database,
        &[
            (STANDARD_OVERLAY_CEILING_BYTES, "262144"),
            (CHECKPOINT_HOLD, path_str(&hold)?),
            (SCHEDULED_CHECKPOINT_TRANSITIONS, SCHEDULED_TRANSITIONS),
        ],
    )?;
    let address = daemon.address()?;
    // Strip the unused `BudgetUtilizationDaily` history projection so
    // `source_worker` does not run a one-time initial barrier fold mid-setup
    // while this test intentionally keeps `deferred_rows` (~112 KiB) unfolded.
    let contract_without_projection = support::BUDGET_CONTRACT.replace(
        "  projection BudgetUtilizationDaily {\n    source event BudgetAllocated\n    key (organization_id, fiscal_year, tx.date)\n    measure allocated = sum(amount)\n    frontier transactionally_ordered\n  }\n",
        "",
    );
    assert_ne!(
        contract_without_projection,
        support::BUDGET_CONTRACT,
        "expected BudgetUtilizationDaily block to be removed"
    );
    database
        .bootstrap_and_deploy_source(address, &contract_without_projection)
        .await?;
    // 200 commands (~112 KiB of locator rows in `deferred_rows`, below the 128 KiB
    // fold start, while checkpoints every 8 transitions keep `composite_overlay` tiny).
    let mut acknowledged = database.write(address, 200, false).await?;

    // Hold the next checkpoint in flight so `deferred_rows` (~112 KiB) stays unfolded.
    hold_a_checkpoint(&mut database, address, &mut acknowledged, &hold).await?;

    // Submit at most 10 writes (~95 KiB in `composite_overlay` alone, well below
    // the 192 KiB stage bound, yet > 192 KiB once `deferred_rows` is counted).
    let authenticated = database.authenticated()?;
    let mut client = connect(address).await?;
    let mut refusals = Vec::new();
    for _ in 0..10 {
        let index = database.next_command;
        database.next_command += 1;
        let started = Instant::now();
        let metadata = authenticated
            .clone()
            .with_request_deadline(started + REQUEST_BUDGET);
        let submitted = tokio::time::timeout(
            REQUEST_BUDGET + ARRIVAL_SLACK,
            execute(
                &mut client,
                Workload::Create,
                index,
                one_attempt(),
                &metadata,
            ),
        )
        .await
        .map_err(|_| failure(format!("write {index} missed its deadline")))?;
        match submitted {
            Ok((_, commit_sequence)) => {
                acknowledged.push(Acknowledged {
                    workload: Workload::Create,
                    index,
                    commit_sequence,
                });
            }
            Err(error) => {
                refusals.push(codes(&error));
                break;
            }
        }
    }
    if refusals.is_empty() {
        return Err(failure(
            "no RDB-CAPACITY-0101 refusal within 10 writes: Standard ignored deferred_rows bytes",
        ));
    }
    assert_refusals(&refusals, &[OVERLOADED])?;

    // Releasing the held checkpoint folds `deferred_rows` back to zero bytes,
    // restoring full capacity so writes proceed cleanly.
    release_checkpoint(&hold)?;
    acknowledged.extend(database.write(address, 32, false).await?);
    daemon.shutdown()?;
    restart_and_verify(&mut database, &acknowledged).await
}
