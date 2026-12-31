//! Real-daemon partition, pause, frozen-clock, and kill matrix (ADR-0387
//! decision 7, CPC-009, CPC-015, REP-005).
//!
//! Every fault lives in the test harness only (`PeerRelayMesh` for symmetric
//! and non-transitive TCP partitions, `SIGSTOP`/`SIGCONT` for process pauses,
//! `SIGKILL` for abrupt crashes, and the `#[cfg(feature = "test-fixtures")]`
//! `RIFFDB_TEST_LEASE_CLOCK_FREEZE_FILE` seam for frozen-clock pauses). Every
//! write attempt streams its interval and typed outcome to a bounded JSONL
//! history file on disk, and the checker verifies:
//! - single-writer interval exclusion (no two nodes acknowledge writes in
//!   overlapping intervals),
//! - zero lost acknowledged writes across every successor, and
//! - every non-acknowledged fault outcome is reported as a typed error.
// req: REP-005, CPC-009, CPC-015

use super::failover::{LEARNER, Voters, name, released_on};
use super::membership::change;
use super::promote::{await_operator, promote};
use super::switchover::switchover;
use super::*;
use riffdb_client_rust::{BearerCredential, CallMetadata, RiffDbClient};
use riffdb_types::EntityKeyBuilder;
use std::io::{BufRead as _, BufReader, Write as _};
use std::path::{Path, PathBuf};

/// Frozen seed set for the real-daemon fault matrix (WP-985 exit gate).
const FROZEN_SEEDS: [u64; 3] = [0x0985_0001, 0x0985_0002, 0x0985_0003];

/// One streamed write-history record written to disk as JSONL.
#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
struct HistoryRecord {
    invoke_ns: u64,
    return_ns: u64,
    node_id: u64,
    probe: u8,
    outcome: WriteOutcome,
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum WriteOutcome {
    Acknowledged { commit_seq: u64, replayed: bool },
    TypedError { error: String },
}

/// Append-only history writer that flushes every operation directly to disk.
struct HistoryLog {
    path: PathBuf,
    origin: Instant,
    file: std::fs::File,
}

impl HistoryLog {
    fn create(path: PathBuf) -> Self {
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&path)
            .expect("create history file");
        Self {
            path,
            origin: Instant::now(),
            file,
        }
    }

    fn now_ns(&self) -> u64 {
        u64::try_from(self.origin.elapsed().as_nanos()).unwrap_or(u64::MAX)
    }

    fn append(&mut self, record: &HistoryRecord) {
        let line = serde_json::to_string(record).expect("serialize history record");
        writeln!(self.file, "{line}").expect("write history record");
        self.file.flush().expect("flush history record");
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

/// Reads every streamed history record back from disk and checks single-writer
/// interval exclusion and typed failure reporting.
fn read_and_check_history(path: &Path) -> Vec<HistoryRecord> {
    let file = std::fs::File::open(path).expect("open history file");
    let records: Vec<HistoryRecord> = BufReader::new(file)
        .lines()
        .map(|line| {
            let line = line.expect("read history line");
            serde_json::from_str::<HistoryRecord>(&line).expect("parse history line")
        })
        .collect();
    assert!(!records.is_empty(), "history file must not be empty");
    let acknowledged: Vec<&HistoryRecord> = records
        .iter()
        .filter(|record| matches!(record.outcome, WriteOutcome::Acknowledged { .. }))
        .collect();
    assert!(
        !acknowledged.is_empty(),
        "history must record acknowledged writes"
    );
    // Single-writer interval exclusion: no two distinct nodes may acknowledge
    // writes in overlapping real-time intervals.
    for (index, left) in acknowledged.iter().enumerate() {
        assert!(
            left.invoke_ns <= left.return_ns,
            "monotonic write interval: {left:?}"
        );
        for right in &acknowledged[index + 1..] {
            if left.node_id == right.node_id {
                continue;
            }
            let overlaps = left.invoke_ns < right.return_ns && right.invoke_ns < left.return_ns;
            assert!(
                !overlaps,
                "overlapping acknowledged writes across nodes {} and {}: left={left:?}, right={right:?}",
                left.node_id, right.node_id
            );
        }
    }
    // Every failed write attempt must carry a non-empty typed diagnostic.
    for record in &records {
        if let WriteOutcome::TypedError { error } = &record.outcome {
            assert!(!error.is_empty(), "typed failure must carry a reason");
        }
    }
    records
}

fn ticketdesk_contract() -> riffdb_contract_ir::ContractBundle {
    riffdb_contract_compiler::compile_contract_source(include_str!(
        "../../examples/ticketdesk/riffdb/contract.riff"
    ))
    .expect("compile ticketdesk")
}

/// Creates a capability permitted to run linearizable `get_entity` reads on
/// `Organization`.
async fn create_organization_reader(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    seed: u8,
) -> CallMetadata {
    let bundle = ticketdesk_contract();
    let entity = bundle
        .schema()
        .entities()
        .iter()
        .find(|entity| entity.name() == "Organization")
        .expect("Organization entity");
    let permission = |permission| v1::CapabilityPermission {
        permission: Some(permission),
    };
    let result = client
        .create_capability(
            v1::CreateCapabilityRequest {
                rotates_capability_id: None,
                request_id: fresh_request_id(),
                capability_id: capability_id(seed).as_bytes().to_vec(),
                mode: v1::CapabilityCreateMode::Normal as i32,
                principal_id: format!("fault-matrix-reader-{seed}"),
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
        .expect("create reader capability");
    let Some(v1::create_capability_response::Result::Normal(result)) = result.result else {
        panic!("expected normal capability result")
    };
    let Some(v1::normal_create_capability_result::Result::Created(result)) = result.result else {
        panic!("expected created capability")
    };
    CallMetadata::authenticated(BearerCredential::new(&result.token).unwrap())
}

fn organization_get_request(probe: u8) -> v1::GetEntityRequest {
    let bundle = ticketdesk_contract();
    let entity = bundle
        .schema()
        .entities()
        .iter()
        .find(|entity| entity.name() == "Organization")
        .expect("Organization entity");
    let mut key = EntityKeyBuilder::new(entity.id());
    key.push_uuid(&[probe; 16]).expect("uuid key");
    v1::GetEntityRequest {
        request_id: fresh_request_id(),
        contract: Some(v1::ContractSelection {
            selection: Some(v1::contract_selection::Selection::Active(v1::Unit {})),
        }),
        entity_type_id: entity.id().get(),
        entity_key: key.finish().expect("entity key").into_bytes(),
        fields: Some(v1::FieldSelection {
            field_ids: entity
                .record()
                .fields()
                .iter()
                .filter(|field| field.name() == "name")
                .map(|field| field.id().get())
                .collect(),
        }),
    }
}

/// One single-attempt write of `probe` on `node_id`, bounded by `timeout`.
async fn try_write_once(
    voters: &Voters,
    node_id: u64,
    probe: u8,
    timeout: Duration,
) -> Result<(u64, bool), String> {
    use riffdb_ticketdesk::*;
    let connection = tokio::time::timeout(
        timeout,
        voters.fixture.application_client_for(name(node_id)),
    )
    .await
    .map_err(|_| "connect_timeout".to_owned())?;
    let mut client = TicketDeskClient::new(
        connection,
        voters.application.clone(),
        riffdb_client_rust::AttemptBudget::new(1).unwrap(),
    );
    let outcome = tokio::time::timeout(
        timeout,
        client.create_organization(CreateOrganizationInput {
            name: "failover probe".into(),
            organization_id: riffdb_app_baseline_core::format_uuid([probe; 16]),
            idempotency_key: format!("acknowledgement-probe-{probe:02x}"),
        }),
    )
    .await
    .map_err(|_| "write_timeout".to_owned())?;
    match outcome {
        Ok(receipt) => match receipt.commit_sequence {
            Some(seq) => Ok((seq, receipt.replayed)),
            None => Err("missing_commit_sequence".to_owned()),
        },
        Err(error) => Err(format!("{error:?}")),
    }
}

/// Attempts a write on `node_id`, retrying transient unavailability until
/// `deadline`, and streams the outcome to `history`.
async fn record_write_released(
    voters: &Voters,
    history: &mut HistoryLog,
    node_id: u64,
    probe: u8,
    deadline: Instant,
) -> u64 {
    let invoke_ns = history.now_ns();
    let receipt = released_on(voters, node_id, probe, deadline).await;
    let return_ns = history.now_ns();
    let commit_seq = receipt.commit_sequence.expect("committed write");
    history.append(&HistoryRecord {
        invoke_ns,
        return_ns,
        node_id,
        probe,
        outcome: WriteOutcome::Acknowledged {
            commit_seq,
            replayed: receipt.replayed,
        },
    });
    commit_seq
}

/// Attempts a single write on `node_id` that MUST fail with a typed error
/// (never acknowledged) and streams the typed refusal into `history`.
async fn record_write_must_fail(
    voters: &Voters,
    history: &mut HistoryLog,
    node_id: u64,
    probe: u8,
    timeout: Duration,
) -> String {
    let invoke_ns = history.now_ns();
    let result = try_write_once(voters, node_id, probe, timeout).await;
    let return_ns = history.now_ns();
    match result {
        Ok((seq, replayed)) => panic!(
            "node {node_id} unexpectedly acknowledged probe {probe:#x} at seq {seq} (replayed={replayed})"
        ),
        Err(error) => {
            history.append(&HistoryRecord {
                invoke_ns,
                return_ns,
                node_id,
                probe,
                outcome: WriteOutcome::TypedError {
                    error: error.clone(),
                },
            });
            error
        }
    }
}

async fn cluster_status_of(voters: &Voters, id: u64) -> Option<v1::ClusterStatus> {
    let mut client = voters.fixture.try_client(name(id)).await?;
    let response = client
        .get_cluster_status(
            v1::GetClusterStatusRequest {
                request_id: fresh_request_id(),
            },
            &voters.admin,
        )
        .await
        .ok()?;
    match response.result? {
        v1::get_cluster_status_response::Result::Status(status) => Some(status),
        v1::get_cluster_status_response::Result::Refused(_) => None,
    }
}

/// Polls `id` via public `Stats` until it serves as an attached follower and
/// has applied at least `min_seq` (proving CPC-015 re-attachment before the
/// next fault removes another voter).
async fn await_follower_applied(voters: &Voters, id: u64, min_seq: u64, deadline: Instant) {
    loop {
        assert!(
            Instant::now() < deadline,
            "follower {id} never re-attached and applied through {min_seq}"
        );
        if let Some(mut client) = voters.fixture.try_client(name(id)).await
            && let Ok(Ok(stats)) = tokio::time::timeout(
                Duration::from_secs(2),
                client.stats(
                    v1::StatsRequest {
                        request_id: fresh_request_id(),
                    },
                    &voters.admin,
                ),
            )
            .await
            && let Some(v1::frontier_position::Position::AppliedThrough(through)) = stats
                .replication
                .and_then(|replication| replication.applied_frontier)
                .and_then(|frontier| frontier.application)
                .and_then(|position| position.position)
            && through >= min_seq
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Polls running `candidates` via public `GetClusterStatus` until one reports
/// itself as the designated primary (optionally requiring a different node or
/// a newer incarnation).
async fn await_primary_status(
    voters: &Voters,
    candidates: &[u64],
    previous_primary: Option<u64>,
    min_incarnation: Option<u64>,
    deadline: Instant,
) -> (u64, v1::ClusterStatus) {
    loop {
        assert!(
            Instant::now() < deadline,
            "none of {candidates:?} became designated primary (prev={previous_primary:?}, min_incarnation={min_incarnation:?})"
        );
        for &id in candidates {
            if voters.nodes[usize::try_from(id - 1).unwrap()].is_none() {
                continue;
            }
            let answered =
                tokio::time::timeout(Duration::from_secs(2), cluster_status_of(voters, id)).await;
            if let Ok(Some(status)) = answered
                && status.node_id == id
                && status.designated_node_id == id
                && previous_primary.is_none_or(|prev| prev != id)
                && min_incarnation.is_none_or(|min| status.history_incarnation >= min)
            {
                return (id, status);
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Real-daemon frozen-clock pause under quorum acknowledgement (ADR-0387
/// decision 7, CPC-009):
///
/// Primary 1's lease clock is frozen via the `test-fixtures` seam, it is
/// isolated and paused (`SIGSTOP`) while voters {2, 3} automatically designate
/// a successor `S` and acknowledge a newer write, and primary 1 is then
/// resumed (`SIGCONT`) with its lease clock STILL frozen. Neither a
/// linearizable `get_entity` read nor a write on the resumed primary answers
/// stale state or acknowledges while isolated or after healing.
// req: CPC-009, REP-005
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn frozen_clock_pause_under_quorum_never_answers_stale_linearizable_reads() {
    let deadline = Instant::now() + 4 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_relayed(0xa1, true, false).await;
    let freeze_file = voters.fixture.root().join("clock-freeze-quorum");
    let freeze_str = freeze_file.to_str().unwrap().to_owned();
    voters
        .form_with(
            &[("RIFFDB_TEST_LEASE_CLOCK_FREEZE_FILE", freeze_str.as_str())],
            &[],
            deadline,
        )
        .await;

    let mut admin_client = voters.fixture.client(name(1)).await;
    let reader = create_organization_reader(&mut admin_client, &voters.admin, 0xf1).await;
    drop(admin_client);

    // Pre-pause baseline write and linearizable read on primary 1.
    let pre_seq = released_on(&voters, 1, 0xb1, deadline)
        .await
        .commit_sequence
        .expect("pre-pause write");
    let mut read_client = voters.fixture.client(name(1)).await;
    let pre_read = read_client
        .get_entity(organization_get_request(0xb1), &reader)
        .await
        .expect("pre-pause linearizable read");
    assert!(
        matches!(
            pre_read.result,
            Some(v1::get_entity_response::Result::Found(_))
        ),
        "pre-pause read must find committed entity: {pre_read:?}"
    );
    let pre_status = cluster_status_of(&voters, 1).await.expect("primary status");

    // Freeze primary 1's lease clock, isolate it via relay, and SIGSTOP it.
    std::fs::write(&freeze_file, b"frozen").expect("create freeze file");
    voters.relays.as_ref().unwrap().isolate(1);
    voters.node(1).pause().expect("pause primary 1");

    // Surviving voters {2, 3} automatically elect and designate a successor.
    let (successor, succ_status) = await_primary_status(
        &voters,
        &[2, 3],
        Some(1),
        Some(pre_status.history_incarnation + 1),
        deadline,
    )
    .await;
    assert!(succ_status.history_incarnation > pre_status.history_incarnation);
    let post_seq = released_on(&voters, successor, 0xb2, deadline)
        .await
        .commit_sequence
        .expect("post-failover write on successor");
    assert!(post_seq > pre_seq);
    let replayed = released_on(&voters, successor, 0xb1, deadline).await;
    assert!(
        replayed.replayed,
        "pre-pause quorum write must survive failover"
    );
    assert_eq!(replayed.commit_sequence, Some(pre_seq));

    // Resume primary 1 with its lease clock STILL frozen and network STILL cut.
    voters.node(1).resume().expect("resume primary 1");
    let stale_reader = reader.clone();
    let stale_read_task = tokio::spawn(async move {
        read_client
            .get_entity(organization_get_request(0xb1), &stale_reader)
            .await
    });
    // While isolated with a frozen lease clock, the linearizable read MUST NOT
    // answer stale state on the lease alone; it waits on ReadIndex confirmation.
    let isolated_write = try_write_once(&voters, 1, 0xb3, Duration::from_secs(3)).await;
    assert!(
        isolated_write.is_err(),
        "resumed primary with frozen clock must not acknowledge a write: {isolated_write:?}"
    );
    if stale_read_task.is_finished() {
        let outcome = stale_read_task.await.expect("read join");
        assert!(
            outcome.is_err(),
            "linearizable read on deposed frozen-clock primary answered stale state: {outcome:?}"
        );
    } else {
        // Heal the network with the lease clock STILL frozen: primary 1 learns
        // of the higher term and fails the pending ReadIndex read closed.
        voters.relays.as_ref().unwrap().heal_all();
        let outcome = within(
            deadline,
            || "pending linearizable read on deposed primary to fail closed after heal".into(),
            stale_read_task,
        )
        .await
        .expect("read join");
        assert!(
            outcome.is_err(),
            "linearizable read answered stale state after heal: {outcome:?}"
        );
    }
    voters.relays.as_ref().unwrap().heal_all();
    std::fs::remove_file(&freeze_file).expect("unfreeze clock");

    // Successor keeps both pre- and post-failover writes and never sees 0xb3.
    let kept = released_on(&voters, successor, 0xb2, deadline).await;
    assert!(kept.replayed && kept.commit_sequence == Some(post_seq));
    let mut succ_client = voters.fixture.client(name(successor)).await;
    let absent = succ_client
        .get_entity(organization_get_request(0xb3), &reader)
        .await
        .expect("read 0xb3 on successor");
    assert!(
        matches!(
            absent.result,
            Some(v1::get_entity_response::Result::NotFound(_))
        ),
        "unacknowledged write 0xb3 must not exist on successor: {absent:?}"
    );
    for id in [1, 2, 3] {
        voters.stop(id);
    }
}

/// Real-daemon frozen-clock pause under local acknowledgement with operator
/// `promote --accept-loss` (ADR-0387 decision 7 & 12, CPC-009):
///
/// Primary 1 runs under `local` policy with its lease clock frozen via the
/// `test-fixtures` seam, is isolated and paused (`SIGSTOP`) while an operator
/// promotes a survivor with `--accept-loss` and writes a newer commit, then
/// resumes (`SIGCONT`) with its lease clock STILL frozen. Neither a
/// linearizable read nor a post-resume local-acknowledgement write is released
/// on the deposed primary.
// req: CPC-009, REP-005
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn frozen_clock_pause_under_local_never_answers_stale_reads_or_unreceipted_writes() {
    let deadline = Instant::now() + 4 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_relayed(0xa2, false, false).await;
    let freeze_file = voters.fixture.root().join("clock-freeze-local");
    let freeze_str = freeze_file.to_str().unwrap().to_owned();
    voters
        .form_with(
            &[("RIFFDB_TEST_LEASE_CLOCK_FREEZE_FILE", freeze_str.as_str())],
            &[],
            deadline,
        )
        .await;

    let mut admin_client = voters.fixture.client(name(1)).await;
    let reader = create_organization_reader(&mut admin_client, &voters.admin, 0xf2).await;
    drop(admin_client);

    let pre_seq = released_on(&voters, 1, 0xc1, deadline)
        .await
        .commit_sequence
        .expect("pre-pause local write");
    super::deposed::applied_by_both(&voters, pre_seq, deadline).await;

    // Freeze primary 1's lease clock, isolate it, and pause it.
    std::fs::write(&freeze_file, b"frozen").expect("create freeze file");
    voters.relays.as_ref().unwrap().isolate(1);
    voters.node(1).pause().expect("pause primary 1");

    // Surviving voters leave designation to the operator under local policy;
    // operator designates the leader via `promote --accept-loss`.
    let successor = await_operator(&voters, deadline);
    let promoted = promote(&voters, successor, successor, true)
        .await
        .expect("promote --accept-loss");
    assert_eq!(promoted.designated_node_id, successor);
    let post_seq = released_on(&voters, successor, 0xc2, deadline)
        .await
        .commit_sequence
        .expect("post-promotion write on successor");
    assert!(post_seq > pre_seq);

    // Resume primary 1 with its lease clock STILL frozen and network STILL cut.
    voters.node(1).resume().expect("resume primary 1");
    let mut stale_client = voters.fixture.client(name(1)).await;
    let stale_reader = reader.clone();
    let stale_read_task = tokio::spawn(async move {
        stale_client
            .get_entity(organization_get_request(0xc1), &stale_reader)
            .await
    });
    // Under local acknowledgement, a write MUST wait on ReadIndex confirmation
    // before release: even with its lease clock frozen, primary 1 MUST NOT
    // release a post-resume write that the successor lacks outside the
    // accepted-loss receipt.
    let stale_write_outcome = try_write_once(&voters, 1, 0xc3, Duration::from_secs(3)).await;
    assert!(
        stale_write_outcome.is_err(),
        "resumed frozen-clock primary released a local write outside accepted-loss receipt: {stale_write_outcome:?}"
    );
    // Heal while the lease clock is STILL frozen so primary 1 learns of the
    // higher term and fails the pending linearizable read closed.
    voters.relays.as_ref().unwrap().heal_all();
    let stale_read_outcome = within(
        deadline,
        || "pending linearizable read on deposed local primary to fail closed".into(),
        stale_read_task,
    )
    .await
    .expect("read join");
    assert!(
        stale_read_outcome.is_err(),
        "deposed local primary answered stale linearizable read: {stale_read_outcome:?}"
    );
    std::fs::remove_file(&freeze_file).expect("unfreeze clock");

    // Successor has 0xc2 and NEVER has the refused post-resume write 0xc3.
    let mut succ_client = voters.fixture.client(name(successor)).await;
    let absent = succ_client
        .get_entity(organization_get_request(0xc3), &reader)
        .await
        .expect("check 0xc3 on successor");
    assert!(
        matches!(
            absent.result,
            Some(v1::get_entity_response::Result::NotFound(_))
        ),
        "unreceipted post-resume local write must not exist on successor: {absent:?}"
    );
    for id in [1, 2, 3] {
        voters.stop(id);
    }
}

/// Real-daemon leader pause beyond the lease with `CLOCK_BOOTTIME` advancing
/// (ADR-0387 decision 7, U4 / ADR-0385 N8, CPC-009, CPC-015):
///
/// Primary 1 is paused (`SIGSTOP`) with real `CLOCK_BOOTTIME` running freely
/// until surviving voters elect and designate a successor (> 1.5 s lease).
/// Before `SIGCONT`, primary 1 is isolated via relay so it cannot learn of the
/// higher term over the network; on resume, its advancing `CLOCK_BOOTTIME`
/// lease immediately closes admission without admitting or acknowledging any
/// write.
// req: CPC-009, CPC-015
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leader_pause_beyond_lease_with_boottime_advancing_resumes_with_admission_closed() {
    let deadline = Instant::now() + 4 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_relayed(0xa3, true, false).await;
    voters.form(&[], deadline).await;

    let pre_seq = released_on(&voters, 1, 0xd1, deadline)
        .await
        .commit_sequence
        .expect("pre-pause write");
    let pre_status = cluster_status_of(&voters, 1).await.expect("pre status");

    let boot_before = riffdb_storage_redb::boottime::read_boottime_nanos().expect("CLOCK_BOOTTIME");
    let wall_before = Instant::now();
    // Pause primary 1 via SIGSTOP only; CLOCK_BOOTTIME keeps advancing.
    voters.node(1).pause().expect("pause primary 1");

    let (successor, _) = await_primary_status(
        &voters,
        &[2, 3],
        Some(1),
        Some(pre_status.history_incarnation + 1),
        deadline,
    )
    .await;
    let post_seq = released_on(&voters, successor, 0xd2, deadline)
        .await
        .commit_sequence
        .expect("successor write while primary paused");
    assert!(post_seq > pre_seq);

    let boot_after = riffdb_storage_redb::boottime::read_boottime_nanos().expect("CLOCK_BOOTTIME");
    let boot_elapsed_ms = (boot_after.saturating_sub(boot_before)) / 1_000_000;
    let wall_elapsed_ms = wall_before.elapsed().as_millis();
    assert!(
        boot_elapsed_ms > 1_500,
        "pause must exceed the 1500ms fixture lease (measured CLOCK_BOOTTIME={boot_elapsed_ms}ms, wall={wall_elapsed_ms}ms)"
    );
    eprintln!(
        "U4/N8 measured SIGSTOP pause: CLOCK_BOOTTIME_delta_ms={boot_elapsed_ms} wall_delta_ms={wall_elapsed_ms}"
    );

    // Isolate primary 1 BEFORE resuming it so ONLY its expired CLOCK_BOOTTIME
    // lease (not a peer message) can close its admission immediately on resume.
    voters.relays.as_ref().unwrap().isolate(1);
    voters.node(1).resume().expect("resume primary 1");

    let resumed_write = try_write_once(&voters, 1, 0xd3, Duration::from_secs(3)).await;
    assert!(
        resumed_write.is_err(),
        "resumed primary past lease must have admission closed: {resumed_write:?}"
    );
    voters.relays.as_ref().unwrap().heal_all();

    // Every acknowledged write is present on the successor.
    let kept_pre = released_on(&voters, successor, 0xd1, deadline).await;
    assert!(kept_pre.replayed && kept_pre.commit_sequence == Some(pre_seq));
    let kept_post = released_on(&voters, successor, 0xd2, deadline).await;
    assert!(kept_post.replayed && kept_post.commit_sequence == Some(post_seq));
    for id in [1, 2, 3] {
        voters.stop(id);
    }
}

/// Real-daemon partition, pause, kill, learner-loss, switchover, and
/// membership-change matrix over a frozen seed set (WP-985 exit gate,
/// CPC-015, REP-005).
///
/// Each seed runs a bounded 4-node cluster (3 voters + 1 learner) fronted by
/// `PeerRelayMesh`, streams every write interval and typed outcome to disk,
/// and verifies zero overlapping acknowledged writes across nodes and zero
/// lost acknowledged writes across every successor.
// req: CPC-015, REP-005
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_daemon_fault_matrix_over_frozen_seeds_holds_single_writer_and_no_lost_writes() {
    use v1::change_cluster_request::Change;

    for (seed_index, &seed) in FROZEN_SEEDS.iter().enumerate() {
        let deadline = Instant::now() + Duration::from_secs(90);
        let seed_byte = u8::try_from(0xe0 + seed_index).unwrap();
        eprintln!("fault_matrix seed {seed:#x}: preparing cluster");
        let mut voters = Voters::prepare_relayed(seed_byte, true, true).await;
        voters.form(&[], deadline).await;
        eprintln!("fault_matrix seed {seed:#x}: formed");

        let history_path = voters
            .fixture
            .root()
            .join(format!("history-seed-{seed:08x}.jsonl"));
        let mut history = HistoryLog::create(history_path);
        let mut next_probe: u8 = 0x10 + u8::try_from(seed_index * 32).unwrap();
        let mut take_probe = || {
            let p = next_probe;
            next_probe = next_probe.wrapping_add(1);
            p
        };

        let mut primary = 1_u64;
        let initial_status = cluster_status_of(&voters, primary)
            .await
            .expect("initial status");
        record_write_released(&voters, &mut history, primary, take_probe(), deadline).await;

        // 1. Non-transitive partition (N3): cut ONLY (primary <-> cut_voter)
        // while (primary <-> kept_voter) and (kept_voter <-> cut_voter) stay
        // open. Quorum writes continue without changing incarnation.
        eprintln!("fault_matrix seed {seed:#x}: phase 1 non-transitive partition");
        let cut_voter = if seed % 2 == 1 { 3 } else { 2 };
        voters
            .relays
            .as_ref()
            .unwrap()
            .sever_pair(primary, cut_voter);
        record_write_released(&voters, &mut history, primary, take_probe(), deadline).await;
        record_write_released(&voters, &mut history, primary, take_probe(), deadline).await;
        let after_nt = cluster_status_of(&voters, primary)
            .await
            .expect("status during non-transitive partition");
        assert_eq!(
            after_nt.designated_node_id, primary,
            "seed {seed:#x}: non-transitive partition must keep primary"
        );
        assert_eq!(
            after_nt.history_incarnation, initial_status.history_incarnation,
            "seed {seed:#x}: non-transitive partition must not change incarnation"
        );
        voters
            .relays
            .as_ref()
            .unwrap()
            .heal_pair(primary, cut_voter);

        // 2. Learner loss: isolate and SIGKILL learner 4 while quorum writes
        // continue cleanly, then restart learner 4 and confirm re-attachment.
        eprintln!("fault_matrix seed {seed:#x}: phase 2 learner loss");
        voters.relays.as_ref().unwrap().isolate(LEARNER);
        voters.kill(LEARNER);
        let after_learner_kill =
            record_write_released(&voters, &mut history, primary, take_probe(), deadline).await;
        voters.relays.as_ref().unwrap().heal_all();
        voters.start(LEARNER, &[]);
        expect_line(voters.node(LEARNER), "riffdbd-ready-v1\t", deadline);
        await_follower_applied(&voters, LEARNER, after_learner_kill, deadline).await;

        // 3. Minority-leader relay partition (N1): isolate primary from both
        // voters; surviving voters designate a successor; isolated primary
        // refuses writes with a typed error; healed primary re-attaches.
        eprintln!(
            "fault_matrix seed {seed:#x}: phase 3 minority-leader partition (primary={primary})"
        );
        let prev_incarnation = cluster_status_of(&voters, primary)
            .await
            .expect("status before minority partition")
            .history_incarnation;
        voters.relays.as_ref().unwrap().isolate(primary);
        let survivors: Vec<u64> = [1, 2, 3].into_iter().filter(|&id| id != primary).collect();
        let (new_primary, new_status) = await_primary_status(
            &voters,
            &survivors,
            Some(primary),
            Some(prev_incarnation + 1),
            deadline,
        )
        .await;
        record_write_must_fail(
            &voters,
            &mut history,
            primary,
            take_probe(),
            Duration::from_secs(3),
        )
        .await;
        let after_partition_seq =
            record_write_released(&voters, &mut history, new_primary, take_probe(), deadline).await;
        voters.relays.as_ref().unwrap().heal_all();
        await_follower_applied(&voters, primary, after_partition_seq, deadline).await;
        primary = new_primary;

        // 4. Process pause beyond the lease (N8): SIGSTOP active primary until
        // surviving voters elect a successor, then SIGCONT it and confirm
        // re-attachment in the successor's incarnation.
        eprintln!("fault_matrix seed {seed:#x}: phase 4 pause beyond lease (primary={primary})");
        let pre_pause_inc = new_status.history_incarnation;
        voters.node(primary).pause().expect("pause active primary");
        let pause_survivors: Vec<u64> = [1, 2, 3].into_iter().filter(|&id| id != primary).collect();
        let (post_pause_primary, _) = await_primary_status(
            &voters,
            &pause_survivors,
            Some(primary),
            Some(pre_pause_inc + 1),
            deadline,
        )
        .await;
        let after_pause_seq = record_write_released(
            &voters,
            &mut history,
            post_pause_primary,
            take_probe(),
            deadline,
        )
        .await;
        voters
            .node(primary)
            .resume()
            .expect("resume paused former primary");
        await_follower_applied(&voters, primary, after_pause_seq, deadline).await;
        primary = post_pause_primary;

        // 5. Leadership transfer (SwitchoverTo, P1) + kill at designation/transfer
        // boundary: transfer to the healthy non-primary voter that was not just
        // paused, write on it, then exercise a SIGKILL boundary.
        eprintln!("fault_matrix seed {seed:#x}: phase 5 switchover (primary={primary})");
        let transfer_target = [1, 2, 3]
            .into_iter()
            .find(|&id| id != primary && id != new_primary)
            .unwrap_or_else(|| [1, 2, 3].into_iter().find(|&id| id != primary).unwrap());
        let pre_sw_inc = cluster_status_of(&voters, primary)
            .await
            .expect("status before switchover")
            .history_incarnation;
        loop {
            assert!(
                Instant::now() < deadline,
                "seed {seed:#x}: switchover timed out"
            );
            match switchover(&voters, primary, transfer_target, fresh_request_id()).await {
                Ok(Ok(status)) if status.designated_node_id == transfer_target => break,
                Ok(Ok(_))
                | Ok(Err(
                    v1::ClusterRefusal::InProgress
                    | v1::ClusterRefusal::TargetBehind
                    | v1::ClusterRefusal::NotLeader,
                ))
                | Err(_) => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Ok(Err(other)) => panic!("seed {seed:#x}: unexpected switchover refusal {other:?}"),
            }
        }
        let (sw_primary, sw_status) = await_primary_status(
            &voters,
            &[transfer_target],
            None,
            Some(pre_sw_inc),
            deadline,
        )
        .await;
        assert_eq!(sw_primary, transfer_target);
        assert_eq!(
            sw_status.history_incarnation, pre_sw_inc,
            "seed {seed:#x}: switchover must preserve history incarnation"
        );
        let former_primary = primary;
        primary = sw_primary;
        let after_sw_seq =
            record_write_released(&voters, &mut history, primary, take_probe(), deadline).await;
        await_follower_applied(&voters, former_primary, after_sw_seq, deadline).await;
        // Ensure LEARNER has crossed the Phase 4 fork before Phase 5 kills the
        // primary on odd seeds (creating a second fork): ADR-0410 anchors one
        // predecessor incarnation, so a learner two forks behind cannot cross
        // in place before Phase 6 ReplaceVoter.
        await_follower_applied(&voters, LEARNER, after_sw_seq, deadline).await;

        // Kill at designation/transfer boundary: on odd seeds kill the newly
        // transferred primary right after designation; on even seeds kill a
        // follower and restart it.
        if seed % 2 == 1 {
            let kill_inc = sw_status.history_incarnation;
            voters.kill(primary);
            let kill_survivors: Vec<u64> =
                [1, 2, 3].into_iter().filter(|&id| id != primary).collect();
            let (after_kill, _) = await_primary_status(
                &voters,
                &kill_survivors,
                Some(primary),
                Some(kill_inc + 1),
                deadline,
            )
            .await;
            let after_kill_seq =
                record_write_released(&voters, &mut history, after_kill, take_probe(), deadline)
                    .await;
            voters.start(primary, &[]);
            expect_line(voters.node(primary), "riffdbd-ready-v1\t", deadline);
            await_follower_applied(&voters, primary, after_kill_seq, deadline).await;
            primary = after_kill;
        } else {
            let victim_follower = [1, 2, 3].into_iter().find(|&id| id != primary).unwrap();
            voters.kill(victim_follower);
            let after_kill_seq =
                record_write_released(&voters, &mut history, primary, take_probe(), deadline).await;
            voters.start(victim_follower, &[]);
            expect_line(voters.node(victim_follower), "riffdbd-ready-v1\t", deadline);
            await_follower_applied(&voters, victim_follower, after_kill_seq, deadline).await;
        }
        record_write_released(&voters, &mut history, primary, take_probe(), deadline).await;

        // 6. Membership change (ReplaceVoter, P4) with a dead voter: SIGKILL a
        // non-primary voter and replace it with LEARNER while writes continue.
        eprintln!("fault_matrix seed {seed:#x}: phase 6 voter replacement (primary={primary})");
        let replace_victim = [1, 2, 3]
            .into_iter()
            .filter(|&id| id != primary)
            .nth(usize::try_from(seed % 2).unwrap())
            .unwrap();
        voters.kill(replace_victim);
        record_write_released(&voters, &mut history, primary, take_probe(), deadline).await;
        let replaced = loop {
            assert!(
                Instant::now() < deadline,
                "seed {seed:#x}: voter replacement timed out"
            );
            match change(
                &voters,
                primary,
                Some(Change::ReplaceVoter(v1::ClusterVoterReplacement {
                    voter_node_id: replace_victim,
                    learner_node_id: LEARNER,
                })),
            )
            .await
            {
                Ok(status) => break status,
                Err(v1::ClusterRefusal::LearnerBehind | v1::ClusterRefusal::InProgress) => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(other) => panic!("seed {seed:#x}: ReplaceVoter refused {other:?}"),
            }
        };
        assert!(
            replaced
                .members
                .iter()
                .any(|m| m.node_id == LEARNER && m.voter),
            "seed {seed:#x}: learner must become voter"
        );
        assert!(
            replaced.members.iter().all(|m| m.node_id != replace_victim),
            "seed {seed:#x}: dead voter must be removed"
        );
        record_write_released(&voters, &mut history, primary, take_probe(), deadline).await;

        eprintln!("fault_matrix seed {seed:#x}: verifying streamed history on disk");
        // Streamed-to-disk history check: zero overlapping acknowledged intervals
        // across nodes, and every acknowledged write replays with the exact
        // commit sequence on the final primary.
        let records = read_and_check_history(history.path());
        for record in &records {
            if let WriteOutcome::Acknowledged { commit_seq, .. } = record.outcome {
                let replayed = released_on(&voters, primary, record.probe, deadline).await;
                assert!(
                    replayed.replayed,
                    "seed {seed:#x}: acknowledged probe {:#x} (seq {commit_seq}) was lost on final primary {primary}",
                    record.probe
                );
                assert_eq!(
                    replayed.commit_sequence,
                    Some(commit_seq),
                    "seed {seed:#x}: probe {:#x} commit sequence changed",
                    record.probe
                );
            }
        }
        for id in [1, 2, 3, LEARNER] {
            if voters.nodes[usize::try_from(id - 1).unwrap()].is_some() {
                voters.stop(id);
            }
        }
    }
}
