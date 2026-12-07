#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Real-daemon crash proof of ADR-0421 decisions 5 and 6 (`OBL-0421-7`):
//! killing a batched `AcknowledgeEventStream` at every step of its journaled
//! transition (`after_staging`, `after_lane_append`, `after_group_sync`,
//! `after_return`, `during_checkpoint_commit`, `after_checkpoint_commit`)
//! leaves, on each of two reopens, either the audit pair (`Started` and
//! `Succeeded`) and the consumer transition together with one
//! `EventConsumerTransition` receipt, or none of them, and creates no
//! application commit, event, or outcome.
// req: CON-002, CON-003, CON-004, CON-005, CON-007, CON-008, REC-001, REC-002
#[allow(dead_code, reason = "uses shared ADR-0418/0421 daemon helpers")]
#[path = "../outbox/journaled_support.rs"]
mod journaled_support;
#[allow(dead_code, reason = "uses shared journal daemon harness")]
#[path = "journal_daemon_support.rs"]
mod support;

use std::net::SocketAddr;
use std::time::Duration;

use journaled_support::*;
use riffdb_catalog::validate_catalog_history;
use riffdb_client_rust::generate_capability_id;
use riffdb_proto::v1;
use riffdb_storage_api::{
    AuthoritativeNamespaceV1 as N, ChangelogAttributionV3 as A, ChangelogHistoryPointV3,
    ChangelogLineageV3, ConsumerCheckpointV1, EventConsumerRepository, EvidencePageLimit,
    ReadableCapabilityDigestInventory, ReadableDigestKey, ReadableIdempotencyDigestInventory,
    StartupValidationInputs, StructuralEvidenceCursor, StructuralEvidenceOpen,
    StructuralEvidencePage, StructuralEvidenceSession, decode_service_audit_record,
};
use riffdb_storage_redb::{RedbOperationalPorts, RedbStore};
use riffdb_types::{DigestKeyId, ServiceAuditPhaseV1, ServiceOperationV1, Timestamp};
use support::*;

const KILL_POINT: &str = "RIFFDB_TEST_JOURNALED_TRANSITION_KILL";
const CHECKPOINT_TRANSITIONS: &str = "1";
const KILL_DEADLINE: Duration = Duration::from_secs(90);
const BATCH_EVENTS: u64 = 8;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ExpectedRecovery {
    /// Before submission to the journal lane: nothing may reach disk.
    Absent,
    /// Submitted to the journal lane thread before `abort()`: the OS page cache
    /// holds either the complete frame or none of it, never a split state.
    WholeOrAbsent,
    /// At or after the group sync: the complete fused frame must be durable.
    Whole,
}

const STEPS: [(&str, ExpectedRecovery); 6] = [
    ("after_staging", ExpectedRecovery::Absent),
    ("after_lane_append", ExpectedRecovery::WholeOrAbsent),
    ("after_group_sync", ExpectedRecovery::Whole),
    ("after_return", ExpectedRecovery::Whole),
    ("during_checkpoint_commit", ExpectedRecovery::Whole),
    ("after_checkpoint_commit", ExpectedRecovery::Whole),
];

fn digest_key(id: u32) -> TestResult<ReadableDigestKey> {
    Ok(ReadableDigestKey::v1(
        DigestKeyId::new(id).ok_or_else(|| failure("digest key id"))?,
    ))
}

fn open_operational(database: &Database) -> TestResult<RedbOperationalPorts> {
    let inputs = StartupValidationInputs::new(
        Timestamp::new(
            i64::try_from(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)?
                    .as_secs(),
            )?,
            0,
        )?,
        ReadableCapabilityDigestInventory::new(vec![digest_key(7)?])?,
        ReadableIdempotencyDigestInventory::new(vec![digest_key(9)?])?,
    );
    let mut session = RedbStore::open(&database.database)?.begin_structural_evidence(inputs)?;
    let mut cursor =
        StructuralEvidenceCursor::start(session.database_id(), session.open_session_id());
    let end = loop {
        match session.read_structural_evidence(
            cursor,
            EvidencePageLimit::new(64).ok_or_else(|| failure("page limit"))?,
        )? {
            StructuralEvidencePage::Page { findings, next, .. } => {
                if !findings.is_empty() {
                    return Err(failure(format!("structural findings: {findings:?}")));
                }
                cursor = next;
            }
            StructuralEvidencePage::ExactEnd(end) => break end,
        }
    };
    let (_, history_end) = validate_catalog_history(&mut session)?.into_parts();
    Ok(session
        .finish(end, history_end)?
        .into_parts()
        .3
        .into_operational_after_catalog_validation()?)
}

#[derive(Debug, Eq, PartialEq)]
struct SnapshotObservation {
    authoritative_rows_digest: [u8; 32],
    application_tail: Option<u64>,
    administration_tail: Option<u64>,
    commit_rows: usize,
    event_rows: usize,
    outcome_rows: usize,
    consumers_debug: String,
    checkpoint_after_commit: Option<u64>,
    active_deliveries: usize,
    new_receipts: Vec<(A, Vec<ServiceAuditPhaseV1>, usize, usize)>,
    request_audit_phases: Vec<(u64, ServiceAuditPhaseV1)>,
}

fn count_and_hash_authoritative_rows(
    ports: &RedbOperationalPorts,
) -> TestResult<(usize, usize, usize, [u8; 32])> {
    use riffdb_storage_api::{AuthoritativeStateStepV3, ReplicationAuthorityClassV1};
    use sha2::{Digest, Sha256};
    let snapshot = ports.published_changelog_snapshot_v3()?;
    let mut cursor = snapshot.authoritative_state_v3()?;
    let mut commits = 0_usize;
    let mut events = 0_usize;
    let mut outcomes = 0_usize;
    let mut hasher = Sha256::new();
    while let Some(step) = cursor.next_item()? {
        if let AuthoritativeStateStepV3::Row(row) = step {
            if row.namespace().class() == ReplicationAuthorityClassV1::ReplicatedAuthoritative
                && row.namespace().as_v1() != Some(N::NextChangelogTransaction)
            {
                hasher.update(row.namespace().tag().to_be_bytes());
                hasher.update(u64::try_from(row.key().len())?.to_be_bytes());
                hasher.update(row.key());
                hasher.update(u64::try_from(row.value().len())?.to_be_bytes());
                hasher.update(row.value());
            }
            match row.namespace().as_v1() {
                Some(N::Commits) => commits += 1,
                Some(N::Events) => events += 1,
                Some(N::Idempotency) => outcomes += 1,
                _ => {}
            }
        }
    }
    Ok((commits, events, outcomes, hasher.finalize().into()))
}

fn observe_recovered(
    database: &Database,
    lineage: ChangelogLineageV3,
    before_tail: ChangelogHistoryPointV3,
    ack_request_id: [u8; 16],
) -> TestResult<SnapshotObservation> {
    let ports = open_operational(database)?;
    let (commit_rows, event_rows, outcome_rows, authoritative_rows_digest) =
        count_and_hash_authoritative_rows(&ports)?;
    let snapshot = ports.published_changelog_snapshot_v3()?;
    let state_cursor = snapshot.authoritative_state_v3()?;
    let history = state_cursor.history();
    let application_tail = history.tail().frontier().application().map(|v| v.get());
    let administration_tail = history.tail().frontier().administration().map(|v| v.get());
    drop(state_cursor);

    let mut receipts = snapshot.changelog_receipts_v3(lineage, before_tail)?;
    let mut new_receipts = Vec::new();
    let mut request_audit_phases = Vec::new();
    for _ in 0..1024 {
        let Some(receipt) = receipts.next_receipt()? else {
            break;
        };
        if matches!(receipt.attribution(), A::DirtyActivation | A::CleanClose) {
            if !receipt.mutations().is_empty() {
                return Err(failure(
                    "lifecycle activation/close receipt mutated authoritative rows",
                ));
            }
            continue;
        }
        let mut phases = Vec::new();
        let mut consumer_puts = 0_usize;
        let mut delivery_deletes = 0_usize;
        for mutation in receipt.mutations() {
            match mutation.namespace().as_v1() {
                Some(N::Audit) => {
                    let bytes = mutation
                        .value()
                        .ok_or_else(|| failure("unexpected audit delete"))?;
                    let audit = decode_service_audit_record(bytes)?.value().clone();
                    phases.push(audit.phase());
                    if *audit.request_id().as_bytes() == ack_request_id {
                        if audit.operation() != ServiceOperationV1::AcknowledgeEventStream {
                            return Err(failure(format!(
                                "unexpected audit operation {:?}",
                                audit.operation()
                            )));
                        }
                        request_audit_phases
                            .push((audit.administration_sequence().get(), audit.phase()));
                    }
                }
                Some(N::EventConsumers) if mutation.value().is_some() => {
                    consumer_puts += 1;
                }
                Some(N::EventConsumerDeliveries) if mutation.value().is_none() => {
                    delivery_deletes += 1;
                }
                _ => {}
            }
        }
        new_receipts.push((
            receipt.attribution(),
            phases,
            consumer_puts,
            delivery_deletes,
        ));
    }
    drop(receipts);
    drop(snapshot);

    let inventory = ports.inspect_event_consumer_inventory()?;
    if inventory.len() != 1 {
        return Err(failure(format!(
            "expected 1 consumer in inventory, found {}",
            inventory.len()
        )));
    }
    let checkpoint_after_commit = match inventory[0].consumer().checkpoint() {
        ConsumerCheckpointV1::BeforeFirst => None,
        ConsumerCheckpointV1::After(id) => Some(id.commit_sequence().get()),
    };
    let active_deliveries = inventory[0].deliveries().len();
    let consumers_debug = format!("{inventory:?}");

    Ok(SnapshotObservation {
        authoritative_rows_digest,
        application_tail,
        administration_tail,
        commit_rows,
        event_rows,
        outcome_rows,
        consumers_debug,
        checkpoint_after_commit,
        active_deliveries,
        new_receipts,
        request_audit_phases,
    })
}

fn started_address(daemon: &Daemon) -> TestResult<SocketAddr> {
    daemon.address().map_err(|error| {
        let stderr = daemon
            .stderr
            .lock()
            .map(|lines| lines.join("\n"))
            .unwrap_or_default();
        failure(format!("the daemon did not start: {error}\n{stderr}"))
    })
}

async fn run_one_step(step: &str, expected_recovery: ExpectedRecovery) -> TestResult<()> {
    let label = format!("batched-ack-crash-{step}");
    let mut database = Database::new(&label, Profile::Standard)?;
    let setup = database.spawn(None)?;
    let address = started_address(&setup)?;
    database
        .bootstrap_and_deploy_source(address, STREAMABLE_BUDGET_CONTRACT)
        .await?;
    let root = database.authenticated()?;
    let mut client = connect(address).await?;
    let budget = execute_raw(&mut client, &budget_for(0), &root).await?;
    if budget.status != v1::execute_command_response::CompletionStatus::Committed as i32 {
        return Err(failure("budget creation did not commit"));
    }
    let mut last_event_commit = 0_u64;
    for ordinal in 0..BATCH_EVENTS {
        let committed = execute_raw(&mut client, &allocation_for(0, ordinal), &root).await?;
        if committed.status != v1::execute_command_response::CompletionStatus::Committed as i32 {
            return Err(failure("allocation did not commit"));
        }
        last_event_commit = committed.commit_sequence;
    }

    let (module_hash, consumer) = consumer_metadata(&database, address).await?;
    let pulled = rpc(
        "pull batch before armed kill",
        client.consume_event_stream(
            v1::ConsumeEventStreamRequest {
                request_id: request_id()?,
                selection: Some(consumer_selection(&module_hash, 0)),
                batch_limit: 64,
                in_flight_limit: 64,
                lease_seconds: 600,
                maximum_wait_nanos: 0,
                progress_cursor: Vec::new(),
            },
            &consumer,
        ),
    )
    .await?;
    if u64::try_from(pulled.events.len())? != BATCH_EVENTS {
        return Err(failure(format!(
            "expected {BATCH_EVENTS} leased events, pulled {}",
            pulled.events.len()
        )));
    }
    let history_incarnation = pulled
        .status
        .as_ref()
        .map_or(0, |status| status.history_incarnation);
    let leases: Vec<v1::EventLeaseEvidence> = pulled
        .events
        .into_iter()
        .map(|consumed| {
            let event = consumed
                .event
                .ok_or_else(|| failure("consumed event body"))?;
            Ok(v1::EventLeaseEvidence {
                event_id: event.event_id,
                lease_token: consumed.lease_token,
            })
        })
        .collect::<TestResult<Vec<_>>>()?;

    drop(client);
    setup.shutdown()?;

    let (lineage, before_tail, commits_before, events_before, outcomes_before, admin_before) = {
        let ports = open_operational(&database)?;
        let (c, e, o, _) = count_and_hash_authoritative_rows(&ports)?;
        let snap = ports.published_changelog_snapshot_v3()?;
        let state = snap.authoritative_state_v3()?;
        let h = state.history();
        (
            h.lineage(),
            h.tail(),
            c,
            e,
            o,
            h.tail()
                .frontier()
                .administration()
                .map_or(0, |seq| seq.get()),
        )
    };

    let point = format!("acknowledge:{step}");
    let marker = database.kill_marker();
    let _ = std::fs::remove_file(&marker);
    let mut armed = Daemon::spawn(
        &database,
        &[
            (KILL_POINT, point.as_str()),
            (
                KILL_MARKER,
                marker.to_str().ok_or_else(|| failure("marker path"))?,
            ),
            (SCHEDULED_CHECKPOINT_TRANSITIONS, CHECKPOINT_TRANSITIONS),
        ],
    )?;
    let armed_address = started_address(&armed)?;
    let ack_request_bytes = *generate_capability_id()?.as_bytes();
    {
        let mut armed_client = connect(armed_address).await?;
        // A kill before or after return may sever the socket while the call is
        // in flight or after it answers; the process exit and marker establish
        // that the exact armed step fired.
        let first_call = armed_client
            .acknowledge_event_stream(
                v1::AcknowledgeEventStreamRequest {
                    request_id: ack_request_bytes.to_vec(),
                    selection: Some(consumer_selection(&module_hash, 0)),
                    history_incarnation,
                    leases: leases.clone(),
                },
                &consumer,
            )
            .await;
        // Scheduled checkpoints start on the next writer begin once suffix
        // transitions reach `SCHEDULED_CHECKPOINT_TRANSITIONS`. Re-submitting
        // the same `request_id` enters writer begin (starting the scheduled
        // checkpoint of the fused frame) and aborts on `RequestConflict` with
        // nothing staged or written.
        if first_call.is_ok()
            && matches!(step, "during_checkpoint_commit" | "after_checkpoint_commit")
        {
            let _ = armed_client
                .acknowledge_event_stream(
                    v1::AcknowledgeEventStreamRequest {
                        request_id: ack_request_bytes.to_vec(),
                        selection: Some(consumer_selection(&module_hash, 0)),
                        history_incarnation,
                        leases: leases.clone(),
                    },
                    &consumer,
                )
                .await;
        }
    }
    let exit_status = armed.wait_for_exit(KILL_DEADLINE)?;
    let reached = std::fs::read_to_string(&marker).unwrap_or_default();
    if exit_status.success() || reached.trim() != point {
        return Err(failure(format!(
            "armed daemon exited {exit_status} with marker {reached:?}, expected kill at {point}"
        )));
    }
    drop(armed);

    let first = observe_recovered(&database, lineage, before_tail, ack_request_bytes)
        .map_err(|error| failure(format!("{point} first reopen: {error}")))?;
    let second = observe_recovered(&database, lineage, before_tail, ack_request_bytes)
        .map_err(|error| failure(format!("{point} second reopen: {error}")))?;

    if first != second {
        return Err(failure(format!(
            "{point}: second reopen diverged from first:\nfirst={first:?}\nsecond={second:?}"
        )));
    }
    if first.commit_rows != commits_before
        || first.event_rows != events_before
        || first.outcome_rows != outcomes_before
        || first.application_tail != Some(last_event_commit)
    {
        return Err(failure(format!(
            "{point}: crash/recovery altered application state (before commits={commits_before}, \
             events={events_before}, outcomes={outcomes_before}, tail={last_event_commit}; \
             after commits={}, events={}, outcomes={}, tail={:?})",
            first.commit_rows, first.event_rows, first.outcome_rows, first.application_tail
        )));
    }

    let is_absent = first.request_audit_phases.is_empty()
        && first.new_receipts.is_empty()
        && first.checkpoint_after_commit.is_none()
        && u64::try_from(first.active_deliveries)? == BATCH_EVENTS
        && first.administration_tail == Some(admin_before);

    let expected_receipts = vec![(
        A::EventConsumerTransition,
        vec![ServiceAuditPhaseV1::Started, ServiceAuditPhaseV1::Succeeded],
        1_usize,
        usize::try_from(BATCH_EVENTS)?,
    )];
    let expected_audits = vec![
        (admin_before + 1, ServiceAuditPhaseV1::Started),
        (admin_before + 2, ServiceAuditPhaseV1::Succeeded),
    ];
    let is_whole = first.new_receipts == expected_receipts
        && first.request_audit_phases == expected_audits
        && first.checkpoint_after_commit == Some(last_event_commit)
        && first.active_deliveries == 0
        && first.administration_tail == Some(admin_before + 2);

    let valid = match expected_recovery {
        ExpectedRecovery::Absent => is_absent,
        ExpectedRecovery::WholeOrAbsent => is_absent || is_whole,
        ExpectedRecovery::Whole => is_whole,
    };
    if !valid {
        return Err(failure(format!(
            "{point}: expected {expected_recovery:?} (whole-or-absent with 1 receipt), found \
             new_receipts={:?}, audits={:?}, checkpoint={:?}, active_deliveries={}, \
             admin_tail={:?} (before={admin_before})",
            first.new_receipts,
            first.request_audit_phases,
            first.checkpoint_after_commit,
            first.active_deliveries,
            first.administration_tail,
        )));
    }
    let durable = is_whole;

    // Verify a live daemon starts cleanly on the recovered store and resolves
    // a retry of the batch deterministically.
    let followup = database.spawn(None)?;
    let followup_addr = started_address(&followup)?;
    let mut followup_client = connect(followup_addr).await?;
    let retried = rpc(
        "post-recovery acknowledgement retry",
        followup_client.acknowledge_event_stream(
            v1::AcknowledgeEventStreamRequest {
                request_id: request_id()?,
                selection: Some(consumer_selection(&module_hash, 0)),
                history_incarnation,
                leases,
            },
            &consumer,
        ),
    )
    .await?;
    let expected_result = if durable {
        v1::EventConsumerMutationResult::AlreadyResolved as i32
    } else {
        v1::EventConsumerMutationResult::Applied as i32
    };
    if !retried
        .acknowledgements
        .iter()
        .all(|answer| answer.result == expected_result)
    {
        return Err(failure(format!(
            "{point}: post-recovery retry returned {:?}, expected all {expected_result}",
            retried.acknowledgements
        )));
    }
    drop(followup_client);
    followup.shutdown()?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batched_acknowledgement_crash_at_each_step_is_whole_or_absent() -> TestResult<()> {
    for (step, expected_durable) in STEPS {
        run_one_step(step, expected_durable).await?;
    }
    Ok(())
}
