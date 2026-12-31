//! ADR-0422 over real daemons: Standard followers acknowledge a batch once
//! every check passes and it is synced in their own journal, and materialize
//! lazily by in-place checkpoints.
// req: REP-002, REP-004, REP-005, REP-006

use super::failover::{
    Seen, Voters, await_designee, await_designee_among, name, released_on, seen,
};
use super::*;
use riffdb_client_rust::{
    ApplicationContract, ApplicationUuid, ApplicationValue, BearerCredential, CallMetadata,
    ProjectedQuery, ProjectedQueryOutcome, RiffDbClient,
};
use riffdb_types::{CommitSequence, CommitToken, EntityKeyBuilder, FreshnessPolicy};
use std::path::{Path, PathBuf};
use std::process::Command;

const CONTRACT_SOURCE: &str = include_str!("../../examples/ticketdesk/riffdb/contract.riff");

fn make_fifo(path: &Path) {
    let _ = std::fs::remove_file(path);
    let status = Command::new("mkfifo")
        .arg(path)
        .status()
        .expect("spawn mkfifo");
    assert!(status.success(), "mkfifo failed for {}", path.display());
}

fn held_marker(fifo: &Path) -> PathBuf {
    let mut held = fifo.as_os_str().to_owned();
    held.push(".held");
    PathBuf::from(held)
}

fn release_fifo(fifo: &Path) {
    let held = held_marker(fifo);
    if fifo.exists() {
        // Only open the FIFO for writing when a checkpoint worker has actually
        // created `.held` and is opening the read end; otherwise removing the
        // path avoids blocking forever on a readerless FIFO.
        if held.exists() {
            let _ = std::fs::OpenOptions::new().write(true).open(fifo);
        }
        let _ = std::fs::remove_file(fifo);
    }
    let _ = std::fs::remove_file(held);
}

async fn await_file(path: &Path, deadline: Instant, what: &str) {
    while !path.exists() {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {what}: {}",
            path.display()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

struct ReaderContext {
    metadata: CallMetadata,
    org_entity_type_id: u32,
    org_field_ids: Vec<u32>,
}

async fn create_reader_context(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    seed: u8,
) -> ReaderContext {
    let bundle = riffdb_contract_compiler::compile_contract_source(CONTRACT_SOURCE).unwrap();
    let org = bundle
        .schema()
        .entities()
        .iter()
        .find(|entity| entity.name() == "Organization")
        .expect("Organization entity");
    let org_field_ids: Vec<u32> = org
        .record()
        .fields()
        .iter()
        .filter(|field| !org.primary_key_fields().contains(&field.id()))
        .map(|field| field.id().get())
        .collect();
    let permission = |permission| v1::CapabilityPermission {
        permission: Some(permission),
    };
    let created = client
        .create_capability(
            v1::CreateCapabilityRequest {
                rotates_capability_id: None,
                request_id: fresh_request_id(),
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: capability_id(seed).as_bytes().to_vec(),
                principal_id: format!("follower-journal-reader-{seed}"),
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
                                stable_id: org.id().get(),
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
                        entity_type_id: org.id().get(),
                        field_ids: org
                            .record()
                            .fields()
                            .iter()
                            .map(|field| field.id().get())
                            .collect(),
                        secret_field_ids: vec![],
                    }],
                    max_scan_rows: 100,
                    ..Default::default()
                }),
            },
            admin,
        )
        .await
        .expect("create reader capability");
    let Some(v1::create_capability_response::Result::Normal(created)) = created.result else {
        panic!("normal reader capability expected");
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = created.result else {
        panic!("created reader capability expected");
    };
    ReaderContext {
        metadata: CallMetadata::authenticated(BearerCredential::new(&created.token).unwrap()),
        org_entity_type_id: org.id().get(),
        org_field_ids,
    }
}

async fn read_org_present(client: &mut RiffDbClient, reader: &ReaderContext, probe: u8) -> bool {
    let mut key =
        EntityKeyBuilder::new(riffdb_types::EntityTypeId::new(reader.org_entity_type_id).unwrap());
    key.push_uuid(&[probe; 16]).unwrap();
    let response = client
        .get_entity(
            v1::GetEntityRequest {
                request_id: fresh_request_id(),
                contract: Some(v1::ContractSelection {
                    selection: Some(v1::contract_selection::Selection::Active(v1::Unit {})),
                }),
                entity_type_id: reader.org_entity_type_id,
                entity_key: key.finish().unwrap().into_bytes(),
                fields: Some(v1::FieldSelection {
                    field_ids: reader.org_field_ids.clone(),
                }),
            },
            &reader.metadata,
        )
        .await
        .expect("get_entity on node");
    matches!(
        response.result,
        Some(v1::get_entity_response::Result::Found(_))
    )
}

async fn await_org_present(
    voters: &Voters,
    node_id: u64,
    reader: &ReaderContext,
    probe: u8,
    deadline: Instant,
) {
    loop {
        assert!(
            Instant::now() < deadline,
            "node {node_id} never materialized organization probe {probe:#04x}"
        );
        let Some(mut client) = voters.fixture.try_client(name(node_id)).await else {
            tokio::time::sleep(Duration::from_millis(25)).await;
            continue;
        };
        let mut key = EntityKeyBuilder::new(
            riffdb_types::EntityTypeId::new(reader.org_entity_type_id).unwrap(),
        );
        key.push_uuid(&[probe; 16]).unwrap();
        if let Ok(response) = client
            .get_entity(
                v1::GetEntityRequest {
                    request_id: fresh_request_id(),
                    contract: Some(v1::ContractSelection {
                        selection: Some(v1::contract_selection::Selection::Active(v1::Unit {})),
                    }),
                    entity_type_id: reader.org_entity_type_id,
                    entity_key: key.finish().unwrap().into_bytes(),
                    fields: Some(v1::FieldSelection {
                        field_ids: reader.org_field_ids.clone(),
                    }),
                },
                &reader.metadata,
            )
            .await
            && matches!(
                response.result,
                Some(v1::get_entity_response::Result::Found(_))
            )
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn await_serving_primary(voters: &Voters, id: u64, deadline: Instant) -> v1::ClusterStatus {
    loop {
        assert!(
            Instant::now() < deadline,
            "node {id} never served as primary"
        );
        if let Some(mut client) = voters.fixture.try_client(name(id)).await
            && let Ok(Ok(response)) = tokio::time::timeout(
                Duration::from_secs(2),
                client.get_cluster_status(
                    v1::GetClusterStatusRequest {
                        request_id: fresh_request_id(),
                    },
                    &voters.admin,
                ),
            )
            .await
            && let Some(v1::get_cluster_status_response::Result::Status(status)) = response.result
            && status.node_id == id
            && status.designated_node_id == id
        {
            return status;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn follower_replication_stats(
    voters: &Voters,
    node_id: u64,
) -> Option<v1::ReplicationStatistics> {
    let mut client = voters.fixture.try_client(name(node_id)).await?;
    client
        .stats(
            v1::StatsRequest {
                request_id: fresh_request_id(),
            },
            &voters.admin,
        )
        .await
        .ok()
        .and_then(|stats| stats.replication)
}

async fn attempt_probe_admitted(
    voters: &Voters,
    node_id: u64,
    probe: u8,
    deadline: Instant,
) -> Option<u64> {
    use riffdb_ticketdesk::*;
    let mut client = TicketDeskClient::new(
        voters.fixture.application_client_for(name(node_id)).await,
        voters.application.clone(),
        riffdb_client_rust::AttemptBudget::new(1).unwrap(),
    );
    loop {
        assert!(
            Instant::now() < deadline,
            "node {node_id} never admitted probe {probe:#04x}"
        );
        match client
            .create_organization(CreateOrganizationInput {
                name: "failover probe".into(),
                organization_id: riffdb_app_baseline_core::format_uuid([probe; 16]),
                idempotency_key: format!("acknowledgement-probe-{probe:02x}"),
            })
            .await
        {
            Ok(result) => return result.commit_sequence,
            Err(error) => {
                let unknown = matches!(
                    &error,
                    riffdb_client_rust::ApplicationClientError::Client(
                        riffdb_client_rust::ClientError::OutcomeUnknown(_)
                    )
                ) || matches!(
                    &error,
                    riffdb_client_rust::ApplicationClientError::Client(client)
                        if client.public_error().map(|p| p.kind())
                            == Some(riffdb_errors::PublicErrorKind::OutcomeUnknown)
                            || client.application_error().map(|e| e.code())
                                == Some(riffdb_errors::ApplicationErrorCode::OutcomeUnknown)
                );
                if unknown {
                    return None;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
}

fn projected_org_query(probe: u8, freshness: FreshnessPolicy) -> ProjectedQuery {
    ProjectedQuery::new(
        ApplicationContract::Active,
        "organization_view",
        ApplicationValue::Uuid(ApplicationUuid::from_bytes([probe; 16])),
    )
    .unwrap()
    .select(vec!["name".into()])
    .limit(Some(10))
    .freshness(freshness)
}

/// Collects the first `OBSERVED\tfrontier-report\t<seq>` line emitted by `node`
/// after startup (`RIFFDB_TEST_OBSERVE_FRONTIER_REPORT=1`).
fn expect_first_frontier_report(process: &ChildProcessController, deadline: Instant) -> u64 {
    let prefix = format!("{OBSERVED}\tfrontier-report\t");
    let line = expect_line(process, &prefix, deadline);
    line[prefix.len()..]
        .trim()
        .parse::<u64>()
        .expect("frontier report sequence u64")
}

/// ADR-0422 decision 5 (OBL-0422-4): while the follower's in-place checkpoint
/// is held by `RIFFDB_TEST_CHECKPOINT_HOLD`, a quorum-released write is
/// acknowledged in the follower's journal, replication health reports zero
/// journal lag and positive read lag, causal reads wait on materialization,
/// and follower reads never see the frame until materialization completes.
// req: REP-002, REP-004, REP-006
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn follower_reads_never_see_a_frame_before_it_is_materialized() {
    let deadline = Instant::now() + 3 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(61).await;
    let fifo = voters.fixture.root().join("follower-checkpoint-hold.fifo");
    make_fifo(&fifo);
    let fifo_str = fifo.to_str().unwrap().to_owned();
    let held = held_marker(&fifo);

    // Start cluster cleanly first so node 2 is attached and ready.
    voters.form(&[], deadline).await;
    let reader = {
        let mut primary_client = voters.fixture.client(name(1)).await;
        create_reader_context(&mut primary_client, &voters.admin, 191).await
    };
    let seed_probe: u8 = 0x90;
    released_on(&voters, 1, seed_probe, deadline).await;
    await_org_present(&voters, 2, &reader, seed_probe, deadline).await;

    // Register `organization_view` on primary first and wait for it to replicate
    // to follower node 2 before enabling it on node 2 (`REP-004` Causal/Available).
    let projection_stanza = "\n[[projections]]\nname = \"organization_view\"\nentity = \"Organization\"\nprojected_fields = [\"name\"]\norg_scope_field = \"organization_id\"\n";
    voters.stop(1);
    {
        let cfg_path = voters.fixture.config(name(1));
        let mut cfg = std::fs::read_to_string(&cfg_path).unwrap();
        cfg.push_str(projection_stanza);
        std::fs::write(&cfg_path, cfg).unwrap();
    }
    voters.start(1, &[]);
    expect_line(voters.node(1), "riffdbd-ready-v1\t", deadline);
    let post_proj_probe: u8 = 0x92;
    released_on(&voters, 1, post_proj_probe, deadline).await;
    await_org_present(&voters, 2, &reader, post_proj_probe, deadline).await;

    // Restart follower node 2 with `organization_view` AND
    // RIFFDB_TEST_CHECKPOINT_HOLD armed, and stop node 3 so quorum of 1 requires
    // node 2 to acknowledge every new write.
    voters.stop(3);
    voters.stop(2);
    {
        let cfg_path = voters.fixture.config(name(2));
        let mut cfg = std::fs::read_to_string(&cfg_path).unwrap();
        cfg.push_str(projection_stanza);
        std::fs::write(&cfg_path, cfg).unwrap();
    }
    voters.start(2, &[("RIFFDB_TEST_CHECKPOINT_HOLD", &fifo_str)]);
    expect_line(voters.node(2), &format!("{OBSERVED}\tmember\t2"), deadline);
    expect_line(voters.node(2), "riffdbd-ready-v1\t", deadline);

    // Warm `organization_view` on follower node 2 until Ready BEFORE arming
    // any write past the hold so the columnar view is live and materialized.
    let mut app_follower = voters.fixture.application_client_for(name(2)).await;
    let warm_incarnation = loop {
        assert!(
            Instant::now() < deadline,
            "organization_view never became Ready on follower"
        );
        match app_follower
            .execute_projected_query(
                projected_org_query(seed_probe, FreshnessPolicy::Available),
                &reader.metadata,
            )
            .await
            .expect("warm projected query on follower")
        {
            ProjectedQueryOutcome::Ready {
                rows,
                commit_token: Some(tok),
                ..
            } if !rows.is_empty() => break tok.history_incarnation(),
            ProjectedQueryOutcome::Building { .. }
            | ProjectedQueryOutcome::Lagging { .. }
            | ProjectedQueryOutcome::Ready { .. } => {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            other => panic!("unexpected warm query outcome: {other:?}"),
        }
    };

    // Commit a quorum-released write on primary node 1. Node 2 MUST acknowledge
    // it from its journal while its in-place checkpoint is blocked on `fifo`.
    let probe: u8 = 0x91;
    let released = released_on(&voters, 1, probe, deadline).await;
    let released_seq = released.commit_sequence.expect("released commit sequence");
    assert!(released_seq > 0);

    // The follower's checkpoint worker must have reached the hold point.
    await_file(
        &held,
        Instant::now() + Duration::from_secs(15),
        "follower checkpoint hold marker",
    )
    .await;

    // 1) A follower entity read AND an Available projected query MUST NOT
    //    observe the unmaterialized frame.
    let mut follower_client = voters.fixture.client(name(2)).await;
    assert!(
        !read_org_present(&mut follower_client, &reader, probe).await,
        "follower entity read observed an unmaterialized frame"
    );
    let avail = app_follower
        .execute_projected_query(
            projected_org_query(probe, FreshnessPolicy::Available),
            &reader.metadata,
        )
        .await
        .expect("available projected query on follower");
    match avail {
        ProjectedQueryOutcome::Ready { rows, .. } => {
            assert!(
                rows.is_empty(),
                "follower Available read observed an unmaterialized frame: {rows:?}"
            );
        }
        ProjectedQueryOutcome::Building { .. } | ProjectedQueryOutcome::Lagging { .. } => {}
        other => panic!("unexpected Available query outcome: {other:?}"),
    }

    // 2) Replication statistics MUST report journal lag == 0 and read lag > 0.
    let stats = follower_replication_stats(&voters, 2)
        .await
        .expect("follower replication statistics while held");
    assert_eq!(
        stats.journal_application_lag_sequences,
        Some(0),
        "journal lag must be zero once acknowledged in the journal: {stats:?}"
    );
    assert!(
        stats.application_lag_sequences.is_some_and(|lag| lag > 0),
        "read lag must be positive while materialization is held: {stats:?}"
    );

    // 3) A Causal projected read targeting `released_seq` MUST NOT return Ready
    //    until materialization advances the applied frontier (`REP-004`).
    let token = CommitToken::new_scoped(
        voters.lineage.database_id(),
        warm_incarnation,
        CommitSequence::new(released_seq).unwrap(),
    );
    let causal_while_held = tokio::time::timeout(
        Duration::from_millis(600),
        app_follower.execute_projected_query(
            projected_org_query(
                probe,
                FreshnessPolicy::Causal {
                    token: token.clone(),
                    max_wait: Duration::from_millis(250),
                },
            ),
            &reader.metadata,
        ),
    )
    .await;
    let observed_ready_while_held = matches!(
        &causal_while_held,
        Ok(Ok(ProjectedQueryOutcome::Ready { .. }))
    );
    assert!(
        !observed_ready_while_held,
        "causal read at {released_seq} must not become Ready before materialization: {causal_while_held:?}"
    );

    // 4) Release the checkpoint hold and confirm materialization makes the
    //    frame visible, causal reads succeed, and read lag returns to zero.
    release_fifo(&fifo);
    await_org_present(&voters, 2, &reader, probe, deadline).await;

    loop {
        assert!(
            Instant::now() < deadline,
            "causal read never became Ready after materialization"
        );
        match app_follower
            .execute_projected_query(
                projected_org_query(
                    probe,
                    FreshnessPolicy::Causal {
                        token: token.clone(),
                        max_wait: Duration::from_secs(5),
                    },
                ),
                &reader.metadata,
            )
            .await
            .expect("causal read succeeds after materialization")
        {
            ProjectedQueryOutcome::Ready { rows, .. } => {
                assert_eq!(rows.len(), 1, "expected materialized row after release");
                break;
            }
            ProjectedQueryOutcome::Building { .. } | ProjectedQueryOutcome::Lagging { .. } => {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            other => panic!("unexpected Causal query outcome after materialization: {other:?}"),
        }
    }

    loop {
        assert!(Instant::now() < deadline, "read lag never returned to zero");
        if let Some(after_stats) = follower_replication_stats(&voters, 2).await
            && after_stats.application_lag_sequences == Some(0)
            && after_stats.journal_application_lag_sequences == Some(0)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    voters.stop(2);
    voters.stop(1);
}

/// ADR-0422 decisions 4 and 6 (OBL-0422-3): a follower holding an
/// unmaterialized suffix reports its journal tail while live, and after a
/// crash/restart replays its journal before sending its first report or
/// resuming the stream, so its first report is at or above the journal tail.
// req: REP-002, REP-006
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn follower_reports_and_resumes_from_its_journal_tail_after_restart() {
    let deadline = Instant::now() + 3 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(62).await;
    let fifo = voters.fixture.root().join("restart-tail-hold.fifo");
    make_fifo(&fifo);
    let fifo_str = fifo.to_str().unwrap().to_owned();
    let held = held_marker(&fifo);

    voters.form(&[], deadline).await;
    let reader = {
        let mut primary_client = voters.fixture.client(name(1)).await;
        create_reader_context(&mut primary_client, &voters.admin, 192).await
    };
    let baseline: u8 = 0x80;
    released_on(&voters, 1, baseline, deadline).await;
    await_org_present(&voters, 2, &reader, baseline, deadline).await;

    // Stop node 3 so quorum of 1 requires node 2 to acknowledge.
    voters.stop(3);
    voters.stop(2);
    voters.start(
        2,
        &[
            ("RIFFDB_TEST_CHECKPOINT_HOLD", &fifo_str),
            ("RIFFDB_TEST_OBSERVE_APPLIED", "1"),
        ],
    );
    expect_line(voters.node(2), &format!("{OBSERVED}\tmember\t2"), deadline);

    // Write two quorum-released probes while node 2's checkpoint is blocked.
    let probe_a: u8 = 0x81;
    let probe_b: u8 = 0x82;
    let seq_a = released_on(&voters, 1, probe_a, deadline)
        .await
        .commit_sequence
        .expect("seq_a");
    await_file(
        &held,
        Instant::now() + Duration::from_secs(15),
        "checkpoint hold marker for probe_a",
    )
    .await;
    let seq_b = released_on(&voters, 1, probe_b, deadline)
        .await
        .commit_sequence
        .expect("seq_b");
    assert!(seq_b > seq_a);

    // While live and held: journal lag is 0 (journal tail >= seq_b), read lag > 0,
    // and neither probe is readable in redb yet.
    let mut follower_client = voters.fixture.client(name(2)).await;
    assert!(!read_org_present(&mut follower_client, &reader, probe_a).await);
    assert!(!read_org_present(&mut follower_client, &reader, probe_b).await);
    let held_stats = follower_replication_stats(&voters, 2)
        .await
        .expect("held follower stats");
    assert_eq!(held_stats.journal_application_lag_sequences, Some(0));
    assert!(
        held_stats
            .application_lag_sequences
            .is_some_and(|lag| lag > 0)
    );
    drop(follower_client);

    // Kill node 2 without releasing the checkpoint hold so probes A and B exist
    // ONLY in node 2's `.riffjournal` (never committed to redb).
    voters.kill(2);
    let _ = std::fs::remove_file(&fifo);
    let _ = std::fs::remove_file(&held);

    // Restart node 2 (no hold) with RIFFDB_TEST_OBSERVE_FRONTIER_REPORT=1.
    // Decision 6: recovery MUST replay the journal before sending any report or
    // resuming the stream, so the very first frontier report is >= seq_b.
    voters.start(2, &[("RIFFDB_TEST_OBSERVE_FRONTIER_REPORT", "1")]);
    let first_after_restart = expect_first_frontier_report(voters.node(2), deadline);
    assert!(
        first_after_restart >= seq_b,
        "first reported/resumed frontier after restart ({first_after_restart}) fell below journal tail ({seq_b})"
    );
    await_org_present(&voters, 2, &reader, probe_a, deadline).await;
    await_org_present(&voters, 2, &reader, probe_b, deadline).await;

    // Stream resumes cleanly from seq_b for subsequent writes.
    let probe_c: u8 = 0x83;
    released_on(&voters, 1, probe_c, deadline).await;
    await_org_present(&voters, 2, &reader, probe_c, deadline).await;

    voters.stop(2);
    voters.stop(1);
}

/// ADR-0422 decision 6 (OBL-0422-1): real daemons under quorum, K = 1,
/// production `Group` durability. Kills the follower at all 7 journal and
/// in-place checkpoint steps, verifies two reopens preserve every
/// quorum-released write and never regress the reported frontier, then kills
/// the primary and promotes the follower, confirming the promoted primary
/// holds every released write.
// req: REP-002, REP-005, REP-006
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_quorum_acknowledged_frame_survives_a_follower_kill_at_every_journal_step() {
    let deadline = Instant::now() + 8 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(63).await;
    voters.form(&[], deadline).await;

    let reader = {
        let mut primary_client = voters.fixture.client(name(1)).await;
        create_reader_context(&mut primary_client, &voters.admin, 193).await
    };
    let mut released_probes: Vec<(u8, u64)> = Vec::new();
    let seed_probe: u8 = 0xa0;
    let seed_seq = released_on(&voters, 1, seed_probe, deadline)
        .await
        .commit_sequence
        .expect("seed seq");
    released_probes.push((seed_probe, seed_seq));
    await_org_present(&voters, 2, &reader, seed_probe, deadline).await;

    // Stop node 3 during the 7 follower kill steps so quorum K=1 MUST pass
    // through node 2.
    voters.stop(3);

    enum KillStep {
        FollowerJournal(&'static str),
        InPlaceAnchor(&'static str),
    }

    let steps = [
        KillStep::FollowerJournal("after_checks_before_append"),
        KillStep::FollowerJournal("mid_append_torn"),
        KillStep::FollowerJournal("after_sync_before_ack"),
        KillStep::FollowerJournal("after_ack_sent"),
        KillStep::InPlaceAnchor("abort_before_commit:scheduled"),
        KillStep::InPlaceAnchor("abort_before_header:scheduled"),
        KillStep::InPlaceAnchor("abort_torn_header:scheduled"),
    ];

    let mut highest_acknowledged_seq = seed_seq;
    for (idx, step) in steps.iter().enumerate() {
        let probe = 0xa1 + u8::try_from(idx).unwrap();
        let arm_file = voters.fixture.root().join(format!("kill-arm-{idx}"));
        let marker_file = voters.fixture.root().join(format!("kill-marker-{idx}"));
        let _ = std::fs::remove_file(&arm_file);
        let _ = std::fs::remove_file(&marker_file);
        let arm_str = arm_file.to_str().unwrap().to_owned();
        let marker_str = marker_file.to_str().unwrap().to_owned();

        voters.stop(2);
        match step {
            KillStep::FollowerJournal(fp) => {
                voters.start(
                    2,
                    &[
                        ("RIFFDB_TEST_FOLLOWER_JOURNAL_FAILPOINT", fp),
                        ("RIFFDB_TEST_FOLLOWER_KILL_ARM", &arm_str),
                        ("RIFFDB_TEST_FOLLOWER_KILL_MARKER", &marker_str),
                    ],
                );
            }
            KillStep::InPlaceAnchor(fp) => {
                voters.start(
                    2,
                    &[
                        ("RIFFDB_TEST_IN_PLACE_ANCHOR_FAILPOINT", fp),
                        ("RIFFDB_TEST_KILL_MARKER", &marker_str),
                    ],
                );
            }
        }
        expect_line(voters.node(2), &format!("{OBSERVED}\tmember\t2"), deadline);
        expect_line(voters.node(2), "riffdbd-ready-v1\t", deadline);

        if matches!(step, KillStep::FollowerJournal(_)) {
            std::fs::write(&arm_file, b"1").unwrap();
        }

        // Issue the write on primary node 1. For steps before ack (steps 1-3),
        // node 2 dies before acknowledging so the primary answers OutcomeUnknown
        // (never falsely releasing a frame past a torn point!). For steps 4-7,
        // node 2 acknowledges before dying, so the primary may release the write.
        let maybe_seq = attempt_probe_admitted(&voters, 1, probe, deadline).await;
        if let KillStep::FollowerJournal(
            "after_checks_before_append" | "mid_append_torn" | "after_sync_before_ack",
        ) = step
        {
            assert!(
                maybe_seq.is_none(),
                "primary must not release write before follower acknowledgement at step {idx}"
            );
        }
        if let Some(seq) = maybe_seq {
            released_probes.push((probe, seq));
            highest_acknowledged_seq = highest_acknowledged_seq.max(seq);
        }

        // Confirm the follower actually hit the armed kill hook and exited.
        await_file(
            &marker_file,
            Instant::now() + Duration::from_secs(20),
            &format!("kill marker for step {idx}"),
        )
        .await;
        let mut crashed = voters.nodes[1].take().expect("node 2 process");
        let _ = crashed.wait_for_exit(GROUP_TIMEOUT);
        let _ = std::fs::remove_file(&arm_file);
        let _ = std::fs::remove_file(&marker_file);

        // Two clean reopens after the crash: verify the first reported frontier
        // after EACH reopen is at or above every point acknowledged before the
        // kill, and every quorum-released write is present.
        for reopen in 0..2 {
            voters.start(2, &[("RIFFDB_TEST_OBSERVE_FRONTIER_REPORT", "1")]);
            let first_obs = expect_first_frontier_report(voters.node(2), deadline);
            assert!(
                first_obs >= highest_acknowledged_seq,
                "step {idx} reopen {reopen}: first frontier ({first_obs}) regressed below acknowledged ({highest_acknowledged_seq})"
            );
            for &(p, _) in &released_probes {
                await_org_present(&voters, 2, &reader, p, deadline).await;
            }
            if reopen == 0 {
                voters.stop(2);
            }
        }

        if maybe_seq.is_none() {
            let confirmed = released_on(&voters, 1, probe, deadline)
                .await
                .commit_sequence
                .expect("confirmed probe seq");
            released_probes.push((probe, confirmed));
            highest_acknowledged_seq = highest_acknowledged_seq.max(confirmed);
            await_org_present(&voters, 2, &reader, probe, deadline).await;
        }
    }

    // Kill primary node 1 BEFORE starting node 3 (which is still at seed_probe)
    // so the crash-recovered node 2 is strictly ahead of node 3 and
    // deterministically wins ADR-0408 designation, then verify it holds every
    // quorum-released write.
    voters.kill(1);
    voters.start(3, &[]);
    expect_line(voters.node(3), &format!("{OBSERVED}\tmember\t3"), deadline);

    let (designee, _) = await_designee(&voters, None, deadline);
    assert_eq!(
        designee, 2,
        "crash-recovered node 2 must win Fork designation over lagging node 3"
    );
    let _ = await_serving_primary(&voters, 2, deadline).await;

    for &(p, _) in &released_probes {
        let retry = released_on(&voters, 2, p, deadline).await;
        assert!(
            retry.replayed,
            "promoted primary 2 lost quorum-released write {p:#04x}"
        );
        await_org_present(&voters, 2, &reader, p, deadline).await;
    }

    voters.stop(3);
    voters.stop(2);
}

/// ADR-0422 decision 7 (OBL-0422-2): a designee whose follower checkpoint is
/// stalled with an unmaterialized suffix replays its whole journal tail before
/// serving its first read or admitting its first write. Verified for `Fork`,
/// `Continue` (switchover), and `Fork` with the designee killed mid-replay.
// req: REP-002, REP-005
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_designee_with_an_unmaterialized_suffix_replays_it_before_it_serves() {
    // --- Arm 1: Fork promotion with unmaterialized suffix ---
    {
        let deadline = Instant::now() + 4 * GROUP_TIMEOUT;
        let mut voters = Voters::prepare(64).await;
        let fifo = voters.fixture.root().join("fork-promote-hold.fifo");
        make_fifo(&fifo);
        let fifo_str = fifo.to_str().unwrap().to_owned();
        let held = held_marker(&fifo);

        voters.form(&[], deadline).await;
        let reader = {
            let mut primary_client = voters.fixture.client(name(1)).await;
            create_reader_context(&mut primary_client, &voters.admin, 194).await
        };
        let seed_probe: u8 = 0xb0;
        released_on(&voters, 1, seed_probe, deadline).await;
        await_org_present(&voters, 2, &reader, seed_probe, deadline).await;
        await_org_present(&voters, 3, &reader, seed_probe, deadline).await;

        voters.stop(3);
        voters.stop(2);
        voters.start(2, &[("RIFFDB_TEST_CHECKPOINT_HOLD", &fifo_str)]);
        expect_line(voters.node(2), &format!("{OBSERVED}\tmember\t2"), deadline);

        let suffix_probes = [0xb1_u8, 0xb2, 0xb3, 0xb4];
        let mut suffix_seqs = Vec::new();
        for (i, &probe) in suffix_probes.iter().enumerate() {
            let seq = released_on(&voters, 1, probe, deadline)
                .await
                .commit_sequence
                .expect("fork suffix seq");
            suffix_seqs.push(seq);
            if i == 0 {
                await_file(
                    &held,
                    Instant::now() + Duration::from_secs(15),
                    "fork suffix hold marker",
                )
                .await;
            }
        }
        {
            let mut f2 = voters.fixture.client(name(2)).await;
            assert!(!read_org_present(&mut f2, &reader, suffix_probes[3]).await);
        }

        // Kill primary node 1 while `fifo` is STILL HELD, then start node 3
        // (still at `seed_probe`). Node 2 wins Fork designation from its
        // unmaterialized journal tail while its checkpoint is still held, and
        // enters promotion drain (`promotion-submitted\t2`) before we release `fifo`.
        voters.kill(1);
        voters.start(3, &[]);
        expect_line(voters.node(3), &format!("{OBSERVED}\tmember\t3"), deadline);

        expect_line(
            voters.node(2),
            &format!("{OBSERVED}\tpromotion-submitted\t2"),
            deadline,
        );
        release_fifo(&fifo);
        let designee = await_designee_among(&voters, &[2, 3], deadline);
        assert_eq!(designee, 2, "node 2 must win Fork designation");
        let _ = await_serving_primary(&voters, 2, deadline).await;

        let mut promoted_client = voters.fixture.client(name(2)).await;
        for &probe in &suffix_probes {
            assert!(
                read_org_present(&mut promoted_client, &reader, probe).await,
                "Fork designee served before materializing suffix probe {probe:#04x}"
            );
        }
        let after_seq = released_on(&voters, 2, 0xb5, deadline)
            .await
            .commit_sequence
            .expect("post-fork write seq");
        assert!(after_seq > *suffix_seqs.last().unwrap());

        voters.stop(3);
        voters.stop(2);
    }

    // --- Arm 2: Continue (planned switchover) with unmaterialized suffix ---
    {
        let deadline = Instant::now() + 4 * GROUP_TIMEOUT;
        let mut voters = Voters::prepare(65).await;
        let fifo = voters.fixture.root().join("continue-promote-hold.fifo");
        make_fifo(&fifo);
        let fifo_str = fifo.to_str().unwrap().to_owned();
        let held = held_marker(&fifo);

        voters.form(&[], deadline).await;
        let reader = {
            let mut primary_client = voters.fixture.client(name(1)).await;
            create_reader_context(&mut primary_client, &voters.admin, 195).await
        };
        let seed_probe: u8 = 0xc0;
        released_on(&voters, 1, seed_probe, deadline).await;
        await_org_present(&voters, 2, &reader, seed_probe, deadline).await;

        voters.stop(2);
        voters.start(2, &[("RIFFDB_TEST_CHECKPOINT_HOLD", &fifo_str)]);
        expect_line(voters.node(2), &format!("{OBSERVED}\tmember\t2"), deadline);

        let suffix_probes = [0xc1_u8, 0xc2, 0xc3];
        let mut suffix_seqs = Vec::new();
        for (i, &probe) in suffix_probes.iter().enumerate() {
            let seq = released_on(&voters, 1, probe, deadline)
                .await
                .commit_sequence
                .expect("continue suffix seq");
            suffix_seqs.push(seq);
            if i == 0 {
                await_file(
                    &held,
                    Instant::now() + Duration::from_secs(15),
                    "continue suffix hold marker",
                )
                .await;
            }
        }
        loop {
            assert!(Instant::now() < deadline, "node 2 journal never caught up");
            if let Some(stats) = follower_replication_stats(&voters, 2).await
                && stats.journal_application_lag_sequences == Some(0)
                && stats.application_lag_sequences.is_some_and(|lag| lag > 0)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // Keep `fifo` HELD while planned switchover designates node 2 from its
        // journal tail; only release `fifo` once node 2 enters promotion drain
        // (`promotion-submitted\t2`, deterministic barrier, no sleep) so
        // Continue promotion itself materializes the unmaterialized suffix
        // before serving. Retry transient `TargetBehind`/lease-miss answers so
        // `expect_line` never stalls waiting for a switchover that already ended.
        let mut sw_client = voters.fixture.client(name(1)).await;
        let sw_admin = voters.admin.clone();
        let sw_deadline = deadline;
        let switchover_task = tokio::spawn(async move {
            loop {
                assert!(
                    Instant::now() < sw_deadline,
                    "Continue switchover to node 2 timed out"
                );
                let resp = sw_client
                    .change_cluster(
                        v1::ChangeClusterRequest {
                            request_id: fresh_request_id(),
                            change: Some(v1::change_cluster_request::Change::SwitchoverTo(2)),
                        },
                        &sw_admin,
                    )
                    .await;
                match resp {
                    Ok(v1::ChangeClusterResponse {
                        result: Some(v1::change_cluster_response::Result::Changed(status)),
                    }) if status.designated_node_id == 2 => return status,
                    Ok(v1::ChangeClusterResponse {
                        result: Some(v1::change_cluster_response::Result::Changed(_)),
                    }) => {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    Ok(v1::ChangeClusterResponse {
                        result: Some(v1::change_cluster_response::Result::Refused(code)),
                    }) if code == v1::ClusterRefusal::TargetBehind as i32
                        || code == v1::ClusterRefusal::InProgress as i32
                        || code == v1::ClusterRefusal::NotLeader as i32 =>
                    {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    Err(err)
                        if matches!(
                            err.public_error().map(|p| p.kind()),
                            Some(
                                riffdb_errors::PublicErrorKind::StorageUnavailable
                                    | riffdb_errors::PublicErrorKind::OutcomeUnknown
                            )
                        ) =>
                    {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    other => panic!("expected completed switchover, got {other:?}"),
                }
            }
        });
        expect_line(
            voters.node(2),
            &format!("{OBSERVED}\tpromotion-submitted\t2"),
            deadline,
        );
        release_fifo(&fifo);
        let status = switchover_task.await.expect("switchover task");
        assert_eq!(status.designated_node_id, 2);

        let _ = await_serving_primary(&voters, 2, deadline).await;
        let mut promoted_client = voters.fixture.client(name(2)).await;
        for &probe in &suffix_probes {
            assert!(
                read_org_present(&mut promoted_client, &reader, probe).await,
                "Continue designee served before materializing suffix probe {probe:#04x}"
            );
        }
        let after_seq = released_on(&voters, 2, 0xc4, deadline)
            .await
            .commit_sequence
            .expect("post-continue write seq");
        assert!(after_seq > *suffix_seqs.last().unwrap());

        voters.stop(3);
        voters.stop(2);
        voters.stop(1);
    }

    // --- Arm 3: Designee killed mid-replay during Fork promotion ---
    {
        let deadline = Instant::now() + 5 * GROUP_TIMEOUT;
        let mut voters = Voters::prepare(66).await;
        let fifo = voters.fixture.root().join("midreplay-hold.fifo");
        make_fifo(&fifo);
        let fifo_str = fifo.to_str().unwrap().to_owned();
        let held = held_marker(&fifo);
        let kill_marker = voters.fixture.root().join("midreplay-kill.marker");
        let _ = std::fs::remove_file(&kill_marker);
        let kill_marker_str = kill_marker.to_str().unwrap().to_owned();

        voters.form(&[], deadline).await;
        let reader = {
            let mut primary_client = voters.fixture.client(name(1)).await;
            create_reader_context(&mut primary_client, &voters.admin, 196).await
        };
        let seed_probe: u8 = 0xd0;
        released_on(&voters, 1, seed_probe, deadline).await;
        await_org_present(&voters, 2, &reader, seed_probe, deadline).await;

        voters.stop(3);
        voters.stop(2);
        voters.start(
            2,
            &[
                ("RIFFDB_TEST_CHECKPOINT_HOLD", &fifo_str),
                ("RIFFDB_TEST_FOLLOWER_REPLAY_ABORT", "1"),
                ("RIFFDB_TEST_FOLLOWER_KILL_MARKER", &kill_marker_str),
            ],
        );
        expect_line(voters.node(2), &format!("{OBSERVED}\tmember\t2"), deadline);

        let suffix_probes = [0xd1_u8, 0xd2, 0xd3];
        let mut suffix_seqs = Vec::new();
        for (i, &probe) in suffix_probes.iter().enumerate() {
            let seq = released_on(&voters, 1, probe, deadline)
                .await
                .commit_sequence
                .expect("midreplay suffix seq");
            suffix_seqs.push(seq);
            if i == 0 {
                await_file(
                    &held,
                    Instant::now() + Duration::from_secs(15),
                    "midreplay hold marker",
                )
                .await;
            }
        }

        // Kill primary node 1 and kill node 2 while `fifo` is STILL held so
        // frames 1..3 remain unmaterialized on disk in node 2's `.riffjournal`.
        voters.start(3, &[]);
        expect_line(voters.node(3), &format!("{OBSERVED}\tmember\t3"), deadline);
        voters.kill(1);
        voters.kill(2);
        let _ = std::fs::remove_file(&fifo);
        let _ = std::fs::remove_file(&held);

        // Restart node 2 with `RIFFDB_TEST_FOLLOWER_REPLAY_ABORT=1` (no hold):
        // boot recovery / promotion replay opens the journal with frames 1..3
        // unmaterialized and aborts mid-replay before committing.
        voters.start(
            2,
            &[
                ("RIFFDB_TEST_FOLLOWER_REPLAY_ABORT", "1"),
                ("RIFFDB_TEST_FOLLOWER_KILL_MARKER", &kill_marker_str),
            ],
        );

        await_file(
            &kill_marker,
            Instant::now() + Duration::from_secs(30),
            "mid-replay abort marker",
        )
        .await;
        assert_eq!(std::fs::read_to_string(&kill_marker).unwrap(), "mid_replay");
        let mut crashed = voters.nodes[1].take().expect("node 2 process");
        let _ = crashed.wait_for_exit(GROUP_TIMEOUT);

        // Restart node 2 WITHOUT the abort hook: boot promotion recovery MUST
        // run Decision 6 journal replay first, finish promotion, and serve all
        // suffix writes before admitting new writes.
        voters.start(2, &[]);
        let _ = await_serving_primary(&voters, 2, deadline).await;

        let mut promoted_client = voters.fixture.client(name(2)).await;
        for &probe in &suffix_probes {
            assert!(
                read_org_present(&mut promoted_client, &reader, probe).await,
                "boot-recovered designee served before materializing suffix probe {probe:#04x}"
            );
        }
        let after_seq = released_on(&voters, 2, 0xd4, deadline)
            .await
            .commit_sequence
            .expect("post-midreplay write seq");
        assert!(after_seq > *suffix_seqs.last().unwrap());

        voters.stop(3);
        voters.stop(2);
    }
}

/// ADR-0422 decision 8 (OBL-0422-5): exercises the vote gate and a `Fork`
/// crossing on a follower holding an unmaterialized journal suffix; confirms
/// crossing permission is decided against the journal tail and that crossing
/// reanchors the journal in a fresh synced extent so no frame past the anchor
/// survives to replay.
// req: REP-002, REP-005, REP-006
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fork_crossing_discards_the_journal_suffix_past_its_anchor() {
    let deadline = Instant::now() + 5 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(67).await;
    let fifo2 = voters.fixture.root().join("crossing-suffix-hold-2.fifo");
    let fifo3 = voters.fixture.root().join("crossing-suffix-hold-3.fifo");
    make_fifo(&fifo2);
    make_fifo(&fifo3);
    let fifo2_str = fifo2.to_str().unwrap().to_owned();
    let fifo3_str = fifo3.to_str().unwrap().to_owned();
    let held2 = held_marker(&fifo2);
    let held3 = held_marker(&fifo3);
    let crossing_hold = voters.fixture.root().join("crossing-gate.hold");
    std::fs::write(&crossing_hold, b"").unwrap();
    let crossing_hold_str = crossing_hold.to_str().unwrap().to_owned();

    voters.form(&[], deadline).await;
    let reader = {
        let mut primary_client = voters.fixture.client(name(1)).await;
        create_reader_context(&mut primary_client, &voters.admin, 197).await
    };
    let seed_probe: u8 = 0xe0;
    released_on(&voters, 1, seed_probe, deadline).await;
    await_org_present(&voters, 2, &reader, seed_probe, deadline).await;
    await_org_present(&voters, 3, &reader, seed_probe, deadline).await;

    // Restart BOTH followers with checkpoint hold AND crossing hold so
    // whichever survivor becomes the non-designee holds an unmaterialized
    // journal suffix when the vote gate and Fork crossing execute.
    voters.stop(2);
    voters.stop(3);
    voters.start(
        2,
        &[
            ("RIFFDB_TEST_CHECKPOINT_HOLD", &fifo2_str),
            ("RIFFDB_TEST_CROSSING_HOLD", &crossing_hold_str),
        ],
    );
    voters.start(
        3,
        &[
            ("RIFFDB_TEST_CHECKPOINT_HOLD", &fifo3_str),
            ("RIFFDB_TEST_CROSSING_HOLD", &crossing_hold_str),
        ],
    );
    expect_line(voters.node(2), &format!("{OBSERVED}\tmember\t2"), deadline);
    expect_line(voters.node(3), &format!("{OBSERVED}\tmember\t3"), deadline);

    let probe_1: u8 = 0xe1;
    let probe_2: u8 = 0xe2;
    let seq_1 = released_on(&voters, 1, probe_1, deadline)
        .await
        .commit_sequence
        .expect("seq_1");
    await_file(
        &held2,
        Instant::now() + Duration::from_secs(15),
        "node 2 checkpoint hold marker",
    )
    .await;
    await_file(
        &held3,
        Instant::now() + Duration::from_secs(15),
        "node 3 checkpoint hold marker",
    )
    .await;
    let seq_2 = released_on(&voters, 1, probe_2, deadline)
        .await
        .commit_sequence
        .expect("seq_2");
    assert!(seq_2 > seq_1);

    // Wait until BOTH followers hold `seq_2` in their journal tail while
    // read lag remains > 0 (unmaterialized suffix).
    for id in [2_u64, 3] {
        loop {
            assert!(
                Instant::now() < deadline,
                "node {id} journal never reached seq_2"
            );
            if let Some(stats) = follower_replication_stats(&voters, id).await
                && stats.journal_application_lag_sequences == Some(0)
                && stats.application_lag_sequences.is_some_and(|lag| lag > 0)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    // Kill primary node 1 once both followers sit at the primary tail.
    super::fences::followers_hold_primary_tail(&voters, deadline).await;
    voters.kill(1);
    // Keep BOTH checkpoint holds raised through voting AND until the winner
    // enters promotion (`promotion-submitted\t<id>`) so the vote gate and
    // ADR-0408 ranking run against unmaterialized journal tails.
    expect_line(voters.node(2), &format!("{OBSERVED}\tvoted\t"), deadline);
    expect_line(voters.node(3), &format!("{OBSERVED}\tvoted\t"), deadline);

    let designee = await_promotion_submitted_among(&voters, &[2, 3], deadline);
    let other = 5 - designee;
    // Release ONLY the designee's checkpoint hold so it promotes into
    // `incarnation + 1`, while `other`'s checkpoint hold stays RAISED until
    // `other` reaches `crossing-held` with its unmaterialized suffix intact.
    if designee == 2 {
        release_fifo(&fifo2);
    } else {
        release_fifo(&fifo3);
    }
    let _ = await_designee_among(&voters, &[designee], deadline);

    expect_line(
        voters.node(other),
        &format!("{OBSERVED}\tcrossing-held"),
        deadline,
    );
    let _ = std::fs::remove_file(&crossing_hold);
    if other == 2 {
        release_fifo(&fifo2);
    } else {
        release_fifo(&fifo3);
    }

    let probe_new_inc: u8 = 0xe3;
    let new_inc_seq = released_on(&voters, designee, probe_new_inc, deadline)
        .await
        .commit_sequence
        .expect("new incarnation write seq");
    assert!(new_inc_seq > seq_2);
    await_org_present(&voters, other, &reader, probe_1, deadline).await;
    await_org_present(&voters, other, &reader, probe_2, deadline).await;
    await_org_present(&voters, other, &reader, probe_new_inc, deadline).await;

    // Restart the crossed follower cleanly while the designee is STILL running
    // as primary, and confirm its reanchored journal replays cleanly on the new
    // incarnation with zero leftover frames from the old incarnation.
    voters.stop(other);
    let other_db = voters.fixture.database(name(other));
    let other_journal = {
        let mut p = other_db.as_os_str().to_owned();
        p.push(".riffjournal");
        PathBuf::from(p)
    };
    let other_checkpoint = {
        let mut p = other_db.as_os_str().to_owned();
        p.push(".riffjournal.checkpoint");
        PathBuf::from(p)
    };
    assert!(
        other_journal.exists(),
        "crossed Standard follower must keep its reanchored .riffjournal"
    );
    assert!(
        !other_checkpoint.exists(),
        "crossed follower must have retired any pre-crossing .checkpoint extent"
    );
    let other_history = {
        let store = super::oracle::follower(&other_db);
        let tail = store
            .journal_tail_history()
            .expect("crossed follower journal tail");
        let materialized = store
            .materialized_history()
            .expect("crossed follower materialized history");
        assert_eq!(
            tail, materialized,
            "crossed follower's reanchored journal must hold zero unmaterialized old frames"
        );
        tail
    };
    assert!(
        other_history.lineage().history_incarnation() > voters.lineage.history_incarnation(),
        "follower {other} must have crossed into the forked incarnation"
    );
    voters.start(other, &[]);
    expect_line(
        voters.node(other),
        &format!("{OBSERVED}\tmember\t{other}"),
        deadline,
    );
    let probe_after_restart: u8 = 0xe4;
    released_on(&voters, designee, probe_after_restart, deadline).await;
    await_org_present(&voters, other, &reader, probe_after_restart, deadline).await;

    voters.stop(other);
    voters.stop(designee);

    // --- Part 2: Decision 8 crossing refusal decided against journal tail ---
    // Build a pre-crossing follower on the old incarnation whose materialized
    // redb sits EXACTLY at the Fork anchor's predecessor tail (`seq_a`) while
    // its unmaterialized `.riffjournal` holds an acknowledged frame past it
    // (`seq_b`). Crossing MUST fail closed against the journal tail rather than
    // silently discarding `seq_b`.
    {
        let deadline = Instant::now() + 5 * GROUP_TIMEOUT;
        let mut voters2 = Voters::prepare(68).await;
        voters2.form(&[], deadline).await;
        let reader2 = {
            let mut primary_client = voters2.fixture.client(name(1)).await;
            create_reader_context(&mut primary_client, &voters2.admin, 198).await
        };
        let probe_a: u8 = 0xe5;
        let seq_a = released_on(&voters2, 1, probe_a, deadline)
            .await
            .commit_sequence
            .expect("seq_a");
        await_org_present(&voters2, 2, &reader2, probe_a, deadline).await;
        await_org_present(&voters2, 3, &reader2, probe_a, deadline).await;

        // Cleanly stop nodes 2 and 3 at `seq_a` and snapshot node 2's closed
        // data directory so we can later promote nodes 2+3 at `seq_a`.
        voters2.stop(3);
        voters2.stop(2);
        let node2_db = voters2.fixture.database(name(2));
        let node2_dir = node2_db.parent().expect("node 2 data dir").to_path_buf();
        let node2_at_seq_a_dir = voters2.fixture.root().join("node2-at-seq-a");
        copy_dir_files(&node2_dir, &node2_at_seq_a_dir);

        // Restart node 2 with checkpoint hold so its redb stays at `seq_a`
        // while `probe_b` (`seq_b`) is quorum-acknowledged into `.riffjournal`.
        let fifo_ahead = voters2.fixture.root().join("ahead-suffix-hold.fifo");
        make_fifo(&fifo_ahead);
        let fifo_ahead_str = fifo_ahead.to_str().unwrap().to_owned();
        let held_ahead = held_marker(&fifo_ahead);
        voters2.start(2, &[("RIFFDB_TEST_CHECKPOINT_HOLD", &fifo_ahead_str)]);
        expect_line(voters2.node(2), &format!("{OBSERVED}\tmember\t2"), deadline);

        let probe_b: u8 = 0xe6;
        let seq_b = released_on(&voters2, 1, probe_b, deadline)
            .await
            .commit_sequence
            .expect("seq_b");
        assert!(seq_b > seq_a);
        await_file(
            &held_ahead,
            Instant::now() + Duration::from_secs(15),
            "ahead suffix hold marker",
        )
        .await;

        // Kill node 2 while its checkpoint is still held (so redb == `seq_a`
        // and unmaterialized `.riffjournal` == `seq_b`), kill node 1, and
        // snapshot node 2's pre-crossing directory (`ahead_follower_dir`).
        voters2.kill(2);
        voters2.kill(1);
        let _ = std::fs::remove_file(&fifo_ahead);
        let _ = std::fs::remove_file(&held_ahead);

        let ahead_follower_dir = voters2.fixture.root().join("ahead-follower-at-seq-b");
        copy_dir_files(&node2_dir, &ahead_follower_dir);
        let ahead_follower_db =
            ahead_follower_dir.join(node2_db.file_name().expect("node 2 db filename"));

        // Restore node 2's data directory to `seq_a`, start nodes 2 and 3 (both
        // at `seq_a`), and let them elect a designee with a real `Fork` anchor
        // whose predecessor tail is EXACTLY `(old_incarnation, seq_a)`.
        for entry in std::fs::read_dir(&node2_dir).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_file() {
                let _ = std::fs::remove_file(entry.path());
            }
        }
        copy_dir_files(&node2_at_seq_a_dir, &node2_dir);
        voters2.start(2, &[]);
        voters2.start(3, &[]);
        let fork_designee = await_designee_among(&voters2, &[2, 3], deadline);
        let _ = await_serving_primary(&voters2, fork_designee, deadline).await;
        voters2.stop(3);
        voters2.stop(2);

        let node2_at_seq_a_db =
            node2_at_seq_a_dir.join(node2_db.file_name().expect("node 2 db filename"));
        let predecessor_tail = super::oracle::follower(&node2_at_seq_a_db)
            .journal_tail_history()
            .expect("node 2 history at seq_a")
            .tail();
        let fork_designee_db = voters2.fixture.database(name(fork_designee));
        let fork_anchor_at_seq_a = {
            let ports = super::support::open_primary(&fork_designee_db);
            let snap = ports.published_changelog_snapshot_v3().unwrap();
            let anchor_receipt = snap.fork_answer_v3(
                snap.fork_predecessor_v3()
                    .unwrap()
                    .expect("fork predecessor lineage"),
                predecessor_tail,
            );
            match anchor_receipt {
                Ok((_, riffdb_storage_api::ForkOpenAnswerV3::Anchor(receipt))) => {
                    receipt.encode().unwrap()
                }
                _ => panic!("expected Fork anchor at seq_a"),
            }
        };

        // Attempt to cross `ahead_follower_db` (old incarnation, redb == seq_a,
        // unmaterialized `.riffjournal` == seq_b) across `fork_anchor_at_seq_a`.
        // Decision 8 MUST refuse it because its journal tail is past `seq_a`.
        let ahead_backups = voters2.fixture.root().join("ahead-follower-backups");
        let _ = std::fs::create_dir_all(&ahead_backups);
        {
            let mut maint =
                riffdb_storage_redb::RedbMaintenanceStorage::open_for_promotion_recovery(
                    &ahead_follower_db,
                    &ahead_backups,
                )
                .expect("open maintenance storage on pre-crossing ahead follower");
            let refused = maint.advance_attached_follower_across_fork_anchor(&fork_anchor_at_seq_a);
            assert!(
                refused.is_err(),
                "crossing an old-incarnation follower whose unmaterialized journal tail ({seq_b}) is past the Fork anchor ({seq_a}) must fail closed"
            );
        }
        let preserved = super::oracle::follower(&ahead_follower_db)
            .journal_tail_history()
            .expect("ahead follower history after refused crossing");
        assert_eq!(
            preserved.lineage().history_incarnation(),
            voters2.lineage.history_incarnation(),
            "refused crossing must leave follower on its original incarnation"
        );
        assert_eq!(
            preserved.tail().frontier().application(),
            Some(CommitSequence::new(seq_b).unwrap()),
            "refused crossing must preserve the acknowledged frame past the anchor"
        );
    }
}

fn await_promotion_submitted_among(voters: &Voters, ids: &[u64], deadline: Instant) -> u64 {
    let prefix = format!("{OBSERVED}\tpromotion-submitted\t");
    loop {
        assert!(
            Instant::now() < deadline,
            "none of {ids:?} submitted promotion"
        );
        for &id in ids {
            let Some(process) = voters.nodes[usize::try_from(id - 1).unwrap()].as_ref() else {
                continue;
            };
            match seen(process, Duration::from_millis(100)) {
                Seen::Line(line) => {
                    assert!(
                        !line.starts_with("riffdbd-test-failure-v1")
                            && !line.ends_with("\tfailed")
                            && !line.ends_with("\tform-failed"),
                        "node {id}: {line}"
                    );
                    if let Some(rest) = line.strip_prefix(&prefix)
                        && let Ok(designated_id) = rest.trim().parse::<u64>()
                    {
                        return designated_id;
                    }
                }
                Seen::Exited => panic!("node {id} exited"),
                Seen::Quiet => {}
            }
        }
    }
}

fn copy_dir_files(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).expect("create copy dir");
    for entry in std::fs::read_dir(src).expect("read src dir") {
        let entry = entry.expect("dir entry");
        if entry.file_type().expect("file type").is_file() {
            std::fs::copy(entry.path(), dst.join(entry.file_name())).expect("copy file");
        }
    }
}
