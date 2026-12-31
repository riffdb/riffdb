//! Event-sourced aggregate projections served by an attached follower.
//!
//! A follower computes its own projection rows from the commits it holds and
//! derives the projection's control from the active catalog and its own
//! applied frontier (ADR-0248). REP-004 requires it to serve projected reads
//! with that applied frontier in the local-frontier role. Each comparison
//! here waits only for the follower's applied frontier, published through
//! `Stats`, and then requires the projection to answer at exactly that
//! frontier with no further wait, with the same rows the primary serves at
//! the same sequence.
// req: REP-004
use super::support::*;
use riffdb_client_rust::{BearerCredential, CallMetadata, RiffDbClient, generate_request_id, v1};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

const LINEAGE: &str = "FollowerRowTotals";

const CONTRACT: &str = r#"
contract FollowerRowTotals version 1 {
  entity Row {
    key (id: u64)
    field value: i64
    delete_policy no_inbound
  }

  event RowSaved {
    partition_by (id)
    id: u64
    value: i64
  }

  aggregate Rows {
    root Row
    partition_by id
    conflict_key (id)
  }

  command SaveRow {
    input idempotency_key: string<128>
    input id: u64
    input value: i64

    idempotency_key idempotency_key
    create Row(id) as row
      else RowAlreadyExists { id: id }

    set row.value = value
    emit RowSaved { id: id, value: value }
    return RowSavedOutcome { id: id }
  }

  command UpdateRow {
    input idempotency_key: string<128>
    input id: u64
    input value: i64

    idempotency_key idempotency_key
    mutate Row(id) as row
      else RowMissing { id: id }

    overwrite row.value = value
    emit RowSaved { id: id, value: value }
    return RowUpdatedOutcome { id: id }
  }

  projection RowTotals {
    source event RowSaved
    key (id)
    measure total = sum(value)
    measure saves = count()
    frontier transactionally_ordered
  }
}
"#;

/// Smaller than the number of groups, so every read crosses page boundaries
/// and the follower's continuation fence is exercised.
const PAGE: u32 = 2;
/// The primary's projection worker trails its commits; its reads wait on the
/// projection frontier server-side within this bound. Follower reads wait for
/// nothing beyond the applied frontier.
const PRIMARY_WAIT: Duration = Duration::from_secs(30);

fn fresh_request_id() -> Vec<u8> {
    generate_request_id().unwrap().into_bytes().to_vec()
}

struct Projection {
    id: u32,
    total: u32,
    saves: u32,
}

fn projection() -> Projection {
    let bundle = riffdb_contract_compiler::compile_contract_source(CONTRACT).unwrap();
    let plan = &bundle.projections()[0];
    let field = |name: &str| {
        plan.measures()
            .iter()
            .map(|measure| measure.field())
            .find(|field| field.name() == name)
            .unwrap()
            .id()
            .get()
    };
    Projection {
        id: plan.projection_id().get(),
        total: field("total"),
        saves: field("saves"),
    }
}

async fn deploy_and_authorize(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    projection: &Projection,
) -> CallMetadata {
    let deployed = client
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: fresh_request_id(),
                source: CONTRACT.into(),
                ..Default::default()
            },
            admin,
        )
        .await
        .unwrap();
    assert!(
        matches!(
            deployed.result,
            Some(v1::deploy_contract_response::Result::Activated(_))
        ),
        "{deployed:?}"
    );
    let bundle = riffdb_contract_compiler::compile_contract_source(CONTRACT).unwrap();
    use v1::capability_permission::Permission;
    let scoped = |stable_id| v1::LineageScopedStableId {
        contract_lineage: LINEAGE.into(),
        stable_id,
    };
    let mut permissions = bundle
        .commands()
        .iter()
        .map(|command| Permission::InvokeCommand(scoped(command.command_id().get())))
        .collect::<Vec<_>>();
    permissions.push(Permission::QueryProjection(scoped(projection.id)));
    permissions.push(Permission::ReadProjectionStatus(scoped(projection.id)));
    let response = client
        .create_capability(
            v1::CreateCapabilityRequest {
                rotates_capability_id: None,
                request_id: fresh_request_id(),
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: capability_id(81).as_bytes().to_vec(),
                principal_id: "projection-reader".into(),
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
                    permissions: permissions
                        .into_iter()
                        .map(|permission| v1::CapabilityPermission {
                            permission: Some(permission),
                        })
                        .collect(),
                    max_scan_rows: 100,
                    ..Default::default()
                }),
            },
            admin,
        )
        .await
        .unwrap();
    let Some(v1::create_capability_response::Result::Normal(normal)) = response.result else {
        panic!("normal capability required")
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = normal.result else {
        panic!("new capability required")
    };
    CallMetadata::authenticated(BearerCredential::new(&created.token).unwrap())
}

fn field(name: &str, kind: v1::value::Kind) -> v1::ValueField {
    v1::ValueField {
        name: name.into(),
        field_id: None,
        value: Some(v1::Value { kind: Some(kind) }),
    }
}

async fn save(
    client: &mut RiffDbClient,
    caller: &CallMetadata,
    command: &str,
    request: u8,
    id: u64,
    value: i64,
) -> u64 {
    let response = client
        .execute(
            v1::ExecuteCommandRequest {
                request_id: fresh_request_id(),
                command_name: command.into(),
                expected_contract_version: Some(1),
                input: Some(v1::Value {
                    kind: Some(v1::value::Kind::RecordValue(v1::ValueRecord {
                        fields: vec![
                            field("id", v1::value::Kind::U64Value(id)),
                            field(
                                "idempotency_key",
                                v1::value::Kind::StringValue(format!("row-{command}-{request}")),
                            ),
                            field("value", v1::value::Kind::I64Value(value)),
                        ],
                    })),
                }),
            },
            caller,
        )
        .await
        .unwrap();
    assert_eq!(
        response.status,
        v1::execute_command_response::CompletionStatus::Committed as i32,
        "{response:?}"
    );
    response.commit_sequence
}

/// Waits for the follower's published applied frontier, the only progress
/// signal: it never waits on the projection itself.
async fn follower_applied(reader: &mut RiffDbClient, admin: &CallMetadata, sequence: u64) {
    let deadline = Instant::now() + STARTUP_TIMEOUT;
    loop {
        let stats = reader
            .stats(
                v1::StatsRequest {
                    request_id: fresh_request_id(),
                },
                admin,
            )
            .await
            .unwrap();
        if stats
            .last_commit_sequence
            .is_some_and(|applied| applied >= sequence)
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "follower stopped at {:?} before {sequence}",
            stats.last_commit_sequence
        );
        tokio::task::yield_now().await;
    }
}

fn integer(record: &v1::ValueRecord, field_id: u32) -> i64 {
    match record
        .fields
        .iter()
        .find(|field| field.field_id == Some(field_id))
        .and_then(|field| field.value.as_ref())
        .and_then(|value| value.kind.as_ref())
    {
        Some(v1::value::Kind::I64Value(value)) => *value,
        Some(v1::value::Kind::U64Value(value)) => i64::try_from(*value).unwrap(),
        other => panic!("integer measure {field_id}: {other:?}"),
    }
}

/// Reads every row at `sequence`, waiting at most `wait` for the projection
/// frontier server-side. Returns `id -> (total, saves)`.
async fn read_all(
    client: &mut RiffDbClient,
    caller: &CallMetadata,
    projection: &Projection,
    sequence: u64,
    wait: Duration,
    node: &str,
) -> BTreeMap<u64, (i64, i64)> {
    let mut rows = BTreeMap::new();
    let mut cursor = None;
    let deadline = Instant::now() + wait;
    loop {
        let response = client
            .query_projection(
                v1::QueryProjectionRequest {
                    request_id: fresh_request_id(),
                    contract: Some(v1::ContractSelection {
                        selection: Some(v1::contract_selection::Selection::Active(v1::Unit {})),
                    }),
                    projection_id: projection.id,
                    leading_components: Vec::new(),
                    required_sequence: Some(sequence),
                    wait_nanos: u64::try_from(wait.as_nanos()).unwrap(),
                    page: Some(v1::PageRequest {
                        limit: Some(PAGE),
                        cursor: cursor.take(),
                    }),
                },
                caller,
            )
            .await
            .unwrap();
        let ready = match response.result {
            Some(v1::query_projection_response::Result::Ready(ready)) => ready,
            // Server-side `wait_nanos` waits on lag once a projection is active,
            // but initial `Building` returns immediately; retry within `wait`
            // on the first page when the caller explicitly granted a wait budget.
            Some(v1::query_projection_response::Result::Degraded(degraded))
                if rows.is_empty()
                    && matches!(
                        degraded.reason.and_then(|r| r.reason),
                        Some(v1::projection_unavailable_reason::Reason::Building(_))
                    )
                    && Instant::now() < deadline =>
            {
                tokio::time::sleep(Duration::from_millis(25)).await;
                continue;
            }
            other => {
                panic!("{node}: projection not Ready at applied sequence {sequence}: {other:?}")
            }
        };
        assert_eq!(
            ready
                .frontier
                .and_then(|frontier| frontier.position)
                .expect("frontier"),
            v1::frontier_position::Position::AppliedThrough(sequence),
            "{node}: projection frontier must equal the applied sequence"
        );
        let page = ready.data.expect("projection page");
        for item in page.items {
            let Some(v1::value::Kind::U64Value(id)) =
                item.group.first().and_then(|value| value.kind.clone())
            else {
                panic!("{node}: projection group {item:?}")
            };
            let record = item.values.expect("measures");
            let measures = (
                integer(&record, projection.total),
                integer(&record, projection.saves),
            );
            assert!(
                rows.insert(id, measures).is_none(),
                "{node}: duplicate {id}"
            );
        }
        match page.next_cursor {
            Some(next) => cursor = Some(next),
            None => return rows,
        }
    }
}

async fn follower_lifecycle(
    client: &mut RiffDbClient,
    caller: &CallMetadata,
    projection: &Projection,
) -> v1::ProjectionStatus {
    let response = client
        .get_projection_status(
            v1::GetProjectionStatusRequest {
                request_id: fresh_request_id(),
                contract: Some(v1::ContractSelection {
                    selection: Some(v1::contract_selection::Selection::Active(v1::Unit {})),
                }),
                projection_id: projection.id,
            },
            caller,
        )
        .await
        .unwrap();
    let Some(v1::get_projection_status_response::Result::Found(status)) = response.result else {
        panic!("follower projection status missing: {response:?}")
    };
    status
}

fn recompute(events: &[(u64, i64)]) -> BTreeMap<u64, (i64, i64)> {
    let mut expected = BTreeMap::new();
    for (id, value) in events {
        let entry = expected.entry(*id).or_insert((0, 0));
        entry.0 += value;
        entry.1 += 1;
    }
    expected
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follower_serves_aggregate_projection_rows_equal_to_the_primary_at_its_applied_frontier() {
    let projection = projection();
    let fixture = Fixture::new();
    let mut initial = fixture.start("primary", None);
    stop(&mut initial);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    let caller = deploy_and_authorize(&mut client, &admin, &projection).await;

    let mut events = Vec::new();
    let mut head = 0;
    for id in 1..=5_u64 {
        let value = i64::try_from(id).unwrap() * 10;
        head = save(&mut client, &caller, "SaveRow", id as u8, id, value).await;
        events.push((id, value));
    }
    for (request, id, value) in [(20_u8, 2_u64, -3_i64), (21, 4, 7)] {
        head = save(&mut client, &caller, "UpdateRow", request, id, value).await;
        events.push((id, value));
    }
    let on_primary = read_all(
        &mut client,
        &caller,
        &projection,
        head,
        PRIMARY_WAIT,
        "primary",
    )
    .await;
    assert_eq!(on_primary, recompute(&events));

    // A follower bootstrapped after the writes.
    fixture.configure_follower(lineage, &replication);
    let mut follower = fixture.start("follower", Some("follower"));
    let mut reader = fixture.client("follower").await;
    follower_applied(&mut reader, &admin, head).await;
    let on_follower = read_all(
        &mut reader,
        &caller,
        &projection,
        head,
        Duration::ZERO,
        "follower",
    )
    .await;
    assert_eq!(on_follower, on_primary, "bootstrapped follower rows");
    let status = follower_lifecycle(&mut reader, &caller, &projection).await;
    assert_eq!(
        status.lifecycle,
        v1::ProjectionLifecycle::Ready as i32,
        "{status:?}"
    );

    // Incremental tail: updates of replicated groups and new groups.
    for (request, command, id, value) in [
        (30_u8, "UpdateRow", 1_u64, 5_i64),
        (31, "SaveRow", 6, 60),
        (32, "UpdateRow", 6, -1),
        (33, "SaveRow", 7, 70),
    ] {
        head = save(&mut client, &caller, command, request, id, value).await;
        events.push((id, value));
    }
    let on_primary = read_all(
        &mut client,
        &caller,
        &projection,
        head,
        PRIMARY_WAIT,
        "primary",
    )
    .await;
    assert_eq!(on_primary, recompute(&events));
    follower_applied(&mut reader, &admin, head).await;
    // ADR-0392 decision 12: follower acknowledgement and applied-frontier
    // visibility are independent of projection replay on tailing frames; wait
    // server-side via `QueryProjection` for the background worker to catch up.
    let on_follower = read_all(
        &mut reader,
        &caller,
        &projection,
        head,
        PRIMARY_WAIT,
        "follower",
    )
    .await;
    assert_eq!(on_follower, on_primary, "tailing follower rows");

    // A restarted follower serves its retained derived state at once.
    drop(reader);
    stop(&mut follower);
    let mut follower = fixture.start("follower", Some("follower"));
    let mut reader = fixture.client("follower").await;
    follower_applied(&mut reader, &admin, head).await;
    let on_follower = read_all(
        &mut reader,
        &caller,
        &projection,
        head,
        Duration::ZERO,
        "restarted follower",
    )
    .await;
    assert_eq!(on_follower, on_primary, "restarted follower rows");

    drop(reader);
    drop(client);
    stop(&mut follower);
    stop(&mut primary);
}

// req: REP-004
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn standard_follower_sustains_burst_projection_tail_under_async_materialization() {
    let projection = projection();
    let fixture = Fixture::new();
    let mut initial = fixture.start("primary", None);
    stop(&mut initial);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    let caller = deploy_and_authorize(&mut client, &admin, &projection).await;

    // Attach follower under production-default `Standard` commit profile
    // BEFORE a sustained burst of commits arrives so the background
    // materializer advances the checkpoint concurrently with
    // `FollowerProjectionTail::replay`.
    fixture.configure_follower(lineage, &replication);
    let mut follower = fixture.start("follower", Some("follower"));
    let mut reader = fixture.client("follower").await;

    let mut events = Vec::new();
    let mut head = 0;
    for idx in 1..=64_u64 {
        let id = ((idx - 1) % 8) + 1;
        let command = if idx <= 8 { "SaveRow" } else { "UpdateRow" };
        let value = i64::try_from(idx).unwrap();
        head = save(&mut client, &caller, command, idx as u8, id, value).await;
        events.push((id, value));
    }

    let on_primary = read_all(
        &mut client,
        &caller,
        &projection,
        head,
        PRIMARY_WAIT,
        "primary",
    )
    .await;
    assert_eq!(on_primary, recompute(&events));

    follower_applied(&mut reader, &admin, head).await;
    // ADR-0392 decision 12: follower acknowledgement and applied-frontier
    // visibility are independent of projection replay on tailing frames; wait
    // server-side via `QueryProjection` for the background worker to catch up.
    let on_follower = read_all(
        &mut reader,
        &caller,
        &projection,
        head,
        PRIMARY_WAIT,
        "follower",
    )
    .await;
    assert_eq!(
        on_follower, on_primary,
        "Standard follower projection rows must match primary after burst"
    );
    let status = follower_lifecycle(&mut reader, &caller, &projection).await;
    assert_eq!(
        status.lifecycle,
        v1::ProjectionLifecycle::Ready as i32,
        "{status:?}"
    );

    drop(reader);
    drop(client);
    stop(&mut follower);
    stop(&mut primary);
}
