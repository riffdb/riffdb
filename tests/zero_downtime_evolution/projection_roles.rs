// req: REP-004, REP-011
//! Aggregate projection reads across lossless switchover role changes.
//!
//! A follower's projection control is its own, derived from the active catalog
//! and its applied frontier (ADR-0248). A node that changes role keeps its
//! store, so this proves the follower read path on a store that has held the
//! primary role: a former primary demoted in place by a lossless switchover
//! and re-attached as the new primary's follower. Each read waits
//! only for the node's applied frontier through `Stats`, then requires a
//! zero-wait projection read that is `Ready` at exactly that frontier, with
//! the rows the current primary serves at the same sequence.
//!
//! The campaign then switches back: a second lossless switchover promotes the
//! re-attached former primary and demotes its successor. A lossless switchover
//! keeps the history incarnation, so the successor's store retains the first
//! switchover's primary fence from the previous leadership epoch; fencing the
//! successor must treat that record as history, not as a fence of itself.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::Path;
use std::time::{Duration, Instant};

use riffdb_client_rust::{
    BearerCredential, CallMetadata, DatabaseAlias, RiffDbClient, generate_request_id, v1,
};
use serde_json::Value;

use super::{
    HOLD_NODE0_REATTACH, HOLD_NODE1, NodePaths, NodeProcess, create_node_paths, invoke_cli,
    load_call_meta, register_follower_cli, require_cli_ok, write_follower_toml,
    write_node_client_toml, write_primary_toml,
};
use crate::support::{GRPC_AUDIENCE, TestResult, TestWorkspace};

const LINEAGE: &str = "ZdeRowTotals";
const FRONTIER_TIMEOUT: Duration = Duration::from_secs(60);
const PRIMARY_WAIT: Duration = Duration::from_secs(30);
const PAGE: u32 = 2;

const CONTRACT: &str = r#"
contract ZdeRowTotals version 1 {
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

struct Projection {
    id: u32,
    total: u32,
    saves: u32,
}

type Rows = BTreeMap<u64, (i64, i64)>;

fn fresh_request_id() -> TestResult<Vec<u8>> {
    Ok(generate_request_id()?.into_bytes().to_vec())
}

fn projection() -> TestResult<Projection> {
    let bundle = riffdb_contract_compiler::compile_contract_source(CONTRACT)
        .map_err(|error| format!("compile: {error:?}"))?;
    let plan = bundle.projections().first().ok_or("projection")?;
    let field = |name: &str| -> TestResult<u32> {
        Ok(plan
            .measures()
            .iter()
            .map(|measure| measure.field())
            .find(|field| field.name() == name)
            .ok_or("measure")?
            .id()
            .get())
    };
    Ok(Projection {
        id: plan.projection_id().get(),
        total: field("total")?,
        saves: field("saves")?,
    })
}

async fn deploy_and_authorize(
    client: &mut RiffDbClient,
    operator: &CallMetadata,
    projection: &Projection,
) -> TestResult<CallMetadata> {
    let deployed = client
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: fresh_request_id()?,
                source: CONTRACT.into(),
                ..Default::default()
            },
            operator,
        )
        .await?;
    if !matches!(
        deployed.result,
        Some(v1::deploy_contract_response::Result::Activated(_))
    ) {
        return Err(format!("contract not activated: {deployed:?}").into());
    }
    let bundle = riffdb_contract_compiler::compile_contract_source(CONTRACT)
        .map_err(|error| format!("compile: {error:?}"))?;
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
    permissions.push(Permission::ReadStatistics(v1::Unit {}));
    let response = client
        .create_capability(
            v1::CreateCapabilityRequest {
                rotates_capability_id: None,
                request_id: fresh_request_id()?,
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: fresh_request_id()?,
                principal_id: "zde-projection-reader".into(),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: 3600,
                audiences: vec![GRPC_AUDIENCE.into()],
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
            operator,
        )
        .await?;
    let Some(v1::create_capability_response::Result::Normal(normal)) = response.result else {
        return Err("normal capability required".into());
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = normal.result else {
        return Err("new capability required".into());
    };
    Ok(
        CallMetadata::authenticated(BearerCredential::new(&created.token)?)
            .with_database(DatabaseAlias::default_alias()),
    )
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
    id: u64,
    value: i64,
    events: &mut Vec<(u64, i64)>,
) -> TestResult<u64> {
    let response = client
        .execute(
            v1::ExecuteCommandRequest {
                request_id: fresh_request_id()?,
                command_name: command.into(),
                expected_contract_version: Some(1),
                input: Some(v1::Value {
                    kind: Some(v1::value::Kind::RecordValue(v1::ValueRecord {
                        fields: vec![
                            field("id", v1::value::Kind::U64Value(id)),
                            field(
                                "idempotency_key",
                                v1::value::Kind::StringValue(format!(
                                    "zde-row-{command}-{id}-{}",
                                    events.len()
                                )),
                            ),
                            field("value", v1::value::Kind::I64Value(value)),
                        ],
                    })),
                }),
            },
            caller,
        )
        .await?;
    if response.status != v1::execute_command_response::CompletionStatus::Committed as i32 {
        return Err(format!("{command}({id}) not committed: {response:?}").into());
    }
    events.push((id, value));
    Ok(response.commit_sequence)
}

/// Waits for the node's published applied frontier only.
async fn applied(
    client: &mut RiffDbClient,
    caller: &CallMetadata,
    sequence: u64,
) -> TestResult<()> {
    let deadline = Instant::now() + FRONTIER_TIMEOUT;
    loop {
        let stats = client
            .stats(
                v1::StatsRequest {
                    request_id: fresh_request_id()?,
                },
                caller,
            )
            .await?;
        if stats
            .last_commit_sequence
            .is_some_and(|applied| applied >= sequence)
        {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "node stopped at {:?} before {sequence}",
                stats.last_commit_sequence
            )
            .into());
        }
        tokio::task::yield_now().await;
    }
}

fn integer(record: &v1::ValueRecord, field_id: u32) -> TestResult<i64> {
    match record
        .fields
        .iter()
        .find(|field| field.field_id == Some(field_id))
        .and_then(|field| field.value.as_ref())
        .and_then(|value| value.kind.as_ref())
    {
        Some(v1::value::Kind::I64Value(value)) => Ok(*value),
        Some(v1::value::Kind::U64Value(value)) => Ok(i64::try_from(*value)?),
        other => Err(format!("integer measure {field_id}: {other:?}").into()),
    }
}

async fn read_all(
    client: &mut RiffDbClient,
    caller: &CallMetadata,
    projection: &Projection,
    sequence: u64,
    wait: Duration,
    node: &str,
) -> TestResult<Rows> {
    let mut rows = BTreeMap::new();
    let mut cursor = None;
    loop {
        let response = client
            .query_projection(
                v1::QueryProjectionRequest {
                    request_id: fresh_request_id()?,
                    contract: Some(v1::ContractSelection {
                        selection: Some(v1::contract_selection::Selection::Active(v1::Unit {})),
                    }),
                    projection_id: projection.id,
                    leading_components: Vec::new(),
                    required_sequence: Some(sequence),
                    wait_nanos: u64::try_from(wait.as_nanos())?,
                    page: Some(v1::PageRequest {
                        limit: Some(PAGE),
                        cursor: cursor.take(),
                    }),
                },
                caller,
            )
            .await?;
        let Some(v1::query_projection_response::Result::Ready(ready)) = response.result else {
            return Err(format!(
                "{node}: projection not Ready at applied sequence {sequence}: {:?}",
                response.result
            )
            .into());
        };
        let frontier = ready.frontier.and_then(|frontier| frontier.position);
        if frontier != Some(v1::frontier_position::Position::AppliedThrough(sequence)) {
            return Err(format!("{node}: projection frontier {frontier:?} != {sequence}").into());
        }
        let page = ready.data.ok_or("projection page")?;
        for item in page.items {
            let Some(v1::value::Kind::U64Value(id)) =
                item.group.first().and_then(|value| value.kind.clone())
            else {
                return Err(format!("{node}: projection group {item:?}").into());
            };
            let record = item.values.ok_or("measures")?;
            let measures = (
                integer(&record, projection.total)?,
                integer(&record, projection.saves)?,
            );
            if rows.insert(id, measures).is_some() {
                return Err(format!("{node}: duplicate row {id}").into());
            }
        }
        match page.next_cursor {
            Some(next) => cursor = Some(next),
            None => return Ok(rows),
        }
    }
}

fn recompute(events: &[(u64, i64)]) -> Rows {
    let mut expected = BTreeMap::new();
    for (id, value) in events {
        let entry = expected.entry(*id).or_insert((0, 0));
        entry.0 += value;
        entry.1 += 1;
    }
    expected
}

/// The current primary's rows at `head`, then the follower's at the same
/// sequence once its applied frontier reaches it, with no projection wait.
#[allow(clippy::too_many_arguments)]
async fn follower_matches_primary(
    primary: &mut RiffDbClient,
    follower: &mut RiffDbClient,
    caller: &CallMetadata,
    projection: &Projection,
    head: u64,
    events: &[(u64, i64)],
    node: &str,
) -> TestResult<()> {
    let on_primary = read_all(primary, caller, projection, head, PRIMARY_WAIT, "primary").await?;
    if on_primary != recompute(events) {
        return Err(format!("primary rows {on_primary:?} differ from history").into());
    }
    applied(follower, caller, head).await?;
    let on_follower = read_all(follower, caller, projection, head, Duration::ZERO, node).await?;
    if on_follower != on_primary {
        return Err(format!("{node} rows {on_follower:?} != primary {on_primary:?}").into());
    }
    let status = follower
        .get_projection_status(
            v1::GetProjectionStatusRequest {
                request_id: fresh_request_id()?,
                contract: Some(v1::ContractSelection {
                    selection: Some(v1::contract_selection::Selection::Active(v1::Unit {})),
                }),
                projection_id: projection.id,
            },
            caller,
        )
        .await?;
    match status.result {
        Some(v1::get_projection_status_response::Result::Found(status))
            if status.lifecycle == v1::ProjectionLifecycle::Ready as i32 =>
        {
            Ok(())
        }
        other => Err(format!("{node}: projection status not Ready: {other:?}").into()),
    }
}

#[allow(clippy::too_many_arguments)]
fn switchover(
    ws: &TestWorkspace,
    config: &Path,
    primary: &NodePaths,
    target: &NodePaths,
    operator: &Path,
    replication: &Path,
    database_id: &str,
    leadership_epoch: u64,
    hold: &str,
    registration_generation: u64,
    reattach_hold: &str,
) -> TestResult<Value> {
    let args: Vec<OsString> = vec![
        "--config".into(),
        config.as_os_str().to_owned(),
        "--output".into(),
        "json".into(),
        "follower".into(),
        "switchover".into(),
        "--primary".into(),
        format!("https://127.0.0.1:{}", primary.grpc_port).into(),
        "--primary-credential-file".into(),
        operator.as_os_str().to_owned(),
        "--target".into(),
        format!("https://127.0.0.1:{}", target.grpc_port).into(),
        "--target-credential-file".into(),
        operator.as_os_str().to_owned(),
        "--database-id".into(),
        database_id.into(),
        "--history-incarnation".into(),
        "1".into(),
        "--leadership-epoch".into(),
        leadership_epoch.to_string().into(),
        "--hold-id".into(),
        hold.into(),
        "--registration-generation".into(),
        registration_generation.to_string().into(),
        "--reattach-hold-id".into(),
        reattach_hold.into(),
        "--reattach-trust-root-path".into(),
        ws.ca_cert_path.as_os_str().to_owned(),
        "--reattach-credential-path".into(),
        replication.as_os_str().to_owned(),
    ];
    let summary = require_cli_ok(invoke_cli(args, None)?, "follower switchover")?;
    if summary["result"]["status"].as_str() != Some("switched_over")
        || summary["result"]["former_primary_attached"] != Value::Bool(true)
        || summary["result"]["application_rpo"].as_str() != Some("0")
    {
        return Err(format!("switchover did not attach the former primary: {summary}").into());
    }
    Ok(summary)
}

pub(super) async fn test_projection_reads_follow_role_changes() -> TestResult<()> {
    let projection = projection()?;
    let ws = TestWorkspace::new("riffdb-zde-c5-")?;
    let node0 = create_node_paths(&ws, "c5-node0")?;
    let node1 = create_node_paths(&ws, "c5-node1")?;
    write_primary_toml(&ws, &node0)?;
    write_node_client_toml(&ws, &node0.client_config_path, node0.grpc_port, None)?;
    let mut proc0 = NodeProcess::spawn(&node0.server_config_path, node0.grpc_port)?;
    let (op_cred, repl_cred) = super::bootstrap_full_operator_and_replication_token(&ws, &node0)?;
    write_node_client_toml(
        &ws,
        &node1.client_config_path,
        node1.grpc_port,
        Some(&op_cred),
    )?;
    let operator = load_call_meta(&op_cred)?;
    let mut client0 =
        RiffDbClient::connect_verified_tls(&ws.tls_config_for_port(node0.grpc_port)?).await?;
    let caller = deploy_and_authorize(&mut client0, &operator, &projection).await?;

    let mut events = Vec::new();
    for id in 1..=4_u64 {
        let _ = save(
            &mut client0,
            &caller,
            "SaveRow",
            id,
            i64::try_from(id)? * 10,
            &mut events,
        )
        .await?;
    }
    let mut head = save(&mut client0, &caller, "UpdateRow", 2, -3, &mut events).await?;

    let db_uuid =
        riffdb_storage_redb::read_live_journal_database_id(&node0.database_path)?.to_string();
    let reg_node1 = register_follower_cli(&node0.client_config_path, &db_uuid, 1, 1, HOLD_NODE1)?;
    write_follower_toml(
        &ws,
        &node1,
        node0.grpc_port,
        &repl_cred,
        &db_uuid,
        1,
        1,
        HOLD_NODE1,
    )?;
    let mut proc1 = NodeProcess::spawn(&node1.server_config_path, node1.grpc_port)?;
    let mut client1 =
        RiffDbClient::connect_verified_tls(&ws.tls_config_for_port(node1.grpc_port)?).await?;
    follower_matches_primary(
        &mut client0,
        &mut client1,
        &caller,
        &projection,
        head,
        &events,
        "follower node1",
    )
    .await?;

    // node0 is demoted in place and re-attached as node1's follower; its
    // store still holds the primary-era derived sidecar, which follower reads
    // never consult.
    switchover(
        &ws,
        &node1.client_config_path,
        &node0,
        &node1,
        &op_cred,
        &repl_cred,
        &db_uuid,
        1,
        HOLD_NODE1,
        reg_node1,
        HOLD_NODE0_REATTACH,
    )?;
    let mut sidecar = node0.database_path.clone().into_os_string();
    sidecar.push(".derived");
    if !Path::new(&sidecar).exists() {
        return Err("the demoted primary no longer holds its derived sidecar".into());
    }
    let mut client0 =
        RiffDbClient::connect_verified_tls(&ws.tls_config_for_port(node0.grpc_port)?).await?;
    let mut client1 =
        RiffDbClient::connect_verified_tls(&ws.tls_config_for_port(node1.grpc_port)?).await?;
    let _ = save(&mut client1, &caller, "UpdateRow", 1, 5, &mut events).await?;
    head = save(&mut client1, &caller, "SaveRow", 5, 50, &mut events).await?;
    follower_matches_primary(
        &mut client1,
        &mut client0,
        &caller,
        &projection,
        head,
        &events,
        "demoted node0",
    )
    .await?;

    // Switch back: node0, now node1's attached follower, is promoted by a
    // second lossless switchover and node1 re-attaches as its follower.
    let reg_node0 = super::register_follower_cli_with_budget(
        &node1.client_config_path,
        &db_uuid,
        1,
        2,
        HOLD_NODE0_REATTACH,
        4096,
    )?;
    switchover(
        &ws,
        &node1.client_config_path,
        &node1,
        &node0,
        &op_cred,
        &repl_cred,
        &db_uuid,
        2,
        HOLD_NODE0_REATTACH,
        reg_node0,
        HOLD_NODE1,
    )?;
    let mut client0 =
        RiffDbClient::connect_verified_tls(&ws.tls_config_for_port(node0.grpc_port)?).await?;
    let mut client1 =
        RiffDbClient::connect_verified_tls(&ws.tls_config_for_port(node1.grpc_port)?).await?;
    head = save(&mut client0, &caller, "SaveRow", 6, 60, &mut events).await?;
    follower_matches_primary(
        &mut client0,
        &mut client1,
        &caller,
        &projection,
        head,
        &events,
        "demoted node1",
    )
    .await?;

    drop(client0);
    drop(client1);
    proc1.shutdown()?;
    proc0.shutdown()?;
    Ok(())
}
