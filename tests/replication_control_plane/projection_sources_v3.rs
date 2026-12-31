//! Public-boundary proofs for ADR-0392 / WP-994 (Decision 14):
//! - `a_follower_promoted_after_a_prune_serves_prunes_and_seeds_a_follower`
//!   (`promoted-follower-serves-and-prunes`)
//! - `a_former_primary_reattached_after_a_prune_rebuilds_and_acknowledges_after_replay`
//!   (`former-primary-reattaches-after-a-prune`)
// req: REC-003, PRJ-003, PRJ-004, REP-005, REP-006

use super::deposed::{
    applied_by_both, attached_in_incarnation_of, instance, no_suffix_intent, observe_until,
    primary_history, until_exited,
};
use super::failover::{NON_MEMBER_HOLD, Voters, await_designee, name, primary_lineage};
use super::switchover::switchover;
use super::*;
use riffdb_client_rust::{BearerCredential, CallMetadata, PublicErrorKind, RiffDbClient};
use riffdb_storage_api::proto_codec::decode_projection_source_object_admitted_v1;
use riffdb_storage_api::{
    AuthoritativeNamespaceV3 as N, StoredSidecarBindingV1, decode_sidecar_binding_v1,
};
use riffdb_types::ProjectionSourceWorkingBudgetV1;
use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::io::Write as _;
use std::path::{Path, PathBuf};

const METRIC_EXTENSION: &str = r#"
  entity Metric {
    key (id: u64)
    field value: i64
    field note: string<65536>
    delete_policy no_inbound
  }

  event MetricSaved {
    partition_by (id)
    id: u64
    value: i64
  }

  aggregate Metrics {
    root Metric
    partition_by id
    conflict_key (id)
  }

  command SaveMetric {
    input idempotency_key: string<128>
    input id: u64
    input value: i64
    input note: string<65536>

    idempotency_key idempotency_key
    create Metric(id) as metric
      else MetricAlreadyExists { id: id }

    set metric.value = value
    set metric.note = note
    emit MetricSaved { id: id, value: value }
    return MetricSavedOutcome { id: id }
  }

  command UpdateMetric {
    input idempotency_key: string<128>
    input id: u64
    input value: i64
    input note: string<65536>

    idempotency_key idempotency_key
    mutate Metric(id) as metric
      else MetricMissing { id: id }

    overwrite metric.value = value
    overwrite metric.note = note
    emit MetricSaved { id: id, value: value }
    return MetricUpdatedOutcome { id: id }
  }

  command PadMetric {
    input idempotency_key: string<128>
    input id: u64
    input note: string<65536>

    idempotency_key idempotency_key
    mutate Metric(id) as metric
      else MetricMissing { id: id }

    overwrite metric.note = note
    return MetricPaddedOutcome { id: id }
  }

  projection MetricTotals {
    source event MetricSaved
    key (id)
    measure total = sum(value)
    measure saves = count()
    frontier transactionally_ordered
  }
}
"#;

fn ticketdesk_v2_with_projection() -> String {
    let trimmed = workload::CONTRACT.trim_end();
    let without_close = trimmed
        .strip_suffix('}')
        .expect("TicketDesk contract ends with closing brace")
        .replacen(
            "contract TicketDesk version 1 {",
            "contract TicketDesk version 2 {",
            1,
        );
    format!("{without_close}\n{METRIC_EXTENSION}")
}

struct MetricIds {
    save_command_id: u32,
    update_command_id: u32,
    pad_command_id: u32,
    projection_id: u32,
    total_field_id: u32,
    saves_field_id: u32,
}

fn metric_ids(contract_v2: &str) -> MetricIds {
    let v1_bundle = riffdb_contract_compiler::compile_contract_source(workload::CONTRACT)
        .expect("compile TicketDesk v1");
    let bundle = riffdb_contract_compiler::compile_contract_successor(contract_v2, &v1_bundle)
        .expect("compile TicketDesk v2 + MetricTotals");
    let command_id = |name: &str| {
        bundle
            .commands()
            .iter()
            .find(|cmd| cmd.name() == name)
            .unwrap_or_else(|| panic!("missing command {name}"))
            .command_id()
            .get()
    };
    let plan = bundle
        .projections()
        .iter()
        .find(|p| p.name() == "MetricTotals")
        .expect("MetricTotals projection");
    let field_id = |name: &str| {
        plan.measures()
            .iter()
            .map(|m| m.field())
            .find(|f| f.name() == name)
            .unwrap_or_else(|| panic!("missing measure {name}"))
            .id()
            .get()
    };
    MetricIds {
        save_command_id: command_id("SaveMetric"),
        update_command_id: command_id("UpdateMetric"),
        pad_command_id: command_id("PadMetric"),
        projection_id: plan.projection_id().get(),
        total_field_id: field_id("total"),
        saves_field_id: field_id("saves"),
    }
}

fn configure_retention(
    fixture: &Fixture,
    node_name: &str,
    retained_sequences: u64,
    per_epoch: u64,
) {
    let mut file = OpenOptions::new()
        .append(true)
        .open(fixture.config(node_name))
        .unwrap();
    writeln!(
        file,
        "\n[maintenance.retention]\nretained_sequences = {retained_sequences}\nsequences_per_epoch = {per_epoch}"
    )
    .unwrap();
}

fn sealed_extent_count(db_path: &Path) -> usize {
    let dir = db_path.parent().expect("db parent");
    std::fs::read_dir(dir)
        .unwrap()
        .filter(|entry| {
            entry.as_ref().ok().is_some_and(|e| {
                e.file_name()
                    .to_string_lossy()
                    .contains(".riffjournal.sealed.")
            })
        })
        .count()
}

fn configure_retention_on_all(voters: &Voters, retained_sequences: u64, per_epoch: u64) {
    for id in [1, 2, 3] {
        configure_retention(&voters.fixture, name(id), retained_sequences, per_epoch);
    }
}

fn sidecar_path(database: &Path) -> PathBuf {
    let mut name = database.as_os_str().to_os_string();
    name.push(".derived");
    PathBuf::from(name)
}

async fn create_metric_caller(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    ids: &MetricIds,
    cap_seed: u8,
) -> CallMetadata {
    use v1::capability_permission::Permission;
    let scoped = |stable_id| v1::LineageScopedStableId {
        contract_lineage: "TicketDesk".into(),
        stable_id,
    };
    let mut cmd_ids = [
        ids.save_command_id,
        ids.update_command_id,
        ids.pad_command_id,
    ];
    cmd_ids.sort_unstable();
    let response = client
        .create_capability(
            v1::CreateCapabilityRequest {
                rotates_capability_id: None,
                request_id: fresh_request_id(),
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: capability_id(cap_seed).as_bytes().to_vec(),
                principal_id: format!("wp994-metric-caller-{cap_seed}"),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: 3600,
                audiences: vec![AUDIENCE.into()],
                grant: Some(v1::CapabilityGrant {
                    tenant_scope: Some(v1::TenantScope {
                        scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                    }),
                    partition_scope: Some(v1::PartitionScope {
                        scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                    }),
                    permissions: [
                        Permission::InvokeCommand(scoped(cmd_ids[0])),
                        Permission::InvokeCommand(scoped(cmd_ids[1])),
                        Permission::InvokeCommand(scoped(cmd_ids[2])),
                        Permission::QueryProjection(scoped(ids.projection_id)),
                        Permission::ReadProjectionStatus(scoped(ids.projection_id)),
                        Permission::ReadCommit(v1::Unit {}),
                        Permission::ScanCommits(v1::Unit {}),
                    ]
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
        panic!("normal capability required: {response:?}");
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = normal.result else {
        panic!("created capability required: {normal:?}");
    };
    CallMetadata::authenticated(BearerCredential::new(&created.token).unwrap())
}

async fn retire_non_member_hold(voters: &Voters, client: &mut RiffDbClient) {
    let lineage = voters.lineage;
    let base = lineage.leadership_epoch().get();
    for epoch in base..base + 16 {
        let result = client
            .retire_follower(
                v1::RetireFollowerRequest {
                    request_id: fresh_request_id(),
                    target: Some(v1::ReplicationFollowerTarget {
                        database_id: lineage.database_id().as_bytes().to_vec(),
                        history_incarnation: lineage.history_incarnation(),
                        leadership_epoch: epoch,
                        hold_id: NON_MEMBER_HOLD.to_vec(),
                    }),
                    registration_generation: voters.generations[2],
                },
                &voters.admin,
            )
            .await
            .expect("retire_follower rpc")
            .result;
        match result {
            Some(v1::retire_follower_response::Result::Receipt(_)) => return,
            Some(v1::retire_follower_response::Result::Refusal(refusal))
                if refusal == v1::FollowerAdministrationRefusal::LineageMismatch as i32 => {}
            other => panic!("retiring NON_MEMBER_HOLD at epoch {epoch}: {other:?}"),
        }
    }
    panic!(
        "failed to retire NON_MEMBER_HOLD within epochs {base}..{}",
        base + 16
    );
}

async fn deploy_ticketdesk_v2(client: &mut RiffDbClient, admin: &CallMetadata, contract_v2: &str) {
    let deployed = client
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: fresh_request_id(),
                source: contract_v2.into(),
                expected_active_version: Some(1),
                ..Default::default()
            },
            admin,
        )
        .await
        .expect("deploy_contract v2 rpc");
    assert!(
        matches!(
            deployed.result,
            Some(v1::deploy_contract_response::Result::Activated(_))
        ),
        "TicketDesk v2 must activate cleanly before any prune: {deployed:?}"
    );
}

async fn invoke_metric_with_note(
    client: &mut RiffDbClient,
    caller: &CallMetadata,
    command_name: &str,
    idem: &str,
    id: u64,
    value: i64,
    note: &str,
) -> u64 {
    let mut fields = vec![
        v1::ValueField {
            name: "id".into(),
            field_id: None,
            value: Some(v1::Value {
                kind: Some(v1::value::Kind::U64Value(id)),
            }),
        },
        v1::ValueField {
            name: "idempotency_key".into(),
            field_id: None,
            value: Some(v1::Value {
                kind: Some(v1::value::Kind::StringValue(idem.into())),
            }),
        },
        v1::ValueField {
            name: "note".into(),
            field_id: None,
            value: Some(v1::Value {
                kind: Some(v1::value::Kind::StringValue(note.into())),
            }),
        },
        v1::ValueField {
            name: "value".into(),
            field_id: None,
            value: Some(v1::Value {
                kind: Some(v1::value::Kind::I64Value(value)),
            }),
        },
    ];
    fields.sort_by(|a, b| a.name.cmp(&b.name));
    let retry_deadline = Instant::now() + Duration::from_secs(30);
    loop {
        match client
            .execute(
                v1::ExecuteCommandRequest {
                    request_id: fresh_request_id(),
                    command_name: command_name.into(),
                    expected_contract_version: Some(2),
                    input: Some(v1::Value {
                        kind: Some(v1::value::Kind::RecordValue(v1::ValueRecord {
                            fields: fields.clone(),
                        })),
                    }),
                },
                caller,
            )
            .await
        {
            Ok(response) => {
                assert!(
                    response.status
                        == v1::execute_command_response::CompletionStatus::Committed as i32
                        || response.status
                            == v1::execute_command_response::CompletionStatus::Replayed as i32,
                    "{command_name} ({idem}) did not commit: {response:?}"
                );
                return response.commit_sequence;
            }
            Err(error)
                if Instant::now() < retry_deadline
                    && matches!(
                        error.public_error().map(|e| e.kind()),
                        Some(PublicErrorKind::OutcomeUnknown | PublicErrorKind::StorageUnavailable)
                    ) =>
            {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(error) => panic!("{command_name} ({idem}) failed: {error:?}"),
        }
    }
}

async fn invoke_pad_metric(
    client: &mut RiffDbClient,
    caller: &CallMetadata,
    idem: &str,
    id: u64,
    note: &str,
) -> u64 {
    let mut fields = vec![
        v1::ValueField {
            name: "id".into(),
            field_id: None,
            value: Some(v1::Value {
                kind: Some(v1::value::Kind::U64Value(id)),
            }),
        },
        v1::ValueField {
            name: "idempotency_key".into(),
            field_id: None,
            value: Some(v1::Value {
                kind: Some(v1::value::Kind::StringValue(idem.into())),
            }),
        },
        v1::ValueField {
            name: "note".into(),
            field_id: None,
            value: Some(v1::Value {
                kind: Some(v1::value::Kind::StringValue(note.into())),
            }),
        },
    ];
    fields.sort_by(|a, b| a.name.cmp(&b.name));
    let response = client
        .execute(
            v1::ExecuteCommandRequest {
                request_id: fresh_request_id(),
                command_name: "PadMetric".into(),
                expected_contract_version: Some(2),
                input: Some(v1::Value {
                    kind: Some(v1::value::Kind::RecordValue(v1::ValueRecord { fields })),
                }),
            },
            caller,
        )
        .await
        .unwrap_or_else(|e| panic!("PadMetric ({idem}) failed: {e:?}"));
    assert_eq!(
        response.status,
        v1::execute_command_response::CompletionStatus::Committed as i32,
        "PadMetric ({idem}) did not commit: {response:?}"
    );
    response.commit_sequence
}

async fn invoke_metric(
    client: &mut RiffDbClient,
    caller: &CallMetadata,
    command_name: &str,
    idem: &str,
    id: u64,
    value: i64,
) -> u64 {
    invoke_metric_with_note(client, caller, command_name, idem, id, value, "m").await
}

async fn invoke_metric_unreleased(
    client: &mut RiffDbClient,
    caller: &CallMetadata,
    idem: &str,
    id: u64,
    value: i64,
) {
    let mut fields = vec![
        v1::ValueField {
            name: "id".into(),
            field_id: None,
            value: Some(v1::Value {
                kind: Some(v1::value::Kind::U64Value(id)),
            }),
        },
        v1::ValueField {
            name: "idempotency_key".into(),
            field_id: None,
            value: Some(v1::Value {
                kind: Some(v1::value::Kind::StringValue(idem.into())),
            }),
        },
        v1::ValueField {
            name: "note".into(),
            field_id: None,
            value: Some(v1::Value {
                kind: Some(v1::value::Kind::StringValue("unreleased".into())),
            }),
        },
        v1::ValueField {
            name: "value".into(),
            field_id: None,
            value: Some(v1::Value {
                kind: Some(v1::value::Kind::I64Value(value)),
            }),
        },
    ];
    fields.sort_by(|a, b| a.name.cmp(&b.name));
    let outcome = client
        .execute(
            v1::ExecuteCommandRequest {
                request_id: fresh_request_id(),
                command_name: "UpdateMetric".into(),
                expected_contract_version: Some(2),
                input: Some(v1::Value {
                    kind: Some(v1::value::Kind::RecordValue(v1::ValueRecord { fields })),
                }),
            },
            caller,
        )
        .await;
    assert!(
        outcome.is_err(),
        "held quorum write must not release while streams are held: {outcome:?}"
    );
}

async fn write_metric_batch(
    client: &mut RiffDbClient,
    caller: &CallMetadata,
    tag: &str,
    create_initial: bool,
    rounds: usize,
) -> u64 {
    let mut last = 0;
    for r in 0..rounds {
        let cmd = if create_initial && r == 0 {
            "SaveMetric"
        } else {
            "UpdateMetric"
        };
        let _ = invoke_metric(client, caller, cmd, &format!("{tag}-g1-{r}"), 1, 10).await;
        last = invoke_metric(client, caller, cmd, &format!("{tag}-g2-{r}"), 2, 25).await;
    }
    last
}

fn incompressible_note(seed: u64, len: usize) -> String {
    let mut state = seed
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    let mut out = String::with_capacity(len);
    for _ in 0..len {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let byte = b'!' + ((state >> 33) % 90) as u8;
        out.push(byte as char);
    }
    out
}

/// Writes padded `Metric` updates on disjoint filler keys (`100..108`) across
/// concurrent lanes until `primary_id`'s active journal extent rotates and
/// seals, so commits at or below the pre-seal frontier become eligible for
/// online retention pruning on production-default Standard profile.
async fn seal_extent_with_filler_metrics(
    voters: &Voters,
    primary_id: u64,
    caller: &CallMetadata,
    tag: &str,
    create_filler: bool,
) -> u64 {
    let db_path = voters.fixture.database(name(primary_id));
    let before = sealed_extent_count(&db_path);
    let mut lanes = tokio::task::JoinSet::new();
    for lane in 0_u64..2 {
        let mut client = voters.fixture.client(name(primary_id)).await;
        let caller = caller.clone();
        let db_path = db_path.clone();
        let tag = tag.to_owned();
        lanes.spawn(async move {
            let key = 100 + lane;
            let mut max_seq = 0_u64;
            for idx in 0_u64..4096 {
                let pad = incompressible_note(lane * 100_000 + idx + 1, 40_000);
                let seq = if create_filler && idx == 0 {
                    invoke_metric_with_note(
                        &mut client,
                        &caller,
                        "SaveMetric",
                        &format!("{tag}-fill-{lane}-{idx}"),
                        key,
                        1,
                        &pad,
                    )
                    .await
                } else {
                    invoke_pad_metric(
                        &mut client,
                        &caller,
                        &format!("{tag}-fill-{lane}-{idx}"),
                        key,
                        &pad,
                    )
                    .await
                };
                max_seq = max_seq.max(seq);
                if idx >= 31 && idx % 4 == 3 && sealed_extent_count(&db_path) > before {
                    break;
                }
            }
            max_seq
        });
    }
    let mut head = 0_u64;
    while let Some(res) = lanes.join_next().await {
        head = head.max(res.unwrap());
    }
    assert!(
        sealed_extent_count(&db_path) > before,
        "node {primary_id} journal extent must seal to enable online retention on Standard profile"
    );
    head
}

fn tracked_totals(totals: &BTreeMap<u64, (i64, i64)>) -> BTreeMap<u64, (i64, i64)> {
    [1_u64, 2_u64]
        .into_iter()
        .filter_map(|k| totals.get(&k).copied().map(|v| (k, v)))
        .collect()
}

async fn wait_for_commit_pruned(
    voters: &mut Voters,
    node_id: u64,
    client: &mut RiffDbClient,
    caller: &CallMetadata,
    commit_sequence: u64,
    deadline: Instant,
) {
    let step_deadline = deadline.min(Instant::now() + Duration::from_secs(120));
    let mut last_carry_nudge = Instant::now();
    let mut carry_nudge_idx = 0_u64;
    loop {
        match client
            .get_commit(
                v1::GetCommitRequest {
                    request_id: fresh_request_id(),
                    commit_sequence,
                    observed_history_incarnation: None,
                },
                caller,
            )
            .await
        {
            Err(error)
                if error.public_error().map(|e| e.kind())
                    == Some(PublicErrorKind::HistoryPruned) =>
            {
                return;
            }
            Ok(_) => {}
            Err(other) => {
                assert!(
                    Instant::now() < step_deadline,
                    "unexpected get_commit({commit_sequence}) error: {other:?}"
                );
            }
        }
        if Instant::now() >= step_deadline {
            let health = client
                .health(
                    v1::HealthRequest {
                        request_id: Some(fresh_request_id()),
                    },
                    &voters.admin,
                )
                .await;
            voters.stop(node_id);
            let locators = read_source_object_details(&voters.fixture.database(name(node_id)));
            panic!(
                "node {node_id} retention watermark never pruned commit {commit_sequence} (locators={locators:?}, health={health:?})"
            );
        }
        // On Standard profile (ADR-0413 Amendment 2), follower hold advances
        // persist on carrying transactions at most once per `HOLD_ADVANCE_INTERVAL`
        // (1 s). If a follower finished catching up or bootstrapping after the
        // filler burst ended, an idle primary would have no carrying checkpoint
        // to advance `SOURCE_HOLDS`; periodically write a bounded batch of
        // non-projected 40 KiB `PadMetric` commits on filler key `100` so a
        // Standard checkpoint runs and carries pending hold advances.
        if last_carry_nudge.elapsed() >= Duration::from_secs(3) {
            for step in 0_u64..64 {
                let pad = incompressible_note(carry_nudge_idx * 1000 + step + 1, 40_000);
                let _ = invoke_pad_metric(
                    client,
                    caller,
                    &format!("carry-nudge-{node_id}-{commit_sequence}-{carry_nudge_idx}-{step}"),
                    100,
                    &pad,
                )
                .await;
            }
            carry_nudge_idx += 1;
            last_carry_nudge = Instant::now();
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn query_metric_totals(
    client: &mut RiffDbClient,
    caller: &CallMetadata,
    ids: &MetricIds,
    required_sequence: u64,
    deadline: Instant,
) -> BTreeMap<u64, (i64, i64)> {
    loop {
        let response = client
            .query_projection(
                v1::QueryProjectionRequest {
                    request_id: fresh_request_id(),
                    contract: Some(v1::ContractSelection {
                        selection: Some(v1::contract_selection::Selection::Active(v1::Unit {})),
                    }),
                    projection_id: ids.projection_id,
                    leading_components: Vec::new(),
                    required_sequence: Some(required_sequence),
                    wait_nanos: 5_000_000_000,
                    page: Some(v1::PageRequest {
                        limit: Some(100),
                        cursor: None,
                    }),
                },
                caller,
            )
            .await;
        if let Ok(resp) = response {
            match resp.result {
                Some(v1::query_projection_response::Result::Ready(page)) => {
                    let data = page.data.expect("ready page data");
                    let mut totals = BTreeMap::new();
                    for item in data.items {
                        let key = match item.group.first().and_then(|v| v.kind.as_ref()) {
                            Some(v1::value::Kind::U64Value(k)) => *k,
                            other => panic!("unexpected group key: {other:?}"),
                        };
                        let record = item.values.expect("measures");
                        let mut total = None;
                        let mut saves = None;
                        for field in &record.fields {
                            let val = match field.value.as_ref().and_then(|v| v.kind.as_ref()) {
                                Some(v1::value::Kind::I64Value(v)) => *v,
                                Some(v1::value::Kind::U64Value(v)) => i64::try_from(*v).unwrap(),
                                other => panic!("unexpected measure value: {other:?}"),
                            };
                            if field.field_id == Some(ids.total_field_id) {
                                total = Some(val);
                            } else if field.field_id == Some(ids.saves_field_id) {
                                saves = Some(val);
                            }
                        }
                        totals.insert(key, (total.expect("total"), saves.expect("saves")));
                    }
                    return totals;
                }
                Some(v1::query_projection_response::Result::Invalid(invalid)) => {
                    panic!("MetricTotals unexpectedly became Invalid: {invalid:?}");
                }
                _ => {}
            }
        }
        assert!(
            Instant::now() < deadline,
            "MetricTotals did not reach Ready at {required_sequence}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn read_source_object_details(db_path: &Path) -> Vec<(u64, u64, u64)> {
    use redb::{ReadableDatabase as _, ReadableTable as _};
    let db = redb::Database::open(db_path).expect("open stopped db for source objects");
    let read = db.begin_read().expect("read tx");
    let def: redb::TableDefinition<'_, &[u8], &[u8]> =
        redb::TableDefinition::new(N::ProjectionSourceObjects.table());
    let table = read
        .open_table(def)
        .expect("projection_source_objects table");
    let budget = ProjectionSourceWorkingBudgetV1::new();
    let mut details = Vec::new();
    for entry in table.iter().expect("iter source objects") {
        let (_, value) = entry.expect("entry");
        let (object, _) = decode_projection_source_object_admitted_v1(value.value(), &budget)
            .expect("decode source object")
            .into_parts();
        let loc = object.descriptor().reference().locator();
        details.push((
            loc.allocation_history_incarnation(),
            loc.ordinal().get(),
            object.descriptor().applied_through().get(),
        ));
    }
    details.sort();
    details
}

fn read_published_source_object_locators(db_path: &Path) -> Vec<(u64, u64)> {
    use redb::{ReadableDatabase as _, ReadableTable as _};
    use riffdb_storage_api::ProjectionSourceLifecycleV1;
    let db = redb::Database::open(db_path).expect("open stopped db for source objects");
    let read = db.begin_read().expect("read tx");
    let def: redb::TableDefinition<'_, &[u8], &[u8]> =
        redb::TableDefinition::new(N::ProjectionSourceObjects.table());
    let table = read
        .open_table(def)
        .expect("projection_source_objects table");
    let budget = ProjectionSourceWorkingBudgetV1::new();
    let mut locators = Vec::new();
    for entry in table.iter().expect("iter source objects") {
        let (_, value) = entry.expect("entry");
        let (object, _) = decode_projection_source_object_admitted_v1(value.value(), &budget)
            .expect("decode source object")
            .into_parts();
        if object.lifecycle() == ProjectionSourceLifecycleV1::Published {
            let loc = object.descriptor().reference().locator();
            locators.push((loc.allocation_history_incarnation(), loc.ordinal().get()));
        }
    }
    locators.sort();
    locators
}

fn read_source_object_locators(db_path: &Path) -> Vec<(u64, u64)> {
    read_source_object_details(db_path)
        .into_iter()
        .map(|(inc, ord, _)| (inc, ord))
        .collect()
}

fn read_sidecar_binding(db_path: &Path) -> StoredSidecarBindingV1 {
    use redb::{ReadableDatabase as _, ReadableTable as _};
    let sidecar = sidecar_path(db_path);
    assert!(
        sidecar.exists(),
        "expected sidecar at {}",
        sidecar.display()
    );
    let db = redb::Database::open(&sidecar).expect("open sidecar");
    let read = db.begin_read().expect("read tx");
    let meta: redb::TableDefinition<'_, &str, &[u8]> = redb::TableDefinition::new("meta");
    let table = read.open_table(meta).expect("meta table");
    let raw = table
        .get("sidecar_binding/v1")
        .expect("get binding")
        .expect("sidecar_binding/v1 present");
    decode_sidecar_binding_v1(raw.value()).expect("decode sidecar_binding/v1")
}

fn assert_zero_authoritative_projection_rows(db_path: &Path) {
    use redb::{ReadableDatabase as _, ReadableTableMetadata as _};
    let db = redb::Database::open(db_path).expect("open stopped follower db");
    let read = db.begin_read().expect("read tx");
    for table_name in [
        "projection_state",
        "projection_frontier",
        "projection_applied",
    ] {
        let def: redb::TableDefinition<'_, &[u8], &[u8]> = redb::TableDefinition::new(table_name);
        let table = read
            .open_table(def)
            .unwrap_or_else(|e| panic!("expected table {table_name}: {e}"));
        assert_eq!(
            table.len().unwrap(),
            0,
            "ADR-0392 D10: follower authoritative table `{table_name}` must hold zero rows"
        );
    }
}

struct FreshFollowerSource<'a> {
    endpoint: &'a str,
    lineage: riffdb_storage_api::ChangelogLineageV3,
    replication_token: &'a str,
}

async fn bootstrap_fresh_follower_and_verify(
    source: FreshFollowerSource<'_>,
    caller: &CallMetadata,
    ids: &MetricIds,
    expected_head: u64,
    expected_totals: &BTreeMap<u64, (i64, i64)>,
    deadline: Instant,
) {
    let fresh = Fixture::new();
    fresh.configure_source_on(
        "follower",
        source.lineage,
        source.replication_token,
        source.endpoint,
    );
    let mut follower = fresh.start("follower", Some("follower"));
    let mut client = fresh.client("follower").await;
    let observed = query_metric_totals(&mut client, caller, ids, expected_head, deadline).await;
    assert_eq!(
        &observed, expected_totals,
        "fresh follower bootstrapped from promoted pruned primary must serve exact MetricTotals"
    );
    drop(client);
    stop(&mut follower);
    assert_zero_authoritative_projection_rows(&fresh.database("follower"));
}

async fn wait_for_node_ready_client(voters: &Voters, id: u64, deadline: Instant) -> RiffDbClient {
    let step_deadline = deadline.min(Instant::now() + Duration::from_secs(120));
    loop {
        if let Some(client) = voters.fixture.try_client(name(id)).await {
            return client;
        }
        assert!(
            Instant::now() < step_deadline,
            "node {id} never became reachable within step deadline"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_for_primary_quorum_ready(
    voters: &Voters,
    id: u64,
    deadline: Instant,
) -> RiffDbClient {
    let step_deadline = deadline.min(Instant::now() + Duration::from_secs(120));
    let mut last_health = None;
    loop {
        if let Some(mut client) = voters.fixture.try_client(name(id)).await {
            let resp = client
                .health(
                    v1::HealthRequest {
                        request_id: Some(fresh_request_id()),
                    },
                    &voters.admin,
                )
                .await;
            if let Ok(ref ok) = resp
                && let Some(v1::health_response::Result::Authenticated(ref auth)) = ok.result
                && (auth.status == v1::HealthStatus::Ready as i32
                    || auth.status == v1::HealthStatus::Degraded as i32)
                && auth.components.iter().any(|c| {
                    c.component == v1::HealthComponentKind::Replication as i32
                        && c.replication
                            .as_ref()
                            .is_some_and(|r| r.role == v1::ReplicationRole::Primary as i32)
                })
            {
                return client;
            }
            last_health = Some(resp);
        }
        assert!(
            Instant::now() < step_deadline,
            "node {id} did not reach Primary health within step deadline (last_health={last_health:?})"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// ADR-0392 Decision 14 (`promoted-follower-serves-and-prunes`):
/// Covers BOTH `Continue` (lossless switchover) and `Fork` (automatic failover)
/// promotion after a replicated retention prune. In each mode, the promoted
/// follower serves exact projection rows, restarts cleanly over inherited V3
/// sources without rewriting source IDs, runs the source worker to publish
/// new sources and advance retention pruning further, and seeds a fresh
/// follower that serves exact projection rows.
// req: REC-003, PRJ-003, PRJ-004, REP-005, REP-006
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_follower_promoted_after_a_prune_serves_prunes_and_seeds_a_follower() {
    let contract = ticketdesk_v2_with_projection();
    let ids = metric_ids(&contract);
    let deadline = Instant::now() + 10 * GROUP_TIMEOUT;

    // -------------------------------------------------------------------------
    // Part 1: `Continue` (lossless switchover) promotion after a replicated prune
    // -------------------------------------------------------------------------
    {
        let mut voters = Voters::prepare(0x91).await;
        configure_retention_on_all(&voters, 4, 256);
        voters.form(&[], deadline).await;

        let mut p_client = voters.fixture.client(name(1)).await;
        retire_non_member_hold(&voters, &mut p_client).await;
        deploy_ticketdesk_v2(&mut p_client, &voters.admin, &contract).await;
        let caller = create_metric_caller(&mut p_client, &voters.admin, &ids, 91).await;
        let tracked_head1 = write_metric_batch(&mut p_client, &caller, "cont-p1", true, 5).await;
        let head1 = seal_extent_with_filler_metrics(&voters, 1, &caller, "cont-p1", true).await;
        wait_for_commit_pruned(
            &mut voters,
            1,
            &mut p_client,
            &caller,
            tracked_head1,
            deadline,
        )
        .await;
        applied_by_both(&voters, head1, deadline).await;

        let expected1 = BTreeMap::from([(1_u64, (50_i64, 5_i64)), (2_u64, (125_i64, 5_i64))]);
        let mut f2_client = voters.fixture.client(name(2)).await;
        assert_eq!(
            tracked_totals(
                &query_metric_totals(&mut f2_client, &caller, &ids, head1, deadline).await
            ),
            expected1
        );
        drop(p_client);
        drop(f2_client);

        // Switchover (`Continue`) from node 1 to node 2.
        let switched = switchover(&voters, 1, 2, fresh_request_id())
            .await
            .expect("switchover rpc")
            .expect("switchover accepted");
        assert_eq!(switched.designated_node_id, 2);

        // Node 2 serves exact projection rows immediately after Continue promotion.
        let mut n2 = wait_for_node_ready_client(&voters, 2, deadline).await;
        assert_eq!(
            tracked_totals(&query_metric_totals(&mut n2, &caller, &ids, head1, deadline).await),
            expected1
        );
        drop(n2);

        // Restart promoted node 2 cleanly (stopping sibling voters briefly so
        // auto-failover does not elect away from node 2 during its planned
        // restart): verifies startup/scrub validation accepts inherited
        // same-incarnation sources across the Continue epoch step.
        voters.stop(1);
        voters.stop(3);
        voters.stop(2);
        let pre_restart_locators = read_source_object_locators(&voters.fixture.database(name(2)));
        assert!(
            !pre_restart_locators.is_empty(),
            "Continue-promoted node 2 must hold inherited V3 source objects"
        );
        let pre_restart_retention =
            riffdb_storage_redb::RedbOfflineRetention::bind(voters.fixture.database(name(2)))
                .status()
                .expect("Continue-promoted node 2 retention status readable");
        assert!(
            pre_restart_retention.watermark_sequence >= tracked_head1,
            "Continue-promoted node 2 durable retention watermark {} must be >= tracked_head1 {}",
            pre_restart_retention.watermark_sequence,
            tracked_head1
        );
        let continue_lineage = primary_lineage(&voters, 2);
        assert_eq!(
            continue_lineage.history_incarnation(),
            voters.lineage.history_incarnation(),
            "Continue promotion preserves history_incarnation"
        );
        assert!(
            continue_lineage.leadership_epoch() > voters.lineage.leadership_epoch(),
            "Continue promotion advances leadership_epoch"
        );
        voters.start(2, &[]);
        voters.start(1, &[]);
        voters.start(3, &[]);
        let mut n2 = wait_for_primary_quorum_ready(&voters, 2, deadline).await;
        // Re-read lineage after restart in case re-designation stepped the epoch.
        let continue_epoch_after_restart = {
            let health = n2
                .health(
                    v1::HealthRequest {
                        request_id: Some(fresh_request_id()),
                    },
                    &voters.admin,
                )
                .await
                .unwrap();
            let Some(v1::health_response::Result::Authenticated(auth)) = health.result else {
                panic!("authenticated health expected");
            };
            auth.database_lineage.unwrap().leadership_epoch
        };
        let bootstrap_lineage = riffdb_storage_api::ChangelogLineageV3::new_with_catalog(
            continue_lineage.database_id(),
            continue_lineage.history_incarnation(),
            riffdb_types::LeadershipEpochV1::new(continue_epoch_after_restart).unwrap(),
            continue_lineage.catalog_digest(),
        )
        .unwrap();

        // Write more commits on promoted node 2; its source worker must
        // republish incrementally over the inherited Continue source and prune
        // strictly past the pre-promotion head.
        let tracked_head2 = write_metric_batch(&mut n2, &caller, "cont-p2", false, 5).await;
        let head2 = seal_extent_with_filler_metrics(&voters, 2, &caller, "cont-p2", false).await;
        wait_for_commit_pruned(&mut voters, 2, &mut n2, &caller, tracked_head2, deadline).await;
        let expected2 = BTreeMap::from([(1_u64, (100_i64, 10_i64)), (2_u64, (250_i64, 10_i64))]);
        let full_expected2 = query_metric_totals(&mut n2, &caller, &ids, head2, deadline).await;
        assert_eq!(tracked_totals(&full_expected2), expected2);
        drop(n2);

        // Seed a brand-new empty follower from Continue-promoted pruned node 2.
        let replication_token =
            std::fs::read_to_string(voters.fixture.root().join("replication.token")).unwrap();
        bootstrap_fresh_follower_and_verify(
            FreshFollowerSource {
                endpoint: &voters.fixture.endpoint(name(2)),
                lineage: bootstrap_lineage,
                replication_token: &replication_token,
            },
            &caller,
            &ids,
            head2,
            &full_expected2,
            deadline,
        )
        .await;

        for id in [1, 2, 3] {
            voters.stop(id);
        }
        let post_locators = read_source_object_locators(&voters.fixture.database(name(2)));
        assert!(
            post_locators
                .iter()
                .any(|(inc, ord)| *inc == continue_lineage.history_incarnation()
                    && *ord
                        > pre_restart_locators
                            .iter()
                            .map(|(_, o)| *o)
                            .max()
                            .unwrap_or(0)),
            "Continue-promoted node 2 must allocate a higher ordinal in the same incarnation: pre={pre_restart_locators:?} post={post_locators:?}"
        );
    }

    // -------------------------------------------------------------------------
    // Part 2: `Fork` (automatic failover) promotion after a replicated prune
    // -------------------------------------------------------------------------
    {
        let mut voters = Voters::prepare(0x92).await;
        configure_retention_on_all(&voters, 4, 256);
        voters.form(&[], deadline).await;

        let mut p_client = voters.fixture.client(name(1)).await;
        retire_non_member_hold(&voters, &mut p_client).await;
        deploy_ticketdesk_v2(&mut p_client, &voters.admin, &contract).await;
        let caller = create_metric_caller(&mut p_client, &voters.admin, &ids, 92).await;
        let tracked_head1 = write_metric_batch(&mut p_client, &caller, "fork-p1", true, 5).await;
        let head1 = seal_extent_with_filler_metrics(&voters, 1, &caller, "fork-p1", true).await;
        wait_for_commit_pruned(
            &mut voters,
            1,
            &mut p_client,
            &caller,
            tracked_head1,
            deadline,
        )
        .await;
        applied_by_both(&voters, head1, deadline).await;
        super::fences::followers_hold_primary_tail(&voters, deadline).await;
        drop(p_client);

        // Kill primary node 1 to trigger automatic `Fork` failover.
        voters.kill(1);
        let pre_fork_locators =
            read_published_source_object_locators(&voters.fixture.database(name(1)));
        assert!(
            !pre_fork_locators.is_empty(),
            "primary must have published V3 sources before prune"
        );
        let (designee, _) = await_designee(&voters, None, deadline);
        let expected1 = BTreeMap::from([(1_u64, (50_i64, 5_i64)), (2_u64, (125_i64, 5_i64))]);

        let mut d_client = wait_for_node_ready_client(&voters, designee, deadline).await;
        assert_eq!(
            tracked_totals(
                &query_metric_totals(&mut d_client, &caller, &ids, head1, deadline).await
            ),
            expected1
        );
        drop(d_client);

        // Restart Fork-promoted designee and inspect its lineage & inherited sources.
        voters.stop(designee);
        let fork_lineage = primary_lineage(&voters, designee);
        assert!(
            fork_lineage.history_incarnation() > voters.lineage.history_incarnation(),
            "Fork promotion must mint a new history_incarnation"
        );
        let all_designee_locators =
            read_source_object_locators(&voters.fixture.database(name(designee)));
        let inherited_preserved = pre_fork_locators
            .iter()
            .all(|loc| all_designee_locators.contains(loc));
        let rolled_over_to_fresh_fork_source =
            all_designee_locators.contains(&(fork_lineage.history_incarnation(), 1));
        assert!(
            !pre_fork_locators.is_empty()
                && (inherited_preserved || rolled_over_to_fresh_fork_source)
                && all_designee_locators.iter().all(|(inc, ord)| {
                    *inc == voters.lineage.history_incarnation()
                        || (*inc == fork_lineage.history_incarnation() && *ord >= 1)
                }),
            "ADR-0392 D14: Fork promotion must preserve inherited V3 source IDs verbatim under predecessor incarnation {} without rewriting (pre_fork={pre_fork_locators:?} all={all_designee_locators:?})",
            voters.lineage.history_incarnation()
        );
        assert_eq!(
            read_sidecar_binding(&voters.fixture.database(name(designee))).history_incarnation(),
            fork_lineage.history_incarnation(),
            "ADR-0392 D9: Fork promotion must rewrite `<db>.derived` sidecar binding to the new incarnation"
        );

        voters.start(designee, &[]);
        // Restart deposed node 1 so its registered follower retention hold
        // advances with the new primary's commits instead of pinning retention
        // at the pre-fork frontier `head1`.
        voters.start(1, &[]);
        let mut d_client = wait_for_primary_quorum_ready(&voters, designee, deadline).await;
        {
            let mut n1_client = wait_for_node_ready_client(&voters, 1, deadline).await;
            let _ = query_metric_totals(&mut n1_client, &caller, &ids, head1, deadline).await;
        }
        let fork_epoch_after_restart = {
            let health = d_client
                .health(
                    v1::HealthRequest {
                        request_id: Some(fresh_request_id()),
                    },
                    &voters.admin,
                )
                .await
                .unwrap();
            let Some(v1::health_response::Result::Authenticated(auth)) = health.result else {
                panic!("authenticated health expected");
            };
            auth.database_lineage.unwrap().leadership_epoch
        };
        let bootstrap_fork_lineage = riffdb_storage_api::ChangelogLineageV3::new_with_catalog(
            fork_lineage.database_id(),
            fork_lineage.history_incarnation(),
            riffdb_types::LeadershipEpochV1::new(fork_epoch_after_restart).unwrap(),
            fork_lineage.catalog_digest(),
        )
        .unwrap();

        // Write more commits on Fork-promoted designee; its source worker must
        // publish new sources starting at Next(1) in the new incarnation and
        // advance retention pruning further.
        let tracked_head2 = write_metric_batch(&mut d_client, &caller, "fork-p2", false, 5).await;
        let head2 =
            seal_extent_with_filler_metrics(&voters, designee, &caller, "fork-p2", false).await;
        wait_for_commit_pruned(
            &mut voters,
            designee,
            &mut d_client,
            &caller,
            tracked_head2,
            deadline,
        )
        .await;
        let expected2 = BTreeMap::from([(1_u64, (100_i64, 10_i64)), (2_u64, (250_i64, 10_i64))]);
        let full_expected2 =
            query_metric_totals(&mut d_client, &caller, &ids, head2, deadline).await;
        assert_eq!(tracked_totals(&full_expected2), expected2);
        drop(d_client);

        // Seed a brand-new empty follower from Fork-promoted pruned designee.
        let replication_token =
            std::fs::read_to_string(voters.fixture.root().join("replication.token")).unwrap();
        bootstrap_fresh_follower_and_verify(
            FreshFollowerSource {
                endpoint: &voters.fixture.endpoint(name(designee)),
                lineage: bootstrap_fork_lineage,
                replication_token: &replication_token,
            },
            &caller,
            &ids,
            head2,
            &full_expected2,
            deadline,
        )
        .await;

        voters.stop(1);
        voters.stop(designee);
        voters.stop(5 - designee);
        let post_fork_locators =
            read_source_object_locators(&voters.fixture.database(name(designee)));
        assert!(
            post_fork_locators
                .iter()
                .any(|(inc, ord)| *inc == fork_lineage.history_incarnation() && *ord >= 1),
            "ADR-0392 D14: Fork-promoted primary must allocate new sources from Next(1) in the new incarnation: {post_fork_locators:?}"
        );
    }
}

/// ADR-0392 Decision 14 (`former-primary-reattaches-after-a-prune`):
/// A former primary re-attaches after a replicated prune via:
/// 1. Switchover at `S_handoff + 1` (`Continue`),
/// 2. Prefix resume across a `Fork` anchor at `T`,
/// 3. Suffix truncation across a `Fork` anchor with an unreleased write past `T`.
/// In all three paths it stops the source worker before follower apply,
/// rebinds/rebuilds `<db>.derived` from authoritative sources, acknowledges
/// new writes under D12, and serves exact projection rows.
// req: REC-003, PRJ-003, PRJ-004, REP-005, REP-006
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_former_primary_reattached_after_a_prune_rebuilds_and_acknowledges_after_replay() {
    let contract = ticketdesk_v2_with_projection();
    let ids = metric_ids(&contract);
    let deadline = Instant::now() + 12 * GROUP_TIMEOUT;

    // -------------------------------------------------------------------------
    // Path 1: Switchover at `S_handoff + 1` (`Continue`)
    // -------------------------------------------------------------------------
    {
        let mut voters = Voters::prepare(0x93).await;
        configure_retention_on_all(&voters, 4, 256);
        voters.form(&[], deadline).await;

        let mut p_client = voters.fixture.client(name(1)).await;
        retire_non_member_hold(&voters, &mut p_client).await;
        deploy_ticketdesk_v2(&mut p_client, &voters.admin, &contract).await;
        let caller = create_metric_caller(&mut p_client, &voters.admin, &ids, 93).await;
        let tracked_head1 = write_metric_batch(&mut p_client, &caller, "sw-p1", true, 5).await;
        let head1 = seal_extent_with_filler_metrics(&voters, 1, &caller, "sw-p1", true).await;
        wait_for_commit_pruned(
            &mut voters,
            1,
            &mut p_client,
            &caller,
            tracked_head1,
            deadline,
        )
        .await;
        applied_by_both(&voters, head1, deadline).await;
        drop(p_client);

        let switched = switchover(&voters, 1, 2, fresh_request_id())
            .await
            .expect("switchover rpc")
            .expect("switchover accepted");
        assert_eq!(switched.designated_node_id, 2);

        // Stop node 3 so ONLY re-attached former primary node 1 can supply quorum ack.
        voters.stop(3);
        let mut n2 = wait_for_primary_quorum_ready(&voters, 2, deadline).await;
        let head2 = invoke_metric(&mut n2, &caller, "UpdateMetric", "sw-after-1", 1, 15).await;
        let expected = BTreeMap::from([(1_u64, (65_i64, 6_i64)), (2_u64, (125_i64, 5_i64))]);
        let full_expected = query_metric_totals(&mut n2, &caller, &ids, head2, deadline).await;
        assert_eq!(tracked_totals(&full_expected), expected);
        drop(n2);

        let mut n1 = wait_for_node_ready_client(&voters, 1, deadline).await;
        assert_eq!(
            query_metric_totals(&mut n1, &caller, &ids, head2, deadline).await,
            full_expected,
            "former primary re-attached by switchover must serve exact MetricTotals"
        );
        drop(n1);

        voters.stop(1);
        voters.stop(2);
        assert_eq!(
            super::bootstrap::bootstrap_holds(&voters, 2),
            0,
            "switchover re-attachment must not require a bootstrap"
        );
        attached_in_incarnation_of(&voters, 1, 2, head2);
        assert_zero_authoritative_projection_rows(&voters.fixture.database(name(1)));
    }

    // -------------------------------------------------------------------------
    // Path 2: Prefix resume across a `Fork` anchor at `T` (in-place conversion)
    // -------------------------------------------------------------------------
    {
        let mut voters = Voters::prepare(0x94).await;
        configure_retention_on_all(&voters, 4, 256);
        let (points, path) = super::fences::acknowledged_points_environment(&voters);
        voters.form_with(&[(points, &path)], &[], deadline).await;

        let mut p_client = voters.fixture.client(name(1)).await;
        retire_non_member_hold(&voters, &mut p_client).await;
        deploy_ticketdesk_v2(&mut p_client, &voters.admin, &contract).await;
        let caller = create_metric_caller(&mut p_client, &voters.admin, &ids, 94).await;
        let tracked_head1 = write_metric_batch(&mut p_client, &caller, "pfx-p1", true, 5).await;
        let head1 = seal_extent_with_filler_metrics(&voters, 1, &caller, "pfx-p1", true).await;
        wait_for_commit_pruned(
            &mut voters,
            1,
            &mut p_client,
            &caller,
            tracked_head1,
            deadline,
        )
        .await;
        applied_by_both(&voters, head1, deadline).await;
        let held = super::fences::followers_acknowledge_primary_tail(&voters, deadline).await;
        drop(p_client);

        voters.kill(1);
        let before_instance = instance(&voters, 1);
        let stopped = primary_history(&voters, 1).tail();
        assert_eq!(
            (stopped.sequence().get(), stopped.history_hash().to_vec()),
            (held.1, held.2),
            "node 1 dies at the exact fork point both followers hold"
        );

        let (designee, _) = await_designee(&voters, None, deadline);
        let other = 5 - designee;
        expect_line(
            voters.node(other),
            &format!("{OBSERVED}\tfork-crossed"),
            deadline,
        );

        // Hold primary open until deposed so node 1 writes no frame before converting.
        voters.start(1, &[("RIFFDB_TEST_HOLD_PRIMARY_OPEN_UNTIL_DEPOSED", "1")]);
        let held_lines = until_exited(
            &mut voters,
            "held",
            &["deposed-", "follower-", "suffix-"],
            deadline,
        );
        assert!(
            held_lines.contains(&format!("{OBSERVED}\tprimary-open-held\tdeposed")),
            "node 1 must observe deposing designation before primary open: {held_lines:?}"
        );

        // Restart node 1: converts in place across the Fork anchor without bootstrap.
        voters.start(1, &[]);
        let _seen = observe_until(
            &voters,
            "deposed-crossed",
            &[
                "deposed-answer\tbehind",
                "deposed-answer\ttruncate",
                "deposed-answer\tdiverged",
                "rebuild-refused",
            ],
            deadline,
        );

        // Stop `other` so ONLY converted former primary node 1 can acknowledge writes.
        voters.stop(other);
        let mut d_client = wait_for_primary_quorum_ready(&voters, designee, deadline).await;
        let head2 =
            invoke_metric(&mut d_client, &caller, "UpdateMetric", "pfx-after-1", 2, 30).await;
        let expected = BTreeMap::from([(1_u64, (50_i64, 5_i64)), (2_u64, (155_i64, 6_i64))]);
        let full_expected =
            query_metric_totals(&mut d_client, &caller, &ids, head2, deadline).await;
        assert_eq!(tracked_totals(&full_expected), expected);
        drop(d_client);

        let mut n1 = wait_for_node_ready_client(&voters, 1, deadline).await;
        assert_eq!(
            query_metric_totals(&mut n1, &caller, &ids, head2, deadline).await,
            full_expected,
            "former primary re-attached across Fork anchor must serve exact MetricTotals"
        );
        drop(n1);

        voters.stop(1);
        voters.stop(designee);
        assert_eq!(
            instance(&voters, 1),
            before_instance,
            "in-place Fork re-attachment keeps store instance identity"
        );
        assert_eq!(
            super::bootstrap::bootstrap_holds(&voters, designee),
            0,
            "in-place Fork re-attachment needs no bootstrap"
        );
        attached_in_incarnation_of(&voters, 1, designee, head2);
        assert_eq!(
            read_sidecar_binding(&voters.fixture.database(name(1))).history_incarnation(),
            primary_lineage(&voters, designee).history_incarnation(),
            "ADR-0392 D9: Fork-anchor demotion must bind `<db>.derived` to designee incarnation"
        );
        assert_zero_authoritative_projection_rows(&voters.fixture.database(name(1)));
    }

    // -------------------------------------------------------------------------
    // Path 3: Suffix truncation across a `Fork` anchor with unreleased write past T
    // -------------------------------------------------------------------------
    {
        let mut voters = Voters::prepare(0x95).await;
        configure_retention_on_all(&voters, 4, 256);
        let stream = voters.fixture.root().join("stream.hold");
        let stream_path = stream.to_str().unwrap().to_owned();
        let held = [("RIFFDB_TEST_STREAM_HOLD", stream_path.as_str())];
        voters.form_each(&[], [&held, &held], deadline).await;

        let mut p_client = voters.fixture.client(name(1)).await;
        retire_non_member_hold(&voters, &mut p_client).await;
        deploy_ticketdesk_v2(&mut p_client, &voters.admin, &contract).await;
        let caller = create_metric_caller(&mut p_client, &voters.admin, &ids, 95).await;
        let tracked_head1 = write_metric_batch(&mut p_client, &caller, "trn-p1", true, 5).await;
        let head1 = seal_extent_with_filler_metrics(&voters, 1, &caller, "trn-p1", true).await;
        wait_for_commit_pruned(
            &mut voters,
            1,
            &mut p_client,
            &caller,
            tracked_head1,
            deadline,
        )
        .await;
        applied_by_both(&voters, head1, deadline).await;
        super::fences::followers_hold_primary_tail(&voters, deadline).await;

        // Hold both follower streams and commit an unreleased Metric write past T on node 1.
        // This advances node 1's store AND `<db>.derived` projection frontier past T.
        std::fs::write(&stream, b"").unwrap();
        invoke_metric_unreleased(&mut p_client, &caller, "trn-unreleased-1", 1, 999).await;
        drop(p_client);
        for id in [2, 3] {
            expect_line(
                voters.node(id),
                &format!("{OBSERVED}\tstream-held\t"),
                deadline,
            );
        }
        voters.kill(1);
        voters.kill(2);
        voters.kill(3);
        std::fs::remove_file(&stream).unwrap();

        voters.start(2, &[]);
        voters.start(3, &[]);
        let (designee, _) = await_designee(&voters, None, deadline);
        let other = 5 - designee;
        expect_line(
            voters.node(other),
            &format!("{OBSERVED}\tfork-crossed"),
            deadline,
        );

        // Restart deposed node 1: receives TRUNCATE_SUFFIX, truncates suffix,
        // rebinds/rebuilds `<db>.derived` from authoritative sources, and follows.
        voters.start(1, &[]);
        let seen = observe_until(
            &voters,
            "rebuilt",
            &[
                "deposed-answer\tanchor",
                "deposed-answer\tbehind",
                "deposed-answer\tdiverged",
                "rebuild-refused",
                "suffix-intent\tInPlace",
            ],
            deadline,
        );
        assert!(
            seen.contains(&format!("{OBSERVED}\tdeposed-answer\ttruncate")),
            "node 1 must observe TRUNCATE_SUFFIX: {seen:?}"
        );

        // Stop `other` so ONLY re-attached node 1 can acknowledge writes.
        voters.stop(other);
        let mut d_client = wait_for_primary_quorum_ready(&voters, designee, deadline).await;
        let head2 =
            invoke_metric(&mut d_client, &caller, "UpdateMetric", "trn-after-1", 1, 40).await;
        let expected = BTreeMap::from([(1_u64, (90_i64, 6_i64)), (2_u64, (125_i64, 5_i64))]);
        let full_expected =
            query_metric_totals(&mut d_client, &caller, &ids, head2, deadline).await;
        assert_eq!(tracked_totals(&full_expected), expected);
        drop(d_client);

        let mut n1 = wait_for_node_ready_client(&voters, 1, deadline).await;
        assert_eq!(
            query_metric_totals(&mut n1, &caller, &ids, head2, deadline).await,
            full_expected,
            "former primary re-attached after suffix truncation must rebuild and serve exact MetricTotals"
        );
        drop(n1);

        voters.stop(1);
        voters.stop(designee);
        assert!(
            no_suffix_intent(&voters, 1),
            "suffix intent must be cleared"
        );
        attached_in_incarnation_of(&voters, 1, designee, head2);
        assert_eq!(
            read_sidecar_binding(&voters.fixture.database(name(1))).history_incarnation(),
            primary_lineage(&voters, designee).history_incarnation(),
            "ADR-0392 D9/D14: re-attached former primary sidecar binding must match successor incarnation after TRUNCATE_SUFFIX"
        );
        assert_zero_authoritative_projection_rows(&voters.fixture.database(name(1)));
    }
}
