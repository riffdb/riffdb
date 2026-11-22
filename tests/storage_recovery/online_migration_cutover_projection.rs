//! An online contract migration whose successor adds a history-derived
//! projection, so the stage must rebuild it, while application writes keep
//! reaching the stage as catch-up deltas (`MIG-022`, `MIG-023`), over real
//! daemons.
//!
//! The stage rebuilds the new projection from history and must carry it
//! forward with every catch-up delta, so that at cutover it is exactly the
//! projection of all history through the cutover point. An attached follower
//! stages the same rebuild under the same deltas and must cut over with it.
//! Nothing here waits on a timer: every step is a barrier marker, an RPC
//! result, or a bounded poll of one.

use super::*;

const LINEAGE: &str = "OnlineCutoverRebuiltProjection";

const V1: &str = r#"
contract OnlineCutoverRebuiltProjection version 1 {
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
    frontier transactionally_ordered
  }
}
"#;

/// Keeps `RowTotals` (rebound) and adds `RowLedger` over the same, already
/// recorded event, so the plan carries a `RebuildProjection` step for it.
const V2: &str = r#"
contract OnlineCutoverRebuiltProjection version 2 {
  entity Row {
    key (id: u64)
    field value: i64
    field doubled: i64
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
    set row.doubled = value + value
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
    overwrite row.doubled = value + value
    emit RowSaved { id: id, value: value }
    return RowUpdatedOutcome { id: id }
  }

  projection RowTotals {
    source event RowSaved
    key (id)
    measure total = sum(value)
    frontier transactionally_ordered
  }

  projection RowLedger {
    source event RowSaved
    key (id)
    measure total = sum(value)
    measure saves = count()
    frontier transactionally_ordered
  }
}
"#;

const MIGRATION: &str = r#"
migration OnlineCutoverRebuiltProjection from 1 to 2 {
  transform Row {
    set doubled = old.value + old.value
  }
}
"#;

const SEED_ROWS: u64 = 40;
const MIN_WRITER_ROUNDS: u64 = 24;
const PROJECTION_PAGE: u32 = 100;
const PROJECTION_WAIT: Duration = Duration::from_secs(5);

/// One `RowSaved` event per successful command: `(id, value)`.
type EventLog = Vec<(u64, i64)>;

/// `id -> (sum(value), count())`, recomputed from the client-side event log.
fn recompute(events: &[(u64, i64)]) -> std::collections::BTreeMap<u64, (i64, i64)> {
    let mut expected = std::collections::BTreeMap::new();
    for (id, value) in events {
        let entry = expected.entry(*id).or_insert((0_i64, 0_i64));
        entry.0 += *value;
        entry.1 += 1;
    }
    expected
}

async fn exec_row(
    client: &mut RiffDbClient,
    meta: &CallMetadata,
    command: &str,
    id: u64,
    value: i64,
) -> u64 {
    let seq = NEXT_REQ_SEQ.fetch_add(1, Ordering::Relaxed);
    let idem = format!("rebuilt-projection-{command}-{id}-{seq}");
    let resp = client
        .execute(
            v1::ExecuteCommandRequest {
                request_id: next_request_id(),
                command_name: command.into(),
                expected_contract_version: None,
                input: Some(record_val(vec![
                    ("idempotency_key", str_val(&idem)),
                    ("id", u64_val(id)),
                    ("value", i64_val(value)),
                ])),
            },
            meta,
        )
        .await
        .unwrap_or_else(|e| panic!("{command}({id}) failed during online migration: {e:?}"));
    assert!(resp.commit_sequence > 0);
    resp.commit_sequence
}

fn integer_value(value: Option<&v1::Value>) -> Option<i64> {
    match value.and_then(|value| value.kind.as_ref()) {
        Some(v1::value::Kind::I64Value(v)) => Some(*v),
        Some(v1::value::Kind::U64Value(v)) => i64::try_from(*v).ok(),
        _ => None,
    }
}

fn frontier_sequence(frontier: Option<&v1::FrontierPosition>) -> Option<u64> {
    match frontier.and_then(|frontier| frontier.position.as_ref()) {
        Some(v1::frontier_position::Position::AppliedThrough(sequence)) => Some(*sequence),
        _ => None,
    }
}

/// Reads every row of one projection at or beyond `through`, as
/// `id -> measures` in `measures` order, paging with the projection's cursor.
async fn read_projection(
    client: &mut RiffDbClient,
    meta: &CallMetadata,
    projection_id: u32,
    through: u64,
    measures: &[(&str, u32)],
    node: &str,
) -> std::collections::BTreeMap<u64, Vec<i64>> {
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    let mut rows = std::collections::BTreeMap::new();
    let mut cursor: Option<Vec<u8>> = None;
    let mut fence_frontier: Option<u64> = None;
    loop {
        let resp = client
            .query_projection(
                v1::QueryProjectionRequest {
                    request_id: next_request_id(),
                    contract: Some(v1::ContractSelection {
                        selection: Some(v1::contract_selection::Selection::Active(v1::Unit {})),
                    }),
                    projection_id,
                    leading_components: Vec::new(),
                    required_sequence: Some(through),
                    wait_nanos: u64::try_from(PROJECTION_WAIT.as_nanos()).expect("wait nanos"),
                    page: Some(v1::PageRequest {
                        limit: Some(PROJECTION_PAGE),
                        cursor: cursor.clone(),
                    }),
                },
                meta,
            )
            .await
            .unwrap_or_else(|e| panic!("QueryProjection({projection_id}) failed: {e:?}"));
        let ready = match resp.result {
            Some(v1::query_projection_response::Result::Ready(ready)) => ready,
            Some(v1::query_projection_response::Result::WaitTimedOut(_)) if cursor.is_none() => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "{node}: projection {projection_id} never reached sequence {through}"
                );
                continue;
            }
            Some(v1::query_projection_response::Result::Degraded(degraded))
                if cursor.is_none()
                    && matches!(
                        degraded.reason.as_ref().and_then(|r| r.reason.as_ref()),
                        Some(
                            v1::projection_unavailable_reason::Reason::Building(_)
                                | v1::projection_unavailable_reason::Reason::Rebuilding(_)
                        )
                    ) =>
            {
                assert!(
                    std::time::Instant::now() < deadline,
                    "{node}: projection {projection_id} stayed degraded: {degraded:?}"
                );
                tokio::task::yield_now().await;
                continue;
            }
            other => panic!("{node}: projection {projection_id} is not ready: {other:?}"),
        };
        let frontier = frontier_sequence(ready.frontier.as_ref())
            .unwrap_or_else(|| panic!("projection {projection_id} frontier: {ready:?}"));
        assert!(
            frontier >= through,
            "projection {projection_id} at {frontier} < {through}"
        );
        if let Some(first) = fence_frontier {
            assert_eq!(
                first, frontier,
                "pages of projection {projection_id} share one fence"
            );
        }
        fence_frontier = Some(frontier);
        let page = ready.data.expect("projection page");
        for item in page.items {
            let id = match item.group.first().and_then(|value| value.kind.as_ref()) {
                Some(v1::value::Kind::U64Value(id)) => *id,
                _ => panic!("projection {projection_id} group: {item:?}"),
            };
            let record = item.values.clone().expect("projection values");
            let values = measures
                .iter()
                .map(|(name, field_id)| {
                    integer_value(
                        record
                            .fields
                            .iter()
                            .find(|field| field.field_id == Some(*field_id))
                            .and_then(|field| field.value.as_ref()),
                    )
                    .unwrap_or_else(|| panic!("measure {name} of projection row {item:?}"))
                })
                .collect::<Vec<_>>();
            assert!(
                rows.insert(id, values).is_none(),
                "duplicate projection row {id}"
            );
        }
        match page.next_cursor {
            Some(next) => cursor = Some(next),
            None => return rows,
        }
    }
}

fn projection_named<'a>(
    bundle: &'a riffdb_contract_ir::ContractBundle,
    name: &str,
) -> &'a riffdb_contract_ir::ProjectionPlan {
    bundle
        .projections()
        .iter()
        .find(|projection| projection.name() == name)
        .unwrap_or_else(|| panic!("projection {name}"))
}

fn projection_id_named(bundle: &riffdb_contract_ir::ContractBundle, name: &str) -> u32 {
    projection_named(bundle, name).projection_id().get()
}

/// The response field identity of each named measure of one projection.
fn measure_fields<'a>(
    bundle: &riffdb_contract_ir::ContractBundle,
    projection: &str,
    names: &[&'a str],
) -> Vec<(&'a str, u32)> {
    let plan = projection_named(bundle, projection);
    names
        .iter()
        .map(|name| {
            let field = plan
                .measures()
                .iter()
                .map(|measure| measure.field())
                .find(|field| field.name() == *name)
                .unwrap_or_else(|| panic!("measure {name} of {projection}"));
            (*name, field.id().get())
        })
        .collect()
}

async fn assert_projections_match_history(
    client: &mut RiffDbClient,
    meta: &CallMetadata,
    candidate: &riffdb_contract_ir::ContractBundle,
    through: u64,
    events: &[(u64, i64)],
    node: &str,
) {
    let expected = recompute(events);
    let ledger = read_projection(
        client,
        meta,
        projection_id_named(candidate, "RowLedger"),
        through,
        &measure_fields(candidate, "RowLedger", &["total", "saves"]),
        node,
    )
    .await;
    let expected_ledger = expected
        .iter()
        .map(|(id, (total, saves))| (*id, vec![*total, *saves]))
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(
        ledger, expected_ledger,
        "{node}: rebuilt RowLedger must equal the recomputation of all history"
    );
    let totals = read_projection(
        client,
        meta,
        projection_id_named(candidate, "RowTotals"),
        through,
        &measure_fields(candidate, "RowTotals", &["total"]),
        node,
    )
    .await;
    let expected_totals = expected
        .iter()
        .map(|(id, (total, _))| (*id, vec![*total]))
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(
        totals, expected_totals,
        "{node}: rebound RowTotals must equal the recomputation of all history"
    );
}

/// Waits for the stage's first cutover attempt, or fails with the terminal
/// migration operation if the migration ends before reaching one.
async fn wait_for_first_cutover_attempt(
    client: &mut RiffDbClient,
    meta: &CallMetadata,
    operation: ContractMigrationOperationId,
    barrier_dir: &Path,
) {
    let target = barrier_dir.join("reached.SlowPermitAcquired");
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    while !target.exists() {
        let resp = client
            .get_contract_migration_operation(
                v1::GetContractMigrationOperationRequest {
                    request_id: next_request_id(),
                    operation_id: operation.as_bytes().to_vec(),
                },
                meta,
            )
            .await
            .expect("GetContractMigrationOperation");
        if let Some(v1::get_contract_migration_operation_response::Result::Found(op)) = resp.result
            && matches!(
                v1::ContractMigrationPhase::try_from(op.phase),
                Ok(v1::ContractMigrationPhase::FailedClosed
                    | v1::ContractMigrationPhase::FailedRolledBack)
            )
        {
            panic!("online migration failed before its first cutover attempt: {op:?}");
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for the first cutover attempt"
        );
        tokio::task::yield_now().await;
    }
}

// req: MIG-022, MIG-023
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn online_migration_rebuilding_a_projection_converges_under_catch_up_deltas_on_primary_and_follower()
 {
    let fixture = ClusterFixture::new("rebuilt-projection");
    let mut init_proc = fixture.start("primary", None);
    fixture.stop(&mut init_proc);

    let (lineage, admin_meta) = fixture.seed_primary_bootstrap();
    let barrier_dir = fixture.root.path().join("rebuilt-projection-barriers");
    fs::create_dir_all(&barrier_dir).expect("create barrier dir");
    // The first cutover attempt takes one permit and keeps it until released,
    // so a write is guaranteed to land after the stage converged once.
    let mut primary =
        fixture.start_cutover_fixture(&barrier_dir, &[("RIFFDB_CUTOVER_HOLD_SLOW_PERMIT", "1")]);
    let mut admin_client = fixture.client("primary").await;

    deploy_contract_source(&mut admin_client, &admin_meta, V1).await;
    let repl_token = fixture
        .create_replication_capability(&mut admin_client, &admin_meta)
        .await;
    fixture.configure_follower(lineage, &repl_token);

    let parent_raw = compile_contract_source(V1).expect("compile v1");
    let cand_raw = compile_contract_successor(V2, &parent_raw).expect("compile v2");
    let mig_raw = compile_migration_source(MIGRATION, &parent_raw, &cand_raw).expect("compile mig");
    let cand_bytes = cand_raw.canonical_bytes().to_vec();
    let parent_val = ValidatedContractBundle::from_compiler_bundle(parent_raw.clone()).expect("v1");
    let cand_val = ValidatedContractBundle::from_compiler_bundle(cand_raw.clone()).expect("v2");
    let plan = ValidatedMigrationPlan::from_artifacts(parent_val, cand_val, mig_raw).expect("plan");
    let ledger_id = riffdb_types::ProjectionId::new(projection_id_named(&cand_raw, "RowLedger"))
        .expect("ledger id");
    let totals_id = riffdb_types::ProjectionId::new(projection_id_named(&cand_raw, "RowTotals"))
        .expect("totals id");
    assert!(
        plan.rebuilt_projections().contains(&ledger_id)
            && !plan.rebuilt_projections().contains(&totals_id),
        "the plan must rebuild RowLedger and rebind RowTotals"
    );
    let mig_bytes = plan.canonical_migration_bundle().to_vec();

    let app_meta = create_union_capability(
        &mut admin_client,
        &admin_meta,
        LINEAGE,
        &parent_raw,
        &cand_raw,
        0x43,
    )
    .await;

    let mut events: EventLog = Vec::new();
    let mut app_client = fixture.client("primary").await;
    for id in 1_u64..=SEED_ROWS {
        exec_row(&mut app_client, &app_meta, "SaveRow", id, (id as i64) * 3).await;
        events.push((id, (id as i64) * 3));
    }

    let mut follower = fixture.start("follower", Some("follower"));
    let mut follower_client = fixture.client("follower").await;
    wait_until_entity_present(&mut follower_client, &app_meta, 1, SEED_ROWS, &[2]).await;

    // A continuous writer across the whole migration: new rows and updates of
    // seeded rows, every one emitting the event both projections fold.
    let stop_writer = Arc::new(AtomicBool::new(false));
    let writer_stop = Arc::clone(&stop_writer);
    let writer_meta = app_meta.clone();
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let mut writer_client = fixture.client("primary").await;
    let writer = tokio::spawn(async move {
        let mut log: EventLog = Vec::new();
        let mut started = Some(started_tx);
        let mut rounds = 0_u64;
        let mut next_id = 1_000_u64;
        let mut update_id = 1_u64;
        while !writer_stop.load(Ordering::Acquire) || rounds < MIN_WRITER_ROUNDS {
            let value = (next_id % 97) as i64;
            exec_row(&mut writer_client, &writer_meta, "SaveRow", next_id, value).await;
            log.push((next_id, value));
            let value = ((update_id * 7 + rounds) % 50) as i64;
            exec_row(
                &mut writer_client,
                &writer_meta,
                "UpdateRow",
                update_id,
                value,
            )
            .await;
            log.push((update_id, value));
            next_id += 1;
            update_id = update_id % SEED_ROWS + 1;
            rounds += 1;
            if rounds >= 4
                && let Some(tx) = started.take()
            {
                let _ = tx.send(());
            }
            tokio::task::yield_now().await;
        }
        log
    });
    started_rx.await.expect("writer active");

    let operation = operation_id(0x53);
    let apply = admin_client
        .apply_contract_migration(
            v1::ApplyContractMigrationRequest {
                request_id: next_request_id(),
                operation_id: operation.as_bytes().to_vec(),
                candidate_bundle: cand_bytes,
                migration_bundle: mig_bytes,
                confirmation: v1::ContractMigrationApplyConfirmation::AllowApplyContractMigration
                    as i32,
                confirmed_migration_hash: plan.migration_bundle_hash().as_bytes().to_vec(),
                offline: false,
            },
            &app_meta,
        )
        .await
        .expect("ApplyContractMigration accepted online");
    assert_eq!(
        apply.disposition,
        v1::ContractMigrationStartDisposition::Accepted as i32
    );

    // The stage has snapshotted, rebuilt RowLedger and replayed catch-up
    // deltas by the first cutover attempt; this write lands after it, on v1.
    wait_for_first_cutover_attempt(&mut admin_client, &app_meta, operation, &barrier_dir).await;
    exec_row(&mut app_client, &app_meta, "UpdateRow", 7, 555).await;
    events.push((7, 555));
    assert_eq!(active_contract_version(&mut app_client, &app_meta).await, 1);
    release_barrier_file(&barrier_dir, "release.SlowPermit");

    let terminal = wait_for_migration_terminal(&mut admin_client, &app_meta, operation).await;
    assert_eq!(
        terminal.phase,
        v1::ContractMigrationPhase::Succeeded as i32,
        "online migration rebuilding a projection must cut over; got {terminal:?}"
    );
    stop_writer.store(true, Ordering::Release);
    let writer_log = writer
        .await
        .expect("continuous writer must finish with zero client errors");
    events.extend(writer_log);

    assert_eq!(active_contract_version(&mut app_client, &app_meta).await, 2);
    let last_id = 9_000_u64;
    let through = exec_row(&mut app_client, &app_meta, "SaveRow", last_id, 11).await;
    events.push((last_id, 11));

    assert_projections_match_history(
        &mut app_client,
        &app_meta,
        &cand_raw,
        through,
        &events,
        "primary",
    )
    .await;

    wait_until_entity_present(&mut follower_client, &app_meta, 1, last_id, &[2]).await;
    assert_eq!(
        active_contract_version(&mut follower_client, &app_meta).await,
        2,
        "attached follower must cut over to v2"
    );
    // The follower's own stage rebuilt RowLedger under the same catch-up
    // deltas and cut over on the replicated cutover frame. A follower serves
    // no projection query in this configuration, before or after a migration,
    // so its leg is proven by cutover and by every row matching the primary.
    for id in recompute(&events).into_keys() {
        let on_primary = read_row_i64_fields(&mut app_client, &app_meta, id, &[2, 3])
            .await
            .unwrap_or_else(|| panic!("row {id} must exist on the v2 primary"));
        assert_eq!(on_primary[1], on_primary[0] * 2, "row {id} on the primary");
        let on_follower = read_row_i64_fields(&mut follower_client, &app_meta, id, &[2, 3]).await;
        assert_eq!(
            on_follower,
            Some(on_primary),
            "follower row {id} must match the primary after cutover"
        );
    }

    fixture.stop(&mut follower);
    fixture.stop(&mut primary);
}

/// v2 with `RowTotals` redefined under its own name (sum plus count) and no
/// other projection.
fn redefined_totals_successor() -> String {
    let ledger = "  projection RowLedger {\n    source event RowSaved\n    key (id)\n    \
                  measure total = sum(value)\n    measure saves = count()\n    \
                  frontier transactionally_ordered\n  }\n";
    let source = V2.replace(ledger, "").replace(
        "    measure total = sum(value)\n    frontier",
        "    measure total = sum(value)\n    measure saves = count()\n    frontier",
    );
    assert!(!source.contains("RowLedger") && source.contains("measure saves"));
    source
}

/// A projection the successor redefines under its own name keeps its stable
/// ID but changes plan hash, so its `ProjectionIdentity` differs from the
/// predecessor's: no predecessor generation can be found under it on a stage.
/// The migration compiler refuses the redefinition outright, with or without
/// retiring the old definition, so no plan can rebuild it and no stage is ever
/// created; only a projection new to the successor is rebuilt.
// req: MIG-014
#[test]
fn a_projection_redefined_under_its_name_has_a_new_identity_and_no_migration_plan() {
    let parent = compile_contract_source(V1).expect("compile v1");
    let candidate =
        compile_contract_successor(&redefined_totals_successor(), &parent).expect("compile v2");
    let old = projection_named(&parent, "RowTotals");
    let new = projection_named(&candidate, "RowTotals");
    assert_eq!(old.projection_id(), new.projection_id());
    assert_ne!(
        old.plan_hash(),
        new.plan_hash(),
        "a redefined fold must change the projection identity"
    );
    for migration in [
        MIGRATION.to_owned(),
        MIGRATION.replace(
            "  transform Row {",
            "  retire projection RowTotals\n  transform Row {",
        ),
    ] {
        let refused = compile_migration_source(&migration, &parent, &candidate)
            .expect_err("a projection redefined under its name must not migrate");
        assert!(
            format!("{refused:?}").contains("UnsupportedMigrationStep"),
            "unexpected refusal: {refused:?}"
        );
    }
}
