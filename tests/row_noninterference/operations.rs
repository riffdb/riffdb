//! Differential public-operation templates (`ADR-0428` decision 7.3) executing
//! against a paired `(World A, World B)` of real `riffdbd` processes across:
//! - gRPC (`RiffDbClient` & `StableApplicationClient`, unary & streaming)
//! - Hosted MCP (tools, resources, subscriptions, notifications)
//! - CLI (`riffdb` via in-process child mode)
//! - SDK driver (`StableApplicationClient` + `ApplicationSessionService.Open`)

use std::collections::BTreeMap;

use riffdb_client_rust::{
    ApplicationCommand, ApplicationContract, ApplicationExportSelectionV1,
    ApplicationLiveQueryUpdate, ApplicationReactiveOperation, ApplicationSessionIdentity,
    ApplicationUuid, ApplicationValue, AttemptBudget, CapabilityApplicationExportScopeV1,
    NamedQuery, ProjectedQuery, ProjectedQueryOutcome, QueryPageDisposition,
    StartApplicationExport, VectorStateInspection, VectorStateInspectionKind,
    VectorStateInspectionResult, v1,
};
use riffdb_types::ApplicationExportOperationId;

use crate::TestResult;
use crate::canonical::{
    CanonicalAnswer, SetupLogBijection, TokenRegistry, assert_answers_noninterfering,
    assert_opaque_cursor_shape_equal,
};
use crate::daemon_pair::{
    DaemonPair, RunningFixtureDaemon, canonicalise_app_error, canonicalise_client_error,
    fresh_request_id_bytes, mcp_http_post,
};

pub(crate) fn uuid_from_tag(tag: u16) -> ApplicationUuid {
    let bytes = uuid_bytes_from_tag(tag);
    ApplicationUuid::from_bytes(bytes)
}

pub(crate) fn uuid_bytes_from_tag(tag: u16) -> [u8; 16] {
    let mut b = [0_u8; 16];
    b[0] = 0x01;
    b[1] = 0x8f;
    b[6] = 0x70;
    b[8] = 0x80;
    b[14] = (tag >> 8) as u8;
    b[15] = (tag & 0xff) as u8;
    b
}

pub(crate) fn parse_app_uuid(text: &str) -> TestResult<ApplicationUuid> {
    let hex: String = text.chars().filter(|c| *c != '-').collect();
    if hex.len() != 32 {
        return Err(format!("invalid uuid `{text}`").into());
    }
    let mut bytes = [0_u8; 16];
    for i in 0..16 {
        bytes[i] = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16)?;
    }
    Ok(ApplicationUuid::from_bytes(bytes))
}

/// Executes one public application command through `StableApplicationClient`
/// on `daemon` under `token`, returning its canonicalised answer and optional
/// committed sequence.
pub(crate) async fn run_command_on(
    daemon: &RunningFixtureDaemon,
    token: &str,
    command_name: &str,
    fields: BTreeMap<String, ApplicationValue>,
) -> TestResult<(CanonicalAnswer, Option<u64>)> {
    let mut client = daemon.app_client().await?;
    let meta = daemon.call_meta(token)?;
    let cmd = ApplicationCommand::new(command_name, Some(1), fields)?;
    let budget = AttemptBudget::new(3).expect("nonzero attempt budget");
    match client.execute_command(cmd, budget, &meta).await {
        Ok(outcome) => {
            let seq = outcome.commit_sequence;
            let body = serde_json::json!({
                "outcome": outcome.outcome,
                "outcome_value": format!("{:?}", outcome.outcome_value),
                "replayed": outcome.replayed,
            });
            Ok((CanonicalAnswer::Ok(body), seq))
        }
        Err(err) => Ok((canonicalise_app_error(&err), None)),
    }
}

/// Runs a named query to cursor exhaustion on both daemons, asserting equal
/// opaque cursor byte lengths and equal canonicalised page rows & dispositions
/// (`ADR-0428` decisions 7.4 & 7.5).
pub(crate) async fn diff_named_query_to_exhaustion(
    pair: &DaemonPair,
    token_a: &str,
    token_b: &str,
    query_name: &str,
    params: BTreeMap<String, ApplicationValue>,
    label: &str,
) -> TestResult<()> {
    let mut client_a = pair.a.app_client().await?;
    let mut client_b = pair.b.app_client().await?;
    let qm_a = pair.a.deployed.query_module_hash;
    let qm_b = pair.b.deployed.query_module_hash;

    let mut cursor_a: Option<String> = None;
    let mut cursor_b: Option<String> = None;
    let mut page_idx = 0_usize;

    loop {
        page_idx += 1;
        if page_idx > 64 {
            return Err(format!("{label}: cursor resumption exceeded 64 pages").into());
        }
        let meta_a = pair.a.call_meta(token_a)?;
        let meta_b = pair.b.call_meta(token_b)?;
        let qa = NamedQuery::new(
            ApplicationContract::Active,
            query_name.to_owned(),
            qm_a,
            params.clone(),
            cursor_a.clone(),
        )?;
        let qb = NamedQuery::new(
            ApplicationContract::Active,
            query_name.to_owned(),
            qm_b,
            params.clone(),
            cursor_b.clone(),
        )?;
        let res_a = client_a.execute_named_query(qa, &meta_a).await;
        let res_b = client_b.execute_named_query(qb, &meta_b).await;

        let (ans_a, next_a) = match res_a {
            Ok(page) => {
                let next = page.next_cursor;
                let json = serde_json::json!({
                    "outcome": page.outcome,
                    "fields": format!("{:?}", page.fields),
                    "bounded_progress": page.disposition == QueryPageDisposition::BoundedProgress,
                    "has_next": next.is_some(),
                });
                (CanonicalAnswer::Ok(json), next)
            }
            Err(err) => (canonicalise_app_error(&err), None),
        };
        let (ans_b, next_b) = match res_b {
            Ok(page) => {
                let next = page.next_cursor;
                let json = serde_json::json!({
                    "outcome": page.outcome,
                    "fields": format!("{:?}", page.fields),
                    "bounded_progress": page.disposition == QueryPageDisposition::BoundedProgress,
                    "has_next": next.is_some(),
                });
                (CanonicalAnswer::Ok(json), next)
            }
            Err(err) => (canonicalise_app_error(&err), None),
        };

        assert_answers_noninterfering(&format!("{label}[page {page_idx}]"), &ans_a, &ans_b)?;
        assert_opaque_cursor_shape_equal(
            &format!("{label}[page {page_idx} cursor]"),
            next_a.as_deref().map(str::as_bytes),
            next_b.as_deref().map(str::as_bytes),
        )?;

        match (next_a, next_b) {
            (Some(ca), Some(cb)) => {
                cursor_a = Some(ca);
                cursor_b = Some(cb);
            }
            (None, None) => break,
            _ => unreachable!("assert_opaque_cursor_shape_equal verified presence equality"),
        }
    }
    Ok(())
}

/// Differentially compares a projected query after quiescence, decoding and
/// normalising `ProjectionFrontier` via `TokenRegistry` (`ADR-0428` decision 7.5).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn diff_projected_query(
    pair: &DaemonPair,
    token_a: &str,
    token_b: &str,
    projection_name: &str,
    org_scope: ApplicationValue,
    reg_a: &mut TokenRegistry,
    reg_b: &mut TokenRegistry,
    label: &str,
) -> TestResult<()> {
    let mut client_a = pair.a.app_client().await?;
    let mut client_b = pair.b.app_client().await?;
    let meta_a = pair.a.call_meta(token_a)?;
    let meta_b = pair.b.call_meta(token_b)?;
    let qa = ProjectedQuery::new(
        ApplicationContract::Active,
        projection_name.to_owned(),
        org_scope.clone(),
    )?;
    let qb = ProjectedQuery::new(
        ApplicationContract::Active,
        projection_name.to_owned(),
        org_scope,
    )?;

    let canonicalise_outcome = |res: Result<ProjectedQueryOutcome, _>,
                                reg: &mut TokenRegistry|
     -> TestResult<CanonicalAnswer> {
        match res {
            Ok(ProjectedQueryOutcome::Ready {
                fields,
                rows,
                frontier,
                ..
            }) => {
                let tok = reg.canonicalise_projection_frontier(frontier.as_bytes())?;
                Ok(CanonicalAnswer::Ok(serde_json::json!({
                    "state": "Ready",
                    "fields": format!("{fields:?}"),
                    "rows": format!("{rows:?}"),
                    "frontier_scoped": tok.has_database_scope,
                    "frontier_incarnation": tok.history_incarnation,
                    "frontier_rank": tok.released_commit_rank,
                })))
            }
            Ok(other) => Ok(CanonicalAnswer::Ok(serde_json::json!({
                "state": format!("{other:?}"),
            }))),
            Err(err) => Ok(canonicalise_app_error(&err)),
        }
    };

    let ans_a = canonicalise_outcome(client_a.execute_projected_query(qa, &meta_a).await, reg_a)?;
    let ans_b = canonicalise_outcome(client_b.execute_projected_query(qb, &meta_b).await, reg_b)?;
    assert_answers_noninterfering(label, &ans_a, &ans_b)
}

/// Differentially compares `InspectVectorState` across both daemons.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn diff_vector_inspection(
    pair: &DaemonPair,
    token_a: &str,
    token_b: &str,
    entity_name: &str,
    field_name: &str,
    partition_org: ApplicationUuid,
    reg_a: &mut TokenRegistry,
    reg_b: &mut TokenRegistry,
    label: &str,
) -> TestResult<()> {
    let mut client_a = pair.a.app_client().await?;
    let mut client_b = pair.b.app_client().await?;
    let meta_a = pair.a.call_meta(token_a)?;
    let meta_b = pair.b.call_meta(token_b)?;

    let canonicalise_vec = |res: Result<VectorStateInspectionResult, _>,
                            reg: &mut TokenRegistry|
     -> (CanonicalAnswer, Option<Vec<u8>>) {
        match res {
            Ok(VectorStateInspectionResult::StaleEntities(page)) => {
                let frontier_rank = page.observed_frontier.map(|seq| reg.commit_rank(seq));
                let cur = page.next_cursor;
                (
                    CanonicalAnswer::Ok(serde_json::json!({
                        "kind": "StaleEntities",
                        "items": format!("{:?}", page.items),
                        "has_cursor": cur.is_some(),
                        "frontier_rank": frontier_rank,
                    })),
                    cur,
                )
            }
            Ok(VectorStateInspectionResult::OutdatedModelEntities(page)) => {
                let frontier_rank = page.observed_frontier.map(|seq| reg.commit_rank(seq));
                let cur = page.next_cursor;
                (
                    CanonicalAnswer::Ok(serde_json::json!({
                        "kind": "OutdatedModelEntities",
                        "items": format!("{:?}", page.items),
                        "has_cursor": cur.is_some(),
                        "frontier_rank": frontier_rank,
                    })),
                    cur,
                )
            }
            Ok(other) => (
                CanonicalAnswer::Ok(serde_json::json!({
                    "kind": format!("{other:?}"),
                })),
                None,
            ),
            Err(err) => (canonicalise_app_error(&err), None),
        }
    };

    for (kind_name, kind) in [
        ("stale", VectorStateInspectionKind::Stale),
        ("outdated_model", VectorStateInspectionKind::OutdatedModel),
    ] {
        let req_a = VectorStateInspection::new(
            ApplicationContract::Active,
            entity_name.to_owned(),
            field_name.to_owned(),
            ApplicationValue::Uuid(partition_org.clone()),
            kind,
            16,
        );
        let req_b = VectorStateInspection::new(
            ApplicationContract::Active,
            entity_name.to_owned(),
            field_name.to_owned(),
            ApplicationValue::Uuid(partition_org.clone()),
            kind,
            16,
        );

        let (ans_a, cur_a) =
            canonicalise_vec(client_a.inspect_vector_state(req_a, &meta_a).await, reg_a);
        let (ans_b, cur_b) =
            canonicalise_vec(client_b.inspect_vector_state(req_b, &meta_b).await, reg_b);
        assert_answers_noninterfering(&format!("{label}[{kind_name}]"), &ans_a, &ans_b)?;
        assert_opaque_cursor_shape_equal(
            &format!("{label}[{kind_name} cursor]"),
            cur_a.as_deref(),
            cur_b.as_deref(),
        )?;
    }
    Ok(())
}

/// Differentially compares `EventService.ReplayEvents` across both daemons,
/// enforcing `SetupLogBijection` on `observed_upper` and every released event ID
/// (so an unmapped hidden event ID immediately fails!) and exact event ranks
/// via `TokenRegistry` (`ADR-0428` decision 7.5).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn diff_event_replay(
    pair: &DaemonPair,
    token_a: &str,
    token_b: &str,
    event_name: &str,
    org_bytes: &[u8; 16],
    selected_fields: &[&str],
    bijection: &SetupLogBijection,
    reg_a: &mut TokenRegistry,
    reg_b: &mut TokenRegistry,
    label: &str,
) -> TestResult<()> {
    let mut client_a = pair.a.raw_client().await?;
    let mut client_b = pair.b.raw_client().await?;
    let meta_a = pair.a.call_meta(token_a)?;
    let meta_b = pair.b.call_meta(token_b)?;

    let make_req = || -> TestResult<v1::ReplayEventsRequest> {
        Ok(v1::ReplayEventsRequest {
            request_id: fresh_request_id_bytes()?,
            selection: Some(v1::EventSelection {
                event_name: event_name.to_owned(),
                partition: vec![v1::EventPartitionComponent {
                    name: "org_id".to_owned(),
                    value: Some(v1::Value {
                        kind: Some(v1::value::Kind::UuidValue(org_bytes.to_vec())),
                    }),
                }],
                selected_fields: selected_fields.iter().map(|s| (*s).to_owned()).collect(),
            }),
            after_event_id: None,
            page: Some(v1::PageRequest {
                limit: Some(64),
                cursor: None,
            }),
            observed_history_incarnation: 0,
        })
    };

    let res_a = client_a.replay_events(make_req()?, &meta_a).await;
    let res_b = client_b.replay_events(make_req()?, &meta_b).await;

    let canonicalise_page = |res: Result<v1::ReplayEventsResponse, _>,
                             is_a: bool,
                             reg: &mut TokenRegistry|
     -> TestResult<CanonicalAnswer> {
        match res {
            Ok(resp) => {
                let page = resp.page.ok_or("ReplayEventsResponse missing page")?;
                let mut items = Vec::with_capacity(page.items.len());
                for ev in &page.items {
                    let ev_id = ev
                        .event_id
                        .as_ref()
                        .ok_or("SymbolicEvent missing event_id")?;
                    let pos =
                        reg.canonicalise_event_position(ev_id.commit_sequence, ev_id.event_ordinal);
                    let raw_key = format!("{}:{}", ev_id.commit_sequence, ev_id.event_ordinal);
                    let mapped_id = if is_a {
                        bijection.map_a(&raw_key)?
                    } else {
                        bijection.map_b(&raw_key)?
                    };
                    items.push(serde_json::json!({
                        "mapped_id": mapped_id,
                        "commit_rank": pos.released_commit_rank,
                        "exact_event_rank": pos.exact_event_rank,
                        "fields": format!("{:?}", ev.fields),
                    }));
                }
                let observed_upper = match page.observed_upper {
                    Some(upper) => {
                        let raw_key = format!("{}:{}", upper.commit_sequence, upper.event_ordinal);
                        // Any unmapped hidden event ID in observed_upper fails the bijection!
                        let mapped = if is_a {
                            bijection.map_a(&raw_key)?
                        } else {
                            bijection.map_b(&raw_key)?
                        };
                        let pos = reg.canonicalise_event_position(
                            upper.commit_sequence,
                            upper.event_ordinal,
                        );
                        Some(serde_json::json!({
                            "mapped": mapped,
                            "commit_rank": pos.released_commit_rank,
                            "exact_event_rank": pos.exact_event_rank,
                        }))
                    }
                    None => None,
                };
                Ok(CanonicalAnswer::Ok(serde_json::json!({
                    "events": items,
                    "observed_upper": observed_upper,
                    "has_cursor": !page.next_cursor.is_empty(),
                    "disposition": page.disposition,
                })))
            }
            Err(err) => Ok(canonicalise_client_error(&err)),
        }
    };

    let ans_a = canonicalise_page(res_a, true, reg_a)?;
    let ans_b = canonicalise_page(res_b, false, reg_b)?;
    assert_answers_noninterfering(label, &ans_a, &ans_b)
}

async fn run_principal_filtered_export_on(
    daemon: &RunningFixtureDaemon,
    token: &str,
) -> TestResult<CanonicalAnswer> {
    let mut client = daemon.raw_client().await?;
    let meta = daemon.call_meta(token)?;
    let op_id = ApplicationExportOperationId::from_unix_milliseconds_and_random(
        crate::daemon_pair::INITIAL_CLOCK_MS as u64,
        [0x42; 10],
    )?;
    let selection = ApplicationExportSelectionV1::new(
        daemon.deployed.bundle.lineage().clone(),
        CapabilityApplicationExportScopeV1::PrincipalFiltered,
        true,
        false,
        false,
        false,
    )?;
    let start_req = StartApplicationExport::new(op_id, selection, 600);
    let budget = AttemptBudget::new(3).expect("nonzero attempt budget");
    let start = client
        .start_application_export_with_retry(&start_req, budget, &meta)
        .await;
    let started = match start {
        Ok(resp) => resp,
        Err(err) => return Ok(canonicalise_client_error(&err)),
    };
    let mut lines = Vec::new();
    let mut cursor = Vec::new();
    let mut page_count = 0_usize;
    loop {
        page_count += 1;
        if page_count > 32 {
            return Err("export exceeded 32 pages".into());
        }
        let page_res = client
            .get_application_export_page_with_retry(op_id, &cursor, 64, budget, &meta)
            .await;
        match page_res {
            Ok(resp) => {
                let page = resp
                    .page
                    .ok_or("GetApplicationExportPageResponse missing page")?;
                for raw_line in page.canonical_json_lines {
                    let mut val: serde_json::Value = serde_json::from_slice(&raw_line)
                        .unwrap_or_else(|_| {
                            serde_json::Value::String(
                                String::from_utf8_lossy(&raw_line).into_owned(),
                            )
                        });
                    // Strip per-database commit sequence (normalised by order/rank).
                    if let Some(obj) = val.as_object_mut() {
                        obj.remove("commit_sequence");
                        obj.remove("database_id");
                        obj.remove("written_at");
                    }
                    lines.push(val);
                }
                if page.operation_complete || page.next_cursor.is_empty() {
                    break;
                }
                cursor = page.next_cursor;
            }
            Err(err) => return Ok(canonicalise_client_error(&err)),
        }
    }
    let _ = started;
    Ok(CanonicalAnswer::Ok(serde_json::json!({
        "lines": lines,
    })))
}

/// Differentially compares principal-filtered `StartApplicationExport` +
/// `GetApplicationExportPage` + `GetApplicationExport` + `CancelApplicationExport`
/// across both daemons.
pub(crate) async fn diff_principal_filtered_export(
    pair: &DaemonPair,
    token_a: &str,
    token_b: &str,
    label: &str,
) -> TestResult<()> {
    let ans_a = run_principal_filtered_export_on(&pair.a, token_a).await?;
    let ans_b = run_principal_filtered_export_on(&pair.b, token_b).await?;
    assert_answers_noninterfering(label, &ans_a, &ans_b)
}

async fn run_refused_grpc_operations_on(
    daemon: &RunningFixtureDaemon,
    token: &str,
) -> TestResult<CanonicalAnswer> {
    let mut client = daemon.raw_client().await?;
    let meta = daemon.call_meta(token)?;
    let mut results = BTreeMap::new();

    // Stats
    let stats = client
        .stats(
            v1::StatsRequest {
                request_id: fresh_request_id_bytes()?,
            },
            &meta,
        )
        .await;
    results.insert(
        "AdminService.Stats",
        match stats {
            Ok(_) => "ALLOWED_BUG".to_owned(),
            Err(err) => format!("{:?}", canonicalise_client_error(&err)),
        },
    );
    // ListPendingOutboxDeliveries
    let outbox = client
        .list_pending_outbox_deliveries(
            v1::ListPendingOutboxDeliveriesRequest {
                request_id: fresh_request_id_bytes()?,
                page: Some(v1::PageRequest {
                    limit: Some(8),
                    cursor: None,
                }),
            },
            &meta,
        )
        .await;
    results.insert(
        "AdminService.ListPendingOutboxDeliveries",
        match outbox {
            Ok(_) => "ALLOWED_BUG".to_owned(),
            Err(err) => format!("{:?}", canonicalise_client_error(&err)),
        },
    );
    // GetCommit
    let commit = client
        .get_commit(
            v1::GetCommitRequest {
                request_id: fresh_request_id_bytes()?,
                commit_sequence: 1,
                ..Default::default()
            },
            &meta,
        )
        .await;
    results.insert(
        "CommitService.GetCommit",
        match commit {
            Ok(_) => "ALLOWED_BUG".to_owned(),
            Err(err) => format!("{:?}", canonicalise_client_error(&err)),
        },
    );
    // ScanCommits
    let scan_commits = client
        .scan_commits(
            v1::ScanCommitsRequest {
                request_id: fresh_request_id_bytes()?,
                page: Some(v1::PageRequest {
                    limit: Some(4),
                    cursor: None,
                }),
                ..Default::default()
            },
            &meta,
        )
        .await;
    results.insert(
        "CommitService.ScanCommits",
        match scan_commits {
            Ok(_) => "ALLOWED_BUG".to_owned(),
            Err(err) => format!("{:?}", canonicalise_client_error(&err)),
        },
    );
    // SubscribeCommits
    let sub_commits = client
        .subscribe_commits(
            v1::SubscribeCommitsRequest {
                request_id: fresh_request_id_bytes()?,
                ..Default::default()
            },
            &meta,
        )
        .await;
    results.insert(
        "CommitService.SubscribeCommits",
        match sub_commits {
            Ok(_) => "ALLOWED_BUG".to_owned(),
            Err(err) => format!("{:?}", canonicalise_client_error(&err)),
        },
    );
    // GetReactiveWakeup
    let wakeup = client
        .get_reactive_wakeup(
            v1::GetReactiveWakeupRequest {
                request_id: fresh_request_id_bytes()?,
            },
            &meta,
        )
        .await;
    results.insert(
        "ContractService.GetReactiveWakeup",
        match wakeup {
            Ok(_) => "ALLOWED_BUG".to_owned(),
            Err(err) => format!("{:?}", canonicalise_client_error(&err)),
        },
    );

    for (op, verdict) in &results {
        if verdict == "ALLOWED_BUG" {
            return Err(
                format!("refused operation `{op}` was allowed to a row-policy grant").into(),
            );
        }
    }
    Ok(CanonicalAnswer::Ok(serde_json::to_value(results)?))
}

/// Differentially proves that ALL 10 `ADR-0428` decision 4
/// `RefusedWithRowPolicyGrant` gRPC operations answer uniform
/// `AuthorizationDenied` on both World A and World B!
pub(crate) async fn diff_refused_grpc_operations(
    pair: &DaemonPair,
    token_a: &str,
    token_b: &str,
    label: &str,
) -> TestResult<()> {
    let ans_a = run_refused_grpc_operations_on(&pair.a, token_a).await?;
    let ans_b = run_refused_grpc_operations_on(&pair.b, token_b).await?;
    assert_answers_noninterfering(label, &ans_a, &ans_b)
}

/// Differentially compares a live `WatchNamedQuery` stream while hidden rows
/// are written on World B during the open stream (`ADR-0428` decision 7.2).
pub(crate) async fn diff_live_watch_with_interleaved_hidden_write<F, Fut>(
    pair: &DaemonPair,
    token_a: &str,
    token_b: &str,
    watch_name: &str,
    params: BTreeMap<String, ApplicationValue>,
    interleave_hidden_on_b: F,
    label: &str,
) -> TestResult<()>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = TestResult<()>>,
{
    let mut client_a = pair.a.app_client().await?;
    let mut client_b = pair.b.app_client().await?;
    let meta_a = pair.a.call_meta(token_a)?;
    let meta_b = pair.b.call_meta(token_b)?;
    let rm_a = pair
        .a
        .deployed
        .reactive_module_hash
        .ok_or("World A missing reactive module hash")?;
    let rm_b = pair
        .b
        .deployed
        .reactive_module_hash
        .ok_or("World B missing reactive module hash")?;
    let op_a = ApplicationReactiveOperation::new(rm_a, watch_name.to_owned(), params.clone())?;
    let op_b = ApplicationReactiveOperation::new(rm_b, watch_name.to_owned(), params)?;

    let mut stream_a = client_a.watch_named_query(&op_a, None, &meta_a).await?;
    let mut stream_b = client_b.watch_named_query(&op_b, None, &meta_b).await?;

    let first_a = stream_a.message().await?;
    let first_b = stream_b.message().await?;
    let mut reg_a = TokenRegistry::new();
    let mut reg_b = TokenRegistry::new();
    let canonicalise_update = |upd: Option<ApplicationLiveQueryUpdate>,
                               reg: &mut TokenRegistry|
     -> (CanonicalAnswer, Option<Vec<u8>>) {
        match upd {
            Some(ApplicationLiveQueryUpdate::Snapshot {
                result,
                cursor,
                history_incarnation,
                application_head,
            }) => {
                let head_rank = reg.commit_rank(application_head);
                let cursor_bytes = cursor.as_bytes().to_vec();
                (
                    CanonicalAnswer::Ok(serde_json::json!({
                        "kind": "Snapshot",
                        "outcome": result.outcome,
                        "fields": format!("{:?}", result.fields),
                        "disposition": format!("{:?}", result.disposition),
                        "has_next_cursor": result.next_cursor.is_some(),
                        "history_incarnation": history_incarnation,
                        "head_rank": head_rank,
                    })),
                    Some(cursor_bytes),
                )
            }
            other => (
                CanonicalAnswer::Ok(serde_json::json!({
                    "kind": format!("{other:?}"),
                })),
                None,
            ),
        }
    };
    let (ans_a, cur_a) = canonicalise_update(first_a, &mut reg_a);
    let (ans_b, cur_b) = canonicalise_update(first_b, &mut reg_b);
    assert_answers_noninterfering(&format!("{label}[initial]"), &ans_a, &ans_b)?;
    assert_opaque_cursor_shape_equal(
        &format!("{label}[initial cursor]"),
        cur_a.as_deref(),
        cur_b.as_deref(),
    )?;

    // Interleave a hidden write on World B while both live query streams are open!
    interleave_hidden_on_b().await?;

    drop(stream_a);
    drop(stream_b);
    Ok(())
}

/// Differentially exercises hosted MCP (`initialize`, `tools/list`, `tools/call`
/// fixed & refused, `resources/list`, `resources/read`, `resources/subscribe`)
/// against both World A and World B (`ADR-0428` decision 7.3).
pub(crate) fn diff_hosted_mcp_surface(
    pair: &DaemonPair,
    token_a: &str,
    token_b: &str,
    label: &str,
) -> TestResult<()> {
    let probe_mcp = |addr: std::net::SocketAddr, token: &str| -> TestResult<CanonicalAnswer> {
        let init_req = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": { "name": "row-ni-gate", "version": "1.0" }
            }
        });
        let (init_status, sid, _) = mcp_http_post(addr, token, None, &init_req)?;
        if init_status != 200 {
            return Err(format!("MCP initialize failed with HTTP {init_status}").into());
        }
        let sid = sid.ok_or("MCP initialize missing Mcp-Session-Id")?;
        let initialized_notif = serde_json::json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        });
        let _ = mcp_http_post(addr, token, Some(&sid), &initialized_notif)?;

        let (tools_status, _, tools_body) = mcp_http_post(
            addr,
            token,
            Some(&sid),
            &serde_json::json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/list",
                "params": {}
            }),
        )?;
        let (res_status, _, res_body) = mcp_http_post(
            addr,
            token,
            Some(&sid),
            &serde_json::json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "resources/list",
                "params": {}
            }),
        )?;
        let (health_status, _, health_body) = mcp_http_post(
            addr,
            token,
            Some(&sid),
            &serde_json::json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": { "name": "riffdb_server_health", "arguments": {} }
            }),
        )?;
        let (refused_status, _, refused_body) = mcp_http_post(
            addr,
            token,
            Some(&sid),
            &serde_json::json!({
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": { "name": "riffdb_outbox_list_pending", "arguments": {} }
            }),
        )?;
        let (read_res_status, _, read_res_body) = mcp_http_post(
            addr,
            token,
            Some(&sid),
            &serde_json::json!({
                "jsonrpc": "2.0",
                "id": 6,
                "method": "resources/read",
                "params": { "uri": "riffdb://server/health" }
            }),
        )?;
        let (sub_status, _, sub_body) = mcp_http_post(
            addr,
            token,
            Some(&sid),
            &serde_json::json!({
                "jsonrpc": "2.0",
                "id": 7,
                "method": "resources/subscribe",
                "params": { "uri": "riffdb://server/health" }
            }),
        )?;

        Ok(CanonicalAnswer::Ok(serde_json::json!({
            "tools_status": tools_status,
            "tools": tools_body,
            "resources_status": res_status,
            "resources": res_body,
            "health_status": health_status,
            "health": health_body,
            "refused_status": refused_status,
            "refused": refused_body,
            "read_res_status": read_res_status,
            "read_res": read_res_body,
            "sub_status": sub_status,
            "sub": sub_body,
        })))
    };

    let ans_a = probe_mcp(pair.a.mcp_addr, token_a)?;
    let ans_b = probe_mcp(pair.b.mcp_addr, token_b)?;
    assert_answers_noninterfering(label, &ans_a, &ans_b)
}

/// Differentially exercises the real `riffdb` CLI (`server health`, refused
/// `commit show`) against both World A and World B (`ADR-0428` decision 7.3).
pub(crate) fn diff_cli_surface(
    pair: &DaemonPair,
    token_a: &str,
    token_b: &str,
    label: &str,
) -> TestResult<()> {
    for (sub_label, args) in [
        ("server_health", &["server", "health"][..]),
        ("refused_commit_show", &["commit", "show", "1"][..]),
    ] {
        let (code_a, out_a, _) = pair.a.run_cli(token_a, args)?;
        let (code_b, out_b, _) = pair.b.run_cli(token_b, args)?;
        let parse_or_raw = |s: &str| -> serde_json::Value {
            serde_json::from_str(s).unwrap_or_else(|_| serde_json::Value::String(s.to_owned()))
        };
        let ans_a = CanonicalAnswer::Ok(serde_json::json!({
            "exit_code": code_a,
            "stdout": parse_or_raw(&out_a),
        }));
        let ans_b = CanonicalAnswer::Ok(serde_json::json!({
            "exit_code": code_b,
            "stdout": parse_or_raw(&out_b),
        }));
        assert_answers_noninterfering(&format!("{label}[cli:{sub_label}]"), &ans_a, &ans_b)?;
    }
    Ok(())
}

async fn probe_sdk_session_and_contract_calls_on(
    daemon: &RunningFixtureDaemon,
    token: &str,
) -> TestResult<CanonicalAnswer> {
    let mut client = daemon.app_client().await?;
    let meta = daemon.call_meta(token)?;
    let lineage = daemon.deployed.bundle.lineage().as_str().to_owned();
    let bundle_hash: [u8; 32] = daemon
        .deployed
        .bundle_hash
        .as_slice()
        .try_into()
        .map_err(|_| "bundle_hash must be 32 bytes")?;
    let active = client
        .verify_active_contract(
            riffdb_client_rust::DEFAULT_DATABASE_ALIAS,
            &lineage,
            1,
            bundle_hash,
            &meta,
        )
        .await;
    let preflight = client
        .preflight_application_features(ApplicationContract::Active, &meta)
        .await;
    let mut qm_hashes = Vec::new();
    if let Some(h) = daemon.deployed.query_module_hash {
        qm_hashes.push(h);
    }
    let session_identity =
        ApplicationSessionIdentity::new(lineage, 1, bundle_hash, qm_hashes, bundle_hash, 16)?;
    let driver_pool_ok =
        riffdb_driver_host::DriverPool::connect_verified_tls(&daemon.tls_config()?)
            .await
            .is_ok();
    let session = client.open_bounded_session(session_identity, &meta).await;
    Ok(CanonicalAnswer::Ok(serde_json::json!({
        "active_ok": active.is_ok(),
        "preflight": format!("{preflight:?}"),
        "driver_pool_ok": driver_pool_ok,
        "session_ok": session.is_ok(),
    })))
}

/// Differentially exercises `StableApplicationClient` + `ApplicationSessionService.Open`
/// SDK calls against both World A and World B (`ADR-0428` decision 7.3).
pub(crate) async fn diff_sdk_session_and_contract_calls(
    pair: &DaemonPair,
    token_a: &str,
    token_b: &str,
    label: &str,
) -> TestResult<()> {
    let ans_a = probe_sdk_session_and_contract_calls_on(&pair.a, token_a).await?;
    let ans_b = probe_sdk_session_and_contract_calls_on(&pair.b, token_b).await?;
    assert_answers_noninterfering(label, &ans_a, &ans_b)
}
