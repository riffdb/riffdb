//! Differential public-operation templates (`ADR-0428` decision 7.3) executing
//! against a paired `(World A, World B)` of real `riffdbd` processes across:
//! - gRPC (`RiffDbClient` & `StableApplicationClient`, unary & streaming)
//! - Hosted MCP (fixed tools, refused tools, dynamic tools, resources, refused
//!   resources, subscriptions & notifications)
//! - CLI (`riffdb` via in-process child mode, capturing exit status, stdout, and stderr)
//! - SDK driver (`StableApplicationClient`, `ApplicationSessionService.Open`, and
//!   `riffdb_driver_host::DriverPool` / `protocol_core::dispatch_named_query`)

use std::collections::BTreeMap;

use riffdb_client_rust::{
    ApplicationCommand, ApplicationContract, ApplicationExportSelectionV1,
    ApplicationLiveQueryUpdate, ApplicationReactiveOperation, ApplicationSessionIdentity,
    ApplicationUuid, ApplicationValue, AttemptBudget, CapabilityApplicationExportScopeV1,
    NamedQuery, ProjectedQuery, ProjectedQueryOutcome, QueryPageDisposition,
    StartApplicationExport, VectorStateInspection, VectorStateInspectionKind,
    VectorStateInspectionResult, app_v1, v1,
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

/// Authoritative list of implemented differential templates referenced by
/// `registries.rs` (`OBL-0428-9`). `registration.rs` asserts that EVERY
/// `RegistrationKind::Template(name)` across all 7 registries appears here.
pub(crate) const IMPLEMENTED_TEMPLATES: [&str; 25] = [
    "cli_commands",
    "cli_refused_commands",
    "grpc_application_export",
    "grpc_application_reimport",
    "grpc_bounded_session",
    "grpc_command_and_outcome",
    "grpc_contextual_subscription",
    "grpc_event_consumer",
    "grpc_event_replay_and_tail",
    "grpc_live_query",
    "grpc_metadata_and_discovery",
    "grpc_projected_query",
    "grpc_projection_status",
    "grpc_query",
    "grpc_refused_with_row_policy_grant",
    "grpc_saga",
    "grpc_vector_inspection",
    "mcp_dynamic_tools",
    "mcp_notifications",
    "mcp_refused_resources",
    "mcp_refused_tools",
    "mcp_resources",
    "mcp_tools",
    "sdk_driver",
    "sdk_rust",
];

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

fn json_contains_internal_defect(value: &serde_json::Value) -> bool {
    match value {
        serde_json::Value::String(s) => {
            s.contains("RDB-INT") || s.contains("RDB-MCP-INTERNAL") || s.contains("InternalDefect")
        }
        serde_json::Value::Array(items) => items.iter().any(json_contains_internal_defect),
        serde_json::Value::Object(map) => map.values().any(json_contains_internal_defect),
        _ => false,
    }
}

fn mcp_response_to_canonical(status: u16, body: serde_json::Value) -> CanonicalAnswer {
    if status >= 500 || json_contains_internal_defect(&body) {
        return CanonicalAnswer::Error {
            classification: "InternalDefect".to_owned(),
            code: format!("HTTP-{status}|body={body}"),
            retryable: Some(false),
            resource: None,
        };
    }
    CanonicalAnswer::Ok(serde_json::json!({
        "status": status,
        "body": body,
    }))
}

fn cli_output_to_canonical(exit_code: i32, stdout: &str, stderr: &str) -> CanonicalAnswer {
    if stdout.contains("RDB-INT")
        || stdout.contains("InternalDefect")
        || stderr.contains("RDB-INT")
        || stderr.contains("InternalDefect")
    {
        return CanonicalAnswer::Error {
            classification: "InternalDefect".to_owned(),
            code: format!("EXIT-{exit_code}|stdout={stdout}|stderr={stderr}"),
            retryable: Some(false),
            resource: None,
        };
    }
    let parse_or_raw = |s: &str| -> serde_json::Value {
        serde_json::from_str(s).unwrap_or_else(|_| serde_json::Value::String(s.to_owned()))
    };
    CanonicalAnswer::Ok(serde_json::json!({
        "exit_code": exit_code,
        "stdout": parse_or_raw(stdout),
        "stderr": parse_or_raw(stderr),
    }))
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

/// Exercises `CommandService.ExecuteBatch` and `CommandService.GetOutcome`
/// (on both a visible key and a hidden-on-B/absent-on-A key) across both daemons
/// (`grpc_command_and_outcome`).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn diff_command_batch_and_outcome_recovery(
    pair: &DaemonPair,
    token_a: &str,
    token_b: &str,
    visible_cmd: &str,
    visible_key: &str,
    hidden_key: &str,
    batch_cmd_name: &str,
    batch_fields: BTreeMap<String, ApplicationValue>,
    label: &str,
) -> TestResult<()> {
    let mut client_a = pair.a.raw_client().await?;
    let mut client_b = pair.b.raw_client().await?;
    let meta_a = pair.a.call_meta(token_a)?;
    let meta_b = pair.b.call_meta(token_b)?;
    let lineage_a = pair.a.deployed.bundle.lineage().as_str().to_owned();
    let lineage_b = pair.b.deployed.bundle.lineage().as_str().to_owned();

    // 1. GetOutcome for a visible key vs a hidden-on-B / absent-on-A key.
    for (sub, key) in [
        ("visible_outcome", visible_key),
        ("hidden_outcome", hidden_key),
    ] {
        let req_a = v1::GetOutcomeRequest {
            request_id: fresh_request_id_bytes()?,
            contract_lineage: lineage_a.clone(),
            command_name: visible_cmd.to_owned(),
            idempotency_key: key.to_owned(),
            outcome_uri: None,
        };
        let req_b = v1::GetOutcomeRequest {
            request_id: fresh_request_id_bytes()?,
            contract_lineage: lineage_b.clone(),
            command_name: visible_cmd.to_owned(),
            idempotency_key: key.to_owned(),
            outcome_uri: None,
        };
        let canon = |res: Result<v1::GetOutcomeResponse, _>| -> CanonicalAnswer {
            match res {
                Ok(resp) => match resp.result {
                    Some(v1::get_outcome_response::Result::NotFound(_)) => {
                        CanonicalAnswer::Ok(serde_json::json!({ "found": false }))
                    }
                    Some(v1::get_outcome_response::Result::Found(exec)) => {
                        CanonicalAnswer::Ok(serde_json::json!({
                            "found": true,
                            "status": exec.status,
                            "outcome": format!("{:?}", exec.outcome),
                        }))
                    }
                    None => CanonicalAnswer::Ok(serde_json::json!({ "found": null })),
                },
                Err(err) => canonicalise_client_error(&err),
            }
        };
        let ans_a = canon(client_a.get_outcome(req_a, &meta_a).await);
        let ans_b = canon(client_b.get_outcome(req_b, &meta_b).await);
        assert_answers_noninterfering(&format!("{label}[GetOutcome:{sub}]"), &ans_a, &ans_b)?;
    }

    // 2. ExecuteBatch on a read command targeting the hidden-on-B / absent-on-A key.
    let build_batch =
        |daemon: &RunningFixtureDaemon| -> TestResult<v1::ExecuteCommandBatchRequest> {
            let bundle = &daemon.deployed.bundle;
            let cmd_meta = bundle
                .commands()
                .iter()
                .find(|c| c.name() == batch_cmd_name)
                .ok_or_else(|| format!("batch command `{batch_cmd_name}` missing from bundle"))?;
            let mut proto_fields = Vec::new();
            for input in cmd_meta.input().record().fields() {
                if let Some(val) = batch_fields.get(input.name()) {
                    let proto_val = match val {
                        ApplicationValue::Uuid(u) => v1::Value {
                            kind: Some(v1::value::Kind::UuidValue(u.as_bytes().to_vec())),
                        },
                        ApplicationValue::U64(n) => v1::Value {
                            kind: Some(v1::value::Kind::U64Value(*n)),
                        },
                        ApplicationValue::I64(n) => v1::Value {
                            kind: Some(v1::value::Kind::I64Value(*n)),
                        },
                        ApplicationValue::String(s) => v1::Value {
                            kind: Some(v1::value::Kind::StringValue(s.clone())),
                        },
                        ApplicationValue::Bool(b) => v1::Value {
                            kind: Some(v1::value::Kind::BoolValue(*b)),
                        },
                        other => {
                            return Err(
                                format!("unsupported batch test input value: {other:?}").into()
                            );
                        }
                    };
                    proto_fields.push(v1::ValueField {
                        name: input.name().to_owned(),
                        field_id: Some(input.id().get()),
                        value: Some(proto_val),
                    });
                }
            }
            proto_fields.sort_by_key(|f| f.field_id);
            let item = v1::ExecuteCommandRequest {
                request_id: fresh_request_id_bytes()?,
                command_name: batch_cmd_name.to_owned(),
                expected_contract_version: Some(1),
                input: Some(v1::Value {
                    kind: Some(v1::value::Kind::RecordValue(v1::ValueRecord {
                        fields: proto_fields,
                    })),
                }),
            };
            Ok(v1::ExecuteCommandBatchRequest {
                commands: vec![item],
            })
        };
    let canon_batch = |res: Result<v1::ExecuteCommandBatchResponse, _>| -> CanonicalAnswer {
        match res {
            Ok(resp) => {
                for it in &resp.items {
                    if let Some(v1::execute_command_batch_item::Result::Error(e)) = &it.result
                        && e.code == app_v1::ApplicationErrorCode::InternalDefect as i32
                    {
                        return CanonicalAnswer::Error {
                            code: format!("BatchItemInternalDefect({})", e.code),
                            classification: "InternalDefect".to_owned(),
                            retryable: Some(false),
                            resource: None,
                        };
                    }
                }
                CanonicalAnswer::Ok(serde_json::json!({
                    "items_len": resp.items.len(),
                    "items": resp.items.iter().map(|it| match &it.result {
                        Some(v1::execute_command_batch_item::Result::Response(r)) => serde_json::json!({
                            "kind": "Response",
                            "status": r.status,
                            "outcome": format!("{:?}", r.outcome),
                        }),
                        Some(v1::execute_command_batch_item::Result::Error(e)) => serde_json::json!({
                            "kind": "Error",
                            "code": e.code,
                            "category": e.category,
                            "recovery_action": e.recovery_action,
                        }),
                        None => serde_json::json!({ "kind": "None" }),
                    }).collect::<Vec<_>>(),
                }))
            }
            Err(err) => canonicalise_client_error(&err),
        }
    };
    let ba = canon_batch(client_a.execute_batch(build_batch(&pair.a)?, &meta_a).await);
    let bb = canon_batch(client_b.execute_batch(build_batch(&pair.b)?, &meta_b).await);
    assert_answers_noninterfering(&format!("{label}[ExecuteBatch]"), &ba, &bb)
}

/// Runs a named query to cursor exhaustion on both daemons, asserting equal
/// opaque cursor byte lengths and equal canonicalised page rows & dispositions
/// (`ADR-0428` decisions 7.4 & 7.5, `grpc_query`).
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
/// normalising `ProjectionFrontier` via `TokenRegistry` (`ADR-0428` decision 7.5,
/// `grpc_projected_query`).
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

/// Differentially compares `QueryService.GetProjectionStatus` (`grpc_projection_status`).
pub(crate) async fn diff_projection_status(
    pair: &DaemonPair,
    token_a: &str,
    token_b: &str,
    projection_name: &str,
    reg_a: &mut TokenRegistry,
    reg_b: &mut TokenRegistry,
    label: &str,
) -> TestResult<()> {
    let proj_id_a = pair
        .a
        .deployed
        .bundle
        .projections()
        .iter()
        .find(|p| p.name() == projection_name)
        .map(|p| p.projection_id().get())
        .ok_or_else(|| format!("projection `{projection_name}` missing on World A"))?;
    let proj_id_b = pair
        .b
        .deployed
        .bundle
        .projections()
        .iter()
        .find(|p| p.name() == projection_name)
        .map(|p| p.projection_id().get())
        .ok_or_else(|| format!("projection `{projection_name}` missing on World B"))?;

    let mut client_a = pair.a.raw_client().await?;
    let mut client_b = pair.b.raw_client().await?;
    let meta_a = pair.a.call_meta(token_a)?;
    let meta_b = pair.b.call_meta(token_b)?;

    let make_req = |pid: u32| -> TestResult<v1::GetProjectionStatusRequest> {
        Ok(v1::GetProjectionStatusRequest {
            request_id: fresh_request_id_bytes()?,
            contract: Some(v1::ContractSelection {
                selection: Some(v1::contract_selection::Selection::Active(v1::Unit {})),
            }),
            projection_id: pid,
        })
    };
    let canon = |res: Result<v1::GetProjectionStatusResponse, _>,
                 reg: &mut TokenRegistry|
     -> CanonicalAnswer {
        match res {
            Ok(resp) => match resp.result {
                Some(v1::get_projection_status_response::Result::Found(st)) => {
                    let pub_rank = st.published.as_ref().and_then(|p| {
                        match p.frontier.as_ref().and_then(|f| f.position.as_ref()) {
                            Some(v1::frontier_position::Position::AppliedThrough(seq)) => {
                                Some(reg.commit_rank(*seq))
                            }
                            _ => None,
                        }
                    });
                    CanonicalAnswer::Ok(serde_json::json!({
                        "found": true,
                        "lifecycle": st.lifecycle,
                        "published_gen": st.published.as_ref().map(|p| p.generation),
                        "published_rank": pub_rank,
                        "published_apply_mode": st.published_apply_mode,
                        "has_failure": st.failure.is_some(),
                    }))
                }
                Some(v1::get_projection_status_response::Result::NotFound(_)) => {
                    CanonicalAnswer::Ok(serde_json::json!({ "found": false }))
                }
                None => CanonicalAnswer::Ok(serde_json::json!({ "found": null })),
            },
            Err(err) => canonicalise_client_error(&err),
        }
    };
    let ans_a = canon(
        client_a
            .get_projection_status(make_req(proj_id_a)?, &meta_a)
            .await,
        reg_a,
    );
    let ans_b = canon(
        client_b
            .get_projection_status(make_req(proj_id_b)?, &meta_b)
            .await,
        reg_b,
    );
    assert_answers_noninterfering(label, &ans_a, &ans_b)
}

/// Differentially compares `InspectVectorState` across both daemons
/// (`grpc_vector_inspection`).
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

fn canonicalise_event_page(
    page: &v1::EventPage,
    is_a: bool,
    bijection: &SetupLogBijection,
    reg: &mut TokenRegistry,
) -> TestResult<(serde_json::Value, Option<Vec<u8>>)> {
    let mut items = Vec::with_capacity(page.items.len());
    for ev in &page.items {
        let ev_id = ev
            .event_id
            .as_ref()
            .ok_or("SymbolicEvent missing event_id")?;
        let pos = reg.canonicalise_event_position(ev_id.commit_sequence, ev_id.event_ordinal);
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
    let observed_upper = match &page.observed_upper {
        Some(upper) => {
            let raw_key = format!("{}:{}", upper.commit_sequence, upper.event_ordinal);
            // Any unmapped hidden event ID in observed_upper fails the bijection!
            let mapped = if is_a {
                bijection.map_a(&raw_key)?
            } else {
                bijection.map_b(&raw_key)?
            };
            let pos = reg.canonicalise_event_position(upper.commit_sequence, upper.event_ordinal);
            Some(serde_json::json!({
                "mapped": mapped,
                "commit_rank": pos.released_commit_rank,
                "exact_event_rank": pos.exact_event_rank,
            }))
        }
        None => None,
    };
    let cursor = (!page.next_cursor.is_empty()).then(|| page.next_cursor.clone());
    Ok((
        serde_json::json!({
            "events": items,
            "observed_upper": observed_upper,
            "has_cursor": cursor.is_some(),
            "disposition": page.disposition,
        }),
        cursor,
    ))
}

/// Differentially compares `EventService.ReplayEvents` AND `EventService.TailEvents`
/// across both daemons, enforcing `SetupLogBijection` on `observed_upper` and every
/// released event ID (`ADR-0428` decision 7.5, `grpc_event_replay_and_tail`).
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

    let make_selection = || v1::EventSelection {
        event_name: event_name.to_owned(),
        partition: vec![v1::EventPartitionComponent {
            name: "org_id".to_owned(),
            value: Some(v1::Value {
                kind: Some(v1::value::Kind::UuidValue(org_bytes.to_vec())),
            }),
        }],
        selected_fields: selected_fields.iter().map(|s| (*s).to_owned()).collect(),
    };

    // 1. ReplayEvents
    let make_replay = || -> TestResult<v1::ReplayEventsRequest> {
        Ok(v1::ReplayEventsRequest {
            request_id: fresh_request_id_bytes()?,
            selection: Some(make_selection()),
            after_event_id: None,
            page: Some(v1::PageRequest {
                limit: Some(64),
                cursor: None,
            }),
            observed_history_incarnation: 0,
        })
    };
    let res_a = client_a.replay_events(make_replay()?, &meta_a).await;
    let res_b = client_b.replay_events(make_replay()?, &meta_b).await;

    let (ans_a, cur_a, last_a) = match res_a {
        Ok(resp) => {
            let page = resp.page.ok_or("ReplayEventsResponse missing page")?;
            let last_ev = page.items.last().and_then(|e| e.event_id);
            let (val, cur) = canonicalise_event_page(&page, true, bijection, reg_a)?;
            (CanonicalAnswer::Ok(val), cur, last_ev)
        }
        Err(err) => (canonicalise_client_error(&err), None, None),
    };
    let (ans_b, cur_b, last_b) = match res_b {
        Ok(resp) => {
            let page = resp.page.ok_or("ReplayEventsResponse missing page")?;
            let last_ev = page.items.last().and_then(|e| e.event_id);
            let (val, cur) = canonicalise_event_page(&page, false, bijection, reg_b)?;
            (CanonicalAnswer::Ok(val), cur, last_ev)
        }
        Err(err) => (canonicalise_client_error(&err), None, None),
    };
    assert_answers_noninterfering(&format!("{label}[ReplayEvents]"), &ans_a, &ans_b)?;
    assert_opaque_cursor_shape_equal(
        &format!("{label}[ReplayEvents cursor]"),
        cur_a.as_deref(),
        cur_b.as_deref(),
    )?;

    // 2. TailEvents after the last visible event (maximum_wait_nanos = 0, sleep-free!).
    let tail_a = client_a
        .tail_events(
            v1::TailEventsRequest {
                request_id: fresh_request_id_bytes()?,
                selection: Some(make_selection()),
                after_event_id: last_a,
                page: Some(v1::PageRequest {
                    limit: Some(16),
                    cursor: None,
                }),
                maximum_wait_nanos: 0,
                observed_history_incarnation: 0,
            },
            &meta_a,
        )
        .await;
    let tail_b = client_b
        .tail_events(
            v1::TailEventsRequest {
                request_id: fresh_request_id_bytes()?,
                selection: Some(make_selection()),
                after_event_id: last_b,
                page: Some(v1::PageRequest {
                    limit: Some(16),
                    cursor: None,
                }),
                maximum_wait_nanos: 0,
                observed_history_incarnation: 0,
            },
            &meta_b,
        )
        .await;

    let (t_ans_a, t_cur_a) = match tail_a {
        Ok(resp) => {
            let page = resp.page.ok_or("TailEventsResponse missing page")?;
            let (val, cur) = canonicalise_event_page(&page, true, bijection, reg_a)?;
            (
                CanonicalAnswer::Ok(serde_json::json!({
                    "page": val,
                    "wait_timed_out": resp.wait_timed_out,
                })),
                cur,
            )
        }
        Err(err) => (canonicalise_client_error(&err), None),
    };
    let (t_ans_b, t_cur_b) = match tail_b {
        Ok(resp) => {
            let page = resp.page.ok_or("TailEventsResponse missing page")?;
            let (val, cur) = canonicalise_event_page(&page, false, bijection, reg_b)?;
            (
                CanonicalAnswer::Ok(serde_json::json!({
                    "page": val,
                    "wait_timed_out": resp.wait_timed_out,
                })),
                cur,
            )
        }
        Err(err) => (canonicalise_client_error(&err), None),
    };
    assert_answers_noninterfering(&format!("{label}[TailEvents]"), &t_ans_a, &t_ans_b)?;
    assert_opaque_cursor_shape_equal(
        &format!("{label}[TailEvents cursor]"),
        t_cur_a.as_deref(),
        t_cur_b.as_deref(),
    )
}

/// Differentially exercises the full event-consumer lifecycle (`ConsumeEventStream`,
/// `GetEventStreamConsumerStatus`, `NegativeAcknowledgeEventStream`,
/// `AcknowledgeEventStream`, `SeekEventStreamConsumer`, `RetireEventStreamConsumer`,
/// and `StreamEventConsumer`) (`grpc_event_consumer`).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn diff_event_consumer_lifecycle(
    pair: &DaemonPair,
    token_a: &str,
    token_b: &str,
    stream_operation: &str,
    org_bytes: &[u8; 16],
    bijection: &SetupLogBijection,
    reg_a: &mut TokenRegistry,
    reg_b: &mut TokenRegistry,
    label: &str,
) -> TestResult<()> {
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
    let mut client_a = pair.a.raw_client().await?;
    let mut client_b = pair.b.raw_client().await?;
    let meta_a = pair.a.call_meta(token_a)?;
    let meta_b = pair.b.call_meta(token_b)?;

    let make_sel = |rm_hash: [u8; 32], consumer_name: &str| v1::EventConsumerSelection {
        reactive_module_hash: rm_hash.to_vec(),
        operation_name: stream_operation.to_owned(),
        parameters: vec![v1::EventConsumerParameter {
            name: "org_id".to_owned(),
            value: Some(v1::Value {
                kind: Some(v1::value::Kind::UuidValue(org_bytes.to_vec())),
            }),
        }],
        consumer_name: consumer_name.to_owned(),
    };
    let sel_a = make_sel(rm_a, "ni-consumer");
    let sel_b = make_sel(rm_b, "ni-consumer");

    type ConsumedBatch = (
        CanonicalAnswer,
        Option<Vec<u8>>,
        Vec<(v1::EventId, Vec<u8>)>,
        u64,
    );
    let canonicalise_consume = |res: Result<v1::ConsumeEventStreamResponse, _>,
                                is_a: bool,
                                reg: &mut TokenRegistry|
     -> TestResult<ConsumedBatch> {
        match res {
            Ok(resp) => {
                let mut items = Vec::with_capacity(resp.events.len());
                let mut leases = Vec::with_capacity(resp.events.len());
                for ce in &resp.events {
                    let ev = ce.event.as_ref().ok_or("ConsumedEvent missing event")?;
                    let ev_id = ev.event_id.ok_or("ConsumedEvent missing event_id")?;
                    let raw_key = format!("{}:{}", ev_id.commit_sequence, ev_id.event_ordinal);
                    let mapped = if is_a {
                        bijection.map_a(&raw_key)?
                    } else {
                        bijection.map_b(&raw_key)?
                    };
                    let pos =
                        reg.canonicalise_event_position(ev_id.commit_sequence, ev_id.event_ordinal);
                    items.push(serde_json::json!({
                        "mapped": mapped,
                        "commit_rank": pos.released_commit_rank,
                        "exact_event_rank": pos.exact_event_rank,
                        "attempt": ce.attempt,
                        "lease_len": ce.lease_token.len(),
                        "fields": format!("{:?}", ev.fields),
                    }));
                    leases.push((ev_id, ce.lease_token.clone()));
                }
                let (incarnation, status_json, cur) = if let Some(ps) = &resp.protected_status {
                    let cur = (!ps.progress_cursor.is_empty()).then(|| ps.progress_cursor.clone());
                    (
                        ps.history_incarnation,
                        serde_json::json!({
                            "kind": "Protected",
                            "history_incarnation": ps.history_incarnation,
                            "has_progress_cursor": cur.is_some(),
                        }),
                        cur,
                    )
                } else if let Some(st) = &resp.status {
                    (
                        st.history_incarnation,
                        serde_json::json!({
                            "kind": "Unprotected",
                            "revision": st.revision,
                            "live_leases": st.live_leases,
                            "retries": st.retries,
                            "dead_letters": st.dead_letters,
                        }),
                        None,
                    )
                } else {
                    (0, serde_json::json!({ "kind": "None" }), None)
                };
                Ok((
                    CanonicalAnswer::Ok(serde_json::json!({
                        "events": items,
                        "status": status_json,
                        "wait_timed_out": resp.wait_timed_out,
                    })),
                    cur,
                    leases,
                    incarnation,
                ))
            }
            Err(err) => Ok((canonicalise_client_error(&err), None, Vec::new(), 0)),
        }
    };

    // 1. ConsumeEventStream
    let ca_res = client_a
        .consume_event_stream(
            v1::ConsumeEventStreamRequest {
                request_id: fresh_request_id_bytes()?,
                selection: Some(sel_a.clone()),
                batch_limit: 4,
                in_flight_limit: 4,
                lease_seconds: 30,
                maximum_wait_nanos: 0,
                progress_cursor: Vec::new(),
            },
            &meta_a,
        )
        .await;
    let cb_res = client_b
        .consume_event_stream(
            v1::ConsumeEventStreamRequest {
                request_id: fresh_request_id_bytes()?,
                selection: Some(sel_b.clone()),
                batch_limit: 4,
                in_flight_limit: 4,
                lease_seconds: 30,
                maximum_wait_nanos: 0,
                progress_cursor: Vec::new(),
            },
            &meta_b,
        )
        .await;
    let (ans_a, cur_a, leases_a, inc_a) = canonicalise_consume(ca_res, true, reg_a)?;
    let (ans_b, cur_b, leases_b, inc_b) = canonicalise_consume(cb_res, false, reg_b)?;
    assert_answers_noninterfering(&format!("{label}[ConsumeEventStream]"), &ans_a, &ans_b)?;
    assert_opaque_cursor_shape_equal(
        &format!("{label}[ConsumeEventStream progress_cursor]"),
        cur_a.as_deref(),
        cur_b.as_deref(),
    )?;

    // 2. GetEventStreamConsumerStatus
    let st_a = client_a
        .get_event_stream_consumer_status(
            v1::GetEventStreamConsumerStatusRequest {
                request_id: fresh_request_id_bytes()?,
                selection: Some(sel_a.clone()),
            },
            &meta_a,
        )
        .await;
    let st_b = client_b
        .get_event_stream_consumer_status(
            v1::GetEventStreamConsumerStatusRequest {
                request_id: fresh_request_id_bytes()?,
                selection: Some(sel_b.clone()),
            },
            &meta_b,
        )
        .await;
    let canon_st = |res: Result<v1::GetEventStreamConsumerStatusResponse, _>| -> CanonicalAnswer {
        match res {
            Ok(resp) => CanonicalAnswer::Ok(serde_json::json!({
                "result_kind": match &resp.result {
                    Some(v1::get_event_stream_consumer_status_response::Result::NotFound(_)) => "NotFound",
                    Some(v1::get_event_stream_consumer_status_response::Result::Found(_)) => "Found",
                    Some(v1::get_event_stream_consumer_status_response::Result::Protected(_)) => {
                        "Protected"
                    }
                    None => "None",
                },
            })),
            Err(err) => canonicalise_client_error(&err),
        }
    };
    assert_answers_noninterfering(
        &format!("{label}[GetEventStreamConsumerStatus]"),
        &canon_st(st_a),
        &canon_st(st_b),
    )?;

    // 3. NegativeAcknowledgeEventStream on the first leased event (if any),
    //    then AcknowledgeEventStream on the remaining leased events.
    if let (Some((ev_a, tok_a)), Some((ev_b, tok_b))) = (leases_a.first(), leases_b.first()) {
        let na = client_a
            .negative_acknowledge_event_stream(
                v1::NegativeAcknowledgeEventStreamRequest {
                    request_id: fresh_request_id_bytes()?,
                    selection: Some(sel_a.clone()),
                    event_id: Some(*ev_a),
                    lease_token: tok_a.clone(),
                    history_incarnation: inc_a,
                    retry_delay_nanos: 0,
                },
                &meta_a,
            )
            .await;
        let nb = client_b
            .negative_acknowledge_event_stream(
                v1::NegativeAcknowledgeEventStreamRequest {
                    request_id: fresh_request_id_bytes()?,
                    selection: Some(sel_b.clone()),
                    event_id: Some(*ev_b),
                    lease_token: tok_b.clone(),
                    history_incarnation: inc_b,
                    retry_delay_nanos: 0,
                },
                &meta_b,
            )
            .await;
        let canon_mut = |res: Result<v1::EventConsumerMutationResponse, _>| -> CanonicalAnswer {
            match res {
                Ok(r) => CanonicalAnswer::Ok(serde_json::json!({
                    "result": r.result,
                })),
                Err(err) => canonicalise_client_error(&err),
            }
        };
        assert_answers_noninterfering(
            &format!("{label}[NegativeAcknowledgeEventStream]"),
            &canon_mut(na),
            &canon_mut(nb),
        )?;
    }

    if leases_a.len() > 1 && leases_b.len() > 1 {
        let ack_a = client_a
            .acknowledge_event_stream(
                v1::AcknowledgeEventStreamRequest {
                    request_id: fresh_request_id_bytes()?,
                    selection: Some(sel_a.clone()),
                    history_incarnation: inc_a,
                    leases: leases_a[1..]
                        .iter()
                        .map(|(ev, tok)| v1::EventLeaseEvidence {
                            event_id: Some(*ev),
                            lease_token: tok.clone(),
                        })
                        .collect(),
                },
                &meta_a,
            )
            .await;
        let ack_b = client_b
            .acknowledge_event_stream(
                v1::AcknowledgeEventStreamRequest {
                    request_id: fresh_request_id_bytes()?,
                    selection: Some(sel_b.clone()),
                    history_incarnation: inc_b,
                    leases: leases_b[1..]
                        .iter()
                        .map(|(ev, tok)| v1::EventLeaseEvidence {
                            event_id: Some(*ev),
                            lease_token: tok.clone(),
                        })
                        .collect(),
                },
                &meta_b,
            )
            .await;
        let canon_ack = |res: Result<v1::AcknowledgeEventStreamResponse, _>| -> CanonicalAnswer {
            match res {
                Ok(r) => CanonicalAnswer::Ok(serde_json::json!({
                    "acknowledgements": r.acknowledgements.iter().map(|a| a.result).collect::<Vec<_>>(),
                })),
                Err(err) => canonicalise_client_error(&err),
            }
        };
        assert_answers_noninterfering(
            &format!("{label}[AcknowledgeEventStream]"),
            &canon_ack(ack_a),
            &canon_ack(ack_b),
        )?;
    }

    // 4. SeekEventStreamConsumer (back to BeforeFirst) & RetireEventStreamConsumer.
    let seek_a = client_a
        .seek_event_stream_consumer(
            v1::SeekEventStreamConsumerRequest {
                request_id: fresh_request_id_bytes()?,
                selection: Some(sel_a.clone()),
                checkpoint: Some(v1::EventConsumerCheckpoint {
                    position: Some(v1::event_consumer_checkpoint::Position::BeforeFirst(
                        v1::Unit {},
                    )),
                }),
                progress_cursor: Vec::new(),
            },
            &meta_a,
        )
        .await;
    let seek_b = client_b
        .seek_event_stream_consumer(
            v1::SeekEventStreamConsumerRequest {
                request_id: fresh_request_id_bytes()?,
                selection: Some(sel_b.clone()),
                checkpoint: Some(v1::EventConsumerCheckpoint {
                    position: Some(v1::event_consumer_checkpoint::Position::BeforeFirst(
                        v1::Unit {},
                    )),
                }),
                progress_cursor: Vec::new(),
            },
            &meta_b,
        )
        .await;
    let canon_mut = |res: Result<v1::EventConsumerMutationResponse, _>| -> CanonicalAnswer {
        match res {
            Ok(r) => CanonicalAnswer::Ok(serde_json::json!({ "result": r.result })),
            Err(err) => canonicalise_client_error(&err),
        }
    };
    assert_answers_noninterfering(
        &format!("{label}[SeekEventStreamConsumer]"),
        &canon_mut(seek_a),
        &canon_mut(seek_b),
    )?;

    let ret_a = client_a
        .retire_event_stream_consumer(
            v1::RetireEventStreamConsumerRequest {
                request_id: fresh_request_id_bytes()?,
                selection: Some(sel_a),
            },
            &meta_a,
        )
        .await;
    let ret_b = client_b
        .retire_event_stream_consumer(
            v1::RetireEventStreamConsumerRequest {
                request_id: fresh_request_id_bytes()?,
                selection: Some(sel_b),
            },
            &meta_b,
        )
        .await;
    assert_answers_noninterfering(
        &format!("{label}[RetireEventStreamConsumer]"),
        &canon_mut(ret_a),
        &canon_mut(ret_b),
    )?;

    // 5. StreamEventConsumer (server-streaming RPC on a fresh consumer name).
    let stream_sel_a = make_sel(rm_a, "ni-stream-consumer");
    let stream_sel_b = make_sel(rm_b, "ni-stream-consumer");
    let s_a = client_a
        .stream_event_consumer(
            v1::ConsumeEventStreamRequest {
                request_id: fresh_request_id_bytes()?,
                selection: Some(stream_sel_a),
                batch_limit: 4,
                in_flight_limit: 4,
                lease_seconds: 30,
                maximum_wait_nanos: 0,
                progress_cursor: Vec::new(),
            },
            &meta_a,
        )
        .await;
    let s_b = client_b
        .stream_event_consumer(
            v1::ConsumeEventStreamRequest {
                request_id: fresh_request_id_bytes()?,
                selection: Some(stream_sel_b),
                batch_limit: 4,
                in_flight_limit: 4,
                lease_seconds: 30,
                maximum_wait_nanos: 0,
                progress_cursor: Vec::new(),
            },
            &meta_b,
        )
        .await;
    let (sa_ans, sa_cur) = match s_a {
        Ok(mut stream) => match stream.message().await {
            Ok(Some(msg)) => {
                let (ans, cur, _, _) = canonicalise_consume(Ok(msg), true, reg_a)?;
                (ans, cur)
            }
            Ok(None) => (
                CanonicalAnswer::Ok(serde_json::json!({ "eof": true })),
                None,
            ),
            Err(err) => (canonicalise_client_error(&err), None),
        },
        Err(err) => (canonicalise_client_error(&err), None),
    };
    let (sb_ans, sb_cur) = match s_b {
        Ok(mut stream) => match stream.message().await {
            Ok(Some(msg)) => {
                let (ans, cur, _, _) = canonicalise_consume(Ok(msg), false, reg_b)?;
                (ans, cur)
            }
            Ok(None) => (
                CanonicalAnswer::Ok(serde_json::json!({ "eof": true })),
                None,
            ),
            Err(err) => (canonicalise_client_error(&err), None),
        },
        Err(err) => (canonicalise_client_error(&err), None),
    };
    assert_answers_noninterfering(&format!("{label}[StreamEventConsumer]"), &sa_ans, &sb_ans)?;
    assert_opaque_cursor_shape_equal(
        &format!("{label}[StreamEventConsumer progress_cursor]"),
        sa_cur.as_deref(),
        sb_cur.as_deref(),
    )
}

/// Differentially exercises metadata, schema, and discovery RPCs
/// (`grpc_metadata_and_discovery`).
pub(crate) async fn diff_metadata_and_discovery_rpcs(
    pair: &DaemonPair,
    token_a: &str,
    token_b: &str,
    command_name: &str,
    event_name: &str,
    sample_query_source: &str,
    label: &str,
) -> TestResult<()> {
    let mut client_a = pair.a.raw_client().await?;
    let mut client_b = pair.b.raw_client().await?;
    let meta_a = pair.a.call_meta(token_a)?;
    let meta_b = pair.b.call_meta(token_b)?;
    let active_sel = || {
        Some(v1::ContractSelection {
            selection: Some(v1::contract_selection::Selection::Active(v1::Unit {})),
        })
    };

    // 1. ContractService.GetActiveContract
    let ga = client_a
        .get_active_contract(
            v1::GetActiveContractRequest {
                request_id: fresh_request_id_bytes()?,
            },
            &meta_a,
        )
        .await;
    let gb = client_b
        .get_active_contract(
            v1::GetActiveContractRequest {
                request_id: fresh_request_id_bytes()?,
            },
            &meta_b,
        )
        .await;
    let canon_active = |r: Result<v1::GetActiveContractResponse, _>| match r {
        Ok(resp) => CanonicalAnswer::Ok(serde_json::json!({
            "database_alias": resp.database_alias,
            "result": format!("{:?}", resp.result),
        })),
        Err(err) => canonicalise_client_error(&err),
    };
    assert_answers_noninterfering(
        &format!("{label}[GetActiveContract]"),
        &canon_active(ga),
        &canon_active(gb),
    )?;

    // 2. ContractService.GetContractVersion
    let va = client_a
        .get_contract_version(
            v1::GetContractVersionRequest {
                request_id: fresh_request_id_bytes()?,
                contract_lineage: pair.a.deployed.bundle.lineage().as_str().to_owned(),
                contract_version: 1,
            },
            &meta_a,
        )
        .await;
    let vb = client_b
        .get_contract_version(
            v1::GetContractVersionRequest {
                request_id: fresh_request_id_bytes()?,
                contract_lineage: pair.b.deployed.bundle.lineage().as_str().to_owned(),
                contract_version: 1,
            },
            &meta_b,
        )
        .await;
    let canon_ver = |r: Result<v1::GetContractVersionResponse, _>| match r {
        Ok(resp) => CanonicalAnswer::Ok(serde_json::json!({
            "result": format!("{:?}", resp.result),
        })),
        Err(err) => canonicalise_client_error(&err),
    };
    assert_answers_noninterfering(
        &format!("{label}[GetContractVersion]"),
        &canon_ver(va),
        &canon_ver(vb),
    )?;

    // 3. ContractService.ExplainCommand
    let ea = client_a
        .explain_command(
            v1::ExplainCommandRequest {
                request_id: fresh_request_id_bytes()?,
                contract: active_sel(),
                command_name: command_name.to_owned(),
            },
            &meta_a,
        )
        .await;
    let eb = client_b
        .explain_command(
            v1::ExplainCommandRequest {
                request_id: fresh_request_id_bytes()?,
                contract: active_sel(),
                command_name: command_name.to_owned(),
            },
            &meta_b,
        )
        .await;
    let canon_exp = |r: Result<v1::ExplainCommandResponse, _>| match r {
        Ok(resp) => CanonicalAnswer::Ok(serde_json::json!({
            "result": format!("{:?}", resp.result),
        })),
        Err(err) => canonicalise_client_error(&err),
    };
    assert_answers_noninterfering(
        &format!("{label}[ExplainCommand]"),
        &canon_exp(ea),
        &canon_exp(eb),
    )?;

    // 4. ContractService.DiscoverCommandTools & DiscoverResources
    let ta = client_a
        .discover_command_tools(
            v1::DiscoverCommandToolsRequest {
                request_id: fresh_request_id_bytes()?,
                page: Some(v1::PageRequest {
                    limit: Some(64),
                    cursor: None,
                }),
                prior_fence: None,
                representation: v1::DiscoveryRepresentation::Full as i32,
            },
            &meta_a,
        )
        .await;
    let tb = client_b
        .discover_command_tools(
            v1::DiscoverCommandToolsRequest {
                request_id: fresh_request_id_bytes()?,
                page: Some(v1::PageRequest {
                    limit: Some(64),
                    cursor: None,
                }),
                prior_fence: None,
                representation: v1::DiscoveryRepresentation::Full as i32,
            },
            &meta_b,
        )
        .await;
    let canon_tools = |r: Result<v1::DiscoverCommandToolsResponse, _>| match r {
        Ok(resp) => match resp.result {
            Some(v1::discover_command_tools_response::Result::Page(page)) => {
                CanonicalAnswer::Ok(serde_json::json!({
                    "kind": "Page",
                    "items": format!("{:?}", page.items),
                    "next_cursor_len": page.next_cursor.as_ref().map(Vec::len),
                    "server_gen_len": page.observed_fence.as_ref().map(|f| f.server_generation.len()),
                    "operation_schemas": format!("{:?}", page.observed_fence.as_ref().map(|f| &f.operation_schemas)),
                }))
            }
            other => CanonicalAnswer::Ok(serde_json::json!({ "other": format!("{other:?}") })),
        },
        Err(err) => canonicalise_client_error(&err),
    };
    assert_answers_noninterfering(
        &format!("{label}[DiscoverCommandTools]"),
        &canon_tools(ta),
        &canon_tools(tb),
    )?;

    let ra = client_a
        .discover_resources(
            v1::DiscoverResourcesRequest {
                request_id: fresh_request_id_bytes()?,
                page: Some(v1::PageRequest {
                    limit: Some(64),
                    cursor: None,
                }),
                prior_fence: None,
                representation: v1::DiscoveryRepresentation::Full as i32,
                kind: v1::ResourceDiscoveryKind::All as i32,
            },
            &meta_a,
        )
        .await;
    let rb = client_b
        .discover_resources(
            v1::DiscoverResourcesRequest {
                request_id: fresh_request_id_bytes()?,
                page: Some(v1::PageRequest {
                    limit: Some(64),
                    cursor: None,
                }),
                prior_fence: None,
                representation: v1::DiscoveryRepresentation::Full as i32,
                kind: v1::ResourceDiscoveryKind::All as i32,
            },
            &meta_b,
        )
        .await;
    let canon_res = |r: Result<v1::DiscoverResourcesResponse, _>| match r {
        Ok(resp) => match resp.result {
            Some(v1::discover_resources_response::Result::Page(page)) => {
                CanonicalAnswer::Ok(serde_json::json!({
                    "kind": "Page",
                    "items": format!("{:?}", page.items),
                    "next_cursor_len": page.next_cursor.as_ref().map(Vec::len),
                    "server_gen_len": page.observed_fence.as_ref().map(|f| f.server_generation.len()),
                    "operation_schemas": format!("{:?}", page.observed_fence.as_ref().map(|f| &f.operation_schemas)),
                }))
            }
            other => CanonicalAnswer::Ok(serde_json::json!({ "other": format!("{other:?}") })),
        },
        Err(err) => canonicalise_client_error(&err),
    };
    assert_answers_noninterfering(
        &format!("{label}[DiscoverResources]"),
        &canon_res(ra),
        &canon_res(rb),
    )?;

    // 5. EventService.DescribeEvent
    let de_a = client_a
        .describe_event(
            v1::DescribeEventRequest {
                request_id: fresh_request_id_bytes()?,
                event_name: event_name.to_owned(),
            },
            &meta_a,
        )
        .await;
    let de_b = client_b
        .describe_event(
            v1::DescribeEventRequest {
                request_id: fresh_request_id_bytes()?,
                event_name: event_name.to_owned(),
            },
            &meta_b,
        )
        .await;
    let canon_de = |r: Result<v1::DescribeEventResponse, _>| match r {
        Ok(resp) => CanonicalAnswer::Ok(serde_json::json!({
            "result": format!("{:?}", resp.result),
        })),
        Err(err) => canonicalise_client_error(&err),
    };
    assert_answers_noninterfering(
        &format!("{label}[DescribeEvent]"),
        &canon_de(de_a),
        &canon_de(de_b),
    )?;

    // 6. ApplicationQueryService: DescribeContract, GetApplicationCatalog,
    //    CheckQuery, ExplainQuery, GetQueryModule
    let dc_a = client_a
        .describe_contract(
            app_v1::DescribeContractRequest {
                request_id: fresh_request_id_bytes()?,
                contract: None,
            },
            &meta_a,
        )
        .await;
    let dc_b = client_b
        .describe_contract(
            app_v1::DescribeContractRequest {
                request_id: fresh_request_id_bytes()?,
                contract: None,
            },
            &meta_b,
        )
        .await;
    let canon_dc = |r: Result<app_v1::DescribeContractResponse, _>| match r {
        Ok(resp) => CanonicalAnswer::Ok(serde_json::json!({
            "lineage": resp.contract_lineage,
            "version": resp.contract_version,
            "symbolic_catalog": resp.symbolic_catalog,
        })),
        Err(err) => canonicalise_client_error(&err),
    };
    assert_answers_noninterfering(
        &format!("{label}[AppDescribeContract]"),
        &canon_dc(dc_a),
        &canon_dc(dc_b),
    )?;

    let cat_a = client_a
        .get_application_catalog(
            app_v1::GetApplicationCatalogRequest {
                request_id: fresh_request_id_bytes()?,
                contract: None,
                limit: 64,
                cursor: None,
            },
            &meta_a,
        )
        .await;
    let cat_b = client_b
        .get_application_catalog(
            app_v1::GetApplicationCatalogRequest {
                request_id: fresh_request_id_bytes()?,
                contract: None,
                limit: 64,
                cursor: None,
            },
            &meta_b,
        )
        .await;
    let canon_cat = |r: Result<app_v1::GetApplicationCatalogResponse, _>| match r {
        Ok(resp) => CanonicalAnswer::Ok(serde_json::json!({
            "schema": resp.schema,
            "lineage": resp.contract_lineage,
            "version": resp.contract_version,
            "qm_count": resp.query_module_hashes.len(),
        })),
        Err(err) => canonicalise_client_error(&err),
    };
    assert_answers_noninterfering(
        &format!("{label}[GetApplicationCatalog]"),
        &canon_cat(cat_a),
        &canon_cat(cat_b),
    )?;

    let cq_a = client_a
        .check_query(
            app_v1::CheckQueryRequest {
                request_id: fresh_request_id_bytes()?,
                contract: None,
                source: sample_query_source.to_owned(),
            },
            &meta_a,
        )
        .await;
    let cq_b = client_b
        .check_query(
            app_v1::CheckQueryRequest {
                request_id: fresh_request_id_bytes()?,
                contract: None,
                source: sample_query_source.to_owned(),
            },
            &meta_b,
        )
        .await;
    let canon_cq = |r: Result<app_v1::CheckQueryResponse, _>| match r {
        Ok(resp) => CanonicalAnswer::Ok(serde_json::json!({
            "identity": format!("{:?}", resp.identity),
            "diagnostics": format!("{:?}", resp.diagnostics),
        })),
        Err(err) => canonicalise_client_error(&err),
    };
    assert_answers_noninterfering(
        &format!("{label}[CheckQuery]"),
        &canon_cq(cq_a),
        &canon_cq(cq_b),
    )?;

    let eq_a = client_a
        .explain_query(
            app_v1::ExplainQueryRequest {
                request_id: fresh_request_id_bytes()?,
                contract: None,
                query: Some(app_v1::explain_query_request::Query::Source(
                    sample_query_source.to_owned(),
                )),
                module_hash: None,
            },
            &meta_a,
        )
        .await;
    let eq_b = client_b
        .explain_query(
            app_v1::ExplainQueryRequest {
                request_id: fresh_request_id_bytes()?,
                contract: None,
                query: Some(app_v1::explain_query_request::Query::Source(
                    sample_query_source.to_owned(),
                )),
                module_hash: None,
            },
            &meta_b,
        )
        .await;
    let canon_eq = |r: Result<app_v1::ExplainQueryResponse, _>| match r {
        Ok(resp) => CanonicalAnswer::Ok(serde_json::json!({
            "plan_lines": resp.plan_lines,
            "diagnostics": format!("{:?}", resp.diagnostics),
        })),
        Err(err) => canonicalise_client_error(&err),
    };
    assert_answers_noninterfering(
        &format!("{label}[ExplainQuery]"),
        &canon_eq(eq_a),
        &canon_eq(eq_b),
    )?;

    if let (Some(qm_a), Some(qm_b)) = (
        pair.a.deployed.query_module_hash,
        pair.b.deployed.query_module_hash,
    ) {
        let gq_a = client_a
            .get_query_module(
                app_v1::GetQueryModuleRequest {
                    request_id: fresh_request_id_bytes()?,
                    contract: None,
                    module_hash: Some(qm_a.to_vec()),
                },
                &meta_a,
            )
            .await;
        let gq_b = client_b
            .get_query_module(
                app_v1::GetQueryModuleRequest {
                    request_id: fresh_request_id_bytes()?,
                    contract: None,
                    module_hash: Some(qm_b.to_vec()),
                },
                &meta_b,
            )
            .await;
        let canon_gq = |r: Result<app_v1::GetQueryModuleResponse, _>| match r {
            Ok(resp) => CanonicalAnswer::Ok(serde_json::json!({
                "module_name": resp.module.as_ref().map(|m| m.module_name.clone()),
                "module_version": resp.module.as_ref().map(|m| m.module_version),
            })),
            Err(err) => canonicalise_client_error(&err),
        };
        assert_answers_noninterfering(
            &format!("{label}[GetQueryModule]"),
            &canon_gq(gq_a),
            &canon_gq(gq_b),
        )?;
    }

    Ok(())
}

/// Differentially exercises contextual subscription RPCs (`grpc_contextual_subscription`):
/// `ConsumeContextualSubscription`, `GetContextualSubscriptionStatus`,
/// `AcknowledgeContextualSubscription`, `NegativeAcknowledgeContextualSubscription`,
/// and `ExecuteContextualReaction`.
pub(crate) async fn diff_contextual_subscription_rpcs(
    pair: &DaemonPair,
    token_a: &str,
    token_b: &str,
    org_bytes: &[u8; 16],
    label: &str,
) -> TestResult<()> {
    let rm_a = pair.a.deployed.reactive_module_hash.unwrap_or([0_u8; 32]);
    let rm_b = pair.b.deployed.reactive_module_hash.unwrap_or([0_u8; 32]);
    let mut client_a = pair.a.raw_client().await?;
    let mut client_b = pair.b.raw_client().await?;
    let meta_a = pair.a.call_meta(token_a)?;
    let meta_b = pair.b.call_meta(token_b)?;

    let make_sel = |rm_hash: [u8; 32]| v1::EventConsumerSelection {
        reactive_module_hash: rm_hash.to_vec(),
        operation_name: "ItemEvents".to_owned(),
        parameters: vec![v1::EventConsumerParameter {
            name: "org_id".to_owned(),
            value: Some(v1::Value {
                kind: Some(v1::value::Kind::UuidValue(org_bytes.to_vec())),
            }),
        }],
        consumer_name: "ni-contextual".to_owned(),
    };
    let sel_a = make_sel(rm_a);
    let sel_b = make_sel(rm_b);

    let ca = match client_a
        .consume_contextual_subscription(
            v1::ConsumeContextualSubscriptionRequest {
                request_id: fresh_request_id_bytes()?,
                selection: Some(sel_a.clone()),
                maximum_wait_nanos: 0,
                progress_cursor: Vec::new(),
            },
            &meta_a,
        )
        .await
    {
        Ok(r) => CanonicalAnswer::Ok(serde_json::json!({ "items": r.items.len() })),
        Err(err) => canonicalise_client_error(&err),
    };
    let cb = match client_b
        .consume_contextual_subscription(
            v1::ConsumeContextualSubscriptionRequest {
                request_id: fresh_request_id_bytes()?,
                selection: Some(sel_b.clone()),
                maximum_wait_nanos: 0,
                progress_cursor: Vec::new(),
            },
            &meta_b,
        )
        .await
    {
        Ok(r) => CanonicalAnswer::Ok(serde_json::json!({ "items": r.items.len() })),
        Err(err) => canonicalise_client_error(&err),
    };
    assert_answers_noninterfering(&format!("{label}[ConsumeContextualSubscription]"), &ca, &cb)?;

    let sa = match client_a
        .get_contextual_subscription_status(
            v1::GetContextualSubscriptionStatusRequest {
                request_id: fresh_request_id_bytes()?,
                selection: Some(sel_a.clone()),
            },
            &meta_a,
        )
        .await
    {
        Ok(r) => CanonicalAnswer::Ok(serde_json::json!({ "result": format!("{:?}", r.result) })),
        Err(err) => canonicalise_client_error(&err),
    };
    let sb = match client_b
        .get_contextual_subscription_status(
            v1::GetContextualSubscriptionStatusRequest {
                request_id: fresh_request_id_bytes()?,
                selection: Some(sel_b.clone()),
            },
            &meta_b,
        )
        .await
    {
        Ok(r) => CanonicalAnswer::Ok(serde_json::json!({ "result": format!("{:?}", r.result) })),
        Err(err) => canonicalise_client_error(&err),
    };
    assert_answers_noninterfering(
        &format!("{label}[GetContextualSubscriptionStatus]"),
        &sa,
        &sb,
    )?;

    let dummy_ev = Some(v1::EventId {
        commit_sequence: 1,
        event_ordinal: 0,
    });
    let aa = match client_a
        .acknowledge_contextual_subscription(
            v1::AcknowledgeContextualSubscriptionRequest {
                request_id: fresh_request_id_bytes()?,
                selection: Some(sel_a.clone()),
                event_id: dummy_ev,
                lease_token: vec![1_u8; 16],
                history_incarnation: 0,
            },
            &meta_a,
        )
        .await
    {
        Ok(r) => CanonicalAnswer::Ok(serde_json::json!({ "result": r.result })),
        Err(err) => canonicalise_client_error(&err),
    };
    let ab = match client_b
        .acknowledge_contextual_subscription(
            v1::AcknowledgeContextualSubscriptionRequest {
                request_id: fresh_request_id_bytes()?,
                selection: Some(sel_b.clone()),
                event_id: dummy_ev,
                lease_token: vec![1_u8; 16],
                history_incarnation: 0,
            },
            &meta_b,
        )
        .await
    {
        Ok(r) => CanonicalAnswer::Ok(serde_json::json!({ "result": r.result })),
        Err(err) => canonicalise_client_error(&err),
    };
    assert_answers_noninterfering(
        &format!("{label}[AcknowledgeContextualSubscription]"),
        &aa,
        &ab,
    )?;

    let na = match client_a
        .negative_acknowledge_contextual_subscription(
            v1::NegativeAcknowledgeContextualSubscriptionRequest {
                request_id: fresh_request_id_bytes()?,
                selection: Some(sel_a.clone()),
                event_id: dummy_ev,
                lease_token: vec![1_u8; 16],
                history_incarnation: 0,
                retry_delay_nanos: 0,
            },
            &meta_a,
        )
        .await
    {
        Ok(r) => CanonicalAnswer::Ok(serde_json::json!({ "result": r.result })),
        Err(err) => canonicalise_client_error(&err),
    };
    let nb = match client_b
        .negative_acknowledge_contextual_subscription(
            v1::NegativeAcknowledgeContextualSubscriptionRequest {
                request_id: fresh_request_id_bytes()?,
                selection: Some(sel_b.clone()),
                event_id: dummy_ev,
                lease_token: vec![1_u8; 16],
                history_incarnation: 0,
                retry_delay_nanos: 0,
            },
            &meta_b,
        )
        .await
    {
        Ok(r) => CanonicalAnswer::Ok(serde_json::json!({ "result": r.result })),
        Err(err) => canonicalise_client_error(&err),
    };
    assert_answers_noninterfering(
        &format!("{label}[NegativeAcknowledgeContextualSubscription]"),
        &na,
        &nb,
    )?;

    let ea = match client_a
        .execute_contextual_reaction(
            v1::ExecuteContextualReactionRequest {
                request_id: fresh_request_id_bytes()?,
                selection: Some(sel_a),
                causation_token: vec![2_u8; 16],
                reaction_name: "ReadItem".to_owned(),
                command: None,
            },
            &meta_a,
        )
        .await
    {
        Ok(r) => CanonicalAnswer::Ok(serde_json::json!({ "status": r.status })),
        Err(err) => canonicalise_client_error(&err),
    };
    let eb = match client_b
        .execute_contextual_reaction(
            v1::ExecuteContextualReactionRequest {
                request_id: fresh_request_id_bytes()?,
                selection: Some(sel_b),
                causation_token: vec![2_u8; 16],
                reaction_name: "ReadItem".to_owned(),
                command: None,
            },
            &meta_b,
        )
        .await
    {
        Ok(r) => CanonicalAnswer::Ok(serde_json::json!({ "status": r.status })),
        Err(err) => canonicalise_client_error(&err),
    };
    assert_answers_noninterfering(&format!("{label}[ExecuteContextualReaction]"), &ea, &eb)
}

/// Differentially exercises reimport and saga RPCs (`grpc_application_reimport`
/// & `grpc_saga`) under a row-policy grant.
pub(crate) async fn diff_refused_reimport_and_saga_rpcs(
    pair: &DaemonPair,
    token_a: &str,
    token_b: &str,
    label: &str,
) -> TestResult<()> {
    let mut client_a = pair.a.raw_client().await?;
    let mut client_b = pair.b.raw_client().await?;
    let meta_a = pair.a.call_meta(token_a)?;
    let meta_b = pair.b.call_meta(token_b)?;
    let op_id = uuid_bytes_from_tag(0x5a01).to_vec();

    // 1. AdminService.GetApplicationReimport
    let ga = match client_a
        .get_application_reimport(
            v1::GetApplicationReimportRequest {
                request_id: fresh_request_id_bytes()?,
                campaign_id: op_id.clone(),
            },
            &meta_a,
        )
        .await
    {
        Ok(_) => CanonicalAnswer::Ok(serde_json::json!({ "allowed": true })),
        Err(err) => canonicalise_client_error(&err),
    };
    let gb = match client_b
        .get_application_reimport(
            v1::GetApplicationReimportRequest {
                request_id: fresh_request_id_bytes()?,
                campaign_id: op_id.clone(),
            },
            &meta_b,
        )
        .await
    {
        Ok(_) => CanonicalAnswer::Ok(serde_json::json!({ "allowed": true })),
        Err(err) => canonicalise_client_error(&err),
    };
    assert_answers_noninterfering(&format!("{label}[GetApplicationReimport]"), &ga, &gb)?;

    // 2. AdminService.CancelApplicationReimport
    let ca = match client_a
        .cancel_application_reimport(
            v1::CancelApplicationReimportRequest {
                request_id: fresh_request_id_bytes()?,
                campaign_id: op_id.clone(),
            },
            &meta_a,
        )
        .await
    {
        Ok(_) => CanonicalAnswer::Ok(serde_json::json!({ "allowed": true })),
        Err(err) => canonicalise_client_error(&err),
    };
    let cb = match client_b
        .cancel_application_reimport(
            v1::CancelApplicationReimportRequest {
                request_id: fresh_request_id_bytes()?,
                campaign_id: op_id.clone(),
            },
            &meta_b,
        )
        .await
    {
        Ok(_) => CanonicalAnswer::Ok(serde_json::json!({ "allowed": true })),
        Err(err) => canonicalise_client_error(&err),
    };
    assert_answers_noninterfering(&format!("{label}[CancelApplicationReimport]"), &ca, &cb)?;

    // 3. AdminService.AbandonSaga (`grpc_saga`)
    let sa = match client_a
        .abandon_saga(
            v1::AbandonSagaRequest {
                request_id: fresh_request_id_bytes()?,
                saga_id: op_id.clone(),
                reason: "differential noninterference check".to_owned(),
            },
            &meta_a,
        )
        .await
    {
        Ok(_) => CanonicalAnswer::Ok(serde_json::json!({ "allowed": true })),
        Err(err) => canonicalise_client_error(&err),
    };
    let sb = match client_b
        .abandon_saga(
            v1::AbandonSagaRequest {
                request_id: fresh_request_id_bytes()?,
                saga_id: op_id,
                reason: "differential noninterference check".to_owned(),
            },
            &meta_b,
        )
        .await
    {
        Ok(_) => CanonicalAnswer::Ok(serde_json::json!({ "allowed": true })),
        Err(err) => canonicalise_client_error(&err),
    };
    assert_answers_noninterfering(&format!("{label}[AbandonSaga]"), &sa, &sb)
}

struct ExportRunOutput {
    pages: Vec<(CanonicalAnswer, Option<Vec<u8>>)>,
    status: CanonicalAnswer,
    cancel: CanonicalAnswer,
}

async fn run_principal_filtered_export_on(
    daemon: &RunningFixtureDaemon,
    token: &str,
    reg: &mut TokenRegistry,
) -> TestResult<ExportRunOutput> {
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
        true,
        true,
        false,
    )?;
    let start_req = StartApplicationExport::new(op_id, selection.clone(), 600);
    let budget = AttemptBudget::new(3).expect("nonzero attempt budget");
    let start = client
        .start_application_export_with_retry(&start_req, budget, &meta)
        .await;
    if let Err(err) = start {
        return Ok(ExportRunOutput {
            pages: vec![(canonicalise_client_error(&err), None)],
            status: CanonicalAnswer::Ok(serde_json::json!({ "skipped": true })),
            cancel: CanonicalAnswer::Ok(serde_json::json!({ "skipped": true })),
        });
    }

    let mut pages = Vec::new();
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
                let mut lines = Vec::with_capacity(page.canonical_json_lines.len());
                for raw_line in page.canonical_json_lines {
                    let mut val: serde_json::Value = serde_json::from_slice(&raw_line)
                        .unwrap_or_else(|_| {
                            serde_json::Value::String(
                                String::from_utf8_lossy(&raw_line).into_owned(),
                            )
                        });
                    if let Some(obj) = val.as_object_mut() {
                        // Normalise commit_sequence through TokenRegistry (NEVER strip!)
                        if let Some(seq) = obj.remove("commit_sequence").and_then(|v| v.as_u64()) {
                            obj.insert(
                                "commit_rank".to_owned(),
                                serde_json::json!(reg.commit_rank(seq)),
                            );
                        }
                        // Retain `written_at` verbatim (deterministic clocks match!).
                        // Normalise only per-database random `database_id` to presence boolean.
                        if obj.remove("database_id").is_some() {
                            obj.insert("has_database_id".to_owned(), serde_json::json!(true));
                        }
                    }
                    lines.push(val);
                }
                let next_cur = (!page.next_cursor.is_empty()).then(|| page.next_cursor.clone());
                let page_ans = CanonicalAnswer::Ok(serde_json::json!({
                    "lines": lines,
                    "operation_complete": page.operation_complete,
                    "bounded_progress": page.bounded_progress,
                    "has_next_cursor": next_cur.is_some(),
                }));
                pages.push((page_ans, next_cur.clone()));
                if page.operation_complete || next_cur.is_none() {
                    break;
                }
                cursor = next_cur.unwrap_or_default();
            }
            Err(err) => {
                pages.push((canonicalise_client_error(&err), None));
                break;
            }
        }
    }

    // Exercise GetApplicationExport on op_id.
    let status = match client.get_application_export_operation(op_id, &meta).await {
        Ok(resp) => CanonicalAnswer::Ok(serde_json::json!({
            "result_kind": match &resp.result {
                Some(v1::get_application_export_response::Result::Found(op)) => {
                    format!("Found({})", op.phase)
                }
                Some(v1::get_application_export_response::Result::NotFound(_)) => "NotFound".to_owned(),
                None => "None".to_owned(),
            },
        })),
        Err(err) => canonicalise_client_error(&err),
    };

    // Start a second export op and exercise CancelApplicationExport.
    let cancel_op_id = ApplicationExportOperationId::from_unix_milliseconds_and_random(
        crate::daemon_pair::INITIAL_CLOCK_MS as u64,
        [0x43; 10],
    )?;
    let cancel_start = StartApplicationExport::new(cancel_op_id, selection, 600);
    let cancel = match client
        .start_application_export_with_retry(&cancel_start, budget, &meta)
        .await
    {
        Ok(_) => match client
            .cancel_application_export_with_retry(cancel_op_id, budget, &meta)
            .await
        {
            Ok(resp) => CanonicalAnswer::Ok(serde_json::json!({
                "result_kind": match &resp.result {
                    Some(v1::cancel_application_export_response::Result::Found(op)) => {
                        format!("Found({})", op.phase)
                    }
                    Some(v1::cancel_application_export_response::Result::NotFound(_)) => "NotFound".to_owned(),
                    None => "None".to_owned(),
                },
            })),
            Err(err) => canonicalise_client_error(&err),
        },
        Err(err) => canonicalise_client_error(&err),
    };

    Ok(ExportRunOutput {
        pages,
        status,
        cancel,
    })
}

/// Differentially compares principal-filtered `StartApplicationExport` +
/// `GetApplicationExportPage` + `GetApplicationExport` + `CancelApplicationExport`
/// across both daemons (`grpc_application_export`).
pub(crate) async fn diff_principal_filtered_export(
    pair: &DaemonPair,
    token_a: &str,
    token_b: &str,
    reg_a: &mut TokenRegistry,
    reg_b: &mut TokenRegistry,
    label: &str,
) -> TestResult<()> {
    let out_a = run_principal_filtered_export_on(&pair.a, token_a, reg_a).await?;
    let out_b = run_principal_filtered_export_on(&pair.b, token_b, reg_b).await?;
    if out_a.pages.len() != out_b.pages.len() {
        return Err(format!(
            "{label}: export page count diverged (A={}, B={})",
            out_a.pages.len(),
            out_b.pages.len()
        )
        .into());
    }
    for (idx, ((ans_a, cur_a), (ans_b, cur_b))) in
        out_a.pages.iter().zip(out_b.pages.iter()).enumerate()
    {
        assert_answers_noninterfering(&format!("{label}[page {}]", idx + 1), ans_a, ans_b)?;
        assert_opaque_cursor_shape_equal(
            &format!("{label}[page {} cursor]", idx + 1),
            cur_a.as_deref(),
            cur_b.as_deref(),
        )?;
    }
    assert_answers_noninterfering(&format!("{label}[status]"), &out_a.status, &out_b.status)?;
    assert_answers_noninterfering(&format!("{label}[cancel]"), &out_a.cancel, &out_b.cancel)
}

fn assert_refused_authorization_denied(
    label: &str,
    ans_a: &CanonicalAnswer,
    ans_b: &CanonicalAnswer,
) -> TestResult<()> {
    assert_answers_noninterfering(label, ans_a, ans_b)?;
    match ans_a {
        CanonicalAnswer::Error { classification, .. }
            if classification == "AuthorizationDenied" =>
        {
            Ok(())
        }
        other => Err(format!(
            "{label}: expected uniform AuthorizationDenied for Decision 4 RefusedWithRowPolicyGrant RPC, got {other:?}"
        )
        .into()),
    }
}

/// Differentially proves that ALL 10 `ADR-0428` decision 4
/// `RefusedWithRowPolicyGrant` gRPC operations answer uniform
/// `AuthorizationDenied` on both World A and World B
/// (`grpc_refused_with_row_policy_grant`).
pub(crate) async fn diff_refused_grpc_operations(
    pair: &DaemonPair,
    token_a: &str,
    token_b: &str,
    label: &str,
) -> TestResult<()> {
    let mut client_a = pair.a.raw_client().await?;
    let mut client_b = pair.b.raw_client().await?;
    let meta_a = pair.a.call_meta(token_a)?;
    let meta_b = pair.b.call_meta(token_b)?;

    let first_entity_a = pair
        .a
        .deployed
        .bundle
        .schema()
        .entities()
        .first()
        .map_or(1, |e| e.id().get());
    let first_entity_b = pair
        .b
        .deployed
        .bundle
        .schema()
        .entities()
        .first()
        .map_or(1, |e| e.id().get());
    let first_index_a = pair
        .a
        .deployed
        .bundle
        .schema()
        .entities()
        .iter()
        .flat_map(|e| e.indexes())
        .next()
        .map_or(1, |i| i.id().get());
    let first_index_b = pair
        .b
        .deployed
        .bundle
        .schema()
        .entities()
        .iter()
        .flat_map(|e| e.indexes())
        .next()
        .map_or(1, |i| i.id().get());
    let first_proj_a = pair
        .a
        .deployed
        .bundle
        .projections()
        .first()
        .map_or(1, |p| p.projection_id().get());
    let first_proj_b = pair
        .b
        .deployed
        .bundle
        .projections()
        .first()
        .map_or(1, |p| p.projection_id().get());
    let active_sel = || {
        Some(v1::ContractSelection {
            selection: Some(v1::contract_selection::Selection::Active(v1::Unit {})),
        })
    };

    macro_rules! check_refused {
        ($op_name:expr, $call_a:expr, $call_b:expr) => {{
            let ans_a = match $call_a.await {
                Ok(_) => CanonicalAnswer::Ok(serde_json::json!({ "allowed": true })),
                Err(err) => canonicalise_client_error(&err),
            };
            let ans_b = match $call_b.await {
                Ok(_) => CanonicalAnswer::Ok(serde_json::json!({ "allowed": true })),
                Err(err) => canonicalise_client_error(&err),
            };
            assert_refused_authorization_denied(&format!("{label}[{}]", $op_name), &ans_a, &ans_b)?;
        }};
    }

    // 1. AdminService.Stats
    check_refused!(
        "AdminService.Stats",
        client_a.stats(
            v1::StatsRequest {
                request_id: fresh_request_id_bytes()?,
            },
            &meta_a,
        ),
        client_b.stats(
            v1::StatsRequest {
                request_id: fresh_request_id_bytes()?,
            },
            &meta_b,
        )
    );
    // 2. AdminService.ListPendingOutboxDeliveries
    check_refused!(
        "AdminService.ListPendingOutboxDeliveries",
        client_a.list_pending_outbox_deliveries(
            v1::ListPendingOutboxDeliveriesRequest {
                request_id: fresh_request_id_bytes()?,
                page: Some(v1::PageRequest {
                    limit: Some(8),
                    cursor: None,
                }),
            },
            &meta_a,
        ),
        client_b.list_pending_outbox_deliveries(
            v1::ListPendingOutboxDeliveriesRequest {
                request_id: fresh_request_id_bytes()?,
                page: Some(v1::PageRequest {
                    limit: Some(8),
                    cursor: None,
                }),
            },
            &meta_b,
        )
    );
    // 3. CommitService.GetCommit
    check_refused!(
        "CommitService.GetCommit",
        client_a.get_commit(
            v1::GetCommitRequest {
                request_id: fresh_request_id_bytes()?,
                commit_sequence: 1,
                ..Default::default()
            },
            &meta_a,
        ),
        client_b.get_commit(
            v1::GetCommitRequest {
                request_id: fresh_request_id_bytes()?,
                commit_sequence: 1,
                ..Default::default()
            },
            &meta_b,
        )
    );
    // 4. CommitService.ScanCommits
    check_refused!(
        "CommitService.ScanCommits",
        client_a.scan_commits(
            v1::ScanCommitsRequest {
                request_id: fresh_request_id_bytes()?,
                page: Some(v1::PageRequest {
                    limit: Some(4),
                    cursor: None,
                }),
                ..Default::default()
            },
            &meta_a,
        ),
        client_b.scan_commits(
            v1::ScanCommitsRequest {
                request_id: fresh_request_id_bytes()?,
                page: Some(v1::PageRequest {
                    limit: Some(4),
                    cursor: None,
                }),
                ..Default::default()
            },
            &meta_b,
        )
    );
    // 5. CommitService.SubscribeCommits
    check_refused!(
        "CommitService.SubscribeCommits",
        client_a.subscribe_commits(
            v1::SubscribeCommitsRequest {
                request_id: fresh_request_id_bytes()?,
                after_sequence: None,
                maximum_lifetime_nanos: 1_000_000_000,
                observed_history_incarnation: None,
            },
            &meta_a,
        ),
        client_b.subscribe_commits(
            v1::SubscribeCommitsRequest {
                request_id: fresh_request_id_bytes()?,
                after_sequence: None,
                maximum_lifetime_nanos: 1_000_000_000,
                observed_history_incarnation: None,
            },
            &meta_b,
        )
    );
    // 6. CommitService.TraceProvenance
    check_refused!(
        "CommitService.TraceProvenance",
        client_a.trace_provenance(
            v1::TraceProvenanceRequest {
                request_id: fresh_request_id_bytes()?,
                selector: Some(v1::ProvenanceSelection {
                    selection: Some(v1::provenance_selection::Selection::CommitSequence(1)),
                }),
            },
            &meta_a,
        ),
        client_b.trace_provenance(
            v1::TraceProvenanceRequest {
                request_id: fresh_request_id_bytes()?,
                selector: Some(v1::ProvenanceSelection {
                    selection: Some(v1::provenance_selection::Selection::CommitSequence(1)),
                }),
            },
            &meta_b,
        )
    );
    // 7. ContractService.GetReactiveWakeup
    check_refused!(
        "ContractService.GetReactiveWakeup",
        client_a.get_reactive_wakeup(
            v1::GetReactiveWakeupRequest {
                request_id: fresh_request_id_bytes()?,
            },
            &meta_a,
        ),
        client_b.get_reactive_wakeup(
            v1::GetReactiveWakeupRequest {
                request_id: fresh_request_id_bytes()?,
            },
            &meta_b,
        )
    );
    // 8. QueryService.GetEntity
    let build_first_entity_key = |daemon: &RunningFixtureDaemon| -> TestResult<Vec<u8>> {
        let entity = daemon
            .deployed
            .bundle
            .schema()
            .entities()
            .first()
            .ok_or("bundle has no entities")?;
        let mut vals = Vec::with_capacity(entity.primary_key_fields().len());
        for fid in entity.primary_key_fields() {
            let field = entity
                .record()
                .fields()
                .iter()
                .find(|f| f.id() == *fid)
                .ok_or("primary key field missing from record")?;
            let vt = field.value_type();
            let cv = if *vt == riffdb_contract_ir::ValueType::uuid() {
                riffdb_types::CanonicalValue::Uuid(uuid_bytes_from_tag(42))
            } else if *vt == riffdb_contract_ir::ValueType::u64() {
                riffdb_types::CanonicalValue::U64(1)
            } else if *vt == riffdb_contract_ir::ValueType::i64() {
                riffdb_types::CanonicalValue::I64(1)
            } else if *vt == riffdb_contract_ir::ValueType::bool() {
                riffdb_types::CanonicalValue::Bool(false)
            } else {
                riffdb_types::CanonicalValue::String(riffdb_types::CanonicalString::new(
                    "a".to_owned(),
                )?)
            };
            vals.push(cv);
        }
        Ok(entity
            .primary_key()
            .encode_entity(&vals)?
            .as_bytes()
            .to_vec())
    };
    let key_a = build_first_entity_key(&pair.a)?;
    let key_b = build_first_entity_key(&pair.b)?;
    check_refused!(
        "QueryService.GetEntity",
        client_a.get_entity(
            v1::GetEntityRequest {
                request_id: fresh_request_id_bytes()?,
                contract: active_sel(),
                entity_type_id: first_entity_a,
                entity_key: key_a,
                fields: Some(v1::FieldSelection { field_ids: vec![1] }),
            },
            &meta_a,
        ),
        client_b.get_entity(
            v1::GetEntityRequest {
                request_id: fresh_request_id_bytes()?,
                contract: active_sel(),
                entity_type_id: first_entity_b,
                entity_key: key_b,
                fields: Some(v1::FieldSelection { field_ids: vec![1] }),
            },
            &meta_b,
        )
    );
    // 9. QueryService.ScanIndex
    check_refused!(
        "QueryService.ScanIndex",
        client_a.scan_index(
            v1::ScanIndexRequest {
                request_id: fresh_request_id_bytes()?,
                contract: active_sel(),
                index_id: first_index_a,
                leading_components: Vec::new(),
                fields: Some(v1::FieldSelection { field_ids: vec![1] }),
                page: Some(v1::PageRequest {
                    limit: Some(4),
                    cursor: None,
                }),
            },
            &meta_a,
        ),
        client_b.scan_index(
            v1::ScanIndexRequest {
                request_id: fresh_request_id_bytes()?,
                contract: active_sel(),
                index_id: first_index_b,
                leading_components: Vec::new(),
                fields: Some(v1::FieldSelection { field_ids: vec![1] }),
                page: Some(v1::PageRequest {
                    limit: Some(4),
                    cursor: None,
                }),
            },
            &meta_b,
        )
    );
    // 10. QueryService.QueryProjection
    {
        let ans_a = match client_a
            .query_projection(
                v1::QueryProjectionRequest {
                    request_id: fresh_request_id_bytes()?,
                    contract: active_sel(),
                    projection_id: first_proj_a,
                    leading_components: Vec::new(),
                    required_sequence: None,
                    wait_nanos: 0,
                    page: Some(v1::PageRequest {
                        limit: Some(4),
                        cursor: None,
                    }),
                },
                &meta_a,
            )
            .await
        {
            Ok(_) => CanonicalAnswer::Ok(serde_json::json!({ "allowed": true })),
            Err(err) => canonicalise_client_error(&err),
        };
        let ans_b = match client_b
            .query_projection(
                v1::QueryProjectionRequest {
                    request_id: fresh_request_id_bytes()?,
                    contract: active_sel(),
                    projection_id: first_proj_b,
                    leading_components: Vec::new(),
                    required_sequence: None,
                    wait_nanos: 0,
                    page: Some(v1::PageRequest {
                        limit: Some(4),
                        cursor: None,
                    }),
                },
                &meta_b,
            )
            .await
        {
            Ok(_) => CanonicalAnswer::Ok(serde_json::json!({ "allowed": true })),
            Err(err) => canonicalise_client_error(&err),
        };
        if !pair.a.deployed.bundle.projections().is_empty() {
            assert_refused_authorization_denied(
                &format!("{label}[QueryService.QueryProjection]"),
                &ans_a,
                &ans_b,
            )?;
        } else {
            assert_answers_noninterfering(
                &format!("{label}[QueryService.QueryProjection]"),
                &ans_a,
                &ans_b,
            )?;
            if !matches!(ans_a, CanonicalAnswer::Error { .. }) {
                return Err(format!(
                    "{label}[QueryService.QueryProjection]: expected refusal, got {ans_a:?}"
                )
                .into());
            }
        }
    }

    Ok(())
}

/// Differentially compares a live `WatchNamedQuery` stream while hidden rows
/// are written on World B during the open stream, then commits an identical
/// follow-up visible write on BOTH worlds and verifies the very next frame on
/// both streams matches identically (`ADR-0428` decision 7.2, `grpc_live_query`).
///
/// Sleep-free: if World B emitted a spurious frame on the hidden write, its
/// next frame will contain the pre-follow-up snapshot while World A's next
/// frame contains the post-follow-up snapshot!
#[allow(clippy::too_many_arguments)]
pub(crate) async fn diff_live_watch_with_interleaved_hidden_write<F1, Fut1, F2, Fut2>(
    pair: &DaemonPair,
    token_a: &str,
    token_b: &str,
    watch_name: &str,
    params: BTreeMap<String, ApplicationValue>,
    interleave_hidden_on_b: F1,
    followup_visible_on_both: F2,
    label: &str,
) -> TestResult<()>
where
    F1: FnOnce() -> Fut1,
    Fut1: std::future::Future<Output = TestResult<()>>,
    F2: FnOnce() -> Fut2,
    Fut2: std::future::Future<Output = TestResult<()>>,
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
            Some(ApplicationLiveQueryUpdate::Reset {
                reason,
                result,
                cursor,
                history_incarnation,
                application_head,
            }) => {
                let head_rank = reg.commit_rank(application_head);
                let cursor_bytes = cursor.as_bytes().to_vec();
                (
                    CanonicalAnswer::Ok(serde_json::json!({
                        "kind": "Reset",
                        "reason": reason,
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
            Some(ApplicationLiveQueryUpdate::Patch(patch)) => {
                let head_rank = reg.commit_rank(patch.checkpoint.application_head);
                let cursor_bytes = patch.checkpoint.cursor.as_bytes().to_vec();
                (
                    CanonicalAnswer::Ok(serde_json::json!({
                        "kind": "Patch",
                        "result_field": patch.result_field,
                        "operations": format!("{:?}", patch.operations),
                        "history_incarnation": patch.checkpoint.history_incarnation,
                        "head_rank": head_rank,
                    })),
                    Some(cursor_bytes),
                )
            }
            Some(ApplicationLiveQueryUpdate::Checkpoint(cp)) => {
                let head_rank = reg.commit_rank(cp.application_head);
                let cursor_bytes = cp.cursor.as_bytes().to_vec();
                (
                    CanonicalAnswer::Ok(serde_json::json!({
                        "kind": "Checkpoint",
                        "history_incarnation": cp.history_incarnation,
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

    let first_a = stream_a.message().await?;
    let first_b = stream_b.message().await?;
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

    // Now perform an identical visible follow-up write on BOTH World A and World B,
    // and verify the very next frame emitted by BOTH streams matches identically!
    followup_visible_on_both().await?;
    let next_a = stream_a.message().await?;
    let next_b = stream_b.message().await?;
    let (n_ans_a, n_cur_a) = canonicalise_update(next_a, &mut reg_a);
    let (n_ans_b, n_cur_b) = canonicalise_update(next_b, &mut reg_b);
    assert_answers_noninterfering(
        &format!("{label}[post_interleaved_hidden]"),
        &n_ans_a,
        &n_ans_b,
    )?;
    assert_opaque_cursor_shape_equal(
        &format!("{label}[post_interleaved_hidden cursor]"),
        n_cur_a.as_deref(),
        n_cur_b.as_deref(),
    )?;

    drop(stream_a);
    drop(stream_b);
    Ok(())
}

/// Differentially exercises hosted MCP (`initialize`, `tools/list`, fixed tools,
/// refused tools, dynamic tools, `resources/list`, `resources/read`, refused
/// resources, `resources/subscribe` & `resources/unsubscribe`) against both
/// World A and World B (`ADR-0428` decision 7.3).
pub(crate) fn diff_hosted_mcp_surface(
    pair: &DaemonPair,
    token_a: &str,
    token_b: &str,
    dynamic_tool_call: Option<(&str, serde_json::Value)>,
    label: &str,
) -> TestResult<()> {
    let init_session = |addr: std::net::SocketAddr, token: &str| -> TestResult<String> {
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
        Ok(sid)
    };

    let sid_a = init_session(pair.a.mcp_addr, token_a)?;
    let sid_b = init_session(pair.b.mcp_addr, token_b)?;

    let mut calls: Vec<(&str, serde_json::Value)> = vec![
        (
            "tools/list",
            serde_json::json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} }),
        ),
        (
            "resources/list",
            serde_json::json!({ "jsonrpc": "2.0", "id": 3, "method": "resources/list", "params": {} }),
        ),
        (
            "tool:riffdb_server_health",
            serde_json::json!({
                "jsonrpc": "2.0", "id": 4, "method": "tools/call",
                "params": { "name": "riffdb_server_health", "arguments": {} }
            }),
        ),
        (
            "tool:riffdb_contract_get_active",
            serde_json::json!({
                "jsonrpc": "2.0", "id": 5, "method": "tools/call",
                "params": { "name": "riffdb_contract_get_active", "arguments": {} }
            }),
        ),
        (
            "refused_tool:riffdb_outbox_list_pending",
            serde_json::json!({
                "jsonrpc": "2.0", "id": 6, "method": "tools/call",
                "params": { "name": "riffdb_outbox_list_pending", "arguments": {} }
            }),
        ),
        (
            "refused_tool:riffdb_commit_get",
            serde_json::json!({
                "jsonrpc": "2.0", "id": 7, "method": "tools/call",
                "params": { "name": "riffdb_commit_get", "arguments": { "commit_sequence": 1 } }
            }),
        ),
        (
            "refused_tool:riffdb_commit_scan",
            serde_json::json!({
                "jsonrpc": "2.0", "id": 8, "method": "tools/call",
                "params": { "name": "riffdb_commit_scan", "arguments": {} }
            }),
        ),
        (
            "refused_tool:riffdb_provenance_trace",
            serde_json::json!({
                "jsonrpc": "2.0", "id": 9, "method": "tools/call",
                "params": { "name": "riffdb_provenance_trace", "arguments": { "commit_sequence": 1 } }
            }),
        ),
        (
            "resource:server_health",
            serde_json::json!({
                "jsonrpc": "2.0", "id": 10, "method": "resources/read",
                "params": { "uri": "riffdb://server/health" }
            }),
        ),
        (
            "resource:active_contract",
            serde_json::json!({
                "jsonrpc": "2.0", "id": 11, "method": "resources/read",
                "params": { "uri": "riffdb://contracts/active" }
            }),
        ),
        (
            "refused_resource:commit",
            serde_json::json!({
                "jsonrpc": "2.0", "id": 12, "method": "resources/read",
                "params": { "uri": "riffdb://commits/1" }
            }),
        ),
        (
            "refused_resource:reactive_wakeup",
            serde_json::json!({
                "jsonrpc": "2.0", "id": 13, "method": "resources/read",
                "params": { "uri": "riffdb://reactive/wakeup" }
            }),
        ),
        (
            "notifications:subscribe",
            serde_json::json!({
                "jsonrpc": "2.0", "id": 14, "method": "resources/subscribe",
                "params": { "uri": "riffdb://server/health" }
            }),
        ),
        (
            "notifications:unsubscribe",
            serde_json::json!({
                "jsonrpc": "2.0", "id": 15, "method": "resources/unsubscribe",
                "params": { "uri": "riffdb://server/health" }
            }),
        ),
    ];

    if let Some((dyn_name, dyn_args)) = dynamic_tool_call {
        calls.push((
            "dynamic_tool",
            serde_json::json!({
                "jsonrpc": "2.0", "id": 16, "method": "tools/call",
                "params": { "name": dyn_name, "arguments": dyn_args }
            }),
        ));
    }

    for (sub_label, payload) in calls {
        let (st_a, _, body_a) = mcp_http_post(pair.a.mcp_addr, token_a, Some(&sid_a), &payload)?;
        let (st_b, _, body_b) = mcp_http_post(pair.b.mcp_addr, token_b, Some(&sid_b), &payload)?;
        let ans_a = mcp_response_to_canonical(st_a, body_a);
        let ans_b = mcp_response_to_canonical(st_b, body_b);
        assert_answers_noninterfering(&format!("{label}[{sub_label}]"), &ans_a, &ans_b)?;
    }

    Ok(())
}

/// Differentially exercises the real `riffdb` CLI (`server health`, refused
/// `commit show`, refused `entity get`, and refused `projection query`),
/// comparing exit status, stdout, AND stderr without discarding stderr
/// (`ADR-0428` decision 7.3, `cli_commands` & `cli_refused_commands`).
pub(crate) fn diff_cli_surface(
    pair: &DaemonPair,
    token_a: &str,
    token_b: &str,
    label: &str,
) -> TestResult<()> {
    for (sub_label, args) in [
        ("server_health", &["server", "health"][..]),
        ("refused_commit_show", &["commit", "show", "1"][..]),
        (
            "refused_entity_get",
            &[
                "entity",
                "get",
                "1",
                "--entity-key",
                "AQEBAQEBAQEBAQEBAQEBAQ==",
            ][..],
        ),
        (
            "refused_projection_query",
            &["projection", "query", "1", "--input", "{}"][..],
        ),
    ] {
        let (code_a, out_a, err_a) = pair.a.run_cli(token_a, args)?;
        let (code_b, out_b, err_b) = pair.b.run_cli(token_b, args)?;
        let ans_a = cli_output_to_canonical(code_a, &out_a, &err_a);
        let ans_b = cli_output_to_canonical(code_b, &out_b, &err_b);
        assert_answers_noninterfering(&format!("{label}[cli:{sub_label}]"), &ans_a, &ans_b)?;
    }
    Ok(())
}

/// Differentially exercises `StableApplicationClient`, `ApplicationSessionService.Open`,
/// and `riffdb_driver_host` (`DriverPool` + `protocol_core::dispatch_named_query`)
/// against both World A and World B, comparing EVERY call individually via
/// `assert_answers_noninterfering` (no `.is_ok()` boolean collapsing!).
pub(crate) async fn diff_sdk_session_and_contract_calls(
    pair: &DaemonPair,
    token_a: &str,
    token_b: &str,
    driver_query: Option<(&str, BTreeMap<String, ApplicationValue>)>,
    label: &str,
) -> TestResult<()> {
    let mut client_a = pair.a.app_client().await?;
    let mut client_b = pair.b.app_client().await?;
    let meta_a = pair.a.call_meta(token_a)?;
    let meta_b = pair.b.call_meta(token_b)?;

    let lineage_a = pair.a.deployed.bundle.lineage().as_str().to_owned();
    let lineage_b = pair.b.deployed.bundle.lineage().as_str().to_owned();
    let hash_a: [u8; 32] = pair
        .a
        .deployed
        .bundle_hash
        .as_slice()
        .try_into()
        .map_err(|_| "bundle_hash must be 32 bytes")?;
    let hash_b: [u8; 32] = pair
        .b
        .deployed
        .bundle_hash
        .as_slice()
        .try_into()
        .map_err(|_| "bundle_hash must be 32 bytes")?;

    // 1. StableApplicationClient::verify_active_contract
    let va = match client_a
        .verify_active_contract(
            riffdb_client_rust::DEFAULT_DATABASE_ALIAS,
            &lineage_a,
            1,
            hash_a,
            &meta_a,
        )
        .await
    {
        Ok(res) => CanonicalAnswer::Ok(serde_json::json!({ "verified": format!("{res:?}") })),
        Err(err) => canonicalise_app_error(&err),
    };
    let vb = match client_b
        .verify_active_contract(
            riffdb_client_rust::DEFAULT_DATABASE_ALIAS,
            &lineage_b,
            1,
            hash_b,
            &meta_b,
        )
        .await
    {
        Ok(res) => CanonicalAnswer::Ok(serde_json::json!({ "verified": format!("{res:?}") })),
        Err(err) => canonicalise_app_error(&err),
    };
    assert_answers_noninterfering(&format!("{label}[verify_active_contract]"), &va, &vb)?;

    // 1b. StableApplicationClient::describe_active_contract_identity
    let da = match client_a
        .describe_active_contract_identity(None, &meta_a)
        .await
    {
        Ok(res) => CanonicalAnswer::Ok(serde_json::json!({ "identity": format!("{res:?}") })),
        Err(err) => canonicalise_app_error(&err),
    };
    let db = match client_b
        .describe_active_contract_identity(None, &meta_b)
        .await
    {
        Ok(res) => CanonicalAnswer::Ok(serde_json::json!({ "identity": format!("{res:?}") })),
        Err(err) => canonicalise_app_error(&err),
    };
    assert_answers_noninterfering(
        &format!("{label}[describe_active_contract_identity]"),
        &da,
        &db,
    )?;

    // 2. StableApplicationClient::preflight_application_features
    let pa = match client_a
        .preflight_application_features(ApplicationContract::Active, &meta_a)
        .await
    {
        Ok(res) => CanonicalAnswer::Ok(serde_json::json!({ "features": format!("{res:?}") })),
        Err(err) => canonicalise_app_error(&err),
    };
    let pb = match client_b
        .preflight_application_features(ApplicationContract::Active, &meta_b)
        .await
    {
        Ok(res) => CanonicalAnswer::Ok(serde_json::json!({ "features": format!("{res:?}") })),
        Err(err) => canonicalise_app_error(&err),
    };
    assert_answers_noninterfering(&format!("{label}[preflight]"), &pa, &pb)?;

    // 3. DriverPool::connect_verified_tls (`sdk_driver`)
    let da = match riffdb_driver_host::DriverPool::connect_verified_tls(&pair.a.tls_config()?).await
    {
        Ok(_) => CanonicalAnswer::Ok(serde_json::json!({ "connected": true })),
        Err(err) => CanonicalAnswer::Error {
            code: format!("{err:?}"),
            classification: "DriverHost".to_owned(),
            retryable: None,
            resource: None,
        },
    };
    let db = match riffdb_driver_host::DriverPool::connect_verified_tls(&pair.b.tls_config()?).await
    {
        Ok(_) => CanonicalAnswer::Ok(serde_json::json!({ "connected": true })),
        Err(err) => CanonicalAnswer::Error {
            code: format!("{err:?}"),
            classification: "DriverHost".to_owned(),
            retryable: None,
            resource: None,
        },
    };
    assert_answers_noninterfering(&format!("{label}[driver_pool_connect]"), &da, &db)?;

    // 4. riffdb_driver_host::dispatch_named_query (`sdk_driver`)
    if let Some((qname, params)) = driver_query {
        let qa = NamedQuery::new(
            ApplicationContract::Active,
            qname.to_owned(),
            pair.a.deployed.query_module_hash,
            params.clone(),
            None,
        )?;
        let qb = NamedQuery::new(
            ApplicationContract::Active,
            qname.to_owned(),
            pair.b.deployed.query_module_hash,
            params,
            None,
        )?;
        let dqa = match riffdb_driver_host::dispatch_named_query(&mut client_a, &meta_a, qa, false)
            .await
        {
            Ok(riffdb_driver_host::QueryDispatchResult::Records(page)) => {
                CanonicalAnswer::Ok(serde_json::json!({
                    "outcome": page.outcome,
                    "fields": format!("{:?}", page.fields),
                    "disposition": format!("{:?}", page.disposition),
                    "has_next": page.next_cursor.is_some(),
                }))
            }
            Ok(riffdb_driver_host::QueryDispatchResult::Wire(w)) => {
                CanonicalAnswer::Ok(serde_json::json!({ "wire": format!("{w:?}") }))
            }
            Err(err) => canonicalise_app_error(&err),
        };
        let dqb = match riffdb_driver_host::dispatch_named_query(&mut client_b, &meta_b, qb, false)
            .await
        {
            Ok(riffdb_driver_host::QueryDispatchResult::Records(page)) => {
                CanonicalAnswer::Ok(serde_json::json!({
                    "outcome": page.outcome,
                    "fields": format!("{:?}", page.fields),
                    "disposition": format!("{:?}", page.disposition),
                    "has_next": page.next_cursor.is_some(),
                }))
            }
            Ok(riffdb_driver_host::QueryDispatchResult::Wire(w)) => {
                CanonicalAnswer::Ok(serde_json::json!({ "wire": format!("{w:?}") }))
            }
            Err(err) => canonicalise_app_error(&err),
        };
        assert_answers_noninterfering(&format!("{label}[driver_dispatch_query]"), &dqa, &dqb)?;
    }

    // 5. StableApplicationClient::open_bounded_session (`grpc_bounded_session` & `sdk_rust`)
    let mut qm_a = Vec::new();
    if let Some(h) = pair.a.deployed.query_module_hash {
        qm_a.push(h);
    }
    let mut qm_b = Vec::new();
    if let Some(h) = pair.b.deployed.query_module_hash {
        qm_b.push(h);
    }
    let id_a = ApplicationSessionIdentity::new(lineage_a, 1, hash_a, qm_a, hash_a, 16)?;
    let id_b = ApplicationSessionIdentity::new(lineage_b, 1, hash_b, qm_b, hash_b, 16)?;
    let sa = match client_a.open_bounded_session(id_a, &meta_a).await {
        Ok(_) => CanonicalAnswer::Ok(serde_json::json!({ "opened": true })),
        Err(err) => canonicalise_app_error(&err),
    };
    let sb = match client_b.open_bounded_session(id_b, &meta_b).await {
        Ok(_) => CanonicalAnswer::Ok(serde_json::json!({ "opened": true })),
        Err(err) => canonicalise_app_error(&err),
    };
    assert_answers_noninterfering(&format!("{label}[open_bounded_session]"), &sa, &sb)
}
