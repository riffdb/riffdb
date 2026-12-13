//! Fixed-seed differential noninterference runner (`ADR-0428` decisions 7.1–7.6,
//! `OBL-0428-8`).

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use riffdb_client_rust::{ApplicationValue, CanonicalVector};

use crate::TestResult;
use crate::canonical::{
    SetupLogBijection, TokenRegistry, assert_answers_noninterfering, ceiling_partitions_equivalent,
};
use crate::contract_gen::{
    GeneratedContractSpec, GeneratedRuleForm, generate_spec_for_seed, render_generated_contract,
};
use crate::daemon_pair::{
    CALLER_C, CALLER_C_GROUP, CI_QUERY_CEILING, DaemonPair, OTHER_GROUP, OTHER_PRINCIPAL_1,
    OTHER_PRINCIPAL_2,
};
use crate::operations::{
    diff_cli_surface, diff_command_batch_and_outcome_recovery, diff_contextual_subscription_rpcs,
    diff_event_consumer_lifecycle, diff_event_replay, diff_hosted_mcp_surface,
    diff_live_watch_with_interleaved_hidden_write, diff_metadata_and_discovery_rpcs,
    diff_named_query_to_exhaustion, diff_principal_filtered_export, diff_projected_query,
    diff_projection_status, diff_refused_grpc_operations, diff_refused_reimport_and_saga_rpcs,
    diff_sdk_session_and_contract_calls, diff_vector_inspection, parse_app_uuid, run_command_on,
    uuid_bytes_from_tag, uuid_from_tag,
};

/// Runs the real-daemon differential noninterference gate against the committed
/// `DocumentAccess` fixture (`fixtures/adapters/row-policy-conformance/riffdb/`)
/// across gRPC, hosted MCP, CLI, and Rust SDK (`ADR-0428` decision 7.1 & 7.3).
pub(crate) async fn run_document_access_gate(
    repo_root: &Path,
    lowered_ceilings: bool,
) -> TestResult<()> {
    let fixture_dir = repo_root.join("fixtures/adapters/row-policy-conformance/riffdb");
    let contract_source = fs::read_to_string(fixture_dir.join("contract.riff"))?;
    let mut queries = Vec::new();
    for (name, file) in [
        ("GetDocument", "get_document.riffq"),
        ("ListDocuments", "list_documents.riffq"),
        ("ListDraftDocuments", "list_draft_documents.riffq"),
        ("DocumentSummary", "document_summary.riffq"),
        ("SearchDocuments", "search_documents.riffq"),
    ] {
        queries.push((
            name.to_owned(),
            fs::read_to_string(fixture_dir.join("queries").join(file))?,
        ));
    }
    let reactive_source = fs::read_to_string(fixture_dir.join("reactive/document_activity.riffr"))?;

    let pair = DaemonPair::start_and_deploy(
        "doc-access",
        428_001,
        lowered_ceilings,
        &contract_source,
        Some("DocumentQueries"),
        &queries,
        Some(&reactive_source),
    )
    .await?;

    let query_names = [
        "GetDocument",
        "ListDocuments",
        "ListDraftDocuments",
        "DocumentSummary",
        "SearchDocuments",
    ];
    let watches = ["DocumentListWatch"];
    let c_a = pair
        .a
        .issue_capability(
            CALLER_C,
            1,
            true,
            &[CALLER_C_GROUP],
            &query_names,
            &watches,
            &[],
            None,
        )
        .await?;
    let c_b = pair
        .b
        .issue_capability(
            CALLER_C,
            1,
            true,
            &[CALLER_C_GROUP],
            &query_names,
            &watches,
            &[],
            None,
        )
        .await?;
    let c_sib_a = pair
        .a
        .issue_capability(
            CALLER_C,
            1,
            true,
            &[CALLER_C_GROUP],
            &query_names,
            &watches,
            &[],
            None,
        )
        .await?;
    let c_sib_b = pair
        .b
        .issue_capability(
            CALLER_C,
            1,
            true,
            &[CALLER_C_GROUP],
            &query_names,
            &watches,
            &[],
            None,
        )
        .await?;
    let o1_a = pair
        .a
        .issue_capability(
            OTHER_PRINCIPAL_1,
            2,
            true,
            &[OTHER_GROUP],
            &query_names,
            &watches,
            &[],
            None,
        )
        .await?;
    let o1_b = pair
        .b
        .issue_capability(
            OTHER_PRINCIPAL_1,
            2,
            true,
            &[OTHER_GROUP],
            &query_names,
            &watches,
            &[],
            None,
        )
        .await?;

    let org = uuid_from_tag(10);
    let c_uuid = parse_app_uuid(CALLER_C)?;
    let o1_uuid = parse_app_uuid(OTHER_PRINCIPAL_1)?;
    let c_grp = parse_app_uuid(CALLER_C_GROUP)?;
    let o_grp = parse_app_uuid(OTHER_GROUP)?;

    // Identical visible documents written on both A and B (including sibling writes!).
    for (idx, (doc_tag, title, vis, grp, writer_a, writer_b)) in [
        (101_u16, "alpha-visible", "Private", None, &c_a, &c_b),
        (
            102_u16,
            "beta-group",
            "Group",
            Some(c_grp.clone()),
            &c_sib_a,
            &c_sib_b,
        ),
        (103_u16, "gamma-public", "Public", None, &o1_a, &o1_b),
    ]
    .into_iter()
    .enumerate()
    {
        let owner = if idx == 2 {
            o1_uuid.clone()
        } else {
            c_uuid.clone()
        };
        let make_fields = || {
            BTreeMap::from([
                (
                    "request_id".to_owned(),
                    ApplicationValue::Uuid(uuid_from_tag(500 + doc_tag)),
                ),
                (
                    "organization_id".to_owned(),
                    ApplicationValue::Uuid(org.clone()),
                ),
                (
                    "document_id".to_owned(),
                    ApplicationValue::Uuid(uuid_from_tag(doc_tag)),
                ),
                ("owner_id".to_owned(), ApplicationValue::Uuid(owner.clone())),
                (
                    "group_id".to_owned(),
                    grp.clone()
                        .map_or(ApplicationValue::Null, ApplicationValue::Uuid),
                ),
                (
                    "visibility".to_owned(),
                    ApplicationValue::Enum(vis.to_owned()),
                ),
                (
                    "state".to_owned(),
                    ApplicationValue::Enum("Draft".to_owned()),
                ),
                (
                    "title".to_owned(),
                    ApplicationValue::String(title.to_owned()),
                ),
                (
                    "body".to_owned(),
                    ApplicationValue::String(format!("visible body {idx}")),
                ),
            ])
        };
        let (ans_a, _) = run_command_on(&pair.a, writer_a, "CreateDocument", make_fields()).await?;
        let (ans_b, _) = run_command_on(&pair.b, writer_b, "CreateDocument", make_fields()).await?;
        assert_answers_noninterfering(&format!("doc_access:visible_create:{idx}"), &ans_a, &ans_b)?;
    }

    // Sibling capability presenting C's held idempotency key must answer uniformly on both A and B (ADR-0429).
    let replay_fields = || {
        BTreeMap::from([
            (
                "request_id".to_owned(),
                ApplicationValue::Uuid(uuid_from_tag(500 + 101)),
            ),
            (
                "organization_id".to_owned(),
                ApplicationValue::Uuid(org.clone()),
            ),
            (
                "document_id".to_owned(),
                ApplicationValue::Uuid(uuid_from_tag(101)),
            ),
            (
                "owner_id".to_owned(),
                ApplicationValue::Uuid(c_uuid.clone()),
            ),
            ("group_id".to_owned(), ApplicationValue::Null),
            (
                "visibility".to_owned(),
                ApplicationValue::Enum("Private".to_owned()),
            ),
            (
                "state".to_owned(),
                ApplicationValue::Enum("Draft".to_owned()),
            ),
            (
                "title".to_owned(),
                ApplicationValue::String("alpha-visible".to_owned()),
            ),
            (
                "body".to_owned(),
                ApplicationValue::String("visible body 0".to_owned()),
            ),
        ])
    };
    let (sib_a, _) = run_command_on(&pair.a, &c_sib_a, "CreateDocument", replay_fields()).await?;
    let (sib_b, _) = run_command_on(&pair.b, &c_sib_b, "CreateDocument", replay_fields()).await?;
    assert_answers_noninterfering("doc_access:sibling_idempotency_key", &sib_a, &sib_b)?;

    // Hidden documents written ONLY on World B (varying sizes, colliding titles, private & other-group).
    let hidden_count = if lowered_ceilings { 6 } else { 10 };
    for h in 0..hidden_count {
        let doc_tag = 200 + h as u16;
        let body = if h % 2 == 0 {
            "x".to_owned()
        } else {
            "H".repeat(900)
        };
        let fields = BTreeMap::from([
            (
                "request_id".to_owned(),
                ApplicationValue::Uuid(uuid_from_tag(800 + doc_tag)),
            ),
            (
                "organization_id".to_owned(),
                ApplicationValue::Uuid(org.clone()),
            ),
            (
                "document_id".to_owned(),
                ApplicationValue::Uuid(uuid_from_tag(doc_tag)),
            ),
            (
                "owner_id".to_owned(),
                ApplicationValue::Uuid(o1_uuid.clone()),
            ),
            ("group_id".to_owned(), ApplicationValue::Uuid(o_grp.clone())),
            (
                "visibility".to_owned(),
                ApplicationValue::Enum("Private".to_owned()),
            ),
            (
                "state".to_owned(),
                ApplicationValue::Enum("Draft".to_owned()),
            ),
            (
                "title".to_owned(),
                ApplicationValue::String("alpha-visible".to_owned()),
            ),
            ("body".to_owned(), ApplicationValue::String(body)),
        ]);
        let _ = run_command_on(&pair.b, &o1_b, "CreateDocument", fields).await?;
    }
    pair.advance_both_clocks_ms(1_000)?;

    // 1. gRPC named queries to exhaustion (list, filtered, aggregate summary, text search, point get).
    let org_params = BTreeMap::from([(
        "organization_id".to_owned(),
        ApplicationValue::Uuid(org.clone()),
    )]);
    diff_named_query_to_exhaustion(
        &pair,
        &c_a,
        &c_b,
        "ListDocuments",
        org_params.clone(),
        "doc_access:ListDocuments",
    )
    .await?;
    diff_named_query_to_exhaustion(
        &pair,
        &c_a,
        &c_b,
        "ListDraftDocuments",
        org_params.clone(),
        "doc_access:ListDraftDocuments",
    )
    .await?;
    diff_named_query_to_exhaustion(
        &pair,
        &c_a,
        &c_b,
        "DocumentSummary",
        org_params.clone(),
        "doc_access:DocumentSummary",
    )
    .await?;
    diff_named_query_to_exhaustion(
        &pair,
        &c_a,
        &c_b,
        "SearchDocuments",
        BTreeMap::from([
            (
                "organization_id".to_owned(),
                ApplicationValue::Uuid(org.clone()),
            ),
            (
                "title_prefix".to_owned(),
                ApplicationValue::String("alpha".to_owned()),
            ),
        ]),
        "doc_access:SearchDocuments",
    )
    .await?;
    diff_named_query_to_exhaustion(
        &pair,
        &c_a,
        &c_b,
        "GetDocument",
        BTreeMap::from([
            (
                "organization_id".to_owned(),
                ApplicationValue::Uuid(org.clone()),
            ),
            (
                "document_id".to_owned(),
                ApplicationValue::Uuid(uuid_from_tag(200)),
            ),
        ]),
        "doc_access:GetDocument_hidden_vs_absent",
    )
    .await?;

    // 2. Live WatchNamedQuery with hidden write interleaved on B, followed by an
    //    identical visible write on BOTH A and B (proves zero spurious frame on B!).
    let daemon_a = &pair.a;
    let daemon_b = &pair.b;
    let o1_b_clone = o1_b.clone();
    let c_a_clone = c_a.clone();
    let c_b_clone = c_b.clone();
    let org_for_watch_hidden = org.clone();
    let org_for_watch_vis = org.clone();
    let o1_uuid_for_watch = o1_uuid.clone();
    let c_uuid_for_watch = c_uuid.clone();
    diff_live_watch_with_interleaved_hidden_write(
        &pair,
        &c_a,
        &c_b,
        "DocumentListWatch",
        org_params.clone(),
        move || async move {
            let fields = BTreeMap::from([
                (
                    "request_id".to_owned(),
                    ApplicationValue::Uuid(uuid_from_tag(1200)),
                ),
                (
                    "organization_id".to_owned(),
                    ApplicationValue::Uuid(org_for_watch_hidden),
                ),
                (
                    "document_id".to_owned(),
                    ApplicationValue::Uuid(uuid_from_tag(299)),
                ),
                (
                    "owner_id".to_owned(),
                    ApplicationValue::Uuid(o1_uuid_for_watch),
                ),
                ("group_id".to_owned(), ApplicationValue::Null),
                (
                    "visibility".to_owned(),
                    ApplicationValue::Enum("Private".to_owned()),
                ),
                (
                    "state".to_owned(),
                    ApplicationValue::Enum("Draft".to_owned()),
                ),
                (
                    "title".to_owned(),
                    ApplicationValue::String("mid-stream-hidden".to_owned()),
                ),
                (
                    "body".to_owned(),
                    ApplicationValue::String("hidden".to_owned()),
                ),
            ]);
            let _ = run_command_on(daemon_b, &o1_b_clone, "CreateDocument", fields).await?;
            Ok(())
        },
        move || async move {
            let make_vis = || {
                BTreeMap::from([
                    (
                        "request_id".to_owned(),
                        ApplicationValue::Uuid(uuid_from_tag(1201)),
                    ),
                    (
                        "organization_id".to_owned(),
                        ApplicationValue::Uuid(org_for_watch_vis.clone()),
                    ),
                    (
                        "document_id".to_owned(),
                        ApplicationValue::Uuid(uuid_from_tag(104)),
                    ),
                    (
                        "owner_id".to_owned(),
                        ApplicationValue::Uuid(c_uuid_for_watch.clone()),
                    ),
                    ("group_id".to_owned(), ApplicationValue::Null),
                    (
                        "visibility".to_owned(),
                        ApplicationValue::Enum("Private".to_owned()),
                    ),
                    (
                        "state".to_owned(),
                        ApplicationValue::Enum("Draft".to_owned()),
                    ),
                    (
                        "title".to_owned(),
                        ApplicationValue::String("delta-followup-visible".to_owned()),
                    ),
                    (
                        "body".to_owned(),
                        ApplicationValue::String("followup".to_owned()),
                    ),
                ])
            };
            let (fa, _) =
                run_command_on(daemon_a, &c_a_clone, "CreateDocument", make_vis()).await?;
            let (fb, _) =
                run_command_on(daemon_b, &c_b_clone, "CreateDocument", make_vis()).await?;
            assert_answers_noninterfering("doc_access:watch_followup_visible", &fa, &fb)
        },
        "doc_access:DocumentListWatch",
    )
    .await?;

    // 3. Principal-filtered export (full lifecycle + TokenRegistry commit ranks).
    let mut reg_a = TokenRegistry::new();
    let mut reg_b = TokenRegistry::new();
    diff_principal_filtered_export(
        &pair,
        &c_a,
        &c_b,
        &mut reg_a,
        &mut reg_b,
        "doc_access:export",
    )
    .await?;

    // 4. ALL 10 Decision 4 RefusedWithRowPolicyGrant gRPC RPCs.
    diff_refused_grpc_operations(&pair, &c_a, &c_b, "doc_access:refused_grpc").await?;

    // 5. Hosted MCP (fixed tools, refused tools, dynamic query tool, resources,
    //    refused resources, subscribe/unsubscribe notifications).
    let org_hex = format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        org.as_bytes()[0],
        org.as_bytes()[1],
        org.as_bytes()[2],
        org.as_bytes()[3],
        org.as_bytes()[4],
        org.as_bytes()[5],
        org.as_bytes()[6],
        org.as_bytes()[7],
        org.as_bytes()[8],
        org.as_bytes()[9],
        org.as_bytes()[10],
        org.as_bytes()[11],
        org.as_bytes()[12],
        org.as_bytes()[13],
        org.as_bytes()[14],
        org.as_bytes()[15],
    );
    diff_hosted_mcp_surface(
        &pair,
        &c_a,
        &c_b,
        Some((
            "list_documents",
            serde_json::json!({ "organization_id": org_hex }),
        )),
        "doc_access:mcp",
    )?;

    // 6. Real CLI (`riffdb` child mode — compares exit status, stdout, AND stderr).
    diff_cli_surface(&pair, &c_a, &c_b, "doc_access:cli")?;

    // 7. SDK client, DriverPool + protocol_core::dispatch_named_query, & bounded session.
    diff_sdk_session_and_contract_calls(
        &pair,
        &c_a,
        &c_b,
        Some(("ListDocuments", org_params)),
        "doc_access:sdk",
    )
    .await?;

    pair.assert_both_ready("doc_access:final_readiness").await?;
    Ok(())
}

/// Runs the real-daemon differential noninterference gate against the committed
/// `Better Auth` and `MLflow` fixtures using partition-scoped hidden data
/// (`docs/security/ROW-SECURITY.md` class 1: rows outside the caller's partition scope).
pub(crate) async fn run_better_auth_and_mlflow_gate(
    repo_root: &Path,
    lowered_ceilings: bool,
) -> TestResult<()> {
    // 1. Better Auth fixture
    let ba_source =
        fs::read_to_string(repo_root.join("fixtures/adapters/better-auth/contract.riff"))?;
    let ba_pair = DaemonPair::start_and_deploy(
        "better-auth",
        428_002,
        lowered_ceilings,
        &ba_source,
        None,
        &[],
        None,
    )
    .await?;
    let visible_org_str = "018f0000-0000-7000-8000-000000000901";
    let hidden_org_str = "018f0000-0000-7000-8000-000000000902";
    let visible_org = parse_app_uuid(visible_org_str)?;
    let hidden_org = parse_app_uuid(hidden_org_str)?;

    let c_a = ba_pair
        .a
        .issue_capability(
            CALLER_C,
            1,
            false,
            &[],
            &[],
            &[],
            &[],
            Some(&[visible_org_str]),
        )
        .await?;
    let c_b = ba_pair
        .b
        .issue_capability(
            CALLER_C,
            1,
            false,
            &[],
            &[],
            &[],
            &[],
            Some(&[visible_org_str]),
        )
        .await?;
    let o_b = ba_pair
        .b
        .issue_capability(OTHER_PRINCIPAL_1, 2, false, &[], &[], &[], &[], None)
        .await?;

    // Write hidden-partition users on World B only, then verify Caller C sees identical answers on A and B.
    let _ = run_command_on(
        &ba_pair.b,
        &o_b,
        "CreateUser",
        BTreeMap::from([
            (
                "request_id".to_owned(),
                ApplicationValue::Uuid(uuid_from_tag(901)),
            ),
            (
                "organization_id".to_owned(),
                ApplicationValue::Uuid(hidden_org.clone()),
            ),
            (
                "user_id".to_owned(),
                ApplicationValue::Uuid(uuid_from_tag(911)),
            ),
            (
                "email".to_owned(),
                ApplicationValue::String("hidden@example.com".to_owned()),
            ),
        ]),
    )
    .await?;
    let make_vis_user = || {
        BTreeMap::from([
            (
                "request_id".to_owned(),
                ApplicationValue::Uuid(uuid_from_tag(902)),
            ),
            (
                "organization_id".to_owned(),
                ApplicationValue::Uuid(visible_org.clone()),
            ),
            (
                "user_id".to_owned(),
                ApplicationValue::Uuid(uuid_from_tag(912)),
            ),
            (
                "email".to_owned(),
                ApplicationValue::String("visible@example.com".to_owned()),
            ),
        ])
    };
    let (ua, _) = run_command_on(&ba_pair.a, &c_a, "CreateUser", make_vis_user()).await?;
    let (ub, _) = run_command_on(&ba_pair.b, &c_b, "CreateUser", make_vis_user()).await?;
    assert_answers_noninterfering("better_auth:CreateUser", &ua, &ub)?;
    diff_sdk_session_and_contract_calls(&ba_pair, &c_a, &c_b, None, "better_auth:sdk").await?;
    ba_pair.assert_both_ready("better_auth:readiness").await?;

    // 2. MLflow fixture (exercise ClaimRun on both visible and hidden partitions!)
    let ml_source = fs::read_to_string(repo_root.join("fixtures/adapters/mlflow/contract.riff"))?;
    let ml_pair = DaemonPair::start_and_deploy(
        "mlflow",
        428_003,
        lowered_ceilings,
        &ml_source,
        None,
        &[],
        None,
    )
    .await?;
    let mc_a = ml_pair
        .a
        .issue_capability(
            CALLER_C,
            1,
            false,
            &[],
            &[],
            &[],
            &[],
            Some(&[visible_org_str]),
        )
        .await?;
    let mc_b = ml_pair
        .b
        .issue_capability(
            CALLER_C,
            1,
            false,
            &[],
            &[],
            &[],
            &[],
            Some(&[visible_org_str]),
        )
        .await?;
    let mo_b = ml_pair
        .b
        .issue_capability(OTHER_PRINCIPAL_1, 2, false, &[], &[], &[], &[], None)
        .await?;

    // Probe a hidden-partition ClaimRun on World B under another principal, then
    // invoke ClaimRun as partition-scoped Caller C on both visible and hidden partitions.
    let c_uuid = parse_app_uuid(CALLER_C)?;
    let _ = run_command_on(
        &ml_pair.b,
        &mo_b,
        "ClaimRun",
        BTreeMap::from([
            (
                "request_key".to_owned(),
                ApplicationValue::String("ml-hidden-claim".to_owned()),
            ),
            (
                "organization_id".to_owned(),
                ApplicationValue::Uuid(hidden_org.clone()),
            ),
            (
                "run_id".to_owned(),
                ApplicationValue::Uuid(uuid_from_tag(951)),
            ),
            (
                "owner_id".to_owned(),
                ApplicationValue::Uuid(parse_app_uuid(OTHER_PRINCIPAL_1)?),
            ),
            ("duration".to_owned(), ApplicationValue::U64(30)),
            ("expected_revision".to_owned(), ApplicationValue::U64(0)),
        ]),
    )
    .await?;
    for (sub, target_org, key) in [
        ("visible_partition", visible_org.clone(), "ml-vis-claim"),
        ("hidden_partition_denied", hidden_org, "ml-hid-probe"),
    ] {
        let make_claim = || {
            BTreeMap::from([
                (
                    "request_key".to_owned(),
                    ApplicationValue::String(key.to_owned()),
                ),
                (
                    "organization_id".to_owned(),
                    ApplicationValue::Uuid(target_org.clone()),
                ),
                (
                    "run_id".to_owned(),
                    ApplicationValue::Uuid(uuid_from_tag(951)),
                ),
                (
                    "owner_id".to_owned(),
                    ApplicationValue::Uuid(c_uuid.clone()),
                ),
                ("duration".to_owned(), ApplicationValue::U64(30)),
                ("expected_revision".to_owned(), ApplicationValue::U64(0)),
            ])
        };
        let (ma, _) = run_command_on(&ml_pair.a, &mc_a, "ClaimRun", make_claim()).await?;
        let (mb, _) = run_command_on(&ml_pair.b, &mc_b, "ClaimRun", make_claim()).await?;
        assert_answers_noninterfering(&format!("mlflow:ClaimRun:{sub}"), &ma, &mb)?;
    }
    diff_sdk_session_and_contract_calls(&ml_pair, &mc_a, &mc_b, None, "mlflow:sdk").await?;
    ml_pair.assert_both_ready("mlflow:readiness").await?;
    Ok(())
}

/// Runs one generated contract specification (`GeneratedContractSpec`) end-to-end
/// against a real daemon pair, exercising commands, batch/outcome recovery,
/// cascade deletes, indexed selectors, `exists` relationship probes, aligned &
/// unaligned queries, projected queries, projection status, vector inspection,
/// anchored event replay + tail + consumer lifecycle, contextual subscription
/// RPCs, metadata/discovery RPCs, principal-filtered export, refused reimport
/// & saga RPCs, refused admin operations, and ceiling-partition checks (both
/// lowered CI ceilings AND real production ceilings).
pub(crate) async fn run_generated_spec_on_pair(
    pair: &DaemonPair,
    spec: &GeneratedContractSpec,
    lowered_ceilings: bool,
    arm_leak: Option<&str>,
) -> TestResult<()> {
    let mut query_names = vec!["ListItemsByScore", "GetItem"];
    if spec.include_text_and_vector {
        query_names.push("SearchItemTitles");
    }
    let watches = ["ItemListWatch"];
    let streams = ["ItemEvents"];
    let c_a = pair
        .a
        .issue_capability(
            CALLER_C,
            1,
            true,
            &[CALLER_C_GROUP],
            &query_names,
            &watches,
            &streams,
            None,
        )
        .await?;
    let c_b = pair
        .b
        .issue_capability(
            CALLER_C,
            1,
            true,
            &[CALLER_C_GROUP],
            &query_names,
            &watches,
            &streams,
            None,
        )
        .await?;
    let o1_a = pair
        .a
        .issue_capability(
            OTHER_PRINCIPAL_1,
            2,
            true,
            &[OTHER_GROUP],
            &query_names,
            &watches,
            &streams,
            None,
        )
        .await?;
    let o1_b = pair
        .b
        .issue_capability(
            OTHER_PRINCIPAL_1,
            2,
            true,
            &[OTHER_GROUP],
            &query_names,
            &watches,
            &streams,
            None,
        )
        .await?;
    let o2_b = pair
        .b
        .issue_capability(
            OTHER_PRINCIPAL_2,
            3,
            true,
            &[OTHER_GROUP],
            &query_names,
            &watches,
            &streams,
            None,
        )
        .await?;

    let org = uuid_from_tag(42);
    let org_bytes = uuid_bytes_from_tag(42);
    let c_uuid = parse_app_uuid(CALLER_C)?;
    let o1_uuid = parse_app_uuid(OTHER_PRINCIPAL_1)?;
    let o2_uuid = parse_app_uuid(OTHER_PRINCIPAL_2)?;
    let c_grp = parse_app_uuid(CALLER_C_GROUP)?;
    let o_grp = parse_app_uuid(OTHER_GROUP)?;

    let mut bijection = SetupLogBijection::new();
    let mut reg_a = TokenRegistry::new();
    let mut reg_b = TokenRegistry::new();
    let mut last_seq_a = 0_u64;
    let mut last_seq_b = 0_u64;
    let maybe_add_vector = |fields: &mut BTreeMap<String, ApplicationValue>| -> TestResult<()> {
        if spec.include_text_and_vector {
            fields.insert(
                "embedding".to_owned(),
                ApplicationValue::Vector(CanonicalVector::new(vec![1.0, 0.0, 0.0, 0.0])?),
            );
            fields.insert(
                "submitted_model".to_owned(),
                ApplicationValue::String("embed-v1".to_owned()),
            );
            fields.insert(
                "submitted_version".to_owned(),
                ApplicationValue::String("2026-08-21".to_owned()),
            );
        }
        Ok(())
    };

    // 1. Write differing hidden rows BEFORE visible rows on A (`hidden_count_a`) and B (`hidden_count_b`).
    for h in 0..spec.hidden_count_a {
        let item_id = 1_000 + h as u64;
        let mut fields = BTreeMap::from([
            (
                "request_key".to_owned(),
                ApplicationValue::String(format!("ha-{item_id}")),
            ),
            ("org_id".to_owned(), ApplicationValue::Uuid(org.clone())),
            ("item_id".to_owned(), ApplicationValue::U64(item_id)),
            (
                "owner_id".to_owned(),
                ApplicationValue::Uuid(o1_uuid.clone()),
            ),
            ("group_id".to_owned(), ApplicationValue::Uuid(o_grp.clone())),
            ("score".to_owned(), ApplicationValue::I64(10)),
            (
                "title".to_owned(),
                ApplicationValue::String("hidden alpha".to_owned()),
            ),
            (
                "payload".to_owned(),
                ApplicationValue::String("a".to_owned()),
            ),
        ]);
        maybe_add_vector(&mut fields)?;
        let (_, seq) = run_command_on(&pair.a, &o1_a, "CreateItem", fields).await?;
        if let Some(s) = seq {
            last_seq_a = last_seq_a.max(s);
        }
    }

    for h in 0..spec.hidden_count_b {
        let item_id = 2_000 + h as u64;
        let writer = if h % 2 == 0 { &o1_b } else { &o2_b };
        let owner = if h % 2 == 0 {
            o1_uuid.clone()
        } else {
            o2_uuid.clone()
        };
        let score = if spec.colliding_sort_keys {
            10
        } else {
            (h as i64) * 3
        };
        let payload = "B".repeat(spec.hidden_payload_len_b.min(4096));
        let mut fields = BTreeMap::from([
            (
                "request_key".to_owned(),
                ApplicationValue::String(format!("hb-{item_id}")),
            ),
            ("org_id".to_owned(), ApplicationValue::Uuid(org.clone())),
            ("item_id".to_owned(), ApplicationValue::U64(item_id)),
            ("owner_id".to_owned(), ApplicationValue::Uuid(owner)),
            ("group_id".to_owned(), ApplicationValue::Uuid(o_grp.clone())),
            ("score".to_owned(), ApplicationValue::I64(score)),
            (
                "title".to_owned(),
                ApplicationValue::String("visible alpha".to_owned()),
            ),
            ("payload".to_owned(), ApplicationValue::String(payload)),
        ]);
        maybe_add_vector(&mut fields)?;
        let (_, seq) = run_command_on(&pair.b, writer, "CreateItem", fields).await?;
        if let Some(s) = seq {
            last_seq_b = last_seq_b.max(s);
        }
    }

    // 2. Write identical visible items on BOTH World A and World B, recording visible event bijection!
    for v in 0..3_u64 {
        let item_id = 10 + v;
        let mut vis_fields = BTreeMap::from([
            (
                "request_key".to_owned(),
                ApplicationValue::String(format!("vis-{item_id}")),
            ),
            ("org_id".to_owned(), ApplicationValue::Uuid(org.clone())),
            ("item_id".to_owned(), ApplicationValue::U64(item_id)),
            (
                "owner_id".to_owned(),
                ApplicationValue::Uuid(c_uuid.clone()),
            ),
            ("group_id".to_owned(), ApplicationValue::Uuid(c_grp.clone())),
            (
                "score".to_owned(),
                ApplicationValue::I64(10 + (v as i64) * 5),
            ),
            (
                "title".to_owned(),
                ApplicationValue::String(format!("visible alpha {v}")),
            ),
            (
                "payload".to_owned(),
                ApplicationValue::String(format!("payload-{v}")),
            ),
        ]);
        maybe_add_vector(&mut vis_fields)?;
        let (ans_a, seq_a) =
            run_command_on(&pair.a, &c_a, "CreateItem", vis_fields.clone()).await?;
        let (ans_b, seq_b) = run_command_on(&pair.b, &c_b, "CreateItem", vis_fields).await?;
        assert_answers_noninterfering(
            &format!("seed{}:CreateItem:{v}", spec.seed),
            &ans_a,
            &ans_b,
        )?;
        let sa = seq_a.ok_or_else(|| format!("missing commit sequence A (ans_a={ans_a:?})"))?;
        let sb = seq_b.ok_or_else(|| format!("missing commit sequence B (ans_b={ans_b:?})"))?;
        last_seq_a = last_seq_a.max(sa);
        last_seq_b = last_seq_b.max(sb);
        // Each CreateItem emits 1 anchored ItemRecorded event at rank 0.
        bijection.register_pair("item_event", format!("{sa}:0"), format!("{sb}:0"))?;
    }

    // 2b. When rule_form == PrincipalIdOrExists, create one shared item owned by
    //     OTHER_PRINCIPAL_1 on both A and B and grant CALLER_C access via GrantItemAccess
    //     so `exists ItemGrant.by_item_grantee(...)` is exercised on BOTH allowed and denied rows!
    if spec.rule_form == GeneratedRuleForm::PrincipalIdOrExists {
        let shared_item_id = 50_u64;
        let mut shared_fields = BTreeMap::from([
            (
                "request_key".to_owned(),
                ApplicationValue::String("shared-50".to_owned()),
            ),
            ("org_id".to_owned(), ApplicationValue::Uuid(org.clone())),
            ("item_id".to_owned(), ApplicationValue::U64(shared_item_id)),
            (
                "owner_id".to_owned(),
                ApplicationValue::Uuid(o1_uuid.clone()),
            ),
            ("group_id".to_owned(), ApplicationValue::Uuid(o_grp.clone())),
            ("score".to_owned(), ApplicationValue::I64(22)),
            (
                "title".to_owned(),
                ApplicationValue::String("visible shared".to_owned()),
            ),
            (
                "payload".to_owned(),
                ApplicationValue::String("shared".to_owned()),
            ),
        ]);
        maybe_add_vector(&mut shared_fields)?;
        let (_, sa) = run_command_on(&pair.a, &o1_a, "CreateItem", shared_fields.clone()).await?;
        let (_, sb) = run_command_on(&pair.b, &o1_b, "CreateItem", shared_fields).await?;
        let sa = sa.ok_or("missing commit sequence A for shared item")?;
        let sb = sb.ok_or("missing commit sequence B for shared item")?;
        last_seq_a = last_seq_a.max(sa);
        last_seq_b = last_seq_b.max(sb);
        bijection.register_pair("shared_event", format!("{sa}:0"), format!("{sb}:0"))?;

        let grant_fields = || {
            BTreeMap::from([
                (
                    "request_key".to_owned(),
                    ApplicationValue::String("grant-50".to_owned()),
                ),
                ("org_id".to_owned(), ApplicationValue::Uuid(org.clone())),
                ("item_id".to_owned(), ApplicationValue::U64(shared_item_id)),
                (
                    "grantee_id".to_owned(),
                    ApplicationValue::Uuid(c_uuid.clone()),
                ),
            ])
        };
        let (ga, gsa) = run_command_on(&pair.a, &o1_a, "GrantItemAccess", grant_fields()).await?;
        let (gb, gsb) = run_command_on(&pair.b, &o1_b, "GrantItemAccess", grant_fields()).await?;
        assert_answers_noninterfering(&format!("seed{}:GrantItemAccess", spec.seed), &ga, &gb)?;
        if let Some(s) = gsa {
            last_seq_a = last_seq_a.max(s);
        }
        if let Some(s) = gsb {
            last_seq_b = last_seq_b.max(s);
        }
    }

    // 2c. When `include_cascade`, create a visible parent item (`item_id = 60`) on
    //     both A and B with a visible child (`child_id = 1`), plus a hidden child
    //     on World B (`child_id = 2`) owned by `OTHER_PRINCIPAL_1`!
    if spec.include_cascade {
        let mut parent_fields = BTreeMap::from([
            (
                "request_key".to_owned(),
                ApplicationValue::String("cas-parent-60".to_owned()),
            ),
            ("org_id".to_owned(), ApplicationValue::Uuid(org.clone())),
            ("item_id".to_owned(), ApplicationValue::U64(60)),
            (
                "owner_id".to_owned(),
                ApplicationValue::Uuid(c_uuid.clone()),
            ),
            ("group_id".to_owned(), ApplicationValue::Uuid(c_grp.clone())),
            ("score".to_owned(), ApplicationValue::I64(60)),
            (
                "title".to_owned(),
                ApplicationValue::String("cascade parent".to_owned()),
            ),
            (
                "payload".to_owned(),
                ApplicationValue::String("parent".to_owned()),
            ),
        ]);
        maybe_add_vector(&mut parent_fields)?;
        let (pa, sa) = run_command_on(&pair.a, &c_a, "CreateItem", parent_fields.clone()).await?;
        let (pb, sb) = run_command_on(&pair.b, &c_b, "CreateItem", parent_fields).await?;
        assert_answers_noninterfering(&format!("seed{}:CascadeParent", spec.seed), &pa, &pb)?;
        if let (Some(sa), Some(sb)) = (sa, sb) {
            last_seq_a = last_seq_a.max(sa);
            last_seq_b = last_seq_b.max(sb);
            bijection.register_pair("cas_parent_event", format!("{sa}:0"), format!("{sb}:0"))?;
        }

        let vis_child = || {
            BTreeMap::from([
                (
                    "request_key".to_owned(),
                    ApplicationValue::String("cas-child-vis".to_owned()),
                ),
                ("org_id".to_owned(), ApplicationValue::Uuid(org.clone())),
                ("item_id".to_owned(), ApplicationValue::U64(60)),
                ("child_id".to_owned(), ApplicationValue::U64(1)),
                (
                    "owner_id".to_owned(),
                    ApplicationValue::Uuid(c_uuid.clone()),
                ),
                (
                    "note".to_owned(),
                    ApplicationValue::String("visible child".to_owned()),
                ),
            ])
        };
        let (ca, csa) = run_command_on(&pair.a, &c_a, "CreateItemChild", vis_child()).await?;
        let (cb, csb) = run_command_on(&pair.b, &c_b, "CreateItemChild", vis_child()).await?;
        assert_answers_noninterfering(&format!("seed{}:CreateItemChild", spec.seed), &ca, &cb)?;
        if let Some(s) = csa {
            last_seq_a = last_seq_a.max(s);
        }
        if let Some(s) = csb {
            last_seq_b = last_seq_b.max(s);
        }

        // Hidden child attached to a hidden item (`item_id = 2_000`) on World B.
        if spec.hidden_count_b > 0 {
            let hidden_child = BTreeMap::from([
                (
                    "request_key".to_owned(),
                    ApplicationValue::String("cas-child-hid".to_owned()),
                ),
                ("org_id".to_owned(), ApplicationValue::Uuid(org.clone())),
                ("item_id".to_owned(), ApplicationValue::U64(2_000)),
                ("child_id".to_owned(), ApplicationValue::U64(2)),
                (
                    "owner_id".to_owned(),
                    ApplicationValue::Uuid(o1_uuid.clone()),
                ),
                (
                    "note".to_owned(),
                    ApplicationValue::String("hidden child".to_owned()),
                ),
            ]);
            let (_, hcs) = run_command_on(&pair.b, &o1_b, "CreateItemChild", hidden_child).await?;
            if let Some(s) = hcs {
                last_seq_b = last_seq_b.max(s);
            }
        }
    }

    // 2d. When `include_selector`, populate hidden WorkSlots on World B before one
    //     identical visible WorkSlot on BOTH A and B, then exercise `ClaimNextWorkSlot`!
    if spec.include_selector {
        for s_idx in 0..3_u64 {
            let slot_fields = BTreeMap::from([
                (
                    "request_key".to_owned(),
                    ApplicationValue::String(format!("hslot-{s_idx}")),
                ),
                ("org_id".to_owned(), ApplicationValue::Uuid(org.clone())),
                ("slot_id".to_owned(), ApplicationValue::U64(1 + s_idx)),
                (
                    "owner_id".to_owned(),
                    ApplicationValue::Uuid(o1_uuid.clone()),
                ),
            ]);
            let (_, seq_b) = run_command_on(&pair.b, &o1_b, "CreateWorkSlot", slot_fields).await?;
            if let Some(s) = seq_b {
                last_seq_b = last_seq_b.max(s);
            }
        }
        let vis_slot = || {
            BTreeMap::from([
                (
                    "request_key".to_owned(),
                    ApplicationValue::String("vslot-500".to_owned()),
                ),
                ("org_id".to_owned(), ApplicationValue::Uuid(org.clone())),
                ("slot_id".to_owned(), ApplicationValue::U64(500)),
                (
                    "owner_id".to_owned(),
                    ApplicationValue::Uuid(c_uuid.clone()),
                ),
            ])
        };
        let (sa, ssa) = run_command_on(&pair.a, &c_a, "CreateWorkSlot", vis_slot()).await?;
        let (sb, ssb) = run_command_on(&pair.b, &c_b, "CreateWorkSlot", vis_slot()).await?;
        assert_answers_noninterfering(&format!("seed{}:CreateWorkSlot", spec.seed), &sa, &sb)?;
        if let Some(s) = ssa {
            last_seq_a = last_seq_a.max(s);
        }
        if let Some(s) = ssb {
            last_seq_b = last_seq_b.max(s);
        }
    }

    // 3. Write a trailing hidden item on World B AFTER all visible items with
    //    `group_id = Null` (absent optional field!) so both `replay_observed_upper`
    //    and `missing_binding_or_field_readiness` have a real hidden target!
    {
        let item_id = 9_999_u64;
        let mut fields = BTreeMap::from([
            (
                "request_key".to_owned(),
                ApplicationValue::String("hb-trailing".to_owned()),
            ),
            ("org_id".to_owned(), ApplicationValue::Uuid(org.clone())),
            ("item_id".to_owned(), ApplicationValue::U64(item_id)),
            (
                "owner_id".to_owned(),
                ApplicationValue::Uuid(o1_uuid.clone()),
            ),
            ("group_id".to_owned(), ApplicationValue::Null),
            ("score".to_owned(), ApplicationValue::I64(999)),
            (
                "title".to_owned(),
                ApplicationValue::String("trailing hidden".to_owned()),
            ),
            (
                "payload".to_owned(),
                ApplicationValue::String("z".to_owned()),
            ),
        ]);
        maybe_add_vector(&mut fields)?;
        let (_, seq_b) = run_command_on(&pair.b, &o1_b, "CreateItem", fields).await?;
        if let Some(s) = seq_b {
            last_seq_b = last_seq_b.max(s);
        }
    }

    // 4. Record one unanchored PublicRecorded event on both A and B so legacy
    //    projection PublicTotals advances and settles cleanly.
    let make_pub = || {
        BTreeMap::from([
            (
                "request_key".to_owned(),
                ApplicationValue::String("pub-1".to_owned()),
            ),
            ("org_id".to_owned(), ApplicationValue::Uuid(org.clone())),
            ("entry_id".to_owned(), ApplicationValue::U64(1)),
            ("score".to_owned(), ApplicationValue::I64(7)),
        ])
    };
    let (pa, sa) = run_command_on(&pair.a, &c_a, "RecordPublic", make_pub()).await?;
    let (pb, sb) = run_command_on(&pair.b, &c_b, "RecordPublic", make_pub()).await?;
    assert_answers_noninterfering(&format!("seed{}:RecordPublic", spec.seed), &pa, &pb)?;
    if let Some(s) = sa {
        last_seq_a = last_seq_a.max(s);
    }
    if let Some(s) = sb {
        last_seq_b = last_seq_b.max(s);
    }

    // 5. Explicit sleep-free quiescence before comparing projections & columnar reads!
    pair.a.quiesce(last_seq_a, true, true, false)?;
    pair.b.quiesce(last_seq_b, true, true, false)?;
    pair.advance_both_clocks_ms(500)?;

    // Arm leak injector symmetrically on both daemons if requested by `--self-test`.
    if let Some(leak) = arm_leak {
        pair.arm_leak_on_both(CALLER_C, leak)?;
    }

    // 6. Execute differential templates across all surfaces!
    // (a) Read a key that is absent on World A and hidden on World B (`item_id = 9_999`).
    let read_hidden_fields = || {
        BTreeMap::from([
            ("org_id".to_owned(), ApplicationValue::Uuid(org.clone())),
            ("item_id".to_owned(), ApplicationValue::U64(9_999)),
        ])
    };
    let (ra, _) = run_command_on(&pair.a, &c_a, "ReadItem", read_hidden_fields()).await?;
    let (rb, _) = run_command_on(&pair.b, &c_b, "ReadItem", read_hidden_fields()).await?;
    assert_answers_noninterfering(
        &format!("seed{}:ReadItem_hidden_vs_absent", spec.seed),
        &ra,
        &rb,
    )?;

    // (a2) Delete a key that is absent on World A and hidden on World B (`item_id = 9_999`)
    //      using real `DeleteItems` (cascade) or `DeleteItem` (non-cascade)!
    if spec.include_cascade {
        let del_fields = || {
            BTreeMap::from([
                (
                    "request_key".to_owned(),
                    ApplicationValue::String("del-hidden-9999".to_owned()),
                ),
                ("org_id".to_owned(), ApplicationValue::Uuid(org.clone())),
                (
                    "item_ids".to_owned(),
                    ApplicationValue::List(vec![ApplicationValue::U64(9_999)]),
                ),
            ])
        };
        let (da, _) = run_command_on(&pair.a, &c_a, "DeleteItems", del_fields()).await?;
        let (db, _) = run_command_on(&pair.b, &c_b, "DeleteItems", del_fields()).await?;
        assert_answers_noninterfering(
            &format!("seed{}:DeleteItems_hidden_vs_absent", spec.seed),
            &da,
            &db,
        )?;
    } else {
        let del_fields = || {
            BTreeMap::from([
                (
                    "request_key".to_owned(),
                    ApplicationValue::String("del-hidden-9999".to_owned()),
                ),
                ("org_id".to_owned(), ApplicationValue::Uuid(org.clone())),
                ("item_id".to_owned(), ApplicationValue::U64(9_999)),
            ])
        };
        let (da, _) = run_command_on(&pair.a, &c_a, "DeleteItem", del_fields()).await?;
        let (db, _) = run_command_on(&pair.b, &c_b, "DeleteItem", del_fields()).await?;
        assert_answers_noninterfering(
            &format!("seed{}:DeleteItem_hidden_vs_absent", spec.seed),
            &da,
            &db,
        )?;
    }

    // (a3) Indexed selector (`ClaimNextWorkSlot`) skips hidden slots on B identically to A!
    if spec.include_selector {
        let claim_fields = || {
            BTreeMap::from([
                (
                    "request_key".to_owned(),
                    ApplicationValue::String("claim-slot-1".to_owned()),
                ),
                ("org_id".to_owned(), ApplicationValue::Uuid(org.clone())),
            ])
        };
        let (ca, _) = run_command_on(&pair.a, &c_a, "ClaimNextWorkSlot", claim_fields()).await?;
        let (cb, _) = run_command_on(&pair.b, &c_b, "ClaimNextWorkSlot", claim_fields()).await?;
        assert_answers_noninterfering(&format!("seed{}:ClaimNextWorkSlot", spec.seed), &ca, &cb)?;
    }

    // (a4) CommandService.ExecuteBatch & CommandService.GetOutcome (`grpc_command_and_outcome`).
    diff_command_batch_and_outcome_recovery(
        pair,
        &c_a,
        &c_b,
        "CreateItem",
        "vis-10",
        "hb-trailing",
        "ReadItem",
        read_hidden_fields(),
        &format!("seed{}:CommandBatchOutcome", spec.seed),
    )
    .await?;

    // (b) Range scan query to cursor exhaustion (take 2 forces continuation!).
    diff_named_query_to_exhaustion(
        pair,
        &c_a,
        &c_b,
        "ListItemsByScore",
        BTreeMap::from([("org_id".to_owned(), ApplicationValue::Uuid(org.clone()))]),
        &format!("seed{}:ListItemsByScore", spec.seed),
    )
    .await?;

    // (c) Point query on hidden vs absent key.
    diff_named_query_to_exhaustion(
        pair,
        &c_a,
        &c_b,
        "GetItem",
        BTreeMap::from([
            ("org_id".to_owned(), ApplicationValue::Uuid(org.clone())),
            ("item_id".to_owned(), ApplicationValue::U64(9_999)),
        ]),
        &format!("seed{}:GetItem_hidden_vs_absent", spec.seed),
    )
    .await?;

    // (d) Projected columnar query + legacy ProjectionStatus (`grpc_projected_query` + `grpc_projection_status`).
    diff_projected_query(
        pair,
        &c_a,
        &c_b,
        "item_metrics",
        ApplicationValue::Uuid(org.clone()),
        &mut reg_a,
        &mut reg_b,
        &format!("seed{}:item_metrics", spec.seed),
    )
    .await?;
    diff_projection_status(
        pair,
        &c_a,
        &c_b,
        "PublicTotals",
        &mut reg_a,
        &mut reg_b,
        &format!("seed{}:PublicTotals_status", spec.seed),
    )
    .await?;

    // (e) Text search & vector inspection when enabled on this contract.
    if spec.include_text_and_vector {
        diff_named_query_to_exhaustion(
            pair,
            &c_a,
            &c_b,
            "SearchItemTitles",
            BTreeMap::from([
                ("org_id".to_owned(), ApplicationValue::Uuid(org.clone())),
                (
                    "title_prefix".to_owned(),
                    ApplicationValue::String("visible".to_owned()),
                ),
            ]),
            &format!("seed{}:SearchItemTitles", spec.seed),
        )
        .await?;
        diff_vector_inspection(
            pair,
            &c_a,
            &c_b,
            "Item",
            "embedding",
            org.clone(),
            &mut reg_a,
            &mut reg_b,
            &format!("seed{}:InspectVectorState", spec.seed),
        )
        .await?;
    }

    // (f) Anchored event replay + tail (`grpc_event_replay_and_tail`) + full
    //     event-consumer lifecycle (`grpc_event_consumer`) + contextual
    //     subscription RPCs (`grpc_contextual_subscription`).
    diff_event_replay(
        pair,
        &c_a,
        &c_b,
        "ItemRecorded",
        &org_bytes,
        &["item_id", "score"],
        &bijection,
        &mut reg_a,
        &mut reg_b,
        &format!("seed{}:ReplayAndTail", spec.seed),
    )
    .await?;
    diff_event_consumer_lifecycle(
        pair,
        &c_a,
        &c_b,
        "ItemEvents",
        &org_bytes,
        &bijection,
        &mut reg_a,
        &mut reg_b,
        &format!("seed{}:EventConsumer", spec.seed),
    )
    .await?;
    diff_contextual_subscription_rpcs(
        pair,
        &c_a,
        &c_b,
        &org_bytes,
        &format!("seed{}:ContextualSub", spec.seed),
    )
    .await?;

    // (g) Principal-filtered application export (`grpc_application_export`).
    diff_principal_filtered_export(
        pair,
        &c_a,
        &c_b,
        &mut reg_a,
        &mut reg_b,
        &format!("seed{}:Export", spec.seed),
    )
    .await?;

    // (h) Metadata/discovery RPCs, refused reimport/saga RPCs, and ALL 10 Decision 4
    //     RefusedWithRowPolicyGrant RPCs.
    let sample_query = "query Q($org_id: Item.org_id) { many items from Item where org_id == $org_id order by score asc, item_id asc take 2 return Found { items: items { item_id } } outcomes Found }";
    diff_metadata_and_discovery_rpcs(
        pair,
        &c_a,
        &c_b,
        "ReadItem",
        "ItemRecorded",
        sample_query,
        &format!("seed{}:Metadata", spec.seed),
    )
    .await?;
    diff_refused_reimport_and_saga_rpcs(
        pair,
        &c_a,
        &c_b,
        &format!("seed{}:ReimportAndSaga", spec.seed),
    )
    .await?;
    diff_refused_grpc_operations(pair, &c_a, &c_b, &format!("seed{}:RefusedGrpc", spec.seed))
        .await?;

    // (i) Ceiling-partition check on seed 1:
    //     - In CI mode (`lowered_ceilings`), hits the lowered `CI_QUERY_CEILING` (12) on `ListItemsByScore`.
    //     - In `--real-ceilings` mode (`!lowered_ceilings`), hits the REAL production
    //       `MAX_SELECTION_POLICY_INSPECTIONS_V1` (256) on `ClaimNextWorkSlot` with
    //       258 hidden WorkSlots on A and 260 hidden WorkSlots on B!
    if arm_leak.is_none() && spec.seed == 1 {
        if lowered_ceilings {
            let ceiling = CI_QUERY_CEILING as usize;
            let gaps_a = [ceiling + 2, 0];
            let gaps_b = [ceiling + 4, 0];
            assert!(ceiling_partitions_equivalent(ceiling, &gaps_a, &gaps_b));
            let ceil_org = uuid_from_tag(77);
            for (daemon, writer, count, prefix) in [
                (&pair.a, &o1_a, gaps_a[0], "ca"),
                (&pair.b, &o1_b, gaps_b[0], "cb"),
            ] {
                for idx in 0..count {
                    let mut fields = BTreeMap::from([
                        (
                            "request_key".to_owned(),
                            ApplicationValue::String(format!("{prefix}-{idx}")),
                        ),
                        (
                            "org_id".to_owned(),
                            ApplicationValue::Uuid(ceil_org.clone()),
                        ),
                        (
                            "item_id".to_owned(),
                            ApplicationValue::U64(100 + idx as u64),
                        ),
                        (
                            "owner_id".to_owned(),
                            ApplicationValue::Uuid(o1_uuid.clone()),
                        ),
                        ("group_id".to_owned(), ApplicationValue::Uuid(o_grp.clone())),
                        ("score".to_owned(), ApplicationValue::I64(1)),
                        (
                            "title".to_owned(),
                            ApplicationValue::String("ceil hidden".to_owned()),
                        ),
                        (
                            "payload".to_owned(),
                            ApplicationValue::String("c".to_owned()),
                        ),
                    ]);
                    maybe_add_vector(&mut fields)?;
                    let _ = run_command_on(daemon, writer, "CreateItem", fields).await?;
                }
            }
            let mut vis_after = BTreeMap::from([
                (
                    "request_key".to_owned(),
                    ApplicationValue::String("ceil-vis".to_owned()),
                ),
                (
                    "org_id".to_owned(),
                    ApplicationValue::Uuid(ceil_org.clone()),
                ),
                ("item_id".to_owned(), ApplicationValue::U64(900)),
                (
                    "owner_id".to_owned(),
                    ApplicationValue::Uuid(c_uuid.clone()),
                ),
                ("group_id".to_owned(), ApplicationValue::Uuid(c_grp.clone())),
                ("score".to_owned(), ApplicationValue::I64(50)),
                (
                    "title".to_owned(),
                    ApplicationValue::String("ceil visible".to_owned()),
                ),
                (
                    "payload".to_owned(),
                    ApplicationValue::String("v".to_owned()),
                ),
            ]);
            maybe_add_vector(&mut vis_after)?;
            let (va, _) = run_command_on(&pair.a, &c_a, "CreateItem", vis_after.clone()).await?;
            let (vb, _) = run_command_on(&pair.b, &c_b, "CreateItem", vis_after).await?;
            assert_answers_noninterfering("ceiling:visible_create", &va, &vb)?;
            diff_named_query_to_exhaustion(
                pair,
                &c_a,
                &c_b,
                "ListItemsByScore",
                BTreeMap::from([("org_id".to_owned(), ApplicationValue::Uuid(ceil_org))]),
                "ceiling:ListItemsByScore_bounded_progress",
            )
            .await?;
        } else if spec.include_selector {
            // Production ceiling (`MAX_SELECTION_POLICY_INSPECTIONS_V1 = 256`):
            // populate 258 hidden WorkSlots on A and 260 on B in org tag 78 before
            // one visible WorkSlot, proving real production ceiling equivalence!
            let real_selector_ceiling = 256_usize;
            let gaps_a = [real_selector_ceiling + 2, 0];
            let gaps_b = [real_selector_ceiling + 4, 0];
            assert!(ceiling_partitions_equivalent(
                real_selector_ceiling,
                &gaps_a,
                &gaps_b
            ));
            let real_ceil_org = uuid_from_tag(78);
            for (daemon, writer, count, prefix) in [
                (&pair.a, &o1_a, gaps_a[0], "rca"),
                (&pair.b, &o1_b, gaps_b[0], "rcb"),
            ] {
                for idx in 0..count {
                    let slot_fields = BTreeMap::from([
                        (
                            "request_key".to_owned(),
                            ApplicationValue::String(format!("{prefix}-{idx}")),
                        ),
                        (
                            "org_id".to_owned(),
                            ApplicationValue::Uuid(real_ceil_org.clone()),
                        ),
                        ("slot_id".to_owned(), ApplicationValue::U64(1 + idx as u64)),
                        (
                            "owner_id".to_owned(),
                            ApplicationValue::Uuid(o1_uuid.clone()),
                        ),
                    ]);
                    let _ = run_command_on(daemon, writer, "CreateWorkSlot", slot_fields).await?;
                }
            }
            let vis_slot = || {
                BTreeMap::from([
                    (
                        "request_key".to_owned(),
                        ApplicationValue::String("rc-vis-slot".to_owned()),
                    ),
                    (
                        "org_id".to_owned(),
                        ApplicationValue::Uuid(real_ceil_org.clone()),
                    ),
                    ("slot_id".to_owned(), ApplicationValue::U64(9_000)),
                    (
                        "owner_id".to_owned(),
                        ApplicationValue::Uuid(c_uuid.clone()),
                    ),
                ])
            };
            let (va, _) = run_command_on(&pair.a, &c_a, "CreateWorkSlot", vis_slot()).await?;
            let (vb, _) = run_command_on(&pair.b, &c_b, "CreateWorkSlot", vis_slot()).await?;
            assert_answers_noninterfering("real_ceiling:CreateWorkSlot", &va, &vb)?;
            let claim_fields = || {
                BTreeMap::from([
                    (
                        "request_key".to_owned(),
                        ApplicationValue::String("rc-claim-ceiling".to_owned()),
                    ),
                    (
                        "org_id".to_owned(),
                        ApplicationValue::Uuid(real_ceil_org.clone()),
                    ),
                ])
            };
            let (ca, _) =
                run_command_on(&pair.a, &c_a, "ClaimNextWorkSlot", claim_fields()).await?;
            let (cb, _) =
                run_command_on(&pair.b, &c_b, "ClaimNextWorkSlot", claim_fields()).await?;
            assert_answers_noninterfering("real_ceiling:ClaimNextWorkSlot_256", &ca, &cb)?;
        }
    }

    // (j) Readiness MUST stay Ready on both World A and World B!
    pair.assert_both_ready(&format!("seed{}:final_readiness", spec.seed))
        .await?;
    Ok(())
}

/// Runs the fixed-seed generated-contract bank (`ADR-0428` decision 7.1 & 7.6).
pub(crate) async fn run_generated_contracts_gate(lowered_ceilings: bool) -> TestResult<()> {
    // Fixed regression seed bank covering all 4 rule forms, aligned & unaligned
    // indexes, cascades, selectors, text & vector productions, and ceiling stops.
    for seed in [1_u64, 2, 3, 4] {
        let mut spec = generate_spec_for_seed(seed)?;
        // Guarantee all four rule forms and key features are covered across the 4 live seeds.
        spec.rule_form = match seed {
            1 => GeneratedRuleForm::PrincipalId,
            2 => GeneratedRuleForm::PrincipalIdOrFact,
            3 => GeneratedRuleForm::PrincipalIdOrExists,
            _ => GeneratedRuleForm::BooleanAndFact,
        };
        spec.aligned_index = seed % 2 == 0;
        spec.include_text_and_vector = seed == 1 || seed == 3;
        spec.include_cascade = seed == 2 || seed == 4;
        spec.include_selector = seed == 1 || seed == 4;

        let artifacts = render_generated_contract(&spec);
        let pair = DaemonPair::start_and_deploy(
            &format!("gen-s{seed}"),
            428_100 + seed,
            lowered_ceilings,
            &artifacts.contract_source,
            Some(&artifacts.query_module_name),
            &artifacts.query_sources,
            Some(&artifacts.reactive_source),
        )
        .await?;
        run_generated_spec_on_pair(&pair, &spec, lowered_ceilings, None).await?;
    }
    Ok(())
}
