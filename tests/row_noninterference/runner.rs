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
    GeneratedContractSpec, generate_spec_for_seed, render_generated_contract,
};
use crate::daemon_pair::{
    CALLER_C, CALLER_C_GROUP, CI_QUERY_CEILING, DaemonPair, OTHER_GROUP, OTHER_PRINCIPAL_1,
    OTHER_PRINCIPAL_2,
};
use crate::operations::{
    diff_cli_surface, diff_event_replay, diff_hosted_mcp_surface,
    diff_live_watch_with_interleaved_hidden_write, diff_named_query_to_exhaustion,
    diff_principal_filtered_export, diff_projected_query, diff_refused_grpc_operations,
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

    // 1. gRPC named queries to exhaustion (list, filtered, search, point get).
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

    // 2. Live WatchNamedQuery with hidden write interleaved while open.
    let daemon_b = &pair.b;
    let o1_b_clone = o1_b.clone();
    let org_for_watch = org.clone();
    let o1_uuid_for_watch = o1_uuid.clone();
    diff_live_watch_with_interleaved_hidden_write(
        &pair,
        &c_a,
        &c_b,
        "DocumentListWatch",
        org_params,
        move || async move {
            let fields = BTreeMap::from([
                (
                    "request_id".to_owned(),
                    ApplicationValue::Uuid(uuid_from_tag(1200)),
                ),
                (
                    "organization_id".to_owned(),
                    ApplicationValue::Uuid(org_for_watch),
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
        "doc_access:DocumentListWatch",
    )
    .await?;

    // 3. Principal-filtered export.
    diff_principal_filtered_export(&pair, &c_a, &c_b, "doc_access:export").await?;

    // 4. Refused admin operations under row-policy grant (ADR-0428 decision 4).
    diff_refused_grpc_operations(&pair, &c_a, &c_b, "doc_access:refused_grpc").await?;

    // 5. Hosted MCP (tools, resources, subscriptions, refused tool).
    diff_hosted_mcp_surface(&pair, &c_a, &c_b, "doc_access:mcp")?;

    // 6. Real CLI (`riffdb` child mode).
    diff_cli_surface(&pair, &c_a, &c_b, "doc_access:cli")?;

    // 7. SDK client & bounded session.
    diff_sdk_session_and_contract_calls(&pair, &c_a, &c_b, "doc_access:sdk").await?;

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
        .issue_capability(CALLER_C, 1, false, &[], &[], &[], Some(&[visible_org_str]))
        .await?;
    let c_b = ba_pair
        .b
        .issue_capability(CALLER_C, 1, false, &[], &[], &[], Some(&[visible_org_str]))
        .await?;
    let o_b = ba_pair
        .b
        .issue_capability(OTHER_PRINCIPAL_1, 2, false, &[], &[], &[], None)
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
                ApplicationValue::Uuid(hidden_org),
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
    diff_sdk_session_and_contract_calls(&ba_pair, &c_a, &c_b, "better_auth:sdk").await?;
    ba_pair.assert_both_ready("better_auth:readiness").await?;

    // 2. MLflow fixture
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
        .issue_capability(CALLER_C, 1, false, &[], &[], &[], Some(&[visible_org_str]))
        .await?;
    let mc_b = ml_pair
        .b
        .issue_capability(CALLER_C, 1, false, &[], &[], &[], Some(&[visible_org_str]))
        .await?;
    diff_sdk_session_and_contract_calls(&ml_pair, &mc_a, &mc_b, "mlflow:sdk").await?;
    ml_pair.assert_both_ready("mlflow:readiness").await?;
    Ok(())
}

/// Runs one generated contract specification (`GeneratedContractSpec`) end-to-end
/// against a real daemon pair, exercising commands, aligned/unaligned queries,
/// projected queries, vector inspection, anchored & unanchored event replay,
/// principal-filtered export, live watch, refused admin operations, and
/// ceiling-partition checks.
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
    let c_a = pair
        .a
        .issue_capability(
            CALLER_C,
            1,
            true,
            &[CALLER_C_GROUP],
            &query_names,
            &watches,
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

    // 3. Write a trailing hidden item on World B AFTER all visible items so
    //    `replay_observed_upper` has a hidden event strictly past the last visible event!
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
            ("group_id".to_owned(), ApplicationValue::Uuid(o_grp.clone())),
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

    // (d) Projected columnar query (verifying ProjectionFrontier canonicalisation).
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

    // (f) Anchored event replay with strict SetupLogBijection on observed_upper + event ranks!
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
        &format!("seed{}:ReplayEvents", spec.seed),
    )
    .await?;

    // (g) Principal-filtered application export.
    diff_principal_filtered_export(pair, &c_a, &c_b, &format!("seed{}:Export", spec.seed)).await?;

    // (h) Refused admin operations.
    diff_refused_grpc_operations(pair, &c_a, &c_b, &format!("seed{}:RefusedGrpc", spec.seed))
        .await?;

    // (i) Ceiling-partition check in lowered-ceiling CI mode (seed 1).
    if lowered_ceilings && arm_leak.is_none() && spec.seed == 1 {
        let ceiling = CI_QUERY_CEILING as usize;
        // Both A and B will receive ceiling-equivalent hidden counts in a dedicated
        // partition (org tag 77) placing the ceiling-th hidden candidate in the
        // same gap (before the first visible row!).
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
        // One visible row after the ceiling gap in both A and B.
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
            1 => crate::contract_gen::GeneratedRuleForm::PrincipalId,
            2 => crate::contract_gen::GeneratedRuleForm::PrincipalIdOrFact,
            3 => crate::contract_gen::GeneratedRuleForm::PrincipalIdOrExists,
            _ => crate::contract_gen::GeneratedRuleForm::BooleanAndFact,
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
