// req: RAP-006, RAP-007
//! `ADR-0427` `OBL-0427-3`: the `bounded_progress` query result renders, resumes,
//! and ends identically through verified-TLS gRPC, Hosted and Stdio MCP, the
//! `riffdb` CLI, `riffdb-driverd`, and the generated Rust, Go, TypeScript, and
//! Python SDKs against one real `riffdbd` under group durability.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use riffdb_client_rust::{
    ApplicationContract, ApplicationValue, AttemptBudget, NamedQuery, QueryOptions,
};
use riffdb_driver_host::{DriverResponse, DriverValue};
use serde_json::Value;

use crate::support::{
    CONTRACT_LINEAGE, CONTRACT_VERSION, CommitProfile, DeployedApp, McpSession, McpStdioSession,
    ServerOptions, TestResult, TestWorkspace, app_uuid, execute_driver_query, execute_grpc_command,
    require_cli_success, run_cli, uuid_str,
};

const ROLE: &str = "RecordReaderRole";
const OWNER: &str = "018f0000-0000-7000-8000-000000000401";
const READER: &str = "018f0000-0000-7000-8000-000000000402";
const ORG_INDEX: u32 = 8_427;
const HIDDEN_CEILING: u64 = 65_535;
const BULK_BATCH_SIZE: u64 = 1_000;

fn contract_source() -> String {
    format!(
        r#"contract {CONTRACT_LINEAGE} version {CONTRACT_VERSION} {{
  entity SeedItem {{
    key (row_id: u64)
    field label: string<32>
  }}
  aggregate SeedItemInput {{
    root SeedItem
    partition_by row_id
    conflict_key (row_id)
  }}

  entity Record {{
    key (org_id: uuid, row_id: u64)
    field owner_id: uuid
    field label: string<32>
    index by_row (org_id, row_id)
  }}

  aggregate Records {{
    root Record
    partition_by org_id
    conflict_key (org_id)
  }}

  row policy RecordAccess on Record {{
    allow read when owner_id == principal.id
    allow create when owner_id == principal.id
    allow update when owner_id == principal.id
  }}

  bulk command SeedRecords {{
    input request_key: string<128>
    input org_id: uuid
    input owner_id: uuid
    input items: list<SeedItem, 1..1000> aggregate_bytes <= 1048576
    idempotency_key request_key
    for item in items {{
      create Record(org_id, item.row_id) as rec else Exists {{}}
      set rec.owner_id = owner_id
      set rec.label = item.label
    }}
    return Seeded {{}}
  }}
}}
"#
    )
}

const QUERY_PAGE_RECORDS: &str = r#"
query PageRecords(
    $org_id: Record.org_id,
    $limit: Limit<50>,
    $after: Cursor?,
) {
    many records from Record
        where org_id == $org_id
        order by row_id asc
        take $limit after $after

    return Found {
        records: records {
            row_id
            label
        }
    }
    outcomes Found
}
"#;

fn write_application(ws: &TestWorkspace) -> TestResult<()> {
    fs::write(ws.app_dir.join("riffdb/contract.riff"), contract_source())?;
    fs::write(
        ws.app_dir.join("riffdb/queries/page_records.riffq"),
        QUERY_PAGE_RECORDS,
    )?;
    let manifest = serde_json::json!({
        "schema": "riffdb.application-source/v6",
        "application": "public-guarantees-bounded-progress-parity",
        "contract": {
            "source": "riffdb/contract.riff",
            "lineage": CONTRACT_LINEAGE,
            "version": CONTRACT_VERSION
        },
        "generation": {
            "go": "generated/go/client.go",
            "rust": "generated/rust/client.rs",
            "typescript": "generated/typescript/client.ts",
            "python": "generated/python/client.py",
            "mcp": "generated/mcp/tools.json"
        },
        "migrations": [],
        "query_modules": [
            {
                "name": "bounded_progress_queries",
                "version": 1,
                "queries": [
                    { "name": "PageRecords", "source": "riffdb/queries/page_records.riffq" }
                ]
            }
        ],
        "reactive_modules": [],
        "roles": [
            {
                "name": ROLE,
                "environment": "development",
                "tenant_scope": "global",
                "queries": ["PageRecords"],
                "commands": ["SeedRecords"],
                "event_streams": [],
                "watch_queries": [],
                "agent_subscriptions": [],
                "row_policies": ["RecordAccess"]
            }
        ],
        "seed_inputs": []
    });
    fs::write(
        ws.app_dir.join("riffdb.application.json"),
        serde_json::to_vec_pretty(&manifest)?,
    )?;
    Ok(())
}

async fn seed_batch(
    ws: &TestWorkspace,
    app: &DeployedApp,
    credential_path: &Path,
    principal: &str,
    batch_key: &str,
    items: &[(u64, &str)],
) -> TestResult<u64> {
    let (mut client, meta) = ws.connect_app_client(credential_path).await?;
    let owner_uuid = riffdb_client_rust::ApplicationUuid::from_text(principal)?;
    let list_items = items
        .iter()
        .map(|(row_id, label)| {
            ApplicationValue::Record(BTreeMap::from([
                ("row_id".to_owned(), ApplicationValue::U64(*row_id)),
                (
                    "label".to_owned(),
                    ApplicationValue::String((*label).to_owned()),
                ),
            ]))
        })
        .collect::<Vec<_>>();
    let cmd = app.build_grpc_command(
        "SeedRecords",
        BTreeMap::from([
            (
                "request_key".to_owned(),
                ApplicationValue::String(batch_key.to_owned()),
            ),
            ("org_id".to_owned(), app_uuid(ORG_INDEX)),
            ("owner_id".to_owned(), ApplicationValue::Uuid(owner_uuid)),
            ("items".to_owned(), ApplicationValue::List(list_items)),
        ]),
    )?;
    let res = execute_grpc_command(&mut client, &meta, cmd, 3).await?;
    Ok(res.commit_sequence.ok_or("missing seed commit sequence")?)
}

fn expected_pages() -> Vec<(&'static str, Vec<(u64, &'static str)>)> {
    vec![
        ("bounded_progress", vec![(1, "visible-1")]),
        ("page", vec![(70_001, "visible-2"), (70_002, "visible-3")]),
    ]
}

fn check_cursor_opacity(surface: &str, cursor: &str) -> TestResult<()> {
    if cursor.is_empty() {
        return Err(format!("{surface}: bounded_progress cursor was empty").into());
    }
    if cursor.contains("65544") || cursor.contains("hidden") || cursor.contains("70001") {
        return Err(format!("{surface}: cursor leaked row key or label: {cursor}").into());
    }
    Ok(())
}

pub(crate) async fn bounded_progress_renders_on_every_transport() -> TestResult<()> {
    let ws = TestWorkspace::new("pg-bounded-progress")?;
    let mut server = ws.spawn_server(&ServerOptions {
        commit_profile: CommitProfile::StandardGroup,
        environment: "development",
        authorization_diagnostics: None,
    })?;
    ws.bootstrap_operator()?;
    write_application(&ws)?;

    let app = ws.lock_and_deploy_bound(ROLE, Some(OWNER))?;
    let owner_credential = app.role_credential_path.clone();
    let reader_credential = ws.bind_role_credential(ROLE, READER, "reader")?;
    let reader_config = ws.root().join("reader-client.toml");
    ws.write_client_config(&reader_config, Some(&reader_credential))?;

    // Seed visible V1 at row_id 1 for READER.
    seed_batch(
        &ws,
        &app,
        &reader_credential,
        READER,
        "seed-reader-v1",
        &[(1, "visible-1")],
    )
    .await?;

    // Seed 65,535 hidden rows (row_id 10..=65,544) owned by OWNER.
    let mut next_hidden_id = 10_u64;
    let mut remaining = HIDDEN_CEILING;
    let mut batch_index = 0_u64;
    while remaining > 0 {
        let count = remaining.min(BULK_BATCH_SIZE);
        let batch = (0..count)
            .map(|offset| (next_hidden_id + offset, "hidden-secret"))
            .collect::<Vec<_>>();
        seed_batch(
            &ws,
            &app,
            &owner_credential,
            OWNER,
            &format!("seed-owner-hidden-{batch_index}"),
            &batch,
        )
        .await?;
        next_hidden_id += count;
        remaining -= count;
        batch_index += 1;
    }

    // Seed visible V2 and V3 after the hidden gap for READER.
    let head = seed_batch(
        &ws,
        &app,
        &reader_credential,
        READER,
        "seed-reader-v2-v3",
        &[(70_001, "visible-2"), (70_002, "visible-3")],
    )
    .await?;

    let mut failures: Vec<String> = Vec::new();
    let record = |failures: &mut Vec<String>, label: &str, outcome: TestResult<()>| {
        if let Err(err) = outcome {
            failures.push(format!("{label}: {err}"));
        }
    };

    // 1. Verified-TLS gRPC + Rust client (`StableApplicationClient::execute_named_query`).
    record(
        &mut failures,
        "grpc+rust-client",
        check_grpc_and_rust(&ws, &app, &reader_credential, head).await,
    );

    // 2. Hosted MCP Streamable HTTP (`tools/call` on generated query tool).
    let mcp_tool = app.mcp_tool_name("PageRecords")?;
    let hosted_mcp = McpSession::connect(ws.mcp_address(), &reader_credential)?;
    record(
        &mut failures,
        "hosted-mcp",
        check_mcp("hosted-mcp", &mcp_tool, |tool, args| {
            hosted_mcp.call_tool(tool, args)
        }),
    );

    // 3. Stdio MCP (`McpStdioSession`).
    let mut stdio_mcp = McpStdioSession::spawn(&ws, &reader_credential)?;
    record(
        &mut failures,
        "stdio-mcp",
        check_mcp("stdio-mcp", &mcp_tool, |tool, args| {
            stdio_mcp.call_tool(tool, args)
        }),
    );
    stdio_mcp.shutdown()?;

    // 4. `riffdb` CLI (`query run-named --output json`).
    record(&mut failures, "cli", check_cli(&ws, &reader_config));

    // 5. `riffdb-driverd` + generated Go, TypeScript, and Python SDKs.
    let mut driver = ws
        .spawn_driver_host(&reader_credential, ROLE, "driver-bounded.sock")
        .await?;
    record(
        &mut failures,
        "driverd",
        check_driver(&app, &driver, head).await,
    );

    let cells = SdkCells::prepare(&ws)?;
    for language in [Language::Go, Language::TypeScript, Language::Python] {
        let outcome = cells
            .run(language, &driver.socket_path, &uuid_str(ORG_INDEX), head)
            .await
            .and_then(|report| check_sdk_report(language.label(), &report));
        record(&mut failures, language.label(), outcome);
    }

    driver.shutdown().await?;
    server.shutdown()?;

    if failures.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "bounded_progress transport parity failed on {} surface(s):\n  {}",
            failures.len(),
            failures.join("\n  ")
        )
        .into())
    }
}

async fn check_grpc_and_rust(
    ws: &TestWorkspace,
    app: &DeployedApp,
    credential_path: &Path,
    head: u64,
) -> TestResult<()> {
    let (mut client, meta) = ws.connect_app_client(credential_path).await?;
    let public_name = app.driver_operation_name("PageRecords")?;
    let plan_hash = app
        .catalog
        .operation(&public_name)
        .and_then(|spec| spec.plan_hash())
        .ok_or("missing PageRecords plan hash")?;

    let mut cursor: Option<String> = None;
    let mut observed_pages = Vec::new();
    for step in 0..4 {
        let mut options = QueryOptions::new()
            .with_maximum_attempts(AttemptBudget::new(3).ok_or("attempt budget")?);
        if step == 0 {
            options = options.read_after_commit(head);
        }
        if let Some(after) = &cursor {
            options = options.after(after);
        }
        let query = NamedQuery::new(
            ApplicationContract::Exact {
                lineage: CONTRACT_LINEAGE.to_owned(),
                version: CONTRACT_VERSION,
                bundle_hash: Some(app.contract_bundle_hash),
            },
            "PageRecords".to_owned(),
            Some(app.query_module_hash),
            BTreeMap::from([
                ("org_id".to_owned(), app_uuid(ORG_INDEX)),
                ("limit".to_owned(), ApplicationValue::U64(10)),
            ]),
            None,
        )?
        .expect_plan_hash(plan_hash)
        .with_options(options)?;

        let result = client
            .execute_named_query(query, &meta)
            .await
            .map_err(|err| format!("gRPC execute_named_query step {step} failed: {err}"))?;
        if result.outcome != "Found" {
            return Err(format!("unexpected gRPC outcome {}", result.outcome).into());
        }
        let rows = result
            .fields
            .get("records")
            .ok_or("missing records field")?
            .records
            .iter()
            .map(|rec| {
                let Some(ApplicationValue::U64(id)) = rec.fields.get("row_id") else {
                    return Err("missing u64 row_id".into());
                };
                let Some(ApplicationValue::String(label)) = rec.fields.get("label") else {
                    return Err("missing string label".into());
                };
                Ok((*id, label.clone()))
            })
            .collect::<TestResult<Vec<_>>>()?;
        let disposition = if format!("{result:?}").contains("disposition: BoundedProgress") {
            "bounded_progress"
        } else {
            "page"
        };
        if let Some(ref next) = result.next_cursor {
            check_cursor_opacity("grpc+rust-client", next)?;
        }
        observed_pages.push((disposition.to_owned(), rows));
        match result.next_cursor {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }
    assert_expected_pages("grpc+rust-client", &observed_pages)
}

async fn check_driver(
    app: &DeployedApp,
    driver: &crate::support::RunningDriverHost,
    head: u64,
) -> TestResult<()> {
    let mut socket = driver.connect(ROLE).await?;
    let mut cursor: Option<String> = None;
    let mut observed_pages = Vec::new();
    for step in 0..4 {
        let resp = execute_driver_query(
            &mut socket,
            app,
            "PageRecords",
            BTreeMap::from([
                ("org_id".to_owned(), DriverValue::Uuid(uuid_str(ORG_INDEX))),
                ("limit".to_owned(), DriverValue::U64("10".to_owned())),
            ]),
            cursor.clone(),
            (step == 0).then_some(head),
        )
        .await
        .map_err(|err| {
            format!(
                "driver step {step} failed: {:?} {:?}",
                err.kind, err.details
            )
        })?;

        let serialized = serde_json::to_value(&resp)?;
        let disposition = serialized
            .get("disposition")
            .and_then(Value::as_str)
            .unwrap_or("missing_disposition")
            .to_owned();
        let DriverResponse::Result {
            value: DriverValue::Record(top),
            cursor: next_cursor,
            ..
        } = resp
        else {
            return Err("unexpected DriverResponse shape".into());
        };
        let Some(DriverValue::List(records)) = top.get("records") else {
            return Err("driver response missing records list".into());
        };
        let mut rows = Vec::with_capacity(records.len());
        for item in records {
            let DriverValue::Record(rec) = item else {
                return Err("driver record item was not Record".into());
            };
            let Some(DriverValue::U64(id_str)) = rec.get("row_id") else {
                return Err("driver record missing row_id".into());
            };
            let Some(DriverValue::String(label)) = rec.get("label") else {
                return Err("driver record missing label".into());
            };
            rows.push((id_str.parse::<u64>()?, label.clone()));
        }
        if let Some(ref next) = next_cursor {
            check_cursor_opacity("driverd", next)?;
        }
        observed_pages.push((disposition, rows));
        match next_cursor {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }
    assert_expected_pages("driverd", &observed_pages)
}

fn check_mcp(
    surface: &str,
    mcp_tool: &str,
    mut call: impl FnMut(&str, Value) -> TestResult<Value>,
) -> TestResult<()> {
    let mut cursor: Option<String> = None;
    let mut observed_pages = Vec::new();
    for step in 0..4 {
        let mut args = serde_json::Map::new();
        args.insert("org_id".to_owned(), Value::String(uuid_str(ORG_INDEX)));
        args.insert("limit".to_owned(), Value::from(10));
        if let Some(ref after) = cursor {
            args.insert("after".to_owned(), Value::String(after.clone()));
        }
        let resp = call(mcp_tool, Value::Object(args))?;
        if let Some(err) = resp.get("error") {
            return Err(format!("{surface} step {step} JSON-RPC error: {err}").into());
        }
        let result = resp.get("result").ok_or("missing MCP result")?;
        if result.get("isError").and_then(Value::as_bool) == Some(true) {
            return Err(format!("{surface} step {step} tool error: {result}").into());
        }
        let structured = result
            .get("structuredContent")
            .ok_or("missing MCP structuredContent")?;
        let page = structured
            .get("page")
            .ok_or("missing MCP structuredContent.page")?;
        let disposition = page
            .get("disposition")
            .and_then(Value::as_str)
            .unwrap_or("missing_disposition")
            .to_owned();
        let records = structured
            .get("result")
            .and_then(|r| r.get("records"))
            .and_then(Value::as_array)
            .ok_or("missing MCP records array")?;
        let mut rows = Vec::with_capacity(records.len());
        for rec in records {
            let id = rec
                .get("row_id")
                .and_then(|v| {
                    v.as_u64()
                        .or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok()))
                })
                .ok_or("MCP record missing row_id")?;
            let label = rec
                .get("label")
                .and_then(Value::as_str)
                .ok_or("MCP record missing label")?
                .to_owned();
            rows.push((id, label));
        }
        let next_cursor = page
            .get("next_cursor")
            .and_then(Value::as_str)
            .map(str::to_owned);
        if let Some(ref next) = next_cursor {
            check_cursor_opacity(surface, next)?;
        }
        observed_pages.push((disposition, rows));
        match next_cursor {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }
    assert_expected_pages(surface, &observed_pages)
}

fn check_cli(ws: &TestWorkspace, reader_config: &Path) -> TestResult<()> {
    let mut cursor: Option<String> = None;
    let mut observed_pages = Vec::new();
    for step in 0..4 {
        let mut args: Vec<std::ffi::OsString> = vec![
            "--config".into(),
            reader_config.as_os_str().to_os_string(),
            "--output".into(),
            "json".into(),
            "query".into(),
            "run-named".into(),
            "PageRecords".into(),
            "--params-json".into(),
            serde_json::json!({
                "org_id": uuid_str(ORG_INDEX),
                "limit": 10
            })
            .to_string()
            .into(),
        ];
        if let Some(ref c) = cursor {
            args.push("--cursor".into());
            args.push(c.into());
        }
        let exit = require_cli_success(
            run_cli(args, Some(&ws.app_dir))?,
            &format!("cli PageRecords step {step}"),
        )?;
        let parsed: Value = serde_json::from_slice(&exit.stdout)?;
        let payload = parsed.get("result").unwrap_or(&parsed);
        let disposition = payload
            .get("disposition")
            .or_else(|| parsed.get("disposition"))
            .and_then(Value::as_str)
            .unwrap_or("missing_disposition")
            .to_owned();
        let records = payload["fields"]
            .as_array()
            .and_then(|fields| fields.iter().find(|field| field["name"] == "records"))
            .and_then(|field| field["records"].as_array())
            .ok_or_else(|| format!("CLI JSON missing records field: {parsed}"))?;
        let mut rows = Vec::with_capacity(records.len());
        for record in records {
            let fields = record["fields"]
                .as_array()
                .ok_or("CLI JSON record is missing fields")?;
            let value = |name: &str, kind: &str| {
                fields
                    .iter()
                    .find(|field| field["name"] == name && field["value"]["type"] == kind)
                    .and_then(|field| field["value"]["value"].as_str())
            };
            let id = value("row_id", "u64")
                .ok_or("CLI record is missing row_id")?
                .parse::<u64>()?;
            let label = value("label", "string").ok_or("CLI record is missing label")?;
            rows.push((id, label.to_owned()));
        }
        let next_cursor = payload
            .get("next_cursor")
            .or_else(|| parsed.get("next_cursor"))
            .and_then(Value::as_str)
            .map(str::to_owned);
        if let Some(ref next) = next_cursor {
            check_cursor_opacity("cli", next)?;
        }
        observed_pages.push((disposition, rows));
        match next_cursor {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }
    assert_expected_pages("cli", &observed_pages)
}

fn check_sdk_report(surface: &str, report: &Value) -> TestResult<()> {
    if let Some(err) = report.get("error").and_then(Value::as_str) {
        return Err(format!("{surface} SDK failed: {err}").into());
    }
    let pages = report
        .get("pages")
        .and_then(Value::as_array)
        .ok_or_else(|| format!("{surface} SDK missing pages array: {report}"))?;
    let mut observed = Vec::with_capacity(pages.len());
    for (idx, page) in pages.iter().enumerate() {
        let disposition = page
            .get("disposition")
            .and_then(Value::as_str)
            .unwrap_or("missing_disposition")
            .to_owned();
        if let Some(cursor) = page.get("next_cursor").and_then(Value::as_str) {
            check_cursor_opacity(surface, cursor)?;
        } else if idx == 0 {
            return Err(format!("{surface} SDK page 0 had no next_cursor: {page}").into());
        }
        let items = page
            .get("rows")
            .and_then(Value::as_array)
            .ok_or_else(|| format!("{surface} SDK page missing rows: {page}"))?;
        let mut rows = Vec::with_capacity(items.len());
        for item in items {
            let id = item
                .get("row_id")
                .and_then(|v| {
                    v.as_u64()
                        .or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok()))
                })
                .ok_or_else(|| format!("{surface} SDK row missing row_id: {item}"))?;
            let label = item
                .get("label")
                .and_then(Value::as_str)
                .ok_or_else(|| format!("{surface} SDK row missing label: {item}"))?
                .to_owned();
            rows.push((id, label));
        }
        observed.push((disposition, rows));
    }
    assert_expected_pages(surface, &observed)
}

fn assert_expected_pages(
    surface: &str,
    observed: &[(String, Vec<(u64, String)>)],
) -> TestResult<()> {
    let expected = expected_pages()
        .into_iter()
        .map(|(disp, rows)| {
            (
                disp.to_owned(),
                rows.into_iter()
                    .map(|(id, label)| (id, label.to_owned()))
                    .collect::<Vec<_>>(),
            )
        })
        .collect::<Vec<_>>();
    if observed != expected {
        return Err(format!(
            "{surface} pages diverged:\n  expected: {expected:?}\n  observed: {observed:?}"
        )
        .into());
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum Language {
    Go,
    TypeScript,
    Python,
}

impl Language {
    const fn label(self) -> &'static str {
        match self {
            Self::Go => "go-sdk",
            Self::TypeScript => "typescript-sdk",
            Self::Python => "python-sdk",
        }
    }
}

struct SdkCells {
    go_binary: PathBuf,
    ts_script: PathBuf,
    ts_runtime: PathBuf,
    ts_generated: PathBuf,
    py_script: PathBuf,
    python_path: std::ffi::OsString,
}

impl SdkCells {
    fn prepare(ws: &TestWorkspace) -> TestResult<Self> {
        let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .canonicalize()?;
        let cells_root = ws.root().join("sdk-cells");
        fs::create_dir_all(&cells_root)?;

        let go_root = cells_root.join("go");
        fs::create_dir_all(go_root.join("generated"))?;
        fs::copy(
            ws.app_dir.join("generated/go/client.go"),
            go_root.join("generated/client.go"),
        )?;
        fs::write(
            go_root.join("go.mod"),
            format!(
                "module riffdb.dev/pg-bounded\n\ngo 1.24\n\nrequire riffdb.dev/application v0.0.0\n\nreplace riffdb.dev/application => {}\n",
                repo_root.join("clients/go/runtime").display()
            ),
        )?;
        fs::create_dir_all(go_root.join("cmd/cell"))?;
        fs::write(go_root.join("cmd/cell/main.go"), GO_CELL)?;
        let go_binary = go_root.join("pg-bounded-cell");
        let go_cache =
            std::env::var_os("GOCACHE").map_or_else(|| cells_root.join("go-cache"), PathBuf::from);
        let go_path =
            std::env::var_os("GOPATH").map_or_else(|| cells_root.join("go-path"), PathBuf::from);
        let built = Command::new("go")
            .current_dir(&go_root)
            .env("GOCACHE", &go_cache)
            .env("GOPATH", &go_path)
            .env("GOPROXY", "off")
            .env("GOFLAGS", "-buildvcs=false")
            .args(["build", "-o"])
            .arg(&go_binary)
            .arg("./cmd/cell")
            .output()
            .map_err(|err| format!("failed to invoke `go build`: {err}"))?;
        if !built.status.success() {
            return Err(format!(
                "go build of bounded-progress cell failed: {}",
                String::from_utf8_lossy(&built.stderr)
            )
            .into());
        }

        let ts_runtime = repo_root.join("clients/typescript/runtime/dist/index.js");
        if !ts_runtime.is_file() {
            return Err(format!("missing TypeScript runtime {}", ts_runtime.display()).into());
        }
        let tsc = repo_root.join("clients/typescript/runtime/node_modules/.bin/tsc");
        let ts_dist = cells_root.join("ts-dist");
        fs::create_dir_all(&ts_dist)?;
        let compiled = Command::new(&tsc)
            .arg(ws.app_dir.join("generated/typescript/client.ts"))
            .args([
                "--target",
                "ES2022",
                "--module",
                "NodeNext",
                "--moduleResolution",
                "NodeNext",
                "--strict",
                "--skipLibCheck",
                "--outDir",
            ])
            .arg(&ts_dist)
            .output()
            .map_err(|err| format!("failed to invoke tsc ({}): {err}", tsc.display()))?;
        if !compiled.status.success() {
            return Err(format!(
                "tsc of generated client failed: {}{}",
                String::from_utf8_lossy(&compiled.stdout),
                String::from_utf8_lossy(&compiled.stderr)
            )
            .into());
        }
        let ts_script = cells_root.join("cell.mjs");
        fs::write(&ts_script, TS_CELL)?;

        let py_root = cells_root.join("py");
        let py_package = py_root.join("riffdb_application");
        fs::create_dir_all(&py_package)?;
        let runtime_source = repo_root.join("clients/python/runtime/src/riffdb_application");
        for name in ["__init__.py", "_binding.py", "operator.py"] {
            fs::copy(runtime_source.join(name), py_package.join(name))?;
        }
        fs::copy(python_native_library()?, py_package.join("_native.so"))?;
        let py_script = cells_root.join("cell.py");
        fs::write(&py_script, PY_CELL)?;
        let python_path = std::env::join_paths([py_root, ws.app_dir.join("generated/python")])?;

        Ok(Self {
            go_binary,
            ts_script,
            ts_runtime,
            ts_generated: ts_dist.join("client.js"),
            py_script,
            python_path,
        })
    }

    async fn run(
        &self,
        language: Language,
        socket: &Path,
        org_id: &str,
        head: u64,
    ) -> TestResult<Value> {
        let mut command = match language {
            Language::Go => Command::new(&self.go_binary),
            Language::TypeScript => {
                let mut command = Command::new("node");
                command
                    .arg(&self.ts_script)
                    .env("PG_TS_RUNTIME", &self.ts_runtime)
                    .env("PG_TS_GENERATED", &self.ts_generated);
                command
            }
            Language::Python => {
                let python = std::env::var("PYTHON").unwrap_or_else(|_| "python3".to_owned());
                let mut command = Command::new(python);
                command
                    .arg(&self.py_script)
                    .env("PYTHONDONTWRITEBYTECODE", "1")
                    .env("PYTHONPATH", &self.python_path);
                command
            }
        };
        command
            .env("PG_DRIVER_SOCKET", socket)
            .env("PG_ROLE", ROLE)
            .env("PG_ORG", org_id)
            .env("PG_HEAD", head.to_string());
        let label = language.label();
        let output = tokio::task::spawn_blocking(move || command.output())
            .await?
            .map_err(|err| format!("failed to start {label} cell: {err}"))?;
        let stdout = String::from_utf8_lossy(&output.stdout);
        let report = stdout
            .lines()
            .rev()
            .find_map(|line| line.strip_prefix("pg-bounded-report\t"))
            .ok_or_else(|| {
                format!(
                    "{label} cell produced no report ({}): {stdout}{}",
                    output.status,
                    String::from_utf8_lossy(&output.stderr)
                )
            })?;
        Ok(serde_json::from_str(report)?)
    }
}

fn python_native_library() -> TestResult<PathBuf> {
    if let Some(path) = std::env::var_os("RIFFDB_PG_PYTHON_NATIVE") {
        return Ok(PathBuf::from(path));
    }
    let exe = std::env::current_exe()?;
    let profile = exe
        .parent()
        .and_then(Path::parent)
        .ok_or("test binary has no profile directory")?;
    for name in ["lib_native.so", "lib_native.dylib"] {
        let candidate = profile.join(name);
        if candidate.is_file() {
            return Ok(candidate);
        }
    }
    Err(format!(
        "riffdb-client-python-native is not built in {}; build `-p riffdb-client-python-native`",
        profile.display()
    )
    .into())
}

const GO_CELL: &str = r#"package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strconv"
	"time"

	generated "riffdb.dev/pg-bounded/generated"
)

type rowEntry struct {
	RowId uint64 `json:"row_id"`
	Label string `json:"label"`
}

type pageEntry struct {
	Disposition string     `json:"disposition"`
	NextCursor  *string    `json:"next_cursor"`
	Rows        []rowEntry `json:"rows"`
}

func readDisposition(v any) string {
	rv := reflect.ValueOf(v)
	f := rv.FieldByName("Disposition")
	if !f.IsValid() {
		return "missing_disposition"
	}
	return f.String()
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	client, err := generated.Connect(ctx, os.Getenv("PG_DRIVER_SOCKET"), os.Getenv("PG_ROLE"), "default")
	cancel()
	if err != nil {
		b, _ := json.Marshal(map[string]any{"error": err.Error()})
		fmt.Printf("pg-bounded-report\t%s\n", b)
		return
	}
	defer client.Close()

	head, _ := strconv.ParseUint(os.Getenv("PG_HEAD"), 10, 64)
	org := os.Getenv("PG_ORG")
	var cursor *string
	pages := []pageEntry{}

	for step := 0; step < 4; step++ {
		callCtx, callCancel := context.WithTimeout(context.Background(), 30*time.Second)
		opts := generated.QueryOptions{MaximumAttempts: 3}
		if step == 0 {
			opts.ReadAfterCommit = &head
		}
		res, err := client.PageRecords(callCtx, generated.PageRecordsParams{
			OrgId: org,
			Limit: 10,
			After: cursor,
		}, opts)
		callCancel()
		if err != nil {
			b, _ := json.Marshal(map[string]any{"error": err.Error()})
			fmt.Printf("pg-bounded-report\t%s\n", b)
			return
		}
		found, ok := generated.IsPageRecordsFound(res.Value)
		if !ok {
			b, _ := json.Marshal(map[string]any{"error": "unexpected outcome"})
			fmt.Printf("pg-bounded-report\t%s\n", b)
			return
		}
		rows := make([]rowEntry, 0, len(found.Records))
		for _, r := range found.Records {
			rows = append(rows, rowEntry{RowId: r.RowId, Label: r.Label})
		}
		var next *string
		if res.NextCursor != "" {
			c := res.NextCursor
			next = &c
		}
		pages = append(pages, pageEntry{
			Disposition: readDisposition(res),
			NextCursor:  next,
			Rows:        rows,
		})
		if next == nil {
			break
		}
		cursor = next
	}
	b, _ := json.Marshal(map[string]any{"pages": pages})
	fmt.Printf("pg-bounded-report\t%s\n", b)
}
"#;

const TS_CELL: &str = r#"import { pathToFileURL } from "node:url";

const runtime = await import(pathToFileURL(process.env.PG_TS_RUNTIME).href);
const generated = await import(pathToFileURL(process.env.PG_TS_GENERATED).href);
const { DriverApplicationTransport, DriverGeneratedApplicationTransport } = runtime;
const { GuaranteeSuiteClient, driverIdentity } = generated;

const driver = await DriverApplicationTransport.connect({
  socketPath: process.env.PG_DRIVER_SOCKET,
  identity: driverIdentity(process.env.PG_ROLE, "default"),
});
try {
  const client = new GuaranteeSuiteClient(new DriverGeneratedApplicationTransport(driver), 3);
  const org = process.env.PG_ORG;
  const head = BigInt(process.env.PG_HEAD);
  let cursor = null;
  const pages = [];
  for (let step = 0; step < 4; step += 1) {
    const options = step === 0 ? { readAfterCommit: head, maximumAttempts: 3 } : { maximumAttempts: 3 };
    const result = await client.pageRecords({ org_id: org, limit: 10, after: cursor }, options);
    if (result.value.outcome !== "Found") {
      throw new Error(`unexpected outcome ${result.value.outcome}`);
    }
    const rows = result.value.records.map((r) => ({ row_id: Number(r.row_id), label: r.label }));
    const next = result.nextCursor ?? null;
    pages.push({
      disposition: result.disposition ?? "missing_disposition",
      next_cursor: next,
      rows,
    });
    if (next === null) break;
    cursor = next;
  }
  console.log(`pg-bounded-report\t${JSON.stringify({ pages })}`);
} catch (error) {
  console.log(`pg-bounded-report\t${JSON.stringify({ error: String(error?.details?.code ?? error) })}`);
} finally {
  await driver.shutdown();
}
"#;

const PY_CELL: &str = r#"from __future__ import annotations

import json
import os
from uuid import UUID

from client import GuaranteeSuiteClient, PageRecordsFound, PageRecordsParams
from riffdb_application import (
    AttemptBudget,
    CallMetadata,
    DatabaseAlias,
    QueryOptions,
    SyncApplicationTransport,
)


def main() -> None:
    metadata = CallMetadata().with_database(DatabaseAlias("default"))
    transport = SyncApplicationTransport.connect_driver_socket(
        os.environ["PG_DRIVER_SOCKET"], metadata, role=os.environ["PG_ROLE"]
    )
    try:
        client = GuaranteeSuiteClient(transport, AttemptBudget(3))
        org = UUID(os.environ["PG_ORG"])
        head = int(os.environ["PG_HEAD"])
        cursor: str | None = None
        pages: list[dict[str, object]] = []
        for step in range(4):
            opts = (
                QueryOptions(read_after_commit=head, maximum_attempts=3)
                if step == 0
                else QueryOptions(maximum_attempts=3)
            )
            res = client.page_records(
                PageRecordsParams(org_id=org, limit=10, after=cursor), opts
            )
            if not isinstance(res.value, PageRecordsFound):
                raise RuntimeError(f"unexpected outcome {res.value!r}")
            disp = getattr(res, "disposition", None)
            disp_str = (
                disp.value if hasattr(disp, "value") else (str(disp) if disp is not None else "missing_disposition")
            )
            rows = [{"row_id": int(r.row_id), "label": r.label} for r in res.value.records]
            pages.append(
                {
                    "disposition": disp_str,
                    "next_cursor": res.next_cursor,
                    "rows": rows,
                }
            )
            if res.next_cursor is None:
                break
            cursor = res.next_cursor
        print("pg-bounded-report\t" + json.dumps({"pages": pages}), flush=True)
    except Exception as error:  # noqa: BLE001
        print("pg-bounded-report\t" + json.dumps({"error": f"{type(error).__name__}: {error}"}), flush=True)
    finally:
        transport.close()


if __name__ == "__main__":
    main()
"#;
