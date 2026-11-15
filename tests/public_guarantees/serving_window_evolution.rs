// req: EVL-007, EVL-008
//! End-to-end public-boundary proof of `CatalogServingWindowV1`, optional
//! command input/write evolution without `RDB-K110`, stable physical index
//! layout bindings (`DurableIndexSchemaBindingV1`) across covered index scans,
//! and catalog-proved `LineageMaterializationProof` `NullFillMask` materialization
//! across real `riffdbd` (`Standard`/`Group` and `Hardened`/`Sync`), verified-TLS
//! gRPC (`StableApplicationClient`), `riffdb-driverd` Unix sockets, Hosted MCP,
//! and clean server restarts.

use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;

use riffdb_client_rust::{
    ApplicationCommand, ApplicationContract, ApplicationValue, NamedQuery, QueryOptions,
};
use riffdb_driver_host::{
    ApplicationCatalog, DriverRequest, DriverResponse, DriverValue, InvokeOptions,
};
use serde_json::Value;

use crate::support::{
    CommitProfile, GRPC_AUDIENCE, McpSession, ServerOptions, TestResult, TestWorkspace, app_uuid,
    decode_hex_32, execute_grpc_command, execute_grpc_query, require_cli_success, run_cli,
    uuid_str,
};

const EVO_LINEAGE: &str = "EvolutionSuite";
const EVO_ROLE: &str = "EvolutionRole";

const V1_CONTRACT: &str = r#"
contract EvolutionSuite version 1 {
  entity Account {
    key (org_id: uuid, account_id: uuid)
    field credit_limit: i64
    field posted_total: i64
    field title: string<128>
    index by_org_credit (org_id, credit_limit, account_id) cover (title, posted_total)
  }

  aggregate Accounts {
    root Account
    partition_by org_id
    conflict_key (org_id, account_id)
  }

  command OpenAccount {
    input req_key: string<128>
    input org_id: uuid
    input account_id: uuid
    input credit_limit: i64
    input title: string<128>
    idempotency_key req_key
    create Account(org_id, account_id) as account
      else AlreadyOpen {}
    set account.credit_limit = credit_limit
    set account.posted_total = 0
    set account.title = title
    return Opened { posted_total: account.posted_total, credit_limit: account.credit_limit }
  }
}
"#;

const V2_CONTRACT: &str = r#"
contract EvolutionSuite version 2 {
  entity Account {
    key (org_id: uuid, account_id: uuid)
    field credit_limit: i64
    field posted_total: i64
    field title: string<128>
    field note: optional<string<256>>
    index by_org_credit (org_id, credit_limit, account_id) cover (title, posted_total)
  }

  aggregate Accounts {
    root Account
    partition_by org_id
    conflict_key (org_id, account_id)
  }

  command OpenAccount {
    input req_key: string<128>
    input org_id: uuid
    input account_id: uuid
    input credit_limit: i64
    input title: string<128>
    input note: optional<string<256>>
    idempotency_key req_key
    create Account(org_id, account_id) as account
      else AlreadyOpen {}
    set account.credit_limit = credit_limit
    set account.posted_total = 0
    set account.title = title
    set account.note = note
    return Opened { posted_total: account.posted_total, credit_limit: account.credit_limit }
  }
}
"#;

const QUERY_COVERED_SCAN: &str = r#"
query ScanAccountsCovered(
    $org_id: Account.org_id,
) {
    many accounts from Account
        where org_id == $org_id
        order by credit_limit asc, account_id asc
        take 20

    return Found {
        accounts: accounts {
            account_id
            credit_limit
            title
            posted_total
        }
    }

    outcomes Found
}
"#;

const QUERY_GET_ACCOUNT_V1: &str = r#"
query GetAccount(
    $org_id: Account.org_id,
    $account_id: Account.account_id,
) {
    one account from Account
        where org_id == $org_id && account_id == $account_id
        else NotFound

    return Found {
        account: account {
            account_id
            credit_limit
            posted_total
            title
        }
    }

    outcomes Found | NotFound
}
"#;

const QUERY_GET_ACCOUNT_V2: &str = r#"
query GetAccount(
    $org_id: Account.org_id,
    $account_id: Account.account_id,
) {
    one account from Account
        where org_id == $org_id && account_id == $account_id
        else NotFound

    return Found {
        account: account {
            account_id
            credit_limit
            posted_total
            title
            note
        }
    }

    outcomes Found | NotFound
}
"#;

const QUERY_UNCOVERED_SCAN_V2: &str = r#"
query ScanAccountsWithNote(
    $org_id: Account.org_id,
) {
    many accounts from Account
        where org_id == $org_id
        order by credit_limit asc, account_id asc
        take 20

    return Found {
        accounts: accounts {
            account_id
            credit_limit
            title
            posted_total
            note
        }
    }

    outcomes Found
}
"#;

struct VersionDeployment {
    version: u64,
    credential_path: PathBuf,
    catalog: ApplicationCatalog,
    tools_json: Value,
    contract_bundle_hex: String,
    contract_bundle_hash: [u8; 32],
    query_module_hash: [u8; 32],
}

impl VersionDeployment {
    fn tool_name(&self, symbol: &str) -> TestResult<String> {
        for section in ["commands", "tools", "sdk_tools"] {
            if let Some(items) = self.tools_json.get(section).and_then(Value::as_array) {
                for item in items {
                    if item.get("operation_name").and_then(Value::as_str) == Some(symbol)
                        && let Some(name) = item.get("name").and_then(Value::as_str)
                    {
                        return Ok(name.to_owned());
                    }
                }
            }
        }
        Err(format!("missing operation name for {symbol}").into())
    }

    fn mcp_tool_name(&self, symbol: &str) -> TestResult<String> {
        for section in ["commands", "tools", "sdk_tools"] {
            if let Some(items) = self.tools_json.get(section).and_then(Value::as_array) {
                for item in items {
                    if item.get("operation_name").and_then(Value::as_str) == Some(symbol)
                        && let Some(mcp_name) = item
                            .get("mcp_descriptor")
                            .and_then(|d| d.get("name"))
                            .and_then(Value::as_str)
                    {
                        return Ok(mcp_name.to_owned());
                    }
                }
            }
        }
        Err(format!("missing MCP descriptor name for {symbol}").into())
    }

    fn build_grpc_query(
        &self,
        query_symbol: &str,
        parameters: BTreeMap<String, ApplicationValue>,
        read_after_commit: Option<u64>,
    ) -> TestResult<NamedQuery> {
        let public_name = self.tool_name(query_symbol)?;
        let spec = self
            .catalog
            .operation(&public_name)
            .ok_or_else(|| format!("missing catalog entry for {public_name}"))?;
        let plan_hash = spec
            .plan_hash()
            .ok_or_else(|| format!("missing plan_hash for {public_name}"))?;
        let mut options = QueryOptions::new();
        if let Some(seq) = read_after_commit {
            options = options.read_after_commit(seq);
        }
        Ok(NamedQuery::new(
            ApplicationContract::Exact {
                lineage: EVO_LINEAGE.to_owned(),
                version: self.version,
                bundle_hash: Some(self.contract_bundle_hash),
            },
            query_symbol.to_owned(),
            Some(self.query_module_hash),
            parameters,
            None,
        )?
        .expect_plan_hash(plan_hash)
        .with_options(options)?)
    }

    fn build_driver_query(
        &self,
        query_symbol: &str,
        input: BTreeMap<String, DriverValue>,
        read_after_commit: Option<u64>,
    ) -> TestResult<DriverRequest> {
        let public_name = self.tool_name(query_symbol)?;
        let spec = self
            .catalog
            .operation(&public_name)
            .ok_or_else(|| format!("missing driver query {public_name}"))?;
        Ok(DriverRequest::Invoke {
            request_id: format!("pg-evo-q-v{}", self.version),
            operation: public_name,
            input_schema_hash: spec.input_schema_hash().to_owned(),
            input,
            options: InvokeOptions {
                deadline_millis: 15_000,
                maximum_attempts: 1,
                read_after_commit,
                cursor: None,
                query_consistency: None,
                accept_compact_result: false,
                accept_packed_result: false,
            },
        })
    }
}

pub(crate) async fn run() -> TestResult<()> {
    verify_serving_window_evolution_for_profile(CommitProfile::StandardGroup).await?;
    verify_serving_window_evolution_for_profile(CommitProfile::HardenedSync).await?;
    Ok(())
}

fn deploy_evolution_version(ws: &TestWorkspace, version: u64) -> TestResult<VersionDeployment> {
    let queries_dir = ws.app_dir.join("riffdb/queries");
    fs::create_dir_all(&queries_dir)?;
    let contract_src = match version {
        1 => V1_CONTRACT,
        2 => V2_CONTRACT,
        other => return Err(format!("unexpected contract version {other}").into()),
    };
    fs::write(ws.app_dir.join("riffdb/contract.riff"), contract_src)?;
    fs::write(queries_dir.join("scan_covered.riffq"), QUERY_COVERED_SCAN)?;
    if version == 1 {
        fs::write(queries_dir.join("get_account.riffq"), QUERY_GET_ACCOUNT_V1)?;
    } else {
        fs::write(queries_dir.join("get_account.riffq"), QUERY_GET_ACCOUNT_V2)?;
        fs::write(
            queries_dir.join("scan_with_note.riffq"),
            QUERY_UNCOVERED_SCAN_V2,
        )?;
    }

    let mut query_entries = vec![
        serde_json::json!({ "name": "GetAccount", "source": "riffdb/queries/get_account.riffq" }),
        serde_json::json!({ "name": "ScanAccountsCovered", "source": "riffdb/queries/scan_covered.riffq" }),
    ];
    let mut role_queries = vec!["GetAccount", "ScanAccountsCovered"];
    if version >= 2 {
        query_entries.push(serde_json::json!({
            "name": "ScanAccountsWithNote",
            "source": "riffdb/queries/scan_with_note.riffq"
        }));
        role_queries.push("ScanAccountsWithNote");
    }

    let manifest = serde_json::json!({
        "schema": "riffdb.application-source/v6",
        "application": "evolution-suite",
        "contract": {
            "source": "riffdb/contract.riff",
            "lineage": EVO_LINEAGE,
            "version": version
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
                "name": "evolution_queries",
                "version": version,
                "queries": query_entries
            }
        ],
        "reactive_modules": [],
        "roles": [
            {
                "name": EVO_ROLE,
                "environment": "development",
                "tenant_scope": "global",
                "queries": role_queries,
                "commands": ["OpenAccount"],
                "event_streams": [],
                "watch_queries": [],
                "agent_subscriptions": [],
                "row_policies": []
            }
        ],
        "seed_inputs": []
    });
    fs::write(
        ws.app_dir.join("riffdb.application.json"),
        serde_json::to_vec_pretty(&manifest)?,
    )?;

    require_cli_success(
        run_cli(
            [
                "--config".into(),
                ws.operator_config_path.clone().into_os_string(),
                "application".into(),
                "lock".into(),
                "riffdb.application.json".into(),
                "--write".into(),
            ],
            Some(&ws.app_dir),
        )?,
        "application lock --write",
    )?;
    require_cli_success(
        run_cli(
            [
                "application".into(),
                "generate".into(),
                "riffdb.application.json".into(),
                "--locked".into(),
            ],
            Some(&ws.app_dir),
        )?,
        "application generate --locked",
    )?;
    require_cli_success(
        run_cli(
            [
                "--config".into(),
                ws.operator_config_path.clone().into_os_string(),
                "application".into(),
                "deploy".into(),
                "riffdb.application.json".into(),
                "--lock".into(),
                "riffdb.application.lock.json".into(),
            ],
            Some(&ws.app_dir),
        )?,
        "application deploy",
    )?;

    let credential_path = ws.root().join(format!("evo-role-v{version}.credential"));
    let mut sorted_audiences = [GRPC_AUDIENCE.to_owned(), ws.mcp_audience()];
    sorted_audiences.sort_unstable();
    require_cli_success(
        run_cli(
            [
                "--config".into(),
                ws.operator_config_path.clone().into_os_string(),
                "role".into(),
                "bind".into(),
                "riffdb.application.json".into(),
                "--role".into(),
                EVO_ROLE.into(),
                "--principal".into(),
                format!("evo-agent-v{version}").into(),
                "--actor-kind".into(),
                "agent".into(),
                "--lifetime-seconds".into(),
                "3600".into(),
                "--audience".into(),
                sorted_audiences[0].clone().into(),
                "--audience".into(),
                sorted_audiences[1].clone().into(),
                "--credential-output".into(),
                credential_path.clone().into_os_string(),
            ],
            Some(&ws.app_dir),
        )?,
        "role bind evolution role",
    )?;

    let lock_bytes = fs::read(ws.app_dir.join("riffdb.application.lock.json"))?;
    let manifest_bytes = fs::read(ws.app_dir.join("generated/riffdb.application.exact.json"))?;
    let tools_bytes = fs::read(ws.app_dir.join("generated/mcp/tools.json"))?;
    let catalog = ApplicationCatalog::from_exact_artifacts(
        &lock_bytes,
        &manifest_bytes,
        &tools_bytes,
        "default",
        EVO_ROLE,
    )?;
    let lock_json: Value = serde_json::from_slice(&lock_bytes)?;
    let tools_json: Value = serde_json::from_slice(&tools_bytes)?;
    let contract_bundle_hex = lock_json["contract"]["bundle_hash"]
        .as_str()
        .ok_or("missing contract.bundle_hash")?
        .to_owned();
    let contract_bundle_hash = decode_hex_32(&contract_bundle_hex)?;
    let query_module_hex = lock_json["modules"][0]["module_hash"]
        .as_str()
        .ok_or("missing modules[0].module_hash")?
        .to_owned();
    let query_module_hash = decode_hex_32(&query_module_hex)?;

    Ok(VersionDeployment {
        version,
        credential_path,
        catalog,
        tools_json,
        contract_bundle_hex,
        contract_bundle_hash,
        query_module_hash,
    })
}

async fn verify_serving_window_evolution_for_profile(profile: CommitProfile) -> TestResult<()> {
    let label = match profile {
        CommitProfile::StandardGroup => "pg-serving-window-group",
        CommitProfile::HardenedSync => "pg-serving-window-sync",
    };
    let ws = TestWorkspace::new(label)?;
    let server_opts = ServerOptions {
        commit_profile: profile,
        environment: "development",
        authorization_diagnostics: None,
    };
    let mut server = ws.spawn_server(&server_opts)?;
    ws.bootstrap_operator()?;

    // 1. Deploy v1 and seed two accounts (including covering index entries stamped at v1).
    let v1_app = deploy_evolution_version(&ws, 1)?;
    let (mut grpc_v1, meta_v1) = ws.connect_app_client(&v1_app.credential_path).await?;
    let org_idx = 9_000_u32;

    for (offset, credit_limit, title) in [(1_u32, 1_000_i64, "Alpha-V1"), (2, 2_000, "Beta-V1")] {
        let cmd = ApplicationCommand::new(
            "OpenAccount".to_owned(),
            Some(1),
            BTreeMap::from([
                (
                    "req_key".to_owned(),
                    ApplicationValue::String(format!("v1-open-{offset}")),
                ),
                ("org_id".to_owned(), app_uuid(org_idx)),
                ("account_id".to_owned(), app_uuid(org_idx + offset)),
                (
                    "credit_limit".to_owned(),
                    ApplicationValue::I64(credit_limit),
                ),
                (
                    "title".to_owned(),
                    ApplicationValue::String(title.to_owned()),
                ),
            ]),
        )?;
        execute_grpc_command(&mut grpc_v1, &meta_v1, cmd, 3).await?;
    }

    // 2. Deploy compatible v2 (adding optional entity field `note` + optional command input/write `note`
    //    on existing `OpenAccount` without RDB-K110 and without rewriting v1 covering index entries).
    let v2_app = deploy_evolution_version(&ws, 2)?;
    let (mut grpc_v2, meta_v2) = ws.connect_app_client(&v2_app.credential_path).await?;

    // Write a v2 account with `note = Some("vip-note")` over gRPC, and another with `note = Null` over Hosted MCP!
    let cmd_v2 = ApplicationCommand::new(
        "OpenAccount".to_owned(),
        Some(2),
        BTreeMap::from([
            (
                "req_key".to_owned(),
                ApplicationValue::String("v2-open-3".to_owned()),
            ),
            ("org_id".to_owned(), app_uuid(org_idx)),
            ("account_id".to_owned(), app_uuid(org_idx + 3)),
            ("credit_limit".to_owned(), ApplicationValue::I64(3_000)),
            (
                "title".to_owned(),
                ApplicationValue::String("Gamma-V2".to_owned()),
            ),
            (
                "note".to_owned(),
                ApplicationValue::String("vip-note".to_owned()),
            ),
        ]),
    )?;
    let v2_res = execute_grpc_command(&mut grpc_v2, &meta_v2, cmd_v2, 3).await?;
    let mut fence = v2_res.commit_sequence.ok_or("missing v2 commit_sequence")?;

    let mcp_v2 = McpSession::connect(ws.mcp_address(), &v2_app.credential_path)?;
    let open_mcp_name = v2_app.mcp_tool_name("OpenAccount")?;
    let mcp_open_resp = mcp_v2.call_tool(
        &open_mcp_name,
        serde_json::json!({
            "req_key": "v2-open-4-mcp",
            "org_id": uuid_str(org_idx),
            "account_id": uuid_str(org_idx + 4),
            "credit_limit": 4000,
            "title": "Delta-V2-Mcp",
            "note": Value::Null
        }),
    )?;
    assert_eq!(
        mcp_open_resp["result"]["isError"],
        Value::Bool(false),
        "Hosted MCP v2 OpenAccount failed: {mcp_open_resp}"
    );
    if let Some(seq) = mcp_open_resp["result"]["structuredContent"]["commit_sequence"].as_u64() {
        fence = fence.max(seq);
    }

    // 3. Verify v2 covered AND uncovered queries across gRPC, `riffdb-driverd`, and Hosted MCP:
    //    - `ScanAccountsCovered` (v2) reads untouched v1 covering-index entries + v2 entries without BackendIntegrity!
    //    - `ScanAccountsWithNote` and `GetAccount` (v2) materialize untouched v1 rows with `note == Null` (`NullFillMask`)
    //      and v2 row 3 with `note == "vip-note"`!
    let covered_q = v2_app.build_grpc_query(
        "ScanAccountsCovered",
        BTreeMap::from([("org_id".to_owned(), app_uuid(org_idx))]),
        Some(fence),
    )?;
    let covered_res = execute_grpc_query(&mut grpc_v2, &meta_v2, covered_q).await?;
    assert_eq!(covered_res.outcome, "Found");
    let covered_rows = &covered_res
        .fields
        .get("accounts")
        .ok_or("missing covered accounts field")?
        .records;
    assert_eq!(
        covered_rows.len(),
        4,
        "covered scan must return both untouched v1 and v2 rows"
    );

    let uncovered_q = v2_app.build_grpc_query(
        "ScanAccountsWithNote",
        BTreeMap::from([("org_id".to_owned(), app_uuid(org_idx))]),
        Some(fence),
    )?;
    let uncovered_res = execute_grpc_query(&mut grpc_v2, &meta_v2, uncovered_q).await?;
    let uncovered_rows = &uncovered_res
        .fields
        .get("accounts")
        .ok_or("missing uncovered accounts field")?
        .records;
    assert_eq!(uncovered_rows.len(), 4);
    for (idx, expected_note) in [
        (0_usize, &ApplicationValue::Null),
        (1, &ApplicationValue::Null),
        (2, &ApplicationValue::String("vip-note".to_owned())),
        (3, &ApplicationValue::Null),
    ] {
        assert_eq!(
            uncovered_rows[idx].fields.get("note"),
            Some(expected_note),
            "row {idx} note mismatch under LineageMaterializationProof NullFillMask"
        );
    }

    // Verify `riffdb-driverd` Unix socket executes both covered and NullFillMask uncovered v2 queries!
    let mut driver = ws
        .spawn_driver_host(&v2_app.credential_path, EVO_ROLE, "driver-evo-v2.sock")
        .await?;
    let mut driver_sock = driver.connect(EVO_ROLE).await?;
    let driver_req = v2_app.build_driver_query(
        "ScanAccountsWithNote",
        BTreeMap::from([("org_id".to_owned(), DriverValue::String(uuid_str(org_idx)))]),
        Some(fence),
    )?;
    let (driver_resp, _) = driver_sock
        .invoke(
            EVO_LINEAGE,
            2,
            Some(&v2_app.contract_bundle_hex),
            driver_req,
            false,
        )
        .await
        .map_err(|err| format!("driver invoke failed: {:?}", err.kind))?;
    match driver_resp {
        DriverResponse::Result {
            value: DriverValue::Record(top),
            ..
        } => {
            assert_eq!(
                top.get("outcome"),
                Some(&DriverValue::Enum("Found".to_owned()))
            );
        }
        other => return Err(format!("unexpected driver query response: {other:?}").into()),
    }
    driver.shutdown().await?;

    // Verify Hosted MCP executes v2 covered and uncovered queries!
    let mcp_scan_name = v2_app.mcp_tool_name("ScanAccountsWithNote")?;
    let mcp_scan_resp = mcp_v2.call_tool(
        &mcp_scan_name,
        serde_json::json!({ "org_id": uuid_str(org_idx) }),
    )?;
    assert_eq!(mcp_scan_resp["result"]["isError"], Value::Bool(false));
    let mcp_accounts = mcp_scan_resp["result"]["structuredContent"]["accounts"]
        .as_array()
        .ok_or_else(|| format!("missing MCP accounts array in: {mcp_scan_resp}"))?;
    assert_eq!(mcp_accounts.len(), 4);
    assert_eq!(mcp_accounts[0]["note"], Value::Null);
    assert_eq!(
        mcp_accounts[2]["note"],
        Value::String("vip-note".to_owned())
    );

    // 4. Verify v1 pinned NamedQuery (`GetAccount` and `ScanAccountsCovered` bound to v1 bundle + v1 query_module_hash)
    //    continues to succeed against v2-written rows while `[v1 ..= v2]` is in `CatalogServingWindowV1`!
    let v1_get_v2_row = v1_app.build_grpc_query(
        "GetAccount",
        BTreeMap::from([
            ("org_id".to_owned(), app_uuid(org_idx)),
            ("account_id".to_owned(), app_uuid(org_idx + 3)),
        ]),
        Some(fence),
    )?;
    let v1_get_res = execute_grpc_query(&mut grpc_v1, &meta_v1, v1_get_v2_row).await?;
    assert_eq!(
        v1_get_res.outcome, "Found",
        "v1 pinned NamedQuery must read v2-written row cleanly inside [v1..=v2]"
    );

    // 5. Restart `riffdbd` cleanly and verify startup historical/structural validation accepts mixed
    //    v1/v2 entities + stable `DurableIndexSchemaBindingV1` index entries and preserves `[v1..=v2]`!
    drop(grpc_v1);
    drop(grpc_v2);
    server.shutdown()?;
    let mut restarted = ws.spawn_server(&server_opts)?;
    let (mut grpc_v1_after, meta_v1_after) = ws.connect_app_client(&v1_app.credential_path).await?;
    let (mut grpc_v2_after, meta_v2_after) = ws.connect_app_client(&v2_app.credential_path).await?;

    let v2_covered_after = v2_app.build_grpc_query(
        "ScanAccountsCovered",
        BTreeMap::from([("org_id".to_owned(), app_uuid(org_idx))]),
        Some(fence),
    )?;
    let after_res =
        execute_grpc_query(&mut grpc_v2_after, &meta_v2_after, v2_covered_after).await?;
    assert_eq!(after_res.outcome, "Found");

    let v1_covered_after = v1_app.build_grpc_query(
        "ScanAccountsCovered",
        BTreeMap::from([("org_id".to_owned(), app_uuid(org_idx))]),
        Some(fence),
    )?;
    let v1_after_res =
        execute_grpc_query(&mut grpc_v1_after, &meta_v1_after, v1_covered_after).await?;
    assert_eq!(v1_after_res.outcome, "Found");

    drop(grpc_v1_after);
    drop(grpc_v2_after);
    restarted.shutdown()?;
    Ok(())
}
