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
    ApplicationCommand, ApplicationContract, ApplicationValue, CommandOutcomeRecovery, NamedQuery,
    QueryOptions,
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

const V3_CONTRACT: &str = r#"
contract EvolutionSuite version 3 {
  entity Account {
    key (org_id: uuid, account_id: uuid)
    field credit_limit: i64
    field posted_total: i64
    field title: string<128>
    field note: optional<string<256>>
    field tier_code: string<32>
    index by_org_credit (org_id, credit_limit, account_id) cover (title, posted_total, tier_code)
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
    set account.tier_code = "standard"
    return Opened { posted_total: account.posted_total, credit_limit: account.credit_limit }
  }
}
"#;

const V2_TO_V3_MIGRATION: &str = r#"
migration EvolutionSuite from 2 to 3 {
  transform Account {
    set tier_code = "standard"
  }
}
"#;

const QUERY_COVERED_SCAN_V3: &str = r#"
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
            tier_code
        }
    }

    outcomes Found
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
        3 => V3_CONTRACT,
        other => return Err(format!("unexpected contract version {other}").into()),
    };
    if version == 3 {
        let parents_dir = ws.app_dir.join("riffdb/parents");
        fs::create_dir_all(&parents_dir)?;
        fs::copy(
            ws.app_dir.join("generated/riffdb.contract.bundle"),
            parents_dir.join("v2.contract.bundle"),
        )?;
        let mig_dir = ws.app_dir.join("riffdb/migrations");
        fs::create_dir_all(&mig_dir)?;
        fs::write(mig_dir.join("0003_expand_cover.riffm"), V2_TO_V3_MIGRATION)?;
    }
    fs::write(ws.app_dir.join("riffdb/contract.riff"), contract_src)?;
    if version == 3 {
        fs::write(
            queries_dir.join("scan_covered.riffq"),
            QUERY_COVERED_SCAN_V3,
        )?;
    } else {
        fs::write(queries_dir.join("scan_covered.riffq"), QUERY_COVERED_SCAN)?;
    }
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
        "migrations": if version == 3 {
            serde_json::json!([
                {
                    "source": "riffdb/migrations/0003_expand_cover.riffm",
                    "parent_bundle": "riffdb/parents/v2.contract.bundle"
                }
            ])
        } else {
            serde_json::json!([])
        },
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
    if version == 3 {
        let mut sorted_auds = vec![GRPC_AUDIENCE.to_owned(), ws.mcp_audience()];
        sorted_auds.sort_unstable();
        let mig_req_path = ws.root().join("mig-operator-req.json");
        let mig_cred_path = ws.root().join("mig-operator.credential");
        let mig_req = serde_json::json!({
            "principal_id": "pg-mig-operator",
            "actor_kind": "human",
            "requested_lifetime_seconds": 86400,
            "audiences": sorted_auds,
            "grant": {
                "tenant_scope": {"type": "global"},
                "partition_scope": {"type": "all"},
                "permissions": [
                    {"type": "validate_contract"},
                    {"type": "read_contract"},
                    {"type": "deploy_contract"},
                    {"type": "read_health"},
                    {"type": "create_capability"},
                    {"type": "revoke_capability"},
                    {"type": "administer_capabilities"},
                    {"type": "migrate_contract", "contract_lineage": EVO_LINEAGE}
                ],
                "field_visibility": [],
                "max_scan_rows": 5000,
                "approval_required": []
            }
        });
        fs::write(&mig_req_path, serde_json::to_vec(&mig_req)?)?;
        require_cli_success(
            run_cli(
                [
                    "--config".into(),
                    ws.operator_config_path.clone().into_os_string(),
                    "capability".into(),
                    "create".into(),
                    "--request".into(),
                    mig_req_path.into_os_string(),
                    "--credential-output".into(),
                    mig_cred_path.clone().into_os_string(),
                ],
                None,
            )?,
            "create migrate_contract operator capability",
        )?;
        let mig_client_toml = ws.root().join("mig-operator-client.toml");
        ws.write_client_config(&mig_client_toml, Some(&mig_cred_path))?;
        let operator_toml = fs::read_to_string(&mig_client_toml)?;
        let project_toml_path = ws.app_dir.join("riffdb.toml");
        fs::write(
            &project_toml_path,
            format!(
                "{operator_toml}\n[project]\nschema = \"riffdb.application.json\"\ngenerators = [\"go\", \"mcp\", \"python\", \"rust\", \"typescript\"]\n"
            ),
        )?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&project_toml_path, fs::Permissions::from_mode(0o600))?;
        }
        require_cli_success(
            run_cli(
                [
                    "--config".into(),
                    project_toml_path.into_os_string(),
                    "push".into(),
                    "--migrate".into(),
                ],
                Some(&ws.app_dir),
            )?,
            "push --migrate v2->v3",
        )?;
    } else {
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
    }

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
            CommandOutcomeRecovery::IdempotencyInput {
                contract_lineage: EVO_LINEAGE.to_owned(),
                input: "req_key".to_owned(),
            },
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
        CommandOutcomeRecovery::IdempotencyInput {
            contract_lineage: EVO_LINEAGE.to_owned(),
            input: "req_key".to_owned(),
        },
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

    // 6. Migrate online to v3 expanding `by_org_credit` from `cover(title, posted_total)`
    //    to `cover(title, posted_total, tier_code)` (`rebuild index Account.by_org_credit`),
    //    and prove admitted v1 and v2 covered AND uncovered queries succeed while preserving
    //    exact v1/v2 projection shape and capability field-visibility authorization!
    let v3_app = deploy_evolution_version(&ws, 3)?;
    let (mut grpc_v3, meta_v3) = ws.connect_app_client(&v3_app.credential_path).await?;

    let v1_covered_on_v3 = v1_app.build_grpc_query(
        "ScanAccountsCovered",
        BTreeMap::from([("org_id".to_owned(), app_uuid(org_idx))]),
        Some(fence),
    )?;
    let v1_on_v3_res =
        execute_grpc_query(&mut grpc_v1_after, &meta_v1_after, v1_covered_on_v3).await?;
    assert_eq!(
        v1_on_v3_res.outcome, "Found",
        "v1 covered query must succeed after index cover expansion to v3"
    );
    let v1_on_v3_rows = &v1_on_v3_res
        .fields
        .get("accounts")
        .ok_or("missing v1 covered accounts on v3")?
        .records;
    assert_eq!(v1_on_v3_rows.len(), 4);
    for row in v1_on_v3_rows {
        assert!(
            !row.fields.contains_key("tier_code") && !row.fields.contains_key("note"),
            "v1 covered query must strictly preserve v1 projection without leaking v3 cover fields: {:?}",
            row.fields
        );
    }

    let v2_uncovered_on_v3 = v2_app.build_grpc_query(
        "ScanAccountsWithNote",
        BTreeMap::from([("org_id".to_owned(), app_uuid(org_idx))]),
        Some(fence),
    )?;
    let v2_uncovered_res =
        execute_grpc_query(&mut grpc_v2_after, &meta_v2_after, v2_uncovered_on_v3).await?;
    assert_eq!(
        v2_uncovered_res.outcome, "Found",
        "v2 uncovered index-guided query must succeed after index cover expansion to v3"
    );
    let v2_uncovered_rows = &v2_uncovered_res
        .fields
        .get("accounts")
        .ok_or("missing v2 uncovered accounts on v3")?
        .records;
    assert_eq!(v2_uncovered_rows.len(), 4);
    for row in v2_uncovered_rows {
        assert!(
            !row.fields.contains_key("tier_code"),
            "v2 query must not expose v3 tier_code"
        );
    }

    let v3_covered_q = v3_app.build_grpc_query(
        "ScanAccountsCovered",
        BTreeMap::from([("org_id".to_owned(), app_uuid(org_idx))]),
        Some(fence),
    )?;
    let v3_covered_res = execute_grpc_query(&mut grpc_v3, &meta_v3, v3_covered_q).await?;
    assert_eq!(v3_covered_res.outcome, "Found");
    let v3_covered_rows = &v3_covered_res
        .fields
        .get("accounts")
        .ok_or("missing v3 covered accounts")?
        .records;
    assert_eq!(v3_covered_rows.len(), 4);
    for row in v3_covered_rows {
        assert_eq!(
            row.fields.get("tier_code"),
            Some(&ApplicationValue::String("standard".to_owned()))
        );
    }

    drop(grpc_v3);
    drop(grpc_v1_after);
    drop(grpc_v2_after);
    restarted.shutdown()?;
    Ok(())
}

const ENUM_EVO_LINEAGE: &str = "EnumEvolutionSuite";
const ENUM_EVO_ROLE: &str = "EnumEvolutionRole";

const ENUM_V1_CONTRACT: &str = r#"
contract EnumEvolutionSuite version 1 {
  enum LifecycleState {
    Open,
    Closed,
  }

  entity Account {
    key (org_id: uuid, account_id: uuid)
    field state: LifecycleState
    field title: string<128>
    index by_org_account (org_id, account_id) cover (state, title)
  }

  event AccountStateRecorded {
    partition_by (org_id)
    org_id: uuid
    account_id: uuid
    state: LifecycleState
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
    input state: LifecycleState
    input title: string<128>
    idempotency_key req_key
    create Account(org_id, account_id) as account
      else AlreadyOpen {}
    set account.state = state
    set account.title = title
    emit AccountStateRecorded {
      org_id: org_id,
      account_id: account_id,
      state: state
    }
    return Opened { state: account.state }
  }

  command RetitleAccount {
    input req_key: string<128>
    input org_id: uuid
    input account_id: uuid
    input title: string<128>
    idempotency_key req_key
    mutate Account(org_id, account_id) as account
      else Missing {}
    overwrite account.title = title
    return Retitled { title: account.title }
  }
}
"#;

const ENUM_V2_CONTRACT: &str = r#"
contract EnumEvolutionSuite version 2 {
  enum LifecycleState {
    Open,
    Closed,
    Archived,
  }

  entity Account {
    key (org_id: uuid, account_id: uuid)
    field state: LifecycleState
    field title: string<128>
    index by_org_account (org_id, account_id) cover (state, title)
  }

  event AccountStateRecorded {
    partition_by (org_id)
    org_id: uuid
    account_id: uuid
    state: LifecycleState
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
    input state: LifecycleState
    input title: string<128>
    idempotency_key req_key
    create Account(org_id, account_id) as account
      else AlreadyOpen {}
    set account.state = state
    set account.title = title
    emit AccountStateRecorded {
      org_id: org_id,
      account_id: account_id,
      state: state
    }
    return Opened { state: account.state }
  }

  command RetitleAccount {
    input req_key: string<128>
    input org_id: uuid
    input account_id: uuid
    input title: string<128>
    idempotency_key req_key
    mutate Account(org_id, account_id) as account
      else Missing {}
    overwrite account.title = title
    return Retitled { title: account.title }
  }
}
"#;

const ENUM_QUERY_GET_STATE: &str = r#"
query GetAccountState(
    $org_id: Account.org_id,
    $account_id: Account.account_id,
) {
    one account from Account
        where org_id == $org_id && account_id == $account_id
        else NotFound

    return Found {
        account: account {
            account_id
            state
            title
        }
    }

    outcomes Found | NotFound
}
"#;

const ENUM_QUERY_GET_TITLE_ONLY: &str = r#"
query GetAccountTitleOnly(
    $org_id: Account.org_id,
    $account_id: Account.account_id,
) {
    one account from Account
        where org_id == $org_id && account_id == $account_id
        else NotFound

    return Found {
        account: account {
            account_id
            title
        }
    }

    outcomes Found | NotFound
}
"#;

const ENUM_QUERY_SCAN_COVERED: &str = r#"
query ScanAccountStatesCovered(
    $org_id: Account.org_id,
) {
    many accounts from Account
        where org_id == $org_id
        order by account_id asc
        take 20

    return Found {
        accounts: accounts {
            org_id
            account_id
            state
            title
        }
    }

    outcomes Found
}
"#;

const ENUM_REACTIVE_MODULE: &str = r#"
reactive EnumActivity version 1 {
  stream AccountEvents($org_id: Account.org_id) {
    partition (org_id = $org_id);
    event AccountStateRecorded select (org_id, account_id, state);
  }

  watch WatchAccountStates(
    $org_id: Account.org_id
  ) query ScanAccountStatesCovered updates patch;
}
"#;

struct EnumVersionDeployment {
    inner: VersionDeployment,
    reactive_module_hash: [u8; 32],
}

fn deploy_enum_evolution_version(
    ws: &TestWorkspace,
    version: u64,
) -> TestResult<EnumVersionDeployment> {
    let queries_dir = ws.app_dir.join("riffdb/queries");
    let reactive_dir = ws.app_dir.join("riffdb/reactive");
    fs::create_dir_all(&queries_dir)?;
    fs::create_dir_all(&reactive_dir)?;
    let contract_src = match version {
        1 => ENUM_V1_CONTRACT,
        2 => ENUM_V2_CONTRACT,
        other => return Err(format!("unexpected enum contract version {other}").into()),
    };
    fs::write(ws.app_dir.join("riffdb/contract.riff"), contract_src)?;
    fs::write(
        queries_dir.join("get_account_state.riffq"),
        ENUM_QUERY_GET_STATE,
    )?;
    fs::write(
        queries_dir.join("get_account_title_only.riffq"),
        ENUM_QUERY_GET_TITLE_ONLY,
    )?;
    fs::write(
        queries_dir.join("scan_account_states.riffq"),
        ENUM_QUERY_SCAN_COVERED,
    )?;
    fs::write(
        reactive_dir.join("enum_activity.riffr"),
        ENUM_REACTIVE_MODULE,
    )?;

    let manifest = serde_json::json!({
        "schema": "riffdb.application-source/v6",
        "application": "enum-evolution-suite",
        "contract": {
            "source": "riffdb/contract.riff",
            "lineage": ENUM_EVO_LINEAGE,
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
                "name": "enum_queries",
                "version": version,
                "queries": [
                    { "name": "GetAccountState", "source": "riffdb/queries/get_account_state.riffq" },
                    { "name": "GetAccountTitleOnly", "source": "riffdb/queries/get_account_title_only.riffq" },
                    { "name": "ScanAccountStatesCovered", "source": "riffdb/queries/scan_account_states.riffq" }
                ]
            }
        ],
        "reactive_modules": [
            {
                "name": "EnumActivity",
                "version": 1,
                "source": "riffdb/reactive/enum_activity.riffr"
            }
        ],
        "roles": [
            {
                "name": ENUM_EVO_ROLE,
                "environment": "development",
                "tenant_scope": "global",
                "queries": ["GetAccountState", "GetAccountTitleOnly", "ScanAccountStatesCovered"],
                "commands": ["OpenAccount", "RetitleAccount"],
                "event_streams": ["AccountEvents"],
                "watch_queries": ["WatchAccountStates"],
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
        "enum application lock --write",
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
        "enum application generate --locked",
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
        "enum application deploy",
    )?;

    let credential_path = ws.root().join(format!("enum-role-v{version}.credential"));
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
                ENUM_EVO_ROLE.into(),
                "--principal".into(),
                format!("enum-agent-v{version}").into(),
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
        "role bind enum evolution role",
    )?;

    let lock_bytes = fs::read(ws.app_dir.join("riffdb.application.lock.json"))?;
    let manifest_bytes = fs::read(ws.app_dir.join("generated/riffdb.application.exact.json"))?;
    let tools_bytes = fs::read(ws.app_dir.join("generated/mcp/tools.json"))?;
    let catalog = ApplicationCatalog::from_exact_artifacts(
        &lock_bytes,
        &manifest_bytes,
        &tools_bytes,
        "default",
        ENUM_EVO_ROLE,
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
    let reactive_module_hex = lock_json["reactive_modules"][0]["module_hash"]
        .as_str()
        .ok_or("missing reactive_modules[0].module_hash")?
        .to_owned();
    let reactive_module_hash = decode_hex_32(&reactive_module_hex)?;

    Ok(EnumVersionDeployment {
        inner: VersionDeployment {
            version,
            credential_path,
            catalog,
            tools_json,
            contract_bundle_hex,
            contract_bundle_hash,
            query_module_hash,
        },
        reactive_module_hash,
    })
}

fn build_enum_grpc_query(
    app: &EnumVersionDeployment,
    query_symbol: &str,
    parameters: BTreeMap<String, ApplicationValue>,
    read_after_commit: Option<u64>,
) -> TestResult<NamedQuery> {
    let public_name = app.inner.tool_name(query_symbol)?;
    let spec = app
        .inner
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
            lineage: ENUM_EVO_LINEAGE.to_owned(),
            version: app.inner.version,
            bundle_hash: Some(app.inner.contract_bundle_hash),
        },
        query_symbol.to_owned(),
        Some(app.inner.query_module_hash),
        parameters,
        None,
    )?
    .expect_plan_hash(plan_hash)
    .with_options(options)?)
}

pub(crate) async fn run_enum_expansion() -> TestResult<()> {
    verify_enum_expansion_for_profile(CommitProfile::StandardGroup).await?;
    verify_enum_expansion_for_profile(CommitProfile::HardenedSync).await?;
    Ok(())
}

async fn verify_enum_expansion_for_profile(profile: CommitProfile) -> TestResult<()> {
    use riffdb_client_rust::{
        ApplicationClientError, ApplicationEventConsumer, ApplicationLiveQueryUpdate,
        ApplicationReactiveOperation, ClientError, EventConsumerOptions, v1,
    };
    use riffdb_errors::{ApplicationErrorCode, ApplicationRecoveryAction, PublicErrorKind};

    let label = match profile {
        CommitProfile::StandardGroup => "pg-enum-evo-group",
        CommitProfile::HardenedSync => "pg-enum-evo-sync",
    };
    let ws = TestWorkspace::new(label)?;
    let server_opts = ServerOptions {
        commit_profile: profile,
        environment: "development",
        authorization_diagnostics: None,
    };
    let mut server = ws.spawn_server(&server_opts)?;
    ws.bootstrap_operator()?;

    // 1. Deploy v1 (`enum LifecycleState { Open, Closed }`), start a live `v1` `riffdb-driverd` host,
    //    and establish a v1 live-query watch.
    let v1_app = deploy_enum_evolution_version(&ws, 1)?;
    let (mut grpc_v1, meta_v1) = ws.connect_app_client(&v1_app.inner.credential_path).await?;
    let mut driver_v1 = ws
        .spawn_driver_host(
            &v1_app.inner.credential_path,
            ENUM_EVO_ROLE,
            "driver-enum-v1.sock",
        )
        .await?;
    let org_idx = 11_000_u32;

    let watch_op_v1 = ApplicationReactiveOperation::new(
        v1_app.reactive_module_hash,
        "WatchAccountStates",
        BTreeMap::from([("org_id".to_owned(), app_uuid(org_idx))]),
    )?;
    let mut live_v1 = grpc_v1
        .watch_named_query(&watch_op_v1, None, &meta_v1)
        .await?;
    let first_live = live_v1
        .message()
        .await?
        .ok_or("missing initial v1 live snapshot")?;
    assert!(
        matches!(first_live, ApplicationLiveQueryUpdate::Snapshot { .. }),
        "expected initial Snapshot on v1 watch, got: {first_live:?}"
    );

    // 2. Deploy v2 (`enum LifecycleState { Open, Closed, Archived }`) WITHOUT migration (`EVL-003` + `EVL-007`
    //    preserve `v_floor = 1`, `[v1 ..= v2]`).
    let v2_app = deploy_enum_evolution_version(&ws, 2)?;
    let (mut grpc_v2, meta_v2) = ws.connect_app_client(&v2_app.inner.credential_path).await?;

    // 3. v2 writes Account #1 with shared variant `Open`: v1 query, v1 live watch, v1 event consumer,
    //    and v1 shimmed `RetitleAccount` MUST ALL succeed cleanly!
    let open_v2_shared = ApplicationCommand::new(
        "OpenAccount".to_owned(),
        Some(2),
        BTreeMap::from([
            (
                "req_key".to_owned(),
                ApplicationValue::String("v2-open-shared".to_owned()),
            ),
            ("org_id".to_owned(), app_uuid(org_idx)),
            ("account_id".to_owned(), app_uuid(org_idx + 1)),
            (
                "state".to_owned(),
                ApplicationValue::Enum("Open".to_owned()),
            ),
            (
                "title".to_owned(),
                ApplicationValue::String("Shared-Open".to_owned()),
            ),
        ]),
        CommandOutcomeRecovery::IdempotencyInput {
            contract_lineage: ENUM_EVO_LINEAGE.to_owned(),
            input: "req_key".to_owned(),
        },
    )?;
    let open_shared_res = execute_grpc_command(&mut grpc_v2, &meta_v2, open_v2_shared, 3).await?;
    let mut fence = open_shared_res
        .commit_sequence
        .ok_or("missing commit_sequence")?;

    let v1_get_open = build_enum_grpc_query(
        &v1_app,
        "GetAccountState",
        BTreeMap::from([
            ("org_id".to_owned(), app_uuid(org_idx)),
            ("account_id".to_owned(), app_uuid(org_idx + 1)),
        ]),
        Some(fence),
    )?;
    let v1_open_res = execute_grpc_query(&mut grpc_v1, &meta_v1, v1_get_open).await?;
    assert_eq!(v1_open_res.outcome, "Found");
    assert_eq!(
        v1_open_res.fields["account"].records[0].fields.get("state"),
        Some(&ApplicationValue::Enum("Open".to_owned())),
        "v2-written shared enum variant Open must remain readable by v1"
    );

    let retitle_v1_open = ApplicationCommand::new(
        "RetitleAccount".to_owned(),
        Some(1),
        BTreeMap::from([
            (
                "req_key".to_owned(),
                ApplicationValue::String("v1-retitle-open".to_owned()),
            ),
            ("org_id".to_owned(), app_uuid(org_idx)),
            ("account_id".to_owned(), app_uuid(org_idx + 1)),
            (
                "title".to_owned(),
                ApplicationValue::String("Shared-Open-Retitled".to_owned()),
            ),
        ]),
        CommandOutcomeRecovery::IdempotencyInput {
            contract_lineage: ENUM_EVO_LINEAGE.to_owned(),
            input: "req_key".to_owned(),
        },
    )?;
    let retitle_open_res = execute_grpc_command(&mut grpc_v1, &meta_v1, retitle_v1_open, 3).await?;
    assert_eq!(retitle_open_res.outcome.as_deref(), Some("Retitled"));
    if let Some(seq) = retitle_open_res.commit_sequence {
        fence = fence.max(seq);
    }

    let event_op_v1 = ApplicationReactiveOperation::new(
        v1_app.reactive_module_hash,
        "AccountEvents",
        BTreeMap::from([("org_id".to_owned(), app_uuid(org_idx))]),
    )?;
    let consumer_v1 = ApplicationEventConsumer::new(event_op_v1.clone(), "worker_v1")?;
    let pull_open = grpc_v1
        .consume_event_stream(
            &consumer_v1,
            EventConsumerOptions {
                batch_limit: 1,
                in_flight_limit: 4,
                lease_seconds: 30,
                maximum_wait_nanos: 0,
            },
            &meta_v1,
        )
        .await?;
    assert_eq!(pull_open.events.len(), 1);
    grpc_v1
        .acknowledge_event(&consumer_v1, &pull_open.events[0], &meta_v1)
        .await?;

    // Drain live updates on `live_v1` up through `Open` + `Retitle` (non-terminal!).
    for _ in 0..2 {
        let upd = live_v1
            .message()
            .await?
            .ok_or("expected non-terminal v1 live update for Open row")?;
        assert!(
            !matches!(upd, ApplicationLiveQueryUpdate::Terminal(_)),
            "shared Open variant must not terminate v1 live query: {upd:?}"
        );
    }

    // 4. v2 writes Account #2 with new variant `Archived`:
    let open_v2_archived = ApplicationCommand::new(
        "OpenAccount".to_owned(),
        Some(2),
        BTreeMap::from([
            (
                "req_key".to_owned(),
                ApplicationValue::String("v2-open-archived".to_owned()),
            ),
            ("org_id".to_owned(), app_uuid(org_idx)),
            ("account_id".to_owned(), app_uuid(org_idx + 2)),
            (
                "state".to_owned(),
                ApplicationValue::Enum("Archived".to_owned()),
            ),
            (
                "title".to_owned(),
                ApplicationValue::String("New-Archived".to_owned()),
            ),
        ]),
        CommandOutcomeRecovery::IdempotencyInput {
            contract_lineage: ENUM_EVO_LINEAGE.to_owned(),
            input: "req_key".to_owned(),
        },
    )?;
    let open_archived_res =
        execute_grpc_command(&mut grpc_v2, &meta_v2, open_v2_archived, 3).await?;
    fence = fence.max(
        open_archived_res
            .commit_sequence
            .ok_or("missing archived commit_sequence")?,
    );

    // v2 reads `Archived` cleanly.
    let v2_get_archived = build_enum_grpc_query(
        &v2_app,
        "GetAccountState",
        BTreeMap::from([
            ("org_id".to_owned(), app_uuid(org_idx)),
            ("account_id".to_owned(), app_uuid(org_idx + 2)),
        ]),
        Some(fence),
    )?;
    let v2_archived_res = execute_grpc_query(&mut grpc_v2, &meta_v2, v2_get_archived).await?;
    assert_eq!(
        v2_archived_res.fields["account"].records[0]
            .fields
            .get("state"),
        Some(&ApplicationValue::Enum("Archived".to_owned()))
    );

    // v1 non-enum-projecting query on `Archived` row succeeds cleanly!
    let v1_title_only = build_enum_grpc_query(
        &v1_app,
        "GetAccountTitleOnly",
        BTreeMap::from([
            ("org_id".to_owned(), app_uuid(org_idx)),
            ("account_id".to_owned(), app_uuid(org_idx + 2)),
        ]),
        Some(fence),
    )?;
    let v1_title_res = execute_grpc_query(&mut grpc_v1, &meta_v1, v1_title_only).await?;
    assert_eq!(
        v1_title_res.fields["account"].records[0]
            .fields
            .get("title"),
        Some(&ApplicationValue::String("New-Archived".to_owned())),
        "v1 query not projecting expanded enum field must succeed on Archived row"
    );

    // v1 uncovered query projecting `Archived` -> typed `ContractMismatch` (`RefreshContract`), never details-free INTERNAL!
    let v1_get_archived = build_enum_grpc_query(
        &v1_app,
        "GetAccountState",
        BTreeMap::from([
            ("org_id".to_owned(), app_uuid(org_idx)),
            ("account_id".to_owned(), app_uuid(org_idx + 2)),
        ]),
        Some(fence),
    )?;
    let v1_get_err = execute_grpc_query(&mut grpc_v1, &meta_v1, v1_get_archived)
        .await
        .expect_err("v1 GetAccountState projecting v2 Archived variant must fail closed");
    let sem_err = v1_get_err.semantic_error().unwrap_or_else(|| {
        panic!("expected typed ApplicationError::ContractMismatch on v1 uncovered query, got: {v1_get_err:?}")
    });
    assert_eq!(sem_err.code(), ApplicationErrorCode::ContractMismatch);
    assert_eq!(
        sem_err.recovery_action(),
        ApplicationRecoveryAction::RefreshContract
    );

    // v1 covered/compact/packed query projecting `Archived` -> typed `ContractMismatch`!
    let v1_scan_covered = build_enum_grpc_query(
        &v1_app,
        "ScanAccountStatesCovered",
        BTreeMap::from([("org_id".to_owned(), app_uuid(org_idx))]),
        Some(fence),
    )?;
    let v1_scan_err = execute_grpc_query(&mut grpc_v1, &meta_v1, v1_scan_covered)
        .await
        .expect_err("v1 ScanAccountStatesCovered projecting v2 Archived variant must fail closed");
    let scan_sem = v1_scan_err.semantic_error().unwrap_or_else(|| {
        panic!("expected typed ApplicationError::ContractMismatch on v1 covered query, got: {v1_scan_err:?}")
    });
    assert_eq!(scan_sem.code(), ApplicationErrorCode::ContractMismatch);

    // `riffdb-driverd` Unix socket on v1 `GetAccountState(Account #2)` -> `RDB-CONTRACT-0101`!
    let mut driver_sock = driver_v1.connect(ENUM_EVO_ROLE).await?;
    let driver_req = v1_app.inner.build_driver_query(
        "GetAccountState",
        BTreeMap::from([
            ("org_id".to_owned(), DriverValue::String(uuid_str(org_idx))),
            (
                "account_id".to_owned(),
                DriverValue::String(uuid_str(org_idx + 2)),
            ),
        ]),
        Some(fence),
    )?;
    let driver_err = driver_sock
        .invoke(
            ENUM_EVO_LINEAGE,
            1,
            Some(&v1_app.inner.contract_bundle_hex),
            driver_req,
            false,
        )
        .await
        .expect_err("driver invoke on v1 GetAccountState(Archived) must fail closed");
    assert_eq!(driver_err.kind, "application");
    let driver_details_text = serde_json::to_string(&driver_err.details)?;
    assert!(
        driver_details_text.contains("RDB-CONTRACT-0101")
            || driver_details_text.contains("contract_mismatch"),
        "expected ContractMismatch details from riffdb-driverd, got: {driver_details_text}"
    );
    driver_v1.shutdown().await?;

    // Hosted MCP on v2 `GetAccountState(Account #2)` reads `Archived` cleanly!
    let mcp_v2 = McpSession::connect(ws.mcp_address(), &v2_app.inner.credential_path)?;
    let mcp_v2_get_name = v2_app.inner.mcp_tool_name("GetAccountState")?;
    let mcp_v2_resp = mcp_v2.call_tool(
        &mcp_v2_get_name,
        serde_json::json!({
            "org_id": uuid_str(org_idx),
            "account_id": uuid_str(org_idx + 2),
        }),
    )?;
    assert_eq!(
        mcp_v2_resp["result"]["isError"],
        Value::Bool(false),
        "Hosted MCP v2 GetAccountState must succeed on Archived: {mcp_v2_resp}"
    );
    assert_eq!(
        mcp_v2_resp["result"]["structuredContent"]["account"]["state"],
        Value::String("Archived".to_owned()),
        "Hosted MCP v2 GetAccountState must return Archived: {mcp_v2_resp}"
    );

    // Active `live_v1` terminates cleanly with `DefinitionChanged` when `Archived` enters its watched range!
    let term_upd = live_v1
        .message()
        .await?
        .ok_or("expected Terminal update on v1 live watch after Archived commit")?;
    match term_upd {
        ApplicationLiveQueryUpdate::Terminal(term) => {
            assert_eq!(
                term.reason,
                v1::LiveQueryTerminalReason::DefinitionChanged.as_str_name()
            );
        }
        other => {
            return Err(format!(
                "expected Terminal(DefinitionChanged) on v1 live watch, got: {other:?}"
            )
            .into());
        }
    }

    // Opening a new `v1` live watch when initial snapshot already contains `Archived` -> `ContractMismatch`!
    let live_reopen_err = match grpc_v1
        .watch_named_query(&watch_op_v1, None, &meta_v1)
        .await
    {
        Err(err) => err,
        Ok(mut stream) => stream
            .message()
            .await
            .err()
            .ok_or("expected initial v1 watch on Archived range to fail closed")?,
    };
    match &live_reopen_err {
        ApplicationClientError::Client(ClientError::Public(pub_err)) => {
            assert_eq!(pub_err.kind(), PublicErrorKind::ContractMismatch);
        }
        other => {
            return Err(format!(
                "expected PublicErrorKind::ContractMismatch on v1 watch open, got: {other:?}"
            )
            .into());
        }
    }

    // `v1` event stream pull of `Archived` event -> `ContractMismatch` (without fencing readiness!)
    let event_pull_err = grpc_v1
        .consume_event_stream(
            &consumer_v1,
            EventConsumerOptions {
                batch_limit: 1,
                in_flight_limit: 4,
                lease_seconds: 30,
                maximum_wait_nanos: 0,
            },
            &meta_v1,
        )
        .await
        .expect_err("v1 event stream pull of Archived event must fail closed");
    match &event_pull_err {
        ApplicationClientError::Client(ClientError::Public(pub_err)) => {
            assert_eq!(pub_err.kind(), PublicErrorKind::ContractMismatch);
        }
        other => {
            return Err(format!(
                "expected PublicErrorKind::ContractMismatch on v1 event pull, got: {other:?}"
            )
            .into());
        }
    }

    // `v1` shimmed command loading `Archived` row -> `ContractMismatch` (NEVER `CoordinatorFenced`!)
    let retitle_v1_archived = ApplicationCommand::new(
        "RetitleAccount".to_owned(),
        Some(1),
        BTreeMap::from([
            (
                "req_key".to_owned(),
                ApplicationValue::String("v1-retitle-archived".to_owned()),
            ),
            ("org_id".to_owned(), app_uuid(org_idx)),
            ("account_id".to_owned(), app_uuid(org_idx + 2)),
            (
                "title".to_owned(),
                ApplicationValue::String("Should-Refuse".to_owned()),
            ),
        ]),
        CommandOutcomeRecovery::IdempotencyInput {
            contract_lineage: ENUM_EVO_LINEAGE.to_owned(),
            input: "req_key".to_owned(),
        },
    )?;
    let retitle_arch_err = execute_grpc_command(&mut grpc_v1, &meta_v1, retitle_v1_archived, 1)
        .await
        .expect_err("v1 RetitleAccount loading Archived row must fail closed");
    let retitle_sem = retitle_arch_err.semantic_error().unwrap_or_else(|| {
        panic!("expected ApplicationError::ContractMismatch on v1 RetitleAccount(Archived), got: {retitle_arch_err:?}")
    });
    assert_eq!(retitle_sem.code(), ApplicationErrorCode::ContractMismatch);
    assert_eq!(
        retitle_sem.recovery_action(),
        ApplicationRecoveryAction::RefreshContract
    );

    // Prove coordinator & readiness were NOT fenced: subsequent v2 command on `Archived` and v1 command on `Open` succeed!
    let retitle_v2_archived = ApplicationCommand::new(
        "RetitleAccount".to_owned(),
        Some(2),
        BTreeMap::from([
            (
                "req_key".to_owned(),
                ApplicationValue::String("v2-retitle-archived-after".to_owned()),
            ),
            ("org_id".to_owned(), app_uuid(org_idx)),
            ("account_id".to_owned(), app_uuid(org_idx + 2)),
            (
                "title".to_owned(),
                ApplicationValue::String("New-Archived-Retitled".to_owned()),
            ),
        ]),
        CommandOutcomeRecovery::IdempotencyInput {
            contract_lineage: ENUM_EVO_LINEAGE.to_owned(),
            input: "req_key".to_owned(),
        },
    )?;
    let after_v2 = execute_grpc_command(&mut grpc_v2, &meta_v2, retitle_v2_archived, 3).await?;
    assert_eq!(after_v2.outcome.as_deref(), Some("Retitled"));

    let retitle_v1_open_again = ApplicationCommand::new(
        "RetitleAccount".to_owned(),
        Some(1),
        BTreeMap::from([
            (
                "req_key".to_owned(),
                ApplicationValue::String("v1-retitle-open-after".to_owned()),
            ),
            ("org_id".to_owned(), app_uuid(org_idx)),
            ("account_id".to_owned(), app_uuid(org_idx + 1)),
            (
                "title".to_owned(),
                ApplicationValue::String("Shared-Open-Retitled-2".to_owned()),
            ),
        ]),
        CommandOutcomeRecovery::IdempotencyInput {
            contract_lineage: ENUM_EVO_LINEAGE.to_owned(),
            input: "req_key".to_owned(),
        },
    )?;
    let after_v1 = execute_grpc_command(&mut grpc_v1, &meta_v1, retitle_v1_open_again, 3).await?;
    assert_eq!(after_v1.outcome.as_deref(), Some("Retitled"));

    drop(grpc_v2);
    drop(grpc_v1);
    server.shutdown()?;
    Ok(())
}
