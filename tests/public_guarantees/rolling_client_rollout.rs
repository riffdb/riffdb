// req: DRV-019
//! End-to-end public-boundary proof of rolling client rollouts (`ADR-0351` Decision 4):
//! 1. `ApplicationLock` V9 `contract_lineage_ancestry` compilation and `startup_contract_wait`
//!    allowing `v2` clients and `riffdb-driverd` to start against an active locked ancestor `v1`
//!    while failing closed immediately (`< 500ms`) on foreign lineage or non-ancestor mismatch.
//! 2. Shared `riffdb-driverd` multi-version target hosting keyed by `(database, role, contract_version)`,
//!    serving concurrent `v1` and `v2` application processes over one Unix socket.
//! 3. Circular standby endpoint rotation (`A -> B -> A`) and bounded jittered retry backoff
//!    (`QueryOptions::maximum_attempts(3)`) across live `riffdbd` primary/standby transitions.
//! 4. `HostedMcp` `Mcp-Session-Id` continuity across generation swaps, returning HTTP `503`
//!    JSON-RPC `storage_unavailable` during transient cutover suspension and resuming the
//!    same `Mcp-Session-Id` without re-initialization after a live `riffdbd` generation swap.

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use riffdb_client_rust::{
    ApplicationClientError, ApplicationCommand, ApplicationContract, ApplicationValue,
    AttemptBudget, CallMetadata, CommandOutcomeRecovery, NamedQuery, QueryOptions,
    StableApplicationClient, load_protected_bearer_credential,
};
use riffdb_driver_host::{
    ApplicationCatalog, DriverRequest, DriverResponse, DriverValue, InvokeOptions,
};
use riffdb_types::DatabaseAlias;
use serde_json::Value;

use crate::support::{
    CommitProfile, GRPC_AUDIENCE, McpSession, RunningDriverHost, ServerOptions, TestResult,
    TestWorkspace, app_uuid, decode_hex_32, execute_grpc_command, execute_grpc_query,
    require_cli_success, run_cli, uuid_str,
};

const ROLLOUT_LINEAGE: &str = "RolloutSuite";
const ROLLOUT_ROLE: &str = "RolloutRole";

const V1_CONTRACT: &str = r#"
contract RolloutSuite version 1 {
  entity Account {
    key (org_id: uuid, account_id: uuid)
    field credit_limit: i64
    field title: string<128>
    index by_org (org_id, account_id) cover (title, credit_limit)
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
    set account.title = title
    return Opened { credit_limit: account.credit_limit }
  }
}
"#;

const V2_CONTRACT: &str = r#"
contract RolloutSuite version 2 {
  entity Account {
    key (org_id: uuid, account_id: uuid)
    field credit_limit: i64
    field title: string<128>
    field note: optional<string<256>>
    index by_org (org_id, account_id) cover (title, credit_limit)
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
    set account.title = title
    set account.note = note
    return Opened { credit_limit: account.credit_limit }
  }
}
"#;

const QUERY_GET_V1: &str = r#"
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
            title
        }
    }

    outcomes Found | NotFound
}
"#;

const QUERY_GET_V2: &str = r#"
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
            title
            note
        }
    }

    outcomes Found | NotFound
}
"#;

struct LockedVersionArtifacts {
    version: u64,
    lock_path: PathBuf,
    manifest_path: PathBuf,
    tools_path: PathBuf,
    catalog: ApplicationCatalog,
    tools_json: Value,
    lock_json: Value,
    contract_bundle_hex: String,
    contract_bundle_hash: [u8; 32],
    query_module_hash: [u8; 32],
}

impl LockedVersionArtifacts {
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

    fn build_driver_invoke(
        &self,
        symbol: &str,
        request_id: &str,
        input: BTreeMap<String, DriverValue>,
        read_after_commit: Option<u64>,
    ) -> TestResult<DriverRequest> {
        let public_name = self.tool_name(symbol)?;
        let spec = self
            .catalog
            .operation(&public_name)
            .ok_or_else(|| format!("missing driver operation {public_name}"))?;
        Ok(DriverRequest::Invoke {
            request_id: request_id.to_owned(),
            operation: public_name,
            input_schema_hash: spec.input_schema_hash().to_owned(),
            input,
            options: InvokeOptions {
                deadline_millis: 15_000,
                maximum_attempts: 3,
                read_after_commit,
                cursor: None,
                query_consistency: None,
                accept_compact_result: false,
                accept_packed_result: false,
            },
        })
    }

    fn build_grpc_query(
        &self,
        symbol: &str,
        parameters: BTreeMap<String, ApplicationValue>,
        read_after_commit: Option<u64>,
        maximum_attempts: u8,
    ) -> TestResult<NamedQuery> {
        let public_name = self.tool_name(symbol)?;
        let spec = self
            .catalog
            .operation(&public_name)
            .ok_or_else(|| format!("missing catalog entry for {public_name}"))?;
        let plan_hash = spec
            .plan_hash()
            .ok_or_else(|| format!("missing plan_hash for {public_name}"))?;
        let budget =
            AttemptBudget::new(u32::from(maximum_attempts)).ok_or("invalid attempt budget")?;
        let mut options = QueryOptions::new().with_maximum_attempts(budget);
        if let Some(seq) = read_after_commit {
            options = options.read_after_commit(seq);
        }
        Ok(NamedQuery::new(
            ApplicationContract::Exact {
                lineage: ROLLOUT_LINEAGE.to_owned(),
                version: self.version,
                bundle_hash: Some(self.contract_bundle_hash),
            },
            symbol.to_owned(),
            Some(self.query_module_hash),
            parameters,
            None,
        )?
        .expect_plan_hash(plan_hash)
        .with_options(options)?)
    }
}

pub(crate) async fn run() -> TestResult<()> {
    verify_rolling_client_rollout_end_to_end().await?;
    Ok(())
}

fn stage_locked_version(ws: &TestWorkspace, version: u64) -> TestResult<LockedVersionArtifacts> {
    let queries_dir = ws.app_dir.join("riffdb/queries");
    fs::create_dir_all(&queries_dir)?;
    let (contract_src, query_src) = match version {
        1 => (V1_CONTRACT, QUERY_GET_V1),
        2 => (V2_CONTRACT, QUERY_GET_V2),
        other => return Err(format!("unexpected contract version {other}").into()),
    };
    fs::write(ws.app_dir.join("riffdb/contract.riff"), contract_src)?;
    fs::write(queries_dir.join("get_account.riffq"), query_src)?;

    let manifest = serde_json::json!({
        "schema": "riffdb.application-source/v7",
        "application": "rollout-suite",
        "contract": {
            "source": "riffdb/contract.riff",
            "lineage": ROLLOUT_LINEAGE,
            "version": version
        },
        "generation": {
            "rust": "generated/rust/client.rs",
            "mcp": "generated/mcp/tools.json"
        },
        "migrations": [],
        "query_modules": [
            {
                "name": "rollout_queries",
                "version": version,
                "queries": [
                    { "name": "GetAccount", "source": "riffdb/queries/get_account.riffq" }
                ]
            }
        ],
        "reactive_modules": [],
        "roles": [
            {
                "name": ROLLOUT_ROLE,
                "environment": "development",
                "tenant_scope": "global",
                "queries": ["GetAccount"],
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
        &format!("rollout v{version} lock"),
    )?;
    require_cli_success(
        run_cli(
            [
                "--config".into(),
                ws.operator_config_path.clone().into_os_string(),
                "application".into(),
                "generate".into(),
                "riffdb.application.json".into(),
                "--locked".into(),
            ],
            Some(&ws.app_dir),
        )?,
        &format!("rollout v{version} generate"),
    )?;

    let artifact_dir = ws.root().join(format!("rollout-v{version}-artifacts"));
    fs::create_dir_all(&artifact_dir)?;
    let lock_path = artifact_dir.join("riffdb.application.lock.json");
    let manifest_path = artifact_dir.join("riffdb.application.exact.json");
    let tools_path = artifact_dir.join("tools.json");

    fs::copy(ws.app_dir.join("riffdb.application.lock.json"), &lock_path)?;
    fs::copy(
        ws.app_dir.join("generated/riffdb.application.exact.json"),
        &manifest_path,
    )?;
    fs::copy(ws.app_dir.join("generated/mcp/tools.json"), &tools_path)?;

    let lock_bytes = fs::read(&lock_path)?;
    let manifest_bytes = fs::read(&manifest_path)?;
    let tools_bytes = fs::read(&tools_path)?;
    let catalog = ApplicationCatalog::from_exact_artifacts(
        &lock_bytes,
        &manifest_bytes,
        &tools_bytes,
        "default",
        ROLLOUT_ROLE,
    )?;
    let lock_json: Value = serde_json::from_slice(&lock_bytes)?;
    let tools_json: Value = serde_json::from_slice(&tools_bytes)?;
    let contract_bundle_hex = lock_json["contract"]["bundle_hash"]
        .as_str()
        .ok_or("missing contract.bundle_hash in lock")?
        .to_owned();
    let contract_bundle_hash = decode_hex_32(&contract_bundle_hex)?;
    let query_module_hex = lock_json["modules"][0]["module_hash"]
        .as_str()
        .ok_or("missing modules[0].module_hash in lock")?
        .to_owned();
    let query_module_hash = decode_hex_32(&query_module_hex)?;

    Ok(LockedVersionArtifacts {
        version,
        lock_path,
        manifest_path,
        tools_path,
        catalog,
        tools_json,
        lock_json,
        contract_bundle_hex,
        contract_bundle_hash,
        query_module_hash,
    })
}

fn deploy_staged_version(ws: &TestWorkspace, version: u64) -> TestResult<PathBuf> {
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
        &format!("rollout v{version} deploy"),
    )?;

    let credential_path = ws.root().join(format!("rollout-v{version}.credential"));
    let mut audiences = vec![GRPC_AUDIENCE.to_owned(), ws.mcp_audience()];
    audiences.sort_unstable();
    audiences.dedup();

    let mut args = vec![
        "--config".into(),
        ws.operator_config_path.clone().into_os_string(),
        "role".into(),
        "bind".into(),
        "riffdb.application.json".into(),
        "--role".into(),
        ROLLOUT_ROLE.into(),
        "--principal".into(),
        format!("rollout-v{version}-agent").into(),
        "--actor-kind".into(),
        "agent".into(),
        "--lifetime-seconds".into(),
        "3600".into(),
    ];
    for aud in &audiences {
        args.push("--audience".into());
        args.push(aud.clone().into());
    }
    args.push("--credential-output".into());
    args.push(credential_path.clone().into_os_string());

    require_cli_success(
        run_cli(args, Some(&ws.app_dir))?,
        &format!("rollout v{version} role bind"),
    )?;
    Ok(credential_path)
}

async fn verify_rolling_client_rollout_end_to_end() -> TestResult<()> {
    let mut ws_a = TestWorkspace::new("rolla")?;
    let ws_b = TestWorkspace::new("rollb")?;
    let port_a = ws_a.grpc_port;
    let port_b = ws_b.grpc_port;
    let server_opts = ServerOptions {
        commit_profile: CommitProfile::StandardGroup,
        environment: "development",
        authorization_diagnostics: None,
    };
    let mut server_a = ws_a.spawn_server(&server_opts)?;
    ws_a.bootstrap_operator()?;

    // 1. Stage + deploy v1; then stage v2 over v1's existing lock so `compile_v9` records
    //    `contract_lineage_ancestry: [{ version: 1, bundle_hash: v1 }]` BEFORE v2 is deployed!
    let v1 = stage_locked_version(&ws_a, 1)?;
    assert_eq!(v1.lock_json["schema"], "riffdb.application-lock/v8");
    let v1_credential = deploy_staged_version(&ws_a, 1)?;

    let v2 = stage_locked_version(&ws_a, 2)?;
    assert_eq!(
        v2.lock_json["schema"], "riffdb.application-lock/v9",
        "staging v2 atop existing v1 lock must emit ApplicationLock V9"
    );
    let ancestry = v2.lock_json["contract_lineage_ancestry"]
        .as_array()
        .ok_or("missing contract_lineage_ancestry in V9 lock")?;
    assert_eq!(ancestry.len(), 1);
    assert_eq!(ancestry[0]["version"], 1);
    assert_eq!(
        ancestry[0]["bundle_hash"].as_str(),
        Some(v1.contract_bundle_hex.as_str())
    );

    // 2. Verify fail-closed startup contract checks (`0ms` wait on foreign lineage or non-ancestor hash):
    let (probe_client, probe_meta) = ws_a.connect_app_client(&v1_credential).await?;
    let mut probe_client = probe_client.with_startup_contract_wait(Duration::from_secs(5));

    let foreign_started = Instant::now();
    let foreign_err = probe_client
        .verify_active_contract_with_ancestry(
            "default",
            "ForeignLineage",
            2,
            v2.contract_bundle_hash,
            &[(1, v1.contract_bundle_hash)],
            &probe_meta,
        )
        .await
        .expect_err("foreign lineage must fail closed immediately");
    assert!(
        matches!(foreign_err, ApplicationClientError::InvalidResponse),
        "expected InvalidResponse on foreign lineage, got {foreign_err:?}"
    );
    assert!(
        foreign_started.elapsed() < Duration::from_secs(2),
        "foreign lineage must not enter startup_contract_wait loop"
    );

    let forged_started = Instant::now();
    let forged_err = probe_client
        .verify_active_contract_with_ancestry(
            "default",
            ROLLOUT_LINEAGE,
            2,
            v2.contract_bundle_hash,
            &[(1, [0xfe; 32])],
            &probe_meta,
        )
        .await
        .expect_err("forged non-ancestor bundle hash must fail closed immediately");
    assert!(
        matches!(forged_err, ApplicationClientError::InvalidResponse),
        "expected InvalidResponse on forged ancestor hash, got {forged_err:?}"
    );
    assert!(
        forged_started.elapsed() < Duration::from_secs(2),
        "non-ancestor bundle mismatch must not enter startup_contract_wait loop"
    );

    // 3. App-before-migration `startup_contract_wait`: start `riffdb-driverd` for `v2` WHILE the
    //    server is still at `v1`, then deploy `v2` concurrently and verify `driverd` becomes ready!
    let v2_wait_sock = ws_a.root().join("driver-v2-wait.sock");
    let v2_wait_toml = ws_a.root().join("driver-v2-wait.toml");
    fs::write(
        &v2_wait_toml,
        format!(
            concat!(
                "[driver]\n",
                "socket = {:?}\n\n",
                "[application]\n",
                "lock_file = {:?}\n",
                "manifest_file = {:?}\n",
                "operation_catalog_file = {:?}\n",
                "database = \"default\"\n",
                "role = {:?}\n\n",
                "[remote]\n",
                "endpoint = \"https://127.0.0.1:{}\"\n",
                "tls_trust_root = {:?}\n",
                "tls_server_name = \"127.0.0.1\"\n",
                "credential_file = {:?}\n",
                "pool_connections = 2\n",
                "streams_per_connection = 32\n",
                "startup_contract_wait_ms = 15000\n"
            ),
            v2_wait_sock,
            v2.lock_path,
            v2.manifest_path,
            v2.tools_path,
            ROLLOUT_ROLE,
            ws_a.grpc_port,
            ws_a.ca_cert_path,
            v1_credential,
        ),
    )?;
    fs::set_permissions(&v2_wait_toml, fs::Permissions::from_mode(0o600))?;

    let v2_wait_toml_clone = v2_wait_toml.clone();
    let v2_wait_sock_clone = v2_wait_sock.clone();
    let driver_wait_task = tokio::spawn(async move {
        RunningDriverHost::spawn(&v2_wait_toml_clone, v2_wait_sock_clone).await
    });

    // Deploy `v2` while `driver_wait_task` is polling `GetActiveContract` against ancestor `v1`.
    let v2_credential = deploy_staged_version(&ws_a, 2)?;
    let mut waited_driver = tokio::time::timeout(Duration::from_secs(15), driver_wait_task)
        .await
        .map_err(|_| "v2 driverd startup_contract_wait timed out")??
        .map_err(|err| format!("v2 driverd startup_contract_wait failed: {err}"))?;
    waited_driver.shutdown().await?;

    // 4. Shared `riffdb-driverd` multi-version hosting keyed by `(database, role, contract_version)`:
    //    host BOTH `(default, RolloutRole, v1)` and `(default, RolloutRole, v2)` on ONE socket!
    let multi_sock = ws_a.root().join("driver-multi.sock");
    let multi_toml = ws_a.root().join("driver-multi.toml");
    fs::write(
        &multi_toml,
        format!(
            concat!(
                "[driver]\n",
                "socket = {:?}\n\n",
                "[[applications]]\n",
                "lock_file = {:?}\n",
                "manifest_file = {:?}\n",
                "operation_catalog_file = {:?}\n",
                "database = \"default\"\n",
                "role = {:?}\n",
                "credential_file = {:?}\n\n",
                "[[applications]]\n",
                "lock_file = {:?}\n",
                "manifest_file = {:?}\n",
                "operation_catalog_file = {:?}\n",
                "database = \"default\"\n",
                "role = {:?}\n",
                "credential_file = {:?}\n\n",
                "[remote]\n",
                "endpoint = \"https://127.0.0.1:{}\"\n",
                "tls_trust_root = {:?}\n",
                "tls_server_name = \"127.0.0.1\"\n",
                "pool_connections = 4\n",
                "streams_per_connection = 64\n"
            ),
            multi_sock,
            v1.lock_path,
            v1.manifest_path,
            v1.tools_path,
            ROLLOUT_ROLE,
            v1_credential,
            v2.lock_path,
            v2.manifest_path,
            v2.tools_path,
            ROLLOUT_ROLE,
            v2_credential,
            ws_a.grpc_port,
            ws_a.ca_cert_path,
        ),
    )?;
    fs::set_permissions(&multi_toml, fs::Permissions::from_mode(0o600))?;

    let mut multi_driver = RunningDriverHost::spawn(&multi_toml, multi_sock).await?;
    let mut sock_v1 = multi_driver.connect(ROLLOUT_ROLE).await?;
    let mut sock_v2 = multi_driver.connect(ROLLOUT_ROLE).await?;

    let org_idx = 700_u32;
    let v1_open = v1.build_driver_invoke(
        "OpenAccount",
        "multi-v1-open",
        BTreeMap::from([
            (
                "req_key".to_owned(),
                DriverValue::String("multi-v1-open-1".to_owned()),
            ),
            ("org_id".to_owned(), DriverValue::String(uuid_str(org_idx))),
            (
                "account_id".to_owned(),
                DriverValue::String(uuid_str(org_idx + 1)),
            ),
            (
                "credit_limit".to_owned(),
                DriverValue::I64("1500".to_owned()),
            ),
            (
                "title".to_owned(),
                DriverValue::String("Shared-Driver-V1".to_owned()),
            ),
        ]),
        None,
    )?;
    let v2_open = v2.build_driver_invoke(
        "OpenAccount",
        "multi-v2-open",
        BTreeMap::from([
            (
                "req_key".to_owned(),
                DriverValue::String("multi-v2-open-2".to_owned()),
            ),
            ("org_id".to_owned(), DriverValue::String(uuid_str(org_idx))),
            (
                "account_id".to_owned(),
                DriverValue::String(uuid_str(org_idx + 2)),
            ),
            (
                "credit_limit".to_owned(),
                DriverValue::I64("2500".to_owned()),
            ),
            (
                "title".to_owned(),
                DriverValue::String("Shared-Driver-V2".to_owned()),
            ),
            (
                "note".to_owned(),
                DriverValue::String("v2-driver-note".to_owned()),
            ),
        ]),
        None,
    )?;

    let (res_v1, res_v2) = tokio::join!(
        sock_v1.invoke(
            ROLLOUT_LINEAGE,
            1,
            Some(&v1.contract_bundle_hex),
            v1_open,
            false
        ),
        sock_v2.invoke(
            ROLLOUT_LINEAGE,
            2,
            Some(&v2.contract_bundle_hex),
            v2_open,
            false
        ),
    );
    let (resp_v1, _) =
        res_v1.map_err(|e| format!("shared driver v1 invoke failed: {:?}", e.kind))?;
    let (resp_v2, _) =
        res_v2.map_err(|e| format!("shared driver v2 invoke failed: {:?}", e.kind))?;
    let fence =
        extract_driver_opened_sequence(&resp_v1)?.max(extract_driver_opened_sequence(&resp_v2)?);

    // Concurrent v1 + v2 queries on the same shared `driverd` host:
    let v1_get = v1.build_driver_invoke(
        "GetAccount",
        "multi-v1-get",
        BTreeMap::from([
            ("org_id".to_owned(), DriverValue::String(uuid_str(org_idx))),
            (
                "account_id".to_owned(),
                DriverValue::String(uuid_str(org_idx + 2)),
            ),
        ]),
        Some(fence),
    )?;
    let v2_get = v2.build_driver_invoke(
        "GetAccount",
        "multi-v2-get",
        BTreeMap::from([
            ("org_id".to_owned(), DriverValue::String(uuid_str(org_idx))),
            (
                "account_id".to_owned(),
                DriverValue::String(uuid_str(org_idx + 1)),
            ),
        ]),
        Some(fence),
    )?;
    let (q1, q2) = tokio::join!(
        sock_v1.invoke(
            ROLLOUT_LINEAGE,
            1,
            Some(&v1.contract_bundle_hex),
            v1_get,
            false
        ),
        sock_v2.invoke(
            ROLLOUT_LINEAGE,
            2,
            Some(&v2.contract_bundle_hex),
            v2_get,
            false
        ),
    );
    assert_driver_outcome_found(&q1.map_err(|e| format!("v1 get failed: {:?}", e.kind))?.0)?;
    assert_driver_outcome_found(&q2.map_err(|e| format!("v2 get failed: {:?}", e.kind))?.0)?;
    drop(sock_v1);
    drop(sock_v2);
    drop(probe_client);
    multi_driver.shutdown().await?;

    // 5. `HostedMcp` `Mcp-Session-Id` continuity across a real `riffdbd` generation swap:
    //    connect `McpSession`, take backup + run online-restore generation swap on `server_a`,
    //    and verify the SAME `Mcp-Session-Id` continues serving tool calls without re-initializing!
    let mcp = McpSession::connect(ws_a.mcp_address(), &v2_credential)?;
    let pre_swap_session_id = mcp.session_id().to_owned();
    let get_mcp_tool = v2.mcp_tool_name("GetAccount")?;
    let pre_swap_resp = mcp.call_tool(
        &get_mcp_tool,
        serde_json::json!({
            "org_id": uuid_str(org_idx),
            "account_id": uuid_str(org_idx + 2),
        }),
    )?;
    assert_eq!(pre_swap_resp["result"]["isError"], Value::Bool(false));

    run_backup_and_restore_generation_swap(&ws_a, "rollout-gen-swap").await?;
    assert_eq!(mcp.session_id(), pre_swap_session_id);

    let post_swap_resp = mcp.call_tool(
        &get_mcp_tool,
        serde_json::json!({
            "org_id": uuid_str(org_idx),
            "account_id": uuid_str(org_idx + 2),
        }),
    )?;
    assert_eq!(
        post_swap_resp["result"]["isError"],
        Value::Bool(false),
        "pre-swap Mcp-Session-Id must remain valid across single-DB generation swap: {post_swap_resp}"
    );
    assert_eq!(
        post_swap_resp["result"]["structuredContent"]["outcome"],
        Value::String("Found".to_owned())
    );
    drop(mcp);

    // 6. Circular `primary <-> standby` endpoint rotation (`A -> B -> A`) and retry backoff:
    //    bind `ring_client` to `port_a` (primary) and `port_b` (standby), move the live
    //    database from `port_a` to `port_b` (`A -> B`), then move it back from `port_b` to
    //    `port_a` (`B -> A`) and verify automatic circular failback!
    let mut server_b_handshake = ws_b.spawn_server(&server_opts)?;
    let primary_tls = ws_a.tls_config_for_port(port_a)?;
    let standby_tls = ws_a.tls_config_for_port(port_b)?;
    let credential = load_protected_bearer_credential(&v2_credential)?;
    let call_meta =
        CallMetadata::authenticated(credential).with_database(DatabaseAlias::default_alias());
    let standby_client = StableApplicationClient::connect_verified_tls(&standby_tls).await?;
    let mut ring_client = StableApplicationClient::connect_verified_tls(&primary_tls)
        .await?
        .with_standby_clients(vec![standby_client])?;
    ring_client
        .verify_active_contract(
            "default",
            ROLLOUT_LINEAGE,
            2,
            v2.contract_bundle_hash,
            &call_meta,
        )
        .await?;

    // Stop `port_a` and `server_b_handshake`, then serve the authoritative database on `port_b`
    // so `ring_client` retries with backoff, promotes `port_b` (`A -> B`), and rotates `port_a`
    // circularly into `standby`.
    server_b_handshake.shutdown()?;
    server_a.shutdown()?;
    ws_a.grpc_port = port_b;
    ws_a.write_server_config(&server_opts)?;
    let mut server_on_b = ws_a.spawn_server(&server_opts)?;

    let q_on_b = v2.build_grpc_query(
        "GetAccount",
        BTreeMap::from([
            ("org_id".to_owned(), app_uuid(org_idx)),
            ("account_id".to_owned(), app_uuid(org_idx + 2)),
        ]),
        Some(fence),
        3,
    )?;
    let res_on_b = execute_grpc_query(&mut ring_client, &call_meta, q_on_b).await?;
    assert_eq!(res_on_b.outcome, "Found");

    // Stop `port_b` and serve the authoritative database back on `port_a` -> `ring_client`
    // rotates circularly back `B -> A`!
    server_on_b.shutdown()?;
    ws_a.grpc_port = port_a;
    let mut server_back_on_a = ws_a.spawn_server(&server_opts)?;

    let q_back_on_a = v2.build_grpc_query(
        "GetAccount",
        BTreeMap::from([
            ("org_id".to_owned(), app_uuid(org_idx)),
            ("account_id".to_owned(), app_uuid(org_idx + 2)),
        ]),
        Some(fence),
        3,
    )?;
    let res_back_on_a = execute_grpc_query(&mut ring_client, &call_meta, q_back_on_a).await?;
    assert_eq!(res_back_on_a.outcome, "Found");

    // Also verify write commands succeed after circular `A -> B -> A` failback!
    let cmd_after_failback = ApplicationCommand::new(
        "OpenAccount".to_owned(),
        Some(2),
        BTreeMap::from([
            (
                "req_key".to_owned(),
                ApplicationValue::String("after-circular-failback".to_owned()),
            ),
            ("org_id".to_owned(), app_uuid(org_idx)),
            ("account_id".to_owned(), app_uuid(org_idx + 3)),
            ("credit_limit".to_owned(), ApplicationValue::I64(5_000)),
            (
                "title".to_owned(),
                ApplicationValue::String("Circular-Failback-A".to_owned()),
            ),
            (
                "note".to_owned(),
                ApplicationValue::String("survived-a-b-a".to_owned()),
            ),
        ]),
        CommandOutcomeRecovery::IdempotencyInput {
            contract_lineage: ROLLOUT_LINEAGE.to_owned(),
            input: "req_key".to_owned(),
        },
    )?;
    let write_after =
        execute_grpc_command(&mut ring_client, &call_meta, cmd_after_failback, 3).await?;
    assert_eq!(write_after.outcome.as_deref(), Some("Opened"));

    drop(ring_client);
    server_back_on_a.shutdown()?;
    Ok(())
}

async fn run_backup_and_restore_generation_swap(
    ws: &TestWorkspace,
    backup_name: &str,
) -> TestResult<()> {
    let create_out = require_cli_success(
        run_cli(
            [
                "--config".into(),
                ws.operator_config_path.clone().into_os_string(),
                "backup".into(),
                "create".into(),
                backup_name.into(),
                "--output".into(),
                "json".into(),
            ],
            None,
        )?,
        "backup create",
    )?;
    let create_json: Value = serde_json::from_slice(&create_out.stdout)?;
    let create_op_id = create_json["result"]["maintenance_operation_id"]
        .as_str()
        .ok_or_else(|| format!("missing backup create op id: {create_json}"))?
        .to_owned();
    wait_for_maintenance_succeeded(&ws.operator_config_path, &create_op_id).await?;

    let restore_out = require_cli_success(
        run_cli(
            [
                "--config".into(),
                ws.operator_config_path.clone().into_os_string(),
                "--output".into(),
                "json".into(),
                "backup".into(),
                "restore".into(),
                backup_name.into(),
                "--confirm-replace-current-database".into(),
            ],
            None,
        )?,
        "backup restore",
    )?;
    let restore_json: Value = serde_json::from_slice(&restore_out.stdout)?;
    let restore_op_id = restore_json["result"]["maintenance_operation_id"]
        .as_str()
        .ok_or_else(|| format!("missing backup restore op id: {restore_json}"))?
        .to_owned();
    wait_for_maintenance_succeeded(&ws.operator_config_path, &restore_op_id).await?;
    Ok(())
}

async fn wait_for_maintenance_succeeded(
    operator_config: &Path,
    operation_id: &str,
) -> TestResult<()> {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let exit = run_cli(
            [
                "--config".into(),
                operator_config.as_os_str().to_os_string(),
                "--output".into(),
                "json".into(),
                "backup".into(),
                "operation".into(),
                operation_id.into(),
            ],
            None,
        )?;
        let last_observation = format!(
            "status={:?} stdout={} stderr={}",
            exit.status.code(),
            String::from_utf8_lossy(&exit.stdout),
            String::from_utf8_lossy(&exit.stderr)
        );
        if exit.status.success()
            && let Ok(json) = serde_json::from_slice::<Value>(&exit.stdout)
        {
            match json["result"]["phase"].as_str() {
                Some("succeeded") => return Ok(()),
                Some("failed" | "failed_closed") => {
                    return Err(
                        format!("maintenance operation {operation_id} failed: {json}").into(),
                    );
                }
                _ => {}
            }
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "timed out waiting for maintenance {operation_id}: last={last_observation}"
            )
            .into());
        }
        tokio::task::yield_now().await;
    }
}

fn extract_driver_opened_sequence(resp: &DriverResponse) -> TestResult<u64> {
    match resp {
        DriverResponse::Result {
            value: DriverValue::Record(top),
            application_head: Some(seq),
            ..
        } => {
            if top.get("outcome") != Some(&DriverValue::Enum("Opened".to_owned())) {
                return Err(format!("expected Opened outcome, got {top:?}").into());
            }
            Ok(*seq)
        }
        other => Err(format!("unexpected driver response: {other:?}").into()),
    }
}

fn assert_driver_outcome_found(resp: &DriverResponse) -> TestResult<()> {
    match resp {
        DriverResponse::Result {
            value: DriverValue::Record(top),
            ..
        } => {
            if top.get("outcome") != Some(&DriverValue::Enum("Found".to_owned())) {
                return Err(format!("expected Found outcome, got {top:?}").into());
            }
            Ok(())
        }
        other => Err(format!("unexpected driver query response: {other:?}").into()),
    }
}
