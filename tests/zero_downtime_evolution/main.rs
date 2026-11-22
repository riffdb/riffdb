// req: DRV-019, REP-010, REP-011, REC-001
#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! End-to-end zero-downtime evolution, mixed-version V3 replication, lossless
//! follower switchover, and runtime role persistence gate (`WP-942`, `ADR-0351`..`ADR-0353`).
//!
//! Proves across real `riffdbd` (`Standard` / `CoordinatorDurability::Group`),
//! verified-TLS gRPC, `DriverRuntime`, Hosted MCP, and `riffdb` CLI subprocesses:
//! 1. Mixed-version `StreamChangelog` catalog negotiation (`REP-010`): negotiates
//!    `min(source, follower)` across adjacent versions (`2 <-> 3` -> `2`, `3 <-> 3` -> `3`,
//!    legacy `0` -> `2`) and fails closed on non-adjacent jumps (`max_catalog_version = 4`).
//! 2. Authorization & crash failover invariants (`REP-011`, `REP-005`): `DemotePrimaryToFollower`
//!    without `FenceReplicationPrimary` authority fails closed with `AuthorizationDenied`, while
//!    uncoordinated `riffdb follower failover` (`lossless_switchover = false`) continues to
//!    advance `history_incarnation + 1`.
//! 3. 3-node HA rolling upgrade + online Gate A/B migration + concurrent `v1`/`v2` clients +
//!    Hosted MCP + `OnlineCompatibleAdvance` + lossless `riffdb follower switchover` +
//!    delta re-attach + `<data_dir>/replication-role-state-v1.json` restart & CRC32C tamper
//!    refusal with **zero failed client requests**.

mod projection_roles;
mod sdk_workers;
#[allow(dead_code)]
#[path = "../public_guarantees/support.rs"]
mod support;

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use riffdb_client_rust::{
    ApplicationCommand, ApplicationContract, ApplicationEventConsumer, ApplicationLiveQueryUpdate,
    ApplicationReactiveOperation, ApplicationValue, AttemptBudget, CallMetadata,
    CommandOutcomeRecovery, DatabaseAlias, EventConsumerOptions, NamedQuery, QueryOptions,
    RiffDbClient, StableApplicationClient, load_protected_bearer_credential, v1,
};
use riffdb_driver_host::{ApplicationCatalog, DriverResponse, DriverValue};
use riffdb_errors::PublicErrorKind;
use riffdb_proto::generated::replication_service_client::ReplicationServiceClient;
use riffdb_storage_api::{
    AuthoritativeStateCatalogV2, ChangelogFrameV3, DurableFormatMarker, DurableFormatReaderVersion,
    DurableFormatWriter, decode_durable_format_marker, encode_durable_format_marker,
};
use riffdb_storage_redb::durable_format_marker_path;
use riffdb_testkit_server::process::{ChildProcessController, ChildProcessSpec};
use serde_json::Value;
use tonic::metadata::MetadataValue;
use tonic::transport::{Certificate, ClientTlsConfig, Endpoint};

use support::{
    ALLOWED_MCP_ORIGIN, CLI_CHILD_ENV, CommitProfile, DeployedApp, GRPC_AUDIENCE, McpSession,
    RunningDriverHost, SERVER_CHILD_ENV, TestResult, TestWorkspace, app_uuid, decode_hex_32,
    execute_grpc_command, execute_grpc_query, reserve_loopback_port,
};

const BINARY_DIR_ENV: &str = "RIFFDB_ZDE_BINARY_DIR";
const LINEAGE: &str = "ZdeSuite";
const APP_ROLE: &str = "ZdeRole";
const READY_PREFIX: &str = "riffdbd-ready-v1\t";
const START_TIMEOUT: Duration = Duration::from_secs(45);
const STOP_TIMEOUT: Duration = Duration::from_secs(30);

const HOLD_NODE1: &str = "71717171717171717171717171717171";
const HOLD_NODE2: &str = "72727272727272727272727272727272";
const HOLD_NODE0_REATTACH: &str = "70707070707070707070707070707070";

/// Every command of the suite contract declares `idempotency_key req_key`.
fn recover_by_req_key() -> CommandOutcomeRecovery {
    CommandOutcomeRecovery::IdempotencyInput {
        contract_lineage: LINEAGE.to_owned(),
        input: "req_key".to_owned(),
    }
}

const V1_CONTRACT: &str = r#"
contract ZdeSuite version 1 {
  entity Account {
    key (org_id: uuid, account_id: uuid)
    field balance: i64
    field label: string<64>
    index by_org_label (org_id, label, account_id) cover (balance)
  }

  aggregate Accounts {
    root Account
    partition_by org_id
    conflict_key (org_id, account_id)
    invariant non_negative_balance: balance >= 0
  }

  event AccountUpdated {
    partition_by (org_id)
    org_id: uuid
    account_id: uuid
    balance: i64
  }

  command OpenAccount {
    input req_key: string<128>
    input org_id: uuid
    input account_id: uuid
    input balance: i64
    input label: string<64>
    idempotency_key req_key
    create Account(org_id, account_id) as account
      else AlreadyOpen {}
    set account.balance = balance
    set account.label = label
    emit AccountUpdated {
      org_id: org_id,
      account_id: account_id,
      balance: account.balance,
    }
    return Opened { balance: account.balance }
  }

  command CreditAccount {
    input req_key: string<128>
    input org_id: uuid
    input account_id: uuid
    input delta: i64
    idempotency_key req_key
    mutate Account(org_id, account_id) as account
      else AccountMissing {}
    set account.balance = account.balance + delta
    emit AccountUpdated {
      org_id: org_id,
      account_id: account_id,
      balance: account.balance,
    }
    return Credited { balance: account.balance }
  }
}
"#;

const V2_CONTRACT: &str = r#"
contract ZdeSuite version 2 {
  entity Account {
    key (org_id: uuid, account_id: uuid)
    field balance: i64
    field label: string<64>
    field tier_code: i64
    index by_org_label (org_id, label, account_id) cover (balance)
  }

  aggregate Accounts {
    root Account
    partition_by org_id
    conflict_key (org_id, account_id)
    invariant non_negative_balance: balance >= 0
  }

  event AccountUpdated {
    partition_by (org_id)
    org_id: uuid
    account_id: uuid
    balance: i64
  }

  command OpenAccount {
    input req_key: string<128>
    input org_id: uuid
    input account_id: uuid
    input balance: i64
    input label: string<64>
    idempotency_key req_key
    create Account(org_id, account_id) as account
      else AlreadyOpen {}
    set account.balance = balance
    set account.label = label
    set account.tier_code = balance + 10
    emit AccountUpdated {
      org_id: org_id,
      account_id: account_id,
      balance: account.balance,
    }
    return Opened { balance: account.balance }
  }

  command CreditAccount {
    input req_key: string<128>
    input org_id: uuid
    input account_id: uuid
    input delta: i64
    idempotency_key req_key
    mutate Account(org_id, account_id) as account
      else AccountMissing {}
    set account.balance = account.balance + delta
    set account.tier_code = account.tier_code + delta
    emit AccountUpdated {
      org_id: org_id,
      account_id: account_id,
      balance: account.balance,
    }
    return Credited { balance: account.balance }
  }
}
"#;

const V1_TO_V2_MIGRATION: &str = r#"
migration ZdeSuite from 1 to 2 {
  transform Account {
    set tier_code = old.balance + 10
  }
}
"#;

const QUERY_GET_V1: &str = r#"
query GetAccount($org_id: Account.org_id, $account_id: Account.account_id) {
  one account from Account
    where org_id == $org_id && account_id == $account_id
    else NotFound
  return Found {
    account: account {
      org_id
      account_id
      balance
      label
    }
  }
  outcomes Found | NotFound
}
"#;

const QUERY_GET_V2: &str = r#"
query GetAccount($org_id: Account.org_id, $account_id: Account.account_id) {
  one account from Account
    where org_id == $org_id && account_id == $account_id
    else NotFound
  return Found {
    account: account {
      org_id
      account_id
      balance
      label
      tier_code
    }
  }
  outcomes Found | NotFound
}
"#;

const QUERY_LIST_V1: &str = r#"
query ListAccounts($org_id: Account.org_id) {
  many accounts from Account
    where org_id == $org_id
    order by label asc, account_id asc
    take 25
  return Found {
    accounts: accounts {
      org_id
      account_id
      balance
      label
    }
  }
  outcomes Found
}
"#;

const REACTIVE_V1: &str = r#"
reactive ZdeEvents version 1 {
  stream AccountEvents($org_id: Account.org_id) {
    partition (org_id = $org_id);
    event AccountUpdated select (
      org_id,
      account_id,
      balance
    );
  }

  watch WatchAccounts(
    $org_id: Account.org_id
  ) query ListAccounts updates reset;
}
"#;

fn main() -> ExitCode {
    if std::env::var_os(SERVER_CHILD_ENV).is_some() {
        return riffdb_server::riffdbd_main();
    }
    if std::env::var_os(CLI_CHILD_ENV).is_some() {
        let rt = match tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
        {
            Ok(rt) => rt,
            Err(_) => return ExitCode::FAILURE,
        };
        return rt.block_on(riffdb_cli::run());
    }
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("failed to build tokio runtime: {err}");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(run_all_campaigns()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("zero_downtime_evolution failed: {err}");
            ExitCode::FAILURE
        }
    }
}

async fn run_all_campaigns() -> TestResult<()> {
    let campaign_filter = std::env::var("RIFFDB_ZDE_CAMPAIGN").ok();
    let should_run = |id: &str| campaign_filter.as_deref().is_none_or(|f| f == id);

    if should_run("1") {
        eprintln!("zde campaign 1/4: mixed-version StreamChangelog catalog negotiation (REP-010)");
        test_mixed_version_stream_changelog_negotiation().await?;
    }

    if should_run("2") {
        eprintln!(
            "zde campaign 2/4: DemotePrimaryToFollower auth & crash failover incarnation fork (REP-011, REP-005)"
        );
        test_demote_authorization_and_crash_failover_incarnation_fork().await?;
    }

    if should_run("3") {
        eprintln!(
            "zde campaign 3/4: 3-node HA rolling upgrade + online migration + lossless switchover + persisted roles (REP-010, REP-011)"
        );
        test_three_node_ha_rolling_upgrade_switchover_online_migration_and_persisted_roles()
            .await?;
    }

    if should_run("4") {
        eprintln!(
            "zde campaign 4/4: switchover SIGKILL crash recovery & Phase 1-4 idempotent retry (REP-011, REC-001)"
        );
        test_switchover_crash_recovery_and_idempotent_retry_across_all_phases().await?;
    }

    if should_run("5") {
        eprintln!(
            "zde campaign 5: projection reads on a primary demoted and re-attached as a follower (REP-004, REP-011)"
        );
        projection_roles::test_projection_reads_follow_role_changes().await?;
    }

    eprintln!("zero_downtime_evolution: requested campaigns passed");
    Ok(())
}

struct NodePaths {
    name: String,
    grpc_port: u16,
    mcp_port: u16,
    data_dir: PathBuf,
    database_path: PathBuf,
    backup_root: PathBuf,
    projections_root: PathBuf,
    server_config_path: PathBuf,
    client_config_path: PathBuf,
}

struct NodeProcess {
    label: String,
    controller: Option<ChildProcessController>,
}

impl NodeProcess {
    fn spawn(config_path: &Path, expected_port: u16) -> TestResult<Self> {
        let label = config_path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| config_path.display().to_string());
        let spec = if let Some(bin_dir) = std::env::var_os(BINARY_DIR_ENV) {
            let daemon_bin = PathBuf::from(bin_dir).join("riffdbd");
            ChildProcessSpec::new(daemon_bin)?
                .clear_environment()
                .arg("--config")?
                .arg(config_path)?
        } else {
            ChildProcessSpec::new(std::env::current_exe()?)?
                .clear_environment()
                .arg("--config")?
                .arg(config_path)?
                .env(SERVER_CHILD_ENV, "1")?
        };
        let mut controller = ChildProcessController::spawn(&spec)?;
        let ready = match controller.wait_for_readiness(READY_PREFIX, START_TIMEOUT) {
            Ok(line) => line,
            Err(err) => {
                let _ = controller.wait_for_exit(Duration::from_secs(2));
                let mut diag_cmd = std::process::Command::new(spec.executable());
                diag_cmd.env_clear().args(spec.arguments());
                for (k, v) in spec.environment() {
                    diag_cmd.env(k, v);
                }
                let diag = diag_cmd
                    .output()
                    .map(|o| String::from_utf8_lossy(&o.stderr).into_owned())
                    .unwrap_or_default();
                return Err(format!(
                    "spawn({}) failed: {err} (stderr={diag})",
                    config_path.display()
                )
                .into());
            }
        };
        if ready != format!("{READY_PREFIX}127.0.0.1:{expected_port}") {
            return Err(format!("unexpected readiness line: {ready}").into());
        }
        Ok(Self {
            label,
            controller: Some(controller),
        })
    }

    fn spawn_raw(config_path: &Path) -> TestResult<ChildProcessController> {
        let spec = if let Some(bin_dir) = std::env::var_os(BINARY_DIR_ENV) {
            let daemon_bin = PathBuf::from(bin_dir).join("riffdbd");
            ChildProcessSpec::new(daemon_bin)?
                .clear_environment()
                .arg("--config")?
                .arg(config_path)?
        } else {
            ChildProcessSpec::new(std::env::current_exe()?)?
                .clear_environment()
                .arg("--config")?
                .arg(config_path)?
                .env(SERVER_CHILD_ENV, "1")?
        };
        Ok(ChildProcessController::spawn(&spec)?)
    }

    fn shutdown(&mut self) -> TestResult<()> {
        if let Some(mut c) = self.controller.take() {
            let exit = c
                .shutdown_cleanly(b"shutdown\n", STOP_TIMEOUT)
                .map_err(|e| format!("shutdown({}) failed: {e}", self.label))?;
            if !exit.status.success() {
                return Err(
                    format!("riffdbd ({}) exited non-zero: {}", self.label, exit.status).into(),
                );
            }
        }
        Ok(())
    }

    fn kill_immediate(&mut self) -> TestResult<()> {
        if let Some(mut c) = self.controller.take() {
            let _ = c.kill(Duration::from_secs(5))?;
        }
        Ok(())
    }
}

impl Drop for NodeProcess {
    fn drop(&mut self) {
        if let Some(mut c) = self.controller.take() {
            let _ = c.shutdown_cleanly(b"shutdown\n", Duration::from_secs(5));
        }
    }
}

fn invoke_cli(
    args: impl IntoIterator<Item = OsString>,
    cwd: Option<&Path>,
) -> TestResult<support::CliExit> {
    if let Some(bin_dir) = std::env::var_os(BINARY_DIR_ENV) {
        let cli_bin = PathBuf::from(bin_dir).join("riffdb");
        let mut cmd = std::process::Command::new(cli_bin);
        cmd.env_clear().args(args);
        if let Some(dir) = cwd {
            cmd.current_dir(dir);
        }
        let out = cmd.output()?;
        Ok(support::CliExit {
            status: out.status,
            stdout: out.stdout,
            stderr: out.stderr,
        })
    } else {
        support::run_cli(args, cwd)
    }
}

fn require_cli_ok(exit: support::CliExit, label: &str) -> TestResult<Value> {
    let checked = support::require_cli_success(exit, label)?;
    let parsed: Value = serde_json::from_slice(&checked.stdout).map_err(|err| {
        format!(
            "{label} invalid JSON ({err}): {}",
            String::from_utf8_lossy(&checked.stdout)
        )
    })?;
    Ok(parsed)
}

fn create_node_paths(ws: &TestWorkspace, name: &str) -> TestResult<NodePaths> {
    let grpc_port = reserve_loopback_port()?;
    let mcp_port = reserve_loopback_port()?;
    let data_dir = ws.root().join(format!("{name}-data"));
    let backup_root = ws.root().join(format!("{name}-backups"));
    let projections_root = data_dir.join("projections");
    fs::create_dir_all(&data_dir)?;
    fs::create_dir_all(&backup_root)?;
    fs::set_permissions(&data_dir, fs::Permissions::from_mode(0o700))?;
    fs::set_permissions(&backup_root, fs::Permissions::from_mode(0o700))?;
    Ok(NodePaths {
        name: name.to_owned(),
        grpc_port,
        mcp_port,
        database_path: data_dir.join("riffdb.redb"),
        data_dir,
        backup_root,
        projections_root,
        server_config_path: ws.root().join(format!("{name}-server.toml")),
        client_config_path: ws.root().join(format!("{name}-client.toml")),
    })
}

fn write_primary_toml(ws: &TestWorkspace, node: &NodePaths) -> TestResult<()> {
    let body = format!(
        concat!(
            "[server]\n",
            "database = {:?}\n",
            "environment = \"development\"\n",
            "audience = {:?}\n",
            "redb_commit_profile = {:?}\n",
            "mcp_listen = \"127.0.0.1:{}\"\n",
            "mcp_origins = [{:?}]\n",
            "capability_keys = {:?}\n",
            "idempotency_keys = {:?}\n\n",
            "[server.application_listener]\n",
            "mode = \"direct_tls\"\n",
            "listen = \"127.0.0.1:{}\"\n",
            "public_endpoint = \"https://127.0.0.1:{}\"\n",
            "certificate_chain = {:?}\n",
            "private_key = {:?}\n\n",
            "[server.application_listener.bounds]\n",
            "max_connections = 64\n",
            "max_streams_per_connection = 128\n",
            "handshake_timeout_seconds = 5\n",
            "drain_timeout_seconds = 5\n\n",
            "[maintenance]\n",
            "backup_root = {:?}\n",
            "projections_root = {:?}\n"
        ),
        node.database_path,
        GRPC_AUDIENCE,
        CommitProfile::StandardGroup.as_toml_str(),
        node.mcp_port,
        ALLOWED_MCP_ORIGIN,
        ws.capability_keys_path,
        ws.idempotency_keys_path,
        node.grpc_port,
        node.grpc_port,
        ws.server_cert_path,
        ws.server_key_path,
        node.backup_root,
        node.projections_root,
    );
    fs::write(&node.server_config_path, body)?;
    fs::set_permissions(&node.server_config_path, fs::Permissions::from_mode(0o600))?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn write_follower_toml(
    ws: &TestWorkspace,
    node: &NodePaths,
    source_port: u16,
    repl_cred_path: &Path,
    database_id: &str,
    history_incarnation: u64,
    leadership_epoch: u64,
    hold_id: &str,
) -> TestResult<()> {
    let body = format!(
        concat!(
            "[server]\n",
            "database = {:?}\n",
            "mode = \"follower\"\n",
            "environment = \"development\"\n",
            "audience = {:?}\n",
            "redb_commit_profile = {:?}\n",
            "mcp_listen = \"127.0.0.1:{}\"\n",
            "mcp_origins = [{:?}]\n",
            "capability_keys = {:?}\n",
            "idempotency_keys = {:?}\n\n",
            "[server.replication_source]\n",
            "endpoint = \"https://127.0.0.1:{}\"\n",
            "trust_root = {:?}\n",
            "server_name = \"127.0.0.1\"\n",
            "credential_file = {:?}\n",
            "database = \"default\"\n",
            "database_id = {:?}\n",
            "history_incarnation = {}\n",
            "leadership_epoch = {}\n",
            "hold_id = {:?}\n\n",
            "[server.application_listener]\n",
            "mode = \"direct_tls\"\n",
            "listen = \"127.0.0.1:{}\"\n",
            "public_endpoint = \"https://127.0.0.1:{}\"\n",
            "certificate_chain = {:?}\n",
            "private_key = {:?}\n\n",
            "[server.application_listener.bounds]\n",
            "max_connections = 64\n",
            "max_streams_per_connection = 128\n",
            "handshake_timeout_seconds = 5\n",
            "drain_timeout_seconds = 5\n\n",
            "[maintenance]\n",
            "backup_root = {:?}\n",
            "projections_root = {:?}\n"
        ),
        node.database_path,
        GRPC_AUDIENCE,
        CommitProfile::StandardGroup.as_toml_str(),
        node.mcp_port,
        ALLOWED_MCP_ORIGIN,
        ws.capability_keys_path,
        ws.idempotency_keys_path,
        source_port,
        ws.ca_cert_path,
        repl_cred_path,
        database_id,
        history_incarnation,
        leadership_epoch,
        hold_id,
        node.grpc_port,
        node.grpc_port,
        ws.server_cert_path,
        ws.server_key_path,
        node.backup_root,
        node.projections_root,
    );
    fs::write(&node.server_config_path, body)?;
    fs::set_permissions(&node.server_config_path, fs::Permissions::from_mode(0o600))?;
    Ok(())
}

fn write_node_client_toml(
    ws: &TestWorkspace,
    path: &Path,
    port: u16,
    credential: Option<&Path>,
) -> TestResult<()> {
    let cred_line = credential.map_or_else(String::new, |p| format!("credential_file = {p:?}\n"));
    let body = format!(
        "[client]\nendpoint = \"https://127.0.0.1:{port}\"\ndatabase = \"default\"\noutput = \"json\"\nmax_attempts = 3\n{cred_line}tls_trust_root = {:?}\ntls_server_name = \"127.0.0.1\"\n",
        ws.ca_cert_path,
    );
    fs::write(path, body)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    Ok(())
}

fn bootstrap_full_operator_and_replication_token(
    ws: &TestWorkspace,
    primary: &NodePaths,
) -> TestResult<(PathBuf, PathBuf)> {
    let mut audiences = vec![
        GRPC_AUDIENCE.to_owned(),
        format!("http://127.0.0.1:{}/mcp", primary.mcp_port),
    ];
    audiences.sort_unstable();

    let bootstrap_req = serde_json::json!({
        "principal_id": "zde-bootstrap-owner",
        "actor_kind": "human",
        "requested_lifetime_seconds": 86400,
        "audiences": audiences,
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
                {"type": "migrate_contract", "contract_lineage": LINEAGE},
                {"type": "install_application", "contract_lineage": LINEAGE}
            ],
            "field_visibility": [],
            "max_scan_rows": 5000,
            "approval_required": []
        }
    });
    let req_path = ws.root().join(format!("{}-bootstrap.json", primary.name));
    fs::write(&req_path, serde_json::to_vec(&bootstrap_req)?)?;
    fs::set_permissions(&req_path, fs::Permissions::from_mode(0o600))?;

    let unauth_client = ws.root().join(format!("{}-unauth.toml", primary.name));
    write_node_client_toml(ws, &unauth_client, primary.grpc_port, None)?;

    let material_path = ws
        .root()
        .join(format!("{}-bootstrap.material", primary.name));
    let owner_cred_path = ws.root().join(format!("{}-owner.credential", primary.name));
    require_cli_ok(
        invoke_cli(
            [
                "--config".into(),
                unauth_client.into_os_string(),
                "--output".into(),
                "json".into(),
                "capability".into(),
                "bootstrap".into(),
                "--request".into(),
                req_path.into_os_string(),
                "--generate".into(),
                material_path.into_os_string(),
                "--bearer-output".into(),
                owner_cred_path.clone().into_os_string(),
            ],
            None,
        )?,
        "bootstrap operator",
    )?;
    let owner_client_toml = ws
        .root()
        .join(format!("{}-owner-client.toml", primary.name));
    write_node_client_toml(
        ws,
        &owner_client_toml,
        primary.grpc_port,
        Some(&owner_cred_path),
    )?;

    // Mint HA operator token including `fence_replication_primary` on GRPC_AUDIENCE (usable across all cluster nodes).
    let ha_op_req = serde_json::json!({
        "principal_id": "zde-ha-operator",
        "actor_kind": "human",
        "requested_lifetime_seconds": 86400,
        "audiences": [GRPC_AUDIENCE],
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
                {"type": "migrate_contract", "contract_lineage": LINEAGE},
                {"type": "install_application", "contract_lineage": LINEAGE},
                {"type": "fence_replication_primary"}
            ],
            "field_visibility": [],
            "max_scan_rows": 5000,
            "approval_required": []
        }
    });
    let ha_op_req_path = ws.root().join(format!("{}-ha-op.json", primary.name));
    fs::write(&ha_op_req_path, serde_json::to_vec(&ha_op_req)?)?;
    fs::set_permissions(&ha_op_req_path, fs::Permissions::from_mode(0o600))?;
    let op_cred_path = ws
        .root()
        .join(format!("{}-operator.credential", primary.name));
    require_cli_ok(
        invoke_cli(
            [
                "--config".into(),
                owner_client_toml.clone().into_os_string(),
                "--output".into(),
                "json".into(),
                "capability".into(),
                "create".into(),
                "--request".into(),
                ha_op_req_path.into_os_string(),
                "--credential-output".into(),
                op_cred_path.clone().into_os_string(),
            ],
            None,
        )?,
        "create HA operator capability",
    )?;
    write_node_client_toml(
        ws,
        &primary.client_config_path,
        primary.grpc_port,
        Some(&op_cred_path),
    )?;

    // Mint a dedicated least-privilege replication stream token for followers.
    let repl_req = serde_json::json!({
        "principal_id": "zde-replicator",
        "actor_kind": "service",
        "requested_lifetime_seconds": 86400,
        "audiences": [GRPC_AUDIENCE],
        "grant": {
            "tenant_scope": {"type": "global"},
            "partition_scope": {"type": "all"},
            "permissions": [
                {"type": "read_health"},
                {"type": "replicate_changelog"}
            ],
            "field_visibility": [],
            "max_scan_rows": 100,
            "approval_required": []
        }
    });
    let repl_req_path = ws.root().join(format!("{}-repl-cap.json", primary.name));
    fs::write(&repl_req_path, serde_json::to_vec(&repl_req)?)?;
    fs::set_permissions(&repl_req_path, fs::Permissions::from_mode(0o600))?;
    let repl_cred_path = ws.root().join(format!("{}-repl.credential", primary.name));
    require_cli_ok(
        invoke_cli(
            [
                "--config".into(),
                owner_client_toml.into_os_string(),
                "--output".into(),
                "json".into(),
                "capability".into(),
                "create".into(),
                "--request".into(),
                repl_req_path.into_os_string(),
                "--credential-output".into(),
                repl_cred_path.clone().into_os_string(),
            ],
            None,
        )?,
        "create replication capability",
    )?;
    Ok((op_cred_path, repl_cred_path))
}

fn uuid_v7(seed: u8) -> Vec<u8> {
    vec![0, 0, 0, 0, 0, 0, 0x70, 0, 0x80, 0, 0, 0, 0, 0, 0, seed]
}

fn load_call_meta(cred_path: &Path) -> TestResult<CallMetadata> {
    let bearer = load_protected_bearer_credential(cred_path)?;
    Ok(CallMetadata::authenticated(bearer).with_database(DatabaseAlias::default_alias()))
}

async fn read_server_database_id_and_incarnation(
    ws: &TestWorkspace,
    primary: &NodePaths,
    cred_path: &Path,
) -> TestResult<(String, [u8; 16], u64)> {
    let mut client =
        RiffDbClient::connect_verified_tls(&ws.tls_config_for_port(primary.grpc_port)?).await?;
    let meta = load_call_meta(cred_path)?;
    let health = client
        .health(
            v1::HealthRequest {
                request_id: Some(uuid_v7(0x11)),
            },
            &meta,
        )
        .await?;
    let inc = match health.result {
        Some(v1::health_response::Result::Authenticated(auth)) => auth.history_incarnation,
        other => return Err(format!("expected AuthenticatedHealth, got {other:?}").into()),
    };
    let db_id = riffdb_storage_redb::read_live_journal_database_id(&primary.database_path)?;
    Ok((db_id.to_string(), db_id.into_bytes(), inc))
}

fn register_follower_cli(
    primary_client_toml: &Path,
    database_id: &str,
    incarnation: u64,
    epoch: u64,
    hold_id: &str,
) -> TestResult<u64> {
    register_follower_cli_with_budget(
        primary_client_toml,
        database_id,
        incarnation,
        epoch,
        hold_id,
        10_000,
    )
}

/// Registers a follower hold with an explicit budget. A repeat registration
/// must restate the immutable policy, such as the 4096-sequence budget a
/// switchover gives the re-attached former primary's hold.
fn register_follower_cli_with_budget(
    primary_client_toml: &Path,
    database_id: &str,
    incarnation: u64,
    epoch: u64,
    hold_id: &str,
    budget: u64,
) -> TestResult<u64> {
    let json = require_cli_ok(
        invoke_cli(
            [
                "--config".into(),
                primary_client_toml.as_os_str().to_os_string(),
                "--output".into(),
                "json".into(),
                "follower".into(),
                "register".into(),
                "--database-id".into(),
                database_id.into(),
                "--history-incarnation".into(),
                incarnation.to_string().into(),
                "--leadership-epoch".into(),
                epoch.to_string().into(),
                "--hold-id".into(),
                hold_id.into(),
                "--hold-budget-sequences".into(),
                budget.to_string().into(),
            ],
            None,
        )?,
        "follower register",
    )?;
    let reg_gen = json["result"]["registration_generation"]
        .as_str()
        .ok_or("missing registration_generation")?
        .parse::<u64>()?;
    Ok(reg_gen)
}

// req: REP-010
async fn test_mixed_version_stream_changelog_negotiation() -> TestResult<()> {
    let ws = TestWorkspace::new("zde1")?;
    let primary = create_node_paths(&ws, "neg0")?;
    write_primary_toml(&ws, &primary)?;
    let mut server = NodeProcess::spawn(&primary.server_config_path, primary.grpc_port)?;
    let (_op_cred, repl_cred) = bootstrap_full_operator_and_replication_token(&ws, &primary)?;
    stage_zde_application(
        &ws,
        &primary.client_config_path,
        1,
        V1_CONTRACT,
        QUERY_GET_V1,
        None,
    )?;
    let _ = deploy_and_bind_role(&ws, &primary, "neg-role.cred")?;
    let (db_uuid, db_bytes, inc) =
        read_server_database_id_and_incarnation(&ws, &primary, &repl_cred).await?;
    const HOLD_NEG3: &str = "33333333333333333333333333333333";
    const HOLD_NEG4: &str = "44444444444444448444444444444444";
    for hold in [HOLD_NODE1, HOLD_NODE2, HOLD_NEG3, HOLD_NEG4] {
        let _reg_gen = register_follower_cli(&primary.client_config_path, &db_uuid, inc, 1, hold)?;
    }

    let channel = Endpoint::from_shared(format!("https://127.0.0.1:{}", primary.grpc_port))?
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(15))
        .tls_config(
            ClientTlsConfig::new()
                .domain_name("127.0.0.1")
                .ca_certificate(Certificate::from_pem(fs::read(&ws.ca_cert_path)?)),
        )?
        .connect()
        .await?;

    let token = fs::read_to_string(&repl_cred)?.trim().to_owned();
    let mut auth_header: MetadataValue<_> = format!("Bearer {token}").parse()?;
    auth_header.set_sensitive(true);

    let open_bootstrap_with_max_ver = |max_ver: u32, req_byte: u8, hold_hex: &'static str| {
        let mut client = ReplicationServiceClient::new(channel.clone())
            .max_encoding_message_size(1024)
            .max_decoding_message_size(32 * 1024 * 1024 + 1024);
        let auth = auth_header.clone();
        async move {
            let hold_bytes = riffdb_types::parse_hex16(hold_hex).map_err(|_| "hold hex")?;
            let mut req = tonic::Request::new(v1::StreamChangelogRequest {
                request_id: uuid_v7(req_byte),
                database_id: db_bytes.to_vec(),
                history_incarnation: inc,
                leadership_epoch: 1,
                readable_format: ChangelogFrameV3::IDENTITY.to_owned(),
                catalog_digest: AuthoritativeStateCatalogV2.digest().to_vec(),
                maximum_frame_bytes: riffdb_storage_api::MAX_CHANGELOG_FRAME_BYTES as u64,
                maximum_transitions: riffdb_storage_api::MAX_STAGED_COMMANDS as u64,
                after: None,
                bootstrap: Some(v1::ReplicationBootstrapRequest {
                    hold_id: hold_bytes.to_vec(),
                    resume_manifest: Vec::new(),
                    after_page: 0,
                }),
                attachment: None,
                follower_hold_id: Vec::new(),
                fence_evidence: None,
                max_catalog_version: max_ver,
            });
            req.metadata_mut().insert("authorization", auth);
            req.metadata_mut()
                .insert(riffdb_proto::DATABASE_METADATA_KEY, "default".parse()?);
            let mut stream = client.stream_changelog(req).await?.into_inner();
            let first = stream
                .message()
                .await?
                .ok_or("stream closed before first bootstrap item")?;
            match first.item {
                Some(v1::stream_changelog_response::Item::Refusal(code)) => {
                    Err(format!("stream_changelog refused with code {code}").into())
                }
                Some(_) => Ok::<u32, Box<dyn std::error::Error + Send + Sync>>(
                    first.negotiated_catalog_version,
                ),
                None => Err("empty StreamChangelogResponse item".into()),
            }
        }
    };

    // Legacy omitted field (`0`) -> negotiates baseline version `2`.
    assert_eq!(open_bootstrap_with_max_ver(0, 0x21, HOLD_NODE1).await?, 2);
    // Explicit baseline (`2`) against source supporting `[2..=3]` -> negotiates `2`.
    assert_eq!(open_bootstrap_with_max_ver(2, 0x22, HOLD_NODE2).await?, 2);
    // Adjacent upgraded follower (`3`) against source supporting `[2..=3]` -> negotiates `3`.
    assert_eq!(open_bootstrap_with_max_ver(3, 0x23, HOLD_NEG3).await?, 3);
    // Out-of-range / non-adjacent jump (`4`) -> refused fail-closed!
    assert!(
        open_bootstrap_with_max_ver(4, 0x24, HOLD_NEG4)
            .await
            .is_err(),
        "non-adjacent catalog version jump (4) must fail closed"
    );

    server.shutdown()?;
    Ok(())
}

fn stage_zde_application(
    ws: &TestWorkspace,
    primary_client_toml: &Path,
    version: u64,
    contract_src: &str,
    query_get_src: &str,
    migration: Option<(&str, &str)>,
) -> TestResult<()> {
    let riff_dir = ws.app_dir.join("riffdb");
    fs::create_dir_all(riff_dir.join("queries"))?;
    fs::create_dir_all(riff_dir.join("reactive"))?;
    fs::create_dir_all(riff_dir.join("migrations"))?;
    fs::create_dir_all(riff_dir.join("parents"))?;

    // Write `riffdb.toml` inside `ws.app_dir` for project-scoped `riffdb migrate`.
    let client_body = fs::read_to_string(primary_client_toml)?;
    let project_toml = format!(
        "{client_body}\n[project]\nschema = \"riffdb.application.json\"\ngenerators = [\"go\", \"mcp\", \"python\", \"rust\", \"typescript\"]\n"
    );
    let project_toml_path = ws.app_dir.join("riffdb.toml");
    fs::write(&project_toml_path, project_toml)?;
    fs::set_permissions(&project_toml_path, fs::Permissions::from_mode(0o600))?;

    let migrations_json = if let Some((slug, mig_src)) = migration {
        let prev_version = version - 1;
        let prev_bundle_rel = format!("riffdb/parents/v{prev_version}.contract.bundle");
        fs::copy(
            ws.app_dir.join("generated/riffdb.contract.bundle"),
            ws.app_dir.join(&prev_bundle_rel),
        )?;
        let mig_rel = format!("riffdb/migrations/{slug}.riffm");
        fs::write(ws.app_dir.join(&mig_rel), mig_src)?;
        vec![serde_json::json!({
            "source": mig_rel,
            "parent_bundle": prev_bundle_rel,
        })]
    } else {
        Vec::new()
    };

    fs::write(riff_dir.join("contract.riff"), contract_src)?;
    fs::write(riff_dir.join("queries/get_account.riffq"), query_get_src)?;
    fs::write(riff_dir.join("queries/list_accounts.riffq"), QUERY_LIST_V1)?;
    fs::write(riff_dir.join("reactive/events.riffr"), REACTIVE_V1)?;

    let manifest = serde_json::json!({
        "schema": "riffdb.application-source/v6",
        "application": "zde-suite",
        "contract": {
            "source": "riffdb/contract.riff",
            "lineage": LINEAGE,
            "version": version
        },
        "generation": {
            "go": "generated/go/client.go",
            "rust": "generated/rust/client.rs",
            "typescript": "generated/typescript/client.ts",
            "python": "generated/python/client.py",
            "mcp": "generated/mcp/tools.json"
        },
        "migrations": migrations_json,
        "query_modules": [{
            "name": "zde_queries",
            "version": version,
            "queries": [
                { "name": "GetAccount", "source": "riffdb/queries/get_account.riffq" },
                { "name": "ListAccounts", "source": "riffdb/queries/list_accounts.riffq" }
            ]
        }],
        "reactive_modules": [{
            "name": "ZdeEvents",
            "version": 1,
            "source": "riffdb/reactive/events.riffr"
        }],
        "roles": [{
            "name": APP_ROLE,
            "environment": "development",
            "tenant_scope": "global",
            "queries": ["GetAccount", "ListAccounts"],
            "commands": ["OpenAccount", "CreditAccount"],
            "event_streams": ["AccountEvents"],
            "watch_queries": ["WatchAccounts"],
            "agent_subscriptions": [],
            "row_policies": []
        }],
        "seed_inputs": []
    });
    fs::write(
        ws.app_dir.join("riffdb.application.json"),
        serde_json::to_vec_pretty(&manifest)?,
    )?;

    support::require_cli_success(
        invoke_cli(
            [
                "--config".into(),
                primary_client_toml.as_os_str().to_os_string(),
                "application".into(),
                "lock".into(),
                "riffdb.application.json".into(),
                "--write".into(),
            ],
            Some(&ws.app_dir),
        )?,
        "application lock --write",
    )?;
    support::require_cli_success(
        invoke_cli(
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
    Ok(())
}

fn deploy_and_bind_role(
    ws: &TestWorkspace,
    primary: &NodePaths,
    cred_name: &str,
) -> TestResult<(DeployedApp, [u8; 32])> {
    support::require_cli_success(
        invoke_cli(
            [
                "--config".into(),
                primary.client_config_path.clone().into_os_string(),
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

    let role_cred_path = bind_role_on_node(ws, primary, cred_name)?;

    let role_client_toml = ws.root().join(format!("{cred_name}.toml"));
    write_node_client_toml(
        ws,
        &role_client_toml,
        primary.grpc_port,
        Some(&role_cred_path),
    )?;

    let lock_bytes = fs::read(ws.app_dir.join("riffdb.application.lock.json"))?;
    let manifest_bytes = fs::read(ws.app_dir.join("generated/riffdb.application.exact.json"))?;
    let tools_bytes = fs::read(ws.app_dir.join("generated/mcp/tools.json"))?;
    let catalog = ApplicationCatalog::from_exact_artifacts(
        &lock_bytes,
        &manifest_bytes,
        &tools_bytes,
        "default",
        APP_ROLE,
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
        .ok_or("missing query module_hash")?
        .to_owned();
    let query_module_hash = decode_hex_32(&query_module_hex)?;
    let reactive_module_hex = lock_json["reactive_modules"][0]["module_hash"]
        .as_str()
        .ok_or("missing reactive module_hash")?
        .to_owned();
    let reactive_module_hash = decode_hex_32(&reactive_module_hex)?;

    Ok((
        DeployedApp {
            role_credential_path: role_cred_path,
            role_client_config_path: role_client_toml,
            catalog,
            tools_json,
            contract_bundle_hex,
            contract_bundle_hash,
            query_module_hash,
        },
        reactive_module_hash,
    ))
}

fn bind_role_on_node(ws: &TestWorkspace, node: &NodePaths, cred_name: &str) -> TestResult<PathBuf> {
    let role_cred_path = ws.root().join(cred_name);
    let mut auds = [
        GRPC_AUDIENCE.to_owned(),
        format!("http://127.0.0.1:{}/mcp", node.mcp_port),
    ];
    auds.sort_unstable();
    support::require_cli_success(
        invoke_cli(
            [
                "--config".into(),
                node.client_config_path.clone().into_os_string(),
                "role".into(),
                "bind".into(),
                "riffdb.application.json".into(),
                "--role".into(),
                APP_ROLE.into(),
                "--principal".into(),
                "zde-app-worker".into(),
                "--actor-kind".into(),
                "agent".into(),
                "--lifetime-seconds".into(),
                "3600".into(),
                "--audience".into(),
                auds[0].clone().into(),
                "--audience".into(),
                auds[1].clone().into(),
                "--credential-output".into(),
                role_cred_path.clone().into_os_string(),
            ],
            Some(&ws.app_dir),
        )?,
        "role bind on node",
    )?;
    Ok(role_cred_path)
}

// req: REP-011, REP-005
async fn test_demote_authorization_and_crash_failover_incarnation_fork() -> TestResult<()> {
    let ws = TestWorkspace::new("zde2")?;
    let node_a = create_node_paths(&ws, "fa")?;
    let node_b = create_node_paths(&ws, "fb")?;
    write_primary_toml(&ws, &node_a)?;
    let mut proc_a = NodeProcess::spawn(&node_a.server_config_path, node_a.grpc_port)?;
    let (op_cred, repl_cred) = bootstrap_full_operator_and_replication_token(&ws, &node_a)?;
    let (db_uuid, db_bytes, inc) =
        read_server_database_id_and_incarnation(&ws, &node_a, &op_cred).await?;
    assert_eq!(inc, 1);

    stage_zde_application(
        &ws,
        &node_a.client_config_path,
        1,
        V1_CONTRACT,
        QUERY_GET_V1,
        None,
    )?;
    let (app_v1, _) = deploy_and_bind_role(&ws, &node_a, "fa-role.cred")?;

    let reg_gen = register_follower_cli(&node_a.client_config_path, &db_uuid, 1, 1, HOLD_NODE1)?;
    write_follower_toml(
        &ws,
        &node_b,
        node_a.grpc_port,
        &repl_cred,
        &db_uuid,
        1,
        1,
        HOLD_NODE1,
    )?;
    write_node_client_toml(
        &ws,
        &node_b.client_config_path,
        node_b.grpc_port,
        Some(&op_cred),
    )?;
    let mut proc_b = NodeProcess::spawn(&node_b.server_config_path, node_b.grpc_port)?;

    // Both phases must deny an application credential and leave the primary writable.
    let mut unpriv_admin =
        RiffDbClient::connect_verified_tls(&ws.tls_config_for_port(node_a.grpc_port)?).await?;
    let role_meta = load_call_meta(&app_v1.role_credential_path)?;
    let hold_bytes = riffdb_types::parse_hex16(HOLD_NODE1).map_err(|_| "hold hex")?;
    let prepare = v1::DemotePrimaryToFollowerRequest {
        request_id: uuid_v7(0x31),
        fence_operation_id: uuid_v7(0x71),
        target: Some(v1::ReplicationFollowerTarget {
            database_id: db_bytes.to_vec(),
            history_incarnation: 1,
            leadership_epoch: 1,
            hold_id: hold_bytes.to_vec(),
        }),
        registration_generation: reg_gen,
        ..Default::default()
    };
    let complete = v1::DemotePrimaryToFollowerRequest {
        request_id: uuid_v7(0x32),
        new_source_endpoint: format!("https://127.0.0.1:{}", node_b.grpc_port),
        new_source_server_name: "localhost".to_owned(),
        new_follower_hold_id: hold_bytes.to_vec(),
        new_leadership_epoch: 2,
        handoff_promotion_receipt: vec![1],
        ..prepare.clone()
    };
    for (phase, request) in [("prepare", prepare), ("complete", complete)] {
        let denied = unpriv_admin
            .demote_primary_to_follower(request, &role_meta)
            .await;
        assert!(
            matches!(denied, Err(riffdb_client_rust::ClientError::Public(ref error))
                if error.kind() == PublicErrorKind::AuthorizationDenied),
            "expected AuthorizationDenied on {phase} demotion, got {denied:?}"
        );
    }
    let mut application_client =
        StableApplicationClient::connect_verified_tls(&ws.tls_config_for_port(node_a.grpc_port)?)
            .await?;
    let write = execute_grpc_command(
        &mut application_client,
        &role_meta,
        ApplicationCommand::new(
            "OpenAccount".to_owned(),
            Some(1),
            BTreeMap::from([
                (
                    "req_key".to_owned(),
                    ApplicationValue::String("after-denied-demotion".to_owned()),
                ),
                ("org_id".to_owned(), app_uuid(1)),
                ("account_id".to_owned(), app_uuid(1)),
                ("balance".to_owned(), ApplicationValue::I64(10)),
                (
                    "label".to_owned(),
                    ApplicationValue::String("Account".to_owned()),
                ),
            ]),
            recover_by_req_key(),
        )?,
        1,
    )
    .await?;
    assert_eq!(write.outcome.as_deref(), Some("Opened"));

    // 2. Execute uncoordinated failover (`riffdb follower failover`, lossless_switchover = false)
    //    and prove REP-005 still forks `history_incarnation` to 2!
    let failover_json = require_cli_ok(
        invoke_cli(
            [
                "--config".into(),
                node_b.client_config_path.clone().into_os_string(),
                "--output".into(),
                "json".into(),
                "follower".into(),
                "failover".into(),
                "--primary-config".into(),
                node_a.client_config_path.clone().into_os_string(),
                "--database-id".into(),
                db_uuid.into(),
                "--history-incarnation".into(),
                "1".into(),
                "--leadership-epoch".into(),
                "1".into(),
                "--hold-id".into(),
                HOLD_NODE1.into(),
                "--registration-generation".into(),
                reg_gen.to_string().into(),
            ],
            None,
        )?,
        "follower failover",
    )?;
    assert_eq!(
        failover_json["result"]["history_incarnation"].as_str(),
        Some("2"),
        "uncoordinated failover must advance history_incarnation to 2 (REP-005): {failover_json}"
    );

    proc_b.shutdown()?;
    proc_a.shutdown()?;
    Ok(())
}

fn parse_frontier_seq(val: &Value) -> Option<u64> {
    match val["type"].as_str()? {
        "before_first" => Some(0),
        "applied_through" => val["sequence"].as_str()?.parse::<u64>().ok(),
        _ => None,
    }
}

async fn wait_for_follower_caught_up(
    label: &str,
    primary_client_toml: &Path,
    client_toml: &Path,
    expected_incarnation: &str,
) -> TestResult<()> {
    let pri_json = require_cli_ok(
        invoke_cli(
            [
                "--config".into(),
                primary_client_toml.as_os_str().to_os_string(),
                "--output".into(),
                "json".into(),
                "follower".into(),
                "status".into(),
            ],
            None,
        )?,
        &format!("primary status for {label}"),
    )?;
    let target_app = parse_frontier_seq(&pri_json["result"]["applied_frontier"]["application"])
        .ok_or("missing primary application frontier")?;
    let target_admin =
        parse_frontier_seq(&pri_json["result"]["applied_frontier"]["administration"])
            .ok_or("missing primary administration frontier")?;

    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let exit = invoke_cli(
            [
                "--config".into(),
                client_toml.as_os_str().to_os_string(),
                "--output".into(),
                "json".into(),
                "follower".into(),
                "status".into(),
            ],
            None,
        )?;
        let last_out = format!(
            "status={} stdout={} stderr={}",
            exit.status,
            String::from_utf8_lossy(&exit.stdout),
            String::from_utf8_lossy(&exit.stderr)
        );
        if exit.status.success()
            && let Ok(json) = serde_json::from_slice::<Value>(&exit.stdout)
            && matches!(
                json["result"]["status"].as_str(),
                Some("healthy" | "degraded")
            )
            && json["result"]["role"].as_str() == Some("follower")
            && json["result"]["history_incarnation"].as_str() == Some(expected_incarnation)
            && parse_frontier_seq(&json["result"]["applied_frontier"]["application"])
                .is_some_and(|seq| seq >= target_app)
            && parse_frontier_seq(&json["result"]["applied_frontier"]["administration"])
                .is_some_and(|seq| seq >= target_admin)
        {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "timed out at [{label}] waiting for follower {} to reach app>={target_app}/admin>={target_admin} (last: {last_out})",
                client_toml.display()
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

async fn wait_for_migration_complete(app_dir: &Path, op_id: &str) -> TestResult<()> {
    let deadline = Instant::now() + Duration::from_secs(25);
    loop {
        let exit = invoke_cli(
            [
                "--output".into(),
                "json".into(),
                "migrate".into(),
                "status".into(),
                "--operation-id".into(),
                op_id.into(),
            ],
            Some(app_dir),
        )?;
        if exit.status.success()
            && let Ok(json) = serde_json::from_slice::<Value>(&exit.stdout)
        {
            match json["result"]["phase"].as_str() {
                Some("succeeded" | "complete") => return Ok(()),
                Some("failed" | "failed_closed" | "aborted") => {
                    return Err(format!("online migration failed: {json}").into());
                }
                _ => {}
            }
        }
        if Instant::now() >= deadline {
            return Err("timed out waiting for online migration cutover".into());
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

fn simulate_older_compatible_writer_marker(db_path: &Path) -> TestResult<()> {
    let marker_path = durable_format_marker_path(db_path);
    let bytes = fs::read(&marker_path)?;
    let current = decode_durable_format_marker(&bytes)?;
    let downgraded = DurableFormatMarker::new(
        current.storage_epoch(),
        current.physical_layout_version(),
        DurableFormatReaderVersion::new(1).expect("nonzero reader version"),
        DurableFormatWriter::new(0),
    );
    fs::write(&marker_path, encode_durable_format_marker(downgraded))?;
    Ok(())
}

// req: DRV-019, REP-010, REP-011
async fn test_three_node_ha_rolling_upgrade_switchover_online_migration_and_persisted_roles()
-> TestResult<()> {
    let ws = TestWorkspace::new("zde3")?;
    let node0 = create_node_paths(&ws, "n0")?;
    let node1 = create_node_paths(&ws, "n1")?;
    let node2 = create_node_paths(&ws, "n2")?;

    write_primary_toml(&ws, &node0)?;
    let mut proc0 = NodeProcess::spawn(&node0.server_config_path, node0.grpc_port)?;

    let (op_cred, repl_cred) = bootstrap_full_operator_and_replication_token(&ws, &node0)?;
    let (db_uuid, _db_bytes, inc0) =
        read_server_database_id_and_incarnation(&ws, &node0, &op_cred).await?;
    assert_eq!(inc0, 1);

    // Deploy Contract v1 + Query/Reactive modules on node0.
    stage_zde_application(
        &ws,
        &node0.client_config_path,
        1,
        V1_CONTRACT,
        QUERY_GET_V1,
        None,
    )?;
    let (app_v1, reactive_v1_hash) = deploy_and_bind_role(&ws, &node0, "zde3-v1.cred")?;
    let v1_sdk_dir = ws.root().join("v1-sdk");
    sdk_workers::preserve_v1_sdk_artifacts(&ws.app_dir, &v1_sdk_dir)?;

    // Register & start followers node1 and node2.
    let reg_node1 = register_follower_cli(&node0.client_config_path, &db_uuid, 1, 1, HOLD_NODE1)?;
    let _reg_node2 = register_follower_cli(&node0.client_config_path, &db_uuid, 1, 1, HOLD_NODE2)?;

    write_follower_toml(
        &ws,
        &node1,
        node0.grpc_port,
        &repl_cred,
        &db_uuid,
        1,
        1,
        HOLD_NODE1,
    )?;
    write_follower_toml(
        &ws,
        &node2,
        node0.grpc_port,
        &repl_cred,
        &db_uuid,
        1,
        1,
        HOLD_NODE2,
    )?;
    write_node_client_toml(
        &ws,
        &node1.client_config_path,
        node1.grpc_port,
        Some(&op_cred),
    )?;
    write_node_client_toml(
        &ws,
        &node2.client_config_path,
        node2.grpc_port,
        Some(&op_cred),
    )?;

    let mut proc1 = NodeProcess::spawn(&node1.server_config_path, node1.grpc_port)?;
    let mut proc2 = NodeProcess::spawn(&node2.server_config_path, node2.grpc_port)?;
    wait_for_follower_caught_up(
        "initial-n1",
        &node0.client_config_path,
        &node1.client_config_path,
        "1",
    )
    .await?;
    wait_for_follower_caught_up(
        "initial-n2",
        &node0.client_config_path,
        &node2.client_config_path,
        "1",
    )
    .await?;

    require_cli_ok(
        invoke_cli(
            [
                "--config".into(),
                node0.client_config_path.clone().into_os_string(),
                "--output".into(),
                "json".into(),
                "application".into(),
                "deploy".into(),
                "riffdb.application.json".into(),
                "--provision-role".into(),
                APP_ROLE.into(),
                "--deployment-dir".into(),
                ws.root().join("attached-role-deployment").into_os_string(),
            ],
            Some(&ws.app_dir),
        )?,
        "application deploy --provision-role with attached followers",
    )?;

    let org_id = 100_u32;
    let role_meta = load_call_meta(&app_v1.role_credential_path)?;

    // Seed initial accounts via DriverHost (configured with HA `standby_endpoints` for live
    // Go, TypeScript, and Python SDK subprocesses) and Hosted MCP!
    let driver_toml = ws.root().join("zde-driver.toml");
    let driver_sock = ws.root().join("zde-driver.sock");
    let standby_endpoints_toml = serde_json::to_string(&[
        format!("https://127.0.0.1:{}", node1.grpc_port),
        format!("https://127.0.0.1:{}", node2.grpc_port),
    ])?;
    let driver_cfg = format!(
        concat!(
            "[driver]\nsocket = {:?}\n\n",
            "[application]\nlock_file = {:?}\nmanifest_file = {:?}\noperation_catalog_file = {:?}\ndatabase = \"default\"\nrole = {:?}\n\n",
            "[remote]\nendpoint = \"https://127.0.0.1:{}\"\nstandby_endpoints = {}\ntls_trust_root = {:?}\ntls_server_name = \"127.0.0.1\"\ncredential_file = {:?}\npool_connections = 4\nstreams_per_connection = 64\n"
        ),
        driver_sock,
        v1_sdk_dir.join("riffdb.application.lock.json"),
        v1_sdk_dir.join("generated/riffdb.application.exact.json"),
        v1_sdk_dir.join("generated/mcp/tools.json"),
        APP_ROLE,
        node0.grpc_port,
        standby_endpoints_toml,
        ws.ca_cert_path,
        app_v1.role_credential_path,
    );
    fs::write(&driver_toml, driver_cfg)?;
    fs::set_permissions(&driver_toml, fs::Permissions::from_mode(0o600))?;
    let mut driver_host = RunningDriverHost::spawn(&driver_toml, driver_sock.clone()).await?;
    let mut driver_conn = driver_host.connect(APP_ROLE).await?;

    let org_uuid_str = support::uuid_str(org_id);
    for idx in 1_u32..=6 {
        let req = app_v1.driver_command_request(
            "OpenAccount",
            BTreeMap::from([
                (
                    "req_key".to_owned(),
                    DriverValue::String(format!("seed-open-{idx}")),
                ),
                ("org_id".to_owned(), DriverValue::Uuid(org_uuid_str.clone())),
                (
                    "account_id".to_owned(),
                    DriverValue::Uuid(support::uuid_str(idx)),
                ),
                (
                    "balance".to_owned(),
                    DriverValue::I64((i64::from(idx) * 100).to_string()),
                ),
                (
                    "label".to_owned(),
                    DriverValue::String(format!("Acct-{idx:02}")),
                ),
            ]),
            3,
        )?;
        let (resp, _) = driver_conn
            .invoke(LINEAGE, 1, Some(&app_v1.contract_bundle_hex), req, true)
            .await
            .map_err(|e| format!("driver open account failed: {:?}", e.kind))?;
        assert!(matches!(resp, DriverResponse::Result { .. }));
    }
    drop(driver_conn);

    // Exercise Hosted MCP tool call on node0!
    let mcp_node0 = McpSession::connect(
        std::net::SocketAddr::from(([127, 0, 0, 1], node0.mcp_port)),
        &app_v1.role_credential_path,
    )?;
    let credit_mcp_name = app_v1.mcp_tool_name("CreditAccount")?;
    let mcp_res = mcp_node0.call_tool(
        &credit_mcp_name,
        serde_json::json!({
            "req_key": "mcp-credit-1",
            "org_id": org_uuid_str,
            "account_id": support::uuid_str(1),
            "delta": 25
        }),
    )?;
    assert_eq!(mcp_res["result"]["isError"], Value::Bool(false));

    // Register & consume initial events on durable event consumer (pinned to incarnation 1)
    // AND capture a paginated query continuation cursor BEFORE migration & switchover!
    let mut grpc_node0 =
        StableApplicationClient::connect_verified_tls(&ws.tls_config_for_port(node0.grpc_port)?)
            .await?;
    let consumer_op = ApplicationReactiveOperation::new(
        reactive_v1_hash,
        "AccountEvents",
        BTreeMap::from([("org_id".to_owned(), app_uuid(org_id))]),
    )?;
    let consumer = ApplicationEventConsumer::new(consumer_op, "zde_ha_worker")?;
    let initial_batch = grpc_node0
        .consume_event_stream(
            &consumer,
            EventConsumerOptions {
                batch_limit: 4,
                in_flight_limit: 4,
                lease_seconds: 60,
                maximum_wait_nanos: 0,
            },
            &role_meta,
        )
        .await?;
    assert_eq!(initial_batch.events.len(), 4);
    for delivery in &initial_batch.events {
        grpc_node0
            .acknowledge_event(&consumer, delivery, &role_meta)
            .await?;
    }

    let watch_op = ApplicationReactiveOperation::new(
        reactive_v1_hash,
        "WatchAccounts",
        BTreeMap::from([("org_id".to_owned(), app_uuid(org_id))]),
    )?;
    let mut watch_stream_0 = grpc_node0
        .watch_named_query(&watch_op, None, &role_meta)
        .await?;
    let first_watch = tokio::time::timeout(Duration::from_secs(10), watch_stream_0.message())
        .await??
        .ok_or("watch stream closed before snapshot")?;
    let saved_watch_cursor = match first_watch {
        ApplicationLiveQueryUpdate::Snapshot {
            cursor,
            history_incarnation,
            result,
            ..
        } => {
            assert_eq!(history_incarnation, 1);
            assert_eq!(result.fields["accounts"].records.len(), 6);
            cursor
        }
        other => return Err(format!("expected watch Snapshot on node0, got {other:?}").into()),
    };
    drop(watch_stream_0);

    // Spawn continuous foreground writer + causal-reader workload across ALL FOUR SDKs:
    // - Rust (`StableApplicationClient` with `.with_standby_clients([node1, node2])` on Account 2)
    // - Go subprocess (`generated.Connect` via `DriverRuntime` on Account 3)
    // - TypeScript subprocess (`node` + `ZdeSuiteClient` via `DriverRuntime` on Account 4)
    // - Python subprocess (`python3` + `ZdeSuiteClient` via `DriverRuntime` on Account 5)
    let mut polyglot_workers = sdk_workers::PolyglotSdkWorkers::spawn(
        ws.root(),
        &v1_sdk_dir,
        &driver_sock,
        &org_uuid_str,
    )?;

    let stop_load = Arc::new(AtomicBool::new(false));
    let failed_requests = Arc::new(AtomicUsize::new(0));
    let completed_requests = Arc::new(AtomicUsize::new(0));

    let load_task = {
        let tls0 = ws.tls_config_for_port(node0.grpc_port)?;
        let tls1 = ws.tls_config_for_port(node1.grpc_port)?;
        let tls2 = ws.tls_config_for_port(node2.grpc_port)?;
        let v1_bundle_hash = app_v1.contract_bundle_hash;
        let v1_module_hash = app_v1.query_module_hash;
        let meta = role_meta.clone();
        let stop = Arc::clone(&stop_load);
        let failures = Arc::clone(&failed_requests);
        let completed = Arc::clone(&completed_requests);
        tokio::spawn(async move {
            let primary = StableApplicationClient::connect_verified_tls(&tls0)
                .await
                .expect("rust primary client");
            let standby1 = StableApplicationClient::connect_verified_tls(&tls1)
                .await
                .expect("rust standby1 client");
            let standby2 = StableApplicationClient::connect_verified_tls(&tls2)
                .await
                .expect("rust standby2 client");
            let mut client = primary
                .with_standby_clients(vec![standby1, standby2])
                .expect("attach rust standby clients");
            client
                .verify_active_contract("default", LINEAGE, 1, v1_bundle_hash, &meta)
                .await
                .expect("verify active v1 contract");

            let mut seq = 1_i64;
            while !stop.load(Ordering::Acquire) {
                let req_key = format!("bg-rust-credit-{seq}");
                let expected = 200 + seq;
                let cmd = ApplicationCommand::new(
                    "CreditAccount".to_owned(),
                    Some(1),
                    BTreeMap::from([
                        ("req_key".to_owned(), ApplicationValue::String(req_key)),
                        ("org_id".to_owned(), app_uuid(org_id)),
                        ("account_id".to_owned(), app_uuid(2)),
                        ("delta".to_owned(), ApplicationValue::I64(1)),
                    ]),
                    recover_by_req_key(),
                )
                .expect("cmd");

                match execute_grpc_command(&mut client, &meta, cmd, 3).await {
                    Ok(res) if res.outcome.as_deref() == Some("Credited") => {
                        let commit_seq = res.commit_sequence.expect("commit_sequence");
                        let qry_opts = QueryOptions::new()
                            .with_maximum_attempts(AttemptBudget::new(3).expect("budget"))
                            .read_after_commit(commit_seq);
                        let get_q = NamedQuery::new(
                            ApplicationContract::Exact {
                                lineage: LINEAGE.to_owned(),
                                version: 1,
                                bundle_hash: Some(v1_bundle_hash),
                            },
                            "GetAccount".to_owned(),
                            Some(v1_module_hash),
                            BTreeMap::from([
                                ("org_id".to_owned(), app_uuid(org_id)),
                                ("account_id".to_owned(), app_uuid(2)),
                            ]),
                            None,
                        )
                        .expect("rust GetAccount query")
                        .with_options(qry_opts)
                        .expect("rust query options");
                        match execute_grpc_query(&mut client, &meta, get_q).await {
                            Ok(qres)
                                if qres.outcome == "Found"
                                    && qres.fields["account"].records[0].fields["balance"]
                                        == ApplicationValue::I64(expected) =>
                            {
                                completed.fetch_add(1, Ordering::Relaxed);
                            }
                            other => {
                                eprintln!("rust SDK GetAccount failed at seq={seq}: {other:?}");
                                failures.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    }
                    other => {
                        eprintln!("rust SDK CreditAccount failed at seq={seq}: {other:?}");
                        failures.fetch_add(1, Ordering::Relaxed);
                    }
                }
                seq += 1;
                tokio::time::sleep(Duration::from_millis(750)).await;
            }
        })
    };

    // Wait for initial foreground traffic across Rust + Go + TypeScript + Python to flow.
    polyglot_workers
        .wait_until_ready(Duration::from_secs(30))
        .await?;
    while completed_requests.load(Ordering::Relaxed) < 2 {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(failed_requests.load(Ordering::Relaxed), 0);

    // Step A: Stage & apply online Gate A/B migration (`v1 -> v2`) while all 4 SDKs run!
    stage_zde_application(
        &ws,
        &node0.client_config_path,
        2,
        V2_CONTRACT,
        QUERY_GET_V2,
        Some(("v1-to-v2", V1_TO_V2_MIGRATION)),
    )?;
    let up_json = require_cli_ok(
        invoke_cli(
            [
                "--output".into(),
                "json".into(),
                "migrate".into(),
                "up".into(),
            ],
            Some(&ws.app_dir),
        )?,
        "online migrate up v1->v2",
    )?;
    let mig_op_id = up_json["result"]["migration_operation_id"]
        .as_str()
        .ok_or("missing migration_operation_id")?;
    wait_for_migration_complete(&ws.app_dir, mig_op_id).await?;

    // Deploy v2 query/reactive modules and verify BOTH v1 (4 live SDKs) and v2 execute concurrently!
    let (app_v2, _) = deploy_and_bind_role(&ws, &node0, "zde3-v2.cred")?;
    let v2_meta = load_call_meta(&app_v2.role_credential_path)?;
    // Snapshot each SDK account's post-cutover v2 `tier_code`: under ADR-0372
    // (F-151 / D-15), shimmed v1 `CreditAccount` mutations after cutover
    // preserve existing v2 fields rather than re-evaluating `.riffm` `set`
    // expressions on mutate.
    let mut cutover_tier_codes = BTreeMap::new();
    for acct_id in [2_u32, 3, 4, 5] {
        let get_sdk_acct = NamedQuery::new(
            ApplicationContract::Exact {
                lineage: LINEAGE.to_owned(),
                version: 2,
                bundle_hash: Some(app_v2.contract_bundle_hash),
            },
            "GetAccount".to_owned(),
            Some(app_v2.query_module_hash),
            BTreeMap::from([
                ("org_id".to_owned(), app_uuid(org_id)),
                ("account_id".to_owned(), app_uuid(acct_id)),
            ]),
            None,
        )?;
        let got_sdk = execute_grpc_query(&mut grpc_node0, &v2_meta, get_sdk_acct).await?;
        assert_eq!(got_sdk.outcome, "Found");
        let rec = &got_sdk.fields["account"].records[0].fields;
        let ApplicationValue::I64(tier_code) = rec["tier_code"] else {
            return Err(format!("expected i64 tier_code for account {acct_id}").into());
        };
        let initial_balance = i64::from(acct_id) * 100;
        assert!(
            tier_code >= initial_balance + 10,
            "account {acct_id} cutover tier_code {tier_code} below initial+10"
        );
        cutover_tier_codes.insert(acct_id, tier_code);
    }
    let v2_open = execute_grpc_command(
        &mut grpc_node0,
        &v2_meta,
        ApplicationCommand::new(
            "OpenAccount".to_owned(),
            Some(2),
            BTreeMap::from([
                (
                    "req_key".to_owned(),
                    ApplicationValue::String("v2-concurrent-open".to_owned()),
                ),
                ("org_id".to_owned(), app_uuid(org_id)),
                ("account_id".to_owned(), app_uuid(7)),
                ("balance".to_owned(), ApplicationValue::I64(700)),
                (
                    "label".to_owned(),
                    ApplicationValue::String("Acct-07".to_owned()),
                ),
            ]),
            recover_by_req_key(),
        )?,
        3,
    )
    .await?;
    assert_eq!(v2_open.outcome.as_deref(), Some("Opened"));
    polyglot_workers.assert_all_running("post-online-migration")?;
    assert_eq!(
        failed_requests.load(Ordering::Relaxed),
        0,
        "online migration must cause zero failed foreground requests"
    );

    tokio::try_join!(
        wait_for_follower_caught_up(
            "post-migrate-n1",
            &node0.client_config_path,
            &node1.client_config_path,
            "1",
        ),
        wait_for_follower_caught_up(
            "post-migrate-n2",
            &node0.client_config_path,
            &node2.client_config_path,
            "1",
        ),
    )?;

    // Step B: Rolling follower binary upgrade (`OnlineCompatibleAdvance`) on node1, then node2!
    proc1.shutdown()?;
    simulate_older_compatible_writer_marker(&node1.database_path)?;
    let upgrade_start_1 = Instant::now();
    proc1 = NodeProcess::spawn(&node1.server_config_path, node1.grpc_port)?;
    assert!(
        upgrade_start_1.elapsed() < Duration::from_secs(10),
        "follower OnlineCompatibleAdvance restart exceeded bound"
    );
    let marker1 =
        decode_durable_format_marker(&fs::read(durable_format_marker_path(&node1.database_path))?)?;
    assert_eq!(
        marker1.active_writer_version(),
        riffdb_storage_api::current_durable_format_manifest().writer(),
        "follower must advance active_writer_version in place on OnlineCompatibleAdvance"
    );
    wait_for_follower_caught_up(
        "post-upgrade-n1",
        &node0.client_config_path,
        &node1.client_config_path,
        "1",
    )
    .await?;

    proc2.shutdown()?;
    simulate_older_compatible_writer_marker(&node2.database_path)?;
    proc2 = NodeProcess::spawn(&node2.server_config_path, node2.grpc_port)?;
    wait_for_follower_caught_up(
        "post-upgrade-n2",
        &node0.client_config_path,
        &node2.client_config_path,
        "1",
    )
    .await?;
    polyglot_workers.assert_all_running("post-rolling-follower-upgrade")?;
    assert_eq!(failed_requests.load(Ordering::Relaxed), 0);

    drop(grpc_node0);

    // Step C: Execute coordinated lossless `riffdb follower switchover --primary <node0> --target <node1>`
    // while `driver_host` AND all 4 live SDK workers (Go, TS, Python, Rust) actively execute!
    let switchover_json = require_cli_ok(
        invoke_cli(
            [
                "--config".into(),
                node1.client_config_path.clone().into_os_string(),
                "--output".into(),
                "json".into(),
                "follower".into(),
                "switchover".into(),
                "--primary".into(),
                format!("https://127.0.0.1:{}", node0.grpc_port).into(),
                "--primary-credential-file".into(),
                op_cred.clone().into_os_string(),
                "--target".into(),
                format!("https://127.0.0.1:{}", node1.grpc_port).into(),
                "--target-credential-file".into(),
                op_cred.clone().into_os_string(),
                "--database-id".into(),
                db_uuid.clone().into(),
                "--history-incarnation".into(),
                "1".into(),
                "--leadership-epoch".into(),
                "1".into(),
                "--hold-id".into(),
                HOLD_NODE1.into(),
                "--registration-generation".into(),
                reg_node1.to_string().into(),
                "--reattach-hold-id".into(),
                HOLD_NODE0_REATTACH.into(),
                "--reattach-trust-root-path".into(),
                ws.ca_cert_path.to_str().ok_or("utf8")?.into(),
                "--reattach-credential-path".into(),
                repl_cred.to_str().ok_or("utf8")?.into(),
            ],
            None,
        )?,
        "follower switchover node0 -> node1",
    )?;

    assert_eq!(
        switchover_json["result"]["status"].as_str(),
        Some("switched_over")
    );
    assert_eq!(
        switchover_json["result"]["history_incarnation"].as_str(),
        Some("1"),
        "lossless switchover MUST preserve history_incarnation == 1: {switchover_json}"
    );
    assert_eq!(
        switchover_json["result"]["new_leadership_epoch"].as_str(),
        Some("2")
    );
    assert_eq!(
        switchover_json["result"]["application_rpo"].as_str(),
        Some("0")
    );
    assert_eq!(
        switchover_json["result"]["former_primary_attached"],
        Value::Bool(true)
    );

    // Let ALL FOUR SDKs (Rust, Go, TypeScript, Python) continue executing writes + causal reads
    // on newly promoted `node1` via automatic standby failover, and verify ZERO failed requests!
    let post_switch_rust_base = completed_requests.load(Ordering::Relaxed);
    let post_switch_polyglot_base = polyglot_workers.read_progress();
    polyglot_workers
        .wait_for_progress_advance(post_switch_polyglot_base, 2, Duration::from_secs(25))
        .await?;
    while completed_requests.load(Ordering::Relaxed) < post_switch_rust_base + 2 {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    stop_load.store(true, Ordering::Release);
    load_task.await?;
    let polyglot_summary = polyglot_workers
        .stop_and_verify(Duration::from_secs(15))
        .await?;
    driver_host.shutdown().await?;
    assert_eq!(
        failed_requests.load(Ordering::Relaxed),
        0,
        "expected ZERO failed Rust SDK requests across online migration + rolling upgrade + lossless switchover"
    );
    let rust_completed = i64::try_from(completed_requests.load(Ordering::Relaxed))?;

    // Verify pre-switchover live-query cursor (`WatchNamedQuery`) AND durable event consumer
    // remain valid on promoted node1 (`history_incarnation == 1`), plus concurrent v1 & v2 reads!
    let mut grpc_node1 =
        StableApplicationClient::connect_verified_tls(&ws.tls_config_for_port(node1.grpc_port)?)
            .await?;
    for (acct_id, expected_balance, sdk_label) in [
        (2_u32, 200 + rust_completed, "Rust"),
        (3_u32, 300 + polyglot_summary.go_completed, "Go"),
        (4_u32, 400 + polyglot_summary.ts_completed, "TypeScript"),
        (5_u32, 500 + polyglot_summary.py_completed, "Python"),
    ] {
        let get_sdk_acct = NamedQuery::new(
            ApplicationContract::Exact {
                lineage: LINEAGE.to_owned(),
                version: 2,
                bundle_hash: Some(app_v2.contract_bundle_hash),
            },
            "GetAccount".to_owned(),
            Some(app_v2.query_module_hash),
            BTreeMap::from([
                ("org_id".to_owned(), app_uuid(org_id)),
                ("account_id".to_owned(), app_uuid(acct_id)),
            ]),
            None,
        )?;
        let got_sdk = execute_grpc_query(&mut grpc_node1, &v2_meta, get_sdk_acct).await?;
        assert_eq!(got_sdk.outcome, "Found");
        let rec = &got_sdk.fields["account"].records[0].fields;
        assert_eq!(
            rec["balance"],
            ApplicationValue::I64(expected_balance),
            "{sdk_label} SDK account {acct_id} balance mismatch on promoted node1"
        );
        assert_eq!(
            rec["tier_code"],
            ApplicationValue::I64(cutover_tier_codes[&acct_id]),
            "{sdk_label} SDK account {acct_id} v2 migrated tier_code must be preserved across post-cutover shimmed v1 mutations (ADR-0372 F-151)"
        );
    }

    let mut watch_stream_1 = grpc_node1
        .watch_named_query(&watch_op, Some(saved_watch_cursor), &role_meta)
        .await?;
    let resumed_watch = tokio::time::timeout(Duration::from_secs(10), watch_stream_1.message())
        .await??
        .ok_or("resumed watch stream closed on promoted node1")?;
    match resumed_watch {
        ApplicationLiveQueryUpdate::Reset {
            history_incarnation,
            result,
            ..
        }
        | ApplicationLiveQueryUpdate::Snapshot {
            history_incarnation,
            result,
            ..
        } => {
            assert_eq!(
                history_incarnation, 1,
                "resumed live-query cursor on promoted node1 must observe history_incarnation == 1"
            );
            assert!(
                result.fields["accounts"].records.len() >= 7,
                "resumed live-query on promoted node1 must observe pre- and post-migration accounts"
            );
        }
        other => {
            return Err(format!(
                "unexpected resumed live-query update on promoted node1: {other:?}"
            )
            .into());
        }
    }
    drop(watch_stream_1);

    let get_v2 = NamedQuery::new(
        ApplicationContract::Exact {
            lineage: LINEAGE.to_owned(),
            version: 2,
            bundle_hash: Some(app_v2.contract_bundle_hash),
        },
        "GetAccount".to_owned(),
        Some(app_v2.query_module_hash),
        BTreeMap::from([
            ("org_id".to_owned(), app_uuid(org_id)),
            ("account_id".to_owned(), app_uuid(7)),
        ]),
        None,
    )?;
    let got_v2 = execute_grpc_query(&mut grpc_node1, &v2_meta, get_v2).await?;
    assert_eq!(got_v2.outcome, "Found");

    let post_switch_events = grpc_node1
        .consume_event_stream(
            &consumer,
            EventConsumerOptions {
                batch_limit: 8,
                in_flight_limit: 8,
                maximum_wait_nanos: 0,
                lease_seconds: 60,
            },
            &role_meta,
        )
        .await?;
    assert!(
        !post_switch_events.events.is_empty(),
        "durable event consumer must continue seamlessly on promoted node1 without incarnation reset"
    );

    // Verify Hosted MCP works on promoted node1 AND former primary node0 catches up via delta replication (no disk wipe)!
    let node1_mcp_cred = bind_role_on_node(&ws, &node1, "zde3-node1-mcp.cred")?;
    let mcp_node1 = McpSession::connect(
        std::net::SocketAddr::from(([127, 0, 0, 1], node1.mcp_port)),
        &node1_mcp_cred,
    )?;
    let mcp_open_8 = mcp_node1.call_tool(
        &app_v2.mcp_tool_name("OpenAccount")?,
        serde_json::json!({
            "req_key": "mcp-post-switch-open-8",
            "org_id": org_uuid_str,
            "account_id": support::uuid_str(8),
            "balance": 800,
            "label": "Acct-08"
        }),
    )?;
    assert_eq!(mcp_open_8["result"]["isError"], Value::Bool(false));

    // Before repointing `node2` (so `node2` is deterministically lagging at pre-switchover `epoch 1`),
    // verify that a client initially connected to lagging follower `node2` with standby `node1`
    // fails over seamlessly on a causal `read_after_commit` query (`FreshnessUnsatisfied` -> `node1`)!
    let get_acct8_on_n1 = NamedQuery::new(
        ApplicationContract::Exact {
            lineage: LINEAGE.to_owned(),
            version: 2,
            bundle_hash: Some(app_v2.contract_bundle_hash),
        },
        "GetAccount".to_owned(),
        Some(app_v2.query_module_hash),
        BTreeMap::from([
            ("org_id".to_owned(), app_uuid(org_id)),
            ("account_id".to_owned(), app_uuid(8)),
        ]),
        None,
    )?;
    let acct8_head = execute_grpc_query(&mut grpc_node1, &v2_meta, get_acct8_on_n1.clone())
        .await?
        .application_head;
    let lagging_client =
        StableApplicationClient::connect_verified_tls(&ws.tls_config_for_port(node2.grpc_port)?)
            .await?;
    let standby_promoted =
        StableApplicationClient::connect_verified_tls(&ws.tls_config_for_port(node1.grpc_port)?)
            .await?;
    let mut causal_failover_client = lagging_client.with_standby_clients(vec![standby_promoted])?;
    causal_failover_client
        .verify_active_contract("default", LINEAGE, 2, app_v2.contract_bundle_hash, &v2_meta)
        .await?;
    let causal_get_acct8 = get_acct8_on_n1.with_options(
        QueryOptions::new()
            .with_maximum_attempts(AttemptBudget::new(2).ok_or("attempt budget")?)
            .read_after_commit(acct8_head),
    )?;
    let causal_got_8 =
        execute_grpc_query(&mut causal_failover_client, &v2_meta, causal_get_acct8).await?;
    assert_eq!(
        causal_got_8.outcome, "Found",
        "causal read_after_commit query on lagging follower must fail over cleanly to promoted standby primary"
    );

    wait_for_follower_caught_up(
        "post-switchover-n0",
        &node1.client_config_path,
        &node0.client_config_path,
        "1",
    )
    .await?;

    // Repoint sibling follower `node2` (still at epoch 1) onto promoted `node1` (epoch 2)
    // WITHOUT wiping `node2.database_path` or re-bootstrapping (`REP-011`)!
    proc2.shutdown()?;
    let node2_inode_before = {
        use std::os::unix::fs::MetadataExt as _;
        fs::metadata(&node2.database_path)?.ino()
    };
    let _reg_node2_e2 =
        register_follower_cli(&node1.client_config_path, &db_uuid, 1, 2, HOLD_NODE2)?;
    write_follower_toml(
        &ws,
        &node2,
        node1.grpc_port,
        &repl_cred,
        &db_uuid,
        1,
        2,
        HOLD_NODE2,
    )?;
    proc2 = NodeProcess::spawn(&node2.server_config_path, node2.grpc_port)?;
    wait_for_follower_caught_up(
        "post-switchover-sibling-n2",
        &node1.client_config_path,
        &node2.client_config_path,
        "1",
    )
    .await?;
    let node2_inode_after = {
        use std::os::unix::fs::MetadataExt as _;
        fs::metadata(&node2.database_path)?.ino()
    };
    assert_eq!(
        node2_inode_after, node2_inode_before,
        "repointed sibling follower node2 must advance across lossless switchover anchor via delta catch-up without replacing its database file"
    );
    let mut grpc_node2 =
        StableApplicationClient::connect_verified_tls(&ws.tls_config_for_port(node2.grpc_port)?)
            .await?;
    let get_acct8_on_n2 = NamedQuery::new(
        ApplicationContract::Exact {
            lineage: LINEAGE.to_owned(),
            version: 2,
            bundle_hash: Some(app_v2.contract_bundle_hash),
        },
        "GetAccount".to_owned(),
        Some(app_v2.query_module_hash),
        BTreeMap::from([
            ("org_id".to_owned(), app_uuid(org_id)),
            ("account_id".to_owned(), app_uuid(8)),
        ]),
        None,
    )?;
    let got_acct8_n2 = execute_grpc_query(&mut grpc_node2, &v2_meta, get_acct8_on_n2).await?;
    assert_eq!(
        got_acct8_n2.outcome, "Found",
        "repointed sibling follower node2 must serve post-switchover account 8 committed on promoted node1"
    );
    drop(grpc_node2);

    // Upgrade former primary node0 (`OnlineCompatibleAdvance`) AND restart BOTH node1 and node0
    // with UNCHANGED static `ConfigMap` TOML files (`node1` static TOML still says `mode = "follower"`,
    // `node0` static TOML still says primary), proving `<data_dir>/replication-role-state-v1.json`
    // owns runtime roles across container restarts (`REP-011`)!
    proc0.shutdown()?;
    simulate_older_compatible_writer_marker(&node0.database_path)?;
    proc1.shutdown()?;

    proc1 = NodeProcess::spawn(&node1.server_config_path, node1.grpc_port)?;
    proc0 = NodeProcess::spawn(&node0.server_config_path, node0.grpc_port)?;

    let status1 = require_cli_ok(
        invoke_cli(
            [
                "--config".into(),
                node1.client_config_path.clone().into_os_string(),
                "--output".into(),
                "json".into(),
                "follower".into(),
                "status".into(),
            ],
            None,
        )?,
        "restarted node1 status",
    )?;
    assert_eq!(
        status1["result"]["role"].as_str(),
        Some("primary"),
        "restarted promoted pod must boot as primary despite static mode=\"follower\" in TOML"
    );

    wait_for_follower_caught_up(
        "post-restart-n0",
        &node1.client_config_path,
        &node0.client_config_path,
        "1",
    )
    .await?;

    // Verify CRC32C tamper detection on `<data_dir>/replication-role-state-v1.json` fails closed!
    proc0.shutdown()?;
    let role_file = node0.data_dir.join("replication-role-state-v1.json");
    let mut role_json = fs::read_to_string(&role_file)?;
    role_json = role_json.replace("\"leadership_epoch\": 2", "\"leadership_epoch\": 9");
    fs::write(&role_file, role_json)?;

    let mut tampered = NodeProcess::spawn_raw(&node0.server_config_path)?;
    let tampered_exit = tampered.wait_for_exit(Duration::from_secs(15))?;
    assert!(
        !tampered_exit.status.success(),
        "corrupted replication-role-state-v1.json must fail closed on startup"
    );

    proc2.shutdown()?;
    proc1.shutdown()?;
    Ok(())
}

// ============================================================================
// Campaign 4: Switchover SIGKILL Crash Recovery & Phase 1-4 Idempotent Retry
// ============================================================================

// req: REP-011, REC-001
async fn test_switchover_crash_recovery_and_idempotent_retry_across_all_phases() -> TestResult<()> {
    let ws = TestWorkspace::new("riffdb-zde-c4-")?;
    let node0 = create_node_paths(&ws, "c4-node0")?;
    let node1 = create_node_paths(&ws, "c4-node1")?;

    write_primary_toml(&ws, &node0)?;
    write_node_client_toml(&ws, &node0.client_config_path, node0.grpc_port, None)?;

    let mut proc0 = NodeProcess::spawn(&node0.server_config_path, node0.grpc_port)?;
    let (op_cred, repl_cred) = bootstrap_full_operator_and_replication_token(&ws, &node0)?;
    write_node_client_toml(
        &ws,
        &node0.client_config_path,
        node0.grpc_port,
        Some(&op_cred),
    )?;
    write_node_client_toml(
        &ws,
        &node1.client_config_path,
        node1.grpc_port,
        Some(&op_cred),
    )?;

    stage_zde_application(
        &ws,
        &node0.client_config_path,
        1,
        V1_CONTRACT,
        QUERY_GET_V1,
        None,
    )?;
    let (app_v1, _) = deploy_and_bind_role(&ws, &node0, "zde4-v1.cred")?;
    let role_meta = load_call_meta(&app_v1.role_credential_path)?;

    let mut grpc0 =
        StableApplicationClient::connect_verified_tls(&ws.tls_config_for_port(node0.grpc_port)?)
            .await?;
    let org_id = 40_u32;
    for acct in 1..=5_u32 {
        let res = execute_grpc_command(
            &mut grpc0,
            &role_meta,
            ApplicationCommand::new(
                "OpenAccount".to_owned(),
                Some(1),
                BTreeMap::from([
                    (
                        "req_key".to_owned(),
                        ApplicationValue::String(format!("c4-open-{acct}")),
                    ),
                    ("org_id".to_owned(), app_uuid(org_id)),
                    ("account_id".to_owned(), app_uuid(acct)),
                    (
                        "balance".to_owned(),
                        ApplicationValue::I64(i64::from(acct) * 100),
                    ),
                    (
                        "label".to_owned(),
                        ApplicationValue::String(format!("Acct-{acct:02}")),
                    ),
                ]),
                recover_by_req_key(),
            )?,
            3,
        )
        .await?;
        assert_eq!(res.outcome.as_deref(), Some("Opened"));
    }
    drop(grpc0);

    let db_id = riffdb_storage_redb::read_live_journal_database_id(&node0.database_path)?;
    let db_uuid = db_id.to_string();
    let db_bytes = db_id.into_bytes().to_vec();
    let reg_node1 = register_follower_cli(&node0.client_config_path, &db_uuid, 1, 1, HOLD_NODE1)?;
    write_follower_toml(
        &ws,
        &node1,
        node0.grpc_port,
        &repl_cred,
        &db_uuid,
        1,
        1,
        HOLD_NODE1,
    )?;
    let mut proc1 = NodeProcess::spawn(&node1.server_config_path, node1.grpc_port)?;
    wait_for_follower_caught_up(
        "c4-init-n1",
        &node0.client_config_path,
        &node1.client_config_path,
        "1",
    )
    .await?;

    let fence_op_uuid = riffdb_client_rust::generate_request_id()?;
    let promote_op_uuid = riffdb_client_rust::generate_request_id()?;
    let fence_op_str = format_uuid_v7_test(fence_op_uuid.as_bytes());
    let promote_op_str = format_uuid_v7_test(promote_op_uuid.as_bytes());

    // ------------------------------------------------------------------------
    // Stage 1: Execute Phase 1 (`PrepareHandoff`) on `node0`, then SIGKILL `node0`!
    // ------------------------------------------------------------------------
    let op_meta = load_call_meta(&op_cred)?;
    let mut raw_client0 = riffdb_client_rust::RiffDbClient::connect_verified_tls(
        &ws.tls_config_for_port(node0.grpc_port)?,
    )
    .await?;
    let target_proto = riffdb_client_rust::v1::ReplicationFollowerTarget {
        database_id: db_bytes.clone(),
        history_incarnation: 1,
        leadership_epoch: 1,
        hold_id: hex_decode_16(HOLD_NODE1).to_vec(),
    };
    let node1_before = require_cli_ok(
        invoke_cli(
            [
                "--config".into(),
                node1.client_config_path.as_os_str().to_os_string(),
                "--output".into(),
                "json".into(),
                "follower".into(),
                "status".into(),
            ],
            None,
        )?,
        "node1 status before phase1 fence",
    )?;
    let node1_admin_before =
        parse_frontier_seq(&node1_before["result"]["applied_frontier"]["administration"])
            .ok_or("missing node1 administration frontier before phase1 fence")?;

    let phase1_resp = raw_client0
        .demote_primary_to_follower(
            riffdb_client_rust::v1::DemotePrimaryToFollowerRequest {
                request_id: riffdb_client_rust::generate_request_id()?
                    .into_bytes()
                    .to_vec(),
                fence_operation_id: fence_op_uuid.into_bytes().to_vec(),
                target: Some(target_proto.clone()),
                registration_generation: reg_node1,
                new_source_endpoint: String::new(),
                new_source_server_name: String::new(),
                new_follower_hold_id: Vec::new(),
                new_leadership_epoch: 0,
                handoff_promotion_receipt: Vec::new(),
                new_source_trust_root_path: String::new(),
                new_source_credential_path: String::new(),
            },
            &op_meta,
        )
        .await?;
    assert!(matches!(
        phase1_resp.result,
        Some(riffdb_client_rust::v1::demote_primary_to_follower_response::Result::Receipt(_))
    ));
    drop(raw_client0);

    // Wait for `node1` to apply the replicated `PrimaryFence` frame before SIGKILLing `node0`.
    let fence_deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let exit = invoke_cli(
            [
                "--config".into(),
                node1.client_config_path.as_os_str().to_os_string(),
                "--output".into(),
                "json".into(),
                "follower".into(),
                "status".into(),
            ],
            None,
        )?;
        if exit.status.success()
            && let Ok(json) = serde_json::from_slice::<Value>(&exit.stdout)
            && parse_frontier_seq(&json["result"]["applied_frontier"]["administration"])
                .is_some_and(|seq| seq > node1_admin_before)
        {
            break;
        }
        if Instant::now() >= fence_deadline {
            return Err(format!(
                "timed out waiting for node1 administration frontier to advance past {node1_admin_before} after phase1 fence"
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    proc0.kill_immediate()?;
    proc0 = NodeProcess::spawn(&node0.server_config_path, node0.grpc_port)?;

    // ------------------------------------------------------------------------
    // Stage 2: Run `--skip-reattach` switchover with the SAME `(fence_op, promote_op)`
    // so `node1` promotes at `epoch 2`, then SIGKILL BOTH `node0` and `node1`!
    // ------------------------------------------------------------------------
    let skip_reattach_args = |target_credential: &Path, operation_id: Option<&str>| {
        let mut args = vec![
            "--config".into(),
            node1.client_config_path.clone().into_os_string(),
            "--output".into(),
            "json".into(),
            "follower".into(),
            "switchover".into(),
            "--primary".into(),
            format!("https://127.0.0.1:{}", node0.grpc_port).into(),
            "--primary-credential-file".into(),
            op_cred.clone().into_os_string(),
            "--target".into(),
            format!("https://127.0.0.1:{}", node1.grpc_port).into(),
            "--target-credential-file".into(),
            target_credential.as_os_str().to_owned(),
            "--database-id".into(),
            db_uuid.clone().into(),
            "--history-incarnation".into(),
            "1".into(),
            "--leadership-epoch".into(),
            "1".into(),
            "--hold-id".into(),
            HOLD_NODE1.into(),
            "--registration-generation".into(),
            reg_node1.to_string().into(),
            "--fence-operation-id".into(),
            fence_op_str.clone().into(),
            "--skip-reattach".into(),
        ];
        if let Some(operation_id) = operation_id {
            args.extend(["--operation-id".into(), operation_id.into()]);
        }
        args
    };
    let denied = invoke_cli(skip_reattach_args(&app_v1.role_credential_path, None), None)?;
    assert!(!denied.status.success());
    let denied_payload: Value = serde_json::from_slice(&denied.stdout)?;
    assert_eq!(denied_payload["error"]["code"], "authorization_denied");
    let diagnostics = std::str::from_utf8(&denied.stderr)?;
    let operation_line = diagnostics
        .lines()
        .find(|line| line.starts_with("switchover "))
        .ok_or("switchover refusal lost the operation identifiers")?;
    assert!(operation_line.contains(&format!("fence_operation_id={fence_op_str}")));
    let (_, generated_operation_id) = operation_line
        .split_once(" operation_id=")
        .ok_or("switchover refusal lost the generated promotion identifier")?;
    assert!(
        riffdb_types::parse_hex16(&generated_operation_id.replace('-', ""))
            .ok()
            .is_some_and(|bytes| riffdb_types::RequestId::from_bytes(bytes).is_ok())
    );

    let skip_reattach_json = require_cli_ok(
        invoke_cli(skip_reattach_args(&op_cred, Some(&promote_op_str)), None)?,
        "switchover --skip-reattach after Phase 1 SIGKILL",
    )?;
    assert_eq!(
        skip_reattach_json["result"]["former_primary_attached"],
        Value::Bool(false)
    );

    proc1.kill_immediate()?;
    proc0.kill_immediate()?;
    proc1 = NodeProcess::spawn(&node1.server_config_path, node1.grpc_port)?;
    proc0 = NodeProcess::spawn(&node0.server_config_path, node0.grpc_port)?;

    // ------------------------------------------------------------------------
    // Stage 3: Retry FULL `follower switchover` (Phases 1-4) with the SAME IDs!
    // Phase 1 replays on `node0`, Phase 2 replays on `node1` (with `handoff_promotion_receipt`),
    // Phase 3 registers `HOLD_NODE0_REATTACH`, and Phase 4 attaches `node0` in place!
    // ------------------------------------------------------------------------
    let switchover_args = || -> Result<Vec<OsString>, Box<dyn std::error::Error + Send + Sync>> {
        Ok(vec![
            "--config".into(),
            node1.client_config_path.clone().into_os_string(),
            "--output".into(),
            "json".into(),
            "follower".into(),
            "switchover".into(),
            "--primary".into(),
            format!("https://127.0.0.1:{}", node0.grpc_port).into(),
            "--primary-credential-file".into(),
            op_cred.clone().into_os_string(),
            "--target".into(),
            format!("https://127.0.0.1:{}", node1.grpc_port).into(),
            "--target-credential-file".into(),
            op_cred.clone().into_os_string(),
            "--database-id".into(),
            db_uuid.clone().into(),
            "--history-incarnation".into(),
            "1".into(),
            "--leadership-epoch".into(),
            "1".into(),
            "--hold-id".into(),
            HOLD_NODE1.into(),
            "--registration-generation".into(),
            reg_node1.to_string().into(),
            "--fence-operation-id".into(),
            fence_op_str.clone().into(),
            "--operation-id".into(),
            promote_op_str.clone().into(),
            "--reattach-hold-id".into(),
            HOLD_NODE0_REATTACH.into(),
            "--reattach-trust-root-path".into(),
            ws.ca_cert_path.to_str().ok_or("utf8")?.into(),
            "--reattach-credential-path".into(),
            repl_cred.to_str().ok_or("utf8")?.into(),
        ])
    };

    let full_retry_json = require_cli_ok(
        invoke_cli(switchover_args()?, None)?,
        "full switchover retry after Phase 2 SIGKILL",
    )?;
    assert_eq!(
        full_retry_json["result"]["status"].as_str(),
        Some("switched_over")
    );
    assert_eq!(
        full_retry_json["result"]["former_primary_attached"],
        Value::Bool(true)
    );

    // ------------------------------------------------------------------------
    // Stage 4: Simulate lost HTTP/2 response on Phase 4 (`CompleteAttachment`)!
    // Re-running the EXACT same `follower switchover` command when `node0` is ALREADY
    // an attached follower MUST succeed idempotently (both in-memory AND after SIGKILL restart)!
    // ------------------------------------------------------------------------
    let post_attach_in_mem = require_cli_ok(
        invoke_cli(switchover_args()?, None)?,
        "post-attachment idempotent switchover retry (in-memory)",
    )?;
    assert_eq!(
        post_attach_in_mem["result"]["former_primary_attached"],
        Value::Bool(true)
    );

    proc0.kill_immediate()?;
    proc1.kill_immediate()?;
    proc1 = NodeProcess::spawn(&node1.server_config_path, node1.grpc_port)?;
    proc0 = NodeProcess::spawn(&node0.server_config_path, node0.grpc_port)?;

    let post_attach_restarted = require_cli_ok(
        invoke_cli(switchover_args()?, None)?,
        "post-attachment idempotent switchover retry (after SIGKILL restart)",
    )?;
    assert_eq!(
        post_attach_restarted["result"]["former_primary_attached"],
        Value::Bool(true)
    );

    // Negative interface-safety checks on attached `node0`:
    // (a) Unauthorized role credential MUST fail closed (`authorization_denied`)!
    let mut unauth_args = switchover_args()?;
    if let Some(pos) = unauth_args
        .iter()
        .position(|a| a == "--primary-credential-file")
    {
        unauth_args[pos + 1] = app_v1.role_credential_path.clone().into_os_string();
    }
    let unauth_exit = invoke_cli(unauth_args, None)?;
    assert!(
        !unauth_exit.status.success(),
        "unauthorized post-attachment switchover replay must fail closed"
    );

    // (b) Conflicting `--fence-operation-id` MUST fail closed!
    let other_fence = format_uuid_v7_test(riffdb_client_rust::generate_request_id()?.as_bytes());
    let mut conflict_args = switchover_args()?;
    if let Some(pos) = conflict_args
        .iter()
        .position(|a| a == "--fence-operation-id")
    {
        conflict_args[pos + 1] = other_fence.into();
    }
    let conflict_exit = invoke_cli(conflict_args, None)?;
    assert!(
        !conflict_exit.status.success(),
        "conflicting fence_operation_id on attached former primary must fail closed"
    );

    wait_for_follower_caught_up(
        "c4-final-n0",
        &node1.client_config_path,
        &node0.client_config_path,
        "1",
    )
    .await?;

    proc0.shutdown()?;
    proc1.shutdown()?;
    Ok(())
}

fn format_uuid_v7_test(bytes: &[u8; 16]) -> String {
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        bytes[6],
        bytes[7],
        bytes[8],
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15]
    )
}

fn hex_decode_16(hex: &str) -> [u8; 16] {
    let mut out = [0_u8; 16];
    let bytes = hex.as_bytes();
    for (idx, slot) in out.iter_mut().enumerate() {
        let hi = match bytes[idx * 2] {
            b'0'..=b'9' => bytes[idx * 2] - b'0',
            b'a'..=b'f' => bytes[idx * 2] - b'a' + 10,
            b'A'..=b'F' => bytes[idx * 2] - b'A' + 10,
            _ => 0,
        };
        let lo = match bytes[idx * 2 + 1] {
            b'0'..=b'9' => bytes[idx * 2 + 1] - b'0',
            b'a'..=b'f' => bytes[idx * 2 + 1] - b'a' + 10,
            b'A'..=b'F' => bytes[idx * 2 + 1] - b'A' + 10,
            _ => 0,
        };
        *slot = (hi << 4) | lo;
    }
    out
}
