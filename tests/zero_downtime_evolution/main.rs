// req: REP-010, REP-011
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
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use riffdb_client_rust::{
    ApplicationCommand, ApplicationContract, ApplicationEventConsumer, ApplicationLiveQueryUpdate,
    ApplicationReactiveOperation, ApplicationValue, CallMetadata, DatabaseAlias,
    EventConsumerOptions, NamedQuery, RiffDbClient, StableApplicationClient,
    load_protected_bearer_credential, v1,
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
    eprintln!("zde campaign 1/3: mixed-version StreamChangelog catalog negotiation (REP-010)");
    test_mixed_version_stream_changelog_negotiation().await?;

    eprintln!(
        "zde campaign 2/3: DemotePrimaryToFollower auth & crash failover incarnation fork (REP-011, REP-005)"
    );
    test_demote_authorization_and_crash_failover_incarnation_fork().await?;

    eprintln!(
        "zde campaign 3/3: 3-node HA rolling upgrade + online migration + lossless switchover + persisted roles (REP-010, REP-011)"
    );
    test_three_node_ha_rolling_upgrade_switchover_online_migration_and_persisted_roles().await?;

    eprintln!("zero_downtime_evolution: all 3 campaigns passed");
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
    controller: Option<ChildProcessController>,
}

impl NodeProcess {
    fn spawn(config_path: &Path, expected_port: u16) -> TestResult<Self> {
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
            let exit = c.shutdown_cleanly(b"shutdown\n", STOP_TIMEOUT)?;
            if !exit.status.success() {
                return Err(format!("riffdbd exited non-zero: {}", exit.status).into());
            }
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
                "10000".into(),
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

    // 1. Verify DemotePrimaryToFollower without FenceReplicationPrimary authority is denied!
    let mut unpriv_admin =
        RiffDbClient::connect_verified_tls(&ws.tls_config_for_port(node_a.grpc_port)?).await?;
    let role_meta = load_call_meta(&app_v1.role_credential_path)?;
    let hold_bytes = riffdb_types::parse_hex16(HOLD_NODE1).map_err(|_| "hold hex")?;
    let denied = unpriv_admin
        .demote_primary_to_follower(
            v1::DemotePrimaryToFollowerRequest {
                request_id: uuid_v7(0x31),
                fence_operation_id: uuid_v7(0x71),
                target: Some(v1::ReplicationFollowerTarget {
                    database_id: db_bytes.to_vec(),
                    history_incarnation: 1,
                    leadership_epoch: 1,
                    hold_id: hold_bytes.to_vec(),
                }),
                registration_generation: reg_gen,
                new_source_endpoint: String::new(),
                new_source_server_name: String::new(),
                new_follower_hold_id: Vec::new(),
                new_leadership_epoch: 0,
                handoff_promotion_receipt: Vec::new(),
                new_source_trust_root_path: String::new(),
                new_source_credential_path: String::new(),
            },
            &role_meta,
        )
        .await;
    match denied {
        Err(riffdb_client_rust::ClientError::Public(err))
            if err.kind() == PublicErrorKind::AuthorizationDenied => {}
        other => {
            return Err(format!(
                "expected AuthorizationDenied on DemotePrimaryToFollower, got {other:?}"
            )
            .into());
        }
    }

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

// req: REP-010, REP-011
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

    let org_id = 100_u32;
    let role_meta = load_call_meta(&app_v1.role_credential_path)?;

    // Seed initial accounts via DriverHost (exercising Go/TS/Python SDK runtime) and Hosted MCP!
    let driver_toml = ws.root().join("zde-driver.toml");
    let driver_sock = ws.root().join("zde-driver.sock");
    let driver_cfg = format!(
        concat!(
            "[driver]\nsocket = {:?}\n\n",
            "[application]\nlock_file = {:?}\nmanifest_file = {:?}\noperation_catalog_file = {:?}\ndatabase = \"default\"\nrole = {:?}\n\n",
            "[remote]\nendpoint = \"https://127.0.0.1:{}\"\ntls_trust_root = {:?}\ntls_server_name = \"127.0.0.1\"\ncredential_file = {:?}\npool_connections = 4\nstreams_per_connection = 64\n"
        ),
        driver_sock,
        ws.app_dir.join("riffdb.application.lock.json"),
        ws.app_dir.join("generated/riffdb.application.exact.json"),
        ws.app_dir.join("generated/mcp/tools.json"),
        APP_ROLE,
        node0.grpc_port,
        ws.ca_cert_path,
        app_v1.role_credential_path,
    );
    fs::write(&driver_toml, driver_cfg)?;
    fs::set_permissions(&driver_toml, fs::Permissions::from_mode(0o600))?;
    let mut driver_host = RunningDriverHost::spawn(&driver_toml, driver_sock).await?;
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

    // Spawn continuous foreground writer/reader workload with dynamic primary port routing!
    let active_primary_port = Arc::new(AtomicU16::new(node0.grpc_port));
    let fallback_primary_port = Arc::new(AtomicU16::new(node1.grpc_port));
    let stop_load = Arc::new(AtomicBool::new(false));
    let failed_requests = Arc::new(AtomicUsize::new(0));
    let completed_requests = Arc::new(AtomicUsize::new(0));

    let load_task = {
        let tls0 = ws.tls_config_for_port(node0.grpc_port)?;
        let tls1 = ws.tls_config_for_port(node1.grpc_port)?;
        let meta = role_meta.clone();
        let active_port = Arc::clone(&active_primary_port);
        let fallback_port = Arc::clone(&fallback_primary_port);
        let stop = Arc::clone(&stop_load);
        let failures = Arc::clone(&failed_requests);
        let completed = Arc::clone(&completed_requests);
        let node0_port = node0.grpc_port;
        tokio::spawn(async move {
            let mut client0 = StableApplicationClient::connect_verified_tls(&tls0)
                .await
                .expect("client0");
            let mut client1 = StableApplicationClient::connect_verified_tls(&tls1)
                .await
                .expect("client1");
            let mut seq = 1_u64;
            while !stop.load(Ordering::Acquire) {
                let req_key = format!("bg-credit-{seq}");
                let cmd = ApplicationCommand::new(
                    "CreditAccount".to_owned(),
                    Some(1),
                    BTreeMap::from([
                        ("req_key".to_owned(), ApplicationValue::String(req_key)),
                        ("org_id".to_owned(), app_uuid(org_id)),
                        ("account_id".to_owned(), app_uuid(2)),
                        ("delta".to_owned(), ApplicationValue::I64(1)),
                    ]),
                )
                .expect("cmd");

                // HA client retry loop across primary switchover (`node0` -> `node1`).
                let mut succeeded = false;
                let attempt_deadline = Instant::now() + Duration::from_secs(10);
                let mut attempt = 0_usize;
                while Instant::now() < attempt_deadline {
                    let preferred = active_port.load(Ordering::Acquire);
                    let target_port = if attempt % 2 == 1 {
                        fallback_port.load(Ordering::Acquire)
                    } else {
                        preferred
                    };
                    let res = if target_port == node0_port {
                        let r = execute_grpc_command(&mut client0, &meta, cmd.clone(), 2).await;
                        if r.is_err()
                            && let Ok(fresh) =
                                StableApplicationClient::connect_verified_tls(&tls0).await
                        {
                            client0 = fresh;
                        }
                        r
                    } else {
                        let r = execute_grpc_command(&mut client1, &meta, cmd.clone(), 2).await;
                        if r.is_err()
                            && let Ok(fresh) =
                                StableApplicationClient::connect_verified_tls(&tls1).await
                        {
                            client1 = fresh;
                        }
                        r
                    };
                    match res {
                        Ok(res) if res.outcome.as_deref() == Some("Credited") => {
                            succeeded = true;
                            break;
                        }
                        Ok(_) => break,
                        Err(_) => {
                            attempt += 1;
                            tokio::time::sleep(Duration::from_millis(40)).await;
                        }
                    }
                }
                if succeeded {
                    completed.fetch_add(1, Ordering::Relaxed);
                } else {
                    failures.fetch_add(1, Ordering::Relaxed);
                }
                seq += 1;
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        })
    };

    // Wait for initial background traffic to flow.
    while completed_requests.load(Ordering::Relaxed) < 5 {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(failed_requests.load(Ordering::Relaxed), 0);

    // Step A: Stage & apply online Gate A/B migration (`v1 -> v2`) while foreground load runs!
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

    // Deploy v2 query/reactive modules and verify BOTH v1 (background task) and v2 execute concurrently!
    let (app_v2, _) = deploy_and_bind_role(&ws, &node0, "zde3-v2.cred")?;
    let v2_meta = load_call_meta(&app_v2.role_credential_path)?;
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
        )?,
        3,
    )
    .await?;
    assert_eq!(v2_open.outcome.as_deref(), Some("Opened"));
    assert_eq!(
        failed_requests.load(Ordering::Relaxed),
        0,
        "online migration must cause zero failed foreground requests"
    );

    wait_for_follower_caught_up(
        "post-migrate-n1",
        &node0.client_config_path,
        &node1.client_config_path,
        "1",
    )
    .await?;
    wait_for_follower_caught_up(
        "post-migrate-n2",
        &node0.client_config_path,
        &node2.client_config_path,
        "1",
    )
    .await?;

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
        DurableFormatWriter::new(1),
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
    assert_eq!(failed_requests.load(Ordering::Relaxed), 0);

    // Close driver_host pointed solely at node0 before demoting node0 so background load_task
    // proves zero-error HA switchover!
    driver_host.shutdown().await?;
    drop(grpc_node0);

    // Step C: Execute coordinated lossless `riffdb follower switchover --primary <node0> --target <node1>`!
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
    active_primary_port.store(node1.grpc_port, Ordering::Release);
    fallback_primary_port.store(node1.grpc_port, Ordering::Release);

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

    // Let background traffic run against the newly promoted primary (node1) and verify ZERO failed requests!
    let post_switch_base = completed_requests.load(Ordering::Relaxed);
    while completed_requests.load(Ordering::Relaxed) < post_switch_base + 5 {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    stop_load.store(true, Ordering::Release);
    load_task.await?;
    assert_eq!(
        failed_requests.load(Ordering::Relaxed),
        0,
        "expected ZERO failed client requests across online migration + rolling upgrade + lossless switchover"
    );

    // Verify pre-switchover live-query cursor (`WatchNamedQuery`) AND durable event consumer
    // remain valid on promoted node1 (`history_incarnation == 1`), plus concurrent v1 & v2 reads!
    let mut grpc_node1 =
        StableApplicationClient::connect_verified_tls(&ws.tls_config_for_port(node1.grpc_port)?)
            .await?;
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
                lease_seconds: 60,
                maximum_wait_nanos: 0,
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

    wait_for_follower_caught_up(
        "post-switchover-n0",
        &node1.client_config_path,
        &node0.client_config_path,
        "1",
    )
    .await?;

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
