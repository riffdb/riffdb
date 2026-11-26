//! Single-node `server upgrade-check` and `storage upgrade --online` workflows.

use std::ffi::OsString;
use std::fs::{self, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::num::NonZeroU64;
use std::os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command as ProcessCommand, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use riffdb_client_rust::{
    AttemptBudget, CallMetadata, ClientError, NormalCapabilityCreateTemplate, RiffDbClient,
    generate_capability_id, generate_request_id, v1,
};
use riffdb_config::{
    CanonicalHttpsEndpoint, ProtectedFilePath, TlsClientConfig, TlsServerIdentity,
};
use serde::{Deserialize, Serialize};

use crate::config::{EffectiveConfig, Environment};
use crate::credential::{CredentialError, normal_credential, retain_normal_token};
use crate::input::{MAX_CONFIG_BYTES, read_file, utf8, validate_path};
use crate::output::{
    CommandIdentity, Terminal, client_error, local_error, local_error_with, success,
    take_normal_create_disposition,
};

const MAX_UPGRADE_CHECK_DATABASES: usize = 32;
const MAX_SUBPROCESS_OUTPUT_BYTES: usize = 16_384;
const STAGE_READY_PREFIX: &str = "riffdbd-ready-v1\t";
const STAGE_READY_TIMEOUT: Duration = Duration::from_secs(30);
const STAGE_CATCHUP_TIMEOUT: Duration = Duration::from_secs(60);
const STAGE_FENCE_DRAIN_TIMEOUT: Duration = Duration::from_secs(60);
const STAGE_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(20);
/// How long a stage daemon that just refused a connection is given to become
/// reapable. A killed process closes its listener slightly before its parent
/// can reap it, so a single immediate reap attempt reports it as running.
const STAGE_EXIT_OBSERVATION_TIMEOUT: Duration = Duration::from_secs(1);
const PREDECESSOR_EXIT_TIMEOUT: Duration = Duration::from_secs(20);
const STAGE_DIR_PREFIX: &str = ".riffdb-online-upgrade-";
const STAGE_LOCK_PREFIX: &str = ".riffdb-upgrade-lock-";
const STAGE_OWNER_LOCK_FILE: &str = "upgrade-owner.lock";
const STAGE_META_FILE: &str = "stage-meta.json";
const SWAP_JOURNAL_FILE: &str = "swap-journal.json";
const SWAP_JOURNAL_SCHEMA_V1: &str = "riffdb.online-upgrade.swap-journal/v1";
const MAX_STAGE_SWEEP_DIRS: usize = 64;
const MAX_STAGE_META_BYTES: u64 = 4_096;
const MAX_SWAP_JOURNAL_BYTES: u64 = 8 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct OnlineUpgradeStageMetaV1 {
    database_id: String,
    #[serde(default)]
    database_file_name: Option<String>,
    history_incarnation: u64,
    leadership_epoch: u64,
    hold_id: String,
    registration_generation: u64,
    stage_pid: Option<u32>,
    #[serde(default)]
    fence_operation_id: Option<String>,
    #[serde(default)]
    promote_operation_id: Option<String>,
    #[serde(default)]
    fence_submitted: bool,
    #[serde(default)]
    final_application_sequence: Option<u64>,
    #[serde(default)]
    observed_phase: Option<String>,
    #[serde(default)]
    promotion_started: bool,
    #[serde(default)]
    promoted: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum SwapJournalPhaseV1 {
    ReceiptsCopied,
    MovingPredecessor,
    MovingSuccessor,
    Completed,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct OnlineUpgradeSwapJournalV1 {
    schema: String,
    database_id: String,
    fence_operation_id: String,
    promote_operation_id: String,
    target_db: PathBuf,
    stage_db: PathBuf,
    retained_dir: PathBuf,
    predecessor_suffixes: Vec<String>,
    successor_suffixes: Vec<String>,
    phase: SwapJournalPhaseV1,
    completed_predecessor_count: usize,
    completed_successor_count: usize,
    #[serde(default)]
    original_uid: Option<u32>,
    #[serde(default)]
    original_gid: Option<u32>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub(crate) struct FormatIdentitySummary {
    pub(crate) alpha_epoch: u32,
    pub(crate) writer: u32,
}

impl From<riffdb_storage_redb::DurableFormatIdentity> for FormatIdentitySummary {
    fn from(value: riffdb_storage_redb::DurableFormatIdentity) -> Self {
        Self {
            alpha_epoch: value.epoch().get(),
            writer: value.writer().get(),
        }
    }
}

#[derive(Serialize)]
struct UpgradeCheckFailureView {
    database_path: String,
    reason: String,
    current: Option<FormatIdentitySummary>,
    binary: FormatIdentitySummary,
    next_command: String,
}

#[derive(Serialize)]
pub(crate) struct DatabaseUpgradeCheckEntry {
    pub(crate) database_path: String,
    pub(crate) status: String,
    pub(crate) action: String,
    pub(crate) current: Option<FormatIdentitySummary>,
    pub(crate) binary: FormatIdentitySummary,
    pub(crate) backup_required: bool,
    pub(crate) downtime_required: bool,
    pub(crate) next_command: String,
}

#[derive(Serialize)]
pub(crate) struct ServerUpgradeCheckView {
    pub(crate) status: &'static str,
    pub(crate) strategy: &'static str,
    pub(crate) live_server_reachable: bool,
    pub(crate) databases: Vec<DatabaseUpgradeCheckEntry>,
}

#[derive(Serialize)]
pub(crate) struct OnlineStorageUpgradeView {
    pub(crate) status: &'static str,
    pub(crate) database_id: String,
    pub(crate) history_incarnation: String,
    pub(crate) promoted_database_path: String,
    pub(crate) retained_predecessor_dir: Option<String>,
    pub(crate) final_application_sequence: Option<String>,
}

pub(crate) struct OnlineStorageUpgradeArgs {
    pub(crate) database_path: OsString,
    pub(crate) candidate_binary: Option<OsString>,
    pub(crate) server_config: Option<OsString>,
    pub(crate) predecessor_pid: Option<u32>,
    pub(crate) predecessor_systemd: Option<crate::cli::PredecessorSystemdScope>,
    pub(crate) leadership_epoch: NonZeroU64,
    pub(crate) max_cutover_lag: u64,
}

pub(crate) fn server_upgrade_check_offline(
    database_paths: &[OsString],
    candidate_cli: Option<&OsString>,
) -> Terminal {
    match evaluate_database_paths(database_paths, candidate_cli) {
        Ok((strategy, databases)) => success(
            CommandIdentity::ServerUpgradeCheck,
            strategy,
            &ServerUpgradeCheckView {
                status: "ready",
                strategy,
                live_server_reachable: false,
                databases,
            },
        ),
        Err(terminal) => terminal,
    }
}

pub(crate) async fn server_upgrade_check(
    database_paths: &[OsString],
    candidate_cli: Option<&OsString>,
    offline: bool,
    config: &EffectiveConfig,
    environment: &dyn Environment,
) -> Terminal {
    if offline {
        return server_upgrade_check_offline(database_paths, candidate_cli);
    }
    let (strategy, databases) = match evaluate_database_paths(database_paths, candidate_cli) {
        Ok(pair) => pair,
        Err(terminal) => return terminal,
    };

    let (metadata, authenticated) = match normal_credential(config, environment) {
        Ok(credential) => (credential.metadata, true),
        Err(CredentialError::Required) => (CallMetadata::default(), false),
        Err(_) => {
            return local_error(
                CommandIdentity::ServerUpgradeCheck,
                "credential_invalid",
                "the configured credential could not be loaded",
            );
        }
    };
    let mut client = match connect_client(config).await {
        Ok(client) => client,
        Err(error) => return client_error(CommandIdentity::ServerUpgradeCheck, &error),
    };
    let request_id = if authenticated {
        match generate_request_id() {
            Ok(id) => Some(id.into_bytes().to_vec()),
            Err(error) => {
                return client_error(
                    CommandIdentity::ServerUpgradeCheck,
                    &ClientError::IdentifierGeneration(error),
                );
            }
        }
    } else {
        None
    };
    if let Err(error) = client
        .health(v1::HealthRequest { request_id }, &metadata)
        .await
    {
        return client_error(CommandIdentity::ServerUpgradeCheck, &error);
    }

    success(
        CommandIdentity::ServerUpgradeCheck,
        strategy,
        &ServerUpgradeCheckView {
            status: "ready",
            strategy,
            live_server_reachable: true,
            databases,
        },
    )
}

fn evaluate_database_paths(
    database_paths: &[OsString],
    candidate_cli: Option<&OsString>,
) -> Result<(&'static str, Vec<DatabaseUpgradeCheckEntry>), Terminal> {
    let identity = CommandIdentity::ServerUpgradeCheck;
    if database_paths.is_empty() || database_paths.len() > MAX_UPGRADE_CHECK_DATABASES {
        return Err(local_error(
            identity,
            "invalid_input",
            "between 1 and 32 --database-path entries are required",
        ));
    }
    if let Some(cli_path) = candidate_cli
        && validate_path(cli_path).is_err()
    {
        return Err(local_error(
            identity,
            "path_invalid",
            "the --candidate-cli path is invalid",
        ));
    }

    let mut entries = Vec::with_capacity(database_paths.len());
    for raw_path in database_paths {
        if validate_path(raw_path).is_err() {
            return Err(local_error(
                identity,
                "path_invalid",
                "a --database-path argument is invalid",
            ));
        }
        let path = Path::new(raw_path);
        let entry = match candidate_cli {
            Some(cli_bin) => preflight_via_candidate_cli(Path::new(cli_bin), path)?,
            None => preflight_local_database(path)?,
        };
        entries.push(entry);
    }

    let strategy = select_overall_strategy(&entries);
    Ok((strategy, entries))
}

fn select_overall_strategy(entries: &[DatabaseUpgradeCheckEntry]) -> &'static str {
    let mut rank = 0_u8;
    for entry in entries {
        let current_rank = match entry.action.as_str() {
            "export_reimport_only" => 4,
            "offline_in_place" => 3,
            "online_epoch_upgrade" => 2,
            "online_compatible_advance" => 1,
            _ => 0,
        };
        if current_rank > rank {
            rank = current_rank;
        }
    }
    match rank {
        4 => "export_reimport_only",
        3 => "offline_in_place",
        2 => "online_epoch_upgrade",
        1 => "compatible_restart",
        _ => "already_current",
    }
}

fn preflight_local_database(path: &Path) -> Result<DatabaseUpgradeCheckEntry, Terminal> {
    let identity = CommandIdentity::ServerUpgradeCheck;
    let display = path.display().to_string();
    let manifest = riffdb_storage_redb::current_durable_format_manifest();
    match riffdb_storage_redb::preflight_durable_format_path(path) {
        Ok(riffdb_storage_redb::RedbDurableFormatPreflight::InitializeCurrent) => {
            Ok(DatabaseUpgradeCheckEntry {
                database_path: display,
                status: "initialize_current".to_owned(),
                action: "initialize_current".to_owned(),
                current: None,
                binary: manifest.identity().into(),
                backup_required: false,
                downtime_required: false,
                next_command: "start riffdbd".to_owned(),
            })
        }
        Ok(riffdb_storage_redb::RedbDurableFormatPreflight::OpenCurrent) => {
            Ok(DatabaseUpgradeCheckEntry {
                database_path: display,
                status: "current".to_owned(),
                action: "open_current".to_owned(),
                current: Some(manifest.identity().into()),
                binary: manifest.identity().into(),
                backup_required: false,
                downtime_required: false,
                next_command: "start riffdbd".to_owned(),
            })
        }
        Ok(riffdb_storage_redb::RedbDurableFormatPreflight::OnlineCompatibleAdvance {
            current,
            target,
        }) => Ok(DatabaseUpgradeCheckEntry {
            database_path: display,
            status: "compatible".to_owned(),
            action: "online_compatible_advance".to_owned(),
            current: Some(current.identity().into()),
            binary: target.identity().into(),
            backup_required: false,
            downtime_required: false,
            next_command: "restart riffdbd".to_owned(),
        }),
        Ok(riffdb_storage_redb::RedbDurableFormatPreflight::OfflineUpgradeRequired {
            current,
            binary,
            action,
        }) => match action {
            riffdb_storage_redb::DurableFormatAction::OnlineEpochUpgrade {
                backup_required,
                downtime_required,
                next_command,
            } => Ok(DatabaseUpgradeCheckEntry {
                database_path: display,
                status: "online_upgrade_required".to_owned(),
                action: "online_epoch_upgrade".to_owned(),
                current: Some(current.into()),
                binary: binary.into(),
                backup_required,
                downtime_required,
                next_command: next_command.render().to_owned(),
            }),
            riffdb_storage_redb::DurableFormatAction::OfflineInPlace {
                backup_required,
                downtime_required,
                next_command,
                ..
            } => Ok(DatabaseUpgradeCheckEntry {
                database_path: display,
                status: "upgrade_required".to_owned(),
                action: "offline_in_place".to_owned(),
                current: Some(current.into()),
                binary: binary.into(),
                backup_required,
                downtime_required,
                next_command: next_command.render().to_owned(),
            }),
            riffdb_storage_redb::DurableFormatAction::ExportReimportOnly {
                backup_required,
                downtime_required,
                next_command,
            } => Ok(DatabaseUpgradeCheckEntry {
                database_path: display,
                status: "export_reimport_required".to_owned(),
                action: "export_reimport_only".to_owned(),
                current: Some(current.into()),
                binary: binary.into(),
                backup_required,
                downtime_required,
                next_command: next_command.render().to_owned(),
            }),
            riffdb_storage_redb::DurableFormatAction::OpenCurrent
            | riffdb_storage_redb::DurableFormatAction::OnlineCompatibleAdvance => {
                Ok(DatabaseUpgradeCheckEntry {
                    database_path: display,
                    status: "compatible".to_owned(),
                    action: "online_compatible_advance".to_owned(),
                    current: Some(current.into()),
                    binary: binary.into(),
                    backup_required: false,
                    downtime_required: false,
                    next_command: "restart riffdbd".to_owned(),
                })
            }
        },
        Err(error) => Err(local_error_with(
            identity,
            &UpgradeCheckFailureView {
                database_path: display,
                reason: error.to_string(),
                current: error.current_identity().map(Into::into),
                binary: error.binary_identity().into(),
                next_command: error.next_command().render().to_owned(),
            },
            "durable_format_preflight_failed",
            "durable-format preflight failed before database open; no data was changed",
            2,
        )),
    }
}

fn preflight_via_candidate_cli(
    candidate_cli: &Path,
    database_path: &Path,
) -> Result<DatabaseUpgradeCheckEntry, Terminal> {
    let identity = CommandIdentity::ServerUpgradeCheck;
    let mut child = ProcessCommand::new(candidate_cli)
        .args([
            "--output",
            "json",
            "storage",
            "preflight",
            "--database-path",
        ])
        .arg(database_path)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|_| {
            local_error(
                identity,
                "candidate_cli_unavailable",
                "failed to execute --candidate-cli for storage preflight",
            )
        })?;
    let mut stdout = Vec::new();
    if let Some(pipe) = child.stdout.take()
        && pipe
            .take(MAX_SUBPROCESS_OUTPUT_BYTES as u64)
            .read_to_end(&mut stdout)
            .is_err()
    {
        let _ = child.kill();
        let _ = child.wait();
        return Err(local_error(
            identity,
            "candidate_cli_unavailable",
            "failed to read --candidate-cli output",
        ));
    }
    let status = child.wait().map_err(|_| {
        local_error(
            identity,
            "candidate_cli_unavailable",
            "failed to wait for --candidate-cli",
        )
    })?;
    let parsed: serde_json::Value = serde_json::from_slice(&stdout).map_err(|_| {
        local_error(
            identity,
            "candidate_cli_invalid_output",
            "--candidate-cli did not return a valid JSON preflight envelope",
        )
    })?;
    if !status.success() || parsed["ok"] != true {
        let manifest = riffdb_storage_redb::current_durable_format_manifest();
        let reason = parsed["error"]["reason"]
            .as_str()
            .or_else(|| parsed["error"]["message"].as_str())
            .unwrap_or("candidate preflight refused")
            .to_owned();
        let next_command = parsed["error"]["next_command"]
            .as_str()
            .unwrap_or("run the matching RiffDB binary")
            .to_owned();
        return Err(local_error_with(
            identity,
            &UpgradeCheckFailureView {
                database_path: database_path.display().to_string(),
                reason,
                current: parse_identity_json(&parsed["error"]["current"]),
                binary: parse_identity_json(&parsed["error"]["binary"])
                    .unwrap_or_else(|| manifest.identity().into()),
                next_command,
            },
            "durable_format_preflight_failed",
            "durable-format preflight failed before database open; no data was changed",
            2,
        ));
    }
    let result = &parsed["result"];
    let manifest = riffdb_storage_redb::current_durable_format_manifest();
    Ok(DatabaseUpgradeCheckEntry {
        database_path: database_path.display().to_string(),
        status: result["status"].as_str().unwrap_or("checked").to_owned(),
        action: result["action"]
            .as_str()
            .unwrap_or("open_current")
            .to_owned(),
        current: parse_identity_json(&result["current"]),
        binary: parse_identity_json(&result["binary"])
            .unwrap_or_else(|| manifest.identity().into()),
        backup_required: result["backup_required"].as_bool().unwrap_or(false),
        downtime_required: result["downtime_required"].as_bool().unwrap_or(false),
        next_command: result["next_command"]
            .as_str()
            .unwrap_or("start riffdbd")
            .to_owned(),
    })
}

fn parse_identity_json(value: &serde_json::Value) -> Option<FormatIdentitySummary> {
    let alpha_epoch = u32::try_from(value.get("alpha_epoch")?.as_u64()?).ok()?;
    let writer = u32::try_from(value.get("writer")?.as_u64()?).ok()?;
    Some(FormatIdentitySummary {
        alpha_epoch,
        writer,
    })
}

struct ParsedPrimaryServerConfig {
    environment: String,
    audience: String,
    capability_keys: PathBuf,
    idempotency_keys: PathBuf,
    certificate_chain: PathBuf,
    private_key: PathBuf,
    client_ca_certificate: Option<PathBuf>,
    primary_backup_root: PathBuf,
}

fn parse_primary_server_config(
    config_path: &Path,
    database_path: &Path,
    alias: &str,
) -> Result<ParsedPrimaryServerConfig, &'static str> {
    let bytes =
        read_file(config_path, MAX_CONFIG_BYTES).map_err(|_| "failed to read --server-config")?;
    let text = utf8(bytes).map_err(|_| "--server-config is not valid UTF-8")?;
    let doc: toml::Value =
        toml::from_str(&text).map_err(|_| "--server-config is not valid TOML")?;
    let base_dir = config_path.parent().unwrap_or_else(|| Path::new("."));

    let server = doc
        .get("server")
        .and_then(toml::Value::as_table)
        .ok_or("--server-config is missing [server]")?;
    let audience = server
        .get("audience")
        .and_then(toml::Value::as_str)
        .ok_or("--server-config is missing server.audience")?
        .to_owned();
    let capability_keys = resolve_cfg_path(
        base_dir,
        server
            .get("capability_keys")
            .and_then(toml::Value::as_str)
            .ok_or("--server-config is missing server.capability_keys")?,
    );
    let idempotency_keys = resolve_cfg_path(
        base_dir,
        server
            .get("idempotency_keys")
            .and_then(toml::Value::as_str)
            .ok_or("--server-config is missing server.idempotency_keys")?,
    );
    let listener = server
        .get("application_listener")
        .and_then(toml::Value::as_table)
        .ok_or("online storage upgrade requires [server.application_listener] with direct_tls")?;
    if listener.get("mode").and_then(toml::Value::as_str) != Some("direct_tls") {
        return Err("online storage upgrade requires application_listener.mode = \"direct_tls\"");
    }
    let certificate_chain = resolve_cfg_path(
        base_dir,
        listener
            .get("certificate_chain")
            .and_then(toml::Value::as_str)
            .ok_or("--server-config is missing application_listener.certificate_chain")?,
    );
    let private_key = resolve_cfg_path(
        base_dir,
        listener
            .get("private_key")
            .and_then(toml::Value::as_str)
            .ok_or("--server-config is missing application_listener.private_key")?,
    );
    let client_ca_certificate = listener
        .get("client_ca_certificate")
        .and_then(toml::Value::as_str)
        .map(|raw| resolve_cfg_path(base_dir, raw));

    let named_db = doc
        .get("databases")
        .and_then(toml::Value::as_table)
        .and_then(|dbs| dbs.get(alias))
        .and_then(toml::Value::as_table);

    let environment = named_db
        .and_then(|db| db.get("environment"))
        .and_then(toml::Value::as_str)
        .or_else(|| server.get("environment").and_then(toml::Value::as_str))
        .unwrap_or("production")
        .to_owned();

    let primary_backup_root = if let Some(raw) = named_db
        .and_then(|db| db.get("backup_root"))
        .and_then(toml::Value::as_str)
    {
        resolve_cfg_path(base_dir, raw)
    } else if let Some(raw) = doc
        .get("maintenance")
        .and_then(toml::Value::as_table)
        .and_then(|m| m.get("backup_root"))
        .and_then(toml::Value::as_str)
    {
        resolve_cfg_path(base_dir, raw)
    } else {
        database_path
            .parent()
            .and_then(Path::parent)
            .unwrap_or(base_dir)
            .join("backups")
    };

    Ok(ParsedPrimaryServerConfig {
        environment,
        audience,
        capability_keys,
        idempotency_keys,
        certificate_chain,
        private_key,
        client_ca_certificate,
        primary_backup_root,
    })
}

fn resolve_cfg_path(base_dir: &Path, raw: &str) -> PathBuf {
    let candidate = Path::new(raw);
    if candidate.is_absolute() {
        candidate.to_path_buf()
    } else {
        base_dir.join(candidate)
    }
}

pub(crate) async fn online_storage_upgrade(
    args: OnlineStorageUpgradeArgs,
    config: &EffectiveConfig,
    environment: &dyn Environment,
) -> Terminal {
    let identity = CommandIdentity::StorageUpgrade;
    let Some(candidate_binary_os) = args.candidate_binary else {
        return local_error(
            identity,
            "invalid_input",
            "--candidate-binary is required for storage upgrade --online",
        );
    };
    let Some(server_config_os) = args.server_config else {
        return local_error(
            identity,
            "invalid_input",
            "--server-config is required for storage upgrade --online",
        );
    };
    if validate_path(&args.database_path).is_err()
        || validate_path(&candidate_binary_os).is_err()
        || validate_path(&server_config_os).is_err()
    {
        return local_error(identity, "path_invalid", "an input path is invalid");
    }

    let database_path = match fs::canonicalize(Path::new(&args.database_path)) {
        Ok(p) => p,
        Err(_) => Path::new(&args.database_path).to_path_buf(),
    };
    let candidate_binary = Path::new(&candidate_binary_os);
    if !candidate_binary.is_file() {
        return local_error(
            identity,
            "candidate_binary_missing",
            "--candidate-binary does not point to an existing executable file",
        );
    }
    let server_config_path = match fs::canonicalize(Path::new(&server_config_os)) {
        Ok(p) => p,
        Err(_) => {
            return local_error(
                identity,
                "server_config_missing",
                "--server-config does not point to an existing configuration file",
            );
        }
    };
    let mut parsed_server = match parse_primary_server_config(
        &server_config_path,
        &database_path,
        config.database.as_str(),
    ) {
        Ok(parsed) => parsed,
        Err(msg) => return local_error(identity, "server_config_invalid", msg),
    };
    // The daemon lets `RIFFDB_BACKUP_ROOT` override the config file's backup
    // root (and requires it to be absolute); resolve it the same way so the
    // owner lock probed and the promotion receipts installed are the daemon's.
    let config_backup_root = parsed_server.primary_backup_root.clone();
    if let Some(root) = environment.value("RIFFDB_BACKUP_ROOT") {
        let root = PathBuf::from(root);
        if !root.is_absolute() || validate_path(root.as_os_str()).is_err() {
            return local_error(
                identity,
                "backup_root_invalid",
                "RIFFDB_BACKUP_ROOT must be an absolute path",
            );
        }
        parsed_server.primary_backup_root = root;
    }

    let Some(primary_tls) = &config.tls else {
        return local_error(
            identity,
            "tls_required",
            "online storage upgrade requires an https:// endpoint and verified TLS trust root",
        );
    };
    let Some(trust_root) = primary_tls.explicit_trust_root() else {
        return local_error(
            identity,
            "tls_trust_root_required",
            "online storage upgrade requires an explicit --tls-trust-root PEM file",
        );
    };

    let metadata = match normal_credential(config, environment) {
        Ok(cred) => cred.metadata,
        Err(_) => {
            return local_error(
                identity,
                "credential_required",
                "an operator credential with replication administration authority is required",
            );
        }
    };

    let Some(db_parent) = database_path.parent() else {
        return local_error(
            identity,
            "path_invalid",
            "database_path has no parent directory",
        );
    };
    let Some(db_file_name) = database_path.file_name() else {
        return local_error(identity, "path_invalid", "database_path has no file name");
    };
    let Some(db_file_name_str) = db_file_name.to_str() else {
        return local_error(
            identity,
            "path_invalid",
            "database_path file name is not valid UTF-8",
        );
    };
    let db_lock_path = db_parent.join(format!("{STAGE_LOCK_PREFIX}{db_file_name_str}"));
    let _db_upgrade_lock = match try_acquire_exclusive_lock_0600(&db_lock_path) {
        ExclusiveLockAttempt::Acquired(file) => file,
        ExclusiveLockAttempt::Contended => {
            return local_error(
                identity,
                "online_upgrade_in_progress",
                "another online storage upgrade is already running for this database",
            );
        }
        ExclusiveLockAttempt::IoError => {
            return local_error(
                identity,
                "stage_lock_failed",
                "failed to acquire exclusive per-database online upgrade lock",
            );
        }
    };

    let predecessor_expectation = PredecessorExpectation {
        server_config: &server_config_path,
        backup_root: &parsed_server.primary_backup_root,
        config_backup_root: &config_backup_root,
    };
    // Fail before any staging, fencing, or signalling when the named pid is not
    // this database's riffdbd or runs with another backup root.
    if let Some(pid) = args.predecessor_pid
        && let Err(error) = verify_predecessor_pid(pid, predecessor_expectation)
    {
        return error.terminal(identity);
    }
    if let Some(scope) = args.predecessor_systemd
        && let Err(error) = verify_predecessor_systemd_unit(scope, predecessor_expectation)
    {
        return error.terminal(identity);
    }

    // F-09 / F-49: Before reading the predecessor journal (which may already
    // have been moved into `retained_dir` during an interrupted swap), scan
    // for an existing resumable swap journal or promoted-stopped stage for
    // this database and resume completion idempotently.
    if let Some(resumed) = try_resume_interrupted_online_upgrade_swap(
        identity,
        db_parent,
        &database_path,
        db_file_name_str,
        &parsed_server.primary_backup_root,
        PredecessorStopRequest {
            expected: predecessor_expectation,
            pid: args.predecessor_pid,
            systemd: args.predecessor_systemd,
        },
    )
    .await
    {
        return resumed;
    }

    let database_id_typed = match riffdb_storage_redb::read_live_journal_database_id(&database_path)
    {
        Ok(id) => id,
        Err(_) => {
            return local_error(
                identity,
                "journal_unavailable",
                "failed to read live database identity from the predecessor journal",
            );
        }
    };
    let database_id_str = database_id_typed.to_string();
    let database_id_bytes = database_id_typed.into_bytes().to_vec();

    let mut primary_client = match connect_client(config).await {
        Ok(client) => client,
        Err(error) => return client_error(identity, &error),
    };

    let health_req_id = match next_req_id() {
        Ok(id) => id,
        Err(error) => return client_error(identity, &error),
    };
    let initial_health = match primary_client
        .health(
            v1::HealthRequest {
                request_id: Some(health_req_id),
            },
            &metadata,
        )
        .await
    {
        Ok(resp) => resp,
        Err(error) => return client_error(identity, &error),
    };
    let Some(v1::health_response::Result::Authenticated(auth_health)) =
        initial_health.result.as_ref()
    else {
        return local_error(
            identity,
            "authenticated_health_required",
            "primary Health response omitted authenticated replication state",
        );
    };
    let history_incarnation = auth_health.history_incarnation;
    if history_incarnation == 0 {
        return local_error(
            identity,
            "invalid_history_incarnation",
            "primary reported invalid history_incarnation 0",
        );
    }
    let initial_primary_seq = extract_primary_app_seq(&initial_health);

    let stage_token_id = match generate_request_id() {
        Ok(id) => id.into_bytes(),
        Err(error) => {
            return client_error(identity, &ClientError::IdentifierGeneration(error));
        }
    };
    let hold_bytes = match generate_request_id() {
        Ok(id) => id.into_bytes(),
        Err(error) => {
            return client_error(identity, &ClientError::IdentifierGeneration(error));
        }
    };
    let stage_hex = encode_hex(&stage_token_id);
    let hold_id_hex = encode_hex(&hold_bytes);

    sweep_orphaned_online_upgrade_stages(
        db_parent,
        db_file_name_str,
        &database_id_str,
        &mut primary_client,
        &metadata,
    )
    .await;

    let stage_dir = db_parent.join(format!("{STAGE_DIR_PREFIX}{db_file_name_str}-{stage_hex}"));
    let stage_data_dir = stage_dir.join("data");
    let stage_backups_dir = stage_dir.join("backups");
    let stage_projections_dir = stage_dir.join("projections");
    let retained_predecessor_dir = stage_dir.join("predecessor-retained");
    for dir in [
        &stage_dir,
        &stage_data_dir,
        &stage_backups_dir,
        &stage_projections_dir,
        &retained_predecessor_dir,
    ] {
        if create_private_dir(dir).is_err() {
            let _ = fs::remove_dir_all(&stage_dir);
            return local_error(
                identity,
                "stage_directory_failed",
                "failed to create private online upgrade staging directory",
            );
        }
    }

    let _stage_owner_lock =
        match try_acquire_exclusive_lock_0600(&stage_dir.join(STAGE_OWNER_LOCK_FILE)) {
            ExclusiveLockAttempt::Acquired(file) => file,
            ExclusiveLockAttempt::Contended | ExclusiveLockAttempt::IoError => {
                let _ = fs::remove_dir_all(&stage_dir);
                return local_error(
                    identity,
                    "stage_lock_failed",
                    "failed to acquire stage ownership lock",
                );
            }
        };

    let stage_db_path = stage_data_dir.join(db_file_name);

    // Mint a dedicated short-lived service capability carrying ReplicateChangelog.
    let repl_cap_id = match generate_capability_id() {
        Ok(id) => id.into_bytes().to_vec(),
        Err(error) => {
            let _ = fs::remove_dir_all(&stage_dir);
            return client_error(identity, &ClientError::IdentifierGeneration(error));
        }
    };
    let create_cap_req = v1::CreateCapabilityRequest {
        request_id: Vec::new(),
        mode: v1::CapabilityCreateMode::Normal as i32,
        capability_id: repl_cap_id,
        principal_id: format!("online-upgrade-stage-{}", &stage_hex[..12]),
        actor_kind: v1::ActorKind::Service as i32,
        requested_lifetime_seconds: 3600,
        audiences: vec![parsed_server.audience.clone()],
        grant: Some(v1::CapabilityGrant {
            tenant_scope: Some(v1::TenantScope {
                scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
            }),
            partition_scope: Some(v1::PartitionScope {
                scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
            }),
            permissions: vec![v1::CapabilityPermission {
                permission: Some(v1::capability_permission::Permission::ReplicateChangelog(
                    v1::Unit {},
                )),
            }],
            field_visibility: Vec::new(),
            max_scan_rows: 100,
            approval_required: Vec::new(),
            row_policy: None,
            export: None,
            reimport: None,
            vector_inspection: None,
        }),
    };
    let Ok(cap_template) = NormalCapabilityCreateTemplate::new(create_cap_req) else {
        let _ = fs::remove_dir_all(&stage_dir);
        return local_error(
            identity,
            "capability_template_invalid",
            "failed to construct stage replication capability request",
        );
    };
    let Some(attempts) = AttemptBudget::new(config.max_attempts.clamp(1, 5)) else {
        let _ = fs::remove_dir_all(&stage_dir);
        return local_error(
            identity,
            "attempt_budget_invalid",
            "failed to resolve retry attempt budget",
        );
    };
    let mut cap_resp = match primary_client
        .create_capability_with_retry(&cap_template, attempts, &metadata)
        .await
    {
        Ok(resp) => resp,
        Err(error) => {
            let _ = fs::remove_dir_all(&stage_dir);
            return client_error(identity, &error);
        }
    };
    let Some((_, Some(bearer_token))) = take_normal_create_disposition(&mut cap_resp) else {
        let _ = fs::remove_dir_all(&stage_dir);
        return local_error(
            identity,
            "capability_token_missing",
            "primary did not return a bearer token for stage replication",
        );
    };
    let repl_cred_path = stage_dir.join("replicate.credential");
    let repl_cred_os = repl_cred_path.as_os_str().to_owned();
    if retain_normal_token(&repl_cred_os, bearer_token).is_err() {
        let _ = fs::remove_dir_all(&stage_dir);
        return local_error(
            identity,
            "credential_retention_failed",
            "failed to write protected stage replication credential",
        );
    }

    // Register the loopback stage follower on the live primary.
    let target_selection = v1::ReplicationFollowerTarget {
        database_id: database_id_bytes,
        history_incarnation,
        leadership_epoch: args.leadership_epoch.get(),
        hold_id: hold_bytes.to_vec(),
    };
    let reg_req_id = match next_req_id() {
        Ok(id) => id,
        Err(error) => {
            let _ = fs::remove_dir_all(&stage_dir);
            return client_error(identity, &error);
        }
    };
    let reg_resp = match primary_client
        .register_follower(
            v1::RegisterFollowerRequest {
                request_id: reg_req_id,
                target: Some(target_selection.clone()),
                hold_budget_sequences: 1_000_000,
                expires_at_application_sequence: None,
            },
            &metadata,
        )
        .await
    {
        Ok(resp) => resp,
        Err(error) => {
            let _ = fs::remove_dir_all(&stage_dir);
            return client_error(identity, &error);
        }
    };
    let registration_generation = match reg_resp.result {
        Some(v1::register_follower_response::Result::Receipt(receipt)) => {
            receipt.registration_generation
        }
        _ => {
            let _ = fs::remove_dir_all(&stage_dir);
            return local_error(
                identity,
                "follower_registration_refused",
                "primary refused stage follower registration",
            );
        }
    };
    let stage_meta_path = stage_dir.join(STAGE_META_FILE);
    if write_stage_meta(
        &stage_meta_path,
        &OnlineUpgradeStageMetaV1 {
            database_id: database_id_str.clone(),
            database_file_name: Some(db_file_name_str.to_owned()),
            history_incarnation,
            leadership_epoch: args.leadership_epoch.get(),
            hold_id: hold_id_hex.clone(),
            registration_generation,
            stage_pid: None,
            fence_operation_id: None,
            promote_operation_id: None,
            fence_submitted: false,
            final_application_sequence: None,
            observed_phase: Some("pre_fence".to_owned()),
            promotion_started: false,
            promoted: false,
        },
    )
    .is_err()
    {
        abort_pre_fence_stage(
            None,
            &mut primary_client,
            &metadata,
            &target_selection,
            registration_generation,
            &stage_dir,
        )
        .await;
        return local_error(
            identity,
            "stage_meta_write_failed",
            "failed to persist stage metadata before spawning candidate follower",
        );
    }

    let Ok(stage_port) = reserve_loopback_port() else {
        abort_pre_fence_stage(
            None,
            &mut primary_client,
            &metadata,
            &target_selection,
            registration_generation,
            &stage_dir,
        )
        .await;
        return local_error(
            identity,
            "loopback_port_unavailable",
            "failed to reserve an ephemeral loopback port for stage follower",
        );
    };
    let stage_endpoint = format!("https://127.0.0.1:{stage_port}");
    let stage_cfg_path = stage_dir.join("follower.toml");
    let stage_toml = render_stage_follower_toml(
        &stage_db_path,
        &stage_backups_dir,
        &stage_projections_dir,
        stage_port,
        &parsed_server,
        &config.endpoint,
        trust_root.as_path(),
        &primary_tls.expected_server_identity().as_str(),
        &repl_cred_path,
        config.database.as_str(),
        &database_id_str,
        history_incarnation,
        args.leadership_epoch.get(),
        &hold_id_hex,
    );
    if write_protected_0600(&stage_cfg_path, stage_toml.as_bytes()).is_err() {
        abort_pre_fence_stage(
            None,
            &mut primary_client,
            &metadata,
            &target_selection,
            registration_generation,
            &stage_dir,
        )
        .await;
        return local_error(
            identity,
            "stage_config_write_failed",
            "failed to write protected stage follower configuration",
        );
    }

    let mut stage_daemon = match StageDaemon::spawn(candidate_binary, &stage_cfg_path) {
        Ok(daemon) => daemon,
        Err(_) => {
            abort_pre_fence_stage(
                None,
                &mut primary_client,
                &metadata,
                &target_selection,
                registration_generation,
                &stage_dir,
            )
            .await;
            return local_error(
                identity,
                "candidate_spawn_failed",
                "failed to spawn --candidate-binary in follower mode",
            );
        }
    };
    if write_stage_meta(
        &stage_meta_path,
        &OnlineUpgradeStageMetaV1 {
            database_id: database_id_str.clone(),
            database_file_name: Some(db_file_name_str.to_owned()),
            history_incarnation,
            leadership_epoch: args.leadership_epoch.get(),
            hold_id: hold_id_hex.clone(),
            registration_generation,
            stage_pid: stage_daemon.pid(),
            fence_operation_id: None,
            promote_operation_id: None,
            fence_submitted: false,
            final_application_sequence: None,
            observed_phase: Some("catching_up".to_owned()),
            promotion_started: false,
            promoted: false,
        },
    )
    .is_err()
    {
        abort_pre_fence_stage(
            Some(&mut stage_daemon),
            &mut primary_client,
            &metadata,
            &target_selection,
            registration_generation,
            &stage_dir,
        )
        .await;
        return local_error(
            identity,
            "stage_meta_write_failed",
            "failed to persist stage daemon PID in stage metadata",
        );
    }
    if let Err(reason) = stage_daemon.wait_ready().await {
        abort_pre_fence_stage(
            Some(&mut stage_daemon),
            &mut primary_client,
            &metadata,
            &target_selection,
            registration_generation,
            &stage_dir,
        )
        .await;
        return local_error(identity, "candidate_startup_failed", reason);
    }

    let Ok(follower_effective) =
        build_stage_client_config(config, primary_tls, trust_root, &stage_endpoint)
    else {
        abort_pre_fence_stage(
            Some(&mut stage_daemon),
            &mut primary_client,
            &metadata,
            &target_selection,
            registration_generation,
            &stage_dir,
        )
        .await;
        return local_error(
            identity,
            "stage_tls_invalid",
            "failed to construct verified TLS client configuration for stage follower",
        );
    };
    let mut follower_client = match connect_client(&follower_effective).await {
        Ok(client) => client,
        Err(error) => {
            if stage_daemon
                .exited_within(STAGE_EXIT_OBSERVATION_TIMEOUT)
                .await
            {
                abort_pre_fence_stage(
                    Some(&mut stage_daemon),
                    &mut primary_client,
                    &metadata,
                    &target_selection,
                    registration_generation,
                    &stage_dir,
                )
                .await;
                return local_error(
                    identity,
                    "stage_daemon_exited",
                    "stage candidate follower exited unexpectedly before catch-up verification",
                );
            }
            abort_pre_fence_stage(
                Some(&mut stage_daemon),
                &mut primary_client,
                &metadata,
                &target_selection,
                registration_generation,
                &stage_dir,
            )
            .await;
            return client_error(identity, &error);
        }
    };

    // Wait for Changelog V3 bootstrap + live delta catch-up within max_cutover_lag.
    let catchup_deadline = Instant::now() + STAGE_CATCHUP_TIMEOUT;
    let mut observed_polls = 0_u32;
    loop {
        tokio::time::sleep(Duration::from_millis(45)).await;
        if stage_daemon.has_exited() {
            abort_pre_fence_stage(
                Some(&mut stage_daemon),
                &mut primary_client,
                &metadata,
                &target_selection,
                registration_generation,
                &stage_dir,
            )
            .await;
            return local_error(
                identity,
                "stage_daemon_exited",
                "stage candidate follower exited unexpectedly during online catch-up",
            );
        }
        observed_polls = observed_polls.saturating_add(1);
        let Ok(p_req) = next_req_id() else { break };
        let Ok(f_req) = next_req_id() else { break };
        let Ok(p_health) = primary_client
            .health(
                v1::HealthRequest {
                    request_id: Some(p_req),
                },
                &metadata,
            )
            .await
        else {
            if Instant::now() >= catchup_deadline {
                abort_pre_fence_stage(
                    Some(&mut stage_daemon),
                    &mut primary_client,
                    &metadata,
                    &target_selection,
                    registration_generation,
                    &stage_dir,
                )
                .await;
                return local_error(
                    identity,
                    "primary_health_failed",
                    "lost connection to primary during online stage catch-up",
                );
            }
            continue;
        };
        let Ok(f_health) = follower_client
            .health(
                v1::HealthRequest {
                    request_id: Some(f_req),
                },
                &metadata,
            )
            .await
        else {
            if stage_daemon.has_exited() {
                abort_pre_fence_stage(
                    Some(&mut stage_daemon),
                    &mut primary_client,
                    &metadata,
                    &target_selection,
                    registration_generation,
                    &stage_dir,
                )
                .await;
                return local_error(
                    identity,
                    "stage_daemon_exited",
                    "stage candidate follower exited unexpectedly during online catch-up",
                );
            }
            if Instant::now() >= catchup_deadline {
                abort_pre_fence_stage(
                    Some(&mut stage_daemon),
                    &mut primary_client,
                    &metadata,
                    &target_selection,
                    registration_generation,
                    &stage_dir,
                )
                .await;
                return local_error(
                    identity,
                    "stage_catchup_timeout",
                    "timed out waiting for stage follower health during catch-up",
                );
            }
            continue;
        };
        let p_seq = extract_primary_app_seq(&p_health);
        if let Some(f_seq) = extract_follower_applied_seq(&f_health)
            && observed_polls >= 4
            && f_seq >= initial_primary_seq
            && p_seq.saturating_sub(f_seq) <= args.max_cutover_lag
        {
            break;
        }
        if Instant::now() >= catchup_deadline {
            abort_pre_fence_stage(
                Some(&mut stage_daemon),
                &mut primary_client,
                &metadata,
                &target_selection,
                registration_generation,
                &stage_dir,
            )
            .await;
            return local_error(
                identity,
                "stage_catchup_timeout",
                "timed out waiting for stage follower to catch up within --max-cutover-lag",
            );
        }
    }

    // Coordinate RPO=0 cutover: fence primary -> drain final delta frame -> promote stage follower.
    let fence_op_id = match generate_request_id() {
        Ok(id) => id.into_bytes(),
        Err(error) => {
            abort_pre_fence_stage(
                Some(&mut stage_daemon),
                &mut primary_client,
                &metadata,
                &target_selection,
                registration_generation,
                &stage_dir,
            )
            .await;
            return client_error(identity, &ClientError::IdentifierGeneration(error));
        }
    };
    let promote_op_id = match generate_request_id() {
        Ok(id) => id.into_bytes(),
        Err(error) => {
            abort_pre_fence_stage(
                Some(&mut stage_daemon),
                &mut primary_client,
                &metadata,
                &target_selection,
                registration_generation,
                &stage_dir,
            )
            .await;
            return client_error(identity, &ClientError::IdentifierGeneration(error));
        }
    };
    let fence_req_id = match next_req_id() {
        Ok(id) => id,
        Err(error) => {
            abort_pre_fence_stage(
                Some(&mut stage_daemon),
                &mut primary_client,
                &metadata,
                &target_selection,
                registration_generation,
                &stage_dir,
            )
            .await;
            return client_error(identity, &error);
        }
    };
    let fence_op_id_hex = encode_hex(&fence_op_id);
    let promote_op_id_hex = encode_hex(&promote_op_id);
    // ADR-0359 Decision 1 (F-09): persist the exact operation journal BEFORE
    // submitting the source fence so the stage is immediately protected from
    // orphan reclamation and the operator has exact resumption identities.
    if write_stage_meta(
        &stage_meta_path,
        &OnlineUpgradeStageMetaV1 {
            database_id: database_id_str.clone(),
            database_file_name: Some(db_file_name_str.to_owned()),
            history_incarnation,
            leadership_epoch: args.leadership_epoch.get(),
            hold_id: hold_id_hex.clone(),
            registration_generation,
            stage_pid: stage_daemon.pid(),
            fence_operation_id: Some(fence_op_id_hex.clone()),
            promote_operation_id: Some(promote_op_id_hex.clone()),
            fence_submitted: true,
            final_application_sequence: None,
            observed_phase: Some("fence_submitted".to_owned()),
            promotion_started: false,
            promoted: false,
        },
    )
    .is_err()
    {
        abort_pre_fence_stage(
            Some(&mut stage_daemon),
            &mut primary_client,
            &metadata,
            &target_selection,
            registration_generation,
            &stage_dir,
        )
        .await;
        return local_error(
            identity,
            "stage_meta_write_failed",
            "failed to persist pre-fence operation journal; primary was not fenced",
        );
    }
    eprintln!(
        "online upgrade fence_operation_id={fence_op_id_hex} promote_operation_id={promote_op_id_hex} phase=fence_submitted"
    );
    let fence_resp = match primary_client
        .fence_replication_primary(
            v1::FenceReplicationPrimaryRequest {
                request_id: fence_req_id,
                operation_id: fence_op_id.to_vec(),
                target: Some(target_selection.clone()),
                registration_generation,
            },
            &metadata,
        )
        .await
    {
        Ok(resp) => resp,
        Err(error) => {
            stage_daemon.kill_and_reap();
            return client_error(identity, &error);
        }
    };
    let Some(v1::fence_replication_primary_response::Result::Receipt(fence_receipt)) =
        fence_resp.result
    else {
        abort_pre_fence_stage(
            Some(&mut stage_daemon),
            &mut primary_client,
            &metadata,
            &target_selection,
            registration_generation,
            &stage_dir,
        )
        .await;
        return local_error(
            identity,
            "primary_fence_refused",
            "primary refused cutover fence during online storage upgrade",
        );
    };
    let final_seq = extract_frontier_seq(fence_receipt.final_application_frontier.as_ref());
    let target_app_seq = final_seq.unwrap_or(0);
    let target_admin_seq = fence_receipt.administration_sequence;

    // Wait for the stage follower's live stream to drain every transaction committed before
    // `PrimaryFence` (both application AND pre-fence administration commits, `RPO = 0`).
    // Drain completes as soon as the follower reports both `applied_frontier.application >= target_app_seq`
    // and `applied_frontier.administration >= target_admin_seq` (or sustained withdrawal after
    // reaching `target_app_seq`), never breaking early on a single transient blip (F-83).
    {
        let drain_deadline = Instant::now() + STAGE_FENCE_DRAIN_TIMEOUT;
        let mut drain_state = FencedStageDrainState::default();
        loop {
            if stage_daemon.has_exited() {
                stage_daemon.kill_and_reap();
                eprintln!(
                    "online upgrade interrupted fence_operation_id={fence_op_id_hex} promote_operation_id={promote_op_id_hex} phase=fenced"
                );
                return local_error(
                    identity,
                    "stage_daemon_exited",
                    "stage candidate follower exited before draining final fenced commits; stage directory and fenced predecessor are preserved for recovery",
                );
            }
            let f_req = match next_req_id() {
                Ok(id) => id,
                Err(error) => {
                    stage_daemon.kill_and_reap();
                    return client_error(identity, &error);
                }
            };
            let health_outcome = follower_client
                .health(
                    v1::HealthRequest {
                        request_id: Some(f_req),
                    },
                    &metadata,
                )
                .await;
            if drain_state.observe(target_app_seq, target_admin_seq, &health_outcome) {
                break;
            }
            if Instant::now() >= drain_deadline {
                stage_daemon.kill_and_reap();
                eprintln!(
                    "online upgrade interrupted fence_operation_id={fence_op_id_hex} promote_operation_id={promote_op_id_hex} phase=fenced"
                );
                return local_error(
                    identity,
                    "stage_fence_drain_timeout",
                    "timed out waiting for stage follower to drain final fenced commits; stage directory and fenced predecessor are preserved for recovery",
                );
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    }

    if write_stage_meta(
        &stage_meta_path,
        &OnlineUpgradeStageMetaV1 {
            database_id: database_id_str.clone(),
            database_file_name: Some(db_file_name_str.to_owned()),
            history_incarnation,
            leadership_epoch: args.leadership_epoch.get(),
            hold_id: hold_id_hex.clone(),
            registration_generation,
            stage_pid: stage_daemon.pid(),
            fence_operation_id: Some(fence_op_id_hex.clone()),
            promote_operation_id: Some(promote_op_id_hex.clone()),
            fence_submitted: true,
            final_application_sequence: final_seq,
            observed_phase: Some("promotion_started".to_owned()),
            promotion_started: true,
            promoted: false,
        },
    )
    .is_err()
    {
        stage_daemon.kill_and_reap();
        return local_error(
            identity,
            "stage_meta_write_failed",
            "failed to persist pre-promotion stage metadata; promotion was not started",
        );
    }

    let promote_req_id = match next_req_id() {
        Ok(id) => id,
        Err(error) => {
            stage_daemon.kill_and_reap();
            return client_error(identity, &error);
        }
    };
    let promote_resp = match follower_client
        .promote_follower(
            v1::PromoteFollowerRequest {
                request_id: promote_req_id,
                operation_id: promote_op_id.to_vec(),
                fence_operation_id: fence_op_id.to_vec(),
                target: Some(target_selection),
                registration_generation,
                lossless_switchover: false,
            },
            &metadata,
        )
        .await
    {
        Ok(resp) => resp,
        Err(error) => {
            stage_daemon.kill_and_reap();
            return client_error(identity, &error);
        }
    };
    if let Err((code, message)) = validate_online_upgrade_promotion_receipt(
        &promote_resp,
        final_seq,
        fence_receipt.administration_sequence,
    ) {
        stage_daemon.kill_and_reap();
        return local_error(identity, code, message);
    }

    let meta_promoted_before_shutdown = write_stage_meta(
        &stage_meta_path,
        &OnlineUpgradeStageMetaV1 {
            database_id: database_id_str.clone(),
            database_file_name: Some(db_file_name_str.to_owned()),
            history_incarnation,
            leadership_epoch: args.leadership_epoch.get(),
            hold_id: hold_id_hex.clone(),
            registration_generation,
            stage_pid: stage_daemon.pid(),
            fence_operation_id: Some(fence_op_id_hex.clone()),
            promote_operation_id: Some(promote_op_id_hex.clone()),
            fence_submitted: true,
            final_application_sequence: final_seq,
            observed_phase: Some("promoted".to_owned()),
            promotion_started: true,
            promoted: true,
        },
    );

    drop(follower_client);
    drop(primary_client);

    if stage_daemon.shutdown_cleanly().await.is_err() {
        stage_daemon.kill_and_reap();
        return local_error(
            identity,
            "stage_shutdown_failed",
            "promoted stage daemon did not complete clean checkpoint shutdown",
        );
    }
    if meta_promoted_before_shutdown.is_err()
        || write_stage_meta(
            &stage_meta_path,
            &OnlineUpgradeStageMetaV1 {
                database_id: database_id_str.clone(),
                database_file_name: Some(db_file_name_str.to_owned()),
                history_incarnation,
                leadership_epoch: args.leadership_epoch.get(),
                hold_id: hold_id_hex.clone(),
                registration_generation,
                stage_pid: None,
                fence_operation_id: Some(fence_op_id_hex.clone()),
                promote_operation_id: Some(promote_op_id_hex.clone()),
                fence_submitted: true,
                final_application_sequence: final_seq,
                observed_phase: Some("promoted_stopped".to_owned()),
                promotion_started: true,
                promoted: true,
            },
        )
        .is_err()
    {
        return local_error(
            identity,
            "stage_meta_write_failed",
            "failed to persist promoted stage metadata after clean stage shutdown; promoted stage directory is preserved",
        );
    }

    let swap_requested = if let Some(pid) = args.predecessor_pid {
        if let Err(error) = stop_predecessor_process(pid, predecessor_expectation).await {
            return error.terminal(identity);
        }
        true
    } else if let Some(systemd_scope) = args.predecessor_systemd {
        match stop_predecessor_systemd_unit(systemd_scope, predecessor_expectation).await {
            Ok(()) => {}
            Err(PredecessorPidStopError::StopFailed) => {
                return local_error(
                    identity,
                    "predecessor_stop_failed",
                    "failed to stop systemd riffdbd.service cleanly before database swap",
                );
            }
            Err(error) => return error.terminal(identity),
        }
        true
    } else {
        false
    };

    if swap_requested {
        if let Err(error) = swap_promoted_store_into_place_journaled(
            &database_id_str,
            &fence_op_id_hex,
            &promote_op_id_hex,
            &database_path,
            &stage_db_path,
            &retained_predecessor_dir,
            &stage_backups_dir,
            &parsed_server.primary_backup_root,
        ) {
            eprintln!(
                "online upgrade interrupted fence_operation_id={fence_op_id_hex} promote_operation_id={promote_op_id_hex} phase=swapping"
            );
            return error.terminal(
                identity,
                "failed to swap promoted successor database into configured path; swap journal and predecessor artifacts remain in stage directory for resumption",
            );
        }
        let _ = write_stage_meta(
            &stage_meta_path,
            &OnlineUpgradeStageMetaV1 {
                database_id: database_id_str.clone(),
                database_file_name: Some(db_file_name_str.to_owned()),
                history_incarnation,
                leadership_epoch: args.leadership_epoch.get(),
                hold_id: hold_id_hex.clone(),
                registration_generation,
                stage_pid: None,
                fence_operation_id: Some(fence_op_id_hex),
                promote_operation_id: Some(promote_op_id_hex),
                fence_submitted: true,
                final_application_sequence: final_seq,
                observed_phase: Some("completed".to_owned()),
                promotion_started: true,
                promoted: true,
            },
        );
        return success(
            identity,
            "upgraded_online",
            &OnlineStorageUpgradeView {
                status: "upgraded_online",
                database_id: database_id_str,
                history_incarnation: (history_incarnation + 1).to_string(),
                promoted_database_path: database_path.display().to_string(),
                retained_predecessor_dir: Some(retained_predecessor_dir.display().to_string()),
                final_application_sequence: final_seq.map(|s| s.to_string()),
            },
        );
    }

    success(
        identity,
        "upgraded_online",
        &OnlineStorageUpgradeView {
            status: "upgraded_online",
            database_id: database_id_str,
            history_incarnation: (history_incarnation + 1).to_string(),
            promoted_database_path: stage_db_path.display().to_string(),
            retained_predecessor_dir: None,
            final_application_sequence: final_seq.map(|s| s.to_string()),
        },
    )
}

async fn connect_client(config: &EffectiveConfig) -> Result<RiffDbClient, ClientError> {
    if let Some(tls) = &config.tls {
        return RiffDbClient::connect_verified_tls(tls).await;
    }
    let endpoint = config
        .endpoint
        .parse()
        .map_err(|_| ClientError::ConnectionFailure)?;
    RiffDbClient::connect(endpoint).await
}

fn build_stage_client_config(
    base: &EffectiveConfig,
    primary_tls: &TlsClientConfig,
    trust_root: &ProtectedFilePath,
    stage_endpoint: &str,
) -> Result<EffectiveConfig, ()> {
    let endpoint = CanonicalHttpsEndpoint::parse(stage_endpoint).map_err(|_| ())?;
    let identity = TlsServerIdentity::parse("127.0.0.1").map_err(|_| ())?;
    let mut tls = TlsClientConfig::new(
        endpoint,
        trust_root.clone(),
        identity,
        primary_tls.connect_timeout(),
        primary_tls.keepalive_interval(),
        primary_tls.max_pool_connections(),
        primary_tls.max_streams_per_connection(),
    )
    .map_err(|_| ())?;
    if let Some(client_id) = primary_tls.client_identity() {
        tls = tls
            .with_client_identity(client_id.clone())
            .map_err(|_| ())?;
    }
    let mut cloned = base.clone();
    cloned.endpoint = stage_endpoint.to_owned();
    cloned.tls = Some(tls);
    Ok(cloned)
}

fn next_req_id() -> Result<Vec<u8>, ClientError> {
    generate_request_id()
        .map(|id| id.into_bytes().to_vec())
        .map_err(ClientError::IdentifierGeneration)
}

fn extract_primary_app_seq(health: &v1::HealthResponse) -> u64 {
    let Some(v1::health_response::Result::Authenticated(auth)) = health.result.as_ref() else {
        return 0;
    };
    auth.components
        .iter()
        .find(|c| {
            v1::HealthComponentKind::try_from(c.component)
                == Ok(v1::HealthComponentKind::Replication)
        })
        .and_then(|c| c.replication.as_ref())
        .and_then(|r| r.applied_frontier.as_ref())
        .and_then(|f| extract_frontier_seq(f.application.as_ref()))
        .unwrap_or(0)
}

fn extract_follower_applied_seq(health: &v1::HealthResponse) -> Option<u64> {
    extract_follower_applied_frontiers(health).map(|(app_seq, _)| app_seq)
}

fn extract_follower_applied_frontiers(health: &v1::HealthResponse) -> Option<(u64, u64)> {
    let v1::health_response::Result::Authenticated(auth) = health.result.as_ref()? else {
        return None;
    };
    let component = auth.components.iter().find(|c| {
        v1::HealthComponentKind::try_from(c.component) == Ok(v1::HealthComponentKind::Replication)
    })?;
    let repl = component.replication.as_ref()?;
    if v1::ReplicationRole::try_from(repl.role) != Ok(v1::ReplicationRole::Follower) {
        return None;
    }
    let app_seq = repl
        .applied_frontier
        .as_ref()
        .and_then(|f| extract_frontier_seq(f.application.as_ref()))
        .unwrap_or(0);
    let admin_seq = repl
        .applied_frontier
        .as_ref()
        .and_then(|f| extract_frontier_seq(f.administration.as_ref()))
        .unwrap_or(0);
    Some((app_seq, admin_seq))
}

fn extract_frontier_seq(frontier: Option<&v1::FrontierPosition>) -> Option<u64> {
    match frontier?.position.as_ref()? {
        v1::frontier_position::Position::BeforeFirst(_) => Some(0),
        v1::frontier_position::Position::AppliedThrough(seq) => Some(*seq),
    }
}

#[allow(clippy::too_many_arguments)]
fn render_stage_follower_toml(
    stage_db_path: &Path,
    stage_backups_dir: &Path,
    stage_projections_dir: &Path,
    stage_port: u16,
    primary: &ParsedPrimaryServerConfig,
    primary_endpoint: &str,
    trust_root: &Path,
    primary_server_name: &str,
    repl_cred_path: &Path,
    database_alias: &str,
    database_id: &str,
    history_incarnation: u64,
    leadership_epoch: u64,
    hold_id: &str,
) -> String {
    let mut out = format!(
        "[server]\ndatabase = {:?}\nenvironment = {:?}\naudience = {:?}\ncapability_keys = {:?}\nidempotency_keys = {:?}\n\n[server.application_listener]\nmode = \"direct_tls\"\nlisten = \"127.0.0.1:{stage_port}\"\npublic_endpoint = \"https://127.0.0.1:{stage_port}\"\ncertificate_chain = {:?}\nprivate_key = {:?}\n",
        stage_db_path.display().to_string(),
        primary.environment,
        primary.audience,
        primary.capability_keys.display().to_string(),
        primary.idempotency_keys.display().to_string(),
        primary.certificate_chain.display().to_string(),
        primary.private_key.display().to_string(),
    );
    if let Some(client_ca) = &primary.client_ca_certificate {
        out.push_str(&format!(
            "client_ca_certificate = {:?}\n",
            client_ca.display().to_string()
        ));
    }
    out.push_str(&format!(
        "\n[maintenance]\nbackup_root = {:?}\nprojections_root = {:?}\n\n[server.replication_source]\nendpoint = {:?}\ntrust_root = {:?}\nserver_name = {:?}\ncredential_file = {:?}\ndatabase = {:?}\ndatabase_id = {:?}\nhistory_incarnation = {history_incarnation}\nleadership_epoch = {leadership_epoch}\nhold_id = {:?}\n",
        stage_backups_dir.display().to_string(),
        stage_projections_dir.display().to_string(),
        primary_endpoint,
        trust_root.display().to_string(),
        primary_server_name,
        repl_cred_path.display().to_string(),
        database_alias,
        database_id,
        hold_id,
    ));
    out
}

struct StageDaemon {
    stdin: Option<ChildStdin>,
    child: Option<Child>,
    ready_rx: Receiver<io::Result<String>>,
    stdout_join: Option<JoinHandle<()>>,
    stderr_join: Option<JoinHandle<String>>,
}

impl StageDaemon {
    fn spawn(binary: &Path, config: &Path) -> io::Result<Self> {
        let mut child = ProcessCommand::new(binary)
            // The stage follower must use its own stage config's roots, not the
            // primary's overrides inherited from this command's environment.
            .env_remove("RIFFDB_BACKUP_ROOT")
            .arg("--config")
            .arg(config)
            .arg("--mode")
            .arg("follower")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| io::Error::other("missing stdin"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| io::Error::other("missing stdout"))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| io::Error::other("missing stderr"))?;
        let (tx, ready_rx) = mpsc::sync_channel(1);
        let stdout_join = thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            let res = reader
                .by_ref()
                .take(4096)
                .read_line(&mut line)
                .map(|_| line.trim_end().to_owned());
            let _ = tx.send(res);
            let mut sink = [0_u8; 1024];
            while matches!(reader.read(&mut sink), Ok(n) if n > 0) {}
        });
        let stderr_join = thread::spawn(move || {
            let mut buf = String::new();
            let _ = stderr
                .take(MAX_SUBPROCESS_OUTPUT_BYTES as u64)
                .read_to_string(&mut buf);
            buf
        });
        Ok(Self {
            stdin: Some(stdin),
            child: Some(child),
            ready_rx,
            stdout_join: Some(stdout_join),
            stderr_join: Some(stderr_join),
        })
    }

    async fn wait_ready(&mut self) -> Result<(), &'static str> {
        let deadline = Instant::now() + STAGE_READY_TIMEOUT;
        loop {
            match self.ready_rx.try_recv() {
                Ok(Ok(line)) if line.starts_with(STAGE_READY_PREFIX) => return Ok(()),
                Ok(_) | Err(mpsc::TryRecvError::Disconnected) => {
                    let detail = self
                        .stderr_join
                        .take()
                        .and_then(|h| h.join().ok())
                        .unwrap_or_default();
                    return Err(if detail.trim().is_empty() {
                        "candidate follower exited before reporting readiness"
                    } else {
                        "candidate follower failed startup preflight or replication bootstrap"
                    });
                }
                Err(mpsc::TryRecvError::Empty) => {
                    if Instant::now() >= deadline {
                        return Err("timed out waiting for candidate follower readiness");
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            }
        }
    }

    async fn shutdown_cleanly(&mut self) -> Result<(), ()> {
        if let Some(mut stdin) = self.stdin.take() {
            let _ = stdin.write_all(b"shutdown\n");
            let _ = stdin.flush();
        }
        let Some(mut child) = self.child.take() else {
            return Err(());
        };
        let deadline = Instant::now() + STAGE_SHUTDOWN_TIMEOUT;
        loop {
            match child.try_wait() {
                Ok(Some(status)) if status.success() => break,
                Ok(Some(_)) | Err(_) => return Err(()),
                Ok(None) => {
                    if Instant::now() >= deadline {
                        let _ = child.kill();
                        let _ = child.wait();
                        return Err(());
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            }
        }
        if let Some(h) = self.stdout_join.take() {
            let _ = h.join();
        }
        if let Some(h) = self.stderr_join.take() {
            let _ = h.join();
        }
        Ok(())
    }

    fn pid(&self) -> Option<u32> {
        self.child.as_ref().map(Child::id)
    }

    fn has_exited(&mut self) -> bool {
        let Some(child) = self.child.as_mut() else {
            return true;
        };
        !matches!(child.try_wait(), Ok(None))
    }

    /// Whether the daemon has exited, waiting at most `bound` for a dying
    /// process to become reapable. The wait is driven by `SIGCHLD`, which the
    /// kernel raises exactly when a child becomes reapable; the subscription
    /// precedes the first reap attempt so an exit between the two is not lost.
    async fn exited_within(&mut self, bound: Duration) -> bool {
        let Ok(mut child_exits) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::child())
        else {
            return self.has_exited();
        };
        let deadline = tokio::time::Instant::now() + bound;
        loop {
            if self.has_exited() {
                return true;
            }
            match tokio::time::timeout_at(deadline, child_exits.recv()).await {
                Ok(Some(())) => {}
                Ok(None) | Err(_) => return self.has_exited(),
            }
        }
    }

    fn kill_and_reap(&mut self) {
        self.stdin.take();
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn write_stage_meta(path: &Path, meta: &OnlineUpgradeStageMetaV1) -> io::Result<()> {
    let bytes = serde_json::to_vec(meta).map_err(|_| io::Error::other("serialize stage meta"))?;
    let tmp_path = with_sidecar_suffix(path, ".tmp");
    write_protected_0600(&tmp_path, &bytes)?;
    fs::rename(&tmp_path, path)?;
    if let Some(parent) = path.parent() {
        sync_directory(parent)?;
    }
    Ok(())
}

async fn abort_pre_fence_stage(
    stage_daemon: Option<&mut StageDaemon>,
    primary_client: &mut RiffDbClient,
    metadata: &CallMetadata,
    target: &v1::ReplicationFollowerTarget,
    registration_generation: u64,
    stage_dir: &Path,
) {
    if let Some(daemon) = stage_daemon {
        daemon.kill_and_reap();
    }
    retire_stage_follower_best_effort(primary_client, metadata, target, registration_generation)
        .await;
    let _ = fs::remove_dir_all(stage_dir);
}

async fn retire_stage_follower_best_effort(
    primary_client: &mut RiffDbClient,
    metadata: &CallMetadata,
    target: &v1::ReplicationFollowerTarget,
    registration_generation: u64,
) {
    if registration_generation == 0 {
        return;
    }
    let Ok(req_id) = next_req_id() else {
        return;
    };
    let _ = primary_client
        .retire_follower(
            v1::RetireFollowerRequest {
                request_id: req_id,
                target: Some(target.clone()),
                registration_generation,
            },
            metadata,
        )
        .await;
}

enum ExclusiveLockAttempt {
    Acquired(fs::File),
    Contended,
    IoError,
}

fn try_acquire_exclusive_lock_0600(path: &Path) -> ExclusiveLockAttempt {
    let Ok(file) = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .mode(0o600)
        .open(path)
    else {
        return ExclusiveLockAttempt::IoError;
    };
    match file.try_lock() {
        Ok(()) => ExclusiveLockAttempt::Acquired(file),
        Err(fs::TryLockError::WouldBlock) => ExclusiveLockAttempt::Contended,
        Err(fs::TryLockError::Error(_)) => ExclusiveLockAttempt::IoError,
    }
}

enum StageDirDatabaseMatch {
    CurrentDatabaseScoped,
    LegacyUnscoped,
    DifferentOrUnrecognized,
}

fn classify_stage_dir_for_database(dir_name: &str, db_file_name: &str) -> StageDirDatabaseMatch {
    let Some(rest) = dir_name.strip_prefix(STAGE_DIR_PREFIX) else {
        return StageDirDatabaseMatch::DifferentOrUnrecognized;
    };
    if decode_hex_16(rest).is_some() {
        return StageDirDatabaseMatch::LegacyUnscoped;
    }
    if rest.len() > 33 && rest.as_bytes()[rest.len() - 33] == b'-' {
        let hex_suffix = &rest[rest.len() - 32..];
        let db_prefix = &rest[..rest.len() - 33];
        if decode_hex_16(hex_suffix).is_some() && db_prefix == db_file_name {
            return StageDirDatabaseMatch::CurrentDatabaseScoped;
        }
    }
    StageDirDatabaseMatch::DifferentOrUnrecognized
}

enum StageOwnerLockProbe {
    Unlocked(Option<fs::File>),
    HeldOrUnverifiable,
}

fn try_lock_stage_owner_if_present(stage_dir: &Path) -> StageOwnerLockProbe {
    let lock_path = stage_dir.join(STAGE_OWNER_LOCK_FILE);
    let Ok(file) = OpenOptions::new().read(true).write(true).open(&lock_path) else {
        if lock_path.exists() {
            return StageOwnerLockProbe::HeldOrUnverifiable;
        }
        return StageOwnerLockProbe::Unlocked(None);
    };
    match file.try_lock() {
        Ok(()) => StageOwnerLockProbe::Unlocked(Some(file)),
        Err(fs::TryLockError::WouldBlock | fs::TryLockError::Error(_)) => {
            StageOwnerLockProbe::HeldOrUnverifiable
        }
    }
}

fn has_external_promotion_or_ambiguous_stage_markers(stage_dir: &Path) -> bool {
    let promo_dir = stage_dir.join("backups/.maintenance/replication_promotion");
    match fs::symlink_metadata(&promo_dir) {
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Ok(_) | Err(_) => return true,
    }
    let stage_data_dir = stage_dir.join("data");
    match fs::read_dir(&stage_data_dir) {
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(_) => return true,
        Ok(mut entries) => {
            for _ in 0..MAX_STAGE_SWEEP_DIRS {
                match entries.next() {
                    None => return false,
                    Some(Err(_)) => return true,
                    Some(Ok(entry)) => {
                        let name = entry.file_name();
                        let name_lossy = name.to_string_lossy();
                        if name_lossy.ends_with("replication-role-state-v1.json")
                            || name_lossy.contains("replication-role-state-v1.json.")
                        {
                            return true;
                        }
                    }
                }
            }
            if entries.next().is_some() {
                return true;
            }
        }
    }
    false
}

async fn sweep_orphaned_online_upgrade_stages(
    db_parent: &Path,
    db_file_name: &str,
    expected_database_id: &str,
    primary_client: &mut RiffDbClient,
    metadata: &CallMetadata,
) {
    let Ok(entries) = fs::read_dir(db_parent) else {
        return;
    };
    for entry in entries.take(MAX_STAGE_SWEEP_DIRS).flatten() {
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        if !file_type.is_dir() {
            continue;
        }
        let file_name = entry.file_name();
        let Some(name_str) = file_name.to_str() else {
            continue;
        };
        let dir_match = classify_stage_dir_for_database(name_str, db_file_name);
        if matches!(dir_match, StageDirDatabaseMatch::DifferentOrUnrecognized) {
            continue;
        }
        let dir = entry.path();
        let retained_dir = dir.join("predecessor-retained");
        match fs::symlink_metadata(&retained_dir) {
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Ok(meta) if meta.file_type().is_dir() => match fs::read_dir(&retained_dir) {
                Ok(mut iter) => {
                    if iter.next().is_some() {
                        // Never remove a stage directory that retained predecessor files.
                        continue;
                    }
                }
                Err(_) => continue,
            },
            Ok(_) | Err(_) => continue,
        }
        // Never sweep an active stage whose owning upgrade process still holds its lock!
        let _owner_lock = match try_lock_stage_owner_if_present(&dir) {
            StageOwnerLockProbe::Unlocked(guard) => guard,
            StageOwnerLockProbe::HeldOrUnverifiable => continue,
        };
        let meta_path = dir.join(STAGE_META_FILE);
        let parsed_meta = fs::File::open(&meta_path).ok().and_then(|mut meta_file| {
            let mut raw = Vec::new();
            std::io::Read::by_ref(&mut meta_file)
                .take(MAX_STAGE_META_BYTES + 1)
                .read_to_end(&mut raw)
                .ok()?;
            if (raw.len() as u64) > MAX_STAGE_META_BYTES {
                return None;
            }
            serde_json::from_slice::<OnlineUpgradeStageMetaV1>(&raw).ok()
        });
        let Some(meta) = parsed_meta else {
            // Missing, unreadable, or corrupt `stage-meta.json` is ambiguous state; preserve it.
            continue;
        };
        if meta.fence_submitted || meta.promoted || meta.promotion_started {
            // ADR-0359 Decision 1: never sweep a stage once fence submission can
            // have occurred, or once promotion has started or completed!
            continue;
        }
        if dir.join(SWAP_JOURNAL_FILE).exists() {
            // Never sweep a stage carrying a durable swap journal!
            continue;
        }
        if meta.database_id != expected_database_id {
            continue;
        }
        if meta
            .database_file_name
            .as_deref()
            .is_some_and(|recorded_name| recorded_name != db_file_name)
        {
            continue;
        }
        if has_external_promotion_or_ambiguous_stage_markers(&dir) {
            // Preserve stages with external promotion receipts, role-state files, or unreadable dirs!
            continue;
        }
        if let Some(pid) = meta.stage_pid {
            kill_orphaned_stage_pid_if_matching(pid, &dir);
        }
        let stage_db_file = meta.database_file_name.as_deref().unwrap_or(db_file_name);
        let stage_db_path = dir.join("data").join(stage_db_file);
        match riffdb_storage_redb::inspect_stage_promotion_evidence(&stage_db_path) {
            riffdb_storage_redb::StagePromotionInspection::Unpromoted => {}
            riffdb_storage_redb::StagePromotionInspection::Promoted
            | riffdb_storage_redb::StagePromotionInspection::Ambiguous => {
                // Preserve any stage store carrying durable promotion evidence or ambiguous state!
                continue;
            }
        }
        if let (Some(db_id), Some(hold_id)) = (
            parse_hyphenated_uuid_16(&meta.database_id),
            decode_hex_16(&meta.hold_id),
        ) {
            let target = v1::ReplicationFollowerTarget {
                database_id: db_id.to_vec(),
                history_incarnation: meta.history_incarnation,
                leadership_epoch: meta.leadership_epoch,
                hold_id: hold_id.to_vec(),
            };
            retire_stage_follower_best_effort(
                primary_client,
                metadata,
                &target,
                meta.registration_generation,
            )
            .await;
        }
        let _ = fs::remove_dir_all(&dir);
    }
}

fn kill_orphaned_stage_pid_if_matching(pid: u32, stage_dir: &Path) {
    if pid <= 1 {
        return;
    }
    #[cfg(target_os = "linux")]
    {
        let proc_dir = PathBuf::from(format!("/proc/{pid}"));
        let cmdline_path = proc_dir.join("cmdline");
        let Ok(mut f) = fs::File::open(cmdline_path) else {
            return;
        };
        let mut cmdline = Vec::new();
        if std::io::Read::by_ref(&mut f)
            .take(MAX_STAGE_META_BYTES)
            .read_to_end(&mut cmdline)
            .is_err()
        {
            return;
        }
        let needle = stage_dir.to_string_lossy();
        let cmdline_text = String::from_utf8_lossy(&cmdline);
        if !cmdline_text.contains(needle.as_ref()) {
            return;
        }
        let kill_bin = if Path::new("/bin/kill").is_file() {
            "/bin/kill"
        } else {
            "kill"
        };
        let _ = ProcessCommand::new(kill_bin)
            .args(["-KILL", &pid.to_string()])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        let deadline = Instant::now() + Duration::from_secs(1);
        while proc_dir.exists() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = stage_dir;
    }
}

fn decode_hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn decode_hex_16(hex: &str) -> Option<[u8; 16]> {
    if hex.len() != 32 {
        return None;
    }
    let bytes = hex.as_bytes();
    let mut out = [0_u8; 16];
    for (idx, slot) in out.iter_mut().enumerate() {
        let hi = decode_hex_nibble(bytes[idx * 2])?;
        let lo = decode_hex_nibble(bytes[idx * 2 + 1])?;
        *slot = (hi << 4) | lo;
    }
    Some(out)
}

fn parse_hyphenated_uuid_16(uuid: &str) -> Option<[u8; 16]> {
    if uuid.len() != 36 {
        return None;
    }
    let b = uuid.as_bytes();
    if b[8] != b'-' || b[13] != b'-' || b[18] != b'-' || b[23] != b'-' {
        return None;
    }
    let mut compact = String::with_capacity(32);
    for (i, ch) in uuid.chars().enumerate() {
        if !matches!(i, 8 | 13 | 18 | 23) {
            compact.push(ch);
        }
    }
    decode_hex_16(&compact)
}

impl Drop for StageDaemon {
    fn drop(&mut self) {
        self.kill_and_reap();
    }
}

/// Why `--predecessor-pid` could not be stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PredecessorPidStopError {
    /// The pid is live but could not be proven to be the riffdbd serving the
    /// configured server config. It was not signalled.
    IdentityUnverified,
    /// The verified riffdbd runs with a backup root other than the one this
    /// command resolved. It was not signalled.
    BackupRootMismatch,
    /// The verified riffdbd could not be signalled or did not exit in time.
    StopFailed,
}

impl PredecessorPidStopError {
    fn terminal(self, identity: CommandIdentity) -> Terminal {
        match self {
            Self::IdentityUnverified => local_error(
                identity,
                "predecessor_identity_unverified",
                "the predecessor process (--predecessor-pid, or the systemd unit's main PID) could not be verified as a riffdbd running the configured --server-config with an observable backup root; it was not signalled and no database file was moved; stop the daemon yourself and rerun",
            ),
            Self::BackupRootMismatch => local_error(
                identity,
                "predecessor_backup_root_mismatch",
                "the predecessor riffdbd (--predecessor-pid, or the systemd unit's main PID) runs with a different backup root than this command resolved; it was not signalled and no database file was moved; run this command with the same RIFFDB_BACKUP_ROOT as the daemon",
            ),
            Self::StopFailed => local_error(
                identity,
                "predecessor_stop_failed",
                "failed to stop the predecessor riffdbd cleanly before database swap",
            ),
        }
    }
}

/// The backup root override a running riffdbd was started with.
#[derive(Clone, Debug, PartialEq, Eq)]
enum DeclaredBackupRoot {
    /// `--backup-root`, else `RIFFDB_BACKUP_ROOT`.
    Override(PathBuf),
    /// Neither is set: the daemon takes its backup root from its config file.
    FromConfig,
    /// The process environment could not be read, so an override cannot be
    /// ruled out. Fails closed.
    #[cfg(target_os = "linux")]
    Unknown,
    /// The platform has no procfs, so the daemon's environment is not visible.
    #[cfg(not(target_os = "linux"))]
    Unobservable,
}

/// Result of checking that a pid is the riffdbd for `server_config`.
#[derive(Clone, Debug, PartialEq, Eq)]
enum PredecessorPidIdentity {
    Verified(DeclaredBackupRoot),
    /// The process exited before it could be inspected.
    Exited,
    Unverified,
}

/// What `--predecessor-pid` must turn out to be before it is signalled.
#[derive(Clone, Copy)]
struct PredecessorExpectation<'a> {
    /// Canonical `--server-config`.
    server_config: &'a Path,
    /// Backup root this command probes and installs promotion receipts into:
    /// this command's `RIFFDB_BACKUP_ROOT`, else `config_backup_root`.
    backup_root: &'a Path,
    /// Backup root derived from the config file alone.
    config_backup_root: &'a Path,
}

fn same_directory(left: &Path, right: &Path) -> bool {
    match (fs::canonicalize(left), fs::canonicalize(right)) {
        (Ok(left), Ok(right)) => left == right,
        _ => left == right,
    }
}

/// Verifies a `--predecessor-pid` without signalling it. `Ok(true)` is a live,
/// verified riffdbd; `Ok(false)` is a pid that has already exited.
///
/// The daemon resolves its backup root from `--backup-root`, else
/// `RIFFDB_BACKUP_ROOT`, else its config file. Where procfs shows which of
/// those applies, a root different from the one this command resolved fails
/// closed: its `owner.lock` would otherwise go unprobed and unheld.
fn verify_predecessor_pid(
    pid: u32,
    expected: PredecessorExpectation<'_>,
) -> Result<bool, PredecessorPidStopError> {
    if pid <= 1 {
        return Err(PredecessorPidStopError::IdentityUnverified);
    }
    if !process_is_alive(kill_binary(), &pid.to_string()) {
        return Ok(false);
    }
    match predecessor_pid_identity(pid, expected.server_config) {
        PredecessorPidIdentity::Verified(declared) => {
            check_declared_backup_root(declared, expected).map(|()| true)
        }
        PredecessorPidIdentity::Exited => Ok(false),
        PredecessorPidIdentity::Unverified => Err(PredecessorPidStopError::IdentityUnverified),
    }
}

/// Decides whether a verified riffdbd runs with the backup root this command
/// resolved.
fn check_declared_backup_root(
    declared: DeclaredBackupRoot,
    expected: PredecessorExpectation<'_>,
) -> Result<(), PredecessorPidStopError> {
    let daemon_root = match declared {
        DeclaredBackupRoot::Override(root) => root,
        DeclaredBackupRoot::FromConfig => expected.config_backup_root.to_path_buf(),
        // Signalling a daemon whose backup root may differ would leave its
        // owner lock unprobed and unheld. The operator can stop it themselves:
        // a pid that has exited never reaches this check.
        #[cfg(target_os = "linux")]
        DeclaredBackupRoot::Unknown => return Err(PredecessorPidStopError::IdentityUnverified),
        #[cfg(not(target_os = "linux"))]
        DeclaredBackupRoot::Unobservable => return Ok(()),
    };
    if same_directory(&daemon_root, expected.backup_root) {
        Ok(())
    } else {
        Err(PredecessorPidStopError::BackupRootMismatch)
    }
}

fn kill_binary() -> &'static str {
    if Path::new("/bin/kill").is_file() {
        "/bin/kill"
    } else {
        "kill"
    }
}

/// Stops the riffdbd named by `--predecessor-pid`.
///
/// A pid that is already dead counts as stopped and nothing is signalled. A live
/// pid is signalled only after procfs proves it is a `riffdbd` configured by
/// `server_config` (`--config`, else `RIFFDB_CONFIG`) with the backup root this
/// command resolved; anything else fails closed. Success never proves the
/// database is free: every swap path still runs the database lock probe.
async fn stop_predecessor_process(
    pid: u32,
    expected: PredecessorExpectation<'_>,
) -> Result<(), PredecessorPidStopError> {
    if !verify_predecessor_pid(pid, expected)? {
        return Ok(());
    }
    let pid_str = pid.to_string();
    let kill_bin = kill_binary();
    let status = ProcessCommand::new(kill_bin)
        .args(["-TERM", &pid_str])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map_err(|_| PredecessorPidStopError::StopFailed)?;
    if !status.success() && process_is_alive(kill_bin, &pid_str) {
        return Err(PredecessorPidStopError::StopFailed);
    }
    let deadline = Instant::now() + PREDECESSOR_EXIT_TIMEOUT;
    while process_is_alive(kill_bin, &pid_str) {
        if Instant::now() >= deadline {
            return Err(PredecessorPidStopError::StopFailed);
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    Ok(())
}

/// Largest `/proc/<pid>/cmdline` accepted when verifying a predecessor pid.
#[cfg(target_os = "linux")]
const MAX_PREDECESSOR_CMDLINE_BYTES: u64 = 64 * 1024;
/// Largest `/proc/<pid>/environ` accepted when verifying a predecessor pid.
#[cfg(target_os = "linux")]
const MAX_PREDECESSOR_ENVIRON_BYTES: u64 = 4 * 1024 * 1024;

/// What procfs reports about a candidate predecessor process.
struct InspectedProcess {
    argv: Vec<OsString>,
    /// `None` when the environment could not be read (permission, size bound).
    environ: Option<Vec<(OsString, OsString)>>,
    cwd: Option<PathBuf>,
}

impl InspectedProcess {
    /// Value of `--flag VALUE` or `--flag=VALUE`, whichever comes first.
    fn operand(&self, flag: &str) -> Option<OsString> {
        let mut operands = self.argv.iter().skip(1);
        while let Some(operand) = operands.next() {
            if operand == flag {
                return operands.next().cloned();
            }
            if let Some(value) = operand
                .to_str()
                .and_then(|text| text.strip_prefix(flag))
                .and_then(|rest| rest.strip_prefix('='))
            {
                return Some(OsString::from(value));
            }
        }
        None
    }

    /// `Err` when the environment is unreadable, so callers can fail closed.
    fn environment_value(&self, name: &str) -> Result<Option<&OsString>, ()> {
        let environ = self.environ.as_ref().ok_or(())?;
        Ok(environ
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value))
    }

    fn declared_backup_root(&self) -> DeclaredBackupRoot {
        if let Some(root) = self.operand("--backup-root") {
            return DeclaredBackupRoot::Override(PathBuf::from(root));
        }
        match self.environment_value("RIFFDB_BACKUP_ROOT") {
            Ok(Some(root)) => DeclaredBackupRoot::Override(PathBuf::from(root)),
            Ok(None) => DeclaredBackupRoot::FromConfig,
            #[cfg(target_os = "linux")]
            Err(()) => DeclaredBackupRoot::Unknown,
            #[cfg(not(target_os = "linux"))]
            Err(()) => DeclaredBackupRoot::Unobservable,
        }
    }

    fn absolute(&self, path: PathBuf) -> Option<PathBuf> {
        if path.is_absolute() {
            Some(path)
        } else {
            self.cwd.as_ref().map(|cwd| cwd.join(path))
        }
    }

    /// Decides whether this is the riffdbd serving `server_config`. The daemon
    /// takes its configuration from `--config`, else from `RIFFDB_CONFIG`; the
    /// same precedence applies here. An unreadable environment fails closed.
    fn is_riffdbd_for_config(&self, server_config: &Path) -> bool {
        let Some(program) = self.argv.first() else {
            return false;
        };
        if Path::new(program).file_name() != Some(std::ffi::OsStr::new("riffdbd")) {
            return false;
        }
        let configured = match self.operand("--config") {
            Some(value) => value,
            None => match self.environment_value("RIFFDB_CONFIG") {
                Ok(Some(value)) if !value.is_empty() => value.clone(),
                _ => return false,
            },
        };
        let Some(configured) = self.absolute(PathBuf::from(configured)) else {
            return false;
        };
        match (
            fs::canonicalize(configured),
            fs::canonicalize(server_config),
        ) {
            (Ok(actual), Ok(expected)) => actual == expected,
            _ => false,
        }
    }
}

#[cfg(target_os = "linux")]
fn read_bounded_proc_file(path: &Path, limit: u64) -> io::Result<Vec<u8>> {
    let mut raw = Vec::new();
    fs::File::open(path)?
        .take(limit + 1)
        .read_to_end(&mut raw)?;
    if raw.len() as u64 > limit {
        return Err(io::Error::other("procfs file exceeds bound"));
    }
    Ok(raw)
}

#[cfg(target_os = "linux")]
fn predecessor_pid_identity(pid: u32, server_config: &Path) -> PredecessorPidIdentity {
    use std::os::unix::ffi::OsStringExt;

    let proc_dir = PathBuf::from(format!("/proc/{pid}"));
    let raw = match read_bounded_proc_file(&proc_dir.join("cmdline"), MAX_PREDECESSOR_CMDLINE_BYTES)
    {
        Ok(raw) => raw,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return PredecessorPidIdentity::Exited;
        }
        Err(_) => return PredecessorPidIdentity::Unverified,
    };
    let argv: Vec<OsString> = raw
        .split(|byte| *byte == 0)
        .filter(|part| !part.is_empty())
        .map(|part| OsString::from_vec(part.to_vec()))
        .collect();
    if argv.is_empty() {
        // An exiting process and a kernel thread both report an empty command line.
        return if process_is_alive("kill", &pid.to_string()) {
            PredecessorPidIdentity::Unverified
        } else {
            PredecessorPidIdentity::Exited
        };
    }
    let environ = read_bounded_proc_file(&proc_dir.join("environ"), MAX_PREDECESSOR_ENVIRON_BYTES)
        .ok()
        .map(|raw| {
            raw.split(|byte| *byte == 0)
                .filter_map(|entry| {
                    let split = entry.iter().position(|byte| *byte == b'=')?;
                    Some((
                        OsString::from_vec(entry[..split].to_vec()),
                        OsString::from_vec(entry[split + 1..].to_vec()),
                    ))
                })
                .collect()
        });
    let inspected = InspectedProcess {
        argv,
        environ,
        cwd: fs::read_link(proc_dir.join("cwd")).ok(),
    };
    if inspected.is_riffdbd_for_config(server_config) {
        PredecessorPidIdentity::Verified(inspected.declared_backup_root())
    } else {
        PredecessorPidIdentity::Unverified
    }
}

/// Without procfs the command line comes from `ps`, which joins arguments with
/// spaces and exposes neither the environment nor the working directory. The
/// daemon is therefore verified only when it was started with an absolute,
/// whitespace-free `--config`; a daemon configured through `RIFFDB_CONFIG` or a
/// relative path fails closed, and a `RIFFDB_BACKUP_ROOT` override is unobservable.
#[cfg(not(target_os = "linux"))]
fn predecessor_pid_identity(pid: u32, server_config: &Path) -> PredecessorPidIdentity {
    let Ok(output) = ProcessCommand::new("ps")
        .args(["-p", &pid.to_string(), "-o", "args="])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
    else {
        return PredecessorPidIdentity::Unverified;
    };
    let argv: Vec<OsString> = String::from_utf8_lossy(&output.stdout)
        .split_whitespace()
        .map(OsString::from)
        .collect();
    if argv.is_empty() {
        return if output.status.success() {
            PredecessorPidIdentity::Unverified
        } else {
            PredecessorPidIdentity::Exited
        };
    }
    let inspected = InspectedProcess {
        argv,
        environ: None,
        cwd: None,
    };
    if inspected.is_riffdbd_for_config(server_config) {
        PredecessorPidIdentity::Verified(inspected.declared_backup_root())
    } else {
        PredecessorPidIdentity::Unverified
    }
}

fn process_is_alive(kill_bin: &str, pid_str: &str) -> bool {
    #[cfg(target_os = "linux")]
    {
        let _ = kill_bin;
        let status_path = format!("/proc/{pid_str}/status");
        let Ok(status_text) = fs::read_to_string(&status_path) else {
            return false;
        };
        if status_text
            .lines()
            .any(|line| line.starts_with("State:\tZ") || line.starts_with("State:\tX"))
        {
            return false;
        }
        true
    }
    #[cfg(not(target_os = "linux"))]
    ProcessCommand::new(kill_bin)
        .args(["-0", pid_str])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

/// Verifies the unit's main PID exactly like `--predecessor-pid`, without
/// stopping anything. A unit with no main PID has nothing to verify.
fn verify_predecessor_systemd_unit(
    scope: crate::cli::PredecessorSystemdScope,
    expected: PredecessorExpectation<'_>,
) -> Result<Option<u32>, PredecessorPidStopError> {
    let is_user = matches!(scope, crate::cli::PredecessorSystemdScope::User);
    let main_pid = query_systemd_main_pid(is_user);
    if let Some(pid) = main_pid {
        verify_predecessor_pid(pid, expected)?;
    }
    Ok(main_pid)
}

async fn stop_predecessor_systemd_unit(
    scope: crate::cli::PredecessorSystemdScope,
    expected: PredecessorExpectation<'_>,
) -> Result<(), PredecessorPidStopError> {
    let is_user = matches!(scope, crate::cli::PredecessorSystemdScope::User);
    let main_pid = verify_predecessor_systemd_unit(scope, expected)?;

    let mut stop_cmd = ProcessCommand::new("systemctl");
    if is_user {
        stop_cmd.arg("--user");
    }
    let stop_status = stop_cmd
        .args(["stop", "riffdbd.service"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map_err(|_| PredecessorPidStopError::StopFailed)?;
    if !stop_status.success() {
        return Err(PredecessorPidStopError::StopFailed);
    }

    let kill_bin = if Path::new("/bin/kill").is_file() {
        "/bin/kill"
    } else {
        "kill"
    };
    let pid_str = main_pid.map(|p| p.to_string());
    let deadline = Instant::now() + PREDECESSOR_EXIT_TIMEOUT;
    loop {
        let mut active_cmd = ProcessCommand::new("systemctl");
        if is_user {
            active_cmd.arg("--user");
        }
        let still_active = active_cmd
            .args(["is-active", "--quiet", "riffdbd.service"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|s| s.success());
        let pid_alive = pid_str
            .as_deref()
            .is_some_and(|p| process_is_alive(kill_bin, p));
        if !still_active && !pid_alive {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(PredecessorPidStopError::StopFailed);
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

fn query_systemd_main_pid(is_user: bool) -> Option<u32> {
    let mut cmd = ProcessCommand::new("systemctl");
    if is_user {
        cmd.arg("--user");
    }
    let out = cmd
        .args(["show", "--property=MainPID", "--value", "riffdbd.service"])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let pid = String::from_utf8_lossy(&out.stdout)
        .trim()
        .parse::<u32>()
        .ok()?;
    (pid > 1).then_some(pid)
}

fn write_swap_journal(path: &Path, journal: &OnlineUpgradeSwapJournalV1) -> io::Result<()> {
    let mut encoded = serde_json::to_vec(journal)
        .map_err(|_| io::Error::other("serialize online upgrade swap journal"))?;
    encoded.push(b'\n');
    if encoded.len() as u64 > MAX_SWAP_JOURNAL_BYTES {
        return Err(io::Error::other(
            "online upgrade swap journal exceeds bound",
        ));
    }
    let tmp_path = path.with_extension("json.tmp");
    write_protected_0600(&tmp_path, &encoded)?;
    fs::rename(&tmp_path, path)?;
    if let Some(parent) = path.parent() {
        sync_directory(parent)?;
    }
    Ok(())
}

fn read_swap_journal(path: &Path) -> io::Result<OnlineUpgradeSwapJournalV1> {
    let mut file = fs::File::open(path)?;
    let mut raw = Vec::new();
    std::io::Read::by_ref(&mut file)
        .take(MAX_SWAP_JOURNAL_BYTES + 1)
        .read_to_end(&mut raw)?;
    if (raw.len() as u64) > MAX_SWAP_JOURNAL_BYTES {
        return Err(io::Error::other(
            "online upgrade swap journal exceeds bound",
        ));
    }
    let journal: OnlineUpgradeSwapJournalV1 = serde_json::from_slice(&raw)
        .map_err(|_| io::Error::other("invalid online upgrade swap journal"))?;
    if journal.schema != SWAP_JOURNAL_SCHEMA_V1 {
        return Err(io::Error::other("unexpected swap journal schema"));
    }
    Ok(journal)
}

fn execute_resumable_swap_step(
    src: &Path,
    dst: &Path,
    #[cfg(unix)] original_owner: Option<(u32, u32)>,
) -> io::Result<()> {
    let src_exists = fs::symlink_metadata(src).is_ok();
    let dst_exists = fs::symlink_metadata(dst).is_ok();
    match (src_exists, dst_exists) {
        (true, false) => {
            #[cfg(test)]
            swap_rename_observer::notify();
            fs::rename(src, dst)?;
            #[cfg(unix)]
            if let Some((uid, gid)) = original_owner {
                let _ = std::os::unix::fs::chown(dst, Some(uid), Some(gid));
            }
            if let Some(parent) = dst.parent() {
                sync_directory(parent)?;
            }
            if let Some(parent) = src.parent() {
                sync_directory(parent)?;
            }
            Ok(())
        }
        (false, true) => {
            // Already moved before a prior crash; restore original ownership if
            // the crash occurred between rename and chown, and sync directory.
            #[cfg(unix)]
            if let Some((uid, gid)) = original_owner {
                let _ = std::os::unix::fs::chown(dst, Some(uid), Some(gid));
            }
            if let Some(parent) = dst.parent() {
                sync_directory(parent)?;
            }
            Ok(())
        }
        (true, true) => Err(io::Error::other(
            "ambiguous swap boundary: both source and destination file exist",
        )),
        (false, false) => Err(io::Error::other(
            "missing swap file: neither source nor destination file exists",
        )),
    }
}

/// Test-only observation point immediately before each swap rename.
#[cfg(test)]
mod swap_rename_observer {
    use std::cell::RefCell;

    thread_local! {
        static OBSERVER: RefCell<Option<Box<dyn FnMut()>>> = const { RefCell::new(None) };
    }

    pub(super) fn set(observer: Option<Box<dyn FnMut()>>) {
        OBSERVER.with(|slot| *slot.borrow_mut() = observer);
    }

    pub(super) fn notify() {
        OBSERVER.with(|slot| {
            if let Some(observer) = slot.borrow_mut().as_mut() {
                observer();
            }
        });
    }
}

fn resume_online_upgrade_swap_journal(
    journal_path: &Path,
    #[cfg(unix)] original_owner: Option<(u32, u32)>,
) -> io::Result<OnlineUpgradeSwapJournalV1> {
    let mut journal = read_swap_journal(journal_path)?;
    if journal.phase == SwapJournalPhaseV1::Completed {
        return Ok(journal);
    }
    #[cfg(unix)]
    let effective_owner = original_owner.or_else(|| journal.original_uid.zip(journal.original_gid));
    let source_name = journal
        .target_db
        .file_name()
        .ok_or_else(|| io::Error::other("invalid database file name"))?
        .to_os_string();
    let retained_database = journal.retained_dir.join(source_name);

    if matches!(
        journal.phase,
        SwapJournalPhaseV1::ReceiptsCopied | SwapJournalPhaseV1::MovingPredecessor
    ) {
        journal.phase = SwapJournalPhaseV1::MovingPredecessor;
        write_swap_journal(journal_path, &journal)?;
        for (index, suffix) in journal.predecessor_suffixes.clone().into_iter().enumerate() {
            if index < journal.completed_predecessor_count {
                continue;
            }
            let src = with_sidecar_suffix(&journal.target_db, &suffix);
            let retained = with_sidecar_suffix(&retained_database, &suffix);
            execute_resumable_swap_step(
                &src,
                &retained,
                #[cfg(unix)]
                None,
            )?;
            journal.completed_predecessor_count = index + 1;
            write_swap_journal(journal_path, &journal)?;
        }
        journal.phase = SwapJournalPhaseV1::MovingSuccessor;
        write_swap_journal(journal_path, &journal)?;
    }

    if journal.phase == SwapJournalPhaseV1::MovingSuccessor {
        for (index, suffix) in journal.successor_suffixes.clone().into_iter().enumerate() {
            if index < journal.completed_successor_count {
                continue;
            }
            let staged = with_sidecar_suffix(&journal.stage_db, &suffix);
            let dst = with_sidecar_suffix(&journal.target_db, &suffix);
            execute_resumable_swap_step(
                &staged,
                &dst,
                #[cfg(unix)]
                effective_owner,
            )?;
            journal.completed_successor_count = index + 1;
            write_swap_journal(journal_path, &journal)?;
        }
        sync_directory(&journal.retained_dir)?;
        if let Some(parent) = journal.stage_db.parent() {
            sync_directory(parent)?;
        }
        if let Some(parent) = journal.target_db.parent() {
            sync_directory(parent)?;
        }
        journal.phase = SwapJournalPhaseV1::Completed;
        write_swap_journal(journal_path, &journal)?;
    }
    Ok(journal)
}

/// Why the promoted successor was not swapped into the configured path.
#[derive(Debug)]
enum PromotedStoreSwapError {
    /// A live process holds the database, maintenance, or retained-store lock.
    /// No file was renamed by this attempt.
    DatabaseLockHeld,
    /// Lock state could not be established. No file was renamed by this attempt.
    LockProbeFailed,
    /// The journaled swap itself failed; the journal remains for resumption.
    Swap,
}

impl From<io::Error> for PromotedStoreSwapError {
    fn from(_: io::Error) -> Self {
        Self::Swap
    }
}

impl PromotedStoreSwapError {
    fn terminal(&self, identity: CommandIdentity, swap_failed: &'static str) -> Terminal {
        match self {
            Self::DatabaseLockHeld => predecessor_still_running_error(identity),
            Self::LockProbeFailed => predecessor_lock_probe_failed_error(identity),
            Self::Swap => local_error(identity, "online_swap_failed", swap_failed),
        }
    }
}

fn predecessor_still_running_error(identity: CommandIdentity) -> Terminal {
    local_error(
        identity,
        "predecessor_still_running",
        "database lock is held by a live process; stop riffdbd or pass --predecessor-pid/--predecessor-systemd for the running daemon before the database swap; no database file was moved",
    )
}

fn predecessor_lock_probe_failed_error(identity: CommandIdentity) -> Terminal {
    local_error(
        identity,
        "predecessor_lock_probe_failed",
        "unable to verify predecessor database lock state; refusing the database swap fail-closed",
    )
}

/// Exclusive hold on the maintenance `owner.lock` for the duration of a swap.
///
/// Storage refuses to open a store whose backup root's `owner.lock` it cannot
/// take, and that file is never renamed by the swap, so holding it from the
/// probe to the last rename and directory sync keeps a supervisor-restarted
/// daemon from opening the old database files while they are being moved.
struct SwapOwnerLockGuard {
    owner_lock: Option<fs::File>,
}

impl Drop for SwapOwnerLockGuard {
    fn drop(&mut self) {
        if let Some(file) = self.owner_lock.take() {
            let _ = file.unlock();
        }
    }
}

/// Outcome of probing one lock candidate.
enum LockCandidate {
    Absent,
    Free(fs::File),
}

/// Takes a non-blocking exclusive `flock`, the lock storage takes on both the
/// maintenance `owner.lock` and (as redb's legacy whole-file lock) the database.
fn try_lock_candidate(path: &Path) -> Result<LockCandidate, PromotedStoreSwapError> {
    let file = match OpenOptions::new().read(true).write(true).open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(LockCandidate::Absent),
        Err(_) => return Err(PromotedStoreSwapError::LockProbeFailed),
    };
    match file.try_lock() {
        Ok(()) => Ok(LockCandidate::Free(file)),
        Err(fs::TryLockError::WouldBlock) => Err(PromotedStoreSwapError::DatabaseLockHeld),
        Err(fs::TryLockError::Error(_)) => Err(PromotedStoreSwapError::LockProbeFailed),
    }
}

/// F-09/F-49: the single gate every swap path passes before any database file is
/// renamed. A stopped `--predecessor-pid` or systemd unit proves nothing about a
/// supervisor-restarted or differently-identified daemon; the lock does.
///
/// The gate refuses when a live process holds the owner lock, the database file,
/// or the retained predecessor file. It also refuses when it had nothing
/// authoritative to check: with no `owner.lock` under `primary_backup_root` (for
/// example because the daemon runs with a different backup root) the database
/// file itself must have been probed. The database file is legitimately absent
/// only while a journaled swap is moving files (`MovingPredecessor` after its
/// first step, `MovingSuccessor` before its first step); it then sits in the
/// retained directory, and that copy must have been probed instead. With no
/// journal, or a journal still at `ReceiptsCopied`, an absent database file
/// fails closed. `Completed` journals never reach the gate.
fn acquire_swap_owner_lock(
    database_path: &Path,
    primary_backup_root: &Path,
    retained_database_path: &Path,
    journal_phase: Option<SwapJournalPhaseV1>,
) -> Result<SwapOwnerLockGuard, PromotedStoreSwapError> {
    let owner_lock_path = primary_backup_root.join(".maintenance").join("owner.lock");
    let owner_lock = match try_lock_candidate(&owner_lock_path)? {
        LockCandidate::Free(file) => Some(file),
        LockCandidate::Absent => None,
    };
    let guard = SwapOwnerLockGuard { owner_lock };
    // The database files are about to be renamed, so their locks are released
    // again; only the owner lock, which stays in place, is kept.
    let mut probed_database = false;
    let mut probed_retained = false;
    for (candidate, probed) in [
        (database_path, &mut probed_database),
        (retained_database_path, &mut probed_retained),
    ] {
        if let LockCandidate::Free(file) = try_lock_candidate(candidate)? {
            let _ = file.unlock();
            *probed = true;
        }
    }
    if guard.owner_lock.is_none() && !probed_database {
        let database_may_be_renamed_away = matches!(
            journal_phase,
            Some(SwapJournalPhaseV1::MovingPredecessor | SwapJournalPhaseV1::MovingSuccessor)
        );
        if !(database_may_be_renamed_away && probed_retained) {
            return Err(PromotedStoreSwapError::LockProbeFailed);
        }
    }
    Ok(guard)
}

#[allow(clippy::too_many_arguments)]
fn swap_promoted_store_into_place_journaled(
    database_id: &str,
    fence_operation_id: &str,
    promote_operation_id: &str,
    target_db: &Path,
    stage_db: &Path,
    retained_dir: &Path,
    stage_backups: &Path,
    primary_backups: &Path,
) -> Result<(), PromotedStoreSwapError> {
    let stage_root = retained_dir
        .parent()
        .ok_or_else(|| io::Error::other("invalid retained predecessor directory"))?;
    let journal_path = stage_root.join(SWAP_JOURNAL_FILE);
    let probe_database_name = target_db
        .file_name()
        .ok_or_else(|| io::Error::other("invalid database file name"))?;
    let journal_phase = if journal_path.exists() {
        Some(read_swap_journal(&journal_path)?.phase)
    } else {
        None
    };
    // Held until this function returns, i.e. past the last rename and
    // directory sync performed by `resume_online_upgrade_swap_journal`.
    let _owner_lock_guard = acquire_swap_owner_lock(
        target_db,
        primary_backups,
        &retained_dir.join(probe_database_name),
        journal_phase,
    )?;
    #[cfg(unix)]
    let original_owner = {
        use std::os::unix::fs::MetadataExt;
        fs::metadata(target_db)
            .ok()
            .map(|meta| (meta.uid(), meta.gid()))
    };
    if journal_path.exists() {
        let _ = resume_online_upgrade_swap_journal(
            &journal_path,
            #[cfg(unix)]
            original_owner,
        )?;
        return Ok(());
    }

    let inventory = |database: &Path| {
        riffdb_storage_redb::durable_store_file_suffixes(database)
            .map_err(|_| io::Error::other("invalid stopped store file inventory"))
    };
    let predecessor = inventory(target_db)?;
    let successor = inventory(stage_db)?;
    let source_name = target_db
        .file_name()
        .ok_or_else(|| io::Error::other("invalid database file name"))?;
    let retained_database = retained_dir.join(source_name);
    for suffix in &predecessor {
        match fs::symlink_metadata(with_sidecar_suffix(&retained_database, suffix)) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
            Ok(_) => {
                return Err(io::Error::other("retained store already contains a file").into());
            }
        }
    }

    // Copy promoted external receipt ledger so primary startup reconciles promotion cleanly.
    let stage_promo_dir = stage_backups.join(".maintenance/replication_promotion");
    if stage_promo_dir.is_dir() {
        let primary_maint_dir = primary_backups.join(".maintenance");
        let primary_promo_dir = primary_maint_dir.join("replication_promotion");
        create_private_dir(primary_backups)?;
        create_private_dir(&primary_maint_dir)?;
        create_private_dir(&primary_promo_dir)?;
        #[cfg(unix)]
        if let Some((uid, gid)) = original_owner {
            let _ = std::os::unix::fs::chown(primary_backups, Some(uid), Some(gid));
            let _ = std::os::unix::fs::chown(&primary_maint_dir, Some(uid), Some(gid));
            let _ = std::os::unix::fs::chown(&primary_promo_dir, Some(uid), Some(gid));
        }
        for entry in fs::read_dir(&stage_promo_dir)? {
            let entry = entry?;
            if entry.file_type()?.is_file() {
                let bytes = fs::read(entry.path())?;
                let dst_receipt = primary_promo_dir.join(entry.file_name());
                write_protected_0600(&dst_receipt, &bytes)?;
                #[cfg(unix)]
                if let Some((uid, gid)) = original_owner {
                    let _ = std::os::unix::fs::chown(&dst_receipt, Some(uid), Some(gid));
                }
            }
        }
        sync_directory(&primary_promo_dir)?;
    }

    #[cfg(unix)]
    if let Some((uid, gid)) = original_owner {
        let _ = std::os::unix::fs::chown(stage_root, Some(uid), Some(gid));
        let _ = std::os::unix::fs::chown(retained_dir, Some(uid), Some(gid));
    }

    #[cfg(unix)]
    let (original_uid, original_gid) = match original_owner {
        Some((uid, gid)) => (Some(uid), Some(gid)),
        None => (None, None),
    };
    #[cfg(not(unix))]
    let (original_uid, original_gid) = (None, None);

    let journal = OnlineUpgradeSwapJournalV1 {
        schema: SWAP_JOURNAL_SCHEMA_V1.to_owned(),
        database_id: database_id.to_owned(),
        fence_operation_id: fence_operation_id.to_owned(),
        promote_operation_id: promote_operation_id.to_owned(),
        target_db: target_db.to_path_buf(),
        stage_db: stage_db.to_path_buf(),
        retained_dir: retained_dir.to_path_buf(),
        predecessor_suffixes: predecessor,
        successor_suffixes: successor,
        phase: SwapJournalPhaseV1::ReceiptsCopied,
        completed_predecessor_count: 0,
        completed_successor_count: 0,
        original_uid,
        original_gid,
    };
    write_swap_journal(&journal_path, &journal)?;
    let _ = resume_online_upgrade_swap_journal(
        &journal_path,
        #[cfg(unix)]
        original_owner,
    )?;
    Ok(())
}

const CORRUPT_SWAP_JOURNAL_MESSAGE: &str = "interrupted online upgrade swap journal for this database is unreadable or corrupt; no file was moved; follow the corrupt swap journal recovery in the upgrade documentation before retrying";

/// Error payload naming the swap journal that blocks this database's upgrade.
#[derive(Serialize)]
struct CorruptSwapJournalView {
    #[serde(rename = "type")]
    kind: &'static str,
    code: &'static str,
    message: &'static str,
    journal_path: String,
}

fn read_stage_meta(path: &Path) -> Option<OnlineUpgradeStageMetaV1> {
    let meta = fs::symlink_metadata(path).ok()?;
    if !meta.file_type().is_file() || meta.len() > MAX_STAGE_META_BYTES {
        return None;
    }
    let raw = fs::read(path).ok()?;
    serde_json::from_slice(&raw).ok()
}

/// How the operator asked for the predecessor daemon to be stopped before a swap.
#[derive(Clone, Copy)]
struct PredecessorStopRequest<'a> {
    expected: PredecessorExpectation<'a>,
    pid: Option<u32>,
    systemd: Option<crate::cli::PredecessorSystemdScope>,
}

async fn try_resume_interrupted_online_upgrade_swap(
    identity: CommandIdentity,
    db_parent: &Path,
    database_path: &Path,
    db_file_name_str: &str,
    primary_backup_root: &Path,
    predecessor: PredecessorStopRequest<'_>,
) -> Option<Terminal> {
    let PredecessorStopRequest {
        expected,
        pid: predecessor_pid,
        systemd: predecessor_systemd,
    } = predecessor;
    let entries = fs::read_dir(db_parent).ok()?;
    let mut stage_dirs: Vec<PathBuf> = entries
        .filter_map(Result::ok)
        .filter(|entry| {
            entry
                .file_name()
                .to_str()
                .is_some_and(|name| name.starts_with(STAGE_DIR_PREFIX))
        })
        .map(|entry| entry.path())
        .take(MAX_STAGE_SWEEP_DIRS)
        .collect();
    stage_dirs.sort();
    for stage_root in stage_dirs {
        let journal_path = stage_root.join(SWAP_JOURNAL_FILE);
        let stage_meta_path = stage_root.join(STAGE_META_FILE);
        if journal_path.is_file() {
            let Ok(journal) = read_swap_journal(&journal_path) else {
                // An unreadable journal cannot name its own target, so ownership
                // comes from the stage directory name. Another database's stage
                // must not block this one; a legacy unscoped stage may be ours
                // and still fails closed.
                let belongs_to_other_database = stage_root
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_none_or(|name| {
                        matches!(
                            classify_stage_dir_for_database(name, db_file_name_str),
                            StageDirDatabaseMatch::DifferentOrUnrecognized
                        )
                    });
                if belongs_to_other_database {
                    continue;
                }
                let journal_display = journal_path.display().to_string();
                eprintln!("corrupt online upgrade swap journal: {journal_display}");
                return Some(local_error_with(
                    identity,
                    &CorruptSwapJournalView {
                        kind: "local",
                        code: "corrupt_swap_journal",
                        message: CORRUPT_SWAP_JOURNAL_MESSAGE,
                        journal_path: journal_display,
                    },
                    "corrupt_swap_journal",
                    CORRUPT_SWAP_JOURNAL_MESSAGE,
                    2,
                ));
            };
            let target_matches = journal.target_db == database_path
                || (fs::canonicalize(&journal.target_db)
                    .ok()
                    .zip(fs::canonicalize(database_path).ok())
                    .is_some_and(|(a, b)| a == b))
                || (journal.target_db.file_name() == database_path.file_name()
                    && journal
                        .target_db
                        .parent()
                        .and_then(|p| fs::canonicalize(p).ok())
                        == database_path
                            .parent()
                            .and_then(|p| fs::canonicalize(p).ok()));
            if !target_matches || journal.phase == SwapJournalPhaseV1::Completed {
                continue;
            }
            // F-09/F-49: stop any requested predecessor first, then UNCONDITIONALLY
            // probe database, maintenance, and retained locks fail-closed so a
            // supervisor-restarted daemon or dead --predecessor-pid can never be
            // renamed under.
            if let Some(pid) = predecessor_pid {
                if let Err(error) = stop_predecessor_process(pid, expected).await {
                    return Some(error.terminal(identity));
                }
            } else if let Some(scope) = predecessor_systemd {
                match stop_predecessor_systemd_unit(scope, expected).await {
                    Ok(()) => {}
                    Err(PredecessorPidStopError::StopFailed) => {
                        return Some(local_error(
                            identity,
                            "predecessor_stop_failed",
                            "failed to stop systemd riffdbd.service cleanly before resuming interrupted swap journal",
                        ));
                    }
                    Err(error) => return Some(error.terminal(identity)),
                }
            }
            let retained_db_path = journal.retained_dir.join(db_file_name_str);
            // Held until the resumed swap below has made its last rename.
            let _owner_lock_guard = match acquire_swap_owner_lock(
                database_path,
                primary_backup_root,
                &retained_db_path,
                Some(journal.phase),
            ) {
                Ok(guard) => guard,
                Err(error) => {
                    return Some(error.terminal(
                        identity,
                        "failed to resume interrupted online upgrade swap journal; inspect stage directory before retrying",
                    ));
                }
            };
            if resume_online_upgrade_swap_journal(
                &journal_path,
                #[cfg(unix)]
                None,
            )
            .is_err()
            {
                return Some(local_error(
                    identity,
                    "online_swap_resume_failed",
                    "failed to resume interrupted online upgrade swap journal; inspect stage directory before retrying",
                ));
            }
            let (history_incarnation, final_seq) = read_stage_meta(&stage_meta_path)
                .map(|mut meta| {
                    let inc = meta.history_incarnation;
                    let seq = meta.final_application_sequence;
                    meta.observed_phase = Some("completed".to_owned());
                    let _ = write_stage_meta(&stage_meta_path, &meta);
                    (inc, seq)
                })
                .unwrap_or((0, None));
            return Some(success(
                identity,
                "upgraded_online",
                &OnlineStorageUpgradeView {
                    status: "upgraded_online",
                    database_id: journal.database_id,
                    history_incarnation: (history_incarnation + 1).to_string(),
                    promoted_database_path: database_path.display().to_string(),
                    retained_predecessor_dir: Some(journal.retained_dir.display().to_string()),
                    final_application_sequence: final_seq.map(|s| s.to_string()),
                },
            ));
        }
        if stage_meta_path.is_file() {
            let Some(mut meta) = read_stage_meta(&stage_meta_path) else {
                continue;
            };
            if !meta.promoted
                || meta.observed_phase.as_deref() != Some("promoted_stopped")
                || meta.database_file_name.as_deref() != Some(db_file_name_str)
            {
                continue;
            }
            let stage_db_path = stage_root.join("data").join(db_file_name_str);
            if !stage_db_path.is_file() {
                continue;
            }
            let retained_predecessor_dir = stage_root.join("predecessor-retained");
            let stage_backups_dir = stage_root.join("backups");
            let swap_requested = if let Some(pid) = predecessor_pid {
                if let Err(error) = stop_predecessor_process(pid, expected).await {
                    return Some(error.terminal(identity));
                }
                true
            } else if let Some(scope) = predecessor_systemd {
                match stop_predecessor_systemd_unit(scope, expected).await {
                    Ok(()) => {}
                    Err(PredecessorPidStopError::StopFailed) => {
                        return Some(local_error(
                            identity,
                            "predecessor_stop_failed",
                            "failed to stop systemd riffdbd.service cleanly before resuming database swap",
                        ));
                    }
                    Err(error) => return Some(error.terminal(identity)),
                }
                true
            } else {
                false
            };
            if swap_requested {
                let fence_id = meta.fence_operation_id.clone().unwrap_or_default();
                let promote_id = meta.promote_operation_id.clone().unwrap_or_default();
                if let Err(error) = swap_promoted_store_into_place_journaled(
                    &meta.database_id,
                    &fence_id,
                    &promote_id,
                    database_path,
                    &stage_db_path,
                    &retained_predecessor_dir,
                    &stage_backups_dir,
                    primary_backup_root,
                ) {
                    return Some(error.terminal(
                        identity,
                        "failed to swap promoted successor database into configured path during resume; swap journal and predecessor artifacts remain in stage directory",
                    ));
                }
                meta.observed_phase = Some("completed".to_owned());
                let _ = write_stage_meta(&stage_meta_path, &meta);
                return Some(success(
                    identity,
                    "upgraded_online",
                    &OnlineStorageUpgradeView {
                        status: "upgraded_online",
                        database_id: meta.database_id,
                        history_incarnation: (meta.history_incarnation + 1).to_string(),
                        promoted_database_path: database_path.display().to_string(),
                        retained_predecessor_dir: Some(
                            retained_predecessor_dir.display().to_string(),
                        ),
                        final_application_sequence: meta
                            .final_application_sequence
                            .map(|s| s.to_string()),
                    },
                ));
            }
        }
    }
    None
}

fn with_sidecar_suffix(base: &Path, suffix: &str) -> PathBuf {
    if suffix.is_empty() {
        return base.to_path_buf();
    }
    let mut raw = base.as_os_str().to_os_string();
    raw.push(suffix);
    PathBuf::from(raw)
}

fn create_private_dir(path: &Path) -> io::Result<()> {
    fs::create_dir_all(path)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))
}

fn write_protected_0600(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(bytes)?;
    file.sync_all()
}

fn sync_directory(path: &Path) -> io::Result<()> {
    let dir = fs::File::open(path)?;
    dir.sync_all()
}

fn reserve_loopback_port() -> io::Result<u16> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    Ok(listener.local_addr()?.port())
}

fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

const SUSTAINED_FENCE_WITHDRAWAL_POLLS: u32 = 3;

#[derive(Default)]
struct FencedStageDrainState {
    consecutive_unavailable: u32,
}

impl FencedStageDrainState {
    fn observe(
        &mut self,
        target_app_seq: u64,
        target_admin_seq: u64,
        health_outcome: &Result<v1::HealthResponse, ClientError>,
    ) -> bool {
        match health_outcome {
            Ok(f_health) => {
                self.consecutive_unavailable = 0;
                if let Some((app_seq, admin_seq)) = extract_follower_applied_frontiers(f_health)
                    && app_seq >= target_app_seq
                    && admin_seq >= target_admin_seq
                {
                    return true;
                }
                false
            }
            Err(ClientError::Public(public))
                if public.kind() == riffdb_client_rust::PublicErrorKind::StorageUnavailable =>
            {
                self.consecutive_unavailable = self.consecutive_unavailable.saturating_add(1);
                self.consecutive_unavailable >= SUSTAINED_FENCE_WITHDRAWAL_POLLS
            }
            Err(_) => {
                self.consecutive_unavailable = 0;
                false
            }
        }
    }
}

fn validate_online_upgrade_promotion_receipt(
    promote_resp: &v1::PromoteFollowerResponse,
    final_seq: Option<u64>,
    fence_admin_seq: u64,
) -> Result<(), (&'static str, &'static str)> {
    let Some(receipt) = promote_resp.receipt.as_ref() else {
        return Err((
            "stage_promotion_missing_receipt",
            "stage follower promotion returned no promotion receipt; the primary was already fenced, so inspect stage state before retrying",
        ));
    };
    let promoted_seq = extract_frontier_seq(receipt.applied_application_frontier.as_ref());
    // V3 catalog-bound follower promotion allocates 4 consecutive administration
    // sequences after the follower's pre-promotion applied admin frontier
    // (inheritance = +1, started = +2, promotion record = +3, succeeded = +4),
    // so reaching `fence_admin_seq` before promotion requires
    // `receipt.administration_sequence >= fence_admin_seq + 3` (F-83).
    let Some(min_promotion_admin_seq) = fence_admin_seq.checked_add(3) else {
        return Err((
            "stage_promotion_rpo_nonzero",
            "stage follower promotion did not reach the primary's final fenced frontier; the primary was already fenced, so inspect stage state before retrying",
        ));
    };
    if receipt.application_rpo != 0
        || final_seq.is_some_and(|expected| promoted_seq != Some(expected))
        || receipt.administration_sequence < min_promotion_admin_seq
    {
        return Err((
            "stage_promotion_rpo_nonzero",
            "stage follower promotion did not reach the primary's final fenced frontier; the primary was already fenced, so inspect stage state before retrying",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    // req: AFC-014
    use super::*;
    use riffdb_client_rust::PublicError;

    fn follower_health_at(app_seq: u64, admin_seq: u64) -> v1::HealthResponse {
        let app_pos = if app_seq == 0 {
            v1::frontier_position::Position::BeforeFirst(v1::Unit {})
        } else {
            v1::frontier_position::Position::AppliedThrough(app_seq)
        };
        let admin_pos = if admin_seq == 0 {
            v1::frontier_position::Position::BeforeFirst(v1::Unit {})
        } else {
            v1::frontier_position::Position::AppliedThrough(admin_seq)
        };
        v1::HealthResponse {
            database_alias: "default".to_owned(),
            authentication_audience: "test".to_owned(),
            result: Some(v1::health_response::Result::Authenticated(
                v1::AuthenticatedHealth {
                    database_lineage: None,
                    status: v1::HealthStatus::Ready as i32,
                    active_contract_version: Some(1),
                    last_commit_sequence: (app_seq > 0).then_some(app_seq),
                    components: vec![v1::HealthComponent {
                        component: v1::HealthComponentKind::Replication as i32,
                        status: v1::HealthComponentStatus::Healthy as i32,
                        replication: Some(v1::ReplicationStatistics {
                            role: v1::ReplicationRole::Follower as i32,
                            source_frontier: None,
                            applied_frontier: Some(v1::ReplicationFrontier {
                                application: Some(v1::FrontierPosition {
                                    position: Some(app_pos),
                                }),
                                administration: Some(v1::FrontierPosition {
                                    position: Some(admin_pos),
                                }),
                            }),
                            acknowledged_frontier: None,
                            registered_followers: None,
                            application_lag_sequences: None,
                            administration_lag_sequences: None,
                        }),
                        promotion_receipt: None,
                    }],
                    started_at: None,
                    build: None,
                    history_incarnation: 1,
                    storage_scrub: None,
                },
            )),
        }
    }

    #[test]
    fn fenced_stage_drain_waits_past_lagging_and_transient_errors_until_target_or_fence_withdrawal()
    {
        let mut state = FencedStageDrainState::default();
        assert!(!state.observe(95, 10, &Ok(follower_health_at(94, 9))));
        // A single transient StorageUnavailable while still lagging must NOT satisfy drain.
        assert!(!state.observe(
            95,
            10,
            &Err(ClientError::Public(PublicError::storage_unavailable()))
        ));
        assert!(!state.observe(95, 10, &Err(ClientError::Public(PublicError::overloaded()))));
        assert!(!state.observe(95, 10, &Err(ClientError::ConnectionFailure)));
        // Reaching target app seq while admin frontier still lags must wait for
        // fence admin seq AND must not exit on a single transient StorageUnavailable.
        assert!(!state.observe(95, 10, &Ok(follower_health_at(95, 9))));
        assert!(!state.observe(
            95,
            10,
            &Err(ClientError::Public(PublicError::storage_unavailable()))
        ));
        // Once both app and admin frontiers reach the fenced targets, drain completes immediately.
        assert!(state.observe(95, 10, &Ok(follower_health_at(95, 10))));

        // Already-withdrawn stage (including empty application frontier `0`) requires
        // sustained StorageUnavailable polls so one transient blip cannot cut over early.
        let mut withdrawn = FencedStageDrainState::default();
        assert!(!withdrawn.observe(1, 5, &Ok(follower_health_at(0, 4))));
        assert!(!withdrawn.observe(
            1,
            5,
            &Err(ClientError::Public(PublicError::storage_unavailable()))
        ));
        assert!(!withdrawn.observe(
            1,
            5,
            &Err(ClientError::Public(PublicError::storage_unavailable()))
        ));
        assert!(withdrawn.observe(
            1,
            5,
            &Err(ClientError::Public(PublicError::storage_unavailable()))
        ));
    }

    #[test]
    fn online_upgrade_promotion_receipt_refuses_missing_receipt_or_nonzero_rpo() {
        assert_eq!(
            validate_online_upgrade_promotion_receipt(
                &v1::PromoteFollowerResponse { receipt: None },
                Some(95),
                4,
            )
            .map_err(|(code, _)| code),
            Err("stage_promotion_missing_receipt")
        );

        let lagging_receipt = v1::PromoteFollowerResponse {
            receipt: Some(v1::FollowerPromotionReceipt {
                operation_id: vec![1; 16],
                target: None,
                registration_generation: 2,
                administration_sequence: 4,
                applied_application_frontier: Some(v1::FrontierPosition {
                    position: Some(v1::frontier_position::Position::AppliedThrough(94)),
                }),
                history_incarnation: 2,
                leadership_epoch: 1,
                application_rpo: 1,
                replayed: false,
                handoff_promotion_receipt: Vec::new(),
            }),
        };
        assert_eq!(
            validate_online_upgrade_promotion_receipt(&lagging_receipt, Some(95), 4)
                .map_err(|(code, _)| code),
            Err("stage_promotion_rpo_nonzero")
        );

        // V3 promotion allocates administration_sequence = pre_promotion_admin + 3,
        // so fence_admin_seq = 4 requires receipt.administration_sequence >= 7.
        for lagging_admin_seq in [3_u64, 4, 5, 6] {
            let lagging_admin_receipt = v1::PromoteFollowerResponse {
                receipt: Some(v1::FollowerPromotionReceipt {
                    applied_application_frontier: Some(v1::FrontierPosition {
                        position: Some(v1::frontier_position::Position::AppliedThrough(95)),
                    }),
                    application_rpo: 0,
                    administration_sequence: lagging_admin_seq,
                    ..lagging_receipt.receipt.clone().unwrap()
                }),
            };
            assert_eq!(
                validate_online_upgrade_promotion_receipt(&lagging_admin_receipt, Some(95), 4)
                    .map_err(|(code, _)| code),
                Err("stage_promotion_rpo_nonzero"),
                "administration_sequence {lagging_admin_seq} lags fence_admin_seq 4"
            );
        }

        let exact_receipt = v1::PromoteFollowerResponse {
            receipt: Some(v1::FollowerPromotionReceipt {
                applied_application_frontier: Some(v1::FrontierPosition {
                    position: Some(v1::frontier_position::Position::AppliedThrough(95)),
                }),
                application_rpo: 0,
                administration_sequence: 7,
                ..lagging_receipt.receipt.unwrap()
            }),
        };
        assert_eq!(
            validate_online_upgrade_promotion_receipt(&exact_receipt, Some(95), 4),
            Ok(())
        );
    }

    // req: REP-005, REC-001
    #[test]
    fn online_upgrade_swap_journal_resumes_interrupted_renames_and_refuses_ambiguity() {
        let dir =
            std::env::temp_dir().join(format!("riffdb-swap-journal-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let stage_dir = dir.join(".riffdb-online-upgrade-test");
        let stage_data = stage_dir.join("data");
        let retained_dir = stage_dir.join("predecessor-retained");
        fs::create_dir_all(&stage_data).unwrap();
        fs::create_dir_all(&retained_dir).unwrap();

        let target_db = dir.join("riffdb.redb");
        let stage_db = stage_data.join("riffdb.redb");
        let journal_path = stage_dir.join(SWAP_JOURNAL_FILE);

        // Simulate crash mid-MovingPredecessor: primary moved to retained, marker still at target.
        fs::write(retained_dir.join("riffdb.redb"), b"old-db").unwrap();
        fs::write(
            with_sidecar_suffix(&target_db, ".riffdb-format"),
            b"old-fmt",
        )
        .unwrap();
        fs::write(&stage_db, b"new-db").unwrap();
        fs::write(with_sidecar_suffix(&stage_db, ".riffdb-format"), b"new-fmt").unwrap();

        let journal = OnlineUpgradeSwapJournalV1 {
            schema: SWAP_JOURNAL_SCHEMA_V1.to_owned(),
            database_id: "018f0f8b-7c6d-7e31-8a4f-2c2d37a52b10".to_owned(),
            fence_operation_id: "00112233445566778899aabbccddeeff".to_owned(),
            promote_operation_id: "ffeeddccbbaa99887766554433221100".to_owned(),
            target_db: target_db.clone(),
            stage_db: stage_db.clone(),
            retained_dir: retained_dir.clone(),
            predecessor_suffixes: vec![String::new(), ".riffdb-format".to_owned()],
            successor_suffixes: vec![String::new(), ".riffdb-format".to_owned()],
            phase: SwapJournalPhaseV1::MovingPredecessor,
            completed_predecessor_count: 1,
            completed_successor_count: 0,
            original_uid: None,
            original_gid: None,
        };
        write_swap_journal(&journal_path, &journal).unwrap();

        let finished = resume_online_upgrade_swap_journal(
            &journal_path,
            #[cfg(unix)]
            None,
        )
        .unwrap();
        assert_eq!(finished.phase, SwapJournalPhaseV1::Completed);
        assert_eq!(fs::read(&target_db).unwrap(), b"new-db");
        assert_eq!(
            fs::read(with_sidecar_suffix(&target_db, ".riffdb-format")).unwrap(),
            b"new-fmt"
        );
        assert_eq!(
            fs::read(retained_dir.join("riffdb.redb")).unwrap(),
            b"old-db"
        );
        assert_eq!(
            fs::read(retained_dir.join("riffdb.redb.riffdb-format")).unwrap(),
            b"old-fmt"
        );

        // Re-running a completed journal is an idempotent no-op.
        let replayed = resume_online_upgrade_swap_journal(
            &journal_path,
            #[cfg(unix)]
            None,
        )
        .unwrap();
        assert_eq!(replayed.phase, SwapJournalPhaseV1::Completed);

        // Ambiguous both-exist state fails closed without clobbering either file.
        let ambig_src = dir.join("ambig-src");
        let ambig_dst = dir.join("ambig-dst");
        fs::write(&ambig_src, b"a").unwrap();
        fs::write(&ambig_dst, b"b").unwrap();
        assert!(
            execute_resumable_swap_step(
                &ambig_src,
                &ambig_dst,
                #[cfg(unix)]
                None,
            )
            .is_err()
        );
        assert_eq!(fs::read(&ambig_src).unwrap(), b"a");
        assert_eq!(fs::read(&ambig_dst).unwrap(), b"b");

        let _ = fs::remove_dir_all(&dir);
    }

    // req: REP-005, REC-001
    #[test]
    fn predecessor_identity_follows_daemon_config_precedence_and_fails_closed() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("server.toml");
        let other = dir.path().join("other.toml");
        fs::write(&config, b"").unwrap();
        fs::write(&other, b"").unwrap();
        let os = |text: &str| OsString::from(text);
        let env_config =
            |path: &Path| Some(vec![(os("RIFFDB_CONFIG"), path.as_os_str().to_os_string())]);
        let process = |argv: Vec<OsString>, environ| InspectedProcess {
            argv,
            environ,
            cwd: Some(dir.path().to_path_buf()),
        };

        assert!(
            process(
                vec![os("/opt/riffdb/riffdbd"), os("--config"), os("server.toml")],
                None
            )
            .is_riffdbd_for_config(&config),
            "--config relative to the process cwd identifies the daemon"
        );
        assert!(
            process(vec![os("riffdbd")], env_config(&config)).is_riffdbd_for_config(&config),
            "RIFFDB_CONFIG identifies a daemon started without --config"
        );
        assert!(
            !process(vec![os("riffdbd")], None).is_riffdbd_for_config(&config),
            "an unreadable environment must fail closed"
        );
        assert!(
            !process(vec![os("riffdbd")], Some(Vec::new())).is_riffdbd_for_config(&config),
            "a daemon with no configuration source cannot be matched"
        );
        assert!(
            !process(
                vec![
                    os("riffdbd"),
                    os("--config"),
                    other.clone().into_os_string()
                ],
                env_config(&config)
            )
            .is_riffdbd_for_config(&config),
            "--config wins over RIFFDB_CONFIG, as it does in the daemon"
        );
        assert!(
            !process(vec![os("riffdbd")], env_config(&other)).is_riffdbd_for_config(&config),
            "a daemon for another configuration must not be matched"
        );
        assert!(
            !process(vec![os("bash")], env_config(&config)).is_riffdbd_for_config(&config),
            "a process that inherited RIFFDB_CONFIG but is not riffdbd must not be matched"
        );
    }

    /// Runs the swap gate and reports whether a live holder refused it.
    fn predecessor_database_lock_is_contended(
        database_path: &Path,
        primary_backup_root: &Path,
        retained_database_path: Option<&Path>,
    ) -> Result<bool, io::Error> {
        let no_retained = database_path.with_extension("no-retained-copy");
        match acquire_swap_owner_lock(
            database_path,
            primary_backup_root,
            retained_database_path.unwrap_or(&no_retained),
            None,
        ) {
            Ok(_guard) => Ok(false),
            Err(PromotedStoreSwapError::DatabaseLockHeld) => Ok(true),
            Err(_) => Err(io::Error::other("lock probe failed")),
        }
    }

    // F-09/F-49: a live riffdbd whose backup root cannot be observed must not be
    // signalled on the assumption that it matches.
    // req: REP-005, REC-001
    #[test]
    fn unobserved_daemon_backup_root_fails_closed() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("server.toml");
        let root = dir.path().join("backups");
        let other = dir.path().join("other");
        let expected = PredecessorExpectation {
            server_config: &config,
            backup_root: &root,
            config_backup_root: &root,
        };
        #[cfg(target_os = "linux")]
        assert_eq!(
            check_declared_backup_root(DeclaredBackupRoot::Unknown, expected),
            Err(PredecessorPidStopError::IdentityUnverified)
        );
        assert_eq!(
            check_declared_backup_root(DeclaredBackupRoot::FromConfig, expected),
            Ok(())
        );
        assert_eq!(
            check_declared_backup_root(DeclaredBackupRoot::Override(root.clone()), expected),
            Ok(())
        );
        assert_eq!(
            check_declared_backup_root(DeclaredBackupRoot::Override(other), expected),
            Err(PredecessorPidStopError::BackupRootMismatch)
        );
    }

    struct SwapFixture {
        _temp: tempfile::TempDir,
        target_db: PathBuf,
        stage_db: PathBuf,
        retained_dir: PathBuf,
        stage_backups: PathBuf,
        backup_root: PathBuf,
        journal_path: PathBuf,
    }

    impl SwapFixture {
        fn new() -> Self {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path().to_path_buf();
            let stage_dir =
                root.join(".riffdb-online-upgrade-riffdb.redb-0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a");
            let retained_dir = stage_dir.join("predecessor-retained");
            fs::create_dir_all(stage_dir.join("data")).unwrap();
            fs::create_dir_all(&retained_dir).unwrap();
            Self {
                target_db: root.join("riffdb.redb"),
                stage_db: stage_dir.join("data").join("riffdb.redb"),
                retained_dir,
                stage_backups: stage_dir.join("backups"),
                backup_root: root.join("backups"),
                journal_path: stage_dir.join(SWAP_JOURNAL_FILE),
                _temp: temp,
            }
        }

        fn owner_lock_path(&self) -> PathBuf {
            self.backup_root.join(".maintenance").join("owner.lock")
        }

        fn create_owner_lock(&self) {
            fs::create_dir_all(self.backup_root.join(".maintenance")).unwrap();
            fs::write(self.owner_lock_path(), b"").unwrap();
        }

        fn write_journal(&self, phase: SwapJournalPhaseV1, completed_predecessor_count: usize) {
            write_swap_journal(
                &self.journal_path,
                &OnlineUpgradeSwapJournalV1 {
                    schema: SWAP_JOURNAL_SCHEMA_V1.to_owned(),
                    database_id: "018f0f8b-7c6d-7e31-8a4f-2c2d37a52b10".to_owned(),
                    fence_operation_id: "00112233445566778899aabbccddeeff".to_owned(),
                    promote_operation_id: "ffeeddccbbaa99887766554433221100".to_owned(),
                    target_db: self.target_db.clone(),
                    stage_db: self.stage_db.clone(),
                    retained_dir: self.retained_dir.clone(),
                    predecessor_suffixes: vec![String::new()],
                    successor_suffixes: vec![String::new()],
                    phase,
                    completed_predecessor_count,
                    completed_successor_count: 0,
                    original_uid: None,
                    original_gid: None,
                },
            )
            .unwrap();
        }

        fn swap(&self) -> Result<(), PromotedStoreSwapError> {
            swap_promoted_store_into_place_journaled(
                "018f0f8b-7c6d-7e31-8a4f-2c2d37a52b10",
                "00112233445566778899aabbccddeeff",
                "ffeeddccbbaa99887766554433221100",
                &self.target_db,
                &self.stage_db,
                &self.retained_dir,
                &self.stage_backups,
                &self.backup_root,
            )
        }
    }

    /// What a daemon starting now would see: storage takes `owner.lock` with a
    /// non-blocking exclusive `flock` and refuses to start when it is held.
    fn daemon_could_take_owner_lock(path: &Path) -> bool {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .unwrap();
        match file.try_lock() {
            Ok(()) => {
                file.unlock().unwrap();
                true
            }
            Err(fs::TryLockError::WouldBlock) => false,
            Err(fs::TryLockError::Error(error)) => panic!("owner.lock probe failed: {error}"),
        }
    }

    // F-09/F-49: the swap keeps the maintenance owner lock from the probe to the
    // last rename, so a supervisor-restarted daemon cannot open the old store
    // between the probe and the renames.
    // req: REP-005, REC-001
    #[test]
    fn swap_holds_owner_lock_across_every_rename_and_releases_it_after() {
        let fixture = SwapFixture::new();
        fixture.create_owner_lock();
        fs::write(&fixture.target_db, b"old-db").unwrap();
        fs::write(&fixture.stage_db, b"new-db").unwrap();
        fixture.write_journal(SwapJournalPhaseV1::ReceiptsCopied, 0);

        let observed = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let recorder = std::rc::Rc::clone(&observed);
        let owner_lock = fixture.owner_lock_path();
        swap_rename_observer::set(Some(Box::new(move || {
            recorder
                .borrow_mut()
                .push(daemon_could_take_owner_lock(&owner_lock));
        })));
        let outcome = fixture.swap();
        swap_rename_observer::set(None);

        outcome.expect("swap completes");
        assert_eq!(
            *observed.borrow(),
            vec![false, false],
            "a daemon start must be refused at both the predecessor and the successor rename"
        );
        assert_eq!(fs::read(&fixture.target_db).unwrap(), b"new-db");
        assert_eq!(
            fs::metadata(fixture.owner_lock_path()).unwrap().len(),
            0,
            "owner.lock must stay empty or storage rejects it as corrupt"
        );
        assert!(
            daemon_could_take_owner_lock(&fixture.owner_lock_path()),
            "the owner lock must be released once the swap has finished"
        );
    }

    // F-09/F-49: a probe that found neither an owner lock nor a database file has
    // verified nothing and must not let the swap proceed.
    // req: REP-005, REC-001
    #[test]
    fn swap_fails_closed_when_the_lock_probe_had_nothing_to_check() {
        // No journal: the database file must exist, so its absence is not a pass.
        let fresh = SwapFixture::new();
        fs::write(&fresh.stage_db, b"new-db").unwrap();
        assert!(matches!(
            fresh.swap(),
            Err(PromotedStoreSwapError::LockProbeFailed)
        ));
        assert_eq!(fs::read(&fresh.stage_db).unwrap(), b"new-db");

        // Journal has not started moving files: same.
        let not_started = SwapFixture::new();
        fs::write(&not_started.stage_db, b"new-db").unwrap();
        not_started.write_journal(SwapJournalPhaseV1::ReceiptsCopied, 0);
        assert!(matches!(
            not_started.swap(),
            Err(PromotedStoreSwapError::LockProbeFailed)
        ));
        assert_eq!(fs::read(&not_started.stage_db).unwrap(), b"new-db");

        // Mid-swap with the database renamed away but no retained copy either:
        // nothing at all was probed.
        let nothing = SwapFixture::new();
        fs::write(&nothing.stage_db, b"new-db").unwrap();
        nothing.write_journal(SwapJournalPhaseV1::MovingSuccessor, 1);
        assert!(matches!(
            nothing.swap(),
            Err(PromotedStoreSwapError::LockProbeFailed)
        ));

        // Legitimate mid-swap states: the database file was renamed into the
        // retained directory, which is probed instead.
        for (phase, completed) in [
            (SwapJournalPhaseV1::MovingPredecessor, 0),
            (SwapJournalPhaseV1::MovingPredecessor, 1),
            (SwapJournalPhaseV1::MovingSuccessor, 1),
        ] {
            let resumed = SwapFixture::new();
            fs::write(resumed.retained_dir.join("riffdb.redb"), b"old-db").unwrap();
            fs::write(&resumed.stage_db, b"new-db").unwrap();
            resumed.write_journal(phase, completed);
            resumed.swap().expect("mid-swap resume completes");
            assert_eq!(fs::read(&resumed.target_db).unwrap(), b"new-db");
        }

        // A held retained copy still refuses the resume.
        let held = SwapFixture::new();
        let retained = held.retained_dir.join("riffdb.redb");
        fs::write(&retained, b"old-db").unwrap();
        fs::write(&held.stage_db, b"new-db").unwrap();
        held.write_journal(SwapJournalPhaseV1::MovingSuccessor, 1);
        let holder = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&retained)
            .unwrap();
        holder.try_lock().unwrap();
        assert!(matches!(
            held.swap(),
            Err(PromotedStoreSwapError::DatabaseLockHeld)
        ));
        assert!(!held.target_db.exists());
    }

    // req: REP-005, REC-001
    #[test]
    fn online_upgrade_lock_probe_detects_live_predecessor_owner_lock() {
        let dir = std::env::temp_dir().join(format!(
            "riffdb-upgrade-lock-probe-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let db_path = dir.join("riffdb.redb");
        let backup_root = dir.join("backups");
        let maint_dir = backup_root.join(".maintenance");
        fs::create_dir_all(&maint_dir).unwrap();
        fs::write(&db_path, b"db").unwrap();
        let owner_lock_path = maint_dir.join("owner.lock");
        fs::write(&owner_lock_path, b"").unwrap();

        assert!(
            !predecessor_database_lock_is_contended(&db_path, &backup_root, None)
                .expect("unlocked probe succeeds"),
            "unlocked files must not report contention"
        );

        let held = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&owner_lock_path)
            .unwrap();
        held.try_lock().expect("acquire owner.lock");
        assert!(
            predecessor_database_lock_is_contended(&db_path, &backup_root, None)
                .expect("contended probe succeeds"),
            "held .maintenance/owner.lock must report predecessor_still_running contention"
        );
        drop(held);
        assert!(
            !predecessor_database_lock_is_contended(&db_path, &backup_root, None)
                .expect("released probe succeeds"),
            "releasing owner.lock must clear contention"
        );

        // F-09/F-49: lock held on retained predecessor database file is also detected.
        let retained_db = dir.join("retained.redb");
        fs::write(&retained_db, b"retained").unwrap();
        let retained_lock = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&retained_db)
            .unwrap();
        retained_lock.try_lock().expect("acquire retained db lock");
        assert!(
            predecessor_database_lock_is_contended(&db_path, &backup_root, Some(&retained_db))
                .expect("retained probe succeeds"),
            "held retained database lock must report contention"
        );
        drop(retained_lock);

        let _ = fs::remove_dir_all(&dir);
    }

    // req: REP-005, REC-001
    #[tokio::test]
    async fn f09_f49_resume_swap_probes_locks_even_with_dead_predecessor_pid_and_fails_closed_on_corrupt_journal()
     {
        let dir = std::env::temp_dir().join(format!(
            "riffdb-f09-f49-swap-resume-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let stage_dir =
            dir.join(".riffdb-online-upgrade-riffdb.redb-0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f");
        let server_config = dir.join("server.toml");
        let stage_data = stage_dir.join("data");
        let retained_dir = stage_dir.join("predecessor-retained");
        let backup_root = dir.join("backups");
        let maint_dir = backup_root.join(".maintenance");
        fs::create_dir_all(&stage_data).unwrap();
        fs::create_dir_all(&retained_dir).unwrap();
        fs::create_dir_all(&maint_dir).unwrap();
        fs::write(&server_config, b"").unwrap();

        let target_db = dir.join("riffdb.redb");
        let stage_db = stage_data.join("riffdb.redb");
        let journal_path = stage_dir.join(SWAP_JOURNAL_FILE);
        fs::write(&target_db, b"old-db").unwrap();
        fs::write(&stage_db, b"new-db").unwrap();
        let owner_lock_path = maint_dir.join("owner.lock");
        fs::write(&owner_lock_path, b"").unwrap();

        // Case 0: a corrupt swap journal in ANOTHER database's stage directory
        // must not block this database's upgrade.
        let sibling_stage =
            dir.join(".riffdb-online-upgrade-other.redb-1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e");
        fs::create_dir_all(&sibling_stage).unwrap();
        fs::write(sibling_stage.join(SWAP_JOURNAL_FILE), b"{not-valid-json").unwrap();
        assert!(
            try_resume_interrupted_online_upgrade_swap(
                CommandIdentity::StorageUpgrade,
                &dir,
                &target_db,
                "riffdb.redb",
                &backup_root,
                PredecessorStopRequest {
                    expected: PredecessorExpectation {
                        server_config: &server_config,
                        backup_root: &backup_root,
                        config_backup_root: &backup_root,
                    },
                    pid: None,
                    systemd: None,
                },
            )
            .await
            .is_none(),
            "a sibling database's corrupt swap journal must not block this database"
        );

        // Case 1: corrupt swap.journal must fail closed with corrupt_swap_journal (never silently skipped).
        fs::write(&journal_path, b"{not-valid-json").unwrap();
        let corrupt = try_resume_interrupted_online_upgrade_swap(
            CommandIdentity::StorageUpgrade,
            &dir,
            &target_db,
            "riffdb.redb",
            &backup_root,
            PredecessorStopRequest {
                expected: PredecessorExpectation {
                    server_config: &server_config,
                    backup_root: &backup_root,
                    config_backup_root: &backup_root,
                },
                pid: None,
                systemd: None,
            },
        )
        .await
        .expect("corrupt swap.journal must return terminal error");
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        corrupt.emit(crate::cli::OutputMode::Json, &mut stdout, &mut stderr);
        let corrupt_out = format!(
            "{}{}",
            String::from_utf8_lossy(&stdout),
            String::from_utf8_lossy(&stderr)
        );
        assert!(
            corrupt_out.contains("corrupt_swap_journal"),
            "corrupt swap.journal must fail closed with corrupt_swap_journal, got: {corrupt_out}"
        );
        assert!(
            corrupt_out.contains(&journal_path.display().to_string()),
            "corrupt_swap_journal must name the offending journal path, got: {corrupt_out}"
        );

        // Case 2: valid in-progress swap.journal + dead --predecessor-pid + live held owner.lock
        // (simulating a supervisor-restarted daemon) MUST refuse with predecessor_still_running.
        let journal = OnlineUpgradeSwapJournalV1 {
            schema: SWAP_JOURNAL_SCHEMA_V1.to_owned(),
            database_id: "018f0f8b-7c6d-7e31-8a4f-2c2d37a52b10".to_owned(),
            fence_operation_id: "00112233445566778899aabbccddeeff".to_owned(),
            promote_operation_id: "ffeeddccbbaa99887766554433221100".to_owned(),
            target_db: target_db.clone(),
            stage_db: stage_db.clone(),
            retained_dir: retained_dir.clone(),
            predecessor_suffixes: vec![String::new()],
            successor_suffixes: vec![String::new()],
            phase: SwapJournalPhaseV1::MovingPredecessor,
            completed_predecessor_count: 0,
            completed_successor_count: 0,
            original_uid: None,
            original_gid: None,
        };
        write_swap_journal(&journal_path, &journal).unwrap();

        let held = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&owner_lock_path)
            .unwrap();
        held.try_lock().expect("hold owner.lock");

        // Use a PID that is guaranteed not alive (outside Linux pid_max=4194304).
        let dead_pid = 4_194_300_u32;
        let refused = try_resume_interrupted_online_upgrade_swap(
            CommandIdentity::StorageUpgrade,
            &dir,
            &target_db,
            "riffdb.redb",
            &backup_root,
            PredecessorStopRequest {
                expected: PredecessorExpectation {
                    server_config: &server_config,
                    backup_root: &backup_root,
                    config_backup_root: &backup_root,
                },
                pid: Some(dead_pid),
                systemd: None,
            },
        )
        .await
        .expect("contended lock must refuse swap resume even when --predecessor-pid is dead");
        stdout.clear();
        stderr.clear();
        refused.emit(crate::cli::OutputMode::Json, &mut stdout, &mut stderr);
        let refused_out = format!(
            "{}{}",
            String::from_utf8_lossy(&stdout),
            String::from_utf8_lossy(&stderr)
        );
        assert!(
            refused_out.contains("predecessor_still_running"),
            "dead --predecessor-pid must still run lock probe and refuse contended lock, got: {refused_out}"
        );
        assert_eq!(
            fs::read(&target_db).unwrap(),
            b"old-db",
            "refused swap resume must not touch target database"
        );
        drop(held);

        let _ = fs::remove_dir_all(&dir);
    }
}
