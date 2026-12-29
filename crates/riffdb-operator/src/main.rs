#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    deny(
        clippy::expect_used,
        clippy::panic,
        clippy::unreachable,
        clippy::unwrap_used
    )
)]

//! `riffdb-operator` binary entry point (`ADR-0443`).

use std::fs;
use std::io::{self, Write as _};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use clap::{Args, Parser, Subcommand};
use riffdb_operator::backup_sync::{S3BackupSyncStore, load_s3_credentials_from_dir_or_env};
use riffdb_operator::crd::{ObjectStoreSpec, all_crds, render_all_crds_yaml, render_crd_yaml};
use riffdb_operator::ports::{ObjectStoragePort as _, SystemClock};
use riffdb_operator::runtime::run_controller_manager;
use riffdb_operator::validation::{ValidationError, validate_backup_name};
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(
    name = "riffdb-operator",
    version,
    about = "First-party Kubernetes Operator for RiffDB (ADR-0443)"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Emits canonical `riffdb.dev/v1alpha1` CustomResourceDefinition YAML.
    Crds {
        /// Optional directory to write one YAML file per CRD instead of stdout.
        #[arg(long, value_name = "DIR")]
        output_dir: Option<PathBuf>,
    },
    /// Runs the Kubernetes controller manager (`ADR-0443`).
    Run {
        /// Optional single namespace to restrict watches to.
        #[arg(long, value_name = "NAMESPACE")]
        namespace: Option<String>,
        /// Bind address for `/healthz` and `/readyz` HTTP probes.
        #[arg(long, default_value = "0.0.0.0:8081", value_name = "ADDR")]
        health_probe_bind_addr: String,
        /// Writable temporary directory for SHA-256-keyed public CA PEM trust roots.
        #[arg(long, default_value = "/tmp/riffdb-operator-ca", value_name = "DIR")]
        trust_root_dir: PathBuf,
        /// Local backup staging root used by off-cluster backup/restore sync.
        #[arg(
            long,
            default_value = "/tmp/riffdb-operator-backups",
            value_name = "DIR"
        )]
        backup_root_dir: PathBuf,
    },
    /// First-party read-only S3/RustFS backup sync agent (`ADR-0443` Decision 2).
    BackupSyncAgent {
        #[command(subcommand)]
        action: BackupSyncAction,
    },
    /// First-party zero-`pods/exec` loopback bootstrap agent (`ADR-0445` Decision 4).
    BootstrapAgent {
        /// Localhost RiffDB application TLS port (always dialed strictly over `127.0.0.1`).
        #[arg(long, default_value_t = 7443)]
        port: u16,
        /// Server authentication audience string.
        #[arg(long)]
        audience: String,
        /// Path to the application CA trust root PEM (`/run/riffdb-protected/riffdb-ca.pem`).
        #[arg(long, default_value = "/run/riffdb-protected/riffdb-ca.pem")]
        trust_root: PathBuf,
        /// Writable data directory for idempotent local bootstrap recovery files.
        #[arg(long, default_value = "/var/lib/riffdb/data")]
        data_dir: PathBuf,
    },
}

#[derive(Debug, Subcommand)]
enum BackupSyncAction {
    /// Holds the sidecar container alive cleanly until SIGTERM/SIGINT so the operator can invoke upload/download via exec.
    Hold,
    /// Verifies a published local backup directory read-only and uploads it to S3.
    Upload(BackupSyncCommonArgs),
    /// Downloads a backup from S3, verifies every SHA-256 digest, and atomically places it.
    Download {
        #[command(flatten)]
        common: BackupSyncCommonArgs,
        /// Optional pinned SHA-256 hex digest of `manifest.riffdb`.
        #[arg(long, value_name = "SHA256_HEX")]
        expected_manifest_sha256: Option<String>,
    },
}

#[derive(Debug, Args)]
struct BackupSyncCommonArgs {
    /// Local RiffDB `backup_root` directory (the agent never touches `.maintenance/`).
    #[arg(long, value_name = "DIR")]
    backup_root: PathBuf,
    /// Canonical `BackupNameV1` directory name under `backup_root`.
    #[arg(long, value_name = "NAME")]
    backup_name: String,
    /// Target S3-compatible bucket name.
    #[arg(long, value_name = "BUCKET")]
    bucket: String,
    /// Optional S3 key prefix.
    #[arg(long, default_value = "", value_name = "PREFIX")]
    prefix: String,
    /// S3-compatible endpoint URL (for example `https://s3.us-east-1.amazonaws.com` or RustFS).
    #[arg(long, value_name = "URL")]
    endpoint: String,
    /// S3 region name.
    #[arg(long, default_value = "us-east-1", value_name = "REGION")]
    region: String,
    /// Use path-style S3 addressing (`<endpoint>/<bucket>/<key>`).
    #[arg(long)]
    force_path_style: bool,
    /// Permit `http://` endpoint strictly for in-cluster testing (for example RustFS).
    #[arg(long)]
    allow_insecure_http: bool,
    /// Optional mounted Kubernetes Secret directory containing `access_key_id` and `secret_access_key`.
    #[arg(long, value_name = "DIR")]
    credentials_dir: Option<PathBuf>,
}

#[tokio::main]
async fn main() -> ExitCode {
    init_tracing();
    let cli = Cli::parse();
    match dispatch(cli.command).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            tracing::error!(error = %message, "riffdb-operator exited with error");
            ExitCode::FAILURE
        }
    }
}

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .json()
        .with_env_filter(filter)
        .with_writer(io::stderr)
        .try_init();
}

async fn dispatch(command: Command) -> Result<(), String> {
    match command {
        Command::Crds { output_dir } => emit_crds(output_dir),
        Command::Run {
            namespace,
            health_probe_bind_addr,
            trust_root_dir,
            backup_root_dir,
        } => {
            run_controller_manager(
                namespace,
                health_probe_bind_addr,
                trust_root_dir,
                backup_root_dir,
            )
            .await
        }
        Command::BackupSyncAgent { action } => run_backup_sync_agent(action).await,
        Command::BootstrapAgent {
            port,
            audience,
            trust_root,
            data_dir,
        } => run_bootstrap_agent(port, audience, trust_root, data_dir).await,
    }
}

async fn run_bootstrap_agent(
    port: u16,
    audience: String,
    trust_root: PathBuf,
    data_dir: PathBuf,
) -> Result<(), String> {
    tracing::info!(
        port,
        audience = %audience,
        trust_root = %trust_root.display(),
        data_dir = %data_dir.display(),
        "riffdb-operator loopback bootstrap-agent standing by (zero pods/exec mode)"
    );
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sigterm) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sigterm.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {}
        () = terminate => {}
    }
    Ok(())
}

async fn run_backup_sync_agent(action: BackupSyncAction) -> Result<(), String> {
    if matches!(action, BackupSyncAction::Hold) {
        let ctrl_c = async {
            let _ = tokio::signal::ctrl_c().await;
        };
        #[cfg(unix)]
        let terminate = async {
            if let Ok(mut sigterm) =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            {
                sigterm.recv().await;
            }
        };
        #[cfg(not(unix))]
        let terminate = std::future::pending::<()>();
        tokio::select! {
            () = ctrl_c => {}
            () = terminate => {}
        }
        return Ok(());
    }
    let store = S3BackupSyncStore::new(Arc::new(SystemClock)).map_err(|err| err.to_string())?;
    match action {
        BackupSyncAction::Hold => Ok(()),
        BackupSyncAction::Upload(args) => {
            let (spec, local_dir) = build_sync_spec_and_path(&args)?;
            let creds = load_s3_credentials_from_dir_or_env(args.credentials_dir.as_deref())
                .map_err(|err| err.to_string())?;
            let receipt = store
                .upload_backup(&spec, &creds, &args.backup_name, &local_dir)
                .await
                .map_err(|err| err.to_string())?;
            let json = serde_json::json!({
                "backup_name": args.backup_name,
                "manifest_sha256": receipt.manifest_sha256,
                "object_store_uri": receipt.object_store_uri,
            });
            write_stdout_line(&json.to_string())
        }
        BackupSyncAction::Download {
            common,
            expected_manifest_sha256,
        } => {
            let (spec, local_dir) = build_sync_spec_and_path(&common)?;
            let creds = load_s3_credentials_from_dir_or_env(common.credentials_dir.as_deref())
                .map_err(|err| err.to_string())?;
            let verified_sha = store
                .download_backup(
                    &spec,
                    &creds,
                    &common.backup_name,
                    expected_manifest_sha256.as_deref(),
                    &local_dir,
                )
                .await
                .map_err(|err| err.to_string())?;
            let json = serde_json::json!({
                "backup_name": common.backup_name,
                "manifest_sha256": verified_sha,
            });
            write_stdout_line(&json.to_string())
        }
    }
}

fn build_sync_spec_and_path(
    args: &BackupSyncCommonArgs,
) -> Result<(ObjectStoreSpec, PathBuf), String> {
    let mut issues = Vec::new();
    validate_backup_name("backup_name", &args.backup_name, &mut issues);
    let spec = ObjectStoreSpec {
        enabled: true,
        bucket: args.bucket.clone(),
        prefix: args.prefix.clone(),
        endpoint: args.endpoint.clone(),
        region: args.region.clone(),
        force_path_style: args.force_path_style,
        allow_insecure_http: args.allow_insecure_http,
        credentials_secret_ref: "agent-mounted".to_owned(),
    };
    spec.validate("objectStore", &mut issues);
    ValidationError::from_issues(issues).map_err(|err| err.to_string())?;
    let local_dir = args.backup_root.join(&args.backup_name);
    Ok((spec, local_dir))
}

fn write_stdout_line(line: &str) -> Result<(), String> {
    let mut stdout = io::stdout().lock();
    stdout
        .write_all(line.as_bytes())
        .and_then(|()| stdout.write_all(b"\n"))
        .and_then(|()| stdout.flush())
        .map_err(|err| format!("failed to write to stdout: {err}"))
}

fn emit_crds(output_dir: Option<PathBuf>) -> Result<(), String> {
    match output_dir {
        Some(dir) => {
            fs::create_dir_all(&dir).map_err(|err| {
                format!("failed to create CRD directory {}: {err}", dir.display())
            })?;
            for item in all_crds() {
                let yaml = render_crd_yaml(&item.crd)
                    .map_err(|err| format!("failed to render {}: {err}", item.filename))?;
                let path = dir.join(item.filename);
                fs::write(&path, yaml)
                    .map_err(|err| format!("failed to write {}: {err}", path.display()))?;
            }
            Ok(())
        }
        None => {
            let combined = render_all_crds_yaml()
                .map_err(|err| format!("failed to render combined CRDs: {err}"))?;
            let mut stdout = io::stdout().lock();
            stdout
                .write_all(combined.as_bytes())
                .map_err(|err| format!("failed to write CRDs to stdout: {err}"))?;
            stdout
                .flush()
                .map_err(|err| format!("failed to flush stdout: {err}"))
        }
    }
}
