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

use clap::{Parser, Subcommand};
use riffdb_operator::crd::{all_crds, render_all_crds_yaml, render_crd_yaml};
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
    /// Runs the Kubernetes controller manager (implemented in WP-1044..WP-1047).
    Run {
        /// Optional single namespace to restrict watches to.
        #[arg(long, value_name = "NAMESPACE")]
        namespace: Option<String>,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    init_tracing();
    let cli = Cli::parse();
    match dispatch(cli.command) {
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

fn dispatch(command: Command) -> Result<(), String> {
    match command {
        Command::Crds { output_dir } => emit_crds(output_dir),
        Command::Run { namespace } => {
            let scope = namespace.as_deref().unwrap_or("<all-namespaces>");
            Err(format!(
                "controller manager runtime for scope {scope} lands in WP-1044..WP-1047"
            ))
        }
    }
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
