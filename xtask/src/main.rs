#![forbid(unsafe_code)]

use std::env;
use std::ffi::OsString;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Command, ExitCode};

fn main() -> ExitCode {
    let repository = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("xtask must be directly beneath the repository root")
        .to_owned();
    let mut arguments = env::args_os().skip(1);
    let Some(command) = arguments.next() else {
        print_help();
        return ExitCode::from(2);
    };

    if command == "-h" || command == "--help" {
        print_help();
        return ExitCode::SUCCESS;
    }

    let (program, forwarded): (PathBuf, Vec<OsString>) = if command == "install" {
        (
            repository.join("scripts/release-source-install"),
            std::iter::once(command).chain(arguments).collect(),
        )
    } else if command == "uninstall" {
        (
            repository.join("scripts/release-source-uninstall"),
            std::iter::once(command).chain(arguments).collect(),
        )
    } else if command == "bootstrap" {
        (
            repository.join("scripts/release-source-bootstrap"),
            arguments.collect(),
        )
    } else if command == "upgrade" {
        (
            repository.join("scripts/release-source-upgrade"),
            std::iter::once(command).chain(arguments).collect(),
        )
    } else {
        eprintln!(
            "unknown cargo riffdb command: {}",
            command.to_string_lossy()
        );
        print_help();
        return ExitCode::from(2);
    };

    let error = Command::new(program)
        .args(forwarded)
        .current_dir(repository)
        .exec();
    eprintln!("failed to execute the RiffDB source command: {error}");
    ExitCode::FAILURE
}

fn print_help() {
    eprintln!(
        "\
RiffDB source installation

Usage:
  cargo riffdb install (--user|--system) [--database ALIAS]... [--from-binaries DIR] [--no-start]
  cargo riffdb upgrade (--user|--system|--config-root DIR) [--from-binaries DIR] [--no-restart]
  cargo riffdb uninstall (--user|--system) [--no-stop]
  cargo riffdb bootstrap (--user|--system) [--database ALIAS] [--register-codex] [--renew]

Commands:
  install    Build and install the three binaries, configuration, and systemd unit
  upgrade    Preflight durable formats, stage online upgrades if needed, install binaries, and verify health
  uninstall  Remove installed binaries and systemd unit while preserving data and keys
  bootstrap  Create or renew generic operator authority and an MCP developer capability
"
    );
}
