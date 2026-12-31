//! `release/distribution/install-riffdb` must stop when it is interrupted.
//!
//! The installer stages each component in a `.pending` path and renames it into
//! place. Its INT/TERM handler used to remove the pending paths and then let the
//! script carry on, so the remaining steps rebuilt and published a partial tree.
//! These tests deliver the signal at an exact point (the first editor asset
//! install) through a wrapper for `install(1)` placed first on `PATH`.

#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

use std::error::Error;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

type TestResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

const TARGET: &str = "x86_64-unknown-linux-gnu";
const WHEEL: &str = "riffdb_application-0.0.0-cp311-abi3-linux_x86_64.whl";
const EDITOR_FILES: &[&str] = &[
    "highlights-v1.json",
    "tree-sitter-riff/grammar.js",
    "tree-sitter-riff/keywords.json",
    "tree-sitter-riff/package.json",
    "tree-sitter-riff/queries/highlights.scm",
    "tree-sitter-riff/tree-sitter.json",
    "tree-sitter-riffql/grammar.js",
    "tree-sitter-riffql/keywords.json",
    "tree-sitter-riffql/package.json",
    "tree-sitter-riffql/queries/highlights.scm",
    "tree-sitter-riffql/tree-sitter.json",
];

/// Sends `$SIGNAL_NAME` to the installer (its parent) the first time it runs, then
/// performs the real install so the installer observes a completed command.
const INSTALL_WRAPPER: &str = r#"#!/usr/bin/env bash
if [[ ! -e "$SIGNAL_STATE/sent" ]]; then
    : >"$SIGNAL_STATE/sent"
    kill -"$SIGNAL_NAME" "$PPID"
fi
exec "$REAL_INSTALL" "$@"
"#;

fn err(message: impl Into<String>) -> Box<dyn Error + Send + Sync> {
    message.into().into()
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("workspace root")
        .to_path_buf()
}

fn write_file(path: &Path, bytes: &[u8], mode: u32) -> TestResult<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(path, bytes)?;
    fs::set_permissions(path, fs::Permissions::from_mode(mode))?;
    Ok(())
}

fn find_on_path(program: &str) -> TestResult<PathBuf> {
    let path = std::env::var_os("PATH").ok_or_else(|| err("PATH is not set"))?;
    std::env::split_paths(&path)
        .map(|dir| dir.join(program))
        .find(|candidate| candidate.is_file())
        .ok_or_else(|| err(format!("{program} not found on PATH")))
}

fn sha256_hex(path: &Path) -> TestResult<String> {
    let output = Command::new("sha256sum").arg(path).output()?;
    if !output.status.success() {
        return Err(err("sha256sum failed"));
    }
    String::from_utf8(output.stdout)?
        .split_whitespace()
        .next()
        .map(str::to_owned)
        .ok_or_else(|| err("sha256sum printed no digest"))
}

/// A complete distribution whose checksum inventory matches its files. Signature
/// verification is replaced by a stand-in `ssh-keygen`, since only the installer's
/// signal handling is under test.
fn write_distribution(distribution: &Path) -> TestResult<()> {
    let mut inventory: Vec<String> = vec![
        format!("bin/{TARGET}/riffdb"),
        format!("bin/{TARGET}/riffdb-driverd"),
        format!("bin/{TARGET}/riffdbd"),
        format!("pypi/{WHEEL}"),
    ];
    inventory.extend(
        EDITOR_FILES
            .iter()
            .map(|relative| format!("share/riffdb/editor/{relative}")),
    );
    let mut checksums = String::new();
    for relative in &inventory {
        let path = distribution.join(relative);
        let mode = if relative.starts_with("bin/") {
            0o755
        } else {
            0o644
        };
        write_file(&path, format!("fixture {relative}\n").as_bytes(), mode)?;
        checksums.push_str(&format!("{}  {relative}\n", sha256_hex(&path)?));
    }
    write_file(
        &distribution.join("checksums.sha256"),
        checksums.as_bytes(),
        0o644,
    )?;
    write_file(
        &distribution.join("checksums.sha256.sig"),
        b"stand-in\n",
        0o644,
    )
}

fn entries(dir: &Path) -> TestResult<Vec<String>> {
    if !dir.exists() {
        return Ok(Vec::new());
    }
    let mut names = Vec::new();
    for entry in fs::read_dir(dir)? {
        names.push(entry?.file_name().to_string_lossy().into_owned());
    }
    names.sort();
    Ok(names)
}

fn interrupted_install_publishes_nothing(signal: &str, expected_exit: i32) -> TestResult<()> {
    let temp = tempfile::Builder::new()
        .prefix("riffdb-install-signal-")
        .tempdir()?;
    let distribution = temp.path().join("distribution");
    let prefix = temp.path().join("prefix");
    let tools = temp.path().join("tools");
    let state = temp.path().join("state");
    fs::create_dir_all(&prefix)?;
    fs::create_dir_all(&state)?;
    write_distribution(&distribution)?;
    let allowed_signers = temp.path().join("allowed_signers");
    write_file(&allowed_signers, b"stand-in\n", 0o600)?;
    write_file(&tools.join("install"), INSTALL_WRAPPER.as_bytes(), 0o755)?;
    write_file(
        &tools.join("ssh-keygen"),
        b"#!/usr/bin/env bash\ncat >/dev/null\nexit 0\n",
        0o755,
    )?;

    let real_install = find_on_path("install")?;
    let mut search = vec![tools.clone()];
    search.extend(std::env::split_paths(
        &std::env::var_os("PATH").ok_or_else(|| err("PATH is not set"))?,
    ));
    let output = Command::new(workspace_root().join("release/distribution/install-riffdb"))
        .env("PATH", std::env::join_paths(search)?)
        .env("REAL_INSTALL", &real_install)
        .env("SIGNAL_STATE", &state)
        .env("SIGNAL_NAME", signal)
        .arg("--distribution")
        .arg(&distribution)
        .args(["--target", TARGET])
        .arg("--prefix")
        .arg(&prefix)
        .arg("--allowed-signers")
        .arg(&allowed_signers)
        .args(["--identity", "tester"])
        .stdin(Stdio::null())
        .output()?;
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(
        state.join("sent").is_file(),
        "the signal must have been delivered during the editor asset install: {stderr}"
    );
    assert_eq!(
        entries(&prefix.join("share/riffdb"))?,
        Vec::<String>::new(),
        "an interrupted install must publish no editor tree and leave no pending directory: {stderr}"
    );
    assert!(
        !prefix.join("public/python").exists(),
        "an interrupted install must not go on to publish the Python runtime: {stderr}"
    );
    assert!(
        !prefix.join("bin/riffdb").exists()
            && !prefix.join("bin/riffdb-driverd").exists()
            && !prefix.join("bin/riffdbd").exists(),
        "an interrupted install must not go on to publish any binary: {stderr}"
    );
    assert_eq!(
        output.status.code(),
        Some(expected_exit),
        "an interrupted install must exit with the signal status: {stderr}"
    );
    Ok(())
}

#[test]
fn sigterm_during_install_cleans_up_and_exits_non_zero() -> TestResult<()> {
    interrupted_install_publishes_nothing("TERM", 143)
}

#[test]
fn sigint_during_install_cleans_up_and_exits_non_zero() -> TestResult<()> {
    interrupted_install_publishes_nothing("INT", 130)
}

/// The same fixture without a signal installs everything, so the interrupted
/// cases fail because of the signal and not because the fixture is incomplete.
#[test]
fn uninterrupted_install_publishes_every_component() -> TestResult<()> {
    let temp = tempfile::Builder::new()
        .prefix("riffdb-install-complete-")
        .tempdir()?;
    let distribution = temp.path().join("distribution");
    let prefix = temp.path().join("prefix");
    let tools = temp.path().join("tools");
    fs::create_dir_all(&prefix)?;
    write_distribution(&distribution)?;
    let allowed_signers = temp.path().join("allowed_signers");
    write_file(&allowed_signers, b"stand-in\n", 0o600)?;
    write_file(
        &tools.join("ssh-keygen"),
        b"#!/usr/bin/env bash\ncat >/dev/null\nexit 0\n",
        0o755,
    )?;
    let mut search = vec![tools.clone()];
    search.extend(std::env::split_paths(
        &std::env::var_os("PATH").ok_or_else(|| err("PATH is not set"))?,
    ));
    let output = Command::new(workspace_root().join("release/distribution/install-riffdb"))
        .env("PATH", std::env::join_paths(search)?)
        .arg("--distribution")
        .arg(&distribution)
        .args(["--target", TARGET])
        .arg("--prefix")
        .arg(&prefix)
        .arg("--allowed-signers")
        .arg(&allowed_signers)
        .args(["--identity", "tester"])
        .stdin(Stdio::null())
        .output()?;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    assert!(prefix.join("bin/riffdb").is_file(), "{stderr}");
    assert!(prefix.join("bin/riffdb-driverd").is_file(), "{stderr}");
    assert!(prefix.join("bin/riffdbd").is_file(), "{stderr}");
    assert!(
        prefix.join("public/python").join(WHEEL).is_file(),
        "{stderr}"
    );
    for relative in EDITOR_FILES {
        assert!(
            prefix.join("share/riffdb/editor").join(relative).is_file(),
            "missing editor asset {relative}: {stderr}"
        );
    }
    Ok(())
}
