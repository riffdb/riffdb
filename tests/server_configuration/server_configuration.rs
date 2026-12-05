#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Process-level precedence and strictness checks for `riffdbd` configuration.

use std::error::Error;
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

const READY_PREFIX: &str = "riffdbd-ready-v1\t";
const START_TIMEOUT: Duration = Duration::from_secs(20);
const CAPABILITY_KEYS: &[u8] = b"riffdb-capability-digest-keys-v1\n1:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n";
const IDEMPOTENCY_KEYS: &[u8] = b"riffdb-idempotency-digest-keys-v1\n1:202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f\n";

type TestResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

#[path = "control_plane.rs"]
mod control_plane;

#[test]
fn help_runs_without_server_configuration() -> TestResult<()> {
    for flag in ["--help", "-h"] {
        let output = Command::new(env!("CARGO_BIN_EXE_riffdbd"))
            .env_clear()
            .arg(flag)
            .output()?;
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(output.stderr.is_empty());
        let usage = std::str::from_utf8(&output.stdout)?;
        assert!(usage.contains("Usage: riffdbd"));
        assert!(usage.contains("--config"));
    }
    Ok(())
}

#[test]
fn toml_environment_and_cli_precedence_start_real_riffdbd() -> TestResult<()> {
    let root = TestRoot::new("precedence")?;
    let paths = ProcessPaths::new(root.path())?;
    let config = paths.write_config("toml.redb", "127.0.0.1:1", "toml", "toml-audience")?;

    let mut command = Command::new(env!("CARGO_BIN_EXE_riffdbd"));
    clear_server_environment(&mut command);
    command
        .arg("--config")
        .arg(&config)
        .arg("--listen")
        .arg("127.0.0.1:0")
        .arg("--environment")
        .arg("cli")
        .arg("--audience")
        .arg("cli-audience")
        .env("RIFFDB_DATABASE", &paths.environment_database)
        .env("RIFFDB_LISTEN", "0.0.0.0:2")
        .env("RIFFDB_ENVIRONMENT", "environment")
        .env("RIFFDB_AUDIENCE", "environment-audience");
    run_to_readiness_and_shutdown(command)?;

    if !paths.environment_database.is_file() || paths.toml_database.exists() {
        return Err("per-field precedence selected the wrong database path".into());
    }
    Ok(())
}

#[test]
fn explicitly_selected_toml_can_supply_every_server_field() -> TestResult<()> {
    let root = TestRoot::new("toml-only")?;
    let paths = ProcessPaths::new(root.path())?;
    let config = paths.write_config(
        "toml.redb",
        "127.0.0.1:0",
        "toml-only",
        "riffdb-grpc-loopback",
    )?;

    let mut command = Command::new(env!("CARGO_BIN_EXE_riffdbd"));
    clear_server_environment(&mut command);
    command.arg("--config").arg(config);
    run_to_readiness_and_shutdown(command)?;
    if !paths.toml_database.is_file() {
        return Err("TOML-selected database was not opened".into());
    }
    Ok(())
}

// Automatic failover runs only over an ADR-0387 control plane (decision 14):
// the hand-built election's `voters` list and an `auto_failover` switch
// without a control plane are refused at start, each with a typed
// configuration error naming its remedy, before any listener opens or store
// is created, whatever else the section holds.
// req: REP-005, CPC-016
#[test]
fn a_configuration_relying_on_the_removed_custom_election_refuses_to_start() -> TestResult<()> {
    let root = TestRoot::new("removed-custom-election")?;
    let paths = ProcessPaths::new(root.path())?;
    let config =
        paths.write_config("toml.redb", "127.0.0.1:0", "quorum", "riffdb-grpc-loopback")?;
    let base = fs::read_to_string(&config)?;
    let voters = [
        "71717171717171717171717171717171",
        "72727272727272727272727272727272",
        "73737373737373737373737373737373",
    ];
    let quorum = "commit_acknowledgement = \"quorum\"\nquorum_ack_followers = 2\n";
    for (section, case, expected) in [
        (
            format!("auto_failover = true\n{quorum}voters = {voters:?}\n"),
            "automatic failover over a voter list",
            control_plane::VOTERS,
        ),
        (
            format!("{quorum}voters = {voters:?}\n"),
            "a voter list alone",
            control_plane::VOTERS,
        ),
        (
            format!("voters = {:?}\n", &voters[..1]),
            "a one-voter list",
            control_plane::VOTERS,
        ),
        (
            format!("auto_failover = true\n{quorum}"),
            "automatic failover alone",
            control_plane::AUTO_FAILOVER,
        ),
    ] {
        fs::write(&config, format!("{base}\n[server.replication]\n{section}"))?;
        let mut command = Command::new(env!("CARGO_BIN_EXE_riffdbd"));
        clear_server_environment(&mut command);
        let mut child = command
            .arg("--config")
            .arg(&config)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        if let Some(mut stdin) = child.stdin.take() {
            let _ = stdin.write_all(b"shutdown\n");
        }
        let output = child.wait_with_output()?;
        let stderr = String::from_utf8(output.stderr)?;
        assert!(!output.status.success(), "{case} reached daemon startup");
        assert!(output.stdout.is_empty(), "{case} opened the listener");
        assert_eq!(
            stderr.trim_end(),
            format!("RDB-CONFIG-0001: {expected}"),
            "{case}"
        );
        assert!(!paths.toml_database.exists(), "{case} created the store");
    }
    // Without them the same quorum section starts, as does an empty voter
    // list beside `auto_failover = false`, which names no voter.
    fs::write(
        &config,
        format!("{base}\n[server.replication]\nauto_failover = false\n{quorum}voters = []\n"),
    )?;
    let mut command = Command::new(env!("CARGO_BIN_EXE_riffdbd"));
    clear_server_environment(&mut command);
    command.arg("--config").arg(&config);
    run_to_readiness_and_shutdown(command)?;
    Ok(())
}

// A database with a control store beside it refuses to start without its
// control plane, before any listener opens. This release ships no control-plane
// configuration and no `riffdb cluster` commands, so the refusal names only a
// remedy an operator can act on and warns against deleting the store
// (docs/operations/FOLLOWER-ADMINISTRATION.md).
// req: CPC-014
#[test]
fn a_control_store_without_a_control_plane_names_a_shipped_remedy() -> TestResult<()> {
    let root = TestRoot::new("control-store-without-plane")?;
    let paths = ProcessPaths::new(root.path())?;
    let config =
        paths.write_config("toml.redb", "127.0.0.1:0", "quorum", "riffdb-grpc-loopback")?;
    let control = riffdb_storage_redb::control_store_path(&paths.toml_database);
    fs::write(&control, b"")?;
    let mut command = Command::new(env!("CARGO_BIN_EXE_riffdbd"));
    clear_server_environment(&mut command);
    let mut child = command
        .arg("--config")
        .arg(&config)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    if let Some(mut stdin) = child.stdin.take() {
        let _ = stdin.write_all(b"shutdown\n");
    }
    let output = child.wait_with_output()?;
    let stderr = String::from_utf8(output.stderr)?;
    assert!(
        !output.status.success(),
        "the member reached daemon startup"
    );
    assert!(output.stdout.is_empty(), "the member opened the listener");
    assert!(
        !stderr.contains("riffdb cluster"),
        "the refusal names a command this release does not ship: {stderr}"
    );
    // The refusal comes after logging starts, so the lifecycle failure event
    // must carry it: `cause: config` alone does not say what to do.
    assert!(
        stderr.contains(
            "RDB-CONFIG-0001: a control store is beside database 'default' but no control plane is configured; the database is a control-plane cluster member, which this release can neither configure nor remove from its cluster: start it with the release that created its control store, and do not delete the control store"
        ),
        "the refusal does not name its cause and remedy: {stderr}"
    );
    assert!(
        !stderr.contains(root.path().to_str().ok_or("non-UTF-8 root")?),
        "the refusal discloses a path: {stderr}"
    );
    assert!(control.exists(), "the refusal removed the control store");
    Ok(())
}

#[test]
// req: REP-003, REC-001
fn two_named_databases_start_on_one_listener_and_create_isolated_files() -> TestResult<()> {
    let root = TestRoot::new("named-databases")?;
    let paths = ProcessPaths::new(root.path())?;
    let alpha = root.path().join("alpha.redb");
    let beta = root.path().join("beta.redb");
    let alpha_backups = root.path().join("alpha-backups");
    let beta_backups = root.path().join("beta-backups");
    fs::create_dir_all(&alpha_backups)?;
    fs::create_dir_all(&beta_backups)?;
    let document = format!(
        "[server]\n\
         grpc_listen = \"127.0.0.1:0\"\n\
         audience = \"riffdb-grpc-loopback\"\n\
         capability_keys = {capability_keys:?}\n\
         idempotency_keys = {idempotency_keys:?}\n\
         \n\
         [databases.alpha]\n\
         path = {alpha:?}\n\
         backup_root = {alpha_backups:?}\n\
         environment = \"development\"\n\
         \n\
         [databases.beta]\n\
         path = {beta:?}\n\
         backup_root = {beta_backups:?}\n\
         environment = \"development\"\n",
        capability_keys = paths
            .capability_keys
            .to_str()
            .ok_or("non-UTF-8 capability path")?,
        idempotency_keys = paths
            .idempotency_keys
            .to_str()
            .ok_or("non-UTF-8 idempotency path")?,
        alpha = alpha.to_str().ok_or("non-UTF-8 alpha path")?,
        beta = beta.to_str().ok_or("non-UTF-8 beta path")?,
        alpha_backups = alpha_backups
            .to_str()
            .ok_or("non-UTF-8 alpha backup path")?,
        beta_backups = beta_backups.to_str().ok_or("non-UTF-8 beta backup path")?,
    );
    let config = root.path().join("riffdb-multi.toml");
    fs::write(&config, document)?;
    let mut command = Command::new(env!("CARGO_BIN_EXE_riffdbd"));
    clear_server_environment(&mut command);
    command.arg("--config").arg(config);
    let stdout = run_to_readiness_and_capture_shutdown(command)?;
    if stdout
        .lines()
        .filter(|line| line.starts_with("riffdb-writer-evidence-v1\t"))
        .count()
        != 2
    {
        return Err("named databases did not emit one writer evidence line per graph".into());
    }
    for database in [&alpha, &beta] {
        let mut area = database.as_os_str().to_os_string();
        area.push(".riffreplication");
        let area = PathBuf::from(area);
        if !area.join("inventory.lock").is_file() || fs::read_dir(&area)?.count() != 1 {
            return Err(
                "named databases did not reserve independent bounded artifact roots".into(),
            );
        }
    }
    if !alpha.is_file() || !beta.is_file() {
        return Err("named databases did not create two isolated storage files".into());
    }
    Ok(())
}

#[test]
fn hosted_mcp_selects_a_named_database_before_authentication() -> TestResult<()> {
    let root = TestRoot::new("named-hosted-mcp")?;
    let paths = ProcessPaths::new(root.path())?;
    let mcp_address = reserve_loopback_address()?;
    let alpha = root.path().join("alpha.redb");
    let beta = root.path().join("beta.redb");
    let alpha_backups = root.path().join("alpha-backups");
    let beta_backups = root.path().join("beta-backups");
    fs::create_dir_all(&alpha_backups)?;
    fs::create_dir_all(&beta_backups)?;
    let document = format!(
        "[server]\n\
         grpc_listen = \"127.0.0.1:0\"\n\
         mcp_listen = {mcp_listen:?}\n\
         audience = \"riffdb-grpc-loopback\"\n\
         capability_keys = {capability_keys:?}\n\
         idempotency_keys = {idempotency_keys:?}\n\
         \n\
         [databases.alpha]\n\
         path = {alpha:?}\n\
         backup_root = {alpha_backups:?}\n\
         environment = \"development\"\n\
         \n\
         [databases.beta]\n\
         path = {beta:?}\n\
         backup_root = {beta_backups:?}\n\
         environment = \"development\"\n",
        mcp_listen = mcp_address.to_string(),
        capability_keys = paths
            .capability_keys
            .to_str()
            .ok_or("non-UTF-8 capability path")?,
        idempotency_keys = paths
            .idempotency_keys
            .to_str()
            .ok_or("non-UTF-8 idempotency path")?,
        alpha = alpha.to_str().ok_or("non-UTF-8 alpha path")?,
        beta = beta.to_str().ok_or("non-UTF-8 beta path")?,
        alpha_backups = alpha_backups
            .to_str()
            .ok_or("non-UTF-8 alpha backup path")?,
        beta_backups = beta_backups.to_str().ok_or("non-UTF-8 beta backup path")?,
    );
    let config = root.path().join("riffdb-hosted-mcp.toml");
    fs::write(&config, document)?;
    let mut command = Command::new(env!("CARGO_BIN_EXE_riffdbd"));
    clear_server_environment(&mut command);
    command.arg("--config").arg(config);
    run_to_readiness_with(command, || {
        // ADR-0391 Amendment 1 decision 5: a selector that selects no
        // database gets exactly the answer a known alias gets with no
        // credential, so an anonymous caller cannot list the aliases.
        let known = hosted_mcp_response(mcp_address, &[("riffdb-database", "alpha")])?;
        if known.status != 401 {
            return Err(format!(
                "hosted MCP answered {} for alpha, expected 401",
                known.status
            )
            .into());
        }
        for selector in [
            &[][..],
            &[("riffdb-database", "alpha"), ("riffdb-database", "beta")][..],
            &[("riffdb-database", "INVALID")][..],
            &[("riffdb-database", "unknown")][..],
        ] {
            let answer = hosted_mcp_response(mcp_address, selector)?;
            if answer != known {
                return Err(format!(
                    "hosted MCP selector {selector:?} answered {answer:?}, not the \
                     known alias's {known:?}"
                )
                .into());
            }
        }
        Ok(())
    })
    .map(|_| ())
}

#[test]
fn safe_defaults_start_from_an_explicit_working_directory() -> TestResult<()> {
    let root = TestRoot::new("defaults")?;
    let config_root = root.path().join("config");
    fs::create_dir_all(root.path().join("data"))?;
    fs::create_dir_all(root.path().join("backups"))?;
    fs::create_dir_all(&config_root)?;
    write_protected(&config_root.join("capability.keys"), CAPABILITY_KEYS)?;
    write_protected(&config_root.join("idempotency.keys"), IDEMPOTENCY_KEYS)?;

    let mut command = Command::new(env!("CARGO_BIN_EXE_riffdbd"));
    clear_server_environment(&mut command);
    command
        .current_dir(root.path())
        .arg("--listen")
        .arg("127.0.0.1:0");
    run_to_readiness_and_shutdown(command)?;
    if !root.path().join("data/riffdb.redb").is_file() {
        return Err("default database path was not opened".into());
    }
    Ok(())
}

#[test]
fn unknown_duplicate_wrong_type_oversize_and_invalid_higher_values_reject() -> TestResult<()> {
    let root = TestRoot::new("strict")?;
    let cases = [
        "[server]\nunknown = true\n".as_bytes().to_vec(),
        "[server]\ndatabase = \"a\"\ndatabase = \"b\"\n"
            .as_bytes()
            .to_vec(),
        "[server]\ngrpc_listen = 7443\n".as_bytes().to_vec(),
        "[unknown]\nvalue = true\n".as_bytes().to_vec(),
        vec![b'x'; 65_537],
    ];
    for (index, bytes) in cases.into_iter().enumerate() {
        let path = root.path().join(format!("invalid-{index}.toml"));
        fs::write(&path, bytes)?;
        assert_config_rejected(["--config", path.to_str().ok_or("non-UTF-8 test path")?])?;
    }

    let paths = ProcessPaths::new(root.path())?;
    let valid = paths.write_config("toml.redb", "127.0.0.1:0", "toml", "riffdb-grpc-loopback")?;
    let mut command = Command::new(env!("CARGO_BIN_EXE_riffdbd"));
    clear_server_environment(&mut command);
    let output = command
        .arg("--config")
        .arg(valid)
        .env("RIFFDB_LISTEN", "")
        .output()?;
    if output.status.success()
        || !output.stdout.is_empty()
        || String::from_utf8_lossy(&output.stderr).contains("127.0.0.1")
    {
        return Err("invalid higher-precedence environment value did not fail closed".into());
    }
    Ok(())
}

#[test]
// req: REC-001, REP-003, DX-003, END-008
fn backup_root_startup_prepares_missing_intermediate_dirs_and_diagnoses_invalid_custody_redacted()
-> TestResult<()> {
    use std::os::unix::fs::{MetadataExt, symlink};

    let root = TestRoot::new("backup-root-custody")?;
    let paths = ProcessPaths::new(root.path())?;
    let data_volume = root.path().join("volume");
    fs::create_dir(&data_volume)?;
    fs::set_permissions(&data_volume, fs::Permissions::from_mode(0o700))?;

    // 1. Fresh startup + restart when intermediate parent (`volume/backups`) of
    //    `backup_root = volume/backups/openfga` does not yet exist.
    let openfga_db = data_volume.join("openfga.redb");
    let openfga_backups = data_volume.join("backups").join("openfga");
    let openfga_projections = data_volume.join("projections").join("openfga");
    let write_named_config = |backup_root: &Path| -> TestResult<PathBuf> {
        let document = format!(
            "[server]\n\
             grpc_listen = \"127.0.0.1:0\"\n\
             audience = \"riffdb-grpc-loopback\"\n\
             capability_keys = {capability_keys:?}\n\
             idempotency_keys = {idempotency_keys:?}\n\
             \n\
             [databases.openfga]\n\
             path = {openfga_db:?}\n\
             backup_root = {backup_root:?}\n\
             projections_root = {openfga_projections:?}\n\
             environment = \"development\"\n",
            capability_keys = paths
                .capability_keys
                .to_str()
                .ok_or("non-UTF-8 capability path")?,
            idempotency_keys = paths
                .idempotency_keys
                .to_str()
                .ok_or("non-UTF-8 idempotency path")?,
            openfga_db = openfga_db.to_str().ok_or("non-UTF-8 db path")?,
            backup_root = backup_root.to_str().ok_or("non-UTF-8 backup_root path")?,
            openfga_projections = openfga_projections
                .to_str()
                .ok_or("non-UTF-8 projections_root path")?,
        );
        let config_path = root.path().join("riffdb-backup-custody.toml");
        fs::write(&config_path, document)?;
        Ok(config_path)
    };

    let config = write_named_config(&openfga_backups)?;
    for attempt in ["fresh", "restart"] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_riffdbd"));
        clear_server_environment(&mut command);
        command.arg("--config").arg(&config);
        run_to_readiness_and_shutdown(command).map_err(|err| {
            format!("{attempt} startup with missing backup_root parent failed: {err}")
        })?;
    }
    let metadata = fs::symlink_metadata(&openfga_backups)?;
    if !metadata.is_dir() || metadata.permissions().mode() & 0o777 != 0o700 {
        return Err("prepared backup_root must be a private 0700 directory".into());
    }

    let assert_refused_backup_root = |backup_root: &Path,
                                      expected_class: &str,
                                      canary: &str|
     -> TestResult<()> {
        let bad_config = write_named_config(backup_root)?;
        let mut command = Command::new(env!("CARGO_BIN_EXE_riffdbd"));
        clear_server_environment(&mut command);
        let output = command
            .arg("--config")
            .arg(&bad_config)
            .args(["--log-format", "json"])
            .output()?;
        if output.status.success() || !output.stdout.is_empty() {
            return Err(format!(
                "expected startup refusal ({expected_class}), but process succeeded"
            )
            .into());
        }
        let stderr = String::from_utf8(output.stderr)?;
        if stderr.contains(canary)
            || stderr.contains(root.path().to_str().ok_or("non-UTF-8 test root path")?)
        {
            return Err(format!("startup failure leaked raw path text in stderr: {stderr}").into());
        }
        let failure_event = stderr
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .find(|record| record["event_code"] == "RDB-LOG-0004")
            .ok_or_else(|| format!("missing RDB-LOG-0004 failure record in: {stderr}"))?;
        let attrs = &failure_event["attributes"];
        if attrs["cause"] != "maintenance_storage"
            || attrs["setting"] != "backup_root"
            || attrs["database_alias"] != "openfga"
            || attrs["class"] != expected_class
            || attrs["fix"].as_str().is_none_or(str::is_empty)
        {
            return Err(format!(
                    "expected actionable redacted backup_root diagnostic for openfga ({expected_class}), got: {failure_event}"
                )
                .into());
        }
        Ok(())
    };

    // 2. Missing ancestor under an unwritable directory (cannot provision missing ancestor).
    let locked_parent = root.path().join("locked-ancestor-canary");
    fs::create_dir(&locked_parent)?;
    fs::set_permissions(&locked_parent, fs::Permissions::from_mode(0o500))?;
    let missing_under_locked = locked_parent
        .join("missing-intermediate-canary")
        .join("openfga");
    let locked_result = assert_refused_backup_root(
        &missing_under_locked,
        "Unavailable",
        "locked-ancestor-canary",
    );
    let _ = fs::set_permissions(&locked_parent, fs::Permissions::from_mode(0o700));
    locked_result?;

    // 3. Ownership / permission refusal on backup_root:
    //    (a) unwritable backup_root directory (mode 0o500)
    let unwritable_backup_root = root.path().join("unwritable-backup-root-canary");
    fs::create_dir(&unwritable_backup_root)?;
    fs::set_permissions(&unwritable_backup_root, fs::Permissions::from_mode(0o500))?;
    let unwritable_result = assert_refused_backup_root(
        &unwritable_backup_root,
        "Unavailable",
        "unwritable-backup-root-canary",
    );
    let _ = fs::set_permissions(&unwritable_backup_root, fs::Permissions::from_mode(0o700));
    unwritable_result?;

    //    (b) foreign-UID-owned directory (e.g., `/var/tmp` owned by UID 0 when running unprivileged)
    if fs::metadata(root.path())?.uid() != 0 && Path::new("/var/tmp").is_dir() {
        assert_refused_backup_root(Path::new("/var/tmp"), "Unavailable", "/var/tmp")?;
    }

    // 4. Symlink refusal on backup_root or an ancestor component.
    let real_target = root.path().join("real-backup-target-canary");
    fs::create_dir(&real_target)?;
    let symlink_backup_root = root.path().join("symlink-backup-root-canary");
    symlink(&real_target, &symlink_backup_root)?;
    assert_refused_backup_root(
        &symlink_backup_root,
        "CorruptData",
        "symlink-backup-root-canary",
    )?;
    assert_refused_backup_root(
        &symlink_backup_root.join("nested-openfga"),
        "CorruptData",
        "symlink-backup-root-canary",
    )?;

    // 5. Corrupted durable maintenance receipt inside a valid backup_root must NOT
    //    be misclassified as a backup_root directory problem or advise deleting entries
    //    from backup_root; it must identify receipt reconciliation and advise restoring
    //    from a verified backup.
    let corrupt_receipt_path = openfga_backups
        .join(".maintenance")
        .join("receipts")
        .join("0195b6f0-0000-7000-8000-000000000001.receipt-v1");
    fs::write(&corrupt_receipt_path, b"corrupt-maintenance-receipt-bytes")?;
    let corrupt_config = write_named_config(&openfga_backups)?;
    let mut corrupt_command = Command::new(env!("CARGO_BIN_EXE_riffdbd"));
    clear_server_environment(&mut corrupt_command);
    let corrupt_output = corrupt_command
        .arg("--config")
        .arg(&corrupt_config)
        .args(["--log-format", "json"])
        .output()?;
    if corrupt_output.status.success() || !corrupt_output.stdout.is_empty() {
        return Err("expected startup refusal on corrupt maintenance receipt".into());
    }
    let corrupt_stderr = String::from_utf8(corrupt_output.stderr)?;
    let corrupt_event = corrupt_stderr
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .find(|record| record["event_code"] == "RDB-LOG-0004")
        .ok_or_else(|| format!("missing RDB-LOG-0004 failure record in: {corrupt_stderr}"))?;
    let corrupt_attrs = &corrupt_event["attributes"];
    if corrupt_attrs["cause"] != "maintenance_storage"
        || corrupt_attrs["setting"] != "maintenance_receipts"
        || corrupt_attrs["origin"] != "receipt_reconciliation"
        || corrupt_attrs["database_alias"] != "openfga"
        || corrupt_attrs["class"] != "CorruptData"
        || corrupt_attrs["fix"]
            != "inspect_corrupt_maintenance_receipts_and_restore_from_verified_backup"
    {
        return Err(format!(
            "corrupt maintenance receipt was misclassified as backup_root directory error: {corrupt_event}"
        )
        .into());
    }

    Ok(())
}

fn assert_config_rejected<const N: usize>(arguments: [&str; N]) -> TestResult<()> {
    let mut command = Command::new(env!("CARGO_BIN_EXE_riffdbd"));
    clear_server_environment(&mut command);
    let output = command.args(arguments).output()?;
    if output.status.success() || !output.stdout.is_empty() {
        return Err("invalid configuration reached process readiness".into());
    }
    let stderr = String::from_utf8(output.stderr)?;
    if !stderr.starts_with("RDB-CONFIG-0001: ") || !stderr.ends_with('\n') || stderr.len() > 256 {
        return Err("invalid configuration did not return one bounded safe diagnostic".into());
    }
    Ok(())
}

fn clear_server_environment(command: &mut Command) {
    for name in [
        "RIFFDB_CONFIG",
        "RIFFDB_DATABASE",
        "RIFFDB_LISTEN",
        "RIFFDB_ENVIRONMENT",
        "RIFFDB_AUDIENCE",
        "RIFFDB_MCP_LISTEN",
        "RIFFDB_MCP_ORIGINS",
        "RIFFDB_BACKUP_ROOT",
        "RIFFDB_CAPABILITY_KEYS",
        "RIFFDB_IDEMPOTENCY_KEYS",
    ] {
        command.env_remove(name);
    }
}

fn run_to_readiness_and_shutdown(command: Command) -> TestResult<()> {
    run_to_readiness_with(command, || Ok(())).map(|_| ())
}

fn run_to_readiness_and_capture_shutdown(command: Command) -> TestResult<String> {
    run_to_readiness_with(command, || Ok(()))
}

fn run_to_readiness_with(
    mut command: Command,
    after_readiness: impl FnOnce() -> TestResult<()>,
) -> TestResult<String> {
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command.spawn()?;
    let stdout = child.stdout.take().ok_or("missing child stdout")?;
    let stderr = child.stderr.take().ok_or("missing child stderr")?;
    let (ready_sender, ready_receiver) = mpsc::sync_channel(1);
    let stdout_thread = std::thread::spawn(move || -> std::io::Result<String> {
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        match reader.read_line(&mut line) {
            Ok(_) => {
                let _ = ready_sender.send(Ok(line.clone()));
            }
            Err(error) => {
                let _ =
                    ready_sender.send(Err(std::io::Error::new(error.kind(), error.to_string())));
                return Err(error);
            }
        }
        let mut suffix = String::new();
        reader.read_to_string(&mut suffix)?;
        line.push_str(&suffix);
        Ok(line)
    });
    let stderr_thread = std::thread::spawn(move || {
        let mut reader = BufReader::new(stderr);
        let mut bytes = Vec::new();
        let _ = std::io::Read::read_to_end(&mut reader, &mut bytes);
        bytes
    });

    let line = ready_receiver
        .recv_timeout(START_TIMEOUT)
        .map_err(|_| "riffdbd readiness timed out")??;
    if !line.starts_with(READY_PREFIX) || line.len() > 256 {
        let _ = child.kill();
        let _ = child.wait();
        let _ = stdout_thread.join();
        let stderr = stderr_thread.join().map_err(|_| "stderr reader panicked")?;
        return Err(format!(
            "riffdbd emitted an invalid readiness line: {}",
            String::from_utf8_lossy(&stderr)
        )
        .into());
    }
    let assertion = after_readiness();
    let mut stdin = child.stdin.take().ok_or("missing child stdin")?;
    stdin.write_all(b"shutdown\n")?;
    stdin.flush()?;
    drop(stdin);

    let status = child.wait()?;
    let stdout = stdout_thread
        .join()
        .map_err(|_| "stdout reader panicked")??;
    let stderr = stderr_thread.join().map_err(|_| "stderr reader panicked")?;
    if !status.success() {
        return Err(format!(
            "riffdbd did not shut down cleanly: {}",
            String::from_utf8_lossy(&stderr)
        )
        .into());
    }
    assertion?;
    Ok(stdout)
}

fn reserve_loopback_address() -> TestResult<SocketAddr> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let address = listener.local_addr()?;
    drop(listener);
    Ok(address)
}

/// One hosted MCP answer: status, headers without `Date`, and body.
#[derive(Debug, PartialEq, Eq)]
struct HostedMcpResponse {
    status: u16,
    headers: Vec<String>,
    body: String,
}

fn hosted_mcp_response(
    address: SocketAddr,
    headers: &[(&str, &str)],
) -> TestResult<HostedMcpResponse> {
    let mut stream = TcpStream::connect_timeout(&address, Duration::from_secs(2))?;
    stream.set_read_timeout(Some(Duration::from_secs(2)))?;
    stream.set_write_timeout(Some(Duration::from_secs(2)))?;
    write!(
        stream,
        "POST /mcp HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n"
    )?;
    for (name, value) in headers {
        write!(stream, "{name}: {value}\r\n")?;
    }
    stream.write_all(b"\r\n{}")?;
    stream.flush()?;

    let mut response = String::new();
    stream.read_to_string(&mut response)?;
    let (head, body) = response
        .split_once("\r\n\r\n")
        .ok_or("hosted MCP returned no header terminator")?;
    let mut lines = head.split("\r\n");
    let status = lines
        .next()
        .and_then(|line| line.split_ascii_whitespace().nth(1))
        .and_then(|value| value.parse::<u16>().ok())
        .ok_or("hosted MCP returned an invalid HTTP status line")?;
    let mut headers: Vec<String> = lines
        .map(str::to_ascii_lowercase)
        .filter(|line| !line.starts_with("date:"))
        .collect();
    headers.sort();
    Ok(HostedMcpResponse {
        status,
        headers,
        body: body.to_owned(),
    })
}

struct ProcessPaths {
    root: PathBuf,
    toml_database: PathBuf,
    environment_database: PathBuf,
    capability_keys: PathBuf,
    idempotency_keys: PathBuf,
    backup_root: PathBuf,
}

impl ProcessPaths {
    fn new(root: &Path) -> TestResult<Self> {
        let capability_keys = root.join("capability.keys");
        let idempotency_keys = root.join("idempotency.keys");
        let backup_root = root.join("backups");
        fs::create_dir_all(&backup_root)?;
        write_protected(&capability_keys, CAPABILITY_KEYS)?;
        write_protected(&idempotency_keys, IDEMPOTENCY_KEYS)?;
        Ok(Self {
            root: root.to_path_buf(),
            toml_database: root.join("toml.redb"),
            environment_database: root.join("environment.redb"),
            capability_keys,
            idempotency_keys,
            backup_root,
        })
    }

    fn write_config(
        &self,
        database_name: &str,
        listen: &str,
        environment: &str,
        audience: &str,
    ) -> TestResult<PathBuf> {
        let database = self.root.join(database_name);
        let document = format!(
            "[server]\n\
             database = {database:?}\n\
             grpc_listen = {listen:?}\n\
             environment = {environment:?}\n\
             audience = {audience:?}\n\
             capability_keys = {capability_keys:?}\n\
             idempotency_keys = {idempotency_keys:?}\n\
             \n\
             [maintenance]\n\
             backup_root = {backup_root:?}\n\
             projections_root = {projections_root:?}\n",
            database = database.to_str().ok_or("non-UTF-8 database path")?,
            capability_keys = self
                .capability_keys
                .to_str()
                .ok_or("non-UTF-8 capability path")?,
            idempotency_keys = self
                .idempotency_keys
                .to_str()
                .ok_or("non-UTF-8 idempotency path")?,
            backup_root = self.backup_root.to_str().ok_or("non-UTF-8 backup path")?,
            projections_root = self
                .root
                .join("projections")
                .to_str()
                .ok_or("non-UTF-8 projections path")?,
        );
        let path = self.root.join("riffdb.toml");
        fs::write(&path, document)?;
        Ok(path)
    }
}

/// Whole-directory scope backed by the canonical testkit guard: removed on
/// `Drop` — pass, fail, or panic — with a dead-pid sweep for directories
/// orphaned by a killed harness.
struct TestRoot(riffdb_testkit::scratch::ScratchDir);

impl TestRoot {
    fn new(label: &str) -> TestResult<Self> {
        let scratch = riffdb_testkit::scratch::ScratchDir::new(&format!("server-config-{label}"))?;
        Ok(Self(scratch))
    }

    fn path(&self) -> &Path {
        self.0.path()
    }
}

fn write_protected(path: &Path, bytes: &[u8]) -> TestResult<()> {
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    Ok(())
}
