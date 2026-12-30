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
    command: Command,
    after_readiness: impl FnOnce() -> TestResult<()>,
) -> TestResult<String> {
    run_to_readiness_with_pid(command, START_TIMEOUT, |_pid| after_readiness())
}

fn run_to_readiness_with_pid(
    mut command: Command,
    timeout: Duration,
    after_readiness: impl FnOnce(u32) -> TestResult<()>,
) -> TestResult<String> {
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command.spawn()?;
    let pid = child.id();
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
        .recv_timeout(timeout)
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
    let assertion = after_readiness(pid);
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

fn http_get(address: SocketAddr, path: &str) -> TestResult<(u16, String)> {
    let mut stream = TcpStream::connect_timeout(&address, Duration::from_secs(2))?;
    stream.set_read_timeout(Some(Duration::from_secs(2)))?;
    stream.set_write_timeout(Some(Duration::from_secs(2)))?;
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n"
    )?;
    stream.flush()?;
    let mut response = String::new();
    stream.read_to_string(&mut response)?;
    let (head, body) = response
        .split_once("\r\n\r\n")
        .ok_or("HTTP server returned no header terminator")?;
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_ascii_whitespace().nth(1))
        .and_then(|value| value.parse::<u16>().ok())
        .ok_or("invalid HTTP status line")?;
    Ok((status, body.to_owned()))
}

fn parse_prometheus_gauge(body: &str, metric_prefix: &str) -> Option<u64> {
    body.lines().find_map(|line| {
        let rest = line.strip_prefix(metric_prefix)?;
        let value = rest.split_ascii_whitespace().next()?;
        value.parse::<u64>().ok()
    })
}

/// ADR-0445 Decision 1 (`WP-1054` public-boundary proof):
/// Proves that `ServerDatabaseResourceGovernor` enforces total per-database disk
/// quotas across all current owned files (`.redb`, `.riffjournal*`, sealed
/// `.riffjournal.ext.*`, `.derived`, `.control.redb`, `.riffdb-format*`,
/// `projections_root`, `outbox_root`, and `backup_root`) without fencing sibling
/// databases, and that `metrics_listen` exports bounded per-database usage
/// metrics across every hosted alias (`alpha` and `beta`), not only the first.
#[test]
fn multi_db_total_storage_quota_and_metrics_cover_all_hosted_databases() -> TestResult<()> {
    use riffdb_client_rust::{BearerCredential, CallMetadata, RiffDbClient, generate_request_id};
    use riffdb_errors::PublicErrorKind;
    use riffdb_proto::v1;
    use riffdb_types::DatabaseAlias;

    let root = TestRoot::new("wp1054-quota-metrics")?;
    let paths = ProcessPaths::new(root.path())?;
    let app_addr = reserve_loopback_address()?;
    let metrics_addr = reserve_loopback_address()?;

    let alpha_db = root.path().join("alpha.redb");
    let alpha_backups = root.path().join("alpha-backups");
    let alpha_proj = root.path().join("alpha-projections");
    let beta_db = root.path().join("beta.redb");
    let beta_backups = root.path().join("beta-backups");
    let beta_proj = root.path().join("beta-projections");
    fs::create_dir_all(&alpha_backups)?;
    fs::create_dir_all(&alpha_proj)?;
    fs::create_dir_all(&beta_backups)?;
    fs::create_dir_all(&beta_proj)?;

    // 12 MiB quota on alpha: larger than initial compact journal (~8 MiB) + empty redb,
    // small enough to trip cleanly once we add a 5 MiB sealed extent + 1 MiB backup file.
    let alpha_quota_bytes: u64 = 12 * 1024 * 1024;
    let config_doc = format!(
        "[server]\n\
         audience = \"wp1054-audience\"\n\
         capability_keys = {cap:?}\n\
         idempotency_keys = {idem:?}\n\
         metrics_listen = {metrics:?}\n\
         \n\
         [server.application_listener]\n\
         mode = \"loopback_cleartext\"\n\
         listen = {app:?}\n\
         \n\
         [databases.alpha]\n\
         path = {alpha_db:?}\n\
         environment = \"test\"\n\
         backup_root = {alpha_backups:?}\n\
         projections_root = {alpha_proj:?}\n\
         \n\
         [databases.alpha.limits]\n\
         extent_profile = \"compact\"\n\
         max_storage_bytes = {alpha_quota_bytes}\n\
         \n\
         [databases.beta]\n\
         path = {beta_db:?}\n\
         environment = \"test\"\n\
         backup_root = {beta_backups:?}\n\
         projections_root = {beta_proj:?}\n\
         \n\
         [databases.beta.limits]\n\
         extent_profile = \"compact\"\n",
        cap = paths.capability_keys.to_str().ok_or("utf8")?,
        idem = paths.idempotency_keys.to_str().ok_or("utf8")?,
        metrics = metrics_addr.to_string(),
        app = app_addr.to_string(),
        alpha_db = alpha_db.to_str().ok_or("utf8")?,
        alpha_backups = alpha_backups.to_str().ok_or("utf8")?,
        alpha_proj = alpha_proj.to_str().ok_or("utf8")?,
        beta_db = beta_db.to_str().ok_or("utf8")?,
        beta_backups = beta_backups.to_str().ok_or("utf8")?,
        beta_proj = beta_proj.to_str().ok_or("utf8")?,
    );
    let config_path = root.path().join("riffdb.toml");
    fs::write(&config_path, config_doc)?;

    let mut command = Command::new(env!("CARGO_BIN_EXE_riffdbd"));
    clear_server_environment(&mut command);
    command.arg("--config").arg(&config_path);

    let endpoint = format!("http://{app_addr}");
    run_to_readiness_with(command, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        rt.block_on(async {
            let channel = tonic::transport::Endpoint::from_shared(endpoint.clone())?
                .connect()
                .await?;
            let mut client = RiffDbClient::from_channel(channel);
            async fn bootstrap_db(
                client: &mut RiffDbClient,
                alias: &'static str,
                seed: u8,
            ) -> TestResult<String> {
                use riffdb_auth::bootstrap_secret::{SystemEntropy, generate_bootstrap_credential};
                use riffdb_client_rust::{
                    BootstrapCallMetadata, BootstrapCredential as TransportBootstrapCredential,
                    generate_request_id,
                };
                use riffdb_proto::v1;
                use riffdb_types::DatabaseAlias;

                let credential = generate_bootstrap_credential(
                    1_700_000_000_000 + u64::from(seed),
                    &SystemEntropy,
                )
                .expect("bootstrap credential");
                let token = std::str::from_utf8(credential.token().expose_secret())
                    .expect("utf8 token")
                    .to_owned();
                let cap_id = credential.capability_id().into_bytes().to_vec();
                let meta = BootstrapCallMetadata::new(
                    TransportBootstrapCredential::new(&token).expect("transport bootstrap"),
                )
                .with_database(DatabaseAlias::new(alias).unwrap());
                let resp = client
                    .create_bootstrap_capability(
                        v1::CreateCapabilityRequest {
                            request_id: generate_request_id()?.into_bytes().to_vec(),
                            mode: v1::CapabilityCreateMode::Bootstrap as i32,
                            capability_id: cap_id,
                            principal_id: format!("admin-{alias}"),
                            actor_kind: v1::ActorKind::Human as i32,
                            requested_lifetime_seconds: 3_600,
                            audiences: vec!["wp1054-audience".to_owned()],
                            grant: Some(v1::CapabilityGrant {
                                tenant_scope: Some(v1::TenantScope {
                                    scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                                }),
                                partition_scope: Some(v1::PartitionScope {
                                    scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                                }),
                                permissions: vec![
                                    v1::CapabilityPermission {
                                        permission: Some(
                                            v1::capability_permission::Permission::DeployContract(
                                                v1::Unit {},
                                            ),
                                        ),
                                    },
                                    v1::CapabilityPermission {
                                        permission: Some(
                                            v1::capability_permission::Permission::ReadHealth(
                                                v1::Unit {},
                                            ),
                                        ),
                                    },
                                    v1::CapabilityPermission {
                                        permission: Some(
                                            v1::capability_permission::Permission::AdministerCapabilities(
                                                v1::Unit {},
                                            ),
                                        ),
                                    },
                                ],
                                max_scan_rows: 100,
                                ..v1::CapabilityGrant::default()
                            }),
                            rotates_capability_id: None,
                        },
                        &meta,
                    )
                    .await?;
                match resp.result {
                    Some(v1::create_capability_response::Result::Bootstrap(b)) => match b.result {
                        Some(v1::bootstrap_create_capability_result::Result::Created(_)) => Ok(token),
                        other => Err(format!("unexpected bootstrap result: {other:?}").into()),
                    },
                    other => Err(format!("unexpected create response: {other:?}").into()),
                }
            }

            let alpha_token = bootstrap_db(&mut client, "alpha", 1).await?;
            let beta_token = bootstrap_db(&mut client, "beta", 2).await?;

            // 1. Scrape /metrics and assert BOTH alpha and beta usage metrics are exported.
            let (status, metrics_body) = http_get(metrics_addr, "/metrics")?;
            assert_eq!(status, 200, "metrics endpoint must return 200 OK");
            for expected in [
                "riffdb_database_storage_bytes{database=\"alpha\",category=\"authoritative\"} ",
                "riffdb_database_storage_bytes{database=\"alpha\",category=\"journal\"} ",
                "riffdb_database_storage_bytes{database=\"alpha\",category=\"derived\"} ",
                "riffdb_database_storage_bytes{database=\"alpha\",category=\"projections\"} ",
                "riffdb_database_storage_bytes{database=\"alpha\",category=\"outbox\"} ",
                "riffdb_database_storage_bytes{database=\"alpha\",category=\"backups\"} ",
                "riffdb_database_total_storage_bytes{database=\"alpha\"} ",
                "riffdb_database_storage_quota_bytes{database=\"alpha\"} 12582912",
                "riffdb_database_role{database=\"alpha\",role=\"primary\"} 1",
                "riffdb_database_storage_bytes{database=\"beta\",category=\"authoritative\"} ",
                "riffdb_database_storage_bytes{database=\"beta\",category=\"journal\"} ",
                "riffdb_database_total_storage_bytes{database=\"beta\"} ",
                "riffdb_database_role{database=\"beta\",role=\"primary\"} 1",
            ] {
                assert!(
                    metrics_body.contains(expected),
                    "missing multi-DB metric line {expected:?} in /metrics:\n{metrics_body}"
                );
            }
            let alpha_authoritative = parse_prometheus_gauge(
                &metrics_body,
                "riffdb_database_storage_bytes{database=\"alpha\",category=\"authoritative\"} ",
            )
            .ok_or("missing alpha authoritative gauge")?;
            assert!(
                alpha_authoritative > 0,
                "alpha authoritative .redb must be accounted in authoritative gauge (got {alpha_authoritative})"
            );
            let beta_authoritative = parse_prometheus_gauge(
                &metrics_body,
                "riffdb_database_storage_bytes{database=\"beta\",category=\"authoritative\"} ",
            )
            .ok_or("missing beta authoritative gauge")?;
            assert!(
                beta_authoritative > 0,
                "beta authoritative .redb must be accounted in authoritative gauge (got {beta_authoritative})"
            );

            // 2. Grow alpha's disk footprint past 12 MiB via an 11 MiB sealed
            //    .riffjournal.sealed.* extent and a 2 MiB backup file.
            fs::write(
                root.path()
                    .join("alpha.redb.riffjournal.sealed.0000000000000001"),
                vec![0_u8; 11 * 1024 * 1024],
            )?;
            fs::write(
                alpha_backups.join("backup-sample.bin"),
                vec![0_u8; 2 * 1024 * 1024],
            )?;
            // Wait slightly longer than the quota cache TTL so the governor refreshes disk usage.
            tokio::time::sleep(Duration::from_millis(350)).await;

            let (_, refreshed_body) = http_get(metrics_addr, "/metrics")?;
            let alpha_journal_gauge = parse_prometheus_gauge(
                &refreshed_body,
                "riffdb_database_storage_bytes{database=\"alpha\",category=\"journal\"} ",
            )
            .ok_or("missing alpha journal gauge")?;
            assert!(
                alpha_journal_gauge >= 11 * 1024 * 1024,
                "alpha sealed .riffjournal extent must be accounted in journal gauge (got {alpha_journal_gauge})"
            );
            let alpha_backups_gauge = parse_prometheus_gauge(
                &refreshed_body,
                "riffdb_database_storage_bytes{database=\"alpha\",category=\"backups\"} ",
            )
            .ok_or("missing alpha backups gauge")?;
            assert!(alpha_backups_gauge >= 2 * 1024 * 1024);
            let alpha_total_gauge = parse_prometheus_gauge(
                &refreshed_body,
                "riffdb_database_total_storage_bytes{database=\"alpha\"} ",
            )
            .ok_or("missing alpha total gauge")?;
            assert!(
                alpha_total_gauge > alpha_quota_bytes,
                "alpha total storage {alpha_total_gauge} must exceed quota {alpha_quota_bytes}"
            );

            // 3. Storage-growing DeployContract on alpha MUST fail closed with Overloaded.
            async fn deploy_minimal_contract(
                client: &mut RiffDbClient,
                alias: &'static str,
                token: &str,
            ) -> Result<v1::DeployContractResponse, riffdb_client_rust::ClientError> {
                use riffdb_client_rust::{BearerCredential, CallMetadata, generate_request_id};
                use riffdb_proto::v1;
                use riffdb_types::DatabaseAlias;

                const MINIMAL_CONTRACT: &str = "\
contract wp1054.quota version 1

entity Note {
  id: Uuid primary key
  title: String
}

command CreateNote(id: Uuid, title: String) -> Note {
  create Note {
    id: id,
    title: title,
  }
}
";
                let req_id = generate_request_id()
                    .expect("request id")
                    .into_bytes()
                    .to_vec();
                let meta = CallMetadata::authenticated(BearerCredential::new(token).unwrap())
                    .with_database(DatabaseAlias::new(alias).unwrap());
                client
                    .deploy_contract(
                        v1::DeployContractRequest {
                            request_id: req_id,
                            source: MINIMAL_CONTRACT.to_owned(),
                            expected_active_version: None,
                            expected_active_bundle_hash: Vec::new(),
                            expected_candidate_bundle_hash: Vec::new(),
                            retire_serving_versions_before: None,
                        },
                        &meta,
                    )
                    .await
            }

            let alpha_err = deploy_minimal_contract(&mut client, "alpha", &alpha_token)
                .await
                .expect_err("alpha write must be refused with Overloaded at total storage quota");
            assert_eq!(
                alpha_err.public_error().map(|e| e.kind()),
                Some(PublicErrorKind::Overloaded),
                "expected Overloaded, got {alpha_err:?}"
            );

            // Health on alpha remains exempt at storage quota ceiling.
            let alpha_meta = CallMetadata::authenticated(BearerCredential::new(&alpha_token).unwrap())
                .with_database(DatabaseAlias::new("alpha").unwrap());
            client
                .health(
                    v1::HealthRequest {
                        request_id: Some(generate_request_id()?.into_bytes().to_vec()),
                    },
                    &alpha_meta,
                )
                .await?;

            // Sibling beta remains completely unfenced and accepts writes!
            deploy_minimal_contract(&mut client, "beta", &beta_token).await?;

            Ok::<(), Box<dyn Error + Send + Sync>>(())
        })
    })?;
    Ok(())
}

/// ADR-0445 Decision 2 (`WP-1055` public-boundary proof):
/// Proves that a running `riffdbd` hot-reloads `capability_keys` and
/// `idempotency_keys` (promoting key 2 while keeping key 1 valid), fails closed
/// on key-ID drops and world-readable (`0644`) key files, updates soft
/// per-database limits (`max_storage_bytes`, write/read RPS and burst) online
/// without restarting sibling databases, and fails closed on immutable-field
/// drift (e.g. `extent_profile`).
#[test]
fn online_reload_rotates_digest_keys_and_updates_soft_limits_without_restart() -> TestResult<()> {
    use riffdb_auth::bootstrap_secret::{SystemEntropy, generate_bootstrap_credential};
    use riffdb_client_rust::{
        BearerCredential, BootstrapCallMetadata,
        BootstrapCredential as TransportBootstrapCredential, CallMetadata, RiffDbClient,
        generate_capability_id, generate_request_id,
    };
    use riffdb_errors::PublicErrorKind;
    use riffdb_proto::v1;
    use riffdb_types::DatabaseAlias;

    const CAP_KEYS_ROTATED_2_1: &[u8] = b"riffdb-capability-digest-keys-v1\n2:404142434445464748494a4b4c4d4e4f505152535455565758595a5b5c5d5e5f\n1:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n";
    const IDEM_KEYS_ROTATED_2_1: &[u8] = b"riffdb-idempotency-digest-keys-v1\n2:606162636465666768696a6b6c6d6e6f707172737475767778797a7b7c7d7e7f\n1:202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f\n";
    const CAP_KEYS_DROP_1: &[u8] = b"riffdb-capability-digest-keys-v1\n2:404142434445464748494a4b4c4d4e4f505152535455565758595a5b5c5d5e5f\n";
    const CAP_KEYS_WORLD_READABLE_3_2_1: &[u8] = b"riffdb-capability-digest-keys-v1\n3:808182838485868788898a8b8c8d8e8f909192939495969798999a9b9c9d9e9f\n2:404142434445464748494a4b4c4d4e4f505152535455565758595a5b5c5d5e5f\n1:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n";

    let root = TestRoot::new("wp1055-online-reload")?;
    let paths = ProcessPaths::new(root.path())?;
    let app_addr = reserve_loopback_address()?;
    let metrics_addr = reserve_loopback_address()?;

    let alpha_db = root.path().join("alpha.redb");
    let alpha_backups = root.path().join("alpha-backups");
    let alpha_proj = root.path().join("alpha-projections");
    let beta_db = root.path().join("beta.redb");
    let beta_backups = root.path().join("beta-backups");
    let beta_proj = root.path().join("beta-projections");
    fs::create_dir_all(&alpha_backups)?;
    fs::create_dir_all(&alpha_proj)?;
    fs::create_dir_all(&beta_backups)?;
    fs::create_dir_all(&beta_proj)?;

    let render_config =
        |alpha_quota: u64, alpha_write_rps: u32, alpha_extent: &str| -> TestResult<String> {
            Ok(format!(
                "[server]\n\
             audience = \"wp1055-audience\"\n\
             capability_keys = {cap:?}\n\
             idempotency_keys = {idem:?}\n\
             metrics_listen = {metrics:?}\n\
             \n\
             [server.application_listener]\n\
             mode = \"loopback_cleartext\"\n\
             listen = {app:?}\n\
             \n\
             [databases.alpha]\n\
             path = {alpha_db:?}\n\
             environment = \"test\"\n\
             backup_root = {alpha_backups:?}\n\
             projections_root = {alpha_proj:?}\n\
             \n\
             [databases.alpha.limits]\n\
             extent_profile = {alpha_extent:?}\n\
             max_storage_bytes = {alpha_quota}\n\
             max_write_rps = {alpha_write_rps}\n\
             write_burst = {alpha_write_rps}\n\
             \n\
             [databases.beta]\n\
             path = {beta_db:?}\n\
             environment = \"test\"\n\
             backup_root = {beta_backups:?}\n\
             projections_root = {beta_proj:?}\n\
             \n\
             [databases.beta.limits]\n\
             extent_profile = \"compact\"\n",
                cap = paths.capability_keys.to_str().ok_or("utf8")?,
                idem = paths.idempotency_keys.to_str().ok_or("utf8")?,
                metrics = metrics_addr.to_string(),
                app = app_addr.to_string(),
                alpha_db = alpha_db.to_str().ok_or("utf8")?,
                alpha_backups = alpha_backups.to_str().ok_or("utf8")?,
                alpha_proj = alpha_proj.to_str().ok_or("utf8")?,
                beta_db = beta_db.to_str().ok_or("utf8")?,
                beta_backups = beta_backups.to_str().ok_or("utf8")?,
                beta_proj = beta_proj.to_str().ok_or("utf8")?,
            ))
        };

    let config_path = root.path().join("riffdb.toml");
    let quota_12m: u64 = 12 * 1024 * 1024;
    let quota_32m: u64 = 32 * 1024 * 1024;
    let quota_64m: u64 = 64 * 1024 * 1024;
    fs::write(&config_path, render_config(quota_12m, 100, "compact")?)?;

    let mut command = Command::new(env!("CARGO_BIN_EXE_riffdbd"));
    clear_server_environment(&mut command);
    command.arg("--config").arg(&config_path);

    let endpoint = format!("http://{app_addr}");
    run_to_readiness_with(command, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        rt.block_on(async {
            let channel = tonic::transport::Endpoint::from_shared(endpoint.clone())?
                .connect()
                .await?;
            let mut client = RiffDbClient::from_channel(channel);

            async fn bootstrap_admin(
                client: &mut RiffDbClient,
                alias: &'static str,
                seed: u8,
            ) -> TestResult<String> {
                let credential = generate_bootstrap_credential(
                    1_700_000_000_100 + u64::from(seed),
                    &SystemEntropy,
                )
                .expect("bootstrap credential");
                let token = std::str::from_utf8(credential.token().expose_secret())
                    .expect("utf8 token")
                    .to_owned();
                let cap_id = credential.capability_id().into_bytes().to_vec();
                let meta = BootstrapCallMetadata::new(
                    TransportBootstrapCredential::new(&token).expect("transport bootstrap"),
                )
                .with_database(DatabaseAlias::new(alias).unwrap());
                client
                    .create_bootstrap_capability(
                        v1::CreateCapabilityRequest {
                            request_id: generate_request_id()?.into_bytes().to_vec(),
                            mode: v1::CapabilityCreateMode::Bootstrap as i32,
                            capability_id: cap_id,
                            principal_id: format!("admin-{alias}"),
                            actor_kind: v1::ActorKind::Human as i32,
                            requested_lifetime_seconds: 3_600,
                            audiences: vec!["wp1055-audience".to_owned()],
                            grant: Some(v1::CapabilityGrant {
                                tenant_scope: Some(v1::TenantScope {
                                    scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                                }),
                                partition_scope: Some(v1::PartitionScope {
                                    scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                                }),
                                permissions: vec![
                                    v1::CapabilityPermission {
                                        permission: Some(
                                            v1::capability_permission::Permission::DeployContract(
                                                v1::Unit {},
                                            ),
                                        ),
                                    },
                                    v1::CapabilityPermission {
                                        permission: Some(
                                            v1::capability_permission::Permission::ReadHealth(
                                                v1::Unit {},
                                            ),
                                        ),
                                    },
                                    v1::CapabilityPermission {
                                        permission: Some(
                                            v1::capability_permission::Permission::AdministerCapabilities(
                                                v1::Unit {},
                                            ),
                                        ),
                                    },
                                ],
                                max_scan_rows: 100,
                                ..v1::CapabilityGrant::default()
                            }),
                            rotates_capability_id: None,
                        },
                        &meta,
                    )
                    .await?;
                Ok(token)
            }

            async fn check_health(
                client: &mut RiffDbClient,
                alias: &'static str,
                token: &str,
            ) -> TestResult<()> {
                let meta = CallMetadata::authenticated(BearerCredential::new(token)?)
                    .with_database(DatabaseAlias::new(alias)?);
                client
                    .health(
                        v1::HealthRequest {
                            request_id: Some(generate_request_id()?.into_bytes().to_vec()),
                        },
                        &meta,
                    )
                    .await?;
                Ok(())
            }

            async fn deploy_v1_contract(
                client: &mut RiffDbClient,
                alias: &'static str,
                token: &str,
            ) -> Result<v1::DeployContractResponse, riffdb_client_rust::ClientError> {
                const CONTRACT: &str = "\
contract wp1055.reload version 1

entity Item {
  id: Uuid primary key
  label: String
}

command CreateItem(id: Uuid, label: String) -> Item {
  create Item {
    id: id,
    label: label,
  }
}
";
                let meta = CallMetadata::authenticated(BearerCredential::new(token).unwrap())
                    .with_database(DatabaseAlias::new(alias).unwrap());
                client
                    .deploy_contract(
                        v1::DeployContractRequest {
                            request_id: generate_request_id().unwrap().into_bytes().to_vec(),
                            source: CONTRACT.to_owned(),
                            expected_active_version: None,
                            expected_active_bundle_hash: Vec::new(),
                            expected_candidate_bundle_hash: Vec::new(),
                            retire_serving_versions_before: None,
                        },
                        &meta,
                    )
                    .await
            }

            fn atomic_write_secret(path: &Path, bytes: &[u8], mode: u32) -> TestResult<()> {
                let tmp = path.with_extension("tmp");
                let mut file = OpenOptions::new()
                    .create(true)
                    .truncate(true)
                    .write(true)
                    .mode(mode)
                    .open(&tmp)?;
                file.write_all(bytes)?;
                file.sync_all()?;
                drop(file);
                fs::set_permissions(&tmp, fs::Permissions::from_mode(mode))?;
                fs::rename(&tmp, path)?;
                Ok(())
            }

            let alpha_token_k1 = bootstrap_admin(&mut client, "alpha", 1).await?;
            let beta_token_k1 = bootstrap_admin(&mut client, "beta", 2).await?;

            // 1. Rotate capability_keys and idempotency_keys online (key 2 active, key 1 retained).
            atomic_write_secret(&paths.capability_keys, CAP_KEYS_ROTATED_2_1, 0o600)?;
            atomic_write_secret(&paths.idempotency_keys, IDEM_KEYS_ROTATED_2_1, 0o600)?;
            tokio::time::sleep(Duration::from_millis(600)).await;

            // Confirm promoted active key ID 2 in both namespaces via /metrics.
            let (_, metrics_after_rotate) = http_get(metrics_addr, "/metrics")?;
            assert!(
                metrics_after_rotate
                    .contains("riffdb_digest_active_key_id{namespace=\"capability\"} 2"),
                "capability key 2 must be promoted online:\n{metrics_after_rotate}"
            );
            assert!(
                metrics_after_rotate
                    .contains("riffdb_digest_active_key_id{namespace=\"idempotency\"} 2"),
                "idempotency key 2 must be promoted online:\n{metrics_after_rotate}"
            );

            // Key-1 credential MUST still authenticate.
            check_health(&mut client, "alpha", &alpha_token_k1).await?;
            check_health(&mut client, "beta", &beta_token_k1).await?;

            // Issue a new capability (must be signed under promoted key 2) and verify it works.
            let alpha_meta_k1 = CallMetadata::authenticated(BearerCredential::new(&alpha_token_k1)?)
                .with_database(DatabaseAlias::new("alpha")?);
            let created = client
                .create_capability(
                    v1::CreateCapabilityRequest {
                        request_id: generate_request_id()?.into_bytes().to_vec(),
                        mode: v1::CapabilityCreateMode::Normal as i32,
                        capability_id: generate_capability_id()?.into_bytes().to_vec(),
                        principal_id: "rotated-service".to_owned(),
                        actor_kind: v1::ActorKind::Service as i32,
                        requested_lifetime_seconds: 3_600,
                        audiences: vec!["wp1055-audience".to_owned()],
                        grant: Some(v1::CapabilityGrant {
                            tenant_scope: Some(v1::TenantScope {
                                scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                            }),
                            partition_scope: Some(v1::PartitionScope {
                                scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                            }),
                            permissions: vec![
                                v1::CapabilityPermission {
                                    permission: Some(
                                        v1::capability_permission::Permission::DeployContract(
                                            v1::Unit {},
                                        ),
                                    ),
                                },
                                v1::CapabilityPermission {
                                    permission: Some(
                                        v1::capability_permission::Permission::ReadHealth(
                                            v1::Unit {},
                                        ),
                                    ),
                                },
                            ],
                            max_scan_rows: 100,
                            ..v1::CapabilityGrant::default()
                        }),
                        rotates_capability_id: None,
                    },
                    &alpha_meta_k1,
                )
                .await?;
            let alpha_token_k2 = match created.result {
                Some(v1::create_capability_response::Result::Normal(n)) => match n.result {
                    Some(v1::normal_create_capability_result::Result::Created(c)) => c.token,
                    other => return Err(format!("unexpected normal create: {other:?}").into()),
                },
                other => return Err(format!("unexpected create result: {other:?}").into()),
            };
            check_health(&mut client, "alpha", &alpha_token_k2).await?;

            // 2. Fail-closed: dropping key 1 from capability_keys MUST be rejected;
            //    alpha_token_k1 MUST keep authenticating.
            atomic_write_secret(&paths.capability_keys, CAP_KEYS_DROP_1, 0o600)?;
            tokio::time::sleep(Duration::from_millis(600)).await;
            check_health(&mut client, "alpha", &alpha_token_k1).await?;
            check_health(&mut client, "alpha", &alpha_token_k2).await?;

            // 3. Fail-closed: world-readable (0644) capability_keys MUST be rejected.
            atomic_write_secret(&paths.capability_keys, CAP_KEYS_WORLD_READABLE_3_2_1, 0o644)?;
            tokio::time::sleep(Duration::from_millis(600)).await;
            let (_, metrics_after_bad_perm) = http_get(metrics_addr, "/metrics")?;
            assert!(
                metrics_after_bad_perm
                    .contains("riffdb_digest_active_key_id{namespace=\"capability\"} 2"),
                "world-readable key file must be rejected without promoting key 3:\n{metrics_after_bad_perm}"
            );
            check_health(&mut client, "alpha", &alpha_token_k1).await?;
            check_health(&mut client, "alpha", &alpha_token_k2).await?;
            // Restore valid 0600 key file.
            atomic_write_secret(&paths.capability_keys, CAP_KEYS_ROTATED_2_1, 0o600)?;

            // 4. Soft-limit online reload: grow alpha backups to 13 MiB (> 12 MiB quota),
            //    confirm Overloaded, then raise max_storage_bytes to 32 MiB online without restart.
            fs::write(
                alpha_backups.join("oversized.bin"),
                vec![0_u8; 13 * 1024 * 1024],
            )?;
            tokio::time::sleep(Duration::from_millis(350)).await;

            let err = deploy_v1_contract(&mut client, "alpha", &alpha_token_k2)
                .await
                .expect_err("alpha write must be refused at initial 12 MiB quota");
            assert_eq!(
                err.public_error().map(|e| e.kind()),
                Some(PublicErrorKind::Overloaded)
            );

            // Rewrite riffdb.toml atomically raising alpha's max_storage_bytes to 32 MiB
            // and adjusting write_rps to 50.
            let cfg_tmp = root.path().join("riffdb.toml.tmp");
            fs::write(&cfg_tmp, render_config(quota_32m, 50, "compact")?)?;
            fs::rename(&cfg_tmp, &config_path)?;
            tokio::time::sleep(Duration::from_millis(650)).await;

            let (_, metrics_after_raise) = http_get(metrics_addr, "/metrics")?;
            assert!(
                metrics_after_raise.contains(&format!(
                    "riffdb_database_storage_quota_bytes{{database=\"alpha\"}} {quota_32m}"
                )),
                "online soft-limit reload must update metrics quota gauge to 32 MiB:\n{metrics_after_raise}"
            );

            // Now alpha accepts writes again without any daemon restart!
            deploy_v1_contract(&mut client, "alpha", &alpha_token_k2).await?;
            // And sibling beta remained completely uninterrupted!
            deploy_v1_contract(&mut client, "beta", &beta_token_k1).await?;

            // 5. Fail-closed on immutable field drift (extent_profile compact -> standard):
            //    even though max_storage_bytes also changes to 64 MiB, the entire reload MUST be rejected.
            fs::write(&cfg_tmp, render_config(quota_64m, 50, "standard")?)?;
            fs::rename(&cfg_tmp, &config_path)?;
            tokio::time::sleep(Duration::from_millis(650)).await;

            let (_, metrics_after_illegal) = http_get(metrics_addr, "/metrics")?;
            assert!(
                metrics_after_illegal.contains(&format!(
                    "riffdb_database_storage_quota_bytes{{database=\"alpha\"}} {quota_32m}"
                )),
                "immutable extent_profile drift must fail closed and preserve 32 MiB quota:\n{metrics_after_illegal}"
            );

            Ok::<(), Box<dyn Error + Send + Sync>>(())
        })
    })?;
    Ok(())
}

#[cfg(unix)]
#[test]
fn online_reload_follows_kubernetes_configmap_symlink_rotation() -> TestResult<()> {
    let root = TestRoot::new("k8s-configmap-symlink-reload")?;
    let paths = ProcessPaths::new(root.path())?;
    let alpha_db = root.path().join("alpha.redb");
    let alpha_backups = root.path().join("alpha-backups");
    let alpha_proj = root.path().join("alpha-proj");
    fs::create_dir_all(&alpha_backups)?;
    fs::create_dir_all(&alpha_proj)?;

    let app_addr = reserve_loopback_address()?;
    let metrics_addr = reserve_loopback_address()?;

    let render_config = |quota: u64| -> TestResult<String> {
        Ok(format!(
            "[server]\n\
             audience = \"k8s-symlink-audience\"\n\
             capability_keys = {cap:?}\n\
             idempotency_keys = {idem:?}\n\
             metrics_listen = {metrics:?}\n\
             \n\
             [server.application_listener]\n\
             mode = \"loopback_cleartext\"\n\
             listen = {app:?}\n\
             \n\
             [databases.alpha]\n\
             path = {alpha_db:?}\n\
             environment = \"test\"\n\
             backup_root = {alpha_backups:?}\n\
             projections_root = {alpha_proj:?}\n\
             \n\
             [databases.alpha.limits]\n\
             extent_profile = \"compact\"\n\
             max_storage_bytes = {quota}\n",
            cap = paths.capability_keys.to_str().ok_or("utf8")?,
            idem = paths.idempotency_keys.to_str().ok_or("utf8")?,
            metrics = metrics_addr.to_string(),
            app = app_addr.to_string(),
            alpha_db = alpha_db.to_str().ok_or("utf8")?,
            alpha_backups = alpha_backups.to_str().ok_or("utf8")?,
            alpha_proj = alpha_proj.to_str().ok_or("utf8")?,
        ))
    };

    // Simulate Kubernetes ConfigMap volume atomic symlink projection:
    //   etc/riffdbd.toml -> ..data/riffdbd.toml
    //   etc/..data       -> ..2026_12_29_v1  (then atomically renamed to ..2026_12_29_v2)
    let etc_dir = root.path().join("etc-riffdb");
    let v1_dir = etc_dir.join("..2026_12_29_v1");
    let v2_dir = etc_dir.join("..2026_12_29_v2");
    fs::create_dir_all(&v1_dir)?;
    fs::create_dir_all(&v2_dir)?;
    let quota_16m: u64 = 16 * 1024 * 1024;
    let quota_64m: u64 = 64 * 1024 * 1024;
    fs::write(v1_dir.join("riffdbd.toml"), render_config(quota_16m)?)?;
    fs::write(v2_dir.join("riffdbd.toml"), render_config(quota_64m)?)?;
    std::os::unix::fs::symlink("..2026_12_29_v1", etc_dir.join("..data"))?;
    let config_path = etc_dir.join("riffdbd.toml");
    std::os::unix::fs::symlink("..data/riffdbd.toml", &config_path)?;

    let mut command = Command::new(env!("CARGO_BIN_EXE_riffdbd"));
    clear_server_environment(&mut command);
    command.arg("--config").arg(&config_path);

    run_to_readiness_with(command, || {
        let (_, before) = http_get(metrics_addr, "/metrics")?;
        assert!(
            before.contains(&format!(
                "riffdb_database_storage_quota_bytes{{database=\"alpha\"}} {quota_16m}"
            )),
            "expected initial 16 MiB quota:\n{before}"
        );

        // Atomic kubelet ConfigMap symlink swap.
        let tmp_link = etc_dir.join("..data_tmp");
        std::os::unix::fs::symlink("..2026_12_29_v2", &tmp_link)?;
        fs::rename(&tmp_link, etc_dir.join("..data"))?;

        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            let (_, after) = http_get(metrics_addr, "/metrics")?;
            if after.contains(&format!(
                "riffdb_database_storage_quota_bytes{{database=\"alpha\"}} {quota_64m}"
            )) {
                break;
            }
            if std::time::Instant::now() >= deadline {
                return Err(format!(
                    "expected online soft-limit reload across Kubernetes ConfigMap symlink swap to 64 MiB:\n{after}"
                )
                .into());
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        Ok(())
    })?;
    Ok(())
}

#[test]
fn compact_cache_profile_bounds_memory_and_preserves_durability_invariants() -> TestResult<()> {
    use riffdb_auth::bootstrap_secret::{SystemEntropy, generate_bootstrap_credential};
    use riffdb_client_rust::{
        BearerCredential, BootstrapCallMetadata,
        BootstrapCredential as TransportBootstrapCredential, CallMetadata, RiffDbClient,
        generate_request_id,
    };
    use riffdb_proto::v1;
    use riffdb_types::DatabaseAlias;

    const CONTRACT: &str = r#"
contract CompactCacheProof version 1 {
  entity Note {
    key (org_id: uuid, note_id: u64)
    field owner_id: uuid
    field label: string<64>
    index by_org (org_id, note_id)
  }

  event NoteCreated {
    partition_by (org_id)
    policy_anchor current Note(org_id: org_id, note_id: note_id)
    org_id: uuid
    note_id: u64
    label: string<64>
  }

  aggregate Notes {
    root Note
    partition_by org_id
    conflict_key (org_id, note_id)
  }

  row policy NoteAccess on Note {
    allow read when owner_id == principal.id
    allow create when true
    allow update when owner_id == principal.id
  }

  command CreateNote {
    input request_key: string<128>
    input org_id: uuid
    input note_id: u64
    input owner_id: uuid
    input label: string<64>
    idempotency_key request_key
    create Note(org_id, note_id) as note else Exists {}
    set note.owner_id = owner_id
    set note.label = label
    emit NoteCreated { org_id: org_id, note_id: note_id, label: label }
    return Created {}
  }
}
"#;

    let root = TestRoot::new("wp1059-compact-cache")?;
    let paths = ProcessPaths::new(root.path())?;
    let alpha_db = root.path().join("alpha.redb");
    let alpha_backups = root.path().join("alpha-backups");
    let alpha_proj = root.path().join("alpha-projections");
    let beta_db = root.path().join("beta.redb");
    let beta_backups = root.path().join("beta-backups");
    let beta_proj = root.path().join("beta-projections");
    fs::create_dir_all(&alpha_backups)?;
    fs::create_dir_all(&alpha_proj)?;
    fs::create_dir_all(&beta_backups)?;
    fs::create_dir_all(&beta_proj)?;

    let app_addr = reserve_loopback_address()?;
    let metrics_addr = reserve_loopback_address()?;

    let render_config = |alpha_cache_profile: &str, alpha_quota: u64| -> String {
        format!(
            "[server]\n\
             audience = \"wp1059-audience\"\n\
             capability_keys = {cap:?}\n\
             idempotency_keys = {idem:?}\n\
             metrics_listen = {metrics:?}\n\
             \n\
             [server.application_listener]\n\
             mode = \"loopback_cleartext\"\n\
             listen = {app:?}\n\
             \n\
             [databases.alpha]\n\
             path = {alpha_db:?}\n\
             environment = \"test\"\n\
             backup_root = {alpha_backups:?}\n\
             projections_root = {alpha_proj:?}\n\
             \n\
             [databases.alpha.limits]\n\
             cache_profile = {alpha_cache_profile:?}\n\
             extent_profile = \"compact\"\n\
             max_storage_bytes = {alpha_quota}\n\
             \n\
             [databases.beta]\n\
             path = {beta_db:?}\n\
             environment = \"test\"\n\
             backup_root = {beta_backups:?}\n\
             projections_root = {beta_proj:?}\n\
             \n\
             [databases.beta.limits]\n\
             cache_profile = \"standard\"\n",
            cap = paths.capability_keys.to_str().unwrap(),
            idem = paths.idempotency_keys.to_str().unwrap(),
            metrics = metrics_addr.to_string(),
            app = app_addr.to_string(),
            alpha_db = alpha_db.to_str().unwrap(),
            alpha_backups = alpha_backups.to_str().unwrap(),
            alpha_proj = alpha_proj.to_str().unwrap(),
            beta_db = beta_db.to_str().unwrap(),
            beta_backups = beta_backups.to_str().unwrap(),
            beta_proj = beta_proj.to_str().unwrap(),
        )
    };

    // 1. Fail-closed on invalid cache_profile name at startup.
    let bad_config = root.path().join("bad-cache-profile.toml");
    fs::write(&bad_config, render_config("unlimited", 64 * 1024 * 1024))?;
    let mut bad_cmd = Command::new(env!("CARGO_BIN_EXE_riffdbd"));
    clear_server_environment(&mut bad_cmd);
    bad_cmd.arg("--config").arg(&bad_config);
    let bad_output = bad_cmd.output()?;
    assert!(
        !bad_output.status.success(),
        "unknown cache_profile must fail closed at startup"
    );

    // 2. Boot with alpha=compact and beta=standard, bootstrap, deploy contract, and confirm
    //    immutable cache_profile drift fails closed on online reload.
    let config_path = root.path().join("riffdb.toml");
    let quota_32m: u64 = 32 * 1024 * 1024;
    let quota_64m: u64 = 64 * 1024 * 1024;
    fs::write(&config_path, render_config("compact", quota_32m))?;

    let mut command = Command::new(env!("CARGO_BIN_EXE_riffdbd"));
    clear_server_environment(&mut command);
    command.arg("--config").arg(&config_path);

    let endpoint = format!("http://{app_addr}");
    let alpha_token_holder = std::sync::Mutex::new(String::new());
    let beta_token_holder = std::sync::Mutex::new(String::new());

    run_to_readiness_with(command, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        rt.block_on(async {
            let channel = tonic::transport::Endpoint::from_shared(endpoint.clone())?
                .connect()
                .await?;
            let mut client = RiffDbClient::from_channel(channel);

            for (alias, seed, holder) in [
                ("alpha", 1u8, &alpha_token_holder),
                ("beta", 2u8, &beta_token_holder),
            ] {
                let credential = generate_bootstrap_credential(
                    1_700_000_001_000 + u64::from(seed),
                    &SystemEntropy,
                )
                .expect("bootstrap credential");
                let token = std::str::from_utf8(credential.token().expose_secret())
                    .expect("utf8 token")
                    .to_owned();
                let cap_id = credential.capability_id().into_bytes().to_vec();
                let meta = BootstrapCallMetadata::new(
                    TransportBootstrapCredential::new(&token).expect("transport bootstrap"),
                )
                .with_database(DatabaseAlias::new(alias).unwrap());
                client
                    .create_bootstrap_capability(
                        v1::CreateCapabilityRequest {
                            request_id: generate_request_id()?.into_bytes().to_vec(),
                            mode: v1::CapabilityCreateMode::Bootstrap as i32,
                            capability_id: cap_id,
                            principal_id: format!("admin-{alias}"),
                            actor_kind: v1::ActorKind::Human as i32,
                            requested_lifetime_seconds: 3_600,
                            audiences: vec!["wp1059-audience".to_owned()],
                            grant: Some(v1::CapabilityGrant {
                                tenant_scope: Some(v1::TenantScope {
                                    scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                                }),
                                partition_scope: Some(v1::PartitionScope {
                                    scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                                }),
                                permissions: vec![
                                    v1::CapabilityPermission {
                                        permission: Some(
                                            v1::capability_permission::Permission::DeployContract(
                                                v1::Unit {},
                                            ),
                                        ),
                                    },
                                    v1::CapabilityPermission {
                                        permission: Some(
                                            v1::capability_permission::Permission::ReadHealth(
                                                v1::Unit {},
                                            ),
                                        ),
                                    },
                                    v1::CapabilityPermission {
                                        permission: Some(
                                            v1::capability_permission::Permission::AdministerCapabilities(
                                                v1::Unit {},
                                            ),
                                        ),
                                    },
                                ],
                                max_scan_rows: 100,
                                ..v1::CapabilityGrant::default()
                            }),
                            rotates_capability_id: None,
                        },
                        &meta,
                    )
                    .await?;
                *holder.lock().unwrap() = token.clone();

                let deploy_meta = CallMetadata::authenticated(BearerCredential::new(&token)?)
                    .with_database(DatabaseAlias::new(alias).unwrap());
                let deploy_resp = client
                    .deploy_contract(
                        v1::DeployContractRequest {
                            request_id: generate_request_id()?.into_bytes().to_vec(),
                            source: CONTRACT.to_owned(),
                            expected_active_version: None,
                            expected_active_bundle_hash: Vec::new(),
                            expected_candidate_bundle_hash: Vec::new(),
                            retire_serving_versions_before: None,
                        },
                        &deploy_meta,
                    )
                    .await?;
                assert!(
                    matches!(
                        deploy_resp.result,
                        Some(v1::deploy_contract_response::Result::Activated(_))
                    ),
                    "deploy_contract for '{alias}' must activate: {deploy_resp:?}"
                );
            }

            // Immutable cache_profile drift (compact -> standard) must fail closed on online reload.
            let cfg_tmp = root.path().join("riffdb.toml.tmp");
            fs::write(&cfg_tmp, render_config("standard", quota_64m))?;
            fs::rename(&cfg_tmp, &config_path)?;
            tokio::time::sleep(Duration::from_millis(650)).await;
            let (_, metrics_after_illegal) = http_get(metrics_addr, "/metrics")?;
            assert!(
                metrics_after_illegal.contains(&format!(
                    "riffdb_database_storage_quota_bytes{{database=\"alpha\"}} {quota_32m}"
                )),
                "immutable cache_profile drift must fail closed and retain 32 MiB quota:\n{metrics_after_illegal}"
            );
            Ok::<(), Box<dyn Error + Send + Sync>>(())
        })
    })?;

    // 3. Reopen the compact-cache database across a full daemon restart and verify
    //    committed capability and contract durability invariants are preserved.
    fs::write(&config_path, render_config("compact", quota_32m))?;
    let mut restart_cmd = Command::new(env!("CARGO_BIN_EXE_riffdbd"));
    clear_server_environment(&mut restart_cmd);
    restart_cmd.arg("--config").arg(&config_path);
    let alpha_token = alpha_token_holder.lock().unwrap().clone();
    let beta_token = beta_token_holder.lock().unwrap().clone();

    run_to_readiness_with(restart_cmd, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        rt.block_on(async {
            let channel = tonic::transport::Endpoint::from_shared(endpoint.clone())?
                .connect()
                .await?;
            let mut client = RiffDbClient::from_channel(channel);
            for (alias, token) in [("alpha", &alpha_token), ("beta", &beta_token)] {
                let meta = CallMetadata::authenticated(BearerCredential::new(token)?)
                    .with_database(DatabaseAlias::new(alias).unwrap());
                let health = client
                    .health(
                        v1::HealthRequest {
                            request_id: Some(generate_request_id()?.into_bytes().to_vec()),
                        },
                        &meta,
                    )
                    .await?;
                let Some(v1::health_response::Result::Authenticated(report)) = health.result else {
                    return Err(format!("expected authenticated health for {alias}").into());
                };
                assert_eq!(
                    report.status,
                    v1::HealthStatus::Ready as i32,
                    "database '{alias}' must retain active contract and Ready status across compact-cache restart: {report:?}"
                );
                assert_eq!(
                    report.active_contract_version,
                    Some(1),
                    "database '{alias}' must retain active contract version 1 after restart"
                );
            }
            Ok::<(), Box<dyn Error + Send + Sync>>(())
        })
    })?;

    Ok(())
}

#[cfg(target_os = "linux")]
fn read_linux_thread_count(pid: u32) -> TestResult<usize> {
    let status = fs::read_to_string(format!("/proc/{pid}/status"))?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("Threads:") {
            return Ok(rest.trim().parse::<usize>()?);
        }
    }
    Err(format!("Threads: line missing from /proc/{pid}/status").into())
}

#[cfg(target_os = "linux")]
fn linux_thread_histogram(pid: u32) -> String {
    let mut counts = std::collections::BTreeMap::<String, usize>::new();
    if let Ok(entries) = fs::read_dir(format!("/proc/{pid}/task")) {
        for entry in entries.flatten() {
            let comm = fs::read_to_string(entry.path().join("comm"))
                .unwrap_or_else(|_| "unknown".to_owned());
            *counts.entry(comm.trim().to_owned()).or_insert(0) += 1;
        }
    }
    format!("{counts:?}")
}

#[test]
fn multi_db_shared_worker_pools_bound_os_threads_across_many_databases() -> TestResult<()> {
    use riffdb_auth::bootstrap_secret::{SystemEntropy, generate_bootstrap_credential};
    use riffdb_client_rust::{
        BearerCredential, BootstrapCallMetadata,
        BootstrapCredential as TransportBootstrapCredential, CallMetadata, RiffDbClient,
        generate_request_id,
    };
    use riffdb_proto::v1;
    use riffdb_types::DatabaseAlias;

    const DB_COUNT: usize = 104;
    // Bounded O(cores) OS-thread ceiling for 104 simultaneously open databases.
    // Before WP-1060, 104 open databases spawn ~1,800-2,600 OS threads (~18-25/DB).
    const MAX_BOUNDED_OS_THREADS: usize = 256;

    const CONTRACT: &str = r#"
contract SharedPoolProof version 1 {
  entity Note {
    key (org_id: uuid, note_id: u64)
    field owner_id: uuid
    field label: string<64>
    index by_org (org_id, note_id)
  }

  event NoteCreated {
    partition_by (org_id)
    policy_anchor current Note(org_id: org_id, note_id: note_id)
    org_id: uuid
    note_id: u64
    label: string<64>
  }

  aggregate Notes {
    root Note
    partition_by org_id
    conflict_key (org_id, note_id)
  }

  row policy NoteAccess on Note {
    allow read when owner_id == principal.id
    allow create when true
    allow update when owner_id == principal.id
  }

  command CreateNote {
    input request_key: string<128>
    input org_id: uuid
    input note_id: u64
    input owner_id: uuid
    input label: string<64>
    idempotency_key request_key
    create Note(org_id, note_id) as note else Exists {}
    set note.owner_id = owner_id
    set note.label = label
    emit NoteCreated { org_id: org_id, note_id: note_id, label: label }
    return Created {}
  }
}
"#;

    let root = TestRoot::new("wp1060-shared-pools")?;
    let paths = ProcessPaths::new(root.path())?;
    let app_addr = reserve_loopback_address()?;
    let metrics_addr = reserve_loopback_address()?;

    let mut config = format!(
        "[server]\n\
         audience = \"wp1060-audience\"\n\
         capability_keys = {cap:?}\n\
         idempotency_keys = {idem:?}\n\
         metrics_listen = {metrics:?}\n\
         \n\
         [server.application_listener]\n\
         mode = \"loopback_cleartext\"\n\
         listen = {app:?}\n",
        cap = paths.capability_keys.to_str().unwrap(),
        idem = paths.idempotency_keys.to_str().unwrap(),
        metrics = metrics_addr.to_string(),
        app = app_addr.to_string(),
    );

    for idx in 0..DB_COUNT {
        let alias = format!("db_{idx:03}");
        let db_path = root.path().join(format!("{alias}.redb"));
        let backups = root.path().join(format!("{alias}-backups"));
        let proj = root.path().join(format!("{alias}-projections"));
        fs::create_dir_all(&backups)?;
        fs::create_dir_all(&proj)?;
        config.push_str(&format!(
            "\n\
             [databases.{alias}]\n\
             path = {db_path:?}\n\
             environment = \"test\"\n\
             backup_root = {backups:?}\n\
             projections_root = {proj:?}\n\
             \n\
             [databases.{alias}.limits]\n\
             cache_profile = \"compact\"\n\
             extent_profile = \"compact\"\n\
             max_blocking_operations = 8\n\
             blocking_worker_threads = 2\n",
            db_path = db_path.to_str().unwrap(),
            backups = backups.to_str().unwrap(),
            proj = proj.to_str().unwrap(),
        ));
    }

    let config_path = root.path().join("riffdb.toml");
    fs::write(&config_path, config)?;

    let mut command = Command::new(env!("CARGO_BIN_EXE_riffdbd"));
    clear_server_environment(&mut command);
    command.arg("--config").arg(&config_path);

    let endpoint = format!("http://{app_addr}");
    run_to_readiness_with_pid(command, Duration::from_secs(90), |pid| {
        #[cfg(target_os = "linux")]
        {
            let idle_threads = read_linux_thread_count(pid)?;
            assert!(
                idle_threads <= MAX_BOUNDED_OS_THREADS,
                "104 simultaneously open databases spawned {idle_threads} OS threads (exceeds bounded O(cores) ceiling {MAX_BOUNDED_OS_THREADS}); breakdown={}",
                linux_thread_histogram(pid),
            );
        }

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        rt.block_on(async {
            let channel = tonic::transport::Endpoint::from_shared(endpoint.clone())?
                .connect()
                .await?;
            let mut client = RiffDbClient::from_channel(channel);

            // Exercise isolated bootstrap, contract deployment, and health across distant aliases.
            for (seed, alias) in [(1u8, "db_000"), (2u8, "db_052"), (3u8, "db_103")] {
                let credential = generate_bootstrap_credential(
                    1_700_000_002_000 + u64::from(seed),
                    &SystemEntropy,
                )
                .expect("bootstrap credential");
                let token = std::str::from_utf8(credential.token().expose_secret())
                    .expect("utf8 token")
                    .to_owned();
                let cap_id = credential.capability_id().into_bytes().to_vec();
                let meta = BootstrapCallMetadata::new(
                    TransportBootstrapCredential::new(&token).expect("transport bootstrap"),
                )
                .with_database(DatabaseAlias::new(alias).unwrap());
                client
                    .create_bootstrap_capability(
                        v1::CreateCapabilityRequest {
                            request_id: generate_request_id()?.into_bytes().to_vec(),
                            mode: v1::CapabilityCreateMode::Bootstrap as i32,
                            capability_id: cap_id,
                            principal_id: format!("admin-{alias}"),
                            actor_kind: v1::ActorKind::Human as i32,
                            requested_lifetime_seconds: 3_600,
                            audiences: vec!["wp1060-audience".to_owned()],
                            grant: Some(v1::CapabilityGrant {
                                tenant_scope: Some(v1::TenantScope {
                                    scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                                }),
                                partition_scope: Some(v1::PartitionScope {
                                    scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                                }),
                                permissions: vec![
                                    v1::CapabilityPermission {
                                        permission: Some(
                                            v1::capability_permission::Permission::DeployContract(
                                                v1::Unit {},
                                            ),
                                        ),
                                    },
                                    v1::CapabilityPermission {
                                        permission: Some(
                                            v1::capability_permission::Permission::ReadHealth(
                                                v1::Unit {},
                                            ),
                                        ),
                                    },
                                    v1::CapabilityPermission {
                                        permission: Some(
                                            v1::capability_permission::Permission::AdministerCapabilities(
                                                v1::Unit {},
                                            ),
                                        ),
                                    },
                                ],
                                max_scan_rows: 100,
                                ..v1::CapabilityGrant::default()
                            }),
                            rotates_capability_id: None,
                        },
                        &meta,
                    )
                    .await?;

                let auth_meta = CallMetadata::authenticated(BearerCredential::new(&token)?)
                    .with_database(DatabaseAlias::new(alias).unwrap());
                let deploy = client
                    .deploy_contract(
                        v1::DeployContractRequest {
                            request_id: generate_request_id()?.into_bytes().to_vec(),
                            source: CONTRACT.to_owned(),
                            expected_active_version: None,
                            expected_active_bundle_hash: Vec::new(),
                            expected_candidate_bundle_hash: Vec::new(),
                            retire_serving_versions_before: None,
                        },
                        &auth_meta,
                    )
                    .await?;
                assert!(
                    matches!(
                        deploy.result,
                        Some(v1::deploy_contract_response::Result::Activated(_))
                    ),
                    "deploy_contract for '{alias}' must activate: {deploy:?}"
                );
                let health = client
                    .health(
                        v1::HealthRequest {
                            request_id: Some(generate_request_id()?.into_bytes().to_vec()),
                        },
                        &auth_meta,
                    )
                    .await?;
                let Some(v1::health_response::Result::Authenticated(report)) = health.result else {
                    return Err(format!("expected authenticated health for {alias}").into());
                };
                assert_eq!(report.status, v1::HealthStatus::Ready as i32);
                assert_eq!(report.active_contract_version, Some(1));
            }

            // Re-verify bounded OS thread count after active contract deployments and writes.
            #[cfg(target_os = "linux")]
            {
                let active_threads = read_linux_thread_count(pid)?;
                assert!(
                    active_threads <= MAX_BOUNDED_OS_THREADS,
                    "104 open databases after active writes spawned {active_threads} OS threads (exceeds bounded O(cores) ceiling {MAX_BOUNDED_OS_THREADS})"
                );
            }
            Ok::<(), Box<dyn Error + Send + Sync>>(())
        })
    })?;

    Ok(())
}

#[test]
fn multi_db_shared_writer_and_completion_pools_never_deadlock_across_thirty_writing_databases()
-> TestResult<()> {
    use riffdb_auth::bootstrap_secret::{SystemEntropy, generate_bootstrap_credential};
    use riffdb_client_rust::{
        BearerCredential, BootstrapCallMetadata,
        BootstrapCredential as TransportBootstrapCredential, CallMetadata, RiffDbClient,
        generate_request_id,
    };
    use riffdb_proto::v1;
    use riffdb_types::DatabaseAlias;

    // Exceeds both MAX_SHARED_COMPLETION_WORKERS (16) and MAX_SHARED_WRITER_WORKERS (24)
    // so both idle-park retention with non-empty `in_flight` and writer-vs-completion
    // pool starvation are exercised regardless of host core count.
    const DB_COUNT: usize = 30;
    const CONTRACT: &str = r#"
contract SharedPoolLiveness version 1 {
  entity Note {
    key (org_id: uuid, note_id: u64)
    field owner_id: uuid
    field label: string<64>
    index by_org (org_id, note_id)
  }

  event NoteCreated {
    partition_by (org_id)
    policy_anchor current Note(org_id: org_id, note_id: note_id)
    org_id: uuid
    note_id: u64
    label: string<64>
  }

  aggregate Notes {
    root Note
    partition_by org_id
    conflict_key (org_id, note_id)
  }

  row policy NoteAccess on Note {
    allow read when owner_id == principal.id
    allow create when true
    allow update when owner_id == principal.id
  }

  command CreateNote {
    input request_key: string<128>
    input org_id: uuid
    input note_id: u64
    input owner_id: uuid
    input label: string<64>
    idempotency_key request_key
    create Note(org_id, note_id) as note else Exists {}
    set note.owner_id = owner_id
    set note.label = label
    emit NoteCreated { org_id: org_id, note_id: note_id, label: label }
    return Created {}
  }
}
"#;

    let root = TestRoot::new("wp1060-shared-pool-liveness")?;
    let paths = ProcessPaths::new(root.path())?;
    let app_addr = reserve_loopback_address()?;
    let endpoint = format!("http://{app_addr}");

    let mut config = format!(
        "[server]\n\
         audience = \"wp1060-liveness\"\n\
         capability_keys = {cap:?}\n\
         idempotency_keys = {idem:?}\n\
         \n\
         [server.application_listener]\n\
         mode = \"loopback_cleartext\"\n\
         listen = {app:?}\n",
        cap = paths.capability_keys.to_str().unwrap(),
        idem = paths.idempotency_keys.to_str().unwrap(),
        app = app_addr.to_string(),
    );
    for idx in 0..DB_COUNT {
        let alias = format!("db_{idx:03}");
        let db_path = root.path().join(format!("{alias}.redb"));
        let backup_root = root.path().join(format!("{alias}-backups"));
        let projections_root = root.path().join(format!("{alias}-projections"));
        fs::create_dir_all(&backup_root)?;
        fs::create_dir_all(&projections_root)?;
        config.push_str(&format!(
            "\n\
             [databases.{alias}]\n\
             path = {db_path:?}\n\
             environment = \"test\"\n\
             backup_root = {backups:?}\n\
             projections_root = {proj:?}\n\
             \n\
             [databases.{alias}.limits]\n\
             cache_profile = \"compact\"\n\
             extent_profile = \"compact\"\n",
            db_path = db_path.to_str().unwrap(),
            backups = backup_root.to_str().unwrap(),
            proj = projections_root.to_str().unwrap(),
        ));
    }
    let config_path = root.path().join("riffdbd-liveness.toml");
    fs::write(&config_path, config)?;

    let mut command = Command::new(env!("CARGO_BIN_EXE_riffdbd"));
    clear_server_environment(&mut command);
    command.arg("--config").arg(&config_path);

    run_to_readiness_with_pid(command, Duration::from_secs(90), |_pid| {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()?;
        rt.block_on(async {
            let channel = tonic::transport::Endpoint::from_shared(endpoint.clone())?
                .connect()
                .await?;
            let mut handles = Vec::with_capacity(DB_COUNT);
            for idx in 0..DB_COUNT {
                let alias = format!("db_{idx:03}");
                let mut client = RiffDbClient::from_channel(channel.clone());
                handles.push(tokio::spawn(async move {
                    let credential = generate_bootstrap_credential(
                        1_700_000_009_000 + u64::try_from(idx).unwrap_or(0),
                        &SystemEntropy,
                    )
                    .expect("bootstrap credential");
                    let token = std::str::from_utf8(credential.token().expose_secret())
                        .expect("utf8 token")
                        .to_owned();
                    let cap_id = credential.capability_id().into_bytes().to_vec();
                    let meta = BootstrapCallMetadata::new(
                        TransportBootstrapCredential::new(&token).expect("transport bootstrap"),
                    )
                    .with_database(DatabaseAlias::new(&alias).unwrap());
                    tokio::time::timeout(
                        Duration::from_secs(10),
                        client.create_bootstrap_capability(
                            v1::CreateCapabilityRequest {
                                request_id: generate_request_id()?.into_bytes().to_vec(),
                                mode: v1::CapabilityCreateMode::Bootstrap as i32,
                                capability_id: cap_id,
                                principal_id: format!("admin-{alias}"),
                                actor_kind: v1::ActorKind::Human as i32,
                                requested_lifetime_seconds: 3_600,
                                audiences: vec!["wp1060-liveness".to_owned()],
                                grant: Some(v1::CapabilityGrant {
                                    tenant_scope: Some(v1::TenantScope {
                                        scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                                    }),
                                    partition_scope: Some(v1::PartitionScope {
                                        scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                                    }),
                                    permissions: vec![
                                        v1::CapabilityPermission {
                                            permission: Some(
                                                v1::capability_permission::Permission::DeployContract(
                                                    v1::Unit {},
                                                ),
                                            ),
                                        },
                                        v1::CapabilityPermission {
                                            permission: Some(
                                                v1::capability_permission::Permission::ReadHealth(
                                                    v1::Unit {},
                                                ),
                                            ),
                                        },
                                        v1::CapabilityPermission {
                                            permission: Some(
                                                v1::capability_permission::Permission::AdministerCapabilities(
                                                    v1::Unit {},
                                                ),
                                            ),
                                        },
                                    ],
                                    max_scan_rows: 100,
                                    ..v1::CapabilityGrant::default()
                                }),
                                rotates_capability_id: None,
                            },
                            &meta,
                        ),
                    )
                    .await
                    .map_err(|_| format!("bootstrap timed out for {alias} (shared pool deadlock)"))?
                    .map_err(|e| format!("bootstrap failed for {alias}: {e:?}"))?;

                    let auth_meta = CallMetadata::authenticated(BearerCredential::new(&token)?)
                        .with_database(DatabaseAlias::new(&alias).unwrap());
                    let deploy = tokio::time::timeout(
                        Duration::from_secs(10),
                        client.deploy_contract(
                            v1::DeployContractRequest {
                                request_id: generate_request_id()?.into_bytes().to_vec(),
                                source: CONTRACT.to_owned(),
                                expected_active_version: None,
                                expected_active_bundle_hash: Vec::new(),
                                expected_candidate_bundle_hash: Vec::new(),
                                retire_serving_versions_before: None,
                            },
                            &auth_meta,
                        ),
                    )
                    .await
                    .map_err(|_| format!("deploy_contract timed out for {alias} (shared pool deadlock)"))?
                    .map_err(|e| format!("deploy_contract failed for {alias}: {e:?}"))?;
                    if !matches!(
                        deploy.result,
                        Some(v1::deploy_contract_response::Result::Activated(_))
                    ) {
                        return Err(format!("deploy_contract for '{alias}' did not activate: {deploy:?}").into());
                    }
                    Ok::<(), Box<dyn Error + Send + Sync>>(())
                }));
            }
            for handle in handles {
                handle.await??;
            }
            Ok::<(), Box<dyn Error + Send + Sync>>(())
        })
    })?;

    Ok(())
}
