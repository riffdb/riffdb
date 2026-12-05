#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Real-daemon proof that an over-deep RiffQL expression is refused with a
//! typed error on every server compile path (`RDB-QS006` from query check, the
//! invalid-query error from module deploy), and that `riffdbd` keeps serving.
//!
//! An 8,000-term `&&` chain is about 160 KiB, inside every source, token and
//! request bound. Before the expression-depth bound it parsed into an
//! 8,000-level tree that the server's compiler walked recursively on an async
//! worker until the stack overflowed and the whole daemon aborted.

// req: RQL-001, RQL-005

use std::error::Error;
use std::fs;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Output, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use serde_json::Value;

const READY_PREFIX: &str = "riffdbd-ready-v1\t";
const START_TIMEOUT: Duration = Duration::from_secs(20);
const STOP_TIMEOUT: Duration = Duration::from_secs(15);
const SERVER_AUDIENCE: &str = "riffdb-riffql-expression-depth";
const CAPABILITY_KEYS: &[u8] = b"riffdb-capability-digest-keys-v1\n1:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n";
const IDEMPOTENCY_KEYS: &[u8] = b"riffdb-idempotency-digest-keys-v1\n1:202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f\n";

const CONTRACT: &str = r#"contract Directory version 1 {
  entity User {
    key (organization_id: uuid, user_id: uuid)
    field state: string<32>
    index by_state (organization_id, state, user_id)
  }
  aggregate Users {
    root User
    partition_by organization_id
    conflict_key (organization_id, user_id)
  }
}
"#;

const VALID_QUERY: &str = "query UsersInState($organization_id: User.organization_id, $state: User.state) {\n  many users from User\n    where organization_id == $organization_id && state == $state\n    order by user_id asc\n    take 10\n  return Found { users: users { user_id state } }\n  outcomes Found\n}\n";

type TestResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

fn query(extra_terms: usize) -> String {
    let mut predicate = String::from("organization_id == $organization_id");
    for index in 0..extra_terms {
        predicate.push_str(&format!(" && state != \"s{index}\""));
    }
    format!(
        "query UsersInState($organization_id: User.organization_id) {{\n  many users from User\n    where {predicate}\n    order by user_id asc\n    take 10\n  return Found {{ users: users {{ user_id state }} }}\n  outcomes Found\n}}\n"
    )
}

#[test]
fn riffdbd_refuses_an_over_deep_riffql_expression_and_stays_up() -> TestResult<()> {
    let riffdbd = riffdbd_binary()?;
    let riffdb = PathBuf::from(env!("CARGO_BIN_EXE_riffdb"));
    let work = tempfile::Builder::new()
        .prefix("riffdb-riffql-depth-")
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()?;
    let port = reserve_loopback_port()?;
    let ca_pem = copy_tls_material(work.path())?;
    let config = write_server_config(work.path(), port)?;
    let mut server = DaemonProcess::spawn(&riffdbd, &config)?;
    server.wait_ready()?;
    let endpoint = format!("https://127.0.0.1:{port}");
    let credential = work.path().join("operator.credential");
    let connection = |credential_file: bool| -> TestResult<Vec<String>> {
        let mut args = vec![
            "--output".to_owned(),
            "json".to_owned(),
            "--endpoint".to_owned(),
            endpoint.clone(),
            "--tls-trust-root".to_owned(),
            path_str(&ca_pem)?.to_owned(),
            "--database".to_owned(),
            "default".to_owned(),
        ];
        if credential_file {
            args.extend([
                "--credential-file".to_owned(),
                path_str(&credential)?.to_owned(),
            ]);
        }
        Ok(args)
    };
    let cli = |args: Vec<String>| run_cli(&riffdb, work.path(), &args);

    let mut bootstrap = connection(false)?;
    bootstrap
        .extend(["capability", "bootstrap", "--operator", "--bearer-output"].map(str::to_owned));
    bootstrap.push(path_str(&credential)?.to_owned());
    expect_ok(&cli(bootstrap)?)?;

    let contract = work.path().join("directory.riff");
    fs::write(&contract, CONTRACT)?;
    let mut deploy = connection(true)?;
    deploy.extend(["contract", "deploy"].map(str::to_owned));
    deploy.push(path_str(&contract)?.to_owned());
    expect_ok(&cli(deploy)?)?;

    let deep = query(8_000);
    assert!(deep.len() < riffdb_riffql_syntax::MAX_SOURCE_BYTES);
    let deep_path = work.path().join("deep.riffq");
    fs::write(&deep_path, &deep)?;
    let selection =
        ["--contract-lineage", "Directory", "--contract-version", "1"].map(str::to_owned);

    // Ad-hoc query compilation on the server.
    let mut check = connection(true)?;
    check.extend(["query", "check"].map(str::to_owned));
    check.push(path_str(&deep_path)?.to_owned());
    check.extend(selection.clone());
    let refused = cli(check)?;
    // Ad-hoc check returns the syntax diagnostic itself.
    expect_refusal("query check", &refused, "RDB-QS006")?;
    server.assert_running()?;

    // Query module deployment compiles the same source on the server.
    let module = work.path().join("module");
    fs::create_dir_all(&module)?;
    fs::write(module.join("users_in_state.riffq"), &deep)?;
    let mut module_deploy = connection(true)?;
    module_deploy.extend(["query", "deploy"].map(str::to_owned));
    module_deploy.push(path_str(&module)?.to_owned());
    module_deploy
        .extend(["--module-name", "directory", "--module-version", "1"].map(str::to_owned));
    module_deploy.extend(selection.clone());
    let refused = cli(module_deploy)?;
    // Deployment answers with its typed invalid-query error, which carries no
    // per-query diagnostics.
    expect_refusal("query deploy", &refused, "RDB-QUERY-0101")?;
    server.assert_running()?;

    // The same daemon still compiles: a query at the depth bound reaches the
    // planner's own answer (no index serves `!=`), and a plannable query is
    // valid.
    let check_source = |name: &str, source: String| -> TestResult<Output> {
        let path = work.path().join(name);
        fs::write(&path, source)?;
        let mut check = connection(true)?;
        check.extend(["query", "check"].map(str::to_owned));
        check.push(path_str(&path)?.to_owned());
        check.extend(selection.clone());
        Ok(cli(check)?)
    };
    let bounded = check_source("bounded.riffq", query(30))?;
    expect_refusal("bounded query check", &bounded, "RDB-QP003")?;
    let valid = check_source("valid.riffq", VALID_QUERY.to_owned())?;
    let checked = expect_ok(&valid)?;
    assert_eq!(checked["result"]["status"], "valid", "{checked}");
    server.assert_running()?;

    server.stop()
}

/// Fails unless `output` is a refusal whose JSON contains `code`.
fn expect_refusal(label: &str, output: &Output, code: &str) -> TestResult<()> {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    if output.status.success() || !stdout.contains(&format!("\"{code}\"")) {
        return Err(err(format!(
            "{label} was not refused with {code} ({:?}): stdout={stdout} stderr={stderr}",
            output.status.code()
        )));
    }
    Ok(())
}

fn expect_ok(output: &Output) -> TestResult<Value> {
    let value: Value = serde_json::from_slice(&output.stdout).map_err(|error| {
        err(format!(
            "no JSON ({error}): stdout={} stderr={}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        ))
    })?;
    if !output.status.success() || value["ok"] != true {
        return Err(err(format!("command failed: {value}")));
    }
    Ok(value)
}

/// The daemon this test run built, or one built into an isolated target
/// directory, so the shared profile's `riffdbd` is never replaced.
fn riffdbd_binary() -> TestResult<PathBuf> {
    let riffdb = PathBuf::from(env!("CARGO_BIN_EXE_riffdb"));
    let profile = riffdb
        .parent()
        .ok_or_else(|| err("CARGO_BIN_EXE_riffdb has no parent"))?;
    let shared = profile.join("riffdbd");
    if shared.is_file() {
        return Ok(shared);
    }
    let isolated = Path::new(env!("CARGO_TARGET_TMPDIR")).join("riffql-depth-binaries");
    let status = Command::new(env!("CARGO"))
        .current_dir(workspace_root())
        .args([
            "build",
            "--locked",
            "--quiet",
            "-p",
            "riffdb-server",
            "--bin",
            "riffdbd",
        ])
        .arg("--target-dir")
        .arg(&isolated)
        .status()?;
    if !status.success() {
        return Err(err("failed to build riffdbd"));
    }
    Ok(isolated.join("debug").join("riffdbd"))
}

fn copy_tls_material(work: &Path) -> TestResult<PathBuf> {
    let fixtures = workspace_root().join("crates/riffdb-server/tests/fixtures");
    for (source, target, mode) in [
        ("localhost-cert.pem", "server.pem", 0o444),
        ("localhost-key.pem", "server.key", 0o600),
        ("test-ca.pem", "ca.pem", 0o444),
    ] {
        let target = work.join(target);
        fs::copy(fixtures.join(source), &target)?;
        fs::set_permissions(&target, fs::Permissions::from_mode(mode))?;
    }
    Ok(work.join("ca.pem"))
}

fn write_server_config(work: &Path, port: u16) -> TestResult<PathBuf> {
    let capability_keys = work.join("capability.keys");
    let idempotency_keys = work.join("idempotency.keys");
    write_mode_0600(&capability_keys, CAPABILITY_KEYS)?;
    write_mode_0600(&idempotency_keys, IDEMPOTENCY_KEYS)?;
    let data = work.join("data");
    let backups = work.join("backups");
    let projections = work.join("projections");
    for directory in [&data, &backups, &projections] {
        fs::create_dir_all(directory)?;
        fs::set_permissions(directory, fs::Permissions::from_mode(0o700))?;
    }
    let config = work.join("riffdbd.toml");
    let body = format!(
        r#"[server]
audience = "{SERVER_AUDIENCE}"
capability_keys = "{capability_keys}"
idempotency_keys = "{idempotency_keys}"

[server.application_listener]
mode = "direct_tls"
listen = "127.0.0.1:{port}"
public_endpoint = "https://127.0.0.1:{port}"
certificate_chain = "{server_pem}"
private_key = "{server_key}"

[server.application_listener.bounds]
max_connections = 64
max_streams_per_connection = 128
handshake_timeout_seconds = 5
drain_timeout_seconds = 5

[databases.default]
path = "{database}"
backup_root = "{backups}"
projections_root = "{projections}"
environment = "development"
"#,
        capability_keys = path_str(&capability_keys)?,
        idempotency_keys = path_str(&idempotency_keys)?,
        server_pem = path_str(&work.join("server.pem"))?,
        server_key = path_str(&work.join("server.key"))?,
        database = path_str(&data.join("default.redb"))?,
        backups = path_str(&backups)?,
        projections = path_str(&projections)?,
    );
    write_mode_0600(&config, body.as_bytes())?;
    Ok(config)
}

struct DaemonProcess {
    stdin: Option<ChildStdin>,
    child: Option<Child>,
    ready: Receiver<io::Result<String>>,
    stdout: Option<JoinHandle<io::Result<()>>>,
    stderr: Option<JoinHandle<io::Result<String>>>,
}

impl DaemonProcess {
    fn spawn(binary: &Path, config: &Path) -> io::Result<Self> {
        let mut child = Command::new(binary)
            .arg("--config")
            .arg(config)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| io::Error::other("stdin"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| io::Error::other("stdout"))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| io::Error::other("stderr"))?;
        let (sender, ready) = mpsc::sync_channel(1);
        let stdout = thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            let mut first = String::new();
            let read = reader.read_line(&mut first);
            let _ = sender.send(read.map(|_| first.trim_end().to_owned()));
            let mut sink = [0_u8; 1024];
            while reader.read(&mut sink)? > 0 {}
            Ok(())
        });
        let stderr = thread::spawn(move || {
            let mut text = String::new();
            BufReader::new(stderr).read_to_string(&mut text)?;
            Ok(text)
        });
        Ok(Self {
            stdin: Some(stdin),
            child: Some(child),
            ready,
            stdout: Some(stdout),
            stderr: Some(stderr),
        })
    }

    fn wait_ready(&mut self) -> TestResult<()> {
        match self.ready.recv_timeout(START_TIMEOUT) {
            Ok(Ok(line)) if line.starts_with(READY_PREFIX) => Ok(()),
            other => Err(err(format!(
                "riffdbd did not report readiness ({other:?}): {}",
                self.take_stderr()
            ))),
        }
    }

    /// Fails if the daemon has exited, reporting how it ended.
    fn assert_running(&mut self) -> TestResult<()> {
        let child = self
            .child
            .as_mut()
            .ok_or_else(|| err("riffdbd already stopped"))?;
        if let Some(status) = child.try_wait()? {
            self.child = None;
            return Err(err(format!(
                "riffdbd exited ({status}): {}",
                self.take_stderr()
            )));
        }
        Ok(())
    }

    fn take_stderr(&mut self) -> String {
        self.stdin.take();
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        self.stderr
            .take()
            .and_then(|handle| handle.join().ok())
            .and_then(Result::ok)
            .unwrap_or_default()
    }

    fn stop(&mut self) -> TestResult<()> {
        if let Some(mut stdin) = self.stdin.take() {
            let _ = stdin.write_all(b"shutdown\n");
            let _ = stdin.flush();
        }
        if let Some(mut child) = self.child.take() {
            let (sender, receiver) = mpsc::sync_channel(1);
            thread::spawn(move || {
                let _ = sender.send(child.wait());
            });
            let status = receiver
                .recv_timeout(STOP_TIMEOUT)
                .map_err(|_| err("riffdbd shutdown timed out"))??;
            if !status.success() {
                return Err(err(format!("riffdbd exited with {status}")));
            }
        }
        if let Some(handle) = self.stdout.take() {
            let _ = handle.join();
        }
        if let Some(handle) = self.stderr.take() {
            let _ = handle.join();
        }
        Ok(())
    }
}

impl Drop for DaemonProcess {
    fn drop(&mut self) {
        self.stdin.take();
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn run_cli(binary: &Path, cwd: &Path, args: &[String]) -> io::Result<Output> {
    Command::new(binary)
        .current_dir(cwd)
        .args(args)
        .env_remove("RIFFDB_ENDPOINT")
        .env_remove("RIFFDB_CONFIG")
        .env_remove("RIFFDB_CREDENTIAL_FILE")
        .env_remove("RIFFDB_DATABASE")
        .output()
}

fn reserve_loopback_port() -> io::Result<u16> {
    Ok(TcpListener::bind("127.0.0.1:0")?.local_addr()?.port())
}

fn write_mode_0600(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(bytes)
}

fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("workspace root")
        .to_path_buf()
}

fn path_str(path: &Path) -> TestResult<&str> {
    path.to_str()
        .ok_or_else(|| err(format!("non-UTF-8 path: {}", path.display())))
}

fn err(message: impl Into<String>) -> Box<dyn Error + Send + Sync> {
    Box::new(io::Error::other(message.into()))
}
