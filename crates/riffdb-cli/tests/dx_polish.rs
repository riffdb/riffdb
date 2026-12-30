#![forbid(unsafe_code)]

//! Public-boundary proofs for ADR-0433 CLI DX upgrades:
//! - `riffdb new` emits pretty-printed `riffdb.application-source/v7` targeting only the selected language
//! - `riffdb capability create` reports closed actionable permission diagnostics without echoing values
//! - `riffdb contract retire-before` reports `contract.retire_before` command identity

use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::Value;

fn riffdb_bin() -> &'static str {
    env!("CARGO_BIN_EXE_riffdb")
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("workspace root")
        .to_path_buf()
}

fn resolve_riffdbd(work: &Path) -> PathBuf {
    if let Some(built) = std::env::var_os("RIFFDB_TEST_RIFFDBD_BIN") {
        return PathBuf::from(built);
    }
    let riffdb = PathBuf::from(riffdb_bin());
    if let Some(profile_dir) = riffdb.parent() {
        let shared = profile_dir.join("riffdbd");
        if shared.is_file() {
            return shared;
        }
    }
    let isolated = work.join("riffdbd-target");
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
            "--target-dir",
        ])
        .arg(&isolated)
        .status()
        .expect("build riffdbd");
    assert!(status.success(), "cargo build riffdbd failed");
    isolated.join("debug/riffdbd")
}

struct LoopbackServer {
    child: Child,
    endpoint: String,
    ca_pem: PathBuf,
    operator_cred: PathBuf,
}

impl Drop for LoopbackServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[cfg(unix)]
fn write_mode_0600(path: &Path, bytes: &[u8]) {
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .mode(0o600)
        .open(path)
        .expect("open 0600 file");
    file.write_all(bytes).expect("write 0600 file");
}

#[cfg(unix)]
fn spawn_loopback_server(work: &Path) -> LoopbackServer {
    let riffdbd = resolve_riffdbd(work);
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let port = listener.local_addr().expect("local addr").port();
    drop(listener);

    let fixtures = workspace_root().join("crates/riffdb-server/tests/fixtures");
    let server_pem = work.join("server.pem");
    let server_key = work.join("server.key");
    let ca_pem = work.join("ca.pem");
    fs::copy(fixtures.join("localhost-cert.pem"), &server_pem).expect("copy server cert");
    fs::copy(fixtures.join("localhost-key.pem"), &server_key).expect("copy server key");
    fs::copy(fixtures.join("test-ca.pem"), &ca_pem).expect("copy ca cert");
    fs::set_permissions(&server_pem, fs::Permissions::from_mode(0o444)).expect("chmod cert");
    fs::set_permissions(&ca_pem, fs::Permissions::from_mode(0o444)).expect("chmod ca");
    fs::set_permissions(&server_key, fs::Permissions::from_mode(0o600)).expect("chmod key");

    let cap_keys = work.join("capability.keys");
    let idem_keys = work.join("idempotency.keys");
    write_mode_0600(
        &cap_keys,
        b"riffdb-capability-digest-keys-v1\n1:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n",
    );
    write_mode_0600(
        &idem_keys,
        b"riffdb-idempotency-digest-keys-v1\n1:202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f\n",
    );

    let data_dir = work.join("data");
    let backups = work.join("backups");
    let projections = work.join("projections");
    let outbox = work.join("outbox");
    for d in [&data_dir, &backups, &projections, &outbox] {
        fs::create_dir_all(d).expect("mkdir");
        fs::set_permissions(d, fs::Permissions::from_mode(0o700)).expect("chmod 0700");
    }

    let config_path = work.join("riffdbd.toml");
    let toml_body = format!(
        r#"[server]
audience = "riffdb-dx-polish-test"
capability_keys = "{cap_keys}"
idempotency_keys = "{idem_keys}"

[server.application_listener]
mode = "direct_tls"
listen = "127.0.0.1:{port}"
public_endpoint = "https://127.0.0.1:{port}"
certificate_chain = "{server_pem}"
private_key = "{server_key}"

[server.application_listener.bounds]
max_connections = 32
max_streams_per_connection = 64
handshake_timeout_seconds = 5
drain_timeout_seconds = 5

[databases.default]
path = "{db_path}"
backup_root = "{backups}"
projections_root = "{projections}"
environment = "development"

[databases.default.outbox]
kind = "durable_local"
directory = "{outbox}"
quota_encoded_bytes = 67108864
"#,
        cap_keys = cap_keys.display(),
        idem_keys = idem_keys.display(),
        server_pem = server_pem.display(),
        server_key = server_key.display(),
        db_path = data_dir.join("default.redb").display(),
        backups = backups.display(),
        projections = projections.display(),
        outbox = outbox.display(),
    );
    fs::write(&config_path, toml_body).expect("write riffdbd.toml");

    let mut child = Command::new(&riffdbd)
        .args(["--config", config_path.to_str().expect("utf8")])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn riffdbd");

    let stdout = child.stdout.take().expect("stdout");
    let mut reader = BufReader::new(stdout);
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut ready = false;
    while Instant::now() < deadline {
        let mut line = String::new();
        let n = reader.read_line(&mut line).expect("read ready line");
        if n == 0 {
            break;
        }
        if line.starts_with("riffdbd-ready-v1\t") {
            ready = true;
            break;
        }
    }
    assert!(ready, "riffdbd did not become ready in time");

    let endpoint = format!("https://localhost:{port}");
    let operator_cred = work.join("operator.credential");
    let boot = Command::new(riffdb_bin())
        .args([
            "--endpoint",
            &endpoint,
            "--tls-trust-root",
            ca_pem.to_str().expect("utf8"),
            "--tls-server-name",
            "localhost",
            "--database",
            "default",
            "capability",
            "bootstrap",
            "--operator",
            "--bearer-output",
            operator_cred.to_str().expect("utf8"),
        ])
        .output()
        .expect("bootstrap operator");
    assert!(
        boot.status.success(),
        "bootstrap failed: stdout={} stderr={}",
        String::from_utf8_lossy(&boot.stdout),
        String::from_utf8_lossy(&boot.stderr)
    );

    LoopbackServer {
        child,
        endpoint,
        ca_pem,
        operator_cred,
    }
}

#[test]
fn riffdb_new_emits_pretty_v7_single_language_scaffold() {
    let dir = tempfile::TempDir::with_prefix("riffdb-new-v7-").expect("tempdir");

    let fake_wheel = dir.path().join(format!(
        "riffdb_application-{}-cp311-abi3-manylinux_2_34_x86_64.whl",
        env!("CARGO_PKG_VERSION")
    ));
    fs::write(
        &fake_wheel,
        b"PK\x05\x06\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00",
    )
    .expect("write placeholder wheel");

    for (language, expected_key, expected_path, forbidden_paths) in [
        (
            "rust",
            "rust",
            "generated/rust/client.rs",
            &[
                "generated/go/client.go",
                "generated/typescript/client.ts",
                "generated/mcp/tools.json",
                "src/demo_rust/generated.py",
            ][..],
        ),
        (
            "go",
            "go",
            "generated/go/client.go",
            &[
                "generated/rust/client.rs",
                "generated/typescript/client.ts",
                "generated/mcp/tools.json",
                "src/demo_go/generated.py",
            ][..],
        ),
        (
            "typescript",
            "typescript",
            "generated/typescript/client.ts",
            &[
                "generated/rust/client.rs",
                "generated/go/client.go",
                "generated/mcp/tools.json",
                "src/demo_typescript/generated.py",
            ][..],
        ),
        (
            "python",
            "python",
            "src/demo_python/generated.py",
            &[
                "generated/rust/client.rs",
                "generated/go/client.go",
                "generated/typescript/client.ts",
                "generated/mcp/tools.json",
            ][..],
        ),
    ] {
        let app_name = format!("demo-{language}");
        let app_dir = dir.path().join(&app_name);
        let mut cmd = Command::new(riffdb_bin());
        cmd.args([
            "new",
            &app_name,
            "--language",
            language,
            "--directory",
            app_dir.to_str().expect("utf8 path"),
        ]);
        if language == "python" {
            cmd.env("RIFFDB_APPLICATION_WHEEL", &fake_wheel);
        }
        let output = cmd.output().expect("run riffdb new");
        assert!(
            output.status.success(),
            "riffdb new --language {language} failed: stdout={} stderr={}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );

        let raw_source =
            fs::read_to_string(app_dir.join("riffdb.application.json")).expect("read source");
        assert!(
            raw_source.lines().count() > 5,
            "riffdb.application.json for {language} should be pretty-printed, got:\n{raw_source}"
        );
        let source: Value = serde_json::from_str(&raw_source).expect("parse source");
        assert_eq!(
            source["schema"], "riffdb.application-source/v7",
            "expected v7 schema for {language}: {source}"
        );
        let generation = source["generation"].as_object().expect("generation object");
        assert_eq!(
            generation.len(),
            1,
            "expected single-language generation map for {language}: {generation:?}"
        );
        assert_eq!(
            generation.get(expected_key).and_then(Value::as_str),
            Some(expected_path),
            "expected {expected_key} -> {expected_path}"
        );
        assert!(
            app_dir.join(expected_path).is_file(),
            "missing selected binding {expected_path}"
        );
        for forbidden in forbidden_paths {
            assert!(
                !app_dir.join(forbidden).exists(),
                "unselected binding {forbidden} must not exist in {language} scaffold"
            );
        }

        let lock: Value = serde_json::from_slice(
            &fs::read(app_dir.join("riffdb.application.lock.json")).expect("read lock"),
        )
        .expect("parse lock");
        assert_eq!(lock["schema"], "riffdb.application-lock/v8");

        let check = Command::new(riffdb_bin())
            .current_dir(&app_dir)
            .args(["application", "check"])
            .output()
            .expect("run riffdb application check");
        assert!(
            check.status.success(),
            "application check failed for {language}: stdout={} stderr={}",
            String::from_utf8_lossy(&check.stdout),
            String::from_utf8_lossy(&check.stderr)
        );
    }
}

#[test]
fn capability_create_and_retire_before_emit_actionable_diagnostics_and_identity() {
    let dir = tempfile::TempDir::with_prefix("riffdb-cap-diag-").expect("tempdir");
    let bad_req = dir.path().join("bad-cap.json");
    let cred_out = dir.path().join("out.credential");
    fs::write(
        &bad_req,
        r#"{
  "principal_id": "secret-principal-value-do-not-echo",
  "actor_kind": "service",
  "requested_lifetime_seconds": 3600,
  "audiences": ["riffdb-grpc-loopback"],
  "grant": {
    "tenant_scope": {"type": "global"},
    "partition_scope": {"type": "all"},
    "permissions": [
      {"type": "deploy_query_module"}
    ],
    "field_visibility": [],
    "max_scan_rows": 1000,
    "approval_required": []
  }
}"#,
    )
    .expect("write bad cap request");

    let output = Command::new(riffdb_bin())
        .args([
            "--output",
            "json",
            "capability",
            "create",
            "--request",
            bad_req.to_str().expect("utf8"),
            "--credential-output",
            cred_out.to_str().expect("utf8"),
        ])
        .output()
        .expect("run capability create");
    assert!(!output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let combined = format!("{stdout}{stderr}");
    assert!(
        !combined.contains("secret-principal-value-do-not-echo"),
        "diagnostic must never echo caller principal values: {combined}"
    );
    let parsed: Value = serde_json::from_str(&stdout).expect("parse json error");
    let message = parsed["error"]["message"].as_str().unwrap_or("");
    assert!(
        message.contains("permission") || message.contains("deploy_contract"),
        "expected actionable permission guidance in error message, got: {parsed}"
    );

    // Verify `riffdb contract retire-before` reports `contract.retire_before` on invalid input.
    let retire = Command::new(riffdb_bin())
        .args(["--output", "json", "contract", "retire-before", "0"])
        .output()
        .expect("run contract retire-before");
    assert!(!retire.status.success());
    let retire_json: Value =
        serde_json::from_slice(&retire.stdout).expect("parse retire-before json");
    assert_eq!(
        retire_json["command"], "contract.retire_before",
        "expected contract.retire_before command identity: {retire_json}"
    );
}

#[cfg(unix)]
#[test]
fn cli_syntax_deployment_and_capability_diagnostics_report_actionable_causes() {
    let dir = tempfile::TempDir::with_prefix("riffdb-adr0447-wp1064-").expect("tempdir");

    // 1. capability create: offending permission index and sanitized token without echoing secrets.
    let bad_perm_req = dir.path().join("bad-perm.json");
    let cred_out = dir.path().join("out.credential");
    fs::write(
        &bad_perm_req,
        r#"{
  "principal_id": "top-secret-principal-never-echo",
  "actor_kind": "service",
  "requested_lifetime_seconds": 3600,
  "audiences": ["riffdb-dx-polish-test"],
  "grant": {
    "tenant_scope": {"type": "global"},
    "partition_scope": {"type": "all"},
    "permissions": [
      {"type": "contract_admin"}
    ],
    "field_visibility": [],
    "max_scan_rows": 1000,
    "approval_required": []
  }
}"#,
    )
    .expect("write bad perm request");
    let cap_human = Command::new(riffdb_bin())
        .args([
            "capability",
            "create",
            "--request",
            bad_perm_req.to_str().expect("utf8"),
            "--credential-output",
            cred_out.to_str().expect("utf8"),
        ])
        .output()
        .expect("run capability create human");
    assert!(!cap_human.status.success());
    let cap_stderr = String::from_utf8_lossy(&cap_human.stderr);
    assert!(
        !cap_stderr.contains("top-secret-principal-never-echo"),
        "capability create leaked principal: {cap_stderr}"
    );
    assert!(
        cap_stderr.contains("grant.permissions[0]") && cap_stderr.contains("\"contract_admin\""),
        "capability create human output must identify offending index and token, got: {cap_stderr}"
    );

    // 2. deployment_state_unsafe: missing parent reports mkdir -p remedy in human & json-v2 while v1 stays frozen.
    let app_dir = dir.path().join("diag-app");
    let new_out = Command::new(riffdb_bin())
        .args([
            "new",
            "diag-app",
            "--language",
            "rust",
            "--directory",
            app_dir.to_str().expect("utf8"),
        ])
        .output()
        .expect("riffdb new");
    assert!(
        new_out.status.success(),
        "riffdb new failed: {}",
        String::from_utf8_lossy(&new_out.stderr)
    );

    let server = spawn_loopback_server(dir.path());
    let missing_deploy_dir = dir.path().join("missing-parent/state");
    let deploy_human = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args([
            "--endpoint",
            &server.endpoint,
            "--tls-trust-root",
            server.ca_pem.to_str().expect("utf8"),
            "--tls-server-name",
            "localhost",
            "--database",
            "default",
            "--credential-file",
            server.operator_cred.to_str().expect("utf8"),
            "application",
            "deploy",
            "riffdb.application.json",
            "--deployment-dir",
            missing_deploy_dir.to_str().expect("utf8"),
        ])
        .output()
        .expect("application deploy missing parent");
    assert!(!deploy_human.status.success());
    let deploy_stderr = String::from_utf8_lossy(&deploy_human.stderr);
    assert!(
        deploy_stderr.contains("deployment_state_unsafe")
            && deploy_stderr.contains("does not exist")
            && deploy_stderr.contains("mkdir -p"),
        "expected concrete missing-parent remedy in human stderr, got: {deploy_stderr}"
    );

    let deploy_v1 = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args([
            "--output",
            "json",
            "--endpoint",
            &server.endpoint,
            "--tls-trust-root",
            server.ca_pem.to_str().expect("utf8"),
            "--tls-server-name",
            "localhost",
            "--database",
            "default",
            "--credential-file",
            server.operator_cred.to_str().expect("utf8"),
            "application",
            "deploy",
            "riffdb.application.json",
            "--deployment-dir",
            missing_deploy_dir.to_str().expect("utf8"),
        ])
        .output()
        .expect("application deploy v1 json");
    assert!(!deploy_v1.status.success());
    let v1_json: Value = serde_json::from_slice(&deploy_v1.stdout).expect("parse v1 json");
    assert_eq!(v1_json["schema"], "riffdb.cli.output/v1");
    assert_eq!(v1_json["error"]["code"], "deployment_state_unsafe");
    assert_eq!(
        v1_json["error"]["message"],
        "private deployment state path is unsafe"
    );

    let deploy_v2 = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args([
            "--output",
            "json-v2",
            "--endpoint",
            &server.endpoint,
            "--tls-trust-root",
            server.ca_pem.to_str().expect("utf8"),
            "--tls-server-name",
            "localhost",
            "--database",
            "default",
            "--credential-file",
            server.operator_cred.to_str().expect("utf8"),
            "application",
            "deploy",
            "riffdb.application.json",
            "--deployment-dir",
            missing_deploy_dir.to_str().expect("utf8"),
        ])
        .output()
        .expect("application deploy v2 json");
    assert!(!deploy_v2.status.success());
    let v2_json: Value = serde_json::from_slice(&deploy_v2.stdout).expect("parse v2 json");
    assert_eq!(
        v2_json["diagnostics"][0]["component"],
        "deployment_directory"
    );
    assert_eq!(v2_json["diagnostics"][0]["cause"], "parent_missing");

    // 3. contract validate & successor application lock --write: human output shows code + line:column span,
    //    while --output json keeps exact output/v1 invalid_syntax structure.
    let deploy_v1_ok = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args([
            "--endpoint",
            &server.endpoint,
            "--tls-trust-root",
            server.ca_pem.to_str().expect("utf8"),
            "--tls-server-name",
            "localhost",
            "--database",
            "default",
            "--credential-file",
            server.operator_cred.to_str().expect("utf8"),
            "contract",
            "deploy",
            "riffdb/contract.riff",
        ])
        .output()
        .expect("deploy v1 contract");
    assert!(
        deploy_v1_ok.status.success(),
        "contract deploy v1 failed: {}",
        String::from_utf8_lossy(&deploy_v1_ok.stderr)
    );

    let bad_v2_contract = r#"contract DiagApp version 2 {
  entity Item {
    key (item_id: uuid)
    field title: string<128>
    field code: string<8>?
  }

  aggregate Items {
    root Item
    conflict_key (item_id)
  }
}
"#;
    let contract_path = app_dir.join("riffdb/contract.riff");
    fs::write(&contract_path, bad_v2_contract).expect("write broken v2 contract");

    let validate_human = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args([
            "--endpoint",
            &server.endpoint,
            "--tls-trust-root",
            server.ca_pem.to_str().expect("utf8"),
            "--tls-server-name",
            "localhost",
            "--database",
            "default",
            "--credential-file",
            server.operator_cred.to_str().expect("utf8"),
            "contract",
            "validate",
            "riffdb/contract.riff",
        ])
        .output()
        .expect("contract validate human");
    assert!(!validate_human.status.success());
    let val_stderr = String::from_utf8_lossy(&validate_human.stderr);
    assert!(
        val_stderr.contains("RDB-S") && val_stderr.contains("riffdb/contract.riff:5:"),
        "contract validate human output must print diagnostic code and line:column span, got: {val_stderr}"
    );

    let validate_v1 = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args([
            "--output",
            "json",
            "--endpoint",
            &server.endpoint,
            "--tls-trust-root",
            server.ca_pem.to_str().expect("utf8"),
            "--tls-server-name",
            "localhost",
            "--database",
            "default",
            "--credential-file",
            server.operator_cred.to_str().expect("utf8"),
            "contract",
            "validate",
            "riffdb/contract.riff",
        ])
        .output()
        .expect("contract validate json");
    assert!(!validate_v1.status.success());
    let val_json: Value = serde_json::from_slice(&validate_v1.stdout).expect("parse validate v1");
    assert_eq!(val_json["schema"], "riffdb.cli.output/v1");
    assert_eq!(val_json["error"]["code"], "invalid_syntax");
    assert!(val_json["error"]["details"]["diagnostics"][0]["code"].is_string());

    let lock_human = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args([
            "--endpoint",
            &server.endpoint,
            "--tls-trust-root",
            server.ca_pem.to_str().expect("utf8"),
            "--tls-server-name",
            "localhost",
            "--database",
            "default",
            "--credential-file",
            server.operator_cred.to_str().expect("utf8"),
            "application",
            "lock",
            "riffdb.application.json",
            "--write",
        ])
        .output()
        .expect("application lock --write human");
    assert!(!lock_human.status.success());
    let lock_stderr = String::from_utf8_lossy(&lock_human.stderr);
    assert!(
        lock_stderr.contains("RDB-S") && lock_stderr.contains(":5:"),
        "successor application lock --write human output must print code and line:column span, got: {lock_stderr}"
    );
}

#[cfg(unix)]
#[test]
fn scaffolds_and_dev_loop_emit_toolchain_ruff_exclude_clean_permissions_and_single_status() {
    let dir = tempfile::TempDir::with_prefix("riffdb-adr0447-wp1067-").expect("tempdir");
    let fake_wheel = dir.path().join(format!(
        "riffdb_application-{}-cp311-abi3-manylinux_2_34_x86_64.whl",
        env!("CARGO_PKG_VERSION")
    ));
    fs::write(
        &fake_wheel,
        b"PK\x05\x06\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00",
    )
    .expect("write placeholder wheel");

    // 1. Rust scaffold: rust-toolchain.toml, clean 0.3.0 Cargo.toml, Rust-specific README.md.
    let rust_app = dir.path().join("demo-rust");
    let rust_new = Command::new(riffdb_bin())
        .args([
            "new",
            "demo-rust",
            "--language",
            "rust",
            "--directory",
            rust_app.to_str().expect("utf8"),
        ])
        .output()
        .expect("riffdb new rust");
    assert!(
        rust_new.status.success(),
        "riffdb new rust failed: {}",
        String::from_utf8_lossy(&rust_new.stderr)
    );
    let toolchain = fs::read_to_string(rust_app.join("rust-toolchain.toml"))
        .expect("rust scaffold must emit rust-toolchain.toml");
    assert!(
        toolchain.contains("channel = \"1.99.1\""),
        "rust-toolchain.toml must pin 1.99.1, got:\n{toolchain}"
    );
    let cargo_toml = fs::read_to_string(rust_app.join("Cargo.toml")).expect("read Cargo.toml");
    let expected_dep = format!("version = \"{}\"", env!("CARGO_PKG_VERSION"));
    assert!(
        cargo_toml.contains(&expected_dep),
        "Cargo.toml must pin riffdb-client-rust to {expected_dep}, got:\n{cargo_toml}"
    );
    assert!(
        !cargo_toml.contains("checked-in template") && !cargo_toml.contains("cargo-machete"),
        "Cargo.toml must not include internal template comments or cargo-machete metadata:\n{cargo_toml}"
    );
    let rust_readme = fs::read_to_string(rust_app.join("README.md")).expect("read Rust README");
    assert!(
        rust_readme.contains("rust-toolchain.toml")
            || rust_readme.contains("RUSTUP_TOOLCHAIN=1.99.1"),
        "Rust README must document pinned Rust toolchain:\n{rust_readme}"
    );
    assert!(
        !rust_readme.contains("@riffdb/application") && !rust_readme.contains("exactMoney"),
        "Rust README must not include TypeScript-only @riffdb/application instructions:\n{rust_readme}"
    );

    // 2. Application lock written under umask 077 (matching riffdb-dev) must stay mode 0644.
    let lock_cmd = Command::new("sh")
        .current_dir(&rust_app)
        .args([
            "-c",
            &format!(
                "umask 077 && \"{}\" application lock riffdb.application.json --write",
                riffdb_bin()
            ),
        ])
        .output()
        .expect("run lock under umask 077");
    assert!(
        lock_cmd.status.success(),
        "application lock failed: {}",
        String::from_utf8_lossy(&lock_cmd.stderr)
    );
    let lock_mode = fs::metadata(rust_app.join("riffdb.application.lock.json"))
        .expect("lock metadata")
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(
        lock_mode, 0o644,
        "riffdb.application.lock.json must be mode 0644 even under umask 077, got {lock_mode:04o}"
    );

    // 3. Python scaffold: pyproject.toml excludes generated.py from Ruff & generated.py carries # ruff: noqa.
    let py_app = dir.path().join("demo-py");
    let py_new = Command::new(riffdb_bin())
        .args([
            "new",
            "demo-py",
            "--language",
            "python",
            "--directory",
            py_app.to_str().expect("utf8"),
        ])
        .env("RIFFDB_APPLICATION_WHEEL", &fake_wheel)
        .output()
        .expect("riffdb new python");
    assert!(
        py_new.status.success(),
        "riffdb new python failed: {}",
        String::from_utf8_lossy(&py_new.stderr)
    );
    let pyproject = fs::read_to_string(py_app.join("pyproject.toml")).expect("read pyproject.toml");
    assert!(
        pyproject.contains("extend-exclude") && pyproject.contains("generated.py"),
        "pyproject.toml [tool.ruff] must exclude generated.py, got:\n{pyproject}"
    );
    let py_generated =
        fs::read_to_string(py_app.join("src/demo_py/generated.py")).expect("read generated.py");
    assert!(
        py_generated.contains("# ruff: noqa"),
        "generated.py must carry # ruff: noqa header:\n{}",
        &py_generated[..py_generated.len().min(300)]
    );

    // 4. riffdb-dev scripts silence duplicate exact-lock status output.
    for script_rel in ["scripts/riffdb-dev", "scripts/riffdb-dev-installed"] {
        let script =
            fs::read_to_string(workspace_root().join(script_rel)).expect("read dev script");
        assert!(
            script.contains("application generate \"$application_source\" --locked >/dev/null"),
            "{script_rel} must silence redundant second exact-lock stdout line"
        );
    }

    // 5. Docs: AGENT-APPLICATION-QUICKSTART.md and docs/python-driver.md clarifications.
    let quickstart = fs::read_to_string(
        workspace_root().join("docs/getting-started/AGENT-APPLICATION-QUICKSTART.md"),
    )
    .expect("read quickstart");
    assert!(
        quickstart.contains("libexec/check-application-boundary"),
        "AGENT-APPLICATION-QUICKSTART.md must document sealed-bundle libexec/check-application-boundary path"
    );
    let py_doc =
        fs::read_to_string(workspace_root().join("docs/python-driver.md")).expect("read py doc");
    assert!(
        py_doc.contains("release-tested") && py_doc.contains("3.13") && py_doc.contains("3.14"),
        "docs/python-driver.md must clarify cp311-abi3 ABI vs release-tested CPython 3.13/3.14"
    );
}
