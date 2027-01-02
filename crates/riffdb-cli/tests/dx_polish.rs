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
        assert!(
            app_dir.join("riffdb.toml").is_file(),
            "riffdb new --language {language} must emit riffdb.toml for push/diff/status/migrate"
        );
        let riffdb_toml =
            fs::read_to_string(app_dir.join("riffdb.toml")).expect("read riffdb.toml");
        assert!(
            riffdb_toml.contains(&format!("generators = [\"{expected_key}\"]")),
            "riffdb.toml for {language} must select {expected_key}, got:\n{riffdb_toml}"
        );
        assert_eq!(
            fs::read_to_string(app_dir.join("generated/lineage/v1.riff"))
                .expect("read generated/lineage/v1.riff"),
            fs::read_to_string(app_dir.join("riffdb/contract.riff"))
                .expect("read riffdb/contract.riff"),
            "riffdb new --language {language} must persist generated/lineage/v1.riff matching v1 contract"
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

#[test]
fn standalone_dev_and_init_prevent_empty_tenant_clean_sigint_watch_and_support_go_runner() {
    use std::io::{BufRead as _, BufReader};
    use std::process::Stdio;
    use std::time::{Duration, Instant};

    let dir = tempfile::TempDir::with_prefix("riffdb-standalone-preannounce-").expect("tempdir");

    // 1. riffdb init creates .gitignore ignoring .riffdb/ (and appends idempotently).
    let init_dir = dir.path().join("item-desk");
    fs::create_dir_all(&init_dir).expect("create init_dir");
    fs::write(init_dir.join(".gitignore"), "node_modules/\n").expect("seed gitignore");
    let init_out = Command::new(riffdb_bin())
        .current_dir(&init_dir)
        .args([
            "init",
            "item-desk",
            "--generator",
            "typescript",
            "--starter",
        ])
        .output()
        .expect("riffdb init");
    assert!(
        init_out.status.success(),
        "riffdb init failed: {}",
        String::from_utf8_lossy(&init_out.stderr)
    );
    let gitignore = fs::read_to_string(init_dir.join(".gitignore")).expect("read .gitignore");
    assert!(gitignore.contains("node_modules/"));
    assert!(gitignore.contains(".riffdb/"));
    let init_again = Command::new(riffdb_bin())
        .current_dir(&init_dir)
        .args([
            "init",
            "item-desk",
            "--generator",
            "typescript",
            "--starter",
        ])
        .output()
        .expect("idempotent riffdb init");
    assert!(init_again.status.success());
    let gitignore_again = fs::read_to_string(init_dir.join(".gitignore")).expect("read .gitignore");
    assert_eq!(
        gitignore, gitignore_again,
        ".gitignore update must be idempotent"
    );

    // 2. Fresh TypeScript scaffold README includes `npm ci`.
    let ts_app = dir.path().join("demo-ts");
    let ts_new = Command::new(riffdb_bin())
        .args([
            "new",
            "demo-ts",
            "--language",
            "typescript",
            "--directory",
            ts_app.to_str().expect("utf8"),
        ])
        .output()
        .expect("riffdb new typescript");
    assert!(ts_new.status.success());
    let ts_readme = fs::read_to_string(ts_app.join("README.md")).expect("read ts README");
    assert!(
        ts_readme.contains("npm ci"),
        "TypeScript scaffold README must document `npm ci`: {ts_readme}"
    );

    // Build mock riffdbd + mock riffdb binaries in a scratch bin dir for fast deterministic standalone tests.
    let bin_dir = dir.path().join("mock-bin");
    fs::create_dir_all(&bin_dir).expect("create mock bin");
    let mock_log = dir.path().join("mock-cli.log");
    let mock_riffdbd = bin_dir.join("riffdbd");
    fs::write(
        &mock_riffdbd,
        "#!/usr/bin/env bash\nprintf 'riffdbd-ready-v1\\t127.0.0.1:%s\\n' \"${MOCK_RIFFDBD_PORT:-47449}\"\nif [[ \"${MOCK_RIFFDBD_EXIT_EARLY:-0}\" == \"1\" ]]; then\n  sleep 0.2\n  exit 1\nfi\nexec sleep 60\n",
    )
    .expect("write mock riffdbd");
    fs::set_permissions(&mock_riffdbd, fs::Permissions::from_mode(0o755)).expect("chmod riffdbd");
    let mock_riffdb = bin_dir.join("riffdb");
    fs::write(
        &mock_riffdb,
        format!(
            r#"#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$*" >>"{}"
out=""
for ((i=1; i<=$#; i++)); do
  arg="${{!i}}"
  if [[ "$arg" == "--bearer-output" || "$arg" == "--credential-output" ]]; then
    j=$((i+1))
    out="${{!j}}"
  fi
done
if [[ -n "$out" ]]; then
  printf 'riffdb-test-bearer\n' >"$out"
  chmod 0600 "$out"
fi
printf '{{"ok":true}}\n'
"#,
            mock_log.display()
        ),
    )
    .expect("write mock riffdb");
    fs::set_permissions(&mock_riffdb, fs::Permissions::from_mode(0o755)).expect("chmod riffdb");

    // 3. Standalone `riffdb dev --exec` with global role does NOT export empty RIFFDB_TENANT.
    let env_check = Command::new(riffdb_bin())
        .current_dir(&init_dir)
        .env("RIFFDB_DEV_FORCE_STANDALONE", "1")
        .env("RIFFDB_SERVER_BIN", &mock_riffdbd)
        .env("RIFFDB_CLI_BIN", &mock_riffdb)
        .env("RIFFDB_TENANT", "")
        .args([
            "dev",
            "--exec",
            "if [ -n \"${RIFFDB_TENANT+x}\" ]; then echo LEAKED=$RIFFDB_TENANT; exit 9; fi",
        ])
        .output()
        .expect("standalone dev --exec tenant check");
    assert!(
        env_check.status.success(),
        "global role must unset RIFFDB_TENANT (not export empty string): stdout={} stderr={}",
        String::from_utf8_lossy(&env_check.stdout),
        String::from_utf8_lossy(&env_check.stderr)
    );

    // 4. Standalone `riffdb dev` cleans up .riffdb/dev/ and work_root on SIGINT (Ctrl-C).
    let mut dev_child = Command::new(riffdb_bin())
        .current_dir(&init_dir)
        .env("RIFFDB_DEV_FORCE_STANDALONE", "1")
        .env("RIFFDB_SERVER_BIN", &mock_riffdbd)
        .env("RIFFDB_CLI_BIN", &mock_riffdb)
        .arg("dev")
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn standalone riffdb dev");
    let stdout = dev_child.stdout.take().expect("dev stdout");
    let mut reader = BufReader::new(stdout);
    let mut ready_line = String::new();
    let mut work_root_from_ready = None;
    for _ in 0..10 {
        ready_line.clear();
        if reader.read_line(&mut ready_line).unwrap_or(0) == 0 {
            break;
        }
        if let Some(rest) = ready_line.strip_prefix("riffdb-dev-ready-v1\t") {
            let cred_col = rest.split('\t').nth(1).expect("cred path in ready line");
            work_root_from_ready = Path::new(cred_col).parent().map(Path::to_path_buf);
            break;
        }
    }
    let work_root_path = work_root_from_ready.expect("captured work_root from ready line");
    assert!(init_dir.join(".riffdb/dev/profile.credential").is_file());
    assert!(work_root_path.is_dir());
    let kill_status = Command::new("kill")
        .args(["-INT", &dev_child.id().to_string()])
        .status()
        .expect("send SIGINT");
    assert!(kill_status.success());
    let status = dev_child.wait().expect("wait dev after SIGINT");
    assert!(
        status.success(),
        "dev should exit cleanly on SIGINT: {status:?}"
    );
    assert!(
        !init_dir.join(".riffdb/dev/profile.credential").exists(),
        ".riffdb/dev/profile.credential must be removed on SIGINT"
    );
    assert!(
        !init_dir.join(".riffdb/dev/session.json").exists(),
        ".riffdb/dev/session.json must be removed on SIGINT"
    );
    assert!(
        !work_root_path.exists(),
        "temporary work_root {} must be removed on SIGINT",
        work_root_path.display()
    );

    // 5. Standalone `riffdb dev --watch` regenerates on query edit, skips non-semantic edits,
    //    warns on same-version resets, and performs one reload on `--sync-manifest`.
    let watch_stderr_file = dir.path().join("watch.stderr");
    let watch_stderr = fs::File::create(&watch_stderr_file).expect("create watch stderr file");
    let mut watch_child = Command::new(riffdb_bin())
        .current_dir(&init_dir)
        .env("RIFFDB_DEV_FORCE_STANDALONE", "1")
        .env("RIFFDB_SERVER_BIN", &mock_riffdbd)
        .env("RIFFDB_CLI_BIN", &mock_riffdb)
        .args(["dev", "--watch"])
        .stdout(Stdio::piped())
        .stderr(Stdio::from(watch_stderr))
        .spawn()
        .expect("spawn standalone riffdb dev --watch");
    let mut watch_reader = BufReader::new(watch_child.stdout.take().expect("watch stdout"));
    loop {
        let mut line = String::new();
        assert!(watch_reader.read_line(&mut line).expect("read watch ready") > 0);
        if line.starts_with("riffdb-dev-ready-v1\t") {
            break;
        }
    }
    let initial_ts = fs::read_to_string(init_dir.join("generated/typescript/client.ts"))
        .expect("read initial client.ts");
    let query_file = init_dir.join("riffdb/queries/item_page.riffq");
    let original_query = fs::read_to_string(&query_file).expect("read starter query");
    let edited_query = original_query.replace("            created_at\n", "");
    assert_ne!(edited_query, original_query);
    fs::write(&query_file, &edited_query).expect("edit query");
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut saw_regen = false;
    while Instant::now() < deadline {
        let mut line = String::new();
        if watch_reader.read_line(&mut line).unwrap_or(0) > 0
            && line.trim() == "riffdb-dev-watch-v1\tregenerated"
        {
            saw_regen = true;
            break;
        }
    }
    assert!(
        saw_regen,
        "standalone riffdb dev --watch must regenerate on query edit"
    );
    let watch_stderr_text = fs::read_to_string(&watch_stderr_file).expect("read watch stderr");
    assert!(
        watch_stderr_text.contains("resetting ephemeral database and replaying configured seeds"),
        "same-version watch edit must emit an explicit database reset warning on stderr, got: {watch_stderr_text}"
    );
    let regenerated_ts = fs::read_to_string(init_dir.join("generated/typescript/client.ts"))
        .expect("read client.ts");
    assert_ne!(
        regenerated_ts, initial_ts,
        "watch regeneration must update generated client.ts after query edit"
    );
    assert!(
        regenerated_ts.matches("created_at").count() < initial_ts.matches("created_at").count(),
        "watch regeneration must drop removed projection field from generated client.ts"
    );
    let cli_log = fs::read_to_string(&mock_log).expect("read mock cli log");
    let deploy_count_after_edit = cli_log.matches("query deploy").count();
    assert!(
        deploy_count_after_edit >= 2 && cli_log.contains("--module-version 1"),
        "watch reload at same module version must redeploy exact version 1 matching generated bindings: {cli_log}"
    );
    // Saving the query file with unchanged bytes, adding a blank line, creating an unreferenced
    // scratch `.riffq`, or breaking and restoring the query must NOT trigger a reload or DB reset.
    fs::write(&query_file, &edited_query).expect("touch query with identical bytes");
    std::thread::sleep(Duration::from_millis(450));
    fs::write(&query_file, format!("{edited_query}\n\n")).expect("add blank lines to query");
    std::thread::sleep(Duration::from_millis(450));
    let scratch_query = init_dir.join("riffdb/queries/scratch_unreferenced.riffq");
    fs::write(&scratch_query, "// scratch file\n").expect("write unreferenced scratch query");
    std::thread::sleep(Duration::from_millis(450));
    let _ = fs::remove_file(&scratch_query);
    fs::write(&query_file, "query broken {").expect("break query");
    std::thread::sleep(Duration::from_millis(450));
    fs::write(&query_file, &edited_query).expect("restore query");
    std::thread::sleep(Duration::from_millis(550));
    let cli_log_after_noop = fs::read_to_string(&mock_log).expect("read mock cli log after noop");
    assert_eq!(
        cli_log_after_noop.matches("query deploy").count(),
        deploy_count_after_edit,
        "non-semantic edits (blank lines, scratch files, break-and-restore) must not trigger a watch reload or DB reset"
    );
    let _ = Command::new("kill")
        .args(["-TERM", &watch_child.id().to_string()])
        .status();
    let _ = watch_child.wait();
    assert!(!init_dir.join(".riffdb/dev/profile.credential").exists());

    // 5a-sync. `--watch --sync-manifest` discovering a new query triggers exactly ONE reload.
    let mut sync_child = Command::new(riffdb_bin())
        .current_dir(&init_dir)
        .env("RIFFDB_DEV_FORCE_STANDALONE", "1")
        .env("RIFFDB_SERVER_BIN", &mock_riffdbd)
        .env("RIFFDB_CLI_BIN", &mock_riffdb)
        .args(["dev", "--watch", "--sync-manifest"])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn standalone riffdb dev --watch --sync-manifest");
    let mut sync_reader = BufReader::new(sync_child.stdout.take().expect("sync stdout"));
    loop {
        let mut line = String::new();
        assert!(sync_reader.read_line(&mut line).expect("read sync ready") > 0);
        if line.starts_with("riffdb-dev-ready-v1\t") {
            break;
        }
    }
    let deploys_before_sync = fs::read_to_string(&mock_log)
        .expect("read mock cli log before sync")
        .matches("query deploy")
        .count();
    let second_query = init_dir.join("riffdb/queries/item_page_copy.riffq");
    fs::write(
        &second_query,
        edited_query.replace("query ItemPage(", "query ItemPageCopy("),
    )
    .expect("write second query for --sync-manifest");
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut saw_sync_regen = false;
    while Instant::now() < deadline {
        let mut line = String::new();
        if sync_reader.read_line(&mut line).unwrap_or(0) > 0
            && line.trim() == "riffdb-dev-watch-v1\tregenerated"
        {
            saw_sync_regen = true;
            break;
        }
    }
    assert!(
        saw_sync_regen,
        "--watch --sync-manifest must regenerate once"
    );
    std::thread::sleep(Duration::from_millis(600));
    let deploys_after_sync = fs::read_to_string(&mock_log)
        .expect("read mock cli log after sync")
        .matches("query deploy")
        .count();
    assert_eq!(
        deploys_after_sync,
        deploys_before_sync + 1,
        "--watch --sync-manifest must trigger exactly ONE reload when discovering a new query, not two"
    );
    let _ = Command::new("kill")
        .args(["-TERM", &sync_child.id().to_string()])
        .status();
    let _ = sync_child.wait();

    // 5b. Unexpected riffdbd exit causes standalone `riffdb dev` to exit non-zero.
    let early_exit = Command::new(riffdb_bin())
        .current_dir(&init_dir)
        .env("RIFFDB_DEV_FORCE_STANDALONE", "1")
        .env("RIFFDB_SERVER_BIN", &mock_riffdbd)
        .env("RIFFDB_CLI_BIN", &mock_riffdb)
        .env("MOCK_RIFFDBD_EXIT_EARLY", "1")
        .args(["dev"])
        .output()
        .expect("run dev with dying server");
    assert!(
        !early_exit.status.success(),
        "unexpected riffdbd death must fail non-zero, got: {:?}",
        early_exit.status
    );

    // 5c. Concurrent sessions work in BOTH shutdown orders (older-first AND newer-first).
    for close_newer_first in [false, true] {
        let mut s1 = Command::new(riffdb_bin())
            .current_dir(&init_dir)
            .env("RIFFDB_DEV_FORCE_STANDALONE", "1")
            .env("RIFFDB_SERVER_BIN", &mock_riffdbd)
            .env("RIFFDB_CLI_BIN", &mock_riffdb)
            .env("MOCK_RIFFDBD_PORT", "47451")
            .args(["dev"])
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn session 1");
        let mut s1_reader = BufReader::new(s1.stdout.take().expect("s1 stdout"));
        loop {
            let mut line = String::new();
            assert!(s1_reader.read_line(&mut line).expect("s1 ready") > 0);
            if line.starts_with("riffdb-dev-ready-v1\t") {
                break;
            }
        }
        let mut s2 = Command::new(riffdb_bin())
            .current_dir(&init_dir)
            .env("RIFFDB_DEV_FORCE_STANDALONE", "1")
            .env("RIFFDB_SERVER_BIN", &mock_riffdbd)
            .env("RIFFDB_CLI_BIN", &mock_riffdb)
            .env("MOCK_RIFFDBD_PORT", "47452")
            .args(["dev"])
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn session 2");
        let mut s2_reader = BufReader::new(s2.stdout.take().expect("s2 stdout"));
        loop {
            let mut line = String::new();
            assert!(s2_reader.read_line(&mut line).expect("s2 ready") > 0);
            if line.starts_with("riffdb-dev-ready-v1\t") {
                break;
            }
        }
        let (first_to_stop, second_to_stop, expected_surviving_port) = if close_newer_first {
            (&mut s2, &mut s1, "47451")
        } else {
            (&mut s1, &mut s2, "47452")
        };
        let _ = Command::new("kill")
            .args(["-INT", &first_to_stop.id().to_string()])
            .status();
        let _ = first_to_stop.wait();
        let surviving_session = fs::read_to_string(init_dir.join(".riffdb/dev/session.json"))
            .expect("surviving session must remain discoverable");
        assert!(
            surviving_session.contains(expected_surviving_port),
            "expected surviving session on port {expected_surviving_port} (close_newer_first={close_newer_first}), got: {surviving_session}"
        );
        assert!(init_dir.join(".riffdb/dev/profile.credential").is_file());
        let _ = Command::new("kill")
            .args(["-INT", &second_to_stop.id().to_string()])
            .status();
        let _ = second_to_stop.wait();
        assert!(!init_dir.join(".riffdb/dev/session.json").exists());
        assert!(!init_dir.join(".riffdb/dev/profile.credential").exists());
    }

    // 5d. SIGTERM kills grandchildren even when a grandchild ignores SIGTERM and gets reparented.
    let grandchild_pid_file = dir.path().join("grandchild.pid");
    let mut tree_child = Command::new(riffdb_bin())
        .current_dir(&init_dir)
        .env("RIFFDB_DEV_FORCE_STANDALONE", "1")
        .env("RIFFDB_SERVER_BIN", &mock_riffdbd)
        .env("RIFFDB_CLI_BIN", &mock_riffdb)
        .args([
            "dev",
            "--exec",
            &format!(
                "sh -c '(trap \"\" TERM; echo $$ >\"{}\"; exec sleep 60) & wait'",
                grandchild_pid_file.display()
            ),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn tree dev");
    let deadline = Instant::now() + Duration::from_secs(5);
    while !grandchild_pid_file.is_file() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(25));
    }
    let grandchild_pid = fs::read_to_string(&grandchild_pid_file)
        .expect("grandchild pid")
        .trim()
        .to_owned();
    let _ = Command::new("kill")
        .args(["-TERM", &tree_child.id().to_string()])
        .status();
    let _ = tree_child.wait();
    let still_alive = Command::new("kill")
        .args(["-0", &grandchild_pid])
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success());
    assert!(
        !still_alive,
        "SIGTERM-ignoring grandchild PID {grandchild_pid} must be SIGKILLed when supervisor exits"
    );

    // 5e. Python fallback without `uv` or `riffdb_application` prints actionable install guidance.
    let py_fallback_dir = dir.path().join("py-fallback");
    fs::create_dir_all(&py_fallback_dir).expect("create py fallback dir");
    let py_init = Command::new(riffdb_bin())
        .current_dir(&py_fallback_dir)
        .args(["init", "py-fallback", "--generator", "python", "--starter"])
        .output()
        .expect("init py fallback");
    assert!(py_init.status.success());
    fs::write(
        py_fallback_dir.join("pyproject.toml"),
        "[project]\nname = \"py-fallback\"\nversion = \"0.1.0\"\n",
    )
    .expect("write pyproject.toml");
    let py_bin_dir = dir.path().join("py-no-runtime-bin");
    fs::create_dir_all(&py_bin_dir).expect("create py bin dir");
    let fake_python = py_bin_dir.join("python3");
    fs::write(&fake_python, "#!/usr/bin/env bash\nexit 1\n").expect("write fake python3");
    fs::set_permissions(&fake_python, fs::Permissions::from_mode(0o755)).expect("chmod python3");
    let py_run = Command::new(riffdb_bin())
        .current_dir(&py_fallback_dir)
        .env("RIFFDB_DEV_FORCE_STANDALONE", "1")
        .env("RIFFDB_SERVER_BIN", &mock_riffdbd)
        .env("RIFFDB_CLI_BIN", &mock_riffdb)
        .env("PATH", format!("{}:/usr/bin:/bin", py_bin_dir.display()))
        .args(["dev", "--run"])
        .output()
        .expect("run python fallback");
    assert!(!py_run.status.success());
    let py_stderr = String::from_utf8_lossy(&py_run.stderr);
    assert!(
        py_stderr.contains("pip install riffdb=="),
        "expected actionable pip install guidance, got: {py_stderr}"
    );

    // 6. Standalone `--go-runner-package` rejects invalid flags/paths before spawning server.
    let go_app = dir.path().join("demo-go");
    let go_new = Command::new(riffdb_bin())
        .args([
            "new",
            "demo-go",
            "--language",
            "go",
            "--directory",
            go_app.to_str().expect("utf8"),
        ])
        .output()
        .expect("riffdb new go");
    assert!(go_new.status.success());
    let no_run = Command::new(riffdb_bin())
        .current_dir(&go_app)
        .env("RIFFDB_DEV_FORCE_STANDALONE", "1")
        .env("RIFFDB_SERVER_BIN", &mock_riffdbd)
        .env("RIFFDB_CLI_BIN", &mock_riffdb)
        .args(["dev", "--go-runner-package", "."])
        .output()
        .expect("go-runner-package without --run");
    assert_eq!(no_run.status.code(), Some(2));
    assert!(
        String::from_utf8_lossy(&no_run.stderr).contains("--run"),
        "expected --run requirement error, got: {}",
        String::from_utf8_lossy(&no_run.stderr)
    );

    let traversal = Command::new(riffdb_bin())
        .current_dir(&go_app)
        .env("RIFFDB_DEV_FORCE_STANDALONE", "1")
        .env("RIFFDB_SERVER_BIN", &mock_riffdbd)
        .env("RIFFDB_CLI_BIN", &mock_riffdb)
        .args(["dev", "--run", "--go-runner-package", "../escape"])
        .output()
        .expect("go-runner-package traversal");
    assert_eq!(traversal.status.code(), Some(2));
    assert!(
        String::from_utf8_lossy(&traversal.stderr).contains("cannot traverse"),
        "expected traversal rejection, got: {}",
        String::from_utf8_lossy(&traversal.stderr)
    );
}

#[test]
fn sorted_query_schema_evolution_and_reactive_diagnostics_work_end_to_end() {
    let dir = tempfile::tempdir().expect("tempdir");
    let app_dir = dir.path().join("order-evo");
    fs::create_dir_all(app_dir.join("riffdb/queries")).expect("create app dirs");

    let write_version = |root: &Path, version: u64, order: &str| {
        let optional_field = if version >= 2 {
            "    field due: optional<timestamp>\n"
        } else {
            ""
        };
        fs::write(
            root.join("riffdb/contract.riff"),
            format!(
                r#"contract Taskboard version {version} {{
  entity Todo {{
    key (workspace_id: uuid, todo_id: uuid)
    field priority: u64
{optional_field}    index by_priority (workspace_id, priority, todo_id)
  }}
  aggregate Tasks {{
    root Todo
    partition_by workspace_id
    conflict_key (workspace_id, todo_id)
  }}
  command AddTodo {{
    input request_id: string<128>
    input workspace_id: uuid
    input todo_id: uuid
    input priority: u64
    idempotency_key request_id
    create Todo(workspace_id, todo_id) as task else Exists {{}}
    set task.priority = priority
    return Created {{}}
  }}
}}
"#
            ),
        )
        .expect("write contract");
        fs::write(
            root.join("riffdb/queries/page.riffq"),
            format!(
                r#"query Page(
    $workspace_id: Todo.workspace_id,
    $minimum: Todo.priority?,
    $limit: Limit<50> = 20,
    $offset: u64 = 0
) {{
  many tasks from Todo where workspace_id == $workspace_id && when $minimum {{ priority >= $minimum }}
    order by {order}
    take $limit offset $offset
  aggregate total from tasks {{ exact_count() as value }}
  return Found {{ tasks: tasks {{ todo_id priority }} total: total {{ value }} }}
  outcomes Found
}}
"#
            ),
        )
        .expect("write query");
        fs::write(
            root.join("riffdb.application.json"),
            serde_json::to_string_pretty(&serde_json::json!({
                "schema": "riffdb.application-source/v7",
                "application": "taskboard",
                "contract": {
                    "lineage": "Taskboard",
                    "version": version,
                    "source": "riffdb/contract.riff"
                },
                "query_modules": [{
                    "name": "taskboard",
                    "version": version,
                    "queries": [{
                        "name": "Page",
                        "source": "riffdb/queries/page.riffq"
                    }]
                }],
                "reactive_modules": [],
                "roles": [{
                    "name": "TaskboardApplication",
                    "environment": "development",
                    "tenant_scope": "global",
                    "commands": ["AddTodo"],
                    "queries": ["Page"],
                    "event_streams": [],
                    "watch_queries": [],
                    "agent_subscriptions": [],
                    "row_policies": []
                }],
                "generation": {
                    "python": "src/taskboard/generated.py"
                },
                "migrations": [],
                "seed_inputs": []
            }))
            .expect("serialize manifest"),
        )
        .expect("write manifest");
    };

    let server = spawn_loopback_server(dir.path());
    let run_with_server = |cwd: &Path, args: &[&str]| {
        Command::new(riffdb_bin())
            .current_dir(cwd)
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
            ])
            .args(args)
            .output()
            .expect("run riffdb against loopback server")
    };

    let deploy_dir = dir.path().join("deploy");
    fs::create_dir_all(&deploy_dir).expect("create deploy dir");
    fs::set_permissions(&deploy_dir, fs::Permissions::from_mode(0o700)).expect("chmod deploy dir");

    // 1. Lock and deploy v1 with sorted exact-predicate query.
    write_version(&app_dir, 1, "priority desc, todo_id asc");
    let lock_v1 = run_with_server(&app_dir, &["application", "lock", "--write"]);
    assert!(
        lock_v1.status.success(),
        "v1 lock failed: {}",
        String::from_utf8_lossy(&lock_v1.stderr)
    );
    let deploy_v1 = run_with_server(
        &app_dir,
        &[
            "application",
            "deploy",
            "riffdb.application.json",
            "--deployment-dir",
            deploy_dir.to_str().expect("utf8"),
        ],
    );
    assert!(
        deploy_v1.status.success(),
        "v1 application deploy failed: {}",
        String::from_utf8_lossy(&deploy_v1.stderr)
    );

    // 2. Evolve to v2 (additive optional field) while keeping unchanged query order.
    write_version(&app_dir, 2, "priority desc, todo_id asc");
    let lock_v2 = run_with_server(&app_dir, &["application", "lock", "--write"]);
    assert!(
        lock_v2.status.success(),
        "v2 lock with preserved v1 lineage must succeed: {}",
        String::from_utf8_lossy(&lock_v2.stderr)
    );
    let check_v2 = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["application", "check"])
        .output()
        .expect("check v2");
    assert!(
        check_v2.status.success(),
        "v2 exact check after lock must succeed using archived v1 lineage: {}",
        String::from_utf8_lossy(&check_v2.stderr)
    );
    let deploy_v2 = run_with_server(
        &app_dir,
        &[
            "application",
            "deploy",
            "riffdb.application.json",
            "--deployment-dir",
            deploy_dir.to_str().expect("utf8"),
        ],
    );
    assert!(
        deploy_v2.status.success(),
        "v2 application deploy with unchanged sorted order must succeed on live server: {}",
        String::from_utf8_lossy(&deploy_v2.stderr)
    );

    // 3. Standalone v2 without lineage: omitted null placement gives ordering help (not text_key),
    //    and adding `nulls last` on `priority` compiles cleanly (keeping `todo_id` present-only).
    let fresh_v2 = dir.path().join("fresh-v2");
    fs::create_dir_all(fresh_v2.join("riffdb/queries")).expect("create fresh v2 dirs");
    write_version(&fresh_v2, 2, "priority desc, todo_id asc");
    let fail_standalone = Command::new(riffdb_bin())
        .current_dir(&fresh_v2)
        .args(["application", "check", "--source-only"])
        .output()
        .expect("check fresh v2 without nulls last");
    assert!(!fail_standalone.status.success());
    let stderr = String::from_utf8_lossy(&fail_standalone.stderr);
    assert!(
        stderr.contains("RDB-QP009")
            && stderr.contains("nulls last")
            && !stderr.contains("text_key"),
        "expected ordering help (not text_key) for RDB-QP009 ordering error, got: {stderr}"
    );
    write_version(&fresh_v2, 2, "priority desc nulls last, todo_id asc");
    let ok_standalone = Command::new(riffdb_bin())
        .current_dir(&fresh_v2)
        .args(["application", "check", "--source-only"])
        .output()
        .expect("check fresh v2 with nulls last");
    assert!(
        ok_standalone.status.success(),
        "fresh v2 with explicit nulls last on non-key order field must succeed: {}",
        String::from_utf8_lossy(&ok_standalone.stderr)
    );

    // 4. Reactive compilation error reports file:line:col and diagnostic code/summary.
    fs::write(
        fresh_v2.join("riffdb/live.riffr"),
        "reactive Live version 1 {\n  watch BadWatch($workspace_id: Todo.workspace_id) query MissingQuery updates reset;\n}\n",
    )
    .expect("write bad reactive");
    let mut manifest: Value = serde_json::from_str(
        &fs::read_to_string(fresh_v2.join("riffdb.application.json")).expect("read manifest"),
    )
    .expect("parse manifest");
    manifest["reactive_modules"] = serde_json::json!([{
        "name": "Live",
        "version": 1,
        "source": "riffdb/live.riffr"
    }]);
    fs::write(
        fresh_v2.join("riffdb.application.json"),
        serde_json::to_string_pretty(&manifest).expect("serialize manifest"),
    )
    .expect("write manifest with reactive");
    let bad_reactive = Command::new(riffdb_bin())
        .current_dir(&fresh_v2)
        .args(["application", "check", "--source-only"])
        .output()
        .expect("check bad reactive");
    assert!(!bad_reactive.status.success());
    let reactive_stderr = String::from_utf8_lossy(&bad_reactive.stderr);
    assert!(
        reactive_stderr.contains("riffdb/live.riffr:") && reactive_stderr.contains("RDB-RC001"),
        "expected file:line:col and RDB-RC001 for bad reactive module, got: {reactive_stderr}"
    );
}

#[test]
fn top_level_check_and_dev_status_inspect_work_end_to_end() {
    let dir = tempfile::tempdir().expect("tempdir");
    let app_dir = dir.path().join("everyday-app");
    fs::create_dir_all(&app_dir).expect("create app dir");

    let init = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args([
            "init",
            "everyday-app",
            "--generator",
            "typescript",
            "--starter",
        ])
        .output()
        .expect("riffdb init");
    assert!(
        init.status.success(),
        "riffdb init failed: {}",
        String::from_utf8_lossy(&init.stderr)
    );

    // 1. `riffdb check --source-only` compiles without writing lock files.
    let check_src = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["check", "--source-only"])
        .output()
        .expect("riffdb check --source-only");
    assert!(
        check_src.status.success(),
        "riffdb check --source-only failed: {}",
        String::from_utf8_lossy(&check_src.stderr)
    );
    assert!(!app_dir.join("riffdb.application.lock.json").exists());

    // 2. `riffdb check` compiles, writes lock, and generates typed bindings in one verb.
    let check_default = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["check"])
        .output()
        .expect("riffdb check");
    assert!(
        check_default.status.success(),
        "riffdb check failed: {}",
        String::from_utf8_lossy(&check_default.stderr)
    );
    assert!(app_dir.join("riffdb.application.lock.json").is_file());
    assert!(app_dir.join("generated/typescript/client.ts").is_file());

    // 3. `riffdb check --locked` verifies exact parity without writing.
    let check_locked = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["check", "--locked"])
        .output()
        .expect("riffdb check --locked");
    assert!(
        check_locked.status.success(),
        "riffdb check --locked failed: {}",
        String::from_utf8_lossy(&check_locked.stderr)
    );

    // 4. `riffdb dev status` without an active session exits non-zero with clear guidance.
    let no_session = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["dev", "status"])
        .output()
        .expect("riffdb dev status without session");
    assert!(!no_session.status.success());
    assert!(
        String::from_utf8_lossy(&no_session.stderr).contains("no active local dev session"),
        "expected friendly guidance, got: {}",
        String::from_utf8_lossy(&no_session.stderr)
    );

    // 5. Against a live TCP listener + `.riffdb/dev/session.json`, both `dev status` and `dev inspect`
    //    succeed in human and JSON modes and report contract/module/surface inventory.
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback probe listener");
    let port = listener.local_addr().expect("probe addr").port();
    let dev_dir = app_dir.join(".riffdb/dev");
    fs::create_dir_all(&dev_dir).expect("create .riffdb/dev");
    write_mode_0600(&dev_dir.join("profile.credential"), b"dummy-dev-token\n");
    write_mode_0600(
        &dev_dir.join("session.json"),
        serde_json::to_string_pretty(&serde_json::json!({
            "schema": "riffdb.dev.session/v1",
            "endpoint": format!("http://127.0.0.1:{port}"),
            "database": "default",
            "contract_lineage": "EverydayApp",
            "contract_version": 1,
            "role": "EverydayAppApplication",
            "tenant": ""
        }))
        .expect("session json")
        .as_bytes(),
    );

    let dev_status = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["dev", "status"])
        .output()
        .expect("riffdb dev status");
    assert!(
        dev_status.status.success(),
        "riffdb dev status failed: stdout={} stderr={}",
        String::from_utf8_lossy(&dev_status.stdout),
        String::from_utf8_lossy(&dev_status.stderr)
    );
    let status_out = String::from_utf8_lossy(&dev_status.stdout);
    assert!(
        status_out.contains("reachable")
            && status_out.contains("EverydayApp v1")
            && status_out.contains("EverydayAppApplication"),
        "unexpected dev status output: {status_out}"
    );

    let dev_inspect = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["--output", "json", "dev", "inspect"])
        .output()
        .expect("riffdb dev inspect --output json");
    assert!(
        dev_inspect.status.success(),
        "riffdb dev inspect failed: {}",
        String::from_utf8_lossy(&dev_inspect.stderr)
    );
    let inspect_json: Value =
        serde_json::from_slice(&dev_inspect.stdout).expect("parse dev inspect json");
    assert_eq!(inspect_json["ok"], Value::Bool(true));
    assert_eq!(inspect_json["mode"], Value::String("inspect".to_owned()));
    assert_eq!(inspect_json["reachable"], Value::Bool(true));
    assert_eq!(
        inspect_json["role"]["commands"],
        serde_json::json!(["CreateItem"])
    );
    assert_eq!(
        inspect_json["role"]["queries"],
        serde_json::json!(["ItemPage"])
    );
    drop(listener);
}

#[test]
fn text_index_contract_upgrades_cleanly_on_live_server_without_removed_identity() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = spawn_loopback_server(dir.path());
    let app_dir = dir.path().join("fts-upgrade");
    fs::create_dir_all(app_dir.join("riffdb")).expect("create riffdb dir");

    let run_server = |args: &[&str]| {
        Command::new(riffdb_bin())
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
            ])
            .args(args)
            .output()
            .expect("run riffdb against loopback server")
    };

    let render_contract = |version: u64, extra_field: &str| {
        format!(
            r#"contract SearchDocs version {version} {{
  entity Doc {{
    key (org_id: uuid, doc_id: uuid)
    field title: string<128>
{extra_field}    text_index search(
      (title weight 1),
      analyzer standard_v1,
      staleness_slo 60,
      replay_age_seconds 86400,
      replay_bytes 1073741824,
      replay_backlog 100000,
      result boolean_v1,
      max_terms 16,
      max_candidates 10000,
      max_results 1000
    )
  }}
  aggregate Docs {{
    root Doc
    partition_by org_id
    conflict_key (org_id, doc_id)
  }}
  command AddDoc {{
    input request_id: string<128>
    input org_id: uuid
    input doc_id: uuid
    input title: string<128>
    idempotency_key request_id
    create Doc(org_id, doc_id) as doc else Exists {{}}
    set doc.title = title
    return Created {{}}
  }}
}}
"#
        )
    };

    // Deploy v1 with text_index.
    fs::write(app_dir.join("riffdb/contract.riff"), render_contract(1, ""))
        .expect("write v1 contract");
    let d1 = run_server(&["contract", "deploy", "riffdb/contract.riff"]);
    assert!(
        d1.status.success(),
        "v1 deploy with text_index failed: {}",
        String::from_utf8_lossy(&d1.stderr)
    );

    // Upgrade to v2 (plain version bump, unchanged text_index).
    fs::write(app_dir.join("riffdb/contract.riff"), render_contract(2, ""))
        .expect("write v2 contract");
    let d2 = run_server(&[
        "contract",
        "deploy",
        "riffdb/contract.riff",
        "--expected-version",
        "1",
    ]);
    assert!(
        d2.status.success(),
        "v2 version bump with text_index must succeed (no RDB-K100): {}",
        String::from_utf8_lossy(&d2.stderr)
    );

    // Upgrade to v3 (additive optional field, unchanged text_index).
    fs::write(
        app_dir.join("riffdb/contract.riff"),
        render_contract(3, "    field summary: optional<string<256>>\n"),
    )
    .expect("write v3 contract");
    let d3 = run_server(&[
        "contract",
        "deploy",
        "riffdb/contract.riff",
        "--expected-version",
        "2",
    ]);
    assert!(
        d3.status.success(),
        "v3 optional field addition with text_index must succeed (no RDB-K100): {}",
        String::from_utf8_lossy(&d3.stderr)
    );

    // Removing the text_index in v4 must still fail closed with RDB-K100.
    fs::write(
        app_dir.join("riffdb/contract.riff"),
        r#"contract SearchDocs version 4 {
  entity Doc {
    key (org_id: uuid, doc_id: uuid)
    field title: string<128>
    field summary: optional<string<256>>
  }
  aggregate Docs {
    root Doc
    partition_by org_id
    conflict_key (org_id, doc_id)
  }
  command AddDoc {
    input request_id: string<128>
    input org_id: uuid
    input doc_id: uuid
    input title: string<128>
    idempotency_key request_id
    create Doc(org_id, doc_id) as doc else Exists {}
    set doc.title = title
    return Created {}
  }
}
"#,
    )
    .expect("write v4 contract without text_index");
    let d4 = run_server(&[
        "contract",
        "deploy",
        "riffdb/contract.riff",
        "--expected-version",
        "3",
    ]);
    assert!(
        !d4.status.success(),
        "removing text_index in v4 must be rejected"
    );
    let d4_stderr = String::from_utf8_lossy(&d4.stderr);
    assert!(
        d4_stderr.contains("RDB-K100") || d4_stderr.contains("incompatible_candidate"),
        "expected RDB-K100 / incompatible_candidate on text_index removal, got: {d4_stderr}"
    );
}

#[test]
fn riffdb_check_supports_v2_evolution_and_structured_json_output() {
    let dir = tempfile::tempdir().expect("tempdir");
    let app_dir = dir.path().join("check-v2-json");
    fs::create_dir_all(&app_dir).expect("create app dir");

    let init = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args([
            "init",
            "check-app",
            "--generator",
            "typescript",
            "--starter",
        ])
        .output()
        .expect("riffdb init");
    assert!(
        init.status.success(),
        "riffdb init failed: {}",
        String::from_utf8_lossy(&init.stderr)
    );

    // 1. `riffdb check --output json` emits structured JSON across all modes.
    for (mode_args, expected_mode) in [
        (&["--output", "json", "check"][..], "check"),
        (&["--output", "json", "check", "--locked"][..], "locked"),
        (
            &["--output", "json", "check", "--source-only"][..],
            "source_only",
        ),
    ] {
        let out = Command::new(riffdb_bin())
            .current_dir(&app_dir)
            .args(mode_args)
            .output()
            .expect("run riffdb check --output json");
        assert!(
            out.status.success(),
            "riffdb {:?} failed: {}",
            mode_args,
            String::from_utf8_lossy(&out.stderr)
        );
        let parsed: Value = serde_json::from_slice(&out.stdout).unwrap_or_else(|err| {
            panic!(
                "expected valid JSON from {:?}, got error {err}: {}",
                mode_args,
                String::from_utf8_lossy(&out.stdout)
            )
        });
        assert_eq!(parsed["ok"], Value::Bool(true));
        assert_eq!(parsed["mode"], Value::String(expected_mode.to_owned()));
        assert!(parsed["queries"].is_array());
    }

    // 2. Evolve contract v1 -> v2 (additive optional field) and verify `riffdb check` succeeds.
    let contract_path = app_dir.join("riffdb/contract.riff");
    let v1 = fs::read_to_string(&contract_path).expect("read v1 contract");
    let v2 = v1.replace("version 1", "version 2").replace(
        "field created_at: timestamp\n",
        "field created_at: timestamp\n    field notes: optional<string<128>>\n",
    );
    fs::write(&contract_path, v2).expect("write v2 contract");

    let manifest_path = app_dir.join("riffdb.application.json");
    let mut manifest: Value =
        serde_json::from_str(&fs::read_to_string(&manifest_path).expect("read manifest"))
            .expect("parse manifest");
    manifest["contract"]["version"] = Value::Number(2u64.into());
    fs::write(
        &manifest_path,
        serde_json::to_string_pretty(&manifest).expect("manifest json"),
    )
    .expect("write v2 manifest");

    let check_v2 = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["--output", "json", "check"])
        .output()
        .expect("riffdb check on v2");
    assert!(
        check_v2.status.success(),
        "v1->v2 `riffdb check` must succeed: {}",
        String::from_utf8_lossy(&check_v2.stderr)
    );
    let v2_json: Value = serde_json::from_slice(&check_v2.stdout).expect("v2 check json");
    assert_eq!(v2_json["ok"], Value::Bool(true));

    // Re-running `riffdb check` on an already-locked v2 project must also succeed.
    let check_v2_again = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["check"])
        .output()
        .expect("repeat riffdb check on v2");
    assert!(
        check_v2_again.status.success(),
        "repeat v2 `riffdb check` must succeed: {}",
        String::from_utf8_lossy(&check_v2_again.stderr)
    );
}

#[test]
fn dev_inspect_distinguishes_deployed_surface_from_pending_local_changes_and_polishes_output() {
    let dir = tempfile::tempdir().expect("tempdir");
    let app_dir = dir.path().join("inspect-polish");
    fs::create_dir_all(app_dir.join("riffdb/queries")).expect("create queries dir");

    fs::write(
        app_dir.join("riffdb/contract.riff"),
        r#"contract NotesApp version 1 {
  entity Note {
    key (org_id: uuid, note_id: uuid)
    field title: string<128>
    index by_org (org_id, note_id)
    text_index search(
      (title weight 1),
      analyzer standard_v1,
      staleness_slo 60,
      replay_age_seconds 86400,
      replay_bytes 1073741824,
      replay_backlog 100000,
      result boolean_v1,
      max_terms 16,
      max_candidates 10000,
      max_results 1000
    )
  }
  aggregate Notes {
    root Note
    partition_by org_id
    conflict_key (org_id, note_id)
  }
  command CreateNote {
    input request_id: string<128>
    input org_id: uuid
    input note_id: uuid
    input title: string<128>
    idempotency_key request_id
    create Note(org_id, note_id) as note else Exists {}
    set note.title = title
    return Created {}
  }
}
"#,
    )
    .expect("write contract");
    fs::write(
        app_dir.join("riffdb/queries/list_notes.riffq"),
        r#"query ListNotes($org_id: Note.org_id, $limit: Limit<50> = 20) {
  many notes from Note
    where org_id == $org_id
    order by note_id asc
    take $limit
  return Found { notes: notes { note_id title } }
  outcomes Found
}
"#,
    )
    .expect("write query");
    let manifest = serde_json::json!({
        "schema": "riffdb.application-source/v7",
        "application": "notes-app",
        "contract": { "lineage": "NotesApp", "version": 1, "source": "riffdb/contract.riff" },
        "generation": { "typescript": "generated/typescript/client.ts" },
        "migrations": [],
        "query_modules": [{
            "name": "notes_app",
            "version": 1,
            "queries": [{ "name": "ListNotes", "source": "riffdb/queries/list_notes.riffq" }]
        }],
        "reactive_modules": [],
        "roles": [{
            "name": "NotesApplication",
            "environment": "development",
            "tenant_scope": "global",
            "commands": ["CreateNote"],
            "queries": ["ListNotes"],
            "watch_queries": [],
            "event_streams": [],
            "agent_subscriptions": [],
            "row_policies": []
        }],
        "seed_inputs": []
    });
    fs::write(
        app_dir.join("riffdb.application.json"),
        serde_json::to_string_pretty(&manifest).expect("manifest"),
    )
    .expect("write manifest");

    let check = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["check"])
        .output()
        .expect("riffdb check");
    assert!(
        check.status.success(),
        "initial check failed: {}",
        String::from_utf8_lossy(&check.stderr)
    );

    // Simulate a live `riffdb dev` session by binding a loopback listener and
    // writing session.json + deployed.json (matching what `riffdb dev` publishes).
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind listener");
    let port = listener.local_addr().expect("addr").port();
    let dev_dir = app_dir.join(".riffdb/dev");
    fs::create_dir_all(&dev_dir).expect("create dev dir");
    write_mode_0600(&dev_dir.join("profile.credential"), b"dummy-token\n");
    write_mode_0600(
        &dev_dir.join("session.json"),
        serde_json::to_string_pretty(&serde_json::json!({
            "schema": "riffdb.dev-session/v1",
            "endpoint": format!("http://127.0.0.1:{port}"),
            "database": "default",
            "credential_file": ".riffdb/dev/profile.credential",
            "contract_lineage": "NotesApp",
            "contract_version": 1,
            "role": "NotesApplication"
        }))
        .expect("session json")
        .as_bytes(),
    );

    // 1. Inspect before any local drift: text_index shows `Note.search` (not `text_index#...`),
    //    and quick_commands include actual parameter names (`--param org_id=` and `"request_id"`).
    let inspect_initial = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["--output", "json", "dev", "inspect"])
        .output()
        .expect("dev inspect initial");
    assert!(
        inspect_initial.status.success(),
        "initial dev inspect failed: {}",
        String::from_utf8_lossy(&inspect_initial.stderr)
    );
    let initial_json: Value =
        serde_json::from_slice(&inspect_initial.stdout).expect("parse initial inspect json");
    assert_eq!(initial_json["ok"], Value::Bool(true));
    assert_eq!(initial_json["active"], Value::Bool(true));
    assert_eq!(initial_json["stale"], Value::Bool(false));
    assert_eq!(
        initial_json["schema"]["text_indexes"],
        serde_json::json!(["Note.search"])
    );
    let quick_cmds = initial_json["quick_commands"]
        .as_array()
        .expect("quick_commands array");
    assert!(
        quick_cmds
            .iter()
            .any(|v| v.as_str().is_some_and(|s| s.contains("--param org_id="))),
        "expected actual query param name in quick_commands, got: {quick_cmds:?}"
    );
    assert!(
        quick_cmds
            .iter()
            .any(|v| v.as_str().is_some_and(|s| s.contains("\"request_id\""))),
        "expected actual command input names in quick_commands, got: {quick_cmds:?}"
    );

    // Snapshot deployed.json exactly as `riffdb dev` writes it at deployment time.
    let deployed_snapshot = serde_json::json!({
        "contract_bundle_hash": initial_json["contract"]["bundle_hash"],
        "query_modules": initial_json["query_modules"],
        "reactive_modules": initial_json["reactive_modules"],
        "commands": initial_json["role"]["commands"],
        "queries": initial_json["role"]["queries"],
        "watch_queries": initial_json["role"]["watch_queries"],
        "event_streams": initial_json["role"]["event_streams"],
        "agent_subscriptions": initial_json["role"]["agent_subscriptions"],
        "entities": initial_json["schema"]["entities"],
        "vector_fields": initial_json["schema"]["vector_fields"],
        "text_indexes": initial_json["schema"]["text_indexes"],
        "quick_commands": initial_json["quick_commands"],
    });
    write_mode_0600(
        &dev_dir.join("deployed.json"),
        serde_json::to_string_pretty(&deployed_snapshot)
            .expect("deployed json")
            .as_bytes(),
    );

    // 2. Add a new local query `FindNote` and run `riffdb check --sync-manifest` while
    //    the simulated dev session is still serving the original module.
    fs::write(
        app_dir.join("riffdb/queries/find_note.riffq"),
        r#"query FindNote($org_id: Note.org_id, $note_id: Note.note_id) {
  one note from Note
    where org_id == $org_id && note_id == $note_id
    else NotFound
  return Found { note: note { note_id title } }
  outcomes Found | NotFound
}
"#,
    )
    .expect("write FindNote");
    let sync = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["check", "--sync-manifest"])
        .output()
        .expect("riffdb check --sync-manifest");
    assert!(
        sync.status.success(),
        "check --sync-manifest failed: {}",
        String::from_utf8_lossy(&sync.stderr)
    );

    // `dev inspect` must STILL show ONLY deployed `ListNotes` under `role.queries`
    // and report `FindNote` under `pending_local_changes.added_queries`!
    let inspect_drifted = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["--output", "json", "dev", "inspect"])
        .output()
        .expect("dev inspect after local edit");
    assert!(inspect_drifted.status.success());
    let drifted_json: Value =
        serde_json::from_slice(&inspect_drifted.stdout).expect("parse drifted json");
    assert_eq!(
        drifted_json["role"]["queries"],
        serde_json::json!(["ListNotes"]),
        "deployed role.queries must not claim undeployed FindNote is live"
    );
    assert_eq!(
        drifted_json["query_modules"][0]["module_hash"],
        initial_json["query_modules"][0]["module_hash"],
        "deployed module_hash must stay pinned to the running server"
    );
    assert_eq!(
        drifted_json["pending_local_changes"]["in_sync"],
        Value::Bool(false)
    );
    assert_eq!(
        drifted_json["pending_local_changes"]["added_queries"],
        serde_json::json!(["FindNote"])
    );

    // 3. Drop the listener to simulate a stale session: JSON must report
    //    `ok: false, active: false, stale: true, reachable: false` and exit non-zero.
    drop(listener);
    let stale_status = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["--output", "json", "dev", "status"])
        .output()
        .expect("dev status stale");
    assert!(
        !stale_status.status.success(),
        "stale dev status must exit non-zero"
    );
    let stale_json: Value = serde_json::from_slice(&stale_status.stdout).expect("parse stale json");
    assert_eq!(stale_json["ok"], Value::Bool(false));
    assert_eq!(stale_json["active"], Value::Bool(false));
    assert_eq!(stale_json["stale"], Value::Bool(true));
    assert_eq!(stale_json["reachable"], Value::Bool(false));
}

#[test]
fn fresh_dev_session_replays_v2_lineage_and_clean_checkout_reproduces_sorted_lock() {
    let dir = tempfile::tempdir().expect("tempdir");
    let author_dir = dir.path().join("author");
    fs::create_dir_all(&author_dir).expect("create author dir");

    let bin_dir = Path::new(riffdb_bin())
        .parent()
        .expect("riffdb bin parent")
        .to_path_buf();
    let path_env = match std::env::var_os("PATH") {
        Some(existing) => {
            let mut joined = std::ffi::OsString::from(&bin_dir);
            joined.push(":");
            joined.push(existing);
            joined
        }
        None => bin_dir.as_os_str().to_os_string(),
    };

    let init = Command::new(riffdb_bin())
        .current_dir(&author_dir)
        .args([
            "init",
            "lineage-board",
            "--generator",
            "python",
            "--starter",
        ])
        .output()
        .expect("riffdb init");
    assert!(
        init.status.success(),
        "init failed: {}",
        String::from_utf8_lossy(&init.stderr)
    );

    let render_contract = |version: u64, extra_field: &str| {
        format!(
            r#"contract LineageBoard version {version} {{
  entity Todo {{
    key (workspace_id: uuid, todo_id: uuid)
    field title: string<120>
    field priority: u64
{extra_field}    index by_priority (workspace_id, priority, todo_id)
    index by_title (workspace_id, title, todo_id) text_key(title, binary_utf8_v1)
  }}
  aggregate Todos {{
    root Todo
    partition_by workspace_id
    conflict_key (workspace_id, todo_id)
  }}
  command CreateTodo {{
    input request_id: string<128>
    input workspace_id: uuid
    input todo_id: uuid
    input title: string<120>
    input priority: u64
    idempotency_key request_id
    create Todo(workspace_id, todo_id) as todo else AlreadyExists {{}}
    set todo.title = title
    set todo.priority = priority
    return Created {{}}
  }}
}}
"#
        )
    };

    let _ = fs::remove_file(author_dir.join("riffdb/queries/item_page.riffq"));
    fs::write(
        author_dir.join("riffdb/contract.riff"),
        render_contract(1, ""),
    )
    .expect("write v1 contract");
    fs::write(
        author_dir.join("riffdb/queries/list_todos.riffq"),
        r#"query ListTodos(
  $workspace_id: Todo.workspace_id,
  $search: Todo.title?,
  $limit: Limit<50> = 20,
  $offset: u64 = 0
) {
  many todos from Todo
    where workspace_id == $workspace_id
      && when $search { title contains $search }
    order by priority desc, todo_id asc
    take $limit offset $offset
  aggregate total from todos { exact_count() as value }
  return Found {
    todos: todos { todo_id title priority }
    total: total { value }
  }
  outcomes Found
}
"#,
    )
    .expect("write sorted query");

    let write_manifest = |dir: &Path, version: u64| {
        let manifest = serde_json::json!({
            "schema": "riffdb.application-source/v7",
            "application": "lineage-board",
            "contract": {
                "lineage": "LineageBoard",
                "version": version,
                "source": "riffdb/contract.riff"
            },
            "generation": { "python": "generated/python/client.py" },
            "migrations": [],
            "query_modules": [{
                "name": "lineage_board",
                "version": 1,
                "queries": [{
                    "name": "ListTodos",
                    "source": "riffdb/queries/list_todos.riffq"
                }]
            }],
            "reactive_modules": [],
            "roles": [{
                "name": "LineageBoardApplication",
                "environment": "development",
                "tenant_scope": "global",
                "commands": ["CreateTodo"],
                "queries": ["ListTodos"],
                "watch_queries": [],
                "event_streams": [],
                "agent_subscriptions": [],
                "row_policies": []
            }],
            "seed_inputs": []
        });
        fs::write(
            dir.join("riffdb.application.json"),
            serde_json::to_string_pretty(&manifest).expect("manifest json"),
        )
        .expect("write manifest");
    };
    write_manifest(&author_dir, 1);

    // 1. Check v1 and upgrade to v2 with an additive optional field.
    let check_v1 = Command::new(riffdb_bin())
        .current_dir(&author_dir)
        .args(["check"])
        .output()
        .expect("check v1");
    assert!(
        check_v1.status.success(),
        "v1 check failed: {}",
        String::from_utf8_lossy(&check_v1.stderr)
    );

    fs::write(
        author_dir.join("riffdb/contract.riff"),
        render_contract(2, "    field due: optional<timestamp>\n"),
    )
    .expect("write v2 contract");
    write_manifest(&author_dir, 2);

    let check_v2 = Command::new(riffdb_bin())
        .current_dir(&author_dir)
        .args(["check"])
        .output()
        .expect("check v2");
    assert!(
        check_v2.status.success(),
        "v2 check failed: {}",
        String::from_utf8_lossy(&check_v2.stderr)
    );
    assert!(
        author_dir
            .join("generated/lineage/v1.riffdb.contract.bundle")
            .is_file(),
        "v1 bundle must be archived under version-controlled generated/lineage/"
    );
    assert!(
        author_dir.join("generated/lineage/v1.riff").is_file(),
        "v1 source must be archived under version-controlled generated/lineage/"
    );
    assert!(
        author_dir.join("generated/lineage/v2.riff").is_file(),
        "v2 source must be archived under version-controlled generated/lineage/"
    );

    let exercise_dev = |workspace: &Path, label: &str| {
        let script = r#"
set -eu
riffdb dev inspect --output json > session.json
riffdb command run CreateTodo --input '{"request_id":"req-1","workspace_id":"018f0f8b-7c6d-7e31-8a4f-000000000001","todo_id":"018f0f8b-7c6d-7e31-8a4f-000000000002","title":"Ship v2","priority":5}' --output json > created.json
riffdb query run-named ListTodos --param workspace_id=018f0f8b-7c6d-7e31-8a4f-000000000001 --output json > read.json
"#;
        let out = Command::new(riffdb_bin())
            .current_dir(workspace)
            .env("PATH", &path_env)
            .env("RIFFDB_FORCE_STANDALONE_DEV", "1")
            .args(["dev", "--exec", script])
            .output()
            .expect("run riffdb dev --exec");
        assert!(
            out.status.success(),
            "{label} `riffdb dev --exec` failed:\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let session: Value =
            serde_json::from_slice(&fs::read(workspace.join("session.json")).expect("session"))
                .expect("session json");
        let read: Value =
            serde_json::from_slice(&fs::read(workspace.join("read.json")).expect("read"))
                .expect("read json");
        assert_eq!(
            read["result"]["identity"]["contract_bundle_hash"], session["contract"]["bundle_hash"],
            "{label}: deployed contract_bundle_hash must match locked session hash"
        );
        assert_eq!(
            read["result"]["identity"]["module_hash"], session["query_modules"][0]["module_hash"],
            "{label}: deployed query module_hash must match locked session hash"
        );
    };

    // 2. Fresh `riffdb dev` on evolved v2 must succeed with exact matching hashes.
    exercise_dev(&author_dir, "author-v2");

    // 3. Simulate a clean teammate / CI checkout copying everything EXCEPT `.riffdb/`.
    let teammate_dir = dir.path().join("teammate");
    fs::create_dir_all(&teammate_dir).expect("create teammate dir");
    fn copy_tree(src: &Path, dst: &Path) {
        fs::create_dir_all(dst).expect("mkdir dst");
        for entry in fs::read_dir(src).expect("read_dir") {
            let entry = entry.expect("entry");
            let name = entry.file_name();
            if name == ".riffdb"
                || name == "session.json"
                || name == "created.json"
                || name == "read.json"
            {
                continue;
            }
            let src_path = entry.path();
            let dst_path = dst.join(&name);
            if src_path.is_dir() {
                copy_tree(&src_path, &dst_path);
            } else {
                fs::copy(&src_path, &dst_path).expect("copy file");
            }
        }
    }
    copy_tree(&author_dir, &teammate_dir);
    assert!(!teammate_dir.join(".riffdb").exists());

    // `riffdb check --locked` must pass immediately on the fresh checkout (no RDB-QP009).
    let locked_teammate = Command::new(riffdb_bin())
        .current_dir(&teammate_dir)
        .args(["check", "--locked"])
        .output()
        .expect("teammate check --locked");
    assert!(
        locked_teammate.status.success(),
        "teammate `riffdb check --locked` failed without .riffdb/: {}",
        String::from_utf8_lossy(&locked_teammate.stderr)
    );

    // Fresh `riffdb dev` on the teammate checkout must also succeed with exact matching hashes.
    exercise_dev(&teammate_dir, "teammate-v2");
}

#[test]
fn dev_replays_v1_clean_checkout_upgrade_v3_migration_and_v4_historical_migration() {
    let dir = tempfile::tempdir().expect("tempdir");
    let dev_a = dir.path().join("dev-a-v1");
    fs::create_dir_all(&dev_a).expect("create dev-a");

    let bin_dir = Path::new(riffdb_bin())
        .parent()
        .expect("riffdb bin parent")
        .to_path_buf();
    let path_env = match std::env::var_os("PATH") {
        Some(existing) => {
            let mut joined = std::ffi::OsString::from(&bin_dir);
            joined.push(":");
            joined.push(existing);
            joined
        }
        None => bin_dir.as_os_str().to_os_string(),
    };

    fn copy_clean_checkout(src: &Path, dst: &Path) {
        fs::create_dir_all(dst).expect("mkdir dst");
        for entry in fs::read_dir(src).expect("read_dir") {
            let entry = entry.expect("entry");
            let name = entry.file_name();
            if name == ".riffdb"
                || name == "session.json"
                || name == "created.json"
                || name == "read.json"
            {
                continue;
            }
            let src_path = entry.path();
            let dst_path = dst.join(&name);
            if src_path.is_dir() {
                copy_clean_checkout(&src_path, &dst_path);
            } else {
                fs::copy(&src_path, &dst_path).expect("copy file");
            }
        }
    }

    let init = Command::new(riffdb_bin())
        .current_dir(&dev_a)
        .args(["init", "mig-board", "--generator", "python", "--starter"])
        .output()
        .expect("riffdb init");
    assert!(
        init.status.success(),
        "init failed: {}",
        String::from_utf8_lossy(&init.stderr)
    );

    let _ = fs::remove_file(dev_a.join("riffdb/queries/item_page.riffq"));
    let contract_v1 = r#"contract MigBoard version 1 {
  entity Todo {
    key (workspace_id: uuid, todo_id: uuid)
    field title: string<120>
    field priority: u64
    index by_priority (workspace_id, priority, todo_id)
    index by_title (workspace_id, title, todo_id) text_key(title, binary_utf8_v1)
  }
  aggregate Todos {
    root Todo
    partition_by workspace_id
    conflict_key (workspace_id, todo_id)
  }
  command CreateTodo {
    input request_id: string<128>
    input workspace_id: uuid
    input todo_id: uuid
    input title: string<120>
    input priority: u64
    idempotency_key request_id
    create Todo(workspace_id, todo_id) as todo else AlreadyExists {}
    set todo.title = title
    set todo.priority = priority
    return Created {}
  }
}
"#;
    let query_src = r#"query ListTodos(
  $workspace_id: Todo.workspace_id,
  $search: Todo.title?,
  $limit: Limit<50> = 20,
  $offset: u64 = 0
) {
  many todos from Todo
    where workspace_id == $workspace_id
      && when $search { title contains $search }
    order by priority desc, todo_id asc
    take $limit offset $offset
  aggregate total from todos { exact_count() as value }
  return Found {
    todos: todos { todo_id title priority }
    total: total { value }
  }
  outcomes Found
}
"#;
    let write_manifest = |root: &Path, version: u64, with_v2_to_v3_mig: bool| {
        let migrations = if with_v2_to_v3_mig {
            serde_json::json!([{
                "parent_bundle": "migrations/v2.riffdb.contract.bundle",
                "source": "migrations/v2-to-v3.riffm"
            }])
        } else {
            serde_json::json!([])
        };
        let manifest = serde_json::json!({
            "schema": "riffdb.application-source/v7",
            "application": "mig-board",
            "contract": {
                "lineage": "MigBoard",
                "version": version,
                "source": "riffdb/contract.riff"
            },
            "generation": { "python": "generated/python/client.py" },
            "migrations": migrations,
            "query_modules": [{
                "name": "mig_board",
                "version": 1,
                "queries": [{
                    "name": "ListTodos",
                    "source": "riffdb/queries/list_todos.riffq"
                }]
            }],
            "reactive_modules": [],
            "roles": [{
                "name": "MigBoardApplication",
                "environment": "development",
                "tenant_scope": "global",
                "commands": ["CreateTodo"],
                "queries": ["ListTodos"],
                "watch_queries": [],
                "event_streams": [],
                "agent_subscriptions": [],
                "row_policies": []
            }],
            "seed_inputs": []
        });
        fs::write(
            root.join("riffdb.application.json"),
            serde_json::to_string_pretty(&manifest).expect("manifest json"),
        )
        .expect("write manifest");
    };

    // 1. Developer A creates and locks v1 (`generated/lineage/v1.riff` is persisted).
    fs::write(dev_a.join("riffdb/contract.riff"), contract_v1).expect("write v1");
    fs::write(dev_a.join("riffdb/queries/list_todos.riffq"), query_src).expect("write query");
    write_manifest(&dev_a, 1, false);
    let check_v1 = Command::new(riffdb_bin())
        .current_dir(&dev_a)
        .args(["check"])
        .output()
        .expect("check v1");
    assert!(
        check_v1.status.success(),
        "v1 check failed: {}",
        String::from_utf8_lossy(&check_v1.stderr)
    );
    assert!(
        dev_a.join("generated/lineage/v1.riff").is_file(),
        "v1 check must persist generated/lineage/v1.riff for clean-checkout upgrades"
    );

    // 2. Developer B checks out v1 cleanly (no `.riffdb/`), upgrades v1 -> v2, checks, and runs `riffdb dev`.
    let dev_b = dir.path().join("dev-b-clean-v1");
    copy_clean_checkout(&dev_a, &dev_b);
    assert!(!dev_b.join(".riffdb").exists());

    let contract_v2 = contract_v1.replace("version 1", "version 2").replace(
        "field priority: u64\n",
        "field priority: u64\n    field due: optional<timestamp>\n",
    );
    fs::write(dev_b.join("riffdb/contract.riff"), &contract_v2).expect("write v2");
    write_manifest(&dev_b, 2, false);

    let check_v2 = Command::new(riffdb_bin())
        .current_dir(&dev_b)
        .args(["check"])
        .output()
        .expect("check v2");
    assert!(
        check_v2.status.success(),
        "clean-v1->v2 check failed: {}",
        String::from_utf8_lossy(&check_v2.stderr)
    );
    let locked_v2 = Command::new(riffdb_bin())
        .current_dir(&dev_b)
        .args(["check", "--locked"])
        .output()
        .expect("check --locked v2");
    assert!(
        locked_v2.status.success(),
        "clean-v1->v2 check --locked failed: {}",
        String::from_utf8_lossy(&locked_v2.stderr)
    );

    let exercise_dev = |workspace: &Path, label: &str| {
        let script = r#"
set -eu
riffdb dev inspect --output json > session.json
riffdb command run CreateTodo --input '{"request_id":"req-1","workspace_id":"018f0f8b-7c6d-7e31-8a4f-000000000001","todo_id":"018f0f8b-7c6d-7e31-8a4f-000000000002","title":"Ship migration","priority":5}' --output json > created.json
riffdb query run-named ListTodos --param workspace_id=018f0f8b-7c6d-7e31-8a4f-000000000001 --output json > read.json
"#;
        let out = Command::new(riffdb_bin())
            .current_dir(workspace)
            .env("PATH", &path_env)
            .env("RIFFDB_FORCE_STANDALONE_DEV", "1")
            .args(["dev", "--exec", script])
            .output()
            .expect("run riffdb dev --exec");
        assert!(
            out.status.success(),
            "{label} `riffdb dev --exec` failed:\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let session: Value =
            serde_json::from_slice(&fs::read(workspace.join("session.json")).expect("session"))
                .expect("session json");
        let read: Value =
            serde_json::from_slice(&fs::read(workspace.join("read.json")).expect("read"))
                .expect("read json");
        assert_eq!(
            read["result"]["identity"]["contract_bundle_hash"], session["contract"]["bundle_hash"],
            "{label}: deployed contract_bundle_hash must match locked hash"
        );
        assert_eq!(
            read["result"]["identity"]["module_hash"], session["query_modules"][0]["module_hash"],
            "{label}: deployed module_hash must match locked hash"
        );
    };

    exercise_dev(&dev_b, "clean-v1-to-v2");

    // 3. Upgrade v2 -> v3 with a required bool field, index, and `.riffm` migration.
    fs::create_dir_all(dev_b.join("migrations")).expect("mkdir migrations");
    fs::copy(
        dev_b.join("generated/riffdb.contract.bundle"),
        dev_b.join("migrations/v2.riffdb.contract.bundle"),
    )
    .expect("copy v2 bundle");
    fs::write(
        dev_b.join("migrations/v2-to-v3.riffm"),
        "migration MigBoard from 2 to 3 {\n  transform Todo {\n    set archived = false\n  }\n}\n",
    )
    .expect("write v2-to-v3.riffm");
    let contract_v3 = contract_v2
        .replace("version 2", "version 3")
        .replace(
            "field due: optional<timestamp>\n",
            "field due: optional<timestamp>\n    field archived: bool\n    index by_archived (workspace_id, archived, todo_id)\n",
        )
        .replace(
            "set todo.priority = priority\n",
            "set todo.priority = priority\n    set todo.archived = false\n",
        );
    fs::write(dev_b.join("riffdb/contract.riff"), &contract_v3).expect("write v3");
    write_manifest(&dev_b, 3, true);

    let check_v3 = Command::new(riffdb_bin())
        .current_dir(&dev_b)
        .args(["check"])
        .output()
        .expect("check v3");
    assert!(
        check_v3.status.success(),
        "v3 migration check failed: {}",
        String::from_utf8_lossy(&check_v3.stderr)
    );
    assert!(
        dev_b.join("generated/lineage/v2-to-v3.riffm").is_file(),
        "v3 check must archive historical migration under generated/lineage/"
    );

    // Fresh `riffdb dev` on v3 must replay v1 -> v2 -> v3 (migration!) with matching hashes.
    exercise_dev(&dev_b, "v3-with-migration");

    // 4. Upgrade v3 -> v4 (additive optional field, migrations cleared) and verify fresh `riffdb dev`
    //    on a clean checkout replays historical migration v2->v3 automatically!
    let contract_v4 = contract_v3.replace("version 3", "version 4").replace(
        "field archived: bool\n",
        "field archived: bool\n    field notes: optional<string<256>>\n",
    );
    fs::write(dev_b.join("riffdb/contract.riff"), &contract_v4).expect("write v4");
    write_manifest(&dev_b, 4, false);

    let check_v4 = Command::new(riffdb_bin())
        .current_dir(&dev_b)
        .args(["check"])
        .output()
        .expect("check v4");
    assert!(
        check_v4.status.success(),
        "v4 check failed: {}",
        String::from_utf8_lossy(&check_v4.stderr)
    );

    let dev_c = dir.path().join("dev-c-clean-v4");
    copy_clean_checkout(&dev_b, &dev_c);
    assert!(!dev_c.join(".riffdb").exists());

    let locked_v4 = Command::new(riffdb_bin())
        .current_dir(&dev_c)
        .args(["check", "--locked"])
        .output()
        .expect("dev-c check --locked v4");
    assert!(
        locked_v4.status.success(),
        "clean v4 checkout check --locked failed: {}",
        String::from_utf8_lossy(&locked_v4.stderr)
    );

    exercise_dev(&dev_c, "clean-v4-with-historical-v2-to-v3-migration");
}

#[test]
fn starterless_init_manifest_sync_and_generated_ts_nonstrict_compile() {
    let dir = tempfile::TempDir::with_prefix("riffdb-starterless-sync-").expect("tempdir");
    let app_dir = dir.path().join("todos");
    fs::create_dir_all(&app_dir).expect("mkdir todos");

    // 1. Starter-less init (`roles: []`).
    let init = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["init", "todos", "--generator", "typescript"])
        .output()
        .expect("riffdb init todos");
    assert!(
        init.status.success(),
        "riffdb init failed: stdout={} stderr={}",
        String::from_utf8_lossy(&init.stdout),
        String::from_utf8_lossy(&init.stderr)
    );

    let manifest_path = app_dir.join("riffdb.application.json");

    // 2. Bare `--sync-manifest` on a zero-role manifest MUST fail closed with RDB-AR013
    //    (not RDB-AR012 "declares multiple roles ()") and preserve `roles: []`.
    let zero_sync = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["check", "--sync-manifest"])
        .output()
        .expect("riffdb check --sync-manifest on zero-role manifest");
    assert!(
        !zero_sync.status.success(),
        "zero-role --sync-manifest without --sync-role must fail closed"
    );
    let zero_out = format!(
        "{}\n{}",
        String::from_utf8_lossy(&zero_sync.stdout),
        String::from_utf8_lossy(&zero_sync.stderr)
    );
    assert!(
        zero_out.contains("RDB-AR013"),
        "expected RDB-AR013 for zero declared roles, got:\n{zero_out}"
    );
    assert!(
        !zero_out.contains("multiple roles"),
        "zero-role diagnostic must not claim multiple roles:\n{zero_out}"
    );
    assert!(
        zero_out.contains("--sync-role TodosApplication"),
        "zero-role diagnostic must advise creating initial role with --sync-role:\n{zero_out}"
    );
    let unchanged_manifest: Value =
        serde_json::from_slice(&fs::read(&manifest_path).expect("read manifest"))
            .expect("parse manifest");
    assert_eq!(
        unchanged_manifest["roles"]
            .as_array()
            .expect("roles array")
            .len(),
        0,
        "failed zero-role --sync-manifest must not silently invent a role"
    );

    // 3. Author a contract command and query, confirm bare `--sync-manifest` STILL fails closed,
    //    then explicitly create the initial role via `--sync-manifest --sync-role TodosApplication`.
    let contract_source = r#"contract Todos version 1 {
  entity Todo {
    key (org_id: uuid, todo_id: string<64>)
    field title: string<128>
    field completed: bool
    index by_org (org_id, todo_id) cover (title, completed)
  }

  aggregate Todos {
    root Todo
    partition_by org_id
    conflict_key (org_id, todo_id)
  }

  command CreateTodo {
    input idempotency_key: string<128>
    input org_id: uuid
    input todo_id: string<64>
    input title: string<128>
    idempotency_key idempotency_key
    create Todo(org_id, todo_id) as todo else TodoExists { todo_id: todo_id }
    set todo.title = title
    set todo.completed = false
    return Created { todo_id: todo_id }
  }
}
"#;
    fs::write(app_dir.join("riffdb/contract.riff"), contract_source).expect("write contract");
    fs::create_dir_all(app_dir.join("riffdb/queries")).expect("mkdir queries");
    fs::write(
        app_dir.join("riffdb/queries/list_todos.riffq"),
        r#"query ListTodos($org_id: Todo.org_id) {
  many todos from Todo
    where org_id == $org_id
    order by todo_id asc
    take 20
  return Found {
    todos: todos { todo_id title completed }
  }
  outcomes Found
}
"#,
    )
    .expect("write query");

    let explicit_initial = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args([
            "check",
            "--sync-manifest",
            "--sync-role",
            "TodosApplication",
        ])
        .output()
        .expect("riffdb check --sync-manifest --sync-role TodosApplication");
    assert!(
        explicit_initial.status.success(),
        "explicit initial --sync-role must create role and pass check:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&explicit_initial.stdout),
        String::from_utf8_lossy(&explicit_initial.stderr)
    );
    let synced_manifest: Value =
        serde_json::from_slice(&fs::read(&manifest_path).expect("read synced manifest"))
            .expect("parse synced manifest");
    let roles = synced_manifest["roles"].as_array().expect("roles array");
    assert_eq!(roles.len(), 1);
    assert_eq!(roles[0]["name"], "TodosApplication");
    assert_eq!(roles[0]["commands"], serde_json::json!(["CreateTodo"]));
    assert_eq!(roles[0]["queries"], serde_json::json!(["ListTodos"]));

    // 4. Generated TypeScript bindings MUST compile cleanly under BOTH strict: true and strict: false.
    let generated_ts = app_dir.join("generated/typescript/client.ts");
    assert!(
        generated_ts.is_file(),
        "expected generated TypeScript client at {}",
        generated_ts.display()
    );
    let tsc = workspace_root().join("clients/typescript/runtime/node_modules/.bin/tsc");
    assert!(
        tsc.is_file(),
        "expected checked-in tsc at {}",
        tsc.display()
    );
    for strict_mode in [true, false] {
        let tsconfig_name = if strict_mode {
            "tsconfig.strict.json"
        } else {
            "tsconfig.nonstrict.json"
        };
        fs::write(
            app_dir.join(tsconfig_name),
            serde_json::json!({
                "compilerOptions": {
                    "target": "ES2022",
                    "module": "NodeNext",
                    "moduleResolution": "NodeNext",
                    "strict": strict_mode,
                    "noEmit": true,
                    "skipLibCheck": true
                },
                "include": ["generated/typescript/client.ts"]
            })
            .to_string(),
        )
        .expect("write tsconfig");
        let tsc_out = Command::new(&tsc)
            .current_dir(&app_dir)
            .args(["--project", tsconfig_name])
            .output()
            .expect("run tsc");
        assert!(
            tsc_out.status.success(),
            "generated TypeScript client failed tsc (strict={strict_mode}):\nstdout={}\nstderr={}",
            String::from_utf8_lossy(&tsc_out.stdout),
            String::from_utf8_lossy(&tsc_out.stderr)
        );
    }

    // 5. With one role already declared, an unknown `--sync-role` MUST fail closed with RDB-AR001
    //    (never silently create an extra role), while bare `--sync-manifest` targets the sole role.
    let unknown_role = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["check", "--sync-manifest", "--sync-role", "TypoRole"])
        .output()
        .expect("unknown --sync-role");
    assert!(!unknown_role.status.success());
    let unknown_out = format!(
        "{}\n{}",
        String::from_utf8_lossy(&unknown_role.stdout),
        String::from_utf8_lossy(&unknown_role.stderr)
    );
    assert!(
        unknown_out.contains("RDB-AR001"),
        "expected RDB-AR001 for unknown --sync-role on non-empty roles:\n{unknown_out}"
    );
    let after_unknown: Value =
        serde_json::from_slice(&fs::read(&manifest_path).expect("read manifest"))
            .expect("parse manifest");
    assert_eq!(after_unknown["roles"].as_array().expect("roles").len(), 1);

    // Add a second role -> bare `--sync-manifest` fails closed with RDB-AR012 naming both roles.
    let mut multi_manifest = after_unknown;
    let mut second_role = multi_manifest["roles"][0].clone();
    second_role["name"] = serde_json::json!("TodosAuditor");
    second_role["commands"] = serde_json::json!([]);
    multi_manifest["roles"]
        .as_array_mut()
        .expect("roles")
        .push(second_role);
    fs::write(
        &manifest_path,
        serde_json::to_vec_pretty(&multi_manifest).expect("encode multi manifest"),
    )
    .expect("write multi manifest");
    let multi_sync = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["check", "--sync-manifest"])
        .output()
        .expect("multi-role --sync-manifest");
    assert!(!multi_sync.status.success());
    let multi_out = format!(
        "{}\n{}",
        String::from_utf8_lossy(&multi_sync.stdout),
        String::from_utf8_lossy(&multi_sync.stderr)
    );
    assert!(
        multi_out.contains("RDB-AR012")
            && multi_out.contains("TodosApplication")
            && multi_out.contains("TodosAuditor"),
        "expected RDB-AR012 naming both declared roles:\n{multi_out}"
    );

    // 6. RDB-AS011 for empty `query_modules` MUST include an actionable example of a query module.
    let mut empty_modules = multi_manifest;
    empty_modules["query_modules"] = serde_json::json!([]);
    fs::write(
        &manifest_path,
        serde_json::to_vec_pretty(&empty_modules).expect("encode empty query_modules"),
    )
    .expect("write empty query_modules");
    let missing_mod = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["check"])
        .output()
        .expect("check empty query_modules");
    assert!(!missing_mod.status.success());
    let missing_out = format!(
        "{}\n{}",
        String::from_utf8_lossy(&missing_mod.stdout),
        String::from_utf8_lossy(&missing_mod.stderr)
    );
    assert!(
        missing_out.contains("RDB-AS011")
            && missing_out.contains("at member `query_modules`")
            && missing_out.contains("\"queries\": []")
            && missing_out.contains("\"version\": 1"),
        "RDB-AS011 must include a concrete query_modules example:\n{missing_out}"
    );
}

#[test]
fn missing_index_diagnostic_emits_concrete_contract_index_suggestion() {
    let dir = tempfile::TempDir::with_prefix("riffdb-qp003-suggestion-").expect("tempdir");
    let app_dir = dir.path().join("categories");
    fs::create_dir_all(&app_dir).expect("mkdir categories");

    let init = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["init", "categories", "--generator", "typescript"])
        .output()
        .expect("riffdb init categories");
    assert!(init.status.success());

    fs::write(
        app_dir.join("riffdb/contract.riff"),
        r#"contract Categories version 1 {
  entity Category {
    key (owner_id: uuid, category_id: uuid)
    field name: string<64>
  }

  aggregate Categories {
    root Category
    partition_by owner_id
    conflict_key (owner_id, category_id)
  }
}
"#,
    )
    .expect("write contract");
    fs::create_dir_all(app_dir.join("riffdb/queries")).expect("mkdir queries");
    fs::write(
        app_dir.join("riffdb/queries/list_categories.riffq"),
        r#"query ListCategories($owner_id: Category.owner_id) {
  many categories from Category
    where owner_id == $owner_id
    order by name asc
    take 50
  return Found {
    categories: categories { category_id name }
  }
  outcomes Found
}
"#,
    )
    .expect("write query");

    let mut manifest: Value = serde_json::from_slice(
        &fs::read(app_dir.join("riffdb.application.json")).expect("read manifest"),
    )
    .expect("parse manifest");
    manifest["query_modules"][0]["queries"] = serde_json::json!([
        { "name": "ListCategories", "source": "riffdb/queries/list_categories.riffq" }
    ]);
    fs::write(
        app_dir.join("riffdb.application.json"),
        serde_json::to_vec_pretty(&manifest).expect("encode manifest"),
    )
    .expect("write manifest");

    let check = Command::new(riffdb_bin())
        .current_dir(&app_dir)
        .args(["check", "--source-only"])
        .output()
        .expect("riffdb check --source-only");
    assert!(!check.status.success(), "unindexed query must fail closed");
    let out = format!(
        "{}\n{}",
        String::from_utf8_lossy(&check.stdout),
        String::from_utf8_lossy(&check.stderr)
    );
    assert!(out.contains("RDB-QP003"), "expected RDB-QP003:\n{out}");
    assert!(
        out.contains("index by_owner_name (owner_id, name)"),
        "RDB-QP003 help must include a concrete pasteable index declaration:\n{out}"
    );
}

#[test]
fn pk_ordering_diagnostics_and_redundant_index_lint_guide_authors_precisely() {
    let dir = tempfile::tempdir().expect("tempdir");

    // Part 1: Length-prefixed `string` primary-key suffix ordering must fail closed with
    // RDB-QP003, explain length-prefixed primary-key ordering, and suggest `text_key(..., binary_utf8_v1)`.
    let string_pk_dir = dir.path().join("string_pk");
    fs::create_dir_all(&string_pk_dir).expect("mkdir string_pk");
    let init_a = Command::new(riffdb_bin())
        .current_dir(&string_pk_dir)
        .args(["init", "string-pk", "--generator", "rust"])
        .output()
        .expect("riffdb init string_pk");
    assert!(
        init_a.status.success(),
        "init failed: {}",
        String::from_utf8_lossy(&init_a.stderr)
    );
    fs::write(
        string_pk_dir.join("riffdb/contract.riff"),
        r#"contract StringPkApp version 1 {
  entity Label {
    key (org_id: string<64>, slug: string<64>)
    field title: string<128>
  }

  aggregate LabelRoot {
    root Label
    partition_by org_id
    conflict_key (org_id, slug)
  }

  command CreateLabel {
    input idempotency_key: string<128>
    input org_id: string<64>
    input slug: string<64>
    input title: string<128>
    idempotency_key idempotency_key
    create Label(org_id, slug) as label
      else Exists { slug: slug }
    set label.title = title
    return Created { label: label }
  }
}
"#,
    )
    .expect("write string pk contract");
    fs::create_dir_all(string_pk_dir.join("riffdb/queries")).expect("mkdir queries");
    fs::write(
        string_pk_dir.join("riffdb/queries/list_labels.riffq"),
        r#"query ListLabels($org_id: Label.org_id) {
  many labels from Label
    where org_id == $org_id
    order by slug asc
    take 25
  return Found {
    labels: labels { slug title }
  }
  outcomes Found
}
"#,
    )
    .expect("write list_labels query");
    let mut manifest_a: Value = serde_json::from_slice(
        &fs::read(string_pk_dir.join("riffdb.application.json")).expect("read manifest"),
    )
    .expect("parse manifest");
    manifest_a["contract"]["lineage"] = serde_json::json!("StringPkApp");
    manifest_a["query_modules"][0]["queries"] = serde_json::json!([
        { "name": "ListLabels", "source": "riffdb/queries/list_labels.riffq" }
    ]);
    fs::write(
        string_pk_dir.join("riffdb.application.json"),
        serde_json::to_vec_pretty(&manifest_a).expect("encode manifest"),
    )
    .expect("write manifest");

    let check_a = Command::new(riffdb_bin())
        .current_dir(&string_pk_dir)
        .args(["check", "--source-only"])
        .output()
        .expect("riffdb check --source-only string_pk");
    assert!(
        !check_a.status.success(),
        "string PK ordering without text_key index must fail closed"
    );
    let out_a = format!(
        "{}\n{}",
        String::from_utf8_lossy(&check_a.stdout),
        String::from_utf8_lossy(&check_a.stderr)
    );
    assert!(out_a.contains("RDB-QP003"), "expected RDB-QP003:\n{out_a}");
    assert!(
        out_a.contains("length-prefixed"),
        "expected length-prefixed PK explanation in RDB-QP003:\n{out_a}"
    );
    assert!(
        out_a.contains("text_key(slug, binary_utf8_v1)"),
        "expected concrete text_key(slug, binary_utf8_v1) suggestion in RDB-QP003:\n{out_a}"
    );

    // Part 2: Redundant non-covering fixed-width PK-prefix secondary index triggers a
    // non-blocking warning in `riffdb check` (exit 0), while covering, text_key, and
    // string-suffix indexes do NOT trigger false positives.
    let lint_dir = dir.path().join("pk_lint");
    fs::create_dir_all(&lint_dir).expect("mkdir pk_lint");
    let init_b = Command::new(riffdb_bin())
        .current_dir(&lint_dir)
        .args(["init", "pk-lint", "--generator", "rust"])
        .output()
        .expect("riffdb init pk_lint");
    assert!(
        init_b.status.success(),
        "init failed: {}",
        String::from_utf8_lossy(&init_b.stderr)
    );
    fs::write(
        lint_dir.join("riffdb/contract.riff"),
        r#"contract PkLintApp version 1 {
  entity Event {
    key (org_id: string<64>, seq: u64)
    field payload: string<128>
    index by_redundant_pk (org_id, seq)
    index by_covering_pk (org_id, seq) cover (payload)
  }

  entity Tag {
    key (org_id: string<64>, slug: string<64>)
    field title: string<128>
    index by_slug_text (org_id, slug) text_key(slug, binary_utf8_v1)
  }

  aggregate EventRoot {
    root Event
    partition_by org_id
    conflict_key (org_id, seq)
  }

  aggregate TagRoot {
    root Tag
    partition_by org_id
    conflict_key (org_id, slug)
  }

  command PutEvent {
    input idempotency_key: string<128>
    input org_id: string<64>
    input seq: u64
    input payload: string<128>
    idempotency_key idempotency_key
    create Event(org_id, seq) as rec
      else Exists { seq: seq }
    set rec.payload = payload
    return Created { rec: rec }
  }
}
"#,
    )
    .expect("write lint contract");
    fs::create_dir_all(lint_dir.join("riffdb/queries")).expect("mkdir queries");
    fs::write(
        lint_dir.join("riffdb/queries/list_events.riffq"),
        r#"query ListEvents($org_id: Event.org_id) {
  many events from Event
    where org_id == $org_id
    order by seq asc
    take 25
  return Found {
    events: events { seq payload }
  }
  outcomes Found
}
"#,
    )
    .expect("write list_events query");
    let mut manifest_b: Value = serde_json::from_slice(
        &fs::read(lint_dir.join("riffdb.application.json")).expect("read manifest"),
    )
    .expect("parse manifest");
    manifest_b["contract"]["lineage"] = serde_json::json!("PkLintApp");
    manifest_b["query_modules"][0]["queries"] = serde_json::json!([
        { "name": "ListEvents", "source": "riffdb/queries/list_events.riffq" }
    ]);
    fs::write(
        lint_dir.join("riffdb.application.json"),
        serde_json::to_vec_pretty(&manifest_b).expect("encode manifest"),
    )
    .expect("write manifest");

    let check_b = Command::new(riffdb_bin())
        .current_dir(&lint_dir)
        .args(["check", "--source-only"])
        .output()
        .expect("riffdb check --source-only pk_lint");
    assert!(
        check_b.status.success(),
        "redundant PK-prefix index lint must remain non-blocking (exit 0):\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&check_b.stdout),
        String::from_utf8_lossy(&check_b.stderr)
    );
    let stderr_b = String::from_utf8_lossy(&check_b.stderr);
    assert!(
        stderr_b.contains("by_redundant_pk") && stderr_b.contains("PrimaryKeyRange"),
        "expected non-blocking warning naming by_redundant_pk and PrimaryKeyRange on stderr:\n{stderr_b}"
    );
    assert!(
        !stderr_b.contains("by_covering_pk"),
        "covering index must not trigger redundant PK-prefix warning:\n{stderr_b}"
    );
    assert!(
        !stderr_b.contains("by_slug_text"),
        "text_key string index must not trigger redundant PK-prefix warning:\n{stderr_b}"
    );

    // JSON output must also expose `index_warnings` cleanly with exit 0.
    let check_json = Command::new(riffdb_bin())
        .current_dir(&lint_dir)
        .args(["--output", "json", "check", "--source-only"])
        .output()
        .expect("riffdb --output json check --source-only pk_lint");
    assert!(
        check_json.status.success(),
        "json check must succeed: {}",
        String::from_utf8_lossy(&check_json.stderr)
    );
    let parsed: Value =
        serde_json::from_slice(&check_json.stdout).expect("parse json check output");
    let index_warnings = parsed["index_warnings"]
        .as_array()
        .expect("index_warnings array in json output");
    assert_eq!(index_warnings.len(), 1, "expected 1 warning: {parsed}");
    assert!(
        index_warnings[0]
            .as_str()
            .unwrap_or_default()
            .contains("by_redundant_pk"),
        "expected by_redundant_pk in json index_warnings: {parsed}"
    );
}

#[test]
fn strict_primary_key_prefix_index_is_not_flagged_redundant() {
    let dir = tempfile::tempdir().expect("tempdir");
    let init = Command::new(riffdb_bin())
        .current_dir(dir.path())
        .args(["init", "prefix-idx", "--generator", "rust"])
        .output()
        .expect("riffdb init prefix-idx");
    assert!(
        init.status.success(),
        "init failed: {}",
        String::from_utf8_lossy(&init.stderr)
    );
    fs::write(
        dir.path().join("riffdb/contract.riff"),
        r#"contract PrefixIdxApp version 1 {
  entity LogPart {
    key (org_id: string<64>, seq: u64, part: u64)
    field body: string<128>
    index by_seq (org_id, seq)
  }

  aggregate LogPartRoot {
    root LogPart
    partition_by org_id
    conflict_key (org_id, seq, part)
  }

  command PutLogPart {
    input idempotency_key: string<128>
    input org_id: string<64>
    input seq: u64
    input part: u64
    input body: string<128>
    idempotency_key idempotency_key
    create LogPart(org_id, seq, part) as rec
      else Exists { seq: seq }
    set rec.body = body
    return Created { rec: rec }
  }
}
"#,
    )
    .expect("write contract");
    fs::create_dir_all(dir.path().join("riffdb/queries")).expect("mkdir queries");
    fs::write(
        dir.path().join("riffdb/queries/list_by_seq.riffq"),
        r#"query ListBySeq($org_id: LogPart.org_id) {
  many parts from LogPart
    where org_id == $org_id
    order by seq asc
    take 25
  return Found {
    parts: parts { seq part body }
  }
  outcomes Found
}
"#,
    )
    .expect("write query");
    let mut manifest: Value = serde_json::from_slice(
        &fs::read(dir.path().join("riffdb.application.json")).expect("read manifest"),
    )
    .expect("parse manifest");
    manifest["contract"]["lineage"] = serde_json::json!("PrefixIdxApp");
    manifest["query_modules"][0]["queries"] = serde_json::json!([
        { "name": "ListBySeq", "source": "riffdb/queries/list_by_seq.riffq" }
    ]);
    fs::write(
        dir.path().join("riffdb.application.json"),
        serde_json::to_vec_pretty(&manifest).expect("encode manifest"),
    )
    .expect("write manifest");

    let check = Command::new(riffdb_bin())
        .current_dir(dir.path())
        .args(["--output", "json", "check", "--source-only"])
        .output()
        .expect("riffdb --output json check --source-only");
    assert!(
        check.status.success(),
        "check must succeed with by_seq present: {}",
        String::from_utf8_lossy(&check.stderr)
    );
    let parsed: Value = serde_json::from_slice(&check.stdout).expect("parse check json");
    let warnings = parsed["index_warnings"]
        .as_array()
        .expect("index_warnings array");
    assert!(
        warnings.is_empty(),
        "strict primary-key prefix index by_seq is required for `order by seq asc` and must not be flagged redundant: {warnings:?}"
    );
}

#[cfg(unix)]
#[test]
fn application_deploy_preserves_server_diagnostics_on_invalid_source() {
    let work = tempfile::tempdir().expect("tempdir");
    let server = spawn_loopback_server(work.path());

    let make_app = |name: &str, lineage: &str, entity: &str| {
        let dir = work.path().join(name);
        fs::create_dir_all(&dir).expect("mkdir app");
        let init = Command::new(riffdb_bin())
            .current_dir(&dir)
            .args(["init", name, "--generator", "rust"])
            .output()
            .expect("riffdb init");
        assert!(
            init.status.success(),
            "init {name} failed: {}",
            String::from_utf8_lossy(&init.stderr)
        );
        fs::write(
            dir.join("riffdb/contract.riff"),
            format!(
                r#"contract {lineage} version 1 {{
  entity {entity} {{
    key (org_id: string<64>, item_id: string<64>)
    field title: string<128>
  }}

  aggregate {entity}Root {{
    root {entity}
    partition_by org_id
    conflict_key (org_id, item_id)
  }}

  command Create{entity} {{
    input idempotency_key: string<128>
    input org_id: string<64>
    input item_id: string<64>
    input title: string<128>
    idempotency_key idempotency_key
    create {entity}(org_id, item_id) as rec
      else Exists {{ item_id: item_id }}
    set rec.title = title
    return Created {{ rec: rec }}
  }}
}}
"#
            ),
        )
        .expect("write contract");
        fs::create_dir_all(dir.join("riffdb/queries")).expect("mkdir queries");
        let query_name = format!("Get{entity}");
        let query_file = format!("riffdb/queries/get_{}.riffq", entity.to_lowercase());
        fs::write(
            dir.join(&query_file),
            format!(
                r#"query {query_name}(
  $org_id: {entity}.org_id,
  $item_id: {entity}.item_id
) {{
  one item from {entity}
    where org_id == $org_id && item_id == $item_id
    else NotFound
  return Found {{ item: item {{ item_id title }} }}
  outcomes Found | NotFound
}}
"#
            ),
        )
        .expect("write query");
        let mut manifest: Value = serde_json::from_slice(
            &fs::read(dir.join("riffdb.application.json")).expect("read manifest"),
        )
        .expect("parse manifest");
        manifest["contract"]["lineage"] = serde_json::json!(lineage);
        manifest["query_modules"][0]["queries"] = serde_json::json!([
            { "name": query_name, "source": query_file }
        ]);
        manifest["roles"] = serde_json::json!([{
            "agent_subscriptions": [],
            "commands": [format!("Create{entity}")],
            "environment": "development",
            "event_streams": [],
            "name": format!("{lineage}Role"),
            "queries": [query_name],
            "row_policies": [],
            "tenant_scope": "global",
            "watch_queries": []
        }]);
        fs::write(
            dir.join("riffdb.application.json"),
            serde_json::to_vec_pretty(&manifest).expect("encode manifest"),
        )
        .expect("write manifest");

        let lock = Command::new(riffdb_bin())
            .current_dir(&dir)
            .args(["application", "lock", "--write"])
            .output()
            .expect("riffdb application lock --write");
        assert!(
            lock.status.success(),
            "lock {name} failed: {}",
            String::from_utf8_lossy(&lock.stderr)
        );
        dir
    };

    let alpha_dir = make_app("alpha-app", "AlphaApp", "AlphaItem");
    let beta_dir = make_app("beta-app", "BetaApp", "BetaItem");

    let deploy_alpha = Command::new(riffdb_bin())
        .current_dir(&alpha_dir)
        .args([
            "--endpoint",
            &server.endpoint,
            "--tls-trust-root",
            server.ca_pem.to_str().expect("ca"),
            "--database",
            "default",
            "--credential-file",
            server.operator_cred.to_str().expect("cred"),
            "application",
            "deploy",
        ])
        .output()
        .expect("deploy alpha");
    assert!(
        deploy_alpha.status.success(),
        "deploy alpha failed: stdout={} stderr={}",
        String::from_utf8_lossy(&deploy_alpha.stdout),
        String::from_utf8_lossy(&deploy_alpha.stderr)
    );

    let deploy_beta_json = Command::new(riffdb_bin())
        .current_dir(&beta_dir)
        .args([
            "--output",
            "json",
            "--endpoint",
            &server.endpoint,
            "--tls-trust-root",
            server.ca_pem.to_str().expect("ca"),
            "--database",
            "default",
            "--credential-file",
            server.operator_cred.to_str().expect("cred"),
            "application",
            "deploy",
        ])
        .output()
        .expect("deploy beta json");
    assert!(
        !deploy_beta_json.status.success(),
        "deploying conflicting valid v1 contract into same DB must fail"
    );
    let parsed: Value = serde_json::from_slice(&deploy_beta_json.stdout).unwrap_or_else(|err| {
        panic!(
            "expected JSON output on deploy failure ({err}); stdout={} stderr={}",
            String::from_utf8_lossy(&deploy_beta_json.stdout),
            String::from_utf8_lossy(&deploy_beta_json.stderr)
        )
    });
    assert_eq!(parsed["ok"], Value::Bool(false));
    assert_eq!(
        parsed["error"]["type"],
        Value::String("domain".to_owned()),
        "server rejection must not be classified as type=local: {parsed}"
    );
    assert_eq!(
        parsed["error"]["code"],
        Value::String("locked_contract_invalid".to_owned()),
        "unexpected error code: {parsed}"
    );
    assert_eq!(
        parsed["error"]["details"]["database"],
        Value::String("default".to_owned()),
        "expected target database in details: {parsed}"
    );
    assert_eq!(
        parsed["error"]["details"]["candidate"]["lineage"],
        Value::String("BetaApp".to_owned()),
        "expected candidate identity in details: {parsed}"
    );
    assert_eq!(
        parsed["error"]["details"]["active_contract"]["lineage"],
        Value::String("AlphaApp".to_owned()),
        "expected active contract identity in details: {parsed}"
    );
    let diagnostics = parsed["error"]["details"]["diagnostics"]
        .as_array()
        .unwrap_or_else(|| panic!("expected server diagnostics array in details: {parsed}"));
    assert!(
        diagnostics
            .iter()
            .any(|diag| diag["code"] == Value::String("RDB-C022".to_owned())),
        "expected RDB-C022 in preserved server diagnostics: {parsed}"
    );

    let deploy_beta_human = Command::new(riffdb_bin())
        .current_dir(&beta_dir)
        .args([
            "--endpoint",
            &server.endpoint,
            "--tls-trust-root",
            server.ca_pem.to_str().expect("ca"),
            "--database",
            "default",
            "--credential-file",
            server.operator_cred.to_str().expect("cred"),
            "application",
            "deploy",
        ])
        .output()
        .expect("deploy beta human");
    assert!(!deploy_beta_human.status.success());
    let human_out = format!(
        "{}\n{}",
        String::from_utf8_lossy(&deploy_beta_human.stdout),
        String::from_utf8_lossy(&deploy_beta_human.stderr)
    );
    assert!(
        human_out.contains("RDB-C022"),
        "expected RDB-C022 in human output:\n{human_out}"
    );
    assert!(
        human_out.contains("default")
            && human_out.contains("BetaApp")
            && human_out.contains("AlphaApp"),
        "expected database, candidate, and active contract identities in human output:\n{human_out}"
    );
}

#[test]
fn application_source_invalid_shape_identifies_offending_member_and_help() {
    let dir = tempfile::tempdir().expect("tempdir");
    let init = Command::new(riffdb_bin())
        .current_dir(dir.path())
        .args(["init", "shape-dx", "--generator", "typescript"])
        .output()
        .expect("riffdb init");
    assert!(
        init.status.success(),
        "init failed: {}",
        String::from_utf8_lossy(&init.stderr)
    );
    let manifest_path = dir.path().join("riffdb.application.json");
    let baseline: Value =
        serde_json::from_slice(&fs::read(&manifest_path).expect("read manifest")).expect("json");

    let run_check = |mutated: &Value| -> String {
        fs::write(
            &manifest_path,
            serde_json::to_vec_pretty(mutated).expect("encode"),
        )
        .expect("write mutated manifest");
        let output = Command::new(riffdb_bin())
            .current_dir(dir.path())
            .args(["check", "--source-only"])
            .output()
            .expect("riffdb check --source-only");
        assert!(
            !output.status.success(),
            "mutated manifest should fail check: {mutated}"
        );
        format!(
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
    };

    // 1. Empty generation object: `"generation": {}`
    let mut empty_gen = baseline.clone();
    empty_gen["generation"] = serde_json::json!({});
    let empty_gen_out = run_check(&empty_gen);
    assert!(
        empty_gen_out.contains("RDB-AS003")
            && empty_gen_out.contains("generation")
            && empty_gen_out.contains("at least one SDK target")
            && empty_gen_out.contains("\"typescript\""),
        "empty generation must identify `generation` and show example:\n{empty_gen_out}"
    );

    // 2. Unexpected nested generation target: `"generation": { "java": ... }`
    let mut bad_gen = baseline.clone();
    bad_gen["generation"] = serde_json::json!({ "java": "generated/java/Client.java" });
    let bad_gen_out = run_check(&bad_gen);
    assert!(
        bad_gen_out.contains("RDB-AS003") && bad_gen_out.contains("generation.java"),
        "unexpected generation target must identify `generation.java`:\n{bad_gen_out}"
    );

    // 3. Missing nested member: remove `contract.lineage`
    let mut missing_nested = baseline.clone();
    missing_nested["contract"]
        .as_object_mut()
        .expect("contract obj")
        .remove("lineage");
    let missing_nested_out = run_check(&missing_nested);
    assert!(
        missing_nested_out.contains("RDB-AS003") && missing_nested_out.contains("contract.lineage"),
        "missing nested member must identify `contract.lineage`:\n{missing_nested_out}"
    );

    // 4. Wrongly typed nested member: `contract.version` as string
    let mut wrong_type = baseline.clone();
    wrong_type["contract"]["version"] = serde_json::json!("1");
    let wrong_type_out = run_check(&wrong_type);
    assert!(
        wrong_type_out.contains("RDB-AS003") && wrong_type_out.contains("contract.version"),
        "wrongly typed nested member must identify `contract.version`:\n{wrong_type_out}"
    );

    // 5. Unexpected top-level member
    let mut extra_root = baseline.clone();
    extra_root["unexpected_key"] = serde_json::json!(true);
    let extra_root_out = run_check(&extra_root);
    assert!(
        extra_root_out.contains("RDB-AS003") && extra_root_out.contains("unexpected_key"),
        "unexpected top-level member must identify `unexpected_key`:\n{extra_root_out}"
    );
}

#[test]
fn optional_predicate_query_reports_all_missing_index_suggestions_deduplicated() {
    let dir = tempfile::tempdir().expect("tempdir");
    let init = Command::new(riffdb_bin())
        .current_dir(dir.path())
        .args(["init", "opt-idx", "--generator", "rust"])
        .output()
        .expect("riffdb init");
    assert!(
        init.status.success(),
        "init failed: {}",
        String::from_utf8_lossy(&init.stderr)
    );
    fs::write(
        dir.path().join("riffdb/contract.riff"),
        r#"contract OptIdxApp version 1 {
  entity Todo {
    key (tenant_id: string<64>, todo_id: string<64>)
    field owner_id: string<64>
    field status: string<32>
    field created_at: timestamp
  }

  aggregate TodoRoot {
    root Todo
    partition_by tenant_id
    conflict_key (tenant_id, todo_id)
  }

  command CreateTodo {
    input idempotency_key: string<128>
    input tenant_id: string<64>
    input todo_id: string<64>
    input owner_id: string<64>
    input status: string<32>
    service now: transaction_time
    idempotency_key idempotency_key
    create Todo(tenant_id, todo_id) as rec
      else Exists { todo_id: todo_id }
    set rec.owner_id = owner_id
    set rec.status = status
    set rec.created_at = now
    return Created { rec: rec }
  }
}
"#,
    )
    .expect("write contract");
    fs::create_dir_all(dir.path().join("riffdb/queries")).expect("mkdir queries");
    fs::write(
        dir.path().join("riffdb/queries/list_todos.riffq"),
        r#"query ListTodos(
  $tenant_id: Todo.tenant_id,
  $owner_id: Todo.owner_id,
  $status: Todo.status?
) {
  many todos from Todo
    where tenant_id == $tenant_id
      && owner_id == $owner_id
      && when $status { status == $status }
    order by created_at asc, todo_id asc
    take 25
  return Found {
    todos: todos { todo_id status created_at }
  }
  outcomes Found
}
"#,
    )
    .expect("write query");
    let mut manifest: Value = serde_json::from_slice(
        &fs::read(dir.path().join("riffdb.application.json")).expect("read manifest"),
    )
    .expect("parse manifest");
    manifest["contract"]["lineage"] = serde_json::json!("OptIdxApp");
    manifest["query_modules"][0]["queries"] = serde_json::json!([
        { "name": "ListTodos", "source": "riffdb/queries/list_todos.riffq" }
    ]);
    fs::write(
        dir.path().join("riffdb.application.json"),
        serde_json::to_vec_pretty(&manifest).expect("encode manifest"),
    )
    .expect("write manifest");

    let check = Command::new(riffdb_bin())
        .current_dir(dir.path())
        .args(["check", "--source-only"])
        .output()
        .expect("riffdb check --source-only");
    assert!(
        !check.status.success(),
        "optional-predicate query with no secondary indexes must fail check"
    );
    let output = format!(
        "{}\n{}",
        String::from_utf8_lossy(&check.stdout),
        String::from_utf8_lossy(&check.stderr)
    );
    assert!(
        output.contains("RDB-QP003"),
        "expected RDB-QP003:\n{output}"
    );
    assert!(
        output.contains("(tenant_id, owner_id, created_at, todo_id)"),
        "expected missing index suggestion for absent $status:\n{output}"
    );
    assert!(
        output.contains("(tenant_id, owner_id, status, created_at, todo_id)"),
        "expected missing index suggestion for present $status:\n{output}"
    );
}
