#![forbid(unsafe_code)]

//! Public-boundary proofs for ADR-0433 CLI DX upgrades:
//! - `riffdb new` emits pretty-printed `riffdb.application-source/v7` targeting only the selected language
//! - `riffdb capability create` reports closed actionable permission diagnostics without echoing values
//! - `riffdb contract retire-before` reports `contract.retire_before` command identity

use std::fs;
use std::process::Command;

use serde_json::Value;

fn riffdb_bin() -> &'static str {
    env!("CARGO_BIN_EXE_riffdb")
}

#[test]
fn riffdb_new_emits_pretty_v7_single_language_scaffold() {
    let dir = tempfile::TempDir::with_prefix("riffdb-new-v7-").expect("tempdir");

    let fake_wheel = dir
        .path()
        .join("riffdb_application-0.2.5-cp311-abi3-manylinux_2_34_x86_64.whl");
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
