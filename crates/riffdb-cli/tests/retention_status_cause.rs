#![forbid(unsafe_code)]
//! Real-process offline `riffdb retention status` refusal causes.
//!
//! A refused status must say why: a file another release (or no release)
//! wrote is a format refusal an operator acts on differently from a path that
//! holds no store yet.
// req: AFC-009

use std::process::{Command, Stdio};

fn retention_status(path: &std::path::Path) -> (Option<i32>, serde_json::Value) {
    let output = Command::new(env!("CARGO_BIN_EXE_riffdb"))
        .env_clear()
        .stdin(Stdio::null())
        .args(["--output", "json", "retention", "status", "--database-path"])
        .arg(path)
        .output()
        .unwrap();
    let json = serde_json::from_slice(&output.stdout).unwrap();
    (output.status.code(), json)
}

#[test]
#[ignore = "RED: retention status prints the generic retention_status_failed for every cause; fix needs surface change (generated CLI dispatch in fixtures/compatibility/operation-adapters-v1/riffdb-cli/app.rs.in)"]
fn retention_status_refusal_names_its_typed_cause() {
    let root = tempfile::TempDir::new().unwrap();
    let foreign = root.path().join("foreign.redb");
    std::fs::write(&foreign, b"not a riffdb store\n").unwrap();
    let absent = root.path().join("absent.redb");

    let (foreign_code, foreign_json) = retention_status(&foreign);
    let (absent_code, absent_json) = retention_status(&absent);
    assert_eq!(foreign_code, Some(2));
    assert_eq!(absent_code, Some(2));
    assert_eq!(foreign_json["ok"], false);
    assert_eq!(absent_json["ok"], false);

    // `storage preflight` names this refusal; status refuses for the same
    // reason and must say so.
    let foreign_error = foreign_json["error"].to_string();
    assert!(
        foreign_error.contains("unsupported_format"),
        "a foreign file's status refusal hides its format cause: {foreign_error}"
    );
    assert_ne!(
        foreign_json["error"], absent_json["error"],
        "a foreign file and an absent store are refused indistinguishably"
    );
    // Neither refusal discloses the path it was given.
    for json in [&foreign_json, &absent_json] {
        assert!(!json.to_string().contains(root.path().to_str().unwrap()));
    }
}
