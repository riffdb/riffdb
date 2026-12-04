#![forbid(unsafe_code)]
//! Real-process `riffdb storage preflight` refusal causes.
//!
//! A file that is not a RiffDB store is refused for that reason, naming no
//! retained identity, and never as a store an earlier release wrote.
// req: AFC-003, CVT-012

use std::process::{Command, Stdio};

/// The fixed leading bytes of every redb container file.
const REDB_FILE_MAGIC: [u8; 9] = [b'r', b'e', b'd', b'b', 0x1A, 0x0A, 0xA9, 0x0D, 0x0A];

fn storage_preflight(path: &std::path::Path) -> (Option<i32>, serde_json::Value) {
    let output = Command::new(env!("CARGO_BIN_EXE_riffdb"))
        .env_clear()
        .stdin(Stdio::null())
        .args([
            "--output",
            "json",
            "storage",
            "preflight",
            "--database-path",
        ])
        .arg(path)
        .output()
        .unwrap();
    let json = serde_json::from_slice(&output.stdout).unwrap();
    (output.status.code(), json)
}

#[test]
fn a_file_that_is_not_a_store_is_refused_as_not_a_store_without_a_guessed_identity() {
    let root = tempfile::TempDir::new().unwrap();
    let foreign = root.path().join("foreign.redb");
    std::fs::write(&foreign, b"not a riffdb store\n").unwrap();

    let (code, json) = storage_preflight(&foreign);
    assert_eq!(code, Some(2), "{json}");
    assert_eq!(json["ok"], false, "{json}");
    let details = &json["error"];
    let reason = details["reason"].as_str().unwrap();
    assert!(reason.contains("unsupported_format"), "{json}");
    assert!(reason.contains("reason=not_a_store"), "{json}");
    assert!(!reason.contains("retained="), "{json}");
    assert!(
        details["current"].is_null(),
        "no identity is guessed: {json}"
    );
    assert_eq!(std::fs::read(&foreign).unwrap(), b"not a riffdb store\n");
    assert!(!json.to_string().contains(root.path().to_str().unwrap()));
}

#[test]
fn an_unmarked_redb_container_is_still_an_earlier_release_store() {
    let root = tempfile::TempDir::new().unwrap();
    let earlier = root.path().join("earlier.redb");
    let mut bytes = REDB_FILE_MAGIC.to_vec();
    bytes.extend_from_slice(&[0; 503]);
    std::fs::write(&earlier, &bytes).unwrap();

    let (code, json) = storage_preflight(&earlier);
    assert_eq!(code, Some(2), "{json}");
    let details = &json["error"];
    let reason = details["reason"].as_str().unwrap();
    assert!(reason.contains("unsupported_format"), "{json}");
    assert!(!reason.contains("not_a_store"), "{json}");
    assert_eq!(details["current"]["writer"], 0, "{json}");
}
