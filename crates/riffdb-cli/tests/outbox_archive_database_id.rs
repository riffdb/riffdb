#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]
//! Real-process `riffdb outbox archive inspect` database-identity parsing.
//!
//! The expected database identity is exactly 32 hexadecimal digits: a sign or
//! any other non-digit byte is refused, even where an integer parser would
//! accept it as a digit pair.
// req: STO-020

use std::fs;
use std::os::unix::fs::PermissionsExt as _;
use std::process::{Command, Output, Stdio};

fn inspect(directory: &std::path::Path, database_id: &str) -> Output {
    Command::new(env!("CARGO_BIN_EXE_riffdb"))
        .env_clear()
        .stdin(Stdio::null())
        .args([
            "--output",
            "json",
            "outbox",
            "archive",
            "inspect",
            "--directory",
        ])
        .arg(directory)
        .args(["--database-id", database_id])
        .output()
        .unwrap()
}

#[test]
fn archive_inspect_refuses_a_signed_hex_database_id() {
    let root = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    let binding = riffdb_types::DatabaseId::from_unix_milliseconds_and_random(42, [1; 10]).unwrap();
    let mut archive =
        riffdb_outbox::DurableLocalArchive::open(root.path(), binding, std::num::NonZeroU64::MAX)
            .unwrap();
    assert!(archive.validate_next_page().unwrap());
    drop(archive);
    let id = binding
        .as_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    assert!(id.starts_with("00"), "{id}");

    // The canonical identity is accepted.
    assert!(inspect(root.path(), &id).status.success());

    // `+0` is not two hexadecimal digits, though it parses as the byte 0.
    let signed = format!("+0{}", &id[2..]);
    let refused = inspect(root.path(), &signed);
    assert_eq!(refused.status.code(), Some(2));
    let json: serde_json::Value = serde_json::from_slice(&refused.stdout).unwrap();
    assert_eq!(json["ok"], false, "{json}");
    assert_eq!(json["error"]["code"], "invalid_database_id", "{json}");
}
