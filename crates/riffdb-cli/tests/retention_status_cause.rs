#![forbid(unsafe_code)]
//! Real-process offline `riffdb retention status` refusal causes.
//!
//! A refused status must say why: a file another release (or no release)
//! wrote is a format refusal an operator acts on differently from a path that
//! holds no store yet.
// req: AFC-009

use std::process::{Command, Stdio};

/// The fixed leading bytes of every redb container file.
const REDB_FILE_MAGIC: [u8; 9] = [b'r', b'e', b'd', b'b', 0x1A, 0x0A, 0xA9, 0x0D, 0x0A];

/// Writes an unmarked redb container: a store an earlier release wrote.
fn write_earlier_store(path: &std::path::Path) {
    let mut bytes = REDB_FILE_MAGIC.to_vec();
    bytes.extend_from_slice(&[0; 503]);
    std::fs::write(path, bytes).unwrap();
}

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
    // A file no release wrote names that cause, never another release.
    let foreign_error = foreign_json["error"].to_string();
    assert!(
        foreign_error.contains("unsupported_format") && foreign_error.contains("not_a_store"),
        "a foreign file's status refusal hides its format cause: {foreign_error}"
    );
    assert!(
        !foreign_error.contains("another release"),
        "a foreign file is called another release's store: {foreign_error}"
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

fn offline(
    arguments: &[&str],
    path: &std::path::Path,
    rest: &[&str],
) -> (Option<i32>, serde_json::Value) {
    let output = Command::new(env!("CARGO_BIN_EXE_riffdb"))
        .env_clear()
        .stdin(Stdio::null())
        .args(["--output", "json"])
        .args(arguments)
        .arg("--database-path")
        .arg(path)
        .args(rest)
        .output()
        .unwrap();
    let json = serde_json::from_slice(&output.stdout).unwrap();
    (output.status.code(), json)
}

/// Every offline retention and compaction refusal keeps its command code and
/// names its typed storage cause, with a decoded format refusal's identities,
/// and never the path it was given.
#[test]
fn offline_maintenance_refusals_name_their_typed_cause() {
    let root = tempfile::TempDir::new().unwrap();
    let foreign = root.path().join("foreign.redb");
    std::fs::write(&foreign, b"not a riffdb store\n").unwrap();
    let earlier = root.path().join("earlier.redb");
    write_earlier_store(&earlier);
    let absent = root.path().join("absent.redb");
    let commands: [(&[&str], &[&str], &str); 7] = [
        (&["retention", "status"], &[], "retention_status_failed"),
        (
            &["retention", "hold", "add"],
            &["--hold-id", "hold", "--sequence", "1", "--reason", "audit"],
            "retention_hold_add_failed",
        ),
        (
            &["retention", "hold", "remove"],
            &["--hold-id", "hold"],
            "retention_hold_remove_failed",
        ),
        (
            &["retention", "projection-detach"],
            &["--projection-id", "1", "--reason", "audit"],
            "retention_projection_detach_failed",
        ),
        (
            &["retention", "projection-reattach"],
            &["--projection-id", "1", "--reason", "audit"],
            "retention_projection_reattach_failed",
        ),
        // Both the prune and its status re-read fail: the prune's own cause
        // is reported.
        (
            &["retention", "prune"],
            &["--target-sequence", "1"],
            "retention_prune_failed",
        ),
        (&["storage", "compact"], &[], "storage_compact_failed"),
    ];
    for (arguments, rest, code) in commands {
        let (foreign_exit, foreign_json) = offline(arguments, &foreign, rest);
        let (earlier_exit, earlier_json) = offline(arguments, &earlier, rest);
        let (absent_exit, absent_json) = offline(arguments, &absent, rest);
        assert_eq!(foreign_exit, Some(2), "{code}: {foreign_json}");
        assert_eq!(earlier_exit, Some(2), "{code}: {earlier_json}");
        assert_eq!(absent_exit, Some(2), "{code}: {absent_json}");
        for json in [&foreign_json, &earlier_json, &absent_json] {
            assert_eq!(json["ok"], false, "{code}: {json}");
            assert_eq!(json["error"]["type"], "local", "{code}: {json}");
            assert_eq!(json["error"]["code"], code, "{code}: {json}");
            assert!(
                !json.to_string().contains(root.path().to_str().unwrap()),
                "{code}: a refusal discloses its path: {json}"
            );
        }
        for json in [&foreign_json, &earlier_json] {
            let error = &json["error"];
            assert_eq!(
                error["storage_error"], "incompatible_format",
                "{code}: {error}"
            );
            assert_eq!(error["remedy"], "create_new_database", "{code}: {error}");
            assert!(
                error["reason"]
                    .as_str()
                    .is_some_and(|reason| reason.contains("unsupported_format")),
                "{code}: {error}"
            );
        }
        // A file no release wrote names that cause and guesses no retained
        // identity (AFC-003).
        let error = &foreign_json["error"];
        assert!(
            error["reason"]
                .as_str()
                .is_some_and(|reason| reason.contains("reason=not_a_store")),
            "{code}: {error}"
        );
        assert!(error["format_refusal"].is_null(), "{code}: {error}");
        // An earlier release's store carries both decoded identities.
        let error = &earlier_json["error"];
        let refusal = &error["format_refusal"];
        assert!(
            refusal["current"]["alpha_epoch"].is_u64(),
            "{code}: {error}"
        );
        assert!(refusal["binary"]["alpha_epoch"].is_u64(), "{code}: {error}");
        assert_eq!(
            refusal["next_command"], "create a new database with this release",
            "{code}: {error}"
        );
        // An absent store is refused for a different, still typed, cause.
        let error = &absent_json["error"];
        assert!(error["storage_error"].is_string(), "{code}: {error}");
        assert_ne!(
            error["storage_error"], "incompatible_format",
            "{code}: {error}"
        );
        assert!(error["format_refusal"].is_null(), "{code}: {error}");
    }
}
