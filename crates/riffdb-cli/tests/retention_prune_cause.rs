#![forbid(unsafe_code)]
//! Real-process offline `riffdb retention prune` refusal causes.
//!
//! A prune is reported as refused by fencing only when the store proves the
//! target exceeds the maximum permissible watermark. Any other failure names
//! its typed storage cause and how far the watermark moved, never a fencing
//! refusal the store does not support.
// req: AFC-009

use std::path::Path;
use std::process::{Command, Stdio};

use riffdb_storage_api::DatabaseInitializationResult;
use riffdb_storage_redb::RedbStore;
use riffdb_types::DatabaseId;

fn initialize(path: &Path) {
    let database_id =
        DatabaseId::from_unix_milliseconds_and_random(2, [0x42; 10]).expect("database ID");
    let mut store = RedbStore::open(path).expect("open database");
    assert_eq!(
        store
            .initialize_database(database_id)
            .expect("initialize database"),
        DatabaseInitializationResult::Installed(database_id)
    );
}

fn prune(path: &Path, target: &str) -> (Option<i32>, serde_json::Value) {
    let output = Command::new(env!("CARGO_BIN_EXE_riffdb"))
        .env_clear()
        .stdin(Stdio::null())
        .args(["--output", "json", "retention", "prune", "--database-path"])
        .arg(path)
        .args(["--target-sequence", target])
        .output()
        .expect("run riffdb");
    let json = serde_json::from_slice(&output.stdout).expect("json output");
    (output.status.code(), json)
}

/// An empty store's durable head fences the watermark at 0, so a prune to 1
/// is a fencing refusal with the binding input.
#[test]
fn a_prune_beyond_the_maximum_is_refused_by_fencing() {
    let root = tempfile::TempDir::new().expect("temporary directory");
    let database = root.path().join("database.redb");
    initialize(&database);

    let (exit, json) = prune(&database, "1");
    assert_eq!(exit, Some(2), "{json}");
    let error = &json["error"];
    assert_eq!(error["type"], "local", "{json}");
    assert_eq!(error["code"], "retention_prune_refused", "{json}");
    assert_eq!(error["fence_binding"], "DurableApplicationHead", "{json}");
    assert_eq!(error["requested_target"], "1", "{json}");
    assert_eq!(error["max_permissible_watermark"], "0", "{json}");
    assert_eq!(error["watermark_sequence"], "0", "{json}");
    assert!(error["storage_error"].is_null(), "{json}");
}

/// A prune that fails for a storage cause while the status still reads is
/// not a fencing refusal: it names the typed cause and reports that no
/// history was pruned. This process holds the store's shared lock, as an
/// offline status read does, so the CLI's status reads while the prune's
/// exclusive write open is refused. A file lock binds root as well, so the
/// failure does not depend on who runs the test.
#[test]
fn a_prune_storage_failure_is_not_reported_as_fencing() {
    let root = tempfile::TempDir::new().expect("temporary directory");
    let database = root.path().join("database.redb");
    initialize(&database);
    let shared_lock = riffdb_storage_redb::RedbOfflineRetention::bind(&database)
        .hold_status_view_for_test()
        .expect("hold the store's shared lock");

    let (exit, json) = prune(&database, "1");
    drop(shared_lock);
    assert_eq!(exit, Some(2), "{json}");
    let error = &json["error"];
    assert_eq!(
        error["code"], "retention_prune_failed",
        "a storage failure is reported as a fencing refusal: {json}"
    );
    assert!(error["storage_error"].is_string(), "{json}");
    assert_ne!(error["storage_error"], "invariant_violation", "{json}");
    assert!(error["reason"].is_string(), "{json}");
    let progress = &error["prune_progress"];
    assert_eq!(progress["requested_target"], "1", "{json}");
    assert_eq!(progress["watermark_before"], "0", "{json}");
    assert_eq!(progress["watermark_after"], "0", "{json}");
    assert_eq!(progress["history_pruned"], false, "{json}");
    assert!(!json.to_string().contains(root.path().to_str().unwrap()));
}

/// A prune that fails after a sub-range committed reports the watermark it
/// moved: the store holds three commands, the failpoint reports the first
/// sub-range's commit as unknown after it commits, and the refusal is a
/// storage failure, never fencing, with `history_pruned: true` and the
/// watermark from 0 to 2. Deterministic: the failpoint, not timing, decides
/// where the prune stops.
#[cfg(feature = "test-fixtures")]
#[test]
fn a_prune_failing_after_a_committed_sub_range_reports_history_pruned() {
    use riffdb_storage_redb::{RedbTestController, RedbTestOperation};
    let root = tempfile::TempDir::new().expect("temporary directory");
    let database = root.path().join("database.redb");
    let database_id =
        DatabaseId::from_unix_milliseconds_and_random(2, [0x43; 10]).expect("database ID");
    let compiled = riffdb_contract_compiler::compile_contract_source(
        "contract CheckpointHistory version 1 { event Ping { id: uuid } }",
    )
    .expect("compile minimal zero-projection contract");
    let bundle = riffdb_storage_api::StoredContractBundleV1::new(
        compiled.lineage().clone(),
        compiled.contract_version(),
        compiled.bundle_hash(),
        compiled.canonical_bytes().to_vec(),
    )
    .expect("stored contract bundle");
    riffdb_storage_redb::prunable_history_store_fixture(&database, database_id, 3, bundle)
        .expect("plant three prunable commands");

    let (exit, json) = riffdb_cli::test_fixtures::retention_prune_with_test_controller(
        &database,
        "2",
        RedbTestController::return_unknown_after_commit(RedbTestOperation::RetentionPruneSubrange),
    );
    let json: serde_json::Value =
        serde_json::from_slice(&json.expect("rendered output")).expect("json output");
    assert_eq!(exit, 2, "{json}");
    let error = &json["error"];
    assert_eq!(
        error["code"], "retention_prune_failed",
        "a failure after a committed sub-range is reported as fencing: {json}"
    );
    assert_eq!(error["storage_error"], "commit_status_unknown", "{json}");
    let progress = &error["prune_progress"];
    assert_eq!(progress["requested_target"], "2", "{json}");
    assert_eq!(progress["watermark_before"], "0", "{json}");
    assert_eq!(progress["watermark_after"], "2", "{json}");
    assert_eq!(progress["history_pruned"], true, "{json}");
    assert!(!json.to_string().contains(root.path().to_str().unwrap()));

    // The committed sub-range is durable: a plain prune to the same target
    // finds nothing left to do.
    let (exit, json) = prune(&database, "2");
    assert_eq!(exit, Some(0), "{json}");
    assert_eq!(json["result"]["watermark_sequence"], "2", "{json}");
}
