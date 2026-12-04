#![forbid(unsafe_code)]
//! Cross-crate release-format refusal and artifact acceptance.

use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use riffdb_storage_api::{
    AlphaFormatEpoch, DurableFormatIdentity, DurableFormatMarker, DurableFormatReaderVersion,
    DurableFormatWriter, SafeFormatCommand, current_durable_format_fence_marker,
    current_durable_format_manifest, current_durable_format_marker, encode_durable_format_marker,
    encode_durable_format_marker_v1,
};
use riffdb_storage_redb::{
    RedbDurableFormatPreflightError, durable_format_fence_marker_path, durable_format_marker_path,
    preflight_durable_format_path,
};

static NEXT_ROOT: AtomicU64 = AtomicU64::new(1);

fn repository_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("testkit must remain beneath crates/")
        .to_path_buf()
}

fn case_root(label: &str) -> PathBuf {
    let ordinal = NEXT_ROOT.fetch_add(1, Ordering::Relaxed);
    let root = repository_root()
        .join("target/release-format-compatibility")
        .join(format!("{label}-{}-{ordinal}", std::process::id()));
    if root.exists() {
        fs::remove_dir_all(&root).expect("remove exact stale test case root");
    }
    fs::create_dir_all(&root).expect("create exact test case root");
    root
}

fn inventory(root: &Path) -> Vec<(OsString, Vec<u8>)> {
    let mut rows: Vec<_> = fs::read_dir(root)
        .expect("read test inventory")
        .map(|entry| {
            let entry = entry.expect("read inventory entry");
            let name = entry.file_name();
            let bytes = fs::read(entry.path()).expect("read inventory bytes");
            (name, bytes)
        })
        .collect();
    rows.sort_by(|left, right| left.0.cmp(&right.0));
    rows
}

/// Writes this release's fence, so a refusal below is the v2 marker's alone.
fn write_current_fence(database: &Path) {
    fs::write(
        durable_format_fence_marker_path(database),
        encode_durable_format_marker_v1(current_durable_format_fence_marker()),
    )
    .expect("write current fence");
}

/// Every refusal is the one unsupported-format refusal whose only remedy is a
/// new database (ADR-0399 decision 3), naming this binary's own identity.
fn assert_unsupported(error: RedbDurableFormatPreflightError) -> DurableFormatIdentity {
    let RedbDurableFormatPreflightError::Unsupported(refusal) = error else {
        panic!("another release's inventory must be refused as unsupported: {error:?}");
    };
    assert_eq!(
        refusal.binary(),
        current_durable_format_manifest().identity()
    );
    assert_eq!(error.next_command(), SafeFormatCommand::CreateNewDatabase);
    assert!(error.to_string().contains("action=create_new_database"));
    refusal.current()
}

// req: CVT-012
#[test]
fn predecessor_is_refused_for_a_new_database_without_mutation() {
    let root = case_root("predecessor");
    let database = root.join("app.redb");
    // An earlier release's store is a redb container that no marker describes.
    let mut predecessor = b"redb\x1a\x0a\xa9\x0d\x0a".to_vec();
    predecessor.extend_from_slice(b"pre-manifest database bytes");
    fs::write(&database, predecessor).expect("write predecessor fixture");
    let before = inventory(&root);

    let error = preflight_durable_format_path(&database).expect_err("predecessor must refuse");
    let current = assert_unsupported(error);
    assert_eq!(current.epoch(), AlphaFormatEpoch::new(2).unwrap());
    assert_eq!(current.writer(), DurableFormatWriter::new(0));
    assert_eq!(inventory(&root), before, "preflight must be read-only");
}

// req: AFC-005
#[test]
fn future_epoch_refuses_before_mutating_any_inventory_member() {
    let root = case_root("future");
    let database = root.join("app.redb");
    fs::write(&database, b"future database bytes").expect("write future fixture");
    let current = current_durable_format_marker();
    let future_epoch = AlphaFormatEpoch::new(current.identity().epoch().get() + 1).unwrap();
    let future_identity = DurableFormatIdentity::new(future_epoch, DurableFormatWriter::new(1));
    let marker = DurableFormatMarker::new(
        future_epoch,
        current.physical_layout_version(),
        current.min_reader_version(),
        DurableFormatWriter::new(1),
    );
    fs::write(
        durable_format_marker_path(&database),
        encode_durable_format_marker(marker),
    )
    .expect("write future marker");
    write_current_fence(&database);
    let before = inventory(&root);

    let error = preflight_durable_format_path(&database).expect_err("future epoch must refuse");
    assert_eq!(error.current_identity(), Some(future_identity));
    // ADR-0401: a newer identity names the newer release, not a new database.
    let RedbDurableFormatPreflightError::Unsupported(refusal) = error else {
        panic!("a newer release's inventory must be refused as unsupported: {error:?}");
    };
    assert_eq!(refusal.current(), future_identity);
    assert_eq!(
        refusal.binary(),
        current_durable_format_manifest().identity()
    );
    assert_eq!(error.next_command(), SafeFormatCommand::UseNewerRelease);
    let text = error.to_string();
    assert!(text.contains("action=use_newer_release"), "{text}");
    assert!(!text.contains("create"), "{text}");
    assert_eq!(inventory(&root), before, "refusal must be read-only");
}

#[test]
fn corrupt_and_ambiguous_markers_refuse_before_mutation() {
    for (label, marker_bytes) in [
        (
            "corrupt",
            vec![0xa5; riffdb_storage_api::DURABLE_FORMAT_MARKER_BYTES],
        ),
        ("empty", Vec::new()),
    ] {
        let root = case_root(label);
        let database = root.join("app.redb");
        fs::write(&database, b"database must survive refusal").expect("write database fixture");
        fs::write(durable_format_marker_path(&database), marker_bytes)
            .expect("write invalid marker fixture");
        let before = inventory(&root);

        let error =
            preflight_durable_format_path(&database).expect_err("invalid marker must refuse");
        match (label, error) {
            ("empty", RedbDurableFormatPreflightError::AmbiguousInventory)
            | ("corrupt", RedbDurableFormatPreflightError::Marker(_)) => {}
            (_, other) => panic!("unexpected refusal for {label}: {other:?}"),
        }
        assert_eq!(inventory(&root), before, "refusal must not repair or reset");
    }
}

#[test]
fn checked_release_manifest_and_fixture_inventory_are_current() {
    let root = repository_root();
    let output = Command::new(root.join("scripts/check-durable-format-manifest"))
        .current_dir(&root)
        .output()
        .expect("manifest check must launch");
    assert!(
        output.status.success(),
        "manifest check failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
}

// req: AFC-004, EXP-006, EXP-009
#[test]
fn pre_ledger_manifest_refuses_without_reinterpreting_an_active_v3_database() {
    let root = case_root("pre-export-ledger");
    let database = root.join("app.redb");
    fs::write(
        &database,
        b"active V3 bytes must not be opened or rewritten",
    )
    .unwrap();
    // Within the same format epoch, a store requiring a newer reader version or
    // mismatched physical layout must refuse before opening or rewriting bytes.
    let current = current_durable_format_marker();
    let marker = DurableFormatMarker::new(
        current.storage_epoch(),
        current.physical_layout_version() + 1,
        DurableFormatReaderVersion::new(current.min_reader_version().get() + 1).unwrap(),
        current.active_writer_version(),
    );
    fs::write(
        durable_format_marker_path(&database),
        encode_durable_format_marker(marker),
    )
    .unwrap();
    write_current_fence(&database);
    let before = inventory(&root);
    let error = preflight_durable_format_path(&database)
        .expect_err("incompatible layout or reader version must refuse");
    assert_unsupported(error);
    assert_eq!(inventory(&root), before);
}
