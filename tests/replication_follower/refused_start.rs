//! A refused daemon start leaves the store exactly as it found it. The previous
//! binary, an operator's tools and a later retry must see the bytes that were
//! there: the `.redb` file, its format marker and every sibling.
// req: AFC-002, AFC-013
use super::{support::*, workload};
use riffdb_storage_api::{
    ChangelogLineageV3, DurableFormatMarker, DurableFormatReaderVersion,
    decode_durable_format_marker, encode_durable_format_marker,
};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

/// A populated primary written through the public API and stopped cleanly.
pub(super) async fn stopped_populated_primary(fixture: &Fixture) -> (ChangelogLineageV3, String) {
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    workload::deploy(&mut client, &admin).await;
    assert!(workload::run(fixture, &mut client, &admin).await > 0);
    drop(client);
    stop(&mut primary);
    (lineage, replication)
}

/// Every file and directory under the fixture root, with exact file bytes.
pub(super) fn snapshot(root: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut entries = BTreeMap::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(&directory).unwrap() {
            let path = entry.unwrap().path();
            let relative = path.strip_prefix(root).unwrap().to_path_buf();
            let metadata = fs::symlink_metadata(&path).unwrap();
            if metadata.is_dir() {
                pending.push(path);
                entries.insert(relative, None);
            } else {
                entries.insert(relative, Some(fs::read(&path).unwrap()));
            }
        }
    }
    entries
}

pub(super) fn assert_unchanged(
    before: &BTreeMap<PathBuf, Option<Vec<u8>>>,
    after: &BTreeMap<PathBuf, Option<Vec<u8>>>,
) {
    let mut changes = Vec::new();
    for (path, bytes) in before {
        match after.get(path) {
            None => changes.push(format!("{} removed", path.display())),
            Some(now) if now != bytes => {
                let (Some(was), Some(now)) = (bytes, now) else {
                    changes.push(format!("{} changed kind", path.display()));
                    continue;
                };
                let first = was.iter().zip(now).position(|(a, b)| a != b);
                changes.push(format!(
                    "{} rewritten: {} -> {} bytes, first difference at {first:?}",
                    path.display(),
                    was.len(),
                    now.len()
                ));
            }
            Some(_) => {}
        }
    }
    for path in after.keys().filter(|path| !before.contains_key(*path)) {
        changes.push(format!("{} created", path.display()));
    }
    assert!(
        changes.is_empty(),
        "a refusal mutated the store: {changes:#?}"
    );
}

pub(super) fn assert_refused(fixture: &Fixture, name: &str, mode: Option<&str>) {
    let mut child = fixture.spawn(name, mode);
    let exit = child.wait_for_exit(STARTUP_TIMEOUT).unwrap();
    assert!(!exit.status.success(), "the daemon must refuse to start");
}

// req: AFC-002, AFC-013
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn later_reader_marker_refusal_leaves_the_store_byte_identical() {
    let fixture = Fixture::new();
    stopped_populated_primary(&fixture).await;
    let marker_path = riffdb_storage_redb::durable_format_marker_path(&fixture.database("primary"));
    let current = decode_durable_format_marker(&fs::read(&marker_path).unwrap()).unwrap();
    // A reader far beyond any this binary implements.
    let later = DurableFormatMarker::new(
        current.storage_epoch(),
        current.physical_layout_version(),
        DurableFormatReaderVersion::new(current.min_reader_version().get() + 1_000_000).unwrap(),
        current.active_writer_version(),
    );
    fs::write(&marker_path, encode_durable_format_marker(later)).unwrap();
    let before = snapshot(fixture.root());
    assert_refused(&fixture, "primary", None);
    assert_unchanged(&before, &snapshot(fixture.root()));
}

// A follower restarted while its source is down refuses to start. Its start-up
// inspects the local store for a committed promotion before it connects; that
// inspection must not rewrite the cleanly closed store.
// req: AFC-002, AFC-013
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn follower_start_refused_for_an_unreachable_source_leaves_the_store_byte_identical() {
    let fixture = Fixture::new();
    let (lineage, replication) = stopped_populated_primary(&fixture).await;
    let mut primary = fixture.start("primary", None);
    fixture.configure_follower(lineage, &replication);
    let mut follower = fixture.start("follower", Some("follower"));
    stop(&mut follower);
    stop(&mut primary);
    let before = snapshot(fixture.root());
    assert_refused(&fixture, "follower", Some("follower"));
    assert_unchanged(&before, &snapshot(fixture.root()));
}

// A crashed store needs engine repair before any engine can read it: redb saves
// its allocator state only on a clean close. A refused start may perform that
// repair and nothing else. The result is exactly the store any engine open
// would produce; markers, siblings and logical content are unchanged. The same
// crashed stores, when not refused, start normally.
// req: AFC-002, AFC-013, REC-001
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crashed_follower_refusal_only_repairs_the_engine_and_crashed_nodes_restart() {
    use std::os::unix::fs::MetadataExt as _;
    let fixture = Fixture::new();
    let (lineage, replication) = stopped_populated_primary(&fixture).await;
    let mut primary = fixture.start("primary", None);
    fixture.configure_follower(lineage, &replication);
    let mut follower = fixture.start("follower", Some("follower"));
    let deadline = std::time::Duration::from_secs(30);
    assert!(!follower.kill(deadline).unwrap().status.success());
    assert!(!primary.kill(deadline).unwrap().status.success());
    let store = fixture.database("follower");
    assert!(
        matches!(
            redb::ReadOnlyDatabase::open(&store),
            Err(redb::DatabaseError::RepairAborted)
        ),
        "a killed follower must leave its store needing engine repair"
    );
    // The oracle: the same crashed bytes after a bare engine repair.
    let oracle = tempfile::tempdir().unwrap();
    let repaired = oracle.path().join("repaired.redb");
    fs::copy(&store, &repaired).unwrap();
    drop(redb::Database::open(&repaired).unwrap());
    let repaired = fs::read(&repaired).unwrap();
    let inode = fs::metadata(&store).unwrap().ino();
    let mut expected = snapshot(fixture.root());
    for (path, bytes) in &mut expected {
        // The store and any hard link to it (a receiver candidate) share bytes.
        if bytes.is_some() && fs::metadata(fixture.root().join(path)).unwrap().ino() == inode {
            *bytes = Some(repaired.clone());
        }
    }

    assert_refused(&fixture, "follower", Some("follower"));
    assert_unchanged(&expected, &snapshot(fixture.root()));

    // Crashed and not refused: both nodes start normally.
    let mut primary = fixture.start("primary", None);
    let mut follower = fixture.start("follower", Some("follower"));
    stop(&mut follower);
    stop(&mut primary);
}

// A primary store configured to follow a source is refused before it can
// attach. The same inspection precedes that refusal.
// req: AFC-002, AFC-013
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn primary_store_started_as_follower_is_refused_without_rewriting_it() {
    let fixture = Fixture::new();
    let (lineage, replication) = stopped_populated_primary(&fixture).await;
    fixture.configure_source_on(
        "primary",
        lineage,
        &replication,
        &fixture.endpoint("follower"),
    );
    let before = snapshot(fixture.root());
    assert_refused(&fixture, "primary", Some("follower"));
    assert_unchanged(&before, &snapshot(fixture.root()));
}
