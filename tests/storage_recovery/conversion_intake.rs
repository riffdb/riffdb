#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]
//! Conversion intake of `riffdbd --convert-storage` (`ADR-0384` decisions 7
//! to 10, WP-969) over stores written by the pinned earlier binaries
//! (`scripts/build-previous-binaries`).
#[allow(dead_code)]
#[path = "../replication_follower/support.rs"]
mod support;

#[allow(dead_code)]
#[path = "previous_binaries.rs"]
mod previous_binaries;

use previous_binaries::{Pinned, bootstrap, commit_workload, served, start};
use riffdb_storage_api::{current_durable_format_marker, encode_durable_format_marker};
use riffdb_storage_redb::{
    durable_format_marker_path, history_stub_census_fixture, hydrate_history_stubs_fixture,
};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use support::Fixture;

const RIFFDBD: &str = env!("CARGO_BIN_EXE_riffdbd");

fn sibling(database: &Path, suffix: &str) -> PathBuf {
    let mut value = database.as_os_str().to_owned();
    value.push(suffix);
    PathBuf::from(value)
}

fn copy_tree(from: &Path, to: &Path) {
    let metadata = fs::symlink_metadata(from).unwrap();
    if metadata.is_dir() {
        fs::create_dir_all(to).unwrap();
        fs::set_permissions(to, metadata.permissions()).unwrap();
        for entry in fs::read_dir(from).unwrap() {
            let entry = entry.unwrap();
            copy_tree(&entry.path(), &to.join(entry.file_name()));
        }
    } else {
        fs::copy(from, to).unwrap();
    }
}

/// Copies every store-owned file of `from`'s `primary` store and its backup
/// root into `to`'s, so `to` serves the copy under its own configuration.
fn copy_store(from: &Fixture, to: &Fixture) {
    let source = from.database("primary");
    let target = to.database("primary");
    let name = source.file_name().unwrap().to_str().unwrap().to_owned();
    for entry in fs::read_dir(from.root()).unwrap() {
        let entry = entry.unwrap();
        let file = entry.file_name().into_string().unwrap();
        if let Some(suffix) = file.strip_prefix(&name) {
            copy_tree(&entry.path(), &sibling(&target, suffix));
        }
    }
    let backups = from.root().join("primary-backups");
    for entry in fs::read_dir(&backups).unwrap() {
        let entry = entry.unwrap();
        copy_tree(
            &entry.path(),
            &to.root().join("primary-backups").join(entry.file_name()),
        );
    }
}

/// Every row of every table, keyed by table name, as raw key and value bytes.
type LogicalContent = BTreeMap<String, Vec<(Vec<u8>, Vec<u8>)>>;

/// Every row of every table of the last durable engine commit.
fn logical_content(database: &Path) -> LogicalContent {
    use redb::{ReadableDatabase as _, ReadableTable as _, TableDefinition, TableHandle as _};
    let database = redb::Builder::new().open_read_only(database).unwrap();
    let read = database.begin_read().unwrap();
    let mut content = BTreeMap::new();
    for handle in read.list_tables().unwrap() {
        let name = handle.name().to_owned();
        let mut rows = Vec::new();
        if let Ok(table) = read.open_table(TableDefinition::<&[u8], &[u8]>::new(&name)) {
            for row in table.iter().unwrap() {
                let (key, value) = row.unwrap();
                rows.push((key.value().to_vec(), value.value().to_vec()));
            }
        } else if let Ok(table) = read.open_table(TableDefinition::<&str, &[u8]>::new(&name)) {
            for row in table.iter().unwrap() {
                let (key, value) = row.unwrap();
                rows.push((key.value().as_bytes().to_vec(), value.value().to_vec()));
            }
        } else {
            let table = read
                .open_table(TableDefinition::<u64, &[u8]>::new(&name))
                .unwrap();
            for row in table.iter().unwrap() {
                let (key, value) = row.unwrap();
                rows.push((key.value().to_be_bytes().to_vec(), value.value().to_vec()));
            }
        }
        content.insert(name, rows);
    }
    content
}

/// Probe only: relabels the v0.2.5 record-registry digest as the current one.
/// Current main admits no v0.2.5 registry digest, so its open and its stub
/// resolution refuse the store before reading a row; the conversion host needs
/// its own admission of that digest (the epoch-1 reader of decision 19(b)).
fn relabel_registry(copied: &Path) -> Vec<u8> {
    use redb::{ReadableTable as _, TableDefinition};
    use riffdb_storage_api::proto_codec::*;
    let database = redb::Database::open(copied).unwrap();
    let write = database.begin_write().unwrap();
    let stored = {
        let mut meta = write
            .open_table(TableDefinition::<&str, &[u8]>::new("meta"))
            .unwrap();
        let stored = meta
            .get("record_registry/v2")
            .unwrap()
            .unwrap()
            .value()
            .to_vec();
        let (registry, _) = decode_record_registry(&stored).unwrap().into_parts();
        let replaced = match registry.validation() {
            RecordRegistryValidation::Completed {
                database_id,
                history_incarnation,
            } => StoredRecordRegistry::completed(
                current_record_registry_digest(),
                database_id,
                history_incarnation,
            )
            .unwrap(),
            other => panic!("{other:?}"),
        };
        let encoded = encode_record_registry_v3(replaced).unwrap();
        meta.insert("record_registry/v2", encoded.as_bytes())
            .unwrap();
        stored
    };
    write.commit().unwrap();
    stored
}

/// Probe only: puts back the registry bytes [`relabel_registry`] replaced.
fn restore_registry(copied: &Path, original: &[u8]) {
    use redb::TableDefinition;
    let database = redb::Database::open(copied).unwrap();
    let write = database.begin_write().unwrap();
    write
        .open_table(TableDefinition::<&str, &[u8]>::new("meta"))
        .unwrap()
        .insert("record_registry/v2", original)
        .unwrap();
    write.commit().unwrap();
}

/// The journal files and locator snapshot step (ii)(c) removes, in order.
fn journal_files(database: &Path) -> Vec<PathBuf> {
    let mut files = [
        ".riffjournal",
        ".riffjournal.checkpoint",
        ".riffjournal.next",
        ".riffjournal.next.prep",
        ".riffjournal.sealing",
        ".riffjournal.recycled",
    ]
    .iter()
    .map(|suffix| sibling(database, suffix))
    .collect::<Vec<_>>();
    let name = database.file_name().unwrap().to_str().unwrap();
    let prefix = format!("{name}.riffjournal.sealed.");
    let mut sealed = fs::read_dir(database.parent().unwrap())
        .unwrap()
        .filter_map(|entry| {
            let file = entry.unwrap().file_name().into_string().unwrap();
            let generation = file.strip_prefix(&prefix)?.parse::<u64>().ok()?;
            Some((generation, database.with_file_name(file)))
        })
        .collect::<Vec<_>>();
    sealed.sort();
    files.extend(sealed.into_iter().map(|(_, path)| path));
    files.push(sibling(database, ".locator.riffsnapshot"));
    files
}

fn present_siblings(database: &Path) -> Vec<String> {
    let name = database.file_name().unwrap().to_str().unwrap();
    let mut files = fs::read_dir(database.parent().unwrap())
        .unwrap()
        .filter_map(|entry| {
            let file = entry.unwrap().file_name().into_string().unwrap();
            file.strip_prefix(name).map(str::to_owned)
        })
        .collect::<Vec<_>>();
    files.sort();
    files
}

/// Premise probes of WP-969 (`ADR-0384` decisions 7 and 10 (ii)): the current
/// storage code reads a store the v0.2.5 binary wrote; v0.2.5 opens and
/// serves that store once hydrated and journal-free; and a copy of the
/// stopped store's files behaves as the original does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn premise_probes_over_a_store_written_by_v025() {
    let original = Fixture::new();
    let binary = Pinned::V025.binary();
    let mut daemon = start(&binary, &original.config("primary"));
    let mut client = original.client("primary").await;
    let operator = bootstrap(&mut client, original.root()).await;
    commit_workload(&mut client, &operator, 0, 40).await;
    let expected = served(&mut client, &operator).await;
    assert_eq!(expected.events.len(), 40);
    drop(client);
    daemon.stop();
    let database = original.database("primary");
    assert_eq!(
        present_siblings(&database),
        [
            "",
            ".locator.riffsnapshot",
            ".riffdb-format-v1",
            ".riffjournal",
            ".riffreplication"
        ]
    );
    // A clean stop leaves the shipped rows as journal-resolved stubs.
    let census = history_stub_census_fixture(&database).unwrap();
    assert!(census.commits.0 > 0 && census.history.0 > 0, "{census:?}");

    // Probe 1: the current binary serves the v0.2.5 bytes identically once
    // its marker names the current format.
    let current = Fixture::new();
    copy_store(&original, &current);
    let copied = current.database("primary");
    fs::remove_file(sibling(&copied, ".riffdb-format-v1")).unwrap();
    fs::write(
        durable_format_marker_path(&copied),
        encode_durable_format_marker(current_durable_format_marker()),
    )
    .unwrap();
    let _ = relabel_registry(&copied);
    let mut daemon = start(Path::new(RIFFDBD), &current.config("primary"));
    let mut client = current.client("primary").await;
    assert_eq!(served(&mut client, &operator).await, expected);
    drop(client);
    daemon.stop();

    // Probe 3 and step (ii): the copy and the original, hydrated by the
    // current code and made journal-free in the fixed order, have the same
    // logical content, and v0.2.5 opens and serves both identically.
    let copy = Fixture::new();
    copy_store(&original, &copy);
    for fixture in [&original, &copy] {
        let database = fixture.database("primary");
        let registry = relabel_registry(&database);
        hydrate_history_stubs_fixture(&database).unwrap();
        restore_registry(&database, &registry);
        let hydrated = history_stub_census_fixture(&database).unwrap();
        assert_eq!(
            (hydrated.commits.0, hydrated.history.0),
            (0, 0),
            "{hydrated:?}"
        );
        for file in journal_files(&database) {
            match fs::remove_file(&file) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => panic!("{error}"),
            }
        }
        fs::File::open(database.parent().unwrap())
            .unwrap()
            .sync_all()
            .unwrap();
        assert_eq!(
            present_siblings(&database),
            ["", ".riffdb-format-v1", ".riffreplication"]
        );
    }
    assert_eq!(
        logical_content(&original.database("primary")),
        logical_content(&copy.database("primary"))
    );
    for fixture in [&original, &copy] {
        let mut daemon = start(&binary, &fixture.config("primary"));
        let mut client = fixture.client("primary").await;
        assert_eq!(served(&mut client, &operator).await, expected);
        drop(client);
        daemon.stop();
    }
}
