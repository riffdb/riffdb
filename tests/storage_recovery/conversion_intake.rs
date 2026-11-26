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

#[allow(dead_code)]
#[path = "conversion_host_cli.rs"]
mod host_cli;

use host_cli::{
    HOST_DEADLINE, LogicalContent, assert_converted, assert_refused, assert_same_bytes, convert,
    convert_paused, logical_content, snapshot, stderr, stdout,
};
use previous_binaries::{Pinned, bootstrap, commit_workload, served, start, start_refused};
use riffdb_storage_api::AuthoritativeStateCatalogV1;
use riffdb_storage_redb::{
    CONVERSION_HYDRATION_MARGIN_PERCENT, conversion_dry_run_required_bytes,
    history_stub_census_fixture,
};
use std::ffi::OsStr;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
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
    for entry in fs::read_dir(from.data_directory("primary")).unwrap() {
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

/// The journal files and locator snapshot step (ii)(c) removes.
fn journal_files(database: &Path) -> Vec<PathBuf> {
    let name = database.file_name().unwrap().to_str().unwrap();
    let prefix = format!("{name}.riffjournal.sealed.");
    let mut files = fs::read_dir(database.parent().unwrap())
        .unwrap()
        .filter_map(|entry| {
            let file = entry.unwrap().file_name().into_string().unwrap();
            file.starts_with(&prefix)
                .then(|| database.with_file_name(file))
        })
        .collect::<Vec<_>>();
    files.extend(
        [
            ".locator.riffsnapshot",
            ".riffjournal",
            ".riffjournal.checkpoint",
            ".riffjournal.next",
            ".riffjournal.next.prep",
            ".riffjournal.sealing",
            ".riffjournal.recycled",
        ]
        .iter()
        .map(|suffix| sibling(database, suffix)),
    );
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

const FIXTURE_HOST: &str = env!("CARGO_BIN_EXE_riffdbd-storage-conversion-fixture");

/// The production conversion stopped right after step (iii), before the
/// marker floor (`ADR-0384` decision 10): the store is prepared and
/// validated, and its markers are as found.
fn prepare_only(config: &Path) -> std::process::Output {
    convert(
        Path::new(FIXTURE_HOST),
        config,
        &[],
        &[
            ("RIFFDB_TEST_CONVERSION_REGISTRY", "production"),
            ("RIFFDB_TEST_CONVERSION_CUT", "validated"),
        ],
    )
}

fn assert_prepared_only(output: &std::process::Output) {
    assert!(
        !output.status.success() && stdout(output).is_empty(),
        "{}",
        stderr(output)
    );
}

/// The store-owned siblings' bytes, and of them the journal files' bytes, by
/// the dry run's own rule.
fn store_bytes(database: &Path) -> (u64, u64) {
    fn tree(path: &Path) -> u64 {
        let metadata = fs::symlink_metadata(path).unwrap();
        if metadata.is_dir() {
            fs::read_dir(path)
                .unwrap()
                .map(|entry| tree(&entry.unwrap().path()))
                .sum()
        } else {
            metadata.len()
        }
    }
    let name = database.file_name().unwrap().to_str().unwrap();
    let (mut copied, mut journal) = (0, 0);
    for entry in fs::read_dir(database.parent().unwrap()).unwrap() {
        let entry = entry.unwrap();
        let file = entry.file_name().into_string().unwrap();
        let Some(suffix) = file.strip_prefix(name) else {
            continue;
        };
        if !suffix.is_empty() && !suffix.starts_with('.') {
            continue;
        }
        let bytes = tree(&entry.path());
        copied += bytes;
        if suffix.starts_with(".riffjournal") {
            journal += bytes;
        }
    }
    (copied, journal)
}

/// A store `pinned` wrote: a bootstrap, a contract and `allocations` commits,
/// stopped cleanly or killed. Returns what the writer served before it stopped.
async fn written_by(
    pinned: Pinned,
    allocations: usize,
    killed: bool,
) -> (
    Fixture,
    previous_binaries::Operator,
    previous_binaries::Served,
) {
    let fixture = Fixture::new();
    let mut daemon = start(&pinned.binary(), &fixture.config("primary"));
    let mut client = fixture.client("primary").await;
    let operator = bootstrap(&mut client, fixture.root()).await;
    commit_workload(&mut client, &operator, 0, allocations).await;
    let expected = served(&mut client, &operator).await;
    drop(client);
    if killed {
        daemon.kill();
    } else {
        daemon.stop();
    }
    (fixture, operator, expected)
}

/// Starts `binary` on `fixture`'s store and checks it serves `expected`.
async fn serves(
    binary: &Path,
    fixture: &Fixture,
    operator: &previous_binaries::Operator,
    expected: &previous_binaries::Served,
) {
    let mut daemon = start(binary, &fixture.config("primary"));
    let mut client = fixture.client("primary").await;
    assert_eq!(&served(&mut client, operator).await, expected);
    drop(client);
    daemon.stop();
}

fn marker_files(database: &Path) -> Vec<(String, Option<Vec<u8>>)> {
    [".riffdb-format-v1", ".riffdb-format-v2"]
        .iter()
        .map(|suffix| {
            (
                (*suffix).to_owned(),
                fs::read(sibling(database, suffix)).ok(),
            )
        })
        .collect()
}

/// Every table of `after` has the rows of `before`, except that the history
/// tables may only have gained hydrated values for the same keys.
fn assert_same_logical_rows(before: &LogicalContent, after: &LogicalContent) {
    assert_eq!(
        before.keys().collect::<Vec<_>>(),
        after.keys().collect::<Vec<_>>()
    );
    for (table, rows) in before {
        let changed = &after[table];
        if table == "commits" || table == "changelog_history/v3" {
            assert_eq!(
                rows.iter().map(|(key, _)| key).collect::<Vec<_>>(),
                changed.iter().map(|(key, _)| key).collect::<Vec<_>>(),
                "{table}"
            );
        } else {
            assert_eq!(rows, changed, "{table}");
        }
    }
}

// req: CVT-006, CVT-007, AFC-013, AFC-014, REC-001, STO-012
/// A store v0.2.5 wrote and stopped is accepted by the production host only:
/// the release daemon still refuses to open it, and the host of the previous
/// main build only prepares it. The host recovers, hydrates and makes
/// it journal-free under its unchanged marker, validates the predecessor, and
/// v0.2.5 then serves it exactly as before; a rerun repeats the steps.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_host_prepares_a_v025_store_that_v025_still_serves() {
    let (fixture, operator, expected) = written_by(Pinned::V025, 40, false).await;
    let database = fixture.database("primary");
    let config = fixture.config("primary");
    // The host-only admission of v0.2.5's registry never reaches a start.
    let refusal = start_refused(Path::new(RIFFDBD), &config);
    assert!(!refusal.is_empty());
    let markers = marker_files(&database);
    let before = logical_content(&database);
    let census = history_stub_census_fixture(&database).unwrap();
    assert!(census.commits.0 > 0 && census.history.0 > 0, "{census:?}");

    // The pinned previous main build has WP-969's intake but no cut: its
    // host only prepares the store, under the markers as found.
    let previous = convert(&Pinned::PreviousMain.binary(), &config, &[], &[]);
    assert_eq!(
        stdout(&previous),
        "{\"schema\":\"riffdbd-storage-conversion/v1\",\"database_alias\":\"default\",\"marker\":\"none\",\"conversions\":[{\"name\":\"catalog-v3\",\"outcome\":\"prepared\"}]}",
        "{}",
        stderr(&previous)
    );
    assert_eq!(marker_files(&database), markers);
    assert_same_logical_rows(&before, &logical_content(&database));

    assert_prepared_only(&prepare_only(&config));
    assert_eq!(marker_files(&database), markers);
    for file in journal_files(&database) {
        assert!(!file.exists(), "{}", file.display());
    }
    assert_eq!(
        present_siblings(&database),
        ["", ".riffdb-format-v1", ".riffreplication"]
    );
    let hydrated = history_stub_census_fixture(&database).unwrap();
    assert_eq!((hydrated.commits.0, hydrated.history.0), (0, 0));
    let after = logical_content(&database);
    assert_same_logical_rows(&before, &after);
    // STO-012: the store's durable operational metadata keeps exactly its
    // categories, every value byte for byte.
    let categories = before["meta"]
        .iter()
        .map(|(key, _)| String::from_utf8_lossy(key).into_owned())
        .collect::<Vec<_>>();
    for category in [
        "record_registry/v2",
        "capability_bootstrap/v1",
        "history_incarnation/v1",
    ] {
        assert!(
            categories.iter().any(|key| key == category),
            "{categories:?}"
        );
    }
    assert_eq!(before["meta"], after["meta"]);
    start_refused(Path::new(RIFFDBD), &config);
    serves(&Pinned::V025.binary(), &fixture, &operator, &expected).await;

    // A rerun repeats intake, preparation and validation.
    assert_prepared_only(&prepare_only(&config));
    assert_eq!(marker_files(&database), markers);
    serves(&Pinned::V025.binary(), &fixture, &operator, &expected).await;
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: AFC-012, AFC-014
/// No released binary chain produces a catalog V1 store (`ADR-0384`
/// decision 7's probe, recorded in the site inventory's section 16), so the
/// host refuses one as AFC-012's unknown format at intake, before any step:
/// a synthetic catalog V1 store keeps every byte.
#[test]
fn a_catalog_v1_store_is_refused_as_an_unknown_format_with_every_byte_unchanged() {
    let fixture = Fixture::new();
    let database = fixture.database("primary");
    let mut store = riffdb_storage_redb::RedbStore::open(&database).unwrap();
    let identity =
        riffdb_types::DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x69; 10])
            .unwrap();
    riffdb_storage_redb::initialize_legacy_database_fixture(&mut store, identity).unwrap();
    drop(store);
    // This tree's start installs the store's V3 history on catalog V1, the
    // shape the probe found no released binary chain reaches, and then
    // refuses to serve it.
    start_refused(Path::new(RIFFDBD), &fixture.config("primary"));
    assert_eq!(
        catalog_digest(&database),
        AuthoritativeStateCatalogV1.digest()
    );
    let before = snapshot(fixture.root());

    let output = convert(Path::new(RIFFDBD), &fixture.config("primary"), &[], &[]);
    assert_refused(&output, "intake", "foreign_format");
    assert_same_bytes(&before, &snapshot(fixture.root()));
    // A rerun decides the same, still before any step.
    let output = convert(Path::new(RIFFDBD), &fixture.config("primary"), &[], &[]);
    assert_refused(&output, "intake", "foreign_format");
    assert_same_bytes(&before, &snapshot(fixture.root()));
}

/// The record-registry digests `fixtures/compatibility/main-record-registries-v1.txt`
/// lists, oldest first: every registry a main build wrote at epoch 2.
fn main_registries() -> Vec<[u8; 32]> {
    include_str!("../../fixtures/compatibility/main-record-registries-v1.txt")
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .map(|line| {
            let hex = line.split(' ').next().unwrap();
            let mut digest = [0_u8; 32];
            for (at, byte) in digest.iter_mut().enumerate() {
                *byte = u8::from_str_radix(&hex[2 * at..2 * at + 2], 16).unwrap();
            }
            digest
        })
        .collect()
}

/// Relabels the cleanly stopped store's record registry as `digest`, keeping
/// the row's version and validation state: a synthetic store of a build that
/// wrote that registry. The engine closes cleanly.
fn relabel_registry(database: &Path, digest: [u8; 32]) {
    use redb::{ReadableTable as _, TableDefinition};
    use riffdb_storage_api::{
        RecordRegistryValidation, StoredRecordRegistry, decode_record_registry,
        encode_record_registry_v2, encode_record_registry_v3,
    };
    const META: TableDefinition<&str, &[u8]> = TableDefinition::new("meta");
    const KEY: &str = "record_registry/v2";
    let digest = riffdb_types::SchemaHash::from_bytes(digest);
    let engine = redb::Database::open(database).unwrap();
    let write = engine.begin_write().unwrap();
    {
        let mut meta = write.open_table(META).unwrap();
        let stored = *decode_record_registry(meta.get(KEY).unwrap().unwrap().value())
            .unwrap()
            .value();
        let encoded = match stored.validation() {
            RecordRegistryValidation::Legacy => encode_record_registry_v2(digest),
            RecordRegistryValidation::Pending => {
                encode_record_registry_v3(StoredRecordRegistry::pending(digest))
            }
            RecordRegistryValidation::Completed {
                database_id,
                history_incarnation,
            } => encode_record_registry_v3(
                StoredRecordRegistry::completed(digest, database_id, history_incarnation).unwrap(),
            ),
        }
        .unwrap();
        meta.insert(KEY, encoded.as_bytes()).unwrap();
    }
    write.commit().unwrap();
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: AFC-013, CVT-006
/// `ADR-0384` decision 7 accepts a store any main build wrote, so the host
/// admits every record registry main wrote at epoch 2, writer 1 or 2
/// (`main-record-registries-v1.txt`), not only the current one. A previous
/// main store relabelled to each older listed registry is refused by the
/// release daemon and prepared by the host, and keeps its registry.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
async fn previous_main_stores_at_each_older_listed_registry_are_prepared() {
    let registries = main_registries();
    let current = riffdb_storage_api::proto_codec::current_record_registry_digest();
    let older = registries
        .iter()
        .copied()
        .filter(|digest| *digest != *current.as_bytes())
        .collect::<Vec<_>>();
    assert!(!older.is_empty());
    for digest in older {
        let (fixture, _, _) = written_by(Pinned::PreviousMain, 3, false).await;
        let config = fixture.config("primary");
        relabel_registry(&fixture.database("primary"), digest);
        start_refused(Path::new(RIFFDBD), &config);
        assert_converted(&convert(Path::new(RIFFDBD), &config, &[], &[]));
        start_refused(Path::new(RIFFDBD), &config);
    }
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: AFC-012, AFC-013, CVT-006
/// A registry outside a store's predecessor's set is unknown bytes: an
/// epoch-2 main store at a registry no main build wrote, and a v0.2.5
/// epoch-1 store at a main build's registry, are each refused at intake as
/// AFC-012's unknown format with every byte unchanged, and the release daemon
/// refuses both.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_registry_its_predecessor_never_wrote_is_refused_as_unknown() {
    let current = *riffdb_storage_api::proto_codec::current_record_registry_digest().as_bytes();
    let unlisted = [0x5a; 32];
    assert!(!main_registries().contains(&unlisted));
    for (pinned, digest) in [
        (Pinned::PreviousMain, unlisted),
        (Pinned::V025, current),
        (Pinned::V025, main_registries()[0]),
    ] {
        let (fixture, _, _) = written_by(pinned, 3, false).await;
        let config = fixture.config("primary");
        relabel_registry(&fixture.database("primary"), digest);
        start_refused(Path::new(RIFFDBD), &config);
        let before = snapshot(fixture.root());
        assert_refused(
            &convert(Path::new(RIFFDBD), &config, &[], &[]),
            "intake",
            "foreign_format",
        );
        assert_same_bytes(&before, &snapshot(fixture.root()));
        start_refused(Path::new(RIFFDBD), &config);
    }
}

/// The catalog digest of the store's V3 history, after a repairing open that
/// leaves it cleanly closed.
fn catalog_digest(database: &Path) -> [u8; 32] {
    use redb::{ReadableDatabase as _, TableDefinition};
    let key = riffdb_storage_api::AuthoritativeNamespaceV1::ChangelogHistoryState
        .metadata_key()
        .unwrap();
    let engine = redb::Database::open(database).unwrap();
    let read = engine.begin_read().unwrap();
    let meta = read
        .open_table(TableDefinition::<&str, &[u8]>::new("meta"))
        .unwrap();
    let row = meta.get(key).unwrap().unwrap();
    let history = riffdb_storage_api::decode_changelog_history_state_v3(row.value()).unwrap();
    history.value().lineage().catalog_digest()
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: CVT-007, REC-001, REC-004
/// Step (ii) cut by `abort` after each durable sub-step and after each file
/// removal inside (c), in `ADR-0396`'s order, over stores killed mid-life by
/// v0.2.5 and by the previous main build: the binary that wrote the store
/// starts, serves it identically and stops cleanly, the other binary refuses
/// it, and a host rerun from the state that start leaves completes step (ii).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
async fn step_ii_process_cuts_leave_stores_their_writer_serves() {
    // A store killed mid-life holds a sealed extent, the locator snapshot
    // and the active journal: (c) removes them in that order (`ADR-0396`),
    // with a cut after each.
    const CUTS: [&str; 8] = [
        "assessed",
        "recovered",
        "hydrated",
        "journal-file-removed#1",
        "journal-file-removed#2",
        "journal-file-removed#3",
        "journal-free",
        "prepared",
    ];
    for (writer, other) in [
        (Pinned::V025, Pinned::PreviousMain.binary()),
        (Pinned::PreviousMain, Pinned::V025.binary()),
    ] {
        let (written, operator, expected) = written_by(writer, 30, true).await;
        for cut in CUTS {
            let fixture = Fixture::new();
            copy_store(&written, &fixture);
            let database = fixture.database("primary");
            let config = fixture.config("primary");
            let markers = marker_files(&database);
            let output = convert(
                Path::new(FIXTURE_HOST),
                &config,
                &[],
                &[
                    ("RIFFDB_TEST_CONVERSION_REGISTRY", "production"),
                    ("RIFFDB_TEST_CONVERSION_CUT", cut),
                ],
            );
            assert!(
                !output.status.success() && stdout(&output).is_empty(),
                "{writer:?} {cut}: {}",
                stderr(&output)
            );
            assert_eq!(marker_files(&database), markers, "{writer:?} {cut}");
            // (c) removes exactly three journal files, so the cuts after the
            // first, second and third leave two, one and none of them: a cut
            // follows every removal.
            if let Some(removed) = cut.strip_prefix("journal-file-removed#") {
                let left = journal_files(&database)
                    .into_iter()
                    .filter(|file| file.exists())
                    .count();
                assert_eq!(
                    left,
                    3 - removed.parse::<usize>().unwrap(),
                    "{writer:?} {cut}"
                );
            }
            start_refused(&other, &config);
            serves(&writer.binary(), &fixture, &operator, &expected).await;
            assert_prepared_only(&prepare_only(&config));
            assert_eq!(marker_files(&database), markers, "{writer:?} {cut}");
            for file in journal_files(&database) {
                assert!(!file.exists(), "{writer:?} {cut}: {}", file.display());
            }
            serves(&writer.binary(), &fixture, &operator, &expected).await;
        }
    }
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: CVT-006
/// The dry run holds the original's owner, refuses an unusable scratch
/// directory and a short filesystem with the exact byte count, runs intake,
/// step (ii) and validation on a copy of a store that needs recovery, reports
/// and deletes it; the original's bytes never change and v0.2.5 serves it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
async fn the_dry_run_prepares_a_copy_and_never_changes_the_original() {
    let (fixture, operator, expected) = written_by(Pinned::V025, 30, true).await;
    let database = fixture.database("primary");
    let config = fixture.config("primary");
    let original = snapshot(fixture.root());
    let outside = tempfile::tempdir().unwrap();
    let scratch = outside.path().join("scratch");
    fs::create_dir(&scratch).unwrap();
    let dry_run = |directory: &Path, environment: &[(&str, &str)]| {
        let mut all = vec![("RIFFDB_TEST_CONVERSION_REGISTRY", "production")];
        all.extend_from_slice(environment);
        convert(
            Path::new(FIXTURE_HOST),
            &config,
            &[OsStr::new("--dry-run"), directory.as_os_str()],
            &all,
        )
    };

    let inside = fixture.data_directory("primary").join("inside-scratch");
    fs::create_dir(&inside).unwrap();
    assert_refused(
        &dry_run(&inside, &[]),
        "dry_run",
        "scratch_inside_data_directory",
    );
    fs::remove_dir(&inside).unwrap();
    assert_refused(
        &dry_run(&outside.path().join("absent"), &[]),
        "dry_run",
        "scratch_unavailable",
    );
    fs::write(scratch.join("occupied"), b"x").unwrap();
    assert_refused(&dry_run(&scratch, &[]), "dry_run", "scratch_not_empty");
    fs::remove_file(scratch.join("occupied")).unwrap();

    let (copied, journal) = store_bytes(&database);
    let required = conversion_dry_run_required_bytes(copied, journal).unwrap();
    let short = (required - 1).to_string();
    let text = assert_refused(
        &dry_run(
            &scratch,
            &[("RIFFDB_TEST_CONVERSION_SCRATCH_LIMIT", &short)],
        ),
        "dry_run",
        "insufficient_scratch_space",
    );
    assert!(
        text.contains(&format!(" required_bytes={required}:")),
        "{text}"
    );
    assert_eq!(fs::read_dir(&scratch).unwrap().count(), 0);
    assert_same_bytes(&original, &snapshot(fixture.root()));

    let exact = required.to_string();
    let output = dry_run(
        &scratch,
        &[("RIFFDB_TEST_CONVERSION_SCRATCH_LIMIT", &exact)],
    );
    assert!(output.status.success(), "{}", stderr(&output));
    let report = stdout(&output);
    assert!(
        report.starts_with(&format!(
            "{{\"schema\":\"riffdbd-storage-conversion-dry-run/v1\",\"database_alias\":\"default\",\"outcome\":\"converted\",\"copied_bytes\":{copied},\"final_bytes\":"
        )),
        "{report}"
    );
    let final_bytes = report
        .split("\"final_bytes\":")
        .nth(1)
        .and_then(|rest| rest.split(',').next())
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap();
    // The hydration estimate covers what hydration and recovery added.
    let growth = final_bytes.saturating_sub(copied - journal);
    eprintln!(
        "hydration margin measured: copied={copied} journal={journal} final={final_bytes} growth={growth} ({}% of the journal bytes; reserved {CONVERSION_HYDRATION_MARGIN_PERCENT}%)",
        growth * 100 / journal.max(1)
    );
    assert!(final_bytes <= required, "{report}");
    assert_eq!(fs::read_dir(&scratch).unwrap().count(), 0);
    assert_same_bytes(&original, &snapshot(fixture.root()));
    serves(&Pinned::V025.binary(), &fixture, &operator, &expected).await;
}

// req: CVT-006
/// A running daemon of the release that wrote the store holds the owner the
/// host needs, so the host refuses without changing the store.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_running_v025_daemon_is_refused() {
    let (fixture, _operator, _expected) = written_by(Pinned::V025, 5, false).await;
    let config = fixture.config("primary");
    let mut daemon = start(&Pinned::V025.binary(), &config);
    let before = snapshot(&fixture.root().join("primary-backups"));
    let output = convert(Path::new(RIFFDBD), &config, &[], &[]);
    assert_refused(&output, "exclusive_owner", "store_in_use");
    assert_eq!(snapshot(&fixture.root().join("primary-backups")), before);
    daemon.stop();
}

/// Takes one offline backup named `name` through the serving binary's public
/// maintenance API and waits for its terminal success.
async fn offline_backup(
    client: &mut riffdb_client_rust::RiffDbClient,
    operator: &previous_binaries::Operator,
    name: &str,
) {
    use riffdb_client_rust::{
        AttemptBudget, BackupNameV1, CreateOfflineBackup,
        generate_offline_maintenance_operation_id, generate_request_id, v1,
    };
    let operation = CreateOfflineBackup::new(
        generate_offline_maintenance_operation_id().unwrap(),
        BackupNameV1::new(name).unwrap(),
    );
    client
        .create_offline_backup_with_retry(
            &operation,
            AttemptBudget::new(1).unwrap(),
            &operator.metadata,
        )
        .await
        .expect("start the offline backup");
    let terminal = tokio::time::timeout(HOST_DEADLINE, async {
        loop {
            // The daemon closes and reopens its store around the backup; a
            // refused observation in that window is retried.
            if let Ok(response) = client
                .get_offline_maintenance_operation(
                    v1::GetOfflineMaintenanceOperationRequest {
                        request_id: generate_request_id().unwrap().into_bytes().to_vec(),
                        operation_id: operation.operation_id().into_bytes().to_vec(),
                    },
                    &operator.metadata,
                )
                .await
                && let Some(v1::get_offline_maintenance_operation_response::Result::Found(found)) =
                    response.result
                && (found.phase == v1::OfflineMaintenancePhase::Succeeded as i32
                    || found.phase == v1::OfflineMaintenancePhase::FailedClosed as i32)
            {
                return found;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the offline backup reaches a terminal phase");
    assert_eq!(
        terminal.phase,
        v1::OfflineMaintenancePhase::Succeeded as i32,
        "{terminal:?}"
    );
}

/// Binds archive `daily` under `<root>/archive` to backup `backup` in
/// `fixture`'s primary configuration.
fn configure_archive(fixture: &Fixture, backup: &str) -> PathBuf {
    use std::os::unix::fs::DirBuilderExt as _;
    let archive = fixture.root().join("archive");
    fs::DirBuilder::new().mode(0o700).create(&archive).unwrap();
    let mut document = fs::read_to_string(fixture.config("primary")).unwrap();
    document.push_str(&format!(
        "\n[[maintenance.archives]]\nname = 'daily'\npath = '{}'\nencryption = 'unencrypted'\nbackup = '{backup}'\n",
        archive.display()
    ));
    fs::write(fixture.config("primary"), document).unwrap();
    archive
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: CVT-006
/// Written by v0.2.5 (epoch 1, writer 5, catalog V2) with an archive bound to
/// a base backup it never ran with: there is no `CURRENT` manifest, so the
/// shipped frontier is the backup's own fence, read from the v0.2.5 backup
/// that this binary cannot restore. The store's tail is past that fence (v0.2.5
/// records the backup's completion and two later commits), so it is refused as
/// an unshipped archive tail with its count and the old binary's start, every
/// byte unchanged. At no point is the store refused for a legacy hold, since
/// the archive owner writes none; unbound from its backup, it is prepared.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
async fn an_unshipped_archive_tail_is_refused_and_a_shipped_one_is_not() {
    let (fixture, operator, _) = written_by(Pinned::V025, 3, false).await;
    let config = fixture.config("primary");
    let mut daemon = start(&Pinned::V025.binary(), &config);
    let mut client = fixture.client("primary").await;
    offline_backup(&mut client, &operator, "baseline").await;
    commit_workload(&mut client, &operator, 3, 2).await;
    drop(client);
    daemon.stop();
    let archive = configure_archive(&fixture, "baseline");
    assert!(!archive.join("CURRENT").exists());

    let original = snapshot(fixture.root());
    let output = convert(Path::new(RIFFDBD), &config, &[], &[]);
    let text = assert_refused(&output, "intake", "archive_behind");
    assert!(text.contains("until the archive drains"), "{text}");
    // The count is the application commits and administration transactions
    // of the last durable engine commit (decision 8's logical content) past
    // the backup's fence: the two commits and what v0.2.5 recorded after the
    // backup, less any it still held only in its journal, which step (iii)
    // re-decides after recovery.
    let unshipped = text
        .split(" unshipped=")
        .nth(1)
        .and_then(|rest| rest.split(':').next())
        .and_then(|count| count.parse::<u64>().ok());
    assert!(matches!(unshipped, Some(1..)), "{text}");
    assert_same_bytes(&original, &snapshot(fixture.root()));

    // v0.2.5 runs with the archive bound and commits again. Under this
    // harness its collector ships no frame, so the store stays refused for its
    // archive, never for a legacy hold: the archive owner writes no hold.
    let mut daemon = start(&Pinned::V025.binary(), &config);
    let mut client = fixture.client("primary").await;
    commit_workload(&mut client, &operator, 5, 1).await;
    drop(client);
    daemon.stop();
    let original = snapshot(fixture.root());
    assert_refused(
        &convert(Path::new(RIFFDBD), &config, &[], &[]),
        "intake",
        "archive_behind",
    );
    assert_same_bytes(&original, &snapshot(fixture.root()));

    // Unbinding the archive from its backup leaves it restore-only, which no
    // longer collects history, and the store is prepared.
    let document = fs::read_to_string(&config).unwrap();
    fs::write(&config, document.replace("backup = 'baseline'\n", "")).unwrap();
    assert_converted(&convert(Path::new(RIFFDBD), &config, &[], &[]));
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: CVT-006, CVT-007
/// Written by v0.2.5 and pruned by its own offline `riffdb retention prune`:
/// the pruned store is eligible, is prepared, and v0.2.5 still serves it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
async fn a_pruned_v025_store_is_prepared_and_still_served() {
    let (fixture, operator, expected) = written_by(Pinned::V025, 30, false).await;
    let database = fixture.database("primary");
    let pruned = Command::new(Pinned::V025.cli())
        .env_clear()
        .args(["retention", "prune", "--output", "json", "--database-path"])
        .arg(&database)
        .args(["--target-sequence", "1"])
        .output()
        .unwrap();
    assert!(
        pruned.status.success(),
        "{}{}",
        stdout(&pruned),
        stderr(&pruned)
    );
    serves(&Pinned::V025.binary(), &fixture, &operator, &expected).await;
    assert_prepared_only(&prepare_only(&fixture.config("primary")));
    for file in journal_files(&database) {
        assert!(!file.exists(), "{}", file.display());
    }
    serves(&Pinned::V025.binary(), &fixture, &operator, &expected).await;
}

/// Runs `pinned`'s own CLI against `fixture`'s serving primary as `operator`.
fn operator_cli(
    pinned: Pinned,
    fixture: &Fixture,
    operator: &previous_binaries::Operator,
    arguments: &[&str],
) -> String {
    use std::io::Write as _;
    use std::os::unix::fs::OpenOptionsExt as _;
    let credential = fixture.root().join("operator.token");
    if !credential.exists() {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&credential)
            .unwrap();
        file.write_all(operator.token.as_bytes()).unwrap();
    }
    let output = Command::new(pinned.cli())
        .env_clear()
        .args(arguments)
        .args(["--output", "json", "--endpoint"])
        .arg(fixture.endpoint("primary"))
        .arg("--credential-file")
        .arg(&credential)
        .arg("--tls-trust-root")
        .arg(fixture.root().join("ca.crt"))
        .args(["--tls-server-name", "127.0.0.1"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{arguments:?}: {}{}",
        stdout(&output),
        stderr(&output)
    );
    stdout(&output)
}

/// The value of the first `"key":` in a flat JSON rendering.
fn json_field(json: &str, key: &str) -> String {
    let marker = format!("\"{key}\":");
    let start = json
        .find(&marker)
        .unwrap_or_else(|| panic!("{key} in {json}"))
        + marker.len();
    json[start..]
        .split([',', '}'])
        .next()
        .unwrap()
        .trim()
        .trim_matches('"')
        .to_owned()
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: CVT-006, REP-003
/// Written by v0.2.5 through its own `riffdb follower register`: a
/// registration that never attached is live, refused with its count and the
/// `riffdb follower retire` remedy, every byte unchanged. After v0.2.5's
/// `riffdb follower retire`, the retired registration no longer refuses: the
/// dry run counts it among the registrations the cut removes, and the store is
/// prepared.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
async fn a_live_registration_is_refused_and_a_retired_one_is_not() {
    let (fixture, operator, _) = written_by(Pinned::V025, 3, false).await;
    let config = fixture.config("primary");
    // v0.2.5's own offline compaction reports the closed store's identity.
    let compacted = Command::new(Pinned::V025.cli())
        .env_clear()
        .args(["storage", "compact", "--output", "json", "--database-path"])
        .arg(fixture.database("primary"))
        .output()
        .unwrap();
    assert!(compacted.status.success(), "{}", stderr(&compacted));
    let database_id = json_field(&stdout(&compacted), "database_id");
    let mut daemon = start(&Pinned::V025.binary(), &config);
    let status = operator_cli(Pinned::V025, &fixture, &operator, &["follower", "status"]);
    let lineage = [
        database_id,
        json_field(&status, "history_incarnation"),
        // Never promoted: the first leadership epoch, which registration
        // checks against the primary's own lineage.
        "1".to_owned(),
    ];
    let target = [
        "--database-id",
        lineage[0].as_str(),
        "--history-incarnation",
        lineage[1].as_str(),
        "--leadership-epoch",
        lineage[2].as_str(),
        "--hold-id",
        "71717171717171717171717171717171",
    ];
    let mut register = vec!["follower", "register", "--hold-budget-sequences", "4096"];
    register.extend(target);
    let registered = operator_cli(Pinned::V025, &fixture, &operator, &register);
    let generation = json_field(&registered, "registration_generation");
    daemon.stop();

    let original = snapshot(fixture.root());
    let output = convert(Path::new(RIFFDBD), &config, &[], &[]);
    let text = assert_refused(&output, "intake", "live_registrations");
    assert!(
        text.contains(" registrations=1:") && text.contains("riffdb follower retire"),
        "{text}"
    );
    assert_same_bytes(&original, &snapshot(fixture.root()));

    let mut daemon = start(&Pinned::V025.binary(), &config);
    let mut retire = vec![
        "follower",
        "retire",
        "--registration-generation",
        generation.as_str(),
    ];
    retire.extend(target);
    operator_cli(Pinned::V025, &fixture, &operator, &retire);
    daemon.stop();
    let scratch = tempfile::tempdir().unwrap();
    let output = convert(
        Path::new(RIFFDBD),
        &config,
        &[OsStr::new("--dry-run"), scratch.path().as_os_str()],
        &[],
    );
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(
        stdout(&output).contains("\"retired_registrations\":1,"),
        "{}",
        stdout(&output)
    );
    assert_converted(&convert(Path::new(RIFFDBD), &config, &[], &[]));
}

// req: CVT-006
/// `ADR-0384` decision 7 admits epoch 2 only as main's writers 1 and 2. A
/// previous main store whose `.riffdb-format-v2` marker names writer 3, a
/// writer no predecessor build has, is refused at the format step as a
/// foreign format, naming the marker's identity, and no byte changes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_epoch_two_store_of_an_unknown_writer_is_refused() {
    use riffdb_storage_api::{
        DurableFormatMarker, DurableFormatWriter, decode_durable_format_marker,
        encode_durable_format_marker,
    };
    let (fixture, _, _) = written_by(Pinned::PreviousMain, 3, false).await;
    let mut marker = fixture.database("primary").into_os_string();
    marker.push(".riffdb-format-v2");
    let written = decode_durable_format_marker(&fs::read(&marker).unwrap()).unwrap();
    assert_eq!(
        (
            written.storage_epoch().get(),
            written.active_writer_version().get()
        ),
        (2, 2)
    );
    let relabelled = DurableFormatMarker::new(
        written.storage_epoch(),
        written.physical_layout_version(),
        written.min_reader_version(),
        DurableFormatWriter::new(3),
    );
    fs::write(&marker, encode_durable_format_marker(relabelled)).unwrap();

    let before = snapshot(fixture.root());
    let text = assert_refused(
        &convert(Path::new(RIFFDBD), &fixture.config("primary"), &[], &[]),
        "format",
        "foreign_format",
    );
    assert!(text.contains(" current=alpha-2.3 "), "{text}");
    assert_same_bytes(&before, &snapshot(fixture.root()));
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: CVT-006
/// `ADR-0384` decision 9: a scratch filesystem that still runs short fails the
/// dry run with the refusal its space check gives. A killed v0.2.5 store needs
/// recovery and hydration; the fixture host's scratch filesystem has room for
/// the copy and the estimate, and then none from the copy on (so recovery
/// runs short) or from recovery on (so hydration does). Each run is refused
/// with the exact byte count the space check computed, the copy is deleted,
/// and the original's bytes never change.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
async fn a_scratch_filesystem_that_runs_short_mid_run_refuses_the_dry_run() {
    let (fixture, _, _) = written_by(Pinned::V025, 30, true).await;
    let config = fixture.config("primary");
    let (copied, journal) = store_bytes(&fixture.database("primary"));
    let required = conversion_dry_run_required_bytes(copied, journal).unwrap();
    let original = snapshot(fixture.root());
    let outside = tempfile::tempdir().unwrap();
    let scratch = outside.path().join("scratch");
    fs::create_dir(&scratch).unwrap();
    for edge in ["copied", "recovered"] {
        let output = convert(
            Path::new(FIXTURE_HOST),
            &config,
            &[OsStr::new("--dry-run"), scratch.as_os_str()],
            &[
                ("RIFFDB_TEST_CONVERSION_REGISTRY", "production"),
                ("RIFFDB_TEST_CONVERSION_SCRATCH_EXHAUSTED_AT", edge),
            ],
        );
        let text = assert_refused(&output, "dry_run", "insufficient_scratch_space");
        assert!(
            text.contains(&format!(" required_bytes={required}:")),
            "{edge}: {text}"
        );
        assert_eq!(fs::read_dir(&scratch).unwrap().count(), 0, "{edge}");
        assert_same_bytes(&original, &snapshot(fixture.root()));
    }
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: CVT-006
/// The dry run checks the original's custody again once its copy is written.
/// The fixture host pauses there while the backup root's receipts directory
/// is replaced, so the check fails: the host refuses the copy, deletes it,
/// and leaves the scratch directory empty; the original's bytes, with the
/// directory put back, never change.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dry_run_whose_custody_breaks_after_the_copy_discards_it() {
    let (fixture, _, _) = written_by(Pinned::PreviousMain, 3, false).await;
    let config = fixture.config("primary");
    let receipts = fixture
        .root()
        .join("primary-backups")
        .join(".maintenance")
        .join("receipts");
    assert!(receipts.is_dir());
    let moved = receipts.with_file_name("receipts.moved");
    let original = snapshot(fixture.root());
    let outside = tempfile::tempdir().unwrap();
    let scratch = outside.path().join("scratch");
    fs::create_dir(&scratch).unwrap();
    let output = convert_paused(
        Path::new(FIXTURE_HOST),
        &config,
        &[OsStr::new("--dry-run"), scratch.as_os_str()],
        &[("RIFFDB_TEST_CONVERSION_REGISTRY", "production")],
        "copy-written",
        || {
            assert!(fs::read_dir(&scratch).unwrap().count() > 0);
            fs::rename(&receipts, &moved).unwrap();
            fs::create_dir(&receipts).unwrap();
        },
    );
    let text = assert_refused(&output, "dry_run", "copy_failed");
    assert!(!text.is_empty());
    assert_eq!(fs::read_dir(&scratch).unwrap().count(), 0);
    fs::remove_dir(&receipts).unwrap();
    fs::rename(&moved, &receipts).unwrap();
    assert_same_bytes(&original, &snapshot(fixture.root()));
}
