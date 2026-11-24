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

use previous_binaries::{Pinned, bootstrap, commit_workload, served, start, start_refused};
use riffdb_storage_redb::{
    CONVERSION_HYDRATION_MARGIN_PERCENT, conversion_dry_run_required_bytes,
    history_stub_census_fixture,
};
use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;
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

const FIXTURE_HOST: &str = env!("CARGO_BIN_EXE_riffdbd-storage-conversion-fixture");
const HOST_DEADLINE: Duration = Duration::from_secs(300);
const PREPARED: &str = "{\"schema\":\"riffdbd-storage-conversion/v1\",\"database_alias\":\"default\",\"marker\":\"none\",\"conversions\":[{\"name\":\"catalog-v3\",\"outcome\":\"prepared\"}]}";
const UNCHANGED: &str = "the store was not changed";

/// One bounded host process: `binary --convert-storage default [host args]
/// --config <config>`, with an empty environment apart from `environment`.
fn convert(
    binary: &Path,
    config: &Path,
    host_arguments: &[&OsStr],
    environment: &[(&str, &str)],
) -> Output {
    let mut command = Command::new(binary);
    command
        .env_clear()
        .arg("--convert-storage")
        .arg("default")
        .args(host_arguments)
        .arg("--config")
        .arg(config)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (name, value) in environment {
        command.env(name, value);
    }
    let child = command.spawn().expect("spawn the conversion host");
    let pid = child.id();
    let (sender, receiver) = mpsc::channel();
    thread::spawn(move || {
        let _ = sender.send(child.wait_with_output());
    });
    match receiver.recv_timeout(HOST_DEADLINE) {
        Ok(output) => output.expect("wait for the conversion host"),
        Err(_) => {
            let _ = Command::new("kill")
                .arg("-KILL")
                .arg(pid.to_string())
                .status();
            panic!("the conversion host outlived its deadline");
        }
    }
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout)
        .trim_end()
        .to_owned()
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

fn assert_prepared(output: &Output) {
    assert!(output.status.success(), "{}", stderr(output));
    assert_eq!(stdout(output), PREPARED, "{}", stderr(output));
}

/// A typed refusal that changed nothing, naming its step, reason and remedy.
fn assert_refused(output: &Output, step: &str, reason: &str) -> String {
    let text = stderr(output);
    assert!(!output.status.success(), "{}", stdout(output));
    assert!(stdout(output).is_empty());
    assert!(
        text.starts_with("riffdbd storage conversion refused database_alias=default")
            && text.contains(&format!(" step={step} reason={reason}"))
            && text.trim_end().ends_with(UNCHANGED),
        "{text}"
    );
    text
}

/// Every byte of every file under `root`.
fn snapshot(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut files = BTreeMap::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(&directory).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else {
                files.insert(path.clone(), fs::read(&path).unwrap());
            }
        }
    }
    files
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
/// main build has no conversion for it. The host recovers, hydrates and makes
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

    // The host of the build before WP-969 registers no conversion (RED).
    let previous = convert(&Pinned::PreviousMain.binary(), &config, &[], &[]);
    assert_refused(&previous, "format", "no_conversion");
    assert_eq!(logical_content(&database), before);

    let output = convert(Path::new(RIFFDBD), &config, &[], &[]);
    assert_prepared(&output);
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
    assert_same_logical_rows(&before, &logical_content(&database));
    start_refused(Path::new(RIFFDBD), &config);
    serves(&Pinned::V025.binary(), &fixture, &operator, &expected).await;

    // A rerun repeats intake, preparation and validation.
    assert_prepared(&convert(Path::new(RIFFDBD), &config, &[], &[]));
    assert_eq!(marker_files(&database), markers);
    serves(&Pinned::V025.binary(), &fixture, &operator, &expected).await;
}

// req: CVT-007, REC-001, REC-004
/// Step (ii) cut by `abort` after each durable sub-step, over stores killed
/// mid-life by v0.2.5 and by the previous main build: each state is opened
/// and served by the binary that wrote it, refused by the other, and
/// completed by a rerun of the host.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn step_ii_process_cuts_leave_stores_their_writer_serves() {
    // The cuts inside sub-step (c), after each removed file, wait for the
    // decision on its removal order (ADR-0384 decision 10 (ii)(c)).
    const CUTS: [&str; 5] = [
        "assessed",
        "recovered",
        "hydrated",
        "journal-free",
        "prepared",
    ];
    for (writer, other) in [
        (Pinned::V025, PathBuf::from(RIFFDBD)),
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
            start_refused(&other, &config);
            serves(&writer.binary(), &fixture, &operator, &expected).await;
            assert_prepared(&convert(Path::new(RIFFDBD), &config, &[], &[]));
            assert_eq!(marker_files(&database), markers, "{writer:?} {cut}");
            for file in journal_files(&database) {
                assert!(!file.exists(), "{writer:?} {cut}: {}", file.display());
            }
            serves(&writer.binary(), &fixture, &operator, &expected).await;
        }
    }
}

// req: CVT-006
/// The dry run holds the original's owner, refuses an unusable scratch
/// directory and a short filesystem with the exact byte count, runs intake,
/// step (ii) and validation on a copy of a store that needs recovery, reports
/// and deletes it; the original's bytes never change and v0.2.5 serves it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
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

    let inside = fixture.root().join("inside-scratch");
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
    assert_eq!(snapshot(fixture.root()), original);

    let exact = required.to_string();
    let output = dry_run(
        &scratch,
        &[("RIFFDB_TEST_CONVERSION_SCRATCH_LIMIT", &exact)],
    );
    assert!(output.status.success(), "{}", stderr(&output));
    let report = stdout(&output);
    assert!(
        report.starts_with(&format!(
            "{{\"schema\":\"riffdbd-storage-conversion-dry-run/v1\",\"database_alias\":\"default\",\"catalog\":\"v2\",\"outcome\":\"prepared\",\"copied_bytes\":{copied},\"final_bytes\":"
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
    assert_eq!(snapshot(fixture.root()), original);
    serves(&Pinned::V025.binary(), &fixture, &operator, &expected).await;
}

// req: CVT-006, REP-002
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
