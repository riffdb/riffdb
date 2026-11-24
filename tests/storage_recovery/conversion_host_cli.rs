//! The `riffdbd --convert-storage` process boundary shared by the conversion
//! intake tests: one bounded host run and its typed report or refusal.
use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

pub(crate) const HOST_DEADLINE: Duration = Duration::from_secs(300);
pub(crate) const PREPARED: &str = "{\"schema\":\"riffdbd-storage-conversion/v1\",\"database_alias\":\"default\",\"marker\":\"none\",\"conversions\":[{\"name\":\"catalog-v3\",\"outcome\":\"prepared\"}]}";
pub(crate) const UNCHANGED: &str = "the store was not changed";

/// One bounded host process: `binary --convert-storage default [host args]
/// --config <config>`, with an empty environment apart from `environment`.
pub(crate) fn convert(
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

pub(crate) fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout)
        .trim_end()
        .to_owned()
}

pub(crate) fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

pub(crate) fn assert_prepared(output: &Output) {
    assert!(output.status.success(), "{}", stderr(output));
    assert_eq!(stdout(output), PREPARED, "{}", stderr(output));
}

/// A typed refusal that changed nothing, naming its step, reason and remedy.
pub(crate) fn assert_refused(output: &Output, step: &str, reason: &str) -> String {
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
pub(crate) fn snapshot(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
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

/// Asserts `after` holds exactly `before`'s files and bytes, naming every
/// path that was added, removed or changed.
pub(crate) fn assert_same_bytes(
    before: &BTreeMap<PathBuf, Vec<u8>>,
    after: &BTreeMap<PathBuf, Vec<u8>>,
) {
    let changed = before
        .keys()
        .chain(after.keys())
        .filter(|path| before.get(*path) != after.get(*path))
        .collect::<std::collections::BTreeSet<_>>();
    assert!(changed.is_empty(), "changed by the host: {changed:?}");
}

/// Every row of every table, keyed by table name, as raw key and value bytes.
pub(crate) type LogicalContent = BTreeMap<String, Vec<(Vec<u8>, Vec<u8>)>>;

/// Every row of every table of the last durable engine commit.
pub(crate) fn logical_content(database: &Path) -> LogicalContent {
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

/// The logical content of a copy of `database` after redb's own repair, for a
/// file a crash left needing it; the original is never opened for writing.
pub(crate) fn repaired_logical_content(database: &Path) -> LogicalContent {
    let scratch = tempfile::tempdir().unwrap();
    let copy = scratch.path().join("repaired.redb");
    fs::copy(database, &copy).unwrap();
    drop(redb::Database::create(&copy).unwrap());
    logical_content(&copy)
}
