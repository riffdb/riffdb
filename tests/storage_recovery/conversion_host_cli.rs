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
pub(crate) const CONVERTED: &str = "{\"schema\":\"riffdbd-storage-conversion/v1\",\"database_alias\":\"default\",\"marker\":\"raised\",\"conversions\":[{\"name\":\"catalog-v3\",\"outcome\":\"converted\"}]}";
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

/// One host run as [`convert`] whose fixture binary pauses at the first
/// occurrence of `edge` (`RIFFDB_TEST_CONVERSION_PAUSE`): `action` runs while
/// it is paused, and the run then resumes to its end.
pub(crate) fn convert_paused(
    binary: &Path,
    config: &Path,
    host_arguments: &[&OsStr],
    environment: &[(&str, &str)],
    edge: &str,
    action: impl FnOnce(),
) -> Output {
    use std::io::{BufRead as _, BufReader, Read as _, Write as _};
    let mut command = Command::new(binary);
    command
        .env_clear()
        .arg("--convert-storage")
        .arg("default")
        .args(host_arguments)
        .arg("--config")
        .arg(config)
        .env("RIFFDB_TEST_CONVERSION_PAUSE", edge)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (name, value) in environment {
        command.env(name, value);
    }
    let mut child = command.spawn().expect("spawn the conversion host");
    let mut out = child.stdout.take().expect("host stdout");
    let stdout = thread::spawn(move || {
        let mut bytes = Vec::new();
        let _ = out.read_to_end(&mut bytes);
        bytes
    });
    let (lines, paused) = mpsc::channel();
    let err = BufReader::new(child.stderr.take().expect("host stderr"));
    let stderr = thread::spawn(move || {
        let mut retained = Vec::new();
        for line in err.lines().take(256) {
            let line = line.unwrap_or_default();
            let _ = lines.send(line.clone());
            retained.extend_from_slice(line.as_bytes());
            retained.push(b'\n');
        }
        retained
    });
    let expected = format!("riffdb-conversion-paused-v1\t{edge}");
    loop {
        let line = paused
            .recv_timeout(HOST_DEADLINE)
            .unwrap_or_else(|_| panic!("the host never paused at {edge}"));
        if line == expected {
            break;
        }
    }
    action();
    child
        .stdin
        .take()
        .expect("host stdin")
        .write_all(b"resume\n")
        .expect("resume the host");
    let pid = child.id();
    let (sender, receiver) = mpsc::channel();
    thread::spawn(move || {
        let _ = sender.send(child.wait());
    });
    let status = match receiver.recv_timeout(HOST_DEADLINE) {
        Ok(status) => status.expect("wait for the conversion host"),
        Err(_) => {
            let _ = Command::new("kill")
                .arg("-KILL")
                .arg(pid.to_string())
                .status();
            panic!("the conversion host outlived its deadline");
        }
    };
    let mut stderr = stderr.join().expect("host stderr reader");
    let pause_line = format!("{expected}\n");
    if let Some(at) = stderr
        .windows(pause_line.len())
        .position(|window| window == pause_line.as_bytes())
    {
        stderr.drain(at..at + pause_line.len());
    }
    Output {
        status,
        stdout: stdout.join().expect("host stdout reader"),
        stderr,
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

/// The complete conversion: the final marker pair, the cut and every
/// post-cut step (`ADR-0384` decisions 10 to 13).
pub(crate) fn assert_converted(output: &Output) {
    assert!(output.status.success(), "{}", stderr(output));
    assert_eq!(stdout(output), CONVERTED, "{}", stderr(output));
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
