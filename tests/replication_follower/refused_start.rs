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

/// Every file and directory under the fixture root, with exact file bytes,
/// but the test kit's own bounded daemon log (and its rotated sibling),
/// which records every start, refused or not, and is not the node's.
pub(super) fn snapshot(root: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut entries = BTreeMap::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(&directory).unwrap() {
            let path = entry.unwrap().path();
            if path
                .file_name()
                .and_then(|file| file.to_str())
                .is_some_and(|file| file.contains(".stderr.log"))
            {
                continue;
            }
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

/// One frozen line of `fixtures/compatibility/<name>`: its target and bytes.
fn frozen(name: &str) -> Vec<(String, String, Vec<u8>)> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures/compatibility")
        .join(name);
    fs::read_to_string(path)
        .unwrap()
        .lines()
        .filter(|line| !line.starts_with('#') && !line.trim().is_empty())
        .map(|line| {
            let fields: Vec<&str> = line.split(' ').collect();
            let (identity, target, hex) = match fields.as_slice() {
                [identity, target, hex] => (*identity, *target, *hex),
                [hex] => ("", "", *hex),
                _ => panic!("malformed frozen line in {name}"),
            };
            let bytes = (0..hex.len())
                .step_by(2)
                .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap())
                .collect();
            (identity.to_owned(), target.to_owned(), bytes)
        })
        .collect()
}

/// Every row of every byte-keyed table, and the `meta` table, of a cleanly
/// closed store: its logical content, independent of engine page layout.
fn logical_content(path: &Path) -> BTreeMap<String, BTreeMap<Vec<u8>, Vec<u8>>> {
    use redb::{ReadableDatabase as _, ReadableTable as _, TableDefinition, TableHandle as _};
    let database = redb::ReadOnlyDatabase::open(path).unwrap();
    let read = database.begin_read().unwrap();
    let mut content = BTreeMap::new();
    for handle in read.list_tables().unwrap() {
        let name = handle.name().to_owned();
        let rows = if name == "meta" {
            let table = read
                .open_table(TableDefinition::<&str, &[u8]>::new(&name))
                .unwrap();
            table
                .iter()
                .unwrap()
                .map(|row| {
                    let (key, value) = row.unwrap();
                    (key.value().as_bytes().to_vec(), value.value().to_vec())
                })
                .collect()
        } else {
            let Ok(table) = read.open_table(TableDefinition::<&[u8], &[u8]>::new(&name)) else {
                continue;
            };
            table
                .iter()
                .unwrap()
                .map(|row| {
                    let (key, value) = row.unwrap();
                    (key.value().to_vec(), value.value().to_vec())
                })
                .collect()
        };
        content.insert(name, rows);
    }
    content
}

fn sibling(database: &Path, suffix: &str) -> PathBuf {
    let mut path = database.as_os_str().to_owned();
    path.push(suffix);
    PathBuf::from(path)
}

/// Starts `riffdbd` for `name` and returns its stderr once it exits; a daemon
/// that does not exit within the startup bound has opened the store.
pub(super) fn refused_stderr(fixture: &Fixture, name: &str) -> String {
    refused_stderr_in_mode(fixture, name, None)
}

/// As [`refused_stderr`], started with `--mode <mode>` when one is given.
pub(super) fn refused_stderr_in_mode(fixture: &Fixture, name: &str, mode: Option<&str>) -> String {
    use std::io::Read as _;
    use std::process::{Command, Stdio};
    let mut command = Command::new(env!("CARGO_BIN_EXE_riffdbd"));
    command
        .env_clear()
        .arg("--config")
        .arg(fixture.config(name));
    if let Some(mode) = mode {
        command.arg("--mode").arg(mode);
    }
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stderr = child.stderr.take().unwrap();
    let reader = std::thread::spawn(move || {
        let mut text = String::new();
        let _ = stderr.read_to_string(&mut text);
        text
    });
    let started = std::time::Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if started.elapsed() > STARTUP_TIMEOUT {
            let _ = child.kill();
            let _ = child.wait();
            panic!("riffdbd opened a store written by an earlier release");
        }
        // Bounded reaping of an external process, not test synchronisation.
        std::thread::sleep(std::time::Duration::from_millis(10));
    };
    let stderr = reader.join().unwrap();
    assert!(!status.success(), "riffdbd must exit non-zero: {stderr}");
    stderr
}

fn assert_unsupported_format(fixture: &Fixture, stderr: &str, case: &str) {
    for needle in [
        "RDB-FORMAT-0101",
        "unsupported_format",
        "action=create_new_database",
        "retained=",
        "binary=",
    ] {
        assert!(
            stderr.contains(needle),
            "{case}: the refusal must carry {needle:?}: {stderr}"
        );
    }
    let root = fixture.root().display().to_string();
    assert!(
        !stderr.contains(&root),
        "{case}: the refusal must name no path: {stderr}"
    );
}

/// ADR-0399 decisions 2, 3 and 8: a store written by v0.2.5 (epoch 1 writer
/// 5), by a main build (writer 1 or 2) or by no release (writer 3) is refused
/// at daemon start before any engine open; the release marker pair over a
/// store whose catalog origin is `V2ToV3` is refused after the ordinary open;
/// an earlier backup is refused before the restore target changes, and an
/// earlier archive destination before extension takes its inventory lock.
/// Every file in the data directory and backup root is unchanged each time.
// req: CVT-012, CVT-013
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_store_written_by_an_earlier_release_is_refused_at_startup_and_changes_nothing() {
    use redb::{ReadableTable as _, TableDefinition};
    use riffdb_storage_api::{
        ArchiveEncryptionPostureV1, BackupBuildMetadataV1, OfflineBackupPersistencePort as _,
        OfflineRestoreOverwritePolicyV1, OfflineRestorePersistencePort as _, StorageErrorKind,
    };
    let fixture = Fixture::new();
    stopped_populated_primary(&fixture).await;
    let database = fixture.database("primary");
    let fence = sibling(&database, ".riffdb-format-v1");
    let marker = sibling(&database, ".riffdb-format-v2");

    let release = frozen("release-format-markers-v1.hex");
    let written: Vec<(PathBuf, Vec<u8>)> = [&fence, &marker]
        .into_iter()
        .filter_map(|path| Some((path.clone(), fs::read(path).ok()?)))
        .collect();
    let earlier = frozen("earlier-formats-v1.hex");
    let earlier_bytes = |identity: &str| {
        earlier
            .iter()
            .find(|(name, _, _)| name == identity)
            .map(|(_, _, bytes)| bytes.clone())
            .unwrap()
    };

    // Earlier marker inventories, each alone beside the store.
    for (identity, target, bytes) in earlier.iter().filter(|(_, t, _)| t.starts_with('.')) {
        for (path, _) in &written {
            fs::remove_file(path).unwrap();
        }
        fs::write(sibling(&database, target), bytes).unwrap();
        let before = snapshot(fixture.root());
        let stderr = refused_stderr(&fixture, "primary");
        assert_unsupported_format(&fixture, &stderr, identity);
        assert_unchanged(&before, &snapshot(fixture.root()));
        fs::remove_file(sibling(&database, target)).unwrap();
        for (path, bytes) in &written {
            fs::write(path, bytes).unwrap();
        }
    }

    // An earlier backup, captured from this store under a main build's
    // marker, is refused before the restore target exists.
    let backups = fixture.root().join("primary-backups");
    let build = BackupBuildMetadataV1::new(
        "0.2.5",
        "0123456789abcdef",
        "rustc",
        1,
        vec!["cvt-012".to_owned()],
    )
    .unwrap();
    let earlier_backup = backups.join("earlier.backup");
    riffdb_storage_redb::create_compatible_backup_fixture(
        &database,
        &earlier_backup,
        &build,
        Some(decode_durable_format_marker(&earlier_bytes("main-writer-2")).unwrap()),
    )
    .unwrap();
    let target = fixture.root().join("restored");
    let before = snapshot(fixture.root());
    let refused = riffdb_storage_redb::RedbOfflineRestore::bind(&earlier_backup, &target)
        .restore_offline_backup(OfflineRestoreOverwritePolicyV1::ExplicitlyAllowDestructive)
        .expect_err("an earlier backup must be refused");
    assert_eq!(refused.kind(), StorageErrorKind::IncompatibleFormat);
    assert_eq!(
        refused.remedy().map(|remedy| remedy.as_str()),
        Some("create_new_database")
    );
    assert_unchanged(&before, &snapshot(fixture.root()));

    // An archive destination an earlier build wrote (its lineage binds
    // catalog V2) is refused before extension locks or recovers it.
    let release_backup = backups.join("release.backup");
    riffdb_storage_redb::RedbOfflineBackup::bind(&database, &release_backup)
        .create_offline_backup(&build)
        .unwrap();
    let archive = fixture.root().join("archive");
    fs::create_dir(&archive).unwrap();
    {
        use std::os::unix::fs::PermissionsExt as _;
        fs::set_permissions(&archive, fs::Permissions::from_mode(0o700)).unwrap();
    }
    fs::write(archive.join("inventory.lock"), b"").unwrap();
    fs::write(archive.join("CURRENT"), earlier_bytes("catalog-v2-archive")).unwrap();
    let before = snapshot(fixture.root());
    let refused =
        riffdb_storage_redb::RedbVerifiedArchiveBackup::open_and_open_archive_cancellable(
            &release_backup,
            &archive,
            ArchiveEncryptionPostureV1::Unencrypted,
            &std::sync::atomic::AtomicBool::new(false),
        )
        .err()
        .expect("an earlier archive destination must be refused");
    assert_eq!(format!("{refused:?}"), "Consumer(UnsupportedFormat)");
    assert_unchanged(&before, &snapshot(fixture.root()));

    // The release pair over a store whose catalog origin is `V2ToV3`, as a
    // main build's conversion left it: refused after the ordinary open.
    {
        let engine = redb::Database::open(&database).unwrap();
        let write = engine.begin_write().unwrap();
        {
            let mut audit = write
                .open_table(TableDefinition::<&[u8], &[u8]>::new("audit"))
                .unwrap();
            let key = [1, 0, 0, 0, 0, 0, 0, 0, 1];
            assert!(audit.get(key.as_slice()).unwrap().is_some());
            let origin = earlier_bytes("v2-to-v3-origin");
            audit.insert(key.as_slice(), origin.as_slice()).unwrap();
        }
        write.commit().unwrap();
    }
    for (path, _) in &written {
        fs::remove_file(path).unwrap();
    }
    fs::write(&fence, &release[0].2).unwrap();
    fs::write(&marker, &release[1].2).unwrap();
    // This refusal follows the ordinary repairing open (ADR-0399 decision 2):
    // the engine may rewrite its own header, so the store is compared by its
    // logical content and every other file, the markers included, by bytes.
    let mut before = snapshot(fixture.root());
    let logical = logical_content(&database);
    let store = database.strip_prefix(fixture.root()).unwrap().to_path_buf();
    let stderr = refused_stderr(&fixture, "primary");
    assert_unsupported_format(&fixture, &stderr, "v2-to-v3-origin");
    assert_eq!(logical_content(&database), logical);
    let mut after = snapshot(fixture.root());
    before.remove(&store);
    assert!(after.remove(&store).is_some());
    assert_unchanged(&before, &after);

    // CVT-013: the store this release wrote carried exactly its frozen pair.
    let pair: Vec<Vec<u8>> = release.into_iter().map(|(_, _, bytes)| bytes).collect();
    assert_eq!(
        written,
        vec![(fence, pair[0].clone()), (marker, pair[1].clone())]
    );
}

/// The diagnostic ADR-0401 decision 2 fixes for a store, backup or archive
/// written by a newer release.
const NEWER_RELEASE_DIAGNOSTIC: &str = "this database was written by a newer RiffDB release; run that release or a later one; this release changed nothing";

/// ADR-0401 decisions 1 and 2: a store whose v2 marker names a newer epoch,
/// or the same epoch and a newer writer, is refused at daemon start before
/// any engine open with `RDB-FORMAT-0101` `unsupported_format` and action
/// `use_newer_release`, naming both identities and never advising a new
/// database; an earlier writer of the same epoch keeps `create_new_database`.
/// An offline restore of a newer backup is refused the same way before its
/// target exists. Every file in the data directory and backup root is
/// unchanged each time.
// req: AFC-015, AFC-009, AFC-013
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_riffdbd_refuses_a_store_written_by_a_newer_release_naming_the_newer_release() {
    use riffdb_storage_api::{
        AlphaFormatEpoch, BackupBuildMetadataV1, DurableFormatWriter,
        OfflineRestoreOverwritePolicyV1, OfflineRestorePersistencePort as _, StorageErrorKind,
    };
    let fixture = Fixture::new();
    let (lineage, replication) = stopped_populated_primary(&fixture).await;
    let database = fixture.database("primary");
    let marker_path = sibling(&database, ".riffdb-format-v2");
    let release_marker = fs::read(&marker_path).unwrap();
    let current = decode_durable_format_marker(&release_marker).unwrap();
    let binary = current.identity();
    let marker = |epoch: u32, writer: u32| {
        DurableFormatMarker::new(
            AlphaFormatEpoch::new(epoch).unwrap(),
            current.physical_layout_version(),
            current.min_reader_version(),
            DurableFormatWriter::new(writer),
        )
    };
    let newer_epoch = marker(binary.epoch().get() + 1, 1);
    let newer_writer = marker(binary.epoch().get(), binary.writer().get() + 1);
    let earlier_writer = marker(binary.epoch().get(), binary.writer().get() - 1);
    let root = fixture.root().display().to_string();
    let binary_text = format!(
        "binary=alpha-{}.{}",
        binary.epoch().get(),
        binary.writer().get()
    );

    for (case, retained) in [("newer-epoch", newer_epoch), ("newer-writer", newer_writer)] {
        fs::write(&marker_path, encode_durable_format_marker(retained)).unwrap();
        let before = snapshot(fixture.root());
        let stderr = refused_stderr(&fixture, "primary");
        let retained_text = format!(
            "retained=alpha-{}.{}",
            retained.identity().epoch().get(),
            retained.identity().writer().get()
        );
        for needle in [
            "RDB-FORMAT-0101",
            "unsupported_format",
            "action=use_newer_release",
            "fix=run_the_newer_release_that_wrote_this_database",
            NEWER_RELEASE_DIAGNOSTIC,
            retained_text.as_str(),
            binary_text.as_str(),
        ] {
            assert!(
                stderr.contains(needle),
                "{case}: the refusal must carry {needle:?}: {stderr}"
            );
        }
        // The structured failure event names the remedy, fix and diagnostic.
        let event = stderr
            .lines()
            .find(|line| line.contains("RDB-LOG-0004"))
            .unwrap_or_else(|| panic!("{case}: no failure event: {stderr}"));
        for attribute in [
            r#""remedy":"use_newer_release""#.to_owned(),
            r#""fix":"run_the_newer_release_that_wrote_this_database""#.to_owned(),
            format!(r#""diagnostic":"{NEWER_RELEASE_DIAGNOSTIC}""#),
        ] {
            assert!(
                event.contains(&attribute),
                "{case}: the failure event lacks {attribute}: {event}"
            );
        }
        for forbidden in [
            "create_new_database",
            "create a new database",
            "create_a_new_database",
            root.as_str(),
        ] {
            assert!(
                !stderr.contains(forbidden),
                "{case}: the newer-release refusal names {forbidden:?}: {stderr}"
            );
        }
        assert_unchanged(&before, &snapshot(fixture.root()));
    }
    // The refusal creates nothing in an absent or empty backup root either.
    assert_refused_with_empty_backup_root(&fixture, "primary", None, "action=use_newer_release");

    // An earlier writer of the same epoch keeps its create_new_database remedy.
    fs::write(&marker_path, encode_durable_format_marker(earlier_writer)).unwrap();
    let before = snapshot(fixture.root());
    let stderr = refused_stderr(&fixture, "primary");
    assert_unsupported_format(&fixture, &stderr, "earlier-writer");
    assert!(!stderr.contains("use_newer_release"), "{stderr}");
    assert_unchanged(&before, &snapshot(fixture.root()));
    fs::write(&marker_path, &release_marker).unwrap();

    // An offline restore of a backup a newer release wrote refuses before
    // its target exists, naming the newer release and changing nothing. The
    // backups sit outside the daemon's backup root, which the final start
    // below inspects.
    let backups = fixture.root().join("newer-backups");
    fs::create_dir(&backups).unwrap();
    let build = BackupBuildMetadataV1::new(
        "0.4.0",
        "0123456789abcdef",
        "rustc",
        1,
        vec!["afc-015".to_owned()],
    )
    .unwrap();
    for (case, retained) in [("newer-epoch", newer_epoch), ("newer-writer", newer_writer)] {
        let newer_backup = backups.join(format!("{case}.backup"));
        riffdb_storage_redb::create_compatible_backup_fixture(
            &database,
            &newer_backup,
            &build,
            Some(retained),
        )
        .unwrap();
        let target = fixture.root().join(format!("restored-{case}"));
        let before = snapshot(fixture.root());
        let refused = riffdb_storage_redb::RedbOfflineRestore::bind(&newer_backup, &target)
            .restore_offline_backup(OfflineRestoreOverwritePolicyV1::ExplicitlyAllowDestructive)
            .expect_err("a newer backup must be refused");
        assert_eq!(
            refused.kind(),
            StorageErrorKind::IncompatibleFormat,
            "{case}"
        );
        assert_eq!(
            refused
                .remedy()
                .map(|remedy| (remedy.as_str(), remedy.fix())),
            Some((
                "use_newer_release",
                "run_the_newer_release_that_wrote_this_database"
            )),
            "{case}"
        );
        let text = refused.to_string();
        let retained_text = format!(
            "retained=alpha-{}.{}",
            retained.identity().epoch().get(),
            retained.identity().writer().get()
        );
        for needle in [
            "RDB-FORMAT-0101",
            "unsupported_format",
            NEWER_RELEASE_DIAGNOSTIC,
            retained_text.as_str(),
            binary_text.as_str(),
            "action=use_newer_release",
            "fix=run_the_newer_release_that_wrote_this_database",
        ] {
            assert!(
                text.contains(needle),
                "{case}: restore lacks {needle:?}: {text}"
            );
        }
        assert!(!text.contains("create a new database"), "{case}: {text}");
        assert!(!text.contains(root.as_str()), "{case}: {text}");
        assert!(!target.exists(), "{case}: the restore target was created");
        assert_unchanged(&before, &snapshot(fixture.root()));
    }

    // The store this release wrote still starts and serves.
    let mut primary = fixture.start("primary", None);
    drop(fixture.client("primary").await);

    // A configured follower decides the format before any role discovery or
    // receipt reconciliation, with the primary up and with it down, and
    // refuses with the same RDB-FORMAT-0101 line and event as a primary.
    fixture.configure_follower(lineage, &replication);
    let mut follower = fixture.start("follower", Some("follower"));
    stop(&mut follower);
    let follower_marker = sibling(&fixture.database("follower"), ".riffdb-format-v2");
    let follower_release = fs::read(&follower_marker).unwrap();
    // The running primary's own files are outside the follower's scope.
    let follower_scope = || {
        let mut entries = snapshot(fixture.root());
        entries.retain(|path, _| !path.to_string_lossy().starts_with("primary"));
        entries
    };
    for primary_up in [true, false] {
        if !primary_up {
            stop(&mut primary);
        }
        for (case, retained, newer) in [
            ("newer-epoch", newer_epoch, true),
            ("newer-writer", newer_writer, true),
            ("earlier-writer", earlier_writer, false),
        ] {
            let case = format!("follower {case} primary_up={primary_up}");
            fs::write(&follower_marker, encode_durable_format_marker(retained)).unwrap();
            let before = follower_scope();
            let stderr = refused_stderr_in_mode(&fixture, "follower", Some("follower"));
            let retained_text = format!(
                "retained=alpha-{}.{}",
                retained.identity().epoch().get(),
                retained.identity().writer().get()
            );
            let action = if newer {
                "action=use_newer_release"
            } else {
                "action=create_new_database"
            };
            for needle in [
                "RDB-FORMAT-0101",
                "unsupported_format",
                action,
                retained_text.as_str(),
                binary_text.as_str(),
            ] {
                assert!(
                    stderr.contains(needle),
                    "{case}: the refusal must carry {needle:?}: {stderr}"
                );
            }
            assert!(
                !stderr.contains("maintenance_storage") && !stderr.contains(root.as_str()),
                "{case}: {stderr}"
            );
            if newer {
                let event = stderr
                    .lines()
                    .find(|line| line.contains("RDB-LOG-0004"))
                    .unwrap_or_else(|| panic!("{case}: no failure event: {stderr}"));
                assert!(
                    event.contains(r#""remedy":"use_newer_release""#)
                        && event
                            .contains(r#""fix":"run_the_newer_release_that_wrote_this_database""#),
                    "{case}: {event}"
                );
                for forbidden in [
                    "create_new_database",
                    "create a new database",
                    "create_a_new_database",
                ] {
                    assert!(!stderr.contains(forbidden), "{case}: {stderr}");
                }
            } else {
                assert!(!stderr.contains("use_newer_release"), "{case}: {stderr}");
            }
            assert_unchanged(&before, &follower_scope());
        }
        if !primary_up {
            fs::write(&follower_marker, encode_durable_format_marker(newer_epoch)).unwrap();
            assert_refused_with_empty_backup_root(
                &fixture,
                "follower",
                Some("follower"),
                "action=use_newer_release",
            );
        }
    }
    fs::write(&follower_marker, &follower_release).unwrap();
}

/// Asserts `stderr` is the newer-release refusal of ADR-0401 decision 2, line
/// and failure event, naming `retained` and no other refusal or path.
fn assert_newer_release_refusal(
    fixture: &Fixture,
    stderr: &str,
    retained: DurableFormatMarker,
    case: &str,
) {
    let binary = decode_durable_format_marker(&frozen("release-format-markers-v1.hex")[1].2)
        .unwrap()
        .identity();
    let retained_text = format!(
        "retained=alpha-{}.{}",
        retained.identity().epoch().get(),
        retained.identity().writer().get()
    );
    let binary_text = format!(
        "binary=alpha-{}.{}",
        binary.epoch().get(),
        binary.writer().get()
    );
    for needle in [
        "RDB-FORMAT-0101",
        "unsupported_format",
        "action=use_newer_release",
        "fix=run_the_newer_release_that_wrote_this_database",
        NEWER_RELEASE_DIAGNOSTIC,
        retained_text.as_str(),
        binary_text.as_str(),
    ] {
        assert!(
            stderr.contains(needle),
            "{case}: the refusal must carry {needle:?}: {stderr}"
        );
    }
    let event = stderr
        .lines()
        .find(|line| line.contains("RDB-LOG-0004"))
        .unwrap_or_else(|| panic!("{case}: no failure event: {stderr}"));
    assert!(
        event.contains(r#""remedy":"use_newer_release""#),
        "{case}: {event}"
    );
    let root = fixture.root().display().to_string();
    for forbidden in [
        "create_new_database",
        "create a new database",
        "RDB-CONFIG-0001",
        "role_state_of_another_store",
        "not written for that store",
        "maintenance_storage",
        "kind=",
        root.as_str(),
    ] {
        assert!(
            !stderr.contains(forbidden),
            "{case}: the newer-release refusal names {forbidden:?}: {stderr}"
        );
    }
}

/// A marker the binary's epoch plus one wrote, otherwise the release's.
fn newer_epoch_marker(database: &Path) -> DurableFormatMarker {
    use riffdb_storage_api::{AlphaFormatEpoch, DurableFormatWriter};
    let current =
        decode_durable_format_marker(&fs::read(sibling(database, ".riffdb-format-v2")).unwrap())
            .unwrap();
    DurableFormatMarker::new(
        AlphaFormatEpoch::new(current.identity().epoch().get() + 1).unwrap(),
        current.physical_layout_version(),
        current.min_reader_version(),
        DurableFormatWriter::new(1),
    )
}

/// AFC-015 before role-state binding: the storage-format decision comes
/// first. A follower whose role state is bound to its store, whose marker a
/// newer release wrote, and whose engine that release changed so this
/// release's identity probe cannot read it, is refused as a newer store with
/// `use_newer_release`, not as a role state of another store. Every file in
/// the fixture root is unchanged.
// req: AFC-015, AFC-013
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bound_follower_whose_newer_engine_the_identity_probe_cannot_read_is_refused_as_newer() {
    use super::refused_cutover::Role;
    use super::store_instance::write_role_state;
    use std::io::{Seek as _, SeekFrom, Write as _};
    let fixture = Fixture::new();
    let (lineage, replication) = stopped_populated_primary(&fixture).await;
    let mut primary = fixture.start("primary", None);
    fixture.configure_follower(lineage, &replication);
    let mut follower = fixture.start("follower", Some("follower"));
    stop(&mut follower);
    stop(&mut primary);

    // The role state this follower's daemon persists, bound to its store.
    let store = fixture.database("follower");
    let identity = riffdb_storage_redb::probe_store_identity(&store)
        .unwrap()
        .and_then(|probed| probed.store_instance)
        .expect("a bootstrapped follower records its instance identity")
        .to_string();
    write_role_state(
        &fixture
            .data_directory("follower")
            .join("replication-role-state-v1.json"),
        &identity,
        &Role::AttachedFollower {
            endpoint: fixture.endpoint("primary"),
            server_name: "127.0.0.1".to_owned(),
            trust_root: fixture.root().join("ca.crt").display().to_string(),
            credential_file: fixture
                .root()
                .join("replication.token")
                .display()
                .to_string(),
            database: "default".to_owned(),
            database_id: lineage.database_id().to_string(),
            history_incarnation: lineage.history_incarnation(),
            leadership_epoch: lineage.leadership_epoch().get(),
            hold_id: "01010101010101010101010101010101".to_owned(),
            demoted_from: None,
        },
    );

    // A newer release's marker, and an engine header this release cannot
    // read: its identity probe fails while the marker decodes as newer.
    let newer = newer_epoch_marker(&store);
    fs::write(
        sibling(&store, ".riffdb-format-v2"),
        encode_durable_format_marker(newer),
    )
    .unwrap();
    {
        let mut engine = fs::OpenOptions::new().write(true).open(&store).unwrap();
        engine.seek(SeekFrom::Start(0)).unwrap();
        engine.write_all(&[0xa5; 16]).unwrap();
        engine.sync_all().unwrap();
    }
    assert!(
        riffdb_storage_redb::probe_store_identity(&store).is_err(),
        "the premise: this release's identity probe cannot read the newer engine"
    );

    let before = snapshot(fixture.root());
    let stderr = refused_stderr_in_mode(&fixture, "follower", Some("follower"));
    assert_newer_release_refusal(&fixture, &stderr, newer, "bound follower");
    assert_unchanged(&before, &snapshot(fixture.root()));
}

/// AFC-015 before demotion reconciliation: a data directory holding an
/// attachment intent from an interrupted demotion over a store a newer
/// release wrote is refused with `use_newer_release` before reconciliation
/// removes the intent, publishes the role file or acquires the store's
/// owner. The intent, the role file and every other file in the fixture root
/// are byte-identical, whether the demotion stopped before converting the
/// store or after publishing its target role.
// req: AFC-015, AFC-013
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_interrupted_demotion_over_a_newer_store_is_refused_before_reconciliation() {
    use super::refused_cutover::{ForgedDemotion, forge_interrupted_demotion};
    let fixture = Fixture::new();
    let (lineage, replication) = stopped_populated_primary(&fixture).await;
    let store = fixture.database("primary");
    let newer = newer_epoch_marker(&store);
    fs::write(
        sibling(&store, ".riffdb-format-v2"),
        encode_durable_format_marker(newer),
    )
    .unwrap();
    let directory = fixture.data_directory("primary");
    let intent = directory.join("replication-attachment-intent-v1.json");
    let role = directory.join("replication-role-state-v1.json");
    for role_published in [true, false] {
        let case = format!("role_published={role_published}");
        forge_interrupted_demotion(
            &fixture,
            lineage,
            &replication,
            &ForgedDemotion {
                fence_operation_id: "018f0000-0000-7000-8000-0000000000f1".to_owned(),
                registration_generation: 1,
                expected_handoff_sequence: 1,
                receipt_hex: "00".to_owned(),
                role_published,
            },
        );
        let (intent_bytes, role_bytes) = (fs::read(&intent).unwrap(), fs::read(&role).unwrap());
        let before = snapshot(fixture.root());
        let stderr = refused_stderr(&fixture, "primary");
        assert_newer_release_refusal(&fixture, &stderr, newer, &case);
        assert!(
            fs::read(&intent).ok() == Some(intent_bytes),
            "{case}: the attachment intent was removed or rewritten: {stderr}"
        );
        assert!(
            fs::read(&role).ok() == Some(role_bytes),
            "{case}: the role file was removed or rewritten: {stderr}"
        );
        assert_unchanged(&before, &snapshot(fixture.root()));
        for forged in [&intent, &role, &fixture.root().join("successor.token")] {
            fs::remove_file(forged).unwrap();
        }
    }
}

/// Starts `name` with its backup root moved aside, first absent and then an
/// existing empty directory, and asserts the refused start changes nothing
/// under the fixture root: the backup root stays absent, or stays empty.
fn assert_refused_with_empty_backup_root(
    fixture: &Fixture,
    name: &str,
    mode: Option<&str>,
    needle: &str,
) {
    let backups = fixture.root().join(format!("{name}-backups"));
    let aside = fixture.root().join(format!("{name}-backups-aside"));
    fs::rename(&backups, &aside).unwrap();
    for existing in [false, true] {
        if existing {
            fs::create_dir(&backups).unwrap();
        }
        let before = snapshot(fixture.root());
        let stderr = refused_stderr_in_mode(fixture, name, mode);
        assert!(
            stderr.contains("RDB-FORMAT-0101") && stderr.contains(needle),
            "{name} backup root existing={existing}: {stderr}"
        );
        assert_unchanged(&before, &snapshot(fixture.root()));
        assert_eq!(backups.exists(), existing, "{name} existing={existing}");
        if existing {
            fs::remove_dir(&backups).unwrap();
        }
    }
    fs::rename(&aside, &backups).unwrap();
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

/// AFC-015 on an inventory reload: a database added to a running
/// multi-database server whose store a newer release wrote is refused with
/// `use_newer_release` before its role state is bound, even when a role state
/// of another store lies beside it. The reload is rejected, the daemon keeps
/// running its previous inventory, and the added store, its data directory
/// and its backup root are byte-identical.
// req: AFC-015, AFC-013
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_newer_store_added_by_reload_is_refused_as_newer_before_role_binding() {
    use super::refused_cutover::Role;
    use super::store_instance::{FOLLOWER_IDENTITY, write_role_state_for};
    use std::io::{BufRead as _, BufReader};
    use std::process::{Command, Stdio};
    use std::sync::mpsc;

    let fixture = Fixture::new();
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let store = fixture.database("primary");
    let probed = riffdb_storage_redb::probe_store_identity(&store)
        .unwrap()
        .expect("an initialized store");
    // A role state of another store of this database, beside the added store.
    write_role_state_for(
        &fixture
            .data_directory("primary")
            .join("beta-replication-role-state-v1.json"),
        "beta",
        FOLLOWER_IDENTITY,
        &Role::Primary {
            database_id: probed.database_id.to_string(),
            history_incarnation: 1,
            leadership_epoch: 1,
        },
    );
    let newer = newer_epoch_marker(&store);
    fs::write(
        sibling(&store, ".riffdb-format-v2"),
        encode_durable_format_marker(newer),
    )
    .unwrap();

    // A running multi-database server serving `alpha` alone.
    let root = fixture.root();
    fs::create_dir(root.join("alpha")).unwrap();
    fs::create_dir(root.join("alpha-backups")).unwrap();
    let endpoint = fixture.endpoint("follower");
    let port = endpoint.rsplit(':').next().unwrap();
    let database = |alias: &str, path: &Path, backups: &Path| {
        format!(
            "[databases.{alias}]\npath = {path:?}\nbackup_root = {backups:?}\n\
             environment = \"replication-test\"\n"
        )
    };
    let server = format!(
        "[server]\naudience = \"replication-process-test\"\n\
         capability_keys = {:?}\nidempotency_keys = {:?}\n\
         [server.application_listener]\nmode = \"direct_tls\"\n\
         listen = \"127.0.0.1:{port}\"\npublic_endpoint = {endpoint:?}\n\
         certificate_chain = {:?}\nprivate_key = {:?}\n",
        root.join("capability.keys"),
        root.join("idempotency.keys"),
        root.join("tls.crt"),
        root.join("tls.key"),
    );
    let alpha = database(
        "alpha",
        &root.join("alpha").join("alpha.redb"),
        &root.join("alpha-backups"),
    );
    let config = root.join("reload.toml");
    fs::write(&config, format!("{server}{alpha}")).unwrap();
    let mut daemon = Command::new(env!("CARGO_BIN_EXE_riffdbd"))
        .env_clear()
        .arg("--config")
        .arg(&config)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let (lines, received) = mpsc::channel::<String>();
    let stdout = BufReader::new(daemon.stdout.take().unwrap());
    let stdout_lines = lines.clone();
    std::thread::spawn(move || {
        for line in stdout.lines().map_while(Result::ok) {
            let _ = stdout_lines.send(line);
        }
    });
    let stderr = BufReader::new(daemon.stderr.take().unwrap());
    std::thread::spawn(move || {
        for line in stderr.lines().map_while(Result::ok) {
            let _ = lines.send(line);
        }
    });
    let next_matching = |needle: &str| {
        let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
        let mut seen = Vec::new();
        loop {
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            match received.recv_timeout(left) {
                Ok(line) if line.contains(needle) => return line,
                Ok(line) => seen.push(line),
                Err(_) => panic!("no {needle:?} line: {seen:#?}"),
            }
        }
    };
    next_matching("riffdbd-ready-v1\t");

    // The reload adds `beta` over the newer store.
    let before = snapshot(&fixture.data_directory("primary"));
    let backups_before = snapshot(&root.join("primary-backups"));
    let beta = database("beta", &store, &root.join("primary-backups"));
    let staged = root.join("reload.toml.next");
    fs::write(&staged, format!("{server}{alpha}{beta}")).unwrap();
    fs::rename(&staged, &config).unwrap();
    let event = next_matching("RDB-LOG-0101");

    let binary = decode_durable_format_marker(&frozen("release-format-markers-v1.hex")[1].2)
        .unwrap()
        .identity();
    for needle in [
        r#""cause":"unsupported_format""#.to_owned(),
        // The record names the added database it refused.
        r#""database_alias":"beta""#.to_owned(),
        r#""remedy":"use_newer_release""#.to_owned(),
        r#""fix":"run_the_newer_release_that_wrote_this_database""#.to_owned(),
        "RDB-FORMAT-0101".to_owned(),
        format!(
            "retained=alpha-{}.{}",
            newer.identity().epoch().get(),
            newer.identity().writer().get()
        ),
        format!(
            "binary=alpha-{}.{}",
            binary.epoch().get(),
            binary.writer().get()
        ),
    ] {
        assert!(
            event.contains(&needle),
            "the reload refusal must carry {needle}: {event}"
        );
    }
    let root_text = root.display().to_string();
    for forbidden in [
        "role_state_of_another_store",
        "provisioning_failed",
        "create_new_database",
        root_text.as_str(),
    ] {
        assert!(
            !event.contains(forbidden),
            "the reload refusal names {forbidden:?}: {event}"
        );
    }
    assert_unchanged(&before, &snapshot(&fixture.data_directory("primary")));
    assert_unchanged(&backups_before, &snapshot(&root.join("primary-backups")));

    // The rejected reload leaves the daemon running its previous inventory.
    assert!(
        daemon.try_wait().unwrap().is_none(),
        "the reload must not stop the daemon"
    );
    drop(daemon.stdin.take());
    let _ = daemon.kill();
    let _ = daemon.wait();
}
