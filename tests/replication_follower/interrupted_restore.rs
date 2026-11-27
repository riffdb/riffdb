//! A restore of this release's own store cut after the target's fence and
//! before its v2 marker leaves a partial marker pair this release wrote. The
//! daemon refuses it as an ambiguous inventory, names a rerun or operator
//! review, never another release or a new database, and changes nothing; the
//! rerun publishes the pair and the daemon serves (`ADR-0399` decision 2,
//! AFC-003).
use super::refused_start::{assert_unchanged, refused_stderr, snapshot};
use super::support::*;
use riffdb_storage_api::{
    BackupBuildMetadataV1, OfflineBackupPersistencePort as _, OfflineRestoreOverwritePolicyV1,
    OfflineRestorePersistencePort as _, OfflineRestoreResultV1,
};
use std::fs;
use std::path::{Path, PathBuf};

fn sibling(database: &Path, suffix: &str) -> PathBuf {
    let mut path = database.as_os_str().to_owned();
    path.push(suffix);
    PathBuf::from(path)
}

// req: AFC-003, AFC-013, CVT-013
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_interrupted_restore_of_this_release_is_ambiguous_and_its_rerun_serves() {
    let fixture = Fixture::new();
    // Offline restore publishes the backup's artifact under its fixed name,
    // so the daemon is configured with that name.
    let directory = fixture.data_directory("primary");
    let database = directory.join("database.redb");
    let configured = format!("database = {:?}", fixture.database("primary"));
    let document = fs::read_to_string(fixture.config("primary")).unwrap();
    assert!(document.contains(&configured));
    fs::write(
        fixture.config("primary"),
        document.replace(&configured, &format!("database = {database:?}")),
    )
    .unwrap();
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);

    let backup = fixture.root().join("offline.backup");
    let build = BackupBuildMetadataV1::new(
        "0.3.0",
        "0123456789abcdef",
        "rustc",
        1,
        vec!["afc-003".to_owned()],
    )
    .unwrap();
    riffdb_storage_redb::RedbOfflineBackup::bind(&database, &backup)
        .create_offline_backup(&build)
        .unwrap();
    let restore = || {
        let restored = riffdb_storage_redb::RedbOfflineRestore::bind(&backup, &directory)
            .restore_offline_backup(OfflineRestoreOverwritePolicyV1::ExplicitlyAllowDestructive)
            .unwrap();
        assert!(matches!(restored, OfflineRestoreResultV1::Restored { .. }));
    };
    restore();
    let fence = sibling(&database, ".riffdb-format-v1");
    let marker = sibling(&database, ".riffdb-format-v2");
    assert!(fence.is_file() && marker.is_file());

    // The cut: restore removed the target's pair, published the restored
    // database and journal, wrote this release's fence and stopped before
    // renaming its staged v2 marker into place. No hook exists at that edge,
    // so the inventory it leaves is constructed: the restored store and its
    // fence, without the v2 marker.
    fs::remove_file(&marker).unwrap();
    let before = snapshot(fixture.root());
    let stderr = refused_stderr(&fixture, "primary");
    for needle in [
        "RDB-FORMAT-0101",
        "ambiguous",
        "rerun the interrupted restore",
        "no data was changed",
    ] {
        assert!(
            stderr.contains(needle),
            "refusal lacks {needle:?}: {stderr}"
        );
    }
    for forbidden in [
        "unsupported_format",
        "another release",
        "create_new_database",
        "create a new database",
    ] {
        assert!(
            !stderr.contains(forbidden),
            "this release's own interrupted restore named {forbidden:?}: {stderr}"
        );
    }
    let root = fixture.root().display().to_string();
    assert!(
        !stderr.contains(&root),
        "the refusal names a path: {stderr}"
    );
    assert_unchanged(&before, &snapshot(fixture.root()));

    // The rerun publishes the pair, and the daemon opens and serves the store.
    restore();
    assert!(fence.is_file() && marker.is_file());
    let mut primary = fixture.start("primary", None);
    drop(fixture.client("primary").await);
    stop(&mut primary);
}
