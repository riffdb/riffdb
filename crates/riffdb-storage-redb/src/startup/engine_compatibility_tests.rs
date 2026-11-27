#![cfg(test)]

//! Frozen predecessor-engine source and backup compatibility.

use super::*;

// req: REC-001, REC-002, REC-005
#[test]
fn frozen_engine_42_native_fixture_generation_child() {
    let Some(destination) = std::env::var_os("RIFFDB_ENGINE42_FIXTURE_DESTINATION") else {
        return;
    };
    assert!(include_str!("../../Cargo.toml").contains("version = \"=4.2.0\""));
    let source = TestDatabasePath::new("engine42-frozen-source");
    certify_clean_close(deployed_migration_store(&source, database_id(0x69)));
    let destination = PathBuf::from(destination);
    std::fs::create_dir(&destination).unwrap();
    let build = riffdb_storage_api::BackupBuildMetadataV1::new(
        "0.1.0",
        "engine42-adr0269",
        "rustc-test",
        1,
        Vec::new(),
    )
    .unwrap();
    riffdb_storage_api::OfflineBackupPersistencePort::create_offline_backup(
        &mut crate::backup::RedbOfflineBackup::bind(&source.0, destination.join("backup")),
        &build,
    )
    .unwrap();
    for entry in std::fs::read_dir(source.0.parent().unwrap()).unwrap() {
        let entry = entry.unwrap();
        assert!(entry.file_type().unwrap().is_file());
        std::fs::copy(entry.path(), destination.join(entry.file_name())).unwrap();
    }
}
