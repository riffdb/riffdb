//! Root validation never accepts mixed-catalog or revision-1 roots.
// req: REP-003, REP-005, REC-001, STO-012
use super::*;
use riffdb_storage_api::AuthoritativeStateCatalogV2;

/// `lineage()` under the reserved catalog V2: a checksum-valid foreign root.
fn successor_lineage() -> ChangelogLineageV3 {
    let original = lineage();
    ChangelogLineageV3::new_with_catalog(
        original.database_id(),
        original.history_incarnation(),
        original.leadership_epoch(),
        AuthoritativeStateCatalogV2.digest(),
    )
    .unwrap()
}

#[test]
fn root_validation_rejects_checksum_valid_history_with_different_catalog_without_writes() {
    let root = crate::test_path::ScopedDirectory::new("v3-substituted-root-catalog");
    let path = root.join("database.redb");
    let (store, history) = fresh(&path);
    let database: &Database = &store.shared.database;
    let foreign = ChangelogHistoryStateV3::new_unstepped_for_test(
        successor_lineage(),
        history.anchor(),
        history.tail(),
        history.minimum_resume(),
    )
    .unwrap();
    let write = database.begin_write().unwrap();
    write
        .open_table(META)
        .unwrap()
        .insert(
            key(N::ChangelogHistoryState).unwrap(),
            encode_changelog_history_state_v3(foreign)
                .unwrap()
                .as_bytes(),
        )
        .unwrap();
    write.commit().unwrap();
    let before = metadata(database);
    let check = |database: &Database| {
        let read = database.begin_read().unwrap();
        assert_eq!(
            crate::changelog_v3_roots::read_checkpoint_roots(&read)
                .unwrap_err()
                .kind(),
            StorageErrorKind::CorruptData,
        );
        assert!(crate::changelog_v3_roots::validate_retained_history(&read).is_err());
        drop(read);
        let write = database.begin_write().unwrap();
        assert!(crate::changelog_v3_roots::read_checkpoint_roots_for_write(&write).is_err());
        assert!(crate::changelog_v3_roots::validate_retained_history_for_write(&write).is_err());
        write.abort().unwrap();
        assert_eq!(metadata(database), before);
    };
    check(database);
    drop(store);
    check(&Database::open(&path).unwrap());
}

fn successor_admission_vectors() -> Vec<Vec<u8>> {
    let mut values = include_str!("../../../fixtures/replication/primary-fence-v1.hex")
        .lines()
        .filter_map(|line| {
            let (name, hex) = line.split_once(' ')?;
            matches!(name, "active" | "fenced").then(|| {
                hex.as_bytes()
                    .chunks_exact(2)
                    .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
                    .collect()
            })
        })
        .collect::<Vec<_>>();
    assert_eq!(values.len(), 2);
    values.push(vec![0xff]);
    values
}

#[test]
fn v3_roots_refuse_revision_one_or_malformed_admission_evidence() {
    let admission_key = riffdb_storage_api::AuthoritativeNamespaceV2::ReplicationPrimaryAdmission
        .metadata_key()
        .unwrap();
    for bytes in successor_admission_vectors() {
        let root = crate::test_path::ScopedDirectory::new("v3-root-stray-admission");
        let path = root.join("database.redb");
        let (store, _history) = fresh(&path);
        let database: &Database = &store.shared.database;
        let write = database.begin_write().unwrap();
        write
            .open_table(META)
            .unwrap()
            .insert(admission_key, bytes.as_slice())
            .unwrap();
        write.commit().unwrap();
        let before = metadata(database);
        let check = |database: &Database| {
            let read = database.begin_read().unwrap();
            assert_eq!(
                crate::changelog_v3_roots::read_checkpoint_roots(&read)
                    .unwrap_err()
                    .kind(),
                StorageErrorKind::CorruptData
            );
            assert!(crate::changelog_v3_roots::validate_retained_history(&read).is_err());
            drop(read);
            let write = database.begin_write().unwrap();
            assert!(crate::changelog_v3_roots::read_checkpoint_roots_for_write(&write).is_err());
            assert!(
                crate::changelog_v3_roots::validate_retained_history_for_write(&write).is_err()
            );
            write.abort().unwrap();
            assert_eq!(metadata(database), before);
        };
        check(database);
        drop(store);
        check(&Database::open(&path).unwrap());
    }
}
