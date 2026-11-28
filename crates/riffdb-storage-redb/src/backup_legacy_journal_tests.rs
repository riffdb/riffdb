//! A legacy journal inside a backup is another release's format.
// req: AFC-009
use super::*;

/// `ADR-0407` decision 4 with `ADR-0399` decision 3: validating a backup
/// whose journal artifact is a legacy (pre-extent) journal, empty or not,
/// refuses with the typed unsupported-format refusal, not corrupt data.
#[test]
fn a_backup_legacy_journal_is_refused_as_an_earlier_release_format() {
    let database = DatabaseId::from_unix_milliseconds_and_random(29, [0x31; 10]).unwrap();
    let scope = crate::test_path::ScopedDirectory::new("backup-legacy-journal");
    for nonempty in [false, true] {
        let path = scope.join(if nonempty {
            "nonempty.riffjournal"
        } else {
            "empty.riffjournal"
        });
        let mut bytes = crate::journal::JournalFileHeader::new(database, None, [0; 32])
            .encode()
            .to_vec();
        if nonempty {
            bytes.extend_from_slice(&[0xA5; 64]);
        }
        fs::write(&path, bytes).unwrap();
        let error = validate_backup_journal(&path, database, None).unwrap_err();
        assert_eq!(
            error.kind(),
            StorageErrorKind::IncompatibleFormat,
            "nonempty={nonempty}"
        );
        assert_eq!(
            error.remedy(),
            Some(riffdb_storage_api::FormatRemedy::CreateNewDatabase)
        );
    }
}
