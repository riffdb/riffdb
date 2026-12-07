//! `ADR-0381` decision 11 at the store boundary: on a catalog V3 store an
//! old-format saga row, an old-format journal saga frame, and any `.sagalog`
//! are each the typed `IncompatibleFormat` carrying the closed remedy
//! `FormatRemedy::CreateNewDatabase` (`ADR-0399` decision 3) and the cause
//! `FormatRefusalCause::EarlierSagaEncoding`; never "not a saga", never the
//! origin refusal, and never silently skipped.
// req: SGC-011

use super::*;
use riffdb_storage_api::{
    FormatRefusalCause, FormatRemedy, SagaAdmissionStorageOutcomeV1, SagaCoordinationRepository,
    StorageError, StorageErrorKind,
};

const FRAME_PATH: &str = "RIFFDB_SAGA_OLD_FORMAT_FRAME_PATH";
const DIRTY_ROW_PATH: &str = "RIFFDB_SAGA_OLD_FORMAT_DIRTY_ROW_PATH";

/// The saga every proof writes: no ledger, so its V1 and V2 encodings carry
/// the same facts.
fn saga() -> riffdb_types::StoredSagaInstanceV2 {
    super::saga_journal::saga_instance(riffdb_types::SagaRevision::first())
}

/// The refusal every old saga format on a catalog V3 store must give.
type Refusal = (
    StorageErrorKind,
    Option<FormatRemedy>,
    Option<FormatRefusalCause>,
);
const UNSUPPORTED_FORMAT: Option<Refusal> = Some((
    StorageErrorKind::IncompatibleFormat,
    Some(FormatRemedy::CreateNewDatabase),
    Some(FormatRefusalCause::EarlierSagaEncoding),
));

/// Opens `path` through the production startup path (structural evidence,
/// catalog validation, activation) and reads `saga_id`, returning the first
/// refusal's kind and remedy.
fn open_refusal(path: &Path, saga_id: riffdb_types::SagaId) -> Option<Refusal> {
    open_error(path, Some(saga_id)).map(|error| refusal(&error))
}

fn refusal(error: &StorageError) -> Refusal {
    (error.kind(), error.remedy(), error.format_cause())
}

/// The refusal of the startup structural scan alone: open, structural
/// evidence, catalog validation and activation, with no saga read.
fn startup_refusal(path: &Path) -> Option<Refusal> {
    open_error(path, None).map(|error| refusal(&error))
}

fn open_error(path: &Path, saga_id: Option<riffdb_types::SagaId>) -> Option<StorageError> {
    let digest_key = DigestKeyId::new(1).expect("digest key ID");
    let inputs = StartupValidationInputs::new(
        Timestamp::new(1_700_000_000, 0).expect("startup timestamp"),
        ReadableCapabilityDigestInventory::new(vec![ReadableDigestKey::v1(digest_key)])
            .expect("capability digest inventory"),
        ReadableIdempotencyDigestInventory::new(vec![ReadableDigestKey::v1(digest_key)])
            .expect("idempotency digest inventory"),
    );
    let store = match RedbStore::open(path) {
        Ok(store) => store,
        Err(error) => return Some(error),
    };
    let mut session = match store.begin_structural_evidence(inputs) {
        Ok(session) => session,
        Err(error) => return Some(error),
    };
    let limit = EvidencePageLimit::new(64).expect("page limit");
    let mut cursor =
        StructuralEvidenceCursor::start(session.database_id(), session.open_session_id());
    let end = loop {
        match session.read_structural_evidence(cursor, limit) {
            Ok(StructuralEvidencePage::Page { next, .. }) => cursor = next,
            Ok(StructuralEvidencePage::ExactEnd(end)) => break end,
            Err(error) => return Some(error),
        }
    };
    let (_, historical) = validate_catalog_history(&mut session)
        .expect("the catalog history itself is current")
        .into_parts();
    let opened = match session.finish(end, historical) {
        Ok(opened) => opened,
        Err(error) => return Some(error),
    };
    let (_, _, _, dormant) = opened.into_parts();
    let ports = match dormant.into_operational_after_catalog_validation() {
        Ok(ports) => ports,
        Err(error) => return Some(error),
    };
    if let Err(error) = ports.wait_for_exact_locator_fixture_completion() {
        return Some(error);
    }
    saga_id.and_then(|saga_id| ports.read_saga(saga_id).err())
}

/// The stored saga row bytes, read straight from the engine.
fn stored_row(path: &Path, saga_id: riffdb_types::SagaId) -> Option<Vec<u8>> {
    let database = Database::open(path).unwrap();
    let read = database.begin_read().unwrap();
    let table = read
        .open_table(TableDefinition::<&[u8], &[u8]>::new(
            N::ApplicationInstallationCampaigns.table(),
        ))
        .unwrap();
    table
        .get(saga_id.as_bytes().as_slice())
        .unwrap()
        .map(|value| value.value().to_vec())
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}

#[test]
fn an_old_format_saga_row_on_a_catalog_v3_store_is_the_typed_format_error() {
    let path = TestDatabasePath::new("saga-old-format-row");
    install_fixture(&path.0);
    let saga = saga();
    {
        let ports = open_operational_completed_fixture(RedbStore::open(&path.0).unwrap());
        // The row a catalog V2 binary writes.
        assert!(ports.write_legacy_saga_rows_for_test());
        assert!(matches!(
            ports
                .admit_or_get_saga(&saga, riffdb_types::FieldId::new(1).unwrap())
                .unwrap(),
            SagaAdmissionStorageOutcomeV1::Admitted(_)
        ));
        ports
            .shared_ports()
            .flush_journal_checkpoint_for_online_cutover()
            .unwrap();
    }
    let row = stored_row(&path.0, saga.saga_id()).expect("the checkpoint folded the row");
    assert!(contains(&row, b"riffdb.saga.instance/v1"));
    assert!(!contains(&row, b"riffdb.saga.instance/v2"));
    assert_eq!(
        open_refusal(&path.0, saga.saga_id()),
        UNSUPPORTED_FORMAT,
        "a V1 row on a catalog V3 store is the typed format refusal"
    );
}

#[test]
fn saga_old_format_frame_crash_child() {
    let Some(path) = std::env::var_os(FRAME_PATH) else {
        return;
    };
    let path = PathBuf::from(path);
    let ports = open_operational_completed_fixture(
        RedbStore::open_with_test_controller(
            &path,
            RedbTestController::abort_after_commit(
                RedbTestOperation::ApplicationInstallationCampaign,
            ),
        )
        .unwrap(),
    );
    assert!(ports.write_legacy_saga_rows_for_test());
    let _ = ports.admit_or_get_saga(&saga(), riffdb_types::FieldId::new(1).unwrap());
    panic!("the armed crash after the journal commit did not run");
}

#[test]
fn an_old_format_journal_saga_frame_on_a_catalog_v3_store_is_the_typed_format_error() {
    let path = TestDatabasePath::new("saga-old-format-frame");
    install_fixture(&path.0);
    let child = Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("v3_command_receipts::saga_old_format::saga_old_format_frame_crash_child")
        .env(FRAME_PATH, &path.0)
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_child_aborted(child.status, "old-format frame");
    let saga = saga();
    assert!(
        stored_row(&path.0, saga.saga_id()).is_none(),
        "the V1 row exists only in the journal frame"
    );
    assert_eq!(
        open_refusal(&path.0, saga.saga_id()),
        UNSUPPORTED_FORMAT,
        "replaying a V1 saga frame on a catalog V3 store is the typed format refusal"
    );
}

#[test]
fn a_sagalog_beside_a_catalog_v3_store_is_the_typed_format_error() {
    let path = TestDatabasePath::new("saga-old-format-log");
    install_fixture(&path.0);
    let mut log = path.0.as_os_str().to_os_string();
    log.push(".sagalog");
    // Any log: no release writes one, so its presence alone is refused.
    std::fs::write(PathBuf::from(log), b"RDBSAGA1").unwrap();
    assert_eq!(
        open_refusal(&path.0, saga().saga_id()),
        UNSUPPORTED_FORMAT,
        "a .sagalog on a catalog V3 store is the typed format refusal"
    );
    // The operator-facing text names the remedy and nothing stored.
    let refusal = open_error(&path.0, Some(saga().saga_id()))
        .expect("refused")
        .to_string();
    assert!(refusal.contains("create a new database"), "{refusal}");
    assert!(!refusal.contains(".sagalog"), "{refusal}");
}

#[test]
fn saga_old_format_dirty_row_crash_child() {
    let Some(path) = std::env::var_os(DIRTY_ROW_PATH) else {
        return;
    };
    let ports = open_operational_completed_fixture(RedbStore::open(Path::new(&path)).unwrap());
    assert!(ports.write_legacy_saga_rows_for_test());
    assert!(matches!(
        ports
            .admit_or_get_saga(&saga(), riffdb_types::FieldId::new(1).unwrap())
            .unwrap(),
        SagaAdmissionStorageOutcomeV1::Admitted(_)
    ));
    ports
        .shared_ports()
        .flush_journal_checkpoint_for_online_cutover()
        .unwrap();
    // No clean close: the next open runs the full structural scan.
    std::process::abort();
}

/// A clean close or a verified checkpoint lets the next start skip the
/// campaign table, so the V1 row above is refused at its first read. When
/// the start falls back to full validation (a crash, then a checkpoint it must
/// ignore) the structural scan reads every campaign row and must itself give
/// the format refusal and its remedy, before any saga is read.
#[test]
fn an_old_format_saga_row_after_a_crash_is_refused_by_the_startup_scan() {
    let path = TestDatabasePath::new("saga-old-format-dirty-row");
    install_fixture(&path.0);
    let child = Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("v3_command_receipts::saga_old_format::saga_old_format_dirty_row_crash_child")
        .env(DIRTY_ROW_PATH, &path.0)
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_child_aborted(child.status, "dirty old-format row");
    let row = stored_row(&path.0, saga().saga_id()).expect("the checkpoint folded the row");
    assert!(contains(&row, b"riffdb.saga.instance/v1"));
    // A checkpoint the startup must ignore (fail closed) makes it walk every
    // table, the campaign table included.
    rewrite_checkpoint(&path.0, |original| {
        riffdb_storage_api::StoredValidatedPrefixCheckpointV1::new(
            original.database_id(),
            original.history_incarnation(),
            riffdb_types::SchemaHash::from_bytes([0x5c; 32]),
            original.checkpoint_commit_sequence(),
            original.audit_sequence_bound(),
            original.counts(),
            original.entity_chain_fingerprint(),
            original.retained(),
            original.previous_checkpoint_hash(),
            0,
        )
        .expect("rehash wrong digest")
    });
    assert_eq!(
        startup_refusal(&path.0),
        UNSUPPORTED_FORMAT,
        "the startup structural scan is the typed format refusal"
    );
}
