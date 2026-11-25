//! `ADR-0381` decision 11 at the store boundary: on a catalog V3 store an
//! old-format saga row, an old-format journal saga frame, and any `.sagalog`
//! are each the typed `IncompatibleFormat` carrying the closed remedy
//! `FormatRemedy::ConvertStorage`, which names the offline conversion
//! (`riffdbd --convert-storage`); never "not a saga" and never silently skipped.
// req: SGC-011

use super::*;
use riffdb_storage_api::{
    FormatRemedy, SagaAdmissionStorageOutcomeV1, SagaCoordinationRepository, StorageError,
    StorageErrorKind,
};

const FRAME_PATH: &str = "RIFFDB_SAGA_OLD_FORMAT_FRAME_PATH";

/// The saga every proof writes: no ledger, so its V1 and V2 encodings carry
/// the same facts.
fn saga() -> riffdb_types::StoredSagaInstanceV2 {
    super::saga_journal::saga_instance(riffdb_types::SagaRevision::first())
}

/// The refusal every old saga format on a catalog V3 store must give.
const CONVERT_STORAGE: Option<(StorageErrorKind, Option<FormatRemedy>)> = Some((
    StorageErrorKind::IncompatibleFormat,
    Some(FormatRemedy::ConvertStorage),
));

/// Opens `path` through the production startup path (structural evidence,
/// catalog validation, activation) and reads `saga_id`, returning the first
/// refusal's kind and remedy.
fn open_refusal(
    path: &Path,
    saga_id: riffdb_types::SagaId,
) -> Option<(StorageErrorKind, Option<FormatRemedy>)> {
    open_error(path, saga_id).map(|error| (error.kind(), error.remedy()))
}

fn open_error(path: &Path, saga_id: riffdb_types::SagaId) -> Option<StorageError> {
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
        Ok(StructuralOpenOutcome::Clean(opened)) => opened,
        Ok(StructuralOpenOutcome::MigrationRequired(_)) => {
            panic!("a current catalog V3 store needs no index migration")
        }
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
    ports.read_saga(saga_id).err()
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
            ports.admit_or_get_saga(&saga).unwrap(),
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
        CONVERT_STORAGE,
        "a V1 row on a catalog V3 store names the offline conversion"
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
    let _ = ports.admit_or_get_saga(&saga());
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
        CONVERT_STORAGE,
        "replaying a V1 saga frame on a catalog V3 store names the offline conversion"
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
        CONVERT_STORAGE,
        "a .sagalog on a catalog V3 store names the offline conversion"
    );
    // The operator-facing text names the conversion and nothing stored.
    let refusal = open_error(&path.0, saga().saga_id())
        .expect("refused")
        .to_string();
    assert!(
        refusal.contains("riffdbd --convert-storage <ALIAS>"),
        "{refusal}"
    );
    assert!(!refusal.contains(".sagalog"), "{refusal}");
}
