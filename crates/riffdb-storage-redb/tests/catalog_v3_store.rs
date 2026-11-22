#![forbid(unsafe_code)]
//! ADR-0384 decision 6: store creation through `initialize_database` uses the
//! recipe this build compiles. The catalog V3 leg creates only catalog V3
//! stores, and a default build creates only catalog V2 stores.
// req: CVT-001

use riffdb_catalog::CatalogHistoryOutcome;
use riffdb_storage_api::{
    AuthoritativeStateCatalogV2, AuthoritativeStateCatalogV3, DatabaseIdentityProbe,
    DatabaseIdentityProbePort, DatabaseInitializationPort, DatabaseInitializationResult,
    EvidencePageLimit, ReadableCapabilityDigestInventory, ReadableDigestKey,
    ReadableIdempotencyDigestInventory, ReplicationPrimaryAdmissionReadPort,
    StartupValidationInputs, StructuralEvidenceCursor, StructuralEvidenceOpen,
    StructuralEvidencePage, StructuralEvidenceSession, StructuralOpenOutcome,
};
use riffdb_storage_redb::{CATALOG_V3_LEG, RedbOperationalPorts, RedbStore};
use riffdb_types::{DatabaseId, DigestKeyId, Timestamp};

fn database_id(fill: u8) -> DatabaseId {
    DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [fill; 10])
        .expect("database ID")
}

fn expected_catalog() -> [u8; 32] {
    if CATALOG_V3_LEG {
        AuthoritativeStateCatalogV3.digest()
    } else {
        AuthoritativeStateCatalogV2.digest()
    }
}

fn open_operational(store: RedbStore) -> RedbOperationalPorts {
    let key = ReadableDigestKey::v1(DigestKeyId::new(1).expect("digest key ID"));
    let inputs = StartupValidationInputs::new(
        Timestamp::new(1_700_000_000, 0).expect("startup timestamp"),
        ReadableCapabilityDigestInventory::new(vec![key]).expect("capability digest inventory"),
        ReadableIdempotencyDigestInventory::new(vec![key]).expect("idempotency digest inventory"),
    );
    let mut session = store
        .begin_structural_evidence(inputs)
        .expect("begin structural evidence");
    let limit = EvidencePageLimit::new(64).expect("page limit");
    let mut cursor =
        StructuralEvidenceCursor::start(session.database_id(), session.open_session_id());
    let structural_end = loop {
        match session
            .read_structural_evidence(cursor, limit)
            .expect("read structural evidence")
        {
            StructuralEvidencePage::Page { findings, next, .. } => {
                assert!(findings.is_empty(), "fresh store findings: {findings:?}");
                cursor = next;
            }
            StructuralEvidencePage::ExactEnd(end) => break end,
        }
    };
    let (catalog, historical_end) = session
        .validate_startup_catalog_history()
        .expect("catalog history validates")
        .into_parts();
    assert!(matches!(catalog, CatalogHistoryOutcome::Ready(_)));
    let StructuralOpenOutcome::Clean(opened) = session
        .finish(structural_end, historical_end)
        .expect("finish structural evidence")
    else {
        panic!("a fresh store opens clean");
    };
    let (_, _, _, dormant) = opened.into_parts();
    dormant
        .into_operational_after_catalog_validation()
        .expect("operational ports")
}

#[test]
fn catalog_v3_leg_initialization_creates_only_catalog_v3_stores() {
    let scope = tempfile::TempDir::new().expect("scratch directory");
    for seed in [0x31_u8, 0x32] {
        let path = scope.path().join(format!("store-{seed}.redb"));
        let mut store = RedbStore::open(&path).expect("open new store");
        assert_eq!(
            store.probe_database_identity().expect("probe"),
            DatabaseIdentityProbe::NeedsInitialization
        );
        assert_eq!(
            store
                .initialize_database(database_id(seed))
                .expect("initialize"),
            DatabaseInitializationResult::Installed(database_id(seed))
        );
        let ports = open_operational(store);
        let admission = ports
            .read_replication_primary_admission()
            .expect("checked source admission");
        assert_eq!(admission.lineage().catalog_digest(), expected_catalog());
        assert_eq!(admission.lineage().database_id(), database_id(seed));
        assert!(admission.fence().is_none());
        drop(ports);

        // Reopen through catalog validation: the created catalog is retained.
        let ports = open_operational(RedbStore::open(&path).expect("reopen"));
        assert_eq!(
            ports
                .read_replication_primary_admission()
                .expect("admission after reopen")
                .lineage()
                .catalog_digest(),
            expected_catalog()
        );
    }
}

#[test]
fn a_losing_initialization_observes_the_durable_winner_without_rewriting_it() {
    let scope = tempfile::TempDir::new().expect("scratch directory");
    let path = scope.path().join("store.redb");
    let winner = database_id(0x41);
    let loser = database_id(0x42);
    let mut first = RedbStore::open(&path).expect("open new store");
    assert_eq!(
        first.initialize_database(winner).expect("winner"),
        DatabaseInitializationResult::Installed(winner)
    );
    drop(first);
    let mut second = RedbStore::open(&path).expect("reopen");
    assert_eq!(
        second.initialize_database(loser).expect("loser rechecks"),
        DatabaseInitializationResult::ConcurrentWinner(winner)
    );
    drop(second);
    let ports = open_operational(RedbStore::open(&path).expect("reopen winner"));
    let admission = ports
        .read_replication_primary_admission()
        .expect("winner admission");
    assert_eq!(admission.lineage().database_id(), winner);
    assert_eq!(admission.lineage().catalog_digest(), expected_catalog());
}
