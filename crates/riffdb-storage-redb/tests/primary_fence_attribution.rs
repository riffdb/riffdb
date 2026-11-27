#![forbid(unsafe_code)]
//! The closed `PrimaryFence` attribution at the storage boundary (WP-996): a
//! receipt under it is exactly its fence record's canonical receipt (ADR-0260
//! decision 2, SPEC 13.5's durable primary fencing), so an ordinary service
//! audit, a fence rebound from an earlier incarnation, or a fence with one
//! more mutation under it is corruption at source open and in the offline
//! scrub. Each plant is one complete receipt at the tail of a genuine store,
//! created by this build's recipe (catalog V2 on the default leg, V3 on the
//! catalog V3 leg) and by the catalog V3 fixture recipe. A genuinely fenced
//! store is accepted by the existing fence tests on both legs.
// req: REP-005

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use riffdb_storage_api::{
    DatabaseInitializationResult, EvidencePageLimit, HistoricalEvidenceCursor,
    HistoricalEvidencePage, ReadableCapabilityDigestInventory, ReadableDigestKey,
    ReadableIdempotencyDigestInventory, StartupValidationInputs, StorageErrorKind,
    StructuralEvidenceCursor, StructuralEvidenceOpen, StructuralEvidencePage,
    StructuralEvidenceSession, StructuralFindingCode,
};
use riffdb_storage_redb::{PrimaryFenceAttributionPlantFixture as Plant, RedbStore};
use riffdb_types::{DatabaseId, DigestKeyId, Timestamp};

static NEXT_TEST_PATH: AtomicU64 = AtomicU64::new(1);

struct TestRoot(PathBuf);

impl TestRoot {
    fn new(label: &str) -> Self {
        let ordinal = NEXT_TEST_PATH.fetch_add(1, Ordering::Relaxed);
        let path = riffdb_bench_root::test_data_root(
            "storage-redb-primary-fence-attribution",
            PathBuf::from(env!("CARGO_TARGET_TMPDIR")),
        )
        .join(format!(
            "riffdb-primary-fence-attribution-{label}-{}-{ordinal}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create test root");
        Self(path)
    }
}

impl Drop for TestRoot {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// How the genuine store under the plant is created.
#[derive(Clone, Copy, Debug)]
enum Creation {
    /// `initialize_database`: this build's recipe.
    Ordinary,
    /// The catalog V3 source recipe on either leg.
    CatalogV3,
}

const CREATIONS: [Creation; 2] = [Creation::Ordinary, Creation::CatalogV3];

fn inputs() -> StartupValidationInputs {
    let key = DigestKeyId::new(1).expect("digest key ID");
    StartupValidationInputs::new(
        Timestamp::new(1_700_000_000, 0).expect("startup timestamp"),
        ReadableCapabilityDigestInventory::new(vec![ReadableDigestKey::v1(key)])
            .expect("capability inventory"),
        ReadableIdempotencyDigestInventory::new(vec![ReadableDigestKey::v1(key)])
            .expect("idempotency inventory"),
    )
}

/// A genuine store at a later incarnation holding the planted receipts.
fn planted(root: &TestRoot, creation: Creation, plant: Plant) -> PathBuf {
    let path = root.0.join("database.redb");
    let database_id = DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [7; 10])
        .expect("database id");
    {
        let mut store = RedbStore::open(&path).expect("open empty store");
        let installed = match creation {
            Creation::Ordinary => store.initialize_database(database_id),
            Creation::CatalogV3 => {
                riffdb_storage_redb::initialize_projection_source_database_fixture(
                    &mut store,
                    database_id,
                )
            }
        };
        assert!(matches!(
            installed.expect("install a genuine source"),
            DatabaseInitializationResult::Installed(id) if id == database_id
        ));
    }
    riffdb_storage_redb::stamp_history_incarnation(
        &path,
        3,
        riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
            .expect("a store instance identity"),
    )
    .expect("a later incarnation, under which an earlier one's fence is historical");
    riffdb_storage_redb::plant_primary_fence_attribution_fixture(&path, plant)
        .expect("plant the receipt under the fence attribution");
    path
}

/// What the ordinary source open's complete start-up validation decided: a
/// refusal before any evidence page, or the structural findings it reported
/// and whether it finished clean.
fn source_open(path: &Path) -> Result<(Vec<StructuralFindingCode>, bool), StorageErrorKind> {
    let store = RedbStore::open(path).map_err(|error| error.kind())?;
    let mut session = store
        .begin_structural_evidence(inputs())
        .map_err(|error| error.kind())?;
    let database_id = session.database_id();
    let session_id = session.open_session_id();
    let limit = EvidencePageLimit::new(64).expect("page limit");
    let mut findings = Vec::new();
    let mut structural = StructuralEvidenceCursor::start(database_id, session_id);
    let structural_end = loop {
        match session
            .read_structural_evidence(structural, limit)
            .expect("structural evidence")
        {
            StructuralEvidencePage::Page {
                findings: page,
                next,
                ..
            } => {
                findings.extend(page.iter().map(|finding| finding.code()));
                structural = next;
            }
            StructuralEvidencePage::ExactEnd(end) => break end,
        }
    };
    let mut historical = HistoricalEvidenceCursor::start(database_id, session_id);
    let historical_end = loop {
        match session
            .read_historical_evidence(historical, limit)
            .expect("historical evidence")
        {
            HistoricalEvidencePage::Page { next, .. } => historical = next,
            HistoricalEvidencePage::ExactEnd(end) => break end,
        }
    };
    let clean = session.finish(structural_end, historical_end).is_ok();
    Ok((findings, clean))
}

fn scrub_passes(path: &Path) -> bool {
    riffdb_storage_redb::RedbOfflineIntegrityScrub::from_inputs(path, inputs())
        .run()
        .is_ok()
}

fn assert_refused(plant: Plant) {
    for creation in CREATIONS {
        let root = TestRoot::new("refused");
        let path = planted(&root, creation, plant);
        // The retained-chain walk meets the receipt and refuses the store
        // before readiness, before any evidence page.
        assert_eq!(
            source_open(&path),
            Err(StorageErrorKind::CorruptData),
            "{creation:?} {plant:?}: the source open refuses it as corruption"
        );
        assert!(
            !scrub_passes(&path),
            "{creation:?} {plant:?}: the offline scrub refuses it"
        );
    }
}

/// The baseline every refusal below departs from: the stamped store with one
/// ordinary service audit is valid, created by either recipe.
#[test]
fn the_planted_baseline_is_a_valid_store() {
    for creation in CREATIONS {
        let root = TestRoot::new("baseline");
        let path = planted(&root, creation, Plant::None);
        assert_eq!(source_open(&path), Ok((Vec::new(), true)), "{creation:?}");
        assert!(scrub_passes(&path), "{creation:?}");
    }
}

#[test]
fn an_ordinary_service_audit_under_the_fence_attribution_is_corruption() {
    assert_refused(Plant::ServiceAuditUnderFenceAttribution);
}

#[test]
fn a_fence_receipt_that_is_not_its_records_canonical_receipt_is_corruption() {
    for plant in [
        // An earlier incarnation's fence: the history validators accept its
        // Audit row as a predecessor era's fence, so only the receipt walk
        // can see that no writer committed it here.
        Plant::EarlierIncarnationFenceRebound,
        Plant::FenceWithExtraMutation,
    ] {
        assert_refused(plant);
    }
}
