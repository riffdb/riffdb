#![forbid(unsafe_code)]
//! PRT-001's refusals at the storage boundary (`ADR-0379` decisions 3 and 5): a
//! retirement rebound from an earlier incarnation, of a future epoch, of
//! another lineage, control row or digest, a second one, or any other mutation
//! under the retirement attribution is corruption at source open and in the
//! offline scrub. The promotion rows are synthetic, planted through complete
//! receipts in a genuine catalog V3 store. Such a store is at the first epoch,
//! so it cannot hold a valid retirement; the accepted cases, one exact
//! retirement and a switchover and back, are WP-968's on a real V3 promotion.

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
use riffdb_storage_redb::{PromotionRetirementPlantFixture as Plant, RedbStore};
use riffdb_types::{DatabaseId, DigestKeyId, Timestamp};

static NEXT_TEST_PATH: AtomicU64 = AtomicU64::new(1);

struct TestRoot(PathBuf);

impl TestRoot {
    fn new(label: &str) -> Self {
        let ordinal = NEXT_TEST_PATH.fetch_add(1, Ordering::Relaxed);
        let path = riffdb_bench_root::test_data_root(
            "storage-redb-promotion-retirement",
            PathBuf::from(env!("CARGO_TARGET_TMPDIR")),
        )
        .join(format!(
            "riffdb-promotion-retirement-{label}-{}-{ordinal}",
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

/// A genuine catalog V3 store holding a synthetic historical promotion and
/// the planted retirement rows, stamped to a later incarnation.
fn planted(root: &TestRoot, plant: Plant) -> PathBuf {
    let path = root.0.join("database.redb");
    let database_id = DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [7; 10])
        .expect("database id");
    {
        let mut store = RedbStore::open(&path).expect("open empty store");
        assert!(matches!(
            riffdb_storage_redb::initialize_projection_source_database_fixture(
                &mut store,
                database_id
            )
            .expect("install a genuine catalog V3 source"),
            DatabaseInitializationResult::Installed(id) if id == database_id
        ));
    }
    riffdb_storage_redb::stamp_history_incarnation(
        &path,
        3,
        riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10]).unwrap(),
    )
    .expect("a later incarnation, under which the promotion is historical");
    riffdb_storage_redb::plant_promotion_retirement_fixture(&path, plant)
        .expect("plant the synthetic promotion and its retirement rows");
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
    let root = TestRoot::new("refused");
    let path = planted(&root, plant);
    // The source open's retained-history validation refuses the store before
    // readiness; its structural inspection never certifies it.
    let outcome = source_open(&path);
    assert!(
        matches!(&outcome, Err(StorageErrorKind::CorruptData))
            || matches!(
                &outcome,
                Ok((findings, false)) if findings.contains(&StructuralFindingCode::CrossLinkMismatch)
            ),
        "{plant:?}: the source open refuses it as corruption, got {outcome:?}"
    );
    assert!(
        !scrub_passes(&path),
        "{plant:?}: the offline scrub refuses it"
    );
}

/// The baseline every refusal below departs from: the planted historical
/// promotion without a retirement is a valid store.
#[test]
fn the_unretired_historical_promotion_is_a_valid_store() {
    let root = TestRoot::new("unretired");
    let path = planted(&root, Plant::None);
    assert_eq!(source_open(&path), Ok((Vec::new(), true)));
    assert!(scrub_passes(&path));
}

// req: PRT-001
#[test]
fn a_retirement_rebound_from_an_earlier_incarnation_is_corruption() {
    // No writer retires a promotion outside its own lineage, so the canonical
    // retirement of an earlier incarnation's promotion carried in this
    // incarnation's chain is never valid.
    assert_refused(Plant::EarlierIncarnationRebound);
}

// req: PRT-001
#[test]
fn a_retirement_of_a_future_epoch_is_corruption() {
    assert_refused(Plant::FutureEpoch);
}

// req: PRT-001
#[test]
fn a_retirement_that_does_not_match_exactly_or_a_second_one_is_corruption() {
    for plant in [
        Plant::OtherLineage,
        Plant::OtherControlSequence,
        Plant::OtherDigest,
        Plant::Second,
        // ADR-0379 decision 3: any other mutation under the retirement
        // attribution is corruption, also with no retirement row present.
        Plant::ServiceAuditUnderRetirementAttribution,
    ] {
        assert_refused(plant);
    }
}
