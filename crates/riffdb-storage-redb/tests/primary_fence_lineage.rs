#![forbid(unsafe_code)]
//! One primary fence per retained chain, of the chain's own lineage (ADR-0397),
//! at the storage boundary: a second canonical fence of the chain's lineage, a
//! canonical fence of an earlier epoch of the chain's incarnation, and the
//! canonical mutations of an earlier incarnation's fence are each corruption
//! at source open and in the offline scrub. Each plant is one receipt at the
//! tail of a genuine store: a fenced former primary, fenced by the closed
//! fence transaction, or a source promoted by the physical promotion cutover,
//! whose chain is past the first epoch. Both genuine stores stay valid.
//!
//! A source whose start-up proof already completed for its lineage opens by
//! the ADR-0182 bounded dirty path, which walks no retained history before
//! readiness; the background scrub over the opened source owns that walk, and
//! its failure withdraws source authority (ADR-0260 decision 4). The fenced
//! former primary opens that way, so its refusal is the background scrub's.
// req: REP-005

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use riffdb_catalog::{CatalogHistoryOutcome, validate_catalog_history};
use riffdb_storage_api::{
    EvidencePageLimit, ReadableCapabilityDigestInventory, ReadableDigestKey,
    ReadableIdempotencyDigestInventory, StartupValidationInputs, StorageErrorKind,
    StructuralEvidenceCursor, StructuralEvidenceOpen, StructuralEvidencePage,
    StructuralEvidenceSession, StructuralOpenOutcome,
};
use riffdb_storage_redb::{PrimaryFenceLineagePlantFixture as Plant, RedbStore};
use riffdb_types::{DigestKeyId, Timestamp};

static NEXT_TEST_PATH: AtomicU64 = AtomicU64::new(1);

struct TestRoot(PathBuf);

impl TestRoot {
    fn new(label: &str) -> Self {
        let ordinal = NEXT_TEST_PATH.fetch_add(1, Ordering::Relaxed);
        let path = riffdb_bench_root::test_data_root(
            "storage-redb-primary-fence-lineage",
            PathBuf::from(env!("CARGO_TARGET_TMPDIR")),
        )
        .join(format!(
            "riffdb-primary-fence-lineage-{label}-{}-{ordinal}",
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

/// Which genuine store the plant extends.
#[derive(Clone, Copy, Debug)]
enum Genuine {
    /// A fenced former primary: its chain holds its own fence.
    FencedFormerPrimary,
    /// A failed-over source at the second epoch of a later incarnation.
    PromotedSource,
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

fn planted(root: &TestRoot, genuine: Genuine, plant: Plant) -> PathBuf {
    let path = match genuine {
        Genuine::FencedFormerPrimary => {
            let path = root.0.join("database.redb");
            riffdb_storage_redb::fenced_former_primary_fixture(&path)
                .expect("a genuinely fenced former primary");
            path
        }
        Genuine::PromotedSource => riffdb_storage_redb::promoted_source_fixture(&root.0)
            .expect("a genuinely promoted source"),
    };
    riffdb_storage_redb::plant_primary_fence_lineage_fixture(&path, plant)
        .expect("plant the fence receipt");
    path
}

/// What the ordinary source open decided.
#[derive(Debug, PartialEq)]
enum SourceOpen {
    /// Refused before readiness.
    Refused(StorageErrorKind),
    /// Ready, by the complete or the bounded start-up path, with the
    /// background scrub's retained-history verdict over the opened source.
    Ready {
        bounded: bool,
        background_scrub: Result<(), StorageErrorKind>,
    },
}

fn source_open(path: &Path) -> SourceOpen {
    let refused = |error: riffdb_storage_api::StorageError| SourceOpen::Refused(error.kind());
    let store = match RedbStore::open(path) {
        Ok(store) => store,
        Err(error) => return refused(error),
    };
    let mut session = match store.begin_structural_evidence(inputs()) {
        Ok(session) => session,
        Err(error) => return refused(error),
    };
    let bounded = session.bounded_dirty_startup_path();
    let limit = EvidencePageLimit::new(64).expect("page limit");
    let mut cursor =
        StructuralEvidenceCursor::start(session.database_id(), session.open_session_id());
    let structural_end = loop {
        match session.read_structural_evidence(cursor, limit) {
            Ok(StructuralEvidencePage::Page { findings, next, .. }) => {
                assert!(findings.is_empty(), "structural findings: {findings:?}");
                cursor = next;
            }
            Ok(StructuralEvidencePage::ExactEnd(end)) => break end,
            Err(error) => return refused(error),
        }
    };
    let (catalog, historical_end) = match validate_catalog_history(&mut session) {
        Ok(validated) => validated.into_parts(),
        Err(error) => {
            return SourceOpen::Refused(
                error
                    .storage_kind()
                    .unwrap_or(StorageErrorKind::CorruptData),
            );
        }
    };
    assert!(matches!(catalog, CatalogHistoryOutcome::Ready(_)));
    let opened = match session.finish(structural_end, historical_end) {
        Ok(StructuralOpenOutcome::Clean(opened)) => opened,
        Ok(_) => return SourceOpen::Refused(StorageErrorKind::CorruptData),
        Err(error) => return refused(error),
    };
    let (_, _, _, dormant) = opened.into_parts();
    let ports = match dormant.into_operational_after_catalog_validation() {
        Ok(ports) => ports,
        Err(error) => return refused(error),
    };
    let background_scrub = ports
        .shared_ports()
        .begin_background_scrub(inputs())
        .and_then(|mut scrub| scrub.validate_retained_history())
        .map_err(|error| error.kind());
    SourceOpen::Ready {
        bounded,
        background_scrub,
    }
}

fn scrub_passes(path: &Path) -> bool {
    riffdb_storage_redb::RedbOfflineIntegrityScrub::from_inputs(path, inputs())
        .run()
        .is_ok()
}

/// The genuine stores every plant extends are valid: the fenced former
/// primary's chain holds its one own-lineage fence, and the promoted source's
/// chain, at the second epoch, holds none.
#[test]
fn a_fenced_former_primary_and_a_promoted_source_are_valid() {
    for genuine in [Genuine::FencedFormerPrimary, Genuine::PromotedSource] {
        let root = TestRoot::new("genuine");
        let path = planted(&root, genuine, Plant::None);
        assert!(scrub_passes(&path), "{genuine:?}");
        assert!(
            matches!(
                source_open(&path),
                SourceOpen::Ready {
                    background_scrub: Ok(()),
                    ..
                }
            ),
            "{genuine:?}"
        );
    }
}

#[test]
fn a_second_or_foreign_lineage_fence_in_the_retained_chain_is_refused() {
    let outcomes: Vec<_> = [
        (Genuine::FencedFormerPrimary, Plant::SecondOwnLineageFence),
        (Genuine::PromotedSource, Plant::EarlierEpochFence),
        (Genuine::PromotedSource, Plant::EarlierIncarnationFence),
    ]
    .into_iter()
    .map(|(genuine, plant)| {
        let root = TestRoot::new("refused");
        let path = planted(&root, genuine, plant);
        (genuine, plant, scrub_passes(&path), source_open(&path))
    })
    .collect();
    // The offline scrub refuses every plant. The source open refuses it
    // before readiness when it walks the retained chain; when it opens by the
    // bounded path, the background scrub over the opened source refuses it.
    assert!(
        outcomes.iter().all(|(_, _, scrub, open)| {
            !scrub
                && matches!(
                    open,
                    SourceOpen::Refused(StorageErrorKind::CorruptData)
                        | SourceOpen::Ready {
                            bounded: true,
                            background_scrub: Err(StorageErrorKind::CorruptData),
                        }
                )
        }),
        "(store, plant, offline scrub passes, source open): {outcomes:#?}"
    );
}
