#![forbid(unsafe_code)]
//! ADR-0403 decisions 3, 5, 8 and 9: a continued designation steps its
//! store's lineage epoch with one receipt at its anchor, idempotently across
//! restart, refused with nothing written off the anchor, and the stepped
//! store passes full validation.
// req: CPC-027

use riffdb_storage_api::{
    ChangelogHistoryStateV3, EpochStepOutcomeV1 as Outcome, EpochStepPort,
    EpochStepRefusalV1 as Refusal, EpochStepRequestV1, EvidencePageLimit, LeadershipEpochV1,
    ReadableCapabilityDigestInventory, ReadableDigestKey, ReadableIdempotencyDigestInventory,
    ReplicationPrimaryAdmissionReadPort, StartupValidationInputs, StructuralEvidenceCursor,
    StructuralEvidenceOpen, StructuralEvidencePage, StructuralEvidenceSession,
};
use riffdb_storage_redb::{RedbOperationalPorts, RedbStore};
use riffdb_types::{DatabaseId, DigestKeyId, Timestamp};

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
                assert!(findings.is_empty(), "store findings: {findings:?}");
                cursor = next;
            }
            StructuralEvidencePage::ExactEnd(end) => break end,
        }
    };
    let (_catalog, historical_end) = session
        .validate_startup_catalog_history()
        .expect("catalog history validates")
        .into_parts();
    let opened = session
        .finish(structural_end, historical_end)
        .expect("finish structural evidence");
    let (_, _, _, dormant) = opened.into_parts();
    dormant
        .into_operational_after_catalog_validation()
        .expect("operational ports")
}

fn history(ports: &RedbOperationalPorts) -> ChangelogHistoryStateV3 {
    ports
        .shared_ports()
        .observe_replication_source_progress_v3()
        .expect("source progress")
        .history()
}

fn request(history: ChangelogHistoryStateV3, to: u64, digest: u8) -> EpochStepRequestV1 {
    EpochStepRequestV1 {
        to_epoch: LeadershipEpochV1::new(to).unwrap(),
        history_incarnation: history.lineage().history_incarnation(),
        anchor_sequence: history.tail().sequence(),
        anchor_hash: history.tail().history_hash(),
        designation_digest: [digest; 32],
    }
}

#[test]
fn a_continued_designation_steps_its_epoch_once_at_its_anchor() {
    let scope = tempfile::TempDir::new().expect("scratch directory");
    let path = scope.path().join("store.redb");
    let mut store = RedbStore::open(&path).expect("open new store");
    store
        .initialize_database(
            DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x51; 10]).unwrap(),
        )
        .expect("initialize");
    let ports = open_operational(store);
    let before = history(&ports);
    let base = before.lineage().leadership_epoch().get();
    // The designated epoch is the base plus a term, never base + 1 by rule
    // (decision 8): a step of several epochs is accepted.
    let to = base + 5;

    // Refused, with nothing written: off the anchor, not above the lineage
    // epoch, another incarnation.
    let mut off_anchor = request(before, to, 1);
    off_anchor.anchor_hash[0] ^= 1;
    assert_eq!(
        ports.step_epoch(off_anchor).unwrap(),
        Outcome::Refused(Refusal::TailNotAnchor)
    );
    assert_eq!(
        ports.step_epoch(request(before, base, 1)).unwrap(),
        Outcome::Refused(Refusal::EpochNotBelow)
    );
    let mut foreign = request(before, to, 1);
    foreign.history_incarnation += 1;
    assert_eq!(
        ports.step_epoch(foreign).unwrap(),
        Outcome::Refused(Refusal::IncarnationMismatch)
    );
    assert!(history(&ports) == before, "a refusal writes nothing");

    // One step at the anchor moves every lineage record in its transaction.
    let stepped = match ports.step_epoch(request(before, to, 1)).unwrap() {
        Outcome::Stepped(step) => step,
        other => panic!("expected a step, got {other:?}"),
    };
    assert_eq!(stepped.from_epoch().get(), base);
    assert_eq!(stepped.to_epoch().get(), to);
    let after = history(&ports);
    assert_eq!(after.lineage().leadership_epoch().get(), to);
    assert_eq!(
        after.lineage().history_incarnation(),
        before.lineage().history_incarnation()
    );
    assert_eq!(
        after.tail().sequence(),
        before.tail().sequence().checked_next().unwrap()
    );
    assert_eq!(
        ports
            .read_replication_primary_admission()
            .unwrap()
            .lineage()
            .leadership_epoch()
            .get(),
        to
    );
    // The same request again finds the retained step and writes nothing.
    assert_eq!(
        ports.step_epoch(request(before, to, 1)).unwrap(),
        Outcome::AlreadyStepped(stepped)
    );
    // Another designation's step from the same anchor is refused.
    assert_eq!(
        ports.step_epoch(request(before, to, 2)).unwrap(),
        Outcome::Refused(Refusal::EpochNotBelow)
    );
    assert!(history(&ports) == after);
    drop(ports);

    // Restart (decision 5): full validation accepts the stepped store, and the
    // step is found, never written twice.
    let ports = open_operational(RedbStore::open(&path).expect("reopen"));
    assert!(history(&ports).lineage() == after.lineage());
    assert_eq!(
        ports.step_epoch(request(before, to, 1)).unwrap(),
        Outcome::AlreadyStepped(stepped)
    );
    // A later designation steps again from the stepped lineage, at the
    // reopened store's tail (startup may append its own lifecycle receipt).
    let reopened = history(&ports);
    let later = match ports.step_epoch(request(reopened, to + 3, 3)).unwrap() {
        Outcome::Stepped(step) => step,
        other => panic!("expected a second step, got {other:?}"),
    };
    assert_eq!(later.from_epoch().get(), to);
    drop(ports);
    let ports = open_operational(RedbStore::open(&path).expect("reopen again"));
    assert_eq!(history(&ports).lineage().leadership_epoch().get(), to + 3);
}
