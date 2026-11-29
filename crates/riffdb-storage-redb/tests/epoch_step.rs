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

/// ADR-0403 decision 6: a receiver still at the old epoch, positioned at or
/// after the anchor, opens a stream on the stepped source; the frames carry
/// the source's epoch and include the step. A stream pinned before the step
/// ends at it rather than carry it under the old epoch.
#[test]
fn a_receiver_behind_a_step_reopens_at_the_stepped_epoch_and_receives_the_step() {
    use riffdb_storage_api::{
        ChangelogAttributionV3, ChangelogFrameCursorV3, ChangelogFrameV3, ReplicationHandshakeV3,
        ReplicationStreamErrorV3,
    };
    let scope = tempfile::TempDir::new().expect("scratch directory");
    let path = scope.path().join("store.redb");
    let mut store = RedbStore::open(&path).expect("open new store");
    store
        .initialize_database(
            DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x52; 10]).unwrap(),
        )
        .expect("initialize");
    let ports = open_operational(store);
    let before = history(&ports);
    let handshake = |lineage, after| {
        ReplicationHandshakeV3::new(
            lineage,
            after,
            ChangelogFrameV3::IDENTITY,
            riffdb_storage_api::AuthoritativeStateCatalogV3.digest(),
            riffdb_storage_api::MAX_CHANGELOG_FRAME_BYTES as u64,
            riffdb_storage_api::MAX_STAGED_COMMANDS as u64,
        )
        .unwrap()
    };
    // A stream opened before the step.
    let mut pinned = ChangelogFrameCursorV3::open(
        ports.published_changelog_snapshot_v3().unwrap().as_ref(),
        handshake(before.lineage(), before.tail()),
    )
    .unwrap();
    let to = before.lineage().leadership_epoch().get() + 2;
    assert!(matches!(
        ports.step_epoch(request(before, to, 7)).unwrap(),
        Outcome::Stepped(_)
    ));
    // The pinned stream ends at the step: its next pin is refused.
    assert_eq!(
        pinned
            .advance_snapshot(ports.published_changelog_snapshot_v3().unwrap().as_ref())
            .unwrap_err(),
        ReplicationStreamErrorV3::StaleEpoch
    );
    // Reopened by the receiver at its old lineage and position: the frame is
    // headed by the stepped epoch and carries the step.
    let mut reopened = ChangelogFrameCursorV3::open(
        ports.published_changelog_snapshot_v3().unwrap().as_ref(),
        handshake(before.lineage(), before.tail()),
    )
    .unwrap();
    let frame = reopened.next_coalesced_frame().unwrap().expect("one frame");
    let decoded = ChangelogFrameV3::decode(frame.as_bytes()).unwrap();
    assert_eq!(decoded.binding().leadership_epoch(), to);
    assert_eq!(
        decoded.receipts()[0].attribution(),
        ChangelogAttributionV3::EpochStep
    );
}

/// A fenced store refuses an epoch step with nothing written, and still
/// validates. A retained fence therefore always shares its history's
/// lineage, which is why fence validation keeps strict lineage equality
/// (primary_fence_state.rs) while held registrations and bootstraps accept a
/// lineage that continues into the stepped one.
#[test]
fn a_fenced_store_refuses_an_epoch_step_and_keeps_its_fence() {
    let scope = tempfile::TempDir::new().expect("scratch directory");
    let path = scope.path().join("store.redb");
    riffdb_storage_redb::fenced_former_primary_fixture(&path).expect("fenced fixture");
    let ports = open_operational(RedbStore::open(&path).expect("open fenced store"));
    let before = history(&ports);
    let to = before
        .lineage()
        .leadership_epoch()
        .checked_next()
        .unwrap()
        .get();
    assert_eq!(
        ports.step_epoch(request(before, to, 1)).unwrap(),
        Outcome::Refused(Refusal::Fenced)
    );
    assert_eq!(history(&ports), before);
    drop(ports);
    // Full validation accepts the fenced store at its unstepped lineage
    // (startup may append its own lifecycle receipt).
    let reopened = open_operational(RedbStore::open(&path).expect("reopen fenced store"));
    assert!(history(&reopened).lineage() == before.lineage());
    assert!(
        reopened
            .read_replication_primary_admission()
            .unwrap()
            .fence()
            .is_some()
    );
}

/// ADR-0403 decisions 1 and 6: a derived catch-up pin taken before a step
/// reads on across it. The step continues the pin's lineage (same database,
/// incarnation and catalog at a later epoch), so the next pin's receipts
/// after it are the step itself, never a foreign-lineage refusal that would
/// fail every derived provider after a leadership change.
#[test]
fn a_derived_source_pinned_before_a_step_reads_the_step_after_it() {
    use riffdb_storage_api::{ChangelogAttributionV3, OwnedSnapshotReader};
    let scope = tempfile::TempDir::new().expect("scratch directory");
    let path = scope.path().join("store.redb");
    let mut store = RedbStore::open(&path).expect("open new store");
    store
        .initialize_database(
            DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x53; 10]).unwrap(),
        )
        .expect("initialize");
    let ports = open_operational(store);
    let before = history(&ports);
    let prior = ports
        .open_owned_snapshot()
        .unwrap()
        .pin_derived_source_v3()
        .expect("pin before the step");
    let to = before.lineage().leadership_epoch().get() + 2;
    assert!(matches!(
        ports.step_epoch(request(before, to, 9)).unwrap(),
        Outcome::Stepped(_)
    ));
    let next = ports
        .open_owned_snapshot()
        .unwrap()
        .pin_derived_source_v3()
        .expect("pin after the step");
    assert_eq!(next.history().lineage().leadership_epoch().get(), to);
    let mut receipts = next
        .receipts_after(&prior)
        .expect("the stepped lineage continues the pinned one");
    let step = receipts.next_receipt().unwrap().expect("the step receipt");
    assert_eq!(step.attribution(), ChangelogAttributionV3::EpochStep);
    assert!(receipts.next_receipt().unwrap().is_none());
}
