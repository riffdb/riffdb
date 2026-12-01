//! Follower hold advances carried by the transactions that already
//! materialize the journal suffix or close the store (`ADR-0413` Amendment 2).
// req: REP-006
use super::*;
use riffdb_storage_api::{ServiceAuditAppendRepository, ServiceAuditGroupAppend};

const FOLLOWER: [u8; 16] = [0x5d; 16];

fn audit(ordinal: u64) -> riffdb_storage_api::ServiceAuditAppendIntentV1 {
    use riffdb_storage_api::AuditPrincipalV1;
    use riffdb_types::{
        ActorId, ActorKind, CapabilityId, RequestId, ServiceAuditLinkV1, ServiceAuditPhaseV1,
        ServiceAuditTargetsV1, ServiceIngressKindV1, ServiceOperationV1, Timestamp,
    };
    riffdb_storage_api::ServiceAuditAppendIntentV1::new(
        RequestId::from_unix_milliseconds_and_random(40 + ordinal, [0x61; 10]).unwrap(),
        Timestamp::new(1_700_000_000, 0).unwrap(),
        ServiceOperationV1::GetHealth,
        ServiceAuditPhaseV1::Denied,
        AuditPrincipalV1::new(
            ActorId::new("hold-advance-fixture").unwrap(),
            ActorKind::Human,
            CapabilityId::from_unix_milliseconds_and_random(40, [0x62; 10]).unwrap(),
            std::num::NonZeroU64::MIN,
        ),
        ServiceIngressKindV1::Grpc,
        ServiceAuditTargetsV1::empty(),
        None,
        ServiceAuditLinkV1::None,
    )
    .unwrap()
}

/// Journals `count` acknowledged service audits and returns the published
/// history after them.
fn journal(ports: &mut RedbOperationalPorts, from: u64, count: u64) -> History {
    for ordinal in from..from + count {
        let ServiceAuditGroupAppend::Submitted(fence) =
            ports.submit_service_audit_group(&[audit(ordinal)]).unwrap()
        else {
            panic!("the Standard writer journals the audit");
        };
        assert_eq!(fence.wait().unwrap().len(), 1);
    }
    published(ports)
}

fn published(ports: &RedbOperationalPorts) -> History {
    crate::changelog_v3_cursor::history(&ports.begin_composite_read().unwrap()).unwrap()
}

fn materialized(ports: &RedbOperationalPorts) -> History {
    crate::changelog_v3_roots::validate_retained_history(
        &ports.shared.capture_checkpoint_root().unwrap(),
    )
    .unwrap()
    .unwrap()
}

fn id() -> HoldId {
    HoldId::new(FOLLOWER).unwrap()
}

/// The persisted follower hold's bytes and fence.
fn persisted(
    ports: &RedbOperationalPorts,
) -> (Vec<u8>, riffdb_storage_api::ChangelogHistoryPointV3) {
    let root = ports.shared.capture_checkpoint_root().unwrap();
    let table = root.open_table(SOURCE_HOLDS).unwrap();
    let key = Hold::storage_key_for(id(), Kind::FollowerAcknowledgement);
    let row = table.get(key.as_slice()).unwrap().unwrap();
    let bytes = row.value().to_vec();
    let hold = match *decode_replication_source_hold(&bytes).unwrap().value() {
        State::Legacy(hold) => hold,
        State::Registered(policy) => policy.hold(),
    };
    (bytes, hold.fence())
}

/// A Standard store with one attached follower hold at its fixture's fourth
/// receipt.
fn attached() -> (
    crate::test_path::ScopedDirectory,
    RedbOperationalPorts,
    History,
) {
    let (scope, ports, states) = crate::changelog_v3_control_tests::fixture();
    let bootstrap = Hold::new(id(), Kind::Bootstrap, states[3].lineage(), states[3].tail());
    let mut control = ports.replication_source_control();
    control.register(bootstrap).unwrap();
    control.attach_bootstrap(bootstrap).unwrap();
    (scope, ports, states[3])
}

fn offer(ports: &RedbOperationalPorts, point: riffdb_storage_api::ChangelogHistoryPointV3) -> bool {
    let history = published(ports);
    ports
        .replication_hold_advance_offers_v3()
        .expect("Standard carries hold advances")
        .offer(id(), history.lineage(), point, || Some(None))
        .unwrap()
}

/// Ages the hold's last persisted advance past the interval, as a second
/// passing would.
fn age(ports: &RedbOperationalPorts) {
    let mut slots = ports.shared.hold_advance_offers.slots().unwrap();
    if let Some(slot) = slots.get_mut(&id()) {
        slot.last = slot
            .last
            .and_then(|last| last.checked_sub(HOLD_ADVANCE_INTERVAL));
    }
}

fn barrier_drain(ports: &RedbOperationalPorts) {
    let writer = ports.shared.mutation_gate.acquire().unwrap();
    ports
        .shared
        .checkpoint_published_journal_suffix_for_barrier()
        .unwrap();
    drop(writer);
    ports.shared.join_journal_sealer();
}

fn background_checkpoint(ports: &RedbOperationalPorts) {
    let writer = ports.shared.mutation_gate.acquire().unwrap();
    ports
        .shared
        .start_async_checkpoint_for_direct_write()
        .unwrap();
    assert!(ports.shared.async_checkpoint_in_flight().unwrap());
    ports.shared.poll_async_checkpoint_locked(true).unwrap();
    drop(writer);
    ports.shared.join_journal_sealer();
}

fn direct_write(ports: &RedbOperationalPorts) {
    let shared = ports.shared_ports();
    let next = materialized(ports)
        .tail()
        .frontier()
        .application()
        .map_or(1, |sequence| sequence.get() + 1);
    shared
        .record_application_commit_sequence_for_test(
            riffdb_types::CommitSequence::new(next).unwrap(),
        )
        .unwrap();
    ports.shared.join_journal_sealer();
}

fn epoch(ports: &RedbOperationalPorts) -> u64 {
    ports
        .shared
        .source_continuation_epoch
        .load(Ordering::Acquire)
}

#[test]
// req: REP-006
fn each_carrying_site_persists_a_due_offer_once_a_second_without_a_receipt() {
    let (_scope, mut ports, at) = attached();
    assert_eq!(persisted(&ports).1, at.tail());
    let mut ordinal = 0;
    type Carry = fn(&RedbOperationalPorts);
    let sites: [(&str, Carry); 3] = [
        ("barrier drain", barrier_drain),
        ("background checkpoint", background_checkpoint),
        ("direct write drain", direct_write),
    ];
    for (site, carry) in sites {
        let acknowledged = journal(&mut ports, ordinal, 3);
        ordinal += 3;
        let (before, fence) = persisted(&ports);
        assert!(fence.sequence() < acknowledged.tail().sequence(), "{site}");
        assert!(offer(&ports, acknowledged.tail()), "{site}");
        let counts = ports.shared.hold_advance_offers.counts();
        let moved = epoch(&ports);
        carry(&ports);
        let (after, fence) = persisted(&ports);
        assert_ne!(after, before, "{site} carries the advance");
        assert_eq!(fence, acknowledged.tail(), "{site} persists the point");
        let (carried, advances) = ports.shared.hold_advance_offers.counts();
        assert_eq!((carried, advances), (counts.0 + 1, counts.1 + 1), "{site}");
        assert!(epoch(&ports) > moved, "{site}: a hold row moves the epoch");
        // No receipt: the drain's own receipts end where the follower's
        // point is, and only the direct write appends its own after it.
        let tail = materialized(&ports).tail();
        if site == "direct write drain" {
            assert_eq!(
                tail.sequence().get(),
                acknowledged.tail().sequence().get() + 1,
                "{site}: only the write's own receipt follows"
            );
        } else {
            assert_eq!(tail, acknowledged.tail(), "{site} appends no hold receipt");
        }
        if site == "direct write drain" {
            // The fixture's direct write is last: it leaves no journal to
            // write after it.
            break;
        }

        // At most once a second per hold: a later offer is not carried by
        // the next materialization until a second has passed.
        let later = journal(&mut ports, ordinal, 2);
        ordinal += 2;
        assert!(offer(&ports, later.tail()));
        barrier_drain(&ports);
        assert_eq!(
            persisted(&ports).1,
            acknowledged.tail(),
            "{site}: rate limited"
        );
        age(&ports);
        let next = journal(&mut ports, ordinal, 1);
        ordinal += 1;
        barrier_drain(&ports);
        assert_eq!(
            persisted(&ports).1,
            later.tail(),
            "{site}: the coalesced offer persists once due"
        );
        assert!(next.tail().sequence() > later.tail().sequence());
        age(&ports);
    }
}

#[test]
// req: REP-006
fn an_idle_store_a_sealed_cutover_or_a_stale_offer_carries_nothing() {
    let (_scope, mut ports, at) = attached();
    let acknowledged = journal(&mut ports, 0, 3);
    barrier_drain(&ports);
    // An idle store with an empty suffix materializes nothing, so the offer
    // waits for the next write.
    assert!(offer(&ports, acknowledged.tail()));
    let before = persisted(&ports);
    barrier_drain(&ports);
    assert_eq!(persisted(&ports), before, "an idle barrier carries nothing");
    assert_eq!(before.1, at.tail());

    // A set cutover flag skips the hold and never fails the materialization.
    let later = journal(&mut ports, 3, 2);
    ports
        .shared
        .cutover_seal
        .store(crate::store::CUTOVER_SEAL_PROPOSED, Ordering::SeqCst);
    barrier_drain(&ports);
    assert_eq!(
        persisted(&ports),
        before,
        "a sealed cutover carries nothing"
    );
    assert_eq!(
        materialized(&ports).tail(),
        later.tail(),
        "the drain committed"
    );
    ports
        .shared
        .cutover_seal
        .store(crate::store::CUTOVER_SEAL_OPEN, Ordering::SeqCst);

    // A withdrawn offer is not carried.
    let withdrawn = journal(&mut ports, 5, 1);
    assert!(offer(&ports, withdrawn.tail()));
    ports
        .replication_hold_advance_offers_v3()
        .unwrap()
        .withdraw();
    barrier_drain(&ports);
    assert_eq!(
        persisted(&ports),
        before,
        "a withdrawn offer carries nothing"
    );

    // A point off the published history, or one behind the hold, is skipped.
    let current = journal(&mut ports, 6, 1);
    let off = riffdb_storage_api::ChangelogHistoryPointV3::new(
        current.tail().sequence(),
        [0xee; 32],
        current.tail().frontier(),
    );
    let forged = riffdb_storage_api::ChangelogHistoryPointV3::new(
        withdrawn.tail().sequence(),
        [0xee; 32],
        withdrawn.tail().frontier(),
    );
    assert!(offer(&ports, forged));
    barrier_drain(&ports);
    assert_eq!(persisted(&ports), before, "a forged point is not persisted");
    let _ = journal(&mut ports, 7, 1);
    assert!(offer(&ports, off));
    barrier_drain(&ports);
    assert_eq!(persisted(&ports), before, "a forged tail is not persisted");

    // A hold changed since the offer's bytes were read is skipped, and the
    // next offer is made against its current bytes.
    ports
        .acknowledge_replication_follower_v3(id(), current.lineage(), withdrawn.tail())
        .unwrap();
    let changed = persisted(&ports);
    assert_eq!(changed.1, withdrawn.tail());
    let next = journal(&mut ports, 8, 1);
    assert!(offer(&ports, next.tail()));
    barrier_drain(&ports);
    assert_eq!(persisted(&ports), changed, "a stale offer is skipped");
    let last = journal(&mut ports, 9, 1);
    assert!(offer(&ports, last.tail()));
    barrier_drain(&ports);
    assert_eq!(persisted(&ports).1, last.tail());
}

/// Counts the admissions alive, as the server's cutover admission does.
struct Admission(Arc<AtomicU64>);

impl Drop for Admission {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

#[test]
// req: REP-006
fn an_offer_holds_its_admission_until_withdrawn_or_its_carrying_commit_ends() {
    let (_scope, mut ports, _) = attached();
    let admitted = Arc::new(AtomicU64::new(0));
    let admit = || {
        admitted.fetch_add(1, Ordering::AcqRel);
        Some(Some(
            Box::new(Admission(Arc::clone(&admitted))) as HoldAdvanceAdmission
        ))
    };
    let alive = || admitted.load(Ordering::Acquire);
    let history = journal(&mut ports, 0, 2);
    let offers = ports.replication_hold_advance_offers_v3().unwrap();
    assert!(
        offers
            .offer(id(), history.lineage(), history.tail(), admit)
            .unwrap()
    );
    assert_eq!(alive(), 1, "an offer holds its admission");
    // A later point replaces the untaken offer and its admission.
    let later = journal(&mut ports, 2, 1);
    assert!(
        offers
            .offer(id(), later.lineage(), later.tail(), admit)
            .unwrap()
    );
    assert_eq!(alive(), 1);
    // The freeze withdraws every untaken offer and releases its admission;
    // an offer refused admission is not made.
    offers.withdraw();
    assert_eq!(alive(), 0, "withdrawn");
    assert!(
        !offers
            .offer(id(), later.lineage(), later.tail(), || None)
            .unwrap()
    );
    let none = ports
        .shared
        .hold_advance_offers
        .take_due(std::time::Instant::now());
    assert_eq!(none.taken.len(), 0);

    // A taken offer keeps its admission through a withdrawal until the
    // transaction that took it ends, so the freeze's drain waits for it.
    assert!(
        offers
            .offer(id(), later.lineage(), later.tail(), admit)
            .unwrap()
    );
    let taken = ports
        .shared
        .hold_advance_offers
        .take_due(std::time::Instant::now());
    assert_eq!(taken.taken.len(), 1);
    offers.withdraw();
    assert_eq!(alive(), 1, "a taken offer is not withdrawn");
    drop(taken.committed_now(&ports.shared.hold_advance_offers));
    assert_eq!(alive(), 0, "released when its transaction ends");
    assert!(
        offers
            .offer(id(), later.lineage(), later.tail(), admit)
            .unwrap()
    );
    drop(
        ports
            .shared
            .hold_advance_offers
            .take_due(std::time::Instant::now()),
    );
    assert_eq!(alive(), 0, "an aborted carrier releases it too");
}

// A panic under the slot lock poisons it. The cutover freeze's withdrawal
// still releases every untaken offer's admission, so the freeze's drain is
// not left waiting on it; a carrying commit then takes nothing and no new
// offer is made (`ADR-0413` Amendment 2 decision 2).
#[test]
// req: REP-006
fn a_poisoned_slot_lock_still_withdraws_every_untaken_offer() {
    let (_scope, mut ports, _) = attached();
    let admitted = Arc::new(AtomicU64::new(0));
    let admit = || {
        admitted.fetch_add(1, Ordering::AcqRel);
        Some(Some(
            Box::new(Admission(Arc::clone(&admitted))) as HoldAdvanceAdmission
        ))
    };
    let alive = || admitted.load(Ordering::Acquire);
    let before = persisted(&ports);
    let history = journal(&mut ports, 0, 2);
    let offers = ports.replication_hold_advance_offers_v3().unwrap();
    assert!(
        offers
            .offer(id(), history.lineage(), history.tail(), admit)
            .unwrap()
    );
    assert_eq!(alive(), 1);
    let slots = &ports.shared.hold_advance_offers.slots;
    std::thread::scope(|scope| {
        let poisoner = scope.spawn(|| {
            let _slots = slots.lock().unwrap();
            panic!("poison the slot lock");
        });
        assert!(poisoner.join().is_err());
    });
    assert!(slots.is_poisoned());

    offers.withdraw();
    assert_eq!(alive(), 0, "the withdrawal released the admission");
    assert!(
        offers
            .offer(id(), history.lineage(), history.tail(), admit)
            .is_err(),
        "no offer is made on a poisoned slot lock"
    );
    assert_eq!(alive(), 0);
    let none = ports
        .shared
        .hold_advance_offers
        .take_due(std::time::Instant::now());
    assert_eq!(none.taken.len(), 0);
    barrier_drain(&ports);
    assert_eq!(persisted(&ports), before, "nothing was carried");
}

// A follower reopened after its source stepped its epoch acknowledges under
// the lineage it applied (ADR-0403 decision 6). Its offer continues into the
// stepped lineage, so the carrying commit persists it as the acknowledgement
// path does (ADR-0296), and the hold does not freeze at its pre-step point.
#[test]
// req: REP-006
fn an_offer_under_the_lineage_before_an_epoch_step_is_carried() {
    let (_scope, mut ports, at) = attached();
    let lagging = journal(&mut ports, 0, 3);
    barrier_drain(&ports);
    assert_eq!(persisted(&ports).1, at.tail());
    let request = riffdb_storage_api::EpochStepRequestV1 {
        to_epoch: lagging.lineage().leadership_epoch().checked_next().unwrap(),
        history_incarnation: lagging.lineage().history_incarnation(),
        anchor_sequence: lagging.tail().sequence(),
        anchor_hash: lagging.tail().history_hash(),
        designation_digest: [0x5c; 32],
    };
    assert!(matches!(
        ports.step_epoch(request).unwrap(),
        riffdb_storage_api::EpochStepOutcomeV1::Stepped(_)
    ));
    let stepped = published(&ports);
    assert_ne!(stepped.lineage(), lagging.lineage());
    assert!(lagging.lineage().continues_into(stepped.lineage()));
    let later = journal(&mut ports, 3, 2);
    age(&ports);
    assert!(
        ports
            .replication_hold_advance_offers_v3()
            .unwrap()
            .offer(id(), lagging.lineage(), lagging.tail(), || Some(None))
            .unwrap()
    );
    barrier_drain(&ports);
    assert_eq!(
        persisted(&ports).1,
        lagging.tail(),
        "an offer under the pre-step lineage persists"
    );
    // Its next offer under the stepped lineage persists too.
    age(&ports);
    assert!(offer(&ports, later.tail()));
    let _ = journal(&mut ports, 5, 1);
    barrier_drain(&ports);
    assert_eq!(persisted(&ports).1, later.tail());
}
