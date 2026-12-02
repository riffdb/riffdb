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

const SECOND: [u8; 16] = [0x5e; 16];

fn second() -> HoldId {
    HoldId::new(SECOND).unwrap()
}

/// Attaches a second follower hold at `at`.
fn attach_second(ports: &RedbOperationalPorts, at: History) {
    let bootstrap = Hold::new(second(), Kind::Bootstrap, at.lineage(), at.tail());
    let mut control = ports.replication_source_control();
    control.register(bootstrap).unwrap();
    control.attach_bootstrap(bootstrap).unwrap();
}

/// Offers both followers' advance to `point` and ages both slots.
fn offer_both(ports: &RedbOperationalPorts, point: riffdb_storage_api::ChangelogHistoryPointV3) {
    let history = published(ports);
    let offers = ports.replication_hold_advance_offers_v3().unwrap();
    for hold in [id(), second()] {
        assert!(
            offers
                .offer(hold, history.lineage(), point, || Some(None))
                .unwrap()
        );
    }
    let mut slots = ports.shared.hold_advance_offers.slots().unwrap();
    for slot in slots.values_mut() {
        slot.last = slot
            .last
            .and_then(|last| last.checked_sub(HOLD_ADVANCE_INTERVAL));
    }
}

/// Runs `turns` of the source owner's online reclamation and sums its
/// validation retirements on a moved epoch and its `ChangedQualification`
/// admission yields.
fn owner_turns(control: &mut ReplicationSourceControl, turns: usize) -> (u64, u64) {
    let mut sum = (0, 0);
    for _ in 0..turns {
        control.reclaim_history_online().unwrap();
        sum.0 += control.validation_phases()[2];
        // `AdmissionYield::ChangedQualification`'s index.
        sum.1 += control.admission_yields()[3];
    }
    sum
}

// ADR-0413 Amendment 2 decision 4: under steady writes with two attached
// followers, every carrying commit persists both advances, and the source
// owner rebases its validation across each one, so no carried advance
// retires it or yields its admission. The counts are printed for the
// package's before and after measurement.
#[test]
// req: REP-006
fn carried_advances_under_steady_writes_with_two_followers_retire_no_validation() {
    let (_scope, mut ports, at) = attached();
    attach_second(&ports, at);
    let mut control = ports.replication_source_control();
    let _ = owner_turns(&mut control, 8);
    let rounds = 24_u64;
    let (mut invalidations, mut yields) = (0, 0);
    let before = ports.shared.hold_advance_offers.counts();
    for round in 0..rounds {
        let acknowledged = journal(&mut ports, round * 2, 2);
        offer_both(&ports, acknowledged.tail());
        if round % 2 == 0 {
            barrier_drain(&ports);
        } else {
            background_checkpoint(&ports);
        }
        let (retired, yielded) = owner_turns(&mut control, 4);
        invalidations += retired;
        yields += yielded;
    }
    let (carried, advances) = ports.shared.hold_advance_offers.counts();
    eprintln!(
        "carried-hold-advance-qualification carried={} advances={} invalidations={invalidations} changed_qualification_yields={yields}",
        carried - before.0,
        advances - before.1
    );
    assert_eq!(carried - before.0, rounds, "each round carries");
    assert_eq!(advances - before.1, rounds * 2, "both followers advance");
    assert_eq!(invalidations, 0, "a carried advance retired the validation");
    assert_eq!(yields, 0, "a carried advance yielded the admission");
}

/// Steps the source owner until its validation is complete and bound to
/// the current epoch.
fn validated(control: &mut ReplicationSourceControl, ports: &RedbOperationalPorts) {
    for _ in 0..16 {
        if control
            .online_validation
            .as_ref()
            .is_some_and(|walk| walk.is_complete() && walk.qualifies(epoch(ports)))
        {
            return;
        }
        control.reclaim_history_online().unwrap();
    }
    panic!("the owner's validation completes");
}

/// The drained frames' own footprint is not an append, as when a drained
/// frame writes another `RetainedHistory` row. For a direct write, the
/// drain's footprint is combined with the write's own before its commit.
fn with_another_drained_write(ports: &RedbOperationalPorts, carry: fn(&RedbOperationalPorts)) {
    ports
        .shared
        .hold_advance_offers
        .other_retained_write_for_test
        .store(true, Ordering::Release);
    carry(ports);
}

// ADR-0413 Amendment 2 decisions 4 and 10: at each carrying site, the
// carried advance moves the epoch once, and the source owner rebases its
// completed validation across it; another `RetainedHistory` write in the
// same commit revokes it. The final clean close also writes its lifecycle
// row and receipt, so its commit always revokes, and no owner outlives it.
#[test]
// req: REP-006
fn the_owner_rebases_across_each_carried_advance_unless_another_write_moved_the_epoch() {
    type Carry = fn(&RedbOperationalPorts);
    let sites: [(&str, Carry, Carry); 3] = [
        ("barrier drain", barrier_drain, |ports| {
            with_another_drained_write(ports, barrier_drain)
        }),
        ("background checkpoint", background_checkpoint, |ports| {
            with_another_drained_write(ports, background_checkpoint)
        }),
        ("direct write drain", direct_write, |ports| {
            with_another_drained_write(ports, direct_write)
        }),
    ];
    for (site, carry, carry_with_other) in sites {
        for other in [false, true] {
            let (_scope, mut ports, _) = attached();
            let mut control = ports.replication_source_control();
            let acknowledged = journal(&mut ports, 0, 3);
            validated(&mut control, &ports);
            let bound = epoch(&ports);
            assert!(offer(&ports, acknowledged.tail()), "{site}");
            if other {
                carry_with_other(&ports);
            } else {
                carry(&ports);
            }
            assert_eq!(persisted(&ports).1, acknowledged.tail(), "{site} carried");
            assert_eq!(epoch(&ports), bound + 1, "{site}: the epoch moves once");
            // The owner's next off-gate proof turn: it rebases or revokes,
            // and takes no writer turn of its own.
            let retired = control.advance_source_proof_off_gate().unwrap()[2];
            assert_eq!(epoch(&ports), bound + 1, "{site}");
            let kept = control
                .online_validation
                .as_ref()
                .is_some_and(|walk| walk.is_complete() && walk.qualifies(bound + 1));
            if other {
                assert_eq!(retired, 1, "{site}: another write revokes");
                assert!(!kept, "{site}: another write revokes");
            } else {
                assert_eq!(retired, 0, "{site}: the owner rebases");
                assert!(kept, "{site}: the rebased validation stays complete");
            }
        }
    }
}

// ADR-0413 Amendment 2 decision 4: the walk is qualified for the carried
// epoch only once its rebase succeeded. A rebase whose continuation fails
// after it began rebinding the walk's evidence leaves the walk qualified for
// no epoch, so no admission uses the partly rebound state, and the owner
// retires it.
#[test]
// req: REP-006
fn a_failed_rebase_leaves_the_walk_qualified_for_no_epoch_and_the_owner_retires_it() {
    for through_owner in [false, true] {
        let (_scope, mut ports, _) = attached();
        let mut control = ports.replication_source_control();
        let acknowledged = journal(&mut ports, 0, 3);
        validated(&mut control, &ports);
        let bound = epoch(&ports);
        assert!(offer(&ports, acknowledged.tail()));
        barrier_drain(&ports);
        assert_eq!(
            epoch(&ports),
            bound + 1,
            "the carried advance moves the epoch"
        );
        crate::changelog_v3_retained_validation::rebind_fault::arm();
        if through_owner {
            assert!(
                control.advance_source_proof_off_gate().is_err(),
                "the owner's turn fails with its rebase"
            );
            assert!(
                control.online_validation.is_none(),
                "the owner retires a walk whose rebase failed"
            );
            continue;
        }
        let outcomes = ports
            .shared
            .hold_advance_offers
            .rebase_at(bound + 1)
            .expect("the carrying commit recorded its advances");
        let walk = control.online_validation.as_mut().unwrap();
        walk.release_completed_pin();
        let source = ports.shared.capture_source_validation_pin().unwrap();
        assert!(
            walk.rebase_carried_hold_advance(source, &outcomes, bound + 1)
                .is_err()
        );
        assert!(
            !walk.qualifies(bound + 1),
            "a failed rebase is not qualified for the carried epoch"
        );
        assert!(
            !walk.qualifies(bound),
            "a failed rebase is not qualified for its bound epoch either"
        );
    }
}

// ADR-0413 Amendment 2 decision 4: the owner rebases only across a carried
// advance whose commit alone moved the epoch to the current one. When a
// separate source-control write moves the epoch again between the carrying
// commit and the owner's rebase, the recorded advances are stale, and the
// owner revokes its validation instead of rebasing across both moves.
#[test]
// req: REP-006
fn an_epoch_move_between_the_carrying_commit_and_the_rebase_revokes_the_validation() {
    let (_scope, mut ports, at) = attached();
    let mut control = ports.replication_source_control();
    let acknowledged = journal(&mut ports, 0, 3);
    validated(&mut control, &ports);
    let bound = epoch(&ports);
    assert!(offer(&ports, acknowledged.tail()));
    barrier_drain(&ports);
    assert_eq!(
        epoch(&ports),
        bound + 1,
        "the carried advance moves the epoch"
    );
    assert!(
        ports
            .shared
            .hold_advance_offers
            .rebase_at(bound + 1)
            .is_some(),
        "the carrying commit alone moved the epoch"
    );
    // A separate source-control write lands before the owner's next turn.
    attach_second(&ports, at);
    let moved = epoch(&ports);
    assert!(moved > bound + 1, "the separate write moves the epoch");
    assert!(
        ports.shared.hold_advance_offers.rebase_at(moved).is_none(),
        "no carried advance alone moved the epoch to the current one"
    );
    let retired = control.advance_source_proof_off_gate().unwrap()[2];
    assert_eq!(retired, 1, "the owner revokes its validation");
    assert!(
        !control
            .online_validation
            .as_ref()
            .is_some_and(|walk| walk.qualifies(bound + 1) || walk.qualifies(moved)),
        "no validation survives a move the owner cannot rebase across"
    );
}
