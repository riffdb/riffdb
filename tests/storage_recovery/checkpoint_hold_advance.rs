//! `ADR-0413` Amendment 2 over a real store and process: under the Standard
//! profile a follower hold's persisted advance is carried by a transaction
//! that already materializes the published journal suffix (the background
//! checkpoint, a direct write's drain) or by the final clean close. It commits
//! with that transaction or not at all and appends no receipt. After a crash
//! either side of the checkpoint's commit the store reads exactly the old or
//! the new hold bytes, the same on every reopen, and retains history at or
//! above the hold. An idle store carries nothing.
// req: REP-006

use super::*;
use riffdb_storage_redb::RedbCheckpointTestPoint as Point;

const CRASH_EDGE: &str = "RIFFDB_HOLD_ADVANCE_CRASH_EDGE";
const CRASH_PATH: &str = "RIFFDB_HOLD_ADVANCE_CRASH_PATH";
const FOLLOWER: [u8; 16] = [0x6c; 16];

fn seal(
    ports: &RedbOperationalPorts,
    ordinal: u64,
) -> <RedbDurabilityEpoch as DeferredCommandEpoch>::Fence {
    let epoch = ports
        .begin_deferred_command_epoch()
        .expect("begin command epoch");
    DeferredCommandEpoch::seal(apply_unpublished_command_fixture(
        epoch,
        &command_fixture_at(ordinal),
    ))
    .expect("seal complete command graph")
}

fn history(ports: &RedbOperationalPorts) -> riffdb_storage_api::ChangelogHistoryStateV3 {
    ports
        .published_changelog_snapshot_v3()
        .expect("published snapshot")
        .authoritative_state_v3()
        .expect("authoritative state")
        .history()
}

fn hold_id() -> riffdb_storage_api::ReplicationSourceHoldIdV1 {
    riffdb_storage_api::ReplicationSourceHoldIdV1::new(FOLLOWER).expect("hold id")
}

/// The persisted follower hold's fence, the only follower registered.
fn persisted(ports: &RedbOperationalPorts) -> riffdb_storage_api::ChangelogHistoryPointV3 {
    let progress = ports
        .published_changelog_snapshot_v3()
        .expect("published snapshot")
        .replication_source_progress_v3()
        .expect("source progress");
    assert_eq!(progress.follower_count(), 1);
    progress.oldest_acknowledged().expect("the follower's hold")
}

/// The follower hold row's exact bytes, read from the closed store.
fn hold_bytes(path: &Path) -> Vec<u8> {
    let database = Database::open(path).expect("open the closed store");
    let transaction = database.begin_read().expect("read");
    let table = transaction
        .open_table(TableDefinition::<&[u8], &[u8]>::new(
            riffdb_storage_api::AuthoritativeNamespaceV1::ReplicationSourceHolds.table(),
        ))
        .expect("source holds");
    let key = riffdb_storage_api::ReplicationSourceHoldV1::storage_key_for(
        hold_id(),
        riffdb_storage_api::ReplicationSourceHoldKindV1::FollowerAcknowledgement,
    );
    let row = table
        .get(key.as_slice())
        .expect("hold row")
        .expect("present");
    row.value().to_vec()
}

/// Counts the hold receipts after `after`: a carried advance appends none.
fn hold_receipts_after(
    ports: &RedbOperationalPorts,
    after: riffdb_storage_api::ChangelogHistoryPointV3,
) -> usize {
    let pin = ports
        .published_changelog_snapshot_v3()
        .expect("published snapshot");
    let lineage = pin
        .authoritative_state_v3()
        .expect("state")
        .history()
        .lineage();
    let mut cursor = pin
        .changelog_receipts_v3(lineage, after)
        .expect("retained receipts");
    let mut holds = 0;
    while let Some(receipt) = cursor.next_receipt().expect("next receipt") {
        if matches!(
            receipt.attribution(),
            riffdb_storage_api::ChangelogAttributionV3::ReplicationSourceHold
        ) {
            holds += 1;
        }
    }
    holds
}

/// Offers `point` as the follower's acknowledged point, as the source does.
fn offer(ports: &RedbOperationalPorts, point: riffdb_storage_api::ChangelogHistoryStateV3) {
    assert!(
        ports
            .replication_hold_advance_offers_v3()
            .expect("Standard carries hold advances")
            .offer(hold_id(), point.lineage(), point.tail(), || Some(None))
            .expect("offer")
    );
}

/// A completed command database with one follower hold registered at its
/// tail, closed cleanly. Returns the registered fence, the row's bytes and
/// the tail after the registration's own receipt.
fn prepare(
    path: &Path,
) -> (
    riffdb_storage_api::ChangelogHistoryPointV3,
    Vec<u8>,
    riffdb_storage_api::ChangelogHistoryPointV3,
) {
    prepare_command_database(path);
    let ports = open_operational_completed_fixture(RedbStore::open(path).expect("open"));
    seal(&ports, 1).wait().expect("first command");
    let at = history(&ports);
    ports
        .shared_ports()
        .register_replication_source_hold_v3(riffdb_storage_api::ReplicationSourceHoldV1::new(
            hold_id(),
            riffdb_storage_api::ReplicationSourceHoldKindV1::FollowerAcknowledgement,
            at.lineage(),
            at.tail(),
        ))
        .expect("register the follower hold");
    let registered = persisted(&ports);
    assert_eq!(registered, at.tail());
    assert_eq!(
        hold_receipts_after(&ports, at.tail()),
        1,
        "the registration is a hold receipt, which the count sees"
    );
    let baseline = history(&ports).tail();
    drop(ports);
    (registered, hold_bytes(path), baseline)
}

#[test]
fn checkpoint_hold_advance_crash_child() {
    let Ok(edge) = std::env::var(CRASH_EDGE) else {
        return;
    };
    let path = PathBuf::from(std::env::var_os(CRASH_PATH).expect("child database path"));
    let (controller, schedule) = RedbTestController::checkpoint_schedule();
    let ports = open_operational_completed_fixture(
        RedbStore::open_with_test_controller(&path, controller).expect("child controlled open"),
    );
    seal(&ports, 2).wait().expect("journal a command");
    // The follower acknowledged the journaled command; its point is offered
    // to the next transaction that materializes the suffix.
    offer(&ports, history(&ports));
    schedule.arm(Point::BeforeMaterialization);
    schedule.request_checkpoint();
    let point = match edge.as_str() {
        "checkpoint-staged" => Point::BeforeCheckpointCommit,
        "checkpoint-durable" => Point::Materialized,
        _ => panic!("unknown fixed crash edge"),
    };
    schedule.arm(point);
    let third = seal(&ports, 3);
    schedule.wait(Point::BeforeMaterialization);
    third
        .wait()
        .expect("acknowledge a newer suffix before the commit");
    schedule.release(Point::BeforeMaterialization);
    schedule.wait(point);
    // Abrupt process exit, without destructors or a graceful close, with the
    // background checkpoint held either side of its Immediate commit.
    std::process::exit(73);
}

#[test]
fn a_checkpoint_carrying_a_hold_advance_recovers_the_old_or_the_new_hold() {
    for (edge, advanced) in [("checkpoint-staged", false), ("checkpoint-durable", true)] {
        let path = TestDatabasePath::new("checkpoint-hold-advance-crash");
        let (registered, registered_bytes, baseline) = prepare(&path.0);
        let output = Command::new(std::env::current_exe().expect("test executable"))
            .args([
                "--exact",
                "checkpoint_hold_advance::checkpoint_hold_advance_crash_child",
                "--nocapture",
            ])
            .env(CRASH_EDGE, edge)
            .env(CRASH_PATH, &path.0)
            .stdin(Stdio::null())
            .output()
            .expect("run crash child");
        assert_eq!(output.status.code(), Some(73), "{edge}: {output:?}");
        let mut recovered: Option<Vec<u8>> = None;
        for reopen in 0..2 {
            let ports = open_operational_completed_fixture(
                RedbStore::open(&path.0).expect("crash recovery"),
            );
            let hold = persisted(&ports);
            let history = history(&ports);
            if advanced {
                assert!(
                    hold.sequence() > registered.sequence(),
                    "{edge}: the durable checkpoint carried the advance"
                );
            } else {
                assert_eq!(
                    hold, registered,
                    "{edge}: the uncommitted advance is absent"
                );
            }
            // The carried advance appended no hold receipt.
            assert_eq!(hold_receipts_after(&ports, baseline), 0, "{edge}");
            // History at or above the hold is retained.
            assert!(history.minimum_resume().precedes_or_equals(hold));
            assert!(hold.precedes_or_equals(history.tail()));
            drop(
                ports
                    .published_changelog_snapshot_v3()
                    .expect("published snapshot")
                    .changelog_receipts_v3(history.lineage(), hold)
                    .expect("the history at the hold is retained"),
            );
            drop(ports);
            // Exactly the old or the new bytes, the same on every reopen.
            let bytes = hold_bytes(&path.0);
            assert_eq!(bytes == registered_bytes, !advanced, "{edge}");
            match &recovered {
                None => recovered = Some(bytes),
                Some(first) => assert_eq!(&bytes, first, "{edge}: reopen {reopen} moved the hold"),
            }
        }
    }
}

#[test]
fn a_direct_write_drain_and_a_clean_close_carry_the_advance_and_an_idle_store_none() {
    let path = TestDatabasePath::new("hold-advance-carrying-sites");
    let (registered, _, baseline) = prepare(&path.0);
    let ports = open_operational_completed_fixture(RedbStore::open(&path.0).expect("open"));

    // An idle store has nothing to materialize, so a drain carries nothing.
    let idle = history(&ports);
    offer(&ports, idle);
    ports
        .shared_ports()
        .flush_journal_checkpoint_for_online_cutover()
        .expect("drain an idle store");
    assert_eq!(persisted(&ports), registered, "an idle drain carries none");

    // A direct write drains the published suffix first and carries the offer
    // with it; it appends its own receipt and no hold receipt.
    seal(&ports, 2).wait().expect("journal a command");
    let journaled = history(&ports);
    offer(&ports, journaled);
    // An outbox claim is no longer a direct write under Standard: it commits
    // as a journal frame (ADR-0418 decisions 1 and 9). The direct write here
    // re-records the application sequence allocator the command left.
    ports
        .shared_ports()
        .record_application_commit_sequence_for_test(
            riffdb_types::CommitSequence::new(2).expect("sequence"),
        )
        .expect("a direct write");
    assert_eq!(
        persisted(&ports),
        journaled.tail(),
        "the direct write's drain carried the advance"
    );
    assert_eq!(hold_receipts_after(&ports, baseline), 0, "no hold receipt");

    drop(ports);

    // The final clean close carries an offer the store has been idle since,
    // and appends no receipt. A reopen starts with no offer or interval.
    let ports = open_operational_completed_fixture(RedbStore::open(&path.0).expect("reopen"));
    seal(&ports, 3).wait().expect("journal a command");
    ports
        .shared_ports()
        .flush_journal_checkpoint_for_online_cutover()
        .expect("materialize the suffix");
    let closing = history(&ports);
    offer(&ports, closing);
    assert_eq!(persisted(&ports), journaled.tail());
    assert_eq!(
        ports.complete_graceful_close().lifecycle(),
        riffdb_storage_redb::GracefulLifecycleOutcomeV1::CleanCommitted,
        "a carried advance never fails the clean close"
    );
    drop(ports);
    let reopened = open_operational_completed_fixture(RedbStore::open(&path.0).expect("reopen"));
    assert_eq!(
        persisted(&reopened),
        closing.tail(),
        "the clean close carried it"
    );
    assert_eq!(
        hold_receipts_after(&reopened, baseline),
        0,
        "no hold receipt"
    );
}

// `ADR-0413` Amendment 2 decision 2 with `ADR-0380` decisions 5 and 8: while
// the store's cutover flag is set, a drain that materializes the published
// suffix carries no offered advance, so the hold row stays exactly as it was.
// Once the flag is released the next carrying commit persists it, still
// without a receipt.
#[test]
fn a_set_cutover_flag_carries_no_hold_advance() {
    let path = TestDatabasePath::new("hold-advance-cutover-flag");
    let (registered, registered_bytes, baseline) = prepare(&path.0);
    let ports = open_operational_completed_fixture(RedbStore::open(&path.0).expect("open"));

    seal(&ports, 2).wait().expect("journal a command");
    let journaled = history(&ports);
    offer(&ports, journaled);
    ports.shared_ports().seal_for_cutover_proposal();
    ports
        .shared_ports()
        .flush_journal_checkpoint_for_online_cutover()
        .expect("the cutover's own drain");
    assert_eq!(
        persisted(&ports),
        registered,
        "a drain under the cutover flag carries none"
    );
    assert_eq!(hold_receipts_after(&ports, baseline), 0, "no hold receipt");
    ports.shared_ports().release_cutover_seal();
    drop(ports);
    // The flag's drain left the row's exact bytes; the reopen took no offer
    // with it.
    assert_eq!(hold_bytes(&path.0), registered_bytes);

    let ports = open_operational_completed_fixture(RedbStore::open(&path.0).expect("reopen"));
    seal(&ports, 3).wait().expect("journal a command");
    let later = history(&ports);
    offer(&ports, later);
    ports
        .shared_ports()
        .flush_journal_checkpoint_for_online_cutover()
        .expect("drain after the flag");
    assert_eq!(
        persisted(&ports),
        later.tail(),
        "carried once the flag is released"
    );
    assert_eq!(hold_receipts_after(&ports, baseline), 0, "no hold receipt");
}

// A follower reopened after its source stepped its epoch acknowledges under
// the lineage it applied before the step (ADR-0403 decision 6). That lineage
// continues into the source's, so a carrying commit persists the offer as the
// acknowledgement path does (ADR-0296); the hold does not freeze at its
// pre-step point for the stream's life.
#[test]
fn an_advance_offered_under_the_lineage_before_an_epoch_step_is_carried() {
    use riffdb_storage_api::EpochStepPort as _;
    let path = TestDatabasePath::new("hold-advance-epoch-step");
    let (registered, _, baseline) = prepare(&path.0);
    let ports = open_operational_completed_fixture(RedbStore::open(&path.0).expect("open"));
    seal(&ports, 2).wait().expect("journal a command");
    let applied = history(&ports);
    let request = riffdb_storage_api::EpochStepRequestV1 {
        to_epoch: applied
            .lineage()
            .leadership_epoch()
            .checked_next()
            .expect("next epoch"),
        history_incarnation: applied.lineage().history_incarnation(),
        anchor_sequence: applied.tail().sequence(),
        anchor_hash: applied.tail().history_hash(),
        designation_digest: [0x6d; 32],
    };
    assert!(matches!(
        ports.shared_ports().step_epoch(request).expect("step"),
        riffdb_storage_api::EpochStepOutcomeV1::Stepped(_)
    ));
    let stepped = history(&ports);
    assert_ne!(stepped.lineage(), applied.lineage());
    assert!(applied.lineage().continues_into(stepped.lineage()));
    assert_eq!(persisted(&ports), registered);

    // The follower names the point it applied under the pre-step lineage.
    offer(&ports, applied);
    seal(&ports, 3).wait().expect("journal a command");
    ports
        .shared_ports()
        .flush_journal_checkpoint_for_online_cutover()
        .expect("materialize the suffix");
    assert_eq!(
        persisted(&ports),
        applied.tail(),
        "the pre-step lineage's point is carried"
    );
    assert_eq!(hold_receipts_after(&ports, baseline), 0, "no hold receipt");
}
