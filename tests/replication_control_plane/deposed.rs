//! ADR-0410 Amendment 9 over real daemons: a primary deposed by a `Fork`
//! of another node probes its designee with a follower open of its own
//! lineage and tail under its membership hold, then re-attaches as any
//! member: at the anchor's predecessor tail by converting its store in place,
//! below it by a rebuild. Until the designee answers it writes nothing.
// req: CPC-011

use super::failover::{Voters, await_designee, name, released_on};
use super::*;

/// The deposed primary's store instance identity, read while it is stopped.
pub(super) fn instance(voters: &Voters, id: u64) -> Option<riffdb_types::StoreInstanceId> {
    riffdb_storage_redb::probe_store_identity(voters.fixture.database(name(id)))
        .unwrap()
        .unwrap()
        .store_instance
}

/// Waits until nodes 2 and 3 both applied commit `written`, so the one not
/// designated is exactly at the designee's predecessor tail.
pub(super) async fn applied_by_both(voters: &Voters, written: u64, deadline: Instant) {
    for id in [2, 3] {
        while super::fences::applied_on(voters, id)
            .await
            .is_none_or(|applied| applied < written)
        {
            assert!(
                Instant::now() < deadline,
                "node {id} never applied the write"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

/// Node `id`'s closed store is an attached follower in `designee`'s
/// incarnation holding commit `sequence`.
pub(super) fn attached_in_incarnation_of(voters: &Voters, id: u64, designee: u64, sequence: u64) {
    let lineage = super::failover::primary_lineage(voters, designee);
    let history = super::oracle::follower(&voters.fixture.database(name(id)))
        .journal_tail_history()
        .unwrap();
    assert_eq!(
        history.lineage().history_incarnation(),
        lineage.history_incarnation(),
        "node {id} is in the designee's incarnation"
    );
    assert!(
        history
            .tail()
            .frontier()
            .application()
            .is_some_and(|head| head.get() >= sequence),
        "node {id} holds every released commit"
    );
}

/// Kills node 1 once both followers have acknowledged its own durable
/// tail, so it dies at T with no frame past it, waits for
/// one follower to be designated by `Fork` and the other to cross, and
/// returns the designee, the other follower, node 1's instance and its
/// tail as killed.
async fn killed_at_the_fork_point(
    voters: &mut Voters,
    deadline: Instant,
) -> (
    u64,
    u64,
    Option<riffdb_types::StoreInstanceId>,
    riffdb_storage_api::ChangelogHistoryPointV3,
) {
    let (points, path) = super::fences::acknowledged_points_environment(voters);
    voters.form_with(&[(points, &path)], &[], deadline).await;
    let acknowledged = released_on(voters, 1, 0x72, deadline).await;
    let written = acknowledged.commit_sequence.unwrap();
    applied_by_both(voters, written, deadline).await;
    let held = super::fences::followers_acknowledge_primary_tail(voters, deadline).await;
    voters.kill(1);
    let before = instance(voters, 1);
    let stopped = primary_history(voters, 1).tail();
    assert_eq!(
        (stopped.sequence().get(), stopped.history_hash().to_vec()),
        (held.1, held.2),
        "node 1 dies at the tail both followers hold"
    );
    let (designee, _) = await_designee(voters, None, deadline);
    let other = 5 - designee;
    expect_line(
        voters.node(other),
        &format!("{OBSERVED}\tfork-crossed"),
        deadline,
    );
    (designee, other, before, stopped)
}

/// With the other voter stopped, only node 1 can acknowledge a release:
/// a fresh write's release proves it follows. Then both stop, node 1 kept
/// its store instance, the designee holds no bootstrap hold, and node 1 is
/// attached in the designee's incarnation.
async fn assert_converted(
    voters: &mut Voters,
    designee: u64,
    other: u64,
    before: &Option<riffdb_types::StoreInstanceId>,
    deadline: Instant,
) {
    voters.stop(other);
    let fresh = released_on(voters, designee, 0x73, deadline).await;
    assert!(
        !fresh.replayed,
        "the converted node acknowledges new writes"
    );
    voters.stop(1);
    voters.stop(designee);
    assert_eq!(instance(voters, 1), *before, "the store keeps its identity");
    assert_eq!(
        super::bootstrap::bootstrap_holds(voters, designee),
        0,
        "no bootstrap hold"
    );
    attached_in_incarnation_of(voters, 1, designee, fresh.commit_sequence.unwrap());
}

/// Amendment 9 decisions 1 to 3 and item 9: the first primary dies at the
/// fork point, both followers holding its last write. Restarted once under
/// `RIFFDB_TEST_HOLD_PRIMARY_OPEN_UNTIL_DEPOSED`, it applies the `Fork` of
/// its follower before any primary open and exits with its tail where it
/// was killed. Restarted, it is deposed at start: it keeps its primary
/// store and probes the designee at T, which sends its `Fork` anchor alone
/// with no receipt; it converts its store in one transaction into a
/// follower attached at the anchor, with no bootstrap hold and no rebuild,
/// under the same store instance. With the other voter stopped, its
/// acknowledgement alone releases a write. RED before Amendment 9: it never
/// follows.
// req: CPC-011
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deposed_primary_at_the_fork_point_crosses_in_place_without_a_bootstrap() {
    let deadline = Instant::now() + 8 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(0x7a).await;
    let (designee, other, before, stopped) = killed_at_the_fork_point(&mut voters, deadline).await;

    voters.start(1, &[("RIFFDB_TEST_HOLD_PRIMARY_OPEN_UNTIL_DEPOSED", "1")]);
    let held = until_exited(
        &mut voters,
        "held",
        &["deposed-", "follower-", "suffix-"],
        deadline,
    );
    assert!(
        held.contains(&format!("{OBSERVED}\tprimary-open-held\tdeposed")),
        "node 1 applied its deposing designation before a primary open: {held:?}"
    );
    assert_eq!(
        primary_history(&voters, 1).tail(),
        stopped,
        "the held start wrote no frame"
    );

    voters.start(1, &[]);
    let seen = observe_until(
        &voters,
        "deposed-crossed",
        &[
            "rebuilt",
            "deposed-at-runtime",
            "deposed-answer\tbehind",
            "deposed-answer\ttruncate",
            "deposed-answer\tdiverged",
            "deposed-crossing-refused",
            "suffix-intent",
        ],
        deadline,
    );
    assert!(
        seen.contains(&format!("{OBSERVED}\tdeposed-answer\tanchor")),
        "the designee sent its anchor alone: {seen:?}"
    );
    assert_eq!(
        probed_tail(&seen, stopped),
        point_of(stopped),
        "every probe names the tail at T"
    );
    assert_converted(&mut voters, designee, other, &before, deadline).await;
    assert!(
        suffix_receipts(&voters, designee).is_empty(),
        "an open at T commits no receipt"
    );
}

/// Amendment 9 decision 1 at runtime with Amendment 10: the first primary
/// dies at the fork point and restarts before it applies the `Fork` that
/// deposes it, so it runs its primary open, which writes a source-only
/// frame past T. Once it applies the designation it closes its primary
/// graph and probes at that tail; the designee commits one receipt and
/// answers `TRUNCATE_SUFFIX`, and the node converts in place under its
/// intent, with no bootstrap hold and the same instance, and its
/// acknowledgement alone releases a write.
// req: CPC-011, CPC-019
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_primary_deposed_at_runtime_past_the_fork_point_converts_after_its_receipt() {
    let deadline = Instant::now() + 8 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(0x83).await;
    let (designee, other, before, stopped) = killed_at_the_fork_point(&mut voters, deadline).await;

    voters.start(1, &[]);
    let seen = observe_until(
        &voters,
        "deposed-crossed",
        &[
            "rebuilt",
            "deposed-answer\tbehind",
            "deposed-answer\tdiverged",
            "deposed-crossing-refused",
            "suffix-not-source-only",
            "suffix-intent\tSibling",
        ],
        deadline,
    );
    for wanted in [
        "deposed-at-runtime",
        "deposed-answer\ttruncate",
        "suffix-intent\tInPlace",
        "suffix-anchor",
    ] {
        assert!(
            seen.contains(&format!("{OBSERVED}\t{wanted}")),
            "node 1 never observed {wanted}: {seen:?}"
        );
    }
    let tail = probed_tail(&seen, stopped);
    assert!(
        tail.0 > stopped.sequence().get(),
        "the primary open wrote past T"
    );
    assert_converted(&mut voters, designee, other, &before, deadline).await;
    assert!(no_suffix_intent(&voters, 1), "the intent is removed");
    assert_one_receipt(&voters, designee, &tail);
}

/// Amendment 9 decision 2: a probe the designee answers `UNAVAILABLE` is
/// retried with bounded backoff, never under the follower start's readiness
/// timeout. The first primary dies at the fork point and is deposed at
/// runtime; its designee's first twelve answers are `UNAVAILABLE`, longer in
/// all than that 30 s timeout. Each undecided restart is retried, the
/// generation is never failed, and the node then converts in place and
/// acknowledges a write. RED before the fix: the probe ran inside the
/// timeout, the restart failed `maintenance_driver` and the generation stayed
/// quarantined.
// req: CPC-011
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deposed_primary_retries_an_unavailable_designee_without_failing_its_generation() {
    let deadline = Instant::now() + 8 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(0x84).await;
    voters.form(&[], deadline).await;
    let acknowledged = released_on(&voters, 1, 0x72, deadline).await;
    applied_by_both(&voters, acknowledged.commit_sequence.unwrap(), deadline).await;
    voters.kill(1);
    let (designee, _) = await_designee(&voters, None, deadline);
    let other = 5 - designee;
    expect_line(
        voters.node(other),
        &format!("{OBSERVED}\tfork-crossed"),
        deadline,
    );

    voters.start(1, &[("RIFFDB_DEPOSED_PROBE_UNAVAILABLE", "12")]);
    let seen = observe_until(
        &voters,
        "follower-restarted\tOk(())",
        &[
            "follower-restarted\tErr(\"maintenance_driver\")",
            "deposed-crossing-refused",
        ],
        deadline,
    );
    let refused = |line: &str| seen.iter().filter(|seen| seen.ends_with(line)).count();
    assert_eq!(
        refused("deposed-answer\tunavailable"),
        12,
        "every refused probe was retried: {seen:?}"
    );
    assert!(
        refused("follower-restarted\tErr(\"replication_unavailable\")") >= 12,
        "each undecided restart is retried, not failed: {seen:?}"
    );
    // Answered, it converts in place at the fork point or, holding a
    // source-only frame past it that the designee never received (the
    // primary died at T, not before its next frame), is answered
    // TRUNCATE_SUFFIX and rejoins under that receipt (Amendment 8).
    assert!(
        seen.iter().any(|line| {
            line.ends_with("deposed-crossed") || line.ends_with("suffix-intent-removed")
        }),
        "the node converts once answered: {seen:?}"
    );
    voters.stop(other);
    let fresh = released_on(&voters, designee, 0x73, deadline).await;
    assert!(
        !fresh.replayed,
        "the converted node acknowledges new writes"
    );
}

/// Node `id`'s closed attached-follower store's history, read without the
/// follower open: right after a conversion's commit the primary's retired
/// sidecars are still beside it until the next start finalizes them, and a
/// follower open refuses such a store.
fn attached_history(voters: &Voters, id: u64) -> riffdb_storage_api::ChangelogHistoryStateV3 {
    riffdb_storage_redb::RedbMaintenanceStorage::acquire_for_startup_recovery(
        voters.fixture.database(name(id)),
        voters.fixture.root().join(format!("{}-backups", name(id))),
    )
    .unwrap()
    .read_attached_follower_history_state()
    .unwrap()
    .expect("an attached follower")
}

/// Node `id`'s closed primary store's history, read after recovery of its
/// committed transactions only.
pub(super) fn primary_history(
    voters: &Voters,
    id: u64,
) -> riffdb_storage_api::ChangelogHistoryStateV3 {
    riffdb_storage_redb::RedbMaintenanceStorage::acquire_for_startup_recovery(
        voters.fixture.database(name(id)),
        voters.fixture.root().join(format!("{}-backups", name(id))),
    )
    .unwrap()
    .recover_primary_history_state()
    .unwrap()
    .expect("a primary store")
}

/// The suffix receipts in node `id`'s closed store's audit, in audit order
/// (ADR-0410 Amendment 8 decision 3).
fn suffix_receipts(
    voters: &Voters,
    id: u64,
) -> Vec<riffdb_storage_api::StoredReplicationAdministrationV1> {
    administration_records(
        voters,
        id,
        riffdb_storage_api::ReplicationAdministrationActionV1::DiscardSuffix,
    )
}

/// The replication administration records of `action` in node `id`'s closed
/// store's audit, in audit order.
pub(super) fn administration_records(
    voters: &Voters,
    id: u64,
    action: riffdb_storage_api::ReplicationAdministrationActionV1,
) -> Vec<riffdb_storage_api::StoredReplicationAdministrationV1> {
    use riffdb_storage_api::{
        AdministrationAuditReader as _, AdministrationAuditScan, AdministrationAuditScanRequest,
        StorageScanLimit, StoredAdministrationAuditRecordV1,
    };
    let ports = open_primary(&voters.fixture.database(name(id)));
    let started = Instant::now();
    let mut backoff = PollBackoff::new();
    let scan = loop {
        match ports.scan_administration_audit(AdministrationAuditScanRequest::new(
            None,
            StorageScanLimit::new(500).unwrap(),
        )) {
            Err(error)
                if error.kind() == riffdb_storage_api::StorageErrorKind::Unavailable
                    && started.elapsed() < GROUP_TIMEOUT =>
            {
                backoff.pause();
            }
            scan => break scan.unwrap(),
        }
    };
    let AdministrationAuditScan::ExactEnd { records } = scan else {
        panic!("bounded administration evidence must end");
    };
    records
        .into_iter()
        .filter_map(|record| match record.into_parts().0 {
            StoredAdministrationAuditRecordV1::Replication(value) if value.action() == action => {
                Some(*value)
            }
            _ => None,
        })
        .collect()
}

/// A history point as node 1's `deposed-probe` line names it: its sequence
/// and its hash in hex.
type Probed = (u64, String);

fn point_of(point: riffdb_storage_api::ChangelogHistoryPointV3) -> Probed {
    (
        point.sequence().get(),
        point
            .history_hash()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect(),
    )
}

/// Records the tail node 1's probes in `seen` named. Every probe of the
/// deposed store names one tail (Amendment 10 decision 1), and that tail is
/// `stopped` or past it: a node restarted before it applies the designation
/// that deposes it runs its primary open first (Amendment 9 decision 1
/// applies once it applies that designation), and that open may write
/// frames past `stopped`. [`assert_source_only_past`] checks those frames.
fn note_probes(seen: &[String], probed: &mut Option<Probed>, stopped: &Probed) {
    for line in seen {
        let Some(rest) = line.strip_prefix(&format!("{OBSERVED}\tdeposed-probe\t")) else {
            continue;
        };
        let (sequence, hash) = rest.split_once('\t').expect("a probe names a point");
        let named = (sequence.parse::<u64>().unwrap(), hash.to_owned());
        assert!(
            named.0 > stopped.0 || named == *stopped,
            "the probed tail {named:?} is the stopped tail {stopped:?} or past it"
        );
        match probed {
            Some(earlier) => assert_eq!(*earlier, named, "every probe names the same tail"),
            None => *probed = Some(named),
        }
    }
}

/// The tail node 1's probes in `seen` named (see [`note_probes`]).
fn probed_tail(seen: &[String], stopped: riffdb_storage_api::ChangelogHistoryPointV3) -> Probed {
    let mut probed = None;
    note_probes(seen, &mut probed, &point_of(stopped));
    probed.expect("node 1 probed its designee")
}

/// Asserts node 1's closed primary store extends `stopped` exactly (it
/// retains that point, hash included) to the probed tail, and that every
/// frame past `stopped` is source-only, which is what keeps the range
/// convertible in place (Amendment 10 decisions 1 and 3).
fn assert_source_only_past(
    voters: &Voters,
    stopped: riffdb_storage_api::ChangelogHistoryPointV3,
    probed: &Probed,
) {
    let suffix = riffdb_storage_redb::RedbMaintenanceStorage::acquire_for_startup_recovery(
        voters.fixture.database(name(1)),
        voters.fixture.root().join(format!("{}-backups", name(1))),
    )
    .unwrap()
    .read_primary_suffix(stopped.sequence())
    .unwrap()
    .expect("node 1 is still a primary store");
    assert_eq!(
        suffix.fork_point,
        Some(stopped),
        "the store extends the stopped tail"
    );
    assert_eq!(
        point_of(suffix.tail),
        *probed,
        "its tail is the probed tail"
    );
    assert_eq!(
        suffix.first_not_source_only, None,
        "every frame past the stopped tail is source-only"
    );
}

/// Asserts the designee's store holds exactly one suffix receipt, for node
/// 1's range past `fork_point` through `tail`, the tail every probe named:
/// T's hash first, the probed tail's last, not an accepted loss, under the control-plane principal
/// with its provenance at the designee's epoch, targeting node 1's
/// registration with its hold unchanged (ADR-0410 Amendment 8 decision 3).
fn assert_one_receipt(voters: &Voters, designee: u64, tail: &Probed) {
    let receipts = suffix_receipts(voters, designee);
    assert_eq!(receipts.len(), 1, "exactly one suffix receipt");
    let receipt = &receipts[0];
    let discard = receipt.suffix_discard().expect("a discard");
    assert_eq!(discard.node_id().get(), 1, "the receipt names node 1");
    assert_eq!(
        discard.predecessor_incarnation().get(),
        voters.lineage.history_incarnation()
    );
    assert!(discard.fork_point().sequence().get() < tail.0);
    assert_eq!(
        point_of(discard.range_end()),
        *tail,
        "the range ends at the probed tail, whose digest is its last"
    );
    assert!(!discard.accepted_loss());
    assert_eq!(
        receipt.target().hold_id().as_bytes(),
        &super::failover::hold(1)
    );
    assert_eq!(
        receipt.before(),
        Some(riffdb_storage_api::ReplicationSourceHoldStateV1::Registered(receipt.after())),
        "the hold is unchanged"
    );
    let riffdb_storage_api::ReplicationAdministrationOriginV1::ControlPlane {
        principal,
        designation_epoch,
    } = receipt.origin()
    else {
        panic!("a control-plane origin");
    };
    assert_eq!(principal.principal_id().as_str(), "riffdb-control-plane");
    assert_eq!(*designation_epoch, receipt.target().leadership_epoch());
}

/// No suffix intent remains beside node `id`'s store.
pub(super) fn no_suffix_intent(voters: &Voters, id: u64) -> bool {
    store_files(voters, id).iter().all(|path| {
        !path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.ends_with("replication-suffix-intent-v1.json"))
    })
}

/// Reads node 1's observations until `done`, failing on any in `forbidden`.
pub(super) fn observe_until(
    voters: &Voters,
    done: &str,
    forbidden: &[&str],
    deadline: Instant,
) -> Vec<String> {
    let mut seen = Vec::new();
    loop {
        let line = expect_line(voters.node(1), OBSERVED, deadline);
        for refused in forbidden {
            assert!(
                !line.starts_with(&format!("{OBSERVED}\t{refused}")),
                "node 1 observed {line}"
            );
        }
        let finished = line == format!("{OBSERVED}\t{done}");
        seen.push(line);
        if finished {
            return seen;
        }
    }
}

/// Every file of node `id`'s store but its control store, by name.
fn store_files(voters: &Voters, id: u64) -> Vec<std::path::PathBuf> {
    let database = voters.fixture.database(name(id));
    let control = riffdb_storage_redb::control_store_path(&database);
    std::fs::read_dir(database.parent().unwrap())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| *path != control && path.is_file())
        .collect()
}

/// Amendment 9 decision 4 and item 9: the first primary hands off via
/// switchover (`Continue`, staying in incarnation 1) and crashes at
/// `before-commit` of its demotion conversion, so its primary store stays
/// untouched at `S_handoff_1`. Its successor commits a further write in
/// incarnation 1 with the third voter and hands off (`Continue`) to the third
/// voter at `S_handoff_2 > S_handoff_1`. When the first primary restarts, its
/// primary store is genuinely behind the new designee's anchor in its own
/// incarnation with no out-of-band rollback (ADR-0387 Amendment 10). It is
/// answered `BEHIND_FORK_ANCHOR` and rebuilt from the designee: its primary
/// store is kept until the sibling validates, then replaced, and it holds
/// every released commit in the designee's incarnation. RED before Amendment
/// 9: it never follows.
// req: CPC-011, CPC-029
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deposed_primary_behind_the_fork_point_is_rebuilt() {
    let deadline = Instant::now() + 10 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(0x7b).await;
    let crash = [("RIFFDB_DEMOTION_CUTOVER_CRASH_EDGE", "before-commit")];
    voters.form_each(&crash, [&[], &[]], deadline).await;
    let first = released_on(&voters, 1, 0x72, deadline)
        .await
        .commit_sequence
        .unwrap();
    applied_by_both(&voters, first, deadline).await;

    // Primary 1 hands off incarnation 1 to node 2 via switchover (`Continue`).
    // When node 1 attempts to convert its primary store to a follower, it
    // crashes at `before-commit`, leaving its primary store untouched at
    // `S_handoff_1` in incarnation 1.
    let request = fresh_request_id();
    loop {
        match super::switchover::switchover(&voters, 1, 2, request.clone()).await {
            Ok(Ok(_)) => break,
            Ok(Err(v1::ClusterRefusal::TargetBehind)) if Instant::now() < deadline => {}
            other => panic!("switchover 1 -> 2 failed: {other:?}"),
        }
    }
    let exit = voters.nodes[0]
        .take()
        .expect("node 1 running")
        .wait_for_exit(GROUP_TIMEOUT)
        .unwrap();
    assert!(!exit.status.success(), "node 1 must abort at before-commit");

    // Node 2 continues incarnation 1 (`Continue`), commits 0x73 with node 3,
    // and switches over to node 3 at `S_handoff_2 > S_handoff_1`.
    let later = released_on(&voters, 2, 0x73, deadline).await;
    super::failover::applied_through(&voters, 3, later.commit_sequence.unwrap(), deadline).await;
    let second_request = fresh_request_id();
    loop {
        match super::switchover::switchover(&voters, 2, 3, second_request.clone()).await {
            Ok(Ok(_)) => break,
            Ok(Err(v1::ClusterRefusal::TargetBehind)) if Instant::now() < deadline => {}
            other => panic!("switchover 2 -> 3 failed: {other:?}"),
        }
    }

    // Node 1 restarts at `S_handoff_1` (incarnation 1), strictly behind node
    // 3's anchor `S_handoff_2` in the same incarnation, with zero out-of-band
    // rollback. Both live peers answer `RollbackCheck` clean and node 3
    // answers `BEHIND_FORK_ANCHOR`, driving a full rebuild of node 1.
    let designee = 3;
    voters.start(1, &[]);
    loop {
        let line = expect_line(voters.node(1), OBSERVED, deadline);
        assert!(
            !line.starts_with(&format!("{OBSERVED}\tdeposed-answer\tanchor")),
            "a deposed primary behind the fork point never crosses: {line}"
        );
        assert!(
            !line.starts_with(&format!("{OBSERVED}\trebuild-incomplete"))
                || line.contains("Unavailable"),
            "the rebuild failed: {line}"
        );
        assert_ne!(line, format!("{OBSERVED}\trebuild-refused"));
        if line == format!("{OBSERVED}\trebuilt") {
            break;
        }
    }
    let retried = released_on(&voters, designee, 0x73, deadline).await;
    assert!(retried.replayed, "the released write survived");
    let fresh = released_on(&voters, designee, 0x74, deadline).await;
    assert!(!fresh.replayed);
    super::failover::applied_through(&voters, 1, fresh.commit_sequence.unwrap(), deadline).await;
    voters.stop(1);
    voters.stop(2);
    voters.stop(designee);
    attached_in_incarnation_of(&voters, 1, designee, fresh.commit_sequence.unwrap());
    let sidecars = journal_sidecars(&voters, 1);
    assert!(
        sidecars.is_empty() || sidecars == ["primary.redb.riffjournal"],
        "the replaced primary's sealed extents and staging journals are retired; only the new Standard follower's active journal may remain: {sidecars:?}"
    );
}

/// The journal sidecars and sealed extents beside node `id`'s store.
fn journal_sidecars(voters: &Voters, id: u64) -> Vec<String> {
    store_files(voters, id)
        .into_iter()
        .filter_map(|path| path.file_name()?.to_str().map(str::to_owned))
        .filter(|name| name.contains(".riffjournal"))
        .collect()
}

/// Amendment 9 decision 3 and item 9: the conversion is killed after its
/// journal replay, before its commit, after its commit, and after the
/// primary's sidecars and receipts are retired, which a restart over the
/// committed conversion finishes. Each kill leaves one store under the same
/// instance: before the commit the untouched primary store, which probes
/// again; after it the attached follower in the designee's incarnation.
/// Restarted once more, it follows without a bootstrap hold and its
/// acknowledgement alone releases a write. RED before Amendment 9: it never
/// follows.
// req: CPC-011
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deposed_primary_conversion_killed_at_each_step_lands_on_one_store() {
    let deadline = Instant::now() + 12 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(0x7c).await;
    let (designee, _, before, stopped) = killed_at_the_fork_point(&mut voters, deadline).await;
    // Node 1 applies the designation before any primary open, so every
    // restart below is deposed at start and probes at T.
    voters.start(1, &[("RIFFDB_TEST_HOLD_PRIMARY_OPEN_UNTIL_DEPOSED", "1")]);
    let held = until_exited(&mut voters, "held", &["deposed-", "follower-"], deadline);
    assert!(held.contains(&format!("{OBSERVED}\tprimary-open-held\tdeposed")));
    let original = voters.lineage.history_incarnation();
    for (edge, committed) in [
        ("replayed", false),
        ("before-commit", false),
        ("committed", true),
        ("retired", true),
    ] {
        voters.start(1, &[("RIFFDB_DEMOTION_CUTOVER_CRASH_EDGE", edge)]);
        let seen = until_exited(
            &mut voters,
            edge,
            &[
                "member-applied",
                "deposed-crossed",
                "deposed-at-runtime",
                "deposed-answer\ttruncate",
                "suffix-intent",
            ],
            deadline,
        );
        if !committed {
            assert!(
                seen.contains(&format!("{OBSERVED}\tdeposed-answer\tanchor")),
                "edge {edge}: the designee sent its anchor alone: {seen:?}"
            );
            assert_eq!(probed_tail(&seen, stopped), point_of(stopped));
            assert_eq!(
                primary_history(&voters, 1).tail(),
                stopped,
                "edge {edge}: the untouched primary store at T"
            );
        }
        assert_eq!(instance(&voters, 1), before, "edge {edge}: one store");
        if committed {
            let history = attached_history(&voters, 1);
            assert_ne!(
                history.lineage().history_incarnation(),
                original,
                "edge {edge}: the attached follower"
            );
        }
    }
    assert_eq!(
        journal_sidecars(&voters, 1),
        Vec::<String>::new(),
        "the primary's journal and sealed extents are retired"
    );
    voters.start(1, &[]);
    let other = 5 - designee;
    voters.stop(other);
    let fresh = released_on(&voters, designee, 0x73, deadline).await;
    assert!(
        !fresh.replayed,
        "the converted node acknowledges new writes"
    );
    voters.stop(1);
    voters.stop(designee);
    assert_eq!(instance(&voters, 1), before);
    assert_eq!(
        super::bootstrap::bootstrap_holds(&voters, designee),
        0,
        "no bootstrap hold"
    );
    attached_in_incarnation_of(&voters, 1, designee, fresh.commit_sequence.unwrap());
}

/// Node 1's closed primary store's application commit head.
fn primary_head(voters: &Voters) -> Option<u64> {
    primary_history(voters, 1)
        .tail()
        .frontier()
        .application()
        .map(|head| head.get())
}

/// Amendment 10 decisions 1 to 3 and decision 8: the primary stops cleanly
/// after both followers apply its last write, so its clean-close receipt is
/// past T. Restarted, it is answered `TRUNCATE_SUFFIX` after the designee
/// commits one receipt for its range; every frame in the range is
/// source-only, so it writes an in-place intent, opens at T for the anchor
/// and converts its store in one transaction under the same instance, with
/// no bootstrap hold, no rebuild and no intent left. Its acknowledgement
/// alone releases a write. RED: `FOREIGN_LINEAGE`.
// req: CPC-011, CPC-019
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deposed_primary_past_the_fork_point_by_source_only_frames_converts_in_place() {
    let deadline = Instant::now() + 8 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(0x7d).await;
    let (points, path) = super::fences::acknowledged_points_environment(&voters);
    voters.form_with(&[(points, &path)], &[], deadline).await;
    let acknowledged = released_on(&voters, 1, 0x72, deadline).await;
    let written = acknowledged.commit_sequence.unwrap();
    applied_by_both(&voters, written, deadline).await;
    // The write's journaled service-audit frame lands after its release,
    // and a follower's acknowledging reopen appends its stream's audit:
    // both followers must have acknowledged the primary's whole durable
    // head before it stops, or the designee's predecessor tail is below an
    // audit frame of node 1, which is not source-only, and node 1 is
    // answered for a sibling rebuild.
    super::fences::followers_acknowledge_primary_tail(&voters, deadline).await;
    voters.stop(1);
    let before = instance(&voters, 1);
    let stopped = primary_history(&voters, 1).tail();
    assert_eq!(primary_head(&voters), Some(written), "no data frame past T");
    let (designee, _) = await_designee(&voters, None, deadline);
    let other = 5 - designee;
    expect_line(
        voters.node(other),
        &format!("{OBSERVED}\tfork-crossed"),
        deadline,
    );

    voters.start(1, &[]);
    let seen = observe_until(
        &voters,
        "deposed-crossed",
        &[
            "rebuilt",
            "deposed-answer\tbehind",
            "deposed-answer\tdiverged",
            "deposed-crossing-refused",
            "suffix-not-source-only",
            "suffix-intent\tSibling",
        ],
        deadline,
    );
    for wanted in [
        "deposed-answer\ttruncate",
        "suffix-intent\tInPlace",
        "suffix-anchor",
    ] {
        assert!(
            seen.contains(&format!("{OBSERVED}\t{wanted}")),
            "node 1 never observed {wanted}: {seen:?}"
        );
    }
    let tail = probed_tail(&seen, stopped);
    voters.stop(other);
    let fresh = released_on(&voters, designee, 0x73, deadline).await;
    assert!(
        !fresh.replayed,
        "the converted node acknowledges new writes"
    );
    voters.stop(1);
    voters.stop(designee);
    assert_eq!(instance(&voters, 1), before, "the store keeps its identity");
    assert_eq!(
        super::bootstrap::bootstrap_holds(&voters, designee),
        0,
        "no bootstrap hold"
    );
    assert!(no_suffix_intent(&voters, 1), "the intent is removed");
    attached_in_incarnation_of(&voters, 1, designee, fresh.commit_sequence.unwrap());
    assert_one_receipt(&voters, designee, &tail);
}

/// Waits until node 1 exits at the kill its environment names, failing on
/// a line that shows it went past it.
pub(super) fn until_exited(
    voters: &mut Voters,
    edge: &str,
    past: &[&str],
    deadline: Instant,
) -> Vec<String> {
    let mut seen = Vec::new();
    loop {
        match super::failover::seen(voters.node(1), Duration::from_millis(200)) {
            // The edge exits the process itself, so its exit is awaited and
            // reaped rather than a kill sent, which races its reaper.
            super::failover::Seen::Exited => {
                voters.nodes[0]
                    .take()
                    .expect("node 1 running")
                    .wait_for_exit(GROUP_TIMEOUT)
                    .unwrap();
                return seen;
            }
            super::failover::Seen::Line(line) => {
                for refused in past {
                    assert!(
                        !line.starts_with(&format!("{OBSERVED}\t{refused}")),
                        "edge {edge}: it went on past the kill: {line}"
                    );
                }
                seen.push(line);
            }
            super::failover::Seen::Quiet => {
                assert!(Instant::now() < deadline, "edge {edge} never reached");
            }
        }
    }
}

/// Amendment 10 decision 8: the source-only conversion is killed after the
/// receipt, after the intent, after the anchor, before and after the
/// conversion's commit, and after the intent's removal. Each restart
/// resumes inside the one receipt: the designee holds exactly one, and node
/// 1 is one store under the same instance, the untouched primary store
/// before the commit and the attached follower after it. Restarted once
/// more, it follows without a bootstrap hold and its acknowledgement alone
/// releases a write, with no intent left.
// req: CPC-011, CPC-019
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_source_only_suffix_conversion_killed_at_each_step_lands_on_one_store() {
    let deadline = Instant::now() + 14 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(0x7e).await;
    let (points, path) = super::fences::acknowledged_points_environment(&voters);
    voters.form_with(&[(points, &path)], &[], deadline).await;
    let acknowledged = released_on(&voters, 1, 0x72, deadline).await;
    applied_by_both(&voters, acknowledged.commit_sequence.unwrap(), deadline).await;
    // As in the conversion proof above: nothing but source-only frames may
    // follow the tail both followers acknowledged.
    super::fences::followers_acknowledge_primary_tail(&voters, deadline).await;
    voters.stop(1);
    let before = instance(&voters, 1);
    let stopped = primary_history(&voters, 1).tail();
    let (designee, _) = await_designee(&voters, None, deadline);
    let original = voters.lineage.history_incarnation();
    let mut probed = None;
    for (variable, edge, committed) in [
        ("RIFFDB_SUFFIX_DISCARD_CRASH_EDGE", "receipt", false),
        ("RIFFDB_SUFFIX_DISCARD_CRASH_EDGE", "intent", false),
        ("RIFFDB_SUFFIX_DISCARD_CRASH_EDGE", "anchor", false),
        ("RIFFDB_DEMOTION_CUTOVER_CRASH_EDGE", "before-commit", false),
        ("RIFFDB_DEMOTION_CUTOVER_CRASH_EDGE", "committed", true),
        ("RIFFDB_SUFFIX_DISCARD_CRASH_EDGE", "intent-removed", true),
    ] {
        voters.start(1, &[(variable, edge)]);
        let seen = until_exited(
            &mut voters,
            edge,
            &["member-applied", "rebuil", "deposed-crossing-refused"],
            deadline,
        );
        note_probes(&seen, &mut probed, &point_of(stopped));
        assert_eq!(instance(&voters, 1), before, "edge {edge}: one store");
        // The running designee's store is read after its last stop: its
        // administration audit only appends, so exactly one receipt then is
        // at most one after every edge.
        if committed {
            let history = attached_history(&voters, 1);
            assert_ne!(
                history.lineage().history_incarnation(),
                original,
                "edge {edge}: the attached follower"
            );
        } else {
            assert_source_only_past(
                &voters,
                stopped,
                probed.as_ref().expect("node 1 probed its designee"),
            );
        }
    }
    voters.start(1, &[]);
    let other = 5 - designee;
    voters.stop(other);
    let fresh = released_on(&voters, designee, 0x73, deadline).await;
    assert!(!fresh.replayed);
    voters.stop(1);
    voters.stop(designee);
    assert_eq!(instance(&voters, 1), before);
    assert_eq!(
        super::bootstrap::bootstrap_holds(&voters, designee),
        0,
        "no bootstrap hold"
    );
    assert!(no_suffix_intent(&voters, 1), "the intent is removed");
    attached_in_incarnation_of(&voters, 1, designee, fresh.commit_sequence.unwrap());
    assert_one_receipt(
        &voters,
        designee,
        &probed.expect("node 1 probed its designee"),
    );
}

/// Prepares a primary holding an unreleased write past T: both followers
/// hold the frame it streams them before their durable append
/// (`RIFFDB_TEST_STREAM_HOLD`), so the quorum of one never releases it, and
/// all three are killed with it durable only on node 1. The followers
/// restart without the hold and designate one of themselves by `Fork`; the
/// other crosses. Returns the designee, the released write's sequence and
/// node 1's tail.
async fn primary_with_unreleased_suffix(
    voters: &mut Voters,
    deadline: Instant,
) -> (u64, u64, riffdb_storage_api::ChangelogHistoryPointV3) {
    let stream = voters.fixture.root().join("stream.hold");
    let stream_path = stream.to_str().unwrap().to_owned();
    let held = [("RIFFDB_TEST_STREAM_HOLD", stream_path.as_str())];
    voters.form_each(&[], [&held, &held], deadline).await;
    let acknowledged = released_on(voters, 1, 0x72, deadline).await;
    let written = acknowledged.commit_sequence.unwrap();
    applied_by_both(voters, written, deadline).await;
    // Both followers hold the primary's own tail before the hold, so each
    // holds the same next frame and neither is behind the other's anchor.
    super::fences::followers_hold_primary_tail(voters, deadline).await;
    std::fs::write(&stream, b"").unwrap();
    super::failover::unreleased_on(voters, 1, 0x73, deadline).await;
    for id in [2, 3] {
        expect_line(
            voters.node(id),
            &format!("{OBSERVED}\tstream-held\t"),
            deadline,
        );
    }
    voters.kill(1);
    voters.kill(2);
    voters.kill(3);
    std::fs::remove_file(&stream).unwrap();
    let tail = primary_history(voters, 1).tail();
    assert!(
        primary_head(voters).is_some_and(|head| head > written),
        "node 1 holds the unreleased write past T"
    );
    voters.start(2, &[]);
    voters.start(3, &[]);
    let (designee, _) = await_designee(voters, None, deadline);
    expect_line(
        voters.node(5 - designee),
        &format!("{OBSERVED}\tfork-crossed"),
        deadline,
    );
    (designee, written, tail)
}

/// Amendment 8 decisions 1 to 5 and 9: a primary holds an unacknowledged
/// suffix and is deposed. Restarted, it is answered `TRUNCATE_SUFFIX` after
/// the designee commits exactly one receipt naming the node, T and the
/// range, T's hash first and the old tail's last; a data frame is in the
/// range, so it writes a sibling intent and is rebuilt under the receipt.
/// It re-attaches holding none of the suffix's writes (the unreleased
/// write's retry is a new commit) and every quorum-acknowledged commit;
/// restarted again, its open commits no second receipt. RED: the open is
/// answered `FOREIGN_LINEAGE` and no receipt exists.
// req: CPC-011, CPC-019
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deposed_primary_truncates_its_quorum_suffix_after_a_durable_receipt() {
    let deadline = Instant::now() + 10 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(0x7f).await;
    let (designee, written, tail) = primary_with_unreleased_suffix(&mut voters, deadline).await;
    voters.start(1, &[]);
    let seen = observe_until(
        &voters,
        "rebuilt",
        &[
            "deposed-answer\tanchor",
            "deposed-answer\tbehind",
            "deposed-answer\tdiverged",
            "rebuild-refused",
            "suffix-intent\tInPlace",
        ],
        deadline,
    );
    for wanted in ["deposed-answer\ttruncate", "suffix-intent\tSibling"] {
        assert!(
            seen.contains(&format!("{OBSERVED}\t{wanted}")),
            "node 1 never observed {wanted}: {seen:?}"
        );
    }
    let tail = probed_tail(&seen, tail);
    // Every quorum-acknowledged commit survives; the suffix's write does not.
    let kept = released_on(&voters, designee, 0x72, deadline).await;
    assert!(kept.replayed, "the acknowledged write survives");
    assert_eq!(kept.commit_sequence, Some(written));
    let discarded = released_on(&voters, designee, 0x73, deadline).await;
    assert!(
        !discarded.replayed,
        "the unreleased write past T is not in the designee's history"
    );
    // A second open commits no second receipt.
    voters.stop(1);
    voters.start(1, &[]);
    let other = 5 - designee;
    voters.stop(other);
    let fresh = released_on(&voters, designee, 0x74, deadline).await;
    assert!(!fresh.replayed);
    voters.stop(1);
    voters.stop(designee);
    assert!(no_suffix_intent(&voters, 1), "the intent is removed");
    attached_in_incarnation_of(&voters, 1, designee, fresh.commit_sequence.unwrap());
    assert_one_receipt(&voters, designee, &tail);
}

/// Amendment 9 decision 9's past-T proof: with an unreleased write past T,
/// the deposed primary is rebuilt under one receipt, no suffix write
/// survives, and the replaced primary's journal is retired.
// req: CPC-011, CPC-019
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deposed_primary_past_the_fork_point_truncates_under_its_receipt() {
    let deadline = Instant::now() + 10 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(0x80).await;
    let (designee, _, stopped) = primary_with_unreleased_suffix(&mut voters, deadline).await;
    voters.start(1, &[]);
    let seen = observe_until(
        &voters,
        "rebuilt",
        &[
            "deposed-answer\tanchor",
            "rebuild-refused",
            "suffix-intent\tInPlace",
        ],
        deadline,
    );
    let tail = probed_tail(&seen, stopped);
    let discarded = released_on(&voters, designee, 0x73, deadline).await;
    assert!(!discarded.replayed, "no suffix write survives");
    let other = 5 - designee;
    voters.stop(other);
    let fresh = released_on(&voters, designee, 0x74, deadline).await;
    voters.stop(1);
    voters.stop(designee);
    attached_in_incarnation_of(&voters, 1, designee, fresh.commit_sequence.unwrap());
    assert_one_receipt(&voters, designee, &tail);
    let sidecars = journal_sidecars(&voters, 1);
    assert!(
        sidecars.is_empty() || sidecars == ["primary.redb.riffjournal"],
        "the replaced primary's sealed extents and staging journals are retired; only the new Standard follower's active journal may remain: {sidecars:?}"
    );
}

/// Amendment 8 decision 9: the truncation is killed after the receipt,
/// after the intent, during the transfer, and after the rebuilt store
/// attaches with the intent still present. Each restart resumes inside the
/// one receipt: the designee holds exactly one, node 1 applies nothing
/// before re-attachment, and its primary store stays intact until the swap.
/// It then re-attaches without the suffix's writes and with no intent
/// left. RED: no intent is written.
// req: CPC-011, CPC-019
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_truncation_killed_at_each_step_resumes_inside_its_receipt() {
    let deadline = Instant::now() + 16 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(0x81).await;
    let (designee, _, stopped) = primary_with_unreleased_suffix(&mut voters, deadline).await;
    let mut probed = None;
    let step = voters.fixture.root().join("bootstrap.hold");
    let step_path = step.to_str().unwrap().to_owned();
    for (variable, edge) in [
        ("RIFFDB_SUFFIX_DISCARD_CRASH_EDGE", "receipt"),
        ("RIFFDB_SUFFIX_DISCARD_CRASH_EDGE", "intent"),
        ("RIFFDB_TEST_BOOTSTRAP_HOLD", "transfer"),
        ("RIFFDB_SUFFIX_DISCARD_CRASH_EDGE", "intent-removed"),
    ] {
        if variable == "RIFFDB_TEST_BOOTSTRAP_HOLD" {
            std::fs::write(&step, edge).unwrap();
            voters.start(1, &[(variable, step_path.as_str())]);
            let seen = observe_until(
                &voters,
                "bootstrap-held\ttransfer",
                &["member-applied", "rebuilt"],
                deadline,
            );
            note_probes(&seen, &mut probed, &point_of(stopped));
            voters.kill(1);
            std::fs::remove_file(&step).unwrap();
        } else {
            voters.start(1, &[(variable, edge)]);
            let seen = until_exited(&mut voters, edge, &["member-applied"], deadline);
            note_probes(&seen, &mut probed, &point_of(stopped));
        }
        // The running designee's store is read after its last stop: its
        // administration audit only appends, so exactly one receipt then is
        // at most one after every edge. Until the swap the primary store is
        // intact: its stopped tail, then only source-only frames to the
        // probed tail.
        if edge != "intent-removed" {
            assert_source_only_past(
                &voters,
                stopped,
                probed.as_ref().expect("node 1 probed its designee"),
            );
        }
    }
    voters.start(1, &[]);
    let discarded = released_on(&voters, designee, 0x73, deadline).await;
    assert!(!discarded.replayed, "no suffix write survives");
    let other = 5 - designee;
    voters.stop(other);
    let fresh = released_on(&voters, designee, 0x74, deadline).await;
    voters.stop(1);
    voters.stop(designee);
    assert!(no_suffix_intent(&voters, 1), "the intent is removed");
    attached_in_incarnation_of(&voters, 1, designee, fresh.commit_sequence.unwrap());
    assert_one_receipt(
        &voters,
        designee,
        &probed.expect("node 1 probed its designee"),
    );
}

/// Amendment 8 decisions 4, 5 and 9: the deposed primary's epoch was
/// designated under local acknowledgement, and its clean-close receipt is
/// past T. Under local acknowledgement no designation is automatic: the
/// operator forks it away with `cluster promote --target --accept-loss`
/// (ADR-0387 decision 12 and Amendment 3). The open is answered
/// `HISTORY_DIVERGED`: no receipt is written, the store's rows, the bytes of
/// every other store file and its tail are unchanged, and the node keeps
/// reopening. RED: the answer is `FOREIGN_LINEAGE`.
// req: CPC-011, CPC-019
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_local_acknowledgement_suffix_is_refused_as_history_diverged() {
    let deadline = Instant::now() + 8 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with(0x82, false).await;
    voters.form(&[], deadline).await;
    let acknowledged = released_on(&voters, 1, 0x72, deadline).await;
    applied_by_both(&voters, acknowledged.commit_sequence.unwrap(), deadline).await;
    voters.stop(1);
    let tail = primary_history(&voters, 1).tail();
    let store = voters.fixture.database(name(1));
    let rows = super::bootstrap::logical_content(&store);
    // Every store file but the engine's own is compared byte for byte; the
    // engine file by its rows, since the engine's recovery after a kill
    // rewrites its header and allocator pages without a transaction.
    let bytes = store_files(&voters, 1)
        .into_iter()
        .filter(|path| *path != store)
        .map(|path| {
            let content = std::fs::read(&path).unwrap();
            (path, content)
        })
        .collect::<Vec<_>>();
    // The survivors leave the designation to an operator, whose promotion
    // records the accepted loss of node 1's local epoch.
    let designee = super::promote::await_operator(&voters, deadline);
    let designated = super::promote::promote(&voters, designee, designee, true)
        .await
        .expect("the operator promotes the leader");
    assert_eq!(designated.designated_node_id, designee);
    // Node 1 applies the designation before any primary open, so its store
    // is deposed at start and its primary open writes no frame.
    voters.start(1, &[("RIFFDB_TEST_HOLD_PRIMARY_OPEN_UNTIL_DEPOSED", "1")]);
    let held = until_exited(&mut voters, "held", &["deposed-", "follower-"], deadline);
    assert!(held.contains(&format!("{OBSERVED}\tprimary-open-held\tdeposed")));

    voters.start(1, &[]);
    for _ in 0..2 {
        observe_until(
            &voters,
            "deposed-answer\tdiverged",
            &[
                "deposed-answer\ttruncate",
                "deposed-answer\tanchor",
                "deposed-answer\tbehind",
                "suffix-intent",
                "rebuil",
                "deposed-crossed",
            ],
            deadline,
        );
    }
    voters.kill(1);
    let other = 5 - designee;
    voters.stop(other);
    voters.stop(designee);
    for (path, content) in bytes {
        assert_eq!(
            std::fs::read(&path).unwrap(),
            content,
            "{} is unchanged",
            path.display()
        );
    }
    // The engine recovers a copy of the killed store's file, at its own
    // level only, before its rows are read.
    let copy = tempfile::tempdir().unwrap();
    let recovered = copy.path().join("store.redb");
    std::fs::copy(&store, &recovered).unwrap();
    drop(redb::Database::open(&recovered).unwrap());
    assert!(
        super::bootstrap::logical_content(&recovered) == rows,
        "the store's rows are unchanged"
    );
    assert!(no_suffix_intent(&voters, 1));
    assert!(suffix_receipts(&voters, designee).is_empty(), "no receipt");
    assert_eq!(
        primary_history(&voters, 1).tail(),
        tail,
        "the tail is unchanged"
    );
}

/// Reads node `id`'s observations until `done`, failing on any in `forbidden`.
fn observe_node_until(
    voters: &Voters,
    id: u64,
    done: &str,
    forbidden: &[&str],
    deadline: Instant,
) -> Vec<String> {
    let mut seen = Vec::new();
    loop {
        match super::failover::seen(voters.node(id), Duration::from_millis(200)) {
            super::failover::Seen::Line(line) if line.starts_with(OBSERVED) => {
                for refused in forbidden {
                    assert!(
                        !line.starts_with(&format!("{OBSERVED}\t{refused}")),
                        "node {id} observed {line} (seen={seen:?})"
                    );
                }
                let finished = line == format!("{OBSERVED}\t{done}");
                seen.push(line);
                if finished {
                    return seen;
                }
            }
            super::failover::Seen::Line(_) => {}
            super::failover::Seen::Exited => {
                panic!("node {id} exited before observing {done}; seen={seen:?}");
            }
            super::failover::Seen::Quiet => {
                assert!(
                    Instant::now() < deadline,
                    "node {id} timed out waiting for {done}; seen={seen:?}"
                );
            }
        }
    }
}

/// Prepares a 3-voter + 1-learner quorum cluster where learner 4 applies an
/// unacknowledged write from primary 1 while voters 2 and 3 hold the frame
/// before durable append (`RIFFDB_TEST_STREAM_HOLD`), then primary 1 dies and
/// one of voters 2/3 promotes by `Fork` at T. Returns `(designee, written)`.
async fn follower_with_unreleased_suffix(voters: &mut Voters, deadline: Instant) -> (u64, u64) {
    let stream = voters.fixture.root().join("stream.hold");
    let stream_path = stream.to_str().unwrap().to_owned();
    let held = [("RIFFDB_TEST_STREAM_HOLD", stream_path.as_str())];
    voters.form_each(&[], [&held, &held], deadline).await;
    let acknowledged = released_on(voters, 1, 0x72, deadline).await;
    let written = acknowledged.commit_sequence.unwrap();
    applied_by_both(voters, written, deadline).await;
    while super::fences::applied_on(voters, super::failover::LEARNER)
        .await
        .is_none_or(|applied| applied < written)
    {
        assert!(Instant::now() < deadline, "learner 4 never applied written");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    super::fences::followers_hold_primary_tail(voters, deadline).await;
    std::fs::write(&stream, b"").unwrap();
    super::failover::unreleased_on(voters, 1, 0x73, deadline).await;
    for id in [2, 3] {
        expect_line(
            voters.node(id),
            &format!("{OBSERVED}\tstream-held\t"),
            deadline,
        );
    }
    while super::fences::applied_on(voters, super::failover::LEARNER)
        .await
        .is_none_or(|applied| applied <= written)
    {
        assert!(
            Instant::now() < deadline,
            "learner 4 never applied the unacknowledged write"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    voters.kill(1);
    voters.kill(2);
    voters.kill(3);
    std::fs::remove_file(&stream).unwrap();
    voters.start(2, &[]);
    voters.start(3, &[]);
    let (designee, _) = await_designee(voters, None, deadline);
    expect_line(
        voters.node(5 - designee),
        &format!("{OBSERVED}\tfork-crossed"),
        deadline,
    );
    (designee, written)
}

/// ADR-0410 Amendment 8 decision 5 for an ordinary follower (learner) without a
/// cutover marker: when a follower applied an unacknowledged write from the old
/// primary past the new designee's `Fork` anchor under quorum mode, the designee
/// commits one `DiscardSuffix` receipt and answers `TRUNCATE_SUFFIX`. The
/// follower must persist a sibling suffix intent, rebuild under the receipt,
/// remove the intent, drop the unacknowledged write, and catch up to new writes
/// on the designee. RED on unpatched code: the follower treats `TruncateSuffix`
/// as terminal without requesting a rebuild and never catches up.
// req: CPC-011, CPC-019
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_follower_with_an_unacknowledged_suffix_truncates_and_reattaches_after_fork() {
    let deadline = Instant::now() + 10 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with_learner(0x83).await;
    let (designee, written) = follower_with_unreleased_suffix(&mut voters, deadline).await;

    let rebuild_deadline = Instant::now() + Duration::from_secs(30);
    let seen = observe_node_until(
        &voters,
        super::failover::LEARNER,
        "rebuilt",
        &["rebuild-refused", "suffix-intent\tInPlace"],
        rebuild_deadline,
    );
    assert!(
        seen.contains(&format!("{OBSERVED}\tsuffix-intent\tSibling")),
        "learner 4 must persist a sibling suffix intent before rebuilding: {seen:?}"
    );

    let kept = released_on(&voters, designee, 0x72, deadline).await;
    assert!(kept.replayed, "the acknowledged write survives");
    assert_eq!(kept.commit_sequence, Some(written));
    let discarded = released_on(&voters, designee, 0x73, deadline).await;
    assert!(
        !discarded.replayed,
        "the unreleased write past T is not in the designee's history"
    );
    let fresh = released_on(&voters, designee, 0x74, deadline).await;
    let fresh_seq = fresh.commit_sequence.unwrap();
    while super::fences::applied_on(&voters, super::failover::LEARNER)
        .await
        .is_none_or(|applied| applied < fresh_seq)
    {
        assert!(
            Instant::now() < deadline,
            "learner 4 never caught up after suffix truncation rebuild"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    voters.stop(super::failover::LEARNER);
    voters.stop(5 - designee);
    voters.stop(designee);
    assert!(
        no_suffix_intent(&voters, super::failover::LEARNER),
        "the sibling suffix intent is removed after swap"
    );
    attached_in_incarnation_of(&voters, super::failover::LEARNER, designee, fresh_seq);
    let receipts = suffix_receipts(&voters, designee);
    assert_eq!(
        receipts.len(),
        1,
        "designee committed exactly one DiscardSuffix receipt for learner 4: {receipts:?}"
    );
}

/// ADR-0410 Amendment 8 decision 5 & Amendment 10 decision 5 for an attached
/// follower killed after persisting `PersistedSuffixIntentV1` and before the
/// sibling swap: on restart, the follower must recognize that its store still
/// matches the intent (not delete the intent prematurely!), resume the sibling
/// rebuild under the suffix receipt, swap in the designee's history, remove the
/// intent, and catch up.
// req: CPC-011, CPC-019
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_follower_suffix_truncation_killed_after_intent_resumes_on_restart() {
    let deadline = Instant::now() + 10 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with_learner(0x84).await;
    voters.learner_environment = vec![(
        "RIFFDB_SUFFIX_DISCARD_CRASH_EDGE".to_owned(),
        "intent".to_owned(),
    )];
    let (designee, _written) = follower_with_unreleased_suffix(&mut voters, deadline).await;

    // Learner 4 must exit at the `intent` crash edge right after writing
    // `PersistedSuffixIntentV1` and before swapping in the sibling store.
    let mut seen_before_crash = Vec::new();
    loop {
        match super::failover::seen(
            voters.node(super::failover::LEARNER),
            Duration::from_millis(200),
        ) {
            super::failover::Seen::Exited => {
                let status = voters.nodes[(super::failover::LEARNER - 1) as usize]
                    .take()
                    .expect("learner 4 running")
                    .wait_for_exit(GROUP_TIMEOUT)
                    .unwrap();
                assert_eq!(
                    status.status.code(),
                    Some(91),
                    "learner 4 must exit at the suffix intent crash edge (code 91): {status:?}"
                );
                break;
            }
            super::failover::Seen::Line(line) => {
                assert!(
                    line != format!("{OBSERVED}\trebuilt"),
                    "learner 4 went past the intent crash edge: {line}"
                );
                seen_before_crash.push(line);
            }
            super::failover::Seen::Quiet => {
                assert!(
                    Instant::now() < deadline,
                    "learner 4 never reached the suffix intent crash edge: {seen_before_crash:?}"
                );
            }
        }
    }
    assert!(
        seen_before_crash.contains(&format!("{OBSERVED}\tsuffix-intent\tSibling")),
        "learner 4 must observe suffix-intent before crashing: {seen_before_crash:?}"
    );
    assert!(
        !no_suffix_intent(&voters, super::failover::LEARNER),
        "suffix intent must remain durable on disk across the crash"
    );

    // Restart learner 4 without the crash edge: it must resume the sibling
    // rebuild from the durable intent instead of deleting it prematurely.
    voters.start(super::failover::LEARNER, &[]);
    let rebuild_deadline = Instant::now() + Duration::from_secs(30);
    let seen = observe_node_until(
        &voters,
        super::failover::LEARNER,
        "rebuilt",
        &["rebuild-refused", "suffix-intent\tInPlace"],
        rebuild_deadline,
    );
    assert!(
        seen.contains(&format!("{OBSERVED}\tsuffix-resume\tSibling")),
        "learner 4 must resume its persisted sibling suffix intent: {seen:?}"
    );

    let fresh = released_on(&voters, designee, 0x74, deadline).await;
    let fresh_seq = fresh.commit_sequence.unwrap();
    while super::fences::applied_on(&voters, super::failover::LEARNER)
        .await
        .is_none_or(|applied| applied < fresh_seq)
    {
        assert!(
            Instant::now() < deadline,
            "learner 4 never caught up after resuming suffix truncation"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    voters.stop(super::failover::LEARNER);
    voters.stop(5 - designee);
    voters.stop(designee);
    assert!(
        no_suffix_intent(&voters, super::failover::LEARNER),
        "the resumed sibling suffix intent is removed after swap"
    );
    attached_in_incarnation_of(&voters, super::failover::LEARNER, designee, fresh_seq);
    assert_eq!(
        suffix_receipts(&voters, designee).len(),
        1,
        "designee still holds exactly one DiscardSuffix receipt across the crash"
    );
}

/// Waits for `riffdbd-ready-v1` on node `id`, failing immediately if it exits.
fn await_ready(voters: &Voters, id: u64, deadline: Instant) {
    let mut lines = Vec::new();
    loop {
        match super::failover::seen(voters.node(id), Duration::from_millis(200)) {
            super::failover::Seen::Line(line) => {
                if line.starts_with("riffdbd-ready-v1") {
                    return;
                }
                lines.push(line);
            }
            super::failover::Seen::Exited => {
                panic!("node {id} exited before becoming ready; seen={lines:?}");
            }
            super::failover::Seen::Quiet => {
                assert!(
                    Instant::now() < deadline,
                    "node {id} timed out waiting for readiness; seen={lines:?}"
                );
            }
        }
    }
}

/// Regression for stale `replication-role-state-v1.json` across sibling-store
/// rebuild: a voter promoted to primary persists `replication-role-state-v1.json`
/// bound to its original `store_instance_id`. When later deposed by a `Fork`
/// with an unacknowledged suffix and rebuilt into a sibling store (which mints
/// a new `store_instance_id`), killing and restarting that node must succeed
/// rather than failing closed with `RDB-CONFIG-0001` (`RoleStateOfAnotherStore`).
/// RED on unpatched code: restart aborts immediately because the stale role
/// state still names the replaced store's instance ID.
// req: CPC-011, CPC-019
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_promoted_primary_rebuilt_after_deposition_restarts_cleanly() {
    let deadline = Instant::now() + 12 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(0x85).await;
    voters.form(&[], deadline).await;
    let first = released_on(&voters, 1, 0x72, deadline).await;
    let first_seq = first.commit_sequence.unwrap();
    applied_by_both(&voters, first_seq, deadline).await;

    // Kill primary 1 so voter 2 or 3 promotes by Fork and persists
    // `replication-role-state-v1.json` bound to its primary store instance.
    voters.kill(1);
    let (promoted, _) = await_designee(&voters, None, deadline);
    let peer = 5 - promoted;
    expect_line(
        voters.node(peer),
        &format!("{OBSERVED}\tfork-crossed"),
        deadline,
    );
    let second = released_on(&voters, promoted, 0x73, deadline).await;
    let second_seq = second.commit_sequence.unwrap();
    let role_state = voters
        .fixture
        .data_directory(name(promoted))
        .join("replication-role-state-v1.json");
    assert!(
        role_state.exists(),
        "promoted primary {promoted} must have persisted replication-role-state-v1.json"
    );

    // Restart node 1 and wait for both followers (`1` and `peer`) to catch up,
    // then restart them with `RIFFDB_TEST_STREAM_HOLD` so `promoted` commits an
    // unacknowledged write past T.
    voters.start(1, &[]);
    await_ready(&voters, 1, Instant::now() + Duration::from_secs(30));
    for id in [1, peer] {
        while super::fences::applied_on(&voters, id)
            .await
            .is_none_or(|applied| applied < second_seq)
        {
            assert!(Instant::now() < deadline, "node {id} never caught up");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    let stream = voters.fixture.root().join("stream.hold");
    let stream_path = stream.to_str().unwrap().to_owned();
    let held = [("RIFFDB_TEST_STREAM_HOLD", stream_path.as_str())];
    voters.stop(1);
    voters.stop(peer);
    voters.start(1, &held);
    voters.start(peer, &held);
    await_ready(&voters, 1, Instant::now() + Duration::from_secs(30));
    await_ready(&voters, peer, Instant::now() + Duration::from_secs(30));
    let third = released_on(&voters, promoted, 0x74, deadline).await;
    let third_seq = third.commit_sequence.unwrap();
    for id in [1, peer] {
        while super::fences::applied_on(&voters, id)
            .await
            .is_none_or(|applied| applied < third_seq)
        {
            assert!(Instant::now() < deadline, "node {id} never applied third");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    std::fs::write(&stream, b"").unwrap();
    super::failover::unreleased_on(&voters, promoted, 0x75, deadline).await;
    for id in [1, peer] {
        expect_line(
            voters.node(id),
            &format!("{OBSERVED}\tstream-held\t"),
            deadline,
        );
    }
    voters.kill(promoted);
    voters.kill(1);
    voters.kill(peer);
    std::fs::remove_file(&stream).unwrap();

    // Survivors `1` and `peer` elect a new Fork designee; then restart deposed
    // `promoted`, which rebuilds via sibling store under its suffix receipt.
    voters.start(1, &[]);
    voters.start(peer, &[]);
    let designee2 = super::failover::await_designee_among(&voters, &[1, peer], deadline);
    let other2 = [1, peer]
        .into_iter()
        .find(|&id| id != designee2)
        .expect("second survivor");
    expect_line(
        voters.node(other2),
        &format!("{OBSERVED}\tfork-crossed"),
        deadline,
    );

    voters.start(promoted, &[]);
    let seen = observe_node_until(
        &voters,
        promoted,
        "rebuilt",
        &["rebuild-refused", "suffix-intent\tInPlace"],
        Instant::now() + Duration::from_secs(60),
    );
    assert!(
        seen.contains(&format!("{OBSERVED}\tsuffix-intent\tSibling")),
        "deposed promoted node {promoted} must rebuild under sibling suffix intent: {seen:?}"
    );
    let fourth = released_on(&voters, designee2, 0x76, deadline).await;
    let fourth_seq = fourth.commit_sequence.unwrap();
    while super::fences::applied_on(&voters, promoted)
        .await
        .is_none_or(|applied| applied < fourth_seq)
    {
        assert!(
            Instant::now() < deadline,
            "rebuilt node {promoted} never caught up"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Now SIGKILL and restart `promoted` (exact `s028-m7` -> `s029-m7` path):
    // it must start cleanly without failing `RoleStateOfAnotherStore` and catch
    // up to a new write on `designee2`.
    voters.kill(promoted);
    voters.start(promoted, &[]);
    await_ready(&voters, promoted, Instant::now() + Duration::from_secs(30));
    let fifth = released_on(&voters, designee2, 0x77, deadline).await;
    let fifth_seq = fifth.commit_sequence.unwrap();
    while super::fences::applied_on(&voters, promoted)
        .await
        .is_none_or(|applied| applied < fifth_seq)
    {
        assert!(
            Instant::now() < deadline,
            "node {promoted} never caught up after restart following sibling rebuild"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    voters.stop(promoted);
    voters.stop(other2);
    voters.stop(designee2);
    attached_in_incarnation_of(&voters, promoted, designee2, fifth_seq);
}

/// Regression for a runtime-promoted primary frozen by a storage stall
/// (`SIGSTOP`/`SIGCONT`) long enough for another voter to take over by `Fork`:
/// once resumed, the deposed primary must convert to a follower, catch up to
/// new writes on the successor, and remain eligible to form quorum for a
/// subsequent automatic failover when the successor is killed.
// req: CPC-011
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_runtime_promoted_primary_stalled_and_deposed_converts_and_participates_in_next_failover()
{
    let deadline = Instant::now() + 12 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(0x86).await;
    voters.form(&[], deadline).await;
    let first = released_on(&voters, 1, 0x81, deadline).await;
    let first_seq = first.commit_sequence.unwrap();
    applied_by_both(&voters, first_seq, deadline).await;

    // Kill node 1 so voter 2 or 3 promotes to primary (`promoted`) at runtime.
    voters.kill(1);
    let (promoted, _) = await_designee(&voters, None, deadline);
    let other = 5 - promoted;
    expect_line(
        voters.node(other),
        &format!("{OBSERVED}\tfork-crossed"),
        deadline,
    );
    let second = released_on(&voters, promoted, 0x82, deadline).await;
    let second_seq = second.commit_sequence.unwrap();

    // Restart node 1 as a follower and wait for both followers to catch up.
    voters.start(1, &[]);
    await_ready(&voters, 1, Instant::now() + Duration::from_secs(30));
    for id in [1, other] {
        while super::fences::applied_on(&voters, id)
            .await
            .is_none_or(|applied| applied < second_seq)
        {
            assert!(Instant::now() < deadline, "node {id} never caught up");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    // Freeze the runtime-promoted primary with SIGSTOP until a successor forks.
    let pid = voters.node(promoted).pid();
    let status = std::process::Command::new("kill")
        .args(["-STOP", &pid.to_string()])
        .status()
        .expect("kill -STOP");
    assert!(status.success(), "kill -STOP failed");

    let candidates: Vec<u64> = [1, 2, 3].into_iter().filter(|&id| id != promoted).collect();
    let successor = super::failover::await_designee_among(
        &voters,
        &candidates,
        Instant::now() + Duration::from_secs(30),
    );
    let bystander = [1, 2, 3]
        .into_iter()
        .find(|&id| id != promoted && id != successor)
        .unwrap();

    // Resume the deposed primary (SIGCONT).
    let status = std::process::Command::new("kill")
        .args(["-CONT", &pid.to_string()])
        .status()
        .expect("kill -CONT");
    assert!(status.success(), "kill -CONT failed");

    let third = released_on(
        &voters,
        successor,
        0x83,
        Instant::now() + Duration::from_secs(20),
    )
    .await;
    let third_seq = third.commit_sequence.unwrap();

    // Both the resumed deposed primary and the bystander must catch up to third_seq.
    let catchup_deadline = Instant::now() + Duration::from_secs(20);
    for id in [promoted, bystander] {
        while super::fences::applied_on(&voters, id)
            .await
            .is_none_or(|applied| applied < third_seq)
        {
            assert!(
                Instant::now() < catchup_deadline,
                "node {id} (promoted={promoted}, bystander={bystander}) never caught up to {third_seq} (applied={:?})",
                super::fences::applied_on(&voters, id).await
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    // Now kill the successor: the remaining two voters (`promoted` + `bystander`)
    // must automatically fail over well within the recovery ceiling.
    voters.kill(successor);
    let failover_deadline = Instant::now() + Duration::from_secs(30);
    let third_primary =
        super::failover::await_designee_among(&voters, &[promoted, bystander], failover_deadline);
    assert!(
        third_primary == promoted || third_primary == bystander,
        "unexpected third primary {third_primary}"
    );
    let _fourth = released_on(&voters, third_primary, 0x84, failover_deadline).await;

    voters.stop(promoted);
    voters.stop(bystander);
}

/// Regression: a follower promoted to primary writes a `Phase::Succeeded`
/// receipt under `backups/.maintenance/replication_promotion/`. If that
/// primary is later deposed and re-attaches via `DeposedStart::Rebuild`
/// (sibling store swap), stale prior-epoch promotion receipts must be cleared
/// just as `demotion_cutover_store::cleanup_demoted_follower_artifacts` clears
/// them on in-place demotion; otherwise a subsequent promotion of the same node
/// fails in `apply_promotion_cutover` (`CorruptData` -> `Uncertain(StorageUnavailable)`).
// req: REP-005, CPC-011, CPC-028
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deposed_promoted_primary_rebuilt_as_follower_can_promote_again() {
    async fn wait_applied(voters: &Voters, id: u64, target: u64, deadline: Instant) {
        while Instant::now() < deadline {
            if let Some(mut client) = voters.fixture.try_client(name(id)).await
                && let Ok(stats) = client
                    .stats(
                        v1::StatsRequest {
                            request_id: fresh_request_id(),
                        },
                        &voters.admin,
                    )
                    .await
                && let Some(v1::frontier_position::Position::AppliedThrough(through)) = stats
                    .replication
                    .and_then(|replication| replication.applied_frontier)
                    .and_then(|frontier| frontier.application)
                    .and_then(|position| position.position)
                && through >= target
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("node {id} never applied commit {target}");
    }

    let deadline = Instant::now() + Duration::from_secs(90);
    let mut voters = Voters::prepare(0x8a).await;
    voters.form(&[], deadline).await;
    let first = released_on(&voters, 1, 0x91, deadline).await;
    applied_by_both(&voters, first.commit_sequence.unwrap(), deadline).await;

    // 1. Kill initial primary (node 1) so node 2 or 3 promotes via Fork and
    //    persists a Phase::Succeeded promotion receipt in replication_promotion/.
    voters.kill(1);
    let (promoted, _) = await_designee(&voters, None, deadline);
    let other = 5 - promoted;
    let stream = voters.fixture.root().join("rebuild-stream.hold");
    let stream_path = stream.to_str().unwrap().to_owned();
    let held = [("RIFFDB_TEST_STREAM_HOLD", stream_path.as_str())];
    voters.stop(other);
    voters.start(1, &held);
    voters.start(other, &held);
    let second = released_on(&voters, promoted, 0x92, deadline).await;
    let second_seq = second.commit_sequence.unwrap();
    for id in [1, other] {
        wait_applied(&voters, id, second_seq, deadline).await;
    }
    loop {
        assert!(
            Instant::now() < deadline,
            "followers never matched promoted={promoted} head"
        );
        let primary_head = super::fences::head_of(
            &super::fences::report_by(&voters, other, promoted, deadline).await,
        );
        let held_heads = [
            super::fences::head_of(&super::fences::report_by(&voters, promoted, 1, deadline).await),
            super::fences::head_of(
                &super::fences::report_by(&voters, promoted, other, deadline).await,
            ),
        ];
        let after = super::fences::head_of(
            &super::fences::report_by(&voters, other, promoted, deadline).await,
        );
        if held_heads.iter().all(|head| *head == primary_head) && after == primary_head {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // 2. Hold replication on both followers and send an unreleased write to
    //    `promoted` so it holds a non-source-only suffix past the fork point
    //    and MUST re-attach via DeposedStart::Rebuild (sibling store swap).
    std::fs::write(&stream, b"").unwrap();
    super::failover::unreleased_on(&voters, promoted, 0x93, deadline).await;
    for id in [1, other] {
        expect_line(
            voters.node(id),
            &format!("{OBSERVED}\tstream-held\t"),
            deadline,
        );
    }
    for id in [promoted, 1, other] {
        voters.kill(id);
    }
    std::fs::remove_file(&stream).unwrap();
    voters.start(1, &[]);
    voters.start(other, &[]);
    let successor = super::failover::await_designee_among(&voters, &[1, other], deadline);
    let third = released_on(&voters, successor, 0x94, deadline).await;
    let third_seq = third.commit_sequence.unwrap();

    // Restart `promoted` and prove it re-attached via DeposedStart::Rebuild.
    voters.start(promoted, &[]);
    expect_line(
        voters.node(promoted),
        &format!("{OBSERVED}\trebuilt"),
        deadline,
    );
    wait_applied(&voters, promoted, third_seq, deadline).await;

    // 3. Switch leadership back to `promoted` via SwitchoverTo(promoted) without
    //    restarting it. Unpatched, its stale Phase::Succeeded receipt from step 1
    //    stays in backups/.maintenance/replication_promotion/ and causes
    //    apply_promotion_cutover to fail with CorruptData.
    let switched = super::switchover::switchover(&voters, successor, promoted, request_id(0x95))
        .await
        .expect("SwitchoverTo(promoted) RPC must succeed");
    assert!(
        switched.is_ok(),
        "SwitchoverTo(promoted) must succeed, got {switched:?}"
    );

    let switched_deadline = Instant::now() + Duration::from_secs(30);
    expect_line(
        voters.node(promoted),
        &format!("{OBSERVED}\tdesignation\t"),
        switched_deadline,
    );
    let fourth = released_on(&voters, promoted, 0x96, switched_deadline).await;
    assert!(!fourth.replayed);

    for id in [1, 2, 3] {
        voters.stop(id);
    }
}
