//! ADR-0410 Amendment 3 over real daemons: a registration still at the
//! anchor may bootstrap; one that has acknowledged past it never is again.
// req: CPC-029

use super::failover::{Voters, await_designee, name, released_on, unreleased_on};
use super::*;
use redb::ReadableTable as _;

/// ADR-0410 Amendment 3 decisions 2 and 6: an attached follower that has
/// acknowledged past the anchor resumes after a restart. With its store
/// moved aside, its bootstrap is refused `bootstrap_not_permitted`: it logs
/// `RDB-LOG-0309` at once with `retry=false` and the stated fix, and its
/// start ends. The source writes nothing for it: no registration is written
/// again, and with its store moved back the follower resumes under its
/// registration and holds every released commit.
// req: CPC-029
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_follower_with_progress_is_never_bootstrapped_again() {
    let deadline = Instant::now() + 4 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(53).await;
    voters.form(&[], deadline).await;
    // Node 3 acknowledges past the anchor; a restart resumes it.
    let first = released_on(&voters, 1, 0x80, deadline).await;
    voters.stop(3);
    voters.start(3, &[]);
    expect_line(voters.node(3), &format!("{OBSERVED}\tmember\t3"), deadline);
    let resumed = released_on(&voters, 1, 0x81, deadline).await;
    assert!(resumed.commit_sequence > first.commit_sequence);

    // With node 3's entire local state moved aside (fresh empty disk trying
    // to re-bootstrap under node 3's progressed registration), the primary
    // refuses `bootstrap_not_permitted` for good (ADR-0410 Amendment 3).
    voters.stop(3);
    let store = voters.fixture.database(name(3));
    let data_dir = store.parent().unwrap().to_path_buf();
    let data_aside = voters.fixture.root().join("peer-data.aside");
    let backup_dir = voters.fixture.root().join(format!("{}-backups", name(3)));
    let backup_aside = voters.fixture.root().join("peer-backups.aside");
    std::fs::rename(&data_dir, &data_aside).unwrap();
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::rename(&backup_dir, &backup_aside).unwrap();
    std::fs::create_dir_all(&backup_dir).unwrap();
    let first = format!(
        "1:{}:{}",
        hex(voters.lineage.database_id().as_bytes()),
        voters.lineage.history_incarnation()
    );
    voters.start_logged(
        3,
        &[("RIFFDB_TEST_CONTROL_FIRST_BOOTSTRAP", first.as_str())],
    );
    let mut printed = Vec::new();
    loop {
        assert!(Instant::now() < deadline, "node 3 kept running");
        match voters
            .node(3)
            .wait_for_readiness("riffdb", Duration::from_millis(200))
        {
            Err(ChildProcessError::ReadinessDisconnected) => break,
            Ok(line) => {
                assert!(
                    !line.starts_with("riffdbd-ready-v1\t"),
                    "node 3 served with its store moved aside"
                );
                printed.push(line);
            }
            Err(_) => {}
        }
    }
    voters.nodes[2] = None;
    let refused = voters.records(3, "RDB-LOG-0309");
    assert_eq!(
        refused.len(),
        1,
        "one report: {refused:?}; node 3 printed {printed:?}"
    );
    assert_eq!(
        refused[0]["attributes"],
        serde_json::json!({
            "reason": "bootstrap_not_permitted",
            "refusing_for_ms": 0,
            "retry": false,
            "fix": "remove_this_member_and_add_it_again_its_store_was_lost_or_replaced",
        })
    );
    assert!(
        !store.exists() || std::fs::read_dir(&store).unwrap().next().is_none(),
        "nothing was installed"
    );

    // Moved back, it resumes under its unchanged registration.
    std::fs::remove_dir_all(&data_dir).unwrap();
    std::fs::rename(&data_aside, &data_dir).unwrap();
    std::fs::remove_dir_all(&backup_dir).unwrap();
    std::fs::rename(&backup_aside, &backup_dir).unwrap();
    voters.start(3, &[]);
    expect_line(voters.node(3), &format!("{OBSERVED}\tmember\t3"), deadline);
    let last = released_on(&voters, 1, 0x82, deadline).await;
    voters.stop(2);
    // With node 2 stopped, only node 3 can acknowledge under K = 1.
    let only = released_on(&voters, 1, 0x83, deadline).await;
    assert!(only.commit_sequence > last.commit_sequence);
    voters.stop(3);
    voters.stop(1);
    let history = super::oracle::follower(&store)
        .journal_tail_history()
        .unwrap();
    assert!(
        history
            .tail()
            .frontier()
            .application()
            .map(|head| head.get())
            >= only.commit_sequence,
        "the resumed follower holds every released commit"
    );
    // No registration of node 3's hold was written again.
    let (registrations, _) =
        super::failover::registrations_at_incarnation(&voters, 1, voters.lineage);
    let node3 = registrations
        .iter()
        .filter(|record| *record.after().hold().id().as_bytes() == super::failover::hold(3))
        .count();
    assert_eq!(node3, 1, "one registration of node 3's hold");
}

/// The registration rows of member `member`'s hold in node `id`'s closed
/// store: whether its registration and its bootstrap hold exist. Each is
/// keyed by the hold id and its kind, so a hold id has at most one of each.
fn hold_rows(voters: &Voters, id: u64, member: u64) -> (bool, bool) {
    use redb::ReadableDatabase as _;
    use riffdb_storage_api::{
        ReplicationSourceHoldIdV1, ReplicationSourceHoldKindV1, ReplicationSourceHoldV1,
    };
    drop(open_primary(&voters.fixture.database(name(id))));
    let database = redb::ReadOnlyDatabase::open(voters.fixture.database(name(id))).unwrap();
    let read = database.begin_read().unwrap();
    let table = read
        .open_table(redb::TableDefinition::<&[u8], &[u8]>::new(
            riffdb_storage_api::AuthoritativeNamespaceV1::ReplicationSourceHolds.table(),
        ))
        .unwrap();
    let hold = ReplicationSourceHoldIdV1::new(super::failover::hold(member)).unwrap();
    let present = |kind| {
        let key = ReplicationSourceHoldV1::storage_key_for(hold, kind);
        table.get(key.as_slice()).unwrap().is_some()
    };
    (
        present(ReplicationSourceHoldKindV1::FollowerAcknowledgement),
        present(ReplicationSourceHoldKindV1::Bootstrap),
    )
}

/// ADR-0410 Amendment 3 test 4 (decisions 3, 5 and 7): after a `Fork`, a
/// member whose store was lost bootstraps from the designee under the
/// registration the designee wrote at its anchor, and the bootstrap completes
/// through a kill at each step: the source after the commit that writes the
/// bootstrap hold and returns the registration to awaiting bootstrap, the
/// receiver mid-transfer with a page durable, the receiver after it
/// published its store and before it attaches, and the source on either side
/// of the attachment's commit. The deposed primary is restarted over its own
/// store after the `Fork`: it releases nothing, but it reports, so each
/// restart of the source is designated again (a frontier report needs a
/// serving generation, which the rebuilding member does not have, ADR-0393
/// Amendment 1 decision 4). Each such designation steps the source's epoch
/// during the bootstrap, and the member attaches at the later point
/// (ADR-0403 decision 6). After every kill the hold id has one registration
/// and at most one bootstrap hold, and until the member attaches nothing
/// counts it: with the deposed primary stopped again, a write is admitted but
/// not released. That needs the rebuilding member's vote and heartbeat
/// acknowledgements, so it also proves that a member takes part in its
/// control plane before its first data generation serves (ADR-0393
/// Amendment 1 decision 6(c)); before that, its plane started only with its
/// first graph, the source's lease lapsed and the write was refused. Once
/// attached, the held write is released as the original commit, the
/// bootstrap hold is gone, and the member holds the designee's incarnation
/// at its latest epoch and every released commit.
// req: CPC-029
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bootstrap_from_an_anchor_registration_completes_after_a_kill_at_each_step() {
    let deadline = Instant::now() + 16 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with_learner(63).await;
    let crossing = voters.fixture.root().join("crossing.hold");
    std::fs::write(&crossing, b"").unwrap();
    let crossing_path = crossing.to_str().unwrap().to_owned();
    let round = voters.fixture.root().join("round.hold");
    std::fs::write(&round, b"").unwrap();
    let round_path = round.to_str().unwrap().to_owned();
    let step = voters.fixture.root().join("bootstrap.hold");
    let step_path = step.to_str().unwrap().to_owned();
    let attach = voters.fixture.root().join("attach.hold");
    let attach_path = attach.to_str().unwrap().to_owned();
    let first = format!(
        "1:{}:{}",
        hex(voters.lineage.database_id().as_bytes()),
        voters.lineage.history_incarnation()
    );
    // Start LEARNER genuinely empty before the control plane forms so it holds
    // its applied Fork designation with zero acknowledged progress (ADR-0387
    // Amendment 10).
    super::designee_view::empty_store(&voters, super::failover::LEARNER);
    voters.learner_environment = vec![
        ("RIFFDB_TEST_CONTROL_FIRST_BOOTSTRAP".into(), first.clone()),
        ("RIFFDB_TEST_JOIN_ROUND_HOLD".into(), round_path),
    ];
    let environment = [
        ("RIFFDB_TEST_CROSSING_HOLD", crossing_path.as_str()),
        ("RIFFDB_TEST_BOOTSTRAP_HOLD", step_path.as_str()),
    ];
    voters.form(&environment, deadline).await;
    released_on(&voters, 1, 0x72, deadline).await;
    voters.kill(1);
    let (designee, _) = await_designee(&voters, None, deadline);
    let other_voter = 5 - designee;
    expect_line(
        voters.node(other_voter),
        &format!("{OBSERVED}\tcrossing-held"),
        deadline,
    );
    let other = super::failover::LEARNER;
    voters.kill(other);
    std::fs::remove_file(&round).unwrap();
    let database = voters.fixture.database(name(other));
    // Keep `other_voter` held at `crossing.hold` until after the attach-held
    // check so `designee` maintains Raft quorum while no follower counts yet.
    let member = [
        ("RIFFDB_TEST_CONTROL_FIRST_BOOTSTRAP", first.as_str()),
        ("RIFFDB_TEST_BOOTSTRAP_HOLD", step_path.as_str()),
        ("RIFFDB_TEST_ATTACH_HOLD", attach_path.as_str()),
    ];
    let held = |voters: &Voters, id: u64, at: &str| {
        expect_line(
            voters.node(id),
            &format!("{OBSERVED}\tbootstrap-held\t{at}"),
            deadline,
        );
    };
    let epoch = |voters: &Voters| {
        use riffdb_storage_api::ReplicationPrimaryAdmissionReadPort as _;
        open_primary(&voters.fixture.database(name(designee)))
            .read_replication_primary_admission()
            .unwrap()
            .lineage()
            .leadership_epoch()
    };
    // After every kill: one registration, at most one bootstrap hold.
    let custody = |voters: &Voters| {
        let (registered, bootstrap) = hold_rows(voters, designee, other);
        assert!(registered, "the member's registration remains");
        bootstrap
    };

    // 1. The source, after the commit that writes the bootstrap hold and
    // returns the registration to awaiting bootstrap.
    std::fs::write(&step, "begun").unwrap();
    voters.start(other, &member);
    held(&voters, designee, "begun");
    voters.kill(designee);
    assert!(custody(&voters), "the bootstrap hold committed");
    let begun = epoch(&voters);
    std::fs::write(&step, "transfer").unwrap();
    voters.start(designee, &environment);

    // 2. The receiver, mid-transfer with a page durable.
    held(&voters, other, "transfer");
    voters.kill(other);
    std::fs::write(&step, "").unwrap();
    std::fs::write(&attach, b"").unwrap();
    voters.start(other, &member);

    // 3. The receiver, after it published its store and before it attaches:
    // nothing counts it, so with the deposed primary stopped a write is
    // admitted, under the rebuilding member's heartbeat acknowledgements,
    // but not released.
    expect_line(
        voters.node(other),
        &format!("{OBSERVED}\tattach-held"),
        deadline,
    );
    unreleased_on(&voters, designee, 0x73, deadline).await;
    voters.kill(other);
    std::fs::remove_file(&attach).unwrap();
    std::fs::remove_file(&crossing).unwrap();
    // Now `other_voter` crosses and its acknowledgement releases the held
    // write. Only then are the source's attachment steps held, so they hold
    // the empty member's attachment and never `other_voter`'s.
    released_on(&voters, designee, 0x73, deadline).await;

    // 4. The source, before and then after the attachment's commit.
    std::fs::write(&step, "attach-before").unwrap();
    voters.start(other, &member);
    held(&voters, designee, "attach-before");
    voters.kill(designee);
    assert!(custody(&voters), "not attached: the bootstrap hold remains");
    std::fs::write(&step, "attach-after").unwrap();
    voters.start(designee, &environment);
    held(&voters, designee, "attach-after");
    voters.kill(designee);
    assert!(!custody(&voters), "attached: the bootstrap hold is removed");
    std::fs::remove_file(&step).unwrap();
    voters.start(designee, &environment);
    expect_line(voters.node(designee), "riffdbd-ready-v1\t", deadline);

    // Attached and counted: the held write is released as the original
    // commit, and a new one is released.
    let retried = released_on(&voters, designee, 0x73, deadline).await;
    assert!(retried.replayed, "the retry answers the original commit");
    let fresh = released_on(&voters, designee, 0x74, deadline).await;
    assert!(!fresh.replayed);
    // The release needs one acknowledgement, which the converted deposed
    // primary may give: the member is read once it applied the write.
    super::failover::applied_through(&voters, other, fresh.commit_sequence.unwrap(), deadline)
        .await;
    voters.stop(other);
    voters.stop(other_voter);
    voters.stop(designee);
    assert!(!custody(&voters), "no bootstrap hold remains");
    use riffdb_storage_api::ReplicationPrimaryAdmissionReadPort as _;
    let lineage = open_primary(&voters.fixture.database(name(designee)))
        .read_replication_primary_admission()
        .unwrap()
        .lineage();
    assert!(lineage.history_incarnation() > voters.lineage.history_incarnation());
    assert!(
        lineage.leadership_epoch() > begun,
        "the source stepped its epoch during the bootstrap"
    );
    let history = super::oracle::follower(&database)
        .journal_tail_history()
        .unwrap();
    assert_eq!(
        history.lineage(),
        lineage,
        "the member holds the designee's incarnation at its current epoch"
    );
    assert!(
        history
            .tail()
            .frontier()
            .application()
            .map(|head| head.get())
            >= fresh.commit_sequence,
        "the member holds every released commit"
    );
}

/// ADR-0410 Amendment 6 decision 10, the crash-matrix step: the source is
/// killed after the begin commits, restarts and is designated `Continue` at
/// E+1, and the joiner's vote moves to E+1. The joiner resumes the artifact
/// cut at E, the same manifest, under one bootstrap hold; the stream states
/// E+1. The joiner completes, attaches at the fence or a later point, and
/// reads every quorum-acknowledged commit. Before Amendment 6 the receiver
/// refused the resumed artifact as terminal `STALE_EPOCH`.
// req: CPC-029, CPC-011
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bootstrap_resumed_across_an_epoch_step_completes() {
    let deadline = Instant::now() + 10 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with_learner(71).await;
    let round = voters.fixture.root().join("round.hold");
    std::fs::write(&round, b"").unwrap();
    let round_path = round.to_str().unwrap().to_owned();
    let step = voters.fixture.root().join("bootstrap.hold");
    let step_path = step.to_str().unwrap().to_owned();
    let first = format!(
        "1:{}:{}",
        hex(voters.lineage.database_id().as_bytes()),
        voters.lineage.history_incarnation()
    );
    super::designee_view::empty_store(&voters, super::failover::LEARNER);
    voters.learner_environment = vec![
        ("RIFFDB_TEST_CONTROL_FIRST_BOOTSTRAP".into(), first.clone()),
        ("RIFFDB_TEST_JOIN_ROUND_HOLD".into(), round_path),
    ];
    let environment = [("RIFFDB_TEST_BOOTSTRAP_HOLD", step_path.as_str())];
    voters.form(&environment, deadline).await;
    let acknowledged = released_on(&voters, 1, 0x75, deadline).await;
    voters.kill(1);
    let (designee, _) = await_designee(&voters, None, deadline);
    let other_voter = 5 - designee;
    let other = super::failover::LEARNER;
    voters.kill(other);
    std::fs::remove_file(&round).unwrap();
    let database = voters.fixture.database(name(other));
    voters.start(1, &environment);
    let member = [
        ("RIFFDB_TEST_CONTROL_FIRST_BOOTSTRAP", first.as_str()),
        ("RIFFDB_TEST_BOOTSTRAP_HOLD", step_path.as_str()),
    ];
    let epoch = |voters: &Voters| {
        use riffdb_storage_api::ReplicationPrimaryAdmissionReadPort as _;
        open_primary(&voters.fixture.database(name(designee)))
            .read_replication_primary_admission()
            .unwrap()
            .lineage()
            .leadership_epoch()
            .get()
    };

    // The begin commits and the joiner holds a durable page of the artifact
    // cut at E; then the source is killed, and the joiner with it, so the
    // joiner's next open resumes that artifact.
    std::fs::write(&step, "transfer").unwrap();
    voters.start(other, &member);
    expect_line(
        voters.node(other),
        &format!("{OBSERVED}\tbootstrap-held\ttransfer"),
        deadline,
    );
    voters.kill(designee);
    voters.kill(other);
    let (registered, held) = hold_rows(&voters, designee, other);
    assert!(
        registered && held,
        "one registration and the bootstrap hold"
    );
    let cut = epoch(&voters);
    std::fs::remove_file(&step).unwrap();
    voters.start(designee, &environment);
    expect_line(voters.node(designee), "riffdbd-ready-v1\t", deadline);
    voters.start(other, &member);

    // The resumed stream states the stepped epoch; the artifact keeps E.
    let stated = expect_line(
        voters.node(other),
        &format!("{OBSERVED}\tbootstrap-stated\t"),
        deadline,
    );
    let fields: Vec<u64> = stated
        .split('\t')
        .skip(2)
        .map(|field| field.parse().unwrap())
        .collect();
    assert!(fields[0] > cut, "the stream states E+1: {stated}");
    assert_eq!(
        fields[1], cut,
        "the resumed artifact was cut at E: {stated}"
    );
    assert_eq!(fields[2], 1, "a resume of the recovered transfer: {stated}");
    expect_line(voters.node(other), "riffdbd-ready-v1\t", deadline);
    voters.stop(1);
    let fresh = released_on(&voters, designee, 0x76, deadline).await;
    assert!(fresh.commit_sequence > acknowledged.commit_sequence);
    super::failover::applied_through(&voters, other, fresh.commit_sequence.unwrap(), deadline)
        .await;
    voters.stop(other);
    voters.stop(other_voter);
    voters.stop(designee);
    let (registered, held) = hold_rows(&voters, designee, other);
    assert!(registered && !held, "attached: one registration, no hold");
    let history = super::oracle::follower(&database)
        .journal_tail_history()
        .unwrap();
    assert!(history.lineage().leadership_epoch().get() > cut);
    assert!(
        history
            .tail()
            .frontier()
            .application()
            .map(|head| head.get())
            >= fresh.commit_sequence,
        "the joiner holds every quorum-acknowledged commit"
    );
}

/// Reads `process`'s lines for `window` and answers whether none of them
/// starts with `unwanted`: a bounded check that something did not happen
/// while a test holds the state it asserts.
fn never_printed(process: &ChildProcessController, unwanted: &str, window: Duration) -> bool {
    let end = Instant::now() + window;
    loop {
        let remaining = end.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return true;
        }
        match process.wait_for_readiness("riffdb", remaining) {
            Ok(line) if line.starts_with(unwanted) => return false,
            Ok(_) | Err(ChildProcessError::UnexpectedReadiness) => {}
            Err(_) => return true,
        }
    }
}

/// Every row of every byte-keyed table, and the `meta` table, of a cleanly
/// closed store: its bytes as the store reads them, independent of the
/// engine's page layout and commit counter.
pub(super) fn logical_content(
    path: &std::path::Path,
) -> std::collections::BTreeMap<String, std::collections::BTreeMap<Vec<u8>, Vec<u8>>> {
    use redb::{ReadableDatabase as _, ReadableTable as _, TableDefinition, TableHandle as _};
    let database = redb::ReadOnlyDatabase::open(path).unwrap();
    let read = database.begin_read().unwrap();
    let mut content = std::collections::BTreeMap::new();
    for handle in read.list_tables().unwrap() {
        let name = handle.name().to_owned();
        let rows = if name == "meta" {
            let table = read
                .open_table(TableDefinition::<&str, &[u8]>::new(&name))
                .unwrap();
            table
                .iter()
                .unwrap()
                .map(|row| {
                    let (key, value) = row.unwrap();
                    (key.value().as_bytes().to_vec(), value.value().to_vec())
                })
                .collect()
        } else {
            let Ok(table) = read.open_table(TableDefinition::<&[u8], &[u8]>::new(&name)) else {
                continue;
            };
            table
                .iter()
                .unwrap()
                .map(|row| {
                    let (key, value) = row.unwrap();
                    (key.value().to_vec(), value.value().to_vec())
                })
                .collect()
        };
        content.insert(name, rows);
    }
    content
}

/// The members' bootstrap holds in node `id`'s closed store, opened once
/// through storage first so a store closed mid-group-commit is recovered.
pub(super) fn bootstrap_holds(voters: &Voters, id: u64) -> usize {
    use redb::ReadableDatabase as _;
    drop(open_primary(&voters.fixture.database(name(id))));
    let database = redb::ReadOnlyDatabase::open(voters.fixture.database(name(id))).unwrap();
    let read = database.begin_read().unwrap();
    let table = read
        .open_table(redb::TableDefinition::<&[u8], &[u8]>::new(
            riffdb_storage_api::AuthoritativeNamespaceV1::ReplicationSourceHolds.table(),
        ))
        .unwrap();
    [1, 2, 3]
        .into_iter()
        .filter(|member| {
            let key = riffdb_storage_api::ReplicationSourceHoldV1::storage_key_for(
                riffdb_storage_api::ReplicationSourceHoldIdV1::new(super::failover::hold(*member))
                    .unwrap(),
                riffdb_storage_api::ReplicationSourceHoldKindV1::Bootstrap,
            );
            table.get(key.as_slice()).unwrap().is_some()
        })
        .count()
}

/// ADR-0410 decision 3, Amendment 3 decision 1 and Amendment 5 decisions 2
/// and 3: a voter stopped behind its peers is a prefix of the designee's
/// predecessor lineage below the `Fork` anchor's predecessor tail. The ready
/// designee answers its open `BEHIND_FORK_ANCHOR`: it logs `RDB-LOG-0309`
/// once with `retry=false`, reason `behind_fork_anchor` and its fix, attempts
/// no crossing, and is rebuilt from the designee under the registration the
/// designee wrote at its anchor, into a sibling store swapped in after it
/// validates; it logs `RDB-LOG-0310` when it re-attaches. While it is held
/// before the rebuild, with the third voter dead, a write is admitted but not
/// released; once the rebuilt voter attaches and acknowledges, the write is
/// released as the original commit, and the rebuilt store holds the
/// designee's incarnation and every released commit (CPC-011). Before
/// Amendment 5 the designee answered `FOREIGN_LINEAGE`: the voter attempted
/// a crossing, which was refused, and never re-attached.
// req: CPC-029, CPC-011
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_behind_minimum_resume_bootstraps_under_its_anchor_registration() {
    let deadline = Instant::now() + 6 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(59).await;
    voters.form(&[], deadline).await;
    // Node 3 stops; node 2 alone acknowledges what follows under K = 1, so
    // node 3 is left behind the designee-to-be.
    voters.stop(3);
    let behind = released_on(&voters, 1, 0x72, deadline).await;
    assert!(!behind.replayed);
    voters.kill(1);
    let held = voters.fixture.root().join("crossing.hold");
    std::fs::write(&held, b"").unwrap();
    let held_path = held.to_str().unwrap().to_owned();
    voters.start_logged(3, &[("RIFFDB_TEST_CROSSING_HOLD", held_path.as_str())]);
    let (designee, _) = await_designee(&voters, None, deadline);
    assert_eq!(designee, 2, "the most advanced survivor is designated");
    expect_line(
        voters.node(3),
        &format!("{OBSERVED}\tcrossing-held"),
        deadline,
    );
    // Held before its rebuild, node 3 has acknowledged nothing under the new
    // epoch, and node 1 is dead: the write is admitted, not released.
    unreleased_on(&voters, 2, 0x73, deadline).await;
    let refused = voters.records(3, "RDB-LOG-0309");
    assert_eq!(refused.len(), 1, "one report: {refused:?}");
    assert_eq!(refused[0]["attributes"]["reason"], "behind_fork_anchor");
    assert_eq!(refused[0]["attributes"]["retry"], false);
    assert_eq!(
        refused[0]["attributes"]["fix"],
        "check_cluster_status_for_the_rebuild_from_the_designee"
    );

    std::fs::remove_file(&held).unwrap();
    let step = (Instant::now() + GROUP_TIMEOUT).min(deadline);
    loop {
        let line = expect_line(voters.node(3), OBSERVED, step);
        assert!(
            !line.starts_with(&format!("{OBSERVED}\tfork-cross")),
            "a member behind the anchor attempts no crossing: {line}"
        );
        if line == format!("{OBSERVED}\trebuilt") {
            break;
        }
    }
    let retried = released_on(&voters, 2, 0x73, deadline).await;
    assert!(retried.replayed, "the retry answers the original commit");
    let fresh = released_on(&voters, 2, 0x74, deadline).await;
    assert!(!fresh.replayed);
    let recovered = voters.records(3, "RDB-LOG-0310");
    assert_eq!(recovered.len(), 1, "one recovery: {recovered:?}");
    assert_eq!(recovered[0]["attributes"]["reason"], "behind_fork_anchor");
    assert_eq!(voters.records(3, "RDB-LOG-0309").len(), 1, "reported once");
    voters.stop(3);
    voters.stop(2);
    let lineage = super::failover::assert_promoted_once(&voters, 2);
    let history = super::oracle::follower(&voters.fixture.database(name(3)))
        .journal_tail_history()
        .unwrap();
    assert_eq!(
        history.lineage().history_incarnation(),
        lineage.history_incarnation(),
        "the rebuilt store is the designee's incarnation"
    );
    assert!(
        history
            .tail()
            .frontier()
            .application()
            .map(|head| head.get())
            >= fresh.commit_sequence,
        "the rebuilt member holds every released commit"
    );
    // Rebuilt under the registration the designee wrote at its anchor: one
    // control-plane registration of node 3's hold at the new incarnation.
    let (registrations, _) = super::failover::registrations_at_incarnation(&voters, 2, lineage);
    let node3 = registrations
        .iter()
        .filter(|record| *record.after().hold().id().as_bytes() == super::failover::hold(3))
        .count();
    assert_eq!(node3, 1, "one registration of node 3's hold");
}

/// ADR-0410 Amendment 5 decisions 1 to 3: the designee is held after its
/// cutover commits and before it is ready, its registrations not yet
/// committed. Meanwhile the other voter, exactly at the predecessor tail, is
/// answered only `UNAVAILABLE`: the designee answers nothing about its
/// lineage, and the voter neither crosses nor rebuilds. Released, the
/// designee is ready and sends its anchor alone: the voter crosses in place,
/// is never rebuilt, the designee writes no bootstrap hold, and the voter's
/// acknowledgement releases the retried write as the original commit. Run
/// against the code before Amendment 5 under this hold, the voter also
/// waited (the registrar's admission already kept member streams back until
/// registration), so the coordinator accepted it as a regression guard for
/// the readiness gate, with no RED step.
// req: CPC-029, CPC-011
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_at_the_tail_crosses_in_place_after_a_slow_promotion() {
    let deadline = Instant::now() + 6 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(60).await;
    let held = voters.fixture.root().join("registration.hold");
    let held_path = held.to_str().unwrap().to_owned();
    voters
        .form(
            &[("RIFFDB_TEST_REGISTRATION_HOLD", held_path.as_str())],
            deadline,
        )
        .await;
    let acknowledged = released_on(&voters, 1, 0x72, deadline).await;
    assert!(!acknowledged.replayed);
    // A release waits for one follower; both must hold the write for the
    // survivor that is not designated to be exactly at the predecessor tail.
    let written = acknowledged.commit_sequence.unwrap();
    for id in [2, 3] {
        while super::fences::applied_on(&voters, id)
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
    std::fs::write(&held, b"").unwrap();
    voters.kill(1);
    let (designee, _) = await_designee(&voters, None, deadline);
    let other = 5 - designee;
    // Held: the designee registers nothing and answers no lineage, and the
    // voter neither crosses nor rebuilds.
    let window = Instant::now() + Duration::from_secs(5);
    loop {
        let remaining = window.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        if let Ok(line) = voters
            .node(designee)
            .wait_for_readiness("riffdb", remaining)
        {
            assert!(
                !line.starts_with(&format!("{OBSERVED}\tfork-answer"))
                    && !line.starts_with(&format!("{OBSERVED}\tregistered\t")),
                "the designee was ready or answered a lineage while held: {line}"
            );
        }
    }
    assert!(
        never_printed(
            voters.node(other),
            &format!("{OBSERVED}\tfork-cross"),
            Duration::from_millis(500)
        ),
        "the voter crossed while the designee was not ready"
    );

    std::fs::remove_file(&held).unwrap();
    let step = (Instant::now() + GROUP_TIMEOUT).min(deadline);
    // Released, the designee registers its members only now.
    expect_line(
        voters.node(designee),
        &format!("{OBSERVED}\tregistered\t"),
        step,
    );
    loop {
        let line = expect_line(voters.node(other), OBSERVED, step);
        assert!(
            line != format!("{OBSERVED}\trebuilt"),
            "a member at the tail is never rebuilt"
        );
        if line.starts_with(&format!("{OBSERVED}\tfork-cross")) {
            assert_eq!(line, format!("{OBSERVED}\tfork-crossed"));
            break;
        }
    }
    let retried = released_on(&voters, designee, 0x72, deadline).await;
    assert!(retried.replayed, "the retry answers the original commit");
    assert_eq!(retried.commit_sequence, acknowledged.commit_sequence);
    let fresh = released_on(&voters, designee, 0x73, deadline).await;
    assert!(!fresh.replayed, "the crossed voter acknowledges new writes");
    voters.stop(other);
    voters.stop(designee);
    assert_eq!(bootstrap_holds(&voters, designee), 0, "no bootstrap hold");
}

/// ADR-0410 Amendment 5 decision 2 and item 9: a ready `Fork` designee
/// answers `FOREIGN_LINEAGE`, as the stream's first item, to a member's tail
/// of an incarnation that is neither its own nor the predecessor its minting
/// fact names. Another database and another catalog never reach the lineage
/// answer, in the earlier checks' existing order: the database-scoped
/// replication credential refuses the first as `AUTHORIZATION_DENIED`, and
/// request validation the second as `UNSUPPORTED_CATALOG`. Each refusal
/// writes nothing: no bootstrap hold, and at most one registration per
/// member hold. Before Amendment 5 a foreign tail of this database was
/// offered no anchor and refused the same way, so the coordinator accepted
/// this source half as a regression guard, with no RED step. The follower
/// half is `a_member_answered_foreign_lineage_neither_crosses_nor_rebuilds`.
// req: CPC-029
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_foreign_lineage_is_refused_and_neither_crossed_nor_rebuilt() {
    use super::member_streams::{Opened, bootstrap, open};
    use riffdb_service::{ReplicationFailure, ReplicationPhase, ReplicationStreamErrorV3};
    let deadline = Instant::now() + 6 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(61).await;
    voters.form(&[], deadline).await;
    released_on(&voters, 1, 0x72, deadline).await;
    voters.kill(1);
    let (designee, _) = await_designee(&voters, None, deadline);
    let other = 5 - designee;
    expect_line(
        voters.node(other),
        &format!("{OBSERVED}\tfork-crossed"),
        deadline,
    );
    released_on(&voters, designee, 0x73, deadline).await;
    let token = std::fs::read_to_string(voters.fixture.root().join("replication.token")).unwrap();
    let original = voters.lineage;
    let lineage = |database_id, incarnation| {
        riffdb_storage_api::ChangelogLineageV3::new_with_catalog(
            database_id,
            incarnation,
            original.leadership_epoch(),
            original.catalog_digest(),
        )
        .unwrap()
    };
    let another_database = {
        let mut bytes = *original.database_id().as_bytes();
        bytes[15] ^= 0x5e;
        riffdb_types::DatabaseId::from_bytes(bytes).unwrap()
    };
    // The replication credential is scoped to this database, so a tail of
    // another database is refused as unauthorized before any lineage is
    // answered; tails of incarnations that are neither the designee's nor
    // its predecessor's are answered `FOREIGN_LINEAGE`.
    let own_catalog = riffdb_storage_redb::replication_catalog_digest();
    let mut another_catalog = own_catalog;
    another_catalog[31] ^= 0x5e;
    for (lineage, catalog, what, refused) in [
        (
            lineage(another_database, original.history_incarnation()),
            own_catalog,
            "another database",
            ReplicationFailure::AuthorizationDenied,
        ),
        (
            lineage(original.database_id(), original.history_incarnation()),
            another_catalog,
            "another catalog",
            ReplicationFailure::Source(ReplicationStreamErrorV3::UnsupportedCatalog),
        ),
        (
            lineage(original.database_id(), original.history_incarnation() + 7),
            own_catalog,
            "a later incarnation",
            ReplicationFailure::Source(ReplicationStreamErrorV3::ForeignLineage),
        ),
        (
            lineage(original.database_id(), u64::MAX),
            own_catalog,
            "an unrelated incarnation",
            ReplicationFailure::Source(ReplicationStreamErrorV3::ForeignLineage),
        ),
    ] {
        let channel = super::connect(
            &voters.certificates,
            designee,
            voters.cluster(designee),
            Some(&voters.certificates.nodes[usize::try_from(other - 1).unwrap()]),
        )
        .await
        .expect("the cluster listener accepts a member leaf");
        let tail = riffdb_service::ReplicationRequest {
            phase: ReplicationPhase::Tail,
            after_sequence: 1,
            catalog_digest: catalog,
            ..bootstrap(lineage, super::failover::hold(other))
        };
        assert_eq!(
            open(channel, token.trim(), tail).await,
            Opened::Refused(refused),
            "{what}"
        );
    }
    voters.stop(other);
    voters.stop(designee);
    let lineage = super::failover::assert_promoted_once(&voters, designee);
    assert_eq!(bootstrap_holds(&voters, designee), 0, "no bootstrap hold");
    let (registrations, _) =
        super::failover::registrations_at_incarnation(&voters, designee, lineage);
    for member in [1, 2, 3] {
        assert!(
            registrations
                .iter()
                .filter(|record| *record.after().hold().id().as_bytes()
                    == super::failover::hold(member))
                .count()
                <= 1,
            "node {member}'s hold was registered again"
        );
    }
}

/// ADR-0410 Amendment 5 decision 3, the follower half of proof 3: a member
/// whose designee answers its open `FOREIGN_LINEAGE` neither crosses nor
/// rebuilds. It writes `RDB-LOG-0309` at once with `retry=false` and reason
/// `foreign_lineage`, writes no rebuild intent (no receiver stage and no
/// bootstrap hold on the designee), and leaves its store byte-identical:
/// every row of every table holds the bytes it held before the start. The
/// designee's answer is forced by the test-fixtures hook
/// `RIFFDB_TEST_FORK_ANSWER_FOREIGN`, which answers every open of another
/// incarnation `FOREIGN_LINEAGE`: a real sibling incarnation needs a second
/// `Fork` of the same predecessor, which one control plane never designates,
/// and the member's action depends only on the answer. RED before Amendment
/// 5: `FOREIGN_LINEAGE` started a crossing, which the member retried forever.
// req: CPC-029, CPC-011
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_answered_foreign_lineage_neither_crosses_nor_rebuilds() {
    let deadline = Instant::now() + 6 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(62).await;
    let foreign = voters.fixture.root().join("fork-answer.foreign");
    let foreign_path = foreign.to_str().unwrap().to_owned();
    let hook = [("RIFFDB_TEST_FORK_ANSWER_FOREIGN", foreign_path.as_str())];
    voters.form(&hook, deadline).await;
    // Node 3 stops; node 2 alone acknowledges what follows under K = 1, so
    // node 2 is the designee once node 1 dies.
    voters.stop(3);
    released_on(&voters, 1, 0x72, deadline).await;
    voters.kill(1);
    std::fs::write(&foreign, b"").unwrap();
    let store = voters.fixture.database(name(3));
    let mut receiver = store.as_os_str().to_os_string();
    receiver.push(".riffreceiver");
    let receiver = std::path::PathBuf::from(receiver);
    let stage = |receiver: &std::path::Path| {
        if receiver.exists() {
            super::failover::files_under(receiver)
        } else {
            std::collections::BTreeMap::new()
        }
    };
    let before = (logical_content(&store), stage(&receiver));

    voters.start_logged(3, &hook);
    let (designee, _) = await_designee(&voters, None, deadline);
    assert_eq!(designee, 2, "the most advanced survivor is designated");
    loop {
        let line = expect_line(voters.node(3), OBSERVED, deadline);
        assert!(
            !line.starts_with(&format!("{OBSERVED}\tfork-cross"))
                && line != format!("{OBSERVED}\trebuilt"),
            "a member answered FOREIGN_LINEAGE neither crosses nor rebuilds: {line}"
        );
        if line.starts_with(&format!("{OBSERVED}\tfollower-ended\t")) {
            break;
        }
    }
    // The report is emitted before the follower ends; the log file's writer
    // thread may land it a moment later.
    let refused = voters.await_records(3, "RDB-LOG-0309", deadline);
    assert_eq!(refused.len(), 1, "one report, at once: {refused:?}");
    assert_eq!(refused[0]["attributes"]["reason"], "foreign_lineage");
    assert_eq!(refused[0]["attributes"]["retry"], false);
    assert_eq!(
        refused[0]["attributes"]["fix"],
        "check_the_follower_source_configuration_or_bootstrap_the_follower_again"
    );
    // Nothing follows: no crossing, no rebuild, no retried open.
    let window = Instant::now() + Duration::from_secs(3);
    loop {
        let remaining = window.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        match voters.node(3).wait_for_readiness("riffdb", remaining) {
            Ok(line) => assert!(
                !line.starts_with(&format!("{OBSERVED}\tfork-cross"))
                    && line != format!("{OBSERVED}\trebuilt")
                    && !line.starts_with(&format!("{OBSERVED}\tfollower-ended\t")),
                "the member acted on FOREIGN_LINEAGE: {line}"
            ),
            Err(ChildProcessError::UnexpectedReadiness) => {}
            Err(_) => break,
        }
    }
    assert_eq!(voters.records(3, "RDB-LOG-0309").len(), 1, "reported once");
    voters.stop(3);
    voters.stop(2);
    let after = (logical_content(&store), stage(&receiver));
    let changed = before
        .0
        .keys()
        .chain(after.0.keys())
        .filter(|table| before.0.get(*table) != after.0.get(*table))
        .collect::<std::collections::BTreeSet<_>>();
    assert!(
        changed.is_empty(),
        "the member's store is byte-identical; changed tables: {changed:?}"
    );
    assert_eq!(before.1, after.1, "no rebuild intent was written");
    assert_eq!(bootstrap_holds(&voters, 2), 0, "no bootstrap hold");
}

/// The raw rows of a member's registration and bootstrap hold, by its hold
/// id, in node `id`'s closed store.
pub(super) fn hold_row_bytes(
    voters: &Voters,
    id: u64,
    member_hold: [u8; 16],
) -> [Option<Vec<u8>>; 2] {
    use redb::ReadableDatabase as _;
    use riffdb_storage_api::{
        ReplicationSourceHoldIdV1, ReplicationSourceHoldKindV1, ReplicationSourceHoldV1,
    };
    drop(open_primary(&voters.fixture.database(name(id))));
    let database = redb::ReadOnlyDatabase::open(voters.fixture.database(name(id))).unwrap();
    let read = database.begin_read().unwrap();
    let table = read
        .open_table(redb::TableDefinition::<&[u8], &[u8]>::new(
            riffdb_storage_api::AuthoritativeNamespaceV1::ReplicationSourceHolds.table(),
        ))
        .unwrap();
    let hold = ReplicationSourceHoldIdV1::new(member_hold).unwrap();
    [
        ReplicationSourceHoldKindV1::FollowerAcknowledgement,
        ReplicationSourceHoldKindV1::Bootstrap,
    ]
    .map(|kind| {
        let key = ReplicationSourceHoldV1::storage_key_for(hold, kind);
        table
            .get(key.as_slice())
            .unwrap()
            .map(|row| row.value().to_vec())
    })
}

/// ADR-0410 Amendment 4 decisions 1, 5 and 6: after a `Fork`, an empty
/// learner whose join file names the designee but a lineage the designee
/// does not continue is refused before any hold is written. The file names
/// an incarnation that is neither the designee's own nor the one
/// predecessor its inheritance fact names (one above its own, as a sibling
/// `Fork` would mint): the designee answers `FOREIGN_LINEAGE` and the
/// joiner refuses start as `JoinFileStale`. The file names another
/// database: Amendment 4's proof text says `FOREIGN_LINEAGE`, but ADR-0410
/// Amendment 5 item 9, the clarification accepted 2026-12-02, settles it:
/// "An open for another database is refused `AUTHORIZATION_DENIED` by its
/// database-scoped credential, and one for an unsupported catalog
/// `UNSUPPORTED_CATALOG`, before any lineage is read, so no lineage is
/// disclosed to a caller those checks refuse. Every one of these refusals
/// writes nothing and leaves the member's store as it was." and proof 3's
/// source-side streams for another database are "answered by their
/// earlier refusals". So that case asserts the authorization refusal. Each
/// time the designee writes no bootstrap hold for the learner, its
/// registration bytes are unchanged, and the joiner publishes no store.
// req: CPC-029
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bootstrap_naming_a_lineage_the_source_does_not_continue_is_refused() {
    use super::failover::{LEARNER, LEARNER_HOLD};
    let deadline = Instant::now() + 8 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with_learner(67).await;
    voters.form(&[], deadline).await;
    released_on(&voters, 1, 0x72, deadline).await;
    // The learner's directory is lost before the `Fork`, its control store
    // with it, so its registration at the designee's anchor has acknowledged
    // nothing past it, and it starts again from its join file: its initial
    // membership's only voter is the dead primary, so it applies nothing and
    // its first bootstrap names the file's lineage.
    voters.stop(LEARNER);
    let learner = voters.fixture.database(name(LEARNER));
    super::designee_view::lose_node(&voters, LEARNER);
    voters.kill(1);
    let (designee, _) = await_designee(&voters, None, deadline);
    // Released: the designee registered every member at its anchor.
    let fresh = released_on(&voters, designee, 0x73, deadline).await;
    assert!(!fresh.replayed);
    voters.stop(designee);
    let before = hold_row_bytes(&voters, designee, LEARNER_HOLD);
    assert!(before[0].is_some(), "the designee registered the learner");
    assert!(
        before[1].is_none(),
        "no bootstrap hold before the joiner opens"
    );
    let current = {
        use riffdb_storage_api::ReplicationPrimaryAdmissionReadPort as _;
        open_primary(&voters.fixture.database(name(designee)))
            .read_replication_primary_admission()
            .unwrap()
            .lineage()
    };
    // Another database: a well-formed UUIDv7 id the cluster never minted.
    let foreign_database = format!(
        "{designee}:{}:{}",
        hex(&[
            0x01, 0x93, 0x6f, 0x2a, 0x5b, 0x00, 0x7c, 0x00, 0x8a, 0x00, 0, 0, 0, 0, 0, 0x5a
        ]),
        current.history_incarnation()
    );
    let sibling = format!(
        "{designee}:{}:{}",
        hex(current.database_id().as_bytes()),
        current.history_incarnation() + 1
    );
    for (case, first, failure) in [
        (
            "another database",
            foreign_database,
            "riffdbd-test-failure-v1\tkind=replication_authorization",
        ),
        (
            "a sibling incarnation",
            sibling,
            "riffdbd-test-failure-v1\tkind=config reason=control_plane_join_file_stale",
        ),
    ] {
        voters.start(designee, &[]);
        expect_line(voters.node(designee), "riffdbd-ready-v1\t", deadline);
        voters.start_logged(
            LEARNER,
            &[("RIFFDB_TEST_CONTROL_FIRST_BOOTSTRAP", first.as_str())],
        );
        let refused = expect_line(voters.node(LEARNER), "riffdbd-test-failure-v1\t", deadline);
        assert_eq!(refused, failure, "{case}");
        voters.stop(designee);
        assert_eq!(
            hold_row_bytes(&voters, designee, LEARNER_HOLD),
            before,
            "{case}: no bootstrap hold, and the registration unchanged"
        );
        assert!(
            !std::fs::exists(&learner).unwrap(),
            "{case}: the joiner published no store"
        );
    }
    voters.stop(5 - designee);
}

/// A store's rows by table, as [`logical_content`] reads them.
type Rows = std::collections::BTreeMap<String, std::collections::BTreeMap<Vec<u8>, Vec<u8>>>;

/// What a killed node `id`'s data directory holds, but its control store:
/// each file, by path, with its bytes, or, for a redb store (the bootstrap
/// stage among them), its logical rows read from a recovered copy, since
/// opening a store rewrites its header without changing a row.
fn data_files(voters: &Voters, id: u64) -> std::collections::BTreeMap<std::path::PathBuf, Rows> {
    let database = voters.fixture.database(name(id));
    let control = riffdb_storage_redb::control_store_path(&database);
    let copy = voters.fixture.root().join("stage-copy.redb");
    super::failover::files_under(database.parent().unwrap())
        .into_iter()
        .filter(|(path, _)| {
            !path
                .to_str()
                .is_some_and(|path| path.starts_with(control.to_str().unwrap()))
        })
        .map(|(path, bytes)| {
            let content = if path
                .extension()
                .is_some_and(|extension| extension == "redb")
            {
                std::fs::write(&copy, &bytes).unwrap();
                drop(redb::Database::open(&copy).unwrap());
                let content = logical_content(&copy);
                std::fs::remove_file(&copy).unwrap();
                content
            } else {
                std::collections::BTreeMap::from([(
                    String::new(),
                    std::collections::BTreeMap::from([(Vec::new(), bytes)]),
                )])
            };
            (path, content)
        })
        .collect()
}

/// ADR-0410 Amendment 6 decision 10, second proof (decisions 3 step 4, 6
/// and 7). The learner, its store lost before a `Fork`, makes a page
/// of the artifact the designee D cut at E durable. It resumes from D, which
/// states E, and is held before it judges the statement. D is then cut off
/// from the control plane while it keeps serving the stream, and the other
/// two voters designate one of them by `Fork` at E', and the learner's vote
/// moves to E'. Released, the resume is refused at step 4 and the learner is
/// held there: nothing is written, so the stage bytes and the page count are
/// unchanged. Restarted, the learner names the new designee, which answers
/// the resume `INVALID_POSITION`; the learner
/// discards the sibling, bootstraps from it and attaches: it holds the new
/// designee's incarnation and every quorum-acknowledged commit, and the new
/// designee keeps its registration and no bootstrap hold for it. RED: before Amendment 6, `STALE_EPOCH` ended the learner's start.
// req: CPC-029
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bootstrap_from_a_sender_the_vote_does_not_admit_writes_nothing() {
    use super::failover::{LEARNER, Seen, seen};
    let deadline = Instant::now() + 12 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with_learner(75).await;
    let root = voters.fixture.root().to_path_buf();
    let cut = |id: u64| root.join(format!("control-{id}.cut"));
    let cuts = [1, 2, 3].map(|id| cut(id).to_str().unwrap().to_owned());
    // Each voter's own cut, and one source hold file that, holding
    // `attach-after`, holds a source after it commits an attachment.
    let source = root.join("source.hold");
    let source_path = source.to_str().unwrap().to_owned();
    let cut_of = |id: u64| {
        [
            (
                "RIFFDB_TEST_CONTROL_CUT",
                cuts[usize::try_from(id - 1).unwrap()].as_str(),
            ),
            ("RIFFDB_TEST_BOOTSTRAP_HOLD", source_path.as_str()),
        ]
    };
    // Start LEARNER genuinely empty before the control plane forms so it holds
    // zero acknowledged progress while its control store survives (ADR-0387
    // Amendment 10).
    let round = root.join("round.hold");
    std::fs::write(&round, b"").unwrap();
    let round_path = round.to_str().unwrap().to_owned();
    let initial_first = format!(
        "1:{}:{}",
        hex(voters.lineage.database_id().as_bytes()),
        voters.lineage.history_incarnation()
    );
    super::designee_view::empty_store(&voters, LEARNER);
    voters.learner_environment = vec![
        ("RIFFDB_TEST_CONTROL_FIRST_BOOTSTRAP".into(), initial_first),
        ("RIFFDB_TEST_JOIN_ROUND_HOLD".into(), round_path),
    ];
    voters
        .form_each(&cut_of(1), [&cut_of(2), &cut_of(3)], deadline)
        .await;
    released_on(&voters, 1, 0x72, deadline).await;
    // The learner starts empty before the `Fork`, so the designee registers it
    // at its anchor and it acknowledges nothing past it. Its control store
    // survives, so its vote maps to an epoch throughout.
    voters.kill(LEARNER);
    std::fs::remove_file(&round).unwrap();
    voters.kill(1);
    let (designee, _) = await_designee(&voters, None, deadline);
    let other = 5 - designee;
    let acknowledged = released_on(&voters, designee, 0x73, deadline).await;
    // The deposed primary returns and re-attaches, so that two voters other
    // than D serve and can designate one of them.
    voters.start(1, &cut_of(1));
    expect_line(voters.node(1), "riffdbd-ready-v1\t", deadline);
    super::failover::applied_through(&voters, 1, acknowledged.commit_sequence.unwrap(), deadline)
        .await;

    // The joiner makes a page of the artifact D cut at E durable and is
    // killed there.
    let step = root.join("bootstrap.hold");
    let step_path = step.to_str().unwrap().to_owned();
    let first = format!(
        "{designee}:{}:{}",
        hex(voters.lineage.database_id().as_bytes()),
        voters.lineage.history_incarnation()
    );
    let joiner = [
        ("RIFFDB_TEST_CONTROL_FIRST_BOOTSTRAP", first.as_str()),
        ("RIFFDB_TEST_BOOTSTRAP_HOLD", step_path.as_str()),
    ];
    std::fs::write(&step, "transfer").unwrap();
    voters.start_logged(LEARNER, &joiner);
    expect_line(
        voters.node(LEARNER),
        &format!("{OBSERVED}\tbootstrap-held\ttransfer"),
        deadline,
    );
    voters.kill(LEARNER);
    let staged = data_files(&voters, LEARNER);

    // It resumes from D, which states E, and is held before it judges that.
    std::fs::write(&step, "stated").unwrap();
    voters.start_logged(LEARNER, &joiner);
    let resumed = expect_line(
        voters.node(LEARNER),
        &format!("{OBSERVED}\tbootstrap-resumed\t"),
        deadline,
    );
    expect_line(
        voters.node(LEARNER),
        &format!("{OBSERVED}\tbootstrap-held\tstated"),
        deadline,
    );
    // D is cut off from the control plane, its stream to the learner
    // untouched, and the other two voters designate one of them.
    std::fs::write(cut(designee), b"").unwrap();
    let (successor, term) = 'designated: loop {
        assert!(Instant::now() < deadline, "no other voter was designated");
        for id in [1, other] {
            match seen(voters.node(id), Duration::from_millis(100)) {
                Seen::Line(line) => {
                    assert!(
                        !line.starts_with("riffdbd-test-failure-v1"),
                        "node {id}: {line}"
                    );
                    if line.starts_with(&format!("{OBSERVED}\tdesignation\t"))
                        && line.ends_with("\tDesignated")
                    {
                        let term: u64 = line.split('\t').nth(2).unwrap().parse().unwrap();
                        break 'designated (id, term);
                    }
                }
                Seen::Exited => panic!("node {id} exited"),
                Seen::Quiet => {}
            }
        }
    };
    // The successor's epoch E' is the epoch base (the seed's) plus its
    // designation's term. The learner's vote is in E' once the successor's
    // append reaches it.
    let successor_epoch = voters.lineage.leadership_epoch().get() + term;
    let mut votes = Vec::new();
    while votes.last().is_none_or(|vote| *vote < successor_epoch) {
        assert!(
            Instant::now() < deadline,
            "the learner's vote never reached {successor_epoch}: {votes:?}"
        );
        if let Seen::Line(line) = seen(voters.node(LEARNER), Duration::from_millis(100))
            && let Some(vote) = line.strip_prefix(&format!("{OBSERVED}\tvoted\t"))
        {
            votes.push(vote.parse::<u64>().unwrap());
        }
    }

    // Released, the resume is refused at step 4 and writes nothing.
    std::fs::write(&step, "refused").unwrap();
    expect_line(
        voters.node(LEARNER),
        &format!("{OBSERVED}\tbootstrap-sender-not-admitted"),
        deadline,
    );
    expect_line(
        voters.node(LEARNER),
        &format!("{OBSERVED}\tbootstrap-held\trefused"),
        deadline,
    );
    voters.kill(LEARNER);
    assert_eq!(
        data_files(&voters, LEARNER),
        staged,
        "the refused resume wrote nothing: the stage's bytes and page count are unchanged"
    );

    // Restarted, the learner names the new designee, which answers the
    // resume `INVALID_POSITION`: it discards the sibling, bootstraps from the
    // new designee and attaches.
    std::fs::remove_file(&step).unwrap();
    std::fs::write(&source, "attach-after").unwrap();
    voters.start_logged(LEARNER, &joiner);
    assert_eq!(
        expect_line(
            voters.node(LEARNER),
            &format!("{OBSERVED}\tbootstrap-resumed\t"),
            deadline,
        ),
        resumed,
        "the same durable pages are resumed"
    );
    expect_line(
        voters.node(LEARNER),
        &format!("{OBSERVED}\tbootstrap-sibling-discarded"),
        deadline,
    );
    // The new designee commits the learner's attachment.
    expect_line(
        voters.node(successor),
        &format!("{OBSERVED}\tbootstrap-held\tattach-after"),
        deadline,
    );
    std::fs::remove_file(&source).unwrap();
    voters.stop(LEARNER);
    voters.stop(designee);
    voters.stop(6 - successor - designee);
    voters.stop(successor);
    use riffdb_storage_api::ReplicationPrimaryAdmissionReadPort as _;
    let lineage = open_primary(&voters.fixture.database(name(successor)))
        .read_replication_primary_admission()
        .unwrap()
        .lineage();
    let history = super::oracle::follower(&voters.fixture.database(name(LEARNER)))
        .journal_tail_history()
        .unwrap();
    assert_eq!(
        history.lineage().history_incarnation(),
        lineage.history_incarnation(),
        "the learner holds the new designee's incarnation"
    );
    assert!(
        history
            .tail()
            .frontier()
            .application()
            .map(|head| head.get())
            >= acknowledged.commit_sequence,
        "the learner holds every quorum-acknowledged commit"
    );
    let (registered, held) = hold_rows(&voters, successor, LEARNER);
    assert!(
        registered && !held,
        "attached to the new designee: one registration, no bootstrap hold"
    );
}
