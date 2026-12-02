//! ADR-0410 Amendment 3 over real daemons: a registration still at the
//! anchor may bootstrap; one that has acknowledged past it never is again.
// req: CPC-029

use super::failover::{Voters, await_designee, name, released_on, unreleased_on};
use super::*;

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

    // Its store moved aside, its bootstrap is refused for good.
    voters.stop(3);
    let store = voters.fixture.database(name(3));
    let aside = store.with_extension("aside");
    std::fs::rename(&store, &aside).unwrap();
    voters.start_logged(3, &[]);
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
    if store.exists() {
        std::fs::remove_dir_all(&store).unwrap();
    }
    std::fs::rename(&aside, &store).unwrap();
    voters.start(3, &[]);
    expect_line(voters.node(3), &format!("{OBSERVED}\tmember\t3"), deadline);
    let last = released_on(&voters, 1, 0x82, deadline).await;
    voters.stop(2);
    // With node 2 stopped, only node 3 can acknowledge under K = 1.
    let only = released_on(&voters, 1, 0x83, deadline).await;
    assert!(only.commit_sequence > last.commit_sequence);
    voters.stop(3);
    voters.stop(1);
    let history = super::oracle::follower(&store).durable_history().unwrap();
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
fn logical_content(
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
fn bootstrap_holds(voters: &Voters, id: u64) -> usize {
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
        .durable_history()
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
    let refused = voters.records(3, "RDB-LOG-0309");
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
