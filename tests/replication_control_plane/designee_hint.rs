//! ADR-0410 Amendment 7: a member that answers `NOT_DESIGNEE` names the
//! designee its applied latest designation names, and an empty joiner treats
//! its join file as stale only when every other member the file records
//! names the same node and the file records no member with that id. Hints
//! naming a recorded member, or naming different nodes, are retried.
// req: CPC-030

use super::bootstrap::hold_row_bytes;
use super::designee_view::empty_store;
use super::failover::{LEARNER, LEARNER_HOLD, Voters, await_designee, name, released_on};
use super::*;

const STALE: &str = "riffdbd-test-failure-v1\tkind=config reason=control_plane_join_file_stale";

/// The join file the empty joiner's first bootstrap names: node `designee`
/// at the cluster's first lineage.
fn first_bootstrap(voters: &Voters, designee: u64) -> String {
    format!(
        "{designee}:{}:{}",
        hex(voters.lineage.database_id().as_bytes()),
        voters.lineage.history_incarnation()
    )
}

/// Reads the joiner's next retried round: how many members answered
/// `NOT_DESIGNEE`, and the recorded node their hints agreed on (0 for
/// none).
fn retried_round(voters: &Voters, deadline: Instant) -> (u64, u64) {
    let line = expect_line(
        voters.node(LEARNER),
        &format!("{OBSERVED}\tjoin-round-retried\t"),
        deadline,
    );
    let fields: Vec<u64> = line
        .split('\t')
        .skip(2)
        .map(|field| field.parse().unwrap())
        .collect();
    (fields[0], fields[1])
}

/// ADR-0410 Amendment 7 decision 8, first proof. Three voters run, and the
/// joiner's file names the designee A (node 1). A is killed while the
/// survivors' elections are held, and within the lease the empty joiner's
/// first round opens: each survivor answers `NOT_DESIGNEE` naming A, which
/// the file records, so the joiner retries rather than refusing start. The
/// survivors' elections are released, A restarts, and the joiner bootstraps
/// from the member then designated and attaches. RED: the answers carried
/// no designee node id.
///
/// The proof text restarts A before it releases the elections; this test
/// releases them first, a test-ordering detail the maintainer approved on
/// 2026-12-03. Released after A returns, A could win the election and be
/// designated `Continue`, and its registration of the joiner has
/// acknowledged past its anchor, so it could never bootstrap the empty
/// joiner (ADR-0410 Amendment 3 decision 6) and the test would hang on a
/// cluster that can never admit it. Released first, a survivor is
/// designated by `Fork` and registers every member at its anchor.
// req: CPC-030
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_empty_joiner_whose_named_designee_is_restarting_joins_after_it_returns() {
    let deadline = Instant::now() + 8 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with_learner(72).await;
    let election = voters.fixture.root().join("election.hold");
    let election_path = election.to_str().unwrap().to_owned();
    let round = voters.fixture.root().join("round.hold");
    std::fs::write(&round, b"").unwrap();
    let round_path = round.to_str().unwrap().to_owned();
    let first = first_bootstrap(&voters, 1);
    // Start the learner genuinely empty before the control plane forms so it
    // never acknowledges an epoch-1 write before its join round opens.
    empty_store(&voters, LEARNER);
    voters.learner_environment = vec![
        ("RIFFDB_TEST_CONTROL_FIRST_BOOTSTRAP".into(), first.clone()),
        ("RIFFDB_TEST_JOIN_ROUND_HOLD".into(), round_path.clone()),
    ];
    let survivors = [("RIFFDB_TEST_ELECTION_HOLD", election_path.as_str())];
    voters
        .form_each(&[], [&survivors, &survivors], deadline)
        .await;
    released_on(&voters, 1, 0x72, deadline).await;

    // Stop the held empty learner (join round is held, so kill instead of
    // waiting on graceful shutdown) and restart it logged.
    voters.kill(LEARNER);
    voters.start_logged(
        LEARNER,
        &[
            ("RIFFDB_TEST_CONTROL_FIRST_BOOTSTRAP", first.as_str()),
            ("RIFFDB_TEST_JOIN_ROUND_HOLD", round_path.as_str()),
            ("RIFFDB_TEST_FOLLOWER_REFUSAL_STALL_MS", "500"),
        ],
    );
    expect_line(
        voters.node(LEARNER),
        &format!("{OBSERVED}\tjoin-round-held"),
        deadline,
    );

    // A dies with the survivors' elections held; the round opens at once.
    std::fs::write(&election, b"").unwrap();
    voters.kill(1);
    std::fs::remove_file(&round).unwrap();
    assert_eq!(
        retried_round(&voters, deadline),
        (2, 1),
        "both survivors named A, which the file records"
    );
    assert!(
        !printed_within(
            voters.node(LEARNER),
            "riffdbd-test-failure",
            Duration::from_secs(1)
        ),
        "the joiner never refuses start while its named designee restarts"
    );

    // The survivors' elections are released before A returns (the approved
    // ordering above). A survivor is designated, registers every member at
    // its anchor and admits the joiner; A, whose registration of the joiner
    // acknowledged past its anchor, could not (ADR-0410 Amendment 3
    // decision 6).
    std::fs::remove_file(&election).unwrap();
    let (designee, _) = await_designee(&voters, None, deadline);
    voters.start(1, &[]);
    expect_line(voters.node(LEARNER), "riffdbd-ready-v1\t", deadline);
    let fresh = released_on(&voters, designee, 0x73, deadline).await;
    assert!(!fresh.replayed);
    super::failover::applied_through(&voters, LEARNER, fresh.commit_sequence.unwrap(), deadline)
        .await;
    voters.stop(LEARNER);
    for id in [1, 2, 3] {
        voters.stop(id);
    }
    let history = super::oracle::follower(&voters.fixture.database(name(LEARNER)))
        .journal_tail_history()
        .unwrap();
    assert!(
        history
            .tail()
            .frontier()
            .application()
            .map(|head| head.get())
            >= fresh.commit_sequence,
        "the joiner attached and holds the designee's released write"
    );
}

/// Three voters with node 1 the designee D, a learner whose store and
/// control store are lost, and node 1 restarted under the survivors' held
/// elections. Node 3 starts with `hint` as its designee hint file. Returns
/// D's registration and bootstrap hold bytes for the learner, read while D
/// was stopped, and the joiner's environment: a join file that omits D's
/// member record and names node 2, a live voter, as designee.
async fn file_lacking_the_designee(
    voters: &mut Voters,
    hint: &str,
    deadline: Instant,
) -> ([Option<Vec<u8>>; 2], String, String) {
    let election = voters.fixture.root().join("election.hold");
    let election_path = election.to_str().unwrap().to_owned();
    let peer = [("RIFFDB_TEST_ELECTION_HOLD", election_path.as_str())];
    let hinted = [
        ("RIFFDB_TEST_ELECTION_HOLD", election_path.as_str()),
        ("RIFFDB_TEST_DESIGNEE_HINT", hint),
    ];
    voters.form_each(&[], [&peer, &hinted], deadline).await;
    released_on(voters, 1, 0x72, deadline).await;
    voters.stop(LEARNER);
    super::designee_view::lose_node(voters, LEARNER);
    std::fs::write(&election, b"").unwrap();
    voters.stop(1);
    let before = hold_row_bytes(voters, 1, LEARNER_HOLD);
    assert!(before[0].is_some(), "D registered the learner");
    assert!(before[1].is_none(), "no bootstrap hold before the joiner");
    voters.start(1, &[]);
    expect_line(voters.node(1), "riffdbd-ready-v1\t", deadline);
    let initial = format!(
        "{};voter:{},learner:{},learner:{}",
        hex(&CLUSTER),
        voters.record(2),
        voters.record(3),
        voters.record(LEARNER)
    );
    (before, initial, first_bootstrap(voters, 2))
}

/// ADR-0410 Amendment 7 decision 8, second proof. The joiner's file omits
/// the designee D's member record and names a live voter as designee. Every
/// member the file records answers `NOT_DESIGNEE` naming D, which it does
/// not record, and the joiner refuses start as `JoinFileStale`. D, never
/// opened to, writes no bootstrap hold and its registration bytes are
/// unchanged. RED: the answers carried no designee node id.
// req: CPC-030
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_join_file_lacking_the_designee_is_refused_on_agreeing_hints() {
    let deadline = Instant::now() + 8 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with_learner(73).await;
    let hint = voters.fixture.root().join("hint");
    let hint_path = hint.to_str().unwrap().to_owned();
    let (before, initial, first) =
        file_lacking_the_designee(&mut voters, &hint_path, deadline).await;
    voters.start_logged(
        LEARNER,
        &[
            ("RIFFDB_TEST_CONTROL_FIRST_BOOTSTRAP", first.as_str()),
            ("RIFFDB_TEST_CONTROL_INITIAL", initial.as_str()),
        ],
    );
    let refused = expect_line(voters.node(LEARNER), "riffdbd-test-failure-v1\t", deadline);
    assert_eq!(refused, STALE);
    voters.stop(1);
    assert_eq!(
        hold_row_bytes(&voters, 1, LEARNER_HOLD),
        before,
        "no bootstrap hold, and the registration unchanged"
    );
    assert!(
        !std::fs::exists(voters.fixture.database(name(LEARNER))).unwrap(),
        "the joiner published no store"
    );
    voters.stop(3);
    voters.stop(2);
}

/// ADR-0410 Amendment 7 decision 8, third proof. With the second proof's
/// file, a test hook makes node 3 name node 9, which the file does not
/// record, while node 2 names D. The hints disagree, so the joiner retries
/// for at least two rounds without refusing start. Released, the hints
/// agree on D and it refuses start as `JoinFileStale`. RED: the joiner
/// refused start in the first round.
// req: CPC-030
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_empty_joiner_retries_a_round_whose_designee_hints_disagree() {
    let deadline = Instant::now() + 8 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with_learner(74).await;
    let hint = voters.fixture.root().join("hint");
    let hint_path = hint.to_str().unwrap().to_owned();
    let (_, initial, first) = file_lacking_the_designee(&mut voters, &hint_path, deadline).await;
    std::fs::write(&hint, b"9").unwrap();
    voters.start_logged(
        LEARNER,
        &[
            ("RIFFDB_TEST_CONTROL_FIRST_BOOTSTRAP", first.as_str()),
            ("RIFFDB_TEST_CONTROL_INITIAL", initial.as_str()),
        ],
    );
    let mut disagreed = 0;
    while disagreed < 2 {
        let (answered, agreed) = retried_round(&voters, deadline);
        if answered == 2 {
            assert_eq!(agreed, 0, "disagreeing hints agree on nothing");
            disagreed += 1;
        }
    }
    std::fs::remove_file(&hint).unwrap();
    let refused = expect_line(voters.node(LEARNER), "riffdbd-test-failure-v1\t", deadline);
    assert_eq!(refused, STALE);
    for id in [3, 2, 1] {
        voters.stop(id);
    }
}
