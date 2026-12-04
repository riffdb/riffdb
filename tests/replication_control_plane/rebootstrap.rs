//! ADR-0410 Amendment 8 decision 10 over real daemons, stored per ADR-0387
//! Amendment 4 item 2: a member answered `HISTORY_DIVERGED` rejoins through
//! two audited records, `riffdb follower rebootstrap`'s accepted-loss
//! permission on the designated primary and the receipt its next open past
//! the fork point consumes it by, then rebuilds whole from the designee.
// req: CPC-011, CPC-019

use super::deposed::{
    administration_records, attached_in_incarnation_of, no_suffix_intent, observe_until,
    primary_history,
};
use super::failover::{Voters, name, released_on};
use super::*;
use riffdb_storage_api::ReplicationAdministrationActionV1 as Action;

/// `follower rebootstrap <node>` on node `id` under `request_id`.
pub(super) async fn rebootstrap(
    voters: &Voters,
    id: u64,
    node: u64,
    request_id: Vec<u8>,
) -> Result<v1::ClusterStatus, v1::ClusterRefusal> {
    let mut client = voters.fixture.client(name(id)).await;
    let response = client
        .change_cluster(
            v1::ChangeClusterRequest {
                request_id,
                change: Some(v1::change_cluster_request::Change::RebootstrapMember(node)),
            },
            &voters.admin,
        )
        .await
        .unwrap_or_else(|error| panic!("node {id}'s answer to rebootstrap: {error:?}"));
    match response.result.expect("a result") {
        v1::change_cluster_response::Result::Changed(status) => Ok(status),
        v1::change_cluster_response::Result::Refused(code) => {
            Err(v1::ClusterRefusal::try_from(code).expect("a typed refusal"))
        }
    }
}

/// `follower rebootstrap <node>` on node `id` under `request_id`, asked
/// again while the node is down, restarting, or not yet leading at its
/// designation.
async fn rebootstrap_when_served(
    voters: &Voters,
    id: u64,
    node: u64,
    request_id: &[u8],
    deadline: Instant,
) -> Result<v1::ClusterStatus, v1::ClusterRefusal> {
    loop {
        assert!(
            Instant::now() < deadline,
            "node {id} never served rebootstrap"
        );
        let Some(mut client) = voters.fixture.try_client(name(id)).await else {
            tokio::task::yield_now().await;
            continue;
        };
        let answer = client
            .change_cluster(
                v1::ChangeClusterRequest {
                    request_id: request_id.to_vec(),
                    change: Some(v1::change_cluster_request::Change::RebootstrapMember(node)),
                },
                &voters.admin,
            )
            .await;
        match answer {
            Ok(response) => match response.result.expect("a result") {
                v1::change_cluster_response::Result::Changed(status) => return Ok(status),
                v1::change_cluster_response::Result::Refused(code) => {
                    let refusal = v1::ClusterRefusal::try_from(code).expect("a typed refusal");
                    if refusal != v1::ClusterRefusal::NotLeader {
                        return Err(refusal);
                    }
                }
            },
            Err(error) => assert!(
                error.public_error().is_none_or(|public| matches!(
                    public.kind(),
                    riffdb_errors::PublicErrorKind::OutcomeUnknown
                        | riffdb_errors::PublicErrorKind::StorageUnavailable
                        | riffdb_errors::PublicErrorKind::FollowerMode
                        | riffdb_errors::PublicErrorKind::Overloaded
                )),
                "node {id}'s answer to rebootstrap: {error:?}"
            ),
        }
        // Each request is one bounded round trip; an unserved one is asked
        // again.
        tokio::task::yield_now().await;
    }
}

/// Waits until node `id` exits at the rebootstrap crash edge `edge`, and
/// reaps it: its exit is the edge's, never a kill's.
fn exited_at(voters: &mut Voters, id: u64, edge: &str, deadline: Instant) {
    let mut reached = false;
    loop {
        match super::failover::seen(voters.node(id), Duration::from_millis(200)) {
            super::failover::Seen::Exited => {
                assert!(reached, "node {id} exited before edge {edge}");
                let exit = voters.nodes[usize::try_from(id - 1).unwrap()]
                    .take()
                    .unwrap()
                    .wait_for_exit(GROUP_TIMEOUT)
                    .unwrap();
                assert_eq!(exit.status.code(), Some(91), "node {id} exited at {edge}");
                return;
            }
            super::failover::Seen::Line(line) => {
                reached |= line == format!("{OBSERVED}\trebootstrap-edge\t{edge}");
            }
            super::failover::Seen::Quiet => {
                assert!(Instant::now() < deadline, "edge {edge} never reached");
            }
        }
    }
}

/// Waits until node 1 applied `written`: under local acknowledgement a
/// release does not wait for it. A node that does not serve its statistics
/// yet, as just after its rebuild, is asked again.
async fn applied_by_node_1(voters: &Voters, written: u64, deadline: Instant) {
    loop {
        assert!(Instant::now() < deadline, "node 1 never applied {written}");
        if let Some(mut client) = voters.fixture.try_client(name(1)).await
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
            && through >= written
        {
            return;
        }
        tokio::task::yield_now().await;
    }
}

/// The accepted-loss permissions in the admission row of node `id`'s
/// closed primary store, by node id.
fn outstanding_permissions(voters: &Voters, id: u64) -> Vec<u64> {
    use riffdb_storage_api::ReplicationPrimaryAdmissionReadPort as _;
    let ports = super::support::open_primary(&voters.fixture.database(name(id)));
    ports
        .read_replication_primary_admission()
        .unwrap()
        .accepted_loss_permissions()
        .iter()
        .map(|permission| permission.node_id().get())
        .collect()
}

/// Forms a three-voter cluster under local acknowledgement whose primary,
/// node 1, acknowledges a write past T that neither follower applies: both
/// hold the frame it streams them before their durable append
/// (`RIFFDB_TEST_STREAM_HOLD`). All three are killed; the survivors restart
/// without the hold and an operator's `cluster promote --accept-loss`
/// designates one. Node 1 is restarted until its open past the fork point
/// is answered `HISTORY_DIVERGED`. Returns the designee, the write both
/// survivors applied and the write only node 1 holds.
async fn diverged(
    voters: &mut Voters,
    survivors: &[(&str, &str)],
    deadline: Instant,
) -> (u64, u64, u64) {
    let stream = voters.fixture.root().join("stream.hold");
    let stream_path = stream.to_str().unwrap().to_owned();
    let held = [("RIFFDB_TEST_STREAM_HOLD", stream_path.as_str())];
    voters.form_each(&[], [&held, &held], deadline).await;
    let acknowledged = released_on(voters, 1, 0x72, deadline).await;
    let written = acknowledged.commit_sequence.unwrap();
    super::deposed::applied_by_both(voters, written, deadline).await;
    super::fences::followers_hold_primary_tail(voters, deadline).await;
    std::fs::write(&stream, b"").unwrap();
    // Local acknowledgement releases it on node 1's own durability.
    let lost = released_on(voters, 1, 0x73, deadline).await;
    assert!(!lost.replayed);
    let lost = lost.commit_sequence.unwrap();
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
    voters.start(2, survivors);
    voters.start(3, survivors);
    let designee = super::promote::await_operator(voters, deadline);
    let designated = super::promote::promote(voters, designee, designee, true)
        .await
        .expect("the operator promotes the leader");
    assert_eq!(designated.designated_node_id, designee);
    // The other survivor crosses into the designee's history and restarts
    // its follower before anything else happens to the designee.
    let other = voters.node(5 - designee);
    expect_line(other, &format!("{OBSERVED}\tfork-crossed"), deadline);
    expect_line(
        other,
        &format!("{OBSERVED}\tfollower-restarted\tOk(())"),
        deadline,
    );
    // As Amendment 9's past-T proof restarts its deposed primary.
    voters.start(1, &[]);
    observe_until(
        voters,
        "deposed-answer\tdiverged",
        &["deposed-answer\ttruncate", "suffix-intent", "rebuil"],
        deadline,
    );
    (designee, written, lost)
}

/// Decision 10.8's first proof. A local-acknowledgement suffix is refused
/// `HISTORY_DIVERGED`. `follower rebootstrap` commits one permission, with
/// its provenance and audit; a replay under the same request id commits
/// nothing more, and a second request is refused `IN_PROGRESS`. The node's
/// next open commits one receipt with `accepted_loss = true` and removes the
/// permission from `Active`; the node rebuilds whole, re-attaches in the
/// designee's incarnation and holds every released commit. RED: the arm
/// does not exist.
// req: CPC-011, CPC-019
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_diverged_member_rejoins_by_rebootstrap_with_an_accepted_loss_receipt() {
    let deadline = Instant::now() + 10 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with(0x84, false).await;
    let (designee, written, lost) = diverged(&mut voters, &[], deadline).await;
    let request = fresh_request_id();
    let status = rebootstrap(&voters, designee, 1, request.clone())
        .await
        .expect("the designated primary permits the accepted loss");
    assert_eq!(status.designated_node_id, designee);
    assert_eq!(
        rebootstrap(&voters, designee, 1, request).await,
        Ok(status.clone()),
        "a replay under the same request id answers as done"
    );
    assert_eq!(
        rebootstrap(&voters, designee, 1, fresh_request_id()).await,
        Err(v1::ClusterRefusal::InProgress),
        "a node has at most one outstanding permission"
    );
    // The designated primary itself and a node that is no member.
    assert_eq!(
        rebootstrap(&voters, designee, designee, fresh_request_id()).await,
        Err(v1::ClusterRefusal::RemovesDesignatedPrimary)
    );
    assert_eq!(
        rebootstrap(&voters, designee, 99, fresh_request_id()).await,
        Err(v1::ClusterRefusal::UnknownMember)
    );
    // Node 1's next open consumes the permission and is told to truncate.
    // Its suffix carries a mutation, so it rebuilds whole (decision 10.4,
    // Amendment 10 decision 4), never in place.
    let seen = observe_until(
        &voters,
        "rebuilt",
        &[
            "deposed-answer\tanchor",
            "deposed-answer\tbehind",
            "rebuild-refused",
            "suffix-intent\tInPlace",
        ],
        deadline,
    );
    assert!(
        seen.contains(&format!("{OBSERVED}\tdeposed-answer\ttruncate")),
        "node 1 was told to truncate: {seen:?}"
    );
    let discarded = released_on(&voters, designee, 0x73, deadline).await;
    assert!(
        !discarded.replayed,
        "the write acknowledged only by node 1 at {lost} is lost"
    );
    let fresh = released_on(&voters, designee, 0x74, deadline).await;
    assert!(!fresh.replayed);
    applied_by_node_1(&voters, fresh.commit_sequence.unwrap(), deadline).await;
    let other = 5 - designee;
    voters.stop(1);
    voters.stop(other);
    voters.stop(designee);
    assert!(no_suffix_intent(&voters, 1), "the intent is removed");
    attached_in_incarnation_of(&voters, 1, designee, fresh.commit_sequence.unwrap());
    assert!(
        primary_history(&voters, designee)
            .tail()
            .frontier()
            .application()
            .is_some_and(|head| head.get() > written)
    );
    let permissions = administration_records(&voters, designee, Action::PermitAcceptedLoss);
    assert_eq!(permissions.len(), 1, "exactly one permission");
    let permission = &permissions[0];
    let granted = permission.accepted_loss_permission().expect("a permission");
    assert_eq!(granted.node_id().get(), 1);
    assert_eq!(
        granted
            .predecessor_incarnation()
            .map(std::num::NonZeroU64::get),
        Some(voters.lineage.history_incarnation())
    );
    assert_eq!(
        granted.primary_epoch(),
        permission.target().leadership_epoch()
    );
    let riffdb_storage_api::ReplicationAdministrationOriginV1::Explicit { principal, .. } =
        permission.origin()
    else {
        panic!("an operator's origin");
    };
    assert_ne!(principal.principal_id().as_str(), "riffdb-control-plane");
    let receipts = administration_records(&voters, designee, Action::DiscardSuffix);
    assert_eq!(receipts.len(), 1, "exactly one receipt");
    let discard = receipts[0].suffix_discard().expect("a discard");
    assert_eq!(discard.node_id().get(), 1);
    assert!(discard.accepted_loss(), "the receipt records the loss");
    assert!(
        outstanding_permissions(&voters, designee).is_empty(),
        "the receipt consumed the permission"
    );
}

/// Decision 10.8's second proof and decision 10.5. The designated primary
/// is killed after the permission commits and before its answer: a retry
/// under the same request id answers it as done, across the primary's
/// `Continue` epoch step, and a new request is refused `IN_PROGRESS`. It is
/// killed again after the node's accepted-loss receipt commits and before
/// the answer: the permission is gone with the receipt. Restarted, it finds
/// the receipt, the node rebuilds whole and re-attaches, and exactly one
/// permission and one receipt exist. RED: the arm does not exist.
// req: CPC-011, CPC-019
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rebootstrap_permission_survives_a_primary_kill_and_is_consumed_once() {
    let deadline = Instant::now() + 12 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with(0x86, false).await;
    let edge = [("RIFFDB_REBOOTSTRAP_CRASH_EDGE", "permission")];
    let (designee, _, _) = diverged(&mut voters, &edge, deadline).await;
    let other = 5 - designee;
    // Node 1 waits, so only the operator's retries touch the permission. A
    // deposed node's probe loop is killed, as a deposed start is.
    voters.kill(1);
    let request = fresh_request_id();
    let mut client = voters.fixture.client(name(designee)).await;
    let killed = client
        .change_cluster(
            v1::ChangeClusterRequest {
                request_id: request.clone(),
                change: Some(v1::change_cluster_request::Change::RebootstrapMember(1)),
            },
            &voters.admin,
        )
        .await;
    assert!(killed.is_err(), "no answer after the kill: {killed:?}");
    exited_at(&mut voters, designee, "permission", deadline);
    assert_eq!(outstanding_permissions(&voters, designee), vec![1]);

    let edge = [("RIFFDB_REBOOTSTRAP_CRASH_EDGE", "receipt")];
    voters.start(designee, &edge);
    let replayed = rebootstrap_when_served(&voters, designee, 1, &request, deadline)
        .await
        .expect("the retry answers the committed permission");
    assert_eq!(replayed.designated_node_id, designee);
    assert_eq!(
        rebootstrap_when_served(&voters, designee, 1, &fresh_request_id(), deadline).await,
        Err(v1::ClusterRefusal::InProgress),
        "the permission survived the kill"
    );
    voters.start(1, &[]);
    exited_at(&mut voters, designee, "receipt", deadline);
    assert!(
        outstanding_permissions(&voters, designee).is_empty(),
        "the receipt consumed the permission"
    );

    voters.start(designee, &[]);
    let seen = observe_until(
        &voters,
        "rebuilt",
        &[
            "deposed-answer\tanchor",
            "deposed-answer\tbehind",
            "rebuild-refused",
            "suffix-intent\tInPlace",
        ],
        deadline,
    );
    assert!(
        seen.contains(&format!("{OBSERVED}\tdeposed-answer\ttruncate")),
        "node 1 was told to truncate: {seen:?}"
    );
    let fresh = released_on(&voters, designee, 0x74, deadline).await;
    assert!(!fresh.replayed);
    applied_by_node_1(&voters, fresh.commit_sequence.unwrap(), deadline).await;
    voters.stop(1);
    voters.stop(other);
    voters.stop(designee);
    assert!(no_suffix_intent(&voters, 1), "the intent is removed");
    attached_in_incarnation_of(&voters, 1, designee, fresh.commit_sequence.unwrap());
    assert_eq!(
        administration_records(&voters, designee, Action::PermitAcceptedLoss).len(),
        1,
        "exactly one permission"
    );
    let receipts = administration_records(&voters, designee, Action::DiscardSuffix);
    assert_eq!(receipts.len(), 1, "exactly one receipt");
    assert!(receipts[0].suffix_discard().unwrap().accepted_loss());
    assert!(outstanding_permissions(&voters, designee).is_empty());
}

/// Decision 10.8's third proof. An application principal is refused
/// `follower rebootstrap` authorization with nothing written, and a member
/// that is not the designated primary refuses it: a follower answers
/// `FollowerMode`, as for every arm but `cluster promote` (ADR-0387
/// Amendment 3 item 6). RED: the arm does not exist.
// req: CPC-011, CPC-013
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn follower_rebootstrap_is_refused_for_application_roles_and_served_only_by_the_leader() {
    let deadline = Instant::now() + 4 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with(0x85, false).await;
    voters.form(&[], deadline).await;
    // A follower answers `FollowerMode` before authorization; the primary
    // refuses the application principal.
    for id in [1] {
        let mut client = voters.fixture.client(name(id)).await;
        let refused = client
            .change_cluster(
                v1::ChangeClusterRequest {
                    request_id: fresh_request_id(),
                    change: Some(v1::change_cluster_request::Change::RebootstrapMember(3)),
                },
                &voters.application,
            )
            .await
            .expect_err("an application principal is refused");
        assert_eq!(
            refused.public_error().map(|error| error.kind()),
            Some(riffdb_errors::PublicErrorKind::AuthorizationDenied),
            "node {id}: {refused:?}"
        );
    }
    // A follower whose generation is still starting answers
    // `StorageUnavailable` and is asked again.
    let mut follower = voters.fixture.client(name(2)).await;
    let refused = loop {
        let refused = follower
            .change_cluster(
                v1::ChangeClusterRequest {
                    request_id: fresh_request_id(),
                    change: Some(v1::change_cluster_request::Change::RebootstrapMember(3)),
                },
                &voters.admin,
            )
            .await
            .expect_err("a follower does not serve it");
        if refused.public_error().map(|error| error.kind())
            != Some(riffdb_errors::PublicErrorKind::StorageUnavailable)
        {
            break refused;
        }
        assert!(Instant::now() < deadline, "node 2 never served");
        tokio::task::yield_now().await;
    };
    assert_eq!(
        refused.public_error().map(|error| error.kind()),
        Some(riffdb_errors::PublicErrorKind::FollowerMode),
        "{refused:?}"
    );
    voters.stop(2);
    voters.stop(3);
    voters.stop(1);
    assert!(
        administration_records(&voters, 1, Action::PermitAcceptedLoss).is_empty(),
        "nothing was written"
    );
    assert!(outstanding_permissions(&voters, 1).is_empty());
}

/// `follower rebootstrap <node>` on node `id` under `request_id`, as the
/// client sees it, refusals of every kind included.
async fn rebootstrap_answer(
    voters: &Voters,
    id: u64,
    node: u64,
    request_id: Vec<u8>,
) -> Result<v1::ChangeClusterResponse, riffdb_client_rust::ClientError> {
    voters
        .fixture
        .client(name(id))
        .await
        .change_cluster(
            v1::ChangeClusterRequest {
                request_id,
                change: Some(v1::change_cluster_request::Change::RebootstrapMember(node)),
            },
            &voters.admin,
        )
        .await
}

/// WP-984 review I5 (ADR-0387 Amendment 6 item 3): a `follower rebootstrap`
/// replayed under a request id whose permission names another node is
/// refused `IDEMPOTENCY_KEY_REUSE`, never answered as done, and grants
/// nothing. RED: the replay answered the other node's permission as done.
// req: CPC-011, CPC-013
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reused_rebootstrap_request_id_for_another_member_is_refused() {
    let deadline = Instant::now() + 4 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with(0x86, false).await;
    voters.form(&[], deadline).await;
    let request = fresh_request_id();
    rebootstrap(&voters, 1, 3, request.clone())
        .await
        .expect("the designated primary permits node 3");
    let reused = rebootstrap_answer(&voters, 1, 2, request)
        .await
        .expect_err("a reused request id for another node is refused");
    assert_eq!(
        reused.public_error().map(|error| error.kind()),
        Some(riffdb_errors::PublicErrorKind::IdempotencyKeyReuse),
        "{reused:?}"
    );
    voters.stop(2);
    voters.stop(3);
    voters.stop(1);
    assert_eq!(
        outstanding_permissions(&voters, 1),
        vec![3],
        "only node 3's permission exists"
    );
    assert_eq!(
        administration_records(&voters, 1, Action::PermitAcceptedLoss).len(),
        1,
        "the reused request wrote nothing"
    );
}

/// WP-984 review N6 (ADR-0410 Amendment 13): a switchover lapses the former
/// primary's outstanding permission, since the target cannot know it, and a
/// replay of the permission's request id on the target commits it again
/// there rather than answering as done for a permission it does not hold.
/// RED: the replay answered done and the target held no permission.
// req: CPC-029
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_permission_lapses_at_a_switchover_and_its_replay_re_permits_on_the_target() {
    let deadline = Instant::now() + 8 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with(0x87, true).await;
    voters.form(&[], deadline).await;
    let written = released_on(&voters, 1, 0x87, deadline)
        .await
        .commit_sequence
        .unwrap();
    super::deposed::applied_by_both(&voters, written, deadline).await;
    let request = fresh_request_id();
    rebootstrap(&voters, 1, 3, request.clone())
        .await
        .expect("the designated primary permits node 3");
    let handed = loop {
        let answer = super::switchover::switchover(&voters, 1, 2, fresh_request_id()).await;
        if !matches!(answer, Ok(Err(v1::ClusterRefusal::TargetBehind)))
            || Instant::now() >= deadline
        {
            break answer;
        }
    };
    assert_eq!(
        handed
            .expect("the primary answers")
            .expect("the switchover is served")
            .designated_node_id,
        2
    );
    let replayed = rebootstrap_when_served(&voters, 2, 3, &request, deadline)
        .await
        .expect("the target re-permits under the same request id");
    assert_eq!(replayed.designated_node_id, 2);
    voters.stop(3);
    voters.stop(1);
    voters.stop(2);
    assert_eq!(
        outstanding_permissions(&voters, 2),
        vec![3],
        "the target holds the permission the replay reports"
    );
}

/// WP-984 review I-1 (ADR-0410 Amendment 12 item 1, ADR-0387 Amendment 7):
/// a permission lapses only when another node is designated. Node 1 holds a
/// permission for node 3 and records its hand-off to node 2, then dies at
/// the crash edge after the record, before any transfer. Node 3 was stopped
/// before the switchover, so it is behind `S_handoff` and node 2 alone can
/// designate nothing; node 2 is stopped too. Restarted with node 3, node 1
/// alone holds the highest frontier and is designated again by a `Continue`.
/// Its permission survives: a new request is refused `IN_PROGRESS`, the
/// original request replays as done, and the row still holds the entry.
/// RED: the `handed_off` row held no entry, so the `Continue` wrote `Active`
/// with none and a new request committed a second permission.
// req: CPC-029
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_permission_survives_its_primary_designated_again_after_its_own_hand_off() {
    let deadline = Instant::now() + 10 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with(0x88, true).await;
    let crash = [("RIFFDB_SWITCHOVER_CRASH_EDGE", "after-record")];
    voters.form_each(&crash, [&[], &[]], deadline).await;
    let written = released_on(&voters, 1, 0x88, deadline)
        .await
        .commit_sequence
        .unwrap();
    super::deposed::applied_by_both(&voters, written, deadline).await;
    let request = fresh_request_id();
    rebootstrap(&voters, 1, 3, request.clone())
        .await
        .expect("the designated primary permits node 3");
    voters.stop(3);
    let mut backoff = PollBackoff::new();
    let answer = loop {
        let answer = super::switchover::switchover(&voters, 1, 2, fresh_request_id()).await;
        if !matches!(answer, Ok(Err(v1::ClusterRefusal::TargetBehind))) {
            break answer;
        }
        assert!(Instant::now() < deadline, "node 2 never caught up");
        backoff.pause_async().await;
    };
    assert!(
        !matches!(answer, Ok(Ok(_))),
        "node 1 dies before it answers, not {answer:?}"
    );
    expect_line(
        voters.node(1),
        &format!("{OBSERVED}\tswitchover-edge\tafter-record"),
        deadline,
    );
    let exit = voters.nodes[0]
        .take()
        .expect("node 1 running")
        .wait_for_exit(GROUP_TIMEOUT)
        .unwrap();
    assert_eq!(
        exit.status.code(),
        Some(91),
        "node 1 exited after the record"
    );
    voters.stop(2);
    {
        use riffdb_storage_api::ReplicationPrimaryAdmissionReadPort as _;
        let admission = super::support::open_primary(&voters.fixture.database(name(1)))
            .read_replication_primary_admission()
            .unwrap();
        assert!(
            admission.handoff().is_some(),
            "node 1 recorded its hand-off"
        );
    }
    voters.start(1, &[]);
    voters.start(3, &[]);
    let refused = rebootstrap_when_served(&voters, 1, 3, &fresh_request_id(), deadline).await;
    assert_eq!(
        refused,
        Err(v1::ClusterRefusal::InProgress),
        "the permission survived its primary's designation after its own hand-off"
    );
    let replayed = rebootstrap_when_served(&voters, 1, 3, &request, deadline)
        .await
        .expect("the original request replays as done");
    assert_eq!(replayed.designated_node_id, 1);
    voters.stop(3);
    voters.stop(1);
    assert_eq!(
        outstanding_permissions(&voters, 1),
        vec![3],
        "the row still holds the permission"
    );
    assert_eq!(
        administration_records(&voters, 1, Action::PermitAcceptedLoss).len(),
        1,
        "exactly one permission record"
    );
}
