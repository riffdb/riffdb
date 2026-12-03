//! ADR-0387 decision 12 and Amendment 3 over real daemons: `cluster promote
//! --target [--accept-loss]` designates the voter whose frontier ranks
//! highest among a live majority's reports, served only by the leader, and
//! records accepted loss only when an epoch designated under local
//! acknowledgement can be discarded.
// req: CPC-013, REP-005

use super::failover::{Seen, Voters, name, released_on, seen};
use super::*;

/// Waits until one of the running survivors 2 and 3 leaves its term's
/// designation to an operator; that node leads and its frontier ranks
/// highest (Amendment 3 item 4).
pub(super) fn await_operator(voters: &Voters, deadline: Instant) -> u64 {
    loop {
        assert!(
            Instant::now() < deadline,
            "no survivor left a designation to an operator"
        );
        for id in [2, 3] {
            let Some(process) = voters.nodes[usize::try_from(id - 1).unwrap()].as_ref() else {
                continue;
            };
            match seen(process, Duration::from_millis(100)) {
                Seen::Line(line) => {
                    assert!(
                        !line.starts_with("riffdbd-test-failure-v1")
                            && !line.ends_with("\tfailed")
                            && !line.ends_with("\tDesignated"),
                        "node {id}: {line}"
                    );
                    if line.starts_with(&format!("{OBSERVED}\tdesignation\t"))
                        && line.ends_with("\tOperator")
                    {
                        return id;
                    }
                }
                Seen::Exited => panic!("node {id} exited"),
                Seen::Quiet => {}
            }
        }
    }
}

/// `cluster promote` on node `id`.
pub(super) async fn promote(
    voters: &Voters,
    id: u64,
    target: u64,
    accept_loss: bool,
) -> Result<v1::ClusterStatus, v1::ClusterRefusal> {
    super::membership::change(
        voters,
        id,
        Some(v1::change_cluster_request::Change::Promote(
            v1::ClusterPromotion {
                target,
                accept_loss,
            },
        )),
    )
    .await
}

/// A three-voter cluster under local acknowledgement loses its primary.
/// The survivors leave the designation to an operator. Each refusal of
/// Amendment 3 items 2 and 3 designates nothing: a node that does not lead
/// answers `NOT_LEADER`, a non-voter target `NOT_VOTER`, and the leader,
/// without `--accept-loss`, `LOSS_NOT_ACCEPTED`, since the dead primary's
/// local epoch can be discarded and it reported no frontier. Promoting the
/// other survivor, which ties the leader's frontier, hands leadership to it
/// and answers `NOT_LEADER`; on the target the command with `--accept-loss`
/// designates it, it admits a write, and a later promotion in its term of
/// another node is refused `DESIGNATED`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cluster_promote_designates_the_frontier_and_records_accepted_loss() {
    let deadline = Instant::now() + 6 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with(0x91, false).await;
    voters.form(&[], deadline).await;
    let acknowledged = released_on(&voters, 1, 0x91, deadline).await;
    let written = acknowledged.commit_sequence.unwrap();
    super::deposed::applied_by_both(&voters, written, deadline).await;
    voters.stop(1);

    let leader = await_operator(&voters, deadline);
    let other = 5 - leader;
    assert_eq!(
        promote(&voters, other, other, true).await,
        Err(v1::ClusterRefusal::NotLeader),
        "only the leader serves a promotion"
    );
    assert_eq!(
        promote(&voters, leader, 99, true).await,
        Err(v1::ClusterRefusal::NotVoter)
    );
    assert_eq!(
        promote(&voters, leader, leader, false).await,
        Err(v1::ClusterRefusal::LossNotAccepted),
        "a local epoch can be discarded and its primary reported nothing"
    );
    let status = super::membership::change(&voters, leader, None)
        .await
        .expect("status");
    assert_eq!(status.designated_node_id, 1, "nothing was designated");

    // The other survivor ties the leader's frontier: leadership moves to it.
    assert_eq!(
        promote(&voters, leader, other, true).await,
        Err(v1::ClusterRefusal::NotLeader)
    );
    let target = await_operator(&voters, deadline);
    assert_eq!(
        target, other,
        "the target leads and leaves it to an operator"
    );
    assert_eq!(
        promote(&voters, target, target, false).await,
        Err(v1::ClusterRefusal::LossNotAccepted)
    );
    let designated = promote(&voters, target, target, true)
        .await
        .expect("the target is designated");
    assert_eq!(designated.designated_node_id, target);
    let released = released_on(&voters, target, 0x92, deadline).await;
    assert!(released.commit_sequence.unwrap() > written);
    // A repeat names the designated target and changes nothing; another
    // node is refused.
    assert_eq!(
        promote(&voters, target, target, true)
            .await
            .expect("done")
            .designated_node_id,
        target
    );
    assert_eq!(
        promote(&voters, target, leader, true).await,
        Err(v1::ClusterRefusal::Designated)
    );
    let surviving = released_on(&voters, target, 0x91, deadline).await;
    assert!(surviving.replayed, "the write released before is kept");
    voters.stop(leader);
    voters.stop(target);
}

/// An application principal is refused `cluster promote` with nothing
/// designated, and a member that does not lead refuses it `NOT_LEADER`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cluster_promote_is_refused_for_application_roles_and_served_only_by_the_leader() {
    let deadline = Instant::now() + 4 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with(0x93, false).await;
    voters.form(&[], deadline).await;
    let mut client = voters.fixture.client(name(1)).await;
    let refused = client
        .change_cluster(
            v1::ChangeClusterRequest {
                request_id: fresh_request_id(),
                change: Some(v1::change_cluster_request::Change::Promote(
                    v1::ClusterPromotion {
                        target: 2,
                        accept_loss: true,
                    },
                )),
            },
            &voters.application,
        )
        .await
        .expect_err("an application principal is refused");
    assert_eq!(
        refused.public_error().map(|error| error.kind()),
        Some(riffdb_errors::PublicErrorKind::AuthorizationDenied),
        "{refused:?}"
    );
    assert_eq!(
        promote(&voters, 2, 2, true).await,
        Err(v1::ClusterRefusal::NotLeader)
    );
    let status = super::membership::change(&voters, 1, None)
        .await
        .expect("status");
    assert_eq!(status.designated_node_id, 1, "nothing was designated");
    voters.stop(2);
    voters.stop(3);
    voters.stop(1);
}
