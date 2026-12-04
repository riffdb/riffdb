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
    // Both survivors hold the primary's whole head, its source-only frames
    // after the write included, so their frontiers tie.
    super::fences::followers_hold_primary_tail(&voters, deadline).await;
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
    // Nothing was designated: the next request passes the term's
    // `DESIGNATED` check. The leader's service is a follower, which answers
    // only the `promote` arm (Amendment 3 item 6).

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
    // The promoted store restarts as the primary: its start classifies the
    // record that names the operator and the gRPC ingress as a designation's.
    voters.stop(target);
    voters.start(target, &[]);
    expect_line(voters.node(target), "riffdbd-ready-v1\t", deadline);
    let restarted = released_on(&voters, target, 0x92, deadline).await;
    assert!(
        restarted.replayed,
        "the promoted primary serves after a restart"
    );
    voters.stop(leader);
    voters.stop(target);
    assert_promoted_by_operator(&voters, target, &[leader, target]);
}

/// Amendment 3 items 5 and 6: the target's store holds one promotion, whose
/// attempt receipt names the operator's principal (the seeded administrator,
/// its kind and capability) in place of `riffdb-control-plane`, whose record
/// carries the request's own `Grpc` ingress, and whose designation evidence
/// holds every report the ranking used.
fn assert_promoted_by_operator(voters: &Voters, target: u64, reporters: &[u64]) {
    use riffdb_storage_api::ReplicationPromotionEvidenceV1;
    let fixture = &voters.fixture;
    let owner = riffdb_storage_redb::RedbMaintenanceStorage::open_for_promotion_recovery(
        fixture.database(name(target)),
        fixture.root().join(format!("{}-backups", name(target))),
    )
    .unwrap();
    let record = super::support::current_promotion(&owner).expect("the promotion record");
    let principal = record.attempt().principal();
    assert_eq!(principal.principal_id().as_str(), "replication-test-admin");
    assert_eq!(principal.actor_kind(), riffdb_types::ActorKind::Human);
    assert_eq!(principal.capability_id(), capability_id(1));
    assert_eq!(record.ingress(), riffdb_types::ServiceIngressKindV1::Grpc);
    let selection = record.attempt().selection().expect("a selection");
    let ReplicationPromotionEvidenceV1::Designation(evidence) = selection.evidence() else {
        panic!("a designation promotion")
    };
    let mut expected = reporters.to_vec();
    expected.sort_unstable();
    assert_eq!(
        evidence
            .reports()
            .keys()
            .map(|id| id.get())
            .collect::<Vec<_>>(),
        expected,
        "every report the ranking used"
    );
    assert!(
        owner
            .promotion_receipts()
            .unwrap()
            .receipts()
            .iter()
            .all(|receipt| receipt.principal() == principal),
        "no receipt names the control plane"
    );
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
    // A follower authorizes the arm exactly as a primary does (Amendment 3
    // item 6), and answers every other arm, and status, `FollowerMode`.
    let mut follower = voters.fixture.client(name(2)).await;
    let refused = follower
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
        .expect_err("an application principal is refused on a follower");
    assert_eq!(
        refused.public_error().map(|error| error.kind()),
        Some(riffdb_errors::PublicErrorKind::AuthorizationDenied),
        "{refused:?}"
    );
    let refused = follower
        .change_cluster(
            v1::ChangeClusterRequest {
                request_id: fresh_request_id(),
                change: Some(v1::change_cluster_request::Change::RemoveMember(3)),
            },
            &voters.admin,
        )
        .await
        .expect_err("another arm is refused on a follower");
    assert_eq!(
        refused.public_error().map(|error| error.kind()),
        Some(riffdb_errors::PublicErrorKind::FollowerMode),
        "{refused:?}"
    );
    let status = super::membership::change(&voters, 1, None)
        .await
        .expect("status");
    assert_eq!(status.designated_node_id, 1, "nothing was designated");
    voters.stop(2);
    voters.stop(3);
    voters.stop(1);
}

/// Amendment 3 item 3 over real daemons: node 3 is stopped while the primary
/// releases a write node 2 applies, so once the primary is lost node 3's
/// frontier ranks below node 2's. The leader refuses to designate node 3
/// `TARGET_NOT_FRONTIER`, even with `--accept-loss`, and designates
/// nothing: the frontier is then designated and serves the write.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cluster_promote_refuses_a_target_behind_the_frontier() {
    let deadline = Instant::now() + 6 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with(0x94, false).await;
    voters.form(&[], deadline).await;
    voters.stop(3);
    let written = released_on(&voters, 1, 0x94, deadline)
        .await
        .commit_sequence
        .unwrap();
    while super::fences::applied_on(&voters, 2)
        .await
        .is_none_or(|applied| applied < written)
    {
        assert!(Instant::now() < deadline, "node 2 never applied the write");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    voters.stop(1);
    voters.start(3, &[]);
    let leader = await_operator(&voters, deadline);
    assert_eq!(leader, 2, "the frontier leads");
    assert_eq!(
        promote(&voters, leader, 3, true).await,
        Err(v1::ClusterRefusal::TargetNotFrontier)
    );
    let designated = promote(&voters, leader, leader, true)
        .await
        .expect("nothing was designated, so the frontier is");
    assert_eq!(designated.designated_node_id, leader);
    let kept = released_on(&voters, leader, 0x94, deadline).await;
    assert!(kept.replayed, "the frontier holds the released write");
    voters.stop(3);
    voters.stop(2);
}
