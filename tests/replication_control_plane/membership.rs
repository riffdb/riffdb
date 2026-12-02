//! The cluster operator surface over real daemons (ADR-0387 decisions 8 and
//! 12, annex 4.4): `GetClusterStatus` and `ChangeCluster` on the
//! administration gRPC surface, refused with typed outcomes that change
//! nothing, and the voter-drop barrier.
// req: CPC-010, CPC-017

use super::failover::Voters;
use super::*;

/// One cluster answer of node `id`: the status, or the refusal. A request
/// refused as unavailable before it started changed nothing and is retried
/// under a fresh request id; any other error fails the test.
async fn change(
    voters: &Voters,
    id: u64,
    change: Option<v1::change_cluster_request::Change>,
) -> Result<v1::ClusterStatus, v1::ClusterRefusal> {
    let deadline = Instant::now() + GROUP_TIMEOUT;
    loop {
        let answered = within(
            deadline,
            || format!("node {id}'s cluster answer to {change:?}"),
            answer(voters, id, change.clone()),
        )
        .await;
        match answered {
            Ok(answer) => return answer,
            Err(error)
                if Instant::now() < deadline
                    && matches!(
                        error.public_error().map(|public| public.kind()),
                        Some(riffdb_errors::PublicErrorKind::StorageUnavailable)
                    ) => {}
            Err(error) => panic!("a cluster answer: {error:?}"),
        }
    }
}

async fn answer(
    voters: &Voters,
    id: u64,
    change: Option<v1::change_cluster_request::Change>,
) -> Result<Result<v1::ClusterStatus, v1::ClusterRefusal>, riffdb_client_rust::ClientError> {
    let mut client = voters.fixture.client(super::failover::name(id)).await;
    let refusal = |refusal: i32| v1::ClusterRefusal::try_from(refusal).expect("a typed refusal");
    match change {
        None => {
            let response = client
                .get_cluster_status(
                    v1::GetClusterStatusRequest {
                        request_id: fresh_request_id(),
                    },
                    &voters.admin,
                )
                .await?;
            Ok(match response.result.expect("a result") {
                v1::get_cluster_status_response::Result::Status(status) => Ok(status),
                v1::get_cluster_status_response::Result::Refused(code) => Err(refusal(code)),
            })
        }
        Some(change) => {
            let response = client
                .change_cluster(
                    v1::ChangeClusterRequest {
                        request_id: fresh_request_id(),
                        change: Some(change),
                    },
                    &voters.admin,
                )
                .await?;
            Ok(match response.result.expect("a result") {
                v1::change_cluster_response::Result::Changed(status) => Ok(status),
                v1::change_cluster_response::Result::Refused(code) => Err(refusal(code)),
            })
        }
    }
}

fn voter_ids(status: &v1::ClusterStatus) -> Vec<u64> {
    status
        .members
        .iter()
        .filter(|member| member.voter)
        .map(|member| member.node_id)
        .collect()
}

/// Removing a voter waits for the new configuration alone to cover what was
/// quorum-acknowledged before the barrier: with one remaining voter down and
/// a write it never acknowledged, the change is refused as not covered and
/// the membership is unchanged; the dead voter is then removed while the
/// rest stay live, and the primary keeps releasing writes. The designated
/// primary and an out-of-range policy are refused, and no change appends.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removing_a_voter_waits_for_the_new_configuration_to_cover_the_barrier_target() {
    use v1::change_cluster_request::Change;
    let deadline = Instant::now() + GROUP_TIMEOUT;
    let mut voters = Voters::prepare(0x41).await;
    voters.form(&[], deadline).await;

    let status = change(&voters, 1, None).await.expect("status");
    assert_eq!(voter_ids(&status), [1, 2, 3]);
    assert_eq!(status.designated_node_id, 1);
    assert_eq!(status.node_id, 1);
    assert!(!status.membership_changing);

    // Typed refusals that append nothing.
    assert_eq!(
        change(&voters, 1, Some(Change::RemoveMember(1))).await,
        Err(v1::ClusterRefusal::RemovesDesignatedPrimary)
    );
    assert_eq!(
        change(
            &voters,
            1,
            Some(Change::SetPolicy(v1::ClusterPolicy {
                mode: v1::ClusterAcknowledgementMode::Quorum as i32,
                acknowledgement_count: 0,
                auto_failover: false,
            })),
        )
        .await,
        Err(v1::ClusterRefusal::InvalidPolicy)
    );
    let unchanged = change(&voters, 1, None).await.expect("status");
    assert_eq!(voter_ids(&unchanged), [1, 2, 3]);
    assert_eq!(unchanged.policy, status.policy, "the policy is unchanged");

    // Node 2 stops; a write is released on node 3's acknowledgement alone,
    // so node 2 never holds it.
    voters.stop(2);
    super::failover::released_on(&voters, 1, 0x50, deadline).await;
    // Removing node 3 leaves {1, 2}, which cannot cover that write.
    assert_eq!(
        change(&voters, 1, Some(Change::RemoveMember(3))).await,
        Err(v1::ClusterRefusal::BarrierNotCovered)
    );
    let status = change(&voters, 1, None).await.expect("status");
    assert_eq!(voter_ids(&status), [1, 2, 3], "membership is unchanged");
    assert!(!status.membership_changing);
    // The barrier ended: releases count the applied configuration again.
    super::failover::released_on(&voters, 1, 0x51, deadline).await;

    // The dead voter is removed while a majority is live.
    let status = change(&voters, 1, Some(Change::RemoveMember(2)))
        .await
        .expect("node 2 removed");
    assert_eq!(voter_ids(&status), [1, 3]);
    assert!(!status.membership_changing);
    assert_eq!(
        change(&voters, 1, Some(Change::RemoveMember(2))).await,
        Err(v1::ClusterRefusal::UnknownMember)
    );
    let status = change(&voters, 1, None).await.expect("status");
    assert_eq!(voter_ids(&status), [1, 3]);
    assert!(status.members.iter().all(|member| member.node_id != 2));
    super::failover::released_on(&voters, 1, 0x52, deadline).await;
}
