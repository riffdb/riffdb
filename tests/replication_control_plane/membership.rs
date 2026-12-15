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
pub(super) async fn change(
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
            Err(error) => panic!("node {id}'s cluster answer to {change:?}: {error:?}"),
        }
    }
}

pub(super) async fn answer(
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

/// The exit gate of WP-984 (ADR-0387 decisions 8 and 10, CPC-007, CPC-010,
/// CPC-011): three voters and a learner under quorum acknowledgement with
/// automatic failover lose their primary; the survivors designate a new
/// primary, which replaces the dead voter with the caught-up learner by
/// command while a majority is live. That primary then dies too, and the
/// two remaining voters of the new configuration still designate a primary
/// that admits and releases writes. The surviving voter re-attaches to it
/// without operator action and holds every released write, and the
/// restarted second primary either re-attaches or is refused, keeping its
/// data, never serving a write.
// req: CPC-007, CPC-010, CPC-011
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replaced_dead_voter_lets_the_cluster_survive_a_second_primary_loss() {
    use super::failover::{
        LEARNER, await_designee, await_designee_among, await_member_holds, released_on,
    };
    use v1::change_cluster_request::Change;
    let deadline = Instant::now() + 10 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare_with_learner(0x42).await;
    voters.learner_environment = vec![("RIFFDB_TEST_OBSERVE_APPLIED".into(), "1".into())];
    voters.form(&[], deadline).await;
    assert!(!released_on(&voters, 1, 0x60, deadline).await.replayed);

    // The first primary dies; a survivor is designated and releases.
    voters.kill(1);
    let (first, _) = await_designee(&voters, None, deadline);
    // The new primary's first write may answer OUTCOME_UNKNOWN while its
    // lease is credited; the probe's retry then replays that same write,
    // which is released either way.
    released_on(&voters, first, 0x61, deadline).await;

    // The dead voter is replaced by the learner, once it has caught up.
    let replaced = loop {
        match change(
            &voters,
            first,
            Some(Change::ReplaceVoter(v1::ClusterVoterReplacement {
                voter_node_id: 1,
                learner_node_id: LEARNER,
            })),
        )
        .await
        {
            Ok(status) => break status,
            Err(v1::ClusterRefusal::LearnerBehind | v1::ClusterRefusal::InProgress) => {
                assert!(Instant::now() < deadline, "the learner never caught up");
            }
            Err(refusal) => panic!("replacing the dead voter: {refusal:?}"),
        }
    };
    let mut expected = vec![2, 3, LEARNER];
    expected.sort_unstable();
    assert_eq!(voter_ids(&replaced), expected);
    assert!(replaced.members.iter().all(|member| member.node_id != 1));
    assert!(!replaced.membership_changing);
    assert_eq!(replaced.designated_node_id, first);
    // A replaced voter is not replaced again.
    assert_eq!(
        change(
            &voters,
            first,
            Some(Change::ReplaceVoter(v1::ClusterVoterReplacement {
                voter_node_id: 1,
                learner_node_id: LEARNER,
            })),
        )
        .await,
        Err(v1::ClusterRefusal::UnknownMember)
    );
    let before_loss = released_on(&voters, first, 0x62, deadline).await;
    assert!(!before_loss.replayed);

    // The second primary dies: the two remaining voters designate one of
    // them, which admits and releases writes.
    voters.kill(first);
    let remaining = [5 - first, LEARNER];
    let second = await_designee_among(&voters, &remaining, deadline);
    let retried = released_on(&voters, second, 0x62, deadline).await;
    assert!(retried.replayed, "the quorum-acknowledged write survived");
    assert_eq!(retried.commit_sequence, before_loss.commit_sequence);
    let fresh = released_on(&voters, second, 0x63, deadline).await;
    assert!(!fresh.replayed);
    let status = change(&voters, second, None).await.expect("status");
    assert_eq!(status.designated_node_id, second);
    assert_eq!(voter_ids(&status), expected);

    // The surviving voter re-attached without operator action.
    let survivor = remaining.into_iter().find(|id| *id != second).unwrap();
    if survivor == LEARNER {
        await_member_holds(
            &voters,
            LEARNER,
            fresh.commit_sequence.expect("a released commit"),
            deadline,
        );
    }

    // The second primary restarts: it re-attaches or is refused as
    // diverged, keeping its data; either way it releases nothing.
    voters.start(first, &[("RIFFDB_TEST_OBSERVE_APPLIED", "1")]);
    let restarted = deadline.min(Instant::now() + GROUP_TIMEOUT);
    loop {
        let line = expect_line(voters.node(first), OBSERVED, restarted);
        if line.starts_with(&format!("{OBSERVED}\tmember-applied\t")) {
            let head = line.rsplit('\t').next().unwrap().parse::<u64>().unwrap();
            if Some(head) >= fresh.commit_sequence {
                break;
            }
        } else if line.starts_with(&format!("{OBSERVED}\tfollower-ended\t"))
            && line.contains("ForeignLineage")
        {
            break;
        }
    }
    let last = released_on(&voters, second, 0x64, deadline).await;
    assert!(!last.replayed);
    for id in [first, survivor, second] {
        voters.stop(id);
    }
    let lineage = super::failover::primary_lineage(&voters, second);
    let history =
        super::oracle::follower(&voters.fixture.database(super::failover::name(survivor)))
            .journal_tail_history()
            .unwrap();
    assert_eq!(
        history.lineage().history_incarnation(),
        lineage.history_incarnation(),
        "the surviving voter is in the new primary's incarnation"
    );
    assert!(
        history
            .tail()
            .frontier()
            .application()
            .map(|head| head.get())
            >= last.commit_sequence,
        "the surviving voter holds every released commit"
    );
}
