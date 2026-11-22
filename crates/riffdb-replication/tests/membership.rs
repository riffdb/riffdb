//! ADR-0387 decision 8 (annex 4.4): membership changes.
//!
//! Pins that `change_membership` writes a one-voter change as one entry (the
//! single-step change decision 8 forbids the binding to use), that a
//! membership entry takes effect when appended rather than when committed,
//! that explicit `append_membership` phases replace a dead voter of a
//! three-voter group, and whether `append_membership` refuses a voter that is
//! not already a learner.

mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use openraft::entry::RaftPayload;
use openraft::{EmptyNode, Precondition};
use support::{
    Cluster, EntryKind, NodeId, Probe, ProbeConfig, ProbeMembership, ProbeRaft, Rpc, metrics,
    probe_config,
};

fn ids(ids: &[NodeId]) -> BTreeSet<NodeId> {
    ids.iter().copied().collect()
}

fn membership(configs: &[&[NodeId]], nodes: &[NodeId]) -> ProbeMembership {
    let nodes: BTreeMap<NodeId, EmptyNode> = nodes.iter().map(|id| (*id, EmptyNode {})).collect();
    ProbeMembership::new(configs.iter().map(|config| ids(config)).collect(), nodes)
        .expect("voters have nodes")
}

fn last_membership_log_id(raft: &ProbeRaft) -> Precondition<ProbeConfig> {
    Precondition::LastMembershipLogId {
        last_membership_log_id: *metrics(raft).membership_config.log_id(),
    }
}

fn blank() -> openraft::type_config::alias::PayloadOf<ProbeConfig> {
    RaftPayload::blank()
}

/// The leader's log entries after index `after`.
fn entries_after(cluster: &Cluster, leader: NodeId, after: Option<u64>) -> Vec<EntryKind> {
    cluster
        .store(leader)
        .log_entries()
        .into_iter()
        .filter(|(log_id, _)| after.is_none_or(|after| log_id.index > after))
        .map(|(_, kind)| kind)
        .collect()
}

#[tokio::test(start_paused = true)]
async fn change_membership_writes_a_one_voter_change_as_one_entry() {
    let mut cluster = Cluster::voters(&[1, 2, 3], probe_config()).await;
    cluster.start(4, probe_config()).await;
    let leader = cluster.raft(1).clone();
    leader
        .add_learner(4, EmptyNode {}, true)
        .await
        .expect("node 4 joins as a learner");

    // Add one voter.
    let before = metrics(&leader).last_log_index;
    leader
        .change_membership(ids(&[1, 2, 3, 4]), false)
        .await
        .expect("voter added");
    assert_eq!(
        entries_after(&cluster, 1, before),
        vec![EntryKind::Membership(vec![ids(&[1, 2, 3, 4])])],
        "adding one voter is a single uniform entry, with no joint entry"
    );

    // Remove one voter.
    let before = metrics(&leader).last_log_index;
    leader
        .change_membership(ids(&[1, 2, 4]), false)
        .await
        .expect("voter removed");
    assert_eq!(
        entries_after(&cluster, 1, before),
        vec![EntryKind::Membership(vec![ids(&[1, 2, 4])])],
        "removing one voter is a single uniform entry, with no joint entry"
    );

    cluster.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn membership_entry_takes_effect_when_appended() {
    let mut cluster = Cluster::voters(&[1, 2, 3], probe_config()).await;
    cluster.start(4, probe_config()).await;
    let leader = cluster.raft(1).clone();
    let committed_before = metrics(&leader)
        .committed_membership_config
        .log_id()
        .expect("initial membership");

    // Node 2 receives entries but the leader never hears it; node 3 receives
    // nothing. No new entry can commit.
    cluster.router.drop_replies(1, 2, &[Rpc::Append]);
    cluster.router.drop_requests(1, 3, &[Rpc::Append]);

    let proposed = membership(&[&[1, 2, 3]], &[1, 2, 3, 4]);
    let precondition = last_membership_log_id(&leader);
    let writer = leader.clone();
    let pending = tokio::spawn(async move {
        writer
            .append_membership(proposed, blank(), [precondition])
            .await
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!pending.is_finished(), "the membership entry cannot commit");

    for node in [1, 2] {
        let m = metrics(cluster.raft(node));
        let effective = m.membership_config.log_id().expect("effective membership");
        assert!(
            effective.index > committed_before.index,
            "node {node} uses the appended entry"
        );
        assert!(
            m.membership_config
                .membership()
                .non_write_voter_ids()
                .any(|id| id == 4),
            "node {node}'s effective membership has learner 4"
        );
        assert_eq!(
            m.committed_membership_config.log_id().map(|id| id.index),
            Some(committed_before.index),
            "node {node} has not committed it"
        );
        assert!(
            m.local_committed.is_none_or(|c| c.index < effective.index),
            "node {node}: entry uncommitted"
        );
    }
    // The leader acts on the uncommitted entry: it replicates to learner 4.
    assert!(
        cluster
            .router
            .deliveries()
            .iter()
            .any(|d| d.from == 1 && d.to == 4 && d.rpc == Rpc::Append),
        "the leader replicates to a learner named only by an uncommitted entry"
    );

    pending.abort();
    cluster.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn append_membership_does_not_require_a_new_voter_to_be_a_learner_first() {
    let mut cluster = Cluster::voters(&[1, 2, 3], probe_config()).await;
    cluster.start(4, probe_config()).await;
    let leader = cluster.raft(1).clone();

    // Node 4 is not a member at all: not a voter, not a learner.
    assert!(metrics(&leader).membership_config.get_node(&4).is_none());

    // A joint membership naming node 4 as a voter, with its node record.
    let proposed = membership(&[&[1, 2, 3], &[1, 2, 4]], &[1, 2, 3, 4]);
    let result = leader
        .append_membership(proposed, blank(), [last_membership_log_id(&leader)])
        .await;
    assert!(
        result.is_ok(),
        "OpenRaft accepts a voter that was never a learner; the binding must enforce learner-first: {result:?}"
    );
    assert_eq!(
        metrics(&leader).membership_config.get_joint_config(),
        &vec![ids(&[1, 2, 3]), ids(&[1, 2, 4])]
    );

    cluster.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn append_membership_phases_replace_a_dead_voter() {
    let mut cluster = Cluster::voters(&[1, 2, 3], probe_config()).await;
    let leader = cluster.raft(1).clone();

    // Voter 3 dies.
    let dead = cluster.nodes.remove(&3).expect("node 3");
    cluster.router.remove(3);
    dead.raft.shutdown().await.expect("node 3 stops");

    cluster.start(4, probe_config()).await;

    // Phase 1: node 4 joins as a learner and catches up.
    let learner = membership(&[&[1, 2, 3]], &[1, 2, 3, 4]);
    leader
        .append_membership(learner, blank(), [last_membership_log_id(&leader)])
        .await
        .expect("learner phase commits on 1 and 2");
    let target = metrics(&leader).last_log_index;
    cluster
        .raft(4)
        .wait(Some(Duration::from_secs(10)))
        .log_index_at_least(target, "learner 4 catches up")
        .await
        .expect("learner caught up");

    // Phase 2: joint (old, new). It needs a majority of each: {1, 2} serves both.
    let joint = membership(&[&[1, 2, 3], &[1, 2, 4]], &[1, 2, 3, 4]);
    leader
        .append_membership(joint, blank(), [last_membership_log_id(&leader)])
        .await
        .expect("joint phase commits without node 3");

    // Phase 3: new alone, dropping node 3.
    let replaced = membership(&[&[1, 2, 4]], &[1, 2, 4]);
    leader
        .append_membership(replaced, blank(), [last_membership_log_id(&leader)])
        .await
        .expect("final phase commits");

    let m = metrics(&leader);
    assert_eq!(
        m.membership_config.get_joint_config(),
        &vec![ids(&[1, 2, 4])]
    );
    assert!(m.membership_config.get_node(&3).is_none(), "node 3 is gone");

    // Each phase is exactly one entry: learner, joint, new.
    let phases: Vec<_> = cluster
        .store(1)
        .log_entries()
        .into_iter()
        .filter_map(|(_, kind)| match kind {
            EntryKind::Membership(configs) => Some(configs),
            _ => None,
        })
        .collect();
    assert_eq!(
        phases[phases.len() - 3..],
        [
            vec![ids(&[1, 2, 3])],
            vec![ids(&[1, 2, 3]), ids(&[1, 2, 4])],
            vec![ids(&[1, 2, 4])]
        ]
    );

    // The replaced group commits writes, and the new voter has them.
    let written = leader
        .client_write(Probe(42))
        .await
        .expect("the new group commits");
    cluster
        .raft(4)
        .wait(Some(Duration::from_secs(5)))
        .applied_index_at_least(Some(written.log_id.index), "node 4 applies the write")
        .await
        .expect("node 4 applied");

    cluster.shutdown().await;
}
