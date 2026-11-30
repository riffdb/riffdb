//! ADR-0387 decision 8 and annex 4.4, 4.8 and 4.10: operator membership and
//! policy changes walk explicit phases on the leader, a new voter is a
//! caught-up learner first, every configuration keeps both K values in
//! range, the designated primary is never removed, and a voter-dropping
//! change appends nothing until the barrier's new configuration covers its
//! target. Every refusal leaves membership and policy unchanged.

mod control_net;

use std::collections::BTreeSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;

use control_net::{
    Net, Node, config, designate_as_leader, designation, eventually, form_group, leader_of, member,
    propose,
};
use riffdb_replication::{
    ControlMembershipBarrier, ControlMembershipChange, ControlMembershipRefusal, ControlPlaneError,
    ControlPolicyRefusal, NoMembershipBarrier,
};
use riffdb_storage_api::control_store::{
    ControlAcknowledgementModeV1, ControlNodeIdV1, ControlReplicationPolicyV1,
};

fn nodes(count: usize) -> Vec<Node> {
    (0..count).map(|_| Node::create()).collect()
}

fn quorum(k: u32) -> ControlReplicationPolicyV1 {
    ControlReplicationPolicyV1 {
        mode: ControlAcknowledgementModeV1::Quorum,
        acknowledgement_count: k,
        auto_failover: true,
    }
}

/// Records every barrier call in order and answers `covered` as told.
#[derive(Default)]
struct Recorder {
    calls: Mutex<Vec<String>>,
    uncovered: bool,
}

impl Recorder {
    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }
    fn record(&self, call: String) {
        self.calls.lock().unwrap().push(call);
    }
}

impl ControlMembershipBarrier for Recorder {
    fn settle_cutover(&self) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        self.record("settle".to_owned());
        Box::pin(async { true })
    }
    fn begin(&self, proposed: &BTreeSet<ControlNodeIdV1>) -> Option<u64> {
        self.record(format!("begin {}", proposed.len()));
        Some(7)
    }
    fn covered(
        &self,
        proposed: &BTreeSet<ControlNodeIdV1>,
        target: u64,
    ) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        self.record(format!("covered {} {target}", proposed.len()));
        let covered = !self.uncovered;
        Box::pin(async move { covered })
    }
    fn end(&self) {
        self.record("end".to_owned());
    }
}

// req: CPC-010, CPC-017
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dead_voter_is_replaced_by_a_caught_up_learner_behind_the_barrier() {
    let net = Net::default();
    let mut group = nodes(3);
    form_group(&net, &mut group, config()).await;
    let leader = leader_of(&group).expect("one leader");
    let owned = group[leader].plane.clone().expect("started");
    let plane = owned.as_ref();
    designate_as_leader(plane, designation())
        .await
        .expect("the leader is designated");
    let dead = (0..3).find(|index| *index != leader).unwrap();
    let dead_id = group[dead].id();
    group[dead].stop(&net).await;

    // A voter not first staged as a learner is refused with a typed outcome.
    let mut learner = Node::create();
    let learner_id = learner.id();
    assert_eq!(
        plane
            .change_membership(
                ControlMembershipChange::Replace {
                    old: dead_id,
                    new: learner_id,
                },
                &NoMembershipBarrier,
            )
            .await,
        Err(ControlMembershipRefusal::UnknownMember)
    );
    assert_eq!(
        plane
            .change_membership(
                ControlMembershipChange::Promote { node: learner_id },
                &NoMembershipBarrier,
            )
            .await,
        Err(ControlMembershipRefusal::UnknownMember)
    );

    let added = plane
        .change_membership(
            ControlMembershipChange::AddLearner {
                node: learner_id,
                record: member(learner_id),
            },
            &NoMembershipBarrier,
        )
        .await
        .expect("learner added");
    assert_eq!(added.configurations().len(), 1);
    assert!(!added.configurations()[0].contains(&learner_id));
    // The same identity again is refused.
    let mut twin = member(ControlNodeIdV1::new(learner_id.get() + 9_000).unwrap());
    twin.tls_identity = member(learner_id).tls_identity;
    assert_eq!(
        plane
            .change_membership(
                ControlMembershipChange::AddLearner {
                    node: ControlNodeIdV1::new(learner_id.get() + 9_000).unwrap(),
                    record: twin,
                },
                &NoMembershipBarrier,
            )
            .await,
        Err(ControlMembershipRefusal::InvalidRecord)
    );

    control_net::join(&learner, &added);
    learner.start(&net, config()).await;
    eventually("the learner catches up", || {
        plane.member_caught_up(learner_id)
    })
    .await;

    let recorder = Recorder::default();
    let replaced = plane
        .change_membership(
            ControlMembershipChange::Replace {
                old: dead_id,
                new: learner_id,
            },
            &recorder,
        )
        .await
        .expect("the dead voter is replaced");
    assert_eq!(
        recorder.calls(),
        ["settle", "begin 3", "covered 3 7", "end"],
        "the barrier starts and is covered before any phase is appended"
    );
    let voters = replaced.configurations()[0].clone();
    assert!(voters.contains(&learner_id) && !voters.contains(&dead_id));
    assert!(!replaced.members().contains_key(&dead_id));
    eventually("the replacement is applied everywhere", || {
        plane
            .membership()
            .is_ok_and(|view| view.voters() == voters && !view.is_joint())
    })
    .await;

    learner.stop(&net).await;
    drop(owned);
    for node in &mut group {
        node.stop(&net).await;
    }
}

// req: CPC-010, CPC-017
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_is_refused_with_membership_unchanged() {
    let net = Net::default();
    let mut group = nodes(3);
    form_group(&net, &mut group, config()).await;
    let leader = leader_of(&group).expect("one leader");
    let owned = group[leader].plane.clone().expect("started");
    let plane = owned.as_ref();
    let leader_id = group[leader].id();
    let other = group[(leader + 1) % 3].id();
    let before = plane.membership().unwrap();

    // Policy: K = 0 under quorum, K out of range, and a local policy with a K.
    assert_eq!(
        plane.change_policy(quorum(0)).await,
        Err(ControlPolicyRefusal::InvalidPolicy)
    );
    assert_eq!(
        plane.change_policy(quorum(3)).await,
        Err(ControlPolicyRefusal::AcknowledgementOutOfRange)
    );
    assert_eq!(
        plane
            .change_policy(ControlReplicationPolicyV1 {
                mode: ControlAcknowledgementModeV1::Local,
                acknowledgement_count: 1,
                auto_failover: false,
            })
            .await,
        Err(ControlPolicyRefusal::InvalidPolicy)
    );
    plane.change_policy(quorum(2)).await.expect("K = 2 of 3");
    designate_as_leader(plane, designation())
        .await
        .expect("the leader is designated");

    // The designated primary is never removed.
    assert_eq!(
        plane
            .change_membership(
                ControlMembershipChange::Remove { node: leader_id },
                &NoMembershipBarrier,
            )
            .await,
        Err(ControlMembershipRefusal::RemovesDesignatedPrimary)
    );
    // Removing a voter leaves two, for which K = 2 is out of range.
    assert_eq!(
        plane
            .change_membership(
                ControlMembershipChange::Remove { node: other },
                &NoMembershipBarrier,
            )
            .await,
        Err(ControlMembershipRefusal::AcknowledgementOutOfRange)
    );
    // With K = 1 in policy, the epoch's K = 2 still governs the range.
    plane.change_policy(quorum(1)).await.expect("K = 1 of 3");
    assert_eq!(
        plane
            .change_membership(
                ControlMembershipChange::Remove { node: other },
                &NoMembershipBarrier,
            )
            .await,
        Err(ControlMembershipRefusal::AcknowledgementOutOfRange)
    );

    // A learner partitioned from the leader is behind and is not promoted.
    let mut learner = Node::create();
    let learner_id = learner.id();
    let added = plane
        .change_membership(
            ControlMembershipChange::AddLearner {
                node: learner_id,
                record: member(learner_id),
            },
            &NoMembershipBarrier,
        )
        .await
        .expect("learner added");
    net.partition(leader_id, learner_id);
    control_net::join(&learner, &added);
    learner.start(&net, config()).await;
    assert_eq!(
        plane
            .change_membership(
                ControlMembershipChange::Promote { node: learner_id },
                &NoMembershipBarrier,
            )
            .await,
        Err(ControlMembershipRefusal::LearnerBehind)
    );

    assert_eq!(plane.membership().unwrap().voters(), before.voters());

    learner.stop(&net).await;
    drop(owned);
    for node in &mut group {
        node.stop(&net).await;
    }
}

// req: CPC-017
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_uncovered_barrier_appends_nothing() {
    let net = Net::default();
    let mut group = nodes(3);
    form_group(&net, &mut group, config()).await;
    let leader = leader_of(&group).expect("one leader");
    let owned = group[leader].plane.clone().expect("started");
    let plane = owned.as_ref();
    let other = group[(leader + 1) % 3].id();
    designate_as_leader(plane, designation())
        .await
        .expect("the leader is designated under the local initial policy");
    let applied = plane.applied().membership_log_id;
    let recorder = Recorder {
        uncovered: true,
        ..Recorder::default()
    };
    assert_eq!(
        plane
            .change_membership(ControlMembershipChange::Remove { node: other }, &recorder)
            .await,
        Err(ControlMembershipRefusal::BarrierNotCovered)
    );
    assert_eq!(
        recorder.calls(),
        ["settle", "begin 2", "covered 2 7", "end"]
    );
    assert_eq!(plane.applied().membership_log_id, applied);
    assert_eq!(plane.membership().unwrap().voters().len(), 3);
    // The binding itself still refuses a voter that is not a member.
    let outsider = ControlNodeIdV1::new(other.get() + 9_000).unwrap();
    let ids = group
        .iter()
        .map(Node::id)
        .chain([outsider])
        .collect::<Vec<_>>();
    assert_eq!(
        propose(plane, control_net::membership(&[&ids], &ids)).await,
        Err(ControlPlaneError::InvalidMembership)
    );
    drop(owned);
    for node in &mut group {
        node.stop(&net).await;
    }
}
