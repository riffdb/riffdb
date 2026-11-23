//! ADR-0387 decisions 2, 6b and 8 over the control RPCs: a group forms over
//! the wire messages, pre-vote and leadership transfer are the binding's own
//! (WP-980 finding (d)), a vote is binding across a restart, frontier reports
//! are collected, and every request is bound to the recorded membership.

mod control_net;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use control_net::{
    BASE, Net, Node, cluster, config, eventually, form_group, leader_of, membership, propose,
};
use riffdb_replication::rpc::{
    ControlAppendRequest, ControlFrontierPosition, ControlFrontierSource,
    ControlPreparedCutoverRank, ControlRpc, ControlRpcHeader, ControlRpcMethod, ControlRpcRefusal,
    ControlRpcReply, ControlRpcRequest, ControlTransportError, ControlVoteRequest,
};
use riffdb_replication::{ControlPlane, ControlPlaneError};
use riffdb_storage_api::control_store::{
    ControlClusterIdV1, ControlEntryPayloadV1, ControlLogEntryV1, ControlLogIdV1, ControlNodeIdV1,
    ControlVoteV1,
};

fn three() -> Vec<Node> {
    (0..3).map(|_| Node::create()).collect()
}

struct Frontier(ControlFrontierPosition);

impl ControlFrontierSource for Frontier {
    fn frontier(&self) -> Option<ControlFrontierPosition> {
        Some(self.0)
    }
}

fn position(sequence: u64, rank: Option<u64>) -> ControlFrontierPosition {
    ControlFrontierPosition {
        leadership_epoch: BASE + 1,
        transaction_sequence: sequence,
        history_incarnation: 1,
        history_hash: [sequence as u8; 32],
        prepared_cutover: rank.map(|attempt| ControlPreparedCutoverRank {
            attempt,
            cutover_hash: [0xc0; 32],
        }),
    }
}

/// Three nodes form a control group through learner, joint and final phases
/// carried as wire messages, and the leader collects every voter's frontier
/// report, with and without a prepared-cutover rank.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_forms_over_the_wire_and_answers_frontier_reports() {
    let net = Net::default();
    let mut nodes = three();
    form_group(&net, &mut nodes, config()).await;
    let ids = nodes.iter().map(Node::id).collect::<Vec<_>>();
    let leader = nodes[0].plane();
    assert!(leader.is_leader());
    assert!(
        net.deliveries()
            .iter()
            .any(|d| d.method == ControlRpcMethod::Append && d.outcome.is_ok()),
        "replication crossed the wire"
    );

    // Before a frontier source is attached, a report is unavailable.
    let reports = leader
        .collect_frontier_reports(Duration::from_millis(500))
        .await
        .unwrap();
    assert_eq!(reports.len(), 3);
    for report in reports.values() {
        assert_eq!(
            report,
            &Err(ControlTransportError::Refused(
                ControlRpcRefusal::Unavailable
            ))
        );
    }

    for (index, node) in nodes.iter().enumerate() {
        let rank = (index == 2).then_some(7);
        node.plane()
            .attach_frontier_source(Arc::new(Frontier(position(10 + index as u64, rank))));
    }
    let reports = leader
        .collect_frontier_reports(Duration::from_millis(500))
        .await
        .unwrap();
    let term = nodes[0].vote.epoch().unwrap().get() - BASE;
    for (index, id) in ids.iter().enumerate() {
        let report = reports[id].expect("every voter reports");
        assert_eq!(
            report.vote_term, term,
            "the report carries the voter's vote term"
        );
        assert_eq!(
            report.position,
            position(10 + index as u64, (index == 2).then_some(7))
        );
    }
    assert!(
        net.deliveries()
            .iter()
            .any(|d| d.method == ControlRpcMethod::FrontierReport
                && matches!(d.request.body, ControlRpc::FrontierReport { term: t } if t == term)),
        "reports are requested at the leader's term"
    );

    // Only the leader collects.
    assert_eq!(
        nodes[1]
            .plane()
            .collect_frontier_reports(Duration::from_millis(500))
            .await,
        Err(ControlPlaneError::NotLeader)
    );
    for node in &mut nodes {
        node.stop(&net).await;
    }
}

/// WP-980 finding (d): the binding's pre-vote reaches the voters, and a voter
/// whose leader lease is live refuses it, so a node cut off from the leader
/// never raises its term or sends a real vote request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pre_vote_is_refused_while_the_voters_leader_lease_is_live() {
    let net = Net::default();
    let mut nodes = three();
    form_group(&net, &mut nodes, config()).await;
    let (leader, follower, isolated) = (nodes[0].id(), nodes[1].id(), nodes[2].id());
    let leader_vote = nodes[0].vote.epoch();
    let isolated_vote = nodes[2].vote.epoch();
    net.clear_deliveries();

    // The isolated node no longer hears the leader; the follower still does.
    net.partition(leader, isolated);
    let refused_pre_votes = || {
        net.deliveries()
            .iter()
            .filter(|d| d.from == isolated && d.to == follower)
            .filter(|d| d.method == ControlRpcMethod::PreVote)
            .filter(|d| matches!(d.outcome, Ok(ControlRpcReply::PreVote(reply)) if !reply.granted))
            .count()
    };
    eventually(
        "the isolated node's pre-votes are refused three times",
        || refused_pre_votes() >= 3,
    )
    .await;

    let deliveries = net.deliveries();
    for delivery in deliveries
        .iter()
        .filter(|d| d.from == isolated && d.method == ControlRpcMethod::PreVote && d.to == follower)
    {
        let Ok(ControlRpcReply::PreVote(reply)) = delivery.outcome else {
            panic!("a pre-vote is answered: {:?}", delivery.outcome);
        };
        assert!(!reply.granted, "the follower's leader lease is live");
        assert_eq!(
            reply.vote.node_id, leader,
            "the follower keeps the leader's vote"
        );
    }
    assert!(
        !deliveries
            .iter()
            .any(|d| d.from == isolated && d.method == ControlRpcMethod::Vote),
        "a refused pre-vote never becomes a vote request"
    );
    assert_eq!(
        nodes[2].vote.epoch(),
        isolated_vote,
        "the isolated node's term is unchanged"
    );
    assert_eq!(nodes[0].vote.epoch(), leader_vote);
    assert!(nodes[0].plane().is_leader(), "the leader is undisturbed");
    for node in &mut nodes {
        node.stop(&net).await;
    }
}

/// WP-980 finding (d): a transfer is carried to its target, which accepts
/// it, campaigns and leads; the old leader follows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transfer_reaches_its_target() {
    let net = Net::default();
    let mut nodes = three();
    form_group(&net, &mut nodes, config()).await;
    let (from, to) = (nodes[0].id(), nodes[1].id());
    let before = nodes[1].vote.epoch().unwrap();
    net.clear_deliveries();

    assert_eq!(
        nodes[0].plane().transfer_leadership(from).await,
        Err(ControlPlaneError::InvalidMembership),
        "a leader does not transfer to itself"
    );
    nodes[0].plane().transfer_leadership(to).await.unwrap();
    eventually("the target leads", || leader_of(&nodes) == Some(1)).await;

    assert!(
        net.deliveries().iter().any(|d| d.from == from
            && d.to == to
            && d.method == ControlRpcMethod::TransferLeader
            && d.outcome
                == Ok(ControlRpcReply::TransferLeader(
                    riffdb_replication::rpc::ControlTransferResponse::Accepted
                ))),
        "the transfer crossed the wire to its target and was accepted"
    );
    assert!(
        nodes[1].vote.epoch().unwrap() > before,
        "the target won a later term"
    );
    eventually("the old leader follows the target", || {
        nodes[0]
            .plane()
            .membership()
            .is_ok_and(|view| view.leader() == Some(to))
    })
    .await;
    for node in &mut nodes {
        node.stop(&net).await;
    }
}

fn header(sender: ControlNodeIdV1, target: ControlNodeIdV1) -> ControlRpcHeader {
    ControlRpcHeader {
        cluster_id: cluster(),
        sender,
        target,
    }
}

fn vote_request(
    candidate: ControlNodeIdV1,
    target: ControlNodeIdV1,
    term: u64,
) -> ControlRpcRequest {
    ControlRpcRequest {
        header: header(candidate, target),
        body: ControlRpc::Vote(ControlVoteRequest {
            vote: ControlVoteV1 {
                term,
                node_id: candidate,
                committed: false,
            },
            last_log_id: Some(ControlLogIdV1 { term: 0, index: 0 }),
            leadership_transfer_from: None,
        }),
    }
}

/// The plane publishes its recorded membership once its core has loaded;
/// until then a store that records one refuses every request as unavailable.
async fn loaded(node: &Node, voters: usize) {
    let plane = node.plane();
    eventually("the recorded membership is loaded", || {
        plane
            .membership()
            .is_ok_and(|view| view.voters().len() == voters)
    })
    .await;
}

async fn vote(plane: &ControlPlane, request: ControlRpcRequest) -> (bool, ControlVoteV1) {
    match plane.handle(request).await {
        Ok(ControlRpcReply::Vote(reply)) => (reply.granted, reply.vote),
        other => panic!("a vote is answered: {other:?}"),
    }
}

/// A voter that granted one candidate its vote in a term refuses a second
/// candidate in that term, before and after a restart, and still answers
/// the first; a later term is a new election.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_voter_refuses_a_second_candidate_in_a_term_across_a_restart() {
    let net = Net::default();
    let mut voter = Node::create();
    let id = voter.id();
    let first = ControlNodeIdV1::new(id.get() + 1_000).unwrap();
    let second = ControlNodeIdV1::new(id.get() + 2_000).unwrap();
    // The voter records a three-voter membership and has never seen a leader.
    voter
        .store()
        .append(&[ControlLogEntryV1 {
            log_id: ControlLogIdV1 { term: 0, index: 0 },
            payload: ControlEntryPayloadV1::Membership(membership(
                &[&[id, first, second]],
                &[id, first, second],
            )),
        }])
        .unwrap();
    voter.start(&net, config()).await;
    loaded(&voter, 3).await;

    let (granted, held) = vote(voter.plane(), vote_request(first, id, 5)).await;
    assert!(granted, "the first candidate of term 5 gets the vote");
    assert_eq!((held.term, held.node_id), (5, first));
    assert_eq!(
        voter.vote.epoch(),
        None,
        "without an applied ClusterInit the vote maps to no epoch"
    );
    let (granted, held) = vote(voter.plane(), vote_request(second, id, 5)).await;
    assert!(!granted, "a second candidate of term 5 is refused");
    assert_eq!((held.term, held.node_id), (5, first));

    voter.stop(&net).await;
    voter.reopen().await;
    voter.start(&net, config()).await;
    loaded(&voter, 3).await;

    let (granted, held) = vote(voter.plane(), vote_request(second, id, 5)).await;
    assert!(
        !granted,
        "after a restart the second candidate of term 5 is still refused"
    );
    assert_eq!(
        (held.term, held.node_id),
        (5, first),
        "the persisted vote survived"
    );
    let (granted, _) = vote(voter.plane(), vote_request(first, id, 5)).await;
    assert!(
        granted,
        "the first candidate's repeated request is answered alike"
    );
    let (granted, held) = vote(voter.plane(), vote_request(second, id, 6)).await;
    assert!(granted, "term 6 is a new election");
    assert_eq!((held.term, held.node_id), (6, second));
    voter.stop(&net).await;
}

/// A member is reached only over TLS: a membership naming any other scheme is
/// refused, at seeding and when proposed, so no credential is ever sent in
/// plaintext.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_membership_names_only_https_endpoints() {
    let net = Net::default();
    let mut node = Node::create();
    let id = node.id();
    let mut plaintext = control_net::member(id);
    plaintext.endpoint = "http://node.example.com:7443".to_owned();
    assert_eq!(
        ControlPlane::seed_cluster(
            node.store().as_ref(),
            control_net::init(),
            plaintext.clone()
        ),
        Err(ControlPlaneError::InvalidMembership)
    );
    ControlPlane::seed_cluster(
        node.store().as_ref(),
        control_net::init(),
        control_net::member(id),
    )
    .unwrap();
    node.start(&net, config()).await;
    let plane = node.plane();
    eventually("the seeded node leads", || plane.is_leader()).await;
    let learner = ControlNodeIdV1::new(id.get() + 1).unwrap();
    let mut proposed = membership(&[&[id]], &[id, learner]);
    let mut members = proposed.members().clone();
    members.insert(learner, plaintext);
    proposed = riffdb_storage_api::control_store::ControlMembershipV1::new(
        proposed.configurations().to_vec(),
        members,
    )
    .unwrap();
    assert_eq!(
        propose(plane, proposed).await,
        Err(ControlPlaneError::InvalidMembership)
    );
    node.stop(&net).await;
}

/// A store that records a membership never hears a non-member, not even in
/// the window after a restart before the core has published that membership:
/// the request is refused, never taken as if the store were empty. The
/// current-thread runtime runs nothing else between the start and the
/// request, so the request lands inside that window.
#[tokio::test(flavor = "current_thread")]
async fn a_restarted_plane_refuses_a_non_member_before_its_membership_loads() {
    let net = Net::default();
    let mut node = Node::create();
    let id = node.id();
    let peer = ControlNodeIdV1::new(id.get() + 1_000).unwrap();
    let stranger = ControlNodeIdV1::new(id.get() + 7_000).unwrap();
    node.store()
        .append(&[ControlLogEntryV1 {
            log_id: ControlLogIdV1 { term: 0, index: 0 },
            payload: ControlEntryPayloadV1::Membership(membership(&[&[id, peer]], &[id, peer])),
        }])
        .unwrap();
    node.start(&net, config()).await;
    let append = ControlRpcRequest {
        header: header(stranger, id),
        body: ControlRpc::Append(ControlAppendRequest {
            vote: ControlVoteV1 {
                term: 9,
                node_id: stranger,
                committed: true,
            },
            prev_log_id: None,
            entries: Vec::new(),
            leader_commit: None,
        }),
    };
    let outcome = node.plane().handle(append).await;
    assert!(
        matches!(
            outcome,
            Err(ControlRpcRefusal::Unavailable | ControlRpcRefusal::NotMember)
        ),
        "a non-member's append to a restarted store is refused: {outcome:?}"
    );
    node.stop(&net).await;
}

/// Every request is bound to the receiver's cluster, to the receiver, and to
/// a sender its recorded membership names, before the consensus core sees
/// it: a learner neither votes nor transfers, and a node with no recorded
/// membership takes nothing but the leader's replication.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn requests_are_bound_to_the_recorded_membership() {
    let net = Net::default();
    let mut nodes = three();
    form_group(&net, &mut nodes, config()).await;
    let (leader, follower) = (nodes[0].id(), nodes[1].id());
    let plane = nodes[1].plane();
    let stranger = ControlNodeIdV1::new(follower.get() + 7_000).unwrap();
    let term = nodes[1].vote.epoch().unwrap().get() - BASE;
    let refused = |request: ControlRpcRequest| async move { plane.handle(request).await };

    let mut foreign = vote_request(leader, follower, term + 1);
    foreign.header.cluster_id = ControlClusterIdV1::new([0x77; 16]).unwrap();
    assert_eq!(
        refused(foreign).await,
        Err(ControlRpcRefusal::ForeignCluster)
    );
    assert_eq!(
        refused(vote_request(leader, nodes[2].id(), term + 1)).await,
        Err(ControlRpcRefusal::WrongTarget)
    );
    assert_eq!(
        refused(vote_request(stranger, follower, term + 1)).await,
        Err(ControlRpcRefusal::NotMember)
    );
    let mut impostor = vote_request(leader, follower, term + 1);
    if let ControlRpc::Vote(vote) = &mut impostor.body {
        vote.vote.node_id = nodes[2].id();
    }
    assert_eq!(
        refused(impostor).await,
        Err(ControlRpcRefusal::InvalidRequest),
        "a vote must name its sender"
    );
    let append = ControlRpcRequest {
        header: header(stranger, follower),
        body: ControlRpc::Append(ControlAppendRequest {
            vote: ControlVoteV1 {
                term: term + 1,
                node_id: stranger,
                committed: true,
            },
            prev_log_id: None,
            entries: Vec::new(),
            leader_commit: None,
        }),
    };
    assert_eq!(refused(append).await, Err(ControlRpcRefusal::NotMember));
    assert_eq!(
        refused(ControlRpcRequest {
            header: header(stranger, follower),
            body: ControlRpc::FrontierReport { term },
        })
        .await,
        Err(ControlRpcRefusal::NotMember)
    );
    assert_eq!(
        nodes[1].vote.epoch().unwrap().get() - BASE,
        term,
        "no refused request moved the follower's vote"
    );

    // A learner record: the leader adds a fourth node as learner only.
    let mut learner = Node::create();
    let learner_id = learner.id();
    learner.start(&net, config()).await;
    let ids = [leader, follower, nodes[2].id()];
    let mut members = ids.to_vec();
    members.push(learner_id);
    propose(nodes[0].plane(), membership(&[&ids], &members))
        .await
        .unwrap();
    eventually("the follower records the learner", || {
        plane
            .membership()
            .is_ok_and(|view| view.learners() == BTreeSet::from([learner_id]))
    })
    .await;
    assert_eq!(
        refused(vote_request(learner_id, follower, term + 1)).await,
        Err(ControlRpcRefusal::NotMember),
        "a learner does not vote"
    );
    // A node with no membership refuses votes and reports.
    let mut empty = Node::create();
    empty.start(&net, config()).await;
    let empty_id = empty.id();
    assert_eq!(
        empty
            .plane()
            .handle(vote_request(leader, empty_id, term + 1))
            .await,
        Err(ControlRpcRefusal::NotMember)
    );
    // A new voter must be a member first.
    let outsider = ControlNodeIdV1::new(follower.get() + 9_000).unwrap();
    assert_eq!(
        propose(
            nodes[0].plane(),
            membership(
                &[&[leader, follower, outsider]],
                &[leader, follower, nodes[2].id(), learner_id, outsider]
            )
        )
        .await,
        Err(ControlPlaneError::InvalidMembership),
        "learner first"
    );
    empty.stop(&net).await;
    learner.stop(&net).await;
    for node in &mut nodes {
        node.stop(&net).await;
    }
}
