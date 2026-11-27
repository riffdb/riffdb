//! ADR-0387 decision 5 and annex 4.7: the binding closes write and read
//! admission, synchronously, before it sends a leadership transfer or a vote
//! request, because OpenRaft disables every follower's lease on an authorised
//! transfer and lets the transferred-to node collect votes at once.
// req: CPC-005

mod control_net;

use std::sync::{Arc, Mutex, PoisonError};

use control_net::{
    Net, Node, config, designate_as_leader, designation, eventually, fork, form_group, leader_of,
};
use riffdb_commit::{AdmissionRefusal, ControlLeaseClock as _};
use riffdb_replication::rpc::ControlRpc;
use riffdb_storage_api::control_store::ControlNodeIdV1;
use riffdb_types::LeadershipEpochV1;

type Observed = Vec<(
    ControlNodeIdV1,
    &'static str,
    Result<LeadershipEpochV1, AdmissionRefusal>,
)>;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_closes_admission_before_it_sends_a_transfer_or_vote_request() {
    let net = Net::default();
    let mut nodes = (0..3).map(|_| Node::create()).collect::<Vec<_>>();
    form_group(&net, &mut nodes, config()).await;
    let designated = nodes[0].plane().designate(designation()).await.unwrap();
    eventually("the leader's admission opens", || {
        nodes[0].check() == Ok(designated)
    })
    .await;

    // At the moment each transfer or vote request enters the network, read
    // its sender's admission cell.
    let cells = nodes
        .iter()
        .map(|node| {
            (
                node.id(),
                (
                    node.authority.clone(),
                    node.vote.clone(),
                    node.clock.clone(),
                ),
            )
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    let observed: Arc<Mutex<Observed>> = Arc::default();
    {
        let observed = observed.clone();
        net.on_send(Arc::new(move |request| {
            let kind = match request.body {
                ControlRpc::TransferLeader(_) => "transfer",
                ControlRpc::Vote(_) => "vote",
                _ => return,
            };
            let sender = request.header.sender;
            let (authority, vote, clock) = &cells[&sender];
            let check = authority.check(vote, clock.now());
            observed
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((sender, kind, check));
        }));
    }

    let target = nodes[2].id();
    nodes[0].plane().transfer_leadership(target).await.unwrap();
    eventually("the target leads", || leader_of(&nodes) == Some(2)).await;
    // The new leader designates itself and opens; the old leader stays shut.
    designate_as_leader(nodes[2].plane(), fork()).await.unwrap();
    eventually("the new leader's admission opens", || {
        nodes[2].check().is_ok()
    })
    .await;
    assert!(nodes[0].check().is_err(), "the old leader stays closed");

    let observed = observed
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    assert!(
        observed
            .iter()
            .any(|(sender, kind, _)| *sender == nodes[0].id() && *kind == "transfer"),
        "the leader sent the transfer: {observed:?}"
    );
    assert!(
        observed
            .iter()
            .any(|(sender, kind, _)| *sender == target && *kind == "vote"),
        "the target asked for votes: {observed:?}"
    );
    for (sender, kind, check) in &observed {
        assert!(
            check.is_err(),
            "{kind} sent by {sender:?} while its admission was open: {observed:?}"
        );
    }
    for node in &mut nodes {
        node.stop(&net).await;
    }
}
