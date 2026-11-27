//! ADR-0387 decisions 4, 6 and 9 (annex 4.2): the leader of each term ranks
//! sealed frontier reports and either transfers to a strictly better reporter
//! or drains and designates itself at its head, at the epoch base plus the
//! term of the designation's own log id.
// req: CPC-004, CPC-006

mod control_net;

use std::sync::{Arc, Mutex, PoisonError};

use control_net::{BASE, Net, Node, config, eventually, form_group_with, init};
use riffdb_replication::rpc::{ControlFrontierPosition, ControlFrontierSource};
use riffdb_replication::{ControlDesignee, ControlPlane};
use riffdb_storage_api::control_store::{
    ControlAcknowledgementModeV1, ControlDesignationKindV1, ControlReplicationPolicyV1,
};

/// One node's data plane: its durable received frontier and its drain.
#[derive(Default)]
struct DataPlane {
    head: Mutex<Option<ControlFrontierPosition>>,
    drains: Mutex<u64>,
}

impl DataPlane {
    fn set(&self, epoch: u64, sequence: u64, seed: u8) {
        *self.head.lock().unwrap_or_else(PoisonError::into_inner) = Some(ControlFrontierPosition {
            leadership_epoch: epoch,
            transaction_sequence: sequence,
            history_incarnation: 1,
            history_hash: [seed; 32],
            prepared_cutover: None,
        });
    }

    fn head(&self) -> Option<ControlFrontierPosition> {
        *self.head.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl ControlFrontierSource for DataPlane {
    fn frontier(&self) -> Option<ControlFrontierPosition> {
        self.head()
    }
}

impl ControlDesignee for DataPlane {
    fn drain(
        &self,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Option<ControlFrontierPosition>> + Send + '_>,
    > {
        *self.drains.lock().unwrap_or_else(PoisonError::into_inner) += 1;
        Box::pin(async move { self.head() })
    }
}

fn attach(plane: &ControlPlane, data: &Arc<DataPlane>) {
    plane.attach_frontier_source(data.clone());
    plane.start_designation(data.clone());
}

/// Two of three voters designate a new primary after the primary is lost,
/// and a survivor holding a longer suffix of the anchor's older epoch is
/// never chosen over the one holding every quorum-acknowledged commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_survivors_designate_the_holder_of_every_quorum_acknowledged_commit() {
    let net = Net::default();
    let mut nodes = (0..3).map(|_| Node::create()).collect::<Vec<_>>();
    let quorum = ControlReplicationPolicyV1 {
        mode: ControlAcknowledgementModeV1::Quorum,
        acknowledgement_count: 1,
        auto_failover: true,
    };
    form_group_with(&net, &mut nodes, config(), init_with(quorum)).await;
    let data = (0..3)
        .map(|_| Arc::new(DataPlane::default()))
        .collect::<Vec<_>>();
    for plane in &data {
        plane.set(BASE, 10, 3);
    }
    for (node, plane) in nodes.iter().zip(&data) {
        attach(node.plane(), plane);
    }
    // The first leader has no designation yet: it designates itself.
    eventually("the first primary is designated and admits", || {
        nodes[0].check().is_ok()
    })
    .await;
    let first = nodes[0].plane().applied().designation.unwrap();
    assert_eq!(first.node_id, nodes[0].id());
    assert_eq!(first.kind, ControlDesignationKindV1::Continue);
    let first_term = nodes[0].plane().applied().designation_log_id.unwrap().term;
    assert_eq!(
        first.epoch.get(),
        BASE + first_term,
        "the epoch is base plus the term"
    );
    let epoch = first.epoch.get();

    // The primary wrote to sequence 20; quorum acknowledgement (K = 1) put
    // sequence 15 on node 1. Node 2 holds a longer suffix of the anchor's
    // older epoch that the designation did not build on.
    data[0].set(epoch, 20, 0x20);
    data[1].set(epoch, 15, 0x15);
    data[2].set(BASE, 40, 0x40);
    nodes[0].stop(&net).await;

    eventually("node 1 is designated and admits", || {
        nodes[1].plane.as_ref().is_some_and(|plane| {
            plane
                .applied()
                .designation
                .is_some_and(|designation| designation.node_id == nodes[1].id())
        }) && nodes[1].check().is_ok()
    })
    .await;
    let designation = nodes[1].plane().applied().designation.unwrap();
    let term = nodes[1].plane().applied().designation_log_id.unwrap().term;
    assert_eq!(designation.kind, ControlDesignationKindV1::Fork);
    assert_eq!(designation.epoch.get(), BASE + term);
    assert!(designation.epoch.get() > epoch);
    // Zero lost quorum-acknowledged commits: the designee's anchor holds
    // sequence 15 of the lost primary's epoch.
    assert_eq!(designation.anchor.leadership_epoch, epoch);
    assert_eq!(designation.anchor.transaction_sequence, 15);
    assert_ne!(designation.reports_digest, [0; 32]);
    // The designee drained before it appended its designation (U11).
    assert!(
        *data[1]
            .drains
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            >= 1
    );
    assert!(
        nodes[2].check().is_err(),
        "the stale-lineage voter never admits"
    );
    for node in &mut nodes {
        node.stop(&net).await;
    }
}

fn init_with(
    policy: ControlReplicationPolicyV1,
) -> riffdb_storage_api::control_store::ControlClusterInitV1 {
    riffdb_storage_api::control_store::ControlClusterInitV1 { policy, ..init() }
}
