//! WP-980 finding (b), ADR-0387 decision 5 and annex 4.2: a transfer target
//! whose control log lags first waits up to `election_timeout_min` for it and
//! takes the transfer if it catches up meanwhile. Admission stays closed on
//! the old leader for that whole wait, and the time from the transfer to the
//! new leader's first admission is bounded.
// req: CPC-005

mod control_net;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use control_net::{
    BASE, Net, Node, config, eventually, first_primary, form_group_with, init, membership, propose,
};
use riffdb_replication::rpc::{ControlFrontierPosition, ControlFrontierSource, ControlRpc};
use riffdb_replication::{ControlDesignationAttempt, ControlDesignee, ControlPlane};
use riffdb_storage_api::control_store::{
    ControlAcknowledgementModeV1, ControlClusterInitV1, ControlLogIdV1, ControlReplicationPolicyV1,
};
use tokio::sync::Notify;

/// Every node reports, and drains to, the same durable head, until its
/// data plane is silenced and reports nothing.
#[derive(Default)]
struct Head {
    silent: AtomicBool,
}

const HEAD: ControlFrontierPosition = ControlFrontierPosition {
    leadership_epoch: BASE,
    transaction_sequence: 10,
    history_incarnation: 1,
    history_hash: [3; 32],
    prepared_cutover: None,
    handed_off: false,
};

impl ControlFrontierSource for Head {
    fn frontier(&self) -> Option<ControlFrontierPosition> {
        (!self.silent.load(Ordering::Acquire)).then_some(HEAD)
    }
}

impl ControlDesignee for Head {
    fn drain(
        &self,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Option<ControlFrontierPosition>> + Send + '_>,
    > {
        Box::pin(async { Some(HEAD) })
    }

    fn step(
        &self,
        _: riffdb_storage_api::control_store::ControlClusterIdV1,
        _: riffdb_storage_api::control_store::ControlDesignatePrimaryV1,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send + '_>> {
        // The double has no store: its lineage is the designated one.
        Box::pin(async { true })
    }

    fn promote(
        &self,
        _: riffdb_storage_api::control_store::ControlClusterIdV1,
        _: riffdb_storage_api::control_store::ControlDesignatePrimaryV1,
        _: std::collections::BTreeMap<
            riffdb_storage_api::control_store::ControlNodeIdV1,
            riffdb_storage_api::control_store::ControlReportDigestInputV1,
        >,
        _: riffdb_replication::ControlPromotionInitiator,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send + '_>> {
        Box::pin(async { true })
    }
}

/// Waits for `plane`'s driver to designate in a term after `after`.
async fn designated_after(plane: &ControlPlane, after: u64) -> u64 {
    let mut attempts = plane.designation_attempts();
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Some((term, ControlDesignationAttempt::Designated)) =
                *attempts.borrow_and_update()
                && term > after
            {
                return term;
            }
            attempts.changed().await.unwrap();
        }
    })
    .await
    .expect("the driver designated")
}

type Lag = Option<(Option<ControlLogIdV1>, Option<ControlLogIdV1>)>;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lagging_transfer_target_admits_within_the_bound_and_the_old_leader_stays_closed() {
    let config = config();
    let net = Net::default();
    let mut nodes = (0..3).map(|_| Node::create()).collect::<Vec<_>>();
    let quorum = ControlReplicationPolicyV1 {
        mode: ControlAcknowledgementModeV1::Quorum,
        acknowledgement_count: 1,
        auto_failover: true,
    };
    form_group_with(
        &net,
        &mut nodes,
        config,
        ControlClusterInitV1 {
            policy: quorum,
            ..init()
        },
    )
    .await;
    let mut heads = (0..3)
        .map(|_| Arc::new(Head::default()))
        .collect::<Vec<_>>();
    for (node, head) in nodes.iter().zip(&heads) {
        node.plane().attach_frontier_source(head.clone());
        node.plane().start_designation(head.clone());
    }
    // Node 0 is the first primary from here, whichever node led.
    let primary = first_primary(&nodes).await;
    nodes.rotate_left(primary);
    heads.rotate_left(primary);
    let ids = nodes.iter().map(Node::id).collect::<Vec<_>>();
    let first = designated_after(nodes[0].plane(), 0).await;

    // The target misses one entry: appends to it are dropped while
    // heartbeats pass, so it lags the leader's log when the transfer
    // reaches it. The arrival hook records both applied positions then.
    net.drop_entries(ids[0], ids[2]);
    propose(nodes[0].plane(), membership(&[&ids], &ids))
        .await
        .unwrap();
    let lag: Arc<Mutex<Lag>> = Arc::default();
    let arrived = Arc::new(Notify::new());
    {
        let (lag, arrived, net_view) = (lag.clone(), arrived.clone(), net.clone());
        let (leader, target) = (ids[0], ids[2]);
        net.on_arrive(Arc::new(move |request| {
            if matches!(request.body, ControlRpc::TransferLeader(_))
                && request.header.target == target
            {
                let applied = |id| {
                    net_view
                        .plane(id)
                        .and_then(|plane| plane.applied().last_applied)
                };
                *lag.lock().unwrap_or_else(PoisonError::into_inner) =
                    Some((applied(target), applied(leader)));
                arrived.notify_one();
            }
        }));
    }

    // The old primary's data plane stops reporting, so the target is chosen
    // over it; with its report sealed the tie would send leadership back to
    // it as the latest designee (ADR-0402).
    heads[0].silent.store(true, Ordering::Release);
    let opened_before = nodes[0].authority.opens();
    let transferred = Instant::now();
    nodes[0].plane().transfer_leadership(ids[2]).await.unwrap();
    assert!(
        nodes[0].check().is_err(),
        "admission closed before the transfer"
    );
    // Any open of the old leader's cell from here on is a reopening.
    let opened_at_transfer = nodes[0].authority.opens();
    assert!(opened_at_transfer >= opened_before);
    tokio::time::timeout(Duration::from_secs(15), arrived.notified())
        .await
        .expect("the transfer reached the target");
    let (target_applied, leader_applied) = lag
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .expect("the arrival was recorded");
    assert!(
        target_applied < leader_applied,
        "the target lagged when the transfer arrived: {target_applied:?} < {leader_applied:?}"
    );
    net.pass_entries();

    // The target catches up within its wait, leads, and its driver
    // designates it.
    let term = designated_after(nodes[2].plane(), first).await;
    eventually("the new leader admits", || nodes[2].check().is_ok()).await;
    let first_admission = transferred.elapsed();
    assert!(term > first);
    assert_eq!(
        nodes[0].authority.opens(),
        opened_at_transfer,
        "the old leader's cell never reopened after the transfer"
    );
    assert!(nodes[0].check().is_err());
    // The target's wait for its log, its campaign, its designation and the
    // first credited round each fit inside one lease period.
    let bound = config.election_timeout_min + config.lease_duration * 2;
    assert!(
        first_admission < bound,
        "the new leader admitted {first_admission:?} after the transfer, bound {bound:?}"
    );
    for node in &mut nodes {
        node.stop(&net).await;
    }
}
