//! ADR-0387 decisions 4, 6 and 9 (annex 4.2): the leader of each term ranks
//! sealed frontier reports and either transfers to a strictly better reporter
//! or drains and designates itself at its head, at the epoch base plus the
//! term of the designation's own log id.
// req: CPC-004, CPC-006, CPC-028

mod control_net;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use control_net::{BASE, Net, Node, config, eventually, first_primary, form_group_with, init};
use riffdb_replication::rpc::{ControlFrontierPosition, ControlFrontierSource};
use riffdb_replication::{ControlDesignee, ControlPlane};
use riffdb_storage_api::control_store::{
    ControlAcknowledgementModeV1, ControlDesignatePrimaryV1, ControlDesignationKindV1,
    ControlNodeIdV1, ControlReplicationPolicyV1, ControlReportDigestInputV1,
    control_reports_digest_v1,
};
use tokio::sync::{Semaphore, mpsc};

/// One node's data plane: its durable received frontier and its drain. A
/// held drain announces that it started and waits for the test to release
/// it, so the test observes the control state between drain and append.
#[derive(Default)]
struct DataPlane {
    head: Mutex<Option<ControlFrontierPosition>>,
    hold: Mutex<Option<(Arc<Semaphore>, mpsc::UnboundedSender<()>)>>,
    promoted: Mutex<
        Vec<(
            ControlDesignatePrimaryV1,
            BTreeMap<ControlNodeIdV1, ControlReportDigestInputV1>,
        )>,
    >,
}

impl DataPlane {
    fn set(&self, epoch: u64, sequence: u64, seed: u8) {
        *self.head.lock().unwrap_or_else(PoisonError::into_inner) = Some(ControlFrontierPosition {
            leadership_epoch: epoch,
            transaction_sequence: sequence,
            history_incarnation: 1,
            history_hash: [seed; 32],
            prepared_cutover: None,
            handed_off: false,
        });
    }

    fn head(&self) -> Option<ControlFrontierPosition> {
        *self.head.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Holds every later drain until `release` gets a permit; each drain
    /// that starts is announced on the returned receiver.
    fn hold(&self) -> (Arc<Semaphore>, mpsc::UnboundedReceiver<()>) {
        let release = Arc::new(Semaphore::new(0));
        let (started, receiver) = mpsc::unbounded_channel();
        *self.hold.lock().unwrap_or_else(PoisonError::into_inner) =
            Some((Arc::clone(&release), started));
        (release, receiver)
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
        let hold = self
            .hold
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        Box::pin(async move {
            if let Some((release, started)) = hold {
                let _ = started.send(());
                release.acquire().await.ok()?.forget();
            }
            self.head()
        })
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
        designation: ControlDesignatePrimaryV1,
        reports: BTreeMap<ControlNodeIdV1, ControlReportDigestInputV1>,
        initiator: riffdb_replication::ControlPromotionInitiator,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send + '_>> {
        // Only the driver promotes in these tests: no operator principal
        // reaches its designations.
        assert_eq!(
            initiator,
            riffdb_replication::ControlPromotionInitiator::ControlPlane
        );
        self.promoted
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((designation, reports));
        Box::pin(async { true })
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
    let mut data = (0..3)
        .map(|_| Arc::new(DataPlane::default()))
        .collect::<Vec<_>>();
    for plane in &data {
        plane.set(BASE, 10, 3);
    }
    for (node, plane) in nodes.iter().zip(&data) {
        attach(node.plane(), plane);
    }
    // The first leader has no designation yet: it designates itself. From
    // here node 0 is that primary, node 1 the quorum holder and node 2 the
    // stale voter, whichever node led.
    let primary = first_primary(&nodes).await;
    nodes.rotate_left(primary);
    data.rotate_left(primary);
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
    let (release, mut started) = data[1].hold();
    nodes[0].stop(&net).await;

    // U11, by order: while node 1's drain runs, nothing of its term is
    // appended; its designation follows the drain's return.
    tokio::time::timeout(std::time::Duration::from_secs(15), started.recv())
        .await
        .expect("node 1 drains")
        .unwrap();
    let during = nodes[1].plane().applied();
    assert_eq!(during.designation.unwrap().node_id, nodes[0].id());
    assert_eq!(during.designation_chain.len(), 1);
    // Later drains, should a retry need one, pass.
    release.add_permits(64);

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
    // The digest covers exactly the two sealed reports the ranking used,
    // in node-id order, each read under a vote of the designation's term.
    let used = [(1, &data[1]), (2, &data[2])]
        .into_iter()
        .map(|(index, plane)| {
            let position = plane.head().unwrap();
            (
                nodes[index].id(),
                ControlReportDigestInputV1 {
                    vote_term: term,
                    leadership_epoch: position.leadership_epoch,
                    transaction_sequence: position.transaction_sequence,
                    history_incarnation: position.history_incarnation,
                    history_hash: position.history_hash,
                    prepared_cutover: None,
                    handed_off: false,
                },
            )
        })
        .collect::<BTreeMap<_, _>>();
    assert_eq!(designation.reports_digest, control_reports_digest_v1(&used));
    // ADR-0405 decision 5: the designee's driver hands its applied Fork and
    // exactly the reports it ranked to its own promotion, once.
    assert_eq!(
        *data[1]
            .promoted
            .lock()
            .unwrap_or_else(PoisonError::into_inner),
        vec![(designation, used)]
    );
    assert!(
        data[2]
            .promoted
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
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

/// Waits for the first survivor-led term after `after` whose attempt did
/// something, by the driver's own per-term outcomes.
async fn first_outcome(
    planes: &[&ControlPlane],
    after: u64,
) -> (u64, riffdb_replication::ControlDesignationAttempt) {
    use riffdb_replication::ControlDesignationAttempt;
    let mut receivers = planes
        .iter()
        .map(|plane| plane.designation_attempts())
        .collect::<Vec<_>>();
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        loop {
            for receiver in &mut receivers {
                if let Some((term, attempt)) = *receiver.borrow_and_update()
                    && term > after
                    && attempt != ControlDesignationAttempt::Idle
                {
                    return (term, attempt);
                }
            }
            let changes = receivers
                .iter_mut()
                .map(|receiver| Box::pin(receiver.changed()))
                .collect::<Vec<_>>();
            let _ = futures_select_any(changes).await;
        }
    })
    .await
    .expect("a survivor's driver acted")
}

/// Resolves when any of `futures` does.
async fn futures_select_any<F: std::future::Future + Unpin>(futures: Vec<F>) {
    let mut futures = futures;
    std::future::poll_fn(move |cx| {
        for future in &mut futures {
            if std::pin::Pin::new(future).poll(cx).is_ready() {
                return std::task::Poll::Ready(());
            }
        }
        std::task::Poll::Pending
    })
    .await;
}

fn quorum_auto() -> ControlReplicationPolicyV1 {
    ControlReplicationPolicyV1 {
        mode: ControlAcknowledgementModeV1::Quorum,
        acknowledgement_count: 1,
        auto_failover: true,
    }
}

/// Starts three voters under `policy`, each reporting (BASE, 10), and waits
/// for the first designation; the returned nodes and data planes start with
/// the first primary's.
async fn three_designated(
    net: &Net,
    policy: ControlReplicationPolicyV1,
) -> (Vec<Node>, Vec<Arc<DataPlane>>, u64) {
    let mut nodes = (0..3).map(|_| Node::create()).collect::<Vec<_>>();
    form_group_with(net, &mut nodes, config(), init_with(policy)).await;
    let mut data = (0..3)
        .map(|_| Arc::new(DataPlane::default()))
        .collect::<Vec<_>>();
    for plane in &data {
        plane.set(BASE, 10, 3);
    }
    for (node, plane) in nodes.iter().zip(&data) {
        attach(node.plane(), plane);
    }
    // Node 0 is the first primary from here, whichever node led.
    let primary = first_primary(&nodes).await;
    nodes.rotate_left(primary);
    data.rotate_left(primary);
    let epoch = nodes[0].plane().applied().designation.unwrap().epoch.get();
    (nodes, data, epoch)
}

/// Node 0 hands leadership to node 1 and takes it back in a new term, where
/// it continues its own lineage at its head. A leader cannot start a term of
/// its own, so the test drives both transfers once node 1's driver acted.
async fn continue_in_a_new_term(nodes: &[Node], epoch: u64) -> u64 {
    let mut attempts = nodes[1].plane().designation_attempts();
    nodes[0]
        .plane()
        .transfer_leadership(nodes[1].id())
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        while attempts.borrow_and_update().is_none() {
            attempts.changed().await.unwrap();
        }
    })
    .await
    .expect("node 1's driver acted in its term");
    let _ = nodes[1].plane().transfer_leadership(nodes[0].id()).await;
    eventually("the primary continues in a new term", || {
        nodes[0]
            .plane()
            .applied()
            .designation
            .is_some_and(|designation| {
                designation.epoch.get() > epoch && designation.node_id == nodes[0].id()
            })
            && nodes[0].check().is_ok()
    })
    .await;
    let continued = nodes[0].plane().applied().designation.unwrap();
    assert_eq!(continued.kind, ControlDesignationKindV1::Continue);
    continued.epoch.get()
}

/// Review D3 and T1, as ADR-0408 restates them: reports below the latest
/// anchor's epoch rank by (epoch, sequence), and the automatic `Fork` check
/// walks the designation chain. The primary designated at e_a wrote (e_a, 1)
/// alone and continued at e_b anchored there; its survivors hold (BASE, 10),
/// e_a's own anchor, and (BASE, 40), beyond that anchor at its epoch, as a
/// deposed BASE primary's head is. The higher pair is designated by `Fork`
/// at its own head, which discards only epochs designated under quorum.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn survivors_on_an_older_anchor_designate_the_higher_pair_through_the_chain() {
    let net = Net::default();
    let (mut nodes, data, e_a) = three_designated(&net, quorum_auto()).await;
    data[0].set(e_a, 1, 0xa1);
    let e_b = continue_in_a_new_term(&nodes, e_a).await;
    let anchored = nodes[0].plane().applied().designation.unwrap().anchor;
    assert_eq!(
        (anchored.leadership_epoch, anchored.transaction_sequence),
        (e_a, 1)
    );
    data[2].set(BASE, 40, 0x40);
    let term_b = nodes[0].plane().applied().designation_log_id.unwrap().term;
    nodes[0].stop(&net).await;

    let (_, attempt) = first_outcome(&[nodes[1].plane(), nodes[2].plane()], term_b).await;
    assert_ne!(
        attempt,
        riffdb_replication::ControlDesignationAttempt::Failed,
        "the survivors rank and fork automatically"
    );
    eventually("node 2 is designated and admits", || {
        nodes[2]
            .plane()
            .applied()
            .designation
            .is_some_and(|designation| {
                designation.node_id == nodes[2].id() && designation.epoch.get() > e_b
            })
            && nodes[2].check().is_ok()
    })
    .await;
    let designation = nodes[2].plane().applied().designation.unwrap();
    assert_eq!(designation.kind, ControlDesignationKindV1::Fork);
    assert_eq!(
        (
            designation.anchor.leadership_epoch,
            designation.anchor.transaction_sequence
        ),
        (BASE, 40)
    );
    assert!(
        nodes[1].check().is_err(),
        "the lower report's voter never admits"
    );
    for node in &mut nodes {
        node.stop(&net).await;
    }
}

/// Review D1: an epoch designated under local acknowledgement is never
/// discarded by an automatic Fork. e_a is designated under local
/// acknowledgement and the primary releases to (e_a, 100) while node 1 holds
/// (e_a, 80); the policy becomes quorum with automatic failover and the
/// primary continues at e_b anchored at (e_a, 100); then it dies. Forking to
/// node 1 would discard 81..100, released under local acknowledgement: the
/// designation is left to an operator.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_automatic_fork_never_discards_an_epoch_designated_under_local_acknowledgement() {
    let local = ControlReplicationPolicyV1 {
        mode: ControlAcknowledgementModeV1::Local,
        acknowledgement_count: 0,
        auto_failover: false,
    };
    let net = Net::default();
    let (mut nodes, data, e_a) = three_designated(&net, local).await;
    data[0].set(e_a, 100, 0xa0);
    data[1].set(e_a, 80, 0x80);
    nodes[0]
        .plane()
        .propose_policy(quorum_auto())
        .await
        .unwrap();
    let e_b = continue_in_a_new_term(&nodes, e_a).await;
    let continued = nodes[0].plane().applied().designation.unwrap();
    assert_eq!(continued.policy, quorum_auto());
    assert_eq!(continued.anchor.transaction_sequence, 100);
    let term_b = nodes[0].plane().applied().designation_log_id.unwrap().term;
    nodes[0].stop(&net).await;

    // A leader behind the best reporter first transfers to it (decision
    // 6(c), ADR-0387 Amendment 3 item 4), which then leaves it to an
    // operator.
    let mut after = term_b;
    let attempt = loop {
        let (term, attempt) = first_outcome(&[nodes[1].plane(), nodes[2].plane()], after).await;
        if attempt != riffdb_replication::ControlDesignationAttempt::Transferred {
            break attempt;
        }
        after = term;
    };
    assert_eq!(
        attempt,
        riffdb_replication::ControlDesignationAttempt::Operator,
        "a Fork to (e_a, 80) would discard (e_a, 81..100), released under local acknowledgement"
    );
    for node in &nodes[1..] {
        let latest = node.plane().applied().designation.unwrap();
        assert_eq!(latest.node_id, nodes[0].id());
        assert_eq!(latest.epoch.get(), e_b);
    }
    for node in &mut nodes {
        node.stop(&net).await;
    }
}

/// Review D2: a new leader reads applied control state only after applying
/// its own term's first entry. The primary's designation commits on the
/// primary, but the round that would tell the followers so is lost with it;
/// the followers hold the entry unapplied. The next leader must see that
/// designation once its own blank commits, and so fork from it, never
/// continue as if no primary had been designated.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_leader_reads_the_designation_chain_only_after_applying_its_own_term() {
    let net = Net::default();
    let mut nodes = (0..3).map(|_| Node::create()).collect::<Vec<_>>();
    form_group_with(&net, &mut nodes, config(), init_with(quorum_auto())).await;
    let data = (0..3)
        .map(|_| Arc::new(DataPlane::default()))
        .collect::<Vec<_>>();
    for plane in &data {
        plane.set(BASE, 10, 3);
    }
    let ids = nodes.iter().map(Node::id).collect::<Vec<_>>();
    let next = nodes[0].plane().applied().last_applied.unwrap().index + 1;
    // The first append that tells a follower the designation committed is
    // the primary's last: the primary is cut off as it hands it over.
    let cut = net.clone();
    net.on_send(Arc::new(move |request| {
        if let riffdb_replication::rpc::ControlRpc::Append(append) = &request.body
            && request.header.sender == ids[0]
            && append
                .leader_commit
                .is_some_and(|commit| commit.index >= next)
        {
            cut.partition(ids[0], ids[1]);
            cut.partition(ids[0], ids[2]);
        }
    }));
    let designated = nodes[0]
        .plane()
        .designate(control_net::designation())
        .await
        .unwrap();
    for (node, plane) in nodes.iter().zip(&data).skip(1) {
        assert!(
            node.plane().applied().designation.is_none(),
            "the follower has not applied the designation"
        );
        attach(node.plane(), plane);
    }
    nodes[0].stop(&net).await;

    eventually("a survivor is designated and admits", || {
        nodes[1..].iter().any(|node| {
            node.plane()
                .applied()
                .designation
                .is_some_and(|designation| designation.node_id == node.id())
                && node.check().is_ok()
        })
    })
    .await;
    let designee = nodes[1..]
        .iter()
        .find(|node| node.check().is_ok())
        .expect("a survivor admits");
    let applied = designee.plane().applied();
    let designation = applied.designation.unwrap();
    assert_eq!(designation.node_id, designee.id());
    assert_eq!(
        designation.kind,
        ControlDesignationKindV1::Fork,
        "the new primary forks from the lost primary's designation"
    );
    assert_eq!(applied.designation_chain.len(), 2);
    assert_eq!(applied.designation_chain[0].epoch, designated);
    assert_eq!(applied.refused_entries, 0);
    for node in &mut nodes {
        node.stop(&net).await;
    }
}

/// Review D4: a designation is appended only in the term its reports were
/// sealed for. Node 0 collects in its first term and drains; meanwhile
/// leadership moves to node 1 and back, so node 0 leads a later term when
/// its drain returns. It must collect again in that term, and its digest
/// covers reports sealed for the term the designation is appended in.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_designation_is_appended_only_in_the_term_its_reports_were_sealed_for() {
    let net = Net::default();
    let mut nodes = (0..3).map(|_| Node::create()).collect::<Vec<_>>();
    form_group_with(&net, &mut nodes, config(), init_with(quorum_auto())).await;
    let data = (0..3)
        .map(|_| Arc::new(DataPlane::default()))
        .collect::<Vec<_>>();
    for plane in &data {
        plane.set(BASE, 10, 3);
    }
    let (release_0, mut started_0) = data[0].hold();
    let (release_1, mut started_1) = data[1].hold();
    for (node, plane) in nodes.iter().zip(&data) {
        attach(node.plane(), plane);
    }
    let wait = std::time::Duration::from_secs(15);
    tokio::time::timeout(wait, started_0.recv())
        .await
        .expect("node 0 drains in its first term")
        .unwrap();
    nodes[0]
        .plane()
        .transfer_leadership(nodes[1].id())
        .await
        .unwrap();
    tokio::time::timeout(wait, started_1.recv())
        .await
        .expect("node 1 drains in its term")
        .unwrap();
    nodes[1]
        .plane()
        .transfer_leadership(nodes[0].id())
        .await
        .unwrap();
    eventually("node 0 leads again", || nodes[0].plane().is_leader()).await;
    release_0.add_permits(2);

    eventually("node 0 is designated and admits", || {
        nodes[0]
            .plane()
            .applied()
            .designation
            .is_some_and(|designation| designation.node_id == nodes[0].id())
            && nodes[0].check().is_ok()
    })
    .await;
    let applied = nodes[0].plane().applied();
    let term = applied.designation_log_id.unwrap().term;
    let designation = applied.designation.unwrap();
    assert_eq!(designation.epoch.get(), BASE + term);
    let sealed = nodes
        .iter()
        .map(|node| {
            (
                node.id(),
                ControlReportDigestInputV1 {
                    vote_term: term,
                    leadership_epoch: BASE,
                    transaction_sequence: 10,
                    history_incarnation: 1,
                    history_hash: [3; 32],
                    prepared_cutover: None,
                    handed_off: false,
                },
            )
        })
        .collect::<BTreeMap<_, _>>();
    assert_eq!(
        designation.reports_digest,
        control_reports_digest_v1(&sealed),
        "the digest names reports sealed for the designation's own term"
    );
    release_1.add_permits(1);
    for node in &mut nodes {
        node.stop(&net).await;
    }
}

fn local() -> ControlReplicationPolicyV1 {
    ControlReplicationPolicyV1 {
        mode: ControlAcknowledgementModeV1::Local,
        acknowledgement_count: 0,
        auto_failover: false,
    }
}

/// ADR-0402: leadership leaves the primary while every head is equal. The
/// new leader ties with the latest designee, transfers to it once, and the
/// primary continues its own incarnation in the new term: no `Operator`
/// outcome and no `Fork`, under `policy`.
async fn a_leadership_blip_with_equal_heads_keeps_the_primary(policy: ControlReplicationPolicyV1) {
    let net = Net::default();
    let (mut nodes, _data, epoch) = three_designated(&net, policy).await;
    let term = nodes[0].plane().applied().designation_log_id.unwrap().term;
    nodes[0]
        .plane()
        .transfer_leadership(nodes[1].id())
        .await
        .unwrap();
    let (_, attempt) = first_outcome(&[nodes[1].plane(), nodes[2].plane()], term).await;
    assert_eq!(
        attempt,
        riffdb_replication::ControlDesignationAttempt::Transferred,
        "the tied leader hands leadership to the latest designee"
    );
    eventually("the primary continues in a new term", || {
        nodes[0]
            .plane()
            .applied()
            .designation
            .is_some_and(|designation| {
                designation.epoch.get() > epoch && designation.node_id == nodes[0].id()
            })
            && nodes[0].check().is_ok()
    })
    .await;
    let continued = nodes[0].plane().applied().designation.unwrap();
    assert_eq!(continued.kind, ControlDesignationKindV1::Continue);
    let chain = nodes[0].plane().applied().designation_chain;
    assert!(
        chain.iter().all(|link| link.node_id == nodes[0].id()),
        "no other node was designated: {chain:?}"
    );
    for node in &mut nodes {
        node.stop(&net).await;
    }
}

// req: CPC-004, CPC-006
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leadership_blip_under_local_acknowledgement_keeps_the_primary_by_continue() {
    a_leadership_blip_with_equal_heads_keeps_the_primary(local()).await;
}

// req: CPC-004, CPC-006
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leadership_blip_under_quorum_failover_keeps_the_incarnation() {
    a_leadership_blip_with_equal_heads_keeps_the_primary(quorum_auto()).await;
}

/// ADR-0402 decision 3: with the latest designee dead, survivors that tie
/// with its last report still leave the designation to an operator under
/// local acknowledgement.
// req: CPC-004, CPC-006
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dead_latest_designee_still_leaves_a_local_fork_to_an_operator() {
    let net = Net::default();
    let (mut nodes, _data, epoch) = three_designated(&net, local()).await;
    let term = nodes[0].plane().applied().designation_log_id.unwrap().term;
    nodes[0].stop(&net).await;
    let (_, attempt) = first_outcome(&[nodes[1].plane(), nodes[2].plane()], term).await;
    assert_eq!(
        attempt,
        riffdb_replication::ControlDesignationAttempt::Operator
    );
    for node in &nodes[1..] {
        let latest = node.plane().applied().designation.unwrap();
        assert_eq!(latest.node_id, nodes[0].id());
        assert_eq!(latest.epoch.get(), epoch);
    }
    for node in &mut nodes {
        node.stop(&net).await;
    }
}

/// WP-1034 / ADR-0387: an operator promotion that takes its serving follower
/// generation offline for longer than `lease_duration` must not be handed over
/// by `hand_over_unserved()` while promotion is still in flight.
// req: REP-005
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_operator_promotion_taking_its_generation_offline_is_not_handed_over_while_in_flight() {
    use riffdb_replication::ControlPromotionInitiator;
    use riffdb_storage_api::AuditPrincipalV1;
    use riffdb_types::{ActorId, ActorKind, CapabilityId, ServiceIngressKindV1};
    use std::num::NonZeroU64;

    struct OfflinePromoteDesignee {
        data: Arc<DataPlane>,
        plane: Mutex<Option<Arc<ControlPlane>>>,
        vote: Arc<riffdb_commit::ControlVoteCell>,
        release: Arc<Semaphore>,
        entered: mpsc::UnboundedSender<u64>,
    }

    impl ControlFrontierSource for OfflinePromoteDesignee {
        fn frontier(&self) -> Option<ControlFrontierPosition> {
            self.data.head()
        }
    }

    impl ControlDesignee for OfflinePromoteDesignee {
        fn drain(
            &self,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Option<ControlFrontierPosition>> + Send + '_>,
        > {
            self.data.drain()
        }

        fn step(
            &self,
            cluster: riffdb_storage_api::control_store::ControlClusterIdV1,
            designation: ControlDesignatePrimaryV1,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send + '_>> {
            self.data.step(cluster, designation)
        }

        fn promote(
            &self,
            _: riffdb_storage_api::control_store::ControlClusterIdV1,
            designation: ControlDesignatePrimaryV1,
            reports: BTreeMap<ControlNodeIdV1, ControlReportDigestInputV1>,
            _: ControlPromotionInitiator,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send + '_>> {
            let plane = self
                .plane
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            let vote = Arc::clone(&self.vote);
            let release = Arc::clone(&self.release);
            let entered = self.entered.clone();
            let data = Arc::clone(&self.data);
            Box::pin(async move {
                // Mirror `daemon_promotion_designated::take_offline`: dropping
                // the follower generation's binding marks the node unserved.
                if let Some(plane) = plane.as_ref() {
                    plane.set_generation_serving(false);
                }
                let _ = entered.send(designation.epoch.get());
                if release.acquire().await.is_err() {
                    return false;
                }
                // Mirror `freeze_for_designation`: a moved persisted vote
                // refuses the promotion (`VoteMoved`).
                if vote.epoch() != Some(designation.epoch) {
                    return false;
                }
                if let Some(plane) = plane.as_ref() {
                    plane.set_generation_serving(true);
                }
                data.promoted
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push((designation, reports));
                true
            })
        }
    }

    let net = Net::default();
    let cfg = config();
    let mut nodes = (0..3).map(|_| Node::create()).collect::<Vec<_>>();
    form_group_with(&net, &mut nodes, cfg, init_with(local())).await;
    let mut data = (0..3)
        .map(|_| Arc::new(DataPlane::default()))
        .collect::<Vec<_>>();
    for plane in &data {
        plane.set(BASE, 10, 3);
    }
    let mut designees = Vec::with_capacity(3);
    let mut entered_rx = Vec::with_capacity(3);
    let mut releases = Vec::with_capacity(3);
    for (node, plane_data) in nodes.iter().zip(&data) {
        let release = Arc::new(Semaphore::new(0));
        let (tx, rx) = mpsc::unbounded_channel();
        let designee = Arc::new(OfflinePromoteDesignee {
            data: Arc::clone(plane_data),
            plane: Mutex::new(net.plane(node.id())),
            vote: node.vote.clone(),
            release: Arc::clone(&release),
            entered: tx,
        });
        node.plane().attach_frontier_source(designee.clone());
        node.plane().start_designation(designee.clone());
        designees.push(designee);
        entered_rx.push(rx);
        releases.push(release);
    }

    let primary = first_primary(&nodes).await;
    nodes.rotate_left(primary);
    data.rotate_left(primary);
    designees.rotate_left(primary);
    entered_rx.rotate_left(primary);
    releases.rotate_left(primary);

    let first_term = nodes[0].plane().applied().designation_log_id.unwrap().term;
    let first_epoch = nodes[0].plane().applied().designation.unwrap().epoch.get();
    for plane in &data {
        plane.set(first_epoch, 11, 4);
    }
    // Release node 0's extra Arc<ControlPlane> before stopping it.
    *designees[0]
        .plane
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = None;
    nodes[0].stop(&net).await;

    let (_, attempt) = first_outcome(&[nodes[1].plane(), nodes[2].plane()], first_term).await;
    assert_eq!(
        attempt,
        riffdb_replication::ControlDesignationAttempt::Operator
    );
    let leader_idx = if nodes[1].plane().is_leader() { 1 } else { 2 };
    let leader_id = nodes[leader_idx].id();
    let leader_plane = net.plane(leader_id).expect("leader plane");

    let operator = ControlPromotionInitiator::Operator {
        principal: AuditPrincipalV1::new(
            ActorId::new("wp1034-operator").unwrap(),
            ActorKind::Human,
            CapabilityId::from_unix_milliseconds_and_random(9, [0x44; 10]).unwrap(),
            NonZeroU64::MIN,
        ),
        ingress: ServiceIngressKindV1::Grpc,
    };
    let promote_task =
        tokio::spawn(async move { leader_plane.promote(leader_id, true, operator).await });

    // Wait on the explicit barrier until `promote()` has called `set_serving(false)`.
    let designated_epoch = tokio::time::timeout(
        std::time::Duration::from_secs(15),
        entered_rx[leader_idx].recv(),
    )
    .await
    .expect("operator promotion reached offline phase")
    .expect("channel open");

    // Hold past `lease_duration` + multiple `driver::run` ticks so
    // `hand_over_unserved()` is guaranteed to run while promotion is offline.
    // This is a bounded negative-property window (proving no handover occurs).
    tokio::time::sleep(cfg.lease_duration * 2 + cfg.election_timeout_min).await;

    releases[leader_idx].add_permits(1);
    let outcome = promote_task.await.expect("promote task joined");
    assert_eq!(
        outcome,
        Ok(()),
        "operator promotion must not be aborted by hand_over_unserved while offline"
    );
    assert_eq!(
        nodes[leader_idx]
            .vote
            .epoch()
            .map(riffdb_types::LeadershipEpochV1::get),
        Some(designated_epoch),
        "leader's vote stayed at its designated epoch"
    );
    assert!(
        nodes[leader_idx].plane().is_leader(),
        "leader retained leadership across offline promotion"
    );

    // Positive control: once promotion is NOT in flight, a genuinely unserved
    // leader still hands leadership over after `lease_duration` (ADR-0393
    // Amendment 1 decision 6(d)).
    let other_idx = 3 - leader_idx;
    nodes[leader_idx].plane().set_generation_serving(false);
    eventually("unserved leader hands over when not promoting", || {
        nodes[other_idx]
            .plane
            .as_ref()
            .is_some_and(|plane| plane.is_leader())
    })
    .await;

    for designee in &designees {
        *designee
            .plane
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = None;
    }
    for node in &mut nodes {
        node.stop(&net).await;
    }
}

/// Proves that holding [`riffdb_replication::OfflineMaintenanceGuard`] on the
/// leader suppresses `hand_over_unserved` while the data generation is
/// intentionally offline past `lease_duration`, and that dropping the guard
/// while still unserved (e.g., on failure/quarantine) immediately restores
/// ADR-0393 Amendment 1 decision 6(d) handover.
// req: CQA-017, REP-006
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn offline_maintenance_guard_suppresses_handover_until_dropped() {
    let net = Net::default();
    let cfg = config();
    let mut nodes = (0..3).map(|_| Node::create()).collect::<Vec<_>>();
    form_group_with(&net, &mut nodes, cfg, init_with(quorum_auto())).await;
    let mut data = (0..3)
        .map(|_| Arc::new(DataPlane::default()))
        .collect::<Vec<_>>();
    for plane in &data {
        plane.set(BASE, 10, 3);
    }
    for (node, plane_data) in nodes.iter().zip(&data) {
        node.plane().attach_frontier_source(plane_data.clone());
        node.plane().start_designation(plane_data.clone());
    }

    let primary = first_primary(&nodes).await;
    nodes.rotate_left(primary);
    data.rotate_left(primary);
    let initial_term = nodes[0].plane().applied().designation_log_id.unwrap().term;

    // Hold the offline maintenance guard before taking the leader's generation
    // offline, and wait well past `lease_duration`: leadership must stay on
    // node 0 without starting a new term.
    let guard = nodes[0].plane().begin_offline_maintenance();
    nodes[0].plane().set_generation_serving(false);
    tokio::time::sleep(cfg.lease_duration * 2 + cfg.election_timeout_min).await;
    assert!(
        nodes[0].plane().is_leader(),
        "leader must retain leadership while OfflineMaintenanceGuard is held"
    );
    assert_eq!(
        nodes[0].plane().applied().designation_log_id.unwrap().term,
        initial_term,
        "term must not advance while OfflineMaintenanceGuard is held"
    );

    // Positive control: dropping the guard while no generation serves (as on
    // quarantine after an offline failure) restores ADR-0393 Amendment 1
    // decision 6(d) handover to another voter.
    drop(guard);
    eventually(
        "unserved leader hands over after offline guard drops",
        || {
            nodes[1..]
                .iter()
                .any(|node| node.plane.as_ref().is_some_and(|plane| plane.is_leader()))
        },
    )
    .await;

    for node in &mut nodes {
        node.stop(&net).await;
    }
}

/// Regression for a live switchover race: when the target voter wins the new
/// term with the third voter and sends `FrontierReport { term }` to the former
/// primary before that former primary has persisted the new term's vote, the
/// former primary answers with a stale `vote_term < term`. Dropping that live
/// voter's report without retrying loses `handed_off == true`, hanging a
/// switchover out of a `Local`-designated epoch at `Attempt::Operator` (or
/// turning a lossless `Continue` switchover under `Quorum` into a `Fork`).
// req: CPC-004, CPC-028
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn switchover_retries_live_voter_whose_frontier_report_raced_ahead_of_new_term_vote() {
    use riffdb_replication::rpc::ControlRpc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::sync::Notify;

    let net = Net::default();
    let cfg = config();
    let mut nodes = (0..3).map(|_| Node::create()).collect::<Vec<_>>();
    // Initial designation is under `Local` policy (exact `cluster init` setup).
    form_group_with(&net, &mut nodes, cfg, init()).await;
    let mut data = (0..3)
        .map(|_| Arc::new(DataPlane::default()))
        .collect::<Vec<_>>();
    for plane in &data {
        plane.set(BASE, 10, 7);
    }
    for (node, plane_data) in nodes.iter().zip(&data) {
        node.plane().attach_frontier_source(plane_data.clone());
        node.plane().start_designation(plane_data.clone());
    }

    let primary = first_primary(&nodes).await;
    nodes.rotate_left(primary);
    data.rotate_left(primary);
    let initial = nodes[0].plane().applied().designation.expect("initial");
    let initial_term = nodes[0].plane().applied().designation_log_id.unwrap().term;
    assert_eq!(initial.node_id, nodes[0].id());

    // Raise policy to Quorum + auto_failover (while epoch 2 remains Local-designated).
    nodes[0]
        .plane()
        .change_policy(quorum_auto())
        .await
        .expect("change_policy");

    // Record durable handoff at the shared head on the former primary (`nodes[0]`).
    for (idx, plane) in data.iter().enumerate() {
        *plane.head.lock().unwrap_or_else(PoisonError::into_inner) =
            Some(ControlFrontierPosition {
                leadership_epoch: initial.epoch.get(),
                transaction_sequence: 10,
                history_incarnation: 1,
                history_hash: [7; 32],
                prepared_cutover: None,
                handed_off: idx == 0,
            });
    }

    // Deterministically force `FrontierReport { term > initial_term }` to reach
    // `nodes[0]` before any `Vote` or `Append` of the new term reaches `nodes[0]`:
    // `nodes[1]` wins the new term with `nodes[2]`, applies its blank entry, and
    // asks `nodes[0]` for a frontier report while `nodes[0]` still holds
    // `vote_term == initial_term`. Once that first stale `FrontierReport` arrives,
    // release the gate so `nodes[0]` receives the new term's `Vote`/`Append`.
    let old_primary = nodes[0].id();
    let released = Arc::new(AtomicBool::new(false));
    let notify = Arc::new(Notify::new());
    let rel_hook = Arc::clone(&released);
    let notify_hook = Arc::clone(&notify);
    net.set_gate(Some(Arc::new(move |req| {
        let to = req.header.target;
        let is_new_term_seal = to == old_primary
            && match &req.body {
                ControlRpc::Vote(v) | ControlRpc::PreVote(v) => v.vote.term > initial_term,
                ControlRpc::Append(a) => a.vote.term > initial_term,
                ControlRpc::InstallSnapshot(s) => s.vote.term > initial_term,
                _ => false,
            };
        let is_new_term_frontier = to == old_primary
            && matches!(req.body, ControlRpc::FrontierReport { term } if term > initial_term);
        let rel = Arc::clone(&rel_hook);
        let notify = Arc::clone(&notify_hook);
        Box::pin(async move {
            if is_new_term_frontier {
                // Let the first stale FrontierReport pass immediately, then
                // release the held Vote/Append right after.
                tokio::spawn(async move {
                    tokio::task::yield_now().await;
                    rel.store(true, Ordering::SeqCst);
                    notify.notify_waiters();
                });
                return;
            }
            if is_new_term_seal {
                while !rel.load(Ordering::SeqCst) {
                    notify.notified().await;
                }
            }
        })
    })));

    nodes[0]
        .plane()
        .transfer_to(nodes[1].id())
        .await
        .expect("transfer leadership to target");

    eventually(
        "target designates itself Continue after retrying stale frontier report",
        || {
            nodes[1].plane().applied().designation.is_some_and(|d| {
                d.node_id == nodes[1].id()
                    && d.epoch > initial.epoch
                    && d.kind == ControlDesignationKindV1::Continue
            })
        },
    )
    .await;

    net.set_gate(None);
    for node in &mut nodes {
        node.stop(&net).await;
    }
}
