//! Deterministic simulated control-plane and replication-anchor networks.
//!
//! Delivers, delays, drops, duplicates, and reorders control RPCs across
//! simulated links, supports symmetric, asymmetric, isolated-leader, and
//! isolated-designee partitions, and folds every network decision into
//! [`SimExecutor`]'s `SIM-001` trace hash.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use riffdb_replication::ControlPlane;
use riffdb_replication::rpc::{
    ControlPeerIdentity, ControlPeerTransport, ControlRpcFuture, ControlRpcRequest,
    ControlTransportError,
};
use riffdb_service::{
    ReplicationAcknowledgementSink, ReplicationFailure, ReplicationFuture, ReplicationItem,
    ReplicationItemSource, ReplicationRequest, ReplicationSourcePort,
};
use riffdb_sim::SimExecutor;
use riffdb_storage_api::ChangelogFrameV3;
use riffdb_storage_api::control_store::{ControlMemberV1, ControlNodeIdV1};

const TAG_NET_SEND: u64 = 0x5201;
const TAG_NET_DROP: u64 = 0x5202;
const TAG_NET_DUP: u64 = 0x5203;
const TAG_NET_DELIVER: u64 = 0x5204;
const TAG_NET_PARTITION: u64 = 0x5205;

/// Per-node identity presented on inbound simulated control RPCs.
struct SimPeerIdentity {
    tls_identity: String,
}

impl ControlPeerIdentity for SimPeerIdentity {
    fn is_valid_for(&self, tls_identity: &str) -> bool {
        self.tls_identity == tls_identity
    }

    fn subject_name_accepts(&self, tls_identity: &str) -> bool {
        self.tls_identity == tls_identity
    }
}

/// Lightweight pure-std oneshot channel for single-threaded `SimExecutor` tasks.
struct OneshotState<T> {
    value: Option<T>,
    closed: bool,
    waker: Option<Waker>,
}

struct OneshotSender<T>(Arc<Mutex<OneshotState<T>>>);

impl<T> OneshotSender<T> {
    fn send(self, value: T) {
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        state.value = Some(value);
        state.closed = true;
        if let Some(waker) = state.waker.take() {
            drop(state);
            waker.wake();
        }
    }
}

impl<T> Drop for OneshotSender<T> {
    fn drop(&mut self) {
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if !state.closed {
            state.closed = true;
            if let Some(waker) = state.waker.take() {
                drop(state);
                waker.wake();
            }
        }
    }
}

struct OneshotReceiver<T>(Arc<Mutex<OneshotState<T>>>);

impl<T> Future for OneshotReceiver<T> {
    type Output = Option<T>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(value) = state.value.take() {
            return Poll::Ready(Some(value));
        }
        if state.closed {
            return Poll::Ready(None);
        }
        state.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

fn sim_oneshot<T>() -> (OneshotSender<T>, OneshotReceiver<T>) {
    let shared = Arc::new(Mutex::new(OneshotState {
        value: None,
        closed: false,
        waker: None,
    }));
    (OneshotSender(Arc::clone(&shared)), OneshotReceiver(shared))
}

/// Endpoint registered for a live simulated node.
#[derive(Clone)]
struct LivePeer {
    node_id: ControlNodeIdV1,
    tls_identity: String,
    plane: Arc<ControlPlane>,
}

/// Fault parameters controlling simulated delivery on the control network.
#[derive(Clone, Copy, Debug)]
pub(crate) struct NetworkFaultConfig {
    /// Minimum one-way latency in milliseconds.
    pub(crate) min_latency_ms: u64,
    /// Maximum extra jitter in milliseconds (enables natural reordering).
    pub(crate) jitter_ms: u64,
    /// Drop probability numerator out of 1000.
    pub(crate) drop_per_mille: u64,
    /// Duplicate delivery probability numerator out of 1000.
    pub(crate) duplicate_per_mille: u64,
}

impl Default for NetworkFaultConfig {
    fn default() -> Self {
        Self {
            min_latency_ms: 1,
            jitter_ms: 6,
            drop_per_mille: 0,
            duplicate_per_mille: 0,
        }
    }
}

struct NetInner {
    /// Endpoint address (`member.endpoint`) -> live peer.
    by_endpoint: BTreeMap<String, LivePeer>,
    /// Node ID -> live peer.
    by_node: BTreeMap<ControlNodeIdV1, LivePeer>,
    /// Blocked directed links `(from, to)`.
    blocked: BTreeSet<(ControlNodeIdV1, ControlNodeIdV1)>,
    /// Current delivery fault parameters.
    faults: NetworkFaultConfig,
    /// Total RPCs sent, dropped, duplicated (for fault coverage checks).
    pub(crate) sent: u64,
    pub(crate) dropped: u64,
    pub(crate) duplicated: u64,
}

/// Shared deterministic control-plane network connecting all simulated nodes.
#[derive(Clone)]
pub(crate) struct SimControlNetwork {
    exec: SimExecutor,
    inner: Arc<Mutex<NetInner>>,
}

impl SimControlNetwork {
    pub(crate) fn new(exec: SimExecutor, faults: NetworkFaultConfig) -> Self {
        Self {
            exec,
            inner: Arc::new(Mutex::new(NetInner {
                by_endpoint: BTreeMap::new(),
                by_node: BTreeMap::new(),
                blocked: BTreeSet::new(),
                faults,
                sent: 0,
                dropped: 0,
                duplicated: 0,
            })),
        }
    }

    pub(crate) fn register_peer(
        &self,
        node_id: ControlNodeIdV1,
        endpoint: String,
        tls_identity: String,
        plane: Arc<ControlPlane>,
    ) {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let peer = LivePeer {
            node_id,
            tls_identity,
            plane,
        };
        inner.by_endpoint.insert(endpoint, peer.clone());
        inner.by_node.insert(node_id, peer);
    }

    pub(crate) fn unregister_peer(&self, node_id: ControlNodeIdV1, endpoint: &str) {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        inner.by_endpoint.remove(endpoint);
        inner.by_node.remove(&node_id);
    }

    pub(crate) fn clear(&self) {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        inner.by_endpoint.clear();
        inner.by_node.clear();
        inner.blocked.clear();
    }

    pub(crate) fn set_faults(&self, faults: NetworkFaultConfig) {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        inner.faults = faults;
    }

    /// Blocks traffic in both directions between `left` and `right`.
    pub(crate) fn partition_symmetric(&self, left: &[ControlNodeIdV1], right: &[ControlNodeIdV1]) {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        for &a in left {
            for &b in right {
                inner.blocked.insert((a, b));
                inner.blocked.insert((b, a));
            }
        }
        self.exec
            .fold_event(TAG_NET_PARTITION, 1, left.len() as u64);
    }

    /// Blocks traffic only from `from` to `to` (asymmetric partition).
    pub(crate) fn partition_asymmetric(&self, from: ControlNodeIdV1, to: ControlNodeIdV1) {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        inner.blocked.insert((from, to));
        self.exec.fold_event(TAG_NET_PARTITION, 2, from.get());
    }

    /// Isolates a single node from every other node in `all`.
    pub(crate) fn isolate_node(&self, target: ControlNodeIdV1, all: &[ControlNodeIdV1]) {
        let others: Vec<ControlNodeIdV1> = all.iter().copied().filter(|&id| id != target).collect();
        self.partition_symmetric(&[target], &others);
    }

    /// Clears all link partitions and restores clean low-latency delivery.
    pub(crate) fn heal_all(&self) {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        inner.blocked.clear();
        inner.faults = NetworkFaultConfig {
            min_latency_ms: 1,
            jitter_ms: 2,
            drop_per_mille: 0,
            duplicate_per_mille: 0,
        };
        self.exec.fold_event(TAG_NET_PARTITION, 0, 0);
    }

    /// Creates a [`ControlPeerTransport`] view bound to `from_node`.
    pub(crate) fn transport_for(
        &self,
        from_node: ControlNodeIdV1,
        from_tls_identity: String,
    ) -> Arc<dyn ControlPeerTransport> {
        Arc::new(SimNodeTransport {
            net: self.clone(),
            from_node,
            from_tls_identity,
        })
    }

    fn is_blocked(&self, from: ControlNodeIdV1, to: ControlNodeIdV1) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .blocked
            .contains(&(from, to))
    }

    fn lookup_endpoint(&self, endpoint: &str) -> Option<LivePeer> {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .by_endpoint
            .get(endpoint)
            .cloned()
    }

    fn sample_delivery(&self) -> (NetworkFaultConfig, bool, bool, u64, u64) {
        let faults = self
            .inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .faults;
        let drop_roll = self.exec.next_below(1000);
        let dup_roll = self.exec.next_below(1000);
        let forward_jitter = if faults.jitter_ms > 0 {
            self.exec.next_below(faults.jitter_ms + 1)
        } else {
            0
        };
        let back_jitter = if faults.jitter_ms > 0 {
            self.exec.next_below(faults.jitter_ms + 1)
        } else {
            0
        };
        (
            faults,
            drop_roll < faults.drop_per_mille,
            dup_roll < faults.duplicate_per_mille,
            faults.min_latency_ms + forward_jitter,
            faults.min_latency_ms + back_jitter,
        )
    }
}

struct SimNodeTransport {
    net: SimControlNetwork,
    from_node: ControlNodeIdV1,
    from_tls_identity: String,
}

impl ControlPeerTransport for SimNodeTransport {
    fn call(
        &self,
        member: &ControlMemberV1,
        _others: &[String],
        request: ControlRpcRequest,
        timeout: Duration,
    ) -> ControlRpcFuture {
        let net = self.net.clone();
        let from_node = self.from_node;
        let from_tls = self.from_tls_identity.clone();
        let endpoint = member.endpoint.clone();
        let expected_tls = member.tls_identity.clone();

        Box::pin(async move {
            {
                let mut inner = net.inner.lock().unwrap_or_else(PoisonError::into_inner);
                inner.sent += 1;
            }
            let Some(target) = net.lookup_endpoint(&endpoint) else {
                net.exec.fold_event(TAG_NET_DROP, from_node.get(), 0);
                return Err(ControlTransportError::Unreachable);
            };
            if target.tls_identity != expected_tls {
                return Err(ControlTransportError::Unauthenticated);
            }
            let to_node = target.node_id;
            net.exec
                .fold_event(TAG_NET_SEND, from_node.get(), to_node.get());

            let (_faults, should_drop, should_dup, forward_ms, back_ms) = net.sample_delivery();
            if net.is_blocked(from_node, to_node) || should_drop {
                {
                    let mut inner = net.inner.lock().unwrap_or_else(PoisonError::into_inner);
                    inner.dropped += 1;
                }
                net.exec
                    .fold_event(TAG_NET_DROP, from_node.get(), to_node.get());
                return Err(ControlTransportError::Unreachable);
            }

            let forward_delay = Duration::from_millis(forward_ms);
            if forward_delay >= timeout {
                net.exec
                    .fold_event(TAG_NET_DROP, from_node.get(), to_node.get());
                return Err(ControlTransportError::Timeout);
            }
            net.exec.sleep_for(from_node.get(), forward_delay).await;

            // Re-check liveness and partition after in-flight delay.
            let Some(live_target) = net.lookup_endpoint(&endpoint) else {
                net.exec
                    .fold_event(TAG_NET_DROP, from_node.get(), to_node.get());
                return Err(ControlTransportError::Unreachable);
            };
            if net.is_blocked(from_node, to_node) {
                net.exec
                    .fold_event(TAG_NET_DROP, from_node.get(), to_node.get());
                return Err(ControlTransportError::Unreachable);
            }

            // Optional duplicate delivery of the same RPC to the target.
            if should_dup {
                {
                    let mut inner = net.inner.lock().unwrap_or_else(PoisonError::into_inner);
                    inner.duplicated += 1;
                }
                net.exec
                    .fold_event(TAG_NET_DUP, from_node.get(), to_node.get());
                let dup_req = request.clone();
                let dup_plane = Arc::clone(&live_target.plane);
                let dup_tls = from_tls.clone();
                let dup_exec = net.exec.clone();
                let dup_delay = Duration::from_millis(1 + net.exec.next_below(4));
                let (_h, aborted, finished) = riffdb_commit::seam_ports::SeamAbortHandle::new();
                let _ = net.exec.spawn_for_node(
                    to_node.get(),
                    Box::pin(async move {
                        dup_exec.sleep_for(to_node.get(), dup_delay).await;
                        let peer_id = SimPeerIdentity {
                            tls_identity: dup_tls,
                        };
                        let _ = dup_plane.handle(dup_req, &peer_id).await;
                    }),
                    aborted,
                    finished,
                );
            }

            // Execute target handler on target's own SimNodeKey so it polls inside
            // target's SeamPorts + VoteEpochGuard + SeamNodeState!
            let (tx, rx) = sim_oneshot();
            let req_plane = Arc::clone(&live_target.plane);
            let req_tls = from_tls;
            let (_h, aborted, finished) = riffdb_commit::seam_ports::SeamAbortHandle::new();
            let _ = net.exec.spawn_for_node(
                to_node.get(),
                Box::pin(async move {
                    let peer_id = SimPeerIdentity {
                        tls_identity: req_tls,
                    };
                    let res = req_plane.handle(request, &peer_id).await;
                    tx.send(res);
                }),
                aborted,
                finished,
            );

            let reply = match rx.await {
                Some(Ok(reply)) => reply,
                Some(Err(refusal)) => return Err(ControlTransportError::Refused(refusal)),
                None => return Err(ControlTransportError::Unreachable),
            };

            let back_delay = Duration::from_millis(back_ms);
            if forward_delay + back_delay >= timeout {
                return Err(ControlTransportError::Timeout);
            }
            net.exec.sleep_for(from_node.get(), back_delay).await;

            // Asymmetric partition check on the return path (to -> from).
            if net.is_blocked(to_node, from_node) {
                net.exec
                    .fold_event(TAG_NET_DROP, to_node.get(), from_node.get());
                return Err(ControlTransportError::Timeout);
            }
            net.exec
                .fold_event(TAG_NET_DELIVER, from_node.get(), to_node.get());
            Ok(reply)
        })
    }
}

/// Simulated `ReplicationSourcePort` that serves one real `Fork` (or
/// switchover) anchor frame to production
/// [`riffdb_server::seam_sim_bridge::try_cross_fork_anchor_sim`].
pub(crate) struct SimAnchorSourcePort {
    answer: Result<ChangelogFrameV3, ReplicationFailure>,
}

impl SimAnchorSourcePort {
    pub(crate) fn anchor(frame: ChangelogFrameV3) -> Self {
        Self { answer: Ok(frame) }
    }
}

struct SingleFrameStream {
    frame: Option<ChangelogFrameV3>,
}

impl ReplicationItemSource for SingleFrameStream {
    fn next_item(&mut self) -> ReplicationFuture<'_, Option<ReplicationItem>> {
        let next = self
            .frame
            .take()
            .and_then(|f| f.encode().ok())
            .map(|bytes| ReplicationItem::Frame(bytes.into()));
        Box::pin(async move { Ok(next) })
    }

    fn take_acknowledgements(&mut self) -> Option<Box<dyn ReplicationAcknowledgementSink>> {
        None
    }
}

impl ReplicationSourcePort for SimAnchorSourcePort {
    fn open(
        &self,
        _request: ReplicationRequest,
    ) -> ReplicationFuture<'_, Box<dyn ReplicationItemSource>> {
        let answer = self.answer.clone();
        Box::pin(async move {
            match answer {
                Ok(frame) => Ok(Box::new(SingleFrameStream { frame: Some(frame) })
                    as Box<dyn ReplicationItemSource>),
                Err(err) => Err(err),
            }
        })
    }
}
