//! Decision 3 seam-port implementations over [`SimExecutor`].
//!
//! Each simulated node gets its own [`SeamPorts`] bundle, [`VoteEpochGuard`]
//! source, and [`SeamNodeState`]. Entering the node's scope ensures every
//! `Future::poll` and direct seam call runs with that node's exact clock,
//! timers, executor, entropy, persisted-vote epoch, and control-plane host state.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use riffdb_commit::seam_ports::{
    SeamAbortHandle, SeamClock, SeamEntropy, SeamEntropyError, SeamInstant, SeamPorts, SeamRuntime,
    enter_seam_ports,
};
use riffdb_commit::{AuthorityInstant, ControlLeaseClock};
use riffdb_server::seam_node_state::{SeamNodeState, enter as enter_node_state};
use riffdb_sim::{NodeScopeEnter, SimExecutor, SimNodeKey};
use riffdb_storage_redb::enter_vote_epoch_source;
use riffdb_types::LeadershipEpochV1;

/// Per-node clock implementing both monotonic [`SeamClock`] and
/// suspension-counting [`ControlLeaseClock`].
pub(crate) struct SimNodeClock {
    exec: SimExecutor,
    node: SimNodeKey,
}

impl SimNodeClock {
    pub(crate) fn new(exec: SimExecutor, node: SimNodeKey) -> Self {
        Self { exec, node }
    }
}

impl SeamClock for SimNodeClock {
    fn now(&self) -> SeamInstant {
        SeamInstant::from_nanos(self.exec.node_monotonic_nanos(self.node))
    }
}

impl ControlLeaseClock for SimNodeClock {
    fn now(&self) -> AuthorityInstant {
        AuthorityInstant::from_nanos(self.exec.node_boottime_nanos(self.node))
    }
}

/// Per-node runtime scheduling timers and tasks onto [`SimExecutor`].
pub(crate) struct SimNodeRuntime {
    exec: SimExecutor,
    node: SimNodeKey,
}

impl SimNodeRuntime {
    pub(crate) fn new(exec: SimExecutor, node: SimNodeKey) -> Self {
        Self { exec, node }
    }
}

impl SeamRuntime for SimNodeRuntime {
    fn sleep(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(self.exec.sleep_for(self.node, duration))
    }

    fn sleep_until(&self, deadline: SeamInstant) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(self.exec.sleep_until_local(self.node, deadline.as_nanos()))
    }

    fn spawn_boxed(
        &self,
        future: Pin<Box<dyn Future<Output = ()> + Send + 'static>>,
    ) -> SeamAbortHandle {
        let (handle, aborted, finished) = SeamAbortHandle::new();
        let _ = self
            .exec
            .spawn_for_node(self.node, future, aborted, finished);
        handle
    }

    fn spawn_blocking_boxed(&self, job: Box<dyn FnOnce() + Send + 'static>) -> SeamAbortHandle {
        let (handle, aborted, finished) = SeamAbortHandle::new();
        let _ = self.exec.spawn_for_node(
            self.node,
            Box::pin(async move {
                job();
            }),
            aborted,
            finished,
        );
        handle
    }

    fn runs_store_worker_as_task(&self) -> bool {
        true
    }

    fn control_store_sync_latency(&self) -> Duration {
        self.exec.node_sync_latency(self.node)
    }
}

/// Per-node deterministic entropy port backed by [`SimExecutor`].
pub(crate) struct SimNodeEntropy {
    exec: SimExecutor,
    node: SimNodeKey,
}

impl SimNodeEntropy {
    pub(crate) fn new(exec: SimExecutor, node: SimNodeKey) -> Self {
        Self { exec, node }
    }
}

impl SeamEntropy for SimNodeEntropy {
    fn fill_bytes(&self, dest: &mut [u8]) -> Result<(), SeamEntropyError> {
        self.exec.fill_entropy(self.node, dest);
        Ok(())
    }
}

/// Builds a complete [`SeamPorts`] bundle for `node`.
pub(crate) fn build_node_ports(exec: &SimExecutor, node: SimNodeKey) -> Arc<SeamPorts> {
    let clock = Arc::new(SimNodeClock::new(exec.clone(), node));
    Arc::new(SeamPorts {
        clock: clock.clone(),
        lease_clock: clock,
        runtime: Arc::new(SimNodeRuntime::new(exec.clone(), node)),
        entropy: Arc::new(SimNodeEntropy::new(exec.clone(), node)),
    })
}

/// Builds a [`NodeScopeEnter`] closure that enters `ports`, `vote_epoch`, and
/// `host_state` for the duration of a poll or direct node invocation.
pub(crate) fn make_node_scope(
    ports: Arc<SeamPorts>,
    vote_epoch: Arc<dyn Fn() -> Option<LeadershipEpochV1> + Send + Sync>,
    host_state: Arc<SeamNodeState>,
) -> NodeScopeEnter {
    Arc::new(move || {
        let ports_guard = enter_seam_ports(Arc::clone(&ports));
        let vote_guard = enter_vote_epoch_source(Arc::clone(&vote_epoch));
        let state_guard = enter_node_state(Arc::clone(&host_state));
        Box::new((ports_guard, vote_guard, state_guard))
    })
}

/// Executes `f` synchronously inside `scope`.
pub(crate) fn with_node_scope<R>(scope: &NodeScopeEnter, f: impl FnOnce() -> R) -> R {
    let _guard = scope();
    f()
}
