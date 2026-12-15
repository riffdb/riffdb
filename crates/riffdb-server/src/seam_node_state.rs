//! Per-node instance state for control-plane and replication seam globals
//! (ADR-0423 decision 3).
//!
//! In production (`not(feature = "test-fixtures")`), one OS process runs one
//! node and reads a single `LazyLock<Arc<SeamNodeState>>`. Under
//! `feature = "test-fixtures"`, the single-threaded seam simulator creates one
//! [`SeamNodeState`] per simulated node and enters it via [`enter`] for the
//! duration of each node's task polls, so N nodes coexist in one process with
//! complete isolation and clean crash/restart semantics.

use std::sync::{Arc, LazyLock};

#[cfg(feature = "test-fixtures")]
use std::cell::RefCell;

/// All per-node mutable host state that was previously process-global.
#[cfg_attr(not(feature = "test-fixtures"), allow(unreachable_pub))]
pub struct SeamNodeState {
    pub(crate) control_plane: crate::control_plane_host::HostState,
    pub(crate) registrations: crate::control_plane_host::registrations::State,
    pub(crate) cluster_admin: crate::cluster_administration::State,
    pub(crate) member_streams: crate::member_streams::State,
    pub(crate) member_registration_log: crate::member_registration_log::State,
    pub(crate) follower_refusal: crate::replication_follower_refusal::State,
}

impl SeamNodeState {
    /// Creates fresh per-node state (equivalent to a newly started daemon process).
    #[must_use]
    #[cfg_attr(not(feature = "test-fixtures"), allow(unreachable_pub))]
    pub fn new() -> Self {
        Self {
            control_plane: crate::control_plane_host::HostState::new(),
            registrations: crate::control_plane_host::registrations::State::new(),
            cluster_admin: crate::cluster_administration::State::new(),
            member_streams: crate::member_streams::State::new(),
            member_registration_log: crate::member_registration_log::State::new(),
            follower_refusal: crate::replication_follower_refusal::State::new(),
        }
    }
}

impl Default for SeamNodeState {
    fn default() -> Self {
        Self::new()
    }
}

static PROCESS_STATE: LazyLock<Arc<SeamNodeState>> =
    LazyLock::new(|| Arc::new(SeamNodeState::new()));

#[cfg(feature = "test-fixtures")]
thread_local! {
    static ACTIVE_STATE: RefCell<Option<Arc<SeamNodeState>>> = const { RefCell::new(None) };
}

/// Returns the active node's [`SeamNodeState`].
pub(crate) fn current() -> Arc<SeamNodeState> {
    #[cfg(feature = "test-fixtures")]
    {
        let active = ACTIVE_STATE.with(|slot| slot.borrow().clone());
        if let Some(state) = active {
            return state;
        }
    }
    Arc::clone(&PROCESS_STATE)
}

/// RAII guard restoring the previous active [`SeamNodeState`] on drop.
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub struct SeamNodeStateGuard {
    previous: Option<Arc<SeamNodeState>>,
}

#[cfg(feature = "test-fixtures")]
impl Drop for SeamNodeStateGuard {
    fn drop(&mut self) {
        ACTIVE_STATE.with(|slot| {
            *slot.borrow_mut() = self.previous.take();
        });
    }
}

/// Enters `state` as the active node state on the current thread until dropped.
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
#[must_use]
pub fn enter(state: Arc<SeamNodeState>) -> SeamNodeStateGuard {
    let previous = ACTIVE_STATE.with(|slot| slot.borrow_mut().replace(state));
    SeamNodeStateGuard { previous }
}
