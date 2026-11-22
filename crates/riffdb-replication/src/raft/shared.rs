//! State shared by the log store, the state machine and the facade.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError, RwLock};

use riffdb_commit::ControlVoteCell;
use riffdb_storage_api::control_store::ControlStateMachineV1;
use riffdb_types::LeadershipEpochV1;

use super::worker::StoreWorker;

const UNKNOWN_BASE: u64 = u64::MAX;

pub(crate) struct Shared {
    pub(crate) worker: StoreWorker,
    vote_cell: Arc<ControlVoteCell>,
    epoch_base: AtomicU64,
    vote_term: AtomicU64,
    state: RwLock<ControlStateMachineV1>,
}

impl Shared {
    pub(crate) fn new(
        worker: StoreWorker,
        vote_cell: Arc<ControlVoteCell>,
        state: ControlStateMachineV1,
        vote_term: u64,
    ) -> Self {
        let base = state
            .cluster_init
            .map_or(UNKNOWN_BASE, |init| init.epoch_base);
        let shared = Self {
            worker,
            vote_cell,
            epoch_base: AtomicU64::new(base),
            vote_term: AtomicU64::new(vote_term),
            state: RwLock::new(state),
        };
        shared.publish_vote();
        shared
    }

    /// The vote cell maps the persisted vote's term to an epoch once the
    /// epoch base is known. Both stores and both loads are sequentially
    /// consistent, so whichever of a durable vote and a learned base comes
    /// second publishes the pair (annex 4.1).
    fn publish_vote(&self) {
        let base = self.epoch_base.load(Ordering::SeqCst);
        if base == UNKNOWN_BASE {
            return;
        }
        let term = self.vote_term.load(Ordering::SeqCst);
        if let Some(epoch) = base.checked_add(term).and_then(LeadershipEpochV1::new) {
            self.vote_cell.publish(epoch);
        }
    }

    /// Called on the store thread right after the vote is durable, before
    /// `save_vote` returns and so before the library can reply to the vote.
    pub(crate) fn vote_saved(&self, term: u64) {
        self.vote_term.fetch_max(term, Ordering::SeqCst);
        self.publish_vote();
    }

    /// The term of the newest vote made durable on this node.
    pub(crate) fn durable_vote_term(&self) -> u64 {
        self.vote_term.load(Ordering::SeqCst)
    }

    pub(crate) fn state(&self) -> ControlStateMachineV1 {
        self.state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Replaces the applied state after it is durable.
    pub(crate) fn applied(&self, state: ControlStateMachineV1) {
        if let Some(init) = state.cluster_init {
            self.epoch_base.store(init.epoch_base, Ordering::SeqCst);
        }
        *self.state.write().unwrap_or_else(PoisonError::into_inner) = state;
        self.publish_vote();
    }
}
