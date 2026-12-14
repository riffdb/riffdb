//! State shared by the log store, the state machine and the facade.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use riffdb_commit::{AuthorityInstant, ControlLeaseClock, ControlVoteCell};
use riffdb_storage_api::control_store::{
    ControlClusterIdV1, ControlMembershipV1, ControlNodeIdV1, ControlPeerHighWaterV1,
    ControlRollbackQuarantineV1, ControlStateMachineV1, ControlStoreIdentityV1,
    MAX_CONTROL_MEMBERS_V1,
};
use riffdb_types::LeadershipEpochV1;

use super::authority::WriterSlot;
use super::worker::StoreWorker;

const UNKNOWN_BASE: u64 = u64::MAX;

pub(crate) struct Shared {
    pub(crate) worker: StoreWorker,
    vote_cell: Arc<ControlVoteCell>,
    epoch_base: AtomicU64,
    vote_term: AtomicU64,
    state: RwLock<ControlStateMachineV1>,
    me: ControlNodeIdV1,
    cluster_id: ControlClusterIdV1,
    /// Monotonic control-store rollback counter (ADR-0387 Amendment 10).
    rollback_counter: Arc<AtomicU64>,
    /// Per-member high-water marks (live union of disk + in-memory acks) and
    /// whether any entry has not yet been flushed to `<database>.control.redb`.
    peer_high_water: Mutex<(BTreeMap<ControlNodeIdV1, ControlPeerHighWaterV1>, bool)>,
    /// Coalesces asynchronous background flushes of dirty `peer_high_water` marks
    /// so inbound `Vote` and `Append` RPCs never stall behind slow store writes.
    peer_high_water_flush_scheduled: AtomicBool,
    /// Fired when an authenticated voter refuses an outbound RPC with
    /// `MEMBER_ROLLED_BACK` or piggybacks a high-water mark past this node's
    /// local state (ADR-0387 Amendment 10 item 2).
    rollback_detected: tokio::sync::watch::Sender<Option<ControlRollbackQuarantineV1>>,
    /// The stored initial membership of a joining node, until it first
    /// applies a membership that records it (ADR-0393 decision 5).
    initial: RwLock<Option<ControlMembershipV1>>,
    /// Admission stays closed at every term up to this one: the binding
    /// latches it before it sends a leadership transfer or a vote request
    /// (decision 5, annex 4.7).
    closed_through: AtomicU64,
    /// The authority cell's writer, until the binding takes it.
    writer: WriterSlot,
    /// The leader this node knows in its vote's term (ADR-0414 Amendment
    /// 4): that term and a deadline on the lease clock, published from the
    /// metrics watch by the authority task; `None` while none is known.
    known_leader: Mutex<Option<(u64, AuthorityInstant)>>,
    /// The lease clock the known leader's deadline is on, set by the
    /// authority task as it starts.
    lease_clock: Mutex<Option<Arc<dyn ControlLeaseClock>>>,
}

/// The membership inbound control RPCs bind against.
pub(crate) enum BindingMembership {
    /// A joining node's initial membership: only its voters' appends and
    /// snapshot installs are served.
    Joining(ControlMembershipV1),
    /// The applied membership.
    Applied(ControlMembershipV1),
}

impl BindingMembership {
    pub(crate) const fn membership(&self) -> &ControlMembershipV1 {
        match self {
            Self::Joining(membership) | Self::Applied(membership) => membership,
        }
    }
}

/// The epoch a vote of `term` maps to under the epoch base `base`
/// (decision 4: base plus term).
pub(crate) fn vote_epoch(base: u64, term: u64) -> Option<LeadershipEpochV1> {
    base.checked_add(term).and_then(LeadershipEpochV1::new)
}

/// Whether `state` applies a membership that records `me`.
fn records(state: &ControlStateMachineV1, me: ControlNodeIdV1) -> bool {
    state.membership_log_id.is_some() && state.membership.members().contains_key(&me)
}

impl Shared {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        worker: StoreWorker,
        vote_cell: Arc<ControlVoteCell>,
        state: ControlStateMachineV1,
        vote_term: u64,
        me: ControlNodeIdV1,
        cluster_id: ControlClusterIdV1,
        rollback_counter: Arc<AtomicU64>,
        peer_high_water: BTreeMap<ControlNodeIdV1, ControlPeerHighWaterV1>,
        initial: Option<ControlMembershipV1>,
        writer: WriterSlot,
    ) -> Self {
        // The store deletes the record when it applies a membership that
        // records this node; it is never read after that.
        let initial = initial.filter(|_| !records(&state, me));
        let base = state
            .cluster_init
            .map_or(UNKNOWN_BASE, |init| init.epoch_base);
        let (rollback_detected, _) = tokio::sync::watch::channel(None);
        let shared = Self {
            worker,
            vote_cell,
            epoch_base: AtomicU64::new(base),
            vote_term: AtomicU64::new(vote_term),
            state: RwLock::new(state),
            me,
            cluster_id,
            rollback_counter,
            peer_high_water: Mutex::new((peer_high_water, false)),
            peer_high_water_flush_scheduled: AtomicBool::new(false),
            rollback_detected,
            initial: RwLock::new(initial),
            closed_through: AtomicU64::new(0),
            writer,
            known_leader: Mutex::new(None),
            lease_clock: Mutex::new(None),
        };
        shared.publish_vote();
        shared
    }

    /// Current monotonic control-store rollback counter.
    pub(crate) fn rollback_counter(&self) -> u64 {
        self.rollback_counter.load(Ordering::SeqCst)
    }

    /// Advances the cached monotonic rollback counter after a durable store mutation.
    pub(crate) fn advance_rollback_counter(&self, counter: u64) {
        self.rollback_counter.fetch_max(counter, Ordering::SeqCst);
    }

    /// Reads the live high-water mark observed for `node` (union of disk + memory).
    pub(crate) fn peer_high_water_for(
        &self,
        node: ControlNodeIdV1,
    ) -> Option<ControlPeerHighWaterV1> {
        let guard = self
            .peer_high_water
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard.0.get(&node).copied()
    }

    /// Snapshot of all peer high-water marks filtered to the current recorded
    /// membership (bounded by `MAX_CONTROL_MEMBERS_V1`), for piggybacking on
    /// `Append` heartbeats and `InstallSnapshot`.
    pub(crate) fn all_peer_high_water(&self) -> BTreeMap<ControlNodeIdV1, ControlPeerHighWaterV1> {
        let Some(binding) = self.binding_membership() else {
            return BTreeMap::new();
        };
        let members = binding.membership().members();
        let guard = self
            .peer_high_water
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard
            .0
            .iter()
            .filter(|(id, mark)| members.contains_key(id) && !mark.is_empty())
            .take(MAX_CONTROL_MEMBERS_V1)
            .map(|(&id, &mark)| (id, mark))
            .collect()
    }

    /// Records a follower changelog acknowledgement `(epoch, seq)` in memory
    /// immediately (zero hot-path fsyncs), marking `peer_high_water` dirty for
    /// heartbeat-cadence persistence and propagation (ADR-0387 Amendment 10 item 2).
    pub(crate) fn record_member_ack(&self, node: ControlNodeIdV1, epoch: u64, seq: u64) {
        if node == self.me || epoch == 0 {
            return;
        }
        let Some(binding) = self.binding_membership() else {
            return;
        };
        if !binding.membership().members().contains_key(&node) {
            return;
        }
        let update = ControlPeerHighWaterV1 {
            rollback_counter: 0,
            voted_term: 0,
            acked_epoch: epoch,
            acked_sequence: seq,
        };
        let mut guard = self
            .peer_high_water
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let entry = guard.0.entry(node).or_default();
        if entry.merge_from(update) {
            guard.1 = true;
        }
    }

    /// Merges observed high-water marks in memory (excluding `self.me`,
    /// filtered to recorded membership) and returns the subset that strictly
    /// advanced.
    pub(crate) fn observe_peer_high_water(
        &self,
        updates: &BTreeMap<ControlNodeIdV1, ControlPeerHighWaterV1>,
    ) -> BTreeMap<ControlNodeIdV1, ControlPeerHighWaterV1> {
        let Some(binding) = self.binding_membership() else {
            return BTreeMap::new();
        };
        let members = binding.membership().members();
        let mut guard = self
            .peer_high_water
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut advanced = BTreeMap::new();
        for (&node, &update) in updates {
            if node == self.me || update.is_empty() || !members.contains_key(&node) {
                continue;
            }
            if !guard.0.contains_key(&node) && guard.0.len() >= MAX_CONTROL_MEMBERS_V1 {
                continue;
            }
            let entry = guard.0.entry(node).or_default();
            if entry.merge_from(update) {
                let updated = *entry;
                guard.1 = true;
                advanced.insert(node, updated);
            }
        }
        advanced
    }

    /// Persists `updates` to `<database>.control.redb` on the store worker.
    pub(crate) async fn persist_peer_high_water(
        &self,
        updates: BTreeMap<ControlNodeIdV1, ControlPeerHighWaterV1>,
    ) {
        if updates.is_empty() {
            return;
        }
        let _ = self
            .worker
            .call(move |store| store.merge_peer_high_water(&updates))
            .await;
    }

    /// Flushes any dirty in-memory peer high-water marks (such as follower
    /// changelog acks) to `<database>.control.redb`.
    pub(crate) async fn flush_dirty_peer_high_water(&self) {
        let snapshot = {
            let mut guard = self
                .peer_high_water
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if !guard.1 {
                return;
            }
            guard.1 = false;
            guard.0.clone()
        };
        let Some(binding) = self.binding_membership() else {
            return;
        };
        let members = binding.membership().members();
        let filtered: BTreeMap<ControlNodeIdV1, ControlPeerHighWaterV1> = snapshot
            .into_iter()
            .filter(|(id, mark)| members.contains_key(id) && !mark.is_empty())
            .take(MAX_CONTROL_MEMBERS_V1)
            .collect();
        self.persist_peer_high_water(filtered).await;
    }

    /// Schedules a single coalesced asynchronous flush of dirty `peer_high_water`
    /// marks so inbound `Append` and `Vote` RPCs record observed marks in memory
    /// immediately without stalling the consensus core or splitting append
    /// group-commits (ADR-0387 Amendment 10 item 2).
    pub(crate) fn schedule_peer_high_water_flush(self: &Arc<Self>) {
        if self
            .peer_high_water_flush_scheduled
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return;
        }
        let weak = Arc::downgrade(self);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                // Coalesce bursts of inbound heartbeats/appends before writing.
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                let Some(shared) = weak.upgrade() else {
                    return;
                };
                shared.flush_dirty_peer_high_water().await;
                shared
                    .peer_high_water_flush_scheduled
                    .store(false, Ordering::SeqCst);
                let still_dirty = shared
                    .peer_high_water
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .1;
                if still_dirty {
                    shared.schedule_peer_high_water_flush();
                }
            });
        } else {
            self.peer_high_water_flush_scheduled
                .store(false, Ordering::SeqCst);
        }
    }

    /// Signals that an authenticated voter detected this node as rolled back:
    /// closes admission synchronously for all terms and publishes the
    /// quarantine record so the host writes the quarantine marker and halts.
    pub(crate) fn signal_member_rolled_back(&self, observed: ControlPeerHighWaterV1) {
        self.close_admission_through(u64::MAX);
        let quarantine = ControlRollbackQuarantineV1 {
            identity: ControlStoreIdentityV1 {
                node_id: self.me,
                cluster_id: self.cluster_id,
            },
            observed_counter: observed.rollback_counter,
            observed_voted_term: observed.voted_term,
            observed_acked_epoch: observed.acked_epoch,
            observed_acked_sequence: observed.acked_sequence,
        };
        let _ = self.rollback_detected.send(Some(quarantine));
    }

    /// Watch receiver notified if a peer reports this member rolled back at runtime.
    pub(crate) fn rollback_watch(
        &self,
    ) -> tokio::sync::watch::Receiver<Option<ControlRollbackQuarantineV1>> {
        self.rollback_detected.subscribe()
    }

    /// Sets the lease clock the known leader's deadline is read on.
    pub(crate) fn set_lease_clock(&self, clock: Arc<dyn ControlLeaseClock>) {
        *self
            .lease_clock
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(clock);
    }

    /// Publishes the leader this node knows: its term and deadline, or none.
    pub(crate) fn publish_known_leader(&self, known: Option<(u64, AuthorityInstant)>) {
        *self
            .known_leader
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = known;
    }

    /// Whether this node knows the current leader in its persisted vote's
    /// term now: the published term is that term and its deadline has not
    /// passed on the lease clock. A clock that cannot be read fails closed.
    pub(crate) fn knows_leader_in_vote_term(&self) -> Option<u64> {
        let known = *self
            .known_leader
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let (term, deadline) = known?;
        if term != self.vote_term.load(Ordering::SeqCst) {
            return None;
        }
        let clock = self
            .lease_clock
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()?;
        (clock.try_now()? < deadline).then_some(term)
    }

    /// Whether the applied latest designation was made in `term`: its epoch
    /// is the epoch base plus `term` (decision 4). `false` without a
    /// designation or a known base.
    pub(crate) fn designation_made_in(&self, term: u64) -> bool {
        let base = self.epoch_base.load(Ordering::SeqCst);
        if base == UNKNOWN_BASE {
            return false;
        }
        let Some(epoch) = vote_epoch(base, term) else {
            return false;
        };
        self.state()
            .designation
            .is_some_and(|designation| designation.epoch == epoch)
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
        if let Some(epoch) = vote_epoch(base, term) {
            self.vote_cell.publish(epoch);
        }
    }

    /// Called on the store thread right after the vote is durable, before
    /// `save_vote` returns and so before the library can reply to the vote.
    pub(crate) fn vote_saved(&self, term: u64) {
        self.vote_term.fetch_max(term, Ordering::SeqCst);
        self.publish_vote();
    }

    /// Closes write and read admission, synchronously, for every term up to
    /// `term` (decision 5, annex 4.7). The latch is set before the cell is
    /// closed, and the authority task opens the cell only under the writer
    /// lock after reading the latch, so no opening can follow this call at a
    /// latched term.
    pub(crate) fn close_admission_through(&self, term: u64) {
        self.closed_through.fetch_max(term, Ordering::SeqCst);
        if let Some(writer) = self
            .writer
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
        {
            writer.close();
        }
    }

    /// Whether admission may open at `term`.
    pub(crate) fn admits_term(&self, term: u64) -> bool {
        term > self.closed_through.load(Ordering::SeqCst)
    }

    /// The epoch base, once known.
    pub(crate) fn epoch_base(&self) -> Option<u64> {
        let base = self.epoch_base.load(Ordering::SeqCst);
        (base != UNKNOWN_BASE).then_some(base)
    }

    /// The epoch the newest durable vote's term maps to, once the epoch
    /// base is known.
    pub(crate) fn durable_vote_epoch(&self) -> Option<LeadershipEpochV1> {
        let base = self.epoch_base.load(Ordering::SeqCst);
        if base == UNKNOWN_BASE {
            return None;
        }
        vote_epoch(base, self.vote_term.load(Ordering::SeqCst))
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

    /// The membership binding reads (ADR-0393 decision 5): the initial
    /// membership while the joining node holds it, then only the applied
    /// membership; `None` while neither exists.
    pub(crate) fn binding_membership(&self) -> Option<BindingMembership> {
        if let Some(initial) = self
            .initial
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
        {
            return Some(BindingMembership::Joining(initial));
        }
        let state = self.state.read().unwrap_or_else(PoisonError::into_inner);
        state
            .membership_log_id
            .map(|_| BindingMembership::Applied(state.membership.clone()))
    }

    /// The log index of the membership entry the state machine last
    /// applied; `None` before any.
    pub(crate) fn applied_membership_index(&self) -> Option<u64> {
        self.state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .membership_log_id
            .map(|log_id| log_id.index)
    }

    /// The recorded identities of every member but `member`, as binding
    /// reads them.
    pub(crate) fn other_identities(&self, member: ControlNodeIdV1) -> Vec<String> {
        self.binding_membership()
            .map(|binding| {
                binding
                    .membership()
                    .members()
                    .iter()
                    .filter(|(id, _)| **id != member)
                    .map(|(_, record)| record.tls_identity.clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Replaces the applied state after it is durable.
    pub(crate) fn applied(&self, state: ControlStateMachineV1) {
        if let Some(init) = state.cluster_init {
            self.epoch_base.store(init.epoch_base, Ordering::SeqCst);
        }
        // The store deleted the initial membership in the transaction that
        // made this state durable. The state is replaced first, so binding
        // never falls back to an older applied membership in between.
        let records_me = records(&state, self.me);
        if state.membership_log_id.is_some() {
            let members = state.membership.members();
            let mut guard = self
                .peer_high_water
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            guard.0.retain(|id, _| members.contains_key(id));
        }
        *self.state.write().unwrap_or_else(PoisonError::into_inner) = state;
        if records_me {
            *self.initial.write().unwrap_or_else(PoisonError::into_inner) = None;
        }
        self.publish_vote();
    }
}
