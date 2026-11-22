//! The OpenRaft binding. This module tree is the only place in the workspace
//! that names an OpenRaft path, and it declares no unrestricted `pub` item
//! (ADR-0387 decision 2; `scripts/check-consensus-confinement`).

mod authority;
mod log_store;
mod network;
mod shared;
mod state_machine;
mod types;
mod worker;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use openraft::type_config::async_runtime::WatchReceiver as _;
use openraft::{Config, Raft, ServerState, SnapshotPolicy};
use riffdb_commit::{AdmissionAuthorityCell, ControlLeaseClock, ControlVoteCell};
use riffdb_storage_api::control_store::{
    ControlApplyOutcomeV1, ControlClusterInitV1, ControlDesignatePrimaryV1, ControlEntryPayloadV1,
    ControlLogEntryV1, ControlLogIdV1, ControlMemberV1, ControlMembershipV1, ControlNodeIdV1,
    ControlStateMachineV1, ControlStorePort, ControlVoteV1,
};
use riffdb_types::LeadershipEpochV1;

use crate::control_plane::{
    ControlDesignationRequest, ControlMembershipView, ControlPlaneConfig, ControlPlaneError,
};
use authority::WriterSlot;
use log_store::LogStore;
use network::NoPeers;
use shared::Shared;
use state_machine::StateMachine;
use types::{ControlCommand, ControlConfig, membership_to_record};
use worker::StoreWorker;

pub(crate) type ControlRaft = Raft<ControlConfig, StateMachine>;

/// A running binding. However it ends, by `shutdown` or by drop (an error
/// path, an unwind, a cancelled owner), it first takes the authority cell's
/// writer, closing admission, and then stops the library.
pub(crate) struct Binding {
    raft: ControlRaft,
    shared: Arc<Shared>,
    me: ControlNodeIdV1,
    writer: WriterSlot,
    authority: Option<tokio::task::JoinHandle<()>>,
    stopped: bool,
}

fn raft_config(config: &ControlPlaneConfig) -> Result<Arc<Config>, ControlPlaneError> {
    let millis = |duration: Duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX);
    Config {
        cluster_name: "riffdb-control".to_owned(),
        election_timeout_min: millis(config.election_timeout_min),
        // Decision 7: L is OpenRaft's election_timeout_max.
        election_timeout_max: millis(config.lease_duration),
        heartbeat_interval: millis(config.heartbeat_interval),
        enable_pre_vote: Some(true),
        snapshot_policy: SnapshotPolicy::LogsSinceLast(config.snapshot_after_entries),
        max_in_snapshot_log_to_keep: config.entries_kept_after_snapshot,
        max_payload_entries: riffdb_storage_api::control_store::MAX_CONTROL_BATCH_ENTRIES_V1 as u64,
        ..Config::default()
    }
    .validate()
    .map(Arc::new)
    .map_err(|_| ControlPlaneError::InvalidConfig)
}

fn storage(error: riffdb_storage_api::StorageError) -> ControlPlaneError {
    ControlPlaneError::Store(error.kind())
}

impl Binding {
    /// Seeds an empty store as a one-voter cluster (decision 4, amendment 1:
    /// `ClusterInit` seeds the store; the library's `initialize` cannot carry
    /// the epoch base). The first leader is elected at term 1, so the first
    /// designation's epoch is the base plus one.
    pub(crate) fn seed(
        store: &dyn ControlStorePort,
        init: ControlClusterInitV1,
        member: ControlMemberV1,
    ) -> Result<(), ControlPlaneError> {
        let identity = store.identity();
        if init.cluster_id != identity.cluster_id {
            return Err(ControlPlaneError::ForeignCluster);
        }
        if store.read_vote().map_err(storage)?.is_some()
            || store.log_state().map_err(storage)?.last.is_some()
            || store.read_state_machine().map_err(storage)? != ControlStateMachineV1::default()
        {
            return Err(ControlPlaneError::AlreadyInitialised);
        }
        let me = identity.node_id;
        let membership =
            ControlMembershipV1::new(vec![BTreeSet::from([me])], BTreeMap::from([(me, member)]))
                .map_err(|_| ControlPlaneError::InvalidConfig)?;
        store
            .append(&[
                ControlLogEntryV1 {
                    log_id: ControlLogIdV1 { term: 0, index: 0 },
                    payload: ControlEntryPayloadV1::Membership(membership),
                },
                ControlLogEntryV1 {
                    log_id: ControlLogIdV1 { term: 0, index: 1 },
                    payload: ControlEntryPayloadV1::ClusterInit(init),
                },
            ])
            .map_err(storage)?;
        store
            .save_vote(&ControlVoteV1 {
                term: 0,
                node_id: me,
                committed: true,
            })
            .map_err(storage)
    }

    pub(crate) async fn start(
        store: Arc<dyn ControlStorePort>,
        config: &ControlPlaneConfig,
        authority_cell: Arc<AdmissionAuthorityCell>,
        vote_cell: Arc<ControlVoteCell>,
        clock: Arc<dyn ControlLeaseClock>,
    ) -> Result<Self, ControlPlaneError> {
        config.validate()?;
        let raft_config = raft_config(config)?;
        let me = store.identity().node_id;
        let state = store.read_state_machine().map_err(storage)?;
        let vote_term = store
            .read_vote()
            .map_err(storage)?
            .map_or(0, |vote| vote.term);
        // One writer per cell, for its whole life.
        let writer = authority_cell
            .try_claim_writer()
            .ok_or(ControlPlaneError::AuthorityClaimed)?;
        writer.close();
        let writer: WriterSlot = Arc::new(Mutex::new(Some(writer)));
        let worker = StoreWorker::spawn(store).map_err(|_| ControlPlaneError::Stopped)?;
        let shared = Arc::new(Shared::new(worker, vote_cell, state, vote_term));
        let raft = Raft::new(
            me,
            raft_config,
            NoPeers,
            LogStore {
                shared: shared.clone(),
            },
            StateMachine {
                shared: shared.clone(),
            },
        )
        .await
        .map_err(|_| ControlPlaneError::Stopped)?;
        let authority = tokio::spawn(authority::run(
            raft.clone(),
            shared.clone(),
            me,
            writer.clone(),
            clock,
            authority::lease_window(config.lease_duration, config.max_clock_rate_error_ppm),
            config.heartbeat_interval,
        ));
        Ok(Self {
            raft,
            shared,
            me,
            writer,
            authority: Some(authority),
            stopped: false,
        })
    }

    /// Closes admission for good and stops the authority task.
    fn revoke(&self) {
        authority::revoke(&self.writer);
        if let Some(task) = &self.authority {
            task.abort();
        }
    }

    pub(crate) const fn node_id(&self) -> ControlNodeIdV1 {
        self.me
    }

    pub(crate) fn applied(&self) -> ControlStateMachineV1 {
        self.shared.state()
    }

    pub(crate) fn membership(&self) -> Result<ControlMembershipView, ControlPlaneError> {
        let metrics = self.raft.metrics().borrow_watched().clone();
        let membership = membership_to_record(metrics.membership_config.membership())
            .map_err(|_| ControlPlaneError::Stopped)?;
        Ok(ControlMembershipView::new(
            membership,
            metrics.current_leader,
        ))
    }

    pub(crate) fn is_leader(&self) -> bool {
        let metrics = self.raft.metrics().borrow_watched().clone();
        metrics.state == ServerState::Leader && metrics.current_leader == Some(self.me)
    }

    /// Proposes this node's designation at the epoch base plus the current
    /// term. Apply refuses it unless the entry's own log id has that term and
    /// the term holds no designation yet.
    pub(crate) async fn designate(
        &self,
        request: ControlDesignationRequest,
    ) -> Result<LeadershipEpochV1, ControlPlaneError> {
        let metrics = self.raft.metrics().borrow_watched().clone();
        if metrics.state != ServerState::Leader || metrics.current_leader != Some(self.me) {
            return Err(ControlPlaneError::NotLeader);
        }
        let state = self.shared.state();
        let policy = state.policy.ok_or(ControlPlaneError::NotInitialised)?;
        let epoch = state
            .designation_epoch(ControlLogIdV1 {
                term: metrics.current_term,
                index: 0,
            })
            .ok_or(ControlPlaneError::NotInitialised)?;
        let designation = ControlDesignatePrimaryV1 {
            node_id: self.me,
            epoch,
            kind: request.kind,
            anchor: request.anchor,
            policy,
            reports_digest: request.reports_digest,
            accepted_loss: request.accepted_loss,
        };
        let response = self
            .raft
            .client_write(ControlCommand::DesignatePrimary(designation))
            .await
            .map_err(|_| ControlPlaneError::NotLeader)?;
        match response.data {
            ControlApplyOutcomeV1::Applied => Ok(epoch),
            ControlApplyOutcomeV1::Refused(refusal) => Err(ControlPlaneError::Refused(refusal)),
        }
    }

    /// Closes admission, then stops the library.
    pub(crate) async fn shutdown(mut self) {
        self.revoke();
        if let Some(task) = self.authority.take() {
            let _ = task.await;
        }
        let _ = self.raft.shutdown().await;
        self.stopped = true;
    }
}

impl Drop for Binding {
    fn drop(&mut self) {
        self.revoke();
        if !self.stopped
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let raft = self.raft.clone();
            runtime.spawn(async move {
                let _ = raft.shutdown().await;
            });
        }
    }
}

#[cfg(test)]
mod tests;
