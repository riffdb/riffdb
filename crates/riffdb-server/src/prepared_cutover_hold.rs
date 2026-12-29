//! New-epoch activation hold for a promoted or re-designated primary whose
//! store is at `C` with a durable `RDBOMPV1` prepared marker still present
//! (`ADR-0380` decision 14).
//!
//! Unlike an online proposal (`min(K + 1, |S|)`), a primary starting at an
//! unheld `C` refuses all application requests (including reads) until
//! `min(K, |S|)` members of every counting set `S` of its own epoch are
//! prepared for `C` (a marker counts without stage readiness) or have applied
//! `C` under that epoch. Once held, the marker is deleted, `CutoverHeld` is
//! announced on any open streams, and application admission opens.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use riffdb_storage_api::{
    ChangelogHistoryPointV3, ChangelogLineageV3, OnlineMigrationPreparedMarkerV1,
    ReplicationSourceHoldIdV1,
};

use crate::config::CommitAcknowledgementMode;
use crate::control_plane_host::{DesignationPolicy, VoterPopulation};
use crate::cutover_quorum::CutoverQuorum;
use crate::maintenance_lifecycle::MaintenanceLifecycle;
use crate::replication_source::AcknowledgedPoints;

/// Inputs for the background watcher that lifts a new-epoch unheld-`C`
/// activation hold once `min(K, |S|)` members of every counting set hold `C`.
pub(crate) struct PreparedCutoverHoldInputs {
    pub(crate) database_path: PathBuf,
    pub(crate) marker: OnlineMigrationPreparedMarkerV1,
    pub(crate) storage: riffdb_storage_redb::RedbSharedPorts,
    pub(crate) commit_acknowledgement: CommitAcknowledgementMode,
    pub(crate) voters: Option<VoterPopulation>,
    pub(crate) designation_policy: Option<DesignationPolicy>,
    pub(crate) acknowledged_points: Option<Arc<AcknowledgedPoints>>,
    pub(crate) follower_ack_receiver: Option<tokio::sync::watch::Receiver<u64>>,
    pub(crate) cutover_quorum: Option<Arc<CutoverQuorum>>,
    pub(crate) maintenance_lifecycle: Arc<MaintenanceLifecycle>,
}

/// Owning guard for the background task lifting the new-epoch activation hold;
/// aborts cleanly on drop so shutdown never leaks or blocks.
pub(crate) struct PreparedCutoverHoldGuard {
    task: tokio::task::JoinHandle<()>,
}

impl PreparedCutoverHoldGuard {
    pub(crate) fn spawn(inputs: PreparedCutoverHoldInputs) -> Self {
        let alias = crate::seam_node_state::active_database_alias();
        let task = tokio::spawn(async move {
            crate::seam_node_state::scope_optional_database(alias, run_hold_waiter(inputs)).await;
        });
        Self { task }
    }
}

impl Drop for PreparedCutoverHoldGuard {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn required_threshold(k: NonZeroU32, set_size: usize) -> usize {
    usize::try_from(k.get()).unwrap_or(usize::MAX).min(set_size)
}

fn evaluate_once(inputs: &PreparedCutoverHoldInputs) -> bool {
    let Ok(progress) = inputs.storage.observe_replication_source_progress_v3() else {
        return false;
    };
    let primary_epoch = progress.history().lineage().leadership_epoch();
    let cutover_seq = inputs.marker.cutover().position().sequence();

    let mut holders: BTreeSet<[u8; 16]> = BTreeSet::new();
    // 1. Followers that have applied `C` (or beyond) under this primary's epoch.
    if let Some(points) = inputs.acknowledged_points.as_ref() {
        let counted: BTreeMap<
            ReplicationSourceHoldIdV1,
            (ChangelogLineageV3, ChangelogHistoryPointV3),
        > = points
            .counted()
            .into_iter()
            .map(|(hold_id, lineage, point)| (hold_id, (lineage, point)))
            .collect();
        for (hold_id, (lineage, point)) in counted {
            if lineage.leadership_epoch() == primary_epoch && point.sequence() >= cutover_seq {
                holders.insert(*hold_id.as_bytes());
            }
        }
    }
    // 2. Followers that report a live prepared marker for this attempt under
    // this primary's epoch (without requiring stage readiness, ADR-0380
    // decision 14).
    if let Some(quorum) = inputs.cutover_quorum.as_ref()
        && let Some(attempt) = crate::follower_online_migration::marker_to_attempt(&inputs.marker)
    {
        for hold in quorum.prepared_members_at_epoch(
            attempt,
            primary_epoch.get(),
            std::time::Instant::now(),
        ) {
            holders.insert(hold);
        }
    }

    if let Some(policy_fn) = inputs.designation_policy.as_ref() {
        let Some(policy) = policy_fn(primary_epoch) else {
            return false;
        };
        match policy.mode {
            riffdb_storage_api::control_store::ControlAcknowledgementModeV1::Local => return true,
            riffdb_storage_api::control_store::ControlAcknowledgementModeV1::Quorum => {
                let Some(k) = NonZeroU32::new(policy.acknowledgement_count) else {
                    return false;
                };
                let Some(counting_sets) = crate::control_plane_host::cutover_counting_sets() else {
                    return false;
                };
                if counting_sets.is_empty() {
                    return false;
                }
                return counting_sets.iter().all(|set| {
                    let needed = required_threshold(k, set.size);
                    let held_count = set
                        .members
                        .iter()
                        .filter(|hold| holders.contains(*hold))
                        .count();
                    held_count >= needed
                });
            }
        }
    }

    match inputs.commit_acknowledgement {
        CommitAcknowledgementMode::Local => true,
        CommitAcknowledgementMode::Quorum {
            required_followers, ..
        } => {
            if inputs.acknowledged_points.is_none() {
                return false;
            }
            let voters = inputs.voters.as_ref().map(|population| population());
            match voters {
                Some(voter_ids) => {
                    let needed = required_threshold(required_followers, voter_ids.len());
                    let held_count = voter_ids
                        .iter()
                        .filter(|hold| holders.contains(hold.as_bytes()))
                        .count();
                    held_count >= needed
                }
                None => {
                    let registered = usize::try_from(progress.follower_count()).unwrap_or(0);
                    let needed = required_threshold(required_followers, registered);
                    holders.len() >= needed
                }
            }
        }
    }
}

async fn run_hold_waiter(mut inputs: PreparedCutoverHoldInputs) {
    let mut quorum_changed = inputs
        .cutover_quorum
        .as_ref()
        .map(|quorum| quorum.subscribe_changed());
    let control_plane_poll = inputs.designation_policy.is_some();
    loop {
        if let Some(rx) = inputs.follower_ack_receiver.as_mut() {
            let _ = rx.borrow_and_update();
        }
        if let Some(rx) = quorum_changed.as_mut() {
            let _ = rx.borrow_and_update();
        }
        if evaluate_once(&inputs) {
            let path = inputs.database_path.clone();
            let op_id = inputs.marker.operation_id();
            let deleted = tokio::task::spawn_blocking(move || {
                riffdb_storage_redb::discard_follower_prepared_marker(&path, op_id)
            })
            .await;
            if matches!(deleted, Ok(Ok(()))) {
                if let (Some(quorum), Some(attempt)) = (
                    inputs.cutover_quorum.as_ref(),
                    crate::follower_online_migration::marker_to_attempt(&inputs.marker),
                ) {
                    quorum.set_unheld_cutover_active(false);
                    quorum.announce_held(attempt);
                }
                let _ = inputs
                    .maintenance_lifecycle
                    .finish_migration_ready(inputs.marker.operation_id());
                return;
            }
        }
        let ack_rx = inputs.follower_ack_receiver.as_mut();
        let quorum_rx = quorum_changed.as_mut();
        match (ack_rx, quorum_rx) {
            (Some(ack), Some(q)) if control_plane_poll => {
                tokio::select! {
                    res = ack.changed() => if res.is_err() { return; },
                    res = q.changed() => if res.is_err() { return; },
                    () = tokio::time::sleep(Duration::from_millis(50)) => {}
                }
            }
            (Some(ack), Some(q)) => {
                tokio::select! {
                    res = ack.changed() => if res.is_err() { return; },
                    res = q.changed() => if res.is_err() { return; },
                }
            }
            (Some(ack), None) if control_plane_poll => {
                tokio::select! {
                    res = ack.changed() => if res.is_err() { return; },
                    () = tokio::time::sleep(Duration::from_millis(50)) => {}
                }
            }
            (Some(ack), None) => {
                if ack.changed().await.is_err() {
                    return;
                }
            }
            (None, _) => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
}
