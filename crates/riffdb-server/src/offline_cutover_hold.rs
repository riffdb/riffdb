//! Quorum activation hold after an offline contract-migration publication
//! (`ADR-0380` decision 20, `CQA-017`).
//!
//! After an offline apply publishes the successor under quorum acknowledgement,
//! no application request is admitted until `min(K, |S|)` members of every
//! counting set `S` hold the cutover under the primary's epoch (while
//! `StreamChangelog`, control-plane RPCs, `GetContractMigrationOperation`, and
//! primary fencing remain open so followers can receive and acknowledge the
//! offline cutover).

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use riffdb_storage_api::{ChangelogHistoryPointV3, ChangelogLineageV3, ReplicationSourceHoldIdV1};
use riffdb_types::{AdministrationSequence, ContractMigrationOperationId, LeadershipEpochV1};

use crate::config::{CommitAcknowledgementMode, ReplicationQuorumConfig};
use crate::control_plane_host::{DesignationPolicy, QuorumConfigurations, VoterConfiguration};
use crate::maintenance_adapter::MaintenanceController;
use crate::maintenance_lifecycle::MaintenanceLifecycle;
use crate::replication_source::AcknowledgedPoints;

/// Reference to a published offline migration whose receipt is held in
/// `ValidatingPublished` until follower quorum holds the cutover.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct OfflineCutoverPending {
    pub(crate) operation_id: ContractMigrationOperationId,
    pub(crate) parent_bundle_hash: riffdb_types::ContractBundleHash,
}

/// Returns the unique non-terminal offline contract migration receipt in
/// `reconciliation`, failing closed if more than one is non-terminal.
pub(crate) fn incomplete_contract_migration(
    reconciliation: &riffdb_storage_redb::RedbMaintenanceReconciliation,
) -> Result<Option<riffdb_storage_api::ContractMigrationReceiptV1>, crate::daemon::DaemonError> {
    let mut incomplete = reconciliation
        .migration_receipts()
        .iter()
        .filter(|receipt| !receipt.current_phase().is_terminal());
    let receipt = incomplete.next().cloned();
    if incomplete.next().is_some() {
        return Err(crate::daemon::DaemonError::MaintenanceDriver);
    }
    Ok(receipt)
}

/// Drives an incomplete offline contract migration discovered at startup and
/// arms the quorum activation hold when required (`ADR-0380` decision 20).
pub(crate) fn drive_startup_offline_migration(
    storage: &riffdb_storage_redb::RedbMaintenanceStorage,
    receipt: riffdb_storage_api::ContractMigrationReceiptV1,
    startup_inputs: riffdb_storage_api::StartupValidationInputs,
    database_ids: &crate::identifiers::DatabaseIdCandidateSource,
    commit_profile: riffdb_storage_redb::RedbCommitProfile,
    replication: &ReplicationQuorumConfig,
    lifecycle: &MaintenanceLifecycle,
) -> Result<
    (
        crate::startup::CheckedRedbStartup,
        Option<OfflineCutoverPending>,
    ),
    (),
> {
    let build =
        crate::maintenance_driver::contract_migration_backup_build_metadata().map_err(|_| ())?;
    let inputs = crate::maintenance_migration::MigrationDriverInputs {
        startup: startup_inputs,
        database_ids,
        commit_profile,
        build: &build,
        hold_for_quorum_activation: requires_offline_quorum_activation(replication),
    };
    let (final_receipt, startup) =
        crate::maintenance_migration::drive_contract_migration(storage, receipt, &inputs)
            .map_err(|_| ())?;
    let pending = pending_offline_cutover(&final_receipt);
    if let Some(held) = pending {
        lifecycle
            .mark_migration_awaiting_quorum(held.operation_id)
            .map_err(|_| ())?;
    }
    Ok((startup, pending))
}

/// Drives a live offline contract migration after drain and arms the quorum
/// activation hold when required (`ADR-0380` decision 20).
pub(crate) fn drive_live_offline_migration(
    storage: &riffdb_storage_redb::RedbMaintenanceStorage,
    operation_id: ContractMigrationOperationId,
    startup_inputs: riffdb_storage_api::StartupValidationInputs,
    database_ids: &crate::identifiers::DatabaseIdCandidateSource,
    commit_profile: riffdb_storage_redb::RedbCommitProfile,
    replication: &ReplicationQuorumConfig,
    lifecycle: &MaintenanceLifecycle,
) -> Result<
    (
        crate::startup::CheckedRedbStartup,
        Option<OfflineCutoverPending>,
    ),
    crate::daemon::DaemonError,
> {
    lifecycle
        .mark_migration_offline(operation_id)
        .map_err(|_| crate::daemon::DaemonError::MaintenanceDriver)?;
    let receipt = storage
        .read_contract_migration_receipt(operation_id)
        .map_err(crate::daemon::DaemonError::MaintenanceStorage)?
        .ok_or(crate::daemon::DaemonError::MaintenanceDriver)?;
    let build = crate::maintenance_driver::contract_migration_backup_build_metadata()
        .map_err(|_| crate::daemon::DaemonError::MaintenanceDriver)?;
    let inputs = crate::maintenance_migration::MigrationDriverInputs {
        startup: startup_inputs,
        database_ids,
        commit_profile,
        build: &build,
        hold_for_quorum_activation: requires_offline_quorum_activation(replication),
    };
    let (final_receipt, startup) =
        crate::maintenance_migration::drive_contract_migration(storage, receipt, &inputs)
            .map_err(|_| crate::daemon::DaemonError::MaintenanceDriver)?;
    let pending = pending_offline_cutover(&final_receipt);
    lifecycle
        .mark_migration_validating(operation_id)
        .map_err(|_| crate::daemon::DaemonError::MaintenanceDriver)?;
    if let Some(held) = pending {
        lifecycle
            .mark_migration_awaiting_quorum(held.operation_id)
            .map_err(|_| crate::daemon::DaemonError::MaintenanceDriver)?;
    }
    Ok((startup, pending))
}

/// Claims process-wide migration exclusion for a resumed offline cutover hold
/// discovered at startup.
pub(crate) fn claim_resumed_offline_hold(
    pending: Option<OfflineCutoverPending>,
    startup: Option<&crate::startup::CheckedRedbStartup>,
    maintenance: &MaintenanceController,
) -> Result<(), ()> {
    if let (Some(held), Some(startup_ref)) = (pending, startup) {
        maintenance.claim_resumed_online_migration(startup_ref.database_id(), held.operation_id)?;
    }
    Ok(())
}

/// Releases migration lifecycle and process-wide exclusion immediately when no
/// quorum activation hold is pending.
pub(crate) fn finish_live_offline_migration_if_unheld(
    pending: Option<OfflineCutoverPending>,
    operation_id: ContractMigrationOperationId,
    lifecycle: &MaintenanceLifecycle,
    maintenance: &MaintenanceController,
) -> Result<(), ()> {
    if pending.is_none() {
        lifecycle
            .finish_migration_ready(operation_id)
            .map_err(|_| ())?;
        maintenance.finish_migration(operation_id)?;
    }
    Ok(())
}

/// Returns the pending offline cutover when `receipt` is an offline `Apply`
/// held in `ValidatingPublished` for quorum activation (`ADR-0380` decision 20).
#[must_use]
pub(crate) fn pending_offline_cutover(
    receipt: &riffdb_storage_api::ContractMigrationReceiptV1,
) -> Option<OfflineCutoverPending> {
    (receipt.operation_kind() == riffdb_storage_api::ContractMigrationOperationKindV1::Apply
        && receipt.current_phase()
            == riffdb_storage_api::ContractMigrationReceiptPhaseV1::ValidatingPublished)
        .then(|| OfflineCutoverPending {
            operation_id: receipt.operation_id(),
            parent_bundle_hash: receipt.artifacts().parent(),
        })
}

/// Exact durable offline cutover waiting for follower quorum activation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct OfflineCutoverTarget {
    pub(crate) operation_id: ContractMigrationOperationId,
    pub(crate) administration_sequence: AdministrationSequence,
}

/// Whether a primary publishing an offline contract migration must hold
/// application admission until the required followers hold the cutover
/// (`ADR-0380` decision 20).
///
/// Under `Local` acknowledgement without a control plane, or without
/// replication, `Held(C)` is immediate (`ADR-0380` decision 13, `MIG-023`).
pub(crate) fn requires_offline_quorum_activation(replication: &ReplicationQuorumConfig) -> bool {
    replication.control_plane.is_some()
        || matches!(
            replication.commit_acknowledgement,
            CommitAcknowledgementMode::Quorum { .. }
        )
}

/// One quorum-evaluation mode for an offline cutover activation hold.
pub(crate) enum OfflineQuorumMode<'a> {
    /// Local acknowledgement (or no replication): held immediately.
    Local,
    /// Without an ADR-0387 control plane: one counting set of registered
    /// followers (optionally restricted to configured voters) with threshold
    /// `min(K, |S|)`. Fails closed when `|S| == 0`.
    NoControlPlane {
        k: NonZeroU32,
        voters: Option<&'a [ReplicationSourceHoldIdV1]>,
        registered_followers: usize,
    },
    /// Under an ADR-0387 control plane: every voter configuration in effect at
    /// the primary's epoch (excluding the primary and excluding learners),
    /// governed by that epoch's designation policy.
    ControlPlane {
        policy: Option<riffdb_storage_api::control_store::ControlReplicationPolicyV1>,
        configurations: &'a [VoterConfiguration],
    },
}

/// Evaluates whether `min(K, |S|)` members of every counting set `S` hold the
/// offline cutover at `target_admin_sequence` under `primary_epoch`
/// (`ADR-0380` decision 20).
///
/// Counts only in-memory acknowledgements received and validated by this
/// primary process under `primary_epoch` (`ADR-0413` Amendment 1, `REP-006`)
/// and performs zero storage scans.
#[must_use]
pub(crate) fn offline_cutover_held(
    primary_epoch: LeadershipEpochV1,
    target_admin_sequence: AdministrationSequence,
    counted: &BTreeMap<ReplicationSourceHoldIdV1, (ChangelogLineageV3, ChangelogHistoryPointV3)>,
    mode: OfflineQuorumMode<'_>,
) -> bool {
    let member_holds = |(lineage, point): &(ChangelogLineageV3, ChangelogHistoryPointV3)| -> bool {
        lineage.leadership_epoch() == primary_epoch
            && point.frontier().administration() >= Some(target_admin_sequence)
    };

    match mode {
        OfflineQuorumMode::Local => true,
        OfflineQuorumMode::NoControlPlane {
            k,
            voters,
            registered_followers,
        } => match voters {
            Some(voter_ids) => {
                let distinct: BTreeSet<ReplicationSourceHoldIdV1> =
                    voter_ids.iter().copied().collect();
                if distinct.is_empty() {
                    return false;
                }
                let threshold = usize::try_from(k.get())
                    .unwrap_or(usize::MAX)
                    .min(distinct.len());
                let holders = distinct
                    .iter()
                    .filter(|hold| counted.get(hold).is_some_and(member_holds))
                    .count();
                holders >= threshold
            }
            None => {
                if registered_followers == 0 {
                    return false;
                }
                let threshold = usize::try_from(k.get())
                    .unwrap_or(usize::MAX)
                    .min(registered_followers);
                let holders = counted.values().filter(|entry| member_holds(entry)).count();
                holders >= threshold
            }
        },
        OfflineQuorumMode::ControlPlane {
            policy,
            configurations,
        } => {
            let Some(policy) = policy else {
                return false;
            };
            let k = match policy.mode {
                riffdb_storage_api::control_store::ControlAcknowledgementModeV1::Local => {
                    return true;
                }
                riffdb_storage_api::control_store::ControlAcknowledgementModeV1::Quorum => {
                    let Some(k) = NonZeroU32::new(policy.acknowledgement_count) else {
                        return false;
                    };
                    k
                }
            };
            if configurations.is_empty() {
                return false;
            }
            for config in configurations {
                let distinct: BTreeSet<ReplicationSourceHoldIdV1> =
                    config.holds.iter().copied().collect();
                let required = usize::try_from(k.get())
                    .unwrap_or(usize::MAX)
                    .saturating_add(usize::from(!config.primary_is_voter));
                if !config.primary_is_voter && distinct.is_empty() {
                    return false;
                }
                let threshold = required.min(distinct.len());
                let holders = distinct
                    .iter()
                    .filter(|hold| counted.get(hold).is_some_and(member_holds))
                    .count();
                if holders < threshold {
                    return false;
                }
            }
            true
        }
    }
}

/// Inputs needed to watch follower acknowledgements and lift an offline
/// cutover activation hold once quorum holds the cutover.
pub(crate) struct OfflineCutoverActivationInputs {
    pub(crate) target: OfflineCutoverTarget,
    pub(crate) storage: riffdb_storage_redb::RedbSharedPorts,
    pub(crate) commit_acknowledgement: CommitAcknowledgementMode,
    pub(crate) voters: Option<crate::control_plane_host::VoterPopulation>,
    pub(crate) designation_policy: Option<DesignationPolicy>,
    pub(crate) quorum_configurations: Option<QuorumConfigurations>,
    pub(crate) acknowledged_points: Option<Arc<AcknowledgedPoints>>,
    pub(crate) follower_ack_receiver: Option<tokio::sync::watch::Receiver<u64>>,
    pub(crate) maintenance_lifecycle: Arc<MaintenanceLifecycle>,
    pub(crate) maintenance: MaintenanceController,
}

/// Owning guard for the background task that lifts an offline cutover
/// activation hold as soon as the required followers hold the cutover.
/// Aborts cleanly on drop so shutdown never leaks or blocks.
pub(crate) struct OfflineCutoverActivationGuard {
    task: tokio::task::JoinHandle<()>,
}

impl OfflineCutoverActivationGuard {
    pub(crate) fn spawn(inputs: OfflineCutoverActivationInputs) -> Self {
        let task = tokio::spawn(run_activation_waiter(inputs));
        Self { task }
    }
}

impl Drop for OfflineCutoverActivationGuard {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn evaluate_once(inputs: &OfflineCutoverActivationInputs) -> bool {
    let Ok(progress) = inputs.storage.observe_replication_source_progress_v3() else {
        return false;
    };
    let primary_epoch = progress.history().lineage().leadership_epoch();
    let counted: BTreeMap<
        ReplicationSourceHoldIdV1,
        (ChangelogLineageV3, ChangelogHistoryPointV3),
    > = inputs
        .acknowledged_points
        .as_ref()
        .map(|points| {
            points
                .counted()
                .into_iter()
                .map(|(hold_id, lineage, point)| (hold_id, (lineage, point)))
                .collect()
        })
        .unwrap_or_default();

    if let (Some(policy_fn), Some(configs_fn)) = (
        inputs.designation_policy.as_ref(),
        inputs.quorum_configurations.as_ref(),
    ) {
        let policy = policy_fn(primary_epoch);
        let configurations = configs_fn();
        return offline_cutover_held(
            primary_epoch,
            inputs.target.administration_sequence,
            &counted,
            OfflineQuorumMode::ControlPlane {
                policy,
                configurations: &configurations,
            },
        );
    }

    match inputs.commit_acknowledgement {
        CommitAcknowledgementMode::Local => offline_cutover_held(
            primary_epoch,
            inputs.target.administration_sequence,
            &counted,
            OfflineQuorumMode::Local,
        ),
        CommitAcknowledgementMode::Quorum {
            required_followers, ..
        } => {
            if inputs.acknowledged_points.is_none() {
                return false;
            }
            let voter_ids = inputs.voters.as_ref().map(|population| population());
            let registered_followers = usize::try_from(progress.follower_count()).unwrap_or(0);
            offline_cutover_held(
                primary_epoch,
                inputs.target.administration_sequence,
                &counted,
                OfflineQuorumMode::NoControlPlane {
                    k: required_followers,
                    voters: voter_ids.as_deref(),
                    registered_followers,
                },
            )
        }
    }
}

async fn run_activation_waiter(mut inputs: OfflineCutoverActivationInputs) {
    let control_plane_poll = inputs.designation_policy.is_some();
    loop {
        if let Some(rx) = inputs.follower_ack_receiver.as_mut() {
            let _ = rx.borrow_and_update();
        }
        if evaluate_once(&inputs) {
            complete_activation(&inputs).await;
            return;
        }
        match inputs.follower_ack_receiver.as_mut() {
            Some(rx) if control_plane_poll => {
                tokio::select! {
                    changed = rx.changed() => {
                        if changed.is_err() {
                            return;
                        }
                    }
                    () = tokio::time::sleep(Duration::from_millis(50)) => {}
                }
            }
            Some(rx) => {
                if rx.changed().await.is_err() {
                    return;
                }
            }
            None if control_plane_poll => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            None => return,
        }
    }
}

async fn complete_activation(inputs: &OfflineCutoverActivationInputs) {
    let storage = inputs.maintenance.storage();
    let operation_id = inputs.target.operation_id;
    let persisted = tokio::task::spawn_blocking(move || {
        let mut slot = storage.write().map_err(|_| ())?;
        let storage = slot.ordinary_mut().map_err(|_| ())?;
        crate::maintenance_migration::complete_offline_migration_publication(
            storage.ordinary_ref(),
            operation_id,
        )
        .map_err(|_| ())
    })
    .await;
    if !matches!(persisted, Ok(Ok(()))) {
        inputs
            .maintenance_lifecycle
            .fail_migration_closed(operation_id);
        return;
    }
    if inputs
        .maintenance_lifecycle
        .finish_migration_ready(operation_id)
        .is_err()
    {
        return;
    }
    let _ = inputs.maintenance.finish_migration(operation_id);
}

#[cfg(test)]
mod tests {
    use super::*;
    use riffdb_storage_api::{
        ChangelogTransactionSequence,
        control_store::{ControlAcknowledgementModeV1, ControlReplicationPolicyV1},
    };
    use riffdb_types::{DatabaseId, DualFrontier};

    fn hold(seed: u8) -> ReplicationSourceHoldIdV1 {
        ReplicationSourceHoldIdV1::new([seed; 16]).unwrap()
    }

    fn lineage(epoch: u64) -> ChangelogLineageV3 {
        let db = DatabaseId::from_unix_milliseconds_and_random(1_785_000_000_000, [1; 10]).unwrap();
        ChangelogLineageV3::new_frozen_catalog_v1(db, 1, LeadershipEpochV1::new(epoch).unwrap())
            .unwrap()
    }

    fn point(seq: u64, admin: Option<u64>) -> ChangelogHistoryPointV3 {
        let frontier = DualFrontier::new(
            None,
            admin.map(|value| AdministrationSequence::new(value).unwrap()),
        );
        ChangelogHistoryPointV3::new(
            ChangelogTransactionSequence::new(seq).unwrap(),
            [seq as u8; 32],
            frontier,
        )
    }

    fn k(value: u32) -> NonZeroU32 {
        NonZeroU32::new(value).unwrap()
    }

    fn epoch(value: u64) -> LeadershipEpochV1 {
        LeadershipEpochV1::new(value).unwrap()
    }

    fn admin(value: u64) -> AdministrationSequence {
        AdministrationSequence::new(value).unwrap()
    }

    // req: CQA-017, REP-006
    #[test]
    fn no_control_plane_requires_min_k_of_set_size_under_primary_epoch() {
        let mut counted = BTreeMap::new();
        // Zero registered followers fails closed under quorum acknowledgement.
        assert!(!offline_cutover_held(
            epoch(2),
            admin(5),
            &counted,
            OfflineQuorumMode::NoControlPlane {
                k: k(1),
                voters: None,
                registered_followers: 0,
            },
        ));

        // Stale epoch acknowledgement never counts.
        counted.insert(hold(1), (lineage(1), point(10, Some(5))));
        assert!(!offline_cutover_held(
            epoch(2),
            admin(5),
            &counted,
            OfflineQuorumMode::NoControlPlane {
                k: k(1),
                voters: None,
                registered_followers: 1,
            },
        ));

        // Pre-cutover administration frontier never counts.
        counted.insert(hold(1), (lineage(2), point(9, Some(4))));
        assert!(!offline_cutover_held(
            epoch(2),
            admin(5),
            &counted,
            OfflineQuorumMode::NoControlPlane {
                k: k(1),
                voters: None,
                registered_followers: 1,
            },
        ));

        // Once follower 1 acknowledges >= admin(5) under epoch 2:
        // K=1, |S|=2 -> min(1, 2) = 1 -> held!
        // K=2, |S|=2 -> min(2, 2) = 2 -> still waiting!
        // K=2, |S|=1 -> min(2, 1) = 1 -> held!
        counted.insert(hold(1), (lineage(2), point(10, Some(5))));
        assert!(offline_cutover_held(
            epoch(2),
            admin(5),
            &counted,
            OfflineQuorumMode::NoControlPlane {
                k: k(1),
                voters: None,
                registered_followers: 2,
            },
        ));
        assert!(!offline_cutover_held(
            epoch(2),
            admin(5),
            &counted,
            OfflineQuorumMode::NoControlPlane {
                k: k(2),
                voters: None,
                registered_followers: 2,
            },
        ));
        assert!(offline_cutover_held(
            epoch(2),
            admin(5),
            &counted,
            OfflineQuorumMode::NoControlPlane {
                k: k(2),
                voters: None,
                registered_followers: 1,
            },
        ));

        // Second follower acknowledges -> K=2, |S|=2 now holds.
        counted.insert(hold(2), (lineage(2), point(12, Some(5))));
        assert!(offline_cutover_held(
            epoch(2),
            admin(5),
            &counted,
            OfflineQuorumMode::NoControlPlane {
                k: k(2),
                voters: None,
                registered_followers: 2,
            },
        ));
    }

    // req: CQA-017, REP-006
    #[test]
    fn control_plane_checks_every_counting_set_and_excludes_learners() {
        let quorum_k1 = ControlReplicationPolicyV1 {
            mode: ControlAcknowledgementModeV1::Quorum,
            acknowledgement_count: 1,
            auto_failover: false,
        };
        let local_policy = ControlReplicationPolicyV1 {
            mode: ControlAcknowledgementModeV1::Local,
            acknowledgement_count: 0,
            auto_failover: false,
        };

        let joint = vec![
            VoterConfiguration {
                holds: vec![hold(1), hold(2)],
                primary_is_voter: true,
            },
            VoterConfiguration {
                holds: vec![hold(3), hold(4)],
                primary_is_voter: true,
            },
        ];

        let mut counted = BTreeMap::new();
        // Missing designation policy fails closed.
        assert!(!offline_cutover_held(
            epoch(3),
            admin(7),
            &counted,
            OfflineQuorumMode::ControlPlane {
                policy: None,
                configurations: &joint,
            },
        ));
        // Local policy is held immediately.
        assert!(offline_cutover_held(
            epoch(3),
            admin(7),
            &counted,
            OfflineQuorumMode::ControlPlane {
                policy: Some(local_policy),
                configurations: &joint,
            },
        ));
        // Learner (hold 99) never counts.
        counted.insert(hold(99), (lineage(3), point(20, Some(7))));
        assert!(!offline_cutover_held(
            epoch(3),
            admin(7),
            &counted,
            OfflineQuorumMode::ControlPlane {
                policy: Some(quorum_k1),
                configurations: &joint,
            },
        ));
        // Holding only the first counting set is not enough.
        counted.insert(hold(1), (lineage(3), point(20, Some(7))));
        assert!(!offline_cutover_held(
            epoch(3),
            admin(7),
            &counted,
            OfflineQuorumMode::ControlPlane {
                policy: Some(quorum_k1),
                configurations: &joint,
            },
        ));
        // Holding a member in every counting set satisfies min(K, |S|) everywhere.
        counted.insert(hold(3), (lineage(3), point(21, Some(7))));
        assert!(offline_cutover_held(
            epoch(3),
            admin(7),
            &counted,
            OfflineQuorumMode::ControlPlane {
                policy: Some(quorum_k1),
                configurations: &joint,
            },
        ));
    }
}
