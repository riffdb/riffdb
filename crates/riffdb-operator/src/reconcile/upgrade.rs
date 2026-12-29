//! Day-2 Raft zero-downtime rolling upgrades and planned primary switchovers
//! (`ADR-0387` Amendment 2, `ADR-0443` Decision 4, `WP-1046`).
//!
//! Enforces follower-first rolling recreation, optional pre-upgrade verified
//! backup gating, quorum-locked PDBs during rollouts, and lossless
//! `ChangeCluster(SwitchoverTo)` with clean `TARGET_BEHIND` backoff.

use crate::crd::{
    ClusterPhase, InstanceRole, RiffDBCluster, RiffDBClusterStatus, RiffDBDatabase, UpgradeStrategy,
};
use crate::ports::{
    Clock, ClusterRefusalKind, ClusterRpcOutcome, ClusterStatusView, KubeStore, PortError,
    RiffDbAdminPort, RiffDbDialTarget,
};
use crate::reconcile::endpoints::{followers_service_name, primary_service_name};
use crate::reconcile::make_condition;
use crate::reconcile::network::reconcile_quorum_pdb;
use crate::reconcile::raft::{
    RaftReconcileError, ensure_in_flight_request_id, ensure_member_resources,
};
use crate::reconcile::standalone::format_image_ref;

/// Outcome of one rolling-upgrade reconciliation pass.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum UpgradeStepOutcome {
    /// Every instance already runs the target image; nothing to do.
    UpToDate,
    /// Blocked waiting for a verified pre-upgrade backup (`requireBackupBeforeUpgrade: true`).
    AwaitingPreUpgradeBackup,
    /// Blocked because quorum or member health is degraded.
    BlockedUnhealthy,
    /// Recreated one follower pod with the target image; wait for readiness before advancing.
    UpgradedFollower,
    /// Initiated lossless `cluster switchover` from an old-image primary to an upgraded voter.
    SwitchedOverPrimary,
    /// Switchover target was behind (`TARGET_BEHIND`); requeue after `>= lease_duration_ms`.
    SwitchoverTargetBehind,
}

/// Executes one bounded, follower-first rolling-upgrade step for a healthy Raft cluster.
#[allow(clippy::too_many_arguments)]
pub async fn reconcile_raft_rolling_upgrade(
    store: &dyn KubeStore,
    admin: &dyn RiffDbAdminPort,
    clock: &dyn Clock,
    cluster: &RiffDBCluster,
    db: &RiffDBDatabase,
    status: &mut RiffDBClusterStatus,
    primary_dial: &RiffDbDialTarget,
    cs: &ClusterStatusView,
    backup_verified_for_target_image: bool,
) -> Result<UpgradeStepOutcome, RaftReconcileError> {
    let namespace = cluster.metadata.namespace.as_deref().unwrap_or("default");
    let cluster_name = cluster.metadata.name.as_deref().ok_or_else(|| {
        RaftReconcileError::Validation("cluster missing metadata.name".to_owned())
    })?;
    let db_cr_name = db.metadata.name.as_deref().unwrap_or(&db.spec.alias);
    let observed_gen = cluster.metadata.generation;
    let target_image = format_image_ref(&cluster.spec.image);

    let needs_upgrade = status
        .instances
        .iter()
        .any(|inst| inst.running_image != target_image);
    if !needs_upgrade {
        return Ok(UpgradeStepOutcome::UpToDate);
    }

    if cluster.spec.upgrade.strategy != UpgradeStrategy::RollingSwitchover {
        return Err(RaftReconcileError::Validation(
            "raft clusters require upgrade.strategy=rollingSwitchover".to_owned(),
        ));
    }

    // Halt if any member is quarantined or not ready, or if a membership change is in flight.
    let target_voters = usize::from(cluster.spec.topology.voters);
    let healthy_voters = status
        .instances
        .iter()
        .filter(|i| {
            (i.role == InstanceRole::Primary || i.role == InstanceRole::Follower) && i.ready
        })
        .count();
    let any_quarantined = status
        .instances
        .iter()
        .any(|i| i.role == InstanceRole::Quarantined);
    if any_quarantined || cs.membership_changing || healthy_voters < target_voters {
        reconcile_quorum_pdb(
            store,
            namespace,
            cluster_name,
            cluster.spec.topology.voters,
            healthy_voters,
            false,
        )
        .await?;
        status.phase = ClusterPhase::Degraded;
        status.conditions = vec![make_condition(
            clock,
            "UpgradeInProgress",
            false,
            "UpgradeBlockedUnhealthy",
            format!("waiting for all {target_voters} voters healthy before advancing rollout"),
            observed_gen,
        )];
        store
            .patch_cluster_status(namespace, cluster_name, status.clone())
            .await?;
        return Ok(UpgradeStepOutcome::BlockedUnhealthy);
    }

    // Enforce pre-upgrade backup gate when enabled (`spec.upgrade.requireBackupBeforeUpgrade`).
    if cluster.spec.upgrade.require_backup_before_upgrade && !backup_verified_for_target_image {
        status.phase = ClusterPhase::Ready;
        status.conditions = vec![make_condition(
            clock,
            "UpgradeInProgress",
            false,
            "AwaitingPreUpgradeBackup",
            format!("verified RiffDBBackup required before rolling upgrade to '{target_image}'"),
            observed_gen,
        )];
        store
            .patch_cluster_status(namespace, cluster_name, status.clone())
            .await?;
        return Ok(UpgradeStepOutcome::AwaitingPreUpgradeBackup);
    }

    // Lock voluntary disruptions to 0 while upgrading a member.
    reconcile_quorum_pdb(
        store,
        namespace,
        cluster_name,
        cluster.spec.topology.voters,
        healthy_voters,
        false,
    )
    .await?;

    let extra_sans = vec![
        format!("{}.{namespace}.svc", primary_service_name(db_cr_name)),
        format!("{}.{namespace}.svc", followers_service_name(db_cr_name)),
    ];

    // Phase A: Upgrade non-primary members first, strictly one pod per reconcile pass.
    if let Some(index) = status
        .instances
        .iter()
        .position(|i| i.role != InstanceRole::Primary && i.running_image != target_image)
    {
        let inst_name = status.instances[index].name.clone();
        let inst_dns = status.instances[index].tls_identity.clone();
        let is_joiner = status.instances[index].sequence > 1;

        store.delete_pod(namespace, &inst_name).await?;
        ensure_member_resources(
            store,
            clock,
            namespace,
            cluster_name,
            &cluster.spec,
            db,
            &inst_name,
            &inst_dns,
            &extra_sans,
            is_joiner,
        )
        .await?;

        status.instances[index].running_image = target_image.clone();
        status.instances[index].ready = false;
        status.instances[index].pod_phase = "Pending".to_owned();
        status.phase = ClusterPhase::Upgrading;
        status.conditions = vec![make_condition(
            clock,
            "UpgradeInProgress",
            true,
            "UpgradingFollower",
            format!("upgrading follower '{inst_name}' to '{target_image}'"),
            observed_gen,
        )];
        store
            .patch_cluster_status(namespace, cluster_name, status.clone())
            .await?;
        return Ok(UpgradeStepOutcome::UpgradedFollower);
    }

    // Phase B: All non-primary voters run target_image & are ready; switch primary leadership losslessly.
    let upgraded_follower_node_id = status
        .instances
        .iter()
        .find(|i| i.role == InstanceRole::Follower && i.ready && i.running_image == target_image)
        .and_then(|i| i.node_id.as_deref()?.parse::<u64>().ok());

    let Some(target_node_id) = upgraded_follower_node_id else {
        return Ok(UpgradeStepOutcome::BlockedUnhealthy);
    };

    let req_id = ensure_in_flight_request_id(status, clock);
    store
        .patch_cluster_status(namespace, cluster_name, status.clone())
        .await?;

    match admin
        .cluster_switchover(primary_dial, &req_id, target_node_id)
        .await?
    {
        ClusterRpcOutcome::Status(updated) => {
            status.in_flight_cluster_request_id = None;
            for inst in &mut status.instances {
                if let Some(member) = updated
                    .members
                    .iter()
                    .find(|m| m.tls_identity == inst.tls_identity)
                {
                    inst.role = if member.node_id == updated.designated_node_id {
                        InstanceRole::Primary
                    } else if member.voter {
                        InstanceRole::Follower
                    } else {
                        InstanceRole::Learner
                    };
                }
            }
            let designated_str = updated.designated_node_id.to_string();
            status.designated_primary_instance = status
                .instances
                .iter()
                .find(|i| i.node_id.as_deref() == Some(designated_str.as_str()))
                .map(|i| i.name.clone());
            status.phase = ClusterPhase::Upgrading;
            status.conditions = vec![make_condition(
                clock,
                "UpgradeInProgress",
                true,
                "PrimarySwitchedOver",
                format!(
                    "lossless switchover moved primary to node {target_node_id}; former primary will upgrade next"
                ),
                observed_gen,
            )];
            store
                .patch_cluster_status(namespace, cluster_name, status.clone())
                .await?;
            Ok(UpgradeStepOutcome::SwitchedOverPrimary)
        }
        ClusterRpcOutcome::Refused(ClusterRefusalKind::TargetBehind) => {
            // Respect ADR-0387 Amendment 8 backoff: never force; retry after >= lease_duration_ms.
            status.in_flight_cluster_request_id = None;
            status.phase = ClusterPhase::Upgrading;
            status.conditions = vec![make_condition(
                clock,
                "UpgradeInProgress",
                true,
                "SwitchoverDeferredTargetBehind",
                format!(
                    "switchover target node {target_node_id} behind tail; backing off >= {} ms",
                    cluster.spec.replication.lease_duration_milliseconds
                ),
                observed_gen,
            )];
            store
                .patch_cluster_status(namespace, cluster_name, status.clone())
                .await?;
            Ok(UpgradeStepOutcome::SwitchoverTargetBehind)
        }
        ClusterRpcOutcome::Refused(other) => Err(RaftReconcileError::Port(PortError::Transient(
            format!("rolling upgrade switchover refused: {other:?}"),
        ))),
    }
}

/// Reconciles an explicit `spec.maintenance.preferredPrimaryByDatabase` switchover request.
pub async fn reconcile_preferred_primary_switchover(
    store: &dyn KubeStore,
    admin: &dyn RiffDbAdminPort,
    clock: &dyn Clock,
    cluster: &RiffDBCluster,
    database_alias: &str,
    status: &mut RiffDBClusterStatus,
    primary_dial: &RiffDbDialTarget,
) -> Result<bool, RaftReconcileError> {
    let Some(preferred_instance) = cluster
        .spec
        .maintenance
        .preferred_primary_by_database
        .get(database_alias)
    else {
        return Ok(false);
    };

    let current_primary = status
        .designated_primary_by_database
        .get(database_alias)
        .map(String::as_str)
        .or(status.designated_primary_instance.as_deref());
    if current_primary == Some(preferred_instance.as_str()) {
        return Ok(false);
    }

    let Some(target_node_id) = status
        .instances
        .iter()
        .find(|i| {
            let db_role = i
                .roles_by_database
                .get(database_alias)
                .copied()
                .unwrap_or(i.role);
            i.name == *preferred_instance && db_role == InstanceRole::Follower && i.ready
        })
        .and_then(|i| {
            i.node_ids_by_database
                .get(database_alias)
                .map(String::as_str)
                .or(i.node_id.as_deref())
                .and_then(|raw| raw.parse::<u64>().ok())
        })
    else {
        return Ok(false);
    };

    let namespace = cluster.metadata.namespace.as_deref().unwrap_or("default");
    let cluster_name = cluster.metadata.name.as_deref().ok_or_else(|| {
        RaftReconcileError::Validation("cluster missing metadata.name".to_owned())
    })?;
    let req_id = ensure_in_flight_request_id(status, clock);
    store
        .patch_cluster_status(namespace, cluster_name, status.clone())
        .await?;

    match admin
        .cluster_switchover(primary_dial, &req_id, target_node_id)
        .await?
    {
        ClusterRpcOutcome::Status(updated) => {
            status.in_flight_cluster_request_id = None;
            for inst in &mut status.instances {
                if let Some(member) = updated
                    .members
                    .iter()
                    .find(|m| m.tls_identity == inst.tls_identity)
                {
                    let db_role = if member.node_id == updated.designated_node_id {
                        InstanceRole::Primary
                    } else if member.voter {
                        InstanceRole::Follower
                    } else {
                        InstanceRole::Learner
                    };
                    inst.roles_by_database
                        .insert(database_alias.to_owned(), db_role);
                    inst.node_ids_by_database
                        .insert(database_alias.to_owned(), member.node_id.to_string());
                    if status.designated_primary_by_database.len() <= 1 {
                        inst.role = db_role;
                    }
                }
            }
            status
                .designated_primary_by_database
                .insert(database_alias.to_owned(), preferred_instance.clone());
            if status.designated_primary_by_database.len() <= 1 {
                status.designated_primary_instance = Some(preferred_instance.clone());
            }
            store
                .patch_cluster_status(namespace, cluster_name, status.clone())
                .await?;
            Ok(true)
        }
        ClusterRpcOutcome::Refused(ClusterRefusalKind::TargetBehind) => {
            status.in_flight_cluster_request_id = None;
            store
                .patch_cluster_status(namespace, cluster_name, status.clone())
                .await?;
            Ok(false)
        }
        ClusterRpcOutcome::Refused(other) => Err(RaftReconcileError::Port(PortError::Transient(
            format!("preferred primary switchover refused: {other:?}"),
        ))),
    }
}
