//! Explicit declarative Raft voter replacement (`ADR-0387` Decision 8,
//! `ADR-0393` Decision 10, `ADR-0443` Decision 4, `WP-1046`).
//!
//! Voter replacement NEVER runs automatically on pod loss or rollback
//! quarantine. It executes solely when an operator declares
//! `spec.maintenance.replaceVoter`, always allocating a brand-new monotonic
//! `nextInstanceSequence` (fresh `tls_identity` and empty PVCs) before invoking
//! `ChangeCluster(ReplaceVoter)`.

use std::collections::BTreeMap;

use crate::crd::{
    ClusterPhase, InstanceRole, InstanceStatus, RiffDBCluster, RiffDBClusterStatus, RiffDBDatabase,
};
use crate::ports::{
    Clock, ClusterRefusalKind, ClusterRpcOutcome, ClusterStatusView, KubeStore, PortError,
    RiffDbAdminPort, RiffDbDialTarget, build_secret,
};
use crate::reconcile::endpoints::{followers_service_name, primary_service_name};
use crate::reconcile::make_condition;
use crate::reconcile::network::{
    member_tls_identity_dns, reconcile_quorum_pdb, reconcile_raft_network,
};
use crate::reconcile::raft::{
    KEY_CLUSTER_JOIN_JSON, RaftReconcileError, encode_join_file, ensure_in_flight_request_id,
    ensure_member_resources, member_join_file_secret_name,
};
use crate::reconcile::standalone::{format_image_ref, instance_name_for_sequence};
use crate::tls::cluster_labels;

/// Outcome of one explicit declarative voter replacement step.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ReplacementOutcome {
    /// No `spec.maintenance.replaceVoter` is configured or target already removed.
    NoReplacementRequested,
    /// Target voter is currently the designated primary; switched leadership away first.
    SwitchedOffTargetPrimary,
    /// Added a fresh monotonic replacement learner (`<cluster>-<next_seq>`) onto empty PVCs.
    ReplacementLearnerAdded {
        /// New replacement instance name.
        learner_instance: String,
    },
    /// Replacement learner is still starting or catching up (`LearnerBehind`).
    WaitingForLearnerCatchUp {
        /// New replacement instance name.
        learner_instance: String,
    },
    /// `ChangeCluster(ReplaceVoter)` completed, old Pod deleted, and NetworkPolicy updated.
    VoterReplaced {
        /// Old voter instance name that was retired.
        old_instance: String,
        /// New voter instance name that replaced it.
        new_instance: String,
    },
}

/// Reconciles an explicit `spec.maintenance.replaceVoter` directive.
#[allow(clippy::too_many_arguments)]
pub async fn reconcile_explicit_voter_replacement(
    store: &dyn KubeStore,
    admin: &dyn RiffDbAdminPort,
    clock: &dyn Clock,
    cluster: &RiffDBCluster,
    db: &RiffDBDatabase,
    status: &mut RiffDBClusterStatus,
    primary_dial: &RiffDbDialTarget,
    cs: &ClusterStatusView,
) -> Result<ReplacementOutcome, RaftReconcileError> {
    let Some(intent) = &cluster.spec.maintenance.replace_voter else {
        return Ok(ReplacementOutcome::NoReplacementRequested);
    };

    let namespace = cluster.metadata.namespace.as_deref().unwrap_or("default");
    let cluster_name = cluster.metadata.name.as_deref().ok_or_else(|| {
        RaftReconcileError::Validation("cluster missing metadata.name".to_owned())
    })?;
    let db_cr_name = db.metadata.name.as_deref().unwrap_or(&db.spec.alias);
    let observed_gen = cluster.metadata.generation;

    // Locate the voter being replaced. If already absent from both status & Raft membership, we're done.
    let Some(old_inst) = status
        .instances
        .iter()
        .find(|i| i.name == intent.instance_name)
        .cloned()
    else {
        return Ok(ReplacementOutcome::NoReplacementRequested);
    };
    let Some(old_node_id) = old_inst
        .node_id
        .as_deref()
        .and_then(|raw| raw.parse::<u64>().ok())
        .or_else(|| {
            cs.members
                .iter()
                .find(|m| m.tls_identity == old_inst.tls_identity)
                .map(|m| m.node_id)
        })
    else {
        return Err(RaftReconcileError::Validation(format!(
            "replaceVoter target '{}' has no known Raft node_id",
            intent.instance_name
        )));
    };

    // Lock voluntary disruptions during voter replacement.
    reconcile_quorum_pdb(
        store,
        namespace,
        cluster_name,
        cluster.spec.topology.voters,
        0,
        false,
    )
    .await?;

    // If the voter being replaced is currently the designated primary, switch leadership away first (`ADR-0387` Decision 8).
    if cs.designated_node_id == old_node_id {
        let Some(other_voter_id) = status
            .instances
            .iter()
            .find(|i| i.name != old_inst.name && i.role == InstanceRole::Follower && i.ready)
            .and_then(|i| i.node_id.as_deref()?.parse::<u64>().ok())
        else {
            return Err(RaftReconcileError::Port(PortError::Transient(
                "cannot replace designated primary without another healthy follower voter"
                    .to_owned(),
            )));
        };
        let req_id = ensure_in_flight_request_id(status, clock);
        store
            .patch_cluster_status(namespace, cluster_name, status.clone())
            .await?;
        match admin
            .cluster_switchover(primary_dial, &req_id, other_voter_id)
            .await?
        {
            ClusterRpcOutcome::Status(_) => {
                status.in_flight_cluster_request_id = None;
                store
                    .patch_cluster_status(namespace, cluster_name, status.clone())
                    .await?;
                return Ok(ReplacementOutcome::SwitchedOffTargetPrimary);
            }
            ClusterRpcOutcome::Refused(other) => {
                return Err(RaftReconcileError::Port(PortError::Transient(format!(
                    "switchover off target primary refused: {other:?}"
                ))));
            }
        }
    }

    let extra_sans = vec![
        format!("{}.{namespace}.svc", primary_service_name(db_cr_name)),
        format!("{}.{namespace}.svc", followers_service_name(db_cr_name)),
    ];

    // Step 1: Check whether a fresh replacement learner already exists in membership.
    let existing_learner = cs
        .members
        .iter()
        .find(|m| !m.voter && m.tls_identity != old_inst.tls_identity);

    let Some(learner_member) = existing_learner else {
        // Mint a strictly new monotonic instance (never reusing `old_inst.tls_identity`!).
        let seq = status.next_instance_sequence.max(1);
        let new_name = instance_name_for_sequence(cluster_name, seq);
        let new_dns = member_tls_identity_dns(namespace, cluster_name, &new_name);
        if new_dns == old_inst.tls_identity {
            return Err(RaftReconcileError::Validation(
                "replacement tls_identity collided with replaced voter (ADR-0393 violation)"
                    .to_owned(),
            ));
        }

        status.next_instance_sequence = seq.saturating_add(1);
        status.instances.push(InstanceStatus {
            name: new_name.clone(),
            sequence: seq,
            pod_phase: "Pending".to_owned(),
            ready: false,
            role: InstanceRole::Learner,
            node_id: None,
            node_ids_by_database: BTreeMap::new(),
            roles_by_database: BTreeMap::new(),
            tls_identity: new_dns.clone(),
            running_image: format_image_ref(&cluster.spec.image),
        });
        let req_id = ensure_in_flight_request_id(status, clock);
        store
            .patch_cluster_status(namespace, cluster_name, status.clone())
            .await?;

        let endpoint = format!("https://{new_dns}:{}", cluster.spec.listener.cluster_port);
        match admin
            .cluster_add_learner(primary_dial, &req_id, &endpoint, &new_dns)
            .await?
        {
            ClusterRpcOutcome::Status(updated) => {
                status.in_flight_cluster_request_id = None;
                if let Some(added) = updated.members.iter().find(|m| m.tls_identity == new_dns)
                    && let Some(inst) = status.instances.iter_mut().find(|i| i.name == new_name)
                {
                    inst.node_id = Some(added.node_id.to_string());
                }
                let join_bytes = encode_join_file(&updated)?;
                let join_secret = build_secret(
                    namespace,
                    &member_join_file_secret_name(&new_name),
                    cluster_labels(cluster_name, "join-file"),
                    BTreeMap::from([(KEY_CLUSTER_JOIN_JSON.to_owned(), join_bytes)]),
                );
                store.upsert_secret(namespace, join_secret).await?;
                ensure_member_resources(
                    store,
                    clock,
                    namespace,
                    cluster_name,
                    &cluster.spec,
                    db,
                    &new_name,
                    &new_dns,
                    &extra_sans,
                    true,
                )
                .await?;
                let active_names: Vec<String> =
                    status.instances.iter().map(|i| i.name.clone()).collect();
                reconcile_raft_network(
                    store,
                    namespace,
                    cluster_name,
                    &cluster.spec,
                    &active_names,
                )
                .await?;
                status.phase = ClusterPhase::Degraded;
                status.conditions = vec![make_condition(
                    clock,
                    "VoterReplacementInProgress",
                    true,
                    "ReplacementLearnerAdded",
                    format!(
                        "added fresh replacement learner '{new_name}' to replace '{}' (reason: {})",
                        old_inst.name, intent.reason
                    ),
                    observed_gen,
                )];
                store
                    .patch_cluster_status(namespace, cluster_name, status.clone())
                    .await?;
                return Ok(ReplacementOutcome::ReplacementLearnerAdded {
                    learner_instance: new_name,
                });
            }
            ClusterRpcOutcome::Refused(other) => {
                return Err(RaftReconcileError::Port(PortError::Transient(format!(
                    "add replacement learner refused: {other:?}"
                ))));
            }
        }
    };

    // Step 2: Replacement learner exists -> verify it is Ready, then invoke `ChangeCluster(ReplaceVoter)`.
    let learner_inst = status
        .instances
        .iter()
        .find(|i| i.tls_identity == learner_member.tls_identity)
        .cloned()
        .ok_or_else(|| {
            RaftReconcileError::Validation(
                "replacement learner in Raft membership missing from status.instances".to_owned(),
            )
        })?;

    if !learner_inst.ready {
        return Ok(ReplacementOutcome::WaitingForLearnerCatchUp {
            learner_instance: learner_inst.name,
        });
    }

    let req_id = ensure_in_flight_request_id(status, clock);
    store
        .patch_cluster_status(namespace, cluster_name, status.clone())
        .await?;

    match admin
        .cluster_replace_voter(primary_dial, &req_id, old_node_id, learner_member.node_id)
        .await?
    {
        ClusterRpcOutcome::Status(updated) => {
            status.in_flight_cluster_request_id = None;
            // Delete the replaced voter Pod (old PVCs are intentionally kept for operator forensics/cleanup).
            let _ = store.delete_pod(namespace, &old_inst.name).await;
            status.instances.retain(|i| i.name != old_inst.name);
            for inst in &mut status.instances {
                if let Some(member) = updated
                    .members
                    .iter()
                    .find(|m| m.tls_identity == inst.tls_identity)
                {
                    inst.node_id = Some(member.node_id.to_string());
                    inst.role = if member.node_id == updated.designated_node_id {
                        InstanceRole::Primary
                    } else if member.voter {
                        InstanceRole::Follower
                    } else {
                        InstanceRole::Learner
                    };
                }
            }
            // Immediately revoke cluster-port NetworkPolicy admission from the replaced member.
            let active_names: Vec<String> =
                status.instances.iter().map(|i| i.name.clone()).collect();
            reconcile_raft_network(store, namespace, cluster_name, &cluster.spec, &active_names)
                .await?;

            status.phase = ClusterPhase::Ready;
            status.conditions = vec![make_condition(
                clock,
                "VoterReplaced",
                true,
                "ReplacementComplete",
                format!(
                    "replaced voter '{}' (node {}) with '{}' (node {}); remove spec.maintenance.replaceVoter when ready",
                    old_inst.name, old_node_id, learner_inst.name, learner_member.node_id
                ),
                observed_gen,
            )];
            store
                .patch_cluster_status(namespace, cluster_name, status.clone())
                .await?;
            Ok(ReplacementOutcome::VoterReplaced {
                old_instance: old_inst.name,
                new_instance: learner_inst.name,
            })
        }
        ClusterRpcOutcome::Refused(
            ClusterRefusalKind::LearnerBehind | ClusterRefusalKind::BarrierNotCovered,
        ) => {
            status.in_flight_cluster_request_id = None;
            status.conditions = vec![make_condition(
                clock,
                "VoterReplacementInProgress",
                true,
                "WaitingForLearnerCatchUp",
                format!(
                    "replacement learner '{}' catching up or waiting on voter-drop barrier",
                    learner_inst.name
                ),
                observed_gen,
            )];
            store
                .patch_cluster_status(namespace, cluster_name, status.clone())
                .await?;
            Ok(ReplacementOutcome::WaitingForLearnerCatchUp {
                learner_instance: learner_inst.name,
            })
        }
        ClusterRpcOutcome::Refused(other) => Err(RaftReconcileError::Port(PortError::Transient(
            format!("replace voter refused: {other:?}"),
        ))),
    }
}
