//! Raft control-plane cluster reconciler (`ADR-0387`, `ADR-0393`, `ADR-0414`,
//! `ADR-0443` Decisions 2 & 4).
//!
//! Manages each cluster member as an independent `Pod` + `data` PVC + `backups`
//! PVC with a strictly monotonic `nextInstanceSequence` (never a `StatefulSet`,
//! never reusing a removed member's `tls_identity`).

use std::collections::BTreeMap;
use std::fmt::{self, Write as _};

use k8s_openapi::api::core::v1::{
    Capabilities, ConfigMap, ConfigMapVolumeSource, Container, ContainerPort, EmptyDirVolumeSource,
    ExecAction, KeyToPath, PersistentVolumeClaim, PersistentVolumeClaimSpec,
    PersistentVolumeClaimVolumeSource, Pod, PodSpec, Probe, ProjectedVolumeSource,
    ResourceRequirements, SecretProjection, SecurityContext, Volume, VolumeMount, VolumeProjection,
};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use riffdb_types::{ClusterJoinFileV1, ClusterJoinMemberV1, RequestId};
use zeroize::Zeroizing;

use crate::config_render::{ANNOTATION_DB_FINGERPRINTS, render_raft_member_config};
use crate::crd::{
    ClusterMode, ClusterPhase, CommitAcknowledgementMode, InstanceRole, InstanceStatus,
    RiffDBCluster, RiffDBClusterSpec, RiffDBClusterStatus, RiffDBDatabase,
};
use crate::ports::{
    Clock, ClusterPolicyView, ClusterRefusalKind, ClusterRpcOutcome, ClusterStatusView, KubeStore,
    PortError, RiffDbAdminPort, RiffDbDialTarget, build_secret, read_secret_utf8,
};
use crate::reconcile::database::KEY_OPERATOR_CREDENTIAL;
use crate::reconcile::endpoints::{
    EndpointBackend, followers_service_name, primary_service_name, reconcile_database_endpoints,
};
use crate::reconcile::make_condition;
use crate::reconcile::network::{
    member_tls_identity_dns, members_headless_service_name, reconcile_quorum_pdb,
    reconcile_raft_network,
};
use crate::reconcile::standalone::{
    CONTAINER_RIFFDBD, RIFFDB_UID_GID, backups_pvc_name, data_pvc_name, format_image_ref,
    instance_name_for_sequence, pod_is_ready,
};
use crate::tls::{
    KEY_APP_CA_CERT, KEY_CAPABILITY_KEYS, KEY_IDEMPOTENCY_KEYS, KEY_MEMBER_CA_CERT,
    KEY_MEMBER_CHAIN, KEY_MEMBER_KEY, KEY_SERVER_CHAIN, KEY_SERVER_KEY, TlsReconcileError,
    cluster_labels, reconcile_digest_keys, reconcile_instance_tls,
};
use crate::validation::MAX_RAFT_DATABASES_SINGLE_DB;

/// Secret key inside `<instance>-join-file` storing canonical `riffdb.cluster-join/v1` JSON.
pub const KEY_CLUSTER_JOIN_JSON: &str = "cluster-join.json";

/// Pod container termination reason / message marker indicating out-of-band rollback quarantine (`ADR-0387` Amendment 10).
pub const ROLLBACK_QUARANTINE_REASON: &str = "control_plane_rollback_detected";

/// Pod container termination message marker indicating a stale join file (`ADR-0414` Amendment 1/2).
pub const JOIN_FILE_STALE_REASON: &str = "control_plane_join_file_stale";

/// Errors returned while reconciling a Raft `RiffDBCluster`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RaftReconcileError {
    /// Spec or database cardinality failed validation.
    Validation(String),
    /// TLS or digest-key provisioning failed.
    Tls(TlsReconcileError),
    /// Join file construction or encoding failed.
    JoinFile(String),
    /// Member `riffdbd.toml` rendering failed.
    Config(String),
    /// Underlying Kubernetes or RiffDB admin port error.
    Port(PortError),
}

impl fmt::Display for RaftReconcileError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Validation(msg) => write!(formatter, "raft validation failed: {msg}"),
            Self::Tls(err) => err.fmt(formatter),
            Self::JoinFile(msg) => write!(formatter, "join file error: {msg}"),
            Self::Config(msg) => write!(formatter, "config render error: {msg}"),
            Self::Port(err) => err.fmt(formatter),
        }
    }
}

impl std::error::Error for RaftReconcileError {}

impl From<TlsReconcileError> for RaftReconcileError {
    fn from(err: TlsReconcileError) -> Self {
        Self::Tls(err)
    }
}

impl From<PortError> for RaftReconcileError {
    fn from(err: PortError) -> Self {
        Self::Port(err)
    }
}

/// Canonical ConfigMap name for one Raft instance.
#[must_use]
pub fn member_config_map_name(instance_name: &str) -> String {
    format!("{instance_name}-config")
}

/// Canonical join-file Secret name for a joining Raft instance.
#[must_use]
pub fn member_join_file_secret_name(instance_name: &str) -> String {
    format!("{instance_name}-join-file")
}

/// Encodes a `ClusterStatusView` into canonical `riffdb.cluster-join/v1` JSON bytes (`ADR-0414`).
pub fn encode_join_file(status: &ClusterStatusView) -> Result<Vec<u8>, RaftReconcileError> {
    let members: Vec<ClusterJoinMemberV1> = status
        .members
        .iter()
        .map(|m| ClusterJoinMemberV1 {
            node_id: m.node_id,
            endpoint: m.endpoint.clone(),
            tls_identity: m.tls_identity.clone(),
            registration_hold: m.registration_hold,
            voter: m.voter,
        })
        .collect();
    let join_file = ClusterJoinFileV1::new(
        status.cluster_id,
        members,
        status.designated_node_id,
        status.database_id,
        status.history_incarnation,
    )
    .map_err(|err| RaftReconcileError::JoinFile(err.to_string()))?;
    Ok(join_file.encode())
}

/// Reconciles one Raft `RiffDBCluster` across bootstrap, learner joins,
/// promotion, policy convergence, NetworkPolicy sync, and per-DB `EndpointSlice` routing.
///
/// Each reconcile pass performs at most one deterministic control-plane mutation
/// using a persisted UUIDv7 `in_flight_cluster_request_id` so crashes at any
/// point replay idempotently without minting duplicate learners or reusing a
/// removed member's `tls_identity`.
pub async fn reconcile_raft_cluster(
    store: &dyn KubeStore,
    admin: &dyn RiffDbAdminPort,
    clock: &dyn Clock,
    cluster: &RiffDBCluster,
    databases: &[RiffDBDatabase],
) -> Result<RiffDBClusterStatus, RaftReconcileError> {
    let namespace = cluster.metadata.namespace.as_deref().unwrap_or("default");
    let cluster_name = cluster.metadata.name.as_deref().ok_or_else(|| {
        RaftReconcileError::Validation("cluster missing metadata.name".to_owned())
    })?;
    let observed_gen = cluster.metadata.generation;

    if cluster.spec.topology.mode != ClusterMode::Raft {
        return Err(RaftReconcileError::Validation(
            "reconcile_raft_cluster requires topology.mode=raft".to_owned(),
        ));
    }
    cluster
        .spec
        .validate()
        .map_err(|err| RaftReconcileError::Validation(err.to_string()))?;

    // Enforce single-database Raft limit until ADR-0444 multi-DB Raft lands.
    if databases.is_empty() {
        let mut status = cluster.status.clone().unwrap_or_default();
        status.phase = ClusterPhase::Pending;
        status.observed_generation = observed_gen;
        status.conditions = vec![make_condition(
            clock,
            "Ready",
            false,
            "AwaitingDatabase",
            "raft cluster requires one bound RiffDBDatabase CR before starting",
            observed_gen,
        )];
        store
            .patch_cluster_status(namespace, cluster_name, status.clone())
            .await?;
        return Ok(status);
    }
    if databases.len() > MAX_RAFT_DATABASES_SINGLE_DB {
        let mut status = cluster.status.clone().unwrap_or_default();
        status.phase = ClusterPhase::Degraded;
        status.observed_generation = observed_gen;
        status.conditions = vec![make_condition(
            clock,
            "ConfigurationAccepted",
            false,
            "MultipleDatabasesNotSupportedOnRaftYet",
            format!(
                "raft clusters currently support at most {MAX_RAFT_DATABASES_SINGLE_DB} RiffDBDatabase until ADR-0444 lands"
            ),
            observed_gen,
        )];
        store
            .patch_cluster_status(namespace, cluster_name, status)
            .await?;
        return Err(RaftReconcileError::Validation(format!(
            "raft cluster supports at most {MAX_RAFT_DATABASES_SINGLE_DB} database currently"
        )));
    }

    let db = &databases[0];
    let db_cr_name = db.metadata.name.as_deref().unwrap_or(&db.spec.alias);
    db.spec
        .validate()
        .map_err(|err| RaftReconcileError::Validation(err.to_string()))?;
    db.spec
        .validate_for_cluster_mode(ClusterMode::Raft)
        .map_err(|err| RaftReconcileError::Validation(err.to_string()))?;

    let extra_sans = vec![
        format!("{}.{namespace}.svc", primary_service_name(db_cr_name)),
        format!("{}.{namespace}.svc", followers_service_name(db_cr_name)),
    ];

    // 1. Reconcile cluster-wide digest keys Secret.
    reconcile_digest_keys(store, namespace, cluster_name, &cluster.spec).await?;

    let mut status = cluster.status.clone().unwrap_or_default();
    status.observed_generation = observed_gen;
    if status.next_instance_sequence == 0 {
        status.next_instance_sequence = 1;
    }

    // 2. Ensure seed instance `<cluster>-1` is provisioned if no instances exist yet.
    if status.instances.is_empty() {
        let seed_seq = status.next_instance_sequence;
        let seed_name = instance_name_for_sequence(cluster_name, seed_seq);
        let seed_dns = member_tls_identity_dns(namespace, cluster_name, &seed_name);
        status.next_instance_sequence = seed_seq.saturating_add(1);
        status.instances.push(InstanceStatus {
            name: seed_name.clone(),
            sequence: seed_seq,
            pod_phase: "Pending".to_owned(),
            ready: false,
            role: InstanceRole::Initializing,
            node_id: None,
            tls_identity: seed_dns.clone(),
            running_image: format_image_ref(&cluster.spec.image),
        });
        status.phase = ClusterPhase::Bootstrapping;

        // Persist monotonic sequence allocation before creating Pod/PVC.
        store
            .patch_cluster_status(namespace, cluster_name, status.clone())
            .await?;

        ensure_member_resources(
            store,
            clock,
            namespace,
            cluster_name,
            &cluster.spec,
            db,
            &seed_name,
            &seed_dns,
            &extra_sans,
            false,
        )
        .await?;
    }

    // 3. Reconcile NetworkPolicy & headless member Service for all active instances.
    let active_names: Vec<String> = status.instances.iter().map(|i| i.name.clone()).collect();
    reconcile_raft_network(store, namespace, cluster_name, &cluster.spec, &active_names).await?;

    // 4. Refresh Pod states, check for rollback quarantine or stale join-file exits.
    let mut pod_ips: BTreeMap<String, String> = BTreeMap::new();
    let mut quarantined_instances: Vec<String> = Vec::new();
    let mut stale_joiners: Vec<String> = Vec::new();

    for inst in &mut status.instances {
        if let Some(pod) = store.get_pod(namespace, &inst.name).await? {
            inst.pod_phase = pod
                .status
                .as_ref()
                .and_then(|s| s.phase.clone())
                .unwrap_or_else(|| "Pending".to_owned());
            inst.ready = pod_is_ready(&pod);
            if let Some(ip) = pod.status.as_ref().and_then(|s| s.pod_ip.clone()) {
                pod_ips.insert(inst.name.clone(), ip);
            }
            if let Some(term_msg) = container_termination_message(&pod) {
                if term_msg.contains(ROLLBACK_QUARANTINE_REASON) {
                    inst.role = InstanceRole::Quarantined;
                    inst.ready = false;
                    quarantined_instances.push(inst.name.clone());
                } else if term_msg.contains(JOIN_FILE_STALE_REASON) {
                    stale_joiners.push(inst.name.clone());
                }
            }
        } else {
            inst.pod_phase = "Missing".to_owned();
            inst.ready = false;
        }
    }

    // Fail closed and halt all automatic rollouts/joins if any member is rollback-quarantined (`ADR-0387` Amendment 10).
    if !quarantined_instances.is_empty() {
        status.phase = ClusterPhase::ActionRequired;
        status.conditions = vec![
            make_condition(
                clock,
                "RollbackQuarantined",
                true,
                "ControlPlaneRollbackDetected",
                format!(
                    "member(s) {:?} quarantined for out-of-band rollback; set spec.maintenance.replaceVoter to replace onto an empty PVC (never automatic)",
                    quarantined_instances
                ),
                observed_gen,
            ),
            make_condition(
                clock,
                "MemberActionRequired",
                true,
                "ManualVoterReplacementRequired",
                "explicit spec.maintenance.replaceVoter required".to_owned(),
                observed_gen,
            ),
        ];
        reconcile_quorum_pdb(
            store,
            namespace,
            cluster_name,
            cluster.spec.topology.voters,
            0,
            false,
        )
        .await?;
        store
            .patch_cluster_status(namespace, cluster_name, status.clone())
            .await?;
        return Ok(status);
    }

    // 5. Read operator bearer credential (must exist before admin RPCs can run).
    let Some(operator_token) = store
        .get_secret(namespace, &db.spec.bootstrap.operator_secret_name)
        .await?
        .and_then(|s| read_secret_utf8(&s, KEY_OPERATOR_CREDENTIAL))
        .filter(|tok| !tok.trim().is_empty())
    else {
        // Ensure seed pod exists while waiting for operator bootstrap.
        let seed_inst = status.instances[0].clone();
        ensure_member_resources(
            store,
            clock,
            namespace,
            cluster_name,
            &cluster.spec,
            db,
            &seed_inst.name,
            &seed_inst.tls_identity,
            &extra_sans,
            false,
        )
        .await?;
        status.phase = ClusterPhase::Bootstrapping;
        status.conditions = vec![make_condition(
            clock,
            "Ready",
            false,
            "AwaitingOperatorBootstrap",
            format!(
                "waiting for operator credential Secret '{}'",
                db.spec.bootstrap.operator_secret_name
            ),
            observed_gen,
        )];
        store
            .patch_cluster_status(namespace, cluster_name, status.clone())
            .await?;
        return Ok(status);
    };

    // 6. Probe cluster status across running pods to locate the designated primary (or uninitialized seed).
    let mut primary_target: Option<(String, RiffDbDialTarget)> = None;
    let mut latest_cluster_status: Option<ClusterStatusView> = None;
    let mut seed_needs_init: Option<(String, RiffDbDialTarget)> = None;

    for inst in &status.instances {
        let Some(target) = build_member_dial_target(
            store,
            namespace,
            &cluster.spec,
            db,
            &inst.name,
            &inst.tls_identity,
            &operator_token,
        )
        .await?
        else {
            continue;
        };

        match admin.get_cluster_status(&target).await {
            Ok(ClusterRpcOutcome::Status(cs)) => {
                if cs.designated_node_id != 0 && cs.answering_node_id == cs.designated_node_id {
                    primary_target = Some((inst.name.clone(), target));
                    latest_cluster_status = Some(cs);
                    break;
                }
                if latest_cluster_status.is_none() {
                    latest_cluster_status = Some(cs);
                }
            }
            Ok(ClusterRpcOutcome::Refused(ClusterRefusalKind::NotConfigured)) => {
                if status.cluster_id.is_none() && inst.sequence == 1 {
                    seed_needs_init = Some((inst.name.clone(), target));
                }
            }
            Ok(ClusterRpcOutcome::Refused(_)) | Err(_) => {}
        }
    }

    // 7. Handle one-time `cluster init` + mandatory seed Pod restart (`CLUSTER-ADMINISTRATION.md`).
    if latest_cluster_status.is_none()
        && let Some((seed_name, seed_target)) = seed_needs_init
    {
        let req_id = ensure_in_flight_request_id(&mut status, clock);
        store
            .patch_cluster_status(namespace, cluster_name, status.clone())
            .await?;

        match admin.cluster_initialize(&seed_target, &req_id).await? {
            ClusterRpcOutcome::Status(initialized) => {
                status.cluster_id = Some(hex_bytes(&initialized.cluster_id));
                status.in_flight_cluster_request_id = None;
                if let Some(seed_inst) = status.instances.iter_mut().find(|i| i.name == seed_name) {
                    seed_inst.node_id = Some(initialized.answering_node_id);
                }
                status.phase = ClusterPhase::Bootstrapping;
                status.conditions = vec![make_condition(
                    clock,
                    "Ready",
                    false,
                    "RestartingSeedAfterInit",
                    "cluster initialized; restarting seed pod to activate control plane",
                    observed_gen,
                )];
                store
                    .patch_cluster_status(namespace, cluster_name, status.clone())
                    .await?;
                // Restart seed pod cleanly (PVC retained!) so control store opens on next start.
                store.delete_pod(namespace, &seed_name).await?;
                return Ok(status);
            }
            ClusterRpcOutcome::Refused(ClusterRefusalKind::AlreadyInitialised) => {
                status.in_flight_cluster_request_id = None;
                store.delete_pod(namespace, &seed_name).await?;
                store
                    .patch_cluster_status(namespace, cluster_name, status.clone())
                    .await?;
                return Ok(status);
            }
            ClusterRpcOutcome::Refused(other) => {
                return Err(RaftReconcileError::Port(PortError::Transient(format!(
                    "cluster init refused: {other:?}"
                ))));
            }
        }
    }

    // If seed was deleted after init (or any existing instance pod is absent), recreate it cleanly.
    for inst in &status.instances {
        if store.get_pod(namespace, &inst.name).await?.is_none() {
            let is_joiner = inst.sequence > 1;
            ensure_member_resources(
                store,
                clock,
                namespace,
                cluster_name,
                &cluster.spec,
                db,
                &inst.name,
                &inst.tls_identity,
                &extra_sans,
                is_joiner,
            )
            .await?;
        }
    }

    let Some(cs) = latest_cluster_status else {
        status.phase = ClusterPhase::Bootstrapping;
        status.conditions = vec![make_condition(
            clock,
            "Ready",
            false,
            "AwaitingControlPlaneLeader",
            "waiting for Raft control-plane leader designation",
            observed_gen,
        )];
        store
            .patch_cluster_status(namespace, cluster_name, status.clone())
            .await?;
        return Ok(status);
    };

    // 8. Reconcile observed Raft roles & node IDs into status.instances.
    status.cluster_id = Some(hex_bytes(&cs.cluster_id));
    let mut designated_primary_name: Option<String> = None;
    for inst in &mut status.instances {
        if let Some(member) = cs
            .members
            .iter()
            .find(|m| m.tls_identity == inst.tls_identity)
        {
            inst.node_id = Some(member.node_id);
            if member.node_id == cs.designated_node_id {
                inst.role = InstanceRole::Primary;
                designated_primary_name = Some(inst.name.clone());
            } else if member.voter {
                inst.role = InstanceRole::Follower;
            } else {
                inst.role = InstanceRole::Learner;
            }
        }
    }
    status.designated_primary_instance = designated_primary_name.clone();

    // 9. Update per-database `<db>-primary` & `<db>-followers` Services + EndpointSlices immediately!
    let primary_backend = designated_primary_name.as_ref().and_then(|name| {
        let pod_ip = pod_ips.get(name)?;
        let ready = status
            .instances
            .iter()
            .find(|i| &i.name == name)
            .is_some_and(|i| i.ready);
        Some(EndpointBackend {
            pod_ip: pod_ip.clone(),
            pod_name: name.clone(),
            ready,
        })
    });
    let follower_backends: Vec<EndpointBackend> = status
        .instances
        .iter()
        .filter(|i| i.role == InstanceRole::Follower || i.role == InstanceRole::Learner)
        .filter_map(|i| {
            let pod_ip = pod_ips.get(&i.name)?;
            Some(EndpointBackend {
                pod_ip: pod_ip.clone(),
                pod_name: i.name.clone(),
                ready: i.ready,
            })
        })
        .collect();
    reconcile_database_endpoints(
        store,
        namespace,
        cluster_name,
        db_cr_name,
        cluster.spec.listener.port,
        primary_backend.as_ref(),
        &follower_backends,
    )
    .await?;

    // 10. Refresh stale join files if any joiner failed with `control_plane_join_file_stale`.
    if !stale_joiners.is_empty() && cs.designated_node_id != 0 {
        let fresh_join_bytes = encode_join_file(&cs)?;
        for joiner_name in &stale_joiners {
            let secret = build_secret(
                namespace,
                &member_join_file_secret_name(joiner_name),
                cluster_labels(cluster_name, "join-file"),
                BTreeMap::from([(KEY_CLUSTER_JOIN_JSON.to_owned(), fresh_join_bytes.clone())]),
            );
            store.upsert_secret(namespace, secret).await?;
            // Restart joiner pod so it reads the refreshed join file (preserving control store & join marker).
            store.delete_pod(namespace, joiner_name).await?;
            if let Some(inst) = status.instances.iter().find(|i| &i.name == joiner_name) {
                ensure_member_resources(
                    store,
                    clock,
                    namespace,
                    cluster_name,
                    &cluster.spec,
                    db,
                    &inst.name,
                    &inst.tls_identity,
                    &extra_sans,
                    true,
                )
                .await?;
            }
        }
        status.phase = ClusterPhase::Bootstrapping;
        status.conditions = vec![make_condition(
            clock,
            "Ready",
            false,
            "JoinFileRefreshed",
            format!("refreshed stale join file for {:?}", stale_joiners),
            observed_gen,
        )];
        store
            .patch_cluster_status(namespace, cluster_name, status.clone())
            .await?;
        return Ok(status);
    }

    // 11. Membership & policy convergence (requires a reachable designated primary).
    let voter_count = cs.members.iter().filter(|m| m.voter).count();
    let target_voters = usize::from(cluster.spec.topology.voters);
    let target_total = target_voters + usize::from(cluster.spec.topology.learners);

    if let Some((_primary_name, primary_dial)) = primary_target
        && !cs.membership_changing
    {
        // 11a. Promote an existing learner if we still need more voters.
        if voter_count < target_voters
            && let Some(learner) = cs.members.iter().find(|m| !m.voter)
        {
            // Ensure the learner's Pod & join-file Secret exist before promoting.
            if let Some(inst) = status
                .instances
                .iter()
                .find(|i| i.tls_identity == learner.tls_identity)
            {
                let join_bytes = encode_join_file(&cs)?;
                upsert_join_file_if_missing(store, namespace, cluster_name, &inst.name, join_bytes)
                    .await?;
                ensure_member_resources(
                    store,
                    clock,
                    namespace,
                    cluster_name,
                    &cluster.spec,
                    db,
                    &inst.name,
                    &inst.tls_identity,
                    &extra_sans,
                    true,
                )
                .await?;
                if inst.ready {
                    let req_id = ensure_in_flight_request_id(&mut status, clock);
                    store
                        .patch_cluster_status(namespace, cluster_name, status.clone())
                        .await?;
                    match admin
                        .cluster_promote_learner(&primary_dial, &req_id, learner.node_id)
                        .await?
                    {
                        ClusterRpcOutcome::Status(updated) => {
                            status.in_flight_cluster_request_id = None;
                            apply_membership_snapshot(&mut status, &updated);
                        }
                        ClusterRpcOutcome::Refused(ClusterRefusalKind::LearnerBehind) => {
                            // Keep waiting for catch-up; do not fail or clear sequence.
                            status.in_flight_cluster_request_id = None;
                            status.phase = ClusterPhase::Bootstrapping;
                            status.conditions = vec![make_condition(
                                clock,
                                "Ready",
                                false,
                                "LearnerCatchingUp",
                                format!(
                                    "learner node {} catching up before promotion",
                                    learner.node_id
                                ),
                                observed_gen,
                            )];
                            store
                                .patch_cluster_status(namespace, cluster_name, status.clone())
                                .await?;
                            return Ok(status);
                        }
                        ClusterRpcOutcome::Refused(other) => {
                            return Err(RaftReconcileError::Port(PortError::Transient(format!(
                                "promote learner refused: {other:?}"
                            ))));
                        }
                    }
                } else {
                    status.phase = ClusterPhase::Bootstrapping;
                    status.conditions = vec![make_condition(
                        clock,
                        "Ready",
                        false,
                        "LearnerStarting",
                        format!("waiting for learner pod '{}' to become ready", inst.name),
                        observed_gen,
                    )];
                    store
                        .patch_cluster_status(namespace, cluster_name, status.clone())
                        .await?;
                    return Ok(status);
                }
            }
        } else if cs.members.len() < target_total {
            // 11b. Add next monotonic learner (`nextInstanceSequence` never reuses removed identities!).
            let (next_name, next_dns) = match status
                .instances
                .iter()
                .find(|i| !cs.members.iter().any(|m| m.tls_identity == i.tls_identity))
            {
                Some(pending) => (pending.name.clone(), pending.tls_identity.clone()),
                None => {
                    let seq = status.next_instance_sequence;
                    let name = instance_name_for_sequence(cluster_name, seq);
                    let dns = member_tls_identity_dns(namespace, cluster_name, &name);
                    status.next_instance_sequence = seq.saturating_add(1);
                    status.instances.push(InstanceStatus {
                        name: name.clone(),
                        sequence: seq,
                        pod_phase: "Pending".to_owned(),
                        ready: false,
                        role: InstanceRole::Learner,
                        node_id: None,
                        tls_identity: dns.clone(),
                        running_image: format_image_ref(&cluster.spec.image),
                    });
                    (name, dns)
                }
            };
            let req_id = ensure_in_flight_request_id(&mut status, clock);
            store
                .patch_cluster_status(namespace, cluster_name, status.clone())
                .await?;

            let endpoint = format!("https://{next_dns}:{}", cluster.spec.listener.cluster_port);
            match admin
                .cluster_add_learner(&primary_dial, &req_id, &endpoint, &next_dns)
                .await?
            {
                ClusterRpcOutcome::Status(updated) => {
                    status.in_flight_cluster_request_id = None;
                    apply_membership_snapshot(&mut status, &updated);
                    let join_bytes = encode_join_file(&updated)?;
                    let join_secret = build_secret(
                        namespace,
                        &member_join_file_secret_name(&next_name),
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
                        &next_name,
                        &next_dns,
                        &extra_sans,
                        true,
                    )
                    .await?;
                    // Update NetworkPolicy immediately to include the new learner pod.
                    let updated_names: Vec<String> =
                        status.instances.iter().map(|i| i.name.clone()).collect();
                    reconcile_raft_network(
                        store,
                        namespace,
                        cluster_name,
                        &cluster.spec,
                        &updated_names,
                    )
                    .await?;
                    status.phase = ClusterPhase::Bootstrapping;
                    status.conditions = vec![make_condition(
                        clock,
                        "Ready",
                        false,
                        "LearnerAdded",
                        format!("added learner '{next_name}' and launched pod"),
                        observed_gen,
                    )];
                    store
                        .patch_cluster_status(namespace, cluster_name, status.clone())
                        .await?;
                    return Ok(status);
                }
                ClusterRpcOutcome::Refused(other) => {
                    return Err(RaftReconcileError::Port(PortError::Transient(format!(
                        "add learner refused: {other:?}"
                    ))));
                }
            }
        } else {
            // 11c. Target voter count reached -> reconcile replicated acknowledgement & auto-failover policy.
            let desired_policy = desired_cluster_policy(&cluster.spec);
            if cs.policy != desired_policy {
                let req_id = ensure_in_flight_request_id(&mut status, clock);
                store
                    .patch_cluster_status(namespace, cluster_name, status.clone())
                    .await?;
                match admin
                    .cluster_set_policy(&primary_dial, &req_id, desired_policy)
                    .await?
                {
                    ClusterRpcOutcome::Status(updated) => {
                        status.in_flight_cluster_request_id = None;
                        apply_membership_snapshot(&mut status, &updated);
                    }
                    ClusterRpcOutcome::Refused(other) => {
                        return Err(RaftReconcileError::Port(PortError::Transient(format!(
                            "set policy refused: {other:?}"
                        ))));
                    }
                }
            }
        }
    }

    // 12. Finalize status & quorum-aware PodDisruptionBudget.
    let current_voters = status
        .instances
        .iter()
        .filter(|i| i.role == InstanceRole::Primary || i.role == InstanceRole::Follower)
        .count();
    let healthy_voters = status
        .instances
        .iter()
        .filter(|i| {
            (i.role == InstanceRole::Primary || i.role == InstanceRole::Follower) && i.ready
        })
        .count();
    let fully_ready = current_voters == target_voters
        && healthy_voters == target_voters
        && status.designated_primary_instance.is_some();

    status.phase = if fully_ready {
        ClusterPhase::Ready
    } else if current_voters == target_voters {
        ClusterPhase::Degraded
    } else {
        ClusterPhase::Bootstrapping
    };
    status.conditions = vec![
        make_condition(
            clock,
            "Ready",
            fully_ready,
            if fully_ready {
                "QuorumReady"
            } else {
                "Converging"
            },
            format!("{healthy_voters}/{target_voters} voters ready"),
            observed_gen,
        ),
        make_condition(
            clock,
            "QuorumHealthy",
            healthy_voters >= target_voters.div_ceil(2),
            if healthy_voters >= target_voters.div_ceil(2) {
                "QuorumAvailable"
            } else {
                "QuorumLost"
            },
            format!(
                "{healthy_voters} healthy voters (quorum needs {})",
                target_voters.div_ceil(2)
            ),
            observed_gen,
        ),
    ];

    reconcile_quorum_pdb(
        store,
        namespace,
        cluster_name,
        cluster.spec.topology.voters,
        healthy_voters,
        fully_ready,
    )
    .await?;

    store
        .patch_cluster_status(namespace, cluster_name, status.clone())
        .await?;
    Ok(status)
}

/// Ensures TLS Secrets, ConfigMap, RWO `data` + `backups` PVCs, and bare Pod exist for one Raft member.
#[allow(clippy::too_many_arguments)]
pub async fn ensure_member_resources(
    store: &dyn KubeStore,
    clock: &dyn Clock,
    namespace: &str,
    cluster_name: &str,
    spec: &RiffDBClusterSpec,
    db: &RiffDBDatabase,
    instance_name: &str,
    member_tls_identity: &str,
    extra_app_dns_sans: &[String],
    is_joiner: bool,
) -> Result<(), RaftReconcileError> {
    let tls = reconcile_instance_tls(
        store,
        clock,
        namespace,
        cluster_name,
        spec,
        instance_name,
        member_tls_identity,
        extra_app_dns_sans,
    )
    .await?;

    let member_tls_secret = tls.member_tls_secret.ok_or_else(|| {
        RaftReconcileError::Tls(TlsReconcileError::X509(
            "raft instance missing member TLS secret".to_owned(),
        ))
    })?;

    let has_crl = spec
        .tls
        .external
        .as_ref()
        .and_then(|e| e.member_crl_secret_ref.as_ref())
        .is_some();

    let rendered = render_raft_member_config(
        namespace,
        cluster_name,
        spec,
        &db.spec,
        instance_name,
        is_joiner,
        has_crl,
    )
    .map_err(|err| RaftReconcileError::Config(err.to_string()))?;

    let cm_name = member_config_map_name(instance_name);
    let cm = ConfigMap {
        metadata: ObjectMeta {
            name: Some(cm_name.clone()),
            namespace: Some(namespace.to_owned()),
            labels: Some(cluster_labels(cluster_name, "config")),
            annotations: Some(BTreeMap::from([(
                ANNOTATION_DB_FINGERPRINTS.to_owned(),
                rendered.database_fingerprints_json,
            )])),
            ..ObjectMeta::default()
        },
        data: Some(BTreeMap::from([
            ("riffdbd.toml".to_owned(), rendered.riffdbd_toml),
            ("liveness.toml".to_owned(), rendered.liveness_toml),
        ])),
        ..ConfigMap::default()
    };
    store.upsert_config_map(namespace, cm).await?;

    let data_pvc = data_pvc_name(instance_name);
    if store.get_pvc(namespace, &data_pvc).await?.is_none() {
        store
            .create_pvc(
                namespace,
                build_member_pvc(
                    namespace,
                    cluster_name,
                    &data_pvc,
                    &spec.storage.data.size,
                    spec.storage.data.storage_class_name.as_deref(),
                ),
            )
            .await?;
    }
    let backups_pvc = backups_pvc_name(instance_name);
    if store.get_pvc(namespace, &backups_pvc).await?.is_none() {
        store
            .create_pvc(
                namespace,
                build_member_pvc(
                    namespace,
                    cluster_name,
                    &backups_pvc,
                    &spec.storage.backups.size,
                    spec.storage.backups.storage_class_name.as_deref(),
                ),
            )
            .await?;
    }

    if store.get_pod(namespace, instance_name).await?.is_none() {
        let join_secret = is_joiner.then(|| member_join_file_secret_name(instance_name));
        let pod = build_raft_member_pod(
            namespace,
            cluster_name,
            spec,
            instance_name,
            &cm_name,
            &tls.app_tls_secret,
            &member_tls_secret,
            join_secret.as_deref(),
            &data_pvc,
            &backups_pvc,
        );
        store.create_pod(namespace, pod).await?;
    }

    Ok(())
}

/// Computes the desired `ClusterPolicyView` from `RiffDBClusterSpec`.
#[must_use]
pub fn desired_cluster_policy(spec: &RiffDBClusterSpec) -> ClusterPolicyView {
    match spec.replication.commit_acknowledgement {
        CommitAcknowledgementMode::Local => ClusterPolicyView {
            mode: CommitAcknowledgementMode::Local,
            acknowledgement_count: 0,
            auto_failover: false,
        },
        CommitAcknowledgementMode::Quorum => ClusterPolicyView {
            mode: CommitAcknowledgementMode::Quorum,
            acknowledgement_count: u32::from(spec.replication.quorum_ack_followers),
            auto_failover: spec.replication.auto_failover,
        },
    }
}

/// Persists or reuses a deterministic UUIDv7 `request_id` in `status.in_flight_cluster_request_id`
/// so retries across controller restarts replay idempotently (`ADR-0387` Amendment 6).
pub fn ensure_in_flight_request_id(
    status: &mut RiffDBClusterStatus,
    clock: &dyn Clock,
) -> [u8; 16] {
    if let Some(existing) = status.in_flight_cluster_request_id.as_deref()
        && let Some(bytes) = decode_hex_16(existing)
    {
        return bytes;
    }
    let now_ms = clock.now_unix_seconds().saturating_mul(1_000).max(1);
    let seq_bytes = status.next_instance_sequence.to_be_bytes();
    let mut rand = [0u8; 10];
    rand[..8].copy_from_slice(&seq_bytes);
    rand[8] = u8::try_from(status.instances.len() & 0xff).unwrap_or(1);
    rand[9] = 0x42;
    let bytes = RequestId::from_unix_milliseconds_and_random(now_ms, rand)
        .map(|id| id.into_bytes())
        .unwrap_or([0x71; 16]);
    status.in_flight_cluster_request_id = Some(hex_bytes(&bytes));
    bytes
}

/// Builds a `RiffDbDialTarget` for one Raft instance using its App TLS trust root and operator token.
pub async fn build_member_dial_target(
    store: &dyn KubeStore,
    namespace: &str,
    spec: &RiffDBClusterSpec,
    db: &RiffDBDatabase,
    instance_name: &str,
    member_dns: &str,
    operator_token: &str,
) -> Result<Option<RiffDbDialTarget>, RaftReconcileError> {
    let app_secret_name = match spec.tls.mode {
        crate::crd::ClusterTlsMode::External => spec
            .tls
            .external
            .as_ref()
            .map(|e| e.application_secret_ref.clone())
            .unwrap_or_else(|| crate::tls::instance_app_tls_secret_name(instance_name)),
        _ => crate::tls::instance_app_tls_secret_name(instance_name),
    };
    let Some(secret) = store.get_secret(namespace, &app_secret_name).await? else {
        return Ok(None);
    };
    let Some(trust_root_pem) =
        read_secret_utf8(&secret, KEY_APP_CA_CERT).or_else(|| read_secret_utf8(&secret, "ca.crt"))
    else {
        return Ok(None);
    };
    Ok(Some(RiffDbDialTarget {
        endpoint: format!("https://{member_dns}:{}", spec.listener.port),
        tls_server_name: member_dns.to_owned(),
        trust_root_pem,
        database_alias: db.spec.alias.clone(),
        bearer_token: Zeroizing::new(operator_token.to_owned()),
    }))
}

fn apply_membership_snapshot(status: &mut RiffDBClusterStatus, cs: &ClusterStatusView) {
    status.cluster_id = Some(hex_bytes(&cs.cluster_id));
    for inst in &mut status.instances {
        if let Some(member) = cs
            .members
            .iter()
            .find(|m| m.tls_identity == inst.tls_identity)
        {
            inst.node_id = Some(member.node_id);
            inst.role = if member.node_id == cs.designated_node_id {
                InstanceRole::Primary
            } else if member.voter {
                InstanceRole::Follower
            } else {
                InstanceRole::Learner
            };
        }
    }
    status.designated_primary_instance = status
        .instances
        .iter()
        .find(|i| i.node_id == Some(cs.designated_node_id))
        .map(|i| i.name.clone());
}

async fn upsert_join_file_if_missing(
    store: &dyn KubeStore,
    namespace: &str,
    cluster_name: &str,
    instance_name: &str,
    join_bytes: Vec<u8>,
) -> Result<(), PortError> {
    let secret_name = member_join_file_secret_name(instance_name);
    if store.get_secret(namespace, &secret_name).await?.is_none() {
        let secret = build_secret(
            namespace,
            &secret_name,
            cluster_labels(cluster_name, "join-file"),
            BTreeMap::from([(KEY_CLUSTER_JOIN_JSON.to_owned(), join_bytes)]),
        );
        store.upsert_secret(namespace, secret).await?;
    }
    Ok(())
}

/// Extracts any termination message from the `riffdbd` container status (current or last).
#[must_use]
pub fn container_termination_message(pod: &Pod) -> Option<String> {
    let statuses = pod.status.as_ref()?.container_statuses.as_ref()?;
    let cs = statuses.iter().find(|c| c.name == CONTAINER_RIFFDBD)?;
    if let Some(term) = cs.state.as_ref().and_then(|s| s.terminated.as_ref()) {
        if let Some(msg) = &term.message {
            return Some(msg.clone());
        }
        if let Some(reason) = &term.reason {
            return Some(reason.clone());
        }
    }
    if let Some(term) = cs.last_state.as_ref().and_then(|s| s.terminated.as_ref()) {
        if let Some(msg) = &term.message {
            return Some(msg.clone());
        }
        if let Some(reason) = &term.reason {
            return Some(reason.clone());
        }
    }
    None
}

fn build_member_pvc(
    namespace: &str,
    cluster_name: &str,
    pvc_name: &str,
    size: &str,
    storage_class_name: Option<&str>,
) -> PersistentVolumeClaim {
    PersistentVolumeClaim {
        metadata: ObjectMeta {
            name: Some(pvc_name.to_owned()),
            namespace: Some(namespace.to_owned()),
            labels: Some(cluster_labels(cluster_name, "storage")),
            ..ObjectMeta::default()
        },
        spec: Some(PersistentVolumeClaimSpec {
            access_modes: Some(vec!["ReadWriteOnce".to_owned()]),
            storage_class_name: storage_class_name.map(ToOwned::to_owned),
            resources: Some(k8s_openapi::api::core::v1::VolumeResourceRequirements {
                requests: Some(BTreeMap::from([(
                    "storage".to_owned(),
                    Quantity(size.to_owned()),
                )])),
                ..Default::default()
            }),
            ..PersistentVolumeClaimSpec::default()
        }),
        ..PersistentVolumeClaim::default()
    }
}

#[allow(clippy::too_many_arguments)]
fn build_raft_member_pod(
    namespace: &str,
    cluster_name: &str,
    spec: &RiffDBClusterSpec,
    instance_name: &str,
    config_map_name: &str,
    app_tls_secret: &str,
    member_tls_secret: &str,
    join_file_secret: Option<&str>,
    data_pvc: &str,
    backups_pvc: &str,
) -> Pod {
    let image_ref = format_image_ref(&spec.image);
    let mut labels = cluster_labels(cluster_name, "server");
    labels.insert("riffdb.dev/instance".to_owned(), instance_name.to_owned());

    let requests = BTreeMap::from([
        (
            "cpu".to_owned(),
            Quantity(spec.resources.cpu_request.clone()),
        ),
        (
            "memory".to_owned(),
            Quantity(spec.resources.memory_request.clone()),
        ),
    ]);
    let mut limits = BTreeMap::from([(
        "memory".to_owned(),
        Quantity(spec.resources.memory_limit.clone()),
    )]);
    if let Some(cpu_limit) = &spec.resources.cpu_limit {
        limits.insert("cpu".to_owned(), Quantity(cpu_limit.clone()));
    }

    let mut secret_projections = vec![
        VolumeProjection {
            secret: Some(SecretProjection {
                name: app_tls_secret.to_owned(),
                items: Some(vec![
                    KeyToPath {
                        key: KEY_SERVER_CHAIN.to_owned(),
                        path: KEY_SERVER_CHAIN.to_owned(),
                        mode: None,
                    },
                    KeyToPath {
                        key: KEY_SERVER_KEY.to_owned(),
                        path: KEY_SERVER_KEY.to_owned(),
                        mode: None,
                    },
                    KeyToPath {
                        key: KEY_APP_CA_CERT.to_owned(),
                        path: KEY_APP_CA_CERT.to_owned(),
                        mode: None,
                    },
                ]),
                optional: Some(false),
            }),
            ..VolumeProjection::default()
        },
        VolumeProjection {
            secret: Some(SecretProjection {
                name: member_tls_secret.to_owned(),
                items: Some(vec![
                    KeyToPath {
                        key: KEY_MEMBER_CA_CERT.to_owned(),
                        path: KEY_MEMBER_CA_CERT.to_owned(),
                        mode: None,
                    },
                    KeyToPath {
                        key: KEY_MEMBER_CHAIN.to_owned(),
                        path: KEY_MEMBER_CHAIN.to_owned(),
                        mode: None,
                    },
                    KeyToPath {
                        key: KEY_MEMBER_KEY.to_owned(),
                        path: KEY_MEMBER_KEY.to_owned(),
                        mode: None,
                    },
                ]),
                optional: Some(false),
            }),
            ..VolumeProjection::default()
        },
        VolumeProjection {
            secret: Some(SecretProjection {
                name: spec.digest_keys.secret_ref.clone(),
                items: Some(vec![
                    KeyToPath {
                        key: KEY_CAPABILITY_KEYS.to_owned(),
                        path: KEY_CAPABILITY_KEYS.to_owned(),
                        mode: None,
                    },
                    KeyToPath {
                        key: KEY_IDEMPOTENCY_KEYS.to_owned(),
                        path: KEY_IDEMPOTENCY_KEYS.to_owned(),
                        mode: None,
                    },
                ]),
                optional: Some(false),
            }),
            ..VolumeProjection::default()
        },
    ];
    if let Some(join_secret) = join_file_secret {
        secret_projections.push(VolumeProjection {
            secret: Some(SecretProjection {
                name: join_secret.to_owned(),
                items: Some(vec![KeyToPath {
                    key: KEY_CLUSTER_JOIN_JSON.to_owned(),
                    path: KEY_CLUSTER_JOIN_JSON.to_owned(),
                    mode: None,
                }]),
                optional: Some(false),
            }),
            ..VolumeProjection::default()
        });
    }

    let init_container = Container {
        name: "protect-server-secrets".to_owned(),
        image: Some(image_ref.clone()),
        image_pull_policy: Some(spec.image.pull_policy.clone()),
        command: Some(vec![
            "copy-protected".to_owned(),
            "/incoming".to_owned(),
            "/protected".to_owned(),
        ]),
        security_context: Some(SecurityContext {
            run_as_user: Some(0),
            run_as_group: Some(0),
            allow_privilege_escalation: Some(false),
            read_only_root_filesystem: Some(true),
            capabilities: Some(Capabilities {
                drop: Some(vec!["ALL".to_owned()]),
                add: Some(vec!["CHOWN".to_owned()]),
            }),
            ..SecurityContext::default()
        }),
        volume_mounts: Some(vec![
            VolumeMount {
                name: "incoming-secrets".to_owned(),
                mount_path: "/incoming".to_owned(),
                read_only: Some(true),
                ..VolumeMount::default()
            },
            VolumeMount {
                name: "protected".to_owned(),
                mount_path: "/protected".to_owned(),
                ..VolumeMount::default()
            },
        ]),
        ..Container::default()
    };

    let main_container = Container {
        name: CONTAINER_RIFFDBD.to_owned(),
        image: Some(image_ref.clone()),
        image_pull_policy: Some(spec.image.pull_policy.clone()),
        command: Some(vec![
            "riffdbd".to_owned(),
            "--config".to_owned(),
            "/etc/riffdb/riffdbd.toml".to_owned(),
        ]),
        ports: Some(vec![
            ContainerPort {
                name: Some("grpc-tls".to_owned()),
                container_port: i32::from(spec.listener.port),
                protocol: Some("TCP".to_owned()),
                ..ContainerPort::default()
            },
            ContainerPort {
                name: Some("cluster-tls".to_owned()),
                container_port: i32::from(spec.listener.cluster_port),
                protocol: Some("TCP".to_owned()),
                ..ContainerPort::default()
            },
        ]),
        security_context: Some(SecurityContext {
            run_as_non_root: Some(true),
            run_as_user: Some(RIFFDB_UID_GID),
            run_as_group: Some(RIFFDB_UID_GID),
            allow_privilege_escalation: Some(false),
            read_only_root_filesystem: Some(true),
            capabilities: Some(Capabilities {
                drop: Some(vec!["ALL".to_owned()]),
                ..Capabilities::default()
            }),
            ..SecurityContext::default()
        }),
        resources: Some(ResourceRequirements {
            requests: Some(requests),
            limits: Some(limits),
            ..ResourceRequirements::default()
        }),
        liveness_probe: Some(Probe {
            exec: Some(ExecAction {
                command: Some(vec![
                    "riffdb".to_owned(),
                    "--config".to_owned(),
                    "/etc/riffdb/liveness.toml".to_owned(),
                    "server".to_owned(),
                    "health".to_owned(),
                ]),
            }),
            period_seconds: Some(10),
            timeout_seconds: Some(3),
            failure_threshold: Some(3),
            ..Probe::default()
        }),
        volume_mounts: Some(vec![
            VolumeMount {
                name: "config".to_owned(),
                mount_path: "/etc/riffdb".to_owned(),
                read_only: Some(true),
                ..VolumeMount::default()
            },
            VolumeMount {
                name: "protected".to_owned(),
                mount_path: "/run/riffdb-protected".to_owned(),
                read_only: Some(true),
                ..VolumeMount::default()
            },
            VolumeMount {
                name: "data".to_owned(),
                mount_path: "/var/lib/riffdb/data".to_owned(),
                ..VolumeMount::default()
            },
            VolumeMount {
                name: "backups".to_owned(),
                mount_path: "/var/lib/riffdb/backups".to_owned(),
                ..VolumeMount::default()
            },
        ]),
        ..Container::default()
    };

    let mut containers = vec![main_container];
    if spec.backup_sync.enabled {
        let sync_image = spec
            .backup_sync
            .image
            .as_ref()
            .map_or_else(|| image_ref, format_image_ref);
        containers.push(Container {
            name: "backup-sync-agent".to_owned(),
            image: Some(sync_image),
            image_pull_policy: Some(spec.image.pull_policy.clone()),
            command: Some(vec![
                "riffdb-operator".to_owned(),
                "backup-sync-agent".to_owned(),
            ]),
            security_context: Some(SecurityContext {
                run_as_non_root: Some(true),
                run_as_user: Some(RIFFDB_UID_GID),
                run_as_group: Some(RIFFDB_UID_GID),
                allow_privilege_escalation: Some(false),
                read_only_root_filesystem: Some(true),
                capabilities: Some(Capabilities {
                    drop: Some(vec!["ALL".to_owned()]),
                    ..Capabilities::default()
                }),
                ..SecurityContext::default()
            }),
            volume_mounts: Some(vec![VolumeMount {
                name: "backups".to_owned(),
                mount_path: "/var/lib/riffdb/backups".to_owned(),
                read_only: Some(true),
                ..VolumeMount::default()
            }]),
            ..Container::default()
        });
    }

    Pod {
        metadata: ObjectMeta {
            name: Some(instance_name.to_owned()),
            namespace: Some(namespace.to_owned()),
            labels: Some(labels),
            ..ObjectMeta::default()
        },
        spec: Some(PodSpec {
            hostname: Some(instance_name.to_owned()),
            subdomain: Some(members_headless_service_name(cluster_name)),
            automount_service_account_token: Some(false),
            termination_grace_period_seconds: Some(i64::from(
                spec.listener.termination_grace_period_seconds,
            )),
            init_containers: Some(vec![init_container]),
            containers,
            volumes: Some(vec![
                Volume {
                    name: "config".to_owned(),
                    config_map: Some(ConfigMapVolumeSource {
                        name: config_map_name.to_owned(),
                        ..ConfigMapVolumeSource::default()
                    }),
                    ..Volume::default()
                },
                Volume {
                    name: "incoming-secrets".to_owned(),
                    projected: Some(ProjectedVolumeSource {
                        default_mode: Some(0o400),
                        sources: Some(secret_projections),
                    }),
                    ..Volume::default()
                },
                Volume {
                    name: "protected".to_owned(),
                    empty_dir: Some(EmptyDirVolumeSource {
                        medium: Some("Memory".to_owned()),
                        size_limit: Some(Quantity("2Mi".to_owned())),
                    }),
                    ..Volume::default()
                },
                Volume {
                    name: "data".to_owned(),
                    persistent_volume_claim: Some(PersistentVolumeClaimVolumeSource {
                        claim_name: data_pvc.to_owned(),
                        read_only: Some(false),
                    }),
                    ..Volume::default()
                },
                Volume {
                    name: "backups".to_owned(),
                    persistent_volume_claim: Some(PersistentVolumeClaimVolumeSource {
                        claim_name: backups_pvc.to_owned(),
                        read_only: Some(false),
                    }),
                    ..Volume::default()
                },
            ]),
            ..PodSpec::default()
        }),
        ..Pod::default()
    }
}

/// Encodes a 16-byte identifier as 32 lowercase hex characters.
#[must_use]
pub fn hex_bytes(bytes: &[u8; 16]) -> String {
    let mut out = String::with_capacity(32);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// Decodes a 32-character hex string into 16 bytes.
#[must_use]
pub fn decode_hex_16(raw: &str) -> Option<[u8; 16]> {
    if raw.len() != 32 {
        return None;
    }
    let mut out = [0u8; 16];
    for (idx, chunk) in raw.as_bytes().chunks_exact(2).enumerate() {
        let pair = std::str::from_utf8(chunk).ok()?;
        out[idx] = u8::from_str_radix(pair, 16).ok()?;
    }
    Some(out)
}
