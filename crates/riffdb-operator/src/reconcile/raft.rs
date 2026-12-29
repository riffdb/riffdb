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
    ExecAction, KeyToPath, PersistentVolumeClaimVolumeSource, Pod, PodSecurityContext, PodSpec,
    Probe, ProjectedVolumeSource, ResourceRequirements, SecretProjection, SecurityContext, Volume,
    VolumeMount, VolumeProjection,
};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use riffdb_types::{ClusterJoinFileV1, ClusterJoinMemberV1, RequestId};
use ring::rand::{SecureRandom as _, SystemRandom};
use zeroize::Zeroizing;

use crate::config_render::{ANNOTATION_DB_FINGERPRINTS, render_raft_member_configs};
use crate::crd::{
    ClusterMode, ClusterPhase, ClusterReplicationPolicySpec, CommitAcknowledgementMode,
    InstanceRole, InstanceStatus, RiffDBCluster, RiffDBClusterSpec, RiffDBClusterStatus,
    RiffDBDatabase,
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
    CONTAINER_RIFFDBD, KEY_CLIENT_CA_CERT, RIFFDB_UID_GID, backups_pvc_name,
    build_bootstrap_agent_container, data_pvc_name, format_image_ref, instance_name_for_sequence,
    pod_is_ready, reconcile_rwo_pvc,
};
use crate::tls::{
    KEY_APP_CA_CERT, KEY_CAPABILITY_KEYS, KEY_IDEMPOTENCY_KEYS, KEY_MEMBER_CA_CERT,
    KEY_MEMBER_CHAIN, KEY_MEMBER_KEY, KEY_SERVER_CHAIN, KEY_SERVER_KEY, TlsReconcileError,
    cluster_labels, reconcile_digest_keys, reconcile_instance_tls,
};
use crate::validation::MAX_RAFT_DATABASES;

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

/// Canonical join-file Secret name for a single-database joining Raft instance.
#[must_use]
pub fn member_join_file_secret_name(instance_name: &str) -> String {
    format!("{instance_name}-join-file")
}

/// Canonical per-database join-file Secret name for a multi-database joining Raft instance (`ADR-0444`).
#[must_use]
pub fn member_database_join_file_secret_name(instance_name: &str, database_alias: &str) -> String {
    format!("{instance_name}-join-{database_alias}")
}

/// Secret key inside `<cluster>-<alias>-replication-cred` storing the `ReplicateChangelog` bearer.
pub const KEY_REPLICATION_CREDENTIAL: &str = "credential";

/// Canonical replication credential Secret name for one Raft database.
#[must_use]
pub fn member_replication_credential_secret_name(
    cluster_name: &str,
    database_alias: &str,
    multi_db: bool,
) -> String {
    if multi_db {
        format!("{cluster_name}-{database_alias}-replication-cred")
    } else {
        format!("{cluster_name}-replication-cred")
    }
}

fn replication_credential_mount_filename(database_alias: &str, multi_db: bool) -> String {
    if multi_db {
        format!("member-replication-{database_alias}.credential")
    } else {
        "member-replication.credential".to_owned()
    }
}

fn join_file_secret_for(instance_name: &str, database_alias: &str, multi_db: bool) -> String {
    if multi_db {
        member_database_join_file_secret_name(instance_name, database_alias)
    } else {
        member_join_file_secret_name(instance_name)
    }
}

fn join_file_mount_filename(database_alias: &str, multi_db: bool) -> String {
    if multi_db {
        format!("cluster-join-{database_alias}.json")
    } else {
        KEY_CLUSTER_JOIN_JSON.to_owned()
    }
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

    // Validate database cardinality (`1..=MAX_RAFT_DATABASES`, ADR-0444).
    if databases.is_empty() {
        let mut status = cluster.status.clone().unwrap_or_default();
        status.phase = ClusterPhase::Pending;
        status.observed_generation = observed_gen;
        status.conditions = vec![make_condition(
            clock,
            "Ready",
            false,
            "AwaitingDatabase",
            "raft cluster requires at least one bound RiffDBDatabase CR before starting",
            observed_gen,
        )];
        store
            .patch_cluster_status(namespace, cluster_name, status.clone())
            .await?;
        return Ok(status);
    }
    if databases.len() > MAX_RAFT_DATABASES {
        let mut status = cluster.status.clone().unwrap_or_default();
        status.phase = ClusterPhase::Degraded;
        status.observed_generation = observed_gen;
        status.conditions = vec![make_condition(
            clock,
            "ConfigurationAccepted",
            false,
            "DatabaseLimitExceeded",
            format!(
                "raft cluster database count {} exceeds maximum {MAX_RAFT_DATABASES} (ADR-0444)",
                databases.len()
            ),
            observed_gen,
        )];
        store
            .patch_cluster_status(namespace, cluster_name, status)
            .await?;
        return Err(RaftReconcileError::Validation(format!(
            "raft cluster supports at most {MAX_RAFT_DATABASES} databases"
        )));
    }

    let mut ordered_dbs: BTreeMap<&str, &RiffDBDatabase> = BTreeMap::new();
    for db in databases {
        db.spec
            .validate()
            .map_err(|err| RaftReconcileError::Validation(err.to_string()))?;
        db.spec
            .validate_for_cluster_mode(ClusterMode::Raft)
            .map_err(|err| RaftReconcileError::Validation(err.to_string()))?;
        if ordered_dbs.insert(db.spec.alias.as_str(), db).is_some() {
            return Err(RaftReconcileError::Validation(format!(
                "duplicate database alias '{}' in raft cluster",
                db.spec.alias
            )));
        }
    }
    let dbs: Vec<&RiffDBDatabase> = ordered_dbs.values().copied().collect();
    let multi_db = dbs.len() > 1;
    let first_alias = dbs[0].spec.alias.as_str();

    let mut extra_sans = Vec::with_capacity(dbs.len().saturating_mul(2));
    for db in &dbs {
        let db_cr_name = db.metadata.name.as_deref().unwrap_or(&db.spec.alias);
        extra_sans.push(format!(
            "{}.{namespace}.svc",
            primary_service_name(db_cr_name)
        ));
        extra_sans.push(format!(
            "{}.{namespace}.svc",
            followers_service_name(db_cr_name)
        ));
    }

    // 1. Reconcile cluster-wide digest keys Secret (auto-rotates when spec.security.keyRotation.enabled).
    let _ = reconcile_digest_keys(store, clock, namespace, cluster_name, &cluster.spec).await?;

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
            node_ids_by_database: BTreeMap::new(),
            roles_by_database: BTreeMap::new(),
            tls_identity: seed_dns.clone(),
            running_image: format_image_ref(&cluster.spec.image),
        });
        status.phase = ClusterPhase::Bootstrapping;

        // Persist monotonic sequence allocation before creating Pod/PVC.
        store
            .patch_cluster_status(namespace, cluster_name, status.clone())
            .await?;

        ensure_member_resources_multi(
            store,
            clock,
            namespace,
            cluster_name,
            &cluster.spec,
            &dbs,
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

    // 5. Read per-database operator bearer credentials (must exist before admin RPCs can run).
    let mut operator_tokens: BTreeMap<String, String> = BTreeMap::new();
    let mut missing_bootstrap_secrets: Vec<String> = Vec::new();
    for db in &dbs {
        if let Some(tok) = store
            .get_secret(namespace, &db.spec.bootstrap.operator_secret_name)
            .await?
            .and_then(|s| read_secret_utf8(&s, KEY_OPERATOR_CREDENTIAL))
            .filter(|tok| !tok.trim().is_empty())
        {
            operator_tokens.insert(db.spec.alias.clone(), tok);
        } else {
            missing_bootstrap_secrets.push(db.spec.bootstrap.operator_secret_name.clone());
        }
    }

    if operator_tokens.is_empty()
        || (status.cluster_ids_by_database.is_empty()
            && status.cluster_id.is_none()
            && !missing_bootstrap_secrets.is_empty())
    {
        let seed_inst = status.instances[0].clone();
        ensure_member_resources_multi(
            store,
            clock,
            namespace,
            cluster_name,
            &cluster.spec,
            &dbs,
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
                "waiting for operator credential Secret(s) {:?}",
                missing_bootstrap_secrets
            ),
            observed_gen,
        )];
        store
            .patch_cluster_status(namespace, cluster_name, status.clone())
            .await?;
        return Ok(status);
    }

    // Track whether the cluster already has live initialized Raft groups so online
    // database additions never restart running pods (`ADR-0445` Decision 5).
    let cluster_already_running =
        status.instances.len() > 1 || !status.cluster_ids_by_database.is_empty();

    // 6. Probe cluster status per database across running pods to locate each DB's primary (or uninitialized seed).
    struct DbProbe {
        primary_target: Option<(String, RiffDbDialTarget)>,
        latest_status: Option<ClusterStatusView>,
        seed_needs_init: Option<(String, RiffDbDialTarget)>,
    }
    let mut probes: BTreeMap<String, DbProbe> = BTreeMap::new();
    for db in &dbs {
        let Some(operator_token) = operator_tokens.get(&db.spec.alias) else {
            continue;
        };
        let mut primary_target: Option<(String, RiffDbDialTarget)> = None;
        let mut latest_status: Option<ClusterStatusView> = None;
        let mut seed_needs_init: Option<(String, RiffDbDialTarget)> = None;
        let mut seed_primary_load: usize = usize::MAX;
        let db_already_initialized = status.cluster_ids_by_database.contains_key(&db.spec.alias)
            || (!multi_db && status.cluster_id.is_some());

        for inst in &status.instances {
            let Some(target) = build_member_dial_target(
                store,
                namespace,
                &cluster.spec,
                db,
                &inst.name,
                &inst.tls_identity,
                operator_token,
            )
            .await?
            else {
                continue;
            };

            match admin.get_cluster_status(&target).await {
                Ok(ClusterRpcOutcome::Status(cs)) => {
                    if cs.designated_node_id != 0 && cs.answering_node_id == cs.designated_node_id {
                        primary_target = Some((inst.name.clone(), target));
                        latest_status = Some(cs);
                        break;
                    }
                    if latest_status.is_none() {
                        latest_status = Some(cs);
                    }
                }
                Ok(ClusterRpcOutcome::Refused(ClusterRefusalKind::NotConfigured)) => {
                    if !db_already_initialized {
                        if cluster_already_running && inst.ready {
                            let load = status
                                .designated_primary_by_database
                                .values()
                                .filter(|owner| owner.as_str() == inst.name.as_str())
                                .count();
                            if load < seed_primary_load {
                                seed_primary_load = load;
                                seed_needs_init = Some((inst.name.clone(), target));
                            }
                        } else if inst.sequence == 1 {
                            seed_needs_init = Some((inst.name.clone(), target));
                        }
                    }
                }
                Ok(ClusterRpcOutcome::Refused(_)) | Err(_) => {}
            }
        }
        probes.insert(
            db.spec.alias.clone(),
            DbProbe {
                primary_target,
                latest_status,
                seed_needs_init,
            },
        );
    }

    // 7. Handle one-time `cluster init` across uninitialized databases + mandatory seed Pod restart (`CLUSTER-ADMINISTRATION.md`).
    let mut initialized_seed_name: Option<String> = None;
    for db in &dbs {
        let alias = &db.spec.alias;
        let Some(probe) = probes.get(alias) else {
            continue;
        };
        if probe.latest_status.is_none()
            && let Some((seed_name, seed_target)) = &probe.seed_needs_init
        {
            // Mint and persist a real `ReplicateChangelog` bearer credential before initializing
            // the control plane so the mandatory post-init seed restart and all joiners mount it.
            let repl_secret_name =
                member_replication_credential_secret_name(cluster_name, alias, multi_db);
            let needs_mint = store
                .get_secret(namespace, &repl_secret_name)
                .await?
                .and_then(|s| read_secret_utf8(&s, KEY_REPLICATION_CREDENTIAL))
                .is_none_or(|val| val.trim().is_empty() || val.trim() == "pending-bootstrap");
            if needs_mint {
                let repl_lifetime = db.spec.bootstrap.credential_rotation.lifetime_seconds;
                let repl_token = admin
                    .mint_replication_capability(
                        seed_target,
                        &cluster.spec.listener.audience,
                        repl_lifetime,
                    )
                    .await?;
                let repl_secret = build_secret(
                    namespace,
                    &repl_secret_name,
                    cluster_labels(cluster_name, "replication-credential"),
                    BTreeMap::from([(
                        KEY_REPLICATION_CREDENTIAL.to_owned(),
                        repl_token.as_bytes().to_vec(),
                    )]),
                );
                store.upsert_secret(namespace, repl_secret).await?;
            }

            let req_id = ensure_in_flight_request_id_for_db(&mut status, alias, multi_db, clock);
            store
                .patch_cluster_status(namespace, cluster_name, status.clone())
                .await?;

            match admin.cluster_initialize(seed_target, &req_id).await {
                Ok(ClusterRpcOutcome::Status(initialized)) => {
                    let cid = hex_bytes(&initialized.cluster_id);
                    status
                        .cluster_ids_by_database
                        .insert(alias.clone(), cid.clone());
                    if alias == first_alias {
                        status.cluster_id = Some(cid);
                    }
                    clear_in_flight_request_id_for_db(&mut status, alias, multi_db);
                    if let Some(seed_inst) =
                        status.instances.iter_mut().find(|i| i.name == *seed_name)
                    {
                        let node_str = initialized.answering_node_id.to_string();
                        seed_inst
                            .node_ids_by_database
                            .insert(alias.clone(), node_str.clone());
                        if alias == first_alias {
                            seed_inst.node_id = Some(node_str);
                        }
                    }
                    initialized_seed_name = Some(seed_name.clone());
                }
                Ok(ClusterRpcOutcome::Refused(ClusterRefusalKind::AlreadyInitialised)) => {
                    clear_in_flight_request_id_for_db(&mut status, alias, multi_db);
                    initialized_seed_name = Some(seed_name.clone());
                }
                Ok(ClusterRpcOutcome::Refused(other)) => {
                    return clear_consumed_request_id_and_retry(
                        store,
                        namespace,
                        cluster_name,
                        &mut status,
                        alias,
                        multi_db,
                        format!("cluster init refused for database '{alias}': {other:?}"),
                    )
                    .await;
                }
                Err(err) if is_consumed_request_id_error(&err) => {
                    return clear_consumed_request_id_and_retry(
                        store,
                        namespace,
                        cluster_name,
                        &mut status,
                        alias,
                        multi_db,
                        format!("cluster init request_id already consumed for '{alias}': {err}"),
                    )
                    .await;
                }
                Err(err) => return Err(err.into()),
            }
        }
    }
    if let Some(seed_name) = initialized_seed_name {
        if cluster_already_running {
            // Zero-restart online add (`ADR-0445` Decision 5): sibling Raft groups
            // already own the shared cluster listener, so never restart running Pods!
            status.phase = ClusterPhase::Bootstrapping;
            status.conditions = vec![make_condition(
                clock,
                "Ready",
                false,
                "OnlineDatabaseInitialized",
                format!(
                    "initialized new Raft database online on '{seed_name}' without Pod restart"
                ),
                observed_gen,
            )];
            store
                .patch_cluster_status(namespace, cluster_name, status.clone())
                .await?;
            return Ok(status);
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
        // Restart seed pod cleanly (PVC retained!) so control store(s) open on next start.
        store.delete_pod(namespace, &seed_name).await?;
        return Ok(status);
    }

    // Continuously reconcile member TLS certificates, ConfigMaps (picking up online soft-limit
    // changes), and monotonic RWO PVC expansions for all active instances, and recreate any missing
    // member Pod cleanly. Never launch a missing joiner Pod (`sequence > 1`) until every database
    // has written its join-file Secret, otherwise `riffdbd` started with `mode = "follower"`
    // refuses databases lacking a `join_file`.
    for inst in &status.instances {
        let pod_missing = store.get_pod(namespace, &inst.name).await?.is_none();
        let is_joiner = inst.sequence > 1;
        if pod_missing && is_joiner {
            let mut all_joins_ready = true;
            for db in &dbs {
                let secret_name = join_file_secret_for(&inst.name, &db.spec.alias, multi_db);
                if store.get_secret(namespace, &secret_name).await?.is_none() {
                    all_joins_ready = false;
                    break;
                }
            }
            if !all_joins_ready {
                continue;
            }
        }
        ensure_member_resources_multi(
            store,
            clock,
            namespace,
            cluster_name,
            &cluster.spec,
            &dbs,
            &inst.name,
            &inst.tls_identity,
            &extra_sans,
            is_joiner,
        )
        .await?;
    }

    let any_live_status = probes.values().any(|p| p.latest_status.is_some());
    if !any_live_status {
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
    }

    // 8 & 9. Reconcile observed per-database Raft roles, node IDs, and independent `<db>-primary` / `<db>-followers` EndpointSlices!
    for db in &dbs {
        let alias = &db.spec.alias;
        let Some(cs) = probes.get(alias).and_then(|p| p.latest_status.as_ref()) else {
            continue;
        };
        apply_database_membership_snapshot(&mut status, alias, first_alias, cs);

        let db_cr_name = db.metadata.name.as_deref().unwrap_or(alias);
        reconcile_endpoints_for_database(
            store,
            namespace,
            cluster_name,
            db_cr_name,
            alias,
            cluster.spec.listener.port,
            db.spec.suspended,
            &status,
            &pod_ips,
        )
        .await?;
    }
    refresh_aggregate_instance_roles(&mut status);

    // 10. Refresh stale join files if any joiner failed with `control_plane_join_file_stale`.
    if !stale_joiners.is_empty() {
        let mut refreshed_any = false;
        for db in &dbs {
            let alias = &db.spec.alias;
            let Some(cs) = probes.get(alias).and_then(|p| p.latest_status.as_ref()) else {
                continue;
            };
            if cs.designated_node_id == 0 {
                continue;
            }
            let fresh_join_bytes = encode_join_file(cs)?;
            for joiner_name in &stale_joiners {
                let secret = build_secret(
                    namespace,
                    &join_file_secret_for(joiner_name, alias, multi_db),
                    cluster_labels(cluster_name, "join-file"),
                    BTreeMap::from([(KEY_CLUSTER_JOIN_JSON.to_owned(), fresh_join_bytes.clone())]),
                );
                store.upsert_secret(namespace, secret).await?;
                refreshed_any = true;
            }
        }
        if refreshed_any {
            for joiner_name in &stale_joiners {
                store.delete_pod(namespace, joiner_name).await?;
                if let Some(inst) = status.instances.iter().find(|i| &i.name == joiner_name) {
                    ensure_member_resources_multi(
                        store,
                        clock,
                        namespace,
                        cluster_name,
                        &cluster.spec,
                        &dbs,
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
    }

    // 11. Per-database membership, policy, and preferred-primary convergence (at most one mutation per pass).
    let target_voters = usize::from(cluster.spec.topology.voters);
    let target_total = target_voters + usize::from(cluster.spec.topology.learners);
    let mut performed_cluster_mutation = false;

    for db in &dbs {
        let alias = &db.spec.alias;
        let Some(probe) = probes.get(alias) else {
            continue;
        };
        let Some(cs) = probe.latest_status.as_ref() else {
            continue;
        };
        let Some((_primary_name, primary_dial)) = probe.primary_target.as_ref() else {
            continue;
        };
        if cs.membership_changing {
            continue;
        }

        let voter_count = cs.members.iter().filter(|m| m.voter).count();

        // 11a. Promote an existing learner if this database still needs more voters.
        if voter_count < target_voters
            && let Some(learner) = cs.members.iter().find(|m| !m.voter)
        {
            if let Some(inst) = status
                .instances
                .iter()
                .find(|i| i.tls_identity == learner.tls_identity)
                .cloned()
            {
                let join_bytes = encode_join_file(cs)?;
                let join_secret_name = join_file_secret_for(&inst.name, alias, multi_db);
                upsert_join_file_if_missing(
                    store,
                    namespace,
                    cluster_name,
                    &join_secret_name,
                    join_bytes,
                )
                .await?;
                let pod_already_exists = store.get_pod(namespace, &inst.name).await?.is_some();
                if !pod_already_exists {
                    let mut all_joins_ready = true;
                    for other_db in &dbs {
                        let sname =
                            join_file_secret_for(&inst.name, &other_db.spec.alias, multi_db);
                        if store.get_secret(namespace, &sname).await?.is_none() {
                            all_joins_ready = false;
                            break;
                        }
                    }
                    if !all_joins_ready {
                        // Sibling database(s) still need `AddLearner` + join-file Secret for this Pod
                        // before launching it; advance to the next database in this loop.
                        continue;
                    }
                    ensure_member_resources_multi(
                        store,
                        clock,
                        namespace,
                        cluster_name,
                        &cluster.spec,
                        &dbs,
                        &inst.name,
                        &inst.tls_identity,
                        &extra_sans,
                        true,
                    )
                    .await?;
                }
                if inst.ready {
                    let req_id =
                        ensure_in_flight_request_id_for_db(&mut status, alias, multi_db, clock);
                    store
                        .patch_cluster_status(namespace, cluster_name, status.clone())
                        .await?;
                    match admin
                        .cluster_promote_learner(primary_dial, &req_id, learner.node_id)
                        .await
                    {
                        Ok(ClusterRpcOutcome::Status(updated)) => {
                            clear_in_flight_request_id_for_db(&mut status, alias, multi_db);
                            apply_database_membership_snapshot(
                                &mut status,
                                alias,
                                first_alias,
                                &updated,
                            );
                            refresh_aggregate_instance_roles(&mut status);
                            let db_cr_name = db.metadata.name.as_deref().unwrap_or(alias);
                            reconcile_endpoints_for_database(
                                store,
                                namespace,
                                cluster_name,
                                db_cr_name,
                                alias,
                                cluster.spec.listener.port,
                                db.spec.suspended,
                                &status,
                                &pod_ips,
                            )
                            .await?;
                            performed_cluster_mutation = true;
                            break;
                        }
                        Ok(ClusterRpcOutcome::Refused(ClusterRefusalKind::LearnerBehind)) => {
                            clear_in_flight_request_id_for_db(&mut status, alias, multi_db);
                            status.phase = ClusterPhase::Bootstrapping;
                            status.conditions = vec![make_condition(
                                clock,
                                "Ready",
                                false,
                                "LearnerCatchingUp",
                                format!(
                                    "database '{alias}' learner node {} catching up before promotion",
                                    learner.node_id
                                ),
                                observed_gen,
                            )];
                            store
                                .patch_cluster_status(namespace, cluster_name, status.clone())
                                .await?;
                            return Ok(status);
                        }
                        Ok(ClusterRpcOutcome::Refused(other)) => {
                            return clear_consumed_request_id_and_retry(
                                store,
                                namespace,
                                cluster_name,
                                &mut status,
                                alias,
                                multi_db,
                                format!(
                                    "promote learner refused for database '{alias}': {other:?}"
                                ),
                            )
                            .await;
                        }
                        Err(err) if is_consumed_request_id_error(&err) => {
                            return clear_consumed_request_id_and_retry(
                                store,
                                namespace,
                                cluster_name,
                                &mut status,
                                alias,
                                multi_db,
                                format!(
                                    "promote learner request_id already consumed for '{alias}': {err}"
                                ),
                            )
                            .await;
                        }
                        Err(err) => return Err(err.into()),
                    }
                } else {
                    status.phase = ClusterPhase::Bootstrapping;
                    status.conditions = vec![make_condition(
                        clock,
                        "Ready",
                        false,
                        "LearnerStarting",
                        format!(
                            "waiting for learner pod '{}' to become ready for database '{alias}'",
                            inst.name
                        ),
                        observed_gen,
                    )];
                    store
                        .patch_cluster_status(namespace, cluster_name, status.clone())
                        .await?;
                    return Ok(status);
                }
            }
        } else if cs.members.len() < target_total {
            // 11b. Add next learner for this database, reusing an existing cluster Pod when available
            // (`ADR-0444`: all databases share the same 3 or 5 voter Pods!).
            let (next_name, next_dns) = match status
                .instances
                .iter()
                .find(|i| !cs.members.iter().any(|m| m.tls_identity == i.tls_identity))
            {
                Some(existing) => (existing.name.clone(), existing.tls_identity.clone()),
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
                        node_ids_by_database: BTreeMap::new(),
                        roles_by_database: BTreeMap::new(),
                        tls_identity: dns.clone(),
                        running_image: format_image_ref(&cluster.spec.image),
                    });
                    (name, dns)
                }
            };
            let req_id = ensure_in_flight_request_id_for_db(&mut status, alias, multi_db, clock);
            store
                .patch_cluster_status(namespace, cluster_name, status.clone())
                .await?;

            let endpoint = format!("https://{next_dns}:{}", cluster.spec.listener.cluster_port);
            match admin
                .cluster_add_learner(primary_dial, &req_id, &endpoint, &next_dns)
                .await
            {
                Ok(ClusterRpcOutcome::Status(updated)) => {
                    clear_in_flight_request_id_for_db(&mut status, alias, multi_db);
                    apply_database_membership_snapshot(&mut status, alias, first_alias, &updated);
                    refresh_aggregate_instance_roles(&mut status);
                    let join_bytes = encode_join_file(&updated)?;
                    let join_secret_name = join_file_secret_for(&next_name, alias, multi_db);
                    let join_secret = build_secret(
                        namespace,
                        &join_secret_name,
                        cluster_labels(cluster_name, "join-file"),
                        BTreeMap::from([(KEY_CLUSTER_JOIN_JSON.to_owned(), join_bytes)]),
                    );
                    store.upsert_secret(namespace, join_secret).await?;
                    // Only gate launching a brand-new joiner Pod on having every bound database's
                    // join-file Secret (`mode = "follower"` requires a `join_file` on first start).
                    // Already-running member Pods pick up the new DB's join file online without
                    // waiting on sibling Secrets (which original seed Pods never had).
                    let pod_already_exists = store.get_pod(namespace, &next_name).await?.is_some();
                    let next_is_joiner = status
                        .instances
                        .iter()
                        .find(|i| i.name == next_name)
                        .map(|i| i.sequence != 1)
                        .unwrap_or(true);
                    let mut all_joins_ready = true;
                    if !pod_already_exists {
                        for other_db in &dbs {
                            let sname =
                                join_file_secret_for(&next_name, &other_db.spec.alias, multi_db);
                            if store.get_secret(namespace, &sname).await?.is_none() {
                                all_joins_ready = false;
                                break;
                            }
                        }
                    }
                    if pod_already_exists || all_joins_ready {
                        ensure_member_resources_multi(
                            store,
                            clock,
                            namespace,
                            cluster_name,
                            &cluster.spec,
                            &dbs,
                            &next_name,
                            &next_dns,
                            &extra_sans,
                            next_is_joiner,
                        )
                        .await?;
                    }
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
                        format!("added learner '{next_name}' for database '{alias}'"),
                        observed_gen,
                    )];
                    store
                        .patch_cluster_status(namespace, cluster_name, status.clone())
                        .await?;
                    return Ok(status);
                }
                Ok(ClusterRpcOutcome::Refused(other)) => {
                    return clear_consumed_request_id_and_retry(
                        store,
                        namespace,
                        cluster_name,
                        &mut status,
                        alias,
                        multi_db,
                        format!("add learner refused for database '{alias}': {other:?}"),
                    )
                    .await;
                }
                Err(err) if is_consumed_request_id_error(&err) => {
                    return clear_consumed_request_id_and_retry(
                        store,
                        namespace,
                        cluster_name,
                        &mut status,
                        alias,
                        multi_db,
                        format!("add learner request_id already consumed for '{alias}': {err}"),
                    )
                    .await;
                }
                Err(err) => return Err(err.into()),
            }
        } else {
            // 11c. Target voter count reached -> reconcile replicated acknowledgement & auto-failover policy.
            let desired_policy = desired_cluster_policy_from_spec(
                db.spec
                    .replication
                    .as_ref()
                    .unwrap_or(&cluster.spec.replication),
            );
            if cs.policy != desired_policy {
                let req_id =
                    ensure_in_flight_request_id_for_db(&mut status, alias, multi_db, clock);
                store
                    .patch_cluster_status(namespace, cluster_name, status.clone())
                    .await?;
                match admin
                    .cluster_set_policy(primary_dial, &req_id, desired_policy)
                    .await
                {
                    Ok(ClusterRpcOutcome::Status(updated)) => {
                        clear_in_flight_request_id_for_db(&mut status, alias, multi_db);
                        apply_database_membership_snapshot(
                            &mut status,
                            alias,
                            first_alias,
                            &updated,
                        );
                        refresh_aggregate_instance_roles(&mut status);
                        performed_cluster_mutation = true;
                        break;
                    }
                    Ok(ClusterRpcOutcome::Refused(other)) => {
                        return clear_consumed_request_id_and_retry(
                            store,
                            namespace,
                            cluster_name,
                            &mut status,
                            alias,
                            multi_db,
                            format!("set policy refused for database '{alias}': {other:?}"),
                        )
                        .await;
                    }
                    Err(err) if is_consumed_request_id_error(&err) => {
                        return clear_consumed_request_id_and_retry(
                            store,
                            namespace,
                            cluster_name,
                            &mut status,
                            alias,
                            multi_db,
                            format!("set policy request_id already consumed for '{alias}': {err}"),
                        )
                        .await;
                    }
                    Err(err) => return Err(err.into()),
                }
            }

            // 11d. Reconcile declarative `preferredPrimaryByDatabase` balancing for this database.
            if let Some(preferred_instance) = cluster
                .spec
                .maintenance
                .preferred_primary_by_database
                .get(alias)
                && status
                    .designated_primary_by_database
                    .get(alias)
                    .map(String::as_str)
                    != Some(preferred_instance.as_str())
                && let Some(target_node_id) = status
                    .instances
                    .iter()
                    .find(|i| {
                        i.name == *preferred_instance
                            && i.ready
                            && i.roles_by_database.get(alias).copied()
                                == Some(InstanceRole::Follower)
                    })
                    .and_then(|i| {
                        i.node_ids_by_database
                            .get(alias)
                            .and_then(|raw| raw.parse::<u64>().ok())
                    })
            {
                let req_id =
                    ensure_in_flight_request_id_for_db(&mut status, alias, multi_db, clock);
                store
                    .patch_cluster_status(namespace, cluster_name, status.clone())
                    .await?;
                match admin
                    .cluster_switchover(primary_dial, &req_id, target_node_id)
                    .await
                {
                    Ok(ClusterRpcOutcome::Status(updated)) => {
                        clear_in_flight_request_id_for_db(&mut status, alias, multi_db);
                        apply_database_membership_snapshot(
                            &mut status,
                            alias,
                            first_alias,
                            &updated,
                        );
                        refresh_aggregate_instance_roles(&mut status);
                        let db_cr_name = db.metadata.name.as_deref().unwrap_or(alias);
                        reconcile_endpoints_for_database(
                            store,
                            namespace,
                            cluster_name,
                            db_cr_name,
                            alias,
                            cluster.spec.listener.port,
                            db.spec.suspended,
                            &status,
                            &pod_ips,
                        )
                        .await?;
                        performed_cluster_mutation = true;
                        break;
                    }
                    Ok(ClusterRpcOutcome::Refused(ClusterRefusalKind::TargetBehind)) => {
                        clear_in_flight_request_id_for_db(&mut status, alias, multi_db);
                        performed_cluster_mutation = true;
                        break;
                    }
                    Ok(ClusterRpcOutcome::Refused(other)) => {
                        return clear_consumed_request_id_and_retry(
                            store,
                            namespace,
                            cluster_name,
                            &mut status,
                            alias,
                            multi_db,
                            format!(
                                "preferred primary switchover refused for database '{alias}': {other:?}"
                            ),
                        )
                        .await;
                    }
                    Err(err) if is_consumed_request_id_error(&err) => {
                        return clear_consumed_request_id_and_retry(
                            store,
                            namespace,
                            cluster_name,
                            &mut status,
                            alias,
                            multi_db,
                            format!(
                                "preferred primary switchover request_id already consumed for '{alias}': {err}"
                            ),
                        )
                        .await;
                    }
                    Err(err) => return Err(err.into()),
                }
            }
        }
    }

    // 11e. Automatic primary balancing (`ADR-0445` Decision 5): when `primaryBalancing == Auto`
    //      and no other membership/switchover mutation ran in this pass, shift at most ONE
    //      unpinned database from the heaviest voter to the lightest ready voter whenever skew >= 2.
    if !performed_cluster_mutation
        && cluster.spec.maintenance.primary_balancing
            == crate::crd::cluster::PrimaryBalancingMode::Auto
        && dbs.len() > 1
        && status.in_flight_cluster_request_id.is_none()
        && status.in_flight_cluster_request_ids_by_database.is_empty()
    {
        let mut primary_counts: BTreeMap<String, usize> = BTreeMap::new();
        for inst in &status.instances {
            if inst.ready
                && inst
                    .roles_by_database
                    .values()
                    .any(|r| matches!(r, InstanceRole::Primary | InstanceRole::Follower))
            {
                primary_counts.insert(inst.name.clone(), 0);
            }
        }
        for owner in status.designated_primary_by_database.values() {
            if let Some(count) = primary_counts.get_mut(owner) {
                *count += 1;
            }
        }
        if let (Some((heaviest, max_count)), Some((lightest, min_count))) = (
            primary_counts
                .iter()
                .max_by(|(ka, va), (kb, vb)| va.cmp(vb).then_with(|| kb.cmp(ka))),
            primary_counts
                .iter()
                .min_by(|(ka, va), (kb, vb)| va.cmp(vb).then_with(|| ka.cmp(kb))),
        ) && *max_count >= min_count.saturating_add(2)
        {
            let heaviest = heaviest.clone();
            let lightest = lightest.clone();
            'balance: for db in &dbs {
                let alias = &db.spec.alias;
                if cluster
                    .spec
                    .maintenance
                    .preferred_primary_by_database
                    .contains_key(alias)
                {
                    continue;
                }
                if status
                    .designated_primary_by_database
                    .get(alias)
                    .map(String::as_str)
                    != Some(heaviest.as_str())
                {
                    continue;
                }
                let Some(probe) = probes.get(alias) else {
                    continue;
                };
                let Some((_, primary_dial)) = probe.primary_target.as_ref() else {
                    continue;
                };
                let Some(target_node_id) = status
                    .instances
                    .iter()
                    .find(|i| {
                        i.name == lightest
                            && i.ready
                            && i.roles_by_database.get(alias).copied()
                                == Some(InstanceRole::Follower)
                    })
                    .and_then(|i| {
                        i.node_ids_by_database
                            .get(alias)
                            .and_then(|raw| raw.parse::<u64>().ok())
                    })
                else {
                    continue;
                };
                let req_id =
                    ensure_in_flight_request_id_for_db(&mut status, alias, multi_db, clock);
                store
                    .patch_cluster_status(namespace, cluster_name, status.clone())
                    .await?;
                match admin
                    .cluster_switchover(primary_dial, &req_id, target_node_id)
                    .await
                {
                    Ok(ClusterRpcOutcome::Status(updated)) => {
                        clear_in_flight_request_id_for_db(&mut status, alias, multi_db);
                        apply_database_membership_snapshot(
                            &mut status,
                            alias,
                            first_alias,
                            &updated,
                        );
                        refresh_aggregate_instance_roles(&mut status);
                        let db_cr_name = db.metadata.name.as_deref().unwrap_or(alias);
                        reconcile_endpoints_for_database(
                            store,
                            namespace,
                            cluster_name,
                            db_cr_name,
                            alias,
                            cluster.spec.listener.port,
                            db.spec.suspended,
                            &status,
                            &pod_ips,
                        )
                        .await?;
                        break 'balance;
                    }
                    Ok(ClusterRpcOutcome::Refused(ClusterRefusalKind::TargetBehind)) => {
                        clear_in_flight_request_id_for_db(&mut status, alias, multi_db);
                        break 'balance;
                    }
                    Ok(ClusterRpcOutcome::Refused(other)) => {
                        return clear_consumed_request_id_and_retry(
                            store,
                            namespace,
                            cluster_name,
                            &mut status,
                            alias,
                            multi_db,
                            format!(
                                "auto primary balance switchover refused for database '{alias}': {other:?}"
                            ),
                        )
                        .await;
                    }
                    Err(err) if is_consumed_request_id_error(&err) => {
                        return clear_consumed_request_id_and_retry(
                            store,
                            namespace,
                            cluster_name,
                            &mut status,
                            alias,
                            multi_db,
                            format!(
                                "auto primary balance switchover request_id already consumed for '{alias}': {err}"
                            ),
                        )
                        .await;
                    }
                    Err(err) => return Err(err.into()),
                }
            }
        }
    }

    // 12. Finalize status & quorum-aware PodDisruptionBudget across all hosted Raft databases.
    let mut all_dbs_have_target_voters = missing_bootstrap_secrets.is_empty();
    let mut all_dbs_fully_ready = missing_bootstrap_secrets.is_empty();
    let mut min_healthy_voters = target_voters;

    for db in &dbs {
        let alias = &db.spec.alias;
        let db_voters = status
            .instances
            .iter()
            .filter(|i| {
                matches!(
                    i.roles_by_database.get(alias).copied(),
                    Some(InstanceRole::Primary | InstanceRole::Follower)
                )
            })
            .count();
        let db_healthy_voters = status
            .instances
            .iter()
            .filter(|i| {
                i.ready
                    && matches!(
                        i.roles_by_database.get(alias).copied(),
                        Some(InstanceRole::Primary | InstanceRole::Follower)
                    )
            })
            .count();
        min_healthy_voters = min_healthy_voters.min(db_healthy_voters);
        let db_has_primary = status.designated_primary_by_database.contains_key(alias);
        if db_voters < target_voters {
            all_dbs_have_target_voters = false;
        }
        if !(db_voters == target_voters && db_healthy_voters == target_voters && db_has_primary) {
            all_dbs_fully_ready = false;
        }
    }

    let healthy_voters = min_healthy_voters;
    let fully_ready = all_dbs_fully_ready;

    status.phase = if fully_ready {
        ClusterPhase::Ready
    } else if all_dbs_have_target_voters {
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
            format!(
                "{healthy_voters}/{target_voters} voters ready across {} database(s)",
                dbs.len()
            ),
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

/// Ensures TLS Secrets, ConfigMap, RWO `data` + `backups` PVCs, and bare Pod exist for one single-DB Raft member.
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
    ensure_member_resources_multi(
        store,
        clock,
        namespace,
        cluster_name,
        spec,
        &[db],
        instance_name,
        member_tls_identity,
        extra_app_dns_sans,
        is_joiner,
    )
    .await
}

/// Ensures TLS Secrets, multi-database ConfigMap, RWO `data` + `backups` PVCs,
/// and bare Pod (with per-database join-file Secret projections) exist for one Raft member (`ADR-0444`).
#[allow(clippy::too_many_arguments)]
pub async fn ensure_member_resources_multi(
    store: &dyn KubeStore,
    clock: &dyn Clock,
    namespace: &str,
    cluster_name: &str,
    spec: &RiffDBClusterSpec,
    dbs: &[&RiffDBDatabase],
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

    let multi_db = dbs.len() > 1;
    let mut join_file_paths_by_alias: BTreeMap<String, String> = BTreeMap::new();
    let mut join_mounts: Vec<(String, String, bool)> = Vec::new();
    let mut repl_cred_mounts: Vec<(String, String)> = Vec::with_capacity(dbs.len());

    for db in dbs {
        let alias = &db.spec.alias;
        let repl_secret_name =
            member_replication_credential_secret_name(cluster_name, alias, multi_db);
        if store
            .get_secret(namespace, &repl_secret_name)
            .await?
            .is_none()
        {
            let placeholder = build_secret(
                namespace,
                &repl_secret_name,
                cluster_labels(cluster_name, "replication-credential"),
                BTreeMap::from([(
                    KEY_REPLICATION_CREDENTIAL.to_owned(),
                    b"pending-bootstrap".to_vec(),
                )]),
            );
            store.upsert_secret(namespace, placeholder).await?;
        }
        repl_cred_mounts.push((
            repl_secret_name,
            replication_credential_mount_filename(alias, multi_db),
        ));
    }

    if is_joiner {
        for db in dbs {
            let alias = &db.spec.alias;
            let secret_name = join_file_secret_for(instance_name, alias, multi_db);
            let mount_name = join_file_mount_filename(alias, multi_db);
            let exists = store.get_secret(namespace, &secret_name).await?.is_some();
            if exists || !multi_db {
                join_file_paths_by_alias
                    .insert(alias.clone(), format!("/run/riffdb-protected/{mount_name}"));
            }
            // Project per-DB join Secrets as optional when multi-DB so subsequent DB joins
            // populate their join file in-place without recreating the member Pod.
            join_mounts.push((secret_name, mount_name, multi_db && !exists));
        }
    }

    let db_specs: Vec<&crate::crd::RiffDBDatabaseSpec> = dbs.iter().map(|d| &d.spec).collect();
    let rendered = render_raft_member_configs(
        namespace,
        cluster_name,
        spec,
        &db_specs,
        instance_name,
        is_joiner,
        has_crl,
        &join_file_paths_by_alias,
        None,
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
    reconcile_rwo_pvc(
        store,
        namespace,
        cluster_name,
        &data_pvc,
        &spec.storage.data.size,
        spec.storage.data.storage_class_name.as_deref(),
    )
    .await
    .map_err(RaftReconcileError::Validation)?;
    let backups_pvc = backups_pvc_name(instance_name);
    reconcile_rwo_pvc(
        store,
        namespace,
        cluster_name,
        &backups_pvc,
        &spec.storage.backups.size,
        spec.storage.backups.storage_class_name.as_deref(),
    )
    .await
    .map_err(RaftReconcileError::Validation)?;

    if store.get_pod(namespace, instance_name).await?.is_none() {
        let enable_init_agent = dbs
            .iter()
            .any(|db| db.spec.bootstrap.mode == crate::crd::DatabaseBootstrapMode::InitAgent);
        let pod = build_raft_member_pod(
            namespace,
            cluster_name,
            spec,
            instance_name,
            &cm_name,
            &tls.app_tls_secret,
            &member_tls_secret,
            &repl_cred_mounts,
            &join_mounts,
            &data_pvc,
            &backups_pvc,
            enable_init_agent,
        );
        store.create_pod(namespace, pod).await?;
    }

    Ok(())
}

/// Computes the desired `ClusterPolicyView` from `RiffDBClusterSpec`.
#[must_use]
pub fn desired_cluster_policy(spec: &RiffDBClusterSpec) -> ClusterPolicyView {
    desired_cluster_policy_from_spec(&spec.replication)
}

fn desired_cluster_policy_from_spec(rep: &ClusterReplicationPolicySpec) -> ClusterPolicyView {
    match rep.commit_acknowledgement {
        CommitAcknowledgementMode::Local => ClusterPolicyView {
            mode: CommitAcknowledgementMode::Local,
            acknowledgement_count: 0,
            auto_failover: false,
        },
        CommitAcknowledgementMode::Quorum => ClusterPolicyView {
            mode: CommitAcknowledgementMode::Quorum,
            acknowledgement_count: u32::from(rep.quorum_ack_followers),
            auto_failover: rep.auto_failover,
        },
    }
}

/// Persists or reuses a persisted UUIDv7 `request_id` in `status.in_flight_cluster_request_id`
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
    let bytes = mint_fresh_request_id(
        clock,
        status.next_instance_sequence,
        status.instances.len(),
        0x42,
    );
    status.in_flight_cluster_request_id = Some(hex_bytes(&bytes));
    bytes
}

fn ensure_in_flight_request_id_for_db(
    status: &mut RiffDBClusterStatus,
    alias: &str,
    multi_db: bool,
    clock: &dyn Clock,
) -> [u8; 16] {
    if !multi_db {
        return ensure_in_flight_request_id(status, clock);
    }
    if let Some(existing) = status
        .in_flight_cluster_request_ids_by_database
        .get(alias)
        .map(String::as_str)
        && let Some(bytes) = decode_hex_16(existing)
    {
        return bytes;
    }
    let alias_hash = alias
        .bytes()
        .fold(0x42u8, |acc, b| acc.wrapping_mul(31).wrapping_add(b));
    let bytes = mint_fresh_request_id(
        clock,
        status.next_instance_sequence,
        status.instances.len(),
        alias_hash,
    );
    status
        .in_flight_cluster_request_ids_by_database
        .insert(alias.to_owned(), hex_bytes(&bytes));
    bytes
}

fn mint_fresh_request_id(
    clock: &dyn Clock,
    next_seq: u64,
    instance_count: usize,
    tag: u8,
) -> [u8; 16] {
    let now_ms = clock.now_unix_seconds().saturating_mul(1_000).max(1);
    let mut rand = [0u8; 10];
    if SystemRandom::new().fill(&mut rand).is_err() {
        let seq_bytes = next_seq.to_be_bytes();
        rand[..8].copy_from_slice(&seq_bytes);
        rand[8] = u8::try_from(instance_count & 0xff).unwrap_or(1);
        rand[9] = tag;
    }
    RequestId::from_unix_milliseconds_and_random(now_ms, rand)
        .map(|id| id.into_bytes())
        .unwrap_or([0x71; 16])
}

fn clear_in_flight_request_id_for_db(
    status: &mut RiffDBClusterStatus,
    alias: &str,
    multi_db: bool,
) {
    if !multi_db {
        status.in_flight_cluster_request_id = None;
    }
    status
        .in_flight_cluster_request_ids_by_database
        .remove(alias);
}

fn is_consumed_request_id_error(err: &PortError) -> bool {
    matches!(
        err,
        PortError::Permanent(msg)
            if msg.contains("validation_failed") || msg.contains("idempotency_key_reuse")
    )
}

async fn clear_consumed_request_id_and_retry(
    store: &dyn KubeStore,
    namespace: &str,
    cluster_name: &str,
    status: &mut RiffDBClusterStatus,
    alias: &str,
    multi_db: bool,
    reason: String,
) -> Result<RiffDBClusterStatus, RaftReconcileError> {
    clear_in_flight_request_id_for_db(status, alias, multi_db);
    store
        .patch_cluster_status(namespace, cluster_name, status.clone())
        .await?;
    Err(RaftReconcileError::Port(PortError::Transient(reason)))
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

fn apply_database_membership_snapshot(
    status: &mut RiffDBClusterStatus,
    alias: &str,
    first_alias: &str,
    cs: &ClusterStatusView,
) {
    let cid = hex_bytes(&cs.cluster_id);
    status
        .cluster_ids_by_database
        .insert(alias.to_owned(), cid.clone());
    if alias == first_alias {
        status.cluster_id = Some(cid);
    }

    let mut designated_primary_name: Option<String> = None;
    for inst in &mut status.instances {
        if let Some(member) = cs
            .members
            .iter()
            .find(|m| m.tls_identity == inst.tls_identity)
        {
            let node_str = member.node_id.to_string();
            inst.node_ids_by_database
                .insert(alias.to_owned(), node_str.clone());
            let db_role = if member.node_id == cs.designated_node_id {
                designated_primary_name = Some(inst.name.clone());
                InstanceRole::Primary
            } else if member.voter {
                InstanceRole::Follower
            } else {
                InstanceRole::Learner
            };
            inst.roles_by_database.insert(alias.to_owned(), db_role);
            if alias == first_alias {
                inst.node_id = Some(node_str);
            }
        }
    }
    if let Some(primary_name) = designated_primary_name {
        status
            .designated_primary_by_database
            .insert(alias.to_owned(), primary_name.clone());
        if alias == first_alias {
            status.designated_primary_instance = Some(primary_name);
        }
    } else {
        status.designated_primary_by_database.remove(alias);
        if alias == first_alias {
            status.designated_primary_instance = None;
        }
    }
}

fn refresh_aggregate_instance_roles(status: &mut RiffDBClusterStatus) {
    for inst in &mut status.instances {
        if inst.role == InstanceRole::Quarantined {
            continue;
        }
        if inst.roles_by_database.is_empty() {
            continue;
        }
        if inst
            .roles_by_database
            .values()
            .any(|r| *r == InstanceRole::Primary)
        {
            inst.role = InstanceRole::Primary;
        } else if inst
            .roles_by_database
            .values()
            .any(|r| *r == InstanceRole::Follower)
        {
            inst.role = InstanceRole::Follower;
        } else if inst
            .roles_by_database
            .values()
            .any(|r| *r == InstanceRole::Learner)
        {
            inst.role = InstanceRole::Learner;
        } else {
            inst.role = InstanceRole::Initializing;
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn reconcile_endpoints_for_database(
    store: &dyn KubeStore,
    namespace: &str,
    cluster_name: &str,
    db_cr_name: &str,
    alias: &str,
    port: u16,
    suspended: bool,
    status: &RiffDBClusterStatus,
    pod_ips: &BTreeMap<String, String>,
) -> Result<(), PortError> {
    if suspended {
        let _ = reconcile_database_endpoints(
            store,
            namespace,
            cluster_name,
            db_cr_name,
            port,
            None,
            &[],
        )
        .await?;
        return Ok(());
    }
    let designated_primary_name = status.designated_primary_by_database.get(alias);
    let primary_backend = designated_primary_name.and_then(|name| {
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
        .filter(|i| {
            matches!(
                i.roles_by_database.get(alias).copied(),
                Some(InstanceRole::Follower | InstanceRole::Learner)
            )
        })
        .filter_map(|i| {
            let pod_ip = pod_ips.get(&i.name)?;
            Some(EndpointBackend {
                pod_ip: pod_ip.clone(),
                pod_name: i.name.clone(),
                ready: i.ready,
            })
        })
        .collect();
    let _ = reconcile_database_endpoints(
        store,
        namespace,
        cluster_name,
        db_cr_name,
        port,
        primary_backend.as_ref(),
        &follower_backends,
    )
    .await?;
    Ok(())
}

async fn upsert_join_file_if_missing(
    store: &dyn KubeStore,
    namespace: &str,
    cluster_name: &str,
    secret_name: &str,
    join_bytes: Vec<u8>,
) -> Result<(), PortError> {
    if store.get_secret(namespace, secret_name).await?.is_none() {
        let secret = build_secret(
            namespace,
            secret_name,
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

#[allow(clippy::too_many_arguments)]
fn build_raft_member_pod(
    namespace: &str,
    cluster_name: &str,
    spec: &RiffDBClusterSpec,
    instance_name: &str,
    config_map_name: &str,
    app_tls_secret: &str,
    member_tls_secret: &str,
    repl_cred_mounts: &[(String, String)],
    join_mounts: &[(String, String, bool)],
    data_pvc: &str,
    backups_pvc: &str,
    enable_init_agent: bool,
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
    if let Some(client_ca_secret) = &spec.listener.client_ca_secret_ref {
        secret_projections.push(VolumeProjection {
            secret: Some(SecretProjection {
                name: client_ca_secret.clone(),
                items: Some(vec![KeyToPath {
                    key: KEY_CLIENT_CA_CERT.to_owned(),
                    path: KEY_CLIENT_CA_CERT.to_owned(),
                    mode: None,
                }]),
                optional: Some(false),
            }),
            ..VolumeProjection::default()
        });
    }
    for (repl_secret, mount_filename) in repl_cred_mounts {
        secret_projections.push(VolumeProjection {
            secret: Some(SecretProjection {
                name: repl_secret.clone(),
                items: Some(vec![KeyToPath {
                    key: KEY_REPLICATION_CREDENTIAL.to_owned(),
                    path: mount_filename.clone(),
                    mode: None,
                }]),
                optional: Some(false),
            }),
            ..VolumeProjection::default()
        });
    }
    for (join_secret, mount_filename, optional) in join_mounts {
        secret_projections.push(VolumeProjection {
            secret: Some(SecretProjection {
                name: join_secret.clone(),
                items: Some(vec![KeyToPath {
                    key: KEY_CLUSTER_JOIN_JSON.to_owned(),
                    path: mount_filename.clone(),
                    mode: None,
                }]),
                optional: Some(*optional),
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

    let mut container_ports = vec![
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
    ];
    if let Some(http) = spec.listener.http.as_ref().filter(|l| l.enabled) {
        container_ports.push(ContainerPort {
            name: Some("http-tls".to_owned()),
            container_port: i32::from(http.port),
            protocol: Some("TCP".to_owned()),
            ..ContainerPort::default()
        });
    }
    if let Some(mcp) = spec.listener.mcp.as_ref().filter(|l| l.enabled) {
        container_ports.push(ContainerPort {
            name: Some("mcp-tls".to_owned()),
            container_port: i32::from(mcp.port),
            protocol: Some("TCP".to_owned()),
            ..ContainerPort::default()
        });
    }

    let main_container = Container {
        name: CONTAINER_RIFFDBD.to_owned(),
        image: Some(image_ref.clone()),
        image_pull_policy: Some(spec.image.pull_policy.clone()),
        command: Some(vec![
            "riffdbd".to_owned(),
            "--config".to_owned(),
            "/etc/riffdb/riffdbd.toml".to_owned(),
        ]),
        ports: Some(container_ports),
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
            .map_or_else(|| image_ref.clone(), format_image_ref);
        containers.push(Container {
            name: "backup-sync-agent".to_owned(),
            image: Some(sync_image),
            image_pull_policy: Some(spec.image.pull_policy.clone()),
            command: Some(vec![
                "riffdb-operator".to_owned(),
                "backup-sync-agent".to_owned(),
                "hold".to_owned(),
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
    if enable_init_agent {
        containers.push(build_bootstrap_agent_container(spec, &image_ref));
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
            security_context: Some(PodSecurityContext {
                fs_group: Some(RIFFDB_UID_GID),
                ..PodSecurityContext::default()
            }),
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
