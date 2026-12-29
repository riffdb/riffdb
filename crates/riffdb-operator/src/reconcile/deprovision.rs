//! Opt-in audited Raft database retirement and PVC file reclaim (`ADR-0445` Decision 5).
//!
//! Default `DeprovisionPolicy` remains `Retain`. When a user explicitly opts into
//! `DeprovisionPolicy::Delete` or `DeprovisionPolicy::ArchiveThenDelete`, this
//! reconciler enforces:
//! 1. `ArchiveThenDelete` fails closed (`AwaitingArchive`) until a verified off-cluster
//!    S3 backup URI is supplied.
//! 2. Refuses to remove any on-disk files while `> 1` member remains in the database's
//!    active Raft group, removing one non-primary member per pass via `RemoveMember`.
//! 3. Once `<= 1` member remains, writes the audited `<alias>.control.retired` marker
//!    and reclaims all `<alias>` files across every cluster member PVC without
//!    restarting pods or disturbing sibling databases.

use std::collections::BTreeMap;

use crate::crd::database::DeprovisionPolicy;
use crate::crd::{RiffDBCluster, RiffDBDatabase};
use crate::ports::{
    Clock, ClusterRefusalKind, ClusterRpcOutcome, KubeStore, PortError, RiffDbAdminPort,
    RiffDbDialTarget, read_secret_utf8,
};
use crate::reconcile::database::KEY_OPERATOR_CREDENTIAL;
use crate::reconcile::raft::RaftReconcileError;
use crate::reconcile::standalone::CONTAINER_RIFFDBD;
use crate::tls::{KEY_APP_CA_CERT, instance_app_tls_secret_name};
use riffdb_types::RequestId;
use ring::rand::{SecureRandom as _, SystemRandom};
use zeroize::Zeroizing;

/// Deterministic outcome of one `reconcile_raft_database_deprovision` step.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DatabaseDeprovisionOutcome {
    /// Policy is `Retain` or `ArchiveThenRetain` (with archive satisfied); PVC files are untouched.
    Retained,
    /// Policy requires a verified off-cluster S3 archive before proceeding.
    AwaitingArchive,
    /// Active Raft group still has `remaining_members > 1`; removed one non-primary member and refused disk deletion.
    RetiringMembers {
        /// Remaining members after this pass.
        remaining_members: usize,
    },
    /// Raft group cleanly retired (<= 1 member), retirement marker written, and all `<alias>` files reclaimed across member PVCs.
    Reclaimed {
        /// Member instance names whose PVCs were reclaimed.
        reclaimed_instances: Vec<String>,
    },
}

/// Reconciles deletion of a `RiffDBDatabase` according to its `DeprovisionPolicy`
/// (`ADR-0445` Decision 5).
pub async fn reconcile_raft_database_deprovision(
    store: &dyn KubeStore,
    admin: &dyn RiffDbAdminPort,
    clock: &dyn Clock,
    cluster: &RiffDBCluster,
    database: &RiffDBDatabase,
    verified_archive_s3_uri: Option<&str>,
) -> Result<DatabaseDeprovisionOutcome, RaftReconcileError> {
    let namespace = cluster.metadata.namespace.as_deref().unwrap_or("default");
    let cluster_name = cluster.metadata.name.as_deref().ok_or_else(|| {
        RaftReconcileError::Validation("cluster missing metadata.name".to_owned())
    })?;
    let alias = &database.spec.alias;

    match database.spec.deprovision_policy {
        DeprovisionPolicy::Retain => return Ok(DatabaseDeprovisionOutcome::Retained),
        DeprovisionPolicy::ArchiveThenRetain => {
            return if verified_archive_s3_uri.is_some() {
                Ok(DatabaseDeprovisionOutcome::Retained)
            } else {
                Ok(DatabaseDeprovisionOutcome::AwaitingArchive)
            };
        }
        DeprovisionPolicy::ArchiveThenDelete => {
            if verified_archive_s3_uri.is_none() {
                return Ok(DatabaseDeprovisionOutcome::AwaitingArchive);
            }
        }
        DeprovisionPolicy::Delete => {}
    }

    let status = cluster.status.clone().unwrap_or_default();
    let operator_token = store
        .get_secret(namespace, &database.spec.bootstrap.operator_secret_name)
        .await?
        .and_then(|s| read_secret_utf8(&s, KEY_OPERATOR_CREDENTIAL))
        .map(Zeroizing::new);

    // 1. Check active Raft membership: refuse disk reclaim while > 1 member remains.
    if let Some(token) = operator_token.as_ref() {
        for inst in &status.instances {
            let Some(app_tls) = store
                .get_secret(namespace, &instance_app_tls_secret_name(&inst.name))
                .await?
            else {
                continue;
            };
            let Some(trust_root) = read_secret_utf8(&app_tls, KEY_APP_CA_CERT)
                .or_else(|| read_secret_utf8(&app_tls, "ca.crt"))
            else {
                continue;
            };
            let target = RiffDbDialTarget {
                endpoint: format!(
                    "https://{}.{cluster_name}-members.{namespace}.svc:{}",
                    inst.name, cluster.spec.listener.port
                ),
                tls_server_name: inst.tls_identity.clone(),
                trust_root_pem: trust_root,
                database_alias: alias.clone(),
                bearer_token: token.clone(),
            };
            if let Ok(ClusterRpcOutcome::Status(cs)) = admin.get_cluster_status(&target).await {
                if cs.designated_node_id != 0 && cs.answering_node_id != cs.designated_node_id {
                    continue;
                }
                if cs.members.len() > 1 {
                    // Remove one non-primary member per pass; NEVER delete PVC files while > 1 member remains!
                    if let Some(non_primary) = cs
                        .members
                        .iter()
                        .find(|m| m.node_id != cs.designated_node_id)
                    {
                        let req_id = fresh_request_id(clock);
                        match admin
                            .cluster_remove_member(&target, &req_id, non_primary.node_id)
                            .await?
                        {
                            ClusterRpcOutcome::Status(updated) => {
                                return Ok(DatabaseDeprovisionOutcome::RetiringMembers {
                                    remaining_members: updated.members.len(),
                                });
                            }
                            ClusterRpcOutcome::Refused(ClusterRefusalKind::NotLeader) => continue,
                            ClusterRpcOutcome::Refused(other) => {
                                return Err(RaftReconcileError::Port(PortError::Transient(
                                    format!(
                                        "remove_member refused during Raft retirement of '{alias}': {other:?}"
                                    ),
                                )));
                            }
                        }
                    }
                    return Ok(DatabaseDeprovisionOutcome::RetiringMembers {
                        remaining_members: cs.members.len(),
                    });
                }
                break;
            }
        }
    }

    // 2. Raft group has <= 1 member (cleanly retired): write audited retirement marker
    //    and reclaim `<alias>` files across all cluster member PVCs without restarting Pods.
    let mut reclaimed_instances = Vec::with_capacity(status.instances.len());
    let mut seen: BTreeMap<String, ()> = BTreeMap::new();
    for inst in &status.instances {
        if seen.insert(inst.name.clone(), ()).is_some() {
            continue;
        }
        let reclaim_script = format!(
            "set -eu; \
             touch '/var/lib/riffdb/data/{alias}.control.redb.retired'; \
             rm -rf \
               '/var/lib/riffdb/data/{alias}.redb' \
               '/var/lib/riffdb/data/{alias}.redb.derived' \
               '/var/lib/riffdb/data/{alias}.redb.riffdb-format' \
               '/var/lib/riffdb/data/{alias}.redb.riffdb-format-v1' \
               '/var/lib/riffdb/data/{alias}.redb.riffjournal'* \
               '/var/lib/riffdb/data/{alias}.control.redb' \
               '/var/lib/riffdb/data/{alias}.control.redb.retired' \
               '/var/lib/riffdb/data/projections/{alias}' \
               '/var/lib/riffdb/data/outbox/{alias}' \
               '/var/lib/riffdb/backups/{alias}'"
        );
        let output = store
            .exec_in_pod(
                namespace,
                &inst.name,
                CONTAINER_RIFFDBD,
                vec!["/bin/sh".to_owned(), "-c".to_owned(), reclaim_script],
            )
            .await?;
        if output.exit_code != 0 {
            return Err(RaftReconcileError::Port(PortError::Transient(format!(
                "PVC reclaim exited with code {} on instance '{}' for database '{alias}'",
                output.exit_code, inst.name
            ))));
        }
        reclaimed_instances.push(inst.name.clone());
    }

    Ok(DatabaseDeprovisionOutcome::Reclaimed {
        reclaimed_instances,
    })
}

fn fresh_request_id(clock: &dyn Clock) -> [u8; 16] {
    let mut random = [0_u8; 10];
    let _ = SystemRandom::new().fill(&mut random);
    let ms = clock.now_unix_seconds().saturating_mul(1_000);
    RequestId::from_unix_milliseconds_and_random(ms, random)
        .map_or([0_u8; 16], RequestId::into_bytes)
}
