//! Production Kubernetes controller manager runtime (`ADR-0443`).
//!
//! Runs bounded `kube::runtime::Controller` loops for all five `riffdb.dev/v1alpha1`
//! custom resources alongside a lightweight `/healthz` + `/readyz` HTTP probe listener.

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures_util::StreamExt as _;
use k8s_openapi::api::core::v1::Pod;
use kube::Client;
use kube::api::{Api, ListParams};
use kube::runtime::controller::{Action, Config as ControllerConfig, Controller};
use kube::runtime::reflector::ObjectRef;
use kube::runtime::watcher;
use serde::Deserialize;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;
use zeroize::Zeroizing;

use crate::backup_sync::S3BackupSyncStore;
use crate::client::RiffDbGrpcAdminClient;
use crate::crd::{
    ClusterMode, ClusterPhase, ClusterTlsMode, InstanceRole, ObjectStoreSpec, RiffDBBackup,
    RiffDBCluster, RiffDBDatabase, RiffDBRestore, RiffDBScheduledBackup,
};
use crate::kube_store::KubeApiStore;
use crate::ports::{
    KubeStore as _, ObjectStoragePort, PortError, PortFuture, RiffDbDialTarget, SystemClock,
    UploadedBackupReceipt, read_secret_utf8,
};
use crate::reconcile::backup::{BackupReconcileAction, reconcile_backup};
use crate::reconcile::database::{KEY_OPERATOR_CREDENTIAL, reconcile_database};
use crate::reconcile::endpoints::EndpointBackend;
use crate::reconcile::network::members_headless_service_name;
use crate::reconcile::raft::reconcile_raft_cluster;
use crate::reconcile::restore::{RestoreReconcileAction, reconcile_restore};
use crate::reconcile::scheduled_backup::{LABEL_SCHEDULED_BACKUP, reconcile_scheduled_backup};
use crate::reconcile::standalone::{instance_name_for_sequence, reconcile_standalone_cluster};
use crate::s3::S3Credentials;
use crate::tls::{KEY_APP_CA_CERT, instance_app_tls_secret_name};

/// Bounded per-controller reconcile concurrency.
const CONTROLLER_CONCURRENCY: u16 = 4;

/// Default periodic resync interval for steady-state resources.
const STEADY_RESYNC_SECS: u64 = 60;

/// Fast requeue interval while a cluster is converging.
const CONVERGING_REQUEUE_SECS: u64 = 5;

/// Default retry delay on transient reconciliation failures.
const ERROR_REQUEUE_SECS: u64 = 15;

/// Shared immutable context passed into every `kube::runtime::Controller` reconcile callback.
pub struct ControllerContext {
    store: KubeApiStore,
    admin: RiffDbGrpcAdminClient,
    object_store: S3BackupSyncStore,
    clock: SystemClock,
    backup_root_dir: PathBuf,
}

#[derive(Debug)]
struct ReconcileFailure(String);

impl fmt::Display for ReconcileFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for ReconcileFailure {}

/// Starts the `/healthz` + `/readyz` HTTP probe listener and all five CRD controllers
/// until `SIGINT` or `SIGTERM` arrives.
pub async fn run_controller_manager(
    namespace: Option<String>,
    health_probe_bind_addr: String,
    trust_root_dir: PathBuf,
    backup_root_dir: PathBuf,
) -> Result<(), String> {
    let client = Client::try_default()
        .await
        .map_err(|err| format!("failed to initialize Kubernetes client: {err}"))?;
    let admin = RiffDbGrpcAdminClient::new(trust_root_dir)
        .map_err(|err| format!("failed to initialize RiffDB admin client: {err}"))?;
    let object_store = S3BackupSyncStore::new(Arc::new(SystemClock))
        .map_err(|err| format!("failed to initialize S3 backup sync store: {err}"))?;

    let ready = Arc::new(AtomicBool::new(false));
    let probe_listener = TcpListener::bind(&health_probe_bind_addr)
        .await
        .map_err(|err| format!("failed to bind health probe {health_probe_bind_addr}: {err}"))?;
    let probe_ready = Arc::clone(&ready);
    let probe_handle = tokio::spawn(async move {
        serve_health_probes(probe_listener, probe_ready).await;
    });

    let ctx = Arc::new(ControllerContext {
        store: KubeApiStore::new(client.clone()),
        admin,
        object_store,
        clock: SystemClock,
        backup_root_dir,
    });

    let cfg = ControllerConfig::default().concurrency(CONTROLLER_CONCURRENCY);
    let wc = watcher::Config::default();

    let cluster_api = scoped_api::<RiffDBCluster>(client.clone(), namespace.as_deref());
    let db_api = scoped_api::<RiffDBDatabase>(client.clone(), namespace.as_deref());
    let backup_api = scoped_api::<RiffDBBackup>(client.clone(), namespace.as_deref());
    let sched_api = scoped_api::<RiffDBScheduledBackup>(client.clone(), namespace.as_deref());
    let restore_api = scoped_api::<RiffDBRestore>(client.clone(), namespace.as_deref());

    let cluster_ctrl = Controller::new(cluster_api, wc.clone())
        .watches(db_api.clone(), wc.clone(), |db| {
            let ns = db.metadata.namespace.as_deref().unwrap_or("default");
            Some(ObjectRef::new(&db.spec.cluster_ref.name).within(ns))
        })
        .with_config(cfg.clone())
        .run(reconcile_cluster_cr, error_policy, Arc::clone(&ctx))
        .for_each(|res| async move { log_controller_event("RiffDBCluster", res) });

    let db_ctrl = Controller::new(db_api, wc.clone())
        .with_config(cfg.clone())
        .run(reconcile_database_cr, error_policy, Arc::clone(&ctx))
        .for_each(|res| async move { log_controller_event("RiffDBDatabase", res) });

    let backup_ctrl = Controller::new(backup_api, wc.clone())
        .with_config(cfg.clone())
        .run(reconcile_backup_cr, error_policy, Arc::clone(&ctx))
        .for_each(|res| async move { log_controller_event("RiffDBBackup", res) });

    let sched_ctrl = Controller::new(sched_api, wc.clone())
        .with_config(cfg.clone())
        .run(
            reconcile_scheduled_backup_cr,
            error_policy,
            Arc::clone(&ctx),
        )
        .for_each(|res| async move { log_controller_event("RiffDBScheduledBackup", res) });

    let restore_ctrl = Controller::new(restore_api, wc)
        .with_config(cfg)
        .run(reconcile_restore_cr, error_policy, Arc::clone(&ctx))
        .for_each(|res| async move { log_controller_event("RiffDBRestore", res) });

    ready.store(true, Ordering::SeqCst);
    tracing::info!(
        namespace = namespace.as_deref().unwrap_or("<all-namespaces>"),
        health_probe = %health_probe_bind_addr,
        "riffdb-operator controller manager started"
    );

    tokio::select! {
        () = async {
            tokio::join!(cluster_ctrl, db_ctrl, backup_ctrl, sched_ctrl, restore_ctrl);
        } => {}
        () = shutdown_signal() => {
            tracing::info!("shutdown signal received; stopping riffdb-operator");
        }
    }

    ready.store(false, Ordering::SeqCst);
    probe_handle.abort();
    Ok(())
}

fn scoped_api<K>(client: Client, namespace: Option<&str>) -> Api<K>
where
    K: kube::Resource<Scope = kube::core::NamespaceResourceScope>,
    <K as kube::Resource>::DynamicType: Default,
{
    match namespace {
        Some(ns) => Api::namespaced(client, ns),
        None => Api::all(client),
    }
}

fn error_policy<K>(_obj: Arc<K>, err: &ReconcileFailure, _ctx: Arc<ControllerContext>) -> Action {
    tracing::warn!(error = %err, "reconciliation failed; scheduling retry");
    Action::requeue(Duration::from_secs(ERROR_REQUEUE_SECS))
}

fn log_controller_event<R, E: fmt::Display>(kind: &str, result: Result<R, E>) {
    if let Err(err) = result {
        tracing::warn!(kind, error = %err, "controller stream error");
    }
}

async fn reconcile_cluster_cr(
    cluster: Arc<RiffDBCluster>,
    ctx: Arc<ControllerContext>,
) -> Result<Action, ReconcileFailure> {
    let ns = cluster.metadata.namespace.as_deref().unwrap_or("default");
    let cluster_name = cluster
        .metadata
        .name
        .as_deref()
        .ok_or_else(|| ReconcileFailure("RiffDBCluster missing metadata.name".to_owned()))?;

    // Fetch the authoritative live CR from the API server so intermediate reflector
    // watch events (e.g. a mid-reconcile status patch carrying an in-flight request_id)
    // never overwrite a newer cleared status snapshot.
    let cluster_api: Api<RiffDBCluster> = Api::namespaced(ctx.store.client().clone(), ns);
    let Some(cluster) = cluster_api
        .get_opt(cluster_name)
        .await
        .map_err(|err| ReconcileFailure(format!("failed to read RiffDBCluster: {err}")))?
    else {
        return Ok(Action::await_change());
    };

    let db_api: Api<RiffDBDatabase> = Api::namespaced(ctx.store.client().clone(), ns);
    let all_dbs = db_api
        .list(&ListParams::default())
        .await
        .map_err(|err| ReconcileFailure(format!("failed to list RiffDBDatabase: {err}")))?;
    let bound_dbs: Vec<RiffDBDatabase> = all_dbs
        .items
        .into_iter()
        .filter(|db| db.spec.cluster_ref.name == cluster_name)
        .collect();

    match cluster.spec.topology.mode {
        ClusterMode::Standalone => {
            let status = reconcile_standalone_cluster(&ctx.store, &ctx.clock, &cluster, &bound_dbs)
                .await
                .map_err(|err| ReconcileFailure(err.to_string()))?;
            if status.phase == ClusterPhase::Ready {
                Ok(Action::requeue(Duration::from_secs(STEADY_RESYNC_SECS)))
            } else {
                Ok(Action::requeue(Duration::from_secs(
                    CONVERGING_REQUEUE_SECS,
                )))
            }
        }
        ClusterMode::Raft => {
            let status =
                reconcile_raft_cluster(&ctx.store, &ctx.admin, &ctx.clock, &cluster, &bound_dbs)
                    .await
                    .map_err(|err| ReconcileFailure(err.to_string()))?;
            if status.phase == ClusterPhase::Ready {
                Ok(Action::requeue(Duration::from_secs(STEADY_RESYNC_SECS)))
            } else {
                Ok(Action::requeue(Duration::from_secs(
                    CONVERGING_REQUEUE_SECS,
                )))
            }
        }
    }
}

async fn reconcile_database_cr(
    database: Arc<RiffDBDatabase>,
    ctx: Arc<ControllerContext>,
) -> Result<Action, ReconcileFailure> {
    let ns = database.metadata.namespace.as_deref().unwrap_or("default");
    let db_name = database
        .metadata
        .name
        .as_deref()
        .ok_or_else(|| ReconcileFailure("RiffDBDatabase missing metadata.name".to_owned()))?;
    let db_api: Api<RiffDBDatabase> = Api::namespaced(ctx.store.client().clone(), ns);
    let Some(database) = db_api
        .get_opt(db_name)
        .await
        .map_err(|err| ReconcileFailure(format!("failed to read RiffDBDatabase: {err}")))?
    else {
        return Ok(Action::await_change());
    };
    let cluster_api: Api<RiffDBCluster> = Api::namespaced(ctx.store.client().clone(), ns);
    let Some(cluster) = cluster_api
        .get_opt(&database.spec.cluster_ref.name)
        .await
        .map_err(|err| ReconcileFailure(format!("failed to read parent cluster: {err}")))?
    else {
        return Ok(Action::requeue(Duration::from_secs(10)));
    };

    let (primary_backend, follower_backends) =
        resolve_cluster_backends(&ctx.store, ns, &cluster, &database.spec.alias).await?;

    let db_status = reconcile_database(
        &ctx.store,
        &ctx.admin,
        &ctx.clock,
        &cluster,
        &database,
        primary_backend.as_ref(),
        &follower_backends,
    )
    .await
    .map_err(|err| ReconcileFailure(err.to_string()))?;

    if db_status.ready {
        Ok(Action::requeue(Duration::from_secs(STEADY_RESYNC_SECS)))
    } else {
        Ok(Action::requeue(Duration::from_secs(
            CONVERGING_REQUEUE_SECS,
        )))
    }
}

async fn reconcile_backup_cr(
    backup: Arc<RiffDBBackup>,
    ctx: Arc<ControllerContext>,
) -> Result<Action, ReconcileFailure> {
    let ns = backup.metadata.namespace.as_deref().unwrap_or("default");
    let backup_name = backup
        .metadata
        .name
        .as_deref()
        .ok_or_else(|| ReconcileFailure("RiffDBBackup missing metadata.name".to_owned()))?;
    let backup_api: Api<RiffDBBackup> = Api::namespaced(ctx.store.client().clone(), ns);
    let Some(backup) = backup_api
        .get_opt(backup_name)
        .await
        .map_err(|err| ReconcileFailure(format!("failed to read RiffDBBackup: {err}")))?
    else {
        return Ok(Action::await_change());
    };
    let db_api: Api<RiffDBDatabase> = Api::namespaced(ctx.store.client().clone(), ns);
    let Some(db) = db_api
        .get_opt(&backup.spec.database_ref.name)
        .await
        .map_err(|err| ReconcileFailure(format!("failed to fetch target database: {err}")))?
    else {
        return Ok(Action::requeue(Duration::from_secs(10)));
    };

    let cluster_api: Api<RiffDBCluster> = Api::namespaced(ctx.store.client().clone(), ns);
    let Some(cluster) = cluster_api
        .get_opt(&db.spec.cluster_ref.name)
        .await
        .map_err(|err| ReconcileFailure(format!("failed to fetch parent cluster: {err}")))?
    else {
        return Ok(Action::requeue(Duration::from_secs(10)));
    };

    let Some(primary_instance) = primary_instance_for(&cluster, &db) else {
        return Ok(Action::requeue(Duration::from_secs(10)));
    };
    let dial = build_dial_target(&ctx.store, &cluster, &db, &primary_instance).await?;

    let (_st, action) = if cluster.spec.backup_sync.enabled {
        let sidecar_store = PodExecObjectStoragePort {
            store: &ctx.store,
            namespace: ns.to_owned(),
            pod_name: primary_instance.clone(),
            database_alias: db.spec.alias.clone(),
        };
        let pod_backup_dir = PathBuf::from("/var/lib/riffdb/backups")
            .join(&db.spec.alias)
            .join(&backup.spec.backup_name);
        reconcile_backup(
            &ctx.store,
            &ctx.admin,
            &sidecar_store,
            &ctx.clock,
            &backup,
            &primary_instance,
            &dial,
            &pod_backup_dir,
        )
        .await
        .map_err(|err| ReconcileFailure(err.to_string()))?
    } else {
        let local_dir = ctx
            .backup_root_dir
            .join(&db.spec.alias)
            .join(&backup.spec.backup_name);
        reconcile_backup(
            &ctx.store,
            &ctx.admin,
            &ctx.object_store,
            &ctx.clock,
            &backup,
            &primary_instance,
            &dial,
            &local_dir,
        )
        .await
        .map_err(|err| ReconcileFailure(err.to_string()))?
    };

    Ok(match action {
        BackupReconcileAction::Done => Action::await_change(),
        BackupReconcileAction::RequeueAfterSeconds(secs) => {
            Action::requeue(Duration::from_secs(secs))
        }
    })
}

async fn reconcile_scheduled_backup_cr(
    sched: Arc<RiffDBScheduledBackup>,
    ctx: Arc<ControllerContext>,
) -> Result<Action, ReconcileFailure> {
    let ns = sched.metadata.namespace.as_deref().unwrap_or("default");
    let sched_name = sched.metadata.name.as_deref().unwrap_or_default();
    let backup_api: Api<RiffDBBackup> = Api::namespaced(ctx.store.client().clone(), ns);
    let list_params =
        ListParams::default().labels(&format!("{LABEL_SCHEDULED_BACKUP}={sched_name}"));
    let existing = backup_api
        .list(&list_params)
        .await
        .map_err(|err| ReconcileFailure(format!("failed to list scheduled backups: {err}")))?;

    let db_api: Api<RiffDBDatabase> = Api::namespaced(ctx.store.client().clone(), ns);
    let dial = if let Ok(Some(db)) = db_api.get_opt(&sched.spec.database_ref.name).await {
        let cluster_api: Api<RiffDBCluster> = Api::namespaced(ctx.store.client().clone(), ns);
        if let Ok(Some(cluster)) = cluster_api.get_opt(&db.spec.cluster_ref.name).await
            && let Some(primary) = primary_instance_for(&cluster, &db)
        {
            build_dial_target(&ctx.store, &cluster, &db, &primary)
                .await
                .ok()
        } else {
            None
        }
    } else {
        None
    };

    reconcile_scheduled_backup(
        &ctx.store,
        &ctx.admin,
        &ctx.object_store,
        &ctx.clock,
        &sched,
        &existing.items,
        dial.as_ref(),
    )
    .await
    .map_err(|err| ReconcileFailure(err.to_string()))?;

    Ok(Action::requeue(Duration::from_secs(30)))
}

async fn reconcile_restore_cr(
    restore: Arc<RiffDBRestore>,
    ctx: Arc<ControllerContext>,
) -> Result<Action, ReconcileFailure> {
    let ns = restore.metadata.namespace.as_deref().unwrap_or("default");
    let restore_name = restore
        .metadata
        .name
        .as_deref()
        .ok_or_else(|| ReconcileFailure("RiffDBRestore missing metadata.name".to_owned()))?;
    let restore_api: Api<RiffDBRestore> = Api::namespaced(ctx.store.client().clone(), ns);
    let Some(restore) = restore_api
        .get_opt(restore_name)
        .await
        .map_err(|err| ReconcileFailure(format!("failed to read RiffDBRestore: {err}")))?
    else {
        return Ok(Action::await_change());
    };
    let backup_api: Api<RiffDBBackup> = Api::namespaced(ctx.store.client().clone(), ns);
    let referenced_backup = match &restore.spec.source.backup_ref {
        Some(name) => backup_api
            .get_opt(name)
            .await
            .map_err(|err| ReconcileFailure(format!("failed to read source backup: {err}")))?,
        None => None,
    };

    let db_api: Api<RiffDBDatabase> = Api::namespaced(ctx.store.client().clone(), ns);
    let cluster_api: Api<RiffDBCluster> = Api::namespaced(ctx.store.client().clone(), ns);

    let (cluster, db) = if let Some(db_ref) = &restore.spec.target.database_ref {
        let Some(db) = db_api
            .get_opt(&db_ref.name)
            .await
            .map_err(|err| ReconcileFailure(format!("failed to read target database: {err}")))?
        else {
            return Ok(Action::requeue(Duration::from_secs(10)));
        };
        let Some(cluster) = cluster_api
            .get_opt(&db.spec.cluster_ref.name)
            .await
            .map_err(|err| ReconcileFailure(format!("failed to read target cluster: {err}")))?
        else {
            return Ok(Action::requeue(Duration::from_secs(10)));
        };
        (cluster, db)
    } else if let Some(cluster_ref) = &restore.spec.target.cluster_ref {
        let Some(cluster) = cluster_api
            .get_opt(&cluster_ref.name)
            .await
            .map_err(|err| ReconcileFailure(format!("failed to read target cluster: {err}")))?
        else {
            return Ok(Action::requeue(Duration::from_secs(10)));
        };
        let dbs = db_api
            .list(&ListParams::default())
            .await
            .map_err(|err| ReconcileFailure(format!("failed to list databases: {err}")))?;
        let Some(db) = dbs
            .items
            .into_iter()
            .find(|d| d.spec.cluster_ref.name == cluster_ref.name)
        else {
            return Ok(Action::requeue(Duration::from_secs(10)));
        };
        (cluster, db)
    } else {
        return Err(ReconcileFailure(
            "RiffDBRestore missing both target.databaseRef and target.clusterRef".to_owned(),
        ));
    };

    let Some(primary_instance) = primary_instance_for(&cluster, &db) else {
        return Ok(Action::requeue(Duration::from_secs(10)));
    };
    let dial = build_dial_target(&ctx.store, &cluster, &db, &primary_instance).await?;
    let backup_name = restore
        .spec
        .source
        .backup_name
        .as_deref()
        .or_else(|| {
            referenced_backup
                .as_ref()
                .map(|b| b.spec.backup_name.as_str())
        })
        .unwrap_or("restore");
    let dest_dir = ctx.backup_root_dir.join(&db.spec.alias).join(backup_name);

    let (_st, action) = reconcile_restore(
        &ctx.store,
        &ctx.admin,
        &ctx.object_store,
        &ctx.clock,
        &restore,
        cluster.spec.topology.mode,
        referenced_backup.as_ref(),
        &dial,
        &dest_dir,
    )
    .await
    .map_err(|err| ReconcileFailure(err.to_string()))?;

    Ok(match action {
        RestoreReconcileAction::Done => Action::await_change(),
        RestoreReconcileAction::RequeueAfterSeconds(secs) => {
            Action::requeue(Duration::from_secs(secs))
        }
    })
}

fn primary_instance_for(cluster: &RiffDBCluster, db: &RiffDBDatabase) -> Option<String> {
    if let Some(inst) = db
        .status
        .as_ref()
        .and_then(|s| s.designated_primary_instance.clone())
    {
        return Some(inst);
    }
    if let Some(inst) = cluster.status.as_ref().and_then(|s| {
        s.designated_primary_by_database
            .get(&db.spec.alias)
            .cloned()
    }) {
        return Some(inst);
    }
    if let Some(inst) = cluster
        .status
        .as_ref()
        .and_then(|s| s.designated_primary_instance.clone())
    {
        return Some(inst);
    }
    let cluster_name = cluster.metadata.name.as_deref()?;
    match cluster.spec.topology.mode {
        ClusterMode::Standalone => Some(instance_name_for_sequence(cluster_name, 1)),
        ClusterMode::Raft => cluster
            .status
            .as_ref()
            .and_then(|st| st.instances.first().map(|m| m.name.clone())),
    }
}

async fn resolve_cluster_backends(
    store: &KubeApiStore,
    namespace: &str,
    cluster: &RiffDBCluster,
    database_alias: &str,
) -> Result<(Option<EndpointBackend>, Vec<EndpointBackend>), ReconcileFailure> {
    let cluster_name = cluster.metadata.name.as_deref().unwrap_or_default();
    let pod_api: Api<Pod> = Api::namespaced(store.client().clone(), namespace);
    match cluster.spec.topology.mode {
        ClusterMode::Standalone => {
            let inst = cluster
                .status
                .as_ref()
                .and_then(|st| st.designated_primary_instance.clone())
                .unwrap_or_else(|| instance_name_for_sequence(cluster_name, 1));
            let Some(pod) = pod_api
                .get_opt(&inst)
                .await
                .map_err(|err| ReconcileFailure(format!("failed to read pod {inst}: {err}")))?
            else {
                return Ok((None, Vec::new()));
            };
            Ok((pod_to_backend(&inst, &pod), Vec::new()))
        }
        ClusterMode::Raft => {
            let mut primary = None;
            let mut followers = Vec::new();
            let designated = cluster.status.as_ref().and_then(|st| {
                st.designated_primary_by_database
                    .get(database_alias)
                    .map(String::as_str)
                    .or(st.designated_primary_instance.as_deref())
            });
            let instances = cluster
                .status
                .as_ref()
                .map(|st| st.instances.as_slice())
                .unwrap_or(&[]);
            for inst in instances {
                if let Ok(Some(pod)) = pod_api.get_opt(&inst.name).await
                    && let Some(backend) = pod_to_backend(&inst.name, &pod)
                {
                    let db_role = inst
                        .roles_by_database
                        .get(database_alias)
                        .copied()
                        .unwrap_or(inst.role);
                    let is_primary =
                        designated == Some(inst.name.as_str()) || db_role == InstanceRole::Primary;
                    if is_primary {
                        primary = Some(backend);
                    } else {
                        followers.push(backend);
                    }
                }
            }
            // Before `cluster init`, the single seed Pod (`<cluster>-1`) is initializing with no
            // designated primary yet. Expose it as primary so `RiffDBDatabase` completes loopback
            // managed bootstrap and unblocks `reconcile_raft_cluster`'s `cluster init`.
            if primary.is_none() && instances.len() == 1 && followers.len() == 1 {
                primary = followers.pop();
            }
            Ok((primary, followers))
        }
    }
}

fn pod_to_backend(pod_name: &str, pod: &Pod) -> Option<EndpointBackend> {
    let pod_ip = pod.status.as_ref()?.pod_ip.clone()?;
    let ready = pod
        .status
        .as_ref()
        .and_then(|st| st.conditions.as_ref())
        .is_some_and(|conds| {
            conds
                .iter()
                .any(|c| c.type_ == "Ready" && c.status == "True")
        });
    Some(EndpointBackend {
        pod_name: pod_name.to_owned(),
        pod_ip,
        ready,
    })
}

async fn build_dial_target(
    store: &KubeApiStore,
    cluster: &RiffDBCluster,
    db: &RiffDBDatabase,
    instance_name: &str,
) -> Result<RiffDbDialTarget, ReconcileFailure> {
    let ns = cluster.metadata.namespace.as_deref().unwrap_or("default");
    let app_tls_secret_name = match cluster.spec.tls.mode {
        ClusterTlsMode::External => cluster
            .spec
            .tls
            .external
            .as_ref()
            .map(|ext| ext.application_secret_ref.clone())
            .unwrap_or_else(|| instance_app_tls_secret_name(instance_name)),
        _ => instance_app_tls_secret_name(instance_name),
    };
    let tls_secret = store
        .get_secret(ns, &app_tls_secret_name)
        .await
        .map_err(|err| ReconcileFailure(err.to_string()))?
        .ok_or_else(|| ReconcileFailure(format!("missing TLS secret '{app_tls_secret_name}'")))?;
    let ca_pem = read_secret_utf8(&tls_secret, KEY_APP_CA_CERT)
        .ok_or_else(|| ReconcileFailure("TLS secret missing riffdb-ca.pem".to_owned()))?;

    let cred_secret = store
        .get_secret(ns, &db.spec.bootstrap.operator_secret_name)
        .await
        .map_err(|err| ReconcileFailure(err.to_string()))?
        .ok_or_else(|| {
            ReconcileFailure(format!(
                "missing operator credential secret '{}'",
                db.spec.bootstrap.operator_secret_name
            ))
        })?;
    let token = read_secret_utf8(&cred_secret, KEY_OPERATOR_CREDENTIAL).ok_or_else(|| {
        ReconcileFailure("operator credential secret missing credential".to_owned())
    })?;

    let cluster_name = cluster.metadata.name.as_deref().unwrap_or_default();
    let dns = match cluster.spec.topology.mode {
        ClusterMode::Standalone => format!("{cluster_name}.{ns}.svc"),
        ClusterMode::Raft => {
            format!(
                "{instance_name}.{}.{ns}.svc",
                members_headless_service_name(cluster_name)
            )
        }
    };
    Ok(RiffDbDialTarget {
        endpoint: format!("https://{dns}:{}", cluster.spec.listener.port),
        tls_server_name: dns,
        trust_root_pem: ca_pem,
        database_alias: db.spec.alias.clone(),
        bearer_token: Zeroizing::new(token),
    })
}

/// Runs `riffdb-operator backup-sync-agent` inside the target Pod's read-only
/// `backup-sync-agent` sidecar container so uploads read directly from the Pod's
/// `/var/lib/riffdb/backups` PVC without granting the operator Pod PVC access.
struct PodExecObjectStoragePort<'s> {
    store: &'s KubeApiStore,
    namespace: String,
    pod_name: String,
    database_alias: String,
}

#[derive(Deserialize)]
struct SyncAgentUploadReceipt {
    manifest_sha256: String,
    object_store_uri: String,
}

impl ObjectStoragePort for PodExecObjectStoragePort<'_> {
    fn upload_backup<'a>(
        &'a self,
        spec: &'a ObjectStoreSpec,
        creds: &'a S3Credentials,
        backup_name: &'a str,
        _local_backup_dir: &'a Path,
    ) -> PortFuture<'a, UploadedBackupReceipt> {
        Box::pin(async move {
            let backup_root = format!("/var/lib/riffdb/backups/{}", self.database_alias);
            let mut cmd = vec![
                "/usr/bin/env".to_owned(),
                format!("RIFFDB_S3_ACCESS_KEY_ID={}", creds.access_key_id),
                format!(
                    "RIFFDB_S3_SECRET_ACCESS_KEY={}",
                    creds.secret_access_key.as_str()
                ),
                "riffdb-operator".to_owned(),
                "backup-sync-agent".to_owned(),
                "upload".to_owned(),
                "--backup-root".to_owned(),
                backup_root,
                "--backup-name".to_owned(),
                backup_name.to_owned(),
                "--bucket".to_owned(),
                spec.bucket.clone(),
                "--prefix".to_owned(),
                spec.prefix.clone(),
                "--endpoint".to_owned(),
                spec.endpoint.clone(),
                "--region".to_owned(),
                spec.region.clone(),
            ];
            if spec.force_path_style {
                cmd.push("--force-path-style".to_owned());
            }
            if spec.allow_insecure_http {
                cmd.push("--allow-insecure-http".to_owned());
            }
            let out = self
                .store
                .exec_in_pod(&self.namespace, &self.pod_name, "backup-sync-agent", cmd)
                .await?;
            if out.exit_code != 0 {
                return Err(PortError::Transient(format!(
                    "backup-sync-agent upload exited with code {}: {}",
                    out.exit_code,
                    out.stderr.trim()
                )));
            }
            let parsed: SyncAgentUploadReceipt =
                serde_json::from_str(out.stdout.trim()).map_err(|err| {
                    PortError::Transient(format!(
                        "backup-sync-agent returned malformed upload receipt: {err}"
                    ))
                })?;
            Ok(UploadedBackupReceipt {
                manifest_sha256: parsed.manifest_sha256,
                object_store_uri: parsed.object_store_uri,
            })
        })
    }

    fn download_backup<'a>(
        &'a self,
        _spec: &'a ObjectStoreSpec,
        _creds: &'a S3Credentials,
        _backup_name: &'a str,
        _expected_manifest_sha256: Option<&'a str>,
        _destination_dir: &'a Path,
    ) -> PortFuture<'a, String> {
        Box::pin(async move {
            Err(PortError::Permanent(
                "read-only backup-sync-agent sidecar never writes into backup_root".to_owned(),
            ))
        })
    }

    fn delete_backup<'a>(
        &'a self,
        _spec: &'a ObjectStoreSpec,
        _creds: &'a S3Credentials,
        _backup_name: &'a str,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move { Ok(()) })
    }
}

async fn serve_health_probes(listener: TcpListener, ready: Arc<AtomicBool>) {
    while let Ok((mut stream, _addr)) = listener.accept().await {
        let is_ready = ready.load(Ordering::SeqCst);
        tokio::spawn(async move {
            let mut req_buf = [0u8; 4096];
            let Ok(n) = stream.read(&mut req_buf).await else {
                return;
            };
            let request_line = std::str::from_utf8(&req_buf[..n])
                .unwrap_or("")
                .lines()
                .next()
                .unwrap_or("");
            let response = if request_line.starts_with("GET /healthz ") {
                "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok"
            } else if request_line.starts_with("GET /readyz ") {
                if is_ready {
                    "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nready"
                } else {
                    "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 11\r\nConnection: close\r\n\r\nnot-ready\r\n"
                }
            } else {
                "HTTP/1.1 404 Not Found\r\nContent-Length: 9\r\nConnection: close\r\n\r\nnot found"
            };
            let _ = stream.write_all(response.as_bytes()).await;
            let _ = stream.shutdown().await;
        });
    }
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = match signal(SignalKind::terminate()) {
            Ok(s) => s,
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
                return;
            }
        };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
