//! Standalone multi-database pool reconciler (`RiffDBCluster` with
//! `spec.topology.mode == standalone`, `ADR-0063`, `ADR-0443` Decision 2).
//!
//! Manages one `Pod` + `data` PVC + `backups` PVC + online-reloaded `ConfigMap`
//! hosting `1..=512` `RiffDBDatabase` aliases with zero pod restarts on online
//! database add/remove and fail-closed rejection of immutable database edits.

use std::collections::BTreeMap;
use std::fmt;

use k8s_openapi::api::core::v1::{
    Capabilities, ConfigMap, ConfigMapVolumeSource, Container, ContainerPort, EmptyDirVolumeSource,
    ExecAction, KeyToPath, PersistentVolumeClaim, PersistentVolumeClaimSpec,
    PersistentVolumeClaimVolumeSource, Pod, PodSecurityContext, PodSpec, Probe,
    ProjectedVolumeSource, ResourceRequirements, SecretProjection, SecretVolumeSource,
    SecurityContext, Service, ServicePort, ServiceSpec, Volume, VolumeMount, VolumeProjection,
};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;

use crate::config_render::{
    ANNOTATION_DB_FINGERPRINTS, ConfigRenderError, render_standalone_config,
};
use crate::crd::{
    ClusterMode, ClusterPhase, ImageSpec, InstanceRole, InstanceStatus, RiffDBCluster,
    RiffDBClusterSpec, RiffDBClusterStatus, RiffDBDatabase, RiffDBDatabaseSpec,
};
use crate::ports::{Clock, KubeStore, PortError};
use crate::reconcile::endpoints::{followers_service_name, primary_service_name};
use crate::reconcile::make_condition;
use crate::reconcile::network::reconcile_standalone_network;
use crate::tls::{
    KEY_APP_CA_CERT, KEY_CAPABILITY_KEYS, KEY_IDEMPOTENCY_KEYS, KEY_SERVER_CHAIN, KEY_SERVER_KEY,
    TlsReconcileError, cluster_labels, reconcile_digest_keys, reconcile_instance_tls,
};
use crate::validation::parse_storage_quantity_bytes;

/// Default container user/group ID matching `release/container/Dockerfile`.
pub const RIFFDB_UID_GID: i64 = 65_532;

/// Builds the least-privilege non-root loopback `bootstrap-agent` sidecar container
/// used when any attached database configures `bootstrap.mode = initAgent` (`ADR-0445` Decision 4).
pub(crate) fn build_bootstrap_agent_container(
    spec: &RiffDBClusterSpec,
    fallback_image_ref: &str,
) -> Container {
    let agent_image = spec
        .backup_sync
        .image
        .as_ref()
        .map_or_else(|| fallback_image_ref.to_owned(), format_image_ref);
    Container {
        name: "bootstrap-agent".to_owned(),
        image: Some(agent_image),
        image_pull_policy: Some(spec.image.pull_policy.clone()),
        command: Some(vec![
            "riffdb-operator".to_owned(),
            "bootstrap-agent".to_owned(),
            "--port".to_owned(),
            spec.listener.port.to_string(),
            "--audience".to_owned(),
            spec.listener.audience.clone(),
            "--trust-root".to_owned(),
            "/run/riffdb-protected/riffdb-ca.pem".to_owned(),
            "--data-dir".to_owned(),
            "/var/lib/riffdb/data".to_owned(),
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
        volume_mounts: Some(vec![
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
        ]),
        ..Container::default()
    }
}

/// Primary container name inside managed RiffDB pods.
pub const CONTAINER_RIFFDBD: &str = "riffdbd";

/// Secret key holding the edge-to-pod mTLS client CA PEM inside `listener.clientCaSecretRef`.
pub const KEY_CLIENT_CA_CERT: &str = "client-ca.pem";

/// Ensures an RWO PVC exists and enforces monotonic storage expansion (`ADR-0445` Decision 3).
///
/// Fails closed if `desired_size` is strictly smaller than the PVC's existing storage request.
pub(crate) async fn reconcile_rwo_pvc(
    store: &dyn KubeStore,
    namespace: &str,
    cluster_name: &str,
    pvc_name: &str,
    desired_size: &str,
    storage_class_name: Option<&str>,
) -> Result<(), String> {
    let desired_bytes = parse_storage_quantity_bytes(desired_size)?;
    match store
        .get_pvc(namespace, pvc_name)
        .await
        .map_err(|err| err.to_string())?
    {
        None => {
            store
                .create_pvc(
                    namespace,
                    build_rwo_pvc(
                        namespace,
                        cluster_name,
                        pvc_name,
                        desired_size,
                        storage_class_name,
                    ),
                )
                .await
                .map_err(|err| err.to_string())?;
            Ok(())
        }
        Some(existing) => {
            let current_raw = existing
                .spec
                .as_ref()
                .and_then(|s| s.resources.as_ref())
                .and_then(|r| r.requests.as_ref())
                .and_then(|reqs| reqs.get("storage"))
                .map(|q| q.0.as_str())
                .unwrap_or(desired_size);
            let current_bytes = parse_storage_quantity_bytes(current_raw)?;
            if desired_bytes < current_bytes {
                return Err(format!(
                    "PVC shrink refused for '{pvc_name}': requested {desired_size} ({desired_bytes} B) < existing {current_raw} ({current_bytes} B)"
                ));
            }
            if desired_bytes > current_bytes {
                store
                    .patch_pvc_size(namespace, pvc_name, desired_size)
                    .await
                    .map_err(|err| err.to_string())?;
            }
            Ok(())
        }
    }
}

/// Errors emitted while reconciling a standalone `RiffDBCluster`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StandaloneReconcileError {
    /// Spec failed validation before touching any Kubernetes object.
    Validation(String),
    /// TLS or digest-key provisioning failed.
    Tls(TlsReconcileError),
    /// Multi-database ConfigMap rendering or immutable-field guard failed.
    Config(ConfigRenderError),
    /// Kubernetes API error.
    Port(PortError),
}

impl fmt::Display for StandaloneReconcileError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Validation(msg) => write!(formatter, "validation failed: {msg}"),
            Self::Tls(err) => err.fmt(formatter),
            Self::Config(err) => err.fmt(formatter),
            Self::Port(err) => err.fmt(formatter),
        }
    }
}

impl std::error::Error for StandaloneReconcileError {}

impl From<TlsReconcileError> for StandaloneReconcileError {
    fn from(err: TlsReconcileError) -> Self {
        Self::Tls(err)
    }
}

impl From<ConfigRenderError> for StandaloneReconcileError {
    fn from(err: ConfigRenderError) -> Self {
        Self::Config(err)
    }
}

impl From<PortError> for StandaloneReconcileError {
    fn from(err: PortError) -> Self {
        Self::Port(err)
    }
}

/// Canonical ConfigMap name for a standalone cluster.
#[must_use]
pub fn cluster_config_map_name(cluster_name: &str) -> String {
    format!("{cluster_name}-config")
}

/// Canonical instance name for sequence `seq` (`<cluster>-<seq>`).
#[must_use]
pub fn instance_name_for_sequence(cluster_name: &str, sequence: u64) -> String {
    format!("{cluster_name}-{sequence}")
}

/// Canonical data PVC name for one instance.
#[must_use]
pub fn data_pvc_name(instance_name: &str) -> String {
    format!("{instance_name}-data")
}

/// Canonical backups PVC name for one instance (never shared across members).
#[must_use]
pub fn backups_pvc_name(instance_name: &str) -> String {
    format!("{instance_name}-backups")
}

/// Reconciles one standalone multi-database `RiffDBCluster` and its attached `RiffDBDatabase`s.
pub async fn reconcile_standalone_cluster(
    store: &dyn KubeStore,
    clock: &dyn Clock,
    cluster: &RiffDBCluster,
    databases: &[RiffDBDatabase],
) -> Result<RiffDBClusterStatus, StandaloneReconcileError> {
    let namespace = cluster.metadata.namespace.as_deref().unwrap_or("default");
    let cluster_name = cluster.metadata.name.as_deref().ok_or_else(|| {
        StandaloneReconcileError::Validation("cluster missing metadata.name".to_owned())
    })?;
    let observed_gen = cluster.metadata.generation;

    if cluster.spec.topology.mode != ClusterMode::Standalone {
        return Err(StandaloneReconcileError::Validation(
            "reconcile_standalone_cluster requires topology.mode=standalone".to_owned(),
        ));
    }
    cluster
        .spec
        .validate()
        .map_err(|err| StandaloneReconcileError::Validation(err.to_string()))?;

    // Validate each database bound to this cluster before mutating ConfigMap.
    let mut db_specs: Vec<&RiffDBDatabaseSpec> = Vec::with_capacity(databases.len());
    let mut extra_sans: Vec<String> = Vec::new();
    for db in databases {
        db.spec
            .validate()
            .map_err(|err| StandaloneReconcileError::Validation(err.to_string()))?;
        db.spec
            .validate_for_cluster_mode(ClusterMode::Standalone)
            .map_err(|err| StandaloneReconcileError::Validation(err.to_string()))?;
        db_specs.push(&db.spec);
        if let Some(db_cr_name) = db.metadata.name.as_deref() {
            extra_sans.push(format!(
                "{}.{namespace}.svc",
                primary_service_name(db_cr_name)
            ));
            extra_sans.push(format!(
                "{}.{namespace}.svc",
                followers_service_name(db_cr_name)
            ));
        }
    }

    let instance_seq = cluster
        .status
        .as_ref()
        .map(|s| s.next_instance_sequence)
        .filter(|seq| *seq >= 1)
        .unwrap_or(1);
    let instance_name = instance_name_for_sequence(cluster_name, instance_seq);
    let member_dns = format!("{instance_name}.{cluster_name}-members.{namespace}.svc");

    // 1. Reconcile digest keys Secret (creates once or rotates if spec.security.keyRotation.enabled).
    let _ = reconcile_digest_keys(store, clock, namespace, cluster_name, &cluster.spec).await?;

    // 2. Reconcile TLS (App CA + multi-SAN server leaf covering cluster + per-DB Service names).
    let tls = reconcile_instance_tls(
        store,
        clock,
        namespace,
        cluster_name,
        &cluster.spec,
        &instance_name,
        &member_dns,
        &extra_sans,
    )
    .await?;

    // 3. Reconcile ConfigMap with immutable-field drift guard (online reload on add/remove).
    let cm_name = cluster_config_map_name(cluster_name);
    let previous_fps = store
        .get_config_map(namespace, &cm_name)
        .await?
        .and_then(|cm| cm.metadata.annotations)
        .and_then(|ann| ann.get(ANNOTATION_DB_FINGERPRINTS).cloned())
        .and_then(|raw| serde_json::from_str::<BTreeMap<String, String>>(&raw).ok());

    let rendered = match render_standalone_config(
        namespace,
        cluster_name,
        &cluster.spec,
        &db_specs,
        previous_fps.as_ref(),
    ) {
        Ok(cfg) => cfg,
        Err(err) => {
            let mut failed_status = cluster.status.clone().unwrap_or_default();
            failed_status.phase = ClusterPhase::Degraded;
            failed_status.observed_generation = observed_gen;
            failed_status.next_instance_sequence = instance_seq;
            failed_status.conditions = vec![make_condition(
                clock,
                "ConfigurationAccepted",
                false,
                "ConfigurationRejected",
                err.to_string(),
                observed_gen,
            )];
            store
                .patch_cluster_status(namespace, cluster_name, failed_status)
                .await?;
            return Err(StandaloneReconcileError::Config(err));
        }
    };

    let config_map = ConfigMap {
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
    store.upsert_config_map(namespace, config_map).await?;

    // 4. Ensure per-instance RWO PVCs (`data` and `backups` strictly separated) with monotonic expansion.
    let data_pvc = data_pvc_name(&instance_name);
    if let Err(msg) = reconcile_rwo_pvc(
        store,
        namespace,
        cluster_name,
        &data_pvc,
        &cluster.spec.storage.data.size,
        cluster.spec.storage.data.storage_class_name.as_deref(),
    )
    .await
    {
        return Err(StandaloneReconcileError::Validation(msg));
    }
    let backups_pvc = backups_pvc_name(&instance_name);
    if let Err(msg) = reconcile_rwo_pvc(
        store,
        namespace,
        cluster_name,
        &backups_pvc,
        &cluster.spec.storage.backups.size,
        cluster.spec.storage.backups.storage_class_name.as_deref(),
    )
    .await
    {
        return Err(StandaloneReconcileError::Validation(msg));
    }

    // 5. Ensure cluster Service (`<cluster>.<ns>.svc`) and strict Ingress + Egress NetworkPolicy.
    store
        .upsert_service(
            namespace,
            build_cluster_service(namespace, cluster_name, &cluster.spec),
        )
        .await?;
    reconcile_standalone_network(store, namespace, cluster_name, &cluster.spec).await?;

    let enable_init_agent = databases
        .iter()
        .any(|db| db.spec.bootstrap.mode == crate::crd::DatabaseBootstrapMode::InitAgent);
    // 6. Ensure bare Pod `<cluster>-1` exists (never overwritten silently on ConfigMap online reload).
    let image_ref = format_image_ref(&cluster.spec.image);
    let existing_pod = store.get_pod(namespace, &instance_name).await?;
    let (pod_phase, pod_ready) = match existing_pod {
        Some(pod) => {
            let phase = pod
                .status
                .as_ref()
                .and_then(|s| s.phase.clone())
                .unwrap_or_else(|| "Pending".to_owned());
            let ready = pod_is_ready(&pod);
            (phase, ready)
        }
        None => {
            let pod = build_standalone_pod(
                namespace,
                cluster_name,
                &cluster.spec,
                &instance_name,
                &cm_name,
                &tls.app_tls_secret,
                &data_pvc,
                &backups_pvc,
                &image_ref,
                enable_init_agent,
            );
            store.create_pod(namespace, pod).await?;
            ("Pending".to_owned(), false)
        }
    };

    let phase = if pod_ready {
        ClusterPhase::Ready
    } else {
        ClusterPhase::Bootstrapping
    };

    let status = RiffDBClusterStatus {
        phase,
        observed_generation: observed_gen,
        cluster_id: None,
        cluster_ids_by_database: BTreeMap::new(),
        designated_primary_instance: Some(instance_name.clone()),
        designated_primary_by_database: BTreeMap::new(),
        next_instance_sequence: instance_seq,
        in_flight_cluster_request_id: None,
        in_flight_cluster_request_ids_by_database: BTreeMap::new(),
        instances: vec![InstanceStatus {
            name: instance_name,
            sequence: instance_seq,
            pod_phase,
            ready: pod_ready,
            role: if pod_ready {
                InstanceRole::Primary
            } else {
                InstanceRole::Initializing
            },
            node_id: None,
            node_ids_by_database: BTreeMap::new(),
            roles_by_database: BTreeMap::new(),
            tls_identity: member_dns,
            running_image: image_ref,
        }],
        conditions: vec![
            make_condition(
                clock,
                "Ready",
                pod_ready,
                if pod_ready {
                    "StandaloneReady"
                } else {
                    "PodStarting"
                },
                if pod_ready {
                    format!("standalone pool ready with {} database(s)", databases.len())
                } else {
                    "waiting for standalone riffdbd pod readiness".to_owned()
                },
                observed_gen,
            ),
            make_condition(
                clock,
                "ConfigurationAccepted",
                true,
                "ConfigMapSynced",
                format!("reconciled {} database alias(es)", databases.len()),
                observed_gen,
            ),
            make_condition(
                clock,
                "CertificatesReady",
                !tls.app_ca_cert_pem.is_empty(),
                "TlsProvisioned",
                "application TLS secrets verified".to_owned(),
                observed_gen,
            ),
        ],
    };

    store
        .patch_cluster_status(namespace, cluster_name, status.clone())
        .await?;
    Ok(status)
}

/// Formats an immutable container image reference from `ImageSpec`.
#[must_use]
pub fn format_image_ref(image: &ImageSpec) -> String {
    match (image.tag.as_deref(), image.digest.as_deref()) {
        (Some(tag), Some(digest)) => format!("{}:{tag}@{digest}", image.repository),
        (Some(tag), None) => format!("{}:{tag}", image.repository),
        (None, Some(digest)) => format!("{}@{digest}", image.repository),
        (None, None) => image.repository.clone(),
    }
}

/// Extracts whether a Pod has `Ready=True`.
#[must_use]
pub fn pod_is_ready(pod: &Pod) -> bool {
    pod.status
        .as_ref()
        .and_then(|s| s.conditions.as_ref())
        .is_some_and(|conds| {
            conds
                .iter()
                .any(|c| c.type_ == "Ready" && c.status == "True")
        })
}

fn build_rwo_pvc(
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

fn build_cluster_service(namespace: &str, cluster_name: &str, spec: &RiffDBClusterSpec) -> Service {
    let mut selector = BTreeMap::new();
    selector.insert("riffdb.dev/cluster".to_owned(), cluster_name.to_owned());
    selector.insert(
        "app.kubernetes.io/component".to_owned(),
        "server".to_owned(),
    );

    let mut ports = vec![ServicePort {
        name: Some("grpc-tls".to_owned()),
        port: i32::from(spec.listener.port),
        protocol: Some("TCP".to_owned()),
        target_port: Some(IntOrString::String("grpc-tls".to_owned())),
        ..ServicePort::default()
    }];
    if let Some(http) = spec.listener.http.as_ref().filter(|l| l.enabled) {
        ports.push(ServicePort {
            name: Some("http-tls".to_owned()),
            port: i32::from(http.port),
            protocol: Some("TCP".to_owned()),
            target_port: Some(IntOrString::String("http-tls".to_owned())),
            ..ServicePort::default()
        });
    }
    if let Some(mcp) = spec.listener.mcp.as_ref().filter(|l| l.enabled) {
        ports.push(ServicePort {
            name: Some("mcp-tls".to_owned()),
            port: i32::from(mcp.port),
            protocol: Some("TCP".to_owned()),
            target_port: Some(IntOrString::String("mcp-tls".to_owned())),
            ..ServicePort::default()
        });
    }

    Service {
        metadata: ObjectMeta {
            name: Some(cluster_name.to_owned()),
            namespace: Some(namespace.to_owned()),
            labels: Some(cluster_labels(cluster_name, "service")),
            ..ObjectMeta::default()
        },
        spec: Some(ServiceSpec {
            publish_not_ready_addresses: Some(true),
            selector: Some(selector),
            ports: Some(ports),
            ..ServiceSpec::default()
        }),
        ..Service::default()
    }
}

#[allow(clippy::too_many_arguments)]
fn build_standalone_pod(
    namespace: &str,
    cluster_name: &str,
    spec: &RiffDBClusterSpec,
    instance_name: &str,
    config_map_name: &str,
    app_tls_secret: &str,
    data_pvc: &str,
    backups_pvc: &str,
    image_ref: &str,
    enable_init_agent: bool,
) -> Pod {
    let mut labels = cluster_labels(cluster_name, "server");
    labels.insert("riffdb.dev/instance".to_owned(), instance_name.to_owned());

    let mut requests = BTreeMap::from([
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
    let _ = &mut requests;

    let init_container = Container {
        name: "protect-server-secrets".to_owned(),
        image: Some(image_ref.to_owned()),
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

    let mut container_ports = vec![ContainerPort {
        name: Some("grpc-tls".to_owned()),
        container_port: i32::from(spec.listener.port),
        protocol: Some("TCP".to_owned()),
        ..ContainerPort::default()
    }];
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
        image: Some(image_ref.to_owned()),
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
            .map_or_else(|| image_ref.to_owned(), format_image_ref);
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
                // Strictly read-only: backup-sync-agent never mutates backup_root or .maintenance/
                read_only: Some(true),
                ..VolumeMount::default()
            }]),
            ..Container::default()
        });
    }
    if enable_init_agent {
        containers.push(build_bootstrap_agent_container(spec, image_ref));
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

    let volumes = vec![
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
    ];

    // Keep unused SecretVolumeSource out of imports.
    let _ = std::marker::PhantomData::<SecretVolumeSource>;

    Pod {
        metadata: ObjectMeta {
            name: Some(instance_name.to_owned()),
            namespace: Some(namespace.to_owned()),
            labels: Some(labels),
            ..ObjectMeta::default()
        },
        spec: Some(PodSpec {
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
            volumes: Some(volumes),
            ..PodSpec::default()
        }),
        ..Pod::default()
    }
}
