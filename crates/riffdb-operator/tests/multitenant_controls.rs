//! Public-boundary integration tests for `ADR-0445` Decision 3 (`WP-1056`):
//! Operator multi-tenant quotas, compact extents, mTLS `clientCaSecretRef`,
//! HTTP/MCP listeners, strict Ingress+Egress `NetworkPolicy`, `suspended`
//! traffic withdrawal, and monotonic PVC expansion.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use k8s_openapi::api::core::v1::{ConfigMap, PersistentVolumeClaim, Pod, Secret, Service};
use k8s_openapi::api::discovery::v1::EndpointSlice;
use k8s_openapi::api::networking::v1::NetworkPolicy;
use k8s_openapi::api::policy::v1::PodDisruptionBudget;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use riffdb_operator::crd::cluster::{
    AuxiliaryDirectTlsListenerSpec, BackupSyncSpec, ClusterMode, ClusterNetworkSpec,
    ClusterReplicationPolicySpec, ClusterTlsSpec, ClusterTopologySpec, DigestKeysSpec, ImageSpec,
    ListenerBoundsSpec, ListenerSpec, MaintenanceSpec, NetworkEgressRuleSpec,
    NetworkPolicyPeerSpec, ResourceRequirementsSpec, RiffDBCluster, RiffDBClusterSpec,
    RiffDBClusterStatus, StorageSpec, TelemetrySpec, UpgradeSpec, VolumeClaimSpec,
};
use riffdb_operator::crd::database::{
    ClusterReference, CredentialRotationSpec, DatabaseBootstrapMode, DatabaseBootstrapSpec,
    DatabaseLimitsSpec, DatabaseOutboxSpec, DeprovisionPolicy, JournalExtentProfileSpec,
    RiffDBDatabase, RiffDBDatabaseSpec, RiffDBDatabaseStatus,
};
use riffdb_operator::crd::{
    RiffDBBackup, RiffDBBackupStatus, RiffDBRestoreStatus, RiffDBScheduledBackupStatus,
};
use riffdb_operator::ports::{
    Clock, ClusterPolicyView, ClusterRpcOutcome, DatabaseHealthSnapshot, ExecOutput, KubeStore,
    MaintenanceOpOutcome, PortError, PortFuture, RiffDbAdminPort, RiffDbDialTarget,
    RotatedOperatorCredential,
};
use riffdb_operator::reconcile::database::reconcile_database;
use riffdb_operator::reconcile::endpoints::{EndpointBackend, primary_service_name};
use riffdb_operator::reconcile::standalone::{
    KEY_CLIENT_CA_CERT, StandaloneReconcileError, backups_pvc_name, cluster_config_map_name,
    data_pvc_name, reconcile_standalone_cluster,
};
use serde_json::Value;

struct FakeClock(AtomicU64);

impl FakeClock {
    fn new(secs: u64) -> Self {
        Self(AtomicU64::new(secs))
    }
}

impl Clock for FakeClock {
    fn now_unix_seconds(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

type Key = (String, String);

#[derive(Default)]
struct InMemoryKubeStore {
    secrets: Mutex<BTreeMap<Key, Secret>>,
    config_maps: Mutex<BTreeMap<Key, ConfigMap>>,
    pods: Mutex<BTreeMap<Key, Pod>>,
    pvcs: Mutex<BTreeMap<Key, PersistentVolumeClaim>>,
    services: Mutex<BTreeMap<Key, Service>>,
    endpoint_slices: Mutex<BTreeMap<Key, EndpointSlice>>,
    network_policies: Mutex<BTreeMap<Key, NetworkPolicy>>,
    pdbs: Mutex<BTreeMap<Key, PodDisruptionBudget>>,
    cluster_statuses: Mutex<BTreeMap<Key, RiffDBClusterStatus>>,
    database_statuses: Mutex<BTreeMap<Key, RiffDBDatabaseStatus>>,
}

impl InMemoryKubeStore {
    async fn get_network_policy(
        &self,
        ns: &str,
        name: &str,
    ) -> Result<Option<NetworkPolicy>, PortError> {
        Ok(self
            .network_policies
            .lock()
            .unwrap()
            .get(&(ns.to_owned(), name.to_owned()))
            .cloned())
    }

    async fn get_endpoint_slice(
        &self,
        ns: &str,
        name: &str,
    ) -> Result<Option<EndpointSlice>, PortError> {
        Ok(self
            .endpoint_slices
            .lock()
            .unwrap()
            .get(&(ns.to_owned(), name.to_owned()))
            .cloned())
    }
}

impl KubeStore for InMemoryKubeStore {
    fn get_secret<'a>(&'a self, ns: &'a str, name: &'a str) -> PortFuture<'a, Option<Secret>> {
        Box::pin(async move {
            Ok(self
                .secrets
                .lock()
                .unwrap()
                .get(&(ns.to_owned(), name.to_owned()))
                .cloned())
        })
    }

    fn upsert_secret<'a>(&'a self, ns: &'a str, secret: Secret) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let name = secret.metadata.name.clone().unwrap_or_default();
            self.secrets
                .lock()
                .unwrap()
                .insert((ns.to_owned(), name), secret);
            Ok(())
        })
    }

    fn get_config_map<'a>(
        &'a self,
        ns: &'a str,
        name: &'a str,
    ) -> PortFuture<'a, Option<ConfigMap>> {
        Box::pin(async move {
            Ok(self
                .config_maps
                .lock()
                .unwrap()
                .get(&(ns.to_owned(), name.to_owned()))
                .cloned())
        })
    }

    fn upsert_config_map<'a>(&'a self, ns: &'a str, cm: ConfigMap) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let name = cm.metadata.name.clone().unwrap_or_default();
            self.config_maps
                .lock()
                .unwrap()
                .insert((ns.to_owned(), name), cm);
            Ok(())
        })
    }

    fn get_pod<'a>(&'a self, ns: &'a str, name: &'a str) -> PortFuture<'a, Option<Pod>> {
        Box::pin(async move {
            Ok(self
                .pods
                .lock()
                .unwrap()
                .get(&(ns.to_owned(), name.to_owned()))
                .cloned())
        })
    }

    fn create_pod<'a>(&'a self, ns: &'a str, pod: Pod) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let name = pod.metadata.name.clone().unwrap_or_default();
            self.pods.lock().unwrap().insert((ns.to_owned(), name), pod);
            Ok(())
        })
    }

    fn delete_pod<'a>(&'a self, ns: &'a str, name: &'a str) -> PortFuture<'a, ()> {
        Box::pin(async move {
            self.pods
                .lock()
                .unwrap()
                .remove(&(ns.to_owned(), name.to_owned()));
            Ok(())
        })
    }

    fn get_pvc<'a>(
        &'a self,
        ns: &'a str,
        name: &'a str,
    ) -> PortFuture<'a, Option<PersistentVolumeClaim>> {
        Box::pin(async move {
            Ok(self
                .pvcs
                .lock()
                .unwrap()
                .get(&(ns.to_owned(), name.to_owned()))
                .cloned())
        })
    }

    fn create_pvc<'a>(&'a self, ns: &'a str, pvc: PersistentVolumeClaim) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let name = pvc.metadata.name.clone().unwrap_or_default();
            self.pvcs.lock().unwrap().insert((ns.to_owned(), name), pvc);
            Ok(())
        })
    }

    fn patch_pvc_size<'a>(
        &'a self,
        ns: &'a str,
        name: &'a str,
        size: &'a str,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let mut guard = self.pvcs.lock().unwrap();
            let pvc = guard
                .get_mut(&(ns.to_owned(), name.to_owned()))
                .ok_or_else(|| PortError::NotFound(format!("PVC {ns}/{name} not found")))?;
            if let Some(spec) = pvc.spec.as_mut()
                && let Some(resources) = spec.resources.as_mut()
                && let Some(requests) = resources.requests.as_mut()
            {
                requests.insert(
                    "storage".to_owned(),
                    k8s_openapi::apimachinery::pkg::api::resource::Quantity(size.to_owned()),
                );
            }
            Ok(())
        })
    }

    fn upsert_service<'a>(&'a self, ns: &'a str, service: Service) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let name = service.metadata.name.clone().unwrap_or_default();
            self.services
                .lock()
                .unwrap()
                .insert((ns.to_owned(), name), service);
            Ok(())
        })
    }

    fn upsert_endpoint_slice<'a>(
        &'a self,
        ns: &'a str,
        slice: EndpointSlice,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let name = slice.metadata.name.clone().unwrap_or_default();
            self.endpoint_slices
                .lock()
                .unwrap()
                .insert((ns.to_owned(), name), slice);
            Ok(())
        })
    }

    fn upsert_network_policy<'a>(
        &'a self,
        ns: &'a str,
        policy: NetworkPolicy,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let name = policy.metadata.name.clone().unwrap_or_default();
            self.network_policies
                .lock()
                .unwrap()
                .insert((ns.to_owned(), name), policy);
            Ok(())
        })
    }

    fn upsert_pdb<'a>(&'a self, ns: &'a str, pdb: PodDisruptionBudget) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let name = pdb.metadata.name.clone().unwrap_or_default();
            self.pdbs.lock().unwrap().insert((ns.to_owned(), name), pdb);
            Ok(())
        })
    }

    fn upsert_cert_manager_certificate<'a>(
        &'a self,
        _ns: &'a str,
        _name: &'a str,
        _cert: Value,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move { Ok(()) })
    }

    fn exec_in_pod<'a>(
        &'a self,
        _ns: &'a str,
        _pod: &'a str,
        _container: &'a str,
        _command: Vec<String>,
    ) -> PortFuture<'a, ExecOutput> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }

    fn patch_cluster_status<'a>(
        &'a self,
        ns: &'a str,
        name: &'a str,
        status: RiffDBClusterStatus,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move {
            self.cluster_statuses
                .lock()
                .unwrap()
                .insert((ns.to_owned(), name.to_owned()), status);
            Ok(())
        })
    }

    fn patch_database_status<'a>(
        &'a self,
        ns: &'a str,
        name: &'a str,
        status: RiffDBDatabaseStatus,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move {
            self.database_statuses
                .lock()
                .unwrap()
                .insert((ns.to_owned(), name.to_owned()), status);
            Ok(())
        })
    }

    fn patch_backup_status<'a>(
        &'a self,
        _ns: &'a str,
        _name: &'a str,
        _status: RiffDBBackupStatus,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move { Ok(()) })
    }

    fn patch_restore_status<'a>(
        &'a self,
        _ns: &'a str,
        _name: &'a str,
        _status: RiffDBRestoreStatus,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move { Ok(()) })
    }

    fn patch_scheduled_backup_status<'a>(
        &'a self,
        _ns: &'a str,
        _name: &'a str,
        _status: RiffDBScheduledBackupStatus,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move { Ok(()) })
    }

    fn create_backup<'a>(&'a self, _ns: &'a str, _backup: RiffDBBackup) -> PortFuture<'a, ()> {
        Box::pin(async move { Ok(()) })
    }

    fn delete_backup<'a>(&'a self, _ns: &'a str, _name: &'a str) -> PortFuture<'a, ()> {
        Box::pin(async move { Ok(()) })
    }
}

#[derive(Default)]
struct MockRiffDbAdmin;

impl RiffDbAdminPort for MockRiffDbAdmin {
    fn authenticated_health<'a>(
        &'a self,
        _target: &'a RiffDbDialTarget,
    ) -> PortFuture<'a, DatabaseHealthSnapshot> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }

    fn rotate_operator_capability<'a>(
        &'a self,
        _target: &'a RiffDbDialTarget,
        _predecessor: &'a str,
        _audience: &'a str,
        _lifetime: u64,
    ) -> PortFuture<'a, RotatedOperatorCredential> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }

    fn revoke_replaced_capability<'a>(
        &'a self,
        _target: &'a RiffDbDialTarget,
        _cap_id: &'a str,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move { Ok(()) })
    }

    fn mint_replication_capability<'a>(
        &'a self,
        _target: &'a RiffDbDialTarget,
        _audience: &'a str,
        _lifetime: u64,
    ) -> PortFuture<'a, zeroize::Zeroizing<String>> {
        Box::pin(async move { Ok(zeroize::Zeroizing::new("tok".to_owned())) })
    }

    fn get_cluster_status<'a>(
        &'a self,
        _target: &'a RiffDbDialTarget,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }

    fn cluster_initialize<'a>(
        &'a self,
        _target: &'a RiffDbDialTarget,
        _request_id: &'a [u8; 16],
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }

    fn cluster_add_learner<'a>(
        &'a self,
        _target: &'a RiffDbDialTarget,
        _request_id: &'a [u8; 16],
        _endpoint: &'a str,
        _tls_identity: &'a str,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }

    fn cluster_promote_learner<'a>(
        &'a self,
        _target: &'a RiffDbDialTarget,
        _request_id: &'a [u8; 16],
        _node_id: u64,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }

    fn cluster_replace_voter<'a>(
        &'a self,
        _target: &'a RiffDbDialTarget,
        _request_id: &'a [u8; 16],
        _voter_node_id: u64,
        _learner_node_id: u64,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }

    fn cluster_remove_member<'a>(
        &'a self,
        _target: &'a RiffDbDialTarget,
        _request_id: &'a [u8; 16],
        _node_id: u64,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }

    fn cluster_set_policy<'a>(
        &'a self,
        _target: &'a RiffDbDialTarget,
        _request_id: &'a [u8; 16],
        _policy: ClusterPolicyView,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }

    fn cluster_switchover<'a>(
        &'a self,
        _target: &'a RiffDbDialTarget,
        _request_id: &'a [u8; 16],
        _target_node_id: u64,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }

    fn create_offline_backup<'a>(
        &'a self,
        _target: &'a RiffDbDialTarget,
        _op_id: &'a [u8; 16],
        _backup_name: &'a str,
    ) -> PortFuture<'a, MaintenanceOpOutcome> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }

    fn retire_offline_backup<'a>(
        &'a self,
        _target: &'a RiffDbDialTarget,
        _op_id: &'a [u8; 16],
        _backup_name: &'a str,
    ) -> PortFuture<'a, MaintenanceOpOutcome> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }

    fn restore_offline_backup<'a>(
        &'a self,
        _target: &'a RiffDbDialTarget,
        _op_id: &'a [u8; 16],
        _backup_name: &'a str,
        _confirm_replace_nonempty: bool,
    ) -> PortFuture<'a, MaintenanceOpOutcome> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }

    fn restore_archived_backup<'a>(
        &'a self,
        _target: &'a RiffDbDialTarget,
        _op_id: &'a [u8; 16],
        _backup_name: &'a str,
        _archive_name: &'a str,
        _stop_at_sequence: Option<u64>,
        _confirm_replace_nonempty: bool,
    ) -> PortFuture<'a, MaintenanceOpOutcome> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }

    fn get_offline_maintenance_operation<'a>(
        &'a self,
        _target: &'a RiffDbDialTarget,
        _op_id: &'a [u8; 16],
    ) -> PortFuture<'a, MaintenanceOpOutcome> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }
}

fn base_standalone_cluster(name: &str) -> RiffDBCluster {
    RiffDBCluster {
        metadata: ObjectMeta {
            name: Some(name.to_owned()),
            namespace: Some("hobby-pool".to_owned()),
            generation: Some(1),
            ..ObjectMeta::default()
        },
        spec: RiffDBClusterSpec {
            image: ImageSpec {
                repository: "ghcr.io/riffdb/riffdb".to_owned(),
                tag: Some("v0.3.0".to_owned()),
                digest: None,
                pull_policy: "IfNotPresent".to_owned(),
                pull_secrets: Vec::new(),
            },
            topology: ClusterTopologySpec {
                mode: ClusterMode::Standalone,
                voters: 1,
                learners: 0,
            },
            replication: ClusterReplicationPolicySpec::default(),
            listener: ListenerSpec {
                port: 7443,
                cluster_port: 7444,
                audience: "hobby-cluster".to_owned(),
                termination_grace_period_seconds: 25,
                bounds: ListenerBoundsSpec {
                    max_pre_auth_connections_per_peer: Some(8),
                    ..ListenerBoundsSpec::default()
                },
                client_ca_secret_ref: Some("edge-gateway-client-ca".to_owned()),
                http: Some(AuxiliaryDirectTlsListenerSpec {
                    enabled: true,
                    port: 8443,
                    allowed_origins: Vec::new(),
                }),
                mcp: Some(AuxiliaryDirectTlsListenerSpec {
                    enabled: true,
                    port: 8444,
                    allowed_origins: vec!["https://console.example.com".to_owned()],
                }),
            },
            tls: ClusterTlsSpec::default(),
            digest_keys: DigestKeysSpec {
                secret_ref: format!("{name}-digest-keys"),
                auto_generate: true,
            },
            storage: StorageSpec {
                data: VolumeClaimSpec {
                    size: "10Gi".to_owned(),
                    storage_class_name: Some("standard-rwo".to_owned()),
                },
                backups: VolumeClaimSpec {
                    size: "5Gi".to_owned(),
                    storage_class_name: Some("standard-rwo".to_owned()),
                },
            },
            resources: ResourceRequirementsSpec {
                cpu_request: "1".to_owned(),
                memory_request: "2Gi".to_owned(),
                memory_limit: "4Gi".to_owned(),
                cpu_limit: None,
            },
            backup_sync: BackupSyncSpec::default(),
            telemetry: TelemetrySpec::default(),
            upgrade: UpgradeSpec::default(),
            maintenance: MaintenanceSpec::default(),
            network: ClusterNetworkSpec {
                allowed_ingress_peers: vec![NetworkPolicyPeerSpec {
                    namespace_selector: BTreeMap::from([(
                        "kubernetes.io/metadata.name".to_owned(),
                        "edge-gateway".to_owned(),
                    )]),
                    pod_selector: BTreeMap::from([(
                        "app.kubernetes.io/name".to_owned(),
                        "riffdb-edge".to_owned(),
                    )]),
                    cidr: None,
                }],
                enforce_strict_egress: true,
                allowed_egress_rules: vec![NetworkEgressRuleSpec {
                    peer: NetworkPolicyPeerSpec {
                        cidr: Some("0.0.0.0/0".to_owned()),
                        ..NetworkPolicyPeerSpec::default()
                    },
                    ports: vec![443],
                }],
            },
            security: riffdb_operator::crd::cluster::ClusterSecuritySpec::default(),
        },
        status: None,
    }
}

fn tenant_database(cluster_name: &str, alias: &str) -> RiffDBDatabase {
    let k8s_safe = alias.replace('_', "-");
    RiffDBDatabase {
        metadata: ObjectMeta {
            name: Some(format!("{cluster_name}-{k8s_safe}")),
            namespace: Some("hobby-pool".to_owned()),
            generation: Some(1),
            ..ObjectMeta::default()
        },
        spec: RiffDBDatabaseSpec {
            cluster_ref: ClusterReference {
                name: cluster_name.to_owned(),
            },
            alias: alias.to_owned(),
            environment: "production".to_owned(),
            outbox: DatabaseOutboxSpec::default(),
            limits: DatabaseLimitsSpec {
                extent_profile: Some(JournalExtentProfileSpec::Compact),
                cache_profile: Some(riffdb_operator::crd::RedbCacheProfileSpec::Compact),
                max_storage_bytes: Some(536_870_912),
                max_write_rps: Some(25),
                write_burst: Some(50),
                max_read_rps: Some(100),
                read_burst: Some(200),
                max_blocking_operations: Some(8),
                blocking_worker_threads: Some(2),
                max_coordinator_capacity: Some(64),
                idle_hibernate_seconds: Some(300),
            },
            suspended: false,
            replication: None,
            archives: Vec::new(),
            bootstrap: DatabaseBootstrapSpec {
                mode: DatabaseBootstrapMode::External,
                operator_secret_name: format!("{k8s_safe}-operator"),
                readiness_secret_name: format!("{k8s_safe}-readiness"),
                from_backup: None,
                credential_rotation: CredentialRotationSpec::default(),
            },
            deprovision_policy: DeprovisionPolicy::Retain,
        },
        status: None,
    }
}

/// ADR-0445 Decision 3 (`WP-1056` public-boundary proof).
#[tokio::test]
async fn operator_reconciles_multitenant_quotas_mtls_network_policy_and_pvc_expansion() {
    let store = InMemoryKubeStore::default();
    let clock = FakeClock::new(1_750_000_000);
    let admin = MockRiffDbAdmin;

    let mut cluster = base_standalone_cluster("hobby-01");
    let mut db = tenant_database("hobby-01", "tenant_a");

    // 1. Reject specs attempting to allow link-local metadata IP 169.254.169.254.
    let mut bad_cluster = cluster.clone();
    bad_cluster
        .spec
        .network
        .allowed_egress_rules
        .push(NetworkEgressRuleSpec {
            peer: NetworkPolicyPeerSpec {
                cidr: Some("169.254.169.254/32".to_owned()),
                ..NetworkPolicyPeerSpec::default()
            },
            ports: vec![80],
        });
    let err = bad_cluster
        .spec
        .validate()
        .expect_err("link-local metadata CIDR must fail closed");
    assert!(
        err.issues()
            .iter()
            .any(|i| i.code == "forbidden_link_local_metadata_cidr")
    );

    // 2. Reconcile standalone cluster: verify limits, mTLS clientCa, HTTP/MCP, NetworkPolicy, and PVCs.
    let status = reconcile_standalone_cluster(&store, &clock, &cluster, &[db.clone()])
        .await
        .expect("reconcile standalone");
    cluster.status = Some(status);

    let cm = store
        .get_config_map("hobby-pool", &cluster_config_map_name("hobby-01"))
        .await
        .unwrap()
        .expect("configmap must exist");
    let toml = cm.data.as_ref().unwrap().get("riffdbd.toml").unwrap();
    for expected in [
        "client_ca_certificate = \"/run/riffdb-protected/client-ca.pem\"",
        "max_pre_auth_connections_per_peer = 8",
        "[server.http_listener]",
        "listen = \"0.0.0.0:8443\"",
        "[server.mcp_listener]",
        "listen = \"0.0.0.0:8444\"",
        "mcp_origins = [\"https://console.example.com\"]",
        "[databases.tenant_a.limits]",
        "extent_profile = \"compact\"",
        "cache_profile = \"compact\"",
        "max_storage_bytes = 536870912",
        "max_write_rps = 25",
        "write_burst = 50",
        "max_read_rps = 100",
        "read_burst = 200",
        "max_blocking_operations = 8",
        "blocking_worker_threads = 2",
        "max_coordinator_capacity = 64",
        "idle_hibernate_seconds = 300",
    ] {
        assert!(toml.contains(expected), "missing {expected:?} in:\n{toml}");
    }

    // Verify Pod mounts client-ca.pem and exposes grpc-tls, http-tls, and mcp-tls ports.
    let pod = store
        .get_pod("hobby-pool", "hobby-01-1")
        .await
        .unwrap()
        .expect("pod must exist");
    let pod_spec = pod.spec.as_ref().unwrap();
    let ports: Vec<i32> = pod_spec.containers[0]
        .ports
        .as_ref()
        .unwrap()
        .iter()
        .map(|p| p.container_port)
        .collect();
    assert_eq!(ports, vec![7443, 8443, 8444]);
    let has_client_ca_mount = pod_spec
        .volumes
        .as_ref()
        .unwrap()
        .iter()
        .filter_map(|v| v.projected.as_ref())
        .flat_map(|p| p.sources.as_deref().unwrap_or(&[]))
        .filter_map(|s| s.secret.as_ref())
        .any(|s| {
            s.name == "edge-gateway-client-ca"
                && s.items
                    .as_deref()
                    .unwrap_or(&[])
                    .iter()
                    .any(|item| item.path == KEY_CLIENT_CA_CERT)
        });
    assert!(has_client_ca_mount, "pod must project client-ca.pem");

    // Verify strict Ingress + Egress NetworkPolicy (restricts 7443/8443/8444 to edge-gateway,
    // enforces Egress, and excludes 169.254.0.0/16 on 0.0.0.0/0 egress).
    let np = store
        .get_network_policy("hobby-pool", "hobby-01-cluster")
        .await
        .unwrap()
        .expect("network policy must exist for standalone clusters too");
    let np_spec = np.spec.as_ref().unwrap();
    assert_eq!(
        np_spec.policy_types.as_deref(),
        Some(&["Ingress".to_owned(), "Egress".to_owned()][..])
    );
    let ingress_rule = &np_spec.ingress.as_ref().unwrap()[0];
    assert_eq!(ingress_rule.from.as_ref().unwrap().len(), 1);
    let egress_rules = np_spec.egress.as_ref().unwrap();
    let has_metadata_exclusion = egress_rules
        .iter()
        .flat_map(|r| r.to.as_deref().unwrap_or(&[]))
        .filter_map(|p| p.ip_block.as_ref())
        .any(|b| {
            b.cidr == "0.0.0.0/0"
                && b.except
                    .as_deref()
                    .unwrap_or(&[])
                    .iter()
                    .any(|e| e == "169.254.0.0/16")
        });
    assert!(
        has_metadata_exclusion,
        "0.0.0.0/0 egress rule must always exclude 169.254.0.0/16"
    );

    // 3. Soft-limit update online succeeds without tripping immutable drift!
    db.spec.limits.max_storage_bytes = Some(1_073_741_824);
    db.spec.limits.max_write_rps = Some(40);
    reconcile_standalone_cluster(&store, &clock, &cluster, &[db.clone()])
        .await
        .expect("soft-limit update must succeed online");
    let cm_updated = store
        .get_config_map("hobby-pool", &cluster_config_map_name("hobby-01"))
        .await
        .unwrap()
        .unwrap();
    assert!(
        cm_updated
            .data
            .as_ref()
            .unwrap()
            .get("riffdbd.toml")
            .unwrap()
            .contains("max_storage_bytes = 1073741824")
    );

    // Immutable extent_profile change fails closed!
    let mut bad_db = db.clone();
    bad_db.spec.limits.extent_profile = Some(JournalExtentProfileSpec::Standard);
    let drift_err = reconcile_standalone_cluster(&store, &clock, &cluster, &[bad_db])
        .await
        .expect_err("immutable extent_profile drift must fail closed");
    assert!(matches!(drift_err, StandaloneReconcileError::Config(_)));

    // Immutable cache_profile change also fails closed!
    let mut bad_cache_db = db.clone();
    bad_cache_db.spec.limits.cache_profile =
        Some(riffdb_operator::crd::RedbCacheProfileSpec::Standard);
    let cache_drift_err = reconcile_standalone_cluster(&store, &clock, &cluster, &[bad_cache_db])
        .await
        .expect_err("immutable cache_profile drift must fail closed");
    assert!(matches!(
        cache_drift_err,
        StandaloneReconcileError::Config(_)
    ));

    // 4. Suspended database withdraws public EndpointSlice addresses while preserving data.
    let backend = EndpointBackend {
        pod_ip: "10.0.0.15".to_owned(),
        pod_name: "hobby-01-1".to_owned(),
        ready: true,
    };
    let mut suspended_db = db.clone();
    suspended_db.spec.suspended = true;
    let susp_status = reconcile_database(
        &store,
        &admin,
        &clock,
        &cluster,
        &suspended_db,
        Some(&backend),
        &[],
    )
    .await
    .expect("reconcile suspended db");
    assert!(!susp_status.ready);
    assert!(
        susp_status
            .conditions
            .iter()
            .any(|c| c.type_ == "Suspended" && c.status == "True")
    );
    let primary_ep = store
        .get_endpoint_slice(
            "hobby-pool",
            &format!("{}-ep", primary_service_name("hobby-01-tenant-a")),
        )
        .await
        .unwrap()
        .expect("endpoint slice exists");
    assert!(
        primary_ep.endpoints.is_empty(),
        "suspended database must publish empty EndpointSlice addresses"
    );

    // 5. Monotonic PVC expansion (10Gi -> 20Gi, 5Gi -> 10Gi) succeeds; shrink (20Gi -> 8Gi) fails closed!
    cluster.spec.storage.data.size = "20Gi".to_owned();
    cluster.spec.storage.backups.size = "10Gi".to_owned();
    reconcile_standalone_cluster(&store, &clock, &cluster, &[db.clone()])
        .await
        .expect("monotonic PVC expansion must succeed");
    let data_pvc = store
        .get_pvc("hobby-pool", &data_pvc_name("hobby-01-1"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        data_pvc
            .spec
            .unwrap()
            .resources
            .unwrap()
            .requests
            .unwrap()
            .get("storage")
            .unwrap()
            .0,
        "20Gi"
    );
    let backups_pvc = store
        .get_pvc("hobby-pool", &backups_pvc_name("hobby-01-1"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        backups_pvc
            .spec
            .unwrap()
            .resources
            .unwrap()
            .requests
            .unwrap()
            .get("storage")
            .unwrap()
            .0,
        "10Gi"
    );

    cluster.spec.storage.data.size = "8Gi".to_owned();
    let shrink_err = reconcile_standalone_cluster(&store, &clock, &cluster, &[db])
        .await
        .expect_err("PVC shrink must fail closed");
    assert!(
        shrink_err.to_string().contains("PVC shrink refused"),
        "expected PVC shrink refusal, got: {shrink_err}"
    );
}
