//! Public-boundary integration tests for `ADR-0445` Decision 4 (`WP-1057`):
//! Opt-in automated digest-key rotation without pod restarts and zero-`pods/exec`
//! managed bootstrap (`bootstrap.mode = initAgent`).

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use k8s_openapi::api::core::v1::{ConfigMap, PersistentVolumeClaim, Pod, Secret, Service};
use k8s_openapi::api::discovery::v1::EndpointSlice;
use k8s_openapi::api::networking::v1::NetworkPolicy;
use k8s_openapi::api::policy::v1::PodDisruptionBudget;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use riffdb_operator::crd::cluster::{
    BackupSyncSpec, ClusterMode, ClusterNetworkSpec, ClusterReplicationPolicySpec,
    ClusterSecuritySpec, ClusterTlsSpec, ClusterTopologySpec, DigestKeyRotationSpec,
    DigestKeysSpec, ImageSpec, ListenerBoundsSpec, ListenerSpec, MaintenanceSpec,
    ResourceRequirementsSpec, RiffDBCluster, RiffDBClusterSpec, RiffDBClusterStatus, StorageSpec,
    TelemetrySpec, UpgradeSpec, VolumeClaimSpec,
};
use riffdb_operator::crd::database::{
    ClusterReference, CredentialRotationSpec, DatabaseBootstrapMode, DatabaseBootstrapSpec,
    DatabaseLimitsSpec, DatabaseOutboxSpec, DeprovisionPolicy, RiffDBDatabase, RiffDBDatabaseSpec,
    RiffDBDatabaseStatus,
};
use riffdb_operator::crd::{
    RiffDBBackup, RiffDBBackupStatus, RiffDBRestoreStatus, RiffDBScheduledBackupStatus,
};
use riffdb_operator::ports::{
    Clock, ClusterPolicyView, ClusterRpcOutcome, DatabaseHealthSnapshot, ExecOutput, KubeStore,
    MaintenanceOpOutcome, PortError, PortFuture, RiffDbAdminPort, RiffDbDialTarget,
    RotatedOperatorCredential, build_secret, read_secret_utf8,
};
use riffdb_operator::reconcile::database::{KEY_OPERATOR_CREDENTIAL, reconcile_database};
use riffdb_operator::reconcile::endpoints::EndpointBackend;
use riffdb_operator::reconcile::standalone::reconcile_standalone_cluster;
use riffdb_operator::tls::{KEY_CAPABILITY_KEYS, reconcile_digest_keys};
use serde_json::Value;

struct FakeClock(AtomicU64);

impl FakeClock {
    fn new(secs: u64) -> Self {
        Self(AtomicU64::new(secs))
    }

    fn advance_seconds(&self, delta: u64) {
        self.0.fetch_add(delta, Ordering::SeqCst);
    }
}

impl Clock for FakeClock {
    fn now_unix_seconds(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

type Key = (String, String);

#[derive(Default)]
struct InMemoryKube {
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
    exec_calls: AtomicUsize,
    pod_deletes: AtomicUsize,
}

impl KubeStore for InMemoryKube {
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
            self.pod_deletes.fetch_add(1, Ordering::SeqCst);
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
        _ns: &'a str,
        _name: &'a str,
        _size: &'a str,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move { Ok(()) })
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
        Box::pin(async move {
            self.exec_calls.fetch_add(1, Ordering::SeqCst);
            Err(PortError::Permanent(
                "pods/exec MUST NOT be called in initAgent mode".to_owned(),
            ))
        })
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

    fn create_backup<'a>(&'a self, _ns: &'a str, _backup: RiffDBBackup) -> PortFuture<'a, ()> {
        Box::pin(async move { Ok(()) })
    }

    fn delete_backup<'a>(&'a self, _ns: &'a str, _name: &'a str) -> PortFuture<'a, ()> {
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

    fn patch_restore_status<'a>(
        &'a self,
        _ns: &'a str,
        _name: &'a str,
        _status: RiffDBRestoreStatus,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move { Ok(()) })
    }
}

struct ReadyHealthAdmin;

impl RiffDbAdminPort for ReadyHealthAdmin {
    fn authenticated_health<'a>(
        &'a self,
        _target: &'a RiffDbDialTarget,
    ) -> PortFuture<'a, DatabaseHealthSnapshot> {
        Box::pin(async move {
            Ok(DatabaseHealthSnapshot {
                ready: true,
                database_id: Some("01900000-0000-7000-8000-000000000042".to_owned()),
                history_incarnation: Some(1),
                role: "primary".to_owned(),
            })
        })
    }

    fn rotate_operator_capability<'a>(
        &'a self,
        _t: &'a RiffDbDialTarget,
        _p: &'a str,
        _a: &'a str,
        _l: u64,
    ) -> PortFuture<'a, RotatedOperatorCredential> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }
    fn revoke_replaced_capability<'a>(
        &'a self,
        _t: &'a RiffDbDialTarget,
        _c: &'a str,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move { Ok(()) })
    }
    fn mint_replication_capability<'a>(
        &'a self,
        _t: &'a RiffDbDialTarget,
        _a: &'a str,
        _l: u64,
    ) -> PortFuture<'a, zeroize::Zeroizing<String>> {
        Box::pin(async move { Ok(zeroize::Zeroizing::new("tok".to_owned())) })
    }
    fn get_cluster_status<'a>(
        &'a self,
        _t: &'a RiffDbDialTarget,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }
    fn cluster_initialize<'a>(
        &'a self,
        _t: &'a RiffDbDialTarget,
        _r: &'a [u8; 16],
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }
    fn cluster_add_learner<'a>(
        &'a self,
        _t: &'a RiffDbDialTarget,
        _r: &'a [u8; 16],
        _e: &'a str,
        _id: &'a str,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }
    fn cluster_promote_learner<'a>(
        &'a self,
        _t: &'a RiffDbDialTarget,
        _r: &'a [u8; 16],
        _n: u64,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }
    fn cluster_replace_voter<'a>(
        &'a self,
        _t: &'a RiffDbDialTarget,
        _r: &'a [u8; 16],
        _v: u64,
        _l: u64,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }
    fn cluster_remove_member<'a>(
        &'a self,
        _t: &'a RiffDbDialTarget,
        _r: &'a [u8; 16],
        _n: u64,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }
    fn cluster_set_policy<'a>(
        &'a self,
        _t: &'a RiffDbDialTarget,
        _r: &'a [u8; 16],
        _p: ClusterPolicyView,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }
    fn cluster_switchover<'a>(
        &'a self,
        _t: &'a RiffDbDialTarget,
        _r: &'a [u8; 16],
        _n: u64,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }
    fn create_offline_backup<'a>(
        &'a self,
        _t: &'a RiffDbDialTarget,
        _o: &'a [u8; 16],
        _b: &'a str,
    ) -> PortFuture<'a, MaintenanceOpOutcome> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }
    fn retire_offline_backup<'a>(
        &'a self,
        _t: &'a RiffDbDialTarget,
        _o: &'a [u8; 16],
        _b: &'a str,
    ) -> PortFuture<'a, MaintenanceOpOutcome> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }
    fn restore_offline_backup<'a>(
        &'a self,
        _t: &'a RiffDbDialTarget,
        _o: &'a [u8; 16],
        _b: &'a str,
        _c: bool,
    ) -> PortFuture<'a, MaintenanceOpOutcome> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }
    fn restore_archived_backup<'a>(
        &'a self,
        _t: &'a RiffDbDialTarget,
        _o: &'a [u8; 16],
        _b: &'a str,
        _a: &'a str,
        _s: Option<u64>,
        _c: bool,
    ) -> PortFuture<'a, MaintenanceOpOutcome> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }
    fn get_offline_maintenance_operation<'a>(
        &'a self,
        _t: &'a RiffDbDialTarget,
        _o: &'a [u8; 16],
    ) -> PortFuture<'a, MaintenanceOpOutcome> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }
}

/// ADR-0445 Decision 4 (`WP-1057` public-boundary proof).
#[tokio::test]
async fn operator_rotates_digest_keys_and_bootstraps_without_pods_exec() {
    let store = InMemoryKube::default();
    let clock = FakeClock::new(1_750_000_000);
    let admin = ReadyHealthAdmin;

    let mut cluster = RiffDBCluster {
        metadata: ObjectMeta {
            name: Some("sec-pool".to_owned()),
            namespace: Some("hobby-sec".to_owned()),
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
                audience: "hobby-sec-aud".to_owned(),
                termination_grace_period_seconds: 25,
                bounds: ListenerBoundsSpec::default(),
                client_ca_secret_ref: None,
                http: None,
                mcp: None,
            },
            tls: ClusterTlsSpec::default(),
            digest_keys: DigestKeysSpec {
                secret_ref: "sec-pool-digest-keys".to_owned(),
                auto_generate: true,
            },
            storage: StorageSpec {
                data: VolumeClaimSpec {
                    size: "10Gi".to_owned(),
                    storage_class_name: None,
                },
                backups: VolumeClaimSpec {
                    size: "5Gi".to_owned(),
                    storage_class_name: None,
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
            network: ClusterNetworkSpec::default(),
            security: ClusterSecuritySpec {
                key_rotation: DigestKeyRotationSpec {
                    enabled: true,
                    rotate_every_hours: 24,
                    max_capability_lifetime_seconds: 86_400, // 24h
                    retire_grace_hours: 12,                  // retire after 36h post-demotion
                },
            },
        },
        status: None,
    };

    let db = RiffDBDatabase {
        metadata: ObjectMeta {
            name: Some("sec-pool-alpha".to_owned()),
            namespace: Some("hobby-sec".to_owned()),
            generation: Some(1),
            ..ObjectMeta::default()
        },
        spec: RiffDBDatabaseSpec {
            cluster_ref: ClusterReference {
                name: "sec-pool".to_owned(),
            },
            alias: "alpha".to_owned(),
            environment: "production".to_owned(),
            outbox: DatabaseOutboxSpec::default(),
            limits: DatabaseLimitsSpec::default(),
            suspended: false,
            replication: None,
            archives: Vec::new(),
            bootstrap: DatabaseBootstrapSpec {
                mode: DatabaseBootstrapMode::InitAgent,
                operator_secret_name: "alpha-operator".to_owned(),
                readiness_secret_name: "alpha-readiness".to_owned(),
                from_backup: None,
                credential_rotation: CredentialRotationSpec::default(),
            },
            deprovision_policy: DeprovisionPolicy::Retain,
        },
        status: None,
    };

    // 1. Reconcile cluster: generates key 1 and attaches non-root `bootstrap-agent` sidecar.
    let status = reconcile_standalone_cluster(&store, &clock, &cluster, std::slice::from_ref(&db))
        .await
        .expect("reconcile cluster");
    cluster.status = Some(status);

    let pod = store
        .get_pod("hobby-sec", "sec-pool-1")
        .await
        .unwrap()
        .expect("pod exists");
    let has_bootstrap_agent = pod.spec.as_ref().unwrap().containers.iter().any(|c| {
        c.name == "bootstrap-agent"
            && c.security_context
                .as_ref()
                .and_then(|sc| sc.read_only_root_filesystem)
                == Some(true)
    });
    assert!(
        has_bootstrap_agent,
        "InitAgent bootstrap mode must attach read-only non-root bootstrap-agent container"
    );

    // 2. Rotate digest keys at +24h: promotes key 2 while RETAINING key 1 (zero pod restarts!).
    clock.advance_seconds(24 * 3_600);
    let rot1 = reconcile_digest_keys(&store, &clock, "hobby-sec", "sec-pool", &cluster.spec)
        .await
        .expect("first rotation");
    assert!(rot1.rotated);
    assert_eq!(rot1.active_capability_key_id, 2);
    assert_eq!(rot1.active_idempotency_key_id, 2);
    assert_eq!(rot1.retired_count, 0);

    let secret_after_rot1 = store
        .get_secret("hobby-sec", "sec-pool-digest-keys")
        .await
        .unwrap()
        .unwrap();
    let cap_after_rot1 = read_secret_utf8(&secret_after_rot1, KEY_CAPABILITY_KEYS).unwrap();
    let cap_lines_1: Vec<&str> = cap_after_rot1.lines().skip(1).collect();
    assert_eq!(cap_lines_1.len(), 2);
    assert!(cap_lines_1[0].starts_with("2:"));
    assert!(cap_lines_1[1].starts_with("1:"));

    // 3. Advance another +24h (key 1 demoted only 24h ago < 36h retire window):
    //    promotes key 3 and REFUSES to retire key 1 prematurely!
    clock.advance_seconds(24 * 3_600);
    let rot2 = reconcile_digest_keys(&store, &clock, "hobby-sec", "sec-pool", &cluster.spec)
        .await
        .expect("second rotation");
    assert!(rot2.rotated);
    assert_eq!(rot2.active_capability_key_id, 3);
    assert_eq!(
        rot2.retired_count, 0,
        "key 1 must not retire before lifetime + grace"
    );

    // 4. Advance +12h (key 1 demoted 36h ago == maxCapabilityLifetime + grace):
    //    retires expired key 1 cleanly while preserving active key 3 and un-expired key 2!
    clock.advance_seconds(12 * 3_600);
    let ret = reconcile_digest_keys(&store, &clock, "hobby-sec", "sec-pool", &cluster.spec)
        .await
        .expect("retire pass");
    assert!(!ret.rotated);
    assert_eq!(
        ret.retired_count, 2,
        "key 1 retired in both capability and idempotency"
    );
    let secret_after_retire = store
        .get_secret("hobby-sec", "sec-pool-digest-keys")
        .await
        .unwrap()
        .unwrap();
    let cap_after_retire = read_secret_utf8(&secret_after_retire, KEY_CAPABILITY_KEYS).unwrap();
    let cap_lines_final: Vec<&str> = cap_after_retire.lines().skip(1).collect();
    assert_eq!(cap_lines_final.len(), 2);
    assert!(cap_lines_final[0].starts_with("3:"));
    assert!(cap_lines_final[1].starts_with("2:"));
    assert_eq!(
        store.pod_deletes.load(Ordering::SeqCst),
        0,
        "digest-key rotation must never restart pods"
    );

    // 5. Reconcile database in InitAgent mode BEFORE Secret exists:
    //    must wait cleanly with ZERO pods/exec calls!
    let backend = EndpointBackend {
        pod_ip: "10.0.0.22".to_owned(),
        pod_name: "sec-pool-1".to_owned(),
        ready: true,
    };
    let pending = reconcile_database(&store, &admin, &clock, &cluster, &db, Some(&backend), &[])
        .await
        .expect("pending initAgent reconcile");
    assert!(!pending.ready);
    assert!(
        pending
            .conditions
            .iter()
            .any(|c| c.reason == "AwaitingInitAgentBootstrap")
    );
    assert_eq!(store.exec_calls.load(Ordering::SeqCst), 0);

    // 6. Simulate in-pod loopback bootstrap-agent publishing the operator Secret:
    //    reconcile transitions directly to Ready=True with ZERO pods/exec calls!
    store
        .upsert_secret(
            "hobby-sec",
            build_secret(
                "hobby-sec",
                "alpha-operator",
                BTreeMap::new(),
                BTreeMap::from([(
                    KEY_OPERATOR_CREDENTIAL.to_owned(),
                    b"tok-init-agent".to_vec(),
                )]),
            ),
        )
        .await
        .unwrap();
    let ready = reconcile_database(&store, &admin, &clock, &cluster, &db, Some(&backend), &[])
        .await
        .expect("ready initAgent reconcile");
    assert!(ready.ready);
    assert_eq!(
        store.exec_calls.load(Ordering::SeqCst),
        0,
        "initAgent bootstrap must never call pods/exec"
    );
}
