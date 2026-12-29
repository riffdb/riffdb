//! Public-boundary integration tests for `ADR-0445` Decision 5 (`WP-1058`):
//! Zero-restart online add of new `RiffDBDatabase` CRs onto live Raft clusters,
//! rate-limited automatic primary rebalancing (`primaryBalancing: auto`), and
//! opt-in audited Raft retirement & PVC reclaim (`DeprovisionPolicy::Delete` /
//! `ArchiveThenDelete`).

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use k8s_openapi::api::core::v1::{
    ConfigMap, PersistentVolumeClaim, Pod, PodCondition, PodStatus, Secret, Service,
};
use k8s_openapi::api::discovery::v1::EndpointSlice;
use k8s_openapi::api::networking::v1::NetworkPolicy;
use k8s_openapi::api::policy::v1::PodDisruptionBudget;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use riffdb_operator::crd::cluster::{
    BackupSyncSpec, ClusterMode, ClusterNetworkSpec, ClusterPhase, ClusterReplicationPolicySpec,
    ClusterSecuritySpec, ClusterTlsSpec, ClusterTopologySpec, CommitAcknowledgementMode,
    DigestKeysSpec, ImageSpec, ListenerBoundsSpec, ListenerSpec, MaintenanceSpec,
    PrimaryBalancingMode, ResourceRequirementsSpec, RiffDBCluster, RiffDBClusterSpec,
    RiffDBClusterStatus, StorageSpec, TelemetrySpec, UpgradeSpec, VolumeClaimSpec,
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
    Clock, ClusterMemberView, ClusterPolicyView, ClusterRefusalKind, ClusterRpcOutcome,
    ClusterStatusView, DatabaseHealthSnapshot, ExecOutput, KubeStore, MaintenanceOpOutcome,
    PortError, PortFuture, RiffDbAdminPort, RiffDbDialTarget, RotatedOperatorCredential,
    build_secret,
};
use riffdb_operator::reconcile::database::KEY_OPERATOR_CREDENTIAL;
use riffdb_operator::reconcile::deprovision::{
    DatabaseDeprovisionOutcome, reconcile_raft_database_deprovision,
};
use riffdb_operator::reconcile::raft::reconcile_raft_cluster;
use serde_json::Value;

struct FakeClock(AtomicU64);

impl FakeClock {
    fn new(secs: u64) -> Self {
        Self(AtomicU64::new(secs))
    }

    fn tick(&self) {
        self.0.fetch_add(1, Ordering::SeqCst);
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
    pod_deletes: AtomicUsize,
    reclaim_execs: Mutex<Vec<(String, String)>>,
}

impl InMemoryKube {
    async fn mark_pod_ready(&self, ns: &str, name: &str, ip: &str) {
        let mut pod = self.get_pod(ns, name).await.unwrap().expect("pod exists");
        pod.status = Some(PodStatus {
            phase: Some("Running".to_owned()),
            pod_ip: Some(ip.to_owned()),
            conditions: Some(vec![PodCondition {
                type_: "Ready".to_owned(),
                status: "True".to_owned(),
                ..PodCondition::default()
            }]),
            ..PodStatus::default()
        });
        self.create_pod(ns, pod).await.unwrap();
    }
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
        pod: &'a str,
        _container: &'a str,
        command: Vec<String>,
    ) -> PortFuture<'a, ExecOutput> {
        Box::pin(async move {
            let script = command.last().cloned().unwrap_or_default();
            self.reclaim_execs
                .lock()
                .unwrap()
                .push((pod.to_owned(), script));
            Ok(ExecOutput {
                stdout: zeroize::Zeroizing::new(String::new()),
                stderr: zeroize::Zeroizing::new(String::new()),
                exit_code: 0,
            })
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
        _ns: &'a str,
        _name: &'a str,
        _status: RiffDBDatabaseStatus,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move { Ok(()) })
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

struct PerDbRaft {
    initialized: bool,
    online_active: bool,
    cluster_id: [u8; 16],
    database_id: [u8; 16],
    next_node_id: u64,
    designated_node_id: u64,
    members: Vec<ClusterMemberView>,
    policy: ClusterPolicyView,
    switchover_count: usize,
    remove_member_calls: usize,
}

impl PerDbRaft {
    fn new(seed: u8, online_active: bool) -> Self {
        Self {
            initialized: false,
            online_active,
            cluster_id: [seed; 16],
            database_id: [seed.wrapping_add(0x20); 16],
            next_node_id: u64::from(seed) * 100 + 1,
            designated_node_id: 0,
            members: Vec::new(),
            policy: ClusterPolicyView {
                mode: CommitAcknowledgementMode::Local,
                acknowledgement_count: 0,
                auto_failover: false,
            },
            switchover_count: 0,
            remove_member_calls: 0,
        }
    }

    fn status_for(&self, tls_identity: &str) -> Option<ClusterStatusView> {
        if !self.initialized || !self.online_active {
            return None;
        }
        let answering = self
            .members
            .iter()
            .find(|m| m.tls_identity == tls_identity)?;
        Some(ClusterStatusView {
            cluster_id: self.cluster_id,
            answering_node_id: answering.node_id,
            members: self.members.clone(),
            membership_changing: false,
            designated_node_id: self.designated_node_id,
            policy: self.policy,
            database_id: self.database_id,
            history_incarnation: 1,
        })
    }
}

struct LifecycleMockAdmin {
    raft_by_db: Mutex<BTreeMap<String, PerDbRaft>>,
}

impl LifecycleMockAdmin {
    fn new() -> Self {
        Self {
            raft_by_db: Mutex::new(BTreeMap::new()),
        }
    }

    fn register_db(&self, alias: &str, seed: u8, online_active: bool) {
        self.raft_by_db
            .lock()
            .unwrap()
            .insert(alias.to_owned(), PerDbRaft::new(seed, online_active));
    }

    fn activate_initial_seeds(&self) {
        for state in self.raft_by_db.lock().unwrap().values_mut() {
            state.online_active = true;
        }
    }
}

impl RiffDbAdminPort for LifecycleMockAdmin {
    fn authenticated_health<'a>(
        &'a self,
        _t: &'a RiffDbDialTarget,
    ) -> PortFuture<'a, DatabaseHealthSnapshot> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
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
        Box::pin(async move { Ok(zeroize::Zeroizing::new("tok-repl".to_owned())) })
    }
    fn get_cluster_status<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move {
            let map = self.raft_by_db.lock().unwrap();
            let Some(state) = map.get(&target.database_alias) else {
                return Ok(ClusterRpcOutcome::Refused(
                    ClusterRefusalKind::NotConfigured,
                ));
            };
            if let Some(view) = state.status_for(&target.tls_server_name) {
                Ok(ClusterRpcOutcome::Status(view))
            } else {
                Ok(ClusterRpcOutcome::Refused(
                    ClusterRefusalKind::NotConfigured,
                ))
            }
        })
    }
    fn cluster_initialize<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        _r: &'a [u8; 16],
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move {
            let mut map = self.raft_by_db.lock().unwrap();
            let state = map.get_mut(&target.database_alias).unwrap();
            if state.initialized {
                return Ok(ClusterRpcOutcome::Refused(
                    ClusterRefusalKind::AlreadyInitialised,
                ));
            }
            let node_id = state.next_node_id;
            state.next_node_id += 1;
            state.initialized = true;
            state.designated_node_id = node_id;
            state.members.push(ClusterMemberView {
                node_id,
                endpoint: format!("https://{}:7444", target.tls_server_name),
                tls_identity: target.tls_server_name.clone(),
                registration_hold: [node_id as u8; 16],
                voter: true,
            });
            Ok(ClusterRpcOutcome::Status(ClusterStatusView {
                cluster_id: state.cluster_id,
                answering_node_id: node_id,
                members: state.members.clone(),
                membership_changing: false,
                designated_node_id: state.designated_node_id,
                policy: state.policy,
                database_id: state.database_id,
                history_incarnation: 1,
            }))
        })
    }
    fn cluster_add_learner<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        _r: &'a [u8; 16],
        endpoint: &'a str,
        tls_identity: &'a str,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move {
            let mut map = self.raft_by_db.lock().unwrap();
            let state = map.get_mut(&target.database_alias).unwrap();
            let node_id = state.next_node_id;
            state.next_node_id += 1;
            state.members.push(ClusterMemberView {
                node_id,
                endpoint: endpoint.to_owned(),
                tls_identity: tls_identity.to_owned(),
                registration_hold: [node_id as u8; 16],
                voter: false,
            });
            Ok(ClusterRpcOutcome::Status(
                state.status_for(&target.tls_server_name).unwrap(),
            ))
        })
    }
    fn cluster_promote_learner<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        _r: &'a [u8; 16],
        node_id: u64,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move {
            let mut map = self.raft_by_db.lock().unwrap();
            let state = map.get_mut(&target.database_alias).unwrap();
            if let Some(m) = state.members.iter_mut().find(|m| m.node_id == node_id) {
                m.voter = true;
            }
            Ok(ClusterRpcOutcome::Status(
                state.status_for(&target.tls_server_name).unwrap(),
            ))
        })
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
        target: &'a RiffDbDialTarget,
        _r: &'a [u8; 16],
        node_id: u64,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move {
            let mut map = self.raft_by_db.lock().unwrap();
            let state = map.get_mut(&target.database_alias).unwrap();
            state.remove_member_calls += 1;
            state.members.retain(|m| m.node_id != node_id);
            Ok(ClusterRpcOutcome::Status(
                state.status_for(&target.tls_server_name).unwrap(),
            ))
        })
    }
    fn cluster_set_policy<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        _r: &'a [u8; 16],
        policy: ClusterPolicyView,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move {
            let mut map = self.raft_by_db.lock().unwrap();
            let state = map.get_mut(&target.database_alias).unwrap();
            state.policy = policy;
            Ok(ClusterRpcOutcome::Status(
                state.status_for(&target.tls_server_name).unwrap(),
            ))
        })
    }
    fn cluster_switchover<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        _r: &'a [u8; 16],
        target_node_id: u64,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move {
            let mut map = self.raft_by_db.lock().unwrap();
            let state = map.get_mut(&target.database_alias).unwrap();
            state.designated_node_id = target_node_id;
            state.switchover_count += 1;
            Ok(ClusterRpcOutcome::Status(
                state.status_for(&target.tls_server_name).unwrap(),
            ))
        })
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

fn make_cluster(name: &str, balancing: PrimaryBalancingMode) -> RiffDBCluster {
    RiffDBCluster {
        metadata: ObjectMeta {
            name: Some(name.to_owned()),
            namespace: Some("hobby-ha".to_owned()),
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
                mode: ClusterMode::Raft,
                voters: 3,
                learners: 0,
            },
            replication: ClusterReplicationPolicySpec {
                commit_acknowledgement: CommitAcknowledgementMode::Quorum,
                quorum_ack_followers: 1,
                auto_failover: true,
                lease_duration_milliseconds: 2_000,
                max_clock_rate_error_ppm: 50_000,
            },
            listener: ListenerSpec {
                port: 7443,
                cluster_port: 7444,
                audience: "hobby-ha-aud".to_owned(),
                termination_grace_period_seconds: 25,
                bounds: ListenerBoundsSpec::default(),
                client_ca_secret_ref: None,
                http: None,
                mcp: None,
            },
            tls: ClusterTlsSpec::default(),
            digest_keys: DigestKeysSpec {
                secret_ref: format!("{name}-digest-keys"),
                auto_generate: true,
            },
            storage: StorageSpec {
                data: VolumeClaimSpec {
                    size: "50Gi".to_owned(),
                    storage_class_name: None,
                },
                backups: VolumeClaimSpec {
                    size: "50Gi".to_owned(),
                    storage_class_name: None,
                },
            },
            resources: ResourceRequirementsSpec {
                cpu_request: "2".to_owned(),
                memory_request: "4Gi".to_owned(),
                memory_limit: "8Gi".to_owned(),
                cpu_limit: None,
            },
            backup_sync: BackupSyncSpec::default(),
            telemetry: TelemetrySpec::default(),
            upgrade: UpgradeSpec::default(),
            maintenance: MaintenanceSpec {
                preferred_primary_by_database: BTreeMap::new(),
                replace_voter: None,
                primary_balancing: balancing,
            },
            network: ClusterNetworkSpec::default(),
            security: ClusterSecuritySpec::default(),
        },
        status: None,
    }
}

fn make_db(cluster_name: &str, alias: &str, policy: DeprovisionPolicy) -> RiffDBDatabase {
    RiffDBDatabase {
        metadata: ObjectMeta {
            name: Some(alias.to_owned()),
            namespace: Some("hobby-ha".to_owned()),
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
            limits: DatabaseLimitsSpec::default(),
            suspended: false,
            replication: None,
            archives: Vec::new(),
            bootstrap: DatabaseBootstrapSpec {
                mode: DatabaseBootstrapMode::External,
                operator_secret_name: format!("{alias}-operator"),
                readiness_secret_name: format!("{alias}-readiness"),
                from_backup: None,
                credential_rotation: CredentialRotationSpec::default(),
            },
            deprovision_policy: policy,
        },
        status: None,
    }
}

/// ADR-0445 Decision 5 (`WP-1058` public-boundary proof).
#[tokio::test]
async fn operator_adds_rebalances_and_reclaims_raft_databases_without_pod_restart() {
    let store = InMemoryKube::default();
    let clock = FakeClock::new(1_750_000_000);
    let admin = LifecycleMockAdmin::new();

    // Start with 3 initial databases (alpha, beta, gamma) all bootstrapped on seed-1
    // with Manual balancing so initially all 3 primaries land on pool-1!
    for (idx, alias) in ["alpha", "beta", "gamma"].iter().enumerate() {
        admin.register_db(alias, (idx + 1) as u8, false);
        store
            .upsert_secret(
                "hobby-ha",
                build_secret(
                    "hobby-ha",
                    &format!("{alias}-operator"),
                    BTreeMap::new(),
                    BTreeMap::from([(KEY_OPERATOR_CREDENTIAL.to_owned(), b"tok-op".to_vec())]),
                ),
            )
            .await
            .unwrap();
    }

    let mut cluster = make_cluster("pool", PrimaryBalancingMode::Manual);
    let mut dbs = vec![
        make_db("pool", "alpha", DeprovisionPolicy::Retain),
        make_db("pool", "beta", DeprovisionPolicy::Retain),
        make_db("pool", "gamma", DeprovisionPolicy::ArchiveThenDelete),
    ];

    // Converge initial 3-voter cluster across alpha, beta, gamma.
    for _ in 0..30 {
        clock.tick();
        let status = reconcile_raft_cluster(&store, &admin, &clock, &cluster, &dbs)
            .await
            .expect("reconcile initial raft cluster");
        let seed_deleted = store.get_pod("hobby-ha", "pool-1").await.unwrap().is_none();
        if seed_deleted {
            admin.activate_initial_seeds();
        }
        for (i, inst) in status.instances.iter().enumerate() {
            if store
                .get_pod("hobby-ha", &inst.name)
                .await
                .unwrap()
                .is_some()
            {
                store
                    .mark_pod_ready("hobby-ha", &inst.name, &format!("10.2.0.{}", i + 1))
                    .await;
            }
        }
        cluster.status = Some(status);
        if cluster.status.as_ref().unwrap().phase == ClusterPhase::Ready {
            break;
        }
    }
    assert_eq!(cluster.status.as_ref().unwrap().phase, ClusterPhase::Ready);
    let deletes_after_bootstrap = store.pod_deletes.load(Ordering::SeqCst);

    // Verify all 3 initial primaries are currently skewed onto pool-1 (3, 0, 0).
    let st = cluster.status.as_ref().unwrap();
    assert_eq!(st.designated_primary_by_database["alpha"], "pool-1");
    assert_eq!(st.designated_primary_by_database["beta"], "pool-1");
    assert_eq!(st.designated_primary_by_database["gamma"], "pool-1");

    // 1. ZERO-RESTART ONLINE ADD: Add a 4th Raft database `delta` onto the LIVE 3-voter cluster!
    admin.register_db("delta", 4, true); // online active immediately via shared cluster listener!
    store
        .upsert_secret(
            "hobby-ha",
            build_secret(
                "hobby-ha",
                "delta-operator",
                BTreeMap::new(),
                BTreeMap::from([(KEY_OPERATOR_CREDENTIAL.to_owned(), b"tok-op".to_vec())]),
            ),
        )
        .await
        .unwrap();
    dbs.push(make_db("pool", "delta", DeprovisionPolicy::Delete));

    for _ in 0..15 {
        clock.tick();
        let status = reconcile_raft_cluster(&store, &admin, &clock, &cluster, &dbs)
            .await
            .expect("reconcile online add of delta");
        cluster.status = Some(status);
        if cluster.status.as_ref().unwrap().phase == ClusterPhase::Ready {
            break;
        }
    }
    assert_eq!(cluster.status.as_ref().unwrap().phase, ClusterPhase::Ready);
    assert_eq!(
        store.pod_deletes.load(Ordering::SeqCst),
        deletes_after_bootstrap,
        "online add of delta MUST perform ZERO pod restarts/deletes"
    );
    assert_eq!(
        cluster.status.as_ref().unwrap().instances.len(),
        3,
        "online add of delta MUST reuse existing 3 voter Pods"
    );
    // And delta was initialized on a least-loaded voter (pool-2 or pool-3, NOT overloaded pool-1)!
    assert_ne!(
        cluster
            .status
            .as_ref()
            .unwrap()
            .designated_primary_by_database["delta"],
        "pool-1",
        "online add should place new database primary on a least-loaded ready voter"
    );

    // 2. AUTOMATIC PRIMARY REBALANCING (`primaryBalancing: Auto`):
    //    Rate-limited to 1 lossless SwitchoverTo per reconcile pass until max - min <= 1!
    cluster.spec.maintenance.primary_balancing = PrimaryBalancingMode::Auto;
    for _ in 0..5 {
        clock.tick();
        let status = reconcile_raft_cluster(&store, &admin, &clock, &cluster, &dbs)
            .await
            .expect("reconcile auto primary balancing");
        cluster.status = Some(status);
    }
    let balanced = &cluster
        .status
        .as_ref()
        .unwrap()
        .designated_primary_by_database;
    let mut counts: BTreeMap<&str, usize> =
        BTreeMap::from([("pool-1", 0), ("pool-2", 0), ("pool-3", 0)]);
    for owner in balanced.values() {
        *counts.entry(owner.as_str()).or_default() += 1;
    }
    let max_c = *counts.values().max().unwrap();
    let min_c = *counts.values().min().unwrap();
    assert!(
        max_c - min_c <= 1,
        "auto primary balancing must spread 4 databases evenly across 3 voters (got {counts:?})"
    );
    assert_eq!(
        store.pod_deletes.load(Ordering::SeqCst),
        deletes_after_bootstrap,
        "auto primary balancing must never restart pods"
    );

    // 3. OPT-IN DEPROVISION & PVC RECLAIM:
    //    3a. Retain policy (alpha) NEVER deletes files.
    let retain_out =
        reconcile_raft_database_deprovision(&store, &admin, &clock, &cluster, &dbs[0], None)
            .await
            .expect("retain deprovision");
    assert_eq!(retain_out, DatabaseDeprovisionOutcome::Retained);
    assert!(store.reclaim_execs.lock().unwrap().is_empty());

    //    3b. ArchiveThenDelete (gamma) MUST fail closed (`AwaitingArchive`) before S3 backup is verified!
    let awaiting =
        reconcile_raft_database_deprovision(&store, &admin, &clock, &cluster, &dbs[2], None)
            .await
            .expect("archive-then-delete without archive");
    assert_eq!(awaiting, DatabaseDeprovisionOutcome::AwaitingArchive);
    assert!(store.reclaim_execs.lock().unwrap().is_empty());

    //    3c. Once verified S3 archive URI is supplied, retires all non-primary Raft members
    //        BEFORE reclaiming ANY disk files, then reclaims across all 3 member PVCs!
    let step1 = reconcile_raft_database_deprovision(
        &store,
        &admin,
        &clock,
        &cluster,
        &dbs[2],
        Some("s3://backups/gamma-final"),
    )
    .await
    .expect("retire member 1");
    assert_eq!(
        step1,
        DatabaseDeprovisionOutcome::RetiringMembers {
            remaining_members: 2
        }
    );
    assert!(
        store.reclaim_execs.lock().unwrap().is_empty(),
        "must NEVER reclaim PVC files while > 1 Raft member remains"
    );

    let step2 = reconcile_raft_database_deprovision(
        &store,
        &admin,
        &clock,
        &cluster,
        &dbs[2],
        Some("s3://backups/gamma-final"),
    )
    .await
    .expect("retire member 2");
    assert_eq!(
        step2,
        DatabaseDeprovisionOutcome::RetiringMembers {
            remaining_members: 1
        }
    );
    assert!(
        store.reclaim_execs.lock().unwrap().is_empty(),
        "must not reclaim PVC files until pass observes <= 1 remaining member"
    );

    let step3 = reconcile_raft_database_deprovision(
        &store,
        &admin,
        &clock,
        &cluster,
        &dbs[2],
        Some("s3://backups/gamma-final"),
    )
    .await
    .expect("reclaim gamma across all 3 member PVCs");
    assert_eq!(
        step3,
        DatabaseDeprovisionOutcome::Reclaimed {
            reclaimed_instances: vec![
                "pool-1".to_owned(),
                "pool-2".to_owned(),
                "pool-3".to_owned(),
            ]
        }
    );
    assert_eq!(store.reclaim_execs.lock().unwrap().len(), 3);
    assert!(
        store
            .reclaim_execs
            .lock()
            .unwrap()
            .iter()
            .all(|(_, script)| script.contains("gamma.control.redb.retired")
                && script.contains("gamma.redb"))
    );
    assert_eq!(
        store.pod_deletes.load(Ordering::SeqCst),
        deletes_after_bootstrap,
        "Raft database retirement and PVC reclaim must perform ZERO pod restarts"
    );
}
