//! Public-boundary integration tests for `ADR-0444` Decision 6 (`WP-1053`):
//! Multi-database Raft reconciliation in `riffdb-operator`.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use k8s_openapi::api::core::v1::{
    ConfigMap, PersistentVolumeClaim, Pod, PodCondition, PodStatus, Secret, Service,
};
use k8s_openapi::api::discovery::v1::EndpointSlice;
use k8s_openapi::api::networking::v1::NetworkPolicy;
use k8s_openapi::api::policy::v1::PodDisruptionBudget;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use riffdb_operator::crd::cluster::{
    BackupSyncSpec, ClusterMode, ClusterPhase, ClusterReplicationPolicySpec, ClusterTlsSpec,
    ClusterTopologySpec, CommitAcknowledgementMode, DigestKeysSpec, ImageSpec, InstanceRole,
    ListenerBoundsSpec, ListenerSpec, MaintenanceSpec, ResourceRequirementsSpec, RiffDBCluster,
    RiffDBClusterSpec, RiffDBClusterStatus, StorageSpec, TelemetrySpec, UpgradeSpec,
    VolumeClaimSpec,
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
    build_secret, read_secret_utf8,
};
use riffdb_operator::reconcile::database::KEY_OPERATOR_CREDENTIAL;
use riffdb_operator::reconcile::raft::{
    KEY_CLUSTER_JOIN_JSON, RaftReconcileError, member_config_map_name,
    member_database_join_file_secret_name, reconcile_raft_cluster,
};
use riffdb_types::ClusterJoinFileV1;
use serde_json::Value;

struct FixedClock(AtomicU64);

impl FixedClock {
    fn new(secs: u64) -> Self {
        Self(AtomicU64::new(secs))
    }

    fn tick(&self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

impl Clock for FixedClock {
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
}

impl InMemoryKube {
    async fn mark_pod_ready(&self, ns: &str, name: &str, ip: &str) {
        let mut pod = self
            .get_pod(ns, name)
            .await
            .unwrap()
            .expect("pod must exist");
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
        _manifest: Value,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move { Ok(()) })
    }

    fn exec_in_pod<'a>(
        &'a self,
        _ns: &'a str,
        _pod: &'a str,
        _container: &'a str,
        _cmd: Vec<String>,
    ) -> PortFuture<'a, ExecOutput> {
        Box::pin(async move { Err(PortError::Permanent("exec not used".to_owned())) })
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

#[derive(Clone, Debug)]
struct PerDbRaftState {
    initialized: bool,
    seed_restarted: bool,
    cluster_id: [u8; 16],
    database_id: [u8; 16],
    next_node_id: u64,
    designated_node_id: u64,
    members: Vec<ClusterMemberView>,
    policy: ClusterPolicyView,
    switchovers: Vec<u64>,
    seen_non_replayable_request_ids: std::collections::BTreeSet<[u8; 16]>,
    refuse_next_set_policy: Option<ClusterRefusalKind>,
}

impl PerDbRaftState {
    fn new(seed: u8) -> Self {
        Self {
            initialized: false,
            seed_restarted: false,
            cluster_id: [seed; 16],
            database_id: [seed.wrapping_add(0x40); 16],
            // Exercise full unsigned 64-bit Raft node IDs (`> i64::MAX`) to prove CRD status
            // serialization never overflows Kubernetes OpenAPI signed int64 fields.
            next_node_id: (1u64 << 63) + u64::from(seed) * 100 + 1,
            designated_node_id: 0,
            members: Vec::new(),
            policy: ClusterPolicyView {
                mode: CommitAcknowledgementMode::Local,
                acknowledgement_count: 0,
                auto_failover: false,
            },
            switchovers: Vec::new(),
            seen_non_replayable_request_ids: std::collections::BTreeSet::new(),
            refuse_next_set_policy: None,
        }
    }

    fn record_non_replayable_request_id(&mut self, request_id: [u8; 16]) -> Result<(), PortError> {
        if !self.seen_non_replayable_request_ids.insert(request_id) {
            return Err(PortError::Permanent(
                "validation_failed: request validation failed".to_owned(),
            ));
        }
        Ok(())
    }

    fn status_for(&self, tls_identity: &str) -> Option<ClusterStatusView> {
        if !self.initialized || !self.seed_restarted {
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

struct MultiDbMockAdmin {
    raft_by_db: Mutex<BTreeMap<String, PerDbRaftState>>,
}

impl MultiDbMockAdmin {
    fn new(aliases: &[&str]) -> Self {
        let mut map = BTreeMap::new();
        for (idx, alias) in aliases.iter().enumerate() {
            map.insert(
                (*alias).to_owned(),
                PerDbRaftState::new(u8::try_from(idx + 1).unwrap_or(1)),
            );
        }
        Self {
            raft_by_db: Mutex::new(map),
        }
    }

    fn mark_all_seeds_restarted(&self) {
        let mut map = self.raft_by_db.lock().unwrap();
        for state in map.values_mut() {
            state.seed_restarted = true;
        }
    }
}

impl RiffDbAdminPort for MultiDbMockAdmin {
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
        _request_id: &'a [u8; 16],
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move {
            let mut map = self.raft_by_db.lock().unwrap();
            let state = map
                .get_mut(&target.database_alias)
                .expect("database state must exist");
            if state.initialized {
                return Ok(ClusterRpcOutcome::Refused(
                    ClusterRefusalKind::AlreadyInitialised,
                ));
            }
            let node_id = state.next_node_id;
            state.next_node_id += 1;
            state.initialized = true;
            state.designated_node_id = node_id;
            let mut hold = [0u8; 16];
            hold[..8].copy_from_slice(&node_id.to_be_bytes());
            hold[15] = 1;
            state.members.push(ClusterMemberView {
                node_id,
                endpoint: format!("https://{}:7444", target.tls_server_name),
                tls_identity: target.tls_server_name.clone(),
                registration_hold: hold,
                voter: true,
            });
            Ok(ClusterRpcOutcome::Status(ClusterStatusView {
                cluster_id: state.cluster_id,
                answering_node_id: node_id,
                members: state.members.clone(),
                membership_changing: false,
                designated_node_id: 0,
                policy: state.policy,
                database_id: state.database_id,
                history_incarnation: 1,
            }))
        })
    }

    fn cluster_add_learner<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        _request_id: &'a [u8; 16],
        member_endpoint: &'a str,
        tls_identity: &'a str,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move {
            let mut map = self.raft_by_db.lock().unwrap();
            let state = map.get_mut(&target.database_alias).unwrap();
            let Some(answering) = state.status_for(&target.tls_server_name) else {
                return Ok(ClusterRpcOutcome::Refused(
                    ClusterRefusalKind::NotConfigured,
                ));
            };
            if answering.answering_node_id != state.designated_node_id {
                return Ok(ClusterRpcOutcome::Refused(ClusterRefusalKind::NotLeader));
            }
            if !state.members.iter().any(|m| m.tls_identity == tls_identity) {
                let node_id = state.next_node_id;
                state.next_node_id += 1;
                let mut hold = [0u8; 16];
                hold[..8].copy_from_slice(&node_id.to_be_bytes());
                hold[15] = 2;
                state.members.push(ClusterMemberView {
                    node_id,
                    endpoint: member_endpoint.to_owned(),
                    tls_identity: tls_identity.to_owned(),
                    registration_hold: hold,
                    voter: false,
                });
            }
            Ok(ClusterRpcOutcome::Status(
                state.status_for(&target.tls_server_name).unwrap(),
            ))
        })
    }

    fn cluster_promote_learner<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        _request_id: &'a [u8; 16],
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
        _target: &'a RiffDbDialTarget,
        _request_id: &'a [u8; 16],
        _voter: u64,
        _learner: u64,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move {
            Ok(ClusterRpcOutcome::Refused(
                ClusterRefusalKind::NotConfigured,
            ))
        })
    }

    fn cluster_remove_member<'a>(
        &'a self,
        _target: &'a RiffDbDialTarget,
        _request_id: &'a [u8; 16],
        _node_id: u64,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move {
            Ok(ClusterRpcOutcome::Refused(
                ClusterRefusalKind::NotConfigured,
            ))
        })
    }

    fn cluster_set_policy<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        request_id: &'a [u8; 16],
        policy: ClusterPolicyView,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        let req_id = *request_id;
        Box::pin(async move {
            let mut map = self.raft_by_db.lock().unwrap();
            let state = map.get_mut(&target.database_alias).unwrap();
            state.record_non_replayable_request_id(req_id)?;
            if let Some(refusal) = state.refuse_next_set_policy.take() {
                return Ok(ClusterRpcOutcome::Refused(refusal));
            }
            state.policy = policy;
            Ok(ClusterRpcOutcome::Status(
                state.status_for(&target.tls_server_name).unwrap(),
            ))
        })
    }

    fn cluster_switchover<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        _request_id: &'a [u8; 16],
        target_node_id: u64,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move {
            let mut map = self.raft_by_db.lock().unwrap();
            let state = map.get_mut(&target.database_alias).unwrap();
            state.designated_node_id = target_node_id;
            state.switchovers.push(target_node_id);
            Ok(ClusterRpcOutcome::Status(
                state.status_for(&target.tls_server_name).unwrap(),
            ))
        })
    }

    fn create_offline_backup<'a>(
        &'a self,
        _target: &'a RiffDbDialTarget,
        _op_id: &'a [u8; 16],
        _name: &'a str,
    ) -> PortFuture<'a, MaintenanceOpOutcome> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }

    fn retire_offline_backup<'a>(
        &'a self,
        _target: &'a RiffDbDialTarget,
        _op_id: &'a [u8; 16],
        _name: &'a str,
    ) -> PortFuture<'a, MaintenanceOpOutcome> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }

    fn restore_offline_backup<'a>(
        &'a self,
        _target: &'a RiffDbDialTarget,
        _op_id: &'a [u8; 16],
        _name: &'a str,
        _confirm: bool,
    ) -> PortFuture<'a, MaintenanceOpOutcome> {
        Box::pin(async move { Err(PortError::Permanent("unused".to_owned())) })
    }

    fn restore_archived_backup<'a>(
        &'a self,
        _target: &'a RiffDbDialTarget,
        _op_id: &'a [u8; 16],
        _backup_name: &'a str,
        _archive_name: &'a str,
        _stop_at: Option<u64>,
        _confirm: bool,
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

fn make_cluster(name: &str) -> RiffDBCluster {
    let mut preferred = BTreeMap::new();
    preferred.insert("alpha".to_owned(), format!("{name}-1"));
    preferred.insert("beta".to_owned(), format!("{name}-2"));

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
                tag: Some("0.3.0".to_owned()),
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
                audience: "riffdb-multi-ha".to_owned(),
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
                    storage_class_name: Some("gp3".to_owned()),
                },
                backups: VolumeClaimSpec {
                    size: "100Gi".to_owned(),
                    storage_class_name: Some("gp3".to_owned()),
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
                preferred_primary_by_database: preferred,
                replace_voter: None,
                primary_balancing: riffdb_operator::crd::cluster::PrimaryBalancingMode::Manual,
            },
            network: riffdb_operator::crd::cluster::ClusterNetworkSpec::default(),
            security: riffdb_operator::crd::cluster::ClusterSecuritySpec::default(),
        },
        status: None,
    }
}

fn make_db(cluster_name: &str, alias: &str) -> RiffDBDatabase {
    RiffDBDatabase {
        metadata: ObjectMeta {
            name: Some(alias.to_owned()),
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
            deprovision_policy: DeprovisionPolicy::Retain,
        },
        status: None,
    }
}

/// ADR-0444 Decision 6 (`WP-1053` obligation proof):
/// Proves that `riffdb-operator` reconciles multiple `RiffDBDatabase` CRs on a
/// single `mode: raft` `RiffDBCluster` sharing exactly 3 voter Pods and one
/// cluster listener, provisions isolated per-database join-file Secrets,
/// converges independent quorum policies, balances split primaries via
/// `preferredPrimaryByDatabase`, routes independent `<db>-primary` /
/// `<db>-followers` `EndpointSlice`s across failover, and refuses > 512 DBs or
/// hibernation on Raft.
#[tokio::test]
async fn operator_reconciles_multiple_databases_on_one_raft_cluster() {
    let ns = "hobby-pool";
    let store = InMemoryKube::default();
    let admin = MultiDbMockAdmin::new(&["alpha", "beta"]);
    let clock = FixedClock::new(1_767_100_000);
    let mut cluster = make_cluster("shared-ha");
    let db_alpha = make_db("shared-ha", "alpha");
    let db_beta = make_db("shared-ha", "beta");
    let dbs = [db_alpha.clone(), db_beta.clone()];

    for secret_name in ["alpha-operator", "beta-operator"] {
        store
            .upsert_secret(
                ns,
                build_secret(
                    ns,
                    secret_name,
                    BTreeMap::new(),
                    BTreeMap::from([(KEY_OPERATOR_CREDENTIAL.to_owned(), b"tok-op".to_vec())]),
                ),
            )
            .await
            .unwrap();
    }

    // Pass 1: Initializes BOTH alpha and beta on seed pod `shared-ha-1`, then restarts seed once.
    let s1 = reconcile_raft_cluster(&store, &admin, &clock, &cluster, &dbs)
        .await
        .expect("pass 1 init both databases");
    assert_eq!(s1.instances.len(), 1);
    assert_eq!(s1.cluster_ids_by_database.len(), 2);
    assert_ne!(
        s1.cluster_ids_by_database["alpha"], s1.cluster_ids_by_database["beta"],
        "alpha and beta must have strictly distinct Raft cluster IDs"
    );
    assert!(
        store.get_pod(ns, "shared-ha-1").await.unwrap().is_none(),
        "seed pod restarts cleanly after initializing control stores"
    );
    cluster.status = Some(s1);
    admin.mark_all_seeds_restarted();

    // Drive bounded reconciliation passes to converge BOTH databases onto the exact same 3 Pods
    // (`shared-ha-1`, `shared-ha-2`, `shared-ha-3`), set quorum policies, and apply split
    // `preferredPrimaryByDatabase` placement (`alpha -> shared-ha-1`, `beta -> shared-ha-2`).
    let ip_for = |name: &str| match name {
        "shared-ha-1" => "10.244.1.11",
        "shared-ha-2" => "10.244.1.12",
        "shared-ha-3" => "10.244.1.13",
        other => panic!("unexpected extra pod minted: {other}"),
    };

    for _step in 0..24 {
        clock.tick();
        let next = reconcile_raft_cluster(&store, &admin, &clock, &cluster, &dbs)
            .await
            .expect("reconcile step");
        // Mark any created Pods ready with deterministic Pod IPs.
        for inst in &next.instances {
            if store.get_pod(ns, &inst.name).await.unwrap().is_some() {
                store
                    .mark_pod_ready(ns, &inst.name, ip_for(&inst.name))
                    .await;
            }
        }
        let converged = next.phase == ClusterPhase::Ready
            && next
                .designated_primary_by_database
                .get("alpha")
                .map(String::as_str)
                == Some("shared-ha-1")
            && next
                .designated_primary_by_database
                .get("beta")
                .map(String::as_str)
                == Some("shared-ha-2");
        cluster.status = Some(next);
        if converged {
            break;
        }
    }

    let ready_status = cluster.status.as_ref().unwrap();
    assert_eq!(ready_status.phase, ClusterPhase::Ready);
    assert_eq!(
        ready_status.instances.len(),
        3,
        "multi-DB Raft must reuse the exact same 3 voter Pods across alpha and beta"
    );
    assert_eq!(
        ready_status.next_instance_sequence, 4,
        "no extraneous Pods may be minted when joining sibling databases"
    );
    assert_eq!(
        ready_status
            .designated_primary_by_database
            .get("alpha")
            .map(String::as_str),
        Some("shared-ha-1")
    );
    assert_eq!(
        ready_status
            .designated_primary_by_database
            .get("beta")
            .map(String::as_str),
        Some("shared-ha-2")
    );
    // Both shared-ha-1 and shared-ha-2 serve as Primary for one DB and Follower for the sibling!
    assert_eq!(ready_status.instances[0].role, InstanceRole::Primary);
    assert_eq!(ready_status.instances[1].role, InstanceRole::Primary);
    assert_eq!(ready_status.instances[2].role, InstanceRole::Follower);
    assert_eq!(
        ready_status.instances[0].roles_by_database["beta"],
        InstanceRole::Follower
    );
    assert_eq!(
        ready_status.instances[1].roles_by_database["alpha"],
        InstanceRole::Follower
    );

    // Verify per-database join-file Secrets exist independently for joiners 2 and 3,
    // with distinct ClusterJoinFileV1 payloads!
    for inst_name in ["shared-ha-2", "shared-ha-3"] {
        let alpha_secret = store
            .get_secret(
                ns,
                &member_database_join_file_secret_name(inst_name, "alpha"),
            )
            .await
            .unwrap()
            .expect("alpha per-DB join Secret");
        let beta_secret = store
            .get_secret(
                ns,
                &member_database_join_file_secret_name(inst_name, "beta"),
            )
            .await
            .unwrap()
            .expect("beta per-DB join Secret");
        let alpha_join = ClusterJoinFileV1::decode(
            read_secret_utf8(&alpha_secret, KEY_CLUSTER_JOIN_JSON)
                .unwrap()
                .as_bytes(),
        )
        .expect("valid alpha ClusterJoinFileV1");
        let beta_join = ClusterJoinFileV1::decode(
            read_secret_utf8(&beta_secret, KEY_CLUSTER_JOIN_JSON)
                .unwrap()
                .as_bytes(),
        )
        .expect("valid beta ClusterJoinFileV1");
        assert_ne!(alpha_join.cluster_id, beta_join.cluster_id);
        assert_ne!(alpha_join.database_id, beta_join.database_id);

        // Verify rendered ConfigMap shares one cluster listener (`0.0.0.0:7444`) across both
        // databases while giving each database its own `join_file` path!
        let cm = store
            .get_config_map(ns, &member_config_map_name(inst_name))
            .await
            .unwrap()
            .expect("member ConfigMap");
        let toml = &cm.data.as_ref().unwrap()["riffdbd.toml"];
        assert!(toml.contains("[databases.alpha.replication.control_plane]"));
        assert!(toml.contains("[databases.beta.replication.control_plane]"));
        assert!(toml.contains("join_file = \"/run/riffdb-protected/cluster-join-alpha.json\""));
        assert!(toml.contains("join_file = \"/run/riffdb-protected/cluster-join-beta.json\""));
        assert_eq!(toml.matches("listen = \"0.0.0.0:7444\"").count(), 2);
    }

    // Verify independent per-DB EndpointSlices reflect simultaneous split primaries!
    let eps = store.endpoint_slices.lock().unwrap().clone();
    assert_eq!(
        eps[&(ns.to_owned(), "alpha-primary-ep".to_owned())].endpoints[0].addresses,
        vec!["10.244.1.11"]
    );
    assert_eq!(
        eps[&(ns.to_owned(), "beta-primary-ep".to_owned())].endpoints[0].addresses,
        vec!["10.244.1.12"]
    );

    // Verify both databases converged to quorum + auto_failover independently.
    {
        let map = admin.raft_by_db.lock().unwrap();
        for alias in ["alpha", "beta"] {
            assert_eq!(map[alias].policy.mode, CommitAcknowledgementMode::Quorum);
            assert!(map[alias].policy.auto_failover);
            assert_eq!(map[alias].members.iter().filter(|m| m.voter).count(), 3);
        }
    }

    // Simulate automatic failover on ONLY alpha (`shared-ha-1` -> `shared-ha-3`):
    // alpha-primary-ep moves to 10.244.1.13 while beta-primary-ep stays untouched on 10.244.1.12!
    cluster
        .spec
        .maintenance
        .preferred_primary_by_database
        .clear();
    let alpha_node3_id: u64 = ready_status.instances[2].node_ids_by_database["alpha"]
        .parse()
        .expect("u64 node_id string");
    assert!(
        alpha_node3_id > i64::MAX as u64,
        "test must exercise > i64::MAX unsigned 64-bit Raft node IDs"
    );
    admin
        .raft_by_db
        .lock()
        .unwrap()
        .get_mut("alpha")
        .unwrap()
        .designated_node_id = alpha_node3_id;
    let after_failover = reconcile_raft_cluster(&store, &admin, &clock, &cluster, &dbs)
        .await
        .expect("reconcile after alpha failover");
    assert_eq!(
        after_failover
            .designated_primary_by_database
            .get("alpha")
            .map(String::as_str),
        Some("shared-ha-3")
    );
    assert_eq!(
        after_failover
            .designated_primary_by_database
            .get("beta")
            .map(String::as_str),
        Some("shared-ha-2")
    );
    let eps_after = store.endpoint_slices.lock().unwrap().clone();
    assert_eq!(
        eps_after[&(ns.to_owned(), "alpha-primary-ep".to_owned())].endpoints[0].addresses,
        vec!["10.244.1.13"]
    );
    assert_eq!(
        eps_after[&(ns.to_owned(), "beta-primary-ep".to_owned())].endpoints[0].addresses,
        vec!["10.244.1.12"]
    );

    // Storage-only hibernation check (`ADR-0446` Decision 3): positive
    // `idle_hibernate_seconds` is accepted on Raft clusters while `0` is still
    // refused fail-closed.
    let mut invalid_hibernating_db = make_db("shared-ha", "gamma");
    invalid_hibernating_db.spec.limits.idle_hibernate_seconds = Some(0);
    let err = reconcile_raft_cluster(
        &store,
        &admin,
        &clock,
        &cluster,
        &[db_alpha.clone(), invalid_hibernating_db],
    )
    .await
    .expect_err("must refuse out-of-bounds idle_hibernate_seconds = 0 on Raft database");
    assert!(matches!(err, RaftReconcileError::Validation(_)));

    let mut valid_hibernating_db = make_db("shared-ha", "gamma");
    valid_hibernating_db.spec.limits.idle_hibernate_seconds = Some(60);
    assert!(
        valid_hibernating_db
            .spec
            .validate_for_cluster_mode(ClusterMode::Raft)
            .is_ok(),
        "positive idleHibernateSeconds must be accepted for storage-only Raft hibernation"
    );

    // Negative safety check 2: Exceeding MAX_RAFT_DATABASES (512) is refused fail-closed.
    let too_many: Vec<RiffDBDatabase> = (0..513)
        .map(|i| make_db("shared-ha", &format!("tenant_{i:04}")))
        .collect();
    let err = reconcile_raft_cluster(&store, &admin, &clock, &cluster, &too_many)
        .await
        .expect_err("must refuse > 512 databases on Raft cluster");
    assert!(matches!(err, RaftReconcileError::Validation(_)));
}

#[tokio::test]
async fn multi_db_raft_clears_consumed_request_id_after_refusal_and_reused_id_validation_failure() {
    let store = InMemoryKube::default();
    let admin = MultiDbMockAdmin::new(&["alpha", "beta"]);
    let clock = FixedClock::new(1_767_000_000);
    let ns = "hobby-pool";

    let mut cluster = make_cluster("reqid-ha");
    cluster
        .spec
        .maintenance
        .preferred_primary_by_database
        .clear();
    let db_alpha = make_db("reqid-ha", "alpha");
    let db_beta = make_db("reqid-ha", "beta");
    let dbs = vec![db_alpha, db_beta];

    for secret_name in ["alpha-operator", "beta-operator"] {
        store
            .upsert_secret(
                ns,
                build_secret(
                    ns,
                    secret_name,
                    BTreeMap::new(),
                    BTreeMap::from([(KEY_OPERATOR_CREDENTIAL.to_owned(), b"tok-op".to_vec())]),
                ),
            )
            .await
            .unwrap();
    }

    // Inject a one-shot BarrierNotCovered refusal on alpha's SetPolicy so we prove the
    // consumed request_id is cleared in persisted status rather than replayed into
    // `validation_failed: request validation failed` (`ADR-0374` / `ADR-0391`).
    admin
        .raft_by_db
        .lock()
        .unwrap()
        .get_mut("alpha")
        .unwrap()
        .refuse_next_set_policy = Some(ClusterRefusalKind::BarrierNotCovered);

    let mut injected_stale_beta_req_id = false;
    let mut ready_status = None;
    for step in 0..40 {
        clock.tick();
        let current = match reconcile_raft_cluster(&store, &admin, &clock, &cluster, &dbs).await {
            Ok(status) => status,
            Err(RaftReconcileError::Port(PortError::Transient(_))) => {
                // Reload the persisted status written before the transient retry error!
                store
                    .cluster_statuses
                    .lock()
                    .unwrap()
                    .get(&(ns.to_owned(), "reqid-ha".to_owned()))
                    .cloned()
                    .expect("persisted status after transient error")
            }
            Err(other) => {
                panic!("reconcile step {step} must not livelock with permanent error: {other}")
            }
        };
        cluster.status = Some(current.clone());

        if step == 0 {
            admin.mark_all_seeds_restarted();
        }
        for (idx, inst) in current.instances.iter().enumerate() {
            if store.get_pod(ns, &inst.name).await.unwrap().is_some() {
                store
                    .mark_pod_ready(ns, &inst.name, &format!("10.244.2.{}", 11 + idx))
                    .await;
            }
        }

        // Once beta reaches 3 voters (still Local policy), simulate a stale watch /
        // crash-recovered status carrying an already-audited request_id for beta.
        if !injected_stale_beta_req_id {
            let beta_ready_for_policy = {
                let map = admin.raft_by_db.lock().unwrap();
                let beta = &map["beta"];
                beta.members.iter().filter(|m| m.voter).count() == 3
                    && beta.policy.mode == CommitAcknowledgementMode::Local
            };
            if beta_ready_for_policy {
                injected_stale_beta_req_id = true;
                let consumed = [
                    0x01, 0xa2, 0xc3, 0x99, 0xdf, 0x38, 0x7d, 0xb7, 0x8c, 0x45, 0x5a, 0xe5, 0x7d,
                    0x9b, 0xd0, 0x20,
                ];
                admin
                    .raft_by_db
                    .lock()
                    .unwrap()
                    .get_mut("beta")
                    .unwrap()
                    .seen_non_replayable_request_ids
                    .insert(consumed);
                if let Some(st) = cluster.status.as_mut() {
                    st.in_flight_cluster_request_ids_by_database.insert(
                        "beta".to_owned(),
                        "01a2c399df387db78c455ae57d9bd020".to_owned(),
                    );
                }
            }
        }

        if current.phase == ClusterPhase::Ready {
            let map = admin.raft_by_db.lock().unwrap();
            if map["alpha"].policy.mode == CommitAcknowledgementMode::Quorum
                && map["beta"].policy.mode == CommitAcknowledgementMode::Quorum
            {
                ready_status = Some(current);
                break;
            }
        }
    }

    let status = ready_status.expect("cluster must recover from refusal and stale request_id");
    assert!(
        status.in_flight_cluster_request_ids_by_database.is_empty(),
        "no stale in-flight request IDs may remain after convergence"
    );

    // Steady-state soft-limit update regression: changing `maxStorageBytes` on a bound
    // `RiffDBDatabase` MUST re-render and upsert every running Raft member's ConfigMap
    // without recreating or restarting any Pod.
    let mut updated_dbs = dbs.clone();
    updated_dbs[1].spec.limits.max_storage_bytes = Some(1_073_741_824);
    cluster.status = Some(status);
    clock.tick();
    let after_limit_change = reconcile_raft_cluster(&store, &admin, &clock, &cluster, &updated_dbs)
        .await
        .expect("steady-state reconcile after soft-limit update");
    assert_eq!(after_limit_change.phase, ClusterPhase::Ready);
    for inst_name in ["reqid-ha-1", "reqid-ha-2", "reqid-ha-3"] {
        let cm = store
            .get_config_map(ns, &member_config_map_name(inst_name))
            .await
            .unwrap()
            .expect("member ConfigMap");
        let toml = &cm.data.as_ref().unwrap()["riffdbd.toml"];
        assert!(
            toml.contains("max_storage_bytes = 1073741824"),
            "steady-state Raft reconcile must update {inst_name} ConfigMap with new soft limit:\n{toml}"
        );
    }
}
