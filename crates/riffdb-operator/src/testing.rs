//! Deterministic in-memory Kubernetes & RiffDB admin test harness for
//! zero-sleep reconciliation, TLS, bootstrap, rotation, and safety tests.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use k8s_openapi::api::core::v1::{ConfigMap, PersistentVolumeClaim, Pod, Secret, Service};
use k8s_openapi::api::discovery::v1::EndpointSlice;
use k8s_openapi::api::networking::v1::NetworkPolicy;
use k8s_openapi::api::policy::v1::PodDisruptionBudget;
use serde_json::Value;
use zeroize::Zeroizing;

use crate::backup_sync::{
    BackupUploadIndexV1, UPLOAD_INDEX_SCHEMA_V1, remote_backup_prefix, scan_and_verify_backup_dir,
    verify_downloaded_backup_bytes,
};
use crate::crd::{
    CommitAcknowledgementMode, ObjectStoreSpec, RiffDBBackup, RiffDBBackupStatus,
    RiffDBClusterStatus, RiffDBDatabaseStatus, RiffDBRestoreStatus, RiffDBScheduledBackupStatus,
};
use crate::ports::{
    Clock, ClusterMemberView, ClusterPolicyView, ClusterRefusalKind, ClusterRpcOutcome,
    ClusterStatusView, DatabaseHealthSnapshot, ExecOutput, KubeStore, MaintenanceOpOutcome,
    ObjectStoragePort, PortError, PortFuture, RiffDbAdminPort, RiffDbDialTarget,
    RotatedOperatorCredential, UploadedBackupReceipt,
};
use crate::s3::S3Credentials;

/// Deterministic manual clock for testing certificate & credential renewal windows.
#[derive(Debug)]
pub(crate) struct FakeClock {
    now_unix: AtomicU64,
}

impl FakeClock {
    /// Creates a clock fixed at `now_unix` seconds.
    #[must_use]
    pub(crate) const fn new(now_unix: u64) -> Self {
        Self {
            now_unix: AtomicU64::new(now_unix),
        }
    }

    /// Advances the clock by `seconds`.
    pub(crate) fn advance(&self, seconds: u64) {
        self.now_unix.fetch_add(seconds, Ordering::SeqCst);
    }
}

impl Clock for FakeClock {
    fn now_unix_seconds(&self) -> u64 {
        self.now_unix.load(Ordering::SeqCst)
    }
}

type NamespacedKey = (String, String);

/// In-memory Kubernetes store recording every reconciled object and exec call.
#[derive(Default)]
pub(crate) struct MemoryKubeStore {
    pub(crate) secrets: Mutex<BTreeMap<NamespacedKey, Secret>>,
    pub(crate) config_maps: Mutex<BTreeMap<NamespacedKey, ConfigMap>>,
    pub(crate) pods: Mutex<BTreeMap<NamespacedKey, Pod>>,
    pub(crate) pvcs: Mutex<BTreeMap<NamespacedKey, PersistentVolumeClaim>>,
    pub(crate) services: Mutex<BTreeMap<NamespacedKey, Service>>,
    pub(crate) endpoint_slices: Mutex<BTreeMap<NamespacedKey, EndpointSlice>>,
    pub(crate) network_policies: Mutex<BTreeMap<NamespacedKey, NetworkPolicy>>,
    pub(crate) pdbs: Mutex<BTreeMap<NamespacedKey, PodDisruptionBudget>>,
    pub(crate) cert_manager_certs: Mutex<BTreeMap<NamespacedKey, Value>>,
    pub(crate) cluster_statuses: Mutex<BTreeMap<NamespacedKey, RiffDBClusterStatus>>,
    pub(crate) database_statuses: Mutex<BTreeMap<NamespacedKey, RiffDBDatabaseStatus>>,
    pub(crate) backups: Mutex<BTreeMap<NamespacedKey, RiffDBBackup>>,
    pub(crate) backup_statuses: Mutex<BTreeMap<NamespacedKey, RiffDBBackupStatus>>,
    pub(crate) scheduled_backup_statuses:
        Mutex<BTreeMap<NamespacedKey, RiffDBScheduledBackupStatus>>,
    pub(crate) restore_statuses: Mutex<BTreeMap<NamespacedKey, RiffDBRestoreStatus>>,
    pub(crate) exec_calls: Mutex<Vec<(String, String, Vec<String>)>>,
    pub(crate) next_exec_output: Mutex<Option<ExecOutput>>,
}

impl MemoryKubeStore {
    /// Creates an empty in-memory store.
    #[must_use]
    pub(crate) fn new() -> Self {
        Self::default()
    }
}

impl KubeStore for MemoryKubeStore {
    fn get_secret<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
    ) -> PortFuture<'a, Option<Secret>> {
        Box::pin(async move {
            Ok(self
                .secrets
                .lock()
                .expect("lock")
                .get(&(namespace.to_owned(), name.to_owned()))
                .cloned())
        })
    }

    fn upsert_secret<'a>(&'a self, namespace: &'a str, secret: Secret) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let name = secret.metadata.name.clone().unwrap_or_default();
            self.secrets
                .lock()
                .expect("lock")
                .insert((namespace.to_owned(), name), secret);
            Ok(())
        })
    }

    fn get_config_map<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
    ) -> PortFuture<'a, Option<ConfigMap>> {
        Box::pin(async move {
            Ok(self
                .config_maps
                .lock()
                .expect("lock")
                .get(&(namespace.to_owned(), name.to_owned()))
                .cloned())
        })
    }

    fn upsert_config_map<'a>(&'a self, namespace: &'a str, cm: ConfigMap) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let name = cm.metadata.name.clone().unwrap_or_default();
            self.config_maps
                .lock()
                .expect("lock")
                .insert((namespace.to_owned(), name), cm);
            Ok(())
        })
    }

    fn get_pod<'a>(&'a self, namespace: &'a str, name: &'a str) -> PortFuture<'a, Option<Pod>> {
        Box::pin(async move {
            Ok(self
                .pods
                .lock()
                .expect("lock")
                .get(&(namespace.to_owned(), name.to_owned()))
                .cloned())
        })
    }

    fn create_pod<'a>(&'a self, namespace: &'a str, pod: Pod) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let name = pod.metadata.name.clone().unwrap_or_default();
            self.pods
                .lock()
                .expect("lock")
                .insert((namespace.to_owned(), name), pod);
            Ok(())
        })
    }

    fn delete_pod<'a>(&'a self, namespace: &'a str, name: &'a str) -> PortFuture<'a, ()> {
        Box::pin(async move {
            self.pods
                .lock()
                .expect("lock")
                .remove(&(namespace.to_owned(), name.to_owned()));
            Ok(())
        })
    }

    fn get_pvc<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
    ) -> PortFuture<'a, Option<PersistentVolumeClaim>> {
        Box::pin(async move {
            Ok(self
                .pvcs
                .lock()
                .expect("lock")
                .get(&(namespace.to_owned(), name.to_owned()))
                .cloned())
        })
    }

    fn create_pvc<'a>(
        &'a self,
        namespace: &'a str,
        pvc: PersistentVolumeClaim,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let name = pvc.metadata.name.clone().unwrap_or_default();
            self.pvcs
                .lock()
                .expect("lock")
                .insert((namespace.to_owned(), name), pvc);
            Ok(())
        })
    }

    fn patch_pvc_size<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
        size: &'a str,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let mut guard = self.pvcs.lock().expect("lock");
            let pvc = guard
                .get_mut(&(namespace.to_owned(), name.to_owned()))
                .ok_or_else(|| PortError::NotFound(format!("PVC {namespace}/{name} not found")))?;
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

    fn upsert_service<'a>(&'a self, namespace: &'a str, service: Service) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let name = service.metadata.name.clone().unwrap_or_default();
            self.services
                .lock()
                .expect("lock")
                .insert((namespace.to_owned(), name), service);
            Ok(())
        })
    }

    fn upsert_endpoint_slice<'a>(
        &'a self,
        namespace: &'a str,
        slice: EndpointSlice,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let name = slice.metadata.name.clone().unwrap_or_default();
            self.endpoint_slices
                .lock()
                .expect("lock")
                .insert((namespace.to_owned(), name), slice);
            Ok(())
        })
    }

    fn upsert_network_policy<'a>(
        &'a self,
        namespace: &'a str,
        policy: NetworkPolicy,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let name = policy.metadata.name.clone().unwrap_or_default();
            self.network_policies
                .lock()
                .expect("lock")
                .insert((namespace.to_owned(), name), policy);
            Ok(())
        })
    }

    fn upsert_pdb<'a>(
        &'a self,
        namespace: &'a str,
        pdb: PodDisruptionBudget,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let name = pdb.metadata.name.clone().unwrap_or_default();
            self.pdbs
                .lock()
                .expect("lock")
                .insert((namespace.to_owned(), name), pdb);
            Ok(())
        })
    }

    fn upsert_cert_manager_certificate<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
        manifest: Value,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move {
            self.cert_manager_certs
                .lock()
                .expect("lock")
                .insert((namespace.to_owned(), name.to_owned()), manifest);
            Ok(())
        })
    }

    fn exec_in_pod<'a>(
        &'a self,
        _namespace: &'a str,
        pod_name: &'a str,
        container_name: &'a str,
        command: Vec<String>,
    ) -> PortFuture<'a, ExecOutput> {
        Box::pin(async move {
            self.exec_calls.lock().expect("lock").push((
                pod_name.to_owned(),
                container_name.to_owned(),
                command,
            ));
            self.next_exec_output
                .lock()
                .expect("lock")
                .clone()
                .ok_or_else(|| PortError::Transient("no mock exec output configured".to_owned()))
        })
    }

    fn patch_cluster_status<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
        status: RiffDBClusterStatus,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move {
            self.cluster_statuses
                .lock()
                .expect("lock")
                .insert((namespace.to_owned(), name.to_owned()), status);
            Ok(())
        })
    }

    fn patch_database_status<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
        status: RiffDBDatabaseStatus,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move {
            self.database_statuses
                .lock()
                .expect("lock")
                .insert((namespace.to_owned(), name.to_owned()), status);
            Ok(())
        })
    }

    fn patch_backup_status<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
        status: RiffDBBackupStatus,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move {
            self.backup_statuses
                .lock()
                .expect("lock")
                .insert((namespace.to_owned(), name.to_owned()), status);
            Ok(())
        })
    }

    fn create_backup<'a>(&'a self, namespace: &'a str, backup: RiffDBBackup) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let name = backup.metadata.name.clone().unwrap_or_default();
            self.backups
                .lock()
                .expect("lock")
                .insert((namespace.to_owned(), name), backup);
            Ok(())
        })
    }

    fn delete_backup<'a>(&'a self, namespace: &'a str, name: &'a str) -> PortFuture<'a, ()> {
        Box::pin(async move {
            self.backups
                .lock()
                .expect("lock")
                .remove(&(namespace.to_owned(), name.to_owned()));
            Ok(())
        })
    }

    fn patch_scheduled_backup_status<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
        status: RiffDBScheduledBackupStatus,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move {
            self.scheduled_backup_statuses
                .lock()
                .expect("lock")
                .insert((namespace.to_owned(), name.to_owned()), status);
            Ok(())
        })
    }

    fn patch_restore_status<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
        status: RiffDBRestoreStatus,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move {
            self.restore_statuses
                .lock()
                .expect("lock")
                .insert((namespace.to_owned(), name.to_owned()), status);
            Ok(())
        })
    }
}

/// Simulated Raft cluster state inside `MockRiffDbAdminPort` for deterministic tests.
#[derive(Clone, Debug)]
pub(crate) struct MockRaftState {
    pub(crate) initialized: bool,
    pub(crate) seed_restarted: bool,
    pub(crate) cluster_id: [u8; 16],
    pub(crate) database_id: [u8; 16],
    pub(crate) history_incarnation: u64,
    pub(crate) next_node_id: u64,
    pub(crate) designated_node_id: u64,
    pub(crate) members: Vec<ClusterMemberView>,
    pub(crate) policy: ClusterPolicyView,
    pub(crate) seen_add_requests: BTreeMap<[u8; 16], u64>,
    pub(crate) learners_behind: BTreeMap<u64, bool>,
    pub(crate) switchover_refuse_target_behind: bool,
    pub(crate) switchover_history: Vec<u64>,
    pub(crate) replaced_voters: Vec<(u64, u64)>,
}

impl Default for MockRaftState {
    fn default() -> Self {
        Self {
            initialized: false,
            seed_restarted: false,
            cluster_id: [0xaa; 16],
            database_id: [0xbb; 16],
            history_incarnation: 1,
            next_node_id: 1,
            designated_node_id: 0,
            members: Vec::new(),
            policy: ClusterPolicyView {
                mode: CommitAcknowledgementMode::Local,
                acknowledgement_count: 0,
                auto_failover: false,
            },
            seen_add_requests: BTreeMap::new(),
            learners_behind: BTreeMap::new(),
            switchover_refuse_target_behind: false,
            switchover_history: Vec::new(),
            replaced_voters: Vec::new(),
        }
    }
}

impl MockRaftState {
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
            history_incarnation: self.history_incarnation,
        })
    }
}

type RecordedArchiveRestore = ([u8; 16], String, String, Option<u64>, bool);
type UploadedBucketEntry = (BackupUploadIndexV1, BTreeMap<String, Vec<u8>>);

/// Simulated offline maintenance custody and operation receipt table for `WP-1047`.
#[derive(Clone, Debug, Default)]
pub(crate) struct MockMaintenanceState {
    pub(crate) busy_holder: Option<String>,
    pub(crate) fail_closed_with: Option<String>,
    pub(crate) operations: BTreeMap<[u8; 16], MaintenanceOpOutcome>,
    pub(crate) created_backups: Vec<([u8; 16], String)>,
    pub(crate) retired_backups: Vec<([u8; 16], String)>,
    pub(crate) restored_backups: Vec<([u8; 16], String, bool)>,
    pub(crate) restored_archives: Vec<RecordedArchiveRestore>,
}

/// Deterministic mock RiffDB admin port recording health checks, rotations, revocations, Raft, and maintenance calls.
#[derive(Default)]
pub(crate) struct MockRiffDbAdminPort {
    pub(crate) health_by_token: Mutex<BTreeMap<String, DatabaseHealthSnapshot>>,
    pub(crate) next_rotation: Mutex<Option<RotatedOperatorCredential>>,
    pub(crate) rotated_predecessors: Mutex<Vec<String>>,
    pub(crate) revoked_capabilities: Mutex<Vec<String>>,
    pub(crate) raft: Mutex<MockRaftState>,
    pub(crate) maintenance: Mutex<MockMaintenanceState>,
}

impl MockRiffDbAdminPort {
    /// Registers a health response for one bearer token.
    pub(crate) fn set_health(&self, bearer_token: &str, snapshot: DatabaseHealthSnapshot) {
        self.health_by_token
            .lock()
            .expect("lock")
            .insert(bearer_token.to_owned(), snapshot);
    }

    /// Configures the next rotated credential returned by `rotate_operator_capability`.
    pub(crate) fn set_next_rotation(
        &self,
        cap_id: &str,
        bearer: &str,
        expires_at_unix_seconds: u64,
    ) {
        *self.next_rotation.lock().expect("lock") = Some(RotatedOperatorCredential {
            capability_id: cap_id.to_owned(),
            bearer_token: Zeroizing::new(bearer.to_owned()),
            expires_at_unix_seconds,
        });
    }
}

impl RiffDbAdminPort for MockRiffDbAdminPort {
    fn authenticated_health<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
    ) -> PortFuture<'a, DatabaseHealthSnapshot> {
        Box::pin(async move {
            self.health_by_token
                .lock()
                .expect("lock")
                .get(target.bearer_token.as_str())
                .cloned()
                .ok_or_else(|| PortError::Permanent("unauthenticated token in mock".to_owned()))
        })
    }

    fn rotate_operator_capability<'a>(
        &'a self,
        _target: &'a RiffDbDialTarget,
        predecessor_capability_id: &'a str,
        _audience: &'a str,
        _lifetime_seconds: u64,
    ) -> PortFuture<'a, RotatedOperatorCredential> {
        Box::pin(async move {
            self.rotated_predecessors
                .lock()
                .expect("lock")
                .push(predecessor_capability_id.to_owned());
            self.next_rotation
                .lock()
                .expect("lock")
                .clone()
                .ok_or_else(|| PortError::Permanent("no mock rotation configured".to_owned()))
        })
    }

    fn revoke_replaced_capability<'a>(
        &'a self,
        _target: &'a RiffDbDialTarget,
        capability_id: &'a str,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move {
            self.revoked_capabilities
                .lock()
                .expect("lock")
                .push(capability_id.to_owned());
            Ok(())
        })
    }

    fn mint_replication_capability<'a>(
        &'a self,
        _target: &'a RiffDbDialTarget,
        _audience: &'a str,
        _lifetime_seconds: u64,
    ) -> PortFuture<'a, Zeroizing<String>> {
        Box::pin(async move { Ok(Zeroizing::new("tok-repl".to_owned())) })
    }

    fn get_cluster_status<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move {
            let state = self.raft.lock().expect("lock");
            if let Some(view) = state.status_for(&target.tls_server_name) {
                return Ok(ClusterRpcOutcome::Status(view));
            }
            Ok(ClusterRpcOutcome::Refused(
                ClusterRefusalKind::NotConfigured,
            ))
        })
    }

    fn cluster_initialize<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        _request_id: &'a [u8; 16],
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move {
            let mut state = self.raft.lock().expect("lock");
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
            hold[0] = u8::try_from(node_id).unwrap_or(1);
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
                history_incarnation: state.history_incarnation,
            }))
        })
    }

    fn cluster_add_learner<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        request_id: &'a [u8; 16],
        member_endpoint: &'a str,
        tls_identity: &'a str,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move {
            let mut state = self.raft.lock().expect("lock");
            let Some(answering) = state.status_for(&target.tls_server_name) else {
                return Ok(ClusterRpcOutcome::Refused(
                    ClusterRefusalKind::NotConfigured,
                ));
            };
            if answering.answering_node_id != state.designated_node_id {
                return Ok(ClusterRpcOutcome::Refused(ClusterRefusalKind::NotLeader));
            }
            if state.seen_add_requests.contains_key(request_id) {
                return Ok(ClusterRpcOutcome::Status(
                    state
                        .status_for(&target.tls_server_name)
                        .expect("answering member"),
                ));
            }
            let node_id = state.next_node_id;
            state.next_node_id += 1;
            let mut hold = [0u8; 16];
            hold[0] = u8::try_from(node_id).unwrap_or(1);
            hold[15] = 0x01;
            state.members.push(ClusterMemberView {
                node_id,
                endpoint: member_endpoint.to_owned(),
                tls_identity: tls_identity.to_owned(),
                registration_hold: hold,
                voter: false,
            });
            state.seen_add_requests.insert(*request_id, node_id);
            Ok(ClusterRpcOutcome::Status(
                state
                    .status_for(&target.tls_server_name)
                    .expect("answering member"),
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
            let mut state = self.raft.lock().expect("lock");
            if state
                .learners_behind
                .get(&node_id)
                .copied()
                .unwrap_or(false)
            {
                return Ok(ClusterRpcOutcome::Refused(
                    ClusterRefusalKind::LearnerBehind,
                ));
            }
            if let Some(member) = state.members.iter_mut().find(|m| m.node_id == node_id) {
                member.voter = true;
            }
            Ok(ClusterRpcOutcome::Status(
                state
                    .status_for(&target.tls_server_name)
                    .expect("answering member"),
            ))
        })
    }

    fn cluster_replace_voter<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        _request_id: &'a [u8; 16],
        voter_node_id: u64,
        learner_node_id: u64,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move {
            let mut state = self.raft.lock().expect("lock");
            if state
                .learners_behind
                .get(&learner_node_id)
                .copied()
                .unwrap_or(false)
            {
                return Ok(ClusterRpcOutcome::Refused(
                    ClusterRefusalKind::LearnerBehind,
                ));
            }
            state.members.retain(|m| m.node_id != voter_node_id);
            if let Some(learner) = state
                .members
                .iter_mut()
                .find(|m| m.node_id == learner_node_id)
            {
                learner.voter = true;
            }
            state.replaced_voters.push((voter_node_id, learner_node_id));
            Ok(ClusterRpcOutcome::Status(
                state
                    .status_for(&target.tls_server_name)
                    .expect("answering member"),
            ))
        })
    }

    fn cluster_remove_member<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        _request_id: &'a [u8; 16],
        node_id: u64,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move {
            let mut state = self.raft.lock().expect("lock");
            state.members.retain(|m| m.node_id != node_id);
            Ok(ClusterRpcOutcome::Status(
                state
                    .status_for(&target.tls_server_name)
                    .expect("answering member"),
            ))
        })
    }

    fn cluster_set_policy<'a>(
        &'a self,
        target: &'a RiffDbDialTarget,
        _request_id: &'a [u8; 16],
        policy: ClusterPolicyView,
    ) -> PortFuture<'a, ClusterRpcOutcome> {
        Box::pin(async move {
            let mut state = self.raft.lock().expect("lock");
            state.policy = policy;
            Ok(ClusterRpcOutcome::Status(
                state
                    .status_for(&target.tls_server_name)
                    .expect("answering member"),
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
            let mut state = self.raft.lock().expect("lock");
            if state.switchover_refuse_target_behind {
                return Ok(ClusterRpcOutcome::Refused(ClusterRefusalKind::TargetBehind));
            }
            state.designated_node_id = target_node_id;
            state.switchover_history.push(target_node_id);
            Ok(ClusterRpcOutcome::Status(
                state
                    .status_for(&target.tls_server_name)
                    .expect("answering member"),
            ))
        })
    }

    fn create_offline_backup<'a>(
        &'a self,
        _target: &'a RiffDbDialTarget,
        operation_id: &'a [u8; 16],
        backup_name: &'a str,
    ) -> PortFuture<'a, MaintenanceOpOutcome> {
        Box::pin(async move {
            let mut m = self.maintenance.lock().expect("lock");
            if let Some(holder) = &m.busy_holder {
                return Ok(MaintenanceOpOutcome::Busy {
                    holder: holder.clone(),
                    holder_operation_id: None,
                });
            }
            if let Some(existing) = m.operations.get(operation_id).cloned() {
                return Ok(existing);
            }
            m.created_backups
                .push((*operation_id, backup_name.to_owned()));
            let outcome = match &m.fail_closed_with {
                Some(fc) => MaintenanceOpOutcome::FailedClosed {
                    failure_class: fc.clone(),
                },
                None => MaintenanceOpOutcome::Succeeded {
                    restored_history_incarnation: None,
                    restored_application_sequence: None,
                },
            };
            m.operations.insert(*operation_id, outcome.clone());
            Ok(outcome)
        })
    }

    fn retire_offline_backup<'a>(
        &'a self,
        _target: &'a RiffDbDialTarget,
        operation_id: &'a [u8; 16],
        backup_name: &'a str,
    ) -> PortFuture<'a, MaintenanceOpOutcome> {
        Box::pin(async move {
            let mut m = self.maintenance.lock().expect("lock");
            if let Some(holder) = &m.busy_holder {
                return Ok(MaintenanceOpOutcome::Busy {
                    holder: holder.clone(),
                    holder_operation_id: None,
                });
            }
            if let Some(existing) = m.operations.get(operation_id).cloned() {
                return Ok(existing);
            }
            m.retired_backups
                .push((*operation_id, backup_name.to_owned()));
            let outcome = MaintenanceOpOutcome::Succeeded {
                restored_history_incarnation: None,
                restored_application_sequence: None,
            };
            m.operations.insert(*operation_id, outcome.clone());
            Ok(outcome)
        })
    }

    fn restore_offline_backup<'a>(
        &'a self,
        _target: &'a RiffDbDialTarget,
        operation_id: &'a [u8; 16],
        backup_name: &'a str,
        confirm_replace_nonempty: bool,
    ) -> PortFuture<'a, MaintenanceOpOutcome> {
        Box::pin(async move {
            let mut m = self.maintenance.lock().expect("lock");
            if let Some(holder) = &m.busy_holder {
                return Ok(MaintenanceOpOutcome::Busy {
                    holder: holder.clone(),
                    holder_operation_id: None,
                });
            }
            if let Some(existing) = m.operations.get(operation_id).cloned() {
                return Ok(existing);
            }
            m.restored_backups.push((
                *operation_id,
                backup_name.to_owned(),
                confirm_replace_nonempty,
            ));
            let outcome = match &m.fail_closed_with {
                Some(fc) => MaintenanceOpOutcome::FailedClosed {
                    failure_class: fc.clone(),
                },
                None => MaintenanceOpOutcome::Succeeded {
                    restored_history_incarnation: Some(2),
                    restored_application_sequence: None,
                },
            };
            m.operations.insert(*operation_id, outcome.clone());
            Ok(outcome)
        })
    }

    fn restore_archived_backup<'a>(
        &'a self,
        _target: &'a RiffDbDialTarget,
        operation_id: &'a [u8; 16],
        backup_name: &'a str,
        archive_name: &'a str,
        stop_at_sequence: Option<u64>,
        confirm_replace_nonempty: bool,
    ) -> PortFuture<'a, MaintenanceOpOutcome> {
        Box::pin(async move {
            let mut m = self.maintenance.lock().expect("lock");
            if let Some(holder) = &m.busy_holder {
                return Ok(MaintenanceOpOutcome::Busy {
                    holder: holder.clone(),
                    holder_operation_id: None,
                });
            }
            if let Some(existing) = m.operations.get(operation_id).cloned() {
                return Ok(existing);
            }
            m.restored_archives.push((
                *operation_id,
                backup_name.to_owned(),
                archive_name.to_owned(),
                stop_at_sequence,
                confirm_replace_nonempty,
            ));
            let outcome = MaintenanceOpOutcome::Succeeded {
                restored_history_incarnation: Some(3),
                restored_application_sequence: stop_at_sequence.or(Some(42)),
            };
            m.operations.insert(*operation_id, outcome.clone());
            Ok(outcome)
        })
    }

    fn get_offline_maintenance_operation<'a>(
        &'a self,
        _target: &'a RiffDbDialTarget,
        operation_id: &'a [u8; 16],
    ) -> PortFuture<'a, MaintenanceOpOutcome> {
        Box::pin(async move {
            let m = self.maintenance.lock().expect("lock");
            Ok(m.operations
                .get(operation_id)
                .cloned()
                .unwrap_or(MaintenanceOpOutcome::NotFound))
        })
    }
}

/// In-memory S3-compatible object store exercising the real closed-inventory validator
/// and SHA-256 tamper verification (`WP-1047`).
#[derive(Default)]
pub(crate) struct MemoryObjectStore {
    pub(crate) buckets: Mutex<BTreeMap<(String, String), UploadedBucketEntry>>,
    pub(crate) deleted_prefixes: Mutex<Vec<String>>,
}

impl ObjectStoragePort for MemoryObjectStore {
    fn upload_backup<'a>(
        &'a self,
        spec: &'a ObjectStoreSpec,
        _creds: &'a S3Credentials,
        backup_name: &'a str,
        local_backup_dir: &'a Path,
    ) -> PortFuture<'a, UploadedBackupReceipt> {
        Box::pin(async move {
            let inventory = scan_and_verify_backup_dir(local_backup_dir, backup_name)
                .map_err(|err| PortError::Permanent(err.to_string()))?;
            let remote_prefix = remote_backup_prefix(&spec.prefix, backup_name);
            let mut files_sha256 = BTreeMap::new();
            let mut blobs = BTreeMap::new();
            for (name, (path, digest, _)) in &inventory.files {
                let bytes = fs::read(path)
                    .map_err(|err| PortError::Permanent(format!("read {name}: {err}")))?;
                files_sha256.insert(name.clone(), digest.clone());
                blobs.insert(name.clone(), bytes);
            }
            let index = BackupUploadIndexV1 {
                schema: UPLOAD_INDEX_SCHEMA_V1.to_owned(),
                backup_name: backup_name.to_owned(),
                manifest_sha256: inventory.manifest_sha256.clone(),
                files_sha256,
            };
            self.buckets
                .lock()
                .expect("lock")
                .insert((spec.bucket.clone(), remote_prefix.clone()), (index, blobs));
            Ok(UploadedBackupReceipt {
                manifest_sha256: inventory.manifest_sha256,
                object_store_uri: format!("s3://{}/{remote_prefix}", spec.bucket),
            })
        })
    }

    fn download_backup<'a>(
        &'a self,
        spec: &'a ObjectStoreSpec,
        _creds: &'a S3Credentials,
        backup_name: &'a str,
        expected_manifest_sha256: Option<&'a str>,
        destination_dir: &'a Path,
    ) -> PortFuture<'a, String> {
        Box::pin(async move {
            let remote_prefix = remote_backup_prefix(&spec.prefix, backup_name);
            let (index, blobs) = self
                .buckets
                .lock()
                .expect("lock")
                .get(&(spec.bucket.clone(), remote_prefix))
                .cloned()
                .ok_or_else(|| {
                    PortError::NotFound(format!("remote backup '{backup_name}' not found"))
                })?;
            let verified_sha =
                verify_downloaded_backup_bytes(&index, expected_manifest_sha256, &blobs)
                    .map_err(|err| PortError::Permanent(err.to_string()))?;
            fs::create_dir_all(destination_dir)
                .map_err(|err| PortError::Permanent(format!("mkdir: {err}")))?;
            for (name, bytes) in blobs {
                fs::write(destination_dir.join(name), bytes)
                    .map_err(|err| PortError::Permanent(format!("write: {err}")))?;
            }
            Ok(verified_sha)
        })
    }

    fn delete_backup<'a>(
        &'a self,
        spec: &'a ObjectStoreSpec,
        _creds: &'a S3Credentials,
        backup_name: &'a str,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let remote_prefix = remote_backup_prefix(&spec.prefix, backup_name);
            self.buckets
                .lock()
                .expect("lock")
                .remove(&(spec.bucket.clone(), remote_prefix.clone()));
            self.deleted_prefixes
                .lock()
                .expect("lock")
                .push(remote_prefix);
            Ok(())
        })
    }
}
