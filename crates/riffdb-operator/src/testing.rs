//! Deterministic in-memory Kubernetes & RiffDB admin test harness for
//! zero-sleep reconciliation, TLS, bootstrap, rotation, and safety tests.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use k8s_openapi::api::core::v1::{ConfigMap, PersistentVolumeClaim, Pod, Secret, Service};
use k8s_openapi::api::discovery::v1::EndpointSlice;
use k8s_openapi::api::networking::v1::NetworkPolicy;
use k8s_openapi::api::policy::v1::PodDisruptionBudget;
use serde_json::Value;
use zeroize::Zeroizing;

use crate::crd::{CommitAcknowledgementMode, RiffDBClusterStatus, RiffDBDatabaseStatus};
use crate::ports::{
    Clock, ClusterMemberView, ClusterPolicyView, ClusterRefusalKind, ClusterRpcOutcome,
    ClusterStatusView, DatabaseHealthSnapshot, ExecOutput, KubeStore, PortError, PortFuture,
    RiffDbAdminPort, RiffDbDialTarget, RotatedOperatorCredential,
};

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

/// Deterministic mock RiffDB admin port recording health checks, rotations, revocations, and Raft calls.
#[derive(Default)]
pub(crate) struct MockRiffDbAdminPort {
    pub(crate) health_by_token: Mutex<BTreeMap<String, DatabaseHealthSnapshot>>,
    pub(crate) next_rotation: Mutex<Option<RotatedOperatorCredential>>,
    pub(crate) rotated_predecessors: Mutex<Vec<String>>,
    pub(crate) revoked_capabilities: Mutex<Vec<String>>,
    pub(crate) raft: Mutex<MockRaftState>,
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
}
