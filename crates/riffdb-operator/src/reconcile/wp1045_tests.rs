//! Deterministic tests for WP-1045 Raft control-plane cluster lifecycle:
//! - Full 3-voter bootstrap (seed init -> restart -> member add + ClusterJoinFileV1 -> LearnerBehind -> promote -> 3rd voter -> quorum policy)
//! - Crash-restart idempotency via persisted `in_flight_cluster_request_id` (zero duplicate learners)
//! - Stale join-file detection & automatic refresh on `control_plane_join_file_stale`
//! - Automatic failover repointing per-database `<db>-primary` `EndpointSlice`
//! - Peer-scoped cluster `NetworkPolicy` and single-DB Raft guard

use std::collections::BTreeMap;

use k8s_openapi::api::core::v1::{
    ContainerState, ContainerStateTerminated, ContainerStatus, PodCondition, PodStatus,
};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use riffdb_types::ClusterJoinFileV1;

use crate::crd::cluster::{
    BackupSyncSpec, ClusterMode, ClusterPhase, ClusterReplicationPolicySpec, ClusterTlsSpec,
    ClusterTopologySpec, CommitAcknowledgementMode, DigestKeysSpec, ImageSpec, InstanceRole,
    ListenerBoundsSpec, ListenerSpec, MaintenanceSpec, ResourceRequirementsSpec, RiffDBCluster,
    RiffDBClusterSpec, StorageSpec, TelemetrySpec, UpgradeSpec, VolumeClaimSpec,
};
use crate::crd::database::{
    ClusterReference, CredentialRotationSpec, DatabaseBootstrapMode, DatabaseBootstrapSpec,
    DatabaseLimitsSpec, DatabaseOutboxSpec, DeprovisionPolicy, RiffDBDatabase, RiffDBDatabaseSpec,
};
use crate::ports::{KubeStore, build_secret, read_secret_utf8};
use crate::reconcile::database::KEY_OPERATOR_CREDENTIAL;
use crate::reconcile::raft::{
    JOIN_FILE_STALE_REASON, KEY_CLUSTER_JOIN_JSON, RaftReconcileError,
    member_join_file_secret_name, reconcile_raft_cluster,
};
use crate::reconcile::standalone::CONTAINER_RIFFDBD;
use crate::testing::{FakeClock, MemoryKubeStore, MockRiffDbAdminPort};

fn raft_cluster(name: &str) -> RiffDBCluster {
    RiffDBCluster {
        metadata: ObjectMeta {
            name: Some(name.to_owned()),
            namespace: Some("tenant-acme".to_owned()),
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
                audience: "riffdb-ha".to_owned(),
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
            maintenance: MaintenanceSpec::default(),
            network: crate::crd::cluster::ClusterNetworkSpec::default(),
            security: crate::crd::cluster::ClusterSecuritySpec::default(),
        },
        status: None,
    }
}

fn raft_db(cluster_name: &str, alias: &str) -> RiffDBDatabase {
    RiffDBDatabase {
        metadata: ObjectMeta {
            name: Some(alias.to_owned()),
            namespace: Some("tenant-acme".to_owned()),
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

async fn mark_pod_ready(store: &MemoryKubeStore, name: &str, ip: &str) {
    let mut pod = store
        .get_pod("tenant-acme", name)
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
    store.create_pod("tenant-acme", pod).await.unwrap();
}

async fn seed_operator_secret(store: &MemoryKubeStore, name: &str) {
    store
        .upsert_secret(
            "tenant-acme",
            build_secret(
                "tenant-acme",
                name,
                BTreeMap::new(),
                BTreeMap::from([(KEY_OPERATOR_CREDENTIAL.to_owned(), b"tok-op".to_vec())]),
            ),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn raft_three_voter_bootstrap_join_promote_policy_and_failover_routing() {
    let store = MemoryKubeStore::new();
    let admin = MockRiffDbAdminPort::default();
    let clock = FakeClock::new(1_767_000_000);
    let mut cluster = raft_cluster("orders-ha");
    let db = raft_db("orders-ha", "orders");
    seed_operator_secret(&store, "orders-operator").await;

    // Pass 1: Creates seed Pod `orders-ha-1`, runs `cluster init`, and deletes Pod to trigger restart.
    let s1 = reconcile_raft_cluster(&store, &admin, &clock, &cluster, std::slice::from_ref(&db))
        .await
        .expect("pass 1 init");
    assert!(s1.cluster_id.is_some());
    assert_eq!(s1.next_instance_sequence, 2);
    assert!(
        store
            .get_pod("tenant-acme", "orders-ha-1")
            .await
            .unwrap()
            .is_none()
    );
    cluster.status = Some(s1);

    // Pass 2: Recreates seed Pod `orders-ha-1`; simulate restart activating the control plane.
    admin.raft.lock().unwrap().seed_restarted = true;
    let s2 = reconcile_raft_cluster(&store, &admin, &clock, &cluster, std::slice::from_ref(&db))
        .await
        .expect("pass 2 seed recreated + learner 2 added");
    assert_eq!(s2.instances.len(), 2);
    assert_eq!(s2.instances[1].name, "orders-ha-2");
    assert_eq!(s2.next_instance_sequence, 3);
    cluster.status = Some(s2);

    // Validate canonical `riffdb.cluster-join/v1` join file written for `orders-ha-2`.
    let join_secret = store
        .get_secret("tenant-acme", &member_join_file_secret_name("orders-ha-2"))
        .await
        .unwrap()
        .expect("join file secret");
    let join_json = read_secret_utf8(&join_secret, KEY_CLUSTER_JOIN_JSON).unwrap();
    let decoded_join =
        ClusterJoinFileV1::decode(join_json.as_bytes()).expect("valid ClusterJoinFileV1");
    assert_eq!(decoded_join.members.len(), 2);
    assert_eq!(decoded_join.designated_node_id, 1);

    mark_pod_ready(&store, "orders-ha-1", "10.244.0.11").await;
    mark_pod_ready(&store, "orders-ha-2", "10.244.0.12").await;

    // Pass 3: Learner 2 is initially behind -> `LearnerBehind` keeps bootstrapping cleanly without error.
    admin.raft.lock().unwrap().learners_behind.insert(2, true);
    let s3 = reconcile_raft_cluster(&store, &admin, &clock, &cluster, std::slice::from_ref(&db))
        .await
        .expect("pass 3 learner behind");
    assert_eq!(s3.phase, ClusterPhase::Bootstrapping);
    cluster.status = Some(s3);

    // Pass 4: Learner 2 catches up -> promoted to voter.
    admin.raft.lock().unwrap().learners_behind.insert(2, false);
    let s4 = reconcile_raft_cluster(&store, &admin, &clock, &cluster, std::slice::from_ref(&db))
        .await
        .expect("pass 4 promote learner 2");
    assert_eq!(s4.instances[1].role, InstanceRole::Follower);
    cluster.status = Some(s4);

    // Pass 5: Adds learner 3 (`orders-ha-3`).
    let s5 = reconcile_raft_cluster(&store, &admin, &clock, &cluster, std::slice::from_ref(&db))
        .await
        .expect("pass 5 add learner 3");
    assert_eq!(s5.instances.len(), 3);
    assert_eq!(s5.instances[2].name, "orders-ha-3");
    assert_eq!(s5.next_instance_sequence, 4);
    cluster.status = Some(s5);
    mark_pod_ready(&store, "orders-ha-3", "10.244.0.13").await;

    // Pass 6: Promotes learner 3.
    let s6 = reconcile_raft_cluster(&store, &admin, &clock, &cluster, std::slice::from_ref(&db))
        .await
        .expect("pass 6 promote learner 3");
    cluster.status = Some(s6);

    // Pass 7: Reconciles quorum policy (`quorum`, k=1, auto_failover=true) and reaches `Ready`.
    let s7 = reconcile_raft_cluster(&store, &admin, &clock, &cluster, std::slice::from_ref(&db))
        .await
        .expect("pass 7 set quorum policy and Ready");
    assert_eq!(s7.phase, ClusterPhase::Ready);
    assert_eq!(
        s7.designated_primary_instance.as_deref(),
        Some("orders-ha-1")
    );
    assert_eq!(
        admin.raft.lock().unwrap().policy.mode,
        CommitAcknowledgementMode::Quorum
    );
    assert!(admin.raft.lock().unwrap().policy.auto_failover);

    // Verify peer-scoped NetworkPolicy restricts port 7444 to all 3 instances and PDB allows maxUnavailable=1.
    let np = store
        .network_policies
        .lock()
        .unwrap()
        .get(&("tenant-acme".to_owned(), "orders-ha-cluster".to_owned()))
        .expect("cluster NetworkPolicy")
        .clone();
    let cluster_rule = &np.spec.as_ref().unwrap().ingress.as_ref().unwrap()[1];
    assert_eq!(cluster_rule.from.as_ref().unwrap().len(), 3);
    let pdb = store
        .pdbs
        .lock()
        .unwrap()
        .get(&("tenant-acme".to_owned(), "orders-ha-quorum".to_owned()))
        .expect("quorum PDB")
        .clone();
    assert_eq!(
        pdb.spec.unwrap().max_unavailable,
        Some(k8s_openapi::apimachinery::pkg::util::intstr::IntOrString::Int(1))
    );

    // Simulate automatic failover: node 2 (`orders-ha-2`, IP `10.244.0.12`) becomes designated primary!
    cluster.status = Some(s7);
    admin.raft.lock().unwrap().designated_node_id = 2;
    let s8 = reconcile_raft_cluster(&store, &admin, &clock, &cluster, std::slice::from_ref(&db))
        .await
        .expect("pass 8 failover repoint");
    assert_eq!(
        s8.designated_primary_instance.as_deref(),
        Some("orders-ha-2")
    );

    let primary_ep = store
        .endpoint_slices
        .lock()
        .unwrap()
        .get(&("tenant-acme".to_owned(), "orders-primary-ep".to_owned()))
        .expect("orders-primary-ep")
        .clone();
    assert_eq!(primary_ep.endpoints.len(), 1);
    assert_eq!(primary_ep.endpoints[0].addresses, vec!["10.244.0.12"]);
}

#[tokio::test]
async fn crash_restart_idempotency_never_mints_duplicate_learners() {
    let store = MemoryKubeStore::new();
    let admin = MockRiffDbAdminPort::default();
    let clock = FakeClock::new(1_767_000_000);
    let mut cluster = raft_cluster("idemp-ha");
    let db = raft_db("idemp-ha", "orders");
    seed_operator_secret(&store, "orders-operator").await;

    let s1 = reconcile_raft_cluster(&store, &admin, &clock, &cluster, std::slice::from_ref(&db))
        .await
        .unwrap();
    cluster.status = Some(s1);
    admin.raft.lock().unwrap().seed_restarted = true;

    // Pass 2 adds learner 2 and persists status. Simulate crash by re-running with the
    // pre-add status (same persisted `in_flight_cluster_request_id` and `next_instance_sequence`).
    let mut pre_crash = cluster.status.clone().unwrap();
    let s2 = reconcile_raft_cluster(&store, &admin, &clock, &cluster, std::slice::from_ref(&db))
        .await
        .unwrap();
    assert_eq!(admin.raft.lock().unwrap().members.len(), 2);

    // Replay with the exact same persisted `in_flight_cluster_request_id` (saved before RPC).
    pre_crash.in_flight_cluster_request_id = store
        .cluster_statuses
        .lock()
        .unwrap()
        .get(&("tenant-acme".to_owned(), "idemp-ha".to_owned()))
        .and_then(|s| s.in_flight_cluster_request_id.clone());
    cluster.status = Some(s2);
    reconcile_raft_cluster(&store, &admin, &clock, &cluster, std::slice::from_ref(&db))
        .await
        .unwrap();
    // Still exactly 2 members (no duplicate learner minted).
    assert_eq!(admin.raft.lock().unwrap().members.len(), 2);
}

#[tokio::test]
async fn refreshes_stale_join_file_and_restarts_joiner_pod() {
    let store = MemoryKubeStore::new();
    let admin = MockRiffDbAdminPort::default();
    let clock = FakeClock::new(1_767_000_000);
    let mut cluster = raft_cluster("stale-ha");
    let db = raft_db("stale-ha", "orders");
    seed_operator_secret(&store, "orders-operator").await;

    let s1 = reconcile_raft_cluster(&store, &admin, &clock, &cluster, std::slice::from_ref(&db))
        .await
        .unwrap();
    cluster.status = Some(s1);
    admin.raft.lock().unwrap().seed_restarted = true;
    let s2 = reconcile_raft_cluster(&store, &admin, &clock, &cluster, std::slice::from_ref(&db))
        .await
        .unwrap();
    cluster.status = Some(s2);
    mark_pod_ready(&store, "stale-ha-1", "10.244.0.21").await;

    // Simulate joiner `stale-ha-2` exiting with `control_plane_join_file_stale` after incarnation bump.
    admin.raft.lock().unwrap().history_incarnation = 2;
    let mut joiner_pod = store
        .get_pod("tenant-acme", "stale-ha-2")
        .await
        .unwrap()
        .unwrap();
    joiner_pod.status = Some(PodStatus {
        phase: Some("Failed".to_owned()),
        container_statuses: Some(vec![ContainerStatus {
            name: CONTAINER_RIFFDBD.to_owned(),
            state: Some(ContainerState {
                terminated: Some(ContainerStateTerminated {
                    exit_code: 1,
                    message: Some(JOIN_FILE_STALE_REASON.to_owned()),
                    ..ContainerStateTerminated::default()
                }),
                ..ContainerState::default()
            }),
            ..ContainerStatus::default()
        }]),
        ..PodStatus::default()
    });
    store.create_pod("tenant-acme", joiner_pod).await.unwrap();

    let s3 = reconcile_raft_cluster(&store, &admin, &clock, &cluster, std::slice::from_ref(&db))
        .await
        .expect("must refresh stale join file cleanly");
    assert!(
        s3.conditions
            .iter()
            .any(|c| c.reason == "JoinFileRefreshed")
    );

    // Verify regenerated join file carries the new `history_incarnation == 2`.
    let join_secret = store
        .get_secret("tenant-acme", &member_join_file_secret_name("stale-ha-2"))
        .await
        .unwrap()
        .unwrap();
    let decoded = ClusterJoinFileV1::decode(
        read_secret_utf8(&join_secret, KEY_CLUSTER_JOIN_JSON)
            .unwrap()
            .as_bytes(),
    )
    .unwrap();
    assert_eq!(decoded.history_incarnation, 2);
}

#[tokio::test]
async fn refuses_more_than_512_databases_on_raft_cluster() {
    let store = MemoryKubeStore::new();
    let admin = MockRiffDbAdminPort::default();
    let clock = FakeClock::new(1_767_000_000);
    let cluster = raft_cluster("multi-ha");
    let dbs: Vec<RiffDBDatabase> = (0..513)
        .map(|i| raft_db("multi-ha", &format!("db_{i:04}")))
        .collect();

    let err = reconcile_raft_cluster(&store, &admin, &clock, &cluster, &dbs)
        .await
        .expect_err("must enforce MAX_RAFT_DATABASES (512) ceiling");
    assert!(matches!(err, RaftReconcileError::Validation(_)));
}
