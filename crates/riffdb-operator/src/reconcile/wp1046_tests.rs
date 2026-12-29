//! Deterministic tests for WP-1046 Day-2 Raft operations:
//! - Follower-first zero-downtime rolling upgrade (`0.3.0` -> `0.3.1`) with pre-upgrade backup gate,
//!   PDB locking (`maxUnavailable: 0`), `TARGET_BEHIND` clean backoff, and lossless `cluster switchover`
//! - Planned `preferredPrimaryByDatabase` switchover
//! - Out-of-band rollback quarantine (`control_plane_rollback_detected`) halting rollout with ZERO automatic replacement
//! - Explicit declarative `spec.maintenance.replaceVoter` allocating fresh monotonic `<cluster>-4` (never reusing `<cluster>-2` identity)

use std::collections::BTreeMap;

use k8s_openapi::api::core::v1::{
    ContainerState, ContainerStateTerminated, ContainerStatus, PodCondition, PodStatus,
};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
use zeroize::Zeroizing;

use crate::crd::cluster::{
    BackupSyncSpec, ClusterMode, ClusterPhase, ClusterReplicationPolicySpec, ClusterTlsSpec,
    ClusterTopologySpec, CommitAcknowledgementMode, DigestKeysSpec, ImageSpec, InstanceRole,
    ListenerBoundsSpec, ListenerSpec, MaintenanceSpec, ResourceRequirementsSpec, RiffDBCluster,
    RiffDBClusterSpec, StorageSpec, TelemetrySpec, UpgradeSpec, VolumeClaimSpec,
    VoterReplacementIntent,
};
use crate::crd::database::{
    ClusterReference, CredentialRotationSpec, DatabaseBootstrapMode, DatabaseBootstrapSpec,
    DatabaseLimitsSpec, DatabaseOutboxSpec, DeprovisionPolicy, RiffDBDatabase, RiffDBDatabaseSpec,
};
use crate::ports::{ClusterRpcOutcome, KubeStore, RiffDbAdminPort, RiffDbDialTarget, build_secret};
use crate::reconcile::database::KEY_OPERATOR_CREDENTIAL;
use crate::reconcile::raft::{ROLLBACK_QUARANTINE_REASON, reconcile_raft_cluster};
use crate::reconcile::replacement::{ReplacementOutcome, reconcile_explicit_voter_replacement};
use crate::reconcile::standalone::CONTAINER_RIFFDBD;
use crate::reconcile::upgrade::{
    UpgradeStepOutcome, reconcile_preferred_primary_switchover, reconcile_raft_rolling_upgrade,
};
use crate::testing::{FakeClock, MemoryKubeStore, MockRiffDbAdminPort};

fn base_cluster(name: &str) -> RiffDBCluster {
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

fn base_db(cluster_name: &str) -> RiffDBDatabase {
    RiffDBDatabase {
        metadata: ObjectMeta {
            name: Some("orders".to_owned()),
            namespace: Some("tenant-acme".to_owned()),
            generation: Some(1),
            ..ObjectMeta::default()
        },
        spec: RiffDBDatabaseSpec {
            cluster_ref: ClusterReference {
                name: cluster_name.to_owned(),
            },
            alias: "orders".to_owned(),
            environment: "production".to_owned(),
            outbox: DatabaseOutboxSpec::default(),
            limits: DatabaseLimitsSpec::default(),
            suspended: false,
            replication: None,
            archives: Vec::new(),
            bootstrap: DatabaseBootstrapSpec {
                mode: DatabaseBootstrapMode::External,
                operator_secret_name: "orders-operator".to_owned(),
                readiness_secret_name: "orders-readiness".to_owned(),
                from_backup: None,
                credential_rotation: CredentialRotationSpec::default(),
            },
            deprovision_policy: DeprovisionPolicy::Retain,
        },
        status: None,
    }
}

async fn mark_ready(store: &MemoryKubeStore, name: &str, ip: &str) {
    let mut pod = store.get_pod("tenant-acme", name).await.unwrap().unwrap();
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

async fn bootstrap_ready_three_voter_cluster(
    name: &str,
) -> (
    MemoryKubeStore,
    MockRiffDbAdminPort,
    FakeClock,
    RiffDBCluster,
    RiffDBDatabase,
) {
    let store = MemoryKubeStore::new();
    let admin = MockRiffDbAdminPort::default();
    let clock = FakeClock::new(1_767_000_000);
    let mut cluster = base_cluster(name);
    let db = base_db(name);

    store
        .upsert_secret(
            "tenant-acme",
            build_secret(
                "tenant-acme",
                "orders-operator",
                BTreeMap::new(),
                BTreeMap::from([(KEY_OPERATOR_CREDENTIAL.to_owned(), b"tok-op".to_vec())]),
            ),
        )
        .await
        .unwrap();

    // Run convergence passes to reach Ready 3-voter quorum.
    let s1 = reconcile_raft_cluster(&store, &admin, &clock, &cluster, std::slice::from_ref(&db))
        .await
        .unwrap();
    cluster.status = Some(s1);
    admin.raft.lock().unwrap().seed_restarted = true;

    let s2 = reconcile_raft_cluster(&store, &admin, &clock, &cluster, std::slice::from_ref(&db))
        .await
        .unwrap();
    cluster.status = Some(s2);
    mark_ready(&store, &format!("{name}-1"), "10.244.0.11").await;
    mark_ready(&store, &format!("{name}-2"), "10.244.0.12").await;

    let s3 = reconcile_raft_cluster(&store, &admin, &clock, &cluster, std::slice::from_ref(&db))
        .await
        .unwrap();
    cluster.status = Some(s3);

    let s4 = reconcile_raft_cluster(&store, &admin, &clock, &cluster, std::slice::from_ref(&db))
        .await
        .unwrap();
    cluster.status = Some(s4);
    mark_ready(&store, &format!("{name}-3"), "10.244.0.13").await;

    let s5 = reconcile_raft_cluster(&store, &admin, &clock, &cluster, std::slice::from_ref(&db))
        .await
        .unwrap();
    cluster.status = Some(s5);

    let s6 = reconcile_raft_cluster(&store, &admin, &clock, &cluster, std::slice::from_ref(&db))
        .await
        .unwrap();
    assert_eq!(s6.phase, ClusterPhase::Ready);
    cluster.status = Some(s6);
    (store, admin, clock, cluster, db)
}

fn dial_for(cluster_name: &str, inst: &str) -> RiffDbDialTarget {
    let dns = format!("{inst}.{cluster_name}-members.tenant-acme.svc");
    RiffDbDialTarget {
        endpoint: format!("https://{dns}:7443"),
        tls_server_name: dns,
        trust_root_pem: "ca".to_owned(),
        database_alias: "orders".to_owned(),
        bearer_token: Zeroizing::new("tok-op".to_owned()),
    }
}

#[tokio::test]
async fn rolling_upgrade_gates_on_backup_upgrades_followers_handles_target_behind_and_switches_over()
 {
    let (store, admin, clock, mut cluster, db) =
        bootstrap_ready_three_voter_cluster("upg-ha").await;
    cluster.spec.image.tag = Some("0.3.1".to_owned());
    let mut status = cluster.status.clone().unwrap();
    let dial1 = dial_for("upg-ha", "upg-ha-1");

    let ClusterRpcOutcome::Status(cs) = admin.get_cluster_status(&dial1).await.unwrap() else {
        panic!("expected cluster status");
    };

    // 1. Blocked when `requireBackupBeforeUpgrade: true` and backup is not yet verified.
    let step0 = reconcile_raft_rolling_upgrade(
        &store,
        &admin,
        &clock,
        &cluster,
        &db,
        &mut status,
        &dial1,
        &cs,
        false,
    )
    .await
    .unwrap();
    assert_eq!(step0, UpgradeStepOutcome::AwaitingPreUpgradeBackup);

    // 2. Backup verified -> upgrades follower 2 first and locks PDB maxUnavailable=0.
    let step1 = reconcile_raft_rolling_upgrade(
        &store,
        &admin,
        &clock,
        &cluster,
        &db,
        &mut status,
        &dial1,
        &cs,
        true,
    )
    .await
    .unwrap();
    assert_eq!(step1, UpgradeStepOutcome::UpgradedFollower);
    assert_eq!(
        status.instances[1].running_image,
        "ghcr.io/riffdb/riffdb:0.3.1"
    );
    let pdb = store
        .pdbs
        .lock()
        .unwrap()
        .get(&("tenant-acme".to_owned(), "upg-ha-quorum".to_owned()))
        .unwrap()
        .clone();
    assert_eq!(pdb.spec.unwrap().max_unavailable, Some(IntOrString::Int(0)));

    // Mark follower 2 ready -> upgrades follower 3 next.
    status.instances[1].ready = true;
    mark_ready(&store, "upg-ha-2", "10.244.0.12").await;
    let step2 = reconcile_raft_rolling_upgrade(
        &store,
        &admin,
        &clock,
        &cluster,
        &db,
        &mut status,
        &dial1,
        &cs,
        true,
    )
    .await
    .unwrap();
    assert_eq!(step2, UpgradeStepOutcome::UpgradedFollower);
    assert_eq!(
        status.instances[2].running_image,
        "ghcr.io/riffdb/riffdb:0.3.1"
    );

    // Mark follower 3 ready -> attempts switchover; simulate TARGET_BEHIND -> defers cleanly.
    status.instances[2].ready = true;
    mark_ready(&store, "upg-ha-3", "10.244.0.13").await;
    admin.raft.lock().unwrap().switchover_refuse_target_behind = true;
    let step3 = reconcile_raft_rolling_upgrade(
        &store,
        &admin,
        &clock,
        &cluster,
        &db,
        &mut status,
        &dial1,
        &cs,
        true,
    )
    .await
    .unwrap();
    assert_eq!(step3, UpgradeStepOutcome::SwitchoverTargetBehind);
    assert_eq!(
        status.designated_primary_instance.as_deref(),
        Some("upg-ha-1")
    );

    // Clear TARGET_BEHIND -> lossless switchover moves primary to upgraded follower 2!
    admin.raft.lock().unwrap().switchover_refuse_target_behind = false;
    let step4 = reconcile_raft_rolling_upgrade(
        &store,
        &admin,
        &clock,
        &cluster,
        &db,
        &mut status,
        &dial1,
        &cs,
        true,
    )
    .await
    .unwrap();
    assert_eq!(step4, UpgradeStepOutcome::SwitchedOverPrimary);
    assert_eq!(
        status.designated_primary_instance.as_deref(),
        Some("upg-ha-2")
    );
    assert_eq!(status.instances[0].role, InstanceRole::Follower);

    // Former primary (`upg-ha-1`) now upgrades as a follower!
    let dial2 = dial_for("upg-ha", "upg-ha-2");
    let ClusterRpcOutcome::Status(cs2) = admin.get_cluster_status(&dial2).await.unwrap() else {
        panic!("expected cluster status");
    };
    let step5 = reconcile_raft_rolling_upgrade(
        &store,
        &admin,
        &clock,
        &cluster,
        &db,
        &mut status,
        &dial2,
        &cs2,
        true,
    )
    .await
    .unwrap();
    assert_eq!(step5, UpgradeStepOutcome::UpgradedFollower);
    assert_eq!(
        status.instances[0].running_image,
        "ghcr.io/riffdb/riffdb:0.3.1"
    );

    // All 3 instances upgraded -> UpToDate!
    status.instances[0].ready = true;
    let step6 = reconcile_raft_rolling_upgrade(
        &store,
        &admin,
        &clock,
        &cluster,
        &db,
        &mut status,
        &dial2,
        &cs2,
        true,
    )
    .await
    .unwrap();
    assert_eq!(step6, UpgradeStepOutcome::UpToDate);
}

#[tokio::test]
async fn preferred_primary_maintenance_directive_triggers_lossless_switchover() {
    let (store, admin, clock, mut cluster, _db) =
        bootstrap_ready_three_voter_cluster("pref-ha").await;
    cluster
        .spec
        .maintenance
        .preferred_primary_by_database
        .insert("orders".to_owned(), "pref-ha-3".to_owned());
    let mut status = cluster.status.clone().unwrap();
    let dial1 = dial_for("pref-ha", "pref-ha-1");

    let switched = reconcile_preferred_primary_switchover(
        &store,
        &admin,
        &clock,
        &cluster,
        "orders",
        &mut status,
        &dial1,
    )
    .await
    .unwrap();
    assert!(switched);
    assert_eq!(
        status.designated_primary_instance.as_deref(),
        Some("pref-ha-3")
    );
    assert_eq!(admin.raft.lock().unwrap().switchover_history, vec![3]);
}

#[tokio::test]
async fn rollback_quarantine_halts_without_auto_replacement_until_explicit_replace_voter() {
    let (store, admin, clock, mut cluster, db) =
        bootstrap_ready_three_voter_cluster("quar-ha").await;

    // Simulate `quar-ha-2` exiting with `control_plane_rollback_detected`.
    let mut bad_pod = store
        .get_pod("tenant-acme", "quar-ha-2")
        .await
        .unwrap()
        .unwrap();
    bad_pod.status = Some(PodStatus {
        phase: Some("Failed".to_owned()),
        container_statuses: Some(vec![ContainerStatus {
            name: CONTAINER_RIFFDBD.to_owned(),
            state: Some(ContainerState {
                terminated: Some(ContainerStateTerminated {
                    exit_code: 1,
                    message: Some(ROLLBACK_QUARANTINE_REASON.to_owned()),
                    ..ContainerStateTerminated::default()
                }),
                ..ContainerState::default()
            }),
            ..ContainerStatus::default()
        }]),
        ..PodStatus::default()
    });
    store.create_pod("tenant-acme", bad_pod).await.unwrap();

    // Ordinary reconcile MUST halt with ActionRequired + RollbackQuarantined and NEVER auto-replace!
    let halted =
        reconcile_raft_cluster(&store, &admin, &clock, &cluster, std::slice::from_ref(&db))
            .await
            .unwrap();
    assert_eq!(halted.phase, ClusterPhase::ActionRequired);
    assert!(
        halted
            .conditions
            .iter()
            .any(|c| c.type_ == "RollbackQuarantined" && c.status == "True")
    );
    assert_eq!(halted.next_instance_sequence, 4);
    assert!(admin.raft.lock().unwrap().replaced_voters.is_empty());

    // Now operator explicitly declares `spec.maintenance.replaceVoter` for `quar-ha-2`.
    cluster.spec.maintenance.replace_voter = Some(VoterReplacementIntent {
        instance_name: "quar-ha-2".to_owned(),
        reason: "rollback-quarantined".to_owned(),
    });
    let mut status = halted;
    let dial1 = dial_for("quar-ha", "quar-ha-1");
    let ClusterRpcOutcome::Status(cs1) = admin.get_cluster_status(&dial1).await.unwrap() else {
        panic!("expected cluster status");
    };

    // Pass 1: Mints fresh monotonic `<cluster>-4` (never reusing `quar-ha-2` identity!).
    let out1 = reconcile_explicit_voter_replacement(
        &store,
        &admin,
        &clock,
        &cluster,
        &db,
        &mut status,
        &dial1,
        &cs1,
    )
    .await
    .unwrap();
    assert_eq!(
        out1,
        ReplacementOutcome::ReplacementLearnerAdded {
            learner_instance: "quar-ha-4".to_owned()
        }
    );
    assert_eq!(status.next_instance_sequence, 5);
    assert_ne!(
        status.instances.last().unwrap().tls_identity,
        status.instances[1].tls_identity
    );

    // Pass 2: Mark `quar-ha-4` Ready, simulate LearnerBehind -> waits safely.
    status.instances.last_mut().unwrap().ready = true;
    mark_ready(&store, "quar-ha-4", "10.244.0.14").await;
    admin.raft.lock().unwrap().learners_behind.insert(4, true);
    let ClusterRpcOutcome::Status(cs2) = admin.get_cluster_status(&dial1).await.unwrap() else {
        panic!("expected cluster status");
    };
    let out2 = reconcile_explicit_voter_replacement(
        &store,
        &admin,
        &clock,
        &cluster,
        &db,
        &mut status,
        &dial1,
        &cs2,
    )
    .await
    .unwrap();
    assert_eq!(
        out2,
        ReplacementOutcome::WaitingForLearnerCatchUp {
            learner_instance: "quar-ha-4".to_owned()
        }
    );

    // Pass 3: Learner 4 caught up -> `ChangeCluster(ReplaceVoter(2, 4))`, deletes old pod `quar-ha-2`, updates NetworkPolicy!
    admin.raft.lock().unwrap().learners_behind.insert(4, false);
    let out3 = reconcile_explicit_voter_replacement(
        &store,
        &admin,
        &clock,
        &cluster,
        &db,
        &mut status,
        &dial1,
        &cs2,
    )
    .await
    .unwrap();
    assert_eq!(
        out3,
        ReplacementOutcome::VoterReplaced {
            old_instance: "quar-ha-2".to_owned(),
            new_instance: "quar-ha-4".to_owned()
        }
    );
    assert_eq!(admin.raft.lock().unwrap().replaced_voters, vec![(2, 4)]);
    assert!(
        store
            .get_pod("tenant-acme", "quar-ha-2")
            .await
            .unwrap()
            .is_none()
    );
    assert!(!status.instances.iter().any(|i| i.name == "quar-ha-2"));
    assert!(
        status
            .instances
            .iter()
            .any(|i| i.name == "quar-ha-4" && i.role == InstanceRole::Follower)
    );
}
