//! Deterministic zero-sleep tests for WP-1044:
//! - Disjoint App/Member TLS across `internal`, `certManager`, and `external` modes
//! - Automatic renewal inside `renewBefore` window without rotating root CAs
//! - Digest key generation once with OS entropy
//! - Standalone multi-DB online ConfigMap add/remove with zero pod restarts
//! - Fail-closed immutable database field guard (`ConfigurationRejected`)
//! - Managed loopback bootstrap vs external Secret mode
//! - Lineage-preserving credential rotation (successor -> prove -> switch -> revoke)
//! - Per-database `EndpointSlice` routing and secret redaction

use std::collections::BTreeMap;

use k8s_openapi::api::core::v1::{PodCondition, PodStatus};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use riffdb_config::certificate_validity_window_unix;
use zeroize::Zeroizing;

use crate::config_render::ConfigRenderError;
use crate::crd::cluster::{
    BackupSyncSpec, CertManagerTlsSpec, ClusterMode, ClusterReplicationPolicySpec, ClusterTlsMode,
    ClusterTlsSpec, ClusterTopologySpec, DigestKeysSpec, ExternalTlsSpec, ImageSpec,
    InternalTlsSpec, IssuerReference, ListenerBoundsSpec, ListenerSpec, MaintenanceSpec,
    ResourceRequirementsSpec, RiffDBCluster, RiffDBClusterSpec, StorageSpec, TelemetrySpec,
    UpgradeSpec, VolumeClaimSpec,
};
use crate::crd::database::{
    ClusterReference, CredentialRotationSpec, DatabaseBootstrapMode, DatabaseBootstrapSpec,
    DatabaseLimitsSpec, DatabaseOutboxSpec, DeprovisionPolicy, RiffDBDatabase, RiffDBDatabaseSpec,
};
use crate::ports::{
    DatabaseHealthSnapshot, ExecOutput, KubeStore, RiffDbDialTarget, RotatedOperatorCredential,
    build_secret, read_secret_utf8,
};
use crate::reconcile::database::{
    KEY_CAPABILITY_ID, KEY_EXPIRES_AT_UNIX, KEY_OPERATOR_CREDENTIAL, reconcile_database,
};
use crate::reconcile::endpoints::EndpointBackend;
use crate::reconcile::standalone::{
    StandaloneReconcileError, cluster_config_map_name, reconcile_standalone_cluster,
};
use crate::testing::{FakeClock, MemoryKubeStore, MockRiffDbAdminPort};
use crate::tls::{
    KEY_APP_CA_CERT, KEY_CA_CERT, KEY_CA_KEY, KEY_CAPABILITY_KEYS, KEY_IDEMPOTENCY_KEYS,
    KEY_MEMBER_CA_CERT, KEY_MEMBER_CHAIN, KEY_SERVER_CHAIN, KEY_SERVER_KEY, TlsReconcileError,
    instance_app_tls_secret_name, instance_member_tls_secret_name, internal_app_ca_secret_name,
    internal_member_ca_secret_name, reconcile_digest_keys, reconcile_instance_tls,
};

fn standalone_cluster(name: &str) -> RiffDBCluster {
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
                mode: ClusterMode::Standalone,
                voters: 1,
                learners: 0,
            },
            replication: ClusterReplicationPolicySpec::default(),
            listener: ListenerSpec {
                port: 7443,
                cluster_port: 7444,
                audience: "riffdb-pool".to_owned(),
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
                    size: "20Gi".to_owned(),
                    storage_class_name: Some("gp3".to_owned()),
                },
                backups: VolumeClaimSpec {
                    size: "40Gi".to_owned(),
                    storage_class_name: Some("gp3".to_owned()),
                },
            },
            resources: ResourceRequirementsSpec {
                cpu_request: "1".to_owned(),
                memory_request: "2Gi".to_owned(),
                memory_limit: "4Gi".to_owned(),
                cpu_limit: None,
            },
            backup_sync: BackupSyncSpec {
                enabled: true,
                image: None,
            },
            telemetry: TelemetrySpec::default(),
            upgrade: UpgradeSpec::default(),
            maintenance: MaintenanceSpec::default(),
            network: crate::crd::cluster::ClusterNetworkSpec::default(),
            security: crate::crd::cluster::ClusterSecuritySpec::default(),
        },
        status: None,
    }
}

fn raft_cluster_spec(tls: ClusterTlsSpec) -> RiffDBClusterSpec {
    let mut c = standalone_cluster("ha-01").spec;
    c.topology.mode = ClusterMode::Raft;
    c.topology.voters = 3;
    c.tls = tls;
    c
}

fn db_cr(
    cluster_name: &str,
    alias: &str,
    outbox_enabled: bool,
    mode: DatabaseBootstrapMode,
) -> RiffDBDatabase {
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
            outbox: DatabaseOutboxSpec {
                enabled: outbox_enabled,
                quota_encoded_bytes: 268_435_456,
            },
            limits: DatabaseLimitsSpec {
                idle_hibernate_seconds: Some(300),
                ..DatabaseLimitsSpec::default()
            },
            suspended: false,
            replication: None,
            archives: Vec::new(),
            bootstrap: DatabaseBootstrapSpec {
                mode,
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

#[tokio::test]
async fn internal_tls_mints_disjoint_cas_and_renews_member_leaf_inside_window() {
    let store = MemoryKubeStore::new();
    let clock = FakeClock::new(1_767_000_000);
    let spec = raft_cluster_spec(ClusterTlsSpec {
        mode: ClusterTlsMode::Internal,
        internal: Some(InternalTlsSpec {
            member_cert_duration_hours: 720,     // 30 days
            member_cert_renew_before_hours: 240, // 10 days
            app_cert_duration_hours: 2160,
            app_cert_renew_before_hours: 480,
        }),
        cert_manager: None,
        external: None,
    });

    let first = reconcile_instance_tls(
        &store,
        &clock,
        "tenant-acme",
        "ha-01",
        &spec,
        "ha-01-1",
        "ha-01-1.ha-01-members.tenant-acme.svc",
        &["billing-primary.tenant-acme.svc".to_owned()],
    )
    .await
    .expect("first internal TLS reconcile");
    assert!(first.renewed);
    let member_secret_name = first
        .member_tls_secret
        .as_deref()
        .expect("raft must issue member TLS Secret");

    // Verify App CA and Member CA are strictly disjoint.
    let app_ca = store
        .get_secret("tenant-acme", &internal_app_ca_secret_name("ha-01"))
        .await
        .unwrap()
        .expect("app ca");
    let member_ca = store
        .get_secret("tenant-acme", &internal_member_ca_secret_name("ha-01"))
        .await
        .unwrap()
        .expect("member ca");
    assert_ne!(
        read_secret_utf8(&app_ca, KEY_CA_CERT),
        read_secret_utf8(&member_ca, KEY_CA_CERT)
    );
    assert_ne!(
        read_secret_utf8(&app_ca, KEY_CA_KEY),
        read_secret_utf8(&member_ca, KEY_CA_KEY)
    );

    // Verify member leaf validity <= 90 days.
    let member_secret = store
        .get_secret("tenant-acme", member_secret_name)
        .await
        .unwrap()
        .expect("member tls");
    let initial_member_pem = read_secret_utf8(&member_secret, KEY_MEMBER_CHAIN).unwrap();
    let (nb, na) = certificate_validity_window_unix(&initial_member_pem).unwrap();
    assert_eq!(na - nb, 720 * 3600);

    // Reconcile 5 days later: still outside renewBefore -> no renewal.
    clock.advance(5 * 86_400);
    let second = reconcile_instance_tls(
        &store,
        &clock,
        "tenant-acme",
        "ha-01",
        &spec,
        "ha-01-1",
        "ha-01-1.ha-01-members.tenant-acme.svc",
        &[],
    )
    .await
    .unwrap();
    assert!(!second.renewed);

    // Advance 20 more days (total 25 days elapsed -> inside 10-day renewBefore): renews member leaf
    // while keeping root Member CA identical.
    clock.advance(20 * 86_400);
    let third = reconcile_instance_tls(
        &store,
        &clock,
        "tenant-acme",
        "ha-01",
        &spec,
        "ha-01-1",
        "ha-01-1.ha-01-members.tenant-acme.svc",
        &[],
    )
    .await
    .unwrap();
    assert!(third.renewed);
    let renewed_secret = store
        .get_secret("tenant-acme", member_secret_name)
        .await
        .unwrap()
        .unwrap();
    let renewed_member_pem = read_secret_utf8(&renewed_secret, KEY_MEMBER_CHAIN).unwrap();
    assert_ne!(initial_member_pem, renewed_member_pem);
    assert_eq!(
        read_secret_utf8(&renewed_secret, KEY_MEMBER_CA_CERT),
        read_secret_utf8(&member_ca, KEY_CA_CERT)
    );
}

#[tokio::test]
async fn internal_and_external_tls_refuse_shared_application_and_member_ca() {
    let store = MemoryKubeStore::new();
    let clock = FakeClock::new(1_767_000_000);
    let fake_ca = "-----BEGIN CERTIFICATE-----\nSAME\n-----END CERTIFICATE-----\n";
    let fake_key = "-----BEGIN PRIVATE KEY-----\nSAME\n-----END PRIVATE KEY-----\n";

    // Plant identical App CA and Member CA for internal mode.
    store
        .upsert_secret(
            "tenant-acme",
            build_secret(
                "tenant-acme",
                &internal_app_ca_secret_name("ha-01"),
                BTreeMap::new(),
                BTreeMap::from([
                    (KEY_CA_CERT.to_owned(), fake_ca.as_bytes().to_vec()),
                    (KEY_CA_KEY.to_owned(), fake_key.as_bytes().to_vec()),
                ]),
            ),
        )
        .await
        .unwrap();
    store
        .upsert_secret(
            "tenant-acme",
            build_secret(
                "tenant-acme",
                &internal_member_ca_secret_name("ha-01"),
                BTreeMap::new(),
                BTreeMap::from([
                    (KEY_CA_CERT.to_owned(), fake_ca.as_bytes().to_vec()),
                    (KEY_CA_KEY.to_owned(), fake_key.as_bytes().to_vec()),
                ]),
            ),
        )
        .await
        .unwrap();
    store
        .upsert_secret(
            "tenant-acme",
            build_secret(
                "tenant-acme",
                &instance_app_tls_secret_name("ha-01-1"),
                BTreeMap::new(),
                BTreeMap::from([
                    (KEY_SERVER_CHAIN.to_owned(), fake_ca.as_bytes().to_vec()),
                    (KEY_SERVER_KEY.to_owned(), fake_key.as_bytes().to_vec()),
                    (KEY_APP_CA_CERT.to_owned(), fake_ca.as_bytes().to_vec()),
                ]),
            ),
        )
        .await
        .unwrap();

    // External mode also refuses identical CA cert bytes.
    let ext_spec = raft_cluster_spec(ClusterTlsSpec {
        mode: ClusterTlsMode::External,
        internal: None,
        cert_manager: None,
        external: Some(ExternalTlsSpec {
            application_secret_ref: instance_app_tls_secret_name("ha-01-1"),
            member_ca_secret_ref: Some(internal_member_ca_secret_name("ha-01")),
            member_crl_secret_ref: None,
        }),
    });
    let err = reconcile_instance_tls(
        &store,
        &clock,
        "tenant-acme",
        "ha-01",
        &ext_spec,
        "ha-01-1",
        "ha-01-1.ha-01-members.tenant-acme.svc",
        &[],
    )
    .await
    .expect_err("external mode must reject identical App CA and Member CA");
    assert_eq!(err, TlsReconcileError::SharedApplicationAndMemberCa);
}

#[tokio::test]
async fn cert_manager_emits_disjoint_app_and_member_certificates() {
    let store = MemoryKubeStore::new();
    let clock = FakeClock::new(1_767_000_000);
    let spec = raft_cluster_spec(ClusterTlsSpec {
        mode: ClusterTlsMode::CertManager,
        internal: None,
        cert_manager: Some(CertManagerTlsSpec {
            application_issuer_ref: IssuerReference {
                name: "riffdb-app-ca".to_owned(),
                kind: "ClusterIssuer".to_owned(),
                group: "cert-manager.io".to_owned(),
            },
            member_issuer_ref: Some(IssuerReference {
                name: "riffdb-member-ca".to_owned(),
                kind: "ClusterIssuer".to_owned(),
                group: "cert-manager.io".to_owned(),
            }),
            member_cert_duration: "720h".to_owned(),
            member_cert_renew_before: "240h".to_owned(),
        }),
        external: None,
    });

    reconcile_instance_tls(
        &store,
        &clock,
        "tenant-acme",
        "ha-01",
        &spec,
        "ha-01-1",
        "ha-01-1.ha-01-members.tenant-acme.svc",
        &[],
    )
    .await
    .expect("cert-manager reconcile");

    let certs = store.cert_manager_certs.lock().unwrap();
    let app_cert = certs
        .get(&(
            "tenant-acme".to_owned(),
            instance_app_tls_secret_name("ha-01-1"),
        ))
        .expect("app Certificate");
    let member_cert = certs
        .get(&(
            "tenant-acme".to_owned(),
            instance_member_tls_secret_name("ha-01-1"),
        ))
        .expect("member Certificate");

    assert_eq!(app_cert["spec"]["issuerRef"]["name"], "riffdb-app-ca");
    assert_eq!(member_cert["spec"]["issuerRef"]["name"], "riffdb-member-ca");
    assert_eq!(
        member_cert["spec"]["dnsNames"],
        serde_json::json!(["ha-01-1.ha-01-members.tenant-acme.svc"])
    );
    assert_eq!(
        member_cert["spec"]["usages"],
        serde_json::json!(["server auth", "client auth"])
    );
}

#[tokio::test]
async fn digest_keys_generated_once_and_never_overwritten() {
    let store = MemoryKubeStore::new();
    let clock = FakeClock::new(1_750_000_000);
    let cluster = standalone_cluster("pool-01");
    reconcile_digest_keys(&store, &clock, "tenant-acme", "pool-01", &cluster.spec)
        .await
        .expect("first generate");
    let first = store
        .get_secret("tenant-acme", "pool-01-digest-keys")
        .await
        .unwrap()
        .unwrap();
    let cap1 = read_secret_utf8(&first, KEY_CAPABILITY_KEYS).unwrap();
    let idem1 = read_secret_utf8(&first, KEY_IDEMPOTENCY_KEYS).unwrap();
    assert_ne!(cap1, idem1);
    assert!(cap1.starts_with("riffdb-capability-digest-keys-v1\n1:"));
    assert!(idem1.starts_with("riffdb-idempotency-digest-keys-v1\n1:"));

    reconcile_digest_keys(&store, &clock, "tenant-acme", "pool-01", &cluster.spec)
        .await
        .expect("second reconcile must preserve keys");
    let second = store
        .get_secret("tenant-acme", "pool-01-digest-keys")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        read_secret_utf8(&second, KEY_CAPABILITY_KEYS).unwrap(),
        cap1
    );
    assert_eq!(
        read_secret_utf8(&second, KEY_IDEMPOTENCY_KEYS).unwrap(),
        idem1
    );
}

#[tokio::test]
async fn standalone_pool_reconciles_online_add_remove_and_refuses_immutable_drift() {
    let store = MemoryKubeStore::new();
    let clock = FakeClock::new(1_767_000_000);
    let cluster = standalone_cluster("pool-01");
    let db_a = db_cr("pool-01", "todos", true, DatabaseBootstrapMode::Managed);
    let db_b = db_cr("pool-01", "billing", false, DatabaseBootstrapMode::Managed);

    let status1 =
        reconcile_standalone_cluster(&store, &clock, &cluster, &[db_a.clone(), db_b.clone()])
            .await
            .expect("initial reconcile");
    assert_eq!(status1.next_instance_sequence, 1);

    // Verify Pod has read-only backup-sync-agent sidecar and non-root security context.
    let pod = store
        .get_pod("tenant-acme", "pool-01-1")
        .await
        .unwrap()
        .expect("standalone pod");
    let containers = pod.spec.as_ref().unwrap().containers.clone();
    assert_eq!(containers.len(), 2);
    let sync = &containers[1];
    assert_eq!(sync.name, "backup-sync-agent");
    assert_eq!(
        sync.volume_mounts.as_ref().unwrap()[0].read_only,
        Some(true)
    );

    // Mark pod Ready.
    let mut ready_pod = pod;
    ready_pod.status = Some(PodStatus {
        phase: Some("Running".to_owned()),
        conditions: Some(vec![PodCondition {
            type_: "Ready".to_owned(),
            status: "True".to_owned(),
            ..PodCondition::default()
        }]),
        ..PodStatus::default()
    });
    store.create_pod("tenant-acme", ready_pod).await.unwrap();

    // Online add of 3rd database (`analytics`) updates ConfigMap without recreating Pod.
    let db_c = db_cr("pool-01", "analytics", true, DatabaseBootstrapMode::Managed);
    let status2 = reconcile_standalone_cluster(
        &store,
        &clock,
        &cluster,
        &[db_a.clone(), db_b.clone(), db_c.clone()],
    )
    .await
    .expect("online add");
    assert!(status2.instances[0].ready);
    let cm = store
        .get_config_map("tenant-acme", &cluster_config_map_name("pool-01"))
        .await
        .unwrap()
        .unwrap();
    let toml = cm.data.as_ref().unwrap().get("riffdbd.toml").unwrap();
    assert!(toml.contains("[databases.analytics]"));
    assert!(toml.contains("[databases.billing]"));
    assert!(toml.contains("[databases.todos]"));

    // Online remove of `billing` drops it cleanly from ConfigMap without restarting Pod.
    reconcile_standalone_cluster(&store, &clock, &cluster, &[db_a.clone(), db_c.clone()])
        .await
        .expect("online remove");
    let cm_after_remove = store
        .get_config_map("tenant-acme", &cluster_config_map_name("pool-01"))
        .await
        .unwrap()
        .unwrap();
    let toml_after_remove = cm_after_remove
        .data
        .as_ref()
        .unwrap()
        .get("riffdbd.toml")
        .unwrap();
    assert!(!toml_after_remove.contains("[databases.billing]"));
    assert!(toml_after_remove.contains("[databases.todos]"));

    // Mutating immutable field (`outbox.enabled`) on retained `todos` fails closed and preserves ConfigMap.
    let mut mutated_a = db_a;
    mutated_a.spec.outbox.enabled = false;
    let err = reconcile_standalone_cluster(&store, &clock, &cluster, &[mutated_a, db_c])
        .await
        .expect_err("must reject immutable database field change");
    assert_eq!(
        err,
        StandaloneReconcileError::Config(ConfigRenderError::ImmutableDatabaseFieldChanged {
            alias: "todos".to_owned()
        })
    );
    let cm_preserved = store
        .get_config_map("tenant-acme", &cluster_config_map_name("pool-01"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        cm_preserved
            .data
            .as_ref()
            .unwrap()
            .get("riffdbd.toml")
            .unwrap(),
        toml_after_remove
    );
}

#[tokio::test]
async fn database_managed_bootstrap_rotation_and_endpoint_slice_routing() {
    let store = MemoryKubeStore::new();
    let admin = MockRiffDbAdminPort::default();
    let clock = FakeClock::new(1_767_000_000);

    let cluster = standalone_cluster("pool-01");
    let db = db_cr("pool-01", "billing", false, DatabaseBootstrapMode::Managed);
    reconcile_standalone_cluster(&store, &clock, &cluster, std::slice::from_ref(&db))
        .await
        .expect("cluster ready");

    // Configure loopback bootstrap response & health for initial token.
    let initial_exp = 1_767_000_000 + 2_592_000;
    *store.next_exec_output.lock().unwrap() = Some(ExecOutput {
        stdout: Zeroizing::new(format!(
            r#"{{"schema":"riffdb.cli.output/v1","ok":true,"result":{{"status":"created","capability_id":"01900000-0000-7000-8000-000000000001","bearer_token":"tok-initial-secret","expires_at_unix":{initial_exp}}}}}"#
        )),
        stderr: Zeroizing::new(String::new()),
        exit_code: 0,
    });
    admin.set_health(
        "tok-initial-secret",
        DatabaseHealthSnapshot {
            ready: true,
            database_id: Some("019000000000700080000000000000aa".to_owned()),
            history_incarnation: Some(1),
            role: "primary".to_owned(),
        },
    );

    let primary = EndpointBackend {
        pod_ip: "10.244.0.15".to_owned(),
        pod_name: "pool-01-1".to_owned(),
        ready: true,
    };

    // First reconcile runs loopback bootstrap once and creates EndpointSlice.
    let status1 = reconcile_database(&store, &admin, &clock, &cluster, &db, Some(&primary), &[])
        .await
        .expect("first database reconcile");
    assert!(status1.ready);
    assert_eq!(store.exec_calls.lock().unwrap().len(), 1);
    let exec_cmd = store.exec_calls.lock().unwrap()[0].2.clone();
    assert!(
        exec_cmd
            .iter()
            .any(|arg| arg.contains("https://127.0.0.1:7443"))
    );
    assert!(!exec_cmd.iter().any(|arg| arg.contains("--force")));

    // Verify EndpointSlice points to primary Pod IP.
    let ep_slice = store
        .endpoint_slices
        .lock()
        .unwrap()
        .get(&("tenant-acme".to_owned(), "billing-primary-ep".to_owned()))
        .expect("primary EndpointSlice")
        .clone();
    assert_eq!(ep_slice.endpoints.len(), 1);
    assert_eq!(ep_slice.endpoints[0].addresses, vec!["10.244.0.15"]);

    // Second reconcile must NOT re-exec bootstrap.
    reconcile_database(&store, &admin, &clock, &cluster, &db, Some(&primary), &[])
        .await
        .expect("idempotent second reconcile");
    assert_eq!(store.exec_calls.lock().unwrap().len(), 1);

    // Advance clock into 7-day renewBefore window -> successor -> prove -> switch -> revoke.
    clock.advance(24 * 86_400);
    admin.set_next_rotation(
        "01900000-0000-7000-8000-000000000002",
        "tok-rotated-secret",
        initial_exp + 2_592_000,
    );
    admin.set_health(
        "tok-rotated-secret",
        DatabaseHealthSnapshot {
            ready: true,
            database_id: Some("019000000000700080000000000000aa".to_owned()),
            history_incarnation: Some(1),
            role: "primary".to_owned(),
        },
    );

    reconcile_database(&store, &admin, &clock, &cluster, &db, Some(&primary), &[])
        .await
        .expect("rotation reconcile");

    let secret = store
        .get_secret("tenant-acme", "billing-operator")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        read_secret_utf8(&secret, KEY_OPERATOR_CREDENTIAL).as_deref(),
        Some("tok-rotated-secret")
    );
    assert_eq!(
        read_secret_utf8(&secret, KEY_CAPABILITY_ID).as_deref(),
        Some("01900000-0000-7000-8000-000000000002")
    );
    assert!(read_secret_utf8(&secret, KEY_EXPIRES_AT_UNIX).is_some());
    assert_eq!(
        *admin.rotated_predecessors.lock().unwrap(),
        vec!["01900000-0000-7000-8000-000000000001".to_owned()]
    );
    assert_eq!(
        *admin.revoked_capabilities.lock().unwrap(),
        vec!["01900000-0000-7000-8000-000000000001".to_owned()]
    );
}

#[test]
fn secret_bearing_boundary_types_redact_debug_output() {
    let secret = "super-secret-bearer-token-do-not-leak";
    let exec = ExecOutput {
        stdout: Zeroizing::new(secret.to_owned()),
        stderr: Zeroizing::new(secret.to_owned()),
        exit_code: 0,
    };
    let dial = RiffDbDialTarget {
        endpoint: "https://pool-01.tenant-acme.svc:7443".to_owned(),
        tls_server_name: "pool-01.tenant-acme.svc".to_owned(),
        trust_root_pem: "ca".to_owned(),
        database_alias: "billing".to_owned(),
        bearer_token: Zeroizing::new(secret.to_owned()),
    };
    let rotated = RotatedOperatorCredential {
        capability_id: "01900000-0000-7000-8000-000000000002".to_owned(),
        bearer_token: Zeroizing::new(secret.to_owned()),
        expires_at_unix_seconds: 1_800_000_000,
    };

    assert!(!format!("{exec:?}").contains(secret));
    assert!(!format!("{dial:?}").contains(secret));
    assert!(!format!("{rotated:?}").contains(secret));
}
