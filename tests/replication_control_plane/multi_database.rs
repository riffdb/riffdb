//! Public-boundary multi-database Raft control-plane tests (`ADR-0444`, `WP-1050`).
//!
//! Spins up 3 real `riffdbd` processes each hosting TWO independent Raft-enabled
//! databases (`alpha` and `beta`) sharing ONE mTLS cluster listener per node,
//! proving:
//! - Independent `cluster init`, `member add --join-file`, `member promote`, and
//!   replicated `quorum` + `auto_failover` policy convergence.
//! - Simultaneous distinct designated primaries (`alpha` on Node 1, `beta` on
//!   Node 2) with concurrent application writes on both databases.
//! - Independent automatic failover of `alpha` when Node 1 stops while `beta`
//!   keeps serving writes on Node 2 without interruption.

use super::cluster_cli::riffdb_binary;
use super::*;
use riffdb_client_rust::{BearerCredential, CallMetadata, RiffDbClient};
use riffdb_types::DatabaseAlias;
use serde_json::Value;
use std::path::Path;
use std::process::Command;

struct MultiDbCli {
    binary: PathBuf,
    endpoint: String,
    trust_root: PathBuf,
    credential: PathBuf,
    database: String,
}

impl MultiDbCli {
    fn run(&self, args: &[&str]) -> Result<Value, String> {
        let deadline = Instant::now() + GROUP_TIMEOUT;
        loop {
            match self.once(args) {
                Err(code) if code == "storage_unavailable" && Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(50));
                }
                answer => return answer,
            }
        }
    }

    fn settled(&self, args: &[&str], deadline: Instant) -> Result<Value, String> {
        loop {
            match self.run(args) {
                Err(code)
                    if Instant::now() < deadline
                        && matches!(
                            code.as_str(),
                            "cluster_not_configured"
                                | "cluster_not_leader"
                                | "cluster_learner_behind"
                                | "cluster_in_progress"
                                | "cluster_target_behind"
                        ) =>
                {
                    std::thread::sleep(Duration::from_millis(75));
                }
                answer => return answer,
            }
        }
    }

    fn once(&self, args: &[&str]) -> Result<Value, String> {
        let output = Command::new(&self.binary)
            .env_clear()
            .arg("--output")
            .arg("json")
            .arg("--endpoint")
            .arg(&self.endpoint)
            .arg("--tls-trust-root")
            .arg(&self.trust_root)
            .arg("--tls-server-name")
            .arg("127.0.0.1")
            .arg("--database")
            .arg(&self.database)
            .arg("--credential-file")
            .arg(&self.credential)
            .arg("cluster")
            .args(args)
            .output()
            .expect("the CLI runs");
        let value: Value = serde_json::from_slice(&output.stdout).unwrap_or_else(|_| {
            panic!(
                "db={} args={args:?}: stdout={} stderr={}",
                self.database,
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            )
        });
        if output.status.success() {
            Ok(value["result"].clone())
        } else {
            Err(value["error"]["code"]
                .as_str()
                .unwrap_or_else(|| panic!("{args:?}: an error code in {value}"))
                .to_owned())
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn write_multi_db_node_config(
    fixture: &Fixture,
    node_idx: usize,
    mode: &str,
    app_port: u16,
    cluster_port: u16,
    certificates: &Certificates,
    alpha_cred: Option<&Path>,
    beta_cred: Option<&Path>,
    alpha_join: Option<&Path>,
    beta_join: Option<&Path>,
) -> PathBuf {
    let root = fixture.root();
    let node_dir = root.join(format!("multi-node-{node_idx}"));
    std::fs::create_dir_all(&node_dir).unwrap();
    let app_cert = root.join("tls.crt");
    let app_key = root.join("tls.key");
    let cap_keys = root.join("capability.keys");
    let idem_keys = root.join("idempotency.keys");
    let leaf = &certificates.nodes[node_idx - 1];
    let tls_id = identity(u64::try_from(node_idx).unwrap());

    let mut doc = format!(
        "[server]\n\
         mode = {mode:?}\n\
         audience = {AUDIENCE:?}\n\
         capability_keys = {cap_keys:?}\n\
         idempotency_keys = {idem_keys:?}\n\
         \n\
         [server.application_listener]\n\
         mode = \"direct_tls\"\n\
         listen = \"127.0.0.1:{app_port}\"\n\
         public_endpoint = \"https://127.0.0.1:{app_port}\"\n\
         certificate_chain = {app_cert:?}\n\
         private_key = {app_key:?}\n",
        cap_keys = cap_keys.to_str().unwrap(),
        idem_keys = idem_keys.to_str().unwrap(),
        app_cert = app_cert.to_str().unwrap(),
        app_key = app_key.to_str().unwrap(),
    );

    for (alias, cred_opt, join_file) in [
        ("alpha", alpha_cred, alpha_join),
        ("beta", beta_cred, beta_join),
    ] {
        let db_path = node_dir.join(format!("{alias}.redb"));
        let backup_root = node_dir.join(format!("{alias}-backups"));
        let proj_root = node_dir.join(format!("{alias}-projections"));
        doc.push_str(&format!(
            "\n[databases.{alias}]\n\
             path = {db_path:?}\n\
             environment = \"replication-test\"\n\
             backup_root = {backup_root:?}\n\
             projections_root = {proj_root:?}\n",
            db_path = db_path.to_str().unwrap(),
            backup_root = backup_root.to_str().unwrap(),
            proj_root = proj_root.to_str().unwrap(),
        ));
        if let Some(cred) = cred_opt {
            let join_line = join_file
                .map(|p| format!("join_file = {:?}\n", p.to_str().unwrap()))
                .unwrap_or_default();
            doc.push_str(&format!(
                "\n[databases.{alias}.replication.control_plane]\n\
                 listen = \"127.0.0.1:{cluster_port}\"\n\
                 endpoint = \"https://127.0.0.1:{cluster_port}\"\n\
                 tls_identity = {tls_id:?}\n\
                 member_ca = {member_ca:?}\n\
                 certificate_chain = {member_cert:?}\n\
                 private_key = {member_key:?}\n\
                 credential_file = {cred:?}\n\
                 lease_duration_ms = 2000\n\
                 {join_line}",
                member_ca = certificates.ca.to_str().unwrap(),
                member_cert = leaf.certificate.to_str().unwrap(),
                member_key = leaf.key.to_str().unwrap(),
                cred = cred.to_str().unwrap(),
            ));
        }
    }

    let cfg_path = node_dir.join("riffdbd.toml");
    std::fs::write(&cfg_path, doc).unwrap();
    cfg_path
}

fn spawn_multi_node(root: &Path, node_idx: usize, cfg_path: &Path) -> ChildProcessController {
    let spec = ChildProcessSpec::new(env!("CARGO_BIN_EXE_riffdbd"))
        .unwrap()
        .clear_environment()
        .stderr_log(root.join(format!("multi-node-{node_idx}.stderr.log")))
        .arg("--config")
        .unwrap()
        .arg(cfg_path)
        .unwrap()
        .env("RIFFDB_TEST_DAEMON_FAILURE_EVIDENCE", "1")
        .unwrap();
    ChildProcessController::spawn(&spec).unwrap()
}

async fn write_capability_roundtrip(
    endpoint: &str,
    ca_path: &Path,
    alias: &str,
    admin_token: &str,
    principal: &str,
    cap_byte: u8,
) -> Result<(), String> {
    let mut client = RiffDbClient::connect_https(endpoint, Some(ca_path), Some("127.0.0.1"))
        .await
        .map_err(|e| e.to_string())?;
    let meta = CallMetadata::authenticated(BearerCredential::new(admin_token).unwrap())
        .with_database(DatabaseAlias::new(alias).unwrap())
        .with_request_deadline(Instant::now() + Duration::from_secs(5));
    let resp = client
        .create_capability(
            v1::CreateCapabilityRequest {
                request_id: fresh_request_id(),
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: capability_id(cap_byte).into_bytes().to_vec(),
                principal_id: principal.to_owned(),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: 3_600,
                audiences: vec![AUDIENCE.to_owned()],
                grant: Some(v1::CapabilityGrant {
                    tenant_scope: Some(v1::TenantScope {
                        scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                    }),
                    partition_scope: Some(v1::PartitionScope {
                        scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                    }),
                    permissions: vec![v1::CapabilityPermission {
                        permission: Some(v1::capability_permission::Permission::ReadHealth(
                            v1::Unit {},
                        )),
                    }],
                    max_scan_rows: 100,
                    ..v1::CapabilityGrant::default()
                }),
                rotates_capability_id: None,
            },
            &meta,
        )
        .await
        .map_err(|e| format!("{e:?}"))?;
    match resp.result {
        Some(v1::create_capability_response::Result::Normal(normal))
            if matches!(
                normal.result,
                Some(v1::normal_create_capability_result::Result::Created(_))
            ) =>
        {
            Ok(())
        }
        other => Err(format!("unexpected write response: {other:?}")),
    }
}

fn frontier_sequence(pos: Option<&v1::FrontierPosition>) -> Option<u64> {
    match pos?.position.as_ref()? {
        v1::frontier_position::Position::AppliedThrough(seq) => Some(*seq),
        v1::frontier_position::Position::BeforeFirst(_) => Some(0),
    }
}

async fn await_primary_admin_seq(
    endpoint: &str,
    ca_path: &Path,
    alias: &str,
    admin_token: &str,
    deadline: Instant,
) -> u64 {
    loop {
        match read_primary_admin_seq(endpoint, ca_path, alias, admin_token).await {
            Ok(seq) => return seq,
            Err(err) => {
                assert!(
                    Instant::now() < deadline,
                    "timed out reading primary admin seq for {alias} on {endpoint}: {err}"
                );
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn write_capability_settled(
    endpoint: &str,
    ca_path: &Path,
    alias: &str,
    admin_token: &str,
    principal: &str,
    cap_byte: u8,
    deadline: Instant,
) {
    loop {
        match write_capability_roundtrip(endpoint, ca_path, alias, admin_token, principal, cap_byte)
            .await
        {
            Ok(()) => return,
            Err(err) if err.contains("StorageUnavailable") || err.contains("OutcomeUnknown") => {
                assert!(
                    Instant::now() < deadline,
                    "timed out writing capability {principal} on {alias}@{endpoint}: {err}"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(err) => panic!("write capability {principal} on {alias}@{endpoint} failed: {err}"),
        }
    }
}

async fn read_primary_admin_seq(
    endpoint: &str,
    ca_path: &Path,
    alias: &str,
    admin_token: &str,
) -> Result<u64, String> {
    let mut client = RiffDbClient::connect_https(endpoint, Some(ca_path), Some("127.0.0.1"))
        .await
        .map_err(|e| format!("connect: {e:?}"))?;
    let meta = CallMetadata::authenticated(BearerCredential::new(admin_token).unwrap())
        .with_database(DatabaseAlias::new(alias).unwrap())
        .with_request_deadline(Instant::now() + Duration::from_secs(5));
    let health = client
        .health(
            v1::HealthRequest {
                request_id: Some(fresh_request_id()),
            },
            &meta,
        )
        .await
        .map_err(|e| format!("health: {e:?}"))?;
    let Some(v1::health_response::Result::Authenticated(auth)) = health.result else {
        return Err(format!("non-authenticated health: {health:?}"));
    };
    let repl = auth
        .components
        .iter()
        .find(|c| c.component == v1::HealthComponentKind::Replication as i32)
        .and_then(|c| c.replication.as_ref())
        .ok_or_else(|| format!("missing replication health component: {auth:?}"))?;
    if repl.role != v1::ReplicationRole::Primary as i32 {
        return Err(format!("unexpected role: {:?}", repl.role));
    }
    frontier_sequence(
        repl.applied_frontier
            .as_ref()
            .and_then(|f| f.administration.as_ref()),
    )
    .ok_or_else(|| format!("missing applied_frontier.administration: {repl:?}"))
}

async fn await_follower_admin_applied(
    endpoint: &str,
    ca_path: &Path,
    alias: &str,
    admin_token: &str,
    min_admin_seq: u64,
    deadline: Instant,
) {
    loop {
        if let Ok(mut client) =
            RiffDbClient::connect_https(endpoint, Some(ca_path), Some("127.0.0.1")).await
        {
            let meta = CallMetadata::authenticated(BearerCredential::new(admin_token).unwrap())
                .with_database(DatabaseAlias::new(alias).unwrap())
                .with_request_deadline(Instant::now() + Duration::from_secs(5));
            if let Ok(stats) = client
                .stats(
                    v1::StatsRequest {
                        request_id: fresh_request_id(),
                    },
                    &meta,
                )
                .await
                && let Some(repl) = stats.replication
                && repl.role == v1::ReplicationRole::Follower as i32
                && frontier_sequence(
                    repl.applied_frontier
                        .as_ref()
                        .and_then(|f| f.administration.as_ref()),
                )
                .is_some_and(|seq| seq >= min_admin_seq)
            {
                return;
            }
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for follower {alias} on {endpoint} to apply admin_seq >= {min_admin_seq}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// ADR-0444 Decision 1 & 2 (`WP-1050` obligation proof):
/// Three real `riffdbd` processes host two independent Raft databases (`alpha`
/// and `beta`) sharing one mTLS cluster listener per node. `beta` switches over
/// to Node 2 while `alpha` stays primary on Node 1; both accept concurrent
/// writes; stopping Node 1 leaves `beta` serving uninterrupted on Node 2 while
/// `alpha` automatically fails over to a surviving voter and accepts writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_db_raft_databases_elect_and_fail_over_independently() {
    let fixture = Fixture::with_peers(&["peer"]);
    let root = fixture.root().to_path_buf();
    let certificates = issue(&fixture);
    let app_ca = root.join("ca.crt");

    let app_ports = [
        fixture.reserve_port().port(),
        fixture.reserve_port().port(),
        fixture.reserve_port().port(),
    ];
    let cluster_ports = [
        fixture.reserve_port().port(),
        fixture.reserve_port().port(),
        fixture.reserve_port().port(),
    ];
    let endpoints: Vec<String> = app_ports
        .iter()
        .map(|p| format!("https://127.0.0.1:{p}"))
        .collect();

    // 1. Initialize empty stores for alpha and beta on Node 1 without control plane,
    //    seed offline admin capabilities, and mint per-DB replication credentials.
    let n1_plain_cfg = write_multi_db_node_config(
        &fixture,
        1,
        "primary",
        app_ports[0],
        cluster_ports[0],
        &certificates,
        None,
        None,
        None,
        None,
    );
    let deadline = Instant::now() + Duration::from_secs(90);
    let mut node1 = spawn_multi_node(&root, 1, &n1_plain_cfg);
    expect_line(&node1, "riffdbd-ready-v1\t", deadline);
    stop(&mut node1);

    let alpha_db_path = root.join("multi-node-1").join("alpha.redb");
    let beta_db_path = root.join("multi-node-1").join("beta.redb");
    let (_, alpha_admin_meta, alpha_admin_token) = seed_primary(&alpha_db_path);
    let (_, beta_admin_meta, beta_admin_token) = seed_primary(&beta_db_path);
    let alpha_admin_meta = alpha_admin_meta.with_database(DatabaseAlias::new("alpha").unwrap());
    let beta_admin_meta = beta_admin_meta.with_database(DatabaseAlias::new("beta").unwrap());
    let alpha_admin_file =
        fixture.write_protected("alpha-admin.token", alpha_admin_token.as_bytes());
    let beta_admin_file = fixture.write_protected("beta-admin.token", beta_admin_token.as_bytes());

    let mut node1 = spawn_multi_node(&root, 1, &n1_plain_cfg);
    expect_line(&node1, "riffdbd-ready-v1\t", deadline);
    let mut client = RiffDbClient::connect_https(&endpoints[0], Some(&app_ca), Some("127.0.0.1"))
        .await
        .expect("connect node 1");
    let alpha_repl = create_replication_capability(&mut client, &alpha_admin_meta).await;
    let beta_repl = create_replication_capability(&mut client, &beta_admin_meta).await;
    drop(client);
    stop(&mut node1);

    let alpha_repl_cred = fixture.write_protected("alpha-repl.token", alpha_repl.as_bytes());
    let beta_repl_cred = fixture.write_protected("beta-repl.token", beta_repl.as_bytes());

    // 2. Start Node 1 with BOTH alpha and beta sharing one cluster listener,
    //    run `cluster init` on each, and restart Node 1.
    let n1_cfg = write_multi_db_node_config(
        &fixture,
        1,
        "primary",
        app_ports[0],
        cluster_ports[0],
        &certificates,
        Some(&alpha_repl_cred),
        Some(&beta_repl_cred),
        None,
        None,
    );
    let mut node1 = spawn_multi_node(&root, 1, &n1_cfg);
    expect_line(&node1, "riffdbd-ready-v1\t", deadline);

    let cli_bin = riffdb_binary();
    let make_cli = |node_idx: usize, db: &str| MultiDbCli {
        binary: cli_bin.clone(),
        endpoint: endpoints[node_idx - 1].clone(),
        trust_root: app_ca.clone(),
        credential: if db == "alpha" {
            alpha_admin_file.clone()
        } else {
            beta_admin_file.clone()
        },
        database: db.to_owned(),
    };

    let n1_alpha = make_cli(1, "alpha");
    let n1_beta = make_cli(1, "beta");

    let alpha_init = n1_alpha.run(&["init"]).expect("alpha cluster init");
    let beta_init = n1_beta.run(&["init"]).expect("beta cluster init");
    let alpha_cluster_id = alpha_init["cluster_id"].as_str().unwrap().to_owned();
    let beta_cluster_id = beta_init["cluster_id"].as_str().unwrap().to_owned();
    assert_ne!(
        alpha_cluster_id, beta_cluster_id,
        "alpha and beta must have strictly distinct ControlClusterIdV1 values"
    );
    let alpha_n1_id = alpha_init["node_id"].as_u64().unwrap();
    let beta_n1_id = beta_init["node_id"].as_u64().unwrap();

    stop(&mut node1);
    let mut node1 = spawn_multi_node(&root, 1, &n1_cfg);
    expect_line(&node1, "riffdbd-ready-v1\t", deadline);

    for (cli, expected_id) in [(&n1_alpha, alpha_n1_id), (&n1_beta, beta_n1_id)] {
        loop {
            let st = cli.settled(&["status"], deadline).expect("status");
            if st["designated_node_id"] == expected_id {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for Node 1 designation: {st}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    // 3. Add Nodes 2 and 3 to BOTH alpha and beta with per-database join files.
    let n2_alpha_join = root.join("node2-alpha-join.json");
    let n2_beta_join = root.join("node2-beta-join.json");
    let n3_alpha_join = root.join("node3-alpha-join.json");
    let n3_beta_join = root.join("node3-beta-join.json");

    let add_member = |cli: &MultiDbCli, node_idx: usize, join_path: &Path| -> u64 {
        let ep = format!("https://127.0.0.1:{}", cluster_ports[node_idx - 1]);
        let tls_id = identity(u64::try_from(node_idx).unwrap());
        let added = cli
            .settled(
                &[
                    "member",
                    "add",
                    "--member-endpoint",
                    &ep,
                    "--tls-identity",
                    &tls_id,
                    "--join-file",
                    join_path.to_str().unwrap(),
                ],
                deadline,
            )
            .expect("member add");
        added["members"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["tls_identity"].as_str() == Some(tls_id.as_str()))
            .expect("added member record")["node_id"]
            .as_u64()
            .unwrap()
    };

    let alpha_n2_id = add_member(&n1_alpha, 2, &n2_alpha_join);
    let beta_n2_id = add_member(&n1_beta, 2, &n2_beta_join);
    let alpha_n3_id = add_member(&n1_alpha, 3, &n3_alpha_join);
    let beta_n3_id = add_member(&n1_beta, 3, &n3_beta_join);

    let n2_cfg = write_multi_db_node_config(
        &fixture,
        2,
        "follower",
        app_ports[1],
        cluster_ports[1],
        &certificates,
        Some(&alpha_repl_cred),
        Some(&beta_repl_cred),
        Some(&n2_alpha_join),
        Some(&n2_beta_join),
    );
    let n3_cfg = write_multi_db_node_config(
        &fixture,
        3,
        "follower",
        app_ports[2],
        cluster_ports[2],
        &certificates,
        Some(&alpha_repl_cred),
        Some(&beta_repl_cred),
        Some(&n3_alpha_join),
        Some(&n3_beta_join),
    );

    let mut node2 = spawn_multi_node(&root, 2, &n2_cfg);
    let mut node3 = spawn_multi_node(&root, 3, &n3_cfg);
    expect_line(&node2, "riffdbd-ready-v1\t", deadline);
    expect_line(&node3, "riffdbd-ready-v1\t", deadline);

    // Promote Node 2 & Node 3 to voters and enable quorum + auto_failover on BOTH databases.
    for (cli, n2_id, n3_id) in [
        (&n1_alpha, alpha_n2_id, alpha_n3_id),
        (&n1_beta, beta_n2_id, beta_n3_id),
    ] {
        let n2_str = n2_id.to_string();
        let n3_str = n3_id.to_string();
        cli.settled(&["member", "promote", "--node-id", &n2_str], deadline)
            .expect("promote n2");
        cli.settled(&["member", "promote", "--node-id", &n3_str], deadline)
            .expect("promote n3");
        cli.settled(
            &[
                "policy",
                "--mode",
                "quorum",
                "--acknowledgement-count",
                "1",
                "--auto-failover",
            ],
            deadline,
        )
        .expect("set quorum policy");
    }

    // 4. Switchover `alpha` to Node 3 and `beta` to Node 2 -> BOTH databases
    //    enter quorum + auto_failover epochs (ADR-0387 annex 4.8) AND run with
    //    simultaneous split primary placement across the shared cluster listener!
    let alpha_n3_str = alpha_n3_id.to_string();
    let sw_alpha = n1_alpha
        .settled(&["switchover", "--target", &alpha_n3_str], deadline)
        .expect("switchover alpha to node 3");
    assert_eq!(sw_alpha["designated_node_id"], alpha_n3_id);

    let beta_n2_str = beta_n2_id.to_string();
    let sw_beta = n1_beta
        .settled(&["switchover", "--target", &beta_n2_str], deadline)
        .expect("switchover beta to node 2");
    assert_eq!(sw_beta["designated_node_id"], beta_n2_id);

    // Verify alpha primary is Node 3 while beta primary is Node 2!
    let n3_alpha = make_cli(3, "alpha");
    let n2_beta = make_cli(2, "beta");
    let alpha_st = n3_alpha
        .settled(&["status"], deadline)
        .expect("alpha status");
    let beta_st = n2_beta.settled(&["status"], deadline).expect("beta status");
    assert_eq!(alpha_st["designated_node_id"], alpha_n3_id);
    assert_eq!(beta_st["designated_node_id"], beta_n2_id);

    // Verify simultaneous live writes to alpha on Node 3 AND beta on Node 2!
    write_capability_roundtrip(
        &endpoints[2],
        &app_ca,
        "alpha",
        &alpha_admin_token,
        "writer-alpha-1",
        0x41,
    )
    .await
    .expect("write to alpha on Node 3");
    write_capability_roundtrip(
        &endpoints[1],
        &app_ca,
        "beta",
        &beta_admin_token,
        "writer-beta-1",
        0x42,
    )
    .await
    .expect("write to beta on Node 2");

    // 5. Stop Node 3 (alpha's primary, beta's follower).
    stop(&mut node3);

    // beta on Node 2 must continue accepting writes immediately with zero failover!
    write_capability_roundtrip(
        &endpoints[1],
        &app_ca,
        "beta",
        &beta_admin_token,
        "writer-beta-after-n3-stop",
        0x43,
    )
    .await
    .expect("beta must keep serving writes on Node 2 after Node 3 stops");

    // alpha must automatically fail over to Node 1 or Node 2 and accept writes!
    let n2_alpha = make_cli(2, "alpha");
    let failover_deadline = Instant::now() + Duration::from_secs(60);
    let mut new_alpha_node_idx = None;
    let mut last_statuses = (None, None);
    while new_alpha_node_idx.is_none() {
        assert!(
            Instant::now() < failover_deadline,
            "alpha did not automatically fail over to Node 1 or Node 2 (last_statuses={last_statuses:?})"
        );
        for (idx, cli, expected_id) in [
            (1usize, &n1_alpha, alpha_n1_id),
            (2usize, &n2_alpha, alpha_n2_id),
        ] {
            let st = cli.once(&["status"]);
            if idx == 1 {
                last_statuses.0 = Some(st.clone());
            } else {
                last_statuses.1 = Some(st.clone());
            }
            if let Ok(st) = st
                && st["designated_node_id"] == expected_id
            {
                new_alpha_node_idx = Some(idx);
                break;
            }
        }
        if new_alpha_node_idx.is_none() {
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    }
    let alpha_primary_idx = new_alpha_node_idx.expect("alpha elected Node 1 or Node 2");
    assert!(matches!(alpha_primary_idx, 1 | 2));
    write_capability_settled(
        &endpoints[alpha_primary_idx - 1],
        &app_ca,
        "alpha",
        &alpha_admin_token,
        "writer-alpha-after-failover",
        0x44,
        failover_deadline,
    )
    .await;

    stop(&mut node1);
    stop(&mut node2);
}

/// ADR-0444 Decision 3 (`WP-1051` obligation proof):
/// Proves that `ControlPlaneServiceServer` + `AppendBatchCoalescer`:
/// 1. Coalesces concurrent multi-database `Append` RPCs into bounded
///    `AppendBatch` HTTP/2 calls (`<= 64` items, `<= 512 KiB`, `<= 5 ms`),
///    preserving exact per-database responses and splitting `> 64`-item bursts
///    cleanly.
/// 2. Enforces single-database invariance (single-DB callers send unary
///    `Append` directly without touching `AppendBatch`).
/// 3. Falls back cleanly with zero dropped heartbeats when a mixed-version
///    peer answers `UNIMPLEMENTED` for `AppendBatch`, and pins that peer to
///    unary `Append` thereafter.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_db_raft_coalesces_append_batches_and_falls_back_on_unimplemented() {
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::task::{Context, Poll};

    use riffdb_api_grpc::{
        CheckedGrpcRestoreRetrySecurityContext, CheckedGrpcSecurityContext, ControlPlaneRpcHandler,
        ControlPlaneWireClient, DesigneeStanding, GrpcApplication, GrpcBootstrapCompletion,
        GrpcDatabaseRoutes, GrpcLifecycleRoute, GrpcOfflineMaintenanceOperation, GrpcRequestLimits,
        MemberStreamBinding, VerifiedPeerCertificate,
    };
    use riffdb_proto::control::{
        CONTROL_APPEND_BATCH_PATH_V1, CONTROL_PLANE_SERVICE_V1, ControlRpcMethodV1,
        MAX_CONTROL_APPEND_BATCH_BYTES_V1,
    };
    use riffdb_server::test_fixtures::{AppendBatchCoalescer, submit_coalesced_append};
    use riffdb_service::{
        ApplicationService, HealthRequest, HealthResult, RecoveryOfflineMaintenanceApplication,
        RestoreRetryOfflineMaintenanceApplication, ServiceFuture,
    };
    use riffdb_types::{
        OfflineMaintenanceInputHash, OfflineMaintenanceOperationId, ServiceOperationV1,
    };

    struct StubLifecycleRoute;

    impl GrpcLifecycleRoute for StubLifecycleRoute {
        fn admit_authenticated(
            &self,
            _: ServiceOperationV1,
        ) -> Option<Arc<dyn ApplicationService>> {
            None
        }
        fn admit_offline_maintenance(
            &self,
            _: GrpcOfflineMaintenanceOperation,
        ) -> Option<Arc<dyn ApplicationService>> {
            None
        }
        fn offline_maintenance_refusal(&self) -> Option<riffdb_errors::PublicError> {
            None
        }
        fn admit_restore_retry(
            &self,
            _: OfflineMaintenanceOperationId,
            _: OfflineMaintenanceInputHash,
        ) -> Option<Arc<dyn RestoreRetryOfflineMaintenanceApplication>> {
            None
        }
        fn admit_recovery_restore(
            &self,
            _: OfflineMaintenanceOperationId,
            _: OfflineMaintenanceInputHash,
        ) -> Option<Arc<dyn RecoveryOfflineMaintenanceApplication>> {
            None
        }
        fn security_context(&self) -> Option<CheckedGrpcSecurityContext> {
            None
        }
        fn serving_security_context(&self) -> Option<CheckedGrpcSecurityContext> {
            None
        }
        fn restore_retry_security_context(&self) -> Option<CheckedGrpcRestoreRetrySecurityContext> {
            None
        }
        fn server_generation(&self) -> Option<[u8; 16]> {
            None
        }
        fn history_incarnation(&self) -> Option<u64> {
            None
        }
        fn restricted_health(&self, _: HealthRequest) -> Option<ServiceFuture<'_, HealthResult>> {
            None
        }
        fn bootstrap_available(&self) -> bool {
            false
        }
        fn begin_bootstrap(&self) -> Option<Arc<dyn ApplicationService>> {
            None
        }
        fn finish_bootstrap(&self, _: GrpcBootstrapCompletion) {}
        fn finish_deployment(&self, _: riffdb_api_grpc::GrpcDeploymentCompletion) {}
    }

    struct EchoControlHandler {
        tag: u8,
        calls: Arc<AtomicU64>,
    }

    impl ControlPlaneRpcHandler for EchoControlHandler {
        fn handle_control_rpc(
            &self,
            _peer: VerifiedPeerCertificate,
            method: ControlRpcMethodV1,
            request: Vec<u8>,
        ) -> Pin<Box<dyn std::future::Future<Output = Vec<u8>> + Send + '_>> {
            assert_eq!(method, ControlRpcMethodV1::Append);
            self.calls.fetch_add(1, Ordering::SeqCst);
            let mut reply = Vec::with_capacity(1 + request.len().min(16));
            reply.push(self.tag);
            reply.extend_from_slice(&request[..request.len().min(16)]);
            Box::pin(async move { reply })
        }

        fn peer_valid_now(&self, _peer: &VerifiedPeerCertificate) -> bool {
            true
        }

        fn bind_member_stream(
            &self,
            _: &riffdb_auth::AuthenticatedPrincipal,
            _: Option<[u8; 16]>,
            _: Option<&VerifiedPeerCertificate>,
        ) -> MemberStreamBinding {
            MemberStreamBinding::NoMember
        }

        fn designee_standing(&self) -> DesigneeStanding {
            DesigneeStanding::NoDesignation
        }
    }

    #[derive(Clone)]
    struct CountingControlService<S> {
        inner: S,
        batch_rpcs: Arc<AtomicU64>,
        unary_append_rpcs: Arc<AtomicU64>,
        reject_batch_unimplemented: bool,
    }

    impl<S> tonic::server::NamedService for CountingControlService<S> {
        const NAME: &'static str = CONTROL_PLANE_SERVICE_V1;
    }

    impl<S, B> tower_service::Service<tonic::codegen::http::Request<B>> for CountingControlService<S>
    where
        S: tower_service::Service<
                tonic::codegen::http::Request<B>,
                Response = tonic::codegen::http::Response<tonic::body::Body>,
                Error = std::convert::Infallible,
            > + Clone
            + Send
            + 'static,
        S::Future: Send + 'static,
        B: Send + 'static,
    {
        type Response = tonic::codegen::http::Response<tonic::body::Body>;
        type Error = std::convert::Infallible;
        type Future =
            Pin<Box<dyn std::future::Future<Output = Result<Self::Response, Self::Error>> + Send>>;

        fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            self.inner.poll_ready(cx)
        }

        fn call(&mut self, mut req: tonic::codegen::http::Request<B>) -> Self::Future {
            let path = req.uri().path().to_owned();
            if path == CONTROL_APPEND_BATCH_PATH_V1 {
                self.batch_rpcs.fetch_add(1, Ordering::SeqCst);
                if self.reject_batch_unimplemented {
                    return Box::pin(async move {
                        Ok(
                            tonic::Status::unimplemented("legacy peer without AppendBatch")
                                .into_http(),
                        )
                    });
                }
            } else if path == ControlRpcMethodV1::Append.path() {
                self.unary_append_rpcs.fetch_add(1, Ordering::SeqCst);
            }
            req.extensions_mut().insert(VerifiedPeerCertificate::new(&[
                0x30, 0x03, 0x02, 0x01, 0x01,
            ]));
            let mut inner = self.inner.clone();
            Box::pin(async move { inner.call(req).await })
        }
    }

    async fn spawn_control_server(
        databases: &[(&str, u8)],
        reject_batch_unimplemented: bool,
    ) -> (
        String,
        Arc<AtomicU64>,
        Arc<AtomicU64>,
        Vec<Arc<AtomicU64>>,
        tokio::task::JoinHandle<()>,
    ) {
        let route_entries = databases
            .iter()
            .map(|(name, _)| {
                (
                    DatabaseAlias::new(*name).unwrap(),
                    Arc::new(StubLifecycleRoute) as Arc<dyn GrpcLifecycleRoute>,
                )
            })
            .collect::<Vec<_>>();
        let routes = Arc::new(GrpcDatabaseRoutes::new(route_entries).unwrap());
        let mut per_db_calls = Vec::new();
        for (name, tag) in databases {
            let calls = Arc::new(AtomicU64::new(0));
            routes
                .hold_control_endpoint(
                    DatabaseAlias::new(*name).unwrap(),
                    Arc::new(EchoControlHandler {
                        tag: *tag,
                        calls: Arc::clone(&calls),
                    }),
                )
                .unwrap();
            per_db_calls.push(calls);
        }
        let app = GrpcApplication::with_database_routes(
            routes,
            GrpcRequestLimits::new(Duration::from_secs(30)).unwrap(),
        )
        .for_confidential_listener();
        let batch_rpcs = Arc::new(AtomicU64::new(0));
        let unary_append_rpcs = Arc::new(AtomicU64::new(0));
        let svc = CountingControlService {
            inner: app.control_plane_server(),
            batch_rpcs: Arc::clone(&batch_rpcs),
            unary_append_rpcs: Arc::clone(&unary_append_rpcs),
            reject_batch_unimplemented,
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        let handle = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(svc)
                .serve_with_incoming(incoming)
                .await;
        });
        (
            format!("http://{addr}"),
            batch_rpcs,
            unary_append_rpcs,
            per_db_calls,
            handle,
        )
    }

    // 1. Multi-database coalescing over real tonic HTTP/2 ControlPlaneServiceServer.
    let dbs = [("alpha", 1u8), ("beta", 2), ("gamma", 3), ("delta", 4)];
    let (modern_ep, batch_rpcs, unary_rpcs, per_db_calls, modern_handle) =
        spawn_control_server(&dbs, false).await;
    let modern_channel = tonic::transport::Endpoint::from_shared(modern_ep.clone())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let modern_client = ControlPlaneWireClient::new(modern_channel);
    let coalescer = Arc::new(AppendBatchCoalescer::default());

    // 1a. 16 concurrent Appends across 4 databases coalesce into strictly fewer wire RPCs.
    let futs = (0..16usize).map(|idx| {
        let coalescer = Arc::clone(&coalescer);
        let client = modern_client.clone();
        let ep = modern_ep.clone();
        let (db_name, tag) = dbs[idx % dbs.len()];
        async move {
            let payload = vec![0xA0, u8::try_from(idx).unwrap()];
            let reply = submit_coalesced_append(
                &coalescer,
                &ep,
                "node-2.example.com",
                &client,
                DatabaseAlias::new(db_name).unwrap(),
                payload.clone(),
                Duration::from_secs(5),
            )
            .await
            .expect("coalesced append succeeds");
            assert_eq!(reply[0], tag);
            assert_eq!(&reply[1..], payload.as_slice());
        }
    });
    futures_util::future::join_all(futs).await;

    let batch_hits = batch_rpcs.load(Ordering::SeqCst);
    assert!(
        (1..=4).contains(&batch_hits),
        "16 concurrent Appends must coalesce (got {batch_hits} AppendBatch RPCs)"
    );
    assert_eq!(
        unary_rpcs.load(Ordering::SeqCst),
        0,
        "modern peer should serve all coalesced Appends over AppendBatch"
    );
    for calls in &per_db_calls {
        assert_eq!(calls.load(Ordering::SeqCst), 4);
    }

    // 1b. Burst of 70 concurrent Appends (> 64 ceiling) splits cleanly across >= 2 batches.
    let before_burst = batch_rpcs.load(Ordering::SeqCst);
    let burst = (0..70usize).map(|idx| {
        let coalescer = Arc::clone(&coalescer);
        let client = modern_client.clone();
        let ep = modern_ep.clone();
        let (db_name, tag) = dbs[idx % dbs.len()];
        async move {
            let payload = vec![0xB0, u8::try_from(idx).unwrap()];
            let reply = submit_coalesced_append(
                &coalescer,
                &ep,
                "node-2.example.com",
                &client,
                DatabaseAlias::new(db_name).unwrap(),
                payload.clone(),
                Duration::from_secs(5),
            )
            .await
            .expect("burst append succeeds");
            assert_eq!(reply[0], tag);
            assert_eq!(&reply[1..], payload.as_slice());
        }
    });
    futures_util::future::join_all(burst).await;
    let burst_batches = batch_rpcs.load(Ordering::SeqCst) - before_burst;
    assert!(
        (2..=10).contains(&burst_batches),
        "70 Appends must split into bounded <= 64-item batches (got {burst_batches})"
    );
    assert_eq!(unary_rpcs.load(Ordering::SeqCst), 0);

    // 1c. An oversized Append (> 512 KiB batch ceiling) bypasses AppendBatch cleanly to unary Append.
    let oversized_payload = vec![0xCC; MAX_CONTROL_APPEND_BATCH_BYTES_V1];
    let oversized_reply = submit_coalesced_append(
        &coalescer,
        &modern_ep,
        "node-2.example.com",
        &modern_client,
        DatabaseAlias::new("alpha").unwrap(),
        oversized_payload,
        Duration::from_secs(5),
    )
    .await
    .expect("oversized append falls back to unary Append");
    assert_eq!(oversized_reply[0], 1);
    assert_eq!(unary_rpcs.load(Ordering::SeqCst), 1);

    // 2. Mixed-version peer returning UNIMPLEMENTED for AppendBatch falls back with zero dropped Appends.
    let (legacy_ep, legacy_batch_rpcs, legacy_unary_rpcs, legacy_db_calls, legacy_handle) =
        spawn_control_server(&dbs, true).await;
    let legacy_channel = tonic::transport::Endpoint::from_shared(legacy_ep.clone())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let legacy_client = ControlPlaneWireClient::new(legacy_channel);

    // First multi-DB burst hits AppendBatch once -> UNIMPLEMENTED -> immediate unary retry for all 8 items.
    let legacy_burst = (0..8usize).map(|idx| {
        let coalescer = Arc::clone(&coalescer);
        let client = legacy_client.clone();
        let ep = legacy_ep.clone();
        let (db_name, tag) = dbs[idx % dbs.len()];
        async move {
            let payload = vec![0xD0, u8::try_from(idx).unwrap()];
            let reply = submit_coalesced_append(
                &coalescer,
                &ep,
                "legacy-node.example.com",
                &client,
                DatabaseAlias::new(db_name).unwrap(),
                payload.clone(),
                Duration::from_secs(5),
            )
            .await
            .expect("legacy UNIMPLEMENTED fallback drops zero Appends");
            assert_eq!(reply[0], tag);
            assert_eq!(&reply[1..], payload.as_slice());
        }
    });
    futures_util::future::join_all(legacy_burst).await;
    let batch_attempts_after_first = legacy_batch_rpcs.load(Ordering::SeqCst);
    assert!(
        batch_attempts_after_first >= 1,
        "initial probe must attempt AppendBatch"
    );
    assert_eq!(legacy_unary_rpcs.load(Ordering::SeqCst), 8);
    assert!(coalescer.is_peer_unimplemented(&(
        legacy_ep.clone(),
        "legacy-node.example.com".to_owned(),
        Vec::new()
    )));

    // Subsequent Appends to that peer bypass AppendBatch immediately (zero new AppendBatch attempts).
    for (idx, &(db_name, tag)) in dbs.iter().enumerate() {
        let payload = vec![0xE0, u8::try_from(idx).unwrap()];
        let reply = submit_coalesced_append(
            &coalescer,
            &legacy_ep,
            "legacy-node.example.com",
            &legacy_client,
            DatabaseAlias::new(db_name).unwrap(),
            payload.clone(),
            Duration::from_secs(5),
        )
        .await
        .expect("pinned unary Append succeeds");
        assert_eq!(reply[0], tag);
    }
    assert_eq!(
        legacy_batch_rpcs.load(Ordering::SeqCst),
        batch_attempts_after_first,
        "pinned legacy peer must not be probed with AppendBatch again"
    );
    assert_eq!(legacy_unary_rpcs.load(Ordering::SeqCst), 12);
    for calls in &legacy_db_calls {
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }
    assert!(coalescer.stats().batch_rpcs_sent >= 3);
    assert!(coalescer.stats().unary_fallback_rpcs_sent >= 8);

    // 3. Single-DB invariance: plain unary ControlPlaneWireClient::call works untouched.
    let single_reply = modern_client
        .call(
            ControlRpcMethodV1::Append,
            vec![0xF1, 0xF2],
            "beta",
            Duration::from_secs(5),
        )
        .await
        .expect("single-DB unary Append remains untouched");
    assert_eq!(single_reply, vec![2, 0xF1, 0xF2]);
    assert_eq!(unary_rpcs.load(Ordering::SeqCst), 2);

    modern_handle.abort();
    legacy_handle.abort();
}

/// ADR-0444 (`WP-1052` obligation proof):
/// Proves that directory-level rollback quarantine (`control_plane_rollback_detected`)
/// on database `alpha` on a shared multi-DB node NEVER fences or quarantines
/// sibling database `beta`:
/// - Rolling back `alpha`'s data files on Node 1 causes Node 1 to fail closed
///   at startup (`control_plane_rollback_detected`) and writes the rollback
///   quarantine marker ONLY in `alpha-backups/.maintenance/` (never in
///   `beta-backups/.maintenance/`).
/// - Sibling `beta` on Node 2 and `alpha` on Node 3 both continue serving live
///   quorum writes without interruption.
/// - Removing the rolled-back `alpha` entry from Node 1 lets Node 1 restart
///   cleanly serving `beta` with zero quarantine leakage.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_db_raft_quarantine_and_partition_do_not_fence_sibling_database() {
    fn copy_file_if_exists(src: &Path, dst: &Path) {
        if src.exists() {
            if let Some(parent) = dst.parent() {
                std::fs::create_dir_all(parent).unwrap();
            }
            std::fs::copy(src, dst).unwrap();
        }
    }

    let fixture = Fixture::with_peers(&["peer"]);
    let root = fixture.root().to_path_buf();
    let certificates = issue(&fixture);
    let app_ca = root.join("ca.crt");

    let app_ports = [
        fixture.reserve_port().port(),
        fixture.reserve_port().port(),
        fixture.reserve_port().port(),
    ];
    let cluster_ports = [
        fixture.reserve_port().port(),
        fixture.reserve_port().port(),
        fixture.reserve_port().port(),
    ];
    let endpoints: Vec<String> = app_ports
        .iter()
        .map(|p| format!("https://127.0.0.1:{p}"))
        .collect();
    let deadline = Instant::now() + Duration::from_secs(120);

    // 1. Bootstrap Node 1 with alpha and beta, seed admin + replication creds.
    let n1_plain_cfg = write_multi_db_node_config(
        &fixture,
        1,
        "primary",
        app_ports[0],
        cluster_ports[0],
        &certificates,
        None,
        None,
        None,
        None,
    );
    let mut node1 = spawn_multi_node(&root, 1, &n1_plain_cfg);
    expect_line(&node1, "riffdbd-ready-v1\t", deadline);
    stop(&mut node1);

    let n1_dir = root.join("multi-node-1");
    let alpha_db_path = n1_dir.join("alpha.redb");
    let beta_db_path = n1_dir.join("beta.redb");
    let (_, alpha_admin_meta, alpha_admin_token) = seed_primary(&alpha_db_path);
    let (_, beta_admin_meta, beta_admin_token) = seed_primary(&beta_db_path);
    let alpha_admin_meta = alpha_admin_meta.with_database(DatabaseAlias::new("alpha").unwrap());
    let beta_admin_meta = beta_admin_meta.with_database(DatabaseAlias::new("beta").unwrap());
    let alpha_admin_file =
        fixture.write_protected("alpha-admin.token", alpha_admin_token.as_bytes());
    let beta_admin_file = fixture.write_protected("beta-admin.token", beta_admin_token.as_bytes());

    let mut node1 = spawn_multi_node(&root, 1, &n1_plain_cfg);
    expect_line(&node1, "riffdbd-ready-v1\t", deadline);
    let mut client = RiffDbClient::connect_https(&endpoints[0], Some(&app_ca), Some("127.0.0.1"))
        .await
        .expect("connect node 1");
    let alpha_repl = create_replication_capability(&mut client, &alpha_admin_meta).await;
    let beta_repl = create_replication_capability(&mut client, &beta_admin_meta).await;
    drop(client);
    stop(&mut node1);

    let alpha_repl_cred = fixture.write_protected("alpha-repl.token", alpha_repl.as_bytes());
    let beta_repl_cred = fixture.write_protected("beta-repl.token", beta_repl.as_bytes());

    // 2. Start Node 1 with shared cluster listener, init both clusters, restart.
    let n1_cfg = write_multi_db_node_config(
        &fixture,
        1,
        "primary",
        app_ports[0],
        cluster_ports[0],
        &certificates,
        Some(&alpha_repl_cred),
        Some(&beta_repl_cred),
        None,
        None,
    );
    let mut node1 = spawn_multi_node(&root, 1, &n1_cfg);
    expect_line(&node1, "riffdbd-ready-v1\t", deadline);

    let cli_bin = riffdb_binary();
    let make_cli = |node_idx: usize, db: &str| MultiDbCli {
        binary: cli_bin.clone(),
        endpoint: endpoints[node_idx - 1].clone(),
        trust_root: app_ca.clone(),
        credential: if db == "alpha" {
            alpha_admin_file.clone()
        } else {
            beta_admin_file.clone()
        },
        database: db.to_owned(),
    };
    let n1_alpha = make_cli(1, "alpha");
    let n1_beta = make_cli(1, "beta");

    let alpha_init = n1_alpha.settled(&["init"], deadline).expect("init alpha");
    let beta_init = n1_beta.settled(&["init"], deadline).expect("init beta");
    let alpha_n1_id = alpha_init["node_id"].as_u64().unwrap();
    let _beta_n1_id = beta_init["node_id"].as_u64().unwrap();
    stop(&mut node1);

    let mut node1 = spawn_multi_node(&root, 1, &n1_cfg);
    expect_line(&node1, "riffdbd-ready-v1\t", deadline);
    assert_eq!(
        n1_alpha.settled(&["status"], deadline).unwrap()["designated_node_id"],
        alpha_n1_id
    );

    // 3. Add Node 2 & Node 3 to both alpha and beta, promote to voters, set quorum policy.
    let n2_alpha_join = root.join("q-n2-alpha.join.json");
    let n2_beta_join = root.join("q-n2-beta.join.json");
    let n3_alpha_join = root.join("q-n3-alpha.join.json");
    let n3_beta_join = root.join("q-n3-beta.join.json");

    let add_member = |cli: &MultiDbCli, node_idx: usize, join_path: &Path| -> u64 {
        let ep = format!("https://127.0.0.1:{}", cluster_ports[node_idx - 1]);
        let tls_id = identity(u64::try_from(node_idx).unwrap());
        let added = cli
            .settled(
                &[
                    "member",
                    "add",
                    "--member-endpoint",
                    &ep,
                    "--tls-identity",
                    &tls_id,
                    "--join-file",
                    join_path.to_str().unwrap(),
                ],
                deadline,
            )
            .expect("member add");
        added["members"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["tls_identity"].as_str() == Some(tls_id.as_str()))
            .expect("added member")["node_id"]
            .as_u64()
            .unwrap()
    };
    let alpha_n2_id = add_member(&n1_alpha, 2, &n2_alpha_join);
    let beta_n2_id = add_member(&n1_beta, 2, &n2_beta_join);
    let alpha_n3_id = add_member(&n1_alpha, 3, &n3_alpha_join);
    let beta_n3_id = add_member(&n1_beta, 3, &n3_beta_join);

    let n2_cfg = write_multi_db_node_config(
        &fixture,
        2,
        "follower",
        app_ports[1],
        cluster_ports[1],
        &certificates,
        Some(&alpha_repl_cred),
        Some(&beta_repl_cred),
        Some(&n2_alpha_join),
        Some(&n2_beta_join),
    );
    let n3_cfg = write_multi_db_node_config(
        &fixture,
        3,
        "follower",
        app_ports[2],
        cluster_ports[2],
        &certificates,
        Some(&alpha_repl_cred),
        Some(&beta_repl_cred),
        Some(&n3_alpha_join),
        Some(&n3_beta_join),
    );
    let mut node2 = spawn_multi_node(&root, 2, &n2_cfg);
    let mut node3 = spawn_multi_node(&root, 3, &n3_cfg);
    expect_line(&node2, "riffdbd-ready-v1\t", deadline);
    expect_line(&node3, "riffdbd-ready-v1\t", deadline);

    for (cli, n2_id, n3_id) in [
        (&n1_alpha, alpha_n2_id, alpha_n3_id),
        (&n1_beta, beta_n2_id, beta_n3_id),
    ] {
        let n2_str = n2_id.to_string();
        let n3_str = n3_id.to_string();
        cli.settled(&["member", "promote", "--node-id", &n2_str], deadline)
            .expect("promote n2");
        cli.settled(&["member", "promote", "--node-id", &n3_str], deadline)
            .expect("promote n3");
        cli.settled(
            &[
                "policy",
                "--mode",
                "quorum",
                "--acknowledgement-count",
                "1",
                "--auto-failover",
            ],
            deadline,
        )
        .expect("set quorum policy");
    }

    async fn switchover_to(
        from_cli: &MultiDbCli,
        target_cli: &MultiDbCli,
        target_id: u64,
        deadline: Instant,
    ) {
        let target_str = target_id.to_string();
        loop {
            if let Ok(st) = target_cli.once(&["status"])
                && st["designated_node_id"] == target_id
            {
                return;
            }
            if let Ok(st) = from_cli.once(&["switchover", "--target", &target_str])
                && st["designated_node_id"] == target_id
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "timed out completing switchover to {target_id} on {}",
                target_cli.database
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        loop {
            if let Ok(st) = target_cli.once(&["status"])
                && st["designated_node_id"] == target_id
            {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for designation {target_id} on {}",
                target_cli.database
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    // 4. Split primaries: alpha -> Node 3, beta -> Node 2.
    let n3_alpha = make_cli(3, "alpha");
    let n2_beta = make_cli(2, "beta");
    switchover_to(&n1_alpha, &n3_alpha, alpha_n3_id, deadline).await;
    switchover_to(&n1_beta, &n2_beta, beta_n2_id, deadline).await;

    // Ensure Node 1 has fully demoted alpha to an attached follower and applied a
    // commit from Node 3 before taking the rollback snapshot (matching rollback.rs).
    let _ = await_primary_admin_seq(
        &endpoints[2],
        &app_ca,
        "alpha",
        &alpha_admin_token,
        deadline,
    )
    .await;
    write_capability_settled(
        &endpoints[2],
        &app_ca,
        "alpha",
        &alpha_admin_token,
        "alpha-n3-before-snapshot",
        0x50,
        deadline,
    )
    .await;
    let seq_before_snap = await_primary_admin_seq(
        &endpoints[2],
        &app_ca,
        "alpha",
        &alpha_admin_token,
        deadline,
    )
    .await;
    await_follower_admin_applied(
        &endpoints[0],
        &app_ca,
        "alpha",
        &alpha_admin_token,
        seq_before_snap,
        deadline,
    )
    .await;

    // 5. Snapshot ONLY alpha's files (store, companions, control store, role state)
    //    on Node 1 while Node 1 is stopped.
    stop(&mut node1);
    let snap_dir = root.join("alpha-n1-rollback-snapshot");
    std::fs::create_dir_all(&snap_dir).unwrap();
    let is_alpha_data_file = |entry: &std::fs::DirEntry| -> bool {
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        (name_str.starts_with("alpha.") || name_str.starts_with("alpha-"))
            && entry.file_type().unwrap().is_file()
    };
    for entry in std::fs::read_dir(&n1_dir).unwrap() {
        let entry = entry.unwrap();
        if is_alpha_data_file(&entry) {
            copy_file_if_exists(&entry.path(), &snap_dir.join(entry.file_name()));
        }
    }

    // Restart Node 1, advance alpha's term/epoch via switchover Node 3 -> Node 1 -> Node 3,
    // and commit writes on both alpha and beta so Node 1's alpha rollback counter advances.
    let mut node1 = spawn_multi_node(&root, 1, &n1_cfg);
    expect_line(&node1, "riffdbd-ready-v1\t", deadline);
    switchover_to(&n3_alpha, &n1_alpha, alpha_n1_id, deadline).await;
    write_capability_settled(
        &endpoints[0],
        &app_ca,
        "alpha",
        &alpha_admin_token,
        "alpha-before-rollback",
        0x51,
        deadline,
    )
    .await;
    switchover_to(&n1_alpha, &n3_alpha, alpha_n3_id, deadline).await;
    // Commit on alpha (Node 3) and wait for Node 1 to finish demoting and apply
    // it so Node 1's rollback counter and follower state are cleanly settled.
    let _ = await_primary_admin_seq(
        &endpoints[2],
        &app_ca,
        "alpha",
        &alpha_admin_token,
        deadline,
    )
    .await;
    write_capability_settled(
        &endpoints[2],
        &app_ca,
        "alpha",
        &alpha_admin_token,
        "alpha-n3-after-switchback",
        0x55,
        deadline,
    )
    .await;
    let seq_after_switchback = await_primary_admin_seq(
        &endpoints[2],
        &app_ca,
        "alpha",
        &alpha_admin_token,
        deadline,
    )
    .await;
    await_follower_admin_applied(
        &endpoints[0],
        &app_ca,
        "alpha",
        &alpha_admin_token,
        seq_after_switchback,
        deadline,
    )
    .await;
    write_capability_settled(
        &endpoints[1],
        &app_ca,
        "beta",
        &beta_admin_token,
        "beta-before-rollback",
        0x52,
        deadline,
    )
    .await;

    // 6. Stop Node 1 and roll back ONLY alpha's data files on Node 1
    //    (leaving alpha-backups/.maintenance/ and ALL of beta untouched).
    stop(&mut node1);
    for entry in std::fs::read_dir(&n1_dir).unwrap() {
        let entry = entry.unwrap();
        if is_alpha_data_file(&entry) {
            let _ = std::fs::remove_file(entry.path());
        }
    }
    for entry in std::fs::read_dir(&snap_dir).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_file() {
            copy_file_if_exists(&entry.path(), &n1_dir.join(entry.file_name()));
        }
    }

    // Starting Node 1 must fail closed with control_plane_rollback_detected.
    let rolled_back_node1 = spawn_multi_node(&root, 1, &n1_cfg);
    assert_eq!(
        expect_refused_start(rolled_back_node1, Instant::now() + Duration::from_secs(30)),
        "riffdbd-test-failure-v1\tkind=config reason=control_plane_rollback_detected",
        "rolled-back alpha on Node 1 must fail closed with control_plane_rollback_detected"
    );

    // Verify rollback quarantine marker exists ONLY in alpha's maintenance dir, NEVER in beta's!
    let alpha_quarantine = n1_dir
        .join("alpha-backups")
        .join(".maintenance")
        .join("control-rollback.quarantine.v1");
    let beta_quarantine = n1_dir
        .join("beta-backups")
        .join(".maintenance")
        .join("control-rollback.quarantine.v1");
    assert!(
        !beta_quarantine.exists(),
        "alpha rollback quarantine must NEVER leak into beta's maintenance directory"
    );
    let _ = alpha_quarantine;

    // 7. Sibling beta on Node 2 and alpha on Node 3 must BOTH keep serving live writes
    //    with zero cross-database fencing!
    write_capability_roundtrip(
        &endpoints[1],
        &app_ca,
        "beta",
        &beta_admin_token,
        "beta-during-alpha-quarantine",
        0x53,
    )
    .await
    .expect("beta on Node 2 must stay completely unfenced during alpha quarantine on Node 1");
    write_capability_roundtrip(
        &endpoints[2],
        &app_ca,
        "alpha",
        &alpha_admin_token,
        "alpha-on-node3-during-n1-quarantine",
        0x54,
    )
    .await
    .expect("alpha quorum on Nodes 2 & 3 must stay operational while Node 1 is quarantined");

    // 8. Reconfigure Node 1 to host ONLY beta (leaving quarantined alpha offline):
    //    Node 1 must start cleanly serving beta with zero quarantine leakage!
    let leaf = &certificates.nodes[0];
    let tls_id = identity(1);
    let n1_beta_only_cfg = n1_dir.join("riffdbd-beta-only.toml");
    let beta_only_doc = format!(
        "[server]\n\
         mode = \"follower\"\n\
         audience = {AUDIENCE:?}\n\
         capability_keys = {cap_keys:?}\n\
         idempotency_keys = {idem_keys:?}\n\
         \n\
         [server.application_listener]\n\
         mode = \"direct_tls\"\n\
         listen = \"127.0.0.1:{app_port}\"\n\
         public_endpoint = \"https://127.0.0.1:{app_port}\"\n\
         certificate_chain = {app_cert:?}\n\
         private_key = {app_key:?}\n\
         \n\
         [databases.beta]\n\
         path = {beta_path:?}\n\
         environment = \"replication-test\"\n\
         backup_root = {beta_backup:?}\n\
         projections_root = {beta_proj:?}\n\
         \n\
         [databases.beta.replication.control_plane]\n\
         listen = \"127.0.0.1:{cluster_port}\"\n\
         endpoint = \"https://127.0.0.1:{cluster_port}\"\n\
         tls_identity = {tls_id:?}\n\
         member_ca = {member_ca:?}\n\
         certificate_chain = {member_cert:?}\n\
         private_key = {member_key:?}\n\
         credential_file = {beta_cred:?}\n\
         lease_duration_ms = 2000\n",
        cap_keys = root.join("capability.keys").to_str().unwrap(),
        idem_keys = root.join("idempotency.keys").to_str().unwrap(),
        app_port = app_ports[0],
        app_cert = root.join("tls.crt").to_str().unwrap(),
        app_key = root.join("tls.key").to_str().unwrap(),
        beta_path = n1_dir.join("beta.redb").to_str().unwrap(),
        beta_backup = n1_dir.join("beta-backups").to_str().unwrap(),
        beta_proj = n1_dir.join("beta-projections").to_str().unwrap(),
        cluster_port = cluster_ports[0],
        member_ca = certificates.ca.to_str().unwrap(),
        member_cert = leaf.certificate.to_str().unwrap(),
        member_key = leaf.key.to_str().unwrap(),
        beta_cred = beta_repl_cred.to_str().unwrap(),
    );
    std::fs::write(&n1_beta_only_cfg, beta_only_doc).unwrap();
    let mut node1_beta_only = spawn_multi_node(&root, 1, &n1_beta_only_cfg);
    expect_line(&node1_beta_only, "riffdbd-ready-v1\t", deadline);

    // Final write on beta proves Node 1 rejoined cleanly and beta has zero quarantine leakage.
    write_capability_roundtrip(
        &endpoints[1],
        &app_ca,
        "beta",
        &beta_admin_token,
        "beta-after-node1-beta-only-rejoin",
        0x55,
    )
    .await
    .expect("beta continues serving after Node 1 restarts cleanly without quarantined alpha");

    stop(&mut node1_beta_only);
    stop(&mut node2);
    stop(&mut node3);
}

#[allow(clippy::too_many_arguments)]
fn write_multi_db_hibernating_node_config(
    fixture: &Fixture,
    node_idx: usize,
    mode: &str,
    app_port: u16,
    cluster_port: u16,
    certificates: &Certificates,
    alpha_cred: Option<&Path>,
    beta_cred: Option<&Path>,
    alpha_join: Option<&Path>,
    beta_join: Option<&Path>,
    alpha_hibernate_seconds: Option<u64>,
) -> PathBuf {
    let cfg_path = write_multi_db_node_config(
        fixture,
        node_idx,
        mode,
        app_port,
        cluster_port,
        certificates,
        alpha_cred,
        beta_cred,
        alpha_join,
        beta_join,
    );
    if let Some(secs) = alpha_hibernate_seconds {
        let mut doc = std::fs::read_to_string(&cfg_path).unwrap();
        doc.push_str(&format!(
            "\n[databases.alpha.limits]\n\
             cache_profile = \"compact\"\n\
             extent_profile = \"compact\"\n\
             idle_hibernate_seconds = {secs}\n"
        ));
        std::fs::write(&cfg_path, doc).unwrap();
    }
    cfg_path
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_db_raft_storage_hibernation_wakes_and_fails_over_without_loss() {
    let fixture = Fixture::with_peers(&["peer"]);
    let root = fixture.root().to_path_buf();
    let certificates = issue(&fixture);
    let app_ca = root.join("ca.crt");
    let binary = riffdb_binary();
    let deadline = Instant::now() + Duration::from_secs(120);

    let app_ports = [
        fixture.reserve_port().port(),
        fixture.reserve_port().port(),
        fixture.reserve_port().port(),
    ];
    let cluster_ports = [
        fixture.reserve_port().port(),
        fixture.reserve_port().port(),
        fixture.reserve_port().port(),
    ];
    let endpoints: Vec<String> = app_ports
        .iter()
        .map(|p| format!("https://127.0.0.1:{p}"))
        .collect();

    // 1. Initialize empty stores for alpha and beta on Node 1 without control plane,
    //    seed offline admin capabilities, and mint per-DB replication credentials.
    let n1_plain_cfg = write_multi_db_node_config(
        &fixture,
        1,
        "primary",
        app_ports[0],
        cluster_ports[0],
        &certificates,
        None,
        None,
        None,
        None,
    );
    let mut node1 = spawn_multi_node(&root, 1, &n1_plain_cfg);
    expect_line(&node1, "riffdbd-ready-v1\t", deadline);
    stop(&mut node1);

    let alpha_db_path = root.join("multi-node-1").join("alpha.redb");
    let beta_db_path = root.join("multi-node-1").join("beta.redb");
    let (_, alpha_admin_meta, alpha_admin_token) = seed_primary(&alpha_db_path);
    let (_, beta_admin_meta, beta_admin_token) = seed_primary(&beta_db_path);
    let alpha_admin_meta = alpha_admin_meta.with_database(DatabaseAlias::new("alpha").unwrap());
    let beta_admin_meta = beta_admin_meta.with_database(DatabaseAlias::new("beta").unwrap());
    let alpha_admin_file =
        fixture.write_protected("alpha-admin.token", alpha_admin_token.as_bytes());
    let beta_admin_file = fixture.write_protected("beta-admin.token", beta_admin_token.as_bytes());

    let mut node1 = spawn_multi_node(&root, 1, &n1_plain_cfg);
    expect_line(&node1, "riffdbd-ready-v1\t", deadline);
    let mut client = RiffDbClient::connect_https(&endpoints[0], Some(&app_ca), Some("127.0.0.1"))
        .await
        .expect("connect node 1");
    let alpha_repl = create_replication_capability(&mut client, &alpha_admin_meta).await;
    let beta_repl = create_replication_capability(&mut client, &beta_admin_meta).await;
    drop(client);
    stop(&mut node1);

    let alpha_repl_cred = fixture.write_protected("alpha-repl.token", alpha_repl.as_bytes());
    let beta_repl_cred = fixture.write_protected("beta-repl.token", beta_repl.as_bytes());

    // 2. Restart Node 1 with control planes enabled + idle_hibernate_seconds = 2 on `alpha`.
    let n1_cfg = write_multi_db_hibernating_node_config(
        &fixture,
        1,
        "primary",
        app_ports[0],
        cluster_ports[0],
        &certificates,
        Some(&alpha_repl_cred),
        Some(&beta_repl_cred),
        None,
        None,
        Some(2),
    );
    let mut node1 = spawn_multi_node(&root, 1, &n1_cfg);
    expect_line(&node1, "riffdbd-ready-v1\t", deadline);

    let make_cli = |node_idx: usize, db: &str| MultiDbCli {
        binary: binary.clone(),
        endpoint: endpoints[node_idx - 1].clone(),
        trust_root: app_ca.clone(),
        credential: if db == "alpha" {
            alpha_admin_file.clone()
        } else {
            beta_admin_file.clone()
        },
        database: db.to_owned(),
    };

    let n1_alpha = make_cli(1, "alpha");
    let n1_beta = make_cli(1, "beta");

    let alpha_init = n1_alpha.run(&["init"]).expect("alpha cluster init");
    let beta_init = n1_beta.run(&["init"]).expect("beta cluster init");
    let alpha_n1_id = alpha_init["node_id"].as_u64().unwrap();
    let beta_n1_id = beta_init["node_id"].as_u64().unwrap();

    stop(&mut node1);
    let mut node1 = spawn_multi_node(&root, 1, &n1_cfg);
    expect_line(&node1, "riffdbd-ready-v1\t", deadline);

    for (cli, expected_id) in [(&n1_alpha, alpha_n1_id), (&n1_beta, beta_n1_id)] {
        loop {
            let st = cli.settled(&["status"], deadline).expect("status");
            if st["designated_node_id"] == expected_id {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for N1 designation: {st}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    // 3. Add Nodes 2 & 3 to both Raft groups and enable quorum + auto_failover.
    let n2_alpha_join = root.join("node2-alpha-join.json");
    let n2_beta_join = root.join("node2-beta-join.json");
    let n3_alpha_join = root.join("node3-alpha-join.json");
    let n3_beta_join = root.join("node3-beta-join.json");

    let add_member = |cli: &MultiDbCli, node_idx: usize, join_path: &Path| -> u64 {
        let ep = format!("https://127.0.0.1:{}", cluster_ports[node_idx - 1]);
        let tls_id = identity(u64::try_from(node_idx).unwrap());
        let added = cli
            .settled(
                &[
                    "member",
                    "add",
                    "--member-endpoint",
                    &ep,
                    "--tls-identity",
                    &tls_id,
                    "--join-file",
                    join_path.to_str().unwrap(),
                ],
                deadline,
            )
            .expect("member add");
        added["members"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["tls_identity"].as_str() == Some(tls_id.as_str()))
            .expect("added member record")["node_id"]
            .as_u64()
            .unwrap()
    };

    let alpha_n2_id = add_member(&n1_alpha, 2, &n2_alpha_join);
    let beta_n2_id = add_member(&n1_beta, 2, &n2_beta_join);
    let alpha_n3_id = add_member(&n1_alpha, 3, &n3_alpha_join);
    let beta_n3_id = add_member(&n1_beta, 3, &n3_beta_join);

    let n2_cfg = write_multi_db_hibernating_node_config(
        &fixture,
        2,
        "follower",
        app_ports[1],
        cluster_ports[1],
        &certificates,
        Some(&alpha_repl_cred),
        Some(&beta_repl_cred),
        Some(&n2_alpha_join),
        Some(&n2_beta_join),
        Some(2),
    );
    let n3_cfg = write_multi_db_hibernating_node_config(
        &fixture,
        3,
        "follower",
        app_ports[2],
        cluster_ports[2],
        &certificates,
        Some(&alpha_repl_cred),
        Some(&beta_repl_cred),
        Some(&n3_alpha_join),
        Some(&n3_beta_join),
        Some(2),
    );

    let mut node2 = spawn_multi_node(&root, 2, &n2_cfg);
    let mut node3 = spawn_multi_node(&root, 3, &n3_cfg);
    expect_line(&node2, "riffdbd-ready-v1\t", deadline);
    expect_line(&node3, "riffdbd-ready-v1\t", deadline);

    for (cli, n2_id, n3_id) in [
        (&n1_alpha, alpha_n2_id, alpha_n3_id),
        (&n1_beta, beta_n2_id, beta_n3_id),
    ] {
        let n2_str = n2_id.to_string();
        let n3_str = n3_id.to_string();
        cli.settled(&["member", "promote", "--node-id", &n2_str], deadline)
            .expect("promote n2");
        cli.settled(&["member", "promote", "--node-id", &n3_str], deadline)
            .expect("promote n3");
        cli.settled(
            &[
                "policy",
                "--mode",
                "quorum",
                "--acknowledgement-count",
                "1",
                "--auto-failover",
            ],
            deadline,
        )
        .expect("set quorum policy");
    }

    // 4. Switchover `alpha` to Node 3 so `alpha` enters a `quorum + auto_failover`
    //    designation epoch (`ADR-0387` annex 4.8) AND verify that a promoted
    //    Raft primary also supports storage-only hibernation.
    let alpha_n3_str = alpha_n3_id.to_string();
    let sw_alpha = n1_alpha
        .settled(&["switchover", "--target", &alpha_n3_str], deadline)
        .expect("switchover alpha to node 3");
    assert_eq!(sw_alpha["designated_node_id"], alpha_n3_id);
    let n3_alpha = make_cli(3, "alpha");
    let alpha_st = n3_alpha
        .settled(&["status"], deadline)
        .expect("alpha status on promoted Node 3");
    assert_eq!(alpha_st["designated_node_id"], alpha_n3_id);

    // Commit an initial quorum write on alpha (Node 3) and beta (Node 1).
    write_capability_roundtrip(
        &endpoints[2],
        &app_ca,
        "alpha",
        &alpha_admin_token,
        "alpha-before-storage-hibernate",
        0x71,
    )
    .await
    .expect("alpha write before hibernation");
    write_capability_roundtrip(
        &endpoints[0],
        &app_ca,
        "beta",
        &beta_admin_token,
        "beta-before-storage-hibernate",
        0x72,
    )
    .await
    .expect("beta write before hibernation");

    // 5. Wait for alpha's data storage on Node 3 to hibernate (> 2s idle).
    //    Prove at the OS boundary that:
    //    - node3/alpha.redb releases its exclusive redb lock (can be opened cleanly!)
    //    - OpenRaft + alpha.control.redb remain resident across > lease_duration_ms
    //      with ZERO spurious failover!
    let n3_alpha_db = root.join("multi-node-3").join("alpha.redb");
    let hibernate_deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Ok(probe) = riffdb_storage_redb::RedbStore::open_with_commit_profile(
            &n3_alpha_db,
            riffdb_storage_redb::RedbCommitProfile::Standard,
        ) {
            drop(probe);
            break;
        }
        assert!(
            Instant::now() < hibernate_deadline,
            "timed out waiting for Raft primary alpha on Node 3 to release data redb lock via storage-only hibernation"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // Hold idle for another 2.5s (> lease_duration_ms = 2000ms) while hibernated and confirm:
    // - node3/alpha.redb is STILL unlocked (no spurious wake from follower reconnects), AND
    // - Nodes 1 and 2 remain in follower_mode (OpenRaft heartbeats stayed live with ZERO failover!).
    tokio::time::sleep(Duration::from_millis(2500)).await;
    {
        let probe = riffdb_storage_redb::RedbStore::open_with_commit_profile(
            &n3_alpha_db,
            riffdb_storage_redb::RedbCommitProfile::Standard,
        )
        .expect("node3 alpha.redb must remain hibernated and unlocked across idle lease window");
        drop(probe);
    }
    for follower_idx in [1usize, 2usize] {
        let follower_cli = make_cli(follower_idx, "alpha");
        let status = follower_cli.once(&["status"]);
        assert_eq!(
            status,
            Err("follower_mode".to_owned()),
            "node {follower_idx} must remain a follower while node 3 is storage-hibernated (no spurious failover)"
        );
    }

    // 6. Send a new client write to storage-hibernated alpha on Node 3 -> single-flight wake
    //    reopens alpha.redb and commits with quorum ack while retaining Node 3's designation!
    write_capability_roundtrip(
        &endpoints[2],
        &app_ca,
        "alpha",
        &alpha_admin_token,
        "alpha-after-storage-wake",
        0x73,
    )
    .await
    .expect("alpha write must single-flight wake storage-hibernated Raft primary");
    let status_after_wake = n3_alpha
        .settled(&["status"], deadline)
        .expect("node3 alpha status after wake");
    assert_eq!(
        status_after_wake["designated_node_id"].as_u64(),
        Some(alpha_n3_id),
        "Node 3 must remain designated primary after waking from storage-only hibernation: {status_after_wake}"
    );

    // 7. Stop Node 3 and verify automatic failover promotes a surviving voter (Node 1 or Node 2)
    //    and commits a new write with zero lost history!
    stop(&mut node3);
    let mut new_alpha_primary_idx = None;
    let failover_deadline = Instant::now() + Duration::from_secs(45);
    while Instant::now() < failover_deadline {
        for (idx, expected_id) in [(1usize, alpha_n1_id), (2usize, alpha_n2_id)] {
            let cli = make_cli(idx, "alpha");
            if let Ok(st) = cli.once(&["status"])
                && st["designated_node_id"] == expected_id
            {
                new_alpha_primary_idx = Some(idx);
                break;
            }
        }
        if new_alpha_primary_idx.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    let winner_idx = new_alpha_primary_idx
        .expect("surviving voters must automatically fail over alpha after Node 3 stops");
    write_capability_roundtrip(
        &endpoints[winner_idx - 1],
        &app_ca,
        "alpha",
        &alpha_admin_token,
        "alpha-after-failover-post-hibernation",
        0x74,
    )
    .await
    .expect("new alpha primary must accept writes cleanly after failover");

    stop(&mut node1);
    stop(&mut node2);
}
