//! `riffdb cluster` through the real CLI binary against a real daemon
//! (ADR-0387 decisions 11, 12 and 14, ADR-0393 decision 5): a primary
//! configured for a control plane that holds no control store is initialised
//! by `riffdb cluster init` into a one-voter cluster under a cluster id it
//! samples, a policy that does not fit one voter is refused with nothing
//! created, a second init is refused, and after a restart the plane runs,
//! designates the node and serves `cluster status` and membership changes
//! with typed refusals that change nothing.
// req: CPC-010

use super::*;
use serde_json::Value;
use std::process::Command;

/// The `riffdb` CLI binary: uses the pre-built sibling binary exported by
/// `scripts/nextest-sibling-binaries` when available, falling back to building
/// into this test's own target directory.
pub(super) fn riffdb_binary() -> PathBuf {
    if let Some(path) = std::env::var_os("RIFFDB_TEST_RIFFDB_BIN") {
        let candidate = PathBuf::from(path);
        assert!(
            candidate.is_file(),
            "RIFFDB_TEST_RIFFDB_BIN does not exist: {}",
            candidate.display()
        );
        return candidate;
    }
    let daemon = PathBuf::from(env!("CARGO_BIN_EXE_riffdbd-control-plane-fixture"));
    let profile = daemon.parent().expect("a profile directory");
    let target = profile.parent().expect("a target directory");
    let status = Command::new(env!("CARGO"))
        .args([
            "build",
            "--locked",
            "--quiet",
            "-p",
            "riffdb-cli",
            "--bin",
            "riffdb",
            "--target-dir",
        ])
        .arg(target)
        .status()
        .expect("cargo runs");
    assert!(status.success(), "the riffdb CLI builds");
    profile.join("riffdb")
}

/// One CLI invocation: `Ok(result)` on success, `Err(code)` for a typed
/// refusal or error.
pub(super) struct Cli {
    pub(super) binary: PathBuf,
    pub(super) endpoint: String,
    pub(super) trust_root: PathBuf,
    pub(super) credential: PathBuf,
}

impl Cli {
    /// One answer; an answer refused as unavailable before the request
    /// started changed nothing and is retried, within the group budget.
    pub(super) fn run(&self, args: &[&str]) -> Result<Value, String> {
        let deadline = Instant::now() + GROUP_TIMEOUT;
        loop {
            match self.once(args) {
                Err(code) if code == "storage_unavailable" && Instant::now() < deadline => {}
                answer => return answer,
            }
        }
    }

    pub(super) fn once(&self, args: &[&str]) -> Result<Value, String> {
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
            .arg("default")
            .arg("--credential-file")
            .arg(&self.credential)
            .arg("cluster")
            .args(args)
            .output()
            .expect("the CLI runs");
        let value: Value = serde_json::from_slice(&output.stdout).unwrap_or_else(|_| {
            panic!(
                "{args:?}: stdout={} stderr={}",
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

    /// Retries a command refused as transiently unavailable while the plane
    /// starts, until `deadline`.
    fn settled(&self, args: &[&str], deadline: Instant) -> Result<Value, String> {
        loop {
            match self.run(args) {
                Err(code)
                    if Instant::now() < deadline
                        && matches!(
                            code.as_str(),
                            "cluster_not_configured" | "cluster_not_leader"
                        ) => {}
                answer => return answer,
            }
        }
    }
}

/// Node 1 under the control-plane fixture daemon, configured for a control
/// plane that neither seeds nor joins a cluster and names no cluster id: it
/// awaits `cluster init`.
fn awaiting_init(
    fixture: &Fixture,
    certificates: &Certificates,
    cluster: u16,
) -> ChildProcessController {
    let leaf = &certificates.nodes[0];
    let spec = ChildProcessSpec::new(env!("CARGO_BIN_EXE_riffdbd-control-plane-fixture"))
        .unwrap()
        .clear_environment()
        .stderr_log(fixture.stderr_log("primary"))
        .arg("--config")
        .unwrap()
        .arg(fixture.config("primary"))
        .unwrap()
        .env("RIFFDB_TEST_DAEMON_FAILURE_EVIDENCE", "1")
        .unwrap()
        .env("RIFFDB_TEST_CONTROL_NODE", "1")
        .unwrap()
        .env("RIFFDB_TEST_CONTROL_TRUST_ROOT", &certificates.ca)
        .unwrap()
        .env("RIFFDB_TEST_CONTROL_CERTIFICATE", &leaf.certificate)
        .unwrap()
        .env("RIFFDB_TEST_CONTROL_KEY", &leaf.key)
        .unwrap()
        .env("RIFFDB_TEST_CONTROL_LISTEN", format!("127.0.0.1:{cluster}"))
        .unwrap()
        .env(
            "RIFFDB_TEST_CONTROL_CREDENTIAL",
            fixture.root().join("replication.token"),
        )
        .unwrap();
    ChildProcessController::spawn(&spec).unwrap()
}

fn voters_and_learners(status: &Value) -> Vec<(u64, String)> {
    status["members"]
        .as_array()
        .expect("members")
        .iter()
        .map(|member| {
            (
                member["node_id"].as_u64().expect("a node id"),
                member["role"].as_str().expect("a role").to_owned(),
            )
        })
        .collect()
}

/// `riffdb cluster init` forms a one-voter cluster of the answering node
/// under a sampled cluster id, refuses a policy that does not fit one voter
/// and a second init with nothing changed, and after a restart the node's
/// plane designates it and serves the operator surface.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cluster_init_through_the_cli_forms_a_one_voter_cluster_the_restarted_node_leads() {
    let deadline = Instant::now() + GROUP_TIMEOUT;
    let binary = riffdb_binary();
    let fixture = Fixture::with_peers(&["peer"]);
    let certificates = issue(&fixture);
    let cluster = fixture.reserve_port();
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (_, admin, token) = seed_primary(&fixture.database("primary"));
    let credential = fixture.write_protected("admin.token", token.as_bytes());
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    fixture.write_protected("replication.token", replication.as_bytes());
    drop(client);
    stop(&mut primary);
    let cli = Cli {
        binary,
        endpoint: fixture.endpoint("primary"),
        trust_root: fixture.root().join("ca.crt"),
        credential,
    };
    let store = riffdb_storage_redb::control_store_path(&fixture.database("primary"));

    let mut node = awaiting_init(&fixture, &certificates, cluster.port());
    expect_line(&node, "riffdbd-ready-v1\t", deadline);
    // No plane runs before init.
    assert_eq!(
        cli.run(&["status"]),
        Err("cluster_not_configured".to_owned())
    );
    // A policy that does not fit one voter creates nothing.
    assert_eq!(
        cli.run(&["init", "--mode", "quorum", "--acknowledgement-count", "0"]),
        Err("cluster_invalid_policy".to_owned())
    );
    assert_eq!(
        cli.run(&["init", "--mode", "quorum", "--acknowledgement-count", "1"]),
        Err("cluster_acknowledgement_out_of_range".to_owned())
    );
    assert!(!store.exists(), "a refused init creates no control store");

    let initialised = cli.run(&["init"]).expect("cluster init");
    let cluster_id = initialised["cluster_id"].as_str().expect("a cluster id");
    assert_eq!(cluster_id.len(), 32);
    assert_ne!(cluster_id, "0".repeat(32));
    assert_eq!(initialised["node_id"], 1);
    assert_eq!(voters_and_learners(&initialised), [(1, "voter".to_owned())]);
    assert_eq!(
        initialised["members"][0]["endpoint"],
        format!("https://127.0.0.1:{}", cluster.port())
    );
    assert_eq!(initialised["members"][0]["tls_identity"], identity(1));
    assert_eq!(initialised["designated_node_id"], Value::Null);
    assert_eq!(initialised["policy"]["mode"], "local");
    assert!(store.exists(), "init created the control store");
    assert_eq!(
        cli.run(&["init"]),
        Err("cluster_already_initialised".to_owned())
    );

    // After a restart the plane runs, and its first designation names the
    // node, continuing its lineage.
    stop(&mut node);
    let mut node = awaiting_init(&fixture, &certificates, cluster.port());
    expect_line(&node, "riffdbd-ready-v1\t", deadline);
    expect_line(&node, &format!("{OBSERVED}\tstarted\t1"), deadline);
    let status = loop {
        let status = cli.settled(&["status"], deadline).expect("cluster status");
        if status["designated_node_id"] == 1 || Instant::now() >= deadline {
            break status;
        }
    };
    assert_eq!(status["designated_node_id"], 1, "{status}");
    assert_eq!(status["cluster_id"], cluster_id, "the cluster id persists");
    assert_eq!(voters_and_learners(&status), [(1, "voter".to_owned())]);
    assert_eq!(
        cli.run(&["init"]),
        Err("cluster_already_initialised".to_owned())
    );

    // Membership changes through the CLI, each refusal changing nothing.
    let learner = format!("https://127.0.0.1:{}", fixture.reserve_port().port());
    let added_file = fixture.root().join("join-added.json");
    let added = cli
        .settled(
            &[
                "member",
                "add",
                "--member-endpoint",
                &learner,
                "--tls-identity",
                &identity(2),
                "--join-file",
                added_file.to_str().unwrap(),
            ],
            deadline,
        )
        .expect("member add");
    // ADR-0414 Amendment 1: `member add` runs on the designated primary and
    // its join file names it; `cluster status --join-file` names the
    // applied designee.
    let status_file = fixture.root().join("join-status.json");
    cli.run(&["status", "--join-file", status_file.to_str().unwrap()])
        .expect("cluster status --join-file");
    for file in [&added_file, &status_file] {
        let document: Value = serde_json::from_slice(&std::fs::read(file).unwrap()).unwrap();
        assert_eq!(
            document["designated_node_id"], 1,
            "the join file names the designated primary: {document}"
        );
    }
    // ADR-0414 decision 1: the primary minted the learner's node id.
    let learner_id = voters_and_learners(&added)
        .into_iter()
        .find(|(id, _)| *id != 1)
        .expect("the added learner")
        .0;
    let learner_text = learner_id.to_string();
    assert_eq!(
        voters_and_learners(&added),
        [(1, "voter".to_owned()), (learner_id, "learner".to_owned())]
    );
    // CPC-025: an identity another member records is refused.
    assert_eq!(
        cli.run(&[
            "member",
            "add",
            "--member-endpoint",
            &learner,
            "--tls-identity",
            &identity(2),
        ]),
        Err("cluster_invalid_record".to_owned())
    );
    assert_eq!(
        cli.run(&["member", "remove", "--node-id", "1"]),
        Err("cluster_removes_designated_primary".to_owned())
    );
    assert_eq!(
        cli.run(&["policy", "--mode", "quorum", "--acknowledgement-count", "1"]),
        Err("cluster_acknowledgement_out_of_range".to_owned())
    );
    let unchanged = cli.run(&["status"]).expect("cluster status");
    assert_eq!(
        voters_and_learners(&unchanged),
        [(1, "voter".to_owned()), (learner_id, "learner".to_owned())]
    );
    assert_eq!(unchanged["policy"]["mode"], "local");
    let removed = cli
        .run(&["member", "remove", "--node-id", &learner_text])
        .expect("the learner is removed");
    assert_eq!(voters_and_learners(&removed), [(1, "voter".to_owned())]);
    stop(&mut node);
}

/// The production `riffdbd` binary configured for a control plane by its
/// configuration file alone (`[server.replication.control_plane]`, ADR-0393
/// decision 12): no fixture daemon and no `RIFFDB_TEST_*` variable.
fn production_node(fixture: &Fixture) -> ChildProcessController {
    production(fixture, "primary", None)
}

/// As [`production_node`] for node `name` in `mode`.
fn production(fixture: &Fixture, name: &str, mode: Option<&str>) -> ChildProcessController {
    let mut spec = ChildProcessSpec::new(env!("CARGO_BIN_EXE_riffdbd"))
        .unwrap()
        .clear_environment()
        .stderr_log(fixture.stderr_log(name))
        .arg("--config")
        .unwrap()
        .arg(fixture.config(name))
        .unwrap();
    if let Some(mode) = mode {
        spec = spec.arg("--mode").unwrap().arg(mode).unwrap();
    }
    ChildProcessController::spawn(&spec).unwrap()
}

/// Adds the node's control plane to its configuration file: its cluster
/// listener on `cluster`, the member CA, its own leaf for node 1's identity,
/// and its replication credential.
fn configure_control_plane(fixture: &Fixture, certificates: &Certificates, cluster: u16) {
    configure_member(fixture, certificates, "primary", 1, cluster, "");
}

/// Adds node `name`'s control plane, presenting node `id`'s leaf on its
/// cluster listener at `cluster`, to its configuration file, followed by
/// `extra` lines such as its `join_file`.
fn configure_member(
    fixture: &Fixture,
    certificates: &Certificates,
    name: &str,
    id: u64,
    cluster: u16,
    extra: &str,
) {
    let config = fixture.config(name);
    let mut document = std::fs::read_to_string(&config).unwrap();
    let leaf = &certificates.nodes[usize::try_from(id - 1).unwrap()];
    document.push_str(&format!(
        "\n[server.replication.control_plane]\n\
         listen = \"127.0.0.1:{cluster}\"\n\
         endpoint = \"https://127.0.0.1:{cluster}\"\n\
         tls_identity = {identity:?}\n\
         member_ca = {ca:?}\n\
         certificate_chain = {certificate:?}\n\
         private_key = {key:?}\n\
         credential_file = {credential:?}\n{extra}",
        identity = identity(id),
        ca = certificates.ca,
        certificate = leaf.certificate,
        key = leaf.key,
        credential = fixture.root().join("replication.token"),
    ));
    std::fs::write(&config, document).unwrap();
}

/// A primary configured for a control plane through the public
/// configuration, with no fixture environment, awaits `cluster init`; `riffdb
/// cluster init` forms a one-voter cluster of it under a sampled node id, and
/// after a restart its plane designates it, `cluster status` reports it, and
/// `member add` answers the membership with the new learner.
// req: CPC-016, CPC-025
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_production_configured_primary_is_initialised_and_led_through_the_cli() {
    let deadline = Instant::now() + GROUP_TIMEOUT;
    let binary = riffdb_binary();
    let fixture = Fixture::with_peers(&["peer"]);
    let certificates = issue(&fixture);
    let cluster = fixture.reserve_port();
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (_, admin, token) = seed_primary(&fixture.database("primary"));
    let credential = fixture.write_protected("admin.token", token.as_bytes());
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    fixture.write_protected("replication.token", replication.as_bytes());
    drop(client);
    stop(&mut primary);
    let cli = Cli {
        binary,
        endpoint: fixture.endpoint("primary"),
        trust_root: fixture.root().join("ca.crt"),
        credential,
    };
    let store = riffdb_storage_redb::control_store_path(&fixture.database("primary"));
    configure_control_plane(&fixture, &certificates, cluster.port());

    let mut node = production_node(&fixture);
    expect_line(&node, "riffdbd-ready-v1\t", deadline);
    assert_eq!(
        cli.run(&["status"]),
        Err("cluster_not_configured".to_owned()),
        "no plane runs before init"
    );
    let initialised = cli.run(&["init"]).expect("cluster init");
    let cluster_id = initialised["cluster_id"]
        .as_str()
        .expect("a cluster id")
        .to_owned();
    assert_eq!(cluster_id.len(), 32);
    let node_id = initialised["node_id"].as_u64().expect("a node id");
    assert_eq!(
        voters_and_learners(&initialised),
        [(node_id, "voter".to_owned())]
    );
    assert_eq!(
        initialised["members"][0]["endpoint"],
        format!("https://127.0.0.1:{}", cluster.port())
    );
    assert_eq!(initialised["members"][0]["tls_identity"], identity(1));
    assert!(store.exists(), "init created the control store");

    stop(&mut node);
    let mut node = production_node(&fixture);
    expect_line(&node, "riffdbd-ready-v1\t", deadline);
    let status = loop {
        let status = cli.settled(&["status"], deadline).expect("cluster status");
        if status["designated_node_id"] == node_id || Instant::now() >= deadline {
            break status;
        }
    };
    assert_eq!(status["designated_node_id"], node_id, "{status}");
    assert_eq!(
        status["cluster_id"],
        cluster_id.as_str(),
        "the cluster id persists"
    );
    assert_eq!(
        voters_and_learners(&status),
        [(node_id, "voter".to_owned())]
    );
    let learner = format!("https://127.0.0.1:{}", fixture.reserve_port().port());
    let added_file = fixture.root().join("join-added.json");
    let added = cli
        .settled(
            &[
                "member",
                "add",
                "--member-endpoint",
                &learner,
                "--tls-identity",
                &identity(2),
                "--join-file",
                added_file.to_str().unwrap(),
            ],
            deadline,
        )
        .expect("member add");
    // ADR-0414 Amendment 1: `member add` runs on the designated primary and
    // its join file names it; `cluster status --join-file` names the
    // applied designee.
    let status_file = fixture.root().join("join-status.json");
    cli.run(&["status", "--join-file", status_file.to_str().unwrap()])
        .expect("cluster status --join-file");
    for file in [&added_file, &status_file] {
        let document: Value = serde_json::from_slice(&std::fs::read(file).unwrap()).unwrap();
        assert_eq!(
            document["designated_node_id"], node_id,
            "the join file names the designated primary: {document}"
        );
    }
    let learner_id = voters_and_learners(&added)
        .into_iter()
        .find(|(id, _)| *id != node_id)
        .expect("the added learner")
        .0;
    assert_eq!(added["cluster_id"], cluster_id.as_str());
    let mut members = voters_and_learners(&added);
    members.sort();
    let mut expected = vec![
        (node_id, "voter".to_owned()),
        (learner_id, "learner".to_owned()),
    ];
    expected.sort();
    assert_eq!(members, expected);
    // ADR-0410 decision 4: init and `member add` give each member a
    // registration hold, and the primary registers the added learner under
    // it, awaiting its bootstrap, before `member add` answers.
    let hold_of = |status: &Value, id: u64| {
        let hold = status["members"]
            .as_array()
            .expect("members")
            .iter()
            .find(|member| member["node_id"] == id)
            .and_then(|member| member["registration_hold"].as_str())
            .unwrap_or_else(|| panic!("member {id} carries a registration hold: {status}"))
            .to_owned();
        assert_eq!(hold.len(), 32);
        assert_ne!(hold, "0".repeat(32));
        hold
    };
    let own = hold_of(&added, node_id);
    let learner_hold = hold_of(&added, learner_id);
    assert_ne!(own, learner_hold);
    stop(&mut node);
    let registrations = control_registrations(&fixture.database("primary"));
    assert_eq!(
        registrations
            .iter()
            .map(|(hold, _)| hold.clone())
            .collect::<Vec<_>>(),
        [learner_hold],
        "the learner is registered once, and the node's own hold is not"
    );
    assert_eq!(
        registrations[0].1,
        riffdb_storage_api::FollowerRegistrationPhaseV1::AwaitingBootstrap
    );
}

/// The control-plane registrations of the stopped store at `database`: each
/// hold in hex with its phase, in audit order.
fn control_registrations(
    database: &std::path::Path,
) -> Vec<(String, riffdb_storage_api::FollowerRegistrationPhaseV1)> {
    use riffdb_storage_api::{
        AdministrationAuditReader as _, AdministrationAuditScan, AdministrationAuditScanRequest,
        ReplicationAdministrationOriginV1, StorageScanLimit, StoredAdministrationAuditRecordV1,
    };
    let ports = open_primary(database);
    let AdministrationAuditScan::ExactEnd { records } = ports
        .scan_administration_audit(AdministrationAuditScanRequest::new(
            None,
            StorageScanLimit::new(500).unwrap(),
        ))
        .unwrap()
    else {
        panic!("bounded administration evidence must end");
    };
    records
        .into_iter()
        .filter_map(|record| match record.into_parts().0 {
            StoredAdministrationAuditRecordV1::Replication(value) => {
                let ReplicationAdministrationOriginV1::ControlPlane { principal, .. } =
                    value.origin()
                else {
                    return None;
                };
                assert_eq!(principal.principal_id().as_str(), "riffdb-control-plane");
                assert_eq!(principal.actor_kind(), riffdb_types::ActorKind::Service);
                Some((
                    hex(value.after().hold().id().as_bytes()),
                    value.after().phase(),
                ))
            }
            _ => None,
        })
        .collect()
}

/// The join marker of node `name` (ADR-0414 decision 4).
fn join_marker(fixture: &Fixture, name: &str) -> PathBuf {
    fixture
        .root()
        .join(format!("{name}-backups"))
        .join(".maintenance")
        .join("control-join.v1")
}

/// ADR-0414 decisions 4 and 5 (CPC-030): a production node refuses start,
/// creating no control store and writing no join marker, when it names a
/// join file with a primary store, a join file that does not record it, or
/// one it cannot read.
// req: CPC-030
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_joiner_refuses_a_primary_store_a_join_file_without_it_and_an_unreadable_one() {
    let deadline = Instant::now() + GROUP_TIMEOUT;
    let fixture = Fixture::with_peers(&["peer"]);
    let certificates = issue(&fixture);
    let port = fixture.reserve_port();
    let port = port.port();
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    fixture.write_protected("replication.token", replication.as_bytes());
    drop(client);
    stop(&mut primary);
    let endpoint = format!("https://127.0.0.1:{port}");
    let write_join = |file: &str, cluster: [u8; 16], node_endpoint: &str| {
        let join = riffdb_types::ClusterJoinFileV1::new(
            cluster,
            vec![
                riffdb_types::ClusterJoinMemberV1 {
                    node_id: 11,
                    endpoint: "https://127.0.0.1:1".to_owned(),
                    tls_identity: identity(1),
                    registration_hold: [0x11; 16],
                    voter: true,
                },
                riffdb_types::ClusterJoinMemberV1 {
                    node_id: 12,
                    endpoint: node_endpoint.to_owned(),
                    tls_identity: identity(2),
                    registration_hold: [0x12; 16],
                    voter: false,
                },
            ],
            11,
            *lineage.database_id().as_bytes(),
            lineage.history_incarnation(),
        )
        .unwrap();
        let path = fixture.root().join(file);
        std::fs::write(&path, join.encode()).unwrap();
        path.to_str().unwrap().to_owned()
    };
    let refused = |name: &str, mode: Option<&str>, reason: &str| {
        let process = fixture.spawn(name, mode);
        assert_eq!(
            expect_refused_start(process, deadline),
            format!("riffdbd-test-failure-v1\tkind=config reason={reason}")
        );
    };
    let ours = write_join("join-ours.json", [0x21; 16], &endpoint);
    let join_line = |path: &str| format!("join_file = {path:?}\n");

    // A primary store with a join file.
    let primary_config = std::fs::read_to_string(fixture.config("primary")).unwrap();
    configure_member(
        &fixture,
        &certificates,
        "primary",
        2,
        port,
        &join_line(&ours),
    );
    refused("primary", None, "control_plane_join_with_primary_store");
    let store = riffdb_storage_redb::control_store_path(&fixture.database("primary"));
    assert!(!store.exists(), "a refused join creates no control store");
    assert!(!join_marker(&fixture, "primary").exists());
    std::fs::write(fixture.config("primary"), &primary_config).unwrap();

    // A follower whose join file does not record it, then one it cannot
    // read. Its source is the plane's, never a configured one.
    let follower_config = std::fs::read_to_string(fixture.config("follower")).unwrap();
    let other = write_join("join-other.json", [0x21; 16], "https://127.0.0.1:2");
    let missing = fixture.root().join("join-missing.json");
    for (path, reason) in [
        (other, "control_plane_join_file_without_this_node"),
        (
            missing.to_str().unwrap().to_owned(),
            "control_plane_join_file_unreadable",
        ),
    ] {
        std::fs::write(fixture.config("follower"), &follower_config).unwrap();
        configure_member(
            &fixture,
            &certificates,
            "follower",
            2,
            port,
            &join_line(&path),
        );
        refused("follower", Some("follower"), reason);
    }
    // ADR-0414 Amendment 1 decision 4: a control-plane node follows the
    // applied designation, so a configured source is refused.
    fixture.configure_source_with_hold(
        "follower",
        lineage,
        &replication,
        &fixture.endpoint("primary"),
        &hex(&[0x12; 16]),
    );
    configure_member(
        &fixture,
        &certificates,
        "follower",
        2,
        port,
        &join_line(&ours),
    );
    refused(
        "follower",
        Some("follower"),
        "control_plane_with_replication_source",
    );
    let follower_store = riffdb_storage_redb::control_store_path(&fixture.database("follower"));
    assert!(!follower_store.exists(), "a refused join creates no store");
    assert!(
        !join_marker(&fixture, "follower").exists(),
        "a refused join writes no marker"
    );
}

/// A cluster is formed before any contract is deployed: `cluster init` on a
/// production primary awaiting its first deployment, then `member add
/// --join-file`, and the joiner, started from that join file alone, with no
/// `[server.replication_source]` and no lineage read from another store,
/// bootstraps from the designee the file names under the database id and
/// history incarnation it carries (ADR-0414 Amendments 1 and 2) and becomes
/// ready. A primary awaiting deployment used to refuse every replication
/// stream as unavailable, so the joiner retried forever and never printed
/// readiness.
///
/// CPC-018: once joined, the member refuses to start while its join marker
/// exists and its control store is missing, or is another node's (the
/// primary's), and starts again over its own.
// req: CPC-030, CPC-018
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_joiner_bootstraps_from_a_primary_awaiting_its_first_deployment() {
    let deadline = Instant::now() + 2 * GROUP_TIMEOUT;
    let fixture = Fixture::with_peers(&["peer"]);
    let certificates = issue(&fixture);
    let ports = [fixture.reserve_port(), fixture.reserve_port()];
    let (cli, mut node, _) =
        initialised_production_cluster(&fixture, &certificates, ports[0].port(), deadline).await;
    let port = ports[1].port();
    let join_file = fixture.root().join("join-2.json");
    let join_text = join_file.to_str().unwrap().to_owned();
    cli.settled(
        &[
            "member",
            "add",
            "--member-endpoint",
            &format!("https://127.0.0.1:{port}"),
            "--tls-identity",
            &identity(2),
            "--join-file",
            &join_text,
        ],
        deadline,
    )
    .expect("member add");
    // ADR-0414 Amendment 2: the file carries the writer's database lineage,
    // as the writer's own store records it.
    let document: Value = serde_json::from_slice(&std::fs::read(&join_file).unwrap()).unwrap();
    configure_member(
        &fixture,
        &certificates,
        "follower",
        2,
        port,
        &format!("join_file = {join_text:?}\n"),
    );
    let mut joiner = production(&fixture, "follower", Some("follower"));
    expect_line(&joiner, "riffdbd-ready-v1\t", deadline);
    assert!(join_marker(&fixture, "follower").exists());
    stop(&mut joiner);
    stop(&mut node);
    let refused = |reason: &str| {
        let process = fixture.spawn("follower", Some("follower"));
        assert_eq!(
            expect_refused_start(process, deadline),
            format!("riffdbd-test-failure-v1\tkind=config reason={reason}")
        );
    };
    let own = riffdb_storage_redb::control_store_path(&fixture.database("follower"));
    let kept = fixture.root().join("follower-control-store.kept");
    std::fs::rename(&own, &kept).unwrap();
    refused("control_plane_join_marker_without_store");
    std::fs::copy(
        riffdb_storage_redb::control_store_path(&fixture.database("primary")),
        &own,
    )
    .unwrap();
    refused("control_plane_join_of_another_identity");
    std::fs::rename(&kept, &own).unwrap();
    assert!(
        join_marker(&fixture, "follower").exists(),
        "a refused start keeps the marker"
    );
    let mut node = production_node(&fixture);
    let mut joiner = production(&fixture, "follower", Some("follower"));
    expect_line(&joiner, "riffdbd-ready-v1\t", deadline);
    stop(&mut joiner);
    stop(&mut node);
    let lineage = open_primary(&fixture.database("primary"))
        .published_changelog_snapshot_v3()
        .unwrap()
        .authoritative_state_v3()
        .unwrap()
        .history()
        .lineage();
    assert_eq!(
        document["database_id"],
        hex(lineage.database_id().as_bytes()),
        "{document}"
    );
    assert_eq!(
        document["history_incarnation"],
        lineage.history_incarnation(),
        "{document}"
    );
}

/// A production primary configured for a control plane on `cluster`,
/// initialised by `riffdb cluster init`, restarted so its plane designates
/// it, and ready: the CLI against it, the running node and its node id.
async fn initialised_production_cluster(
    fixture: &Fixture,
    certificates: &Certificates,
    cluster: u16,
    deadline: Instant,
) -> (Cli, ChildProcessController, u64) {
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (_, admin, token) = seed_primary(&fixture.database("primary"));
    let credential = fixture.write_protected("admin.token", token.as_bytes());
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    fixture.write_protected("replication.token", replication.as_bytes());
    drop(client);
    stop(&mut primary);
    let cli = Cli {
        binary: riffdb_binary(),
        endpoint: fixture.endpoint("primary"),
        trust_root: fixture.root().join("ca.crt"),
        credential,
    };
    configure_control_plane(fixture, certificates, cluster);
    let mut node = production_node(fixture);
    expect_line(&node, "riffdbd-ready-v1\t", deadline);
    let first = cli.run(&["init"]).expect("cluster init")["node_id"]
        .as_u64()
        .expect("a node id");
    stop(&mut node);
    let node = production_node(fixture);
    expect_line(&node, "riffdbd-ready-v1\t", deadline);
    while cli.settled(&["status"], deadline).expect("cluster status")["designated_node_id"] != first
    {
        assert!(Instant::now() < deadline, "never designated");
    }
    (cli, node, first)
}

/// ADR-0414 Amendments 2 and 3 and ADR-0410 Amendment 4: a joiner whose join
/// file names an incarnation the designee does not serve is refused
/// `FOREIGN_LINEAGE`, and one whose file lacks the designee is answered
/// `NOT_DESIGNEE` by every other member it records; each refuses start as
/// `RDB-CONFIG-0001` with the remedy to regenerate the file. A retry with a
/// file that records the designee, whichever member it names, reuses the
/// control store and marker the refused start created, finds the designee
/// among the file's members and becomes ready.
// req: CPC-030, CPC-029
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_joiner_refuses_a_stale_join_file_and_rejoins_from_a_regenerated_one() {
    let deadline = Instant::now() + 3 * GROUP_TIMEOUT;
    let fixture = Fixture::with_peers(&["peer"]);
    let certificates = issue(&fixture);
    let ports = [fixture.reserve_port(), fixture.reserve_port()];
    let (cli, mut node, first) =
        initialised_production_cluster(&fixture, &certificates, ports[0].port(), deadline).await;
    let add = |id: u64, port: u16, file: &std::path::Path| {
        cli.settled(
            &[
                "member",
                "add",
                "--member-endpoint",
                &format!("https://127.0.0.1:{port}"),
                "--tls-identity",
                &identity(id),
                "--join-file",
                file.to_str().unwrap(),
            ],
            deadline,
        )
        .expect("member add")
    };
    let rewrite = |from: &std::path::Path, to: &str, edit: &dyn Fn(&mut Value)| {
        let mut document: Value = serde_json::from_slice(&std::fs::read(from).unwrap()).unwrap();
        edit(&mut document);
        let path = fixture.root().join(to);
        std::fs::write(&path, serde_json::to_vec_pretty(&document).unwrap()).unwrap();
        path.to_str().unwrap().to_owned()
    };
    let stale = "riffdbd-test-failure-v1\tkind=config reason=control_plane_join_file_stale";

    // An incarnation the designee does not serve.
    let join_2 = fixture.root().join("join-2.json");
    add(2, ports[1].port(), &join_2);
    let older = rewrite(&join_2, "join-2-older.json", &|document| {
        let incarnation = document["history_incarnation"].as_u64().unwrap();
        document["history_incarnation"] = Value::from(incarnation + 1);
    });
    let follower_config = std::fs::read_to_string(fixture.config("follower")).unwrap();
    configure_member(
        &fixture,
        &certificates,
        "follower",
        2,
        ports[1].port(),
        &format!("join_file = {older:?}\n"),
    );
    let refused = fixture.spawn("follower", Some("follower"));
    assert_eq!(expect_refused_start(refused, deadline), stale);
    assert!(
        join_marker(&fixture, "follower").exists(),
        "steps (c) and (d) ran before the refusal"
    );
    std::fs::write(fixture.config("follower"), &follower_config).unwrap();
    configure_member(
        &fixture,
        &certificates,
        "follower",
        2,
        ports[1].port(),
        &format!("join_file = {:?}\n", join_2.to_str().unwrap()),
    );
    let mut joiner = production(&fixture, "follower", Some("follower"));
    expect_line(&joiner, "riffdbd-ready-v1\t", deadline);
    let status = cli.settled(&["status"], deadline).expect("cluster status");
    assert_eq!(status["designated_node_id"], first, "{status}");

    // ADR-0410 Amendment 4 decisions 4 and 6: a file that records the
    // designee is current whichever member it names. Node 2, the running
    // learner, answers `NOT_DESIGNEE`.
    let learner: Value = serde_json::from_slice(&std::fs::read(&join_2).unwrap()).unwrap();
    let learner_id = learner["members"]
        .as_array()
        .unwrap()
        .iter()
        .find(|member| member["tls_identity"] == identity(2))
        .and_then(|member| member["node_id"].as_u64())
        .expect("node 2's record");
    assert_ne!(learner_id, first);
    let ports_3 = fixture.reserve_port();
    let join_3 = fixture.root().join("join-3.json");
    add(3, ports_3.port(), &join_3);
    // A file that lacks the designee: every member it records but the one it
    // names answers `NOT_DESIGNEE` in one round, so start is refused as stale
    // well inside one group timeout rather than retried.
    let without_designee = rewrite(&join_3, "join-3-without-designee.json", &|document| {
        document["designated_node_id"] = Value::from(learner_id);
        let members = document["members"].as_array_mut().unwrap();
        members.retain(|member| member["node_id"].as_u64() != Some(first));
        // A membership records at least one voter.
        for member in members.iter_mut() {
            if member["node_id"].as_u64() == Some(learner_id) {
                member["role"] = Value::from("voter");
            }
        }
    });
    let peer_config = std::fs::read_to_string(fixture.config("peer")).unwrap();
    configure_member(
        &fixture,
        &certificates,
        "peer",
        3,
        ports_3.port(),
        &format!("join_file = {without_designee:?}\n"),
    );
    let refused = fixture.spawn("peer", Some("follower"));
    assert_eq!(
        expect_refused_start(refused, (Instant::now() + GROUP_TIMEOUT).min(deadline)),
        stale
    );
    assert!(
        join_marker(&fixture, "peer").exists(),
        "steps (c) and (d) ran before the refusal"
    );
    // The file `member add` wrote, but naming the learner as its designee:
    // the joiner moves on through the file's other members, in node id
    // order, finds the designee and bootstraps from it. Before Amendment 4
    // the learner's `NOT_DESIGNEE` ended its start as a stale file.
    let old_designee = rewrite(&join_3, "join-3-old-designee.json", &|document| {
        document["designated_node_id"] = Value::from(learner_id);
    });
    std::fs::write(fixture.config("peer"), &peer_config).unwrap();
    configure_member(
        &fixture,
        &certificates,
        "peer",
        3,
        ports_3.port(),
        &format!("join_file = {old_designee:?}\n"),
    );
    let mut third = production(&fixture, "peer", Some("follower"));
    expect_line(&third, "riffdbd-ready-v1\t", deadline);
    stop(&mut third);
    stop(&mut joiner);
    stop(&mut node);
}
