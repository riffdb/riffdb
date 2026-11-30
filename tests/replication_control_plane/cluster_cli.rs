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

/// The `riffdb` CLI binary, built into this test's own target directory.
fn riffdb_binary() -> PathBuf {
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
struct Cli {
    binary: PathBuf,
    endpoint: String,
    trust_root: PathBuf,
    credential: PathBuf,
}

impl Cli {
    /// One answer; an answer refused as unavailable before the request
    /// started changed nothing and is retried, within the group budget.
    fn run(&self, args: &[&str]) -> Result<Value, String> {
        let deadline = Instant::now() + GROUP_TIMEOUT;
        loop {
            match self.once(args) {
                Err(code) if code == "storage_unavailable" && Instant::now() < deadline => {}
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
    let added = cli
        .settled(
            &[
                "member",
                "add",
                "--node-id",
                "2",
                "--member-endpoint",
                &learner,
                "--tls-identity",
                &identity(2),
            ],
            deadline,
        )
        .expect("member add");
    assert_eq!(
        voters_and_learners(&added),
        [(1, "voter".to_owned()), (2, "learner".to_owned())]
    );
    assert_eq!(
        cli.run(&[
            "member",
            "add",
            "--node-id",
            "2",
            "--member-endpoint",
            &learner,
            "--tls-identity",
            &identity(2),
        ]),
        Err("cluster_already_member".to_owned())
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
        [(1, "voter".to_owned()), (2, "learner".to_owned())]
    );
    assert_eq!(unchanged["policy"]["mode"], "local");
    let removed = cli
        .run(&["member", "remove", "--node-id", "2"])
        .expect("the learner is removed");
    assert_eq!(voters_and_learners(&removed), [(1, "voter".to_owned())]);
    stop(&mut node);
}
