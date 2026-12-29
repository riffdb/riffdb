//! The public control-plane configuration of `riffdbd` (ADR-0387 decisions 7,
//! 8, 9 and 14, annex 4.8; ADR-0393 decisions 1 and 2): every refusal is
//! typed, names its remedy, and comes before any listener opens or store is
//! created. Every certificate is issued when the test runs; no key is
//! committed.
// req: CPC-016, CPC-025

use super::*;
use riffdb_config::{
    IssuedTlsIdentityPem, MemberLeafName, MemberLeafShape, SystemRandom, TlsServerIdentity,
    issue_member_ca, issue_member_leaf, issue_member_test_leaf, issue_tls_bundle_for_identities,
};
use std::time::{SystemTime, UNIX_EPOCH};

const IDENTITY: &str = "node-1.example.com";

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

/// One node's files: its member CA, its leaf, an application bundle and the
/// leaves each refusal needs, all issued now and written under `root`.
struct Material {
    root: PathBuf,
    member_ca: PathBuf,
    member_certificate: PathBuf,
    member_key: PathBuf,
    application_ca: PathBuf,
    application_certificate: PathBuf,
    application_key: PathBuf,
    member_ca_pem: IssuedTlsIdentityPem,
    member_leaf_pem: IssuedTlsIdentityPem,
    application_server_pem: IssuedTlsIdentityPem,
}

impl Material {
    fn issue(root: &Path) -> TestResult<Self> {
        let rng = SystemRandom::new();
        let now = now();
        let member_ca = issue_member_ca(&rng, now - 60, now + 365 * 86_400)?;
        let member_leaf = issue_member_leaf(
            &rng,
            &member_ca,
            &TlsServerIdentity::parse(IDENTITY)?,
            now - 60,
            now + 30 * 86_400,
        )?;
        let application = issue_tls_bundle_for_identities(
            &rng,
            &[TlsServerIdentity::parse("127.0.0.1")?],
            30,
            true,
        )?;
        let material = Self {
            root: root.to_path_buf(),
            member_ca: root.join("member-ca.pem"),
            member_certificate: root.join("member.pem"),
            member_key: root.join("member.key"),
            application_ca: root.join("application-ca.pem"),
            application_certificate: root.join("application.pem"),
            application_key: root.join("application.key"),
            member_ca_pem: member_ca.clone(),
            member_leaf_pem: member_leaf.clone(),
            application_server_pem: application.server().clone(),
        };
        write_protected(&material.member_ca, member_ca.certificate_pem().as_bytes())?;
        write_protected(
            &material.member_certificate,
            member_leaf.certificate_pem().as_bytes(),
        )?;
        write_protected(
            &material.member_key,
            member_leaf.private_key_pem().as_bytes(),
        )?;
        write_protected(
            &material.application_ca,
            application.ca().certificate_pem().as_bytes(),
        )?;
        write_protected(
            &material.application_certificate,
            application.server().certificate_pem().as_bytes(),
        )?;
        write_protected(
            &material.application_key,
            application.server().private_key_pem().as_bytes(),
        )?;
        Ok(material)
    }

    /// Writes `pem` as a new protected file `name` and returns its path.
    fn write(&self, name: &str, pem: &str) -> TestResult<PathBuf> {
        let path = self.root.join(name);
        write_protected(&path, pem.as_bytes())?;
        Ok(path)
    }
}

/// The node's settings, each overridable by a test case.
#[derive(Clone)]
struct Node {
    application_listen: SocketAddr,
    application_certificate: PathBuf,
    application_key: PathBuf,
    application_client_ca: Option<PathBuf>,
    replication: String,
    control_plane: Option<String>,
}

fn path(path: &Path) -> &str {
    path.to_str().expect("a UTF-8 test path")
}

impl Node {
    fn new(material: &Material) -> TestResult<Self> {
        Ok(Self {
            application_listen: reserve_loopback_address()?,
            application_certificate: material.application_certificate.clone(),
            application_key: material.application_key.clone(),
            application_client_ca: Some(material.application_ca.clone()),
            replication: String::new(),
            control_plane: None,
        })
    }

    /// A complete control-plane section over `material`, with `credential`.
    fn control_plane(material: &Material, credential: &Path) -> TestResult<String> {
        let cluster = reserve_loopback_address()?;
        Ok(format!(
            "listen = \"{cluster}\"\n\
             endpoint = \"https://127.0.0.1:{port}\"\n\
             tls_identity = {IDENTITY:?}\n\
             member_ca = {member_ca:?}\n\
             certificate_chain = {certificate:?}\n\
             private_key = {key:?}\n\
             credential_file = {credential:?}\n",
            port = cluster.port(),
            member_ca = path(&material.member_ca),
            certificate = path(&material.member_certificate),
            key = path(&material.member_key),
            credential = path(credential),
        ))
    }

    fn document(&self, paths: &ProcessPaths) -> String {
        let client_ca = self
            .application_client_ca
            .as_ref()
            .map(|ca| format!("client_ca_certificate = {:?}\n", path(ca)))
            .unwrap_or_default();
        let mut document = format!(
            "[server]\n\
             database = {database:?}\n\
             environment = \"control-plane\"\n\
             audience = \"riffdb-control-plane-configuration\"\n\
             capability_keys = {capability_keys:?}\n\
             idempotency_keys = {idempotency_keys:?}\n\
             \n\
             [server.application_listener]\n\
             mode = \"direct_tls\"\n\
             listen = \"{listen}\"\n\
             public_endpoint = \"https://127.0.0.1:{port}\"\n\
             certificate_chain = {certificate:?}\n\
             private_key = {key:?}\n\
             {client_ca}\
             \n\
             [maintenance]\n\
             backup_root = {backup_root:?}\n\
             projections_root = {projections_root:?}\n\
             \n\
             [server.replication]\n\
             {replication}",
            database = path(&paths.toml_database),
            capability_keys = path(&paths.capability_keys),
            idempotency_keys = path(&paths.idempotency_keys),
            listen = self.application_listen,
            port = self.application_listen.port(),
            certificate = path(&self.application_certificate),
            key = path(&self.application_key),
            backup_root = path(&paths.backup_root),
            projections_root = path(&paths.root.join("projections")),
            replication = self.replication,
        );
        if let Some(control_plane) = &self.control_plane {
            document.push_str("\n[server.replication.control_plane]\n");
            document.push_str(control_plane);
        }
        document
    }
}

/// Starts `riffdbd` over `node`'s configuration and returns its refusal:
/// the one diagnostic line it wrote before exiting, having opened no
/// listener and created no store.
fn refusal(paths: &ProcessPaths, node: &Node, case: &str) -> TestResult<String> {
    let config = paths.root.join("riffdb.toml");
    fs::write(&config, node.document(paths))?;
    let mut command = Command::new(env!("CARGO_BIN_EXE_riffdbd"));
    clear_server_environment(&mut command);
    let mut child = command
        .arg("--config")
        .arg(&config)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    if let Some(mut stdin) = child.stdin.take() {
        let _ = stdin.write_all(b"shutdown\n");
    }
    let output = child.wait_with_output()?;
    assert!(!output.status.success(), "{case} reached daemon startup");
    assert!(output.stdout.is_empty(), "{case} opened a listener");
    assert!(!paths.toml_database.exists(), "{case} created the store");
    let stderr = String::from_utf8(output.stderr)?;
    Ok(stderr
        .trim_end()
        .strip_prefix("RDB-CONFIG-0001: ")
        .unwrap_or_else(|| panic!("{case}: not one configuration diagnostic: {stderr}"))
        .to_owned())
}

/// Starts `riffdbd` over `node`'s configuration to readiness, then stops it.
fn starts(paths: &ProcessPaths, node: &Node) -> TestResult<()> {
    let config = paths.root.join("riffdb.toml");
    fs::write(&config, node.document(paths))?;
    let mut command = Command::new(env!("CARGO_BIN_EXE_riffdbd"));
    clear_server_environment(&mut command);
    command.arg("--config").arg(&config);
    run_to_readiness_and_shutdown(command)
}

fn credential(paths: &ProcessPaths) -> TestResult<PathBuf> {
    let credential = paths.root.join("replication.credential");
    if !credential.exists() {
        write_protected(&credential, b"placeholder-replication-credential")?;
    }
    Ok(credential)
}

pub(super) const VOTERS: &str = "`voters` is removed: voters and learners change only through `riffdb cluster`; remove `voters` from [server.replication], create the cluster with `riffdb cluster init` on one node and add each other node with `riffdb cluster member add`";
pub(super) const AUTO_FAILOVER: &str = "`auto_failover = true` needs a control plane and quorum acknowledgement; configure [server.replication.control_plane] with commit_acknowledgement = \"quorum\", or remove auto_failover";

// ADR-0387 decisions 8, 9 and 14, annex 4.8 (CPC-016): a `voters` list is
// refused with a remedy naming the operator surface that replaces it, and
// `auto_failover` is refused unless a control plane is configured with
// quorum acknowledgement, which then starts.
// req: CPC-016
#[test]
fn voters_and_automatic_failover_without_a_quorum_control_plane_are_refused_with_remedies()
-> TestResult<()> {
    let root = TestRoot::new("control-plane-voters")?;
    let paths = ProcessPaths::new(root.path())?;
    let material = Material::issue(root.path())?;
    let credential = credential(&paths)?;
    let plane = Node::control_plane(&material, &credential)?;
    let quorum = "commit_acknowledgement = \"quorum\"\nquorum_ack_followers = 1\n";
    let mut node = Node::new(&material)?;
    for (replication, control_plane, expected, case) in [
        (
            "voters = [\"71717171717171717171717171717171\"]\n".to_owned(),
            None,
            VOTERS,
            "a voter list",
        ),
        (
            "voters = [\"71717171717171717171717171717171\"]\n".to_owned(),
            Some(plane.clone()),
            VOTERS,
            "a voter list beside a control plane",
        ),
        (
            format!("auto_failover = true\n{quorum}"),
            None,
            AUTO_FAILOVER,
            "automatic failover without a control plane",
        ),
        (
            "auto_failover = true\n".to_owned(),
            Some(plane.clone()),
            AUTO_FAILOVER,
            "automatic failover under local acknowledgement",
        ),
        (
            "auto_failover = true\ncommit_acknowledgement = \"local\"\n".to_owned(),
            Some(plane.clone()),
            AUTO_FAILOVER,
            "automatic failover under configured local acknowledgement",
        ),
    ] {
        node.replication = replication;
        node.control_plane = control_plane;
        assert_eq!(refusal(&paths, &node, case)?, expected, "{case}");
    }
    // Over a control plane with quorum acknowledgement, automatic failover
    // starts: the node awaits `cluster init`.
    node.replication = format!("auto_failover = true\n{quorum}");
    node.control_plane = Some(plane);
    starts(&paths, &node)?;
    Ok(())
}

// ADR-0387 decision 7 (CPC-016): the clock-rate bound outside 1,000 to
// 100,000 parts per million is refused with its range.
// req: CPC-016
#[test]
fn a_clock_rate_bound_outside_its_range_is_refused_with_the_range() -> TestResult<()> {
    let root = TestRoot::new("control-plane-clock")?;
    let paths = ProcessPaths::new(root.path())?;
    let material = Material::issue(root.path())?;
    let credential = credential(&paths)?;
    let plane = Node::control_plane(&material, &credential)?;
    let mut node = Node::new(&material)?;
    for ppm in [0_u32, 999, 100_001] {
        node.control_plane = Some(format!("{plane}max_clock_rate_error_ppm = {ppm}\n"));
        assert_eq!(
            refusal(&paths, &node, &format!("{ppm} ppm"))?,
            "max_clock_rate_error_ppm in [server.replication.control_plane] is outside 1000..=100000; set it to a bound on every member's clock-rate error in that range (default 50000)",
        );
    }
    for ppm in [1_000_u32, 100_000] {
        node.control_plane = Some(format!("{plane}max_clock_rate_error_ppm = {ppm}\n"));
        starts(&paths, &node)?;
    }
    Ok(())
}

// ADR-0393 decisions 1 and 2 (CPC-025): a control plane without its cluster
// listener, its member CA, or its own certificate and key is refused, each
// with its remedy.
// req: CPC-025
#[test]
fn a_control_plane_missing_its_listener_member_ca_or_certificate_is_refused() -> TestResult<()> {
    let root = TestRoot::new("control-plane-incomplete")?;
    let paths = ProcessPaths::new(root.path())?;
    let material = Material::issue(root.path())?;
    let credential = credential(&paths)?;
    let plane = Node::control_plane(&material, &credential)?;
    let without = |key: &str| {
        plane
            .lines()
            .filter(|line| !line.starts_with(&format!("{key} =")))
            .map(|line| format!("{line}\n"))
            .collect::<String>()
    };
    let mut node = Node::new(&material)?;
    for (key, expected) in [
        (
            "listen",
            "a control plane serves members only on its dedicated cluster listener; set listen and endpoint in [server.replication.control_plane]",
        ),
        (
            "endpoint",
            "a control plane serves members only on its dedicated cluster listener; set listen and endpoint in [server.replication.control_plane]",
        ),
        (
            "member_ca",
            "a control plane needs its member CA; set member_ca in [server.replication.control_plane] to the CA bundle that issues member certificates and nothing else",
        ),
        (
            "certificate_chain",
            "a control plane needs this member's certificate and key; set certificate_chain and private_key in [server.replication.control_plane] to a member leaf issued for tls_identity",
        ),
        (
            "private_key",
            "a control plane needs this member's certificate and key; set certificate_chain and private_key in [server.replication.control_plane] to a member leaf issued for tls_identity",
        ),
    ] {
        node.control_plane = Some(without(key));
        assert_eq!(refusal(&paths, &node, key)?, expected, "without {key}");
    }
    node.control_plane = Some(plane);
    starts(&paths, &node)?;
    Ok(())
}

const SHARED_CA: &str = "the member CA equals, shares a key with, issued or was issued by a certificate in an application listener's client CA bundle; issue member certificates from a dedicated member CA that no application client CA bundle holds, issued or was issued by";

// ADR-0393 decision 1 (CPC-025): the member CA must stand apart from every
// application listener's client CA bundle, and no application listener's
// server chain may verify against it.
// req: CPC-025
#[test]
fn a_member_ca_touching_an_application_ca_is_refused() -> TestResult<()> {
    let root = TestRoot::new("control-plane-separation")?;
    let paths = ProcessPaths::new(root.path())?;
    let material = Material::issue(root.path())?;
    let credential = credential(&paths)?;
    let plane = Node::control_plane(&material, &credential)?;
    let base = Node {
        control_plane: Some(plane.clone()),
        ..Node::new(&material)?
    };
    // The member CA itself as the application's client CA.
    let mut node = base.clone();
    node.application_client_ca = Some(material.member_ca.clone());
    assert_eq!(refusal(&paths, &node, "equal")?, SHARED_CA);
    // A bundle holding a leaf the member CA issued.
    let mut node = base.clone();
    node.application_client_ca = Some(material.write(
        "issued-by-member-ca.pem",
        material.member_leaf_pem.certificate_pem(),
    )?);
    assert_eq!(refusal(&paths, &node, "issued")?, SHARED_CA);
    // A member CA bundle holding a certificate the application's client CA
    // issued.
    let mut node = base.clone();
    let issued_by_application = material.write(
        "member-ca-with-application-leaf.pem",
        &format!(
            "{}{}",
            material.member_ca_pem.certificate_pem(),
            material.application_server_pem.certificate_pem()
        ),
    )?;
    node.control_plane =
        Some(plane.replace(path(&material.member_ca), path(&issued_by_application)));
    assert_eq!(refusal(&paths, &node, "was issued by")?, SHARED_CA);
    // An application server chain the member CA issued: here the member CA
    // is the CA of an application bundle whose server leaf the listener
    // presents.
    let rng = SystemRandom::new();
    let under_member = issue_tls_bundle_for_identities(
        &rng,
        &[TlsServerIdentity::parse("127.0.0.1")?],
        30,
        false,
    )?;
    let member_ca = material.write(
        "member-ca-over-application.pem",
        under_member.ca().certificate_pem(),
    )?;
    let mut node = base.clone();
    node.control_plane = Some(plane.replace(path(&material.member_ca), path(&member_ca)));
    node.application_client_ca = None;
    node.application_certificate = material.write(
        "application-under-member.pem",
        under_member.server().certificate_pem(),
    )?;
    node.application_key = material.write(
        "application-under-member.key",
        under_member.server().private_key_pem(),
    )?;
    assert_eq!(
        refusal(&paths, &node, "application chain")?,
        "an application listener's server certificate verifies against the member CA; issue application server certificates from a CA other than the member CA",
    );
    Ok(())
}

// ADR-0393 decision 2 (CPC-025): the member's own leaf must chain to the
// member CA with both client and server authentication, last at most 90
// days, and be valid for the node's TLS identity.
// req: CPC-025
#[test]
fn a_member_leaf_outside_decision_2_is_refused() -> TestResult<()> {
    let root = TestRoot::new("control-plane-leaf")?;
    let paths = ProcessPaths::new(root.path())?;
    let material = Material::issue(root.path())?;
    let credential = credential(&paths)?;
    let plane = Node::control_plane(&material, &credential)?;
    let rng = SystemRandom::new();
    let now = now();
    // A CA whose server leaf for the identity carries serverAuth alone and
    // whose client leaf clientAuth alone, each case's member CA.
    let single_usage =
        issue_tls_bundle_for_identities(&rng, &[TlsServerIdentity::parse(IDENTITY)?], 30, true)?;
    let single_usage_ca =
        material.write("single-usage-ca.pem", single_usage.ca().certificate_pem())?;
    let foreign_ca = issue_member_ca(&rng, now - 60, now + 86_400)?;
    let foreign = issue_member_leaf(
        &rng,
        &foreign_ca,
        &TlsServerIdentity::parse(IDENTITY)?,
        now - 60,
        now + 86_400,
    )?;
    let long_lived = issue_member_test_leaf(
        &rng,
        &material.member_ca_pem,
        &MemberLeafShape {
            common_name: IDENTITY.to_owned(),
            alt_names: vec![MemberLeafName::Dns(IDENTITY.to_owned())],
        },
        now - 60,
        now + 91 * 86_400,
    )?;
    let other_identity = issue_member_leaf(
        &rng,
        &material.member_ca_pem,
        &TlsServerIdentity::parse("node-2.example.com")?,
        now - 60,
        now + 86_400,
    )?;
    let mut node = Node::new(&material)?;
    for (name, member_ca, leaf, expected) in [
        (
            "foreign",
            &material.member_ca,
            &foreign,
            "this member's certificate does not verify against the member CA now; issue it from the member CA and renew it before it expires",
        ),
        (
            "server-only",
            &single_usage_ca,
            single_usage.server(),
            "this member's certificate lacks the clientAuth extended key usage; issue a member leaf with both clientAuth and serverAuth",
        ),
        (
            "client-only",
            &single_usage_ca,
            single_usage.client().expect("a client leaf"),
            "this member's certificate lacks the serverAuth extended key usage; issue a member leaf with both clientAuth and serverAuth",
        ),
        (
            "long-lived",
            &material.member_ca,
            &long_lived,
            "this member's certificate is valid for more than 90 days; issue a member leaf valid for at most 90 days and renew it before it expires",
        ),
        (
            "other-identity",
            &material.member_ca,
            &other_identity,
            "this member's certificate is not valid for its tls_identity; issue a member leaf whose subject alternative name is exactly tls_identity",
        ),
    ] {
        let certificate = material.write(&format!("{name}.pem"), leaf.certificate_pem())?;
        let key = material.write(&format!("{name}.key"), leaf.private_key_pem())?;
        node.control_plane = Some(
            plane
                .replace(path(&material.member_ca), path(member_ca))
                .replace(path(&material.member_certificate), path(&certificate))
                .replace(path(&material.member_key), path(&key)),
        );
        assert_eq!(refusal(&paths, &node, name)?, expected, "{name}");
    }
    Ok(())
}

/// ADR-0444 Decisions 2 and 4 (`WP-1050`): multi-database Raft startup refuses
/// mismatched node-level cluster listener settings, hibernation on a Raft
/// database, orphan `<alias>.control.redb` on a coexisting standalone database,
/// and exceeding `MAX_DATABASES_PER_PROCESS` (512).
#[test]
fn multi_db_raft_refuses_mismatched_listener_and_exceeding_ceiling() -> TestResult<()> {
    let temp = tempfile::tempdir()?;
    let paths = ProcessPaths::new(temp.path())?;
    let tls_dir = paths.root.join("tls");
    fs::create_dir_all(&tls_dir)?;
    let material = Material::issue(&tls_dir)?;
    let credential = material.write("replication.token", "opaque-replication-credential\n")?;
    let app_listen = reserve_loopback_address()?;
    let cluster_a = reserve_loopback_address()?;
    let cluster_b = reserve_loopback_address()?;

    let render_header = || {
        format!(
            "[server]\n\
             audience = \"riffdb-multi-db-raft-config\"\n\
             capability_keys = {capability_keys:?}\n\
             idempotency_keys = {idempotency_keys:?}\n\
             \n\
             [server.application_listener]\n\
             mode = \"direct_tls\"\n\
             listen = \"{app_listen}\"\n\
             public_endpoint = \"https://127.0.0.1:{app_port}\"\n\
             certificate_chain = {app_cert:?}\n\
             private_key = {app_key:?}\n\
             client_ca_certificate = {app_ca:?}\n",
            capability_keys = path(&paths.capability_keys),
            idempotency_keys = path(&paths.idempotency_keys),
            app_port = app_listen.port(),
            app_cert = path(&material.application_certificate),
            app_key = path(&material.application_key),
            app_ca = path(&material.application_ca),
        )
    };
    let render_db = |alias: &str, cluster: Option<SocketAddr>, hibernate: Option<u64>| {
        let db_path = paths.root.join(format!("{alias}.redb"));
        let backup_root = paths.root.join(format!("{alias}-backups"));
        let proj_root = paths.root.join(format!("{alias}-projections"));
        let mut s = format!(
            "\n[databases.{alias}]\n\
             path = {db_path:?}\n\
             environment = \"control-plane\"\n\
             backup_root = {backup_root:?}\n\
             projections_root = {proj_root:?}\n",
            db_path = path(&db_path),
            backup_root = path(&backup_root),
            proj_root = path(&proj_root),
        );
        if let Some(secs) = hibernate {
            s.push_str(&format!(
                "\n[databases.{alias}.limits]\nidle_hibernate_seconds = {secs}\n"
            ));
        }
        if let Some(addr) = cluster {
            s.push_str(&format!(
                "\n[databases.{alias}.replication.control_plane]\n\
                 listen = \"{addr}\"\n\
                 endpoint = \"https://127.0.0.1:{port}\"\n\
                 tls_identity = {IDENTITY:?}\n\
                 member_ca = {member_ca:?}\n\
                 certificate_chain = {member_cert:?}\n\
                 private_key = {member_key:?}\n\
                 credential_file = {cred:?}\n",
                port = addr.port(),
                member_ca = path(&material.member_ca),
                member_cert = path(&material.member_certificate),
                member_key = path(&material.member_key),
                cred = path(&credential),
            ));
        }
        s
    };

    let run_refusal = |name: &str, toml_body: String| -> TestResult<String> {
        let cfg_path = paths.root.join(format!("multi-{name}.toml"));
        fs::write(&cfg_path, toml_body)?;
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_riffdbd"))
            .env_clear()
            .arg("--config")
            .arg(&cfg_path)
            .output()?;
        assert!(
            !output.status.success(),
            "expected refusal for {name}, but riffdbd exited cleanly"
        );
        let stderr = String::from_utf8(output.stderr)?;
        let line = stderr
            .lines()
            .rev()
            .find(|l| !l.trim().is_empty())
            .unwrap_or("")
            .to_owned();
        Ok(line)
    };

    // 1. Mismatched node-level cluster listener across two Raft databases -> refused fail-closed.
    let mut mismatch = render_header();
    mismatch.push_str(&render_db("alpha", Some(cluster_a), None));
    mismatch.push_str(&render_db("beta", Some(cluster_b), None));
    let mismatch_err = run_refusal("listener-mismatch", mismatch)?;
    assert!(
        mismatch_err.contains("identical cluster listener settings"),
        "expected ControlPlaneListenerMismatch remedy, got: {mismatch_err}"
    );

    // 2. Out-of-bounds idle_hibernate_seconds = 0 on a Raft database -> refused fail-closed
    //    (positive idle_hibernate_seconds is valid storage-only hibernation per ADR-0446 Decision 3).
    let mut hibernate = render_header();
    hibernate.push_str(&render_db("alpha", Some(cluster_a), Some(0)));
    let hibernate_err = run_refusal("raft-hibernation-zero", hibernate)?;
    assert!(
        hibernate_err.contains("limits") || hibernate_err.contains("out of bounds"),
        "expected invalid limits refusal for idle_hibernate_seconds = 0, got: {hibernate_err}"
    );

    // 3. Standalone sibling database with orphan `<alias>.control.redb` beside Raft DB -> refused.
    let orphan_db = paths.root.join("orphan.redb");
    let orphan_ctrl = riffdb_storage_redb::control_store_path(&orphan_db);
    fs::write(&orphan_ctrl, b"orphan-control-store")?;
    let mut orphan = render_header();
    orphan.push_str(&render_db("alpha", Some(cluster_a), None));
    orphan.push_str(&render_db("orphan", None, None));
    let orphan_err = run_refusal("orphan-control-store", orphan)?;
    assert!(
        orphan_err.contains("a control store is beside database 'orphan'"),
        "expected ControlStoreWithoutControlPlane remedy, got: {orphan_err}"
    );
    let _ = fs::remove_file(&orphan_ctrl);

    // 4. Exceeding MAX_DATABASES_PER_PROCESS (513 databases) -> refused fail-closed.
    let mut too_many = render_header();
    for idx in 0..=riffdb_types::MAX_DATABASES_PER_PROCESS {
        too_many.push_str(&render_db(&format!("db_{idx:03}"), Some(cluster_a), None));
    }
    let too_many_err = run_refusal("too-many-dbs", too_many)?;
    assert!(
        !too_many_err.is_empty(),
        "expected refusal for > 512 databases"
    );
    Ok(())
}
