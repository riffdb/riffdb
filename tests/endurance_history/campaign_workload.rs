// req: END-005, END-006, REP-004
//! Public-boundary multi-node campaign workload tests (`WP-973`, `ADR-0385`
//! decisions 6 and 7):
//! 1. Validates the workload manifest (including the declared ANN cache limit
//!    memory-model term) and proves that `TicketDeskCampaign` v2 -> v3 requires
//!    explicit `acknowledge role` / `acknowledge row_policy` in `.riffm`.
//! 2. Starts a real two-node TLS replicated cluster (`a1` primary + `a2`
//!    follower) serving `desk`, `orders`, and `wide` with hosted MCP and
//!    `durable_local` outbox, runs `riffdb-driverd` with `standby_endpoints`
//!    and `read_replica_endpoints`, drives Rust, Go, TypeScript, and Python
//!    generated facades concurrently at shake-down rates, verifies every
//!    language frontier, runs the quiescent checkpoint (replica digests,
//!    projection/columnar recomputation, exact cosine ANN recall & org-scope,
//!    OrderDesk conservation laws, consumer/outbox conservation), passes the
//!    combined four-language history through the WP-972 oracle in both
//!    continuous and complete modes, and executes the online successor
//!    migration chain (`desk` v1 -> v2 -> v3, `orders` v1 -> v2).

use riffdb_client_rust::{
    BearerCredential, CallMetadata, DatabaseAlias, RiffDbClient, generate_capability_id,
    generate_request_id, v1,
};
use riffdb_config::{
    CanonicalHttpsEndpoint, ProtectedFilePath, TlsClientConfig, TlsServerIdentity,
};
use riffdb_testkit::scratch::ScratchDir;
use riffdb_testkit_server::history::record::Profile;
use riffdb_testkit_server::history::{Config, check_complete, check_continuous};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs;
use std::io::Read as _;
use std::net::TcpListener;
use std::num::NonZeroU32;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("repo root")
}

struct CampaignBins {
    riffdb: PathBuf,
    riffdbd: PathBuf,
    driverd: PathBuf,
    workload: PathBuf,
    python_native: PathBuf,
}

fn resolve_bins() -> &'static CampaignBins {
    static BINS: OnceLock<CampaignBins> = OnceLock::new();
    BINS.get_or_init(|| {
        let root = repo_root();
        let target_dir = std::env::var_os("CARGO_TARGET_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| root.join("target"));
        let debug_dir = target_dir.join("debug");
        let native_name = if cfg!(target_os = "macos") {
            "lib_native.dylib"
        } else {
            "lib_native.so"
        };
        let riffdb = std::env::var_os("RIFFDB_TEST_RIFFDB_BIN")
            .map(PathBuf::from)
            .unwrap_or_else(|| debug_dir.join("riffdb"));
        let riffdbd = std::env::var_os("RIFFDB_TEST_RIFFDBD_BIN")
            .map(PathBuf::from)
            .unwrap_or_else(|| debug_dir.join("riffdbd"));
        let driverd = std::env::var_os("RIFFDB_TEST_RIFFDB_DRIVERD_BIN")
            .map(PathBuf::from)
            .unwrap_or_else(|| debug_dir.join("riffdb-driverd"));
        let workload = std::env::var_os("RIFFDB_TEST_CAMPAIGN_WORKLOAD_BIN")
            .map(PathBuf::from)
            .unwrap_or_else(|| debug_dir.join("campaign_workload"));
        let python_native = std::env::var_os("RIFFDB_PG_PYTHON_NATIVE")
            .map(PathBuf::from)
            .unwrap_or_else(|| debug_dir.join(native_name));

        let mut build_args: Vec<&str> = Vec::new();
        if !riffdb.is_file() {
            build_args.extend(["-p", "riffdb-cli", "--bin", "riffdb"]);
        }
        if !riffdbd.is_file() {
            build_args.extend(["-p", "riffdb-server", "--bin", "riffdbd"]);
        }
        if !driverd.is_file() {
            build_args.extend(["-p", "riffdb-driver-host", "--bin", "riffdb-driverd"]);
        }
        if !workload.is_file() {
            build_args.extend(["-p", "riffdb-ticketdesk", "--bin", "campaign_workload"]);
        }
        if !build_args.is_empty() {
            let status = Command::new("cargo")
                .current_dir(&root)
                .args(["build", "--locked", "--quiet"])
                .args(&build_args)
                .status()
                .expect("build campaign binaries");
            assert!(status.success(), "cargo build for campaign binaries failed");
        }
        if !python_native.is_file() {
            let status = Command::new("cargo")
                .current_dir(&root)
                .args([
                    "build",
                    "--locked",
                    "--quiet",
                    "-p",
                    "riffdb-client-python-native",
                    "--lib",
                ])
                .status()
                .expect("build python native lib");
            assert!(
                status.success(),
                "cargo build for riffdb-client-python-native failed"
            );
        }
        for path in [&riffdb, &riffdbd, &driverd, &workload, &python_native] {
            assert!(path.is_file(), "missing {}", path.display());
        }
        CampaignBins {
            riffdb,
            riffdbd,
            driverd,
            workload,
            python_native,
        }
    })
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind loopback")
        .local_addr()
        .expect("local addr")
        .port()
}

fn random_hex32() -> String {
    let mut bytes = [0_u8; 32];
    fs::File::open("/dev/urandom")
        .expect("urandom")
        .read_exact(&mut bytes)
        .expect("read urandom");
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn write_mode_0600(path: &Path, bytes: &[u8]) {
    fs::write(path, bytes).expect("write secret file");
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).expect("chmod 0600");
}

struct ChildGuard(Option<Child>);

impl ChildGuard {
    fn spawn(mut cmd: Command) -> Self {
        let child = cmd.spawn().expect("spawn child process");
        Self(Some(child))
    }

    fn stop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        self.stop();
    }
}

fn wait_for_log(log_path: &Path, needle: &str, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok(text) = fs::read_to_string(log_path)
            && text.contains(needle)
        {
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let body = fs::read_to_string(log_path).unwrap_or_default();
    panic!(
        "timed out waiting for `{needle}` in {}:\n{body}",
        log_path.display()
    );
}

fn wait_for_socket(socket_path: &Path, log_path: &Path, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if socket_path.exists() {
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let body = fs::read_to_string(log_path).unwrap_or_default();
    panic!(
        "timed out waiting for driver socket {}:\n{body}",
        socket_path.display()
    );
}

fn run_ok(cmd: &mut Command, label: &str) -> String {
    let output = cmd.output().unwrap_or_else(|e| panic!("run {label}: {e}"));
    if !output.status.success() {
        panic!(
            "{label} failed (status {:?}):\nstdout:\n{}\nstderr:\n{}",
            output.status.code(),
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn build_tls_client(endpoint: &str, ca_pem: &Path) -> TlsClientConfig {
    TlsClientConfig::new(
        CanonicalHttpsEndpoint::parse(endpoint).expect("endpoint"),
        ProtectedFilePath::new(ca_pem.to_path_buf()).expect("ca"),
        TlsServerIdentity::parse("127.0.0.1").expect("server name"),
        Duration::from_secs(5),
        Duration::from_secs(30),
        NonZeroU32::MIN,
        NonZeroU32::MIN,
    )
    .expect("tls client config")
}

fn load_meta(cred_path: &Path, db: &str) -> CallMetadata {
    let token = fs::read_to_string(cred_path).expect("read cred");
    CallMetadata::authenticated(BearerCredential::new(token.trim()).expect("bearer"))
        .with_database(DatabaseAlias::new(db).expect("db alias"))
}

fn parse_driver_env_identity(env_path: &Path, app_dir: &Path, database: &str, role: &str) -> Value {
    let env_text = fs::read_to_string(env_path).expect("read driver env");
    let mut vars = BTreeMap::new();
    for line in env_text.lines() {
        if let Some((k, v)) = line.split_once('=') {
            vars.insert(k.trim().to_owned(), v.trim().trim_matches('"').to_owned());
        }
    }
    let lock: Value = serde_json::from_slice(
        &fs::read(app_dir.join("riffdb.application.lock.json")).expect("read lock"),
    )
    .expect("parse lock");
    json!({
        "applicationManifestHash": vars.get("RIFFDB_APPLICATION_MANIFEST_HASH")
            .cloned()
            .unwrap_or_else(|| lock["exact_manifest_hash"].as_str().unwrap_or_default().to_owned()),
        "operationCatalogHash": vars.get("RIFFDB_OPERATION_CATALOG_HASH")
            .cloned()
            .unwrap_or_default(),
        "contractLineage": lock["contract"]["lineage"].as_str().expect("lineage"),
        "contractVersion": lock["contract"]["version"].as_u64().expect("version"),
        "contractBundleHash": lock["contract"]["bundle_hash"].as_str().expect("bundle_hash"),
        "database": database,
        "role": role,
        "roleDefinitionHash": vars.get("RIFFDB_ROLE_DEFINITION_HASH")
            .cloned()
            .unwrap_or_default(),
        "remoteIdentityHash": vars.get("RIFFDB_REMOTE_IDENTITY_HASH")
            .cloned()
            .unwrap_or_default(),
    })
}

fn inject_replica_endpoints(driver_toml: &Path, follower_endpoint: &str) {
    let original = fs::read_to_string(driver_toml).expect("read driverd toml");
    let addition = format!(
        "standby_endpoints = [\"{follower_endpoint}\"]\nread_replica_endpoints = [\"{follower_endpoint}\"]\n"
    );
    let updated = original.replacen("[remote]\n", &format!("[remote]\n{addition}"), 1);
    assert_ne!(updated, original, "driverd toml must contain [remote]");
    write_mode_0600(driver_toml, updated.as_bytes());
}

// req: END-005, END-006
#[test]
fn campaign_workload_manifest_and_role_policy_acknowledgement() {
    let root = repo_root();
    let manifest: Value = serde_json::from_slice(
        &fs::read(root.join("fixtures/endurance/campaign-workload-v1.json"))
            .expect("read workload manifest"),
    )
    .expect("parse workload manifest");
    assert_eq!(
        manifest["schema"],
        "riffdb.multi-node-endurance-workload/v1"
    );
    assert_eq!(
        manifest["profiles"]["campaign_a"]["steady_commands_per_sec"],
        100
    );
    assert_eq!(
        manifest["profiles"]["campaign_a"]["burst_commands_per_sec"],
        300
    );
    assert_eq!(manifest["profiles"]["campaign_a"]["reads_per_sec"], 400);
    assert_eq!(manifest["profiles"]["campaign_a"]["max_in_flight"], 32);
    assert_eq!(
        manifest["profiles"]["campaign_b"]["steady_commands_per_sec"],
        25
    );
    assert_eq!(manifest["profiles"]["campaign_b"]["reads_per_sec"], 100);
    assert!(
        manifest["memory_model"]["replica_node"]["ann_cache_limit_bytes"]
            .as_u64()
            .unwrap_or(0)
            > 0,
        "ANN cache limit must be declared as a term of each replica node's memory model"
    );
    assert!(
        manifest["memory_model"]["load_node"]["ann_cache_limit_bytes"]
            .as_u64()
            .unwrap_or(0)
            > 0,
        "ANN cache limit must be declared as a term of the load node's memory model"
    );

    // M6 contract-chain proof: v2 -> v3 with explicit `acknowledge role` and
    // `acknowledge row_policy` compiles cleanly, while omitting acknowledgements
    // is refused typed.
    let v2_bundle_bytes =
        fs::read(root.join("examples/ticketdesk/campaign-v2/generated/riffdb.contract.bundle"))
            .expect("read campaign-v2 bundle");
    let v2_bundle = riffdb_contract_ir::ContractBundle::decode(&v2_bundle_bytes)
        .expect("decode campaign-v2 bundle");
    let v3_contract =
        fs::read_to_string(root.join("examples/ticketdesk/campaign-v3/riffdb/contract.riff"))
            .expect("read v3 contract");
    let v3_ack_migration =
        fs::read_to_string(root.join("examples/ticketdesk/campaign-v3/riffdb/v2-to-v3.riffm"))
            .expect("read v3 ack migration");
    let v3_unack_migration = fs::read_to_string(
        root.join("examples/ticketdesk/campaign-v3/riffdb/v2-to-v3-unacknowledged.riffm"),
    )
    .expect("read v3 unack migration");

    let ack_compiled = riffdb_contract_compiler::compile_contract_migration_successor_with_source(
        &v3_contract,
        &v3_ack_migration,
        &v2_bundle,
    );
    assert!(
        ack_compiled.is_ok(),
        "acknowledged role/row_policy migration must compile: {:?}",
        ack_compiled.err()
    );

    let unack_compiled = riffdb_contract_compiler::compile_contract_migration_successor_with_source(
        &v3_contract,
        &v3_unack_migration,
        &v2_bundle,
    );
    assert!(
        unack_compiled.is_err(),
        "unacknowledged role/row_policy successor migration MUST be refused"
    );
}

// req: END-005, END-006, REP-004
#[test]
fn four_language_campaign_workload_passes_history_oracle_on_local_cluster() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("tokio runtime");
    rt.block_on(run_four_language_campaign_test());
}

async fn run_four_language_campaign_test() {
    let root = repo_root();
    let bins = resolve_bins();
    let scratch = ScratchDir::new("wp973-campaign").expect("scratch dir");
    let work = scratch.path();

    let secrets = work.join("secrets");
    let deployments = work.join("deployments");
    let histories = work.join("histories");
    let configs = work.join("configs");
    let sockets = work.join("sockets");
    for dir in [&secrets, &deployments, &histories, &configs, &sockets] {
        fs::create_dir_all(dir).expect("mkdir");
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).expect("chmod 0700");
    }

    write_mode_0600(
        &secrets.join("capability.keys"),
        format!("riffdb-capability-digest-keys-v1\n1:{}\n", random_hex32()).as_bytes(),
    );
    write_mode_0600(
        &secrets.join("idempotency.keys"),
        format!("riffdb-idempotency-digest-keys-v1\n1:{}\n", random_hex32()).as_bytes(),
    );
    let tls_dir = secrets.join("tls");
    run_ok(
        Command::new(&bins.riffdb).args([
            "tls",
            "issue",
            "--out-dir",
            tls_dir.to_str().unwrap(),
            "--san-ip",
            "127.0.0.1",
            "--san-dns",
            "localhost",
        ]),
        "riffdb tls issue",
    );
    let ca_pem = secrets.join("client-ca.pem");
    write_mode_0600(&ca_pem, &fs::read(tls_dir.join("ca.pem")).expect("ca.pem"));

    let primary_port = free_port();
    let mcp_port = free_port();
    let follower_port = free_port();
    let primary_endpoint = format!("https://127.0.0.1:{primary_port}");
    let follower_endpoint = format!("https://127.0.0.1:{follower_port}");
    let audience = "riffdb-wp973-campaign";
    let mcp_audience = format!("http://127.0.0.1:{mcp_port}/mcp");

    for node in ["a1", "a2"] {
        for sub in ["data", "backups", "projections", "outbox"] {
            for db in ["desk", "orders", "wide"] {
                let dir = work.join(node).join(sub).join(db);
                fs::create_dir_all(&dir).expect("mkdir node db");
                fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))
                    .expect("chmod 0700 node db");
            }
        }
    }

    // Start primary `a1` (production-default `Standard` commit profile, hosted MCP enabled).
    let a1_cfg = work.join("a1/riffdb.toml");
    fs::write(
        &a1_cfg,
        format!(
            r#"[server]
audience = "{audience}"
capability_keys = "{cap_keys}"
idempotency_keys = "{idem_keys}"
mcp_listen = "127.0.0.1:{mcp_port}"

[server.application_listener]
mode = "direct_tls"
listen = "127.0.0.1:{primary_port}"
public_endpoint = "{primary_endpoint}"
certificate_chain = "{cert}"
private_key = "{key}"

[databases.desk]
path = "{a1}/data/desk/riffdb.redb"
backup_root = "{a1}/backups/desk"
projections_root = "{a1}/projections/desk"
environment = "development"

[databases.desk.outbox]
kind = "durable_local"
directory = "{a1}/outbox/desk"
quota_encoded_bytes = 67108864

[databases.orders]
path = "{a1}/data/orders/riffdb.redb"
backup_root = "{a1}/backups/orders"
projections_root = "{a1}/projections/orders"
environment = "development"

[databases.orders.outbox]
kind = "durable_local"
directory = "{a1}/outbox/orders"
quota_encoded_bytes = 67108864

[databases.wide]
path = "{a1}/data/wide/riffdb.redb"
backup_root = "{a1}/backups/wide"
projections_root = "{a1}/projections/wide"
environment = "development"
"#,
            cap_keys = secrets.join("capability.keys").display(),
            idem_keys = secrets.join("idempotency.keys").display(),
            cert = tls_dir.join("server.pem").display(),
            key = tls_dir.join("server.key").display(),
            a1 = work.join("a1").display(),
        ),
    )
    .expect("write a1 config");

    let a1_log = work.join("a1/riffdbd.log");
    let a1_log_file = fs::File::create(&a1_log).expect("create a1 log");
    let a1_log_err = a1_log_file.try_clone().expect("clone log");
    let mut a1_cmd = Command::new(&bins.riffdbd);
    a1_cmd
        .args(["--config", a1_cfg.to_str().unwrap()])
        .stdin(Stdio::null())
        .stdout(Stdio::from(a1_log_file))
        .stderr(Stdio::from(a1_log_err));
    let mut a1 = ChildGuard::spawn(a1_cmd);
    wait_for_log(&a1_log, "riffdbd-ready-v1", Duration::from_secs(20));

    // Bootstrap operator credentials for all three databases.
    let mut op_creds = BTreeMap::new();
    for db in ["desk", "orders", "wide"] {
        let cred = secrets.join(format!("op-{db}.credential"));
        run_ok(
            Command::new(&bins.riffdb).args([
                "--endpoint",
                &primary_endpoint,
                "--database",
                db,
                "--tls-trust-root",
                ca_pem.to_str().unwrap(),
                "--tls-server-name",
                "127.0.0.1",
                "capability",
                "bootstrap",
                "--operator",
                "--audience",
                audience,
                "--lifetime-seconds",
                "3600",
                "--bearer-output",
                cred.to_str().unwrap(),
                "--output",
                "json",
            ]),
            &format!("bootstrap {db}"),
        );
        op_creds.insert(db, cred);
    }

    // Deploy all 3 applications and provision roles + driverd configs.
    let desk_dir = root.join("examples/ticketdesk/campaign");
    let orders_dir = root.join("examples/orderdesk");
    let wide_dir = root.join("examples/ticketdesk/wide");

    let desk_seeder_cred = secrets.join("desk-seeder.credential");
    let desk_app_cred = secrets.join("desk-app.credential");
    let desk_mcp_cred = secrets.join("desk-mcp.credential");
    let desk_driver_toml = configs.join("desk-driverd.toml");
    let desk_driver_env = configs.join("desk-driverd.env");
    let desk_sock = sockets.join("desk.sock");

    run_ok(
        Command::new(&bins.riffdb).args([
            "application",
            "deploy",
            desk_dir.join("riffdb.application.json").to_str().unwrap(),
            "--endpoint",
            &primary_endpoint,
            "--database",
            "desk",
            "--tls-trust-root",
            ca_pem.to_str().unwrap(),
            "--tls-server-name",
            "127.0.0.1",
            "--credential-file",
            op_creds["desk"].to_str().unwrap(),
            "--deployment-dir",
            deployments.join("desk-seeder").to_str().unwrap(),
            "--provision-role",
            "TicketDeskCampaignSeeder",
            "--credential-output",
            desk_seeder_cred.to_str().unwrap(),
            "--output",
            "json-v2",
        ]),
        "deploy desk seeder",
    );

    run_ok(
        Command::new(&bins.riffdb).args([
            "application",
            "deploy",
            desk_dir.join("riffdb.application.json").to_str().unwrap(),
            "--endpoint",
            &primary_endpoint,
            "--database",
            "desk",
            "--tls-trust-root",
            ca_pem.to_str().unwrap(),
            "--tls-server-name",
            "127.0.0.1",
            "--credential-file",
            op_creds["desk"].to_str().unwrap(),
            "--deployment-dir",
            deployments.join("desk-app").to_str().unwrap(),
            "--provision-role",
            "TicketDeskCampaignApplication",
            "--credential-output",
            desk_app_cred.to_str().unwrap(),
            "--driver-config-output",
            desk_driver_toml.to_str().unwrap(),
            "--driver-env-output",
            desk_driver_env.to_str().unwrap(),
            "--driver-socket",
            desk_sock.to_str().unwrap(),
            "--output",
            "json",
        ]),
        "deploy desk app",
    );

    // Provision a hosted-MCP capability (with `mcp_audience`) using role bind / operator token.
    // We also provision TicketDeskCampaignMcp via deploy and test hosted MCP using the operator
    // capability bound to `mcp_audience` plus 2 additional MCP-audience capabilities.
    run_ok(
        Command::new(&bins.riffdb).args([
            "application",
            "deploy",
            desk_dir.join("riffdb.application.json").to_str().unwrap(),
            "--endpoint",
            &primary_endpoint,
            "--database",
            "desk",
            "--tls-trust-root",
            ca_pem.to_str().unwrap(),
            "--tls-server-name",
            "127.0.0.1",
            "--credential-file",
            op_creds["desk"].to_str().unwrap(),
            "--deployment-dir",
            deployments.join("desk-mcp").to_str().unwrap(),
            "--provision-role",
            "TicketDeskCampaignMcp",
            "--credential-output",
            desk_mcp_cred.to_str().unwrap(),
            "--output",
            "json",
        ]),
        "deploy desk mcp role",
    );

    let orders_seeder_cred = secrets.join("orders-seeder.credential");
    let orders_app_cred = secrets.join("orders-app.credential");
    let orders_driver_toml = configs.join("orders-driverd.toml");
    let orders_driver_env = configs.join("orders-driverd.env");
    let orders_sock = sockets.join("orders.sock");

    run_ok(
        Command::new(&bins.riffdb).args([
            "application",
            "deploy",
            orders_dir.join("riffdb.application.json").to_str().unwrap(),
            "--endpoint",
            &primary_endpoint,
            "--database",
            "orders",
            "--tls-trust-root",
            ca_pem.to_str().unwrap(),
            "--tls-server-name",
            "127.0.0.1",
            "--credential-file",
            op_creds["orders"].to_str().unwrap(),
            "--deployment-dir",
            deployments.join("orders-seeder").to_str().unwrap(),
            "--provision-role",
            "OrderDeskSeeder",
            "--credential-output",
            orders_seeder_cred.to_str().unwrap(),
            "--output",
            "json",
        ]),
        "deploy orders seeder",
    );

    run_ok(
        Command::new(&bins.riffdb).args([
            "application",
            "deploy",
            orders_dir.join("riffdb.application.json").to_str().unwrap(),
            "--endpoint",
            &primary_endpoint,
            "--database",
            "orders",
            "--tls-trust-root",
            ca_pem.to_str().unwrap(),
            "--tls-server-name",
            "127.0.0.1",
            "--credential-file",
            op_creds["orders"].to_str().unwrap(),
            "--deployment-dir",
            deployments.join("orders-app").to_str().unwrap(),
            "--provision-role",
            "OrderDeskApplication",
            "--credential-output",
            orders_app_cred.to_str().unwrap(),
            "--driver-config-output",
            orders_driver_toml.to_str().unwrap(),
            "--driver-env-output",
            orders_driver_env.to_str().unwrap(),
            "--driver-socket",
            orders_sock.to_str().unwrap(),
            "--output",
            "json",
        ]),
        "deploy orders app",
    );

    let wide_app_cred = secrets.join("wide-app.credential");
    run_ok(
        Command::new(&bins.riffdb).args([
            "application",
            "deploy",
            wide_dir.join("riffdb.application.json").to_str().unwrap(),
            "--endpoint",
            &primary_endpoint,
            "--database",
            "wide",
            "--tls-trust-root",
            ca_pem.to_str().unwrap(),
            "--tls-server-name",
            "127.0.0.1",
            "--credential-file",
            op_creds["wide"].to_str().unwrap(),
            "--deployment-dir",
            deployments.join("wide-app").to_str().unwrap(),
            "--provision-role",
            "WideProjectionApplication",
            "--credential-output",
            wide_app_cred.to_str().unwrap(),
            "--output",
            "json",
        ]),
        "deploy wide app",
    );

    // Restart primary `a1` once after initial contract activation so its
    // columnar runtime admits the contract-declared `ticket_board_metrics` and
    // `Ticket.embedding` projections from the active `desk` catalog.
    a1.stop();
    let a1_log_2 = work.join("a1/riffdbd-active.log");
    let a1_log_2_file = fs::File::create(&a1_log_2).expect("create a1 active log");
    let a1_log_2_err = a1_log_2_file.try_clone().expect("clone a1 active log");
    let mut a1_cmd_2 = Command::new(&bins.riffdbd);
    a1_cmd_2
        .args(["--config", a1_cfg.to_str().unwrap()])
        .stdin(Stdio::null())
        .stdout(Stdio::from(a1_log_2_file))
        .stderr(Stdio::from(a1_log_2_err));
    let _a1 = ChildGuard::spawn(a1_cmd_2);
    wait_for_log(&a1_log_2, "riffdbd-ready-v1", Duration::from_secs(20));

    // Mint replication credentials + register follower `a2` for `desk` and `orders`.
    let mut repl_sections = String::new();
    let mut desk_incarnation = 1_u64;
    for (idx, db) in ["desk", "orders"].into_iter().enumerate() {
        let mut rpc =
            RiffDbClient::connect_verified_tls(&build_tls_client(&primary_endpoint, &ca_pem))
                .await
                .expect("connect rpc");
        let meta = load_meta(&op_creds[db], db);
        let health_resp = rpc
            .health(
                v1::HealthRequest {
                    request_id: Some(generate_request_id().unwrap().as_bytes().to_vec()),
                },
                &meta,
            )
            .await
            .expect("health");
        let Some(v1::health_response::Result::Authenticated(health)) = health_resp.result else {
            panic!("health answered without authentication: {health_resp:?}");
        };
        let lineage = health.database_lineage.expect("database lineage");
        if db == "desk" {
            desk_incarnation = health.history_incarnation;
        }
        let mut hold = [0x73_u8; 16];
        hold[15] = (idx + 1) as u8;

        let cap = rpc
            .create_capability(
                v1::CreateCapabilityRequest {
                    rotates_capability_id: None,
                    request_id: generate_request_id().unwrap().as_bytes().to_vec(),
                    mode: v1::CapabilityCreateMode::Normal as i32,
                    capability_id: generate_capability_id().unwrap().as_bytes().to_vec(),
                    principal_id: format!("campaign-replicator-{db}"),
                    actor_kind: v1::ActorKind::Service as i32,
                    requested_lifetime_seconds: 3600,
                    audiences: vec![audience.to_owned()],
                    grant: Some(v1::CapabilityGrant {
                        tenant_scope: Some(v1::TenantScope {
                            scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                        }),
                        partition_scope: Some(v1::PartitionScope {
                            scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                        }),
                        permissions: vec![v1::CapabilityPermission {
                            permission: Some(
                                v1::capability_permission::Permission::ReplicateChangelog(
                                    v1::Unit {},
                                ),
                            ),
                        }],
                        max_scan_rows: 100,
                        ..Default::default()
                    }),
                },
                &meta,
            )
            .await
            .expect("create replication capability");
        let Some(v1::create_capability_response::Result::Normal(
            v1::NormalCreateCapabilityResult {
                result: Some(v1::normal_create_capability_result::Result::Created(created)),
            },
        )) = cap.result
        else {
            panic!("replication capability not created: {cap:?}");
        };
        let repl_cred = secrets.join(format!("repl-{db}.credential"));
        write_mode_0600(&repl_cred, created.token.as_bytes());

        let reg = rpc
            .register_follower(
                v1::RegisterFollowerRequest {
                    request_id: generate_request_id().unwrap().as_bytes().to_vec(),
                    target: Some(v1::ReplicationFollowerTarget {
                        database_id: lineage.database_id.clone(),
                        history_incarnation: health.history_incarnation,
                        leadership_epoch: lineage.leadership_epoch,
                        hold_id: hold.to_vec(),
                    }),
                    hold_budget_sequences: 1_000_000,
                    expires_at_application_sequence: None,
                },
                &meta,
            )
            .await
            .expect("register follower");
        assert!(
            matches!(
                reg.result,
                Some(v1::register_follower_response::Result::Receipt(_))
            ),
            "register follower refused for {db}: {reg:?}"
        );

        let raw_hex: String = lineage
            .database_id
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        let db_id_uuid = format!(
            "{}-{}-{}-{}-{}",
            &raw_hex[0..8],
            &raw_hex[8..12],
            &raw_hex[12..16],
            &raw_hex[16..20],
            &raw_hex[20..32],
        );
        let hold_hex: String = hold.iter().map(|b| format!("{b:02x}")).collect();
        repl_sections.push_str(&format!(
            r#"
[databases.{db}]
path = "{a2}/data/{db}/riffdb.redb"
backup_root = "{a2}/backups/{db}"
projections_root = "{a2}/projections/{db}"
environment = "development"

[databases.{db}.replication_source]
endpoint = "{primary_endpoint}"
trust_root = "{ca}"
server_name = "127.0.0.1"
credential_file = "{cred}"
database = "{db}"
database_id = "{db_id_uuid}"
history_incarnation = {inc}
leadership_epoch = {epoch}
hold_id = "{hold_hex}"
"#,
            a2 = work.join("a2").display(),
            ca = ca_pem.display(),
            cred = repl_cred.display(),
            inc = health.history_incarnation,
            epoch = lineage.leadership_epoch,
        ));
    }

    // Start follower `a2` replicating `desk` and `orders` (production-default Standard profile).
    let a2_cfg = work.join("a2/riffdb.toml");
    fs::write(
        &a2_cfg,
        format!(
            r#"[server]
mode = "follower"
audience = "{audience}"
capability_keys = "{cap_keys}"
idempotency_keys = "{idem_keys}"

[server.application_listener]
mode = "direct_tls"
listen = "127.0.0.1:{follower_port}"
public_endpoint = "{follower_endpoint}"
certificate_chain = "{cert}"
private_key = "{key}"
{repl_sections}
"#,
            cap_keys = secrets.join("capability.keys").display(),
            idem_keys = secrets.join("idempotency.keys").display(),
            cert = tls_dir.join("server.pem").display(),
            key = tls_dir.join("server.key").display(),
        ),
    )
    .expect("write a2 config");

    let a2_log = work.join("a2/riffdbd.log");
    let a2_log_file = fs::File::create(&a2_log).expect("create a2 log");
    let a2_log_err = a2_log_file.try_clone().expect("clone a2 log");
    let mut a2_cmd = Command::new(&bins.riffdbd);
    a2_cmd
        .args(["--config", a2_cfg.to_str().unwrap()])
        .stdin(Stdio::null())
        .stdout(Stdio::from(a2_log_file))
        .stderr(Stdio::from(a2_log_err));
    let _a2 = ChildGuard::spawn(a2_cmd);
    wait_for_log(&a2_log, "riffdbd-ready-v1", Duration::from_secs(20));

    // Configure both `riffdb-driverd` instances with `standby_endpoints` and
    // `read_replica_endpoints` pointing at follower `a2` (ADR-0385 decision 7).
    inject_replica_endpoints(&desk_driver_toml, &follower_endpoint);
    inject_replica_endpoints(&orders_driver_toml, &follower_endpoint);

    let desk_driver_log = work.join("desk-driverd.log");
    let desk_dl = fs::File::create(&desk_driver_log).expect("desk driver log");
    let mut desk_d_cmd = Command::new(&bins.driverd);
    desk_d_cmd
        .arg(&desk_driver_toml)
        .stdin(Stdio::null())
        .stdout(Stdio::from(desk_dl.try_clone().unwrap()))
        .stderr(Stdio::from(desk_dl));
    let _desk_driver = ChildGuard::spawn(desk_d_cmd);
    wait_for_socket(&desk_sock, &desk_driver_log, Duration::from_secs(15));

    let orders_driver_log = work.join("orders-driverd.log");
    let orders_dl = fs::File::create(&orders_driver_log).expect("orders driver log");
    let mut orders_d_cmd = Command::new(&bins.driverd);
    orders_d_cmd
        .arg(&orders_driver_toml)
        .stdin(Stdio::null())
        .stdout(Stdio::from(orders_dl.try_clone().unwrap()))
        .stderr(Stdio::from(orders_dl));
    let _orders_driver = ChildGuard::spawn(orders_d_cmd);
    wait_for_socket(&orders_sock, &orders_driver_log, Duration::from_secs(15));

    // Step 1: Seed `desk` (24 graph-tier > ann_threshold=16, 8 exact-tier <= 16), `orders`, `wide`.
    let seed_state_path = work.join("seed-state.json");
    let seed_cfg_path = configs.join("seed.json");
    fs::write(
        &seed_cfg_path,
        serde_json::to_vec_pretty(&json!({
            "primary_endpoint": primary_endpoint,
            "ca_pem": ca_pem,
            "desk_database": "desk",
            "desk_seeder_credential": desk_seeder_cred,
            "orders_database": "orders",
            "orders_seeder_credential": orders_seeder_cred,
            "wide_database": "wide",
            "wide_credential": wide_app_cred,
            "seed": 3850973,
            "hot_keys": 4,
            "cold_keys": 12,
            "graph_tier_rows": 24,
            "exact_tier_rows": 8,
            "skus": 8,
            "initial_stock_per_sku": 10000,
            "wallets": 8,
            "initial_balance_per_wallet": 100000,
            "wide_items": 64,
            "state_output": seed_state_path,
        }))
        .unwrap(),
    )
    .expect("write seed cfg");
    run_ok(
        Command::new(&bins.workload).args(["seed", seed_cfg_path.to_str().unwrap()]),
        "campaign_workload seed",
    );

    let seed_state: Value =
        serde_json::from_slice(&fs::read(&seed_state_path).expect("read seed state"))
            .expect("parse seed state");
    let graph_org_id = seed_state["desk_graph_org_id"]
        .as_str()
        .expect("graph_org_id")
        .to_owned();
    let hot_keys: Vec<String> = seed_state["desk_hot_keys"]
        .as_array()
        .expect("hot keys")
        .iter()
        .map(|v| v.as_str().unwrap().to_owned())
        .collect();

    // Write driver identity JSON files for Go and TypeScript workers.
    let desk_id_path = configs.join("desk-identity.json");
    let orders_id_path = configs.join("orders-identity.json");
    fs::write(
        &desk_id_path,
        serde_json::to_vec(&parse_driver_env_identity(
            &desk_driver_env,
            &desk_dir,
            "desk",
            "TicketDeskCampaignApplication",
        ))
        .unwrap(),
    )
    .unwrap();
    fs::write(
        &orders_id_path,
        serde_json::to_vec(&parse_driver_env_identity(
            &orders_driver_env,
            &orders_dir,
            "orders",
            "OrderDeskApplication",
        ))
        .unwrap(),
    )
    .unwrap();

    // Prepare Go binary, TypeScript ESM build, and Python package directory.
    let go_bin = work.join("campaign-go-worker");
    run_ok(
        Command::new("go")
            .current_dir(root.join("examples/ticketdesk/campaign/go"))
            .env("GOPROXY", "off")
            .env("GOWORK", "off")
            .env("GOCACHE", work.join("go-cache"))
            .args(["build", "-o", go_bin.to_str().unwrap(), "."]),
        "build Go campaign worker",
    );

    let ts_out = work.join("ts-dist");
    fs::create_dir_all(ts_out.join("clients/typescript/runtime")).unwrap();
    run_ok(
        Command::new(root.join("clients/typescript/runtime/node_modules/.bin/tsc")).args([
            "-p",
            root.join("examples/ticketdesk/campaign/typescript/tsconfig.json")
                .to_str()
                .unwrap(),
            "--outDir",
            ts_out.to_str().unwrap(),
        ]),
        "compile TypeScript campaign worker",
    );
    fs::write(ts_out.join("package.json"), "{\"type\":\"module\"}\n").unwrap();
    std::os::unix::fs::symlink(
        root.join("clients/typescript/runtime/dist"),
        ts_out.join("clients/typescript/runtime/dist"),
    )
    .expect("symlink ts runtime dist");

    let py_site = work.join("py-site");
    let py_pkg = py_site.join("riffdb_application");
    fs::create_dir_all(&py_pkg).unwrap();
    for entry in fs::read_dir(root.join("clients/python/runtime/src/riffdb_application"))
        .expect("read python runtime src")
    {
        let entry = entry.expect("entry");
        if entry.file_type().expect("ft").is_file()
            && !entry.file_name().to_string_lossy().ends_with(".so")
        {
            fs::copy(entry.path(), py_pkg.join(entry.file_name())).expect("copy py file");
        }
    }
    fs::copy(&bins.python_native, py_pkg.join("_native.so")).expect("copy python _native.so");

    // Step 2: Launch ALL FOUR language workers concurrently!
    let rust_history = histories.join("rust-1.jsonl");
    let go_history = histories.join("go-1.jsonl");
    let ts_history = histories.join("ts-1.jsonl");
    let py_history = histories.join("py-1.jsonl");
    let orch_history = histories.join("orchestrator.jsonl");

    let rust_frontier = work.join("rust-1-frontier.json");
    let go_frontier = work.join("go-1-frontier.json");
    let ts_frontier = work.join("ts-1-frontier.json");
    let py_frontier = work.join("py-1-frontier.json");
    let run_state_path = work.join("run-state.json");

    // Mint two hosted-MCP capabilities (bound to `mcp_audience`) for the
    // concurrent hosted MCP session driver (`ADR-0385` decision 7).
    let mut mcp_creds = Vec::new();
    {
        let mut rpc =
            RiffDbClient::connect_verified_tls(&build_tls_client(&primary_endpoint, &ca_pem))
                .await
                .expect("connect rpc for mcp");
        let meta = load_meta(&op_creds["desk"], "desk");
        let desk_lock: Value = serde_json::from_slice(
            &fs::read(desk_dir.join("riffdb.application.lock.json")).expect("desk lock"),
        )
        .expect("parse desk lock");
        let module_hash_hex = desk_lock["modules"][0]["module_hash"]
            .as_str()
            .expect("desk module hash");
        let module_hash: Vec<u8> = (0..module_hash_hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&module_hash_hex[i..i + 2], 16).unwrap())
            .collect();
        let bundle_bytes = fs::read(desk_dir.join("generated/riffdb.contract.bundle")).unwrap();
        let bundle = riffdb_contract_ir::ContractBundle::decode(&bundle_bytes).unwrap();
        let ticket_entity = bundle
            .schema()
            .entities()
            .iter()
            .find(|e| e.name() == "Ticket")
            .expect("Ticket entity");
        let mut field_ids: Vec<u32> = ticket_entity
            .record()
            .fields()
            .iter()
            .map(|f| f.id().get())
            .collect();
        field_ids.sort_unstable();

        for idx in 0..2 {
            let cap = rpc
                .create_capability(
                    v1::CreateCapabilityRequest {
                        rotates_capability_id: None,
                        request_id: generate_request_id().unwrap().as_bytes().to_vec(),
                        mode: v1::CapabilityCreateMode::Normal as i32,
                        capability_id: generate_capability_id().unwrap().as_bytes().to_vec(),
                        principal_id: format!("campaign-mcp-agent-{idx}"),
                        actor_kind: v1::ActorKind::Agent as i32,
                        requested_lifetime_seconds: 3600,
                        audiences: vec![mcp_audience.clone()],
                        grant: Some(v1::CapabilityGrant {
                            tenant_scope: Some(v1::TenantScope {
                                scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                            }),
                            partition_scope: Some(v1::PartitionScope {
                                scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                            }),
                            permissions: vec![
                                v1::CapabilityPermission {
                                    permission: Some(
                                        v1::capability_permission::Permission::ReadContract(
                                            v1::Unit {},
                                        ),
                                    ),
                                },
                                v1::CapabilityPermission {
                                    permission: Some(
                                        v1::capability_permission::Permission::ReadEntity(
                                            v1::LineageScopedStableId {
                                                contract_lineage: "TicketDeskCampaign".into(),
                                                stable_id: ticket_entity.id().get(),
                                            },
                                        ),
                                    ),
                                },
                                v1::CapabilityPermission {
                                    permission: Some(
                                        v1::capability_permission::Permission::ReadHealth(
                                            v1::Unit {},
                                        ),
                                    ),
                                },
                                v1::CapabilityPermission {
                                    permission: Some(
                                        v1::capability_permission::Permission::ExecuteNamedQuery(
                                            v1::NamedQueryPermission {
                                                contract_lineage: "TicketDeskCampaign".into(),
                                                query_module_hash: module_hash.clone(),
                                                query_name: "TicketQueue".into(),
                                            },
                                        ),
                                    ),
                                },
                                v1::CapabilityPermission {
                                    permission: Some(
                                        v1::capability_permission::Permission::ApplicationRoleIdentity(
                                            vec![0x73; 32],
                                        ),
                                    ),
                                },
                            ],
                            field_visibility: vec![v1::EntityFieldVisibility {
                                contract_lineage: "TicketDeskCampaign".into(),
                                entity_type_id: ticket_entity.id().get(),
                                field_ids: field_ids.clone(),
                                secret_field_ids: vec![],
                            }],
                            max_scan_rows: 1000,
                            ..Default::default()
                        }),
                    },
                    &meta,
                )
                .await
                .expect("create mcp capability");
            let Some(v1::create_capability_response::Result::Normal(
                v1::NormalCreateCapabilityResult {
                    result: Some(v1::normal_create_capability_result::Result::Created(created)),
                },
            )) = cap.result
            else {
                panic!("mcp capability not created: {cap:?}");
            };
            let p = secrets.join(format!("mcp-agent-{idx}.credential"));
            write_mode_0600(&p, created.token.as_bytes());
            mcp_creds.push(p);
        }
    }

    let rust_cfg_path = configs.join("rust-run.json");
    fs::write(
        &rust_cfg_path,
        serde_json::to_vec_pretty(&json!({
            "worker": "rust-1",
            "state_input": seed_state_path,
            "state_output": run_state_path,
            "ca_pem": ca_pem,
            "primary": { "slot": "a1", "endpoint": primary_endpoint },
            "followers": [{ "slot": "a2", "endpoint": follower_endpoint }],
            "desk_database": "desk",
            "desk_app_credential": desk_app_cred,
            "orders_database": "orders",
            "orders_app_credential": orders_app_cred,
            "mcp_address": format!("127.0.0.1:{mcp_port}"),
            "mcp_credentials": mcp_creds,
            "incarnation": desk_incarnation,
            "history_path": rust_history,
            "frontier_path": rust_frontier,
            "seed": 1001,
            "steady_per_sec": 8,
            "burst_per_sec": 16,
            "burst_duration_ms": 1000,
            "burst_period_ms": 5000,
            "max_in_flight": 8,
            "duration_ms": 2500,
            "order_id_base": 1000,
        }))
        .unwrap(),
    )
    .unwrap();

    for (name, hist, front, seed, order_base) in [
        ("go-1", &go_history, &go_frontier, 2001_u64, 20000_u64),
        ("ts-1", &ts_history, &ts_frontier, 3001_u64, 30000_u64),
        ("py-1", &py_history, &py_frontier, 4001_u64, 40000_u64),
    ] {
        fs::write(
            configs.join(format!("{name}.json")),
            serde_json::to_vec_pretty(&json!({
                "worker": name,
                "database": "desk",
                "orders_database": "orders",
                "desk_socket": desk_sock,
                "desk_identity": desk_id_path,
                "orders_socket": orders_sock,
                "orders_identity": orders_id_path,
                "history_path": hist,
                "frontier_path": front,
                "node_slot": "a1",
                "follower_slot": "a2",
                "incarnation": desk_incarnation,
                "organization_id": graph_org_id,
                "keys": hot_keys,
                "commands_per_sec": 4,
                "reads_per_sec": 8,
                "duration_ms": 2500,
                "seed": seed,
                "order_id_base": order_base,
                "skus": 8,
                "wallets": 8,
            }))
            .unwrap(),
        )
        .unwrap();
    }

    let mut rust_child = Command::new(&bins.workload)
        .args(["run", rust_cfg_path.to_str().unwrap()])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn rust worker");
    let mut go_child = Command::new(&go_bin)
        .arg(configs.join("go-1.json"))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn go worker");
    let mut ts_child = Command::new("node")
        .arg(ts_out.join("examples/ticketdesk/campaign/typescript/worker.js"))
        .arg(configs.join("ts-1.json"))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn ts worker");
    let mut py_child = Command::new("python3")
        .env("PYTHONPATH", &py_site)
        .arg(root.join("examples/ticketdesk/campaign/python/worker.py"))
        .arg(configs.join("py-1.json"))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn py worker");

    for (label, child) in [
        ("rust", &mut rust_child),
        ("go", &mut go_child),
        ("typescript", &mut ts_child),
        ("python", &mut py_child),
    ] {
        let mut out_buf = String::new();
        let mut err_buf = String::new();
        let status = child.wait().expect("wait worker");
        if let Some(mut s) = child.stdout.take() {
            let _ = s.read_to_string(&mut out_buf);
        }
        if let Some(mut s) = child.stderr.take() {
            let _ = s.read_to_string(&mut err_buf);
        }
        if !status.success() {
            let mut a2_health_summary = String::new();
            if let Ok(mut f_rpc) =
                RiffDbClient::connect_verified_tls(&build_tls_client(&follower_endpoint, &ca_pem))
                    .await
            {
                let f_meta = load_meta(&op_creds["desk"], "desk");
                a2_health_summary = format!(
                    "{:?}",
                    f_rpc
                        .health(
                            v1::HealthRequest {
                                request_id: Some(
                                    generate_request_id().unwrap().as_bytes().to_vec()
                                ),
                            },
                            &f_meta,
                        )
                        .await
                );
            }
            let a2_proj_entries: Vec<String> = fs::read_dir(work.join("a2/projections/desk"))
                .map(|it| {
                    it.filter_map(|e| e.ok().map(|e| e.file_name().to_string_lossy().into_owned()))
                        .collect()
                })
                .unwrap_or_default();
            panic!(
                "{label} worker failed ({status:?}):\nstdout:\n{out_buf}\nstderr:\n{err_buf}\na2 health:\n{a2_health_summary}\na2 proj entries: {a2_proj_entries:?}\na1 log:\n{}\na2 log:\n{}",
                fs::read_to_string(&a1_log_2).unwrap_or_default(),
                fs::read_to_string(&a2_log).unwrap_or_default(),
            );
        }
    }

    // Verify every language advanced its frontier (stalled language fails the run).
    for (lang, path) in [
        ("rust", &rust_frontier),
        ("go", &go_frontier),
        ("typescript", &ts_frontier),
        ("python", &py_frontier),
    ] {
        let f: Value =
            serde_json::from_slice(&fs::read(path).expect("read frontier")).expect("parse");
        assert_eq!(f["language"], lang);
        assert!(
            f["commands_ok"].as_u64().unwrap_or(0) >= 1,
            "{lang} commands_ok stalled: {f}"
        );
        assert!(
            f["reads_ok"].as_u64().unwrap_or(0) >= 1,
            "{lang} reads_ok stalled: {f}"
        );
        assert!(
            f["sagas_ok"].as_u64().unwrap_or(0) >= 1,
            "{lang} sagas_ok stalled: {f}"
        );
    }

    // Step 3: Quiescent checkpoint across `a1` and `a2` + independent conservation & ANN recall check.
    let cp_cfg_path = configs.join("checkpoint.json");
    fs::write(
        &cp_cfg_path,
        serde_json::to_vec_pretty(&json!({
            "worker": "orchestrator",
            "state_input": run_state_path,
            "ca_pem": ca_pem,
            "nodes": [
                { "slot": "a1", "endpoint": primary_endpoint },
                { "slot": "a2", "endpoint": follower_endpoint }
            ],
            "desk_database": "desk",
            "desk_app_credential": desk_app_cred,
            "orders_database": "orders",
            "orders_app_credential": orders_app_cred,
            "profile": "a",
            "history_path": orch_history,
            "checkpoint_id": "cp-final",
            "final_checkpoint": true,
            "bound_seconds": 60,
            "sample_queries": 8,
            "seed": 3850973,
            "extra_keys": hot_keys,
        }))
        .unwrap(),
    )
    .unwrap();
    run_ok(
        Command::new(&bins.workload).args(["checkpoint", cp_cfg_path.to_str().unwrap()]),
        "campaign_workload checkpoint",
    );

    // Step 4: Verify the combined 4-language history passes the WP-972 oracle!
    let history_files = vec![
        rust_history,
        go_history,
        ts_history,
        py_history,
        orch_history,
    ];
    let oracle_scratch = work.join("oracle-scratch");
    fs::create_dir_all(&oracle_scratch).unwrap();
    let mut cfg = Config::default();
    cfg.profiles.insert("desk".into(), Profile::A);
    cfg.profiles.insert("orders".into(), Profile::A);

    let continuous =
        check_continuous(&history_files, &oracle_scratch, &cfg).expect("continuous oracle");
    assert!(
        continuous.passed(),
        "continuous history oracle reported violations: {:?}\ncounterexample:\n{}",
        continuous.violations,
        continuous.counterexample.join("\n")
    );

    let complete = check_complete(&history_files, &oracle_scratch, &cfg).expect("complete oracle");
    assert!(
        complete.passed(),
        "complete history oracle reported violations: {:?}\ncounterexample:\n{}",
        complete.violations,
        complete.counterexample.join("\n")
    );
    assert!(
        complete.totals.write_attempts >= 4,
        "expected writes from all 4 languages, got {}",
        complete.totals.write_attempts
    );
    assert!(
        complete.totals.read_attempts >= 4,
        "expected reads from all 4 languages, got {}",
        complete.totals.read_attempts
    );

    // Step 5: Verify live online migration chain (`desk` v1 -> v2 -> v3 with
    // acknowledged role/row_policy change, and `orders` v1 -> v2).
    for (db, lineage, v2_dir, v3_dir) in [
        (
            "desk",
            "TicketDeskCampaign",
            root.join("examples/ticketdesk/campaign-v2"),
            Some(root.join("examples/ticketdesk/campaign-v3")),
        ),
        (
            "orders",
            "OrderDesk",
            root.join("examples/orderdesk/v2"),
            None,
        ),
    ] {
        let mig_req = configs.join(format!("mig-{db}.json"));
        write_mode_0600(
            &mig_req,
            serde_json::to_vec(&json!({
                "principal_id": format!("migrator-{db}"),
                "actor_kind": "service",
                "requested_lifetime_seconds": 3600,
                "audiences": [audience],
                "grant": {
                    "tenant_scope": {"type": "global"},
                    "partition_scope": {"type": "all"},
                    "permissions": [
                        {"type": "read_contract"},
                        {"type": "migrate_contract", "contract_lineage": lineage}
                    ],
                    "field_visibility": [],
                    "max_scan_rows": 1000,
                    "approval_required": []
                }
            }))
            .unwrap()
            .as_slice(),
        );
        let mig_cred = secrets.join(format!("mig-{db}.credential"));
        run_ok(
            Command::new(&bins.riffdb).args([
                "--endpoint",
                &primary_endpoint,
                "--database",
                db,
                "--tls-trust-root",
                ca_pem.to_str().unwrap(),
                "--tls-server-name",
                "127.0.0.1",
                "--credential-file",
                op_creds[db].to_str().unwrap(),
                "capability",
                "create",
                "--request",
                mig_req.to_str().unwrap(),
                "--credential-output",
                mig_cred.to_str().unwrap(),
                "--output",
                "json",
            ]),
            &format!("create migration cred {db}"),
        );

        run_ok(
            Command::new(&bins.riffdb).args([
                "application",
                "deploy",
                v2_dir.join("riffdb.application.json").to_str().unwrap(),
                "--migrate",
                "--migration-credential-file",
                mig_cred.to_str().unwrap(),
                "--endpoint",
                &primary_endpoint,
                "--database",
                db,
                "--tls-trust-root",
                ca_pem.to_str().unwrap(),
                "--tls-server-name",
                "127.0.0.1",
                "--credential-file",
                op_creds[db].to_str().unwrap(),
                "--deployment-dir",
                deployments.join(format!("{db}-v2")).to_str().unwrap(),
                "--output",
                "json",
            ]),
            &format!("online migrate {db} v1->v2"),
        );

        if let Some(v3) = v3_dir {
            run_ok(
                Command::new(&bins.riffdb).args([
                    "application",
                    "deploy",
                    v3.join("riffdb.application.json").to_str().unwrap(),
                    "--migrate",
                    "--migration-credential-file",
                    mig_cred.to_str().unwrap(),
                    "--endpoint",
                    &primary_endpoint,
                    "--database",
                    db,
                    "--tls-trust-root",
                    ca_pem.to_str().unwrap(),
                    "--tls-server-name",
                    "127.0.0.1",
                    "--credential-file",
                    op_creds[db].to_str().unwrap(),
                    "--deployment-dir",
                    deployments.join(format!("{db}-v3")).to_str().unwrap(),
                    "--output",
                    "json",
                ]),
                &format!("online migrate {db} v2->v3"),
            );
        }
    }
}
