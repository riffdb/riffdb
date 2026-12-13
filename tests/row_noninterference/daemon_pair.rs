//! Real-daemon pair controller (`ADR-0428` decision 7.2) running two `riffdbd`
//! processes under production Group durability (`redb_commit_profile = "standard"`),
//! with identically seeded deterministic wall clock and UUIDv7 source, explicit
//! sleep-free quiescence barriers, lowered-ceiling CI controls, and `test-fixtures`
//! leak-class injector controls over a Unix domain control socket.

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use riffdb_auth::EntropySource;
use riffdb_auth::bootstrap_secret::{SystemEntropy, generate_bootstrap_credential};
use riffdb_client_rust::{
    ApplicationClientError, BearerCredential, BootstrapCallMetadata,
    BootstrapCredential as TransportBootstrapCredential, CallMetadata, RiffDbClient,
    StableApplicationClient, app_v1, canonical_value_to_proto, canonicalize_capability_permissions,
    generate_capability_id, generate_request_id, v1,
};
use riffdb_config::{
    CanonicalHttpsEndpoint, ProtectedFilePath, TlsClientConfig, TlsServerIdentity,
};
use riffdb_contract_compiler::compile_contract_source;
use riffdb_contract_ir::ContractBundle;
use riffdb_policy::leak_fixture::LeakClassFixtureV1;
use riffdb_testkit_server::process::{ChildProcessController, ChildProcessSpec};
use riffdb_types::ActorId;

use crate::TestResult;

pub(crate) const CHILD_MODE_ENV: &str = "RIFFDB_ROW_NONINTERFERENCE_CHILD";
pub(crate) const CLI_CHILD_MODE_ENV: &str = "RIFFDB_ROW_NONINTERFERENCE_CLI_CHILD";
const CTRL_SOCK_ENV: &str = "RIFFDB_ROW_NONINTERFERENCE_CTRL_SOCK";
const INIT_CLOCK_MS_ENV: &str = "RIFFDB_ROW_NONINTERFERENCE_INIT_CLOCK_MS";
const UUID_SEED_ENV: &str = "RIFFDB_ROW_NONINTERFERENCE_UUID_SEED";
const LOWERED_CEILINGS_ENV: &str = "RIFFDB_ROW_NONINTERFERENCE_LOWERED_CEILINGS";

const READY_PREFIX: &str = "riffdbd-ready-v1\t";
const START_TIMEOUT: Duration = Duration::from_secs(45);
const STOP_TIMEOUT: Duration = Duration::from_secs(30);
pub(crate) const RPC_TIMEOUT: Duration = Duration::from_secs(30);

pub(crate) const ENVIRONMENT: &str = "development";
pub(crate) const AUDIENCE: &str = "riffdb-row-noninterference-gate";
pub(crate) const MCP_ORIGIN: &str = "http://127.0.0.1:3000";
pub(crate) const INITIAL_CLOCK_MS: i64 = 1_700_000_000_000;

pub(crate) const CALLER_C: &str = "018f0000-0000-7000-8000-000000000701";
pub(crate) const OTHER_PRINCIPAL_1: &str = "018f0000-0000-7000-8000-000000000702";
pub(crate) const OTHER_PRINCIPAL_2: &str = "018f0000-0000-7000-8000-000000000703";
pub(crate) const CALLER_C_GROUP: &str = "018f0000-0000-7000-8000-000000000751";
pub(crate) const OTHER_GROUP: &str = "018f0000-0000-7000-8000-000000000752";

/// Lowered ceilings used in CI mode (`ADR-0428` decision 7.6) so populations
/// reach every ceiling cheaply; `--real-ceilings` leaves all overrides unset.
pub(crate) const CI_QUERY_CEILING: u64 = 12;
pub(crate) const CI_EVENT_CEILING: u16 = 8;
pub(crate) const CI_PROJECTED_CEILING: usize = 16;
pub(crate) const CI_VECTOR_CEILING: usize = 8;
pub(crate) const CI_EXPORT_CEILING: usize = 12;

static NEXT_TEMP_DIR: AtomicU64 = AtomicU64::new(1);

/// Child-process entrypoint for a fixture `riffdbd` instance.
pub(crate) fn run_child_daemon() -> ExitCode {
    if let Ok(ms_str) = std::env::var(INIT_CLOCK_MS_ENV)
        && let Ok(ms) = ms_str.parse::<i64>()
    {
        riffdb_server::test_fixtures::install_deterministic_clock_ms(ms);
    }
    if let Ok(seed_str) = std::env::var(UUID_SEED_ENV)
        && let Ok(seed) = seed_str.parse::<u64>()
    {
        riffdb_server::test_fixtures::install_deterministic_uuid_v7(seed);
    }
    if std::env::var(LOWERED_CEILINGS_ENV).as_deref() == Ok("1") {
        riffdb_policy::ceiling_fixture::set_query_hidden_ceiling(Some(CI_QUERY_CEILING));
        riffdb_policy::ceiling_fixture::set_event_hidden_ceiling(Some(CI_EVENT_CEILING));
        riffdb_policy::ceiling_fixture::set_projected_hidden_ceiling(Some(CI_PROJECTED_CEILING));
        riffdb_policy::ceiling_fixture::set_vector_hidden_ceiling(Some(CI_VECTOR_CEILING));
        riffdb_policy::ceiling_fixture::set_export_hidden_ceiling(Some(CI_EXPORT_CEILING));
    }
    if let Ok(sock_path) = std::env::var(CTRL_SOCK_ENV)
        && let Err(err) = spawn_control_socket_thread(PathBuf::from(sock_path))
    {
        eprintln!("row-noninterference control socket failed: {err}");
        return ExitCode::FAILURE;
    }
    riffdb_server::riffdbd_main()
}

/// Child-process entrypoint for in-process `riffdb` CLI invocation (captures
/// exact stdout, stderr, and exit status cleanly without external build steps).
pub(crate) fn run_cli_child() -> ExitCode {
    match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt.block_on(riffdb_cli::run()),
        Err(err) => {
            eprintln!("failed to build CLI runtime: {err}");
            ExitCode::FAILURE
        }
    }
}

fn spawn_control_socket_thread(socket_path: PathBuf) -> Result<(), String> {
    if socket_path.exists() {
        let _ = fs::remove_file(&socket_path);
    }
    let listener = UnixListener::bind(&socket_path)
        .map_err(|err| format!("bind control socket {}: {err}", socket_path.display()))?;
    std::thread::Builder::new()
        .name("row-ni-ctrl".to_owned())
        .spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else {
                    continue;
                };
                handle_control_connection(stream);
            }
        })
        .map_err(|err| format!("spawn control thread: {err}"))?;
    Ok(())
}

fn handle_control_connection(stream: UnixStream) {
    let Ok(mut writer) = stream.try_clone() else {
        return;
    };
    let reader = BufReader::new(stream);
    for line in reader.lines() {
        let Ok(line) = line else {
            break;
        };
        let reply = process_control_command(line.trim());
        if writer.write_all(reply.as_bytes()).is_err() || writer.flush().is_err() {
            break;
        }
    }
}

fn process_control_command(cmd: &str) -> String {
    let parts: Vec<&str> = cmd.split_whitespace().collect();
    match parts.as_slice() {
        ["clock_set", ms] => match ms.parse::<i64>() {
            Ok(val) => match riffdb_server::test_fixtures::set_deterministic_clock_ms(val) {
                Some(now) => format!("ok {now}\n"),
                None => "err clock_not_installed\n".to_owned(),
            },
            Err(_) => "err bad_ms\n".to_owned(),
        },
        ["clock_advance", delta] => match delta.parse::<i64>() {
            Ok(val) => match riffdb_server::test_fixtures::advance_deterministic_clock_ms(val) {
                Some(now) => format!("ok {now}\n"),
                None => "err clock_not_installed\n".to_owned(),
            },
            Err(_) => "err bad_delta\n".to_owned(),
        },
        ["arm_leak", principal, leak_name] => {
            let Ok(actor) = ActorId::new(*principal) else {
                return "err bad_principal\n".to_owned();
            };
            let Some(leak) = LeakClassFixtureV1::from_wire_name(leak_name) else {
                return format!("err unknown_leak:{leak_name}\n");
            };
            riffdb_policy::leak_fixture::arm_leak_class(actor, leak);
            "ok\n".to_owned()
        }
        ["disarm_leak"] => {
            let _ = riffdb_policy::leak_fixture::disarm_leak_class();
            "ok\n".to_owned()
        }
        ["ceilings_reset"] => {
            riffdb_policy::ceiling_fixture::reset_all_ceilings();
            "ok\n".to_owned()
        }
        ["quiesce", target_head, wait_proj, wait_col, wait_outbox] => {
            let Ok(head) = target_head.parse::<u64>() else {
                return "err bad_head\n".to_owned();
            };
            let wp = *wait_proj == "1";
            let wc = *wait_col == "1";
            let wo = *wait_outbox == "1";
            match riffdb_server::test_fixtures::wait_for_quiescence(
                head,
                wp,
                wc,
                wo,
                Duration::from_secs(20),
            ) {
                Ok(()) => "ok\n".to_owned(),
                Err(msg) => format!("err {msg}\n"),
            }
        }
        _ => format!("err unknown_command:{cmd}\n"),
    }
}

fn reserve_loopback_port() -> TestResult<u16> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    Ok(listener.local_addr()?.port())
}

fn fresh_temp_dir(_label: &str) -> TestResult<PathBuf> {
    let root = std::env::var_os("TMPDIR")
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    let seq = NEXT_TEMP_DIR.fetch_add(1, Ordering::Relaxed);
    // Keep the temp directory short so Unix domain socket paths stay well below SUN_LEN (104-108 bytes).
    let dir = root.join(format!("rni-{}-{seq}", std::process::id()));
    fs::create_dir_all(&dir)?;
    Ok(dir)
}

pub(crate) fn fresh_request_id_bytes() -> TestResult<Vec<u8>> {
    let id = generate_request_id()?;
    Ok(id.into_bytes().to_vec())
}

pub(crate) fn fresh_capability_id_bytes() -> TestResult<Vec<u8>> {
    let id = generate_capability_id()?;
    Ok(id.into_bytes().to_vec())
}

fn parse_uuid_bytes(text: &str) -> TestResult<Vec<u8>> {
    let hex: String = text.chars().filter(|c| *c != '-').collect();
    if hex.len() != 32 {
        return Err(format!("invalid uuid `{text}`").into());
    }
    let mut out = Vec::with_capacity(16);
    for i in 0..16 {
        let byte = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16)?;
        out.push(byte);
    }
    Ok(out)
}

/// Deployed contract + module hashes active on one fixture daemon.
pub(crate) struct DeployedFixture {
    pub(crate) bundle: ContractBundle,
    pub(crate) bundle_hash: Vec<u8>,
    pub(crate) query_module_hash: Option<[u8; 32]>,
    pub(crate) reactive_module_hash: Option<[u8; 32]>,
}

/// One running fixture `riffdbd` daemon with TLS gRPC + hosted MCP + control socket.
pub(crate) struct RunningFixtureDaemon {
    pub(crate) dir: PathBuf,
    pub(crate) config_path: PathBuf,
    pub(crate) stderr_log: PathBuf,
    pub(crate) grpc_addr: SocketAddr,
    pub(crate) mcp_addr: SocketAddr,
    pub(crate) ca_cert_path: PathBuf,
    pub(crate) ctrl_sock_path: PathBuf,
    pub(crate) seed: u64,
    pub(crate) lowered_ceilings: bool,
    pub(crate) admin_token: String,
    pub(crate) deployed: DeployedFixture,
    controller: Option<ChildProcessController>,
}

impl RunningFixtureDaemon {
    pub(crate) async fn start_and_deploy(
        label: &str,
        seed: u64,
        lowered_ceilings: bool,
        contract_source: &str,
        query_module_name: Option<&str>,
        query_sources: &[(String, String)],
        reactive_source: Option<&str>,
    ) -> TestResult<Self> {
        let dir = fresh_temp_dir(label)?;
        let db_path = dir.join("riffdb.redb");
        let backup_root = dir.join("backups");
        let projections_root = dir.join("projections");
        let cap_keys = dir.join("capability.keys");
        let idemp_keys = dir.join("idempotency.keys");
        let bootstrap_file = dir.join("bootstrap.secret");
        let config_path = dir.join("riffdb.toml");
        let ca_cert_path = dir.join("test-ca.pem");
        let server_cert_path = dir.join("localhost-cert.pem");
        let server_key_path = dir.join("localhost-key.pem");
        let ctrl_sock_path = dir.join("c.sock");
        let stderr_log = dir.join("daemon.stderr");

        fs::create_dir_all(&backup_root)?;
        fs::set_permissions(&backup_root, fs::Permissions::from_mode(0o700))?;
        fs::create_dir_all(&projections_root)?;

        fs::write(
            &ca_cert_path,
            include_bytes!("../../crates/riffdb-server/tests/fixtures/test-ca.pem"),
        )?;
        fs::write(
            &server_cert_path,
            include_bytes!("../../crates/riffdb-server/tests/fixtures/localhost-cert.pem"),
        )?;
        fs::write(
            &server_key_path,
            include_bytes!("../../crates/riffdb-server/tests/fixtures/localhost-key.pem"),
        )?;
        fs::set_permissions(&ca_cert_path, fs::Permissions::from_mode(0o444))?;
        fs::set_permissions(&server_cert_path, fs::Permissions::from_mode(0o444))?;
        fs::set_permissions(&server_key_path, fs::Permissions::from_mode(0o600))?;

        let mut cap_key_bytes = [0_u8; 32];
        let mut idemp_key_bytes = [0_u8; 32];
        let entropy = SystemEntropy;
        entropy.fill(&mut cap_key_bytes)?;
        entropy.fill(&mut idemp_key_bytes)?;
        let encode_key_file = |header: &str, raw: &[u8; 32]| -> String {
            let mut hex = String::with_capacity(64);
            for b in raw {
                use std::fmt::Write as _;
                let _ = write!(&mut hex, "{b:02x}");
            }
            format!("{header}\n1:{hex}\n")
        };
        fs::write(
            &cap_keys,
            encode_key_file("riffdb-capability-digest-keys-v1", &cap_key_bytes),
        )?;
        fs::write(
            &idemp_keys,
            encode_key_file("riffdb-idempotency-digest-keys-v1", &idemp_key_bytes),
        )?;
        fs::set_permissions(&cap_keys, fs::Permissions::from_mode(0o600))?;
        fs::set_permissions(&idemp_keys, fs::Permissions::from_mode(0o600))?;

        let bootstrap = generate_bootstrap_credential(INITIAL_CLOCK_MS as u64, &entropy)?;
        let boot_token_str = std::str::from_utf8(bootstrap.token().expose_secret())?.to_owned();
        let _ = bootstrap_file;

        let grpc_port = reserve_loopback_port()?;
        let mcp_port = reserve_loopback_port()?;
        let config_toml = format!(
            concat!(
                "[server]\n",
                "database = {:?}\n",
                "environment = {:?}\n",
                "audience = {:?}\n",
                "redb_commit_profile = \"standard\"\n",
                "mcp_listen = \"127.0.0.1:{}\"\n",
                "mcp_origins = [{:?}]\n",
                "capability_keys = {:?}\n",
                "idempotency_keys = {:?}\n\n",
                "[server.application_listener]\n",
                "mode = \"direct_tls\"\n",
                "listen = \"127.0.0.1:{}\"\n",
                "public_endpoint = \"https://127.0.0.1:{}\"\n",
                "certificate_chain = {:?}\n",
                "private_key = {:?}\n\n",
                "[server.application_listener.bounds]\n",
                "max_connections = 64\n",
                "max_streams_per_connection = 128\n",
                "handshake_timeout_seconds = 5\n",
                "drain_timeout_seconds = 5\n\n",
                "[maintenance]\n",
                "backup_root = {:?}\n",
                "projections_root = {:?}\n"
            ),
            db_path,
            ENVIRONMENT,
            AUDIENCE,
            mcp_port,
            MCP_ORIGIN,
            cap_keys,
            idemp_keys,
            grpc_port,
            grpc_port,
            server_cert_path,
            server_key_path,
            backup_root,
            projections_root,
        );
        fs::write(&config_path, config_toml)?;
        fs::set_permissions(&config_path, fs::Permissions::from_mode(0o600))?;

        let spec = build_child_spec(
            &config_path,
            &ctrl_sock_path,
            &stderr_log,
            seed,
            lowered_ceilings,
        )?;
        let controller = ChildProcessController::spawn(&spec)?;
        let ready_line = controller
            .wait_for_readiness(READY_PREFIX, START_TIMEOUT)
            .map_err(|err| {
                let stderr_text = fs::read_to_string(&stderr_log).unwrap_or_default();
                format!("daemon `{label}` failed to become ready: {err}\nstderr:\n{stderr_text}")
            })?;
        let grpc_addr: SocketAddr = ready_line
            .strip_prefix(READY_PREFIX)
            .ok_or_else(|| format!("unexpected ready line: {ready_line}"))?
            .split('\t')
            .find_map(|part| part.strip_prefix("listen=").or(Some(part)))
            .ok_or_else(|| format!("missing address in ready line: {ready_line}"))?
            .trim()
            .parse()
            .unwrap_or_else(|_| SocketAddr::from((Ipv4Addr::LOCALHOST, grpc_port)));
        let mcp_addr = SocketAddr::from((Ipv4Addr::LOCALHOST, mcp_port));

        let bundle = compile_contract_source(contract_source)
            .map_err(|err| format!("compile contract for `{label}`: {err:?}"))?;
        let lineage = bundle.lineage().as_str().to_owned();

        let mut client = connect_raw_client(grpc_addr, &ca_cert_path).await?;
        let boot_meta =
            BootstrapCallMetadata::new(TransportBootstrapCredential::new(&boot_token_str)?);

        use v1::capability_permission::Permission;
        let mut admin_perms = vec![
            Permission::ReadContract(v1::Unit {}),
            Permission::DeployContract(v1::Unit {}),
            Permission::AdministerCapabilities(v1::Unit {}),
            Permission::ReadHealth(v1::Unit {}),
            Permission::ReadCommit(v1::Unit {}),
            Permission::ScanCommits(v1::Unit {}),
            Permission::ReadProvenance(v1::Unit {}),
        ];
        for cmd in bundle.commands() {
            admin_perms.push(Permission::InvokeCommand(v1::LineageScopedStableId {
                contract_lineage: lineage.clone(),
                stable_id: cmd.command_id().get(),
            }));
        }
        let admin_permissions = canonicalize_capability_permissions(
            admin_perms
                .into_iter()
                .map(|p| v1::CapabilityPermission {
                    permission: Some(p),
                })
                .collect(),
        )?;
        let boot_resp = client
            .create_bootstrap_capability(
                v1::CreateCapabilityRequest {
                    request_id: fresh_request_id_bytes()?,
                    mode: v1::CapabilityCreateMode::Bootstrap as i32,
                    capability_id: bootstrap.capability_id().into_bytes().to_vec(),
                    principal_id: "noninterference-admin".to_owned(),
                    actor_kind: v1::ActorKind::Human as i32,
                    requested_lifetime_seconds: 86_400,
                    audiences: {
                        let mut auds = vec![AUDIENCE.to_owned(), format!("http://{mcp_addr}/mcp")];
                        auds.sort();
                        auds
                    },
                    rotates_capability_id: None,
                    grant: Some(v1::CapabilityGrant {
                        tenant_scope: Some(v1::TenantScope {
                            scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                        }),
                        partition_scope: Some(v1::PartitionScope {
                            scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                        }),
                        permissions: admin_permissions,
                        max_scan_rows: 65_535,
                        ..Default::default()
                    }),
                },
                &boot_meta,
            )
            .await
            .map_err(|err| format!("create_bootstrap_capability failed: {err:?}"))?;
        if !matches!(
            boot_resp.result,
            Some(v1::create_capability_response::Result::Bootstrap(
                v1::BootstrapCreateCapabilityResult {
                    result: Some(v1::bootstrap_create_capability_result::Result::Created(_)),
                }
            ))
        ) {
            return Err(format!("bootstrap capability not created: {boot_resp:?}").into());
        }
        let admin_token = boot_token_str;
        let admin_meta = CallMetadata::authenticated(BearerCredential::new(&admin_token)?);

        // Deploy contract.
        let deployed = client
            .deploy_contract(
                v1::DeployContractRequest {
                    request_id: fresh_request_id_bytes()?,
                    source: contract_source.to_owned(),
                    ..Default::default()
                },
                &admin_meta,
            )
            .await
            .map_err(|err| format!("deploy_contract failed: {err:?}"))?;
        let Some(v1::deploy_contract_response::Result::Activated(activated)) = deployed.result
        else {
            return Err(format!("contract did not activate: {deployed:?}").into());
        };
        let bundle_hash = activated.bundle_hash;
        let contract_selector = app_v1::ContractSelector {
            lineage: lineage.clone(),
            version: 1,
            bundle_hash: bundle_hash.clone(),
        };

        // Deploy optional query module.
        let query_module_hash = if let Some(module_name) = query_module_name
            && !query_sources.is_empty()
        {
            let mut sorted_queries: Vec<app_v1::NamedQuerySource> = query_sources
                .iter()
                .map(|(name, source)| app_v1::NamedQuerySource {
                    name: name.clone(),
                    source: source.clone(),
                })
                .collect();
            sorted_queries.sort_by(|lhs, rhs| lhs.name.cmp(&rhs.name));
            let qm = client
                .deploy_query_module(
                    app_v1::DeployQueryModuleRequest {
                        request_id: fresh_request_id_bytes()?,
                        contract: Some(contract_selector.clone()),
                        module_name: module_name.to_owned(),
                        module_version: 1,
                        queries: sorted_queries,
                        expected_active: Some(
                            app_v1::deploy_query_module_request::ExpectedActive::AbsentActive(true),
                        ),
                    },
                    &admin_meta,
                )
                .await
                .map_err(|err| format!("deploy_query_module failed: {err:?}"))?;
            let raw_hash = qm
                .module
                .ok_or("missing deployed query module")?
                .module_hash;
            let arr: [u8; 32] = raw_hash
                .try_into()
                .map_err(|_| "invalid query module hash length")?;
            Some(arr)
        } else {
            None
        };

        // Deploy optional reactive module.
        let reactive_module_hash = if let Some(reactive_src) = reactive_source
            && let Some(qm_hash) = query_module_hash
        {
            let rm = client
                .deploy_reactive_module(
                    app_v1::DeployReactiveModuleRequest {
                        request_id: fresh_request_id_bytes()?,
                        contract: Some(contract_selector),
                        source: reactive_src.to_owned(),
                        query_module_hashes: vec![qm_hash.to_vec()],
                    },
                    &admin_meta,
                )
                .await
                .map_err(|err| format!("deploy_reactive_module failed: {err:?}"))?;
            let raw_hash = rm
                .module
                .ok_or("missing deployed reactive module")?
                .module_hash;
            let arr: [u8; 32] = raw_hash
                .try_into()
                .map_err(|_| "invalid reactive module hash length")?;
            Some(arr)
        } else {
            None
        };

        let mut daemon = Self {
            dir,
            config_path,
            stderr_log,
            grpc_addr,
            mcp_addr,
            ca_cert_path,
            ctrl_sock_path,
            seed,
            lowered_ceilings,
            admin_token,
            deployed: DeployedFixture {
                bundle,
                bundle_hash,
                query_module_hash,
                reactive_module_hash,
            },
            controller: Some(controller),
        };
        // Restart once so startup-fixed columnar and vector workers admit the active contract.
        daemon.restart().await?;
        Ok(daemon)
    }

    pub(crate) async fn restart(&mut self) -> TestResult<()> {
        if let Some(mut proc) = self.controller.take() {
            proc.shutdown_cleanly(b"shutdown\n", STOP_TIMEOUT)?;
        }
        let spec = build_child_spec(
            &self.config_path,
            &self.ctrl_sock_path,
            &self.stderr_log,
            self.seed,
            self.lowered_ceilings,
        )?;
        let controller = ChildProcessController::spawn(&spec)?;
        let _ = controller.wait_for_readiness(READY_PREFIX, START_TIMEOUT)?;
        self.controller = Some(controller);
        Ok(())
    }

    /// Issues a V4 row-policy (or partition-scoped) capability for `principal_id`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn issue_capability(
        &self,
        principal_id: &str,
        role_byte: u8,
        protected: bool,
        group_ids: &[&str],
        named_queries: &[&str],
        watch_operations: &[&str],
        stream_operations: &[&str],
        partition_values: Option<&[&str]>,
    ) -> TestResult<String> {
        use v1::capability_permission::Permission;
        let bundle = &self.deployed.bundle;
        let lineage = bundle.lineage().as_str().to_owned();
        let role_hash = vec![role_byte; 32];

        let mut perms = vec![
            Permission::ReadHealth(v1::Unit {}),
            Permission::ReadContract(v1::Unit {}),
            Permission::ExecuteAdHocQuery(v1::Unit {}),
            Permission::InspectVectorState(v1::Unit {}),
            Permission::ApplicationRoleIdentity(role_hash.clone()),
            Permission::ReadCommit(v1::Unit {}),
            Permission::ScanCommits(v1::Unit {}),
            Permission::ReadProvenance(v1::Unit {}),
        ];
        for cmd in bundle.commands() {
            perms.push(Permission::InvokeCommand(v1::LineageScopedStableId {
                contract_lineage: lineage.clone(),
                stable_id: cmd.command_id().get(),
            }));
        }
        for entity in bundle.schema().entities() {
            perms.push(Permission::ReadEntity(v1::LineageScopedStableId {
                contract_lineage: lineage.clone(),
                stable_id: entity.id().get(),
            }));
        }
        for proj in bundle.projections() {
            perms.push(Permission::ReadProjectionStatus(
                v1::LineageScopedStableId {
                    contract_lineage: lineage.clone(),
                    stable_id: proj.projection_id().get(),
                },
            ));
        }
        if let Some(qm_hash) = self.deployed.query_module_hash {
            for query_name in named_queries {
                perms.push(Permission::ExecuteNamedQuery(v1::NamedQueryPermission {
                    contract_lineage: lineage.clone(),
                    query_module_hash: qm_hash.to_vec(),
                    query_name: (*query_name).to_owned(),
                }));
            }
        }
        if let Some(rm_hash) = self.deployed.reactive_module_hash {
            for op_name in watch_operations {
                perms.push(Permission::WatchNamedQuery(
                    v1::ReactiveOperationPermission {
                        contract_lineage: lineage.clone(),
                        reactive_module_hash: rm_hash.to_vec(),
                        operation_name: (*op_name).to_owned(),
                    },
                ));
            }
            for op_name in stream_operations {
                perms.push(Permission::ConsumeEventStream(
                    v1::ReactiveOperationPermission {
                        contract_lineage: lineage.clone(),
                        reactive_module_hash: rm_hash.to_vec(),
                        operation_name: (*op_name).to_owned(),
                    },
                ));
            }
        }

        let mut field_visibility = Vec::new();
        for entity in bundle.schema().entities() {
            let mut field_ids: Vec<u32> = entity
                .record()
                .fields()
                .iter()
                .map(|f| f.id().get())
                .collect();
            field_ids.sort_unstable();
            field_visibility.push(v1::EntityFieldVisibility {
                contract_lineage: lineage.clone(),
                entity_type_id: entity.id().get(),
                field_ids,
                secret_field_ids: vec![],
            });
        }
        field_visibility.sort_by_key(|v| v.entity_type_id);

        let row_policy = if protected && !bundle.row_policies().policies().is_empty() {
            let mut policies = Vec::new();
            for policy in bundle.row_policies().policies() {
                let mut ops: Vec<i32> = policy
                    .rules()
                    .iter()
                    .map(|r| match r.operation() {
                        riffdb_contract_ir::RowPolicyOperationV1::Read => {
                            v1::CapabilityRowPolicyOperation::Read as i32
                        }
                        riffdb_contract_ir::RowPolicyOperationV1::Create => {
                            v1::CapabilityRowPolicyOperation::Create as i32
                        }
                        riffdb_contract_ir::RowPolicyOperationV1::Update => {
                            v1::CapabilityRowPolicyOperation::Update as i32
                        }
                        riffdb_contract_ir::RowPolicyOperationV1::Delete => {
                            v1::CapabilityRowPolicyOperation::Delete as i32
                        }
                    })
                    .collect();
                ops.sort_unstable();
                ops.dedup();
                policies.push(v1::CapabilityRowPolicyBinding {
                    contract_lineage: lineage.clone(),
                    policy_name: policy.name().to_owned(),
                    entity_type_id: policy.entity().get(),
                    operations: ops,
                });
            }
            policies.sort_by_key(|p| p.entity_type_id);

            let mut principal_facts = Vec::new();
            if !bundle.row_policies().facts().is_empty() {
                let mut list_items = Vec::new();
                for gid in group_ids {
                    let raw: [u8; 16] = parse_uuid_bytes(gid)?
                        .try_into()
                        .map_err(|_| "invalid group uuid bytes")?;
                    list_items.push(riffdb_types::CanonicalValue::Uuid(raw));
                }
                let canonical_list = riffdb_types::CanonicalList::new(list_items)?;
                let proto_list =
                    canonical_value_to_proto(&riffdb_types::CanonicalValue::List(canonical_list))?;
                for fact_decl in bundle.row_policies().facts() {
                    principal_facts.push(v1::CapabilityPrincipalFact {
                        name: fact_decl.name().to_owned(),
                        value: Some(proto_list.clone()),
                    });
                }
            }

            Some(v1::CapabilityRowPolicyGrant {
                application_role_hash: role_hash.clone(),
                principal_facts,
                policies,
            })
        } else {
            None
        };

        let export = if protected {
            Some(v1::CapabilityExportGrant {
                applications: vec![v1::CapabilityApplicationExportGrant {
                    contract_lineage: lineage.clone(),
                    scope: v1::CapabilityApplicationExportScope::PrincipalFiltered as i32,
                    entities: true,
                    events: true,
                    provenance: true,
                    public_audit: false,
                }],
            })
        } else {
            None
        };

        let mut vector_targets = Vec::new();
        for entity in bundle.schema().entities() {
            for field in entity.record().fields() {
                if field.value_type().vector_dimension().is_some() {
                    vector_targets.push(v1::CapabilityVectorInspectionTarget {
                        contract_lineage: lineage.clone(),
                        entity_type_id: entity.id().get(),
                        field_id: field.id().get(),
                        allow_counts: false,
                    });
                }
            }
        }
        let vector_inspection =
            (!vector_targets.is_empty()).then_some(v1::CapabilityVectorInspectionGrant {
                application_role_hash: role_hash,
                targets: vector_targets,
            });

        let partition_scope = match partition_values {
            None => v1::PartitionScope {
                scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
            },
            Some(uuids) => {
                let mut partitions = Vec::new();
                for aggregate in bundle.schema().aggregates() {
                    for uuid_str in uuids {
                        let bytes = parse_uuid_bytes(uuid_str)?;
                        let arr: [u8; 16] = bytes.try_into().map_err(|_| "uuid len")?;
                        let mut kb = riffdb_types::PartitionKeyBuilder::new(aggregate.id());
                        kb.push_uuid(&arr)?;
                        let pk = kb.finish()?;
                        partitions.push(v1::ScopedPartition {
                            contract_lineage: lineage.clone(),
                            partition_key: pk.as_bytes().to_vec(),
                        });
                    }
                }
                v1::PartitionScope {
                    scope: Some(v1::partition_scope::Scope::Explicit(
                        v1::ExplicitPartitionScope { partitions },
                    )),
                }
            }
        };

        let grant = v1::CapabilityGrant {
            tenant_scope: Some(v1::TenantScope {
                scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
            }),
            partition_scope: Some(partition_scope),
            permissions: canonicalize_capability_permissions(
                perms
                    .into_iter()
                    .map(|p| v1::CapabilityPermission {
                        permission: Some(p),
                    })
                    .collect(),
            )?,
            field_visibility,
            max_scan_rows: 65_535,
            row_policy,
            export,
            vector_inspection,
            ..Default::default()
        };

        let mut client = self.raw_client().await?;
        let admin_meta = self.admin_meta()?;
        let resp = client
            .create_capability(
                v1::CreateCapabilityRequest {
                    request_id: fresh_request_id_bytes()?,
                    mode: v1::CapabilityCreateMode::Normal as i32,
                    capability_id: fresh_capability_id_bytes()?,
                    principal_id: principal_id.to_owned(),
                    actor_kind: v1::ActorKind::Human as i32,
                    requested_lifetime_seconds: 86_400,
                    audiences: {
                        let mut auds =
                            vec![AUDIENCE.to_owned(), format!("http://{}/mcp", self.mcp_addr)];
                        auds.sort();
                        auds
                    },
                    rotates_capability_id: None,
                    grant: Some(grant),
                },
                &admin_meta,
            )
            .await
            .map_err(|err| format!("create_capability({principal_id}) failed: {err:?}"))?;
        let Some(v1::create_capability_response::Result::Normal(normal)) = resp.result else {
            return Err(format!("normal capability not created: {resp:?}").into());
        };
        let Some(v1::normal_create_capability_result::Result::Created(created)) = normal.result
        else {
            return Err(format!("normal capability failed: {normal:?}").into());
        };
        Ok(created.token)
    }

    pub(crate) fn send_control(&self, line: &str) -> TestResult<String> {
        let mut stream = UnixStream::connect(&self.ctrl_sock_path)?;
        stream.set_read_timeout(Some(Duration::from_secs(25)))?;
        stream.set_write_timeout(Some(Duration::from_secs(5)))?;
        stream.write_all(format!("{line}\n").as_bytes())?;
        stream.flush()?;
        let mut reader = BufReader::new(stream);
        let mut reply = String::new();
        reader.read_line(&mut reply)?;
        let reply = reply.trim().to_owned();
        if let Some(rest) = reply.strip_prefix("ok") {
            Ok(rest.trim().to_owned())
        } else {
            Err(format!("control command `{line}` failed: {reply}").into())
        }
    }

    pub(crate) fn advance_clock_ms(&self, delta_ms: i64) -> TestResult<()> {
        let _ = self.send_control(&format!("clock_advance {delta_ms}"))?;
        Ok(())
    }

    pub(crate) fn arm_leak(&self, principal: &str, leak: &str) -> TestResult<()> {
        let _ = self.send_control(&format!("arm_leak {principal} {leak}"))?;
        Ok(())
    }

    pub(crate) fn disarm_leak(&self) -> TestResult<()> {
        let _ = self.send_control("disarm_leak")?;
        Ok(())
    }

    pub(crate) fn quiesce(
        &self,
        target_head: u64,
        wait_projection: bool,
        wait_columnar: bool,
        wait_outbox: bool,
    ) -> TestResult<()> {
        let _ = self.send_control(&format!(
            "quiesce {target_head} {} {} {}",
            u8::from(wait_projection),
            u8::from(wait_columnar),
            u8::from(wait_outbox),
        ))?;
        Ok(())
    }

    pub(crate) async fn raw_client(&self) -> TestResult<RiffDbClient> {
        connect_raw_client(self.grpc_addr, &self.ca_cert_path).await
    }

    pub(crate) async fn app_client(&self) -> TestResult<StableApplicationClient> {
        let tls = self.tls_config()?;
        StableApplicationClient::connect_verified_tls(&tls)
            .await
            .map_err(|err| Box::new(err) as Box<dyn std::error::Error + Send + Sync>)
    }

    pub(crate) fn tls_config(&self) -> TestResult<TlsClientConfig> {
        Ok(TlsClientConfig::new(
            CanonicalHttpsEndpoint::parse(&format!("https://{}", self.grpc_addr))?,
            ProtectedFilePath::new(self.ca_cert_path.clone())?,
            TlsServerIdentity::parse("127.0.0.1")?,
            Duration::from_secs(5),
            RPC_TIMEOUT,
            std::num::NonZeroU32::new(1).unwrap(),
            std::num::NonZeroU32::new(2).unwrap(),
        )?)
    }

    pub(crate) fn call_meta(&self, token: &str) -> TestResult<CallMetadata> {
        Ok(CallMetadata::authenticated(BearerCredential::new(token)?))
    }

    pub(crate) fn admin_meta(&self) -> TestResult<CallMetadata> {
        self.call_meta(&self.admin_token)
    }

    pub(crate) async fn readiness_snapshot(
        &self,
    ) -> TestResult<(bool, i32, Vec<(i32, i32)>, String)> {
        let mut client = self.raw_client().await?;
        let meta = self.admin_meta()?;
        let resp = client
            .health(
                v1::HealthRequest {
                    request_id: Some(fresh_request_id_bytes()?),
                },
                &meta,
            )
            .await?;
        let Some(v1::health_response::Result::Authenticated(ref auth)) = resp.result else {
            return Ok((false, 0, Vec::new(), format!("{resp:?}")));
        };
        let components: Vec<(i32, i32)> = auth
            .components
            .iter()
            .map(|c| (c.component, c.status))
            .collect();
        // Every non-outbox component must remain Healthy (Outbox reports Degraded
        // when no external outbox destination is configured and events were emitted).
        let core_healthy = auth.components.iter().all(|c| {
            c.component == v1::HealthComponentKind::Outbox as i32
                || c.status == v1::HealthComponentStatus::Healthy as i32
        });
        let status_ok = auth.status == v1::HealthStatus::Ready as i32
            || (core_healthy && auth.status == v1::HealthStatus::Degraded as i32);
        Ok((
            core_healthy && status_ok,
            auth.status,
            components,
            format!("{resp:?}"),
        ))
    }

    /// Invokes the real `riffdb` CLI against this daemon via in-process child
    /// self-exec, capturing exact `(exit_code, stdout, stderr)`.
    pub(crate) fn run_cli(&self, token: &str, args: &[&str]) -> TestResult<(i32, String, String)> {
        let cred_file = self.dir.join("cli-cred.token");
        fs::write(&cred_file, format!("{token}\n"))?;
        fs::set_permissions(&cred_file, fs::Permissions::from_mode(0o600))?;

        let exe = std::env::current_exe()?;
        let output = Command::new(exe)
            .env(CLI_CHILD_MODE_ENV, "1")
            .arg("--endpoint")
            .arg(format!("https://{}", self.grpc_addr))
            .arg("--ca-cert")
            .arg(&self.ca_cert_path)
            .arg("--credential-file")
            .arg(&cred_file)
            .arg("--output")
            .arg("json")
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output()?;
        Ok((
            output.status.code().unwrap_or(-1),
            String::from_utf8_lossy(&output.stdout).into_owned(),
            String::from_utf8_lossy(&output.stderr).into_owned(),
        ))
    }

    pub(crate) fn shutdown(&mut self) {
        if let Some(mut proc) = self.controller.take() {
            let _ = proc.shutdown_cleanly(b"shutdown\n", STOP_TIMEOUT);
        }
        let _ = fs::remove_dir_all(&self.dir);
    }
}

impl Drop for RunningFixtureDaemon {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn build_child_spec(
    config_path: &Path,
    ctrl_sock_path: &Path,
    stderr_log: &Path,
    seed: u64,
    lowered_ceilings: bool,
) -> TestResult<ChildProcessSpec> {
    let exe = std::env::current_exe()?;
    let spec = ChildProcessSpec::new(exe)?
        .arg("--config")?
        .arg(config_path.as_os_str())?
        .env(CHILD_MODE_ENV, "1")?
        .env(CTRL_SOCK_ENV, ctrl_sock_path.as_os_str())?
        .env(INIT_CLOCK_MS_ENV, INITIAL_CLOCK_MS.to_string())?
        .env(UUID_SEED_ENV, seed.to_string())?
        .env(
            LOWERED_CEILINGS_ENV,
            if lowered_ceilings { "1" } else { "0" },
        )?
        .stderr_log(stderr_log.to_path_buf());
    Ok(spec)
}

async fn connect_raw_client(addr: SocketAddr, ca_cert_path: &Path) -> TestResult<RiffDbClient> {
    let tls = TlsClientConfig::new(
        CanonicalHttpsEndpoint::parse(&format!("https://{addr}"))?,
        ProtectedFilePath::new(ca_cert_path.to_path_buf())?,
        TlsServerIdentity::parse("127.0.0.1")?,
        Duration::from_secs(5),
        RPC_TIMEOUT,
        std::num::NonZeroU32::new(1).unwrap(),
        std::num::NonZeroU32::new(2).unwrap(),
    )?;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match RiffDbClient::connect_verified_tls(&tls).await {
            Ok(client) => return Ok(client),
            Err(err) if Instant::now() < deadline => {
                let _ = err;
                tokio::task::yield_now().await;
            }
            Err(err) => return Err(Box::new(err)),
        }
    }
}

/// Converts a `ClientError` into a closed `CanonicalAnswer::Error` preserving
/// typed public error codes, classifications, details/diagnostics, execution
/// resources, and retryability (`ADR-0428` decision 7.4).
pub(crate) fn canonicalise_client_error(
    error: &riffdb_client_rust::ClientError,
) -> crate::canonical::CanonicalAnswer {
    use riffdb_client_rust::{
        ApplicationErrorCode, ClientError, PublicErrorDetails, PublicErrorKind,
    };
    match error {
        ClientError::Public(pub_err) => {
            let kind = pub_err.kind();
            let classification = match kind {
                PublicErrorKind::InternalDefect => "InternalDefect",
                PublicErrorKind::AuthorizationDenied => "AuthorizationDenied",
                PublicErrorKind::IdempotencyKeyReuse => "IdempotencyKeyReuse",
                PublicErrorKind::StorageUnavailable => "StorageUnavailable",
                _ => "Public",
            };
            let resource = match pub_err.details() {
                PublicErrorDetails::ResourceLimit(res) => Some(format!("{res:?}")),
                PublicErrorDetails::CommandExecutionFailed { code } => Some(format!("{code:?}")),
                PublicErrorDetails::Validation(issues) => Some(format!(
                    "Validation({:?})",
                    issues
                        .as_slice()
                        .iter()
                        .map(|i| i.code())
                        .collect::<Vec<_>>()
                )),
                PublicErrorDetails::ContractMismatch {
                    active_contract_version,
                } => Some(format!("ContractMismatch({active_contract_version:?})")),
                PublicErrorDetails::None => None,
            };
            let code = format!(
                "{kind:?}|class={:?}|auth={:?}|idemp={:?}|remedy={:?}",
                pub_err.class(),
                pub_err.authorization_diagnostic(),
                pub_err.idempotency_diagnostic(),
                pub_err.operator_remedy(),
            );
            crate::canonical::CanonicalAnswer::Error {
                code,
                classification: classification.to_owned(),
                retryable: Some(
                    pub_err.class() == riffdb_client_rust::ErrorClass::Unavailable
                        || pub_err.class() == riffdb_client_rust::ErrorClass::DeadlineExceeded,
                ),
                resource,
            }
        }
        ClientError::Application(app_err) => {
            let app_code = app_err.code();
            let classification = match app_code {
                ApplicationErrorCode::InternalDefect => "InternalDefect",
                ApplicationErrorCode::AuthorizationDenied => "AuthorizationDenied",
                ApplicationErrorCode::IdempotencyKeyReuse => "IdempotencyKeyReuse",
                ApplicationErrorCode::StorageUnavailable => "StorageUnavailable",
                _ => "Application",
            };
            let ctx = app_err.context();
            let code = format!(
                "{app_code:?}|cat={:?}|auth={:?}|idemp={:?}|path={:?}",
                app_err.category(),
                ctx.authorization_diagnostic(),
                ctx.idempotency_diagnostic(),
                ctx.symbol_path(),
            );
            crate::canonical::CanonicalAnswer::Error {
                code,
                classification: classification.to_owned(),
                retryable: Some(
                    app_err.recovery_action()
                        == riffdb_client_rust::ApplicationRecoveryAction::Retry,
                ),
                resource: app_err.execution_resource().map(|r| format!("{r:?}")),
            }
        }
        ClientError::DetailsFree(df) => crate::canonical::CanonicalAnswer::Error {
            code: format!("DetailsFree({df:?})"),
            classification: "DetailsFree".to_owned(),
            retryable: None,
            resource: None,
        },
        ClientError::Protocol(pf) => crate::canonical::CanonicalAnswer::Error {
            code: format!("Protocol({pf:?})"),
            classification: "Protocol".to_owned(),
            retryable: None,
            resource: None,
        },
        other => crate::canonical::CanonicalAnswer::Error {
            code: format!("{other:?}"),
            classification: "Transport".to_owned(),
            retryable: None,
            resource: None,
        },
    }
}

/// Converts an `ApplicationClientError` into a closed `CanonicalAnswer::Error`.
pub(crate) fn canonicalise_app_error(
    error: &ApplicationClientError,
) -> crate::canonical::CanonicalAnswer {
    match error {
        ApplicationClientError::Client(client_err) => canonicalise_client_error(client_err),
        ApplicationClientError::InvalidInput => crate::canonical::CanonicalAnswer::Error {
            code: "InvalidInput".to_owned(),
            classification: "ClientValidation".to_owned(),
            retryable: Some(false),
            resource: None,
        },
        ApplicationClientError::InvalidResponse => crate::canonical::CanonicalAnswer::Error {
            code: "InvalidResponse".to_owned(),
            classification: "Protocol".to_owned(),
            retryable: Some(false),
            resource: None,
        },
        ApplicationClientError::IdentifierUnavailable => crate::canonical::CanonicalAnswer::Error {
            code: "IdentifierUnavailable".to_owned(),
            classification: "ClientLocal".to_owned(),
            retryable: Some(false),
            resource: None,
        },
    }
}

/// Issues a JSON-RPC request against a daemon's hosted MCP HTTP endpoint
/// (`POST http://127.0.0.1:<mcp_port>/mcp`), returning `(http_status, session_id, body_json)`.
pub(crate) fn mcp_http_post(
    addr: SocketAddr,
    bearer_token: &str,
    session_id: Option<&str>,
    body: &serde_json::Value,
) -> TestResult<(u16, Option<String>, serde_json::Value)> {
    let payload = serde_json::to_vec(body)?;
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(5))?;
    stream.set_read_timeout(Some(Duration::from_secs(15)))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;

    let mut req = format!(
        "POST /mcp HTTP/1.1\r\nHost: {addr}\r\nOrigin: {MCP_ORIGIN}\r\nAuthorization: Bearer {bearer_token}\r\nContent-Type: application/json\r\nAccept: application/json, text/event-stream\r\nMcp-Protocol-Version: 2025-03-26\r\nContent-Length: {}\r\nConnection: close\r\n",
        payload.len()
    );
    if let Some(sid) = session_id {
        req.push_str(&format!("Mcp-Session-Id: {sid}\r\n"));
    }
    req.push_str("\r\n");
    stream.write_all(req.as_bytes())?;
    stream.write_all(&payload)?;
    stream.flush()?;

    let mut raw = Vec::new();
    stream.read_to_end(&mut raw)?;
    let text = String::from_utf8_lossy(&raw);
    let (head, raw_body) = text
        .split_once("\r\n\r\n")
        .ok_or_else(|| format!("malformed HTTP response from MCP: {text}"))?;
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or_else(|| format!("missing HTTP status in MCP response: {head}"))?;
    let mut returned_sid = session_id.map(str::to_owned);
    let mut is_chunked = false;
    for line in head.lines().skip(1) {
        if let Some((k, v)) = line.split_once(':') {
            if k.eq_ignore_ascii_case("mcp-session-id") {
                returned_sid = Some(v.trim().to_owned());
            } else if k.eq_ignore_ascii_case("transfer-encoding")
                && v.to_ascii_lowercase().contains("chunked")
            {
                is_chunked = true;
            }
        }
    }
    let decoded_body = if is_chunked {
        decode_http_chunked(raw_body)?
    } else {
        raw_body.to_owned()
    };
    let json_text = if let Some(data_line) = decoded_body
        .lines()
        .filter_map(|line| line.strip_prefix("data:"))
        .map(str::trim)
        .find(|line| !line.is_empty())
    {
        data_line.to_owned()
    } else {
        decoded_body.trim().to_owned()
    };
    let parsed: serde_json::Value = if json_text.is_empty() {
        serde_json::Value::Null
    } else {
        serde_json::from_str(&json_text)
            .unwrap_or_else(|_| serde_json::Value::String(json_text.clone()))
    };
    Ok((status, returned_sid, parsed))
}

fn decode_http_chunked(mut input: &str) -> TestResult<String> {
    let mut out = String::new();
    while let Some((len_hex, rest)) = input.split_once("\r\n") {
        let len = usize::from_str_radix(len_hex.trim(), 16)?;
        if len == 0 {
            break;
        }
        if rest.len() < len {
            return Err("truncated HTTP chunked body".into());
        }
        out.push_str(&rest[..len]);
        input = rest[len..].strip_prefix("\r\n").unwrap_or(&rest[len..]);
    }
    Ok(out)
}

/// Pair of real `riffdbd` daemons (`World A` and `World B`) identically seeded
/// for differential noninterference evaluation (`ADR-0428` decision 7.2).
pub(crate) struct DaemonPair {
    pub(crate) a: RunningFixtureDaemon,
    pub(crate) b: RunningFixtureDaemon,
}

impl DaemonPair {
    pub(crate) async fn start_and_deploy(
        label: &str,
        seed: u64,
        lowered_ceilings: bool,
        contract_source: &str,
        query_module_name: Option<&str>,
        query_sources: &[(String, String)],
        reactive_source: Option<&str>,
    ) -> TestResult<Self> {
        let a = RunningFixtureDaemon::start_and_deploy(
            &format!("{label}-a"),
            seed,
            lowered_ceilings,
            contract_source,
            query_module_name,
            query_sources,
            reactive_source,
        )
        .await?;
        let b = RunningFixtureDaemon::start_and_deploy(
            &format!("{label}-b"),
            seed,
            lowered_ceilings,
            contract_source,
            query_module_name,
            query_sources,
            reactive_source,
        )
        .await?;
        Ok(Self { a, b })
    }

    pub(crate) fn advance_both_clocks_ms(&self, delta_ms: i64) -> TestResult<()> {
        self.a.advance_clock_ms(delta_ms)?;
        self.b.advance_clock_ms(delta_ms)?;
        Ok(())
    }

    pub(crate) fn arm_leak_on_both(&self, principal: &str, leak: &str) -> TestResult<()> {
        self.a.arm_leak(principal, leak)?;
        self.b.arm_leak(principal, leak)?;
        Ok(())
    }

    pub(crate) fn disarm_leak_on_both(&self) -> TestResult<()> {
        self.a.disarm_leak()?;
        self.b.disarm_leak()?;
        Ok(())
    }

    pub(crate) async fn assert_both_ready(&self, label: &str) -> TestResult<()> {
        let (ok_a, status_a, comps_a, rep_a) = self
            .a
            .readiness_snapshot()
            .await
            .unwrap_or_else(|err| (false, -1, Vec::new(), format!("health err: {err}")));
        let (ok_b, status_b, comps_b, rep_b) = self
            .b
            .readiness_snapshot()
            .await
            .unwrap_or_else(|err| (false, -1, Vec::new(), format!("health err: {err}")));
        if !ok_a || !ok_b || status_a != status_b || comps_a != comps_b {
            return Err(format!(
                "{label}: readiness violation (A ok={ok_a} status={status_a}, B ok={ok_b} status={status_b})\nA={rep_a}\nB={rep_b}"
            )
            .into());
        }
        Ok(())
    }
}
