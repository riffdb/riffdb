//! The pinned earlier `riffdbd` binaries of `ADR-0384` ("Earlier binaries in
//! CI") and a real workload driven against them through the public API.
//!
//! `fixtures/compatibility/previous-binaries-v1.json` pins each binary to an
//! exact commit; `scripts/build-previous-binaries` builds it into a cache keyed
//! by commit. A test that names an earlier binary fails, never skips, when the
//! cache lacks it.
use riffdb_auth::bootstrap_secret::{
    BootstrapCredential as RetainedBootstrapCredential, SystemEntropy,
    generate_bootstrap_credential, load_bootstrap_credential_file,
};
use riffdb_client_rust::generated::GeneratedCommand as _;
use riffdb_client_rust::generated::legal_spend::{
    AllocateBudget, Amount, CONTRACT_LINEAGE, CreateBudget,
};
use riffdb_client_rust::{
    AttemptBudget, BearerCredential, BootstrapCallMetadata,
    BootstrapCredential as TransportBootstrapCredential, CallMetadata, RiffDbClient,
    generate_request_id, v1,
};
use riffdb_types::{EntityKeyBuilder, EntityTypeId};
use std::fs::OpenOptions;
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

const MANIFEST: &str = include_str!("../../fixtures/compatibility/previous-binaries-v1.json");
const READY: &str = "riffdbd-ready-v1\t";
const STARTUP: Duration = Duration::from_secs(60);
const ORGANIZATION_ID: [u8; 16] = [0x11; 16];
const FISCAL_YEAR: i64 = 2027;
const APPROVED_MINOR_UNITS: i128 = 1_000_000;
const BUDGET_CONTRACT: &str = include_str!("../grpc/fixtures/budget_streamable.riff");

/// One pinned earlier binary.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Pinned {
    /// The only released line, v0.2.5: epoch 1, writer 5, catalog V2.
    V025,
    /// The main commit before WP-969: epoch 2, writer 2, catalog V2.
    PreviousMain,
}

impl Pinned {
    const fn name(self) -> &'static str {
        match self {
            Self::V025 => "v0.2.5",
            Self::PreviousMain => "previous-main",
        }
    }

    /// The pinned commit, read from the committed manifest.
    pub(crate) fn commit(self) -> String {
        let marker = format!("\"name\": \"{}\"", self.name());
        let start = MANIFEST
            .find(&marker)
            .unwrap_or_else(|| panic!("{} is pinned", self.name()));
        let rest = &MANIFEST[start..];
        let commit = rest
            .find("\"commit\": \"")
            .map(|at| &rest[at + 11..at + 51])
            .expect("a pinned commit");
        assert!(commit.bytes().all(|byte| byte.is_ascii_hexdigit()));
        commit.to_owned()
    }

    /// The cached `riffdbd` built by `scripts/build-previous-binaries`.
    pub(crate) fn binary(self) -> PathBuf {
        self.cached("riffdbd")
    }

    /// The cached `riffdb` CLI, where the entry pins one.
    pub(crate) fn cli(self) -> PathBuf {
        self.cached("riffdb")
    }

    /// The cached test-fixture daemon `name` (`fixture_bins`), built from the
    /// same commit with `--features test-fixtures`.
    pub(crate) fn fixture(self, name: &str) -> PathBuf {
        self.cached(&format!("test-fixtures/{name}"))
    }

    fn cached(self, name: &str) -> PathBuf {
        let cache = std::env::var_os("RIFFDB_PREVIOUS_BINARIES_DIR").map_or_else(
            || {
                let base = std::env::var_os("XDG_CACHE_HOME").map_or_else(
                    || PathBuf::from(std::env::var_os("HOME").expect("HOME is set")).join(".cache"),
                    PathBuf::from,
                );
                base.join("riffdb").join("previous-binaries")
            },
            PathBuf::from,
        );
        let binary = cache.join(self.commit()).join(name);
        assert!(
            binary.is_file(),
            "the pinned {} {name} is not built; run scripts/build-previous-binaries",
            self.name()
        );
        binary
    }
}

/// One daemon process with its bounded retained diagnostics.
pub(crate) struct Daemon {
    child: Option<Child>,
    stdin: Option<ChildStdin>,
    stderr: Arc<Mutex<Vec<u8>>>,
}

impl Daemon {
    /// The retained standard error, at most `OUTPUT_LIMIT` bytes.
    pub(crate) fn diagnostics(&self) -> String {
        String::from_utf8_lossy(&self.stderr.lock().unwrap()).into_owned()
    }

    fn wait(&mut self, deadline: Duration) -> Option<ExitStatus> {
        let started = Instant::now();
        let child = self.child.as_mut()?;
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                self.child = None;
                return Some(status);
            }
            if started.elapsed() > deadline {
                return None;
            }
            // Bounded reaping of an external process, not test synchronisation.
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Asks the daemon to shut down cleanly and waits for its success.
    pub(crate) fn stop(&mut self) {
        if let Some(mut stdin) = self.stdin.take() {
            let _ = stdin.write_all(b"shutdown\n");
        }
        let status = self.wait(STARTUP);
        assert!(
            status.is_some_and(|status| status.success()),
            "the daemon must stop cleanly: {status:?}: {}",
            self.diagnostics()
        );
    }

    /// Kills the daemon without a clean close, leaving its store as a crash
    /// leaves it.
    pub(crate) fn kill(&mut self) {
        if let Some(child) = self.child.as_mut() {
            let _ = child.kill();
        }
        self.wait(STARTUP);
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        if let Some(child) = self.child.as_mut() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

const OUTPUT_LIMIT: usize = 256 * 1024;

/// Starts `binary` with `config` and expects it to refuse the store: it exits
/// unsuccessfully without a readiness line. Returns its diagnostics.
pub(crate) fn start_refused(binary: &Path, config: &Path) -> String {
    start_refused_with(binary, config, &[])
}

/// [`start_refused`] with extra start arguments, such as `--mode follower`
/// for a configuration that names a replication source.
pub(crate) fn start_refused_with(binary: &Path, config: &Path, arguments: &[&str]) -> String {
    let mut child = Command::new(binary)
        .env_clear()
        .arg("--config")
        .arg(config)
        .args(arguments)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let started = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if started.elapsed() > STARTUP {
            let _ = child.kill();
            let _ = child.wait();
            panic!("{} did not refuse the store", binary.display());
        }
        // Bounded reaping of an external process, not test synchronisation.
        std::thread::sleep(Duration::from_millis(10));
    };
    let mut stdout = String::new();
    let mut stderr = String::new();
    child
        .stdout
        .take()
        .unwrap()
        .read_to_string(&mut stdout)
        .unwrap();
    child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    assert!(
        !status.success() && !stdout.contains(READY),
        "{} must refuse the store: {stdout}",
        binary.display()
    );
    stderr
}

/// Starts `binary` with `config` and an empty environment and waits for its
/// readiness line; a refusal panics with the daemon's diagnostics.
pub(crate) fn start(binary: &Path, config: &Path) -> Daemon {
    let mut child = Command::new(binary)
        .env_clear()
        .arg("--config")
        .arg(config)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stderr = Arc::new(Mutex::new(Vec::new()));
    let retained = Arc::clone(&stderr);
    let mut error = child.stderr.take().unwrap();
    std::thread::spawn(move || {
        let mut buffer = [0_u8; 4096];
        while let Ok(read) = error.read(&mut buffer) {
            if read == 0 {
                break;
            }
            let mut retained = retained.lock().unwrap();
            let room = OUTPUT_LIMIT.saturating_sub(retained.len());
            retained.extend_from_slice(&buffer[..read.min(room)]);
        }
    });
    let (sender, receiver) = mpsc::channel();
    let stdout = child.stdout.take().unwrap();
    std::thread::spawn(move || {
        let mut lines = BufReader::new(stdout).lines();
        let first = lines.next().and_then(Result::ok);
        let _ = sender.send(first);
        for _ in lines {}
    });
    let stdin = child.stdin.take();
    let mut daemon = Daemon {
        child: Some(child),
        stdin,
        stderr,
    };
    match receiver.recv_timeout(STARTUP) {
        Ok(Some(line)) if line.starts_with(READY) => daemon,
        other => {
            daemon.kill();
            panic!(
                "{} did not become ready: {other:?}: {}",
                binary.display(),
                daemon.diagnostics()
            );
        }
    }
}

/// The bearer of the workload's bootstrap capability.
pub(crate) struct Operator {
    pub(crate) metadata: CallMetadata,
    /// The bearer token itself, for the pinned binary's own CLI.
    pub(crate) token: String,
}

fn protected(path: &Path, bytes: &[u8]) {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .unwrap();
    file.write_all(bytes).unwrap();
    file.sync_all().unwrap();
}

fn request_id() -> Vec<u8> {
    generate_request_id().unwrap().into_bytes().to_vec()
}

/// Bootstraps the first capability over the public API and deploys the
/// budget contract, as an operator of the binary that serves `client` would.
pub(crate) async fn bootstrap(client: &mut RiffDbClient, scratch: &Path) -> Operator {
    use v1::capability_permission::Permission;
    let scoped = |stable_id| v1::LineageScopedStableId {
        contract_lineage: CONTRACT_LINEAGE.to_owned(),
        stable_id,
    };
    let operator = bootstrap_capability(
        client,
        scratch,
        "conversion-intake-operator",
        "replication-process-test",
        vec![
            Permission::DeployContract(v1::Unit {}),
            Permission::InvokeCommand(scoped(1)),
            Permission::InvokeCommand(scoped(2)),
            Permission::ReadEntity(scoped(1)),
            Permission::ReadCommit(v1::Unit {}),
            Permission::ReadHealth(v1::Unit {}),
            Permission::AdministerCapabilities(v1::Unit {}),
        ],
        vec![v1::EntityFieldVisibility {
            contract_lineage: CONTRACT_LINEAGE.to_owned(),
            entity_type_id: 1,
            field_ids: vec![1, 2, 3, 4, 5],
            secret_field_ids: Vec::new(),
        }],
    )
    .await;
    client
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: request_id(),
                source: BUDGET_CONTRACT.to_owned(),
                expected_active_version: None,
                expected_active_bundle_hash: Vec::new(),
                expected_candidate_bundle_hash: Vec::new(),
                retire_serving_versions_before: None,
            },
            &operator.metadata,
        )
        .await
        .expect("deploy the budget contract");
    operator
}

/// Bootstraps the first capability over the public API with every command and
/// saga of `source`, and deploys `source`, as an operator of the binary that
/// serves `client` would.
pub(crate) async fn bootstrap_contract(
    client: &mut RiffDbClient,
    scratch: &Path,
    source: &str,
) -> Operator {
    use v1::capability_permission::Permission;
    let compiled = riffdb_contract_compiler::compile_contract_source(source).unwrap();
    let lineage = compiled.lineage().as_str().to_owned();
    // In the canonical permission order the grant validation requires.
    let permissions = [
        Permission::ReadContract(v1::Unit {}),
        Permission::DeployContract(v1::Unit {}),
    ]
    .into_iter()
    .chain(compiled.commands().iter().map(|command| {
        Permission::InvokeCommand(v1::LineageScopedStableId {
            contract_lineage: lineage.clone(),
            stable_id: command.command_id().get(),
        })
    }))
    .chain([Permission::AdministerCapabilities(v1::Unit {})])
    .chain(compiled.schema().saga_plans().iter().map(|saga| {
        Permission::ExecuteSaga(v1::SagaPermission {
            contract_lineage: lineage.clone(),
            saga_name: saga.name().to_owned(),
        })
    }))
    .collect();
    let operator = bootstrap_capability(
        client,
        scratch,
        "conversion-saga-operator",
        "replication-process-test",
        permissions,
        Vec::new(),
    )
    .await;
    client
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: request_id(),
                source: source.to_owned(),
                expected_active_version: None,
                expected_active_bundle_hash: Vec::new(),
                expected_candidate_bundle_hash: Vec::new(),
                retire_serving_versions_before: None,
            },
            &operator.metadata,
        )
        .await
        .expect("deploy the contract");
    operator
}

/// Bootstraps the first capability over the public API, as an administrator
/// of the binary that serves `client` would: administers capabilities and
/// deploys, reads contracts, health and statistics, for `audience`. Deploys
/// nothing.
pub(crate) async fn bootstrap_administrator(
    client: &mut RiffDbClient,
    scratch: &Path,
    audience: &str,
) -> Operator {
    use v1::capability_permission::Permission;
    bootstrap_capability(
        client,
        scratch,
        "replication-test-admin",
        audience,
        vec![
            Permission::ReadContract(v1::Unit {}),
            Permission::DeployContract(v1::Unit {}),
            Permission::ReadHealth(v1::Unit {}),
            Permission::ReadStatistics(v1::Unit {}),
            Permission::AdministerCapabilities(v1::Unit {}),
        ],
        Vec::new(),
    )
    .await
}

async fn bootstrap_capability(
    client: &mut RiffDbClient,
    scratch: &Path,
    principal: &str,
    audience: &str,
    permissions: Vec<v1::capability_permission::Permission>,
    field_visibility: Vec<v1::EntityFieldVisibility>,
) -> Operator {
    let path = scratch.join("bootstrap.credential");
    let generated = generate_bootstrap_credential(1_700_000_000_000, &SystemEntropy).unwrap();
    protected(&path, generated.render_document().expose_secret());
    drop(generated);
    let credential: RetainedBootstrapCredential = load_bootstrap_credential_file(&path).unwrap();
    let token = std::str::from_utf8(credential.token().expose_secret())
        .unwrap()
        .to_owned();
    let request = v1::CreateCapabilityRequest {
        request_id: request_id(),
        mode: v1::CapabilityCreateMode::Bootstrap as i32,
        capability_id: credential.capability_id().into_bytes().to_vec(),
        principal_id: principal.to_owned(),
        actor_kind: v1::ActorKind::Human as i32,
        requested_lifetime_seconds: 3_600,
        audiences: vec![audience.to_owned()],
        grant: Some(v1::CapabilityGrant {
            tenant_scope: Some(v1::TenantScope {
                scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
            }),
            partition_scope: Some(v1::PartitionScope {
                scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
            }),
            permissions: permissions
                .into_iter()
                .map(|permission| v1::CapabilityPermission {
                    permission: Some(permission),
                })
                .collect(),
            field_visibility,
            max_scan_rows: 100,
            approval_required: Vec::new(),
            row_policy: None,
            export: None,
            reimport: None,
            vector_inspection: None,
        }),
    };
    let bootstrap = BootstrapCallMetadata::new(TransportBootstrapCredential::new(&token).unwrap());
    client
        .create_bootstrap_capability(request, &bootstrap)
        .await
        .expect("bootstrap the first capability");
    let metadata = CallMetadata::authenticated(BearerCredential::new(&token).unwrap());
    Operator { metadata, token }
}

/// Commits one budget and `allocations` allocations against it.
pub(crate) async fn commit_workload(
    client: &mut RiffDbClient,
    operator: &Operator,
    first: usize,
    allocations: usize,
) {
    let once = AttemptBudget::new(1).unwrap();
    if first == 0 {
        client
            .execute_with_retry(
                &CreateBudget {
                    idempotency_key: "intake-create".to_owned(),
                    organization_id: ORGANIZATION_ID,
                    fiscal_year: FISCAL_YEAR,
                    approved_amount: Amount::from_minor_units(APPROVED_MINOR_UNITS).unwrap(),
                }
                .idempotent_command()
                .unwrap(),
                once,
                &operator.metadata,
            )
            .await
            .expect("create the budget");
    }
    for index in first..first + allocations {
        let mut matter = [0x22_u8; 16];
        matter[..8].copy_from_slice(&(index as u64).to_be_bytes());
        client
            .execute_with_retry(
                &AllocateBudget {
                    idempotency_key: format!("intake-allocate-{index}"),
                    organization_id: ORGANIZATION_ID,
                    fiscal_year: FISCAL_YEAR,
                    matter_id: matter,
                    amount: Amount::from_minor_units(1).unwrap(),
                }
                .idempotent_command()
                .unwrap(),
                once,
                &operator.metadata,
            )
            .await
            .expect("allocate against the budget");
    }
}

/// What a binary serves from a store: the budget entity and every
/// `BudgetAllocated` event, each in its complete debug rendering.
#[derive(Debug, Eq, PartialEq)]
pub(crate) struct Served {
    pub(crate) entity: String,
    pub(crate) events: Vec<String>,
}

/// Reads what `client` serves of the workload.
pub(crate) async fn served(client: &mut RiffDbClient, operator: &Operator) -> Served {
    let mut key = EntityKeyBuilder::new(EntityTypeId::new(1).unwrap());
    key.push_uuid(&ORGANIZATION_ID).unwrap();
    key.push_i64(FISCAL_YEAR).unwrap();
    let entity = client
        .get_entity(
            v1::GetEntityRequest {
                request_id: request_id(),
                contract: Some(v1::ContractSelection {
                    selection: Some(v1::contract_selection::Selection::Active(v1::Unit {})),
                }),
                entity_type_id: 1,
                entity_key: key.finish().unwrap().into_bytes(),
                fields: Some(v1::FieldSelection {
                    field_ids: vec![1, 3, 5],
                }),
            },
            &operator.metadata,
        )
        .await
        .expect("read the budget");
    let Some(v1::get_entity_response::Result::Found(entity)) = entity.result else {
        panic!("the budget is served");
    };
    let mut events = Vec::new();
    let mut after = None;
    loop {
        let page = client
            .replay_events(
                v1::ReplayEventsRequest {
                    request_id: request_id(),
                    selection: Some(v1::EventSelection {
                        event_name: "BudgetAllocated".to_owned(),
                        partition: vec![v1::EventPartitionComponent {
                            name: "organization_id".to_owned(),
                            value: Some(v1::Value {
                                kind: Some(v1::value::Kind::UuidValue(ORGANIZATION_ID.to_vec())),
                            }),
                        }],
                        selected_fields: vec!["matter_id".to_owned(), "amount".to_owned()],
                    }),
                    after_event_id: after,
                    page: Some(v1::PageRequest {
                        limit: Some(10),
                        cursor: None,
                    }),
                    observed_history_incarnation: 0,
                },
                &operator.metadata,
            )
            .await
            .expect("replay the allocations");
        let page = page.page.expect("replay serves a page");
        let count = page.items.len();
        for event in &page.items {
            after.clone_from(&event.event_id);
            events.push(format!("{event:?}"));
        }
        if count < 10 {
            break;
        }
    }
    Served {
        entity: format!("{entity:?}"),
        events,
    }
}

/// The organization and fiscal year of the workload's one budget, which
/// partition its `BudgetAllocated` events.
pub(crate) const fn workload_budget() -> ([u8; 16], i64) {
    (ORGANIZATION_ID, FISCAL_YEAR)
}

/// As [`bootstrap`], and returns the descriptor of the budget contract it
/// deployed, which a reactive module publication selects.
pub(crate) async fn bootstrap_with_descriptor(
    client: &mut RiffDbClient,
    scratch: &Path,
) -> (Operator, v1::ContractDescriptor) {
    use v1::capability_permission::Permission;
    let scoped = |stable_id| v1::LineageScopedStableId {
        contract_lineage: CONTRACT_LINEAGE.to_owned(),
        stable_id,
    };
    let operator = bootstrap_capability(
        client,
        scratch,
        "conversion-intake-operator",
        "replication-process-test",
        vec![
            Permission::DeployContract(v1::Unit {}),
            Permission::InvokeCommand(scoped(1)),
            Permission::InvokeCommand(scoped(2)),
            Permission::ReadEntity(scoped(1)),
            Permission::ReadCommit(v1::Unit {}),
            Permission::ReadHealth(v1::Unit {}),
            Permission::AdministerCapabilities(v1::Unit {}),
        ],
        vec![v1::EntityFieldVisibility {
            contract_lineage: CONTRACT_LINEAGE.to_owned(),
            entity_type_id: 1,
            field_ids: vec![1, 2, 3, 4, 5],
            secret_field_ids: Vec::new(),
        }],
    )
    .await;
    let deployed = client
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: request_id(),
                source: BUDGET_CONTRACT.to_owned(),
                expected_active_version: None,
                expected_active_bundle_hash: Vec::new(),
                expected_candidate_bundle_hash: Vec::new(),
                retire_serving_versions_before: None,
            },
            &operator.metadata,
        )
        .await
        .expect("deploy the budget contract");
    let Some(v1::deploy_contract_response::Result::Activated(descriptor)) = deployed.result else {
        panic!("the budget contract activates: {deployed:?}");
    };
    (operator, descriptor)
}
