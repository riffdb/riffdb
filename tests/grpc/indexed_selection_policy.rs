// req: RAP-006, RAP-007, RAP-011
#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Real-daemon gRPC proofs for `ADR-0425` (`OBL-0425-1`, `OBL-0425-2`,
//! `OBL-0425-3`, `OBL-0425-4`, `OBL-0425-6`) under production durability
//! (`CoordinatorDurability::Group`).

use std::error::Error;
use std::fs::{self, OpenOptions};
use std::io::Write as _;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use riffdb_auth::bootstrap_secret::{
    SystemEntropy, generate_bootstrap_credential, load_bootstrap_credential_file,
};
use riffdb_client_rust::{
    ApplicationClientError, ApplicationCommand, ApplicationCommandResult, ApplicationErrorCode,
    ApplicationUuid, ApplicationValue, AttemptBudget, BearerCredential, BootstrapCallMetadata,
    BootstrapCredential as TransportBootstrapCredential, CallMetadata, ClientError, RiffDbClient,
    StableApplicationClient, generate_capability_id, generate_request_id, v1,
};
use riffdb_contract_compiler::compile_contract_source;
use riffdb_errors::{PublicError, PublicErrorDetails, PublicErrorKind};
use riffdb_testkit_server::process::{ChildProcessController, ChildProcessSpec};
use riffdb_types::{CanonicalValue, ExecutionLimitResource};
use tonic::transport::Endpoint;

const CHILD_MODE: &str = "RIFFDB_INDEXED_SELECTION_POLICY_CHILD";
const PROBE_LOG_ENV: &str = "RIFFDB_INDEXED_SELECTION_POLICY_PROBE_LOG";
const READY_PREFIX: &str = "riffdbd-ready-v1\t";
const START_TIMEOUT: Duration = Duration::from_secs(30);
const STOP_TIMEOUT: Duration = Duration::from_secs(30);
const RPC_TIMEOUT: Duration = Duration::from_secs(15);
const ENVIRONMENT: &str = "indexed-selection-policy-test";
const AUDIENCE: &str = "riffdb-indexed-selection-policy";
const BOOTSTRAP_UNIX_MILLISECONDS: u64 = 1_700_000_000_000;
const CAPABILITY_KEYS: &[u8] = b"riffdb-capability-digest-keys-v1\n1:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n";
const IDEMPOTENCY_KEYS: &[u8] = b"riffdb-idempotency-digest-keys-v1\n1:202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f\n";

const OWNER_PRINCIPAL: &str = "018f0000-0000-7000-8000-000000000201";
const OUTSIDER_PRINCIPAL: &str = "018f0000-0000-7000-8000-000000000202";
const ORG_BYTES: [u8; 16] = [0x61; 16];
const POOL_BYTES: [u8; 16] = [0x62; 16];

const CONTRACT_SOURCE: &str = r#"
contract IndexedSelectionPolicy version 1 {
  entity FirstSlot {
    key (org_id: uuid, pool_id: uuid, slot_id: uuid)
    field owner_id: uuid
    field available: bool
    field listed: bool
    field secret: string<64>
    field holder_id: uuid
    index by_available (org_id, pool_id, available, slot_id)
  }

  aggregate FirstSlots {
    root FirstSlot
    partition_by org_id
    conflict_key (org_id, pool_id)
  }

  row policy FirstSlotAccess on FirstSlot {
    allow read when owner_id == principal.id || listed == true
    allow create when owner_id == principal.id
    allow update when owner_id == principal.id
  }

  entity AnySlot {
    key (org_id: uuid, pool_id: uuid, slot_id: uuid)
    field owner_id: uuid
    field available: bool
    field listed: bool
    field secret: string<64>
    field holder_id: uuid
    index by_available (org_id, pool_id, available, slot_id)
  }

  aggregate AnySlots {
    root AnySlot
    partition_by org_id
    conflict_key (org_id, pool_id, slot_id)
  }

  row policy AnySlotAccess on AnySlot {
    allow read when owner_id == principal.id || listed == true
    allow create when owner_id == principal.id
    allow update when owner_id == principal.id
  }

  bulk command SeedFirstSlots {
    input request_key: string<128>
    input org_id: uuid
    input pool_id: uuid
    input slot_ids: list<uuid, 1..200>
    input owner_id: uuid
    input listed: bool
    input secret: string<64>
    idempotency_key request_key
    for slot_id in slot_ids {
      create FirstSlot(org_id, pool_id, slot_id) as slot else DuplicateFirstSlot {}
      set slot.owner_id = owner_id
      set slot.available = true
      set slot.listed = listed
      set slot.secret = secret
      set slot.holder_id = owner_id
    }
    return SeededFirst {}
  }

  bulk command SeedAnySlots {
    input request_key: string<128>
    input org_id: uuid
    input pool_id: uuid
    input slot_ids: list<uuid, 1..200>
    input owner_id: uuid
    input listed: bool
    input secret: string<64>
    idempotency_key request_key
    for slot_id in slot_ids {
      create AnySlot(org_id, pool_id, slot_id) as slot else DuplicateAnySlot {}
      set slot.owner_id = owner_id
      set slot.available = true
      set slot.listed = listed
      set slot.secret = secret
      set slot.holder_id = owner_id
    }
    return SeededAny {}
  }

  command AllocateFirst {
    input request_key: string<128>
    input org_id: uuid
    input pool_id: uuid
    input holder_id: uuid
    idempotency_key request_key
    mutate first FirstSlot.by_available(org_id, pool_id, true) as slot else NoCapacity {}
    require free: slot.available else NoCapacity {}
    set slot.available = false checked_by free
    set slot.holder_id = holder_id checked_by free
    return Allocated { slot_id: slot.slot_id, secret: slot.secret }
  }

  command TransferFirstOwner {
    input request_key: string<128>
    input org_id: uuid
    input pool_id: uuid
    input new_owner_id: uuid
    idempotency_key request_key
    mutate first FirstSlot.by_available(org_id, pool_id, true) as slot else NoCapacity {}
    require free: slot.available else NoCapacity {}
    set slot.owner_id = new_owner_id checked_by free
    return Transferred { slot_id: slot.slot_id }
  }

  command AllocateAny {
    input request_key: string<128>
    input org_id: uuid
    input pool_id: uuid
    input holder_id: uuid
    idempotency_key request_key
    mutate any AnySlot.by_available(org_id, pool_id, true) as slot else NoCapacity {}
    require free: slot.available else NoCapacity {}
    set slot.available = false checked_by free
    set slot.holder_id = holder_id checked_by free
    return Allocated { slot_id: slot.slot_id, secret: slot.secret }
  }

  command PeekFirstSlot {
    input org_id: uuid
    input pool_id: uuid
    input slot_id: uuid
    read FirstSlot(org_id, pool_id, slot_id) as slot else Missing {}
    return Seen { available: slot.available, holder_id: slot.holder_id, secret: slot.secret }
  }

  command PeekAnySlot {
    input org_id: uuid
    input pool_id: uuid
    input slot_id: uuid
    read AnySlot(org_id, pool_id, slot_id) as slot else Missing {}
    return Seen { available: slot.available, holder_id: slot.holder_id, secret: slot.secret }
  }
}
"#;

static NEXT_ROOT: AtomicU64 = AtomicU64::new(1);

type TestResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

fn slot_uuid_bytes(ordinal: u16) -> [u8; 16] {
    let mut bytes = [0u8; 16];
    bytes[0] = 0x01;
    bytes[1] = 0x8f;
    bytes[6] = 0x70;
    bytes[8] = 0x80;
    let be = ordinal.to_be_bytes();
    bytes[14] = be[0];
    bytes[15] = be[1];
    bytes
}

fn slot_uuid(ordinal: u16) -> ApplicationUuid {
    ApplicationUuid::from_bytes(slot_uuid_bytes(ordinal))
}

fn hex_encode(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

fn install_child_probe_if_configured() {
    let Some(log_path) = std::env::var_os(PROBE_LOG_ENV).map(PathBuf::from) else {
        return;
    };
    let bundle = compile_contract_source(CONTRACT_SOURCE).expect("compile contract");
    let allocate_any_id = bundle
        .commands()
        .iter()
        .find(|cmd| cmd.name() == "AllocateAny")
        .expect("AllocateAny command")
        .command_id();
    let held_keys: Vec<Vec<CanonicalValue>> = (1u16..=16)
        .map(|ordinal| {
            vec![
                CanonicalValue::Uuid(ORG_BYTES),
                CanonicalValue::Uuid(POOL_BYTES),
                CanonicalValue::Uuid(slot_uuid_bytes(ordinal)),
            ]
        })
        .collect();
    riffdb_commit::install_mutate_any_acquisition_probe_for_test(
        allocate_any_id,
        held_keys,
        Box::new(move |_command_id, key_bytes| {
            if let Ok(mut file) = OpenOptions::new().create(true).append(true).open(&log_path) {
                let _ = writeln!(file, "{}", hex_encode(key_bytes));
            }
        }),
    );
}

fn main() -> ExitCode {
    if std::env::var_os(CHILD_MODE).is_some() {
        install_child_probe_if_configured();
        return riffdb_server::riffdbd_main();
    }

    let args: Vec<String> = std::env::args().skip(1).collect();
    let list_only = args.iter().any(|arg| arg == "--list");
    let ignored_only = args.iter().any(|arg| arg == "--ignored");
    let exact = args.iter().any(|arg| arg == "--exact");
    let filter = args
        .iter()
        .find(|arg| !arg.starts_with('-') && *arg != "terse")
        .cloned();

    let names = [
        "mutate_first_passes_over_a_hidden_candidate_as_if_it_were_absent",
        "a_prefix_of_only_hidden_candidates_answers_as_an_empty_prefix",
        "the_selection_inspection_ceiling_refuses_without_a_count",
        "mutate_any_never_acquires_or_reports_a_hidden_candidate",
        "mutate_any_refuses_the_ceiling_even_after_a_visible_candidate",
        "a_readable_candidate_the_principal_may_not_update_is_passed_over",
    ];

    if list_only {
        if !ignored_only {
            for name in names {
                let matches = match (&filter, exact) {
                    (None, _) => true,
                    (Some(pattern), true) => name == pattern,
                    (Some(pattern), false) => name.contains(pattern.as_str()),
                };
                if matches {
                    println!("{name}: test");
                }
            }
        }
        return ExitCode::SUCCESS;
    }

    if ignored_only {
        println!("running 0 tests\n\ntest result: ok. 0 passed; 0 failed; 0 ignored\n");
        return ExitCode::SUCCESS;
    }

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("runtime initialization failed: {error}");
            return ExitCode::FAILURE;
        }
    };

    let selected: Vec<&str> = names
        .into_iter()
        .filter(|name| match (&filter, exact) {
            (None, _) => true,
            (Some(pattern), true) => name == pattern,
            (Some(pattern), false) => name.contains(pattern.as_str()),
        })
        .collect();

    println!("running {} tests", selected.len());
    let mut failed = Vec::new();
    for name in &selected {
        let result = runtime.block_on(async {
            match *name {
                "mutate_first_passes_over_a_hidden_candidate_as_if_it_were_absent" => {
                    mutate_first_passes_over_a_hidden_candidate_as_if_it_were_absent().await
                }
                "a_prefix_of_only_hidden_candidates_answers_as_an_empty_prefix" => {
                    a_prefix_of_only_hidden_candidates_answers_as_an_empty_prefix().await
                }
                "the_selection_inspection_ceiling_refuses_without_a_count" => {
                    the_selection_inspection_ceiling_refuses_without_a_count().await
                }
                "mutate_any_never_acquires_or_reports_a_hidden_candidate" => {
                    mutate_any_never_acquires_or_reports_a_hidden_candidate().await
                }
                "mutate_any_refuses_the_ceiling_even_after_a_visible_candidate" => {
                    mutate_any_refuses_the_ceiling_even_after_a_visible_candidate().await
                }
                "a_readable_candidate_the_principal_may_not_update_is_passed_over" => {
                    a_readable_candidate_the_principal_may_not_update_is_passed_over().await
                }
                _ => unreachable!(),
            }
        });
        match result {
            Ok(()) => println!("test {name} ... ok"),
            Err(error) => {
                println!("test {name} ... FAILED");
                eprintln!("--- {name} failure ---\n{error}");
                failed.push(*name);
            }
        }
    }

    if failed.is_empty() {
        println!(
            "\ntest result: ok. {} passed; 0 failed; 0 ignored\n",
            selected.len()
        );
        ExitCode::SUCCESS
    } else {
        eprintln!(
            "\ntest result: FAILED. {} passed; {} failed; 0 ignored\n",
            selected.len() - failed.len(),
            failed.len()
        );
        ExitCode::FAILURE
    }
}

struct TestRoot(PathBuf);

impl TestRoot {
    fn new(label: &str) -> TestResult<Self> {
        let base = std::env::var_os("RIFFDB_TEST_SCRATCH_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir);
        let dir = base.join(format!(
            "riffdb-wp1023-{label}-{}-{}",
            std::process::id(),
            NEXT_ROOT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&dir)?;
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))?;
        Ok(Self(dir))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TestRoot {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn write_protected_file(path: &Path, bytes: &[u8]) -> TestResult<()> {
    fs::write(path, bytes)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    Ok(())
}

fn fresh_request_id_bytes() -> TestResult<Vec<u8>> {
    Ok(generate_request_id()?.as_bytes().to_vec())
}

fn one_attempt() -> AttemptBudget {
    AttemptBudget::new(1).expect("valid attempt budget")
}

struct SelectionFixture {
    _root: TestRoot,
    process: ChildProcessController,
    client: RiffDbClient,
    stable: StableApplicationClient,
    bundle: riffdb_contract_ir::ContractBundle,
    admin: CallMetadata,
    inspector: CallMetadata,
    owner: CallMetadata,
    outsider: CallMetadata,
    probe_log: Option<PathBuf>,
}

impl SelectionFixture {
    async fn boot(label: &str, with_probe: bool) -> TestResult<Self> {
        use v1::capability_permission::Permission;

        let root = TestRoot::new(label)?;
        let database_path = root.path().join("riffdb.redb");
        let backups_path = root.path().join("backups");
        let projections_path = root.path().join("projections");
        fs::create_dir_all(&backups_path)?;
        fs::set_permissions(&backups_path, fs::Permissions::from_mode(0o700))?;
        fs::create_dir_all(&projections_path)?;
        fs::set_permissions(&projections_path, fs::Permissions::from_mode(0o700))?;

        let capability_keys = root.path().join("capability.keys");
        let idempotency_keys = root.path().join("idempotency.keys");
        let bootstrap_path = root.path().join("bootstrap.credential");
        write_protected_file(&capability_keys, CAPABILITY_KEYS)?;
        write_protected_file(&idempotency_keys, IDEMPOTENCY_KEYS)?;
        let generated = generate_bootstrap_credential(BOOTSTRAP_UNIX_MILLISECONDS, &SystemEntropy)?;
        write_protected_file(&bootstrap_path, generated.render_document().expose_secret())?;
        let bootstrap = load_bootstrap_credential_file(&bootstrap_path)?;
        let token_text = std::str::from_utf8(bootstrap.token().expose_secret())?;
        let admin = CallMetadata::authenticated(BearerCredential::new(token_text)?);
        let bootstrap_meta =
            BootstrapCallMetadata::new(TransportBootstrapCredential::new(token_text)?);

        let probe_log = with_probe.then(|| root.path().join("mutate-any-probe.log"));
        let mut spec = ChildProcessSpec::new(std::env::current_exe()?)?
            .env(CHILD_MODE, "1")?
            .arg("--database")?
            .arg(database_path.as_os_str())?
            .arg("--listen")?
            .arg("127.0.0.1:0")?
            .arg("--environment")?
            .arg(ENVIRONMENT)?
            .arg("--audience")?
            .arg(AUDIENCE)?
            .arg("--backup-root")?
            .arg(backups_path.as_os_str())?
            .arg("--projections-root")?
            .arg(projections_path.as_os_str())?
            .arg("--capability-keys")?
            .arg(capability_keys.as_os_str())?
            .arg("--idempotency-keys")?
            .arg(idempotency_keys.as_os_str())?;
        if let Some(log) = &probe_log {
            spec = spec.env(PROBE_LOG_ENV, log.as_os_str())?;
        }

        let process = ChildProcessController::spawn(&spec)?;
        let readiness = process.wait_for_readiness(READY_PREFIX, START_TIMEOUT)?;
        let address: SocketAddr = readiness
            .strip_prefix(READY_PREFIX)
            .ok_or("missing readiness prefix")?
            .trim()
            .parse()?;

        let endpoint = Endpoint::from_shared(format!("http://{address}"))?
            .connect_timeout(RPC_TIMEOUT)
            .timeout(RPC_TIMEOUT);
        let channel = endpoint.clone().connect().await?;
        let mut client = RiffDbClient::from_channel(channel);
        let stable = StableApplicationClient::connect(endpoint).await?;

        let bundle = compile_contract_source(CONTRACT_SOURCE)?;
        let lineage = bundle.lineage().as_str().to_owned();
        let mut command_ids: Vec<u32> = bundle
            .commands()
            .iter()
            .map(|cmd| cmd.command_id().get())
            .collect();
        command_ids.sort_unstable();

        let mut admin_permissions = vec![v1::CapabilityPermission {
            permission: Some(Permission::ReadContract(v1::Unit {})),
        }];
        for stable_id in &command_ids {
            admin_permissions.push(v1::CapabilityPermission {
                permission: Some(Permission::ExplainCommand(v1::LineageScopedStableId {
                    contract_lineage: lineage.clone(),
                    stable_id: *stable_id,
                })),
            });
        }
        admin_permissions.push(v1::CapabilityPermission {
            permission: Some(Permission::DeployContract(v1::Unit {})),
        });
        for stable_id in &command_ids {
            admin_permissions.push(v1::CapabilityPermission {
                permission: Some(Permission::InvokeCommand(v1::LineageScopedStableId {
                    contract_lineage: lineage.clone(),
                    stable_id: *stable_id,
                })),
            });
        }
        admin_permissions.push(v1::CapabilityPermission {
            permission: Some(Permission::ReadCommit(v1::Unit {})),
        });
        admin_permissions.push(v1::CapabilityPermission {
            permission: Some(Permission::ScanCommits(v1::Unit {})),
        });
        admin_permissions.push(v1::CapabilityPermission {
            permission: Some(Permission::ReadProvenance(v1::Unit {})),
        });
        admin_permissions.push(v1::CapabilityPermission {
            permission: Some(Permission::AdministerCapabilities(v1::Unit {})),
        });

        client
            .create_bootstrap_capability(
                v1::CreateCapabilityRequest {
                    rotates_capability_id: None,
                    request_id: fresh_request_id_bytes()?,
                    mode: v1::CapabilityCreateMode::Bootstrap as i32,
                    capability_id: bootstrap.capability_id().into_bytes().to_vec(),
                    principal_id: "selection-policy-maintainer".to_owned(),
                    actor_kind: v1::ActorKind::Human as i32,
                    requested_lifetime_seconds: 3600,
                    audiences: vec![AUDIENCE.to_owned()],
                    grant: Some(v1::CapabilityGrant {
                        tenant_scope: Some(v1::TenantScope {
                            scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                        }),
                        partition_scope: Some(v1::PartitionScope {
                            scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                        }),
                        permissions: admin_permissions,
                        max_scan_rows: 100,
                        ..Default::default()
                    }),
                },
                &bootstrap_meta,
            )
            .await?;

        let deployed = client
            .deploy_contract(
                v1::DeployContractRequest {
                    request_id: fresh_request_id_bytes()?,
                    source: CONTRACT_SOURCE.to_owned(),
                    ..Default::default()
                },
                &admin,
            )
            .await?;
        assert!(matches!(
            deployed.result,
            Some(v1::deploy_contract_response::Result::Activated(_))
        ));

        let inspector = issue_inspector_capability(&mut client, &admin, &bundle).await?;
        let owner =
            issue_principal_capability(&mut client, &admin, &bundle, OWNER_PRINCIPAL).await?;
        let outsider =
            issue_principal_capability(&mut client, &admin, &bundle, OUTSIDER_PRINCIPAL).await?;

        Ok(Self {
            _root: root,
            process,
            client,
            stable,
            bundle,
            admin,
            inspector,
            owner,
            outsider,
            probe_log,
        })
    }

    async fn shutdown(mut self) -> TestResult<()> {
        let _ = self.process.shutdown_cleanly(b"shutdown\n", STOP_TIMEOUT)?;
        Ok(())
    }

    async fn run(
        &mut self,
        capability: &CallMetadata,
        name: &str,
        inputs: Vec<(&str, ApplicationValue)>,
    ) -> TestResult<Result<ApplicationCommandResult, ApplicationClientError>> {
        Ok(self
            .stable
            .execute_command(
                ApplicationCommand::new(
                    name,
                    Some(1),
                    inputs.into_iter().map(|(k, v)| (k.to_owned(), v)).collect(),
                )?,
                one_attempt(),
                capability,
            )
            .await)
    }

    async fn seed_slots(
        &mut self,
        capability: &CallMetadata,
        principal_text: &str,
        bulk_command: &str,
        key_prefix: &str,
        slots: &[(u16, bool, &str)],
    ) -> TestResult<()> {
        let owner_uuid = ApplicationUuid::from_text(principal_text)?;
        let mut idx = 0usize;
        while idx < slots.len() {
            let (_, listed, secret) = slots[idx];
            let mut batch_ids = Vec::new();
            while idx < slots.len()
                && slots[idx].1 == listed
                && slots[idx].2 == secret
                && batch_ids.len() < 200
            {
                batch_ids.push(ApplicationValue::Uuid(slot_uuid(slots[idx].0)));
                idx += 1;
            }
            let seeded = self
                .run(
                    capability,
                    bulk_command,
                    vec![
                        (
                            "request_key",
                            ApplicationValue::String(format!("{key_prefix}-{idx}")),
                        ),
                        (
                            "org_id",
                            ApplicationValue::Uuid(ApplicationUuid::from_bytes(ORG_BYTES)),
                        ),
                        (
                            "pool_id",
                            ApplicationValue::Uuid(ApplicationUuid::from_bytes(POOL_BYTES)),
                        ),
                        ("slot_ids", ApplicationValue::List(batch_ids)),
                        ("owner_id", ApplicationValue::Uuid(owner_uuid.clone())),
                        ("listed", ApplicationValue::Bool(listed)),
                        ("secret", ApplicationValue::String(secret.to_owned())),
                    ],
                )
                .await??;
            assert!(
                matches!(seeded.outcome.as_deref(), Some("SeededFirst" | "SeededAny")),
                "unexpected seed outcome: {:?}",
                seeded.outcome
            );
        }
        Ok(())
    }

    async fn allocate(
        &mut self,
        capability: &CallMetadata,
        principal_text: &str,
        command: &str,
        request_key: &str,
    ) -> TestResult<Result<ApplicationCommandResult, ApplicationClientError>> {
        let holder = ApplicationUuid::from_text(principal_text)?;
        self.run(
            capability,
            command,
            vec![
                (
                    "request_key",
                    ApplicationValue::String(request_key.to_owned()),
                ),
                (
                    "org_id",
                    ApplicationValue::Uuid(ApplicationUuid::from_bytes(ORG_BYTES)),
                ),
                (
                    "pool_id",
                    ApplicationValue::Uuid(ApplicationUuid::from_bytes(POOL_BYTES)),
                ),
                ("holder_id", ApplicationValue::Uuid(holder)),
            ],
        )
        .await
    }

    async fn stored_outcome(
        &mut self,
        capability: &CallMetadata,
        command_name: &str,
        key: &str,
    ) -> Result<Option<v1::ExecuteCommandResponse>, ClientError> {
        let response = self
            .client
            .get_outcome(
                v1::GetOutcomeRequest {
                    request_id: fresh_request_id_bytes().expect("request id"),
                    contract_lineage: self.bundle.lineage().as_str().to_owned(),
                    command_name: command_name.to_owned(),
                    idempotency_key: key.to_owned(),
                    outcome_uri: None,
                },
                capability,
            )
            .await?;
        Ok(match response.result {
            Some(v1::get_outcome_response::Result::Found(found)) => Some(found),
            Some(v1::get_outcome_response::Result::NotFound(_)) | None => None,
        })
    }

    async fn commit_at(&mut self, sequence: u64) -> TestResult<v1::Commit> {
        let response = self
            .client
            .get_commit(
                v1::GetCommitRequest {
                    request_id: fresh_request_id_bytes()?,
                    commit_sequence: sequence,
                    observed_history_incarnation: None,
                },
                &self.inspector,
            )
            .await?;
        match response.result {
            Some(v1::get_commit_response::Result::Found(commit)) => Ok(commit),
            other => Err(format!("expected commit {sequence}, got {other:?}").into()),
        }
    }

    async fn commit_count(&mut self) -> TestResult<usize> {
        let response = self
            .client
            .scan_commits(
                v1::ScanCommitsRequest {
                    request_id: fresh_request_id_bytes()?,
                    page: Some(v1::PageRequest {
                        limit: Some(100),
                        cursor: None,
                    }),
                    observed_history_incarnation: None,
                },
                &self.inspector,
            )
            .await?;
        Ok(response.page.map_or(0, |page| page.items.len()))
    }

    async fn provenance_at(&mut self, sequence: u64) -> TestResult<v1::Provenance> {
        let response = self
            .client
            .trace_provenance(
                v1::TraceProvenanceRequest {
                    request_id: fresh_request_id_bytes()?,
                    selector: Some(v1::ProvenanceSelection {
                        selection: Some(v1::provenance_selection::Selection::CommitSequence(
                            sequence,
                        )),
                    }),
                },
                &self.inspector,
            )
            .await?;
        match response.result {
            Some(v1::trace_provenance_response::Result::Found(prov)) => Ok(prov),
            other => Err(format!("expected provenance at {sequence}, got {other:?}").into()),
        }
    }

    async fn explain(&mut self, command_name: &str) -> TestResult<String> {
        let response = self
            .client
            .explain_command(
                v1::ExplainCommandRequest {
                    request_id: fresh_request_id_bytes()?,
                    contract: Some(v1::ContractSelection {
                        selection: Some(v1::contract_selection::Selection::Active(v1::Unit {})),
                    }),
                    command_name: command_name.to_owned(),
                },
                &self.admin,
            )
            .await?;
        match response.result {
            Some(v1::explain_command_response::Result::Found(found)) => Ok(found
                .explanation
                .ok_or("missing CommandExplain")?
                .rendered_text),
            other => Err(format!("expected explain for {command_name}, got {other:?}").into()),
        }
    }
}

async fn issue_inspector_capability(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    bundle: &riffdb_contract_ir::ContractBundle,
) -> TestResult<CallMetadata> {
    use v1::capability_permission::Permission;
    let lineage = bundle.lineage().as_str().to_owned();
    let mut command_ids: Vec<u32> = bundle
        .commands()
        .iter()
        .map(|cmd| cmd.command_id().get())
        .collect();
    command_ids.sort_unstable();
    let mut permissions = command_ids
        .into_iter()
        .map(|stable_id| v1::CapabilityPermission {
            permission: Some(Permission::ExplainCommand(v1::LineageScopedStableId {
                contract_lineage: lineage.clone(),
                stable_id,
            })),
        })
        .collect::<Vec<_>>();
    permissions.extend([
        v1::CapabilityPermission {
            permission: Some(Permission::ReadCommit(v1::Unit {})),
        },
        v1::CapabilityPermission {
            permission: Some(Permission::ScanCommits(v1::Unit {})),
        },
        v1::CapabilityPermission {
            permission: Some(Permission::ReadProvenance(v1::Unit {})),
        },
    ]);
    let created = client
        .create_capability(
            v1::CreateCapabilityRequest {
                rotates_capability_id: None,
                request_id: fresh_request_id_bytes()?,
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: generate_capability_id()?.as_bytes().to_vec(),
                principal_id: "selection-policy-inspector".to_owned(),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: 3600,
                audiences: vec![AUDIENCE.to_owned()],
                grant: Some(v1::CapabilityGrant {
                    tenant_scope: Some(v1::TenantScope {
                        scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                    }),
                    partition_scope: Some(v1::PartitionScope {
                        scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                    }),
                    permissions,
                    max_scan_rows: 100,
                    ..Default::default()
                }),
            },
            admin,
        )
        .await?;
    normal_capability_metadata(created)
}

async fn issue_principal_capability(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    bundle: &riffdb_contract_ir::ContractBundle,
    principal_id: &str,
) -> TestResult<CallMetadata> {
    use v1::capability_permission::Permission;
    let lineage = bundle.lineage().as_str().to_owned();
    let role = vec![0x63; 32];
    let field_visibility = bundle
        .schema()
        .entities()
        .iter()
        .map(|entity| {
            let mut field_ids: Vec<u32> = entity
                .record()
                .fields()
                .iter()
                .map(|f| f.id().get())
                .collect();
            field_ids.sort_unstable();
            v1::EntityFieldVisibility {
                contract_lineage: lineage.clone(),
                entity_type_id: entity.id().get(),
                field_ids,
                secret_field_ids: vec![],
            }
        })
        .collect();
    let mut command_ids: Vec<u32> = bundle
        .commands()
        .iter()
        .map(|cmd| cmd.command_id().get())
        .collect();
    command_ids.sort_unstable();
    let mut permissions: Vec<v1::CapabilityPermission> = command_ids
        .into_iter()
        .map(|stable_id| v1::CapabilityPermission {
            permission: Some(Permission::InvokeCommand(v1::LineageScopedStableId {
                contract_lineage: lineage.clone(),
                stable_id,
            })),
        })
        .collect();
    permissions.push(v1::CapabilityPermission {
        permission: Some(Permission::ApplicationRoleIdentity(role.clone())),
    });

    let all_ops = vec![
        v1::CapabilityRowPolicyOperation::Read as i32,
        v1::CapabilityRowPolicyOperation::Create as i32,
        v1::CapabilityRowPolicyOperation::Update as i32,
    ];
    let mut bindings: Vec<v1::CapabilityRowPolicyBinding> = [
        ("FirstSlot", "FirstSlotAccess"),
        ("AnySlot", "AnySlotAccess"),
    ]
    .into_iter()
    .map(
        |(entity_name, policy_name)| v1::CapabilityRowPolicyBinding {
            contract_lineage: lineage.clone(),
            policy_name: policy_name.to_owned(),
            entity_type_id: bundle
                .schema()
                .entities()
                .iter()
                .find(|e| e.name() == entity_name)
                .expect("entity")
                .id()
                .get(),
            operations: all_ops.clone(),
        },
    )
    .collect();
    bindings.sort_by_key(|b| b.entity_type_id);

    let created = client
        .create_capability(
            v1::CreateCapabilityRequest {
                rotates_capability_id: None,
                request_id: fresh_request_id_bytes()?,
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: generate_capability_id()?.as_bytes().to_vec(),
                principal_id: principal_id.to_owned(),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: 3600,
                audiences: vec![AUDIENCE.to_owned()],
                grant: Some(v1::CapabilityGrant {
                    tenant_scope: Some(v1::TenantScope {
                        scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                    }),
                    partition_scope: Some(v1::PartitionScope {
                        scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                    }),
                    permissions,
                    field_visibility,
                    max_scan_rows: 100,
                    row_policy: Some(v1::CapabilityRowPolicyGrant {
                        application_role_hash: role,
                        principal_facts: vec![],
                        policies: bindings,
                    }),
                    ..Default::default()
                }),
            },
            admin,
        )
        .await?;
    normal_capability_metadata(created)
}

fn normal_capability_metadata(response: v1::CreateCapabilityResponse) -> TestResult<CallMetadata> {
    let Some(v1::create_capability_response::Result::Normal(result)) = response.result else {
        return Err("expected normal capability response".into());
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = result.result else {
        return Err("expected created capability".into());
    };
    Ok(CallMetadata::authenticated(BearerCredential::new(
        &created.token,
    )?))
}

/// Canonical byte fingerprint of a committed command's released response,
/// replay, persisted idempotency outcome, persisted commit record, and
/// provenance record (excluding per-commit sequence/timestamp/request IDs so
/// two fresh daemons compare byte-for-byte on semantic persisted state).
#[derive(Debug, PartialEq)]
struct CommittedSelectionEvidence {
    outcome: Option<String>,
    outcome_value: Option<ApplicationValue>,
    replayed_first: bool,
    replay_outcome: Option<String>,
    replay_value: Option<ApplicationValue>,
    replayed_second: bool,
    stored_outcome_type: String,
    stored_outcome_value: Option<v1::Value>,
    normalized_commit: v1::Commit,
    normalized_provenance: v1::Provenance,
}

async fn capture_committed_evidence(
    fixture: &mut SelectionFixture,
    capability: &CallMetadata,
    principal: &str,
    command: &str,
    request_key: &str,
    forbidden_substrings: &[&str],
    forbidden_key_bytes: &[&[u8]],
) -> TestResult<CommittedSelectionEvidence> {
    let first = fixture
        .allocate(capability, principal, command, request_key)
        .await??;
    let replay = fixture
        .allocate(capability, principal, command, request_key)
        .await??;
    let stored = fixture
        .stored_outcome(capability, command, request_key)
        .await?
        .ok_or("persisted outcome must exist for its owner")?;
    let sequence = first
        .commit_sequence
        .ok_or("committed outcome must carry a commit_sequence")?;
    let commit = fixture.commit_at(sequence).await?;
    let provenance = fixture.provenance_at(sequence).await?;
    let explain = fixture.explain(command).await?;

    assert!(
        explain.contains("policy-filtered=update")
            && explain.contains("policy-inspection-ceiling=256"),
        "protected selector explain must declare policy filter and 256 ceiling: {explain}"
    );

    let rendered_surfaces = [
        ("response", format!("{:?}", first.outcome_value)),
        ("replay", format!("{:?}", replay.outcome_value)),
        ("stored_outcome", format!("{stored:?}")),
        ("commit", format!("{commit:?}")),
        ("provenance", format!("{provenance:?}")),
        ("explain", explain),
    ];
    for (surface, rendered) in &rendered_surfaces {
        for forbidden in forbidden_substrings {
            assert!(
                !rendered.contains(forbidden),
                "{surface} leaked forbidden hidden token {forbidden:?}: {rendered}"
            );
        }
    }
    for affected in commit
        .affected_entities
        .iter()
        .chain(provenance.affected_entities.iter())
    {
        for hidden_bytes in forbidden_key_bytes {
            assert!(
                !affected
                    .entity_key
                    .windows(hidden_bytes.len())
                    .any(|w| w == *hidden_bytes),
                "affected_entities leaked hidden candidate key bytes"
            );
        }
    }

    assert_eq!(Some(stored.outcome_type.as_str()), first.outcome.as_deref());
    let commit_declared = commit
        .outcome
        .as_ref()
        .ok_or("commit carries DeclaredOutcome")?;
    assert_eq!(commit_declared.outcome_name, stored.outcome_type);
    let strip_field_names = |record: &v1::ValueRecord| -> Vec<(Option<u32>, Option<v1::Value>)> {
        record
            .fields
            .iter()
            .map(|field| (field.field_id, field.value.clone()))
            .collect()
    };
    let stored_record = match stored.outcome.as_ref().and_then(|v| v.kind.as_ref()) {
        Some(v1::value::Kind::RecordValue(record)) => Some(strip_field_names(record)),
        _ => None,
    };
    assert_eq!(
        commit_declared.value.as_ref().map(strip_field_names),
        stored_record
    );
    let expected_outcome_id = fixture
        .bundle
        .commands()
        .iter()
        .find(|c| c.name() == command)
        .and_then(|c| {
            c.outcomes()
                .iter()
                .find(|o| o.name() == stored.outcome_type)
        })
        .map(|o| o.id().get())
        .ok_or("declared outcome id")?;
    assert_eq!(provenance.outcome_id, expected_outcome_id);
    assert_eq!(provenance.affected_entities, commit.affected_entities);

    let normalized_commit = v1::Commit {
        commit_sequence: 0,
        admission_request_id: Vec::new(),
        actor: None,
        logical_time: None,
        provenance_uri: String::new(),
        ..commit
    };
    let normalized_provenance = v1::Provenance {
        provenance_id: Vec::new(),
        commit_sequence: 0,
        admission_request_id: Vec::new(),
        actor: None,
        logical_time: None,
        ..provenance
    };

    Ok(CommittedSelectionEvidence {
        outcome: first.outcome,
        outcome_value: first.outcome_value,
        replayed_first: first.replayed,
        replay_outcome: replay.outcome,
        replay_value: replay.outcome_value,
        replayed_second: replay.replayed,
        stored_outcome_type: stored.outcome_type,
        stored_outcome_value: stored.outcome,
        normalized_commit,
        normalized_provenance,
    })
}

/// OBL-0425-1: Through a real riffdbd, an outsider allocating from a pool whose
/// first slot the owner's policy hides gets the second slot, and its outcome,
/// replay and persisted record are byte-identical to the same command against a
/// pool without the hidden slot.
// req: RAP-006, RAP-007, RAP-011
async fn mutate_first_passes_over_a_hidden_candidate_as_if_it_were_absent() -> TestResult<()> {
    const HIDDEN_SECRET: &str = "hidden-slot-one-secret";
    const ADMITTED_SECRET: &str = "admitted-slot-two-secret";

    let mut with_hidden = SelectionFixture::boot("obl-0425-1-with-hidden", false).await?;
    let owner = with_hidden.owner.clone();
    let outsider = with_hidden.outsider.clone();
    with_hidden
        .seed_slots(
            &owner,
            OWNER_PRINCIPAL,
            "SeedFirstSlots",
            "seed-hidden-1",
            &[(1, false, HIDDEN_SECRET)],
        )
        .await?;
    with_hidden
        .seed_slots(
            &outsider,
            OUTSIDER_PRINCIPAL,
            "SeedFirstSlots",
            "seed-admitted-2",
            &[(2, false, ADMITTED_SECRET)],
        )
        .await?;

    let mut without_hidden = SelectionFixture::boot("obl-0425-1-without-hidden", false).await?;
    let outsider_clean = without_hidden.outsider.clone();
    without_hidden
        .seed_slots(
            &outsider_clean,
            OUTSIDER_PRINCIPAL,
            "SeedFirstSlots",
            "seed-admitted-2",
            &[(2, false, ADMITTED_SECRET)],
        )
        .await?;

    let hidden_uuid_str = slot_uuid(1).into_string();
    let hidden_uuid_dbg = format!("{:?}", slot_uuid_bytes(1));
    let hidden_uuid_raw = slot_uuid_bytes(1);
    let actual = capture_committed_evidence(
        &mut with_hidden,
        &outsider,
        OUTSIDER_PRINCIPAL,
        "AllocateFirst",
        "alloc-obl-0425-1",
        &[HIDDEN_SECRET, &hidden_uuid_str, &hidden_uuid_dbg],
        &[&hidden_uuid_raw],
    )
    .await?;
    let expected = capture_committed_evidence(
        &mut without_hidden,
        &outsider_clean,
        OUTSIDER_PRINCIPAL,
        "AllocateFirst",
        "alloc-obl-0425-1",
        &[HIDDEN_SECRET, &hidden_uuid_str, &hidden_uuid_dbg],
        &[&hidden_uuid_raw],
    )
    .await?;

    // Verify the hidden first slot remained unallocated for its owner.
    let owner_peek = with_hidden
        .run(
            &owner,
            "PeekFirstSlot",
            vec![
                (
                    "org_id",
                    ApplicationValue::Uuid(ApplicationUuid::from_bytes(ORG_BYTES)),
                ),
                (
                    "pool_id",
                    ApplicationValue::Uuid(ApplicationUuid::from_bytes(POOL_BYTES)),
                ),
                ("slot_id", ApplicationValue::Uuid(slot_uuid(1))),
            ],
        )
        .await??;
    assert_eq!(owner_peek.outcome.as_deref(), Some("Seen"));
    assert!(
        format!("{:?}", owner_peek.outcome_value).contains("Bool(true)"),
        "hidden slot 1 must remain available: {:?}",
        owner_peek.outcome_value
    );

    // ADR-0425 decision 7 / RAP-010: selecting an admitted slot and mutating its
    // successor state so Update policy denies (`owner_id` transferred to another
    // principal) still refuses with AuthorizationDenied and persists nothing.
    with_hidden
        .seed_slots(
            &outsider,
            OUTSIDER_PRINCIPAL,
            "SeedFirstSlots",
            "seed-admitted-3",
            &[(3, false, "admitted-slot-three-secret")],
        )
        .await?;
    let commits_before_transfer = with_hidden.commit_count().await?;
    let transfer_err = with_hidden
        .run(
            &outsider,
            "TransferFirstOwner",
            vec![
                (
                    "request_key",
                    ApplicationValue::String("transfer-bad-successor".to_owned()),
                ),
                (
                    "org_id",
                    ApplicationValue::Uuid(ApplicationUuid::from_bytes(ORG_BYTES)),
                ),
                (
                    "pool_id",
                    ApplicationValue::Uuid(ApplicationUuid::from_bytes(POOL_BYTES)),
                ),
                (
                    "new_owner_id",
                    ApplicationValue::Uuid(ApplicationUuid::from_text(OWNER_PRINCIPAL)?),
                ),
            ],
        )
        .await?
        .expect_err("mutating successor owner_id outside Update policy must fail");
    let ApplicationClientError::Client(ClientError::Application(app_err)) = transfer_err else {
        return Err(format!("expected Application error, got {transfer_err:?}").into());
    };
    assert_eq!(app_err.code(), ApplicationErrorCode::AuthorizationDenied);
    assert_eq!(
        with_hidden.commit_count().await?,
        commits_before_transfer,
        "denied successor mutation must append no commit"
    );
    assert!(
        with_hidden
            .stored_outcome(&outsider, "TransferFirstOwner", "transfer-bad-successor")
            .await?
            .is_none(),
        "denied successor mutation must persist no idempotency outcome"
    );

    with_hidden.shutdown().await?;
    without_hidden.shutdown().await?;

    assert_eq!(actual.outcome.as_deref(), Some("Allocated"));
    assert!(!actual.replayed_first);
    assert!(actual.replayed_second);
    assert!(
        format!("{:?}", actual.outcome_value).contains(&format!("{:?}", slot_uuid_bytes(2)))
            && format!("{:?}", actual.outcome_value).contains(ADMITTED_SECRET)
    );
    assert_eq!(actual, expected);
    Ok(())
}

/// OBL-0425-2: For mutate first and mutate any, a prefix holding only hidden
/// candidates returns, persists and replays the selector's else outcome
/// byte-identically to an empty prefix, with no AuthorizationDenied and no
/// contention error.
// req: RAP-006, RAP-007, RAP-011
async fn a_prefix_of_only_hidden_candidates_answers_as_an_empty_prefix() -> TestResult<()> {
    const HIDDEN_SECRET: &str = "hidden-only-pool-secret";

    let mut hidden_daemon = SelectionFixture::boot("obl-0425-2-hidden", false).await?;
    let owner = hidden_daemon.owner.clone();
    let hidden: Vec<_> = (1u16..=255).map(|id| (id, false, HIDDEN_SECRET)).collect();
    for seed_cmd in ["SeedFirstSlots", "SeedAnySlots"] {
        hidden_daemon
            .seed_slots(
                &owner,
                OWNER_PRINCIPAL,
                seed_cmd,
                &format!("seed-only-hidden-{seed_cmd}"),
                &hidden,
            )
            .await?;
    }

    let outsider = issue_principal_capability(
        &mut hidden_daemon.client,
        &hidden_daemon.admin,
        &hidden_daemon.bundle,
        OUTSIDER_PRINCIPAL,
    )
    .await?;

    let mut empty_daemon = SelectionFixture::boot("obl-0425-2-empty", false).await?;
    let outsider_empty = empty_daemon.outsider.clone();

    let slot1_str = slot_uuid(1).into_string();
    let slot2_str = slot_uuid(2).into_string();
    let slot1_raw = slot_uuid_bytes(1);
    let slot2_raw = slot_uuid_bytes(2);

    for command in ["AllocateFirst", "AllocateAny"] {
        let key = format!("empty-prefix-{command}");
        let actual = capture_committed_evidence(
            &mut hidden_daemon,
            &outsider,
            OUTSIDER_PRINCIPAL,
            command,
            &key,
            &[HIDDEN_SECRET, &slot1_str, &slot2_str],
            &[&slot1_raw, &slot2_raw],
        )
        .await?;
        let expected = capture_committed_evidence(
            &mut empty_daemon,
            &outsider_empty,
            OUTSIDER_PRINCIPAL,
            command,
            &key,
            &[HIDDEN_SECRET, &slot1_str, &slot2_str],
            &[&slot1_raw, &slot2_raw],
        )
        .await?;
        assert_eq!(actual.outcome.as_deref(), Some("NoCapacity"));
        assert!(!actual.replayed_first);
        assert!(actual.replayed_second);
        assert_eq!(actual, expected, "{command} hidden-only vs empty mismatch");
    }

    hidden_daemon.shutdown().await?;
    empty_daemon.shutdown().await?;
    Ok(())
}

/// OBL-0425-3: 255 hidden candidates before an admitted one select it; 256
/// hidden candidates with no admitted one end in the ResourceLimit execution
/// failure, whose response and replay are byte-identical with 256 and with
/// 1,000 hidden candidates.
// req: RAP-006, RAP-007, RAP-011
async fn the_selection_inspection_ceiling_refuses_without_a_count() -> TestResult<()> {
    const HIDDEN_SECRET: &str = "ceiling-hidden-secret";
    const ADMITTED_SECRET: &str = "ceiling-admitted-256-secret";

    // Part 1: 255 hidden candidates ahead of 1 admitted candidate select it,
    // for both mutate first and mutate any.
    {
        let mut under_ceiling = SelectionFixture::boot("obl-0425-3-255", false).await?;
        let owner = under_ceiling.owner.clone();
        let outsider = under_ceiling.outsider.clone();
        let hidden_255: Vec<(u16, bool, &str)> =
            (1u16..=255).map(|i| (i, false, HIDDEN_SECRET)).collect();
        for seed_cmd in ["SeedFirstSlots", "SeedAnySlots"] {
            under_ceiling
                .seed_slots(
                    &owner,
                    OWNER_PRINCIPAL,
                    seed_cmd,
                    &format!("h255-{seed_cmd}"),
                    &hidden_255,
                )
                .await?;
            under_ceiling
                .seed_slots(
                    &outsider,
                    OUTSIDER_PRINCIPAL,
                    seed_cmd,
                    &format!("a256-{seed_cmd}"),
                    &[(256, false, ADMITTED_SECRET)],
                )
                .await?;
        }
        let hidden1_str = slot_uuid(1).into_string();
        let hidden255_str = slot_uuid(255).into_string();
        let hidden1_raw = slot_uuid_bytes(1);
        let hidden255_raw = slot_uuid_bytes(255);
        for command in ["AllocateFirst", "AllocateAny"] {
            let evidence = capture_committed_evidence(
                &mut under_ceiling,
                &outsider,
                OUTSIDER_PRINCIPAL,
                command,
                &format!("under-ceiling-{command}"),
                &[HIDDEN_SECRET, &hidden1_str, &hidden255_str],
                &[&hidden1_raw, &hidden255_raw],
            )
            .await?;
            assert_eq!(evidence.outcome.as_deref(), Some("Allocated"));
            assert!(
                format!("{:?}", evidence.outcome_value)
                    .contains(&format!("{:?}", slot_uuid_bytes(256)))
                    && format!("{:?}", evidence.outcome_value).contains(ADMITTED_SECRET)
            );
        }
        under_ceiling.shutdown().await?;
    }

    // Part 2: 256 hidden candidates vs 1,000 hidden candidates with 0 admitted
    // both end in ResourceLimit execution failure, persisted & replayed only to
    // the outsider, advancing zero commits/provenance, and byte-identical.
    let run_ceiling_case = |count: u16| async move {
        let mut daemon = SelectionFixture::boot(&format!("obl-0425-3-{count}"), false).await?;
        let owner = daemon.owner.clone();
        let outsider = daemon.outsider.clone();
        let hidden: Vec<(u16, bool, &str)> =
            (1u16..=count).map(|i| (i, false, HIDDEN_SECRET)).collect();
        for seed_cmd in ["SeedFirstSlots", "SeedAnySlots"] {
            daemon
                .seed_slots(
                    &owner,
                    OWNER_PRINCIPAL,
                    seed_cmd,
                    &format!("h{count}-{seed_cmd}"),
                    &hidden,
                )
                .await?;
        }
        let commits_before = daemon.commit_count().await?;
        let mut transcripts = Vec::new();
        for command in ["AllocateFirst", "AllocateAny"] {
            let key = format!("ceiling-refusal-{command}");
            let first_err = daemon
                .allocate(&outsider, OUTSIDER_PRINCIPAL, command, &key)
                .await?
                .expect_err("ceiling must refuse with ResourceLimit execution failure");
            let replay_err = daemon
                .allocate(&outsider, OUTSIDER_PRINCIPAL, command, &key)
                .await?
                .expect_err("retry must replay persisted ResourceLimit execution failure");
            let stored_err = daemon
                .stored_outcome(&outsider, command, &key)
                .await
                .expect_err("owner of the execution failure sees it via get_outcome");
            let other_lookup = daemon.stored_outcome(&owner, command, &key).await?;
            assert!(
                other_lookup.is_none(),
                "another principal must not see the outsider's persisted ceiling failure"
            );
            let explain = daemon.explain(command).await?;
            assert!(
                explain.contains("policy-filtered=update")
                    && explain.contains("policy-inspection-ceiling=256")
            );

            let normalize_app_err = |err: ApplicationClientError| -> TestResult<(
                ApplicationErrorCode,
                String,
                Option<String>,
            )> {
                let ApplicationClientError::Client(ClientError::Application(app)) = err else {
                    return Err(format!("expected Application error, got {err:?}").into());
                };
                assert_eq!(app.code(), ApplicationErrorCode::CommandExecutionFailed);
                assert_eq!(
                    app.execution_resource(),
                    Some(ExecutionLimitResource::HiddenWorkCeiling)
                );
                let rendered = format!("{} {:?}", app.safe_message(), app.context().symbol_path());
                assert!(!rendered.contains(HIDDEN_SECRET));
                assert!(!rendered.contains("256"));
                assert!(!rendered.contains("1000"));
                assert!(!rendered.contains(&slot_uuid(1).into_string()));
                Ok((
                    app.code(),
                    rendered,
                    app.context().operation_symbol().map(str::to_owned),
                ))
            };
            let ClientError::Public(public_err) = stored_err else {
                return Err(
                    format!("expected PublicError from get_outcome, got {stored_err:?}").into(),
                );
            };
            assert_eq!(
                public_err,
                PublicError::execution_resource_limit(ExecutionLimitResource::HiddenWorkCeiling)
            );
            assert_eq!(public_err.kind(), PublicErrorKind::CommandExecutionFailed);
            assert_eq!(
                public_err.details(),
                &PublicErrorDetails::ResourceLimit(ExecutionLimitResource::HiddenWorkCeiling)
            );

            transcripts.push((
                normalize_app_err(first_err)?,
                normalize_app_err(replay_err)?,
                format!("{public_err:?}"),
                explain,
            ));
        }
        let commits_after = daemon.commit_count().await?;
        assert_eq!(
            commits_before, commits_after,
            "an execution failure writes no commit or provenance record"
        );
        daemon.shutdown().await?;
        Ok::<_, Box<dyn Error + Send + Sync>>(transcripts)
    };

    let at_256 = run_ceiling_case(256).await?;
    let at_1000 = run_ceiling_case(1_000).await?;
    assert_eq!(
        at_256, at_1000,
        "256 and 1,000 hidden candidates must produce byte-identical responses and replays"
    );
    Ok(())
}

/// OBL-0425-4: With 16 hidden candidates ahead of an admitted one, and with
/// hidden candidates held by another principal's lease, mutate any selects the
/// admitted candidate, attempts no acquisition of a hidden candidate's conflict
/// keys and never returns contention for one.
// req: RAP-006, RAP-007, RAP-011
async fn mutate_any_never_acquires_or_reports_a_hidden_candidate() -> TestResult<()> {
    const HIDDEN_SECRET: &str = "held-hidden-any-secret";
    const ADMITTED_SECRET: &str = "admitted-slot-17-secret";

    let mut fixture = SelectionFixture::boot("obl-0425-4", true).await?;
    let owner = fixture.owner.clone();
    let outsider = fixture.outsider.clone();
    let hidden_16: Vec<(u16, bool, &str)> =
        (1u16..=16).map(|i| (i, false, HIDDEN_SECRET)).collect();
    fixture
        .seed_slots(
            &owner,
            OWNER_PRINCIPAL,
            "SeedAnySlots",
            "seed-held-16",
            &hidden_16,
        )
        .await?;
    fixture
        .seed_slots(
            &outsider,
            OUTSIDER_PRINCIPAL,
            "SeedAnySlots",
            "seed-admitted-17",
            &[(17, false, ADMITTED_SECRET)],
        )
        .await?;
    // Drain the writer's pipelined completion queue via a synchronous
    // control-plane capability write so `AllocateAny` evaluates on the
    // published frontier (`evaluate_mutate_any_command_attempt`).
    let outsider = issue_principal_capability(
        &mut fixture.client,
        &fixture.admin,
        &fixture.bundle,
        OUTSIDER_PRINCIPAL,
    )
    .await?;

    let hidden_uuid_strings: Vec<String> =
        (1u16..=16).map(|i| slot_uuid(i).into_string()).collect();
    let hidden_raw_keys: Vec<[u8; 16]> = (1u16..=16).map(slot_uuid_bytes).collect();
    let mut forbidden_strs: Vec<&str> = vec![HIDDEN_SECRET];
    forbidden_strs.extend(hidden_uuid_strings.iter().map(String::as_str));
    let forbidden_bytes: Vec<&[u8]> = hidden_raw_keys.iter().map(|b| b.as_slice()).collect();

    let evidence = capture_committed_evidence(
        &mut fixture,
        &outsider,
        OUTSIDER_PRINCIPAL,
        "AllocateAny",
        "alloc-obl-0425-4",
        &forbidden_strs,
        &forbidden_bytes,
    )
    .await?;

    let probe_log = fixture
        .probe_log
        .as_ref()
        .ok_or("probe log path configured")?;
    let logged = fs::read_to_string(probe_log).unwrap_or_default();
    let tried_keys: Vec<&str> = logged.lines().filter(|line| !line.is_empty()).collect();
    fixture.shutdown().await?;

    assert_eq!(evidence.outcome.as_deref(), Some("Allocated"));
    assert!(
        format!("{:?}", evidence.outcome_value).contains(&format!("{:?}", slot_uuid_bytes(17)))
            && format!("{:?}", evidence.outcome_value).contains(ADMITTED_SECRET)
    );
    assert_eq!(
        tried_keys.len(),
        1,
        "mutate any must attempt try_acquire_mut only on the one admitted candidate, got: {tried_keys:?}"
    );
    for ordinal in 1u16..=16 {
        let hidden_hex = hex_encode(&slot_uuid_bytes(ordinal));
        assert!(
            !tried_keys.iter().any(|line| line.contains(&hidden_hex)),
            "mutate any attempted conflict acquisition on hidden slot {ordinal}: {tried_keys:?}"
        );
    }
    assert!(
        tried_keys[0].contains(&hex_encode(&slot_uuid_bytes(17))),
        "the sole acquired candidate must be slot 17: {tried_keys:?}"
    );
    Ok(())
}

// req: RAP-006, RAP-007, RAP-011
async fn mutate_any_refuses_the_ceiling_even_after_a_visible_candidate() -> TestResult<()> {
    let mut fixture = SelectionFixture::boot("mutate-any-mixed-hidden-ceiling", false).await?;
    let owner = fixture.owner.clone();
    let caller = fixture.outsider.clone();
    fixture
        .seed_slots(
            &caller,
            OUTSIDER_PRINCIPAL,
            "SeedAnySlots",
            "seed-visible",
            &[(1, false, "admitted-before-ceiling")],
        )
        .await?;
    let hidden: Vec<_> = (2..=257).map(|id| (id, false, "hidden")).collect();
    fixture
        .seed_slots(
            &owner,
            OWNER_PRINCIPAL,
            "SeedAnySlots",
            "seed-hidden-work",
            &hidden,
        )
        .await?;
    let caller = issue_principal_capability(
        &mut fixture.client,
        &fixture.admin,
        &fixture.bundle,
        OUTSIDER_PRINCIPAL,
    )
    .await?;
    let before = fixture.commit_count().await?;
    let result = fixture
        .allocate(
            &caller,
            OUTSIDER_PRINCIPAL,
            "AllocateAny",
            "no-partial-candidate-window",
        )
        .await?;
    let after = fixture.commit_count().await?;
    fixture.shutdown().await?;

    let Err(ApplicationClientError::Client(ClientError::Application(error))) = result else {
        return Err(format!(
            "the hidden ceiling must refuse even with an admitted candidate: {result:?}"
        )
        .into());
    };
    assert_eq!(
        error.execution_resource(),
        Some(ExecutionLimitResource::HiddenWorkCeiling)
    );
    assert_eq!(
        before, after,
        "the ceiling leaves the visible candidate untouched"
    );
    Ok(())
}

/// OBL-0425-6: A candidate the principal may read but whose Update policy
/// denies is passed over, not refused, and the command answers as if it were
/// absent.
// req: RAP-006, RAP-007, RAP-011
async fn a_readable_candidate_the_principal_may_not_update_is_passed_over() -> TestResult<()> {
    const READABLE_SECRET: &str = "readable-listed-owner-slot";
    const UPDATABLE_SECRET: &str = "outsider-updatable-slot";

    // Subcase A: Only a readable-but-not-updatable slot exists -> NoCapacity
    // (byte-identical to an empty pool) for both mutate first and mutate any.
    {
        let mut with_readable = SelectionFixture::boot("obl-0425-6-empty-eq", false).await?;
        let owner = with_readable.owner.clone();
        let outsider = with_readable.outsider.clone();
        for seed_cmd in ["SeedFirstSlots", "SeedAnySlots"] {
            with_readable
                .seed_slots(
                    &owner,
                    OWNER_PRINCIPAL,
                    seed_cmd,
                    &format!("readable-only-{seed_cmd}"),
                    &[(1, true, READABLE_SECRET)],
                )
                .await?;
        }
        // Prove the outsider genuinely has Read access over slot 1.
        for peek_cmd in ["PeekFirstSlot", "PeekAnySlot"] {
            let seen = with_readable
                .run(
                    &outsider,
                    peek_cmd,
                    vec![
                        (
                            "org_id",
                            ApplicationValue::Uuid(ApplicationUuid::from_bytes(ORG_BYTES)),
                        ),
                        (
                            "pool_id",
                            ApplicationValue::Uuid(ApplicationUuid::from_bytes(POOL_BYTES)),
                        ),
                        ("slot_id", ApplicationValue::Uuid(slot_uuid(1))),
                    ],
                )
                .await??;
            assert_eq!(seen.outcome.as_deref(), Some("Seen"));
            assert!(format!("{:?}", seen.outcome_value).contains(READABLE_SECRET));
        }

        let mut empty_pool = SelectionFixture::boot("obl-0425-6-empty-ref", false).await?;
        let outsider_empty = empty_pool.outsider.clone();
        let slot1_str = slot_uuid(1).into_string();
        let slot1_raw = slot_uuid_bytes(1);
        for command in ["AllocateFirst", "AllocateAny"] {
            let key = format!("readable-only-{command}");
            let actual = capture_committed_evidence(
                &mut with_readable,
                &outsider,
                OUTSIDER_PRINCIPAL,
                command,
                &key,
                &[READABLE_SECRET, &slot1_str],
                &[&slot1_raw],
            )
            .await?;
            let expected = capture_committed_evidence(
                &mut empty_pool,
                &outsider_empty,
                OUTSIDER_PRINCIPAL,
                command,
                &key,
                &[READABLE_SECRET, &slot1_str],
                &[&slot1_raw],
            )
            .await?;
            assert_eq!(actual.outcome.as_deref(), Some("NoCapacity"));
            assert_eq!(actual, expected);
        }
        with_readable.shutdown().await?;
        empty_pool.shutdown().await?;
    }

    // Subcase B: Readable-but-not-updatable slot 1 lies ahead of updatable slot 2
    // -> passes over slot 1 and allocates slot 2, byte-identical to slot 1 absent.
    {
        let mut with_readable = SelectionFixture::boot("obl-0425-6-skip", false).await?;
        let owner = with_readable.owner.clone();
        let outsider = with_readable.outsider.clone();
        for seed_cmd in ["SeedFirstSlots", "SeedAnySlots"] {
            with_readable
                .seed_slots(
                    &owner,
                    OWNER_PRINCIPAL,
                    seed_cmd,
                    &format!("readable-1-{seed_cmd}"),
                    &[(1, true, READABLE_SECRET)],
                )
                .await?;
            with_readable
                .seed_slots(
                    &outsider,
                    OUTSIDER_PRINCIPAL,
                    seed_cmd,
                    &format!("updatable-2-{seed_cmd}"),
                    &[(2, true, UPDATABLE_SECRET)],
                )
                .await?;
        }

        let mut without_readable = SelectionFixture::boot("obl-0425-6-ref", false).await?;
        let outsider_ref = without_readable.outsider.clone();
        for seed_cmd in ["SeedFirstSlots", "SeedAnySlots"] {
            without_readable
                .seed_slots(
                    &outsider_ref,
                    OUTSIDER_PRINCIPAL,
                    seed_cmd,
                    &format!("updatable-2-{seed_cmd}"),
                    &[(2, true, UPDATABLE_SECRET)],
                )
                .await?;
        }

        let slot1_str = slot_uuid(1).into_string();
        let slot1_raw = slot_uuid_bytes(1);
        for command in ["AllocateFirst", "AllocateAny"] {
            let key = format!("readable-skip-{command}");
            let actual = capture_committed_evidence(
                &mut with_readable,
                &outsider,
                OUTSIDER_PRINCIPAL,
                command,
                &key,
                &[READABLE_SECRET, &slot1_str],
                &[&slot1_raw],
            )
            .await?;
            let expected = capture_committed_evidence(
                &mut without_readable,
                &outsider_ref,
                OUTSIDER_PRINCIPAL,
                command,
                &key,
                &[READABLE_SECRET, &slot1_str],
                &[&slot1_raw],
            )
            .await?;
            assert_eq!(actual.outcome.as_deref(), Some("Allocated"));
            assert!(
                format!("{:?}", actual.outcome_value)
                    .contains(&format!("{:?}", slot_uuid_bytes(2)))
                    && format!("{:?}", actual.outcome_value).contains(UPDATABLE_SECRET)
            );
            assert_eq!(actual, expected);
        }

        with_readable.shutdown().await?;
        without_readable.shutdown().await?;
    }

    Ok(())
}
