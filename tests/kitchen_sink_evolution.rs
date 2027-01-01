#![forbid(unsafe_code)]

//! End-to-end Kitchen-Sink Evolving Application proof over live `riffdbd`.
//!
//! Combines RiffDB's major subsystems simultaneously inside one multi-tenant
//! application (`KitchenSink`) populated past the 500-row exact vector scan
//! ceiling (600 tasks across two workspaces) and evolves it online across four
//! contract versions (`v1 -> v2 additive -> v3 Gate-A migration backfill -> v4
//! post-migration additive`) followed by a clean SIGTERM restart recovery:
//!
//! - Root (`Workspace`) + child (`Task`) aggregate with `vector_field`,
//!   `text_index` (BM25 + hybrid RRF), `pattern_index` (trigram regex), and
//!   sorted/composite `text_key` indexes all active simultaneously.
//! - Partition-local cross-aggregate atomic writes (`Workspace` + `Task` + `Sprint`)
//!   plus a separate root entity (`Project`) with its own `vector_field` and
//!   `field secret api_token` default-deny visibility.
//! - Bulk `decide` command with conditional `init_or_mutate` and `string<8000>`
//!   empty-literal write-graph accounting (without `aggregate_bytes`).
//! - Dynamic sortable, filterable, paginated table (`order by $sort`, `when`,
//!   `exact_count()`) retained across every schema evolution step (proving no
//!   `RDB-QP009` and no `RDB-K100` on `text_index`).
//! - Live reactive named-query watch (`WatchProjectTasks`) with **non-alphabetical**
//!   parameters (`$workspace_id`, `$project_id`) verified for both initial
//!   `Snapshot` and live `Patch` delivery on `v1`, `v2`, `v3`, and `v4`.

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use riffdb_auth::bootstrap_secret::{
    BootstrapCredential as RetainedBootstrapCredential, SystemEntropy,
    generate_bootstrap_credential, load_bootstrap_credential_file,
};
use riffdb_client_rust::{
    ApplicationClientError, ApplicationCommand, ApplicationContract, ApplicationErrorCode,
    ApplicationValue, ApplyContractMigration, AttemptBudget, BearerCredential,
    BootstrapCallMetadata, BootstrapCredential as TransportBootstrapCredential, CallMetadata,
    CheckContractMigration, NamedQuery, QueryOptions, RiffDbClient, StableApplicationClient,
    app_v1, generate_capability_id, generate_contract_migration_operation_id, generate_request_id,
    v1,
};
use riffdb_contract_compiler::{
    compile_contract_migration_successor_with_source, compile_contract_source,
    compile_contract_successor,
};
use riffdb_contract_ir::ContractBundle;
use riffdb_query_module::{
    ApplicationManifest, NamedQuerySource, QueryModule, QueryModuleCandidate, QueryModuleName,
    QueryModuleVersion, compile_application_role_v2, compile_reactive_source,
};
use riffdb_types::{
    CanonicalVector, CapabilityGrantV1, CapabilityPermissionKindV1, CapabilityPermissionV1,
    PartitionScopeV1, TenantScope,
};
use tempfile::TempDir;
use tonic::transport::Endpoint;

const AUDIENCE: &str = "riffdb-kitchen-sink-test";
const ENVIRONMENT: &str = "development";
const LINEAGE: &str = "KitchenSink";
const BOOTSTRAP_UNIX_MILLISECONDS: u64 = 1_700_000_000_000;
const CAPABILITY_LIFETIME_SECONDS: u32 = 3_600;

const CAPABILITY_KEY_DOCUMENT: &[u8] =
    b"riffdb-capability-digest-keys-v1\n7:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n";
const IDEMPOTENCY_KEY_DOCUMENT: &[u8] =
    b"riffdb-idempotency-digest-keys-v1\n9:202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f\n";

fn write_protected_file(path: &Path, bytes: &[u8]) {
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .mode(0o600)
        .open(path)
        .expect("open mode 0600 file");
    file.write_all(bytes).expect("write mode 0600 file");
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(char::from(HEX[usize::from(b >> 4)]));
        out.push(char::from(HEX[usize::from(b & 0x0f)]));
    }
    out
}

fn ws_uuid(idx: u8) -> [u8; 16] {
    let mut b = [0u8; 16];
    b[0] = 0x01;
    b[1] = 0x9c;
    b[6] = 0x70;
    b[8] = 0x80;
    b[15] = idx;
    b
}

fn normalized_cluster_vec(dim: usize, cluster: usize, seed: u64) -> CanonicalVector {
    let mut vals = vec![0.0_f32; dim];
    let stride = (dim / 8).max(1);
    let start = (cluster % 8) * stride;
    for i in 0..stride.min(dim - start) {
        vals[start + i] = 1.0;
    }
    vals[(seed as usize) % dim] += 0.15;
    let norm: f32 = vals.iter().map(|x| x * x).sum::<f32>().sqrt();
    for x in &mut vals {
        *x /= norm;
    }
    CanonicalVector::new(vals).expect("canonical vector")
}

struct LiveDaemon {
    child: Child,
    endpoint: String,
    bootstrap_credential: RetainedBootstrapCredential,
    work_dir: PathBuf,
}

impl LiveDaemon {
    fn spawn(work_dir: &Path) -> Self {
        let database_path = work_dir.join("riffdb.redb");
        let backup_root = work_dir.join("backups");
        let projections_root = work_dir.join("projections");
        let capability_keys_path = work_dir.join("capability.keys");
        let idempotency_keys_path = work_dir.join("idempotency.keys");
        let bootstrap_path = work_dir.join("bootstrap.credential");

        fs::create_dir_all(&backup_root).expect("create backup_root");
        if !capability_keys_path.is_file() {
            write_protected_file(&capability_keys_path, CAPABILITY_KEY_DOCUMENT);
        }
        if !idempotency_keys_path.is_file() {
            write_protected_file(&idempotency_keys_path, IDEMPOTENCY_KEY_DOCUMENT);
        }
        if !bootstrap_path.is_file() {
            let generated =
                generate_bootstrap_credential(BOOTSTRAP_UNIX_MILLISECONDS, &SystemEntropy)
                    .expect("generate bootstrap credential");
            write_protected_file(&bootstrap_path, generated.render_document().expose_secret());
        }
        let bootstrap_credential =
            load_bootstrap_credential_file(&bootstrap_path).expect("load bootstrap credential");

        let mut child = Command::new(env!("CARGO_BIN_EXE_riffdbd"))
            .arg("--database")
            .arg(&database_path)
            .arg("--backup-root")
            .arg(&backup_root)
            .arg("--projections-root")
            .arg(&projections_root)
            .arg("--listen")
            .arg("127.0.0.1:0")
            .arg("--environment")
            .arg(ENVIRONMENT)
            .arg("--audience")
            .arg(AUDIENCE)
            .arg("--capability-keys")
            .arg(&capability_keys_path)
            .arg("--idempotency-keys")
            .arg(&idempotency_keys_path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn riffdbd");

        let stdout = child.stdout.take().expect("riffdbd stdout");
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        thread::spawn(move || {
            let reader = BufReader::new(stdout);
            for line in reader.lines() {
                match line {
                    Ok(text) => {
                        if let Some(addr) = text.strip_prefix("riffdbd-ready-v1\t") {
                            let _ = tx.send(Ok(addr.trim().to_owned()));
                            break;
                        }
                    }
                    Err(err) => {
                        let _ = tx.send(Err(format!("read stdout: {err}")));
                        break;
                    }
                }
            }
        });

        let address = rx
            .recv_timeout(Duration::from_secs(60))
            .expect("riffdbd ready timeout")
            .expect("riffdbd ready line");

        Self {
            child,
            endpoint: format!("http://{address}"),
            bootstrap_credential,
            work_dir: work_dir.to_path_buf(),
        }
    }

    fn stop_cleanly(mut self) -> PathBuf {
        let _ = self.child.stdin.take();
        let pid = self.child.id();
        let _ = Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status();
        let deadline = Instant::now() + Duration::from_secs(30);
        while Instant::now() < deadline {
            if let Ok(Some(_)) = self.child.try_wait() {
                return self.work_dir.clone();
            }
            thread::sleep(Duration::from_millis(25));
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
        self.work_dir.clone()
    }
}

impl Drop for LiveDaemon {
    fn drop(&mut self) {
        if let Ok(None) = self.child.try_wait() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

fn fresh_request_id_bytes() -> Vec<u8> {
    generate_request_id()
        .expect("request id")
        .into_bytes()
        .to_vec()
}

fn bootstrap_request(credential: &RetainedBootstrapCredential) -> v1::CreateCapabilityRequest {
    let permissions = vec![
        v1::CapabilityPermission {
            permission: Some(v1::capability_permission::Permission::ReadContract(
                v1::Unit {},
            )),
        },
        v1::CapabilityPermission {
            permission: Some(v1::capability_permission::Permission::DeployContract(
                v1::Unit {},
            )),
        },
        v1::CapabilityPermission {
            permission: Some(v1::capability_permission::Permission::ReadHealth(
                v1::Unit {},
            )),
        },
        v1::CapabilityPermission {
            permission: Some(v1::capability_permission::Permission::ReadStatistics(
                v1::Unit {},
            )),
        },
        v1::CapabilityPermission {
            permission: Some(
                v1::capability_permission::Permission::AdministerCapabilities(v1::Unit {}),
            ),
        },
        v1::CapabilityPermission {
            permission: Some(v1::capability_permission::Permission::MigrateContract(
                LINEAGE.to_owned(),
            )),
        },
    ];
    v1::CreateCapabilityRequest {
        request_id: fresh_request_id_bytes(),
        mode: v1::CapabilityCreateMode::Bootstrap as i32,
        capability_id: credential.capability_id().into_bytes().to_vec(),
        principal_id: "kitchen-sink-bootstrap-admin".to_owned(),
        actor_kind: v1::ActorKind::Human as i32,
        requested_lifetime_seconds: CAPABILITY_LIFETIME_SECONDS,
        audiences: vec![AUDIENCE.to_owned()],
        rotates_capability_id: None,
        grant: Some(v1::CapabilityGrant {
            tenant_scope: Some(v1::TenantScope {
                scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
            }),
            partition_scope: Some(v1::PartitionScope {
                scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
            }),
            permissions,
            field_visibility: Vec::new(),
            max_scan_rows: 500,
            approval_required: Vec::new(),
            row_policy: None,
            export: None,
            reimport: None,
            vector_inspection: None,
        }),
    }
}

fn role_grant_to_proto(grant: &CapabilityGrantV1) -> v1::CapabilityGrant {
    let tenant_scope = match grant.tenant_scope() {
        TenantScope::Global => v1::TenantScope {
            scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
        },
        TenantScope::Tenant(tenant) => v1::TenantScope {
            scope: Some(v1::tenant_scope::Scope::TenantId(
                tenant.as_str().to_owned(),
            )),
        },
    };
    let partition_scope = match grant.partition_scope() {
        PartitionScopeV1::All => v1::PartitionScope {
            scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
        },
        PartitionScopeV1::Explicit(_) => panic!("unexpected explicit partition scope"),
    };
    let permissions = grant
        .permissions()
        .as_slice()
        .iter()
        .map(|permission| {
            use v1::capability_permission::Permission;
            let mapped = match permission {
                CapabilityPermissionV1::InvokeCommand(lineage, cmd) => {
                    Permission::InvokeCommand(v1::LineageScopedStableId {
                        contract_lineage: lineage.as_str().to_owned(),
                        stable_id: cmd.get(),
                    })
                }
                CapabilityPermissionV1::ExecuteNamedQuery(lineage, module_hash, query_name) => {
                    Permission::ExecuteNamedQuery(v1::NamedQueryPermission {
                        contract_lineage: lineage.as_str().to_owned(),
                        query_module_hash: module_hash.as_bytes().to_vec(),
                        query_name: query_name.as_str().to_owned(),
                    })
                }
                CapabilityPermissionV1::WatchNamedQuery(lineage, module_hash, operation_name) => {
                    Permission::WatchNamedQuery(v1::ReactiveOperationPermission {
                        contract_lineage: lineage.as_str().to_owned(),
                        reactive_module_hash: module_hash.as_bytes().to_vec(),
                        operation_name: operation_name.as_str().to_owned(),
                    })
                }
                CapabilityPermissionV1::ApplicationRoleIdentity(role_hash) => {
                    Permission::ApplicationRoleIdentity(role_hash.as_bytes().to_vec())
                }
                CapabilityPermissionV1::Unparameterized(kind) => match kind {
                    CapabilityPermissionKindV1::ReadContract => {
                        Permission::ReadContract(v1::Unit {})
                    }
                    CapabilityPermissionKindV1::ExecuteAdHocQuery => {
                        Permission::ExecuteAdHocQuery(v1::Unit {})
                    }
                    CapabilityPermissionKindV1::InspectVectorState => {
                        Permission::InspectVectorState(v1::Unit {})
                    }
                    other => panic!("unexpected unparameterized permission: {other:?}"),
                },
                other => panic!("unexpected role permission: {other:?}"),
            };
            v1::CapabilityPermission {
                permission: Some(mapped),
            }
        })
        .collect();
    let field_visibility = grant
        .field_visibility()
        .iter()
        .map(|vis| v1::EntityFieldVisibility {
            contract_lineage: vis.lineage().as_str().to_owned(),
            entity_type_id: vis.entity_type().get(),
            field_ids: vis.fields().iter().map(|id| id.get()).collect(),
            secret_field_ids: vis.secret_fields().iter().map(|id| id.get()).collect(),
        })
        .collect();
    v1::CapabilityGrant {
        tenant_scope: Some(tenant_scope),
        partition_scope: Some(partition_scope),
        permissions,
        field_visibility,
        max_scan_rows: u32::from(grant.max_scan_rows().get()),
        approval_required: Vec::new(),
        row_policy: None,
        export: None,
        reimport: None,
        vector_inspection: None,
    }
}

struct VersionSession {
    admin: RiffDbClient,
    admin_auth: CallMetadata,
    transport: StableApplicationClient,
    raw_app_client: RiffDbClient,
    metadata: CallMetadata,
    attempts: AttemptBudget,
    contract_version: u64,
    contract_bundle_hash: [u8; 32],
    query_module_hash: [u8; 32],
    reactive_module_hash: [u8; 32],
}

impl VersionSession {
    fn selector(&self) -> ApplicationContract {
        ApplicationContract::Exact {
            lineage: LINEAGE.to_owned(),
            version: self.contract_version,
            bundle_hash: Some(self.contract_bundle_hash),
        }
    }

    async fn connect_admin(daemon: &LiveDaemon) -> (RiffDbClient, CallMetadata) {
        let endpoint = Endpoint::from_shared(daemon.endpoint.clone())
            .expect("endpoint")
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(60))
            .tcp_nodelay(true);
        let mut admin = RiffDbClient::connect(endpoint)
            .await
            .expect("admin connect");
        let token_str = std::str::from_utf8(daemon.bootstrap_credential.token().expose_secret())
            .expect("bootstrap utf8");
        let bootstrap_meta = BootstrapCallMetadata::new(
            TransportBootstrapCredential::new(token_str).expect("bootstrap bearer"),
        );
        let created = admin
            .create_bootstrap_capability(
                bootstrap_request(&daemon.bootstrap_credential),
                &bootstrap_meta,
            )
            .await
            .expect("bootstrap capability");
        assert!(matches!(
            created.result,
            Some(v1::create_capability_response::Result::Bootstrap(
                v1::BootstrapCreateCapabilityResult {
                    result: Some(v1::bootstrap_create_capability_result::Result::Created(_))
                }
            ))
        ));
        let admin_auth =
            CallMetadata::authenticated(BearerCredential::new(token_str).expect("admin bearer"));
        (admin, admin_auth)
    }

    #[allow(clippy::too_many_arguments)]
    async fn publish_and_bind(
        daemon: &LiveDaemon,
        admin: RiffDbClient,
        admin_auth: CallMetadata,
        lineage_bundles: &[ContractBundle],
        module_version: u64,
        queries: &[(&str, &str)],
        reactive_source: &str,
        commands: &[&str],
        watches: &[&str],
    ) -> Self {
        let mut admin = admin;
        let active_bundle = lineage_bundles.last().expect("active bundle");
        let contract_version = active_bundle.contract_version().get();
        let contract_bundle_hash: [u8; 32] = active_bundle.bundle_hash().into_bytes();

        let candidate = QueryModuleCandidate::new(
            QueryModuleName::new("ks_mod").expect("mod name"),
            QueryModuleVersion::new(module_version).expect("mod version"),
            queries
                .iter()
                .map(|(n, s)| NamedQuerySource::new(*n, *s).expect("query source"))
                .collect(),
        )
        .expect("query module candidate");
        let compiled_module = QueryModule::compile_with_lineage(candidate, lineage_bundles)
            .expect("compile query module with lineage");
        let compiled_reactive = compile_reactive_source(
            reactive_source,
            active_bundle,
            std::slice::from_ref(&compiled_module),
        )
        .expect("compile reactive module");

        let query_entries: Vec<serde_json::Value> = queries
            .iter()
            .map(|(n, _)| {
                serde_json::json!({
                    "name": n,
                    "source": format!("queries/{n}.riffq"),
                })
            })
            .collect();
        let query_names: Vec<&str> = queries.iter().map(|(n, _)| *n).collect();
        let manifest_json = serde_json::json!({
            "schema": "riffdb.application-manifest/v2",
            "application": "kitchen_sink_app",
            "contract": {
                "lineage": LINEAGE,
                "version": contract_version,
                "source": "contract.riff",
                "bundle_hash": hex_encode(&contract_bundle_hash),
            },
            "query_modules": [{
                "name": "ks_mod",
                "version": module_version,
                "module_hash": hex_encode(compiled_module.identity().as_bytes()),
                "queries": query_entries,
            }],
            "reactive_modules": [{
                "name": "KitchenSinkLive",
                "version": 1,
                "module_hash": hex_encode(compiled_reactive.identity().as_bytes()),
                "source": "reactive/live.riffr",
            }],
            "roles": [{
                "name": "app",
                "environment": ENVIRONMENT,
                "tenant_scope": "global",
                "queries": query_names,
                "commands": commands,
                "event_streams": [],
                "watch_queries": watches,
                "agent_subscriptions": [],
            }],
            "generation": {
                "rust": "generated/rust",
                "typescript": "generated/ts",
                "python": "generated/python",
                "mcp": "generated/mcp",
            },
            "seed_inputs": [],
        });
        let manifest = ApplicationManifest::parse(
            &serde_json::to_string(&manifest_json).expect("manifest json"),
        )
        .expect("parse v2 manifest");
        let role = compile_application_role_v2(
            &manifest,
            "app",
            None,
            active_bundle,
            std::slice::from_ref(&compiled_module),
            std::slice::from_ref(&compiled_reactive),
        )
        .expect("compile v2 app role");

        let mut sorted_queries: Vec<app_v1::NamedQuerySource> = queries
            .iter()
            .map(|(n, s)| app_v1::NamedQuerySource {
                name: (*n).to_owned(),
                source: (*s).to_owned(),
            })
            .collect();
        sorted_queries.sort_by(|a, b| a.name.cmp(&b.name));
        let deployed_mod = admin
            .deploy_query_module(
                app_v1::DeployQueryModuleRequest {
                    contract: Some(app_v1::ContractSelector {
                        lineage: LINEAGE.to_owned(),
                        version: contract_version,
                        bundle_hash: contract_bundle_hash.to_vec(),
                    }),
                    module_name: "ks_mod".to_owned(),
                    module_version,
                    queries: sorted_queries,
                    request_id: fresh_request_id_bytes(),
                    expected_active: Some(
                        app_v1::deploy_query_module_request::ExpectedActive::AnyActive(true),
                    ),
                },
                &admin_auth,
            )
            .await
            .expect("deploy query module");
        let query_module_hash: [u8; 32] = deployed_mod
            .module
            .expect("active module")
            .module_hash
            .as_slice()
            .try_into()
            .expect("module hash");
        assert_eq!(query_module_hash, *compiled_module.identity().as_bytes());

        let deployed_reactive = admin
            .deploy_reactive_module(
                app_v1::DeployReactiveModuleRequest {
                    contract: Some(app_v1::ContractSelector {
                        lineage: LINEAGE.to_owned(),
                        version: contract_version,
                        bundle_hash: contract_bundle_hash.to_vec(),
                    }),
                    source: reactive_source.to_owned(),
                    query_module_hashes: vec![query_module_hash.to_vec()],
                    request_id: fresh_request_id_bytes(),
                },
                &admin_auth,
            )
            .await
            .expect("deploy reactive module");
        let reactive_module_hash: [u8; 32] = deployed_reactive
            .module
            .expect("active reactive module")
            .module_hash
            .as_slice()
            .try_into()
            .expect("reactive module hash");
        assert_eq!(
            reactive_module_hash,
            *compiled_reactive.identity().as_bytes()
        );

        let cap_resp = admin
            .create_capability(
                v1::CreateCapabilityRequest {
                    request_id: fresh_request_id_bytes(),
                    mode: v1::CapabilityCreateMode::Normal as i32,
                    capability_id: generate_capability_id()
                        .expect("cap id")
                        .into_bytes()
                        .to_vec(),
                    principal_id: format!("kitchen-sink-app-v{contract_version}"),
                    actor_kind: v1::ActorKind::Service as i32,
                    requested_lifetime_seconds: CAPABILITY_LIFETIME_SECONDS,
                    audiences: vec![AUDIENCE.to_owned()],
                    rotates_capability_id: None,
                    grant: Some(role_grant_to_proto(role.internal_grant())),
                },
                &admin_auth,
            )
            .await
            .expect("create role cap");
        let Some(v1::create_capability_response::Result::Normal(normal)) = cap_resp.result else {
            panic!("expected Normal cap");
        };
        let Some(v1::normal_create_capability_result::Result::Created(created_cap)) = normal.result
        else {
            panic!("expected Created cap");
        };

        let endpoint = Endpoint::from_shared(daemon.endpoint.clone())
            .expect("endpoint")
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(60))
            .tcp_nodelay(true);
        let transport = StableApplicationClient::connect(endpoint.clone())
            .await
            .expect("app connect");
        let raw_app_client = RiffDbClient::connect(endpoint)
            .await
            .expect("raw app connect");
        let metadata = CallMetadata::authenticated(
            BearerCredential::new(&created_cap.token).expect("app bearer"),
        );

        Self {
            admin,
            admin_auth,
            transport,
            raw_app_client,
            metadata,
            attempts: AttemptBudget::new(3).expect("budget"),
            contract_version,
            contract_bundle_hash,
            query_module_hash,
            reactive_module_hash,
        }
    }

    async fn reconnect(&self, daemon: &LiveDaemon) -> Self {
        let endpoint = Endpoint::from_shared(daemon.endpoint.clone())
            .expect("endpoint")
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(60))
            .tcp_nodelay(true);
        Self {
            admin: RiffDbClient::connect(endpoint.clone())
                .await
                .expect("reconnect admin"),
            admin_auth: self.admin_auth.clone(),
            transport: StableApplicationClient::connect(endpoint.clone())
                .await
                .expect("reconnect transport"),
            raw_app_client: RiffDbClient::connect(endpoint)
                .await
                .expect("reconnect raw app"),
            metadata: self.metadata.clone(),
            attempts: self.attempts,
            contract_version: self.contract_version,
            contract_bundle_hash: self.contract_bundle_hash,
            query_module_hash: self.query_module_hash,
            reactive_module_hash: self.reactive_module_hash,
        }
    }

    async fn run_commands_concurrent(&self, commands: Vec<ApplicationCommand>) {
        let sem = Arc::new(tokio::sync::Semaphore::new(64));
        let mut handles = Vec::with_capacity(commands.len());
        for cmd in commands {
            let sem = Arc::clone(&sem);
            let mut transport = self.transport.clone();
            let metadata = self.metadata.clone();
            let attempts = self.attempts;
            handles.push(tokio::spawn(async move {
                let _permit = sem.acquire_owned().await.expect("permit");
                transport
                    .execute_command(cmd, attempts, &metadata)
                    .await
                    .expect("execute command")
            }));
        }
        for handle in handles {
            let _ = handle.await.expect("command join");
        }
    }

    async fn query_until_ready(
        &self,
        query_name: &str,
        params: BTreeMap<String, ApplicationValue>,
        at_least_head: bool,
    ) -> Arc<riffdb_client_rust::NamedQueryResult> {
        let mut query = NamedQuery::new(
            self.selector(),
            query_name.to_owned(),
            Some(self.query_module_hash),
            params,
            None,
        )
        .expect("named query");
        if at_least_head {
            query = query
                .with_options(QueryOptions::new().at_least_admission_head())
                .expect("query options");
        }
        let deadline = Instant::now() + Duration::from_secs(60);
        let mut transport = self.transport.clone();
        loop {
            match transport
                .execute_named_query_shared(query.clone(), &self.metadata)
                .await
            {
                Ok(res) => return res,
                Err(ApplicationClientError::Client(err))
                    if Instant::now() < deadline
                        && err.application_error().is_some_and(|ae| {
                            ae.code() == ApplicationErrorCode::FreshnessUnsatisfied
                        }) =>
                {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(err) => panic!("query {query_name} failed: {err:?}"),
            }
        }
    }

    /// Opens `WatchProjectTasks` with non-alphabetical params (`workspace_id`, `project_id`),
    /// verifies initial `Snapshot`, executes `trigger_cmd`, and asserts a live `Patch` arrives.
    async fn verify_non_alphabetical_live_watch(
        &self,
        workspace_id: [u8; 16],
        project_id: u64,
        trigger_cmd: ApplicationCommand,
    ) {
        let mut raw = self.raw_app_client.clone();
        // Deliberately submit parameters in canonical wire order while the reactive declaration
        // has non-alphabetical order ($workspace_id, $project_id).
        let mut parameters = vec![
            v1::LiveQueryParameter {
                name: "workspace_id".to_owned(),
                value: Some(v1::Value {
                    kind: Some(v1::value::Kind::UuidValue(workspace_id.to_vec())),
                }),
            },
            v1::LiveQueryParameter {
                name: "project_id".to_owned(),
                value: Some(v1::Value {
                    kind: Some(v1::value::Kind::U64Value(project_id)),
                }),
            },
        ];
        parameters.sort_by(|a, b| a.name.cmp(&b.name));

        let mut stream = raw
            .watch_named_query(
                v1::WatchNamedQueryRequest {
                    request_id: fresh_request_id_bytes(),
                    reactive_module_hash: self.reactive_module_hash.to_vec(),
                    operation_name: "WatchProjectTasks".to_owned(),
                    parameters,
                    cursor: None,
                },
                &self.metadata,
            )
            .await
            .expect("open WatchProjectTasks live stream");

        let first = tokio::time::timeout(Duration::from_secs(15), stream.message())
            .await
            .expect("snapshot timeout")
            .expect("snapshot ok")
            .expect("snapshot message");
        assert!(
            matches!(
                first.update,
                Some(v1::live_query_update::Update::Snapshot(_))
            ),
            "expected initial Snapshot, got {:?}",
            first.update
        );

        let mut transport = self.transport.clone();
        let resp = transport
            .execute_command(trigger_cmd, self.attempts, &self.metadata)
            .await
            .expect("trigger command for live watch");
        assert_eq!(resp.outcome.as_deref(), Some("Created"));

        let deadline = Instant::now() + Duration::from_secs(15);
        let mut saw_patch = false;
        while Instant::now() < deadline {
            let msg = tokio::time::timeout(Duration::from_secs(10), stream.message())
                .await
                .expect("watch update timeout")
                .expect("watch update ok")
                .expect("watch update message");
            match msg.update {
                Some(v1::live_query_update::Update::Patch(patch))
                    if !patch.operations.is_empty() =>
                {
                    saw_patch = true;
                    break;
                }
                Some(v1::live_query_update::Update::Checkpoint(_)) => continue,
                other => panic!("unexpected live watch update after write: {other:?}"),
            }
        }
        assert!(
            saw_patch,
            "WatchProjectTasks did not emit a live Patch after task creation"
        );
    }
}

// ===========================================================================
// Contract v1 -> v2 (additive) -> v3 (migration backfill) -> v4 (additive)
// ===========================================================================

const CONTRACT_V1: &str = r#"
contract KitchenSink version 1 {
  enum TaskStatus { Open, InProgress, Done }
  enum TaskSort { PriorityDesc, TitleAsc }

  entity Workspace {
    key (workspace_id: uuid)
    field name: string<64>
    field task_count: u64
  }

  entity Project {
    key (workspace_id: uuid, project_id: u64)
    field name: string<64>
    field secret api_token: string<128>
    vector_field embedding(32, cosine, (name), staleness_slo 60, model "ks-proj", current_version "v1", replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000, ann_threshold 16, recall_target_bps 9500)
  }

  entity Sprint {
    key (workspace_id: uuid, sprint_id: u64)
    field assigned_count: u64
  }

  entity Task {
    key (workspace_id: uuid, task_id: u64)
    field project_id: u64
    field title: string<120>
    field summary: string<256>
    field code: string<64>
    field status: TaskStatus
    field priority: u64
    field wide_notes: string<8000>

    index by_priority (workspace_id, priority, task_id)
    index by_status_priority (workspace_id, status, priority, task_id)
    index by_title (workspace_id, title, task_id) text_key(title, binary_utf8_v1)
    index by_status_title (workspace_id, status, title, task_id) text_key(title, binary_utf8_v1)
    index by_project (workspace_id, project_id, task_id)

    vector_field embedding(32, cosine, (title, summary), staleness_slo 60, model "ks-embed", current_version "v1", replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000, ann_threshold 64, recall_target_bps 9500)
    text_index search((title weight 10, summary weight 5), analyzer english_stem_v2, staleness_slo 60, replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000, result boolean_v1, max_terms 16, max_candidates 10000, max_results 2000)
    pattern_index by_code_pattern(
      code, profile unicode_fold_v1,
      operators (equals, starts_with, ends_with, contains, like, ilike, not_like, not_ilike, matches_regex),
      max_source_bytes 64, max_matched_bytes 2048, max_rows 1024,
      max_total_matched_bytes 4194304, max_grams_per_row 64,
      max_distinct_grams 65535, max_postings 262144, max_postings_bytes 4194304,
      max_pattern_bytes 64, max_pattern_atoms 128, max_candidates 500,
      max_verification_bytes 4194304, max_results 200, staleness_slo 60,
      replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000,
      retained_generations 8
    )
  }

  entity TaskAudit {
    key (workspace_id: uuid, audit_id: u64)
    field hits: u64
    field last_note: string<8000>
  }

  entity TaskBatchInput {
    key (workspace_id: uuid, task_id: u64)
    field project_id: u64
    field title: string<120>
    field summary: string<256>
    field code: string<64>
    field status: TaskStatus
    field priority: u64
    field record_audit: bool
  }

  event TaskCreated {
    workspace_id: uuid
    task_id: u64
    priority: u64
  }

  aggregate Work {
    root Workspace
    child Task
    child TaskAudit
    child TaskBatchInput
    partition_by workspace_id
    conflict_key (workspace_id)
  }

  aggregate Projects {
    root Project
    partition_by workspace_id
    conflict_key (workspace_id, project_id)
  }

  aggregate Sprints {
    root Sprint
    partition_by workspace_id
    conflict_key (workspace_id, sprint_id)
  }

  command CreateProject {
    input request_id: string<128>
    input workspace_id: uuid
    input project_id: u64
    input name: string<64>
    input api_token: string<128>
    input embedding: vector<32>
    input submitted_model: string<128>
    input submitted_version: string<128>
    idempotency_key request_id
    create Project(workspace_id, project_id) as p else Exists {}
    set p.name = name
    set p.api_token = api_token
    embed p.embedding = embedding from (submitted_model, submitted_version)
    return Created { project_id: project_id }
  }

  command CreateTaskInSprint {
    input request_id: string<128>
    input workspace_id: uuid
    input task_id: u64
    input project_id: u64
    input sprint_id: u64
    input title: string<120>
    input summary: string<256>
    input code: string<64>
    input status: TaskStatus
    input priority: u64
    input embedding: vector<32>
    input submitted_model: string<128>
    input submitted_version: string<128>
    idempotency_key request_id
    init_or_mutate Workspace(workspace_id) as ws initialize {
      name: "default",
      task_count: 0,
    }
    init_or_mutate Sprint(workspace_id, sprint_id) as sp initialize {
      assigned_count: 0,
    }
    create Task(workspace_id, task_id) as t else Exists {}
    set t.project_id = project_id
    set t.title = title
    set t.summary = summary
    set t.code = code
    set t.status = status
    set t.priority = priority
    set t.wide_notes = ""
    embed t.embedding = embedding from (submitted_model, submitted_version)
    set ws.task_count = ws.task_count + 1
    set sp.assigned_count = sp.assigned_count + 1
    emit TaskCreated { workspace_id: workspace_id, task_id: task_id, priority: priority }
    return Created { task_id: task_id }
  }

  bulk command BulkIngestTasks {
    input request_id: string<128>
    input workspace_id: uuid
    input items: list<TaskBatchInput, 1..64>
    input embedding: vector<32>
    input submitted_model: string<128>
    input submitted_version: string<128>
    idempotency_key request_id
    read Workspace(workspace_id) as ws else MissingWorkspace {}
    for item in items {
      observe_or_initialize Task(workspace_id, item.task_id) as t initialize {
        project_id: item.project_id,
        title: "",
        summary: "",
        code: "",
        status: TaskStatus.Open,
        priority: 0,
        wide_notes: "",
      }
      decide t {
        when item.record_audit == true => apply {
          init_or_mutate TaskAudit(workspace_id, item.task_id) as audit initialize {
            hits: 0,
            last_note: "",
          }
          set audit.hits = audit.hits + 1
          overwrite audit.last_note = ""
          overwrite t.project_id = item.project_id
          overwrite t.title = item.title
          overwrite t.summary = item.summary
          overwrite t.code = item.code
          overwrite t.status = item.status
          overwrite t.priority = item.priority
          overwrite t.wide_notes = ""
          embed t.embedding = embedding from (submitted_model, submitted_version)
        }
        else => apply {
          overwrite t.project_id = item.project_id
          overwrite t.title = item.title
          overwrite t.summary = item.summary
          overwrite t.code = item.code
          overwrite t.status = item.status
          overwrite t.priority = item.priority
          overwrite t.wide_notes = ""
          embed t.embedding = embedding from (submitted_model, submitted_version)
        }
      }
    }
    return Ingested {}
  }
}
"#;

const CONTRACT_V2: &str = r#"
contract KitchenSink version 2 {
  enum TaskStatus { Open, InProgress, Done }
  enum TaskSort { PriorityDesc, TitleAsc }

  entity Workspace {
    key (workspace_id: uuid)
    field name: string<64>
    field task_count: u64
  }

  entity Project {
    key (workspace_id: uuid, project_id: u64)
    field name: string<64>
    field secret api_token: string<128>
    vector_field embedding(32, cosine, (name), staleness_slo 60, model "ks-proj", current_version "v1", replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000, ann_threshold 16, recall_target_bps 9500)
  }

  entity Sprint {
    key (workspace_id: uuid, sprint_id: u64)
    field assigned_count: u64
  }

  entity Task {
    key (workspace_id: uuid, task_id: u64)
    field project_id: u64
    field title: string<120>
    field summary: string<256>
    field code: string<64>
    field status: TaskStatus
    field priority: u64
    field wide_notes: string<8000>
    field due_at: optional<timestamp>
    field notes: optional<string<256>>

    index by_priority (workspace_id, priority, task_id)
    index by_status_priority (workspace_id, status, priority, task_id)
    index by_title (workspace_id, title, task_id) text_key(title, binary_utf8_v1)
    index by_status_title (workspace_id, status, title, task_id) text_key(title, binary_utf8_v1)
    index by_project (workspace_id, project_id, task_id)

    vector_field embedding(32, cosine, (title, summary), staleness_slo 60, model "ks-embed", current_version "v1", replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000, ann_threshold 64, recall_target_bps 9500)
    text_index search((title weight 10, summary weight 5), analyzer english_stem_v2, staleness_slo 60, replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000, result boolean_v1, max_terms 16, max_candidates 10000, max_results 2000)
    pattern_index by_code_pattern(
      code, profile unicode_fold_v1,
      operators (equals, starts_with, ends_with, contains, like, ilike, not_like, not_ilike, matches_regex),
      max_source_bytes 64, max_matched_bytes 2048, max_rows 1024,
      max_total_matched_bytes 4194304, max_grams_per_row 64,
      max_distinct_grams 65535, max_postings 262144, max_postings_bytes 4194304,
      max_pattern_bytes 64, max_pattern_atoms 128, max_candidates 500,
      max_verification_bytes 4194304, max_results 200, staleness_slo 60,
      replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000,
      retained_generations 8
    )
  }

  entity TaskAudit {
    key (workspace_id: uuid, audit_id: u64)
    field hits: u64
    field last_note: string<8000>
  }

  entity TaskBatchInput {
    key (workspace_id: uuid, task_id: u64)
    field project_id: u64
    field title: string<120>
    field summary: string<256>
    field code: string<64>
    field status: TaskStatus
    field priority: u64
    field record_audit: bool
  }

  event TaskCreated {
    workspace_id: uuid
    task_id: u64
    priority: u64
  }

  aggregate Work {
    root Workspace
    child Task
    child TaskAudit
    child TaskBatchInput
    partition_by workspace_id
    conflict_key (workspace_id)
  }

  aggregate Projects {
    root Project
    partition_by workspace_id
    conflict_key (workspace_id, project_id)
  }

  aggregate Sprints {
    root Sprint
    partition_by workspace_id
    conflict_key (workspace_id, sprint_id)
  }

  command CreateProject {
    input request_id: string<128>
    input workspace_id: uuid
    input project_id: u64
    input name: string<64>
    input api_token: string<128>
    input embedding: vector<32>
    input submitted_model: string<128>
    input submitted_version: string<128>
    idempotency_key request_id
    create Project(workspace_id, project_id) as p else Exists {}
    set p.name = name
    set p.api_token = api_token
    embed p.embedding = embedding from (submitted_model, submitted_version)
    return Created { project_id: project_id }
  }

  command CreateTaskInSprint {
    input request_id: string<128>
    input workspace_id: uuid
    input task_id: u64
    input project_id: u64
    input sprint_id: u64
    input title: string<120>
    input summary: string<256>
    input code: string<64>
    input status: TaskStatus
    input priority: u64
    input embedding: vector<32>
    input submitted_model: string<128>
    input submitted_version: string<128>
    input due_at: optional<timestamp>
    input notes: optional<string<256>>
    idempotency_key request_id
    init_or_mutate Workspace(workspace_id) as ws initialize {
      name: "default",
      task_count: 0,
    }
    init_or_mutate Sprint(workspace_id, sprint_id) as sp initialize {
      assigned_count: 0,
    }
    create Task(workspace_id, task_id) as t else Exists {}
    set t.project_id = project_id
    set t.title = title
    set t.summary = summary
    set t.code = code
    set t.status = status
    set t.priority = priority
    set t.wide_notes = ""
    set t.due_at = due_at
    set t.notes = notes
    embed t.embedding = embedding from (submitted_model, submitted_version)
    set ws.task_count = ws.task_count + 1
    set sp.assigned_count = sp.assigned_count + 1
    emit TaskCreated { workspace_id: workspace_id, task_id: task_id, priority: priority }
    return Created { task_id: task_id }
  }

  bulk command BulkIngestTasks {
    input request_id: string<128>
    input workspace_id: uuid
    input items: list<TaskBatchInput, 1..64>
    input embedding: vector<32>
    input submitted_model: string<128>
    input submitted_version: string<128>
    idempotency_key request_id
    read Workspace(workspace_id) as ws else MissingWorkspace {}
    for item in items {
      observe_or_initialize Task(workspace_id, item.task_id) as t initialize {
        project_id: item.project_id,
        title: "",
        summary: "",
        code: "",
        status: TaskStatus.Open,
        priority: 0,
        wide_notes: "",
        due_at: null,
        notes: null,
      }
      decide t {
        when item.record_audit == true => apply {
          init_or_mutate TaskAudit(workspace_id, item.task_id) as audit initialize {
            hits: 0,
            last_note: "",
          }
          set audit.hits = audit.hits + 1
          overwrite audit.last_note = ""
          overwrite t.project_id = item.project_id
          overwrite t.title = item.title
          overwrite t.summary = item.summary
          overwrite t.code = item.code
          overwrite t.status = item.status
          overwrite t.priority = item.priority
          overwrite t.wide_notes = ""
          embed t.embedding = embedding from (submitted_model, submitted_version)
        }
        else => apply {
          overwrite t.project_id = item.project_id
          overwrite t.title = item.title
          overwrite t.summary = item.summary
          overwrite t.code = item.code
          overwrite t.status = item.status
          overwrite t.priority = item.priority
          overwrite t.wide_notes = ""
          embed t.embedding = embedding from (submitted_model, submitted_version)
        }
      }
    }
    return Ingested {}
  }
}
"#;

const CONTRACT_V3: &str = r#"
contract KitchenSink version 3 {
  enum TaskStatus { Open, InProgress, Done }
  enum TaskSort { PriorityDesc, TitleAsc }

  entity Workspace {
    key (workspace_id: uuid)
    field name: string<64>
    field task_count: u64
  }

  entity Project {
    key (workspace_id: uuid, project_id: u64)
    field name: string<64>
    field secret api_token: string<128>
    vector_field embedding(32, cosine, (name), staleness_slo 60, model "ks-proj", current_version "v1", replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000, ann_threshold 16, recall_target_bps 9500)
  }

  entity Sprint {
    key (workspace_id: uuid, sprint_id: u64)
    field assigned_count: u64
  }

  entity Task {
    key (workspace_id: uuid, task_id: u64)
    field project_id: u64
    field title: string<120>
    field summary: string<256>
    field code: string<64>
    field status: TaskStatus
    field priority: u64
    field wide_notes: string<8000>
    field due_at: optional<timestamp>
    field notes: optional<string<256>>
    field archived: bool

    index by_priority (workspace_id, priority, task_id)
    index by_status_priority (workspace_id, status, priority, task_id)
    index by_title (workspace_id, title, task_id) text_key(title, binary_utf8_v1)
    index by_status_title (workspace_id, status, title, task_id) text_key(title, binary_utf8_v1)
    index by_project (workspace_id, project_id, task_id)
    index by_due (workspace_id, due_at, task_id) presence(due_at)
    index by_archived_priority (workspace_id, archived, priority, task_id)

    vector_field embedding(32, cosine, (title, summary), staleness_slo 60, model "ks-embed", current_version "v1", replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000, ann_threshold 64, recall_target_bps 9500)
    text_index search((title weight 10, summary weight 5), analyzer english_stem_v2, staleness_slo 60, replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000, result boolean_v1, max_terms 16, max_candidates 10000, max_results 2000)
    pattern_index by_code_pattern(
      code, profile unicode_fold_v1,
      operators (equals, starts_with, ends_with, contains, like, ilike, not_like, not_ilike, matches_regex),
      max_source_bytes 64, max_matched_bytes 2048, max_rows 1024,
      max_total_matched_bytes 4194304, max_grams_per_row 64,
      max_distinct_grams 65535, max_postings 262144, max_postings_bytes 4194304,
      max_pattern_bytes 64, max_pattern_atoms 128, max_candidates 500,
      max_verification_bytes 4194304, max_results 200, staleness_slo 60,
      replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000,
      retained_generations 8
    )
  }

  entity TaskAudit {
    key (workspace_id: uuid, audit_id: u64)
    field hits: u64
    field last_note: string<8000>
  }

  entity TaskBatchInput {
    key (workspace_id: uuid, task_id: u64)
    field project_id: u64
    field title: string<120>
    field summary: string<256>
    field code: string<64>
    field status: TaskStatus
    field priority: u64
    field record_audit: bool
  }

  event TaskCreated {
    workspace_id: uuid
    task_id: u64
    priority: u64
  }

  aggregate Work {
    root Workspace
    child Task
    child TaskAudit
    child TaskBatchInput
    partition_by workspace_id
    conflict_key (workspace_id)
  }

  aggregate Projects {
    root Project
    partition_by workspace_id
    conflict_key (workspace_id, project_id)
  }

  aggregate Sprints {
    root Sprint
    partition_by workspace_id
    conflict_key (workspace_id, sprint_id)
  }

  command CreateProject {
    input request_id: string<128>
    input workspace_id: uuid
    input project_id: u64
    input name: string<64>
    input api_token: string<128>
    input embedding: vector<32>
    input submitted_model: string<128>
    input submitted_version: string<128>
    idempotency_key request_id
    create Project(workspace_id, project_id) as p else Exists {}
    set p.name = name
    set p.api_token = api_token
    embed p.embedding = embedding from (submitted_model, submitted_version)
    return Created { project_id: project_id }
  }

  command CreateTaskInSprint {
    input request_id: string<128>
    input workspace_id: uuid
    input task_id: u64
    input project_id: u64
    input sprint_id: u64
    input title: string<120>
    input summary: string<256>
    input code: string<64>
    input status: TaskStatus
    input priority: u64
    input embedding: vector<32>
    input submitted_model: string<128>
    input submitted_version: string<128>
    input due_at: optional<timestamp>
    input notes: optional<string<256>>
    input archived: optional<bool>
    idempotency_key request_id
    init_or_mutate Workspace(workspace_id) as ws initialize {
      name: "default",
      task_count: 0,
    }
    init_or_mutate Sprint(workspace_id, sprint_id) as sp initialize {
      assigned_count: 0,
    }
    create Task(workspace_id, task_id) as t else Exists {}
    set t.project_id = project_id
    set t.title = title
    set t.summary = summary
    set t.code = code
    set t.status = status
    set t.priority = priority
    set t.wide_notes = ""
    set t.due_at = due_at
    set t.notes = notes
    set t.archived = false
    embed t.embedding = embedding from (submitted_model, submitted_version)
    set ws.task_count = ws.task_count + 1
    set sp.assigned_count = sp.assigned_count + 1
    emit TaskCreated { workspace_id: workspace_id, task_id: task_id, priority: priority }
    return Created { task_id: task_id }
  }

  command ArchiveTask {
    input request_id: string<128>
    input workspace_id: uuid
    input task_id: u64
    idempotency_key request_id
    mutate Task(workspace_id, task_id) as t else Missing {}
    overwrite t.archived = true
    return Archived { task_id: task_id }
  }

  bulk command BulkIngestTasks {
    input request_id: string<128>
    input workspace_id: uuid
    input items: list<TaskBatchInput, 1..64>
    input embedding: vector<32>
    input submitted_model: string<128>
    input submitted_version: string<128>
    idempotency_key request_id
    read Workspace(workspace_id) as ws else MissingWorkspace {}
    for item in items {
      observe_or_initialize Task(workspace_id, item.task_id) as t initialize {
        project_id: item.project_id,
        title: "",
        summary: "",
        code: "",
        status: TaskStatus.Open,
        priority: 0,
        wide_notes: "",
        due_at: null,
        notes: null,
        archived: false,
      }
      decide t {
        when item.record_audit == true => apply {
          init_or_mutate TaskAudit(workspace_id, item.task_id) as audit initialize {
            hits: 0,
            last_note: "",
          }
          set audit.hits = audit.hits + 1
          overwrite audit.last_note = ""
          overwrite t.project_id = item.project_id
          overwrite t.title = item.title
          overwrite t.summary = item.summary
          overwrite t.code = item.code
          overwrite t.status = item.status
          overwrite t.priority = item.priority
          overwrite t.wide_notes = ""
          embed t.embedding = embedding from (submitted_model, submitted_version)
        }
        else => apply {
          overwrite t.project_id = item.project_id
          overwrite t.title = item.title
          overwrite t.summary = item.summary
          overwrite t.code = item.code
          overwrite t.status = item.status
          overwrite t.priority = item.priority
          overwrite t.wide_notes = ""
          embed t.embedding = embedding from (submitted_model, submitted_version)
        }
      }
    }
    return Ingested {}
  }
}
"#;

const MIGRATION_V2_TO_V3: &str = r#"
migration KitchenSink from 2 to 3 {
  transform Task {
    set archived = false
  }
}
"#;

const CONTRACT_V4: &str = r#"
contract KitchenSink version 4 {
  enum TaskStatus { Open, InProgress, Done }
  enum TaskSort { PriorityDesc, TitleAsc }

  entity Workspace {
    key (workspace_id: uuid)
    field name: string<64>
    field task_count: u64
  }

  entity Project {
    key (workspace_id: uuid, project_id: u64)
    field name: string<64>
    field secret api_token: string<128>
    vector_field embedding(32, cosine, (name), staleness_slo 60, model "ks-proj", current_version "v1", replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000, ann_threshold 16, recall_target_bps 9500)
  }

  entity Sprint {
    key (workspace_id: uuid, sprint_id: u64)
    field assigned_count: u64
  }

  entity Task {
    key (workspace_id: uuid, task_id: u64)
    field project_id: u64
    field title: string<120>
    field summary: string<256>
    field code: string<64>
    field status: TaskStatus
    field priority: u64
    field wide_notes: string<8000>
    field due_at: optional<timestamp>
    field notes: optional<string<256>>
    field archived: bool
    field label: optional<string<64>>

    index by_priority (workspace_id, priority, task_id)
    index by_status_priority (workspace_id, status, priority, task_id)
    index by_title (workspace_id, title, task_id) text_key(title, binary_utf8_v1)
    index by_status_title (workspace_id, status, title, task_id) text_key(title, binary_utf8_v1)
    index by_project (workspace_id, project_id, task_id)
    index by_due (workspace_id, due_at, task_id) presence(due_at)
    index by_archived_priority (workspace_id, archived, priority, task_id)

    vector_field embedding(32, cosine, (title, summary), staleness_slo 60, model "ks-embed", current_version "v1", replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000, ann_threshold 64, recall_target_bps 9500)
    text_index search((title weight 10, summary weight 5), analyzer english_stem_v2, staleness_slo 60, replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000, result boolean_v1, max_terms 16, max_candidates 10000, max_results 2000)
    pattern_index by_code_pattern(
      code, profile unicode_fold_v1,
      operators (equals, starts_with, ends_with, contains, like, ilike, not_like, not_ilike, matches_regex),
      max_source_bytes 64, max_matched_bytes 2048, max_rows 1024,
      max_total_matched_bytes 4194304, max_grams_per_row 64,
      max_distinct_grams 65535, max_postings 262144, max_postings_bytes 4194304,
      max_pattern_bytes 64, max_pattern_atoms 128, max_candidates 500,
      max_verification_bytes 4194304, max_results 200, staleness_slo 60,
      replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000,
      retained_generations 8
    )
  }

  entity TaskAudit {
    key (workspace_id: uuid, audit_id: u64)
    field hits: u64
    field last_note: string<8000>
  }

  entity TaskBatchInput {
    key (workspace_id: uuid, task_id: u64)
    field project_id: u64
    field title: string<120>
    field summary: string<256>
    field code: string<64>
    field status: TaskStatus
    field priority: u64
    field record_audit: bool
  }

  event TaskCreated {
    workspace_id: uuid
    task_id: u64
    priority: u64
  }

  aggregate Work {
    root Workspace
    child Task
    child TaskAudit
    child TaskBatchInput
    partition_by workspace_id
    conflict_key (workspace_id)
  }

  aggregate Projects {
    root Project
    partition_by workspace_id
    conflict_key (workspace_id, project_id)
  }

  aggregate Sprints {
    root Sprint
    partition_by workspace_id
    conflict_key (workspace_id, sprint_id)
  }

  command CreateProject {
    input request_id: string<128>
    input workspace_id: uuid
    input project_id: u64
    input name: string<64>
    input api_token: string<128>
    input embedding: vector<32>
    input submitted_model: string<128>
    input submitted_version: string<128>
    idempotency_key request_id
    create Project(workspace_id, project_id) as p else Exists {}
    set p.name = name
    set p.api_token = api_token
    embed p.embedding = embedding from (submitted_model, submitted_version)
    return Created { project_id: project_id }
  }

  command CreateTaskInSprint {
    input request_id: string<128>
    input workspace_id: uuid
    input task_id: u64
    input project_id: u64
    input sprint_id: u64
    input title: string<120>
    input summary: string<256>
    input code: string<64>
    input status: TaskStatus
    input priority: u64
    input embedding: vector<32>
    input submitted_model: string<128>
    input submitted_version: string<128>
    input due_at: optional<timestamp>
    input notes: optional<string<256>>
    input archived: optional<bool>
    input label: optional<string<64>>
    idempotency_key request_id
    init_or_mutate Workspace(workspace_id) as ws initialize {
      name: "default",
      task_count: 0,
    }
    init_or_mutate Sprint(workspace_id, sprint_id) as sp initialize {
      assigned_count: 0,
    }
    create Task(workspace_id, task_id) as t else Exists {}
    set t.project_id = project_id
    set t.title = title
    set t.summary = summary
    set t.code = code
    set t.status = status
    set t.priority = priority
    set t.wide_notes = ""
    set t.due_at = due_at
    set t.notes = notes
    set t.archived = false
    set t.label = label
    embed t.embedding = embedding from (submitted_model, submitted_version)
    set ws.task_count = ws.task_count + 1
    set sp.assigned_count = sp.assigned_count + 1
    emit TaskCreated { workspace_id: workspace_id, task_id: task_id, priority: priority }
    return Created { task_id: task_id }
  }

  command ArchiveTask {
    input request_id: string<128>
    input workspace_id: uuid
    input task_id: u64
    idempotency_key request_id
    mutate Task(workspace_id, task_id) as t else Missing {}
    overwrite t.archived = true
    return Archived { task_id: task_id }
  }

  bulk command BulkIngestTasks {
    input request_id: string<128>
    input workspace_id: uuid
    input items: list<TaskBatchInput, 1..64>
    input embedding: vector<32>
    input submitted_model: string<128>
    input submitted_version: string<128>
    idempotency_key request_id
    read Workspace(workspace_id) as ws else MissingWorkspace {}
    for item in items {
      observe_or_initialize Task(workspace_id, item.task_id) as t initialize {
        project_id: item.project_id,
        title: "",
        summary: "",
        code: "",
        status: TaskStatus.Open,
        priority: 0,
        wide_notes: "",
        due_at: null,
        notes: null,
        archived: false,
        label: null,
      }
      decide t {
        when item.record_audit == true => apply {
          init_or_mutate TaskAudit(workspace_id, item.task_id) as audit initialize {
            hits: 0,
            last_note: "",
          }
          set audit.hits = audit.hits + 1
          overwrite audit.last_note = ""
          overwrite t.project_id = item.project_id
          overwrite t.title = item.title
          overwrite t.summary = item.summary
          overwrite t.code = item.code
          overwrite t.status = item.status
          overwrite t.priority = item.priority
          overwrite t.wide_notes = ""
          embed t.embedding = embedding from (submitted_model, submitted_version)
        }
        else => apply {
          overwrite t.project_id = item.project_id
          overwrite t.title = item.title
          overwrite t.summary = item.summary
          overwrite t.code = item.code
          overwrite t.status = item.status
          overwrite t.priority = item.priority
          overwrite t.wide_notes = ""
          embed t.embedding = embedding from (submitted_model, submitted_version)
        }
      }
    }
    return Ingested {}
  }
}
"#;

// ===========================================================================
// Shared Named Queries + Reactive Watch (Non-Alphabetical Parameter Order)
// ===========================================================================

const Q_TASK_BOARD_DYNAMIC: &str = r#"
query TaskBoardDynamic(
  $workspace_id: Task.workspace_id,
  $status: Task.status?,
  $sort: TaskSort,
  $limit: Limit<50> = 10,
  $cursor: Cursor?
) {
  many tasks from Task
    where workspace_id == $workspace_id
      && when $status { status == $status }
    order by $sort {
      PriorityDesc: priority desc, task_id desc;
      TitleAsc: title asc, task_id asc;
    }
    take $limit after $cursor
  return Found {
    tasks: tasks { task_id project_id title status priority }
  }
  outcomes Found
}
"#;

const Q_TASK_TABLE_EXACT: &str = r#"
query TaskTableExact(
  $workspace_id: Task.workspace_id,
  $status: Task.status?,
  $search: Task.title?,
  $limit: Limit<50> = 10,
  $offset: u64 = 0
) {
  many tasks from Task
    where workspace_id == $workspace_id
      && when $status { status == $status }
      && when $search { title contains $search }
    order by priority desc, task_id asc
    take $limit offset $offset
  aggregate total from tasks { exact_count() as value }
  return Found {
    tasks: tasks { task_id project_id title status priority }
    total: total { value }
  }
  outcomes Found
}
"#;

const Q_NEAREST_TASKS: &str = r#"
query NearestTasks($workspace_id: Task.workspace_id, $vec: Task.embedding) {
  source projected Task.embedding
  freshness causal inherit_session_commit true max_wait_ms 5000
  many tasks from Task
    where workspace_id == $workspace_id
    nearest(embedding, $vec, 10)
  return Found { tasks: tasks { task_id title priority } }
  outcomes Found
}
"#;

const Q_HYBRID_TASKS: &str = r#"
query HybridSearchTasks(
  $workspace_id: Task.workspace_id,
  $query: Task.title,
  $vec: Task.embedding,
  $limit: Limit<50> = 10,
  $offset: u64 = 0
) {
  many tasks from Task
    where workspace_id == $workspace_id
    matching(search, conjunction, $query, hybrid_rrf_snippets_v1(embedding, $vec))
    order by task_id asc
    take $limit offset $offset
  return Found { tasks: tasks { task_id title summary } }
  outcomes Found
}
"#;

const Q_REGEX_TASKS: &str = r#"
query RegexTasks(
  $workspace_id: Task.workspace_id,
  $pattern: Task.code,
  $limit: Limit<50> = 25,
  $after: Cursor?
) {
  candidates matched: Task.task_id
    from Task.task_id using by_code_pattern
      where workspace_id == $workspace_id && code matches_regex $pattern
    within 500 else LimitExceeded
  many tasks from Task
    where workspace_id == $workspace_id && task_id in matched
    order by task_id asc
    take $limit after $after else LimitExceeded
  return Found { tasks: tasks { task_id code title } }
  outcomes Found | LimitExceeded
}
"#;

const Q_PROJECT_TASKS_FOR_WATCH: &str = r#"
query ProjectTasksForWatch(
  $workspace_id: Task.workspace_id,
  $project_id: Task.project_id
) {
  many tasks from Task
    where workspace_id == $workspace_id && project_id == $project_id
    order by task_id asc
    take 50
  return Found { tasks: tasks { workspace_id task_id project_id title priority } }
  outcomes Found
}
"#;

const Q_PROJECT_PUBLIC: &str = r#"
query ProjectPublicInfo($workspace_id: Project.workspace_id, $project_id: Project.project_id) {
  one project from Project
    where workspace_id == $workspace_id && project_id == $project_id
    else NotFound
  return Found { project: project { project_id name } }
  outcomes Found | NotFound
}
"#;

const Q_TASKS_BY_DUE: &str = r#"
query TasksByDue(
  $workspace_id: Task.workspace_id,
  $search: Task.title?,
  $limit: Limit<50> = 10,
  $offset: u64 = 0
) {
  many tasks from Task
    where workspace_id == $workspace_id
      && when $search { title contains $search }
    order by due_at asc nulls last, task_id asc
    take $limit offset $offset
  aggregate total from tasks { exact_count() as value }
  return Found {
    tasks: tasks { task_id title due_at notes }
    total: total { value }
  }
  outcomes Found
}
"#;

const Q_ACTIVE_TASKS_BY_PRIORITY: &str = r#"
query ActiveTasksByPriority(
  $workspace_id: Task.workspace_id,
  $archived: Task.archived,
  $search: Task.title?,
  $limit: Limit<50> = 10,
  $offset: u64 = 0
) {
  many tasks from Task
    where workspace_id == $workspace_id
      && archived == $archived
      && when $search { title contains $search }
    order by priority desc, task_id asc
    take $limit offset $offset
  aggregate total from tasks { exact_count() as value }
  return Found {
    tasks: tasks { task_id title priority archived }
    total: total { value }
  }
  outcomes Found
}
"#;

fn reactive_module_source(_version: u64) -> String {
    // Deliberately declare ($workspace_id, $project_id) in non-alphabetical order.
    r#"
reactive KitchenSinkLive version 1 {
  watch WatchProjectTasks(
    $workspace_id: Task.workspace_id,
    $project_id: Task.project_id
  ) query ProjectTasksForWatch updates patch;
}
"#
    .to_owned()
}

#[allow(clippy::too_many_arguments)]
fn make_create_task_cmd(
    version: u64,
    ws: [u8; 16],
    task_id: u64,
    project_id: u64,
    sprint_id: u64,
    status: &str,
    priority: u64,
    title: String,
    summary: String,
    code: String,
    due_at_ms: Option<i64>,
    notes: Option<&str>,
    label: Option<&str>,
) -> ApplicationCommand {
    let mut fields = BTreeMap::from([
        (
            "request_id".to_owned(),
            ApplicationValue::String(format!("ks-v{version}-ws{}-task-{task_id}", ws[15])),
        ),
        ("workspace_id".to_owned(), ApplicationValue::Uuid(ws.into())),
        ("task_id".to_owned(), ApplicationValue::U64(task_id)),
        ("project_id".to_owned(), ApplicationValue::U64(project_id)),
        ("sprint_id".to_owned(), ApplicationValue::U64(sprint_id)),
        ("title".to_owned(), ApplicationValue::String(title)),
        ("summary".to_owned(), ApplicationValue::String(summary)),
        ("code".to_owned(), ApplicationValue::String(code)),
        (
            "status".to_owned(),
            ApplicationValue::Enum(status.to_owned()),
        ),
        ("priority".to_owned(), ApplicationValue::U64(priority)),
        (
            "embedding".to_owned(),
            ApplicationValue::Vector(normalized_cluster_vec(32, (task_id % 8) as usize, task_id)),
        ),
        (
            "submitted_model".to_owned(),
            ApplicationValue::String("ks-embed".to_owned()),
        ),
        (
            "submitted_version".to_owned(),
            ApplicationValue::String("v1".to_owned()),
        ),
    ]);
    if version >= 2 {
        fields.insert(
            "due_at".to_owned(),
            match due_at_ms {
                Some(seconds) => ApplicationValue::Timestamp { seconds, nanos: 0 },
                None => ApplicationValue::Null,
            },
        );
        fields.insert(
            "notes".to_owned(),
            match notes {
                Some(text) => ApplicationValue::String(text.to_owned()),
                None => ApplicationValue::Null,
            },
        );
    }
    if version >= 3 {
        fields.insert("archived".to_owned(), ApplicationValue::Null);
    }
    if version >= 4 {
        fields.insert(
            "label".to_owned(),
            match label {
                Some(text) => ApplicationValue::String(text.to_owned()),
                None => ApplicationValue::Null,
            },
        );
    }
    ApplicationCommand::new("CreateTaskInSprint", Some(version), fields).expect("task cmd")
}

async fn poll_migration_succeeded(
    admin: &mut RiffDbClient,
    admin_auth: &CallMetadata,
    operation_id: riffdb_types::ContractMigrationOperationId,
) {
    let deadline = Instant::now() + Duration::from_secs(120);
    while Instant::now() < deadline {
        let resp = admin
            .get_contract_migration_operation(
                v1::GetContractMigrationOperationRequest {
                    request_id: fresh_request_id_bytes(),
                    operation_id: operation_id.into_bytes().to_vec(),
                },
                admin_auth,
            )
            .await
            .expect("poll migration");
        if let Some(v1::get_contract_migration_operation_response::Result::Found(op)) = resp.result
        {
            match v1::ContractMigrationPhase::try_from(op.phase) {
                Ok(v1::ContractMigrationPhase::Succeeded) => return,
                Ok(
                    v1::ContractMigrationPhase::FailedClosed
                    | v1::ContractMigrationPhase::FailedRolledBack,
                ) => {
                    panic!(
                        "migration failed: phase={} failure={}",
                        op.phase, op.failure
                    );
                }
                _ => {}
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("migration did not reach Succeeded within 120s");
}

async fn assert_all_core_surfaces_healthy(
    session: &VersionSession,
    ws_a: [u8; 16],
    ws_b: [u8; 16],
    expected_ws_a_total: u64,
) {
    // 1. Offset-paginated sorted table + exact total.
    let exact_tbl = session
        .query_until_ready(
            "TaskTableExact",
            BTreeMap::from([
                (
                    "workspace_id".to_owned(),
                    ApplicationValue::Uuid(ws_a.into()),
                ),
                ("limit".to_owned(), ApplicationValue::U64(10)),
                ("offset".to_owned(), ApplicationValue::U64(0)),
            ]),
            true,
        )
        .await;
    assert_eq!(exact_tbl.fields["tasks"].records.len(), 10);
    let total_val = exact_tbl.fields["total"].records[0]
        .fields
        .get("value")
        .expect("exact total");
    assert_eq!(
        *total_val,
        ApplicationValue::U64(expected_ws_a_total),
        "exact_count mismatch at v{}",
        session.contract_version
    );

    // 2. Dynamic order-by $sort table filtered by status == InProgress (PriorityDesc & TitleAsc).
    for sort_variant in ["PriorityDesc", "TitleAsc"] {
        let dyn_board = session
            .query_until_ready(
                "TaskBoardDynamic",
                BTreeMap::from([
                    (
                        "workspace_id".to_owned(),
                        ApplicationValue::Uuid(ws_a.into()),
                    ),
                    (
                        "status".to_owned(),
                        ApplicationValue::Enum("InProgress".to_owned()),
                    ),
                    (
                        "sort".to_owned(),
                        ApplicationValue::Enum(sort_variant.to_owned()),
                    ),
                    ("limit".to_owned(), ApplicationValue::U64(10)),
                ]),
                true,
            )
            .await;
        assert_eq!(dyn_board.fields["tasks"].records.len(), 10);
    }

    // 3. Multi-tenant isolation check on workspace B.
    let ws_b_table = session
        .query_until_ready(
            "TaskTableExact",
            BTreeMap::from([
                (
                    "workspace_id".to_owned(),
                    ApplicationValue::Uuid(ws_b.into()),
                ),
                ("limit".to_owned(), ApplicationValue::U64(10)),
                ("offset".to_owned(), ApplicationValue::U64(0)),
            ]),
            true,
        )
        .await;
    assert_eq!(
        ws_b_table.fields["total"].records[0].fields.get("value"),
        Some(&ApplicationValue::U64(50))
    );

    // 4. ANN vector search on child entity > 500 rows.
    let nearest = session
        .query_until_ready(
            "NearestTasks",
            BTreeMap::from([
                (
                    "workspace_id".to_owned(),
                    ApplicationValue::Uuid(ws_a.into()),
                ),
                (
                    "vec".to_owned(),
                    ApplicationValue::Vector(normalized_cluster_vec(32, 3, 999)),
                ),
            ]),
            true,
        )
        .await;
    assert_eq!(nearest.fields["tasks"].records.len(), 10);

    // 5. Hybrid BM25 + vector RRF search on child entity.
    let hybrid = session
        .query_until_ready(
            "HybridSearchTasks",
            BTreeMap::from([
                (
                    "workspace_id".to_owned(),
                    ApplicationValue::Uuid(ws_a.into()),
                ),
                (
                    "query".to_owned(),
                    ApplicationValue::String("raft failover".to_owned()),
                ),
                (
                    "vec".to_owned(),
                    ApplicationValue::Vector(normalized_cluster_vec(32, 0, 42)),
                ),
                ("limit".to_owned(), ApplicationValue::U64(10)),
                ("offset".to_owned(), ApplicationValue::U64(0)),
            ]),
            false,
        )
        .await;
    assert_eq!(hybrid.fields["tasks"].records.len(), 10);

    // 6. Pattern-index regex search on child entity (max_rows=1024 > within=500):
    //    - Selective regex ("INC-2026-010[0-9]") succeeds with exact 10 matches.
    //    - Over-candidate regex ("inc-2026-(010|020)" matching all 550+ rows' mandatory
    //      prefix grams > max_candidates=500) must fail with ResponseTooLarge (NOT InputInvalid).
    let regex = session
        .query_until_ready(
            "RegexTasks",
            BTreeMap::from([
                (
                    "workspace_id".to_owned(),
                    ApplicationValue::Uuid(ws_a.into()),
                ),
                (
                    "pattern".to_owned(),
                    ApplicationValue::String(r"INC-2026-010[0-9]".to_owned()),
                ),
                ("limit".to_owned(), ApplicationValue::U64(25)),
            ]),
            false,
        )
        .await;
    assert_eq!(
        regex.fields["tasks"].records.len(),
        10,
        "selective regex pattern_index search must return 10 matching incident codes at v{}",
        session.contract_version
    );

    let over_candidates = session
        .transport
        .clone()
        .execute_named_query_shared(
            NamedQuery::new(
                session.selector(),
                "RegexTasks".to_owned(),
                Some(session.query_module_hash),
                BTreeMap::from([
                    (
                        "workspace_id".to_owned(),
                        ApplicationValue::Uuid(ws_a.into()),
                    ),
                    (
                        "pattern".to_owned(),
                        ApplicationValue::String(r"inc-2026-(010|020)".to_owned()),
                    ),
                    ("limit".to_owned(), ApplicationValue::U64(25)),
                ]),
                None,
            )
            .expect("over-candidate regex query"),
            &session.metadata,
        )
        .await
        .expect_err("over-candidate regex (> max_candidates=500) must fail closed");
    assert!(
        matches!(
            &over_candidates,
            ApplicationClientError::Client(err)
                if err.application_error().is_some_and(|ae| {
                    ae.code() == ApplicationErrorCode::ResponseTooLarge
                })
        ),
        "over-candidate pattern_index query must return ResponseTooLarge, got: {over_candidates:?}"
    );

    // 7. Secret-bearing root entity public query succeeds without revealing secret field.
    let proj = session
        .query_until_ready(
            "ProjectPublicInfo",
            BTreeMap::from([
                (
                    "workspace_id".to_owned(),
                    ApplicationValue::Uuid(ws_a.into()),
                ),
                ("project_id".to_owned(), ApplicationValue::U64(1)),
            ]),
            true,
        )
        .await;
    assert_eq!(proj.fields["project"].records.len(), 1);
    assert!(
        !proj.fields["project"].records[0]
            .fields
            .contains_key("api_token"),
        "secret field api_token must never appear in public projection"
    );
}

#[tokio::test]
async fn kitchen_sink_multi_tenant_app_evolves_v1_through_v4_with_migration_and_restart() {
    let tmp = TempDir::new().expect("tempdir");
    let daemon = LiveDaemon::spawn(tmp.path());
    let (mut admin, admin_auth) = VersionSession::connect_admin(&daemon).await;

    let ws_a = ws_uuid(1);
    let ws_b = ws_uuid(2);

    // =========================================================================
    // VERSION 1: Initial deployment + 600 populated tasks (>500 in ws_a)
    // =========================================================================
    let v1_bundle = compile_contract_source(CONTRACT_V1).expect("compile KitchenSink v1");
    let deploy_v1 = admin
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: fresh_request_id_bytes(),
                source: CONTRACT_V1.to_owned(),
                expected_active_version: None,
                expected_active_bundle_hash: Vec::new(),
                expected_candidate_bundle_hash: v1_bundle.bundle_hash().into_bytes().to_vec(),
                retire_serving_versions_before: None,
            },
            &admin_auth,
        )
        .await
        .expect("deploy v1");
    assert!(matches!(
        deploy_v1.result,
        Some(v1::deploy_contract_response::Result::Activated(_))
    ));

    let v1_queries = vec![
        ("TaskBoardDynamic", Q_TASK_BOARD_DYNAMIC),
        ("TaskTableExact", Q_TASK_TABLE_EXACT),
        ("NearestTasks", Q_NEAREST_TASKS),
        ("HybridSearchTasks", Q_HYBRID_TASKS),
        ("RegexTasks", Q_REGEX_TASKS),
        ("ProjectTasksForWatch", Q_PROJECT_TASKS_FOR_WATCH),
        ("ProjectPublicInfo", Q_PROJECT_PUBLIC),
    ];
    let v1_commands = ["CreateProject", "CreateTaskInSprint", "BulkIngestTasks"];
    let v1_watches = ["WatchProjectTasks"];
    let s1 = VersionSession::publish_and_bind(
        &daemon,
        admin,
        admin_auth,
        std::slice::from_ref(&v1_bundle),
        1,
        &v1_queries,
        &reactive_module_source(1),
        &v1_commands,
        &v1_watches,
    )
    .await;

    // Seed secret-bearing Project on both workspaces.
    s1.run_commands_concurrent(vec![
        ApplicationCommand::new(
            "CreateProject",
            Some(1),
            BTreeMap::from([
                (
                    "request_id".to_owned(),
                    ApplicationValue::String("proj-a-1".to_owned()),
                ),
                (
                    "workspace_id".to_owned(),
                    ApplicationValue::Uuid(ws_a.into()),
                ),
                ("project_id".to_owned(), ApplicationValue::U64(1)),
                (
                    "name".to_owned(),
                    ApplicationValue::String("Core Platform".to_owned()),
                ),
                (
                    "api_token".to_owned(),
                    ApplicationValue::String("sk_live_never_leak_0001".to_owned()),
                ),
                (
                    "embedding".to_owned(),
                    ApplicationValue::Vector(normalized_cluster_vec(32, 0, 1)),
                ),
                (
                    "submitted_model".to_owned(),
                    ApplicationValue::String("ks-proj".to_owned()),
                ),
                (
                    "submitted_version".to_owned(),
                    ApplicationValue::String("v1".to_owned()),
                ),
            ]),
        )
        .expect("proj cmd"),
    ])
    .await;

    // Populate 520 tasks in workspace A via cross-aggregate CreateTaskInSprint + 50 in workspace B.
    let mut seed_cmds = Vec::with_capacity(570);
    for id in 1..=520_u64 {
        let status = match id % 3 {
            0 => "Open",
            1 => "InProgress",
            _ => "Done",
        };
        seed_cmds.push(make_create_task_cmd(
            1,
            ws_a,
            id,
            if id <= 5 { 99 } else { (id % 5) + 1 },
            (id % 4) + 1,
            status,
            (id % 10) + 1,
            format!("Task #{id:04} raft failover check"),
            format!("Verify deterministic raft failover and quorum durability for item {id}"),
            format!("INC-2026-{id:04}"),
            None,
            None,
            None,
        ));
    }
    for id in 1..=50_u64 {
        seed_cmds.push(make_create_task_cmd(
            1,
            ws_b,
            id,
            1,
            1,
            "Open",
            5,
            format!("Tenant B task #{id:04}"),
            format!("Isolated workspace B document #{id}"),
            format!("WSB-2026-{id:04}"),
            None,
            None,
            None,
        ));
    }
    s1.run_commands_concurrent(seed_cmds).await;

    // Add 30 more tasks in workspace A via BulkIngestTasks (conditional decide + init_or_mutate + string<8000> literal).
    let bulk_items: Vec<ApplicationValue> = (521..=550_u64)
        .map(|id| {
            ApplicationValue::Record(BTreeMap::from([
                (
                    "workspace_id".to_owned(),
                    ApplicationValue::Uuid(ws_a.into()),
                ),
                ("task_id".to_owned(), ApplicationValue::U64(id)),
                ("project_id".to_owned(), ApplicationValue::U64(2)),
                (
                    "title".to_owned(),
                    ApplicationValue::String(format!("Bulk task #{id:04}")),
                ),
                (
                    "summary".to_owned(),
                    ApplicationValue::String("Bulk ingested task without embedding".to_owned()),
                ),
                (
                    "code".to_owned(),
                    ApplicationValue::String(format!("INC-2026-{id:04}")),
                ),
                (
                    "status".to_owned(),
                    ApplicationValue::Enum("Open".to_owned()),
                ),
                ("priority".to_owned(), ApplicationValue::U64(3)),
                (
                    "record_audit".to_owned(),
                    ApplicationValue::Bool(id % 2 == 1),
                ),
            ]))
        })
        .collect();
    let bulk_resp = s1
        .transport
        .clone()
        .execute_command(
            ApplicationCommand::new(
                "BulkIngestTasks",
                Some(1),
                BTreeMap::from([
                    (
                        "request_id".to_owned(),
                        ApplicationValue::String("ks-v1-bulk-1".to_owned()),
                    ),
                    (
                        "workspace_id".to_owned(),
                        ApplicationValue::Uuid(ws_a.into()),
                    ),
                    ("items".to_owned(), ApplicationValue::List(bulk_items)),
                    (
                        "embedding".to_owned(),
                        ApplicationValue::Vector(normalized_cluster_vec(32, 4, 777)),
                    ),
                    (
                        "submitted_model".to_owned(),
                        ApplicationValue::String("ks-embed".to_owned()),
                    ),
                    (
                        "submitted_version".to_owned(),
                        ApplicationValue::String("v1".to_owned()),
                    ),
                ]),
            )
            .expect("bulk cmd"),
            s1.attempts,
            &s1.metadata,
        )
        .await
        .expect("bulk ingest v1");
    assert_eq!(bulk_resp.outcome.as_deref(), Some("Ingested"));

    // Verify all v1 queries + live non-alphabetical watch (triggers task 551 in project 99).
    assert_all_core_surfaces_healthy(&s1, ws_a, ws_b, 550).await;
    s1.verify_non_alphabetical_live_watch(
        ws_a,
        99,
        make_create_task_cmd(
            1,
            ws_a,
            551,
            99,
            1,
            "Open",
            9,
            "Live watch v1 task".to_owned(),
            "raft failover live watch v1".to_owned(),
            "INC-2026-0551".to_owned(),
            None,
            None,
            None,
        ),
    )
    .await;

    // =========================================================================
    // VERSION 2: Additive schema evolution (optional due_at + notes + index)
    // =========================================================================
    let v2_bundle =
        compile_contract_successor(CONTRACT_V2, &v1_bundle).expect("compile KitchenSink v2");
    let mut admin = s1.admin;
    let admin_auth = s1.admin_auth;
    let deploy_v2 = admin
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: fresh_request_id_bytes(),
                source: CONTRACT_V2.to_owned(),
                expected_active_version: Some(1),
                expected_active_bundle_hash: v1_bundle.bundle_hash().into_bytes().to_vec(),
                expected_candidate_bundle_hash: v2_bundle.bundle_hash().into_bytes().to_vec(),
                retire_serving_versions_before: None,
            },
            &admin_auth,
        )
        .await
        .expect("deploy v2 (must not fail with RDB-K100 on text_index)");
    assert!(
        matches!(
            deploy_v2.result,
            Some(v1::deploy_contract_response::Result::Activated(_))
        ),
        "deploy_v2 failed: {deploy_v2:?}"
    );

    let v2_queries = vec![
        ("TaskBoardDynamic", Q_TASK_BOARD_DYNAMIC),
        ("TaskTableExact", Q_TASK_TABLE_EXACT),
        ("NearestTasks", Q_NEAREST_TASKS),
        ("HybridSearchTasks", Q_HYBRID_TASKS),
        ("RegexTasks", Q_REGEX_TASKS),
        ("ProjectTasksForWatch", Q_PROJECT_TASKS_FOR_WATCH),
        ("ProjectPublicInfo", Q_PROJECT_PUBLIC),
    ];
    let lineage_v2 = vec![v1_bundle.clone(), v2_bundle.clone()];
    let s2 = VersionSession::publish_and_bind(
        &daemon,
        admin,
        admin_auth,
        &lineage_v2,
        2,
        &v2_queries,
        &reactive_module_source(2),
        &v1_commands,
        &v1_watches,
    )
    .await;

    // Write a v2 task with an explicit due_at and notes; verify all core surfaces & watch on v2.
    s2.verify_non_alphabetical_live_watch(
        ws_a,
        99,
        make_create_task_cmd(
            2,
            ws_a,
            552,
            99,
            1,
            "InProgress",
            10,
            "Urgent v2 due task".to_owned(),
            "raft failover urgent due date v2".to_owned(),
            "INC-2026-0552".to_owned(),
            Some(1_800_000_000),
            Some("added in v2"),
            None,
        ),
    )
    .await;
    assert_all_core_surfaces_healthy(&s2, ws_a, ws_b, 552).await;

    // =========================================================================
    // VERSION 3: Online Gate-A Migration (.riffm) adding required indexed `archived: bool`
    // =========================================================================
    let (v3_bundle, mig_v2_v3) = compile_contract_migration_successor_with_source(
        CONTRACT_V3,
        MIGRATION_V2_TO_V3,
        &v2_bundle,
    )
    .expect("compile KitchenSink v3 + migration");

    let mut admin = s2.admin;
    let admin_auth = s2.admin_auth;
    let v3_bytes = v3_bundle.canonical_bytes().to_vec();
    let mig_bytes = mig_v2_v3.canonical_bytes().to_vec();

    let check_op = CheckContractMigration::new(
        generate_contract_migration_operation_id().expect("op id"),
        v3_bytes.clone(),
        mig_bytes.clone(),
    )
    .expect("check migration req");
    let check_resp = admin
        .check_contract_migration_with_retry(
            &check_op,
            AttemptBudget::new(1).expect("budget"),
            &admin_auth,
        )
        .await
        .expect("check_contract_migration");
    let check_phase = check_resp
        .operation
        .as_ref()
        .map(|op| v1::ContractMigrationPhase::try_from(op.phase));
    assert!(
        matches!(check_phase, Some(Ok(v1::ContractMigrationPhase::Succeeded))),
        "migration preflight check failed: {:?}",
        check_resp.operation
    );

    let apply_id = generate_contract_migration_operation_id().expect("apply op id");
    let apply_op =
        ApplyContractMigration::new(apply_id, v3_bytes, mig_bytes, mig_v2_v3.bundle_hash())
            .expect("apply migration req");
    let apply_resp = admin
        .apply_contract_migration_with_retry(
            &apply_op,
            AttemptBudget::new(1).expect("budget"),
            &admin_auth,
        )
        .await
        .expect("apply_contract_migration");
    assert_eq!(
        apply_resp.disposition,
        v1::ContractMigrationStartDisposition::Accepted as i32
    );
    poll_migration_succeeded(&mut admin, &admin_auth, apply_id).await;

    let v3_queries = vec![
        ("TaskBoardDynamic", Q_TASK_BOARD_DYNAMIC),
        ("TaskTableExact", Q_TASK_TABLE_EXACT),
        ("NearestTasks", Q_NEAREST_TASKS),
        ("HybridSearchTasks", Q_HYBRID_TASKS),
        ("RegexTasks", Q_REGEX_TASKS),
        ("ProjectTasksForWatch", Q_PROJECT_TASKS_FOR_WATCH),
        ("ProjectPublicInfo", Q_PROJECT_PUBLIC),
        ("TasksByDue", Q_TASKS_BY_DUE),
        ("ActiveTasksByPriority", Q_ACTIVE_TASKS_BY_PRIORITY),
    ];
    let v3_commands = [
        "CreateProject",
        "CreateTaskInSprint",
        "ArchiveTask",
        "BulkIngestTasks",
    ];
    let lineage_v3 = vec![v1_bundle.clone(), v2_bundle.clone(), v3_bundle.clone()];
    let s3 = VersionSession::publish_and_bind(
        &daemon,
        admin,
        admin_auth,
        &lineage_v3,
        3,
        &v3_queries,
        &reactive_module_source(3),
        &v3_commands,
        &v1_watches,
    )
    .await;

    // Archive task #1 and verify ActiveTasksByPriority reflects 551 active rows out of 552 total.
    let arch_resp = s3
        .transport
        .clone()
        .execute_command(
            ApplicationCommand::new(
                "ArchiveTask",
                Some(3),
                BTreeMap::from([
                    (
                        "request_id".to_owned(),
                        ApplicationValue::String("ks-v3-archive-1".to_owned()),
                    ),
                    (
                        "workspace_id".to_owned(),
                        ApplicationValue::Uuid(ws_a.into()),
                    ),
                    ("task_id".to_owned(), ApplicationValue::U64(1)),
                ]),
            )
            .expect("archive cmd"),
            s3.attempts,
            &s3.metadata,
        )
        .await
        .expect("archive task");
    assert_eq!(arch_resp.outcome.as_deref(), Some("Archived"));

    let active_v3 = s3
        .query_until_ready(
            "ActiveTasksByPriority",
            BTreeMap::from([
                (
                    "workspace_id".to_owned(),
                    ApplicationValue::Uuid(ws_a.into()),
                ),
                ("archived".to_owned(), ApplicationValue::Bool(false)),
                ("limit".to_owned(), ApplicationValue::U64(10)),
                ("offset".to_owned(), ApplicationValue::U64(0)),
            ]),
            true,
        )
        .await;
    assert_eq!(
        active_v3.fields["total"].records[0].fields.get("value"),
        Some(&ApplicationValue::U64(551)),
        "after migrating 552 tasks to archived=false and archiving 1, 551 must remain active"
    );

    // Also verify the newly migrated presence(due_at) index sorts v2 task #552 ahead of v1 null rows!
    let by_due_v3 = s3
        .query_until_ready(
            "TasksByDue",
            BTreeMap::from([
                (
                    "workspace_id".to_owned(),
                    ApplicationValue::Uuid(ws_a.into()),
                ),
                ("limit".to_owned(), ApplicationValue::U64(5)),
                ("offset".to_owned(), ApplicationValue::U64(0)),
            ]),
            true,
        )
        .await;
    assert_eq!(
        by_due_v3.fields["tasks"].records[0].fields.get("task_id"),
        Some(&ApplicationValue::U64(552)),
        "v2 task with due_at must sort ahead of v1 null-normalized tasks under nulls last"
    );
    assert_eq!(
        by_due_v3.fields["tasks"].records[1].fields.get("due_at"),
        Some(&ApplicationValue::Null),
        "pre-v2 rows must normalize absent optional due_at to Null"
    );

    s3.verify_non_alphabetical_live_watch(
        ws_a,
        99,
        make_create_task_cmd(
            3,
            ws_a,
            553,
            99,
            1,
            "Open",
            8,
            "Post-migration v3 task".to_owned(),
            "raft failover post-migration v3".to_owned(),
            "INC-2026-0553".to_owned(),
            None,
            None,
            None,
        ),
    )
    .await;
    assert_all_core_surfaces_healthy(&s3, ws_a, ws_b, 553).await;

    // =========================================================================
    // VERSION 4: Post-migration additive evolution + Clean SIGTERM Restart
    // =========================================================================
    let v4_bundle =
        compile_contract_successor(CONTRACT_V4, &v3_bundle).expect("compile KitchenSink v4");
    let mut admin = s3.admin;
    let admin_auth = s3.admin_auth;
    let deploy_v4 = admin
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: fresh_request_id_bytes(),
                source: CONTRACT_V4.to_owned(),
                expected_active_version: Some(3),
                expected_active_bundle_hash: v3_bundle.bundle_hash().into_bytes().to_vec(),
                expected_candidate_bundle_hash: v4_bundle.bundle_hash().into_bytes().to_vec(),
                retire_serving_versions_before: None,
            },
            &admin_auth,
        )
        .await
        .expect("deploy v4 after migration");
    assert!(matches!(
        deploy_v4.result,
        Some(v1::deploy_contract_response::Result::Activated(_))
    ));

    let lineage_v4 = vec![v1_bundle, v2_bundle, v3_bundle, v4_bundle];
    let s4 = VersionSession::publish_and_bind(
        &daemon,
        admin,
        admin_auth,
        &lineage_v4,
        4,
        &v3_queries,
        &reactive_module_source(4),
        &v3_commands,
        &v1_watches,
    )
    .await;

    s4.verify_non_alphabetical_live_watch(
        ws_a,
        99,
        make_create_task_cmd(
            4,
            ws_a,
            554,
            99,
            1,
            "Open",
            9,
            "Post-migration additive v4 task".to_owned(),
            "raft failover v4 additive".to_owned(),
            "INC-2026-0554".to_owned(),
            None,
            Some("v4 note"),
            Some("release-0.3.2"),
        ),
    )
    .await;
    assert_all_core_surfaces_healthy(&s4, ws_a, ws_b, 554).await;

    // Clean SIGTERM restart of the evolved v4 database + full re-verification!
    let data_dir = daemon.stop_cleanly();
    let restarted = LiveDaemon::spawn(&data_dir);
    let s4_restarted = s4.reconnect(&restarted).await;
    assert_all_core_surfaces_healthy(&s4_restarted, ws_a, ws_b, 554).await;

    let active_after_restart = s4_restarted
        .query_until_ready(
            "ActiveTasksByPriority",
            BTreeMap::from([
                (
                    "workspace_id".to_owned(),
                    ApplicationValue::Uuid(ws_a.into()),
                ),
                ("archived".to_owned(), ApplicationValue::Bool(false)),
                ("limit".to_owned(), ApplicationValue::U64(10)),
                ("offset".to_owned(), ApplicationValue::U64(0)),
            ]),
            true,
        )
        .await;
    assert_eq!(
        active_after_restart.fields["total"].records[0]
            .fields
            .get("value"),
        Some(&ApplicationValue::U64(553)),
        "active backfilled task count must survive v4 clean restart"
    );
}
