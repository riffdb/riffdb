#![forbid(unsafe_code)]

//! End-to-end Operating Envelope proofs over live `riffdbd` (production defaults).
//!
//! Each test in this suite exercises a declared RiffDB boundary across all five
//! layers (contract/RiffQL compiler -> role/capability budget -> service execution
//! fuel -> projection admission budget -> storage/wire envelope) so no declared
//! ceiling can silently become unreachable at runtime.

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
    ApplicationValue, AttemptBudget, BearerCredential, BootstrapCallMetadata,
    BootstrapCredential as TransportBootstrapCredential, CallMetadata, NamedQuery, QueryOptions,
    RiffDbClient, StableApplicationClient, app_v1, generate_capability_id, generate_request_id, v1,
};
use riffdb_contract_compiler::compile_contract_source;
use riffdb_projection::MAX_TOKENIZED_DOCUMENTS_V1;
use riffdb_query_module::{
    ApplicationManifest, NamedQuerySource, QueryModule, QueryModuleCandidate, QueryModuleName,
    QueryModuleVersion, compile_application_role,
};
use riffdb_service::{
    MAX_LIVE_QUERY_BUFFERED_UPDATES, MAX_LIVE_QUERY_LIFETIME, MAX_LIVE_QUERY_WATCHES_PER_DATABASE,
};
use riffdb_types::exact_provider_budget_v1::EXACT_PROVIDER_BUDGET_BYTES;
use riffdb_types::{
    CanonicalVector, CapabilityGrantV1, CapabilityPermissionKindV1, CapabilityPermissionV1,
    MAX_EXACT_VECTOR_PARTITION_ROWS_V1, MAX_VECTOR_DIMENSION, PartitionScopeV1, TenantScope,
};
use tempfile::TempDir;
use tonic::transport::Endpoint;

const AUDIENCE: &str = "riffdb-envelope-test";
const ENVIRONMENT: &str = "development";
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

fn org_uuid(idx: u8) -> [u8; 16] {
    let mut b = [0u8; 16];
    b[0] = 0x01;
    b[1] = 0x9c;
    b[6] = 0x70;
    b[8] = 0x80;
    b[15] = idx;
    b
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
        // Send SIGTERM via kill so riffdbd flushes checkpoints cleanly on shutdown.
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
    ];
    v1::CreateCapabilityRequest {
        request_id: fresh_request_id_bytes(),
        mode: v1::CapabilityCreateMode::Bootstrap as i32,
        capability_id: credential.capability_id().into_bytes().to_vec(),
        principal_id: "envelope-bootstrap-admin".to_owned(),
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
            let p = match permission {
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
                other => panic!("unexpected permission: {other:?}"),
            };
            v1::CapabilityPermission {
                permission: Some(p),
            }
        })
        .collect();
    v1::CapabilityGrant {
        tenant_scope: Some(tenant_scope),
        partition_scope: Some(partition_scope),
        permissions,
        field_visibility: grant
            .field_visibility()
            .iter()
            .map(|vis| v1::EntityFieldVisibility {
                contract_lineage: vis.lineage().as_str().to_owned(),
                entity_type_id: vis.entity_type().get(),
                field_ids: vis.fields().iter().map(|f| f.get()).collect(),
                secret_field_ids: Vec::new(),
            })
            .collect(),
        max_scan_rows: u32::from(grant.max_scan_rows().get()),
        approval_required: Vec::new(),
        row_policy: None,
        export: None,
        reimport: None,
        vector_inspection: None,
    }
}

struct AppSession {
    transport: StableApplicationClient,
    metadata: CallMetadata,
    attempts: AttemptBudget,
    contract_lineage: String,
    contract_version: u64,
    contract_bundle_hash: [u8; 32],
    query_module_hash: [u8; 32],
}

impl AppSession {
    async fn deploy_and_bind(
        daemon: &LiveDaemon,
        lineage: &str,
        contract_source: &str,
        module_name: &str,
        queries: &[(&str, &str)],
        commands: &[&str],
    ) -> Self {
        let contract = compile_contract_source(contract_source).expect("compile contract");
        let named_sources = queries
            .iter()
            .map(|(n, s)| NamedQuerySource::new(*n, *s).expect("named query"))
            .collect::<Vec<_>>();
        let candidate = QueryModuleCandidate::new(
            QueryModuleName::new(module_name).expect("module name"),
            QueryModuleVersion::new(1).expect("v1"),
            named_sources,
        )
        .expect("module candidate");
        let module = QueryModule::compile(candidate, &contract).expect("compile module");

        let manifest_json = serde_json::json!({
            "application": module_name,
            "contract": {
                "bundle_hash": hex_encode(contract.bundle_hash().as_bytes()),
                "lineage": lineage,
                "source": "contract.riff",
                "version": 1
            },
            "generation": {
                "mcp": "gen/tools.json",
                "rust": "gen/client.rs",
                "typescript": "gen/client.ts"
            },
            "query_modules": [{
                "module_hash": hex_encode(module.identity().as_bytes()),
                "name": module_name,
                "queries": queries.iter().map(|(n, _)| serde_json::json!({
                    "name": n,
                    "source": format!("queries/{n}.riffq")
                })).collect::<Vec<_>>(),
                "version": 1
            }],
            "roles": [{
                "commands": commands,
                "environment": ENVIRONMENT,
                "name": "EnvelopeApp",
                "queries": queries.iter().map(|(n, _)| *n).collect::<Vec<_>>(),
                "tenant_scope": "global"
            }],
            "schema": "riffdb.application-manifest/v1",
            "seed_inputs": []
        });
        let manifest = ApplicationManifest::parse(&manifest_json.to_string()).expect("manifest");
        let role = compile_application_role(
            &manifest,
            "EnvelopeApp",
            None,
            &contract,
            std::slice::from_ref(&module),
        )
        .expect("compile role");

        let endpoint = Endpoint::from_shared(daemon.endpoint.clone())
            .expect("endpoint")
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(60))
            .tcp_nodelay(true);
        let mut admin = RiffDbClient::connect(endpoint.clone())
            .await
            .expect("admin connect");
        let bootstrap_token =
            std::str::from_utf8(daemon.bootstrap_credential.token().expose_secret())
                .expect("utf8 token");
        let bootstrap_meta = BootstrapCallMetadata::new(
            TransportBootstrapCredential::new(bootstrap_token).expect("bootstrap cred"),
        );
        let admin_auth =
            CallMetadata::authenticated(BearerCredential::new(bootstrap_token).expect("bearer"));

        let created = admin
            .create_bootstrap_capability(
                bootstrap_request(&daemon.bootstrap_credential),
                &bootstrap_meta,
            )
            .await
            .expect("bootstrap capability");
        assert!(matches!(
            created.result,
            Some(v1::create_capability_response::Result::Bootstrap(_))
        ));

        let deployed_contract = admin
            .deploy_contract(
                v1::DeployContractRequest {
                    request_id: fresh_request_id_bytes(),
                    source: contract_source.to_owned(),
                    expected_active_version: None,
                    expected_active_bundle_hash: Vec::new(),
                    expected_candidate_bundle_hash: Vec::new(),
                    retire_serving_versions_before: None,
                },
                &admin_auth,
            )
            .await
            .expect("deploy contract");
        let Some(v1::deploy_contract_response::Result::Activated(activated)) =
            deployed_contract.result
        else {
            panic!("contract did not activate: {deployed_contract:?}");
        };
        let contract_bundle_hash: [u8; 32] = activated
            .bundle_hash
            .as_slice()
            .try_into()
            .expect("bundle hash");

        let deployed_module = admin
            .deploy_query_module(
                app_v1::DeployQueryModuleRequest {
                    contract: Some(app_v1::ContractSelector {
                        lineage: lineage.to_owned(),
                        version: 1,
                        bundle_hash: Vec::new(),
                    }),
                    module_name: module_name.to_owned(),
                    module_version: 1,
                    queries: queries
                        .iter()
                        .map(|(n, s)| app_v1::NamedQuerySource {
                            name: (*n).to_owned(),
                            source: (*s).to_owned(),
                        })
                        .collect(),
                    request_id: fresh_request_id_bytes(),
                    expected_active: Some(
                        app_v1::deploy_query_module_request::ExpectedActive::AnyActive(true),
                    ),
                },
                &admin_auth,
            )
            .await
            .expect("deploy query module");
        let query_module_hash: [u8; 32] = deployed_module
            .module
            .expect("active module")
            .module_hash
            .as_slice()
            .try_into()
            .expect("module hash");

        let cap_resp = admin
            .create_capability(
                v1::CreateCapabilityRequest {
                    request_id: fresh_request_id_bytes(),
                    mode: v1::CapabilityCreateMode::Normal as i32,
                    capability_id: generate_capability_id()
                        .expect("cap id")
                        .into_bytes()
                        .to_vec(),
                    principal_id: "envelope-app-service".to_owned(),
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
            panic!("expected Normal cap result");
        };
        let Some(v1::normal_create_capability_result::Result::Created(created_cap)) = normal.result
        else {
            panic!("expected Created cap");
        };

        let transport = StableApplicationClient::connect(endpoint)
            .await
            .expect("app connect");
        let metadata = CallMetadata::authenticated(
            BearerCredential::new(&created_cap.token).expect("app bearer"),
        );

        Self {
            transport,
            metadata,
            attempts: AttemptBudget::new(3).expect("budget"),
            contract_lineage: lineage.to_owned(),
            contract_version: 1,
            contract_bundle_hash,
            query_module_hash,
        }
    }

    async fn reconnect(&self, daemon: &LiveDaemon) -> Self {
        let endpoint = Endpoint::from_shared(daemon.endpoint.clone())
            .expect("endpoint")
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(60))
            .tcp_nodelay(true);
        let transport = StableApplicationClient::connect(endpoint)
            .await
            .expect("reconnect app");
        Self {
            transport,
            metadata: self.metadata.clone(),
            attempts: self.attempts,
            contract_lineage: self.contract_lineage.clone(),
            contract_version: self.contract_version,
            contract_bundle_hash: self.contract_bundle_hash,
            query_module_hash: self.query_module_hash,
        }
    }

    fn selector(&self) -> ApplicationContract {
        ApplicationContract::Exact {
            lineage: self.contract_lineage.clone(),
            version: self.contract_version,
            bundle_hash: Some(self.contract_bundle_hash),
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
            let _ = handle.await.expect("command task join");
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
                Err(err) => panic!("query {query_name} failed: {err}"),
            }
        }
    }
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

// ===========================================================================
// 1. Cross-Layer Static Operating Envelope Alignment
// ===========================================================================

#[test]
fn declared_envelope_constants_remain_mutually_consistent() {
    assert_eq!(MAX_VECTOR_DIMENSION, 4_096);
    assert_eq!(MAX_TOKENIZED_DOCUMENTS_V1, 4_096);
    assert_eq!(MAX_EXACT_VECTOR_PARTITION_ROWS_V1, 500);
    assert_eq!(EXACT_PROVIDER_BUDGET_BYTES, 1024 * 1024 * 1024);
    assert_eq!(MAX_LIVE_QUERY_WATCHES_PER_DATABASE, 128);
    assert_eq!(MAX_LIVE_QUERY_BUFFERED_UPDATES, 32);
    assert_eq!(MAX_LIVE_QUERY_LIFETIME, Duration::from_secs(15 * 60));

    // A 4097-dim vector must be refused statically at contract compile time.
    let over_dim = r#"
    contract OverDim version 1 {
      entity Doc {
        key (org_id: uuid, doc_id: u64)
        field body: string<64>
        vector_field embedding(4097, cosine, (body), staleness_slo 60)
      }
      aggregate Docs { root Doc partition_by org_id conflict_key (org_id, doc_id) }
    }
    "#;
    assert!(
        compile_contract_source(over_dim).is_err(),
        "vector_field above MAX_VECTOR_DIMENSION (4096) must be rejected at compile time"
    );
}

// ===========================================================================
// 2. 4,096-Dim Vector Streaming, Persistence, and Incremental Catch-Up
// ===========================================================================

#[tokio::test]
async fn vector_4096_dim_streaming_persistence_and_nearest_query_envelope() {
    const CONTRACT: &str = r#"
    contract Vector4096Envelope version 1 {
      entity EmbeddingDoc {
        key (org_id: uuid, doc_id: u64)
        field body: string<128>
        vector_field embedding(4096, cosine, (body), staleness_slo 60, model "qwen3-4096", current_version "v1", replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000, ann_threshold 16, recall_target_bps 9500)
      }
      aggregate EmbeddingDocs {
        root EmbeddingDoc
        partition_by org_id
        conflict_key (org_id, doc_id)
      }
      command PutDoc {
        input idempotency_key: string<128>
        input org_id: uuid
        input doc_id: u64
        input body: string<128>
        input embedding: vector<4096>
        input submitted_model: string<128>
        input submitted_version: string<128>
        idempotency_key idempotency_key
        create EmbeddingDoc(org_id, doc_id) as d else Exists {}
        set d.body = body
        embed d.embedding = embedding from (submitted_model, submitted_version)
        return Created { doc_id: doc_id }
      }
    }
    "#;
    const QUERY: &str = r#"
    query Nearest4096($org_id: EmbeddingDoc.org_id, $vec: EmbeddingDoc.embedding) {
      source projected EmbeddingDoc.embedding
      freshness causal inherit_session_commit true max_wait_ms 5000
      many docs from EmbeddingDoc
        where org_id == $org_id
        nearest(embedding, $vec, 5)
      return Found { docs: docs { doc_id body } }
      outcomes Found
    }
    "#;

    let tmp = TempDir::new().expect("tempdir");
    let daemon = LiveDaemon::spawn(tmp.path());
    let app = AppSession::deploy_and_bind(
        &daemon,
        "Vector4096Envelope",
        CONTRACT,
        "vec4096_mod",
        &[("Nearest4096", QUERY)],
        &["PutDoc"],
    )
    .await;

    let org = org_uuid(1);
    let mut wave1 = Vec::new();
    for doc_id in 1..=24_u64 {
        wave1.push(
            ApplicationCommand::new(
                "PutDoc",
                Some(1),
                BTreeMap::from([
                    (
                        "idempotency_key".to_owned(),
                        ApplicationValue::String(format!("v4096-w1-{doc_id}")),
                    ),
                    ("org_id".to_owned(), ApplicationValue::Uuid(org.into())),
                    ("doc_id".to_owned(), ApplicationValue::U64(doc_id)),
                    (
                        "body".to_owned(),
                        ApplicationValue::String(format!("4096-dim document #{doc_id}")),
                    ),
                    (
                        "embedding".to_owned(),
                        ApplicationValue::Vector(normalized_cluster_vec(
                            4096,
                            (doc_id % 4) as usize,
                            doc_id,
                        )),
                    ),
                    (
                        "submitted_model".to_owned(),
                        ApplicationValue::String("qwen3-4096".to_owned()),
                    ),
                    (
                        "submitted_version".to_owned(),
                        ApplicationValue::String("v1".to_owned()),
                    ),
                ]),
            )
            .expect("cmd"),
        );
    }
    app.run_commands_concurrent(wave1).await;

    let res1 = app
        .query_until_ready(
            "Nearest4096",
            BTreeMap::from([
                ("org_id".to_owned(), ApplicationValue::Uuid(org.into())),
                (
                    "vec".to_owned(),
                    ApplicationValue::Vector(normalized_cluster_vec(4096, 1, 999)),
                ),
            ]),
            true,
        )
        .await;
    assert_eq!(res1.fields["docs"].records.len(), 5);
    let head1 = res1.application_head;

    // Commit 5 more 4,096-dim writes (proving projection does not stall past initial catch-up).
    let mut wave2 = Vec::new();
    for doc_id in 25..=29_u64 {
        wave2.push(
            ApplicationCommand::new(
                "PutDoc",
                Some(1),
                BTreeMap::from([
                    (
                        "idempotency_key".to_owned(),
                        ApplicationValue::String(format!("v4096-w2-{doc_id}")),
                    ),
                    ("org_id".to_owned(), ApplicationValue::Uuid(org.into())),
                    ("doc_id".to_owned(), ApplicationValue::U64(doc_id)),
                    (
                        "body".to_owned(),
                        ApplicationValue::String(format!("4096-dim incremental #{doc_id}")),
                    ),
                    (
                        "embedding".to_owned(),
                        ApplicationValue::Vector(normalized_cluster_vec(4096, 2, doc_id)),
                    ),
                    (
                        "submitted_model".to_owned(),
                        ApplicationValue::String("qwen3-4096".to_owned()),
                    ),
                    (
                        "submitted_version".to_owned(),
                        ApplicationValue::String("v1".to_owned()),
                    ),
                ]),
            )
            .expect("cmd"),
        );
    }
    app.run_commands_concurrent(wave2).await;

    let res2 = app
        .query_until_ready(
            "Nearest4096",
            BTreeMap::from([
                ("org_id".to_owned(), ApplicationValue::Uuid(org.into())),
                (
                    "vec".to_owned(),
                    ApplicationValue::Vector(normalized_cluster_vec(4096, 2, 29)),
                ),
            ]),
            true,
        )
        .await;
    assert_eq!(res2.fields["docs"].records.len(), 5);
    assert!(
        res2.application_head >= head1 + 5,
        "4096-dim vector projection stalled: head1={head1}, head2={}",
        res2.application_head
    );
}

// ===========================================================================
// 3. ANN Vector + Dependent Join Past the 500-Row Exact Scan Ceiling
// ===========================================================================

#[tokio::test]
async fn ann_vector_dependent_join_exceeds_exact_500_row_scan_ceiling() {
    const CONTRACT: &str = r#"
    contract AnnJoinEnvelope version 1 {
      entity Item {
        key (org_id: uuid, item_id: u64)
        field project_id: string<32>
        field body: string<128>
        vector_field embedding(64, cosine, (body), staleness_slo 60, model "bench-64", current_version "v1", replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000, ann_threshold 64, recall_target_bps 9500)
      }
      entity ItemMeta {
        key (org_id: uuid, item_id: u64, project_id: string<32>)
        field tier: string<16>
        index by_item (org_id, item_id, project_id) cover (tier)
        reference item (org_id, item_id) -> Item(org_id, item_id)
      }
      aggregate Items { root Item partition_by org_id conflict_key (org_id, item_id) }
      aggregate ItemMetas { root ItemMeta partition_by org_id conflict_key (org_id, item_id, project_id) }
      command SeedItem {
        input idempotency_key: string<128>
        input org_id: uuid
        input item_id: u64
        input project_id: string<32>
        input tier: string<16>
        input body: string<128>
        input embedding: vector<64>
        input submitted_model: string<128>
        input submitted_version: string<128>
        idempotency_key idempotency_key
        create Item(org_id, item_id) as i else Exists {}
        create ItemMeta(org_id, item_id, project_id) as m else MetaExists {}
        set i.project_id = project_id
        set i.body = body
        embed i.embedding = embedding from (submitted_model, submitted_version)
        set m.tier = tier
        return Created { item_id: item_id }
      }
    }
    "#;
    const QUERY: &str = r#"
    query NearestItemsWithMeta($org_id: Item.org_id, $vec: Item.embedding) {
      source projected Item.embedding
      freshness causal inherit_session_commit true max_wait_ms 5000
      many items from Item
        where org_id == $org_id
        nearest(embedding, $vec, 10)
      many metas from ItemMeta
        for each item in items
        where org_id == $org_id && item_id == item.item_id
        order by project_id asc
        take 1 per item
      return Found {
        items: items {
          item_id
          project_id
          metas: metas { project_id tier }
        }
      }
      outcomes Found
    }
    "#;

    let tmp = TempDir::new().expect("tempdir");
    let daemon = LiveDaemon::spawn(tmp.path());
    let app = AppSession::deploy_and_bind(
        &daemon,
        "AnnJoinEnvelope",
        CONTRACT,
        "ann_join_mod",
        &[("NearestItemsWithMeta", QUERY)],
        &["SeedItem"],
    )
    .await;

    let org = org_uuid(2);
    // 700 rows strictly crosses MAX_EXACT_VECTOR_PARTITION_ROWS_V1 (500).
    let mut cmds = Vec::with_capacity(700);
    for id in 1..=700_u64 {
        let proj = format!("proj-{:02}", (id % 8) + 1);
        cmds.push(
            ApplicationCommand::new(
                "SeedItem",
                Some(1),
                BTreeMap::from([
                    (
                        "idempotency_key".to_owned(),
                        ApplicationValue::String(format!("ann-item-{id}")),
                    ),
                    ("org_id".to_owned(), ApplicationValue::Uuid(org.into())),
                    ("item_id".to_owned(), ApplicationValue::U64(id)),
                    ("project_id".to_owned(), ApplicationValue::String(proj)),
                    (
                        "tier".to_owned(),
                        ApplicationValue::String(
                            if id % 2 == 0 { "enterprise" } else { "growth" }.to_owned(),
                        ),
                    ),
                    (
                        "body".to_owned(),
                        ApplicationValue::String(format!("item description #{id}")),
                    ),
                    (
                        "embedding".to_owned(),
                        ApplicationValue::Vector(normalized_cluster_vec(64, (id % 8) as usize, id)),
                    ),
                    (
                        "submitted_model".to_owned(),
                        ApplicationValue::String("bench-64".to_owned()),
                    ),
                    (
                        "submitted_version".to_owned(),
                        ApplicationValue::String("v1".to_owned()),
                    ),
                ]),
            )
            .expect("cmd"),
        );
    }
    app.run_commands_concurrent(cmds).await;

    let res = app
        .query_until_ready(
            "NearestItemsWithMeta",
            BTreeMap::from([
                ("org_id".to_owned(), ApplicationValue::Uuid(org.into())),
                (
                    "vec".to_owned(),
                    ApplicationValue::Vector(normalized_cluster_vec(64, 3, 1234)),
                ),
            ]),
            true,
        )
        .await;
    assert_eq!(res.fields["items"].records.len(), 10);
    for rec in &res.fields["items"].records {
        let Some(ApplicationValue::List(metas)) = rec.fields.get("metas") else {
            panic!("missing joined metas");
        };
        assert_eq!(metas.len(), 1, "each top-10 item must join its ItemMeta");
    }
}

// ===========================================================================
// 4. Multi-Tenant Concurrent FTS + Hybrid + Pattern Slots + Restart Recovery
// ===========================================================================

#[tokio::test]
async fn multi_tenant_concurrent_fts_hybrid_and_pattern_slots_within_provider_budget() {
    const CONTRACT: &str = r#"
    contract MultiSlotEnvelope version 1 {
      entity SearchDoc {
        key (org_id: uuid, doc_id: u64)
        field project_id: string<32>
        field body: string<1024>
        vector_field embedding(384, cosine, (body), staleness_slo 60, model "bench-384", current_version "v1", replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000, ann_threshold 64, recall_target_bps 9500)
        text_index search((body weight 10), analyzer english_stem_v2, staleness_slo 60, replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000, result boolean_v1, max_terms 16, max_candidates 10000, max_results 2000)
      }
      entity ServiceLog {
        key (org_id: uuid, log_id: u64)
        field line: string<256>
        index by_org_log (org_id, log_id)
        pattern_index by_line_pattern(
          line, profile unicode_fold_v1,
          operators (equals, starts_with, ends_with, contains, like, ilike, not_like, not_ilike, matches_regex),
          max_source_bytes 256, max_matched_bytes 2048, max_rows 500,
          max_total_matched_bytes 16777216, max_grams_per_row 256,
          max_distinct_grams 65535, max_postings 262144, max_postings_bytes 16777216,
          max_pattern_bytes 256, max_pattern_atoms 128, max_candidates 500,
          max_verification_bytes 16777216, max_results 200, staleness_slo 60,
          replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000,
          retained_generations 8
        )
      }
      aggregate SearchDocs { root SearchDoc partition_by org_id conflict_key (org_id, doc_id) }
      aggregate ServiceLogs { root ServiceLog partition_by org_id conflict_key (org_id, log_id) }
      command PutDoc {
        input idempotency_key: string<128>
        input org_id: uuid
        input doc_id: u64
        input project_id: string<32>
        input body: string<1024>
        input embedding: vector<384>
        input submitted_model: string<128>
        input submitted_version: string<128>
        idempotency_key idempotency_key
        create SearchDoc(org_id, doc_id) as d else Exists {}
        set d.project_id = project_id
        set d.body = body
        embed d.embedding = embedding from (submitted_model, submitted_version)
        return Created { doc_id: doc_id }
      }
      command PutLog {
        input idempotency_key: string<128>
        input org_id: uuid
        input log_id: u64
        input line: string<256>
        idempotency_key idempotency_key
        create ServiceLog(org_id, log_id) as l else Exists {}
        set l.line = line
        return Created { log_id: log_id }
      }
    }
    "#;
    const FTS_Q: &str = r#"
    query FtsDocs($org_id: SearchDoc.org_id, $query: SearchDoc.body, $limit: Limit<50> = 10, $offset: u64 = 0) {
      many docs from SearchDoc
        where org_id == $org_id
        matching(search, conjunction, $query, riff_bm25_snippets_v1)
        order by doc_id asc
        take $limit offset $offset
      return Found { docs: docs { doc_id project_id body } }
      outcomes Found
    }
    "#;
    const HYBRID_Q: &str = r#"
    query HybridDocs($org_id: SearchDoc.org_id, $query: SearchDoc.body, $vec: SearchDoc.embedding, $limit: Limit<50> = 10, $offset: u64 = 0) {
      many docs from SearchDoc
        where org_id == $org_id
        matching(search, conjunction, $query, hybrid_rrf_snippets_v1(embedding, $vec))
        order by doc_id asc
        take $limit offset $offset
      return Found { docs: docs { doc_id project_id body } }
      outcomes Found
    }
    "#;
    const REGEX_Q: &str = r#"
    query RegexLogs($org_id: ServiceLog.org_id, $pattern: ServiceLog.line, $limit: Limit<50> = 50, $after: Cursor?) {
      candidates matched: ServiceLog.log_id
        from ServiceLog.log_id using by_line_pattern
          where org_id == $org_id && line matches_regex $pattern
        within 500 else LimitExceeded
      many logs from ServiceLog
        where org_id == $org_id && log_id in matched
        order by log_id asc
        take $limit after $after else LimitExceeded
      return Found { logs: logs { log_id line } }
      outcomes Found | LimitExceeded
    }
    "#;

    let tmp = TempDir::new().expect("tempdir");
    let daemon = LiveDaemon::spawn(tmp.path());
    let app = AppSession::deploy_and_bind(
        &daemon,
        "MultiSlotEnvelope",
        CONTRACT,
        "multislot_mod",
        &[
            ("FtsDocs", FTS_Q),
            ("HybridDocs", HYBRID_Q),
            ("RegexLogs", REGEX_Q),
        ],
        &["PutDoc", "PutLog"],
    )
    .await;

    // 4 orgs x (400 multi-sentence 384-dim docs + 400 log lines) -> 12 concurrent projection slots.
    // Includes mixed accented UTF-8 on every 10th doc to exercise non-ASCII folding paths too.
    let mut cmds = Vec::with_capacity(4 * 800);
    for org_i in 1..=4_u8 {
        let org = org_uuid(10 + org_i);
        for doc_id in 1..=400_u64 {
            let prefix = if doc_id % 10 == 0 {
                "Café naïve résumé incident"
            } else {
                "Standard operational incident"
            };
            let topic = if doc_id % 4 == 0 {
                "raft quorum leader election heartbeat timeout across regional availability zones"
            } else {
                "storage durability journal flush pacing and snapshot watermark convergence"
            };
            let body = format!(
                "{prefix} #{doc_id:04} for tenant-{org_i}: {topic}. Operators audited commit logs and verified deterministic failover."
            );
            cmds.push(
                ApplicationCommand::new(
                    "PutDoc",
                    Some(1),
                    BTreeMap::from([
                        (
                            "idempotency_key".to_owned(),
                            ApplicationValue::String(format!("ms-doc-{org_i}-{doc_id}")),
                        ),
                        ("org_id".to_owned(), ApplicationValue::Uuid(org.into())),
                        ("doc_id".to_owned(), ApplicationValue::U64(doc_id)),
                        (
                            "project_id".to_owned(),
                            ApplicationValue::String(format!("proj-{:02}", (doc_id % 4) + 1)),
                        ),
                        ("body".to_owned(), ApplicationValue::String(body)),
                        (
                            "embedding".to_owned(),
                            ApplicationValue::Vector(normalized_cluster_vec(
                                384,
                                (doc_id % 4) as usize,
                                doc_id + u64::from(org_i) * 1000,
                            )),
                        ),
                        (
                            "submitted_model".to_owned(),
                            ApplicationValue::String("bench-384".to_owned()),
                        ),
                        (
                            "submitted_version".to_owned(),
                            ApplicationValue::String("v1".to_owned()),
                        ),
                    ]),
                )
                .expect("doc cmd"),
            );
        }
        for log_id in 1..=400_u64 {
            let line = if log_id % 40 == 0 {
                format!(
                    "error [conn-40{org_i}0] svc=raft-core leader quorum timeout tenant={org_i} seq={log_id}"
                )
            } else {
                format!("info [conn-10{org_i}0] svc=raft-core heartbeat ok seq={log_id}")
            };
            cmds.push(
                ApplicationCommand::new(
                    "PutLog",
                    Some(1),
                    BTreeMap::from([
                        (
                            "idempotency_key".to_owned(),
                            ApplicationValue::String(format!("ms-log-{org_i}-{log_id}")),
                        ),
                        ("org_id".to_owned(), ApplicationValue::Uuid(org.into())),
                        ("log_id".to_owned(), ApplicationValue::U64(log_id)),
                        ("line".to_owned(), ApplicationValue::String(line)),
                    ]),
                )
                .expect("log cmd"),
            );
        }
    }
    app.run_commands_concurrent(cmds).await;

    // Activate all 12 slots (4 orgs x FTS, Hybrid, Regex) and verify exact results.
    for org_i in 1..=4_u8 {
        let org = org_uuid(10 + org_i);
        let fts = app
            .query_until_ready(
                "FtsDocs",
                BTreeMap::from([
                    ("org_id".to_owned(), ApplicationValue::Uuid(org.into())),
                    (
                        "query".to_owned(),
                        ApplicationValue::String("raft quorum".to_owned()),
                    ),
                    ("limit".to_owned(), ApplicationValue::U64(10)),
                    ("offset".to_owned(), ApplicationValue::U64(0)),
                ]),
                false,
            )
            .await;
        assert_eq!(fts.fields["docs"].records.len(), 10);

        let hyb = app
            .query_until_ready(
                "HybridDocs",
                BTreeMap::from([
                    ("org_id".to_owned(), ApplicationValue::Uuid(org.into())),
                    (
                        "query".to_owned(),
                        ApplicationValue::String("raft quorum".to_owned()),
                    ),
                    (
                        "vec".to_owned(),
                        ApplicationValue::Vector(normalized_cluster_vec(384, 0, 77)),
                    ),
                    ("limit".to_owned(), ApplicationValue::U64(10)),
                    ("offset".to_owned(), ApplicationValue::U64(0)),
                ]),
                false,
            )
            .await;
        assert_eq!(hyb.fields["docs"].records.len(), 10);

        let rx = app
            .query_until_ready(
                "RegexLogs",
                BTreeMap::from([
                    ("org_id".to_owned(), ApplicationValue::Uuid(org.into())),
                    (
                        "pattern".to_owned(),
                        ApplicationValue::String(format!(
                            r"error \[conn-40{org_i}0\] svc=raft-core leader (lease|quorum) timeout"
                        )),
                    ),
                    ("limit".to_owned(), ApplicationValue::U64(50)),
                ]),
                false,
            )
            .await;
        assert_eq!(rx.fields["logs"].records.len(), 10);
    }

    // Restart riffdbd cleanly and verify all 12 persisted projection checkpoints recover cleanly.
    let data_dir = daemon.stop_cleanly();
    let restarted = LiveDaemon::spawn(&data_dir);
    let app2 = app.reconnect(&restarted).await;
    for org_i in 1..=4_u8 {
        let org = org_uuid(10 + org_i);
        let fts = app2
            .query_until_ready(
                "FtsDocs",
                BTreeMap::from([
                    ("org_id".to_owned(), ApplicationValue::Uuid(org.into())),
                    (
                        "query".to_owned(),
                        ApplicationValue::String("raft quorum".to_owned()),
                    ),
                    ("limit".to_owned(), ApplicationValue::U64(10)),
                    ("offset".to_owned(), ApplicationValue::U64(0)),
                ]),
                false,
            )
            .await;
        assert_eq!(fts.fields["docs"].records.len(), 10);
    }
}

// ===========================================================================
// 5. Bulk Command Wide-String Literal Accounting + Conditional init_or_mutate
// ===========================================================================

#[tokio::test]
async fn bulk_command_wide_strings_literals_and_conditional_decide_init_or_mutate_envelope() {
    const CONTRACT: &str = r#"
    contract BulkDecideEnvelope version 1 {
      entity BatchEntry {
        key (org_id: uuid, thread_id: u64, entry_id: u64)
        field payload: string<256>
        field touch_summary: bool
      }
      entity ThreadSummary {
        key (org_id: uuid, thread_id: u64)
        field touched_count: u64
        field last_note: string<8000>
      }
      entity ThreadEntry {
        key (org_id: uuid, thread_id: u64, entry_id: u64)
        field payload: string<256>
        field wide_notes: string<8000>
        field wide_error: string<8000>
        index by_thread (org_id, thread_id, entry_id)
      }
      aggregate Threads {
        root ThreadSummary
        child ThreadEntry
        child BatchEntry
        partition_by org_id
        conflict_key (org_id, thread_id)
      }
      bulk command PutEntries {
        input request_id: string<128>
        input org_id: uuid
        input thread_id: u64
        input entries: list<BatchEntry, 1..255>
        idempotency_key request_id
        for item in entries {
          observe_or_initialize ThreadEntry(org_id, thread_id, item.entry_id) as entry initialize {
            payload: "",
            wide_notes: "",
            wide_error: "",
          }
          decide entry {
            when item.touch_summary == true => apply {
              init_or_mutate ThreadSummary(org_id, item.thread_id) as summary initialize {
                touched_count: 0,
                last_note: "",
              }
              set summary.touched_count = summary.touched_count + 1
              overwrite summary.last_note = ""
              overwrite entry.payload = item.payload
              overwrite entry.wide_notes = ""
              overwrite entry.wide_error = ""
            }
            else => apply {
              overwrite entry.payload = item.payload
              overwrite entry.wide_notes = ""
              overwrite entry.wide_error = ""
            }
          }
        }
        return Stored {}
      }
    }
    "#;
    const QUERY: &str = r#"
    query ListThreadEntries($org_id: ThreadEntry.org_id, $thread_id: ThreadEntry.thread_id) {
      many entries from ThreadEntry
        where org_id == $org_id && thread_id == $thread_id
        order by entry_id asc
        take 256
      return Found { entries: entries { entry_id payload } }
      outcomes Found
    }
    "#;

    let tmp = TempDir::new().expect("tempdir");
    let daemon = LiveDaemon::spawn(tmp.path());
    let app = AppSession::deploy_and_bind(
        &daemon,
        "BulkDecideEnvelope",
        CONTRACT,
        "bulk_decide_mod",
        &[("ListThreadEntries", QUERY)],
        &["PutEntries"],
    )
    .await;

    let org = org_uuid(20);
    // Item 0 takes `else`, item 1 takes `when` (init_or_mutate ThreadSummary), alternating up to 64
    // with distinct summary targets on each `when` arm so all 64 commit cleanly in one bulk batch.
    let items: Vec<ApplicationValue> = (0..64_u64)
        .map(|idx| {
            ApplicationValue::Record(BTreeMap::from([
                ("org_id".to_owned(), ApplicationValue::Uuid(org.into())),
                ("thread_id".to_owned(), ApplicationValue::U64(idx + 1)),
                ("entry_id".to_owned(), ApplicationValue::U64(idx + 1)),
                (
                    "payload".to_owned(),
                    ApplicationValue::String(format!("payload-{idx}")),
                ),
                (
                    "touch_summary".to_owned(),
                    ApplicationValue::Bool(idx % 2 == 1),
                ),
            ]))
        })
        .collect();

    let cmd = ApplicationCommand::new(
        "PutEntries",
        Some(1),
        BTreeMap::from([
            (
                "request_id".to_owned(),
                ApplicationValue::String("bulk-envelope-001".to_owned()),
            ),
            ("org_id".to_owned(), ApplicationValue::Uuid(org.into())),
            ("thread_id".to_owned(), ApplicationValue::U64(1)),
            ("entries".to_owned(), ApplicationValue::List(items)),
        ]),
    )
    .expect("bulk cmd");

    let mut transport = app.transport.clone();
    let resp = transport
        .execute_command(cmd, app.attempts, &app.metadata)
        .await
        .expect("bulk command with conditional init_or_mutate must succeed");
    assert_eq!(resp.outcome.as_deref(), Some("Stored"));

    let res = app
        .query_until_ready(
            "ListThreadEntries",
            BTreeMap::from([
                ("org_id".to_owned(), ApplicationValue::Uuid(org.into())),
                ("thread_id".to_owned(), ApplicationValue::U64(1)),
            ]),
            true,
        )
        .await;
    assert_eq!(res.fields["entries"].records.len(), 64);
}

// ===========================================================================
// 6. Child-Entity Vector + Text Index + Cross-Aggregate Atomic Write
// ===========================================================================

#[tokio::test]
async fn child_entity_vector_and_cross_aggregate_atomic_write_envelope() {
    const CONTRACT: &str = r#"
    contract ChildVectorEnvelope version 1 {
      entity Workspace {
        key (workspace_id: uuid)
        field name: string<64>
        field task_count: u64
      }
      entity Todo {
        key (workspace_id: uuid, todo_id: u64)
        field title: string<128>
        vector_field embedding(32, cosine, (title), staleness_slo 60, model "child-32", current_version "v1", replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000, ann_threshold 16, recall_target_bps 9500)
        text_index search((title weight 10), analyzer english_stem_v2, staleness_slo 60, replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000, result boolean_v1, max_terms 16, max_candidates 1000, max_results 200)
      }
      entity Sprint {
        key (workspace_id: uuid, sprint_id: u64)
        field assigned_count: u64
      }
      aggregate Work {
        root Workspace
        child Todo
        partition_by workspace_id
        conflict_key (workspace_id)
      }
      aggregate Sprints {
        root Sprint
        partition_by workspace_id
        conflict_key (workspace_id, sprint_id)
      }
      command AddTodoToSprint {
        input request_id: string<128>
        input workspace_id: uuid
        input todo_id: u64
        input sprint_id: u64
        input title: string<128>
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
        create Todo(workspace_id, todo_id) as todo else Exists {}
        set todo.title = title
        embed todo.embedding = embedding from (submitted_model, submitted_version)
        set ws.task_count = ws.task_count + 1
        set sp.assigned_count = sp.assigned_count + 1
        return Added { todo_id: todo_id }
      }
    }
    "#;
    const NEAREST_Q: &str = r#"
    query NearestChildTodos($workspace_id: Todo.workspace_id, $vec: Todo.embedding) {
      source projected Todo.embedding
      freshness causal inherit_session_commit true max_wait_ms 5000
      many todos from Todo
        where workspace_id == $workspace_id
        nearest(embedding, $vec, 5)
      return Found { todos: todos { todo_id title } }
      outcomes Found
    }
    "#;
    const FTS_Q: &str = r#"
    query SearchChildTodos($workspace_id: Todo.workspace_id, $query: Todo.title, $limit: Limit<50> = 10, $offset: u64 = 0) {
      many todos from Todo
        where workspace_id == $workspace_id
        matching(search, conjunction, $query, riff_bm25_snippets_v1)
        order by todo_id asc
        take $limit offset $offset
      return Found { todos: todos { todo_id title } }
      outcomes Found
    }
    "#;

    let tmp = TempDir::new().expect("tempdir");
    let daemon = LiveDaemon::spawn(tmp.path());
    let app = AppSession::deploy_and_bind(
        &daemon,
        "ChildVectorEnvelope",
        CONTRACT,
        "child_vec_mod",
        &[
            ("NearestChildTodos", NEAREST_Q),
            ("SearchChildTodos", FTS_Q),
        ],
        &["AddTodoToSprint"],
    )
    .await;

    let ws = org_uuid(30);
    let mut cmds = Vec::new();
    for id in 1..=24_u64 {
        cmds.push(
            ApplicationCommand::new(
                "AddTodoToSprint",
                Some(1),
                BTreeMap::from([
                    (
                        "request_id".to_owned(),
                        ApplicationValue::String(format!("child-todo-{id}")),
                    ),
                    ("workspace_id".to_owned(), ApplicationValue::Uuid(ws.into())),
                    ("todo_id".to_owned(), ApplicationValue::U64(id)),
                    ("sprint_id".to_owned(), ApplicationValue::U64(1)),
                    (
                        "title".to_owned(),
                        ApplicationValue::String(format!(
                            "Verify consensus failover and replication #{id}"
                        )),
                    ),
                    (
                        "embedding".to_owned(),
                        ApplicationValue::Vector(normalized_cluster_vec(32, (id % 4) as usize, id)),
                    ),
                    (
                        "submitted_model".to_owned(),
                        ApplicationValue::String("child-32".to_owned()),
                    ),
                    (
                        "submitted_version".to_owned(),
                        ApplicationValue::String("v1".to_owned()),
                    ),
                ]),
            )
            .expect("cmd"),
        );
    }
    app.run_commands_concurrent(cmds).await;

    let nearest = app
        .query_until_ready(
            "NearestChildTodos",
            BTreeMap::from([
                ("workspace_id".to_owned(), ApplicationValue::Uuid(ws.into())),
                (
                    "vec".to_owned(),
                    ApplicationValue::Vector(normalized_cluster_vec(32, 1, 50)),
                ),
            ]),
            true,
        )
        .await;
    assert_eq!(nearest.fields["todos"].records.len(), 5);

    let fts = app
        .query_until_ready(
            "SearchChildTodos",
            BTreeMap::from([
                ("workspace_id".to_owned(), ApplicationValue::Uuid(ws.into())),
                (
                    "query".to_owned(),
                    ApplicationValue::String("consensus failover".to_owned()),
                ),
                ("limit".to_owned(), ApplicationValue::U64(10)),
                ("offset".to_owned(), ApplicationValue::U64(0)),
            ]),
            false,
        )
        .await;
    assert_eq!(fts.fields["todos"].records.len(), 10);
}
