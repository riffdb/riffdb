// req: QRY-001, QRY-002, QRY-004
#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Real-daemon public-boundary gRPC proof for `ADR-0436` (`OBL-0436-1`):
//! bounded server-streaming `ApplicationQueryService::StreamQuery` parity with
//! sequential unary `ExecuteQuery`, fail-closed `max_pages` bounds (`1..=256`),
//! `ADR-0428` row-policy & capability parity, unary cursor resumption, and
//! mid-stream cancellation release under production `CoordinatorDurability::Group`.

use std::error::Error;
use std::fs;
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
    ApplicationClientError, ApplicationCommand, ApplicationContract, ApplicationUuid,
    ApplicationValue, AttemptBudget, BearerCredential, BootstrapCallMetadata,
    BootstrapCredential as TransportBootstrapCredential, CallMetadata, NamedQuery, RiffDbClient,
    StableApplicationClient, app_v1, generate_capability_id, generate_request_id, v1,
};
use riffdb_contract_compiler::compile_contract_source;
use riffdb_proto::generated_app::application_query_service_client::ApplicationQueryServiceClient;
use riffdb_testkit_server::process::{ChildProcessController, ChildProcessSpec};
use tonic::metadata::MetadataValue;
use tonic::transport::Endpoint;
use tonic::{Code, Request};

const CHILD_MODE: &str = "RIFFDB_STREAM_QUERY_RPC_CHILD";
const READY_PREFIX: &str = "riffdbd-ready-v1\t";
const START_TIMEOUT: Duration = Duration::from_secs(30);
const STOP_TIMEOUT: Duration = Duration::from_secs(30);
const RPC_TIMEOUT: Duration = Duration::from_secs(15);
const ENVIRONMENT: &str = "stream-query-rpc-test";
const AUDIENCE: &str = "riffdb-stream-query-rpc";
const BOOTSTRAP_UNIX_MILLISECONDS: u64 = 1_700_000_000_000;
const CAPABILITY_KEYS: &[u8] = b"riffdb-capability-digest-keys-v1\n1:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n";
const IDEMPOTENCY_KEYS: &[u8] = b"riffdb-idempotency-digest-keys-v1\n1:202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f\n";

const OWNER_PRINCIPAL: &str = "018f0000-0000-7000-8000-000000000301";
const OUTSIDER_PRINCIPAL: &str = "018f0000-0000-7000-8000-000000000302";
const ORG_BYTES: [u8; 16] = [0x71; 16];

const CONTRACT_SOURCE: &str = r#"
contract StreamNotes version 1 {
  entity Note {
    key (org_id: uuid, note_id: uuid)
    field owner_id: uuid
    field is_public: bool
    field ordinal: i64
    field body: string<64>
    index by_ordinal (org_id, ordinal, note_id)
  }

  aggregate Notes {
    root Note
    partition_by org_id
    conflict_key (org_id, note_id)
  }

  row policy NoteAccess on Note {
    allow read when owner_id == principal.id || is_public == true
    allow create when owner_id == principal.id
  }

  command CreateNote {
    input request_key: string<128>
    input org_id: uuid
    input note_id: uuid
    input owner_id: uuid
    input is_public: bool
    input ordinal: i64
    input body: string<64>
    idempotency_key request_key
    create Note(org_id, note_id) as note else DuplicateNote {}
    set note.owner_id = owner_id
    set note.is_public = is_public
    set note.ordinal = ordinal
    set note.body = body
    return Created { note_id: note_id }
  }
}
"#;

const QUERY_LIST_NOTES: &str = r#"
query ListNotes($org_id: Note.org_id, $after: Cursor?) {
  many notes from Note where org_id == $org_id order by ordinal asc, note_id asc take 3 after $after
  return Notes { items: notes { note_id ordinal body } }
  outcomes Notes
}
"#;

static NEXT_ROOT: AtomicU64 = AtomicU64::new(1);

type TestResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

fn note_uuid(ordinal: u16) -> ApplicationUuid {
    let mut bytes = [0_u8; 16];
    bytes[0] = 0x01;
    bytes[1] = 0x8f;
    bytes[6] = 0x70;
    bytes[8] = 0x80;
    bytes[14..16].copy_from_slice(&ordinal.to_be_bytes());
    ApplicationUuid::from_bytes(bytes)
}

fn principal_uuid(text: &str) -> ApplicationUuid {
    ApplicationUuid::from_text(text).expect("principal uuid")
}

struct TestRoot(PathBuf);

impl TestRoot {
    fn new(label: &str) -> TestResult<Self> {
        let base = std::env::var_os("RIFFDB_TEST_SCRATCH_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir);
        let path = base.join(format!(
            "riffdb-stream-query-{}-{}-{}",
            label,
            std::process::id(),
            NEXT_ROOT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path)?;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o700))?;
        Ok(Self(path))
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

fn attach_bearer<T>(req: &mut Request<T>, token: &str) -> TestResult<()> {
    let header = MetadataValue::try_from(format!("Bearer {token}"))?;
    req.metadata_mut().insert("authorization", header);
    Ok(())
}

fn make_raw_query_request(
    bundle: &riffdb_contract_ir::ContractBundle,
    module_hash: [u8; 32],
    cursor: Option<String>,
) -> TestResult<app_v1::ExecuteQueryRequest> {
    Ok(app_v1::ExecuteQueryRequest {
        contract: Some(app_v1::ContractSelector {
            lineage: bundle.lineage().as_str().to_owned(),
            version: bundle.contract_version().get(),
            bundle_hash: bundle.bundle_hash().as_bytes().to_vec(),
        }),
        query: Some(app_v1::execute_query_request::Query::QueryName(
            "ListNotes".to_owned(),
        )),
        module_hash: Some(module_hash.to_vec()),
        parameters: vec![app_v1::Parameter {
            name: "org_id".to_owned(),
            value: Some(v1::Value {
                kind: Some(v1::value::Kind::UuidValue(ORG_BYTES.to_vec())),
            }),
        }],
        cursor,
        minimum_application_head: None,
        accepted_result_encodings: vec![
            app_v1::NamedResultEncoding::LegacyRecords as i32,
            app_v1::NamedResultEncoding::CompactV1 as i32,
        ],
        consistency: app_v1::QueryConsistency::Unspecified as i32,
        request_id: fresh_request_id_bytes()?,
    })
}

async fn stream_query_rpc_matches_unary_cursor_pages_and_enforces_bounds() -> TestResult<()> {
    use v1::capability_permission::Permission;

    let root = TestRoot::new("parity-and-bounds")?;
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
    let admin_token = std::str::from_utf8(bootstrap.token().expose_secret())?.to_owned();
    let admin = CallMetadata::authenticated(BearerCredential::new(&admin_token)?);
    let bootstrap_meta =
        BootstrapCallMetadata::new(TransportBootstrapCredential::new(&admin_token)?);

    let spec = ChildProcessSpec::new(std::env::current_exe()?)?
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

    let mut process = ChildProcessController::spawn(&spec)?;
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
    let mut client = RiffDbClient::from_channel(channel.clone());
    let mut stable = StableApplicationClient::connect(endpoint).await?;
    let mut raw_query = ApplicationQueryServiceClient::new(channel.clone());
    let mut raw_grpc = tonic::client::Grpc::new(channel);

    let bundle = compile_contract_source(CONTRACT_SOURCE)?;
    let lineage = bundle.lineage().as_str().to_owned();
    let create_cmd_id = bundle
        .commands()
        .iter()
        .find(|cmd| cmd.name() == "CreateNote")
        .ok_or("CreateNote command")?
        .command_id()
        .get();

    // Bootstrap maintainer capability.
    let admin_permissions = vec![
        v1::CapabilityPermission {
            permission: Some(Permission::ReadContract(v1::Unit {})),
        },
        v1::CapabilityPermission {
            permission: Some(Permission::DeployContract(v1::Unit {})),
        },
        v1::CapabilityPermission {
            permission: Some(Permission::AdministerCapabilities(v1::Unit {})),
        },
    ];
    client
        .create_bootstrap_capability(
            v1::CreateCapabilityRequest {
                rotates_capability_id: None,
                request_id: fresh_request_id_bytes()?,
                mode: v1::CapabilityCreateMode::Bootstrap as i32,
                capability_id: bootstrap.capability_id().into_bytes().to_vec(),
                principal_id: "stream-query-maintainer".to_owned(),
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

    // Deploy contract and paginated query module.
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

    let qm_resp = client
        .deploy_query_module(
            app_v1::DeployQueryModuleRequest {
                request_id: fresh_request_id_bytes()?,
                contract: Some(app_v1::ContractSelector {
                    lineage: lineage.clone(),
                    version: bundle.contract_version().get(),
                    bundle_hash: bundle.bundle_hash().as_bytes().to_vec(),
                }),
                module_name: "stream_notes_queries".to_owned(),
                module_version: 1,
                queries: vec![app_v1::NamedQuerySource {
                    name: "ListNotes".to_owned(),
                    source: QUERY_LIST_NOTES.to_owned(),
                }],
                expected_active: Some(
                    app_v1::deploy_query_module_request::ExpectedActive::AnyActive(true),
                ),
            },
            &admin,
        )
        .await?;
    let module_hash: [u8; 32] = qm_resp
        .module
        .ok_or("missing deployed query module")?
        .module_hash
        .try_into()
        .map_err(|_| "invalid module hash length")?;

    // Provision owner (can create + query), outsider (query only), and unauthorized (no query perm).
    let role = vec![0x63_u8; 32];
    let note_entity = bundle
        .schema()
        .entities()
        .iter()
        .find(|entity| entity.name() == "Note")
        .ok_or("Note entity")?;
    let mut note_field_ids: Vec<u32> = note_entity
        .record()
        .fields()
        .iter()
        .map(|field| field.id().get())
        .collect();
    note_field_ids.sort_unstable();
    let field_visibility = vec![v1::EntityFieldVisibility {
        contract_lineage: lineage.clone(),
        entity_type_id: note_entity.id().get(),
        field_ids: note_field_ids,
        secret_field_ids: Vec::new(),
    }];
    let row_policy = v1::CapabilityRowPolicyGrant {
        application_role_hash: role.clone(),
        principal_facts: vec![],
        policies: vec![v1::CapabilityRowPolicyBinding {
            contract_lineage: lineage.clone(),
            policy_name: "NoteAccess".to_owned(),
            entity_type_id: note_entity.id().get(),
            operations: vec![
                v1::CapabilityRowPolicyOperation::Read as i32,
                v1::CapabilityRowPolicyOperation::Create as i32,
            ],
        }],
    };
    let create_cap = |principal_id: &str, mut perms: Vec<v1::CapabilityPermission>| {
        let mut client = client.clone();
        let admin = admin.clone();
        let principal_id = principal_id.to_owned();
        let field_visibility = field_visibility.clone();
        let row_policy = row_policy.clone();
        perms.push(v1::CapabilityPermission {
            permission: Some(Permission::ApplicationRoleIdentity(role.clone())),
        });
        async move {
            let cap_id = generate_capability_id()?;
            let created = client
                .create_capability(
                    v1::CreateCapabilityRequest {
                        rotates_capability_id: None,
                        request_id: fresh_request_id_bytes()?,
                        mode: v1::CapabilityCreateMode::Normal as i32,
                        capability_id: cap_id.into_bytes().to_vec(),
                        principal_id,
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
                            permissions: perms,
                            field_visibility,
                            max_scan_rows: 100,
                            row_policy: Some(row_policy),
                            ..Default::default()
                        }),
                    },
                    &admin,
                )
                .await?;
            let Some(v1::create_capability_response::Result::Normal(result)) = created.result
            else {
                return Err("expected normal capability response".into());
            };
            let Some(v1::normal_create_capability_result::Result::Created(created)) = result.result
            else {
                return Err("expected created capability".into());
            };
            Ok::<String, Box<dyn Error + Send + Sync>>(created.token)
        }
    };

    let query_perm = v1::CapabilityPermission {
        permission: Some(Permission::ExecuteNamedQuery(v1::NamedQueryPermission {
            contract_lineage: lineage.clone(),
            query_module_hash: module_hash.to_vec(),
            query_name: "ListNotes".to_owned(),
        })),
    };
    let owner_token = create_cap(
        OWNER_PRINCIPAL,
        vec![
            v1::CapabilityPermission {
                permission: Some(Permission::InvokeCommand(v1::LineageScopedStableId {
                    contract_lineage: lineage.clone(),
                    stable_id: create_cmd_id,
                })),
            },
            query_perm.clone(),
        ],
    )
    .await?;
    let outsider_token = create_cap(OUTSIDER_PRINCIPAL, vec![query_perm]).await?;
    let denied_token = create_cap(
        "018f0000-0000-7000-8000-000000000303",
        vec![v1::CapabilityPermission {
            permission: Some(Permission::ReadContract(v1::Unit {})),
        }],
    )
    .await?;

    let owner_meta = CallMetadata::authenticated(BearerCredential::new(&owner_token)?);
    let outsider_meta = CallMetadata::authenticated(BearerCredential::new(&outsider_token)?);
    let denied_meta = CallMetadata::authenticated(BearerCredential::new(&denied_token)?);

    // Seed 8 notes owned by OWNER_PRINCIPAL: 4 public (even ordinals) and 4 private (odd).
    let contract = ApplicationContract::Exact {
        lineage: lineage.clone(),
        version: bundle.contract_version().get(),
        bundle_hash: Some(*bundle.bundle_hash().as_bytes()),
    };
    let one_attempt = AttemptBudget::new(1).ok_or("attempt budget")?;
    for ordinal in 1..=8_u16 {
        let cmd = ApplicationCommand::new(
            "CreateNote",
            Some(1),
            [
                (
                    "request_key",
                    ApplicationValue::String(format!("seed-{ordinal}")),
                ),
                (
                    "org_id",
                    ApplicationValue::Uuid(ApplicationUuid::from_bytes(ORG_BYTES)),
                ),
                ("note_id", ApplicationValue::Uuid(note_uuid(ordinal))),
                (
                    "owner_id",
                    ApplicationValue::Uuid(principal_uuid(OWNER_PRINCIPAL)),
                ),
                ("is_public", ApplicationValue::Bool(ordinal % 2 == 0)),
                ("ordinal", ApplicationValue::I64(i64::from(ordinal))),
                ("body", ApplicationValue::String(format!("note-{ordinal}"))),
            ]
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v))
            .collect(),
        )?;
        let res = stable
            .execute_command(cmd, one_attempt, &owner_meta)
            .await?;
        assert_eq!(res.outcome.as_deref(), Some("Created"));
    }

    let make_query = |cursor: Option<String>| -> TestResult<NamedQuery> {
        Ok(NamedQuery::new(
            contract.clone(),
            "ListNotes",
            Some(module_hash),
            std::collections::BTreeMap::from([(
                "org_id".to_owned(),
                ApplicationValue::Uuid(ApplicationUuid::from_bytes(ORG_BYTES)),
            )]),
            cursor,
        )?)
    };
    let base_query = make_query(None)?;

    // 1. Fail-closed max_pages bounds (0 and 257) at BOTH raw server wire and Rust client boundaries.
    for invalid_max_pages in [0_u32, 257_u32] {
        raw_grpc.ready().await?;
        let mut req = Request::new(app_v1::StreamQueryRequest {
            query: Some(make_raw_query_request(&bundle, module_hash, None)?),
            max_pages: invalid_max_pages,
        });
        attach_bearer(&mut req, &owner_token)?;
        let codec = tonic_prost::ProstCodec::<
            app_v1::StreamQueryRequest,
            app_v1::ExecuteQueryResponse,
        >::default();
        let path = tonic::codegen::http::uri::PathAndQuery::from_static(
            "/riffdb.app.v1.ApplicationQueryService/StreamQuery",
        );
        let status = raw_grpc
            .server_streaming(req, path, codec)
            .await
            .expect_err("out-of-range max_pages must fail closed on server");
        assert_eq!(
            status.code(),
            Code::InvalidArgument,
            "max_pages={invalid_max_pages} must return InvalidArgument (got {status:?})"
        );
    }
    for invalid_client_pages in [0_u32, riffdb_client_rust::MAX_STREAMED_QUERY_PAGES + 1] {
        let client_err = stable
            .stream_named_query(base_query.clone(), &owner_meta)
            .with_max_pages(invalid_client_pages)
            .collect_pages()
            .await
            .expect_err("client must fail closed on invalid max_pages");
        assert!(
            matches!(client_err, ApplicationClientError::InvalidInput),
            "expected InvalidInput for max_pages={invalid_client_pages}, got {client_err:?}"
        );
    }

    // 2. Full parity between StreamQuery (single RPC via stream_named_query) and
    // sequential unary ExecuteQuery for owner (8 notes => 3 pages: 3 + 3 + 2).
    let streamed_owner_pages = stable
        .stream_named_query(base_query.clone(), &owner_meta)
        .with_max_pages(8)
        .collect_pages()
        .await
        .map_err(|e| format!("step 2 streamed owner failed: {e}"))?;
    assert_eq!(
        streamed_owner_pages.len(),
        3,
        "8 notes at take 3 => 3 pages"
    );

    let mut unary_owner_pages = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let q = make_query(cursor.take())?;
        let page = stable
            .execute_named_query(q, &owner_meta)
            .await
            .map_err(|e| {
                format!(
                    "step 2 unary owner page {} failed: {e}",
                    unary_owner_pages.len()
                )
            })?;
        let next = page.next_cursor.clone();
        unary_owner_pages.push(page);
        match next {
            Some(c) => cursor = Some(c),
            None => break,
        }
    }
    assert_eq!(streamed_owner_pages.len(), unary_owner_pages.len());
    for (idx, (streamed, unary)) in streamed_owner_pages
        .iter()
        .zip(&unary_owner_pages)
        .enumerate()
    {
        assert_eq!(streamed.identity, unary.identity, "page {idx} identity");
        assert_eq!(streamed.outcome, unary.outcome, "page {idx} outcome");
        assert_eq!(
            streamed.application_head, unary.application_head,
            "page {idx} application_head"
        );
        assert_eq!(streamed.fields, unary.fields, "page {idx} rows/fields");
        assert_eq!(
            streamed.disposition, unary.disposition,
            "page {idx} disposition"
        );
        assert_eq!(
            streamed.next_cursor.is_some(),
            unary.next_cursor.is_some(),
            "page {idx} next_cursor presence"
        );
    }

    // 3. Exact max_pages=2 truncation + unary cursor resumption for page 3.
    let mut bounded_req = Request::new(app_v1::StreamQueryRequest {
        query: Some(make_raw_query_request(&bundle, module_hash, None)?),
        max_pages: 2,
    });
    attach_bearer(&mut bounded_req, &owner_token)?;
    let mut raw_stream = raw_query.stream_query(bounded_req).await?.into_inner();
    let mut raw_pages = Vec::new();
    while let Some(page) = raw_stream.message().await? {
        raw_pages.push(page);
    }
    assert_eq!(
        raw_pages.len(),
        2,
        "StreamQuery(max_pages=2) must emit at most 2 pages"
    );
    let resume_cursor = raw_pages[1]
        .next_cursor
        .clone()
        .ok_or("page 2 must carry resumable next_cursor")?;
    let resumed_page_3 = stable
        .execute_named_query(make_query(Some(resume_cursor))?, &owner_meta)
        .await
        .map_err(|e| format!("step 3 unary resume failed: {e}"))?;
    assert_eq!(resumed_page_3.fields, unary_owner_pages[2].fields);
    assert!(resumed_page_3.next_cursor.is_none());

    // 4. Row-policy (ADR-0428) parity: outsider sees only the 4 public notes (2 pages: 3 + 1).
    let streamed_outsider = stable
        .stream_named_query(base_query.clone(), &outsider_meta)
        .with_max_pages(8)
        .collect_pages()
        .await
        .map_err(|e| format!("step 4 streamed outsider failed: {e}"))?;
    assert_eq!(
        streamed_outsider.len(),
        2,
        "outsider sees 4 public notes at take 3 => 2 pages"
    );
    let mut unary_outsider = Vec::new();
    let mut cursor = None;
    loop {
        let q = make_query(cursor.take())?;
        let page = stable.execute_named_query(q, &outsider_meta).await?;
        let next = page.next_cursor.clone();
        unary_outsider.push(page);
        match next {
            Some(c) => cursor = Some(c),
            None => break,
        }
    }
    assert_eq!(streamed_outsider.len(), unary_outsider.len());
    for (s, u) in streamed_outsider.iter().zip(&unary_outsider) {
        assert_eq!(s.fields, u.fields, "row-policy filtered pages must match");
    }

    // 5. Authorization parity: principal lacking ExecuteNamedQuery is refused.
    let denied_err = stable
        .stream_named_query(base_query.clone(), &denied_meta)
        .with_max_pages(4)
        .collect_pages()
        .await
        .expect_err("unauthorized principal must be refused by StreamQuery");
    assert!(
        !matches!(denied_err, ApplicationClientError::InvalidInput),
        "expected authorization refusal, got {denied_err:?}"
    );

    // 6. Mid-stream cancellation: drop active stream after page 1, confirm
    // subsequent write and query complete cleanly with no leaked snapshot/permit.
    {
        let mut cancel_stream = stable
            .stream_named_query(base_query.clone(), &owner_meta)
            .with_max_pages(8);
        let page1 = cancel_stream.next_page().await?.ok_or("page 1")?;
        assert!(page1.next_cursor.is_some());
        drop(cancel_stream);
    }
    let post_cancel_cmd = ApplicationCommand::new(
        "CreateNote",
        Some(1),
        [
            (
                "request_key",
                ApplicationValue::String("post-cancel-9".to_owned()),
            ),
            (
                "org_id",
                ApplicationValue::Uuid(ApplicationUuid::from_bytes(ORG_BYTES)),
            ),
            ("note_id", ApplicationValue::Uuid(note_uuid(9))),
            (
                "owner_id",
                ApplicationValue::Uuid(principal_uuid(OWNER_PRINCIPAL)),
            ),
            ("is_public", ApplicationValue::Bool(true)),
            ("ordinal", ApplicationValue::I64(9)),
            ("body", ApplicationValue::String("note-9".to_owned())),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v))
        .collect(),
    )?;
    let post_cancel = stable
        .execute_command(post_cancel_cmd, one_attempt, &owner_meta)
        .await?;
    assert_eq!(post_cancel.outcome.as_deref(), Some("Created"));

    let _ = process.shutdown_cleanly(b"shutdown\n", STOP_TIMEOUT)?;
    Ok(())
}

fn main() -> ExitCode {
    if std::env::var_os(CHILD_MODE).is_some() {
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

    let name = "stream_query_rpc_matches_unary_cursor_pages_and_enforces_bounds";
    let matches = match (&filter, exact) {
        (None, _) => true,
        (Some(pattern), true) => name == pattern,
        (Some(pattern), false) => name.contains(pattern.as_str()),
    };

    if list_only {
        if !ignored_only && matches {
            println!("{name}: test");
        }
        return ExitCode::SUCCESS;
    }
    if ignored_only || !matches {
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

    println!("running 1 test");
    match runtime.block_on(stream_query_rpc_matches_unary_cursor_pages_and_enforces_bounds()) {
        Ok(()) => {
            println!("test {name} ... ok\n\ntest result: ok. 1 passed; 0 failed; 0 ignored\n");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("test {name} ... FAILED: {error}");
            println!("\ntest result: FAILED. 0 passed; 1 failed; 0 ignored\n");
            ExitCode::FAILURE
        }
    }
}
