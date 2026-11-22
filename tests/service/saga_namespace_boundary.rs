// req: SEC-001

//! The `saga:` principal namespace is reserved for compiler-derived delegated
//! saga actors (`ADR-0378`): a real `riffdbd` refuses to create a capability
//! named in it, by bootstrap and by ordinary creation, and never authenticates
//! one that is already stored, on gRPC, the CLI, hosted MCP, or stdio MCP.

use std::fs;
use std::num::{NonZeroU16, NonZeroU32};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use riffdb_auth::{CapabilityDigestKeyProvider, SystemEntropy, issue_capability_token};
use riffdb_catalog::{CatalogHistoryOutcome, validate_catalog_history};
use riffdb_client_rust::{
    BearerCredential, CallMetadata, ClientError, DatabaseAlias, DetailsFreeStatus, RiffDbClient, v1,
};
use riffdb_errors::PublicErrorKind;
use riffdb_storage_api::{
    BootstrapDigestCandidatesV1, BootstrapServiceAuditStartV1,
    CapabilityBootstrapAdministrationRepository, CapabilityBootstrapIntentV1,
    CapabilityBootstrapResult, CapabilityRequestedRecordV1, EvidencePageLimit,
    ReadableCapabilityDigestInventory, ReadableDigestKey, ReadableIdempotencyDigestInventory,
    StartupValidationInputs, StructuralEvidenceCursor, StructuralEvidenceOpen,
    StructuralEvidencePage, StructuralEvidenceSession, StructuralOpenOutcome,
};
use riffdb_storage_redb::{RedbOperationalPorts, RedbStore};
use riffdb_types::{
    ActorId, ActorKind, Audience, CapabilityGrantV1, CapabilityId, CapabilityPermissionKindV1,
    CapabilityPermissionV1, CapabilityPermissionsV1, DigestKeyId, Environment, PartitionScopeV1,
    RequestId, ServiceAuditTargetV1, ServiceAuditTargetsV1, ServiceIngressKindV1, TenantScope,
    Timestamp,
};

use super::support::{
    CommitProfile, GRPC_AUDIENCE, McpSession, McpStdioSession, ServerOptions, TestResult,
    TestWorkspace, run_cli,
};

const ENVIRONMENT: &str = "development";
/// A principal shaped exactly like a delegated saga actor identity.
const SAGA_PRINCIPAL: &str = "saga:CoexistenceSuite:CrossOrgCredit:CoexistenceRole";
/// Mirrors the capability digest key document `TestWorkspace` installs.
const CAPABILITY_KEYS: &[u8] = b"riffdb-capability-digest-keys-v1\n1:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n";

fn server_options() -> ServerOptions {
    ServerOptions {
        commit_profile: CommitProfile::StandardGroup,
        environment: ENVIRONMENT,
        authorization_diagnostics: None,
    }
}

fn now() -> TestResult<Timestamp> {
    let seconds = i64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs())?;
    Ok(Timestamp::new(seconds, 0)?)
}

/// Opens a stopped primary the way `riffdbd` does: structural evidence, then
/// catalog history, then the operational ports.
fn open_stopped_primary(path: &Path) -> TestResult<RedbOperationalPorts> {
    let key = DigestKeyId::new(1).ok_or("nonzero digest key id")?;
    let inputs = StartupValidationInputs::new(
        now()?,
        ReadableCapabilityDigestInventory::new(vec![ReadableDigestKey::v1(key)])?,
        ReadableIdempotencyDigestInventory::new(vec![ReadableDigestKey::v1(key)])?,
    );
    let mut session = RedbStore::open(path)?.begin_structural_evidence(inputs)?;
    let mut cursor =
        StructuralEvidenceCursor::start(session.database_id(), session.open_session_id());
    let end = loop {
        match session.read_structural_evidence(
            cursor,
            EvidencePageLimit::new(64).ok_or("nonzero evidence page")?,
        )? {
            StructuralEvidencePage::Page { findings, next, .. } => {
                if !findings.is_empty() {
                    return Err("fresh primary reported structural findings".into());
                }
                cursor = next;
            }
            StructuralEvidencePage::ExactEnd(end) => break end,
        }
    };
    let (history, history_end) = validate_catalog_history(&mut session)?.into_parts();
    if !matches!(history, CatalogHistoryOutcome::Ready(_)) {
        return Err("fresh primary catalog history is not ready".into());
    }
    let StructuralOpenOutcome::Clean(opened) = session.finish(end, history_end)? else {
        return Err("fresh primary did not open cleanly".into());
    };
    Ok(opened
        .into_parts()
        .3
        .into_operational_after_catalog_validation()?)
}

/// Stores the state a database carries when a capability was issued under the
/// saga namespace before it was reserved. No public surface can write it any
/// more, so the stopped primary is seeded through the storage repository.
fn seed_stored_saga_namespace_capability(ws: &TestWorkspace) -> TestResult<String> {
    let mut ports = open_stopped_primary(&ws.database_path)?;
    let database_id = ports
        .published_changelog_snapshot_v3()?
        .authoritative_state_v3()?
        .history()
        .lineage()
        .database_id();
    let keys = CapabilityDigestKeyProvider::parse_document(CAPABILITY_KEYS)?;
    let issued = issue_capability_token(&SystemEntropy, &keys)?;
    let token = std::str::from_utf8(issued.text().expose_secret())?.to_owned();
    let capability_id = CapabilityId::from_unix_milliseconds_and_random(1_000, [0x5a; 10])?;
    let grant = CapabilityGrantV1::new(
        TenantScope::Global,
        PartitionScopeV1::All,
        CapabilityPermissionsV1::new(
            [
                CapabilityPermissionKindV1::AdministerCapabilities,
                CapabilityPermissionKindV1::ReadContract,
                CapabilityPermissionKindV1::ReadHealth,
            ]
            .into_iter()
            .map(CapabilityPermissionV1::unparameterized)
            .collect::<Result<Vec<_>, _>>()?,
        )?,
        Vec::new(),
        NonZeroU16::new(100).ok_or("nonzero scan bound")?,
        Vec::new(),
    )?;
    let created = now()?;
    let mut audiences = vec![
        Audience::new(GRPC_AUDIENCE)?,
        Audience::new(ws.mcp_audience())?,
    ];
    audiences.sort_unstable();
    let intent = CapabilityBootstrapIntentV1::new(
        capability_id,
        CapabilityRequestedRecordV1::new(
            database_id,
            Environment::new(ENVIRONMENT)?,
            ActorId::new(SAGA_PRINCIPAL)?,
            ActorKind::Human,
            NonZeroU32::new(3_600).ok_or("nonzero lifetime")?,
            audiences,
            grant,
        )?,
        BootstrapDigestCandidatesV1::new(vec![issued.digest()], issued.digest())?,
        created,
        Timestamp::new(created.seconds() + 3_600, 0)?,
        BootstrapServiceAuditStartV1::new(
            RequestId::from_unix_milliseconds_and_random(1_000, [0x5b; 10])?,
            created,
            ServiceIngressKindV1::Grpc,
            ServiceAuditTargetsV1::new([ServiceAuditTargetV1::Capability(capability_id)])?,
            None,
        )?,
    )?;
    if !matches!(
        ports.bootstrap_capability(&intent)?,
        CapabilityBootstrapResult::BootstrapCreated { .. }
    ) {
        return Err("the stopped primary did not store the seeded capability".into());
    }
    drop(ports);
    Ok(token)
}

fn capability_request(
    principal_id: &str,
    capability_seed: u8,
) -> TestResult<v1::CreateCapabilityRequest> {
    Ok(v1::CreateCapabilityRequest {
        request_id: RequestId::from_unix_milliseconds_and_random(2_000, [capability_seed; 10])?
            .as_bytes()
            .to_vec(),
        mode: v1::CapabilityCreateMode::Normal as i32,
        capability_id: CapabilityId::from_unix_milliseconds_and_random(
            2_000,
            [capability_seed; 10],
        )?
        .as_bytes()
        .to_vec(),
        principal_id: principal_id.to_owned(),
        actor_kind: v1::ActorKind::Agent as i32,
        requested_lifetime_seconds: 3_600,
        audiences: vec![GRPC_AUDIENCE.to_owned()],
        grant: Some(v1::CapabilityGrant {
            tenant_scope: Some(v1::TenantScope {
                scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
            }),
            partition_scope: Some(v1::PartitionScope {
                scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
            }),
            permissions: vec![v1::CapabilityPermission {
                permission: Some(v1::capability_permission::Permission::ReadHealth(
                    v1::Unit {},
                )),
            }],
            max_scan_rows: 100,
            ..Default::default()
        }),
    })
}

/// Bootstrap and ordinary creation both refuse the reserved namespace as a
/// validation failure, and leave both paths usable for ordinary principals.
async fn creation_refuses_the_saga_namespace() -> TestResult<()> {
    let ws = TestWorkspace::new("coex-saga-namespace-create")?;
    let mut server = ws.spawn_server(&server_options())?;

    let request_path = ws.root().join("saga-bootstrap.json");
    let mut audiences = vec![GRPC_AUDIENCE.to_owned(), ws.mcp_audience()];
    audiences.sort_unstable();
    let request = serde_json::json!({
        "principal_id": SAGA_PRINCIPAL,
        "actor_kind": "human",
        "requested_lifetime_seconds": 3600,
        "audiences": audiences,
        "grant": {
            "tenant_scope": {"type": "global"},
            "partition_scope": {"type": "all"},
            "permissions": [{"type": "read_health"}, {"type": "administer_capabilities"}],
            "field_visibility": [],
            "max_scan_rows": 100,
            "approval_required": []
        }
    });
    fs::write(&request_path, serde_json::to_vec(&request)?)?;
    fs::set_permissions(&request_path, fs::Permissions::from_mode(0o600))?;
    let client_config = ws.root().join("saga-bootstrap-client.toml");
    ws.write_client_config(&client_config, None)?;
    let refused = run_cli(
        [
            "--config".into(),
            client_config.into_os_string(),
            "capability".into(),
            "bootstrap".into(),
            "--request".into(),
            request_path.into_os_string(),
            "--generate".into(),
            ws.root().join("saga-bootstrap.material").into_os_string(),
            "--bearer-output".into(),
            ws.root().join("saga-bootstrap.credential").into_os_string(),
        ],
        None,
    )?;
    let refused_text = format!(
        "{}{}",
        String::from_utf8_lossy(&refused.stdout),
        String::from_utf8_lossy(&refused.stderr)
    );
    if refused.status.success() || !refused_text.to_ascii_lowercase().contains("validation") {
        return Err(format!(
            "bootstrap of a saga-namespace principal must fail validation ({}): {refused_text}",
            refused.status
        )
        .into());
    }

    // Any bootstrap attempt that fails stops this process's routing, as it did
    // before the reservation. The refused bootstrap wrote nothing: after a
    // restart the database is still unbootstrapped and the ordinary operator
    // bootstrap succeeds.
    server.shutdown()?;
    let mut server = ws.spawn_server(&server_options())?;
    ws.bootstrap_operator()?;
    // Control for the stdio MCP negative below: an ordinary principal's
    // credential gets its tools over the same bridge.
    let listed = stdio_tools_list(&ws, &ws.operator_credential_path)?;
    if !listed["result"]["tools"].is_array() {
        return Err(
            format!("an ordinary principal must list tools over stdio MCP: {listed}").into(),
        );
    }
    let (mut operator, operator_meta) = ws.connect_operator_grpc().await?;
    match operator
        .create_capability(capability_request(SAGA_PRINCIPAL, 0x61)?, &operator_meta)
        .await
    {
        Err(ClientError::Public(public)) if public.kind() == PublicErrorKind::Validation => {}
        other => {
            return Err(format!(
                "creating a saga-namespace principal must fail validation, got {other:?}"
            )
            .into());
        }
    }
    let created = operator
        .create_capability(
            capability_request("not-saga:CoexistenceSuite", 0x62)?,
            &operator_meta,
        )
        .await?;
    if !matches!(
        created.result,
        Some(v1::create_capability_response::Result::Normal(
            v1::NormalCreateCapabilityResult {
                result: Some(v1::normal_create_capability_result::Result::Created(_)),
            }
        ))
    ) {
        return Err(
            format!("a principal outside the namespace must be created: {created:?}").into(),
        );
    }
    drop(operator);
    server.shutdown()?;
    Ok(())
}

/// A capability already stored under the reserved namespace is denied at
/// authentication on gRPC and on hosted MCP; the daemon starts normally.
async fn stored_saga_namespace_capability_never_authenticates() -> TestResult<()> {
    let ws = TestWorkspace::new("coex-saga-namespace-auth")?;
    // The daemon initializes the database; it is then seeded while stopped.
    ws.spawn_server(&server_options())?.shutdown()?;
    let token = seed_stored_saga_namespace_capability(&ws)?;
    let credential_path = ws.root().join("stored-saga.credential");
    fs::write(&credential_path, &token)?;
    fs::set_permissions(&credential_path, fs::Permissions::from_mode(0o600))?;

    // No start-up failure and no migration: the daemon serves as usual.
    let mut server = ws.spawn_server(&server_options())?;

    let metadata = CallMetadata::authenticated(BearerCredential::new(&token)?)
        .with_database(DatabaseAlias::default_alias());
    let mut client = RiffDbClient::connect_verified_tls(&ws.tls_config()?).await?;
    for attempt in 0..2_u8 {
        match client
            .create_capability(
                capability_request("ordinary-principal", 0x70 + attempt)?,
                &metadata,
            )
            .await
        {
            Err(ClientError::DetailsFree(DetailsFreeStatus::Unauthenticated)) => {}
            other => {
                return Err(format!(
                    "a stored saga-namespace capability must not authenticate on gRPC, got {other:?}"
                )
                .into());
            }
        }
    }
    drop(client);

    // The CLI presents the same stored credential and is refused the same way.
    let cli_config = ws.root().join("stored-saga-client.toml");
    ws.write_client_config(&cli_config, Some(&credential_path))?;
    let cli_request = ws.root().join("stored-saga-create.json");
    fs::write(
        &cli_request,
        serde_json::to_vec(&serde_json::json!({
            "principal_id": "ordinary-principal",
            "actor_kind": "agent",
            "requested_lifetime_seconds": 3600,
            "audiences": [GRPC_AUDIENCE],
            "grant": {
                "tenant_scope": {"type": "global"},
                "partition_scope": {"type": "all"},
                "permissions": [{"type": "read_health"}],
                "field_visibility": [],
                "max_scan_rows": 100,
                "approval_required": []
            }
        }))?,
    )?;
    fs::set_permissions(&cli_request, fs::Permissions::from_mode(0o600))?;
    let cli = run_cli(
        [
            "--config".into(),
            cli_config.into_os_string(),
            "capability".into(),
            "create".into(),
            "--request".into(),
            cli_request.into_os_string(),
            "--credential-output".into(),
            ws.root()
                .join("stored-saga-created.credential")
                .into_os_string(),
        ],
        None,
    )?;
    let cli_text = format!(
        "{}{}",
        String::from_utf8_lossy(&cli.stdout),
        String::from_utf8_lossy(&cli.stderr)
    );
    if cli.status.success() || !cli_text.contains("\"authentication_failed\"") {
        return Err(format!(
            "a stored saga-namespace capability must be unauthenticated through the CLI ({}): \
             {cli_text}",
            cli.status
        )
        .into());
    }

    match McpSession::connect(ws.mcp_address(), &credential_path) {
        Err(error) if error.to_string().contains("status 401") => {}
        Err(error) => {
            return Err(format!(
                "a stored saga-namespace capability must be unauthenticated on MCP, got {error}"
            )
            .into());
        }
        Ok(_) => {
            return Err(
                "a stored saga-namespace capability must not open a hosted MCP session".into(),
            );
        }
    }

    stdio_mcp_never_authenticates_a_stored_saga_namespace_capability(&ws, &credential_path)?;

    server.shutdown()?;
    Ok(())
}

/// The stdio MCP bridge presents its configured credential to the daemon over
/// gRPC on every call. A stored saga-namespace capability gets no tool from
/// it: MCP has no capability-creation tool to refuse, so the negative is that
/// the credential never authenticates through this transport either.
fn stdio_mcp_never_authenticates_a_stored_saga_namespace_capability(
    ws: &TestWorkspace,
    credential_path: &Path,
) -> TestResult<()> {
    let listed = stdio_tools_list(ws, credential_path)?;
    // The bridge hides why discovery failed; the ordinary-principal control in
    // `creation_refuses_the_saga_namespace` lists tools over the same path.
    if listed.get("result").is_some()
        || listed["error"]["code"] != -32602
        || listed["error"]["message"] != "discovery unavailable"
    {
        return Err(format!(
            "a stored saga-namespace capability must get no tool over stdio MCP, got {listed}"
        )
        .into());
    }
    Ok(())
}

/// One `tools/list` over a fresh stdio MCP bridge presenting `credential_path`.
fn stdio_tools_list(ws: &TestWorkspace, credential_path: &Path) -> TestResult<serde_json::Value> {
    let mut session = McpStdioSession::spawn(ws, credential_path)?;
    let listed = session.roundtrip(&serde_json::json!({
        "jsonrpc": "2.0",
        "id": 100,
        "method": "tools/list",
    }))?;
    drop(session);
    Ok(listed)
}

/// `ADR-0378` obligation `saga-namespace-reserved`.
pub(super) async fn saga_namespace_principal_is_refused_at_capability_creation_and_authentication()
-> TestResult<()> {
    creation_refuses_the_saga_namespace().await?;
    stored_saga_namespace_capability_never_authenticates().await
}
