// req: MCP-001, SEC-001
//! Hosted MCP per-session credential-failure accounting against a real
//! `riffdbd` (`ADR-0377` decision 7): a credential the daemon's authenticator
//! rejects as revoked (`CapabilityRevoked`) is charged against the live
//! session it names, authenticated activity of the session's own capability
//! resets the count, and the fifth consecutive charged failure terminates the
//! session.

use riffdb_client_rust::v1;
use riffdb_types::{CapabilityId, RequestId};

use crate::support::{CommitProfile, McpSession, ServerOptions, TestResult, TestWorkspace};

/// Documented hosted session credential-failure threshold.
const SESSION_CREDENTIAL_FAILURE_THRESHOLD: usize = 5;
const OK: u16 = 200;
const UNAUTHORIZED: u16 = 401;
const NOT_FOUND: u16 = 404;

pub(crate) async fn run() -> TestResult<()> {
    hosted_mcp_session_is_charged_for_a_revoked_capability().await
}

/// Creates a second capability with the MCP audience and returns its id and
/// one-time token.
async fn create_other_mcp_capability(ws: &TestWorkspace) -> TestResult<(CapabilityId, String)> {
    let (mut operator, operator_meta) = ws.connect_operator_grpc().await?;
    let capability_id = CapabilityId::from_unix_milliseconds_and_random(3_000, [0x6c; 10])?;
    let created = operator
        .create_capability(
            v1::CreateCapabilityRequest {
                rotates_capability_id: None,
                request_id: RequestId::from_unix_milliseconds_and_random(3_000, [0x6d; 10])?
                    .as_bytes()
                    .to_vec(),
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: capability_id.as_bytes().to_vec(),
                principal_id: "hosted-mcp-other".to_owned(),
                actor_kind: v1::ActorKind::Agent as i32,
                requested_lifetime_seconds: 3_600,
                audiences: vec![ws.mcp_audience()],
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
            },
            &operator_meta,
        )
        .await?;
    let Some(v1::create_capability_response::Result::Normal(v1::NormalCreateCapabilityResult {
        result: Some(v1::normal_create_capability_result::Result::Created(created)),
    })) = created.result
    else {
        return Err(format!("the second MCP capability must be created: {created:?}").into());
    };
    Ok((capability_id, created.token))
}

async fn revoke(ws: &TestWorkspace, capability_id: CapabilityId) -> TestResult<()> {
    let (mut operator, operator_meta) = ws.connect_operator_grpc().await?;
    operator
        .revoke_capability(
            v1::RevokeCapabilityRequest {
                request_id: RequestId::from_unix_milliseconds_and_random(3_001, [0x6e; 10])?
                    .as_bytes()
                    .to_vec(),
                capability_id: capability_id.as_bytes().to_vec(),
                reason: v1::RevocationReason::Requested as i32,
            },
            &operator_meta,
        )
        .await?;
    Ok(())
}

fn expect_status(observed: u16, expected: u16, case: &str) -> TestResult<()> {
    if observed == expected {
        Ok(())
    } else {
        Err(format!("{case}: expected HTTP {expected}, got {observed}").into())
    }
}

/// `ADR-0377` decision 7: a revoked credential presented with a live session
/// id is charged against that session.
pub(crate) async fn hosted_mcp_session_is_charged_for_a_revoked_capability() -> TestResult<()> {
    let ws = TestWorkspace::new("mcp-revoked-charge")?;
    let mut server = ws.spawn_server(&ServerOptions {
        commit_profile: CommitProfile::StandardGroup,
        environment: "development",
        authorization_diagnostics: None,
    })?;
    ws.bootstrap_operator()?;
    let (other_id, other_token) = create_other_mcp_capability(&ws).await?;
    let owner = McpSession::connect(ws.mcp_address(), &ws.operator_credential_path)?;
    expect_status(owner.list_tools_status()?, OK, "the owner's session serves")?;

    // A valid credential of another capability is not a credential failure:
    // however often it names the session, it is neither charged nor a reset.
    for attempt in 0..SESSION_CREDENTIAL_FAILURE_THRESHOLD + 1 {
        let status = owner.list_tools_status_with(&other_token)?;
        if status == OK {
            return Err(format!(
                "attempt {attempt}: another capability must not use the owner's session"
            )
            .into());
        }
    }
    expect_status(
        owner.list_tools_status()?,
        OK,
        "a valid other credential must not be charged",
    )?;

    revoke(&ws, other_id).await?;

    // Below the threshold, the owner's own activity resets the count, so a
    // lifetime total above the threshold does not terminate the session.
    for round in 0..2 {
        for _ in 0..SESSION_CREDENTIAL_FAILURE_THRESHOLD - 1 {
            expect_status(
                owner.list_tools_status_with(&other_token)?,
                UNAUTHORIZED,
                "a revoked credential is rejected",
            )?;
        }
        expect_status(
            owner.list_tools_status()?,
            OK,
            &format!("round {round}: the owner's activity resets the count"),
        )?;
    }

    // Consecutive revoked-credential failures at the threshold terminate it.
    for _ in 0..SESSION_CREDENTIAL_FAILURE_THRESHOLD {
        expect_status(
            owner.list_tools_status_with(&other_token)?,
            UNAUTHORIZED,
            "a revoked credential is rejected",
        )?;
    }
    expect_status(
        owner.list_tools_status()?,
        NOT_FOUND,
        "revoked-credential failures at the threshold terminate the session",
    )?;

    // A fresh session for the owner still opens: only the session ended.
    let fresh = McpSession::connect(ws.mcp_address(), &ws.operator_credential_path)?;
    expect_status(fresh.list_tools_status()?, OK, "a new owner session serves")?;
    server.shutdown()?;
    Ok(())
}
