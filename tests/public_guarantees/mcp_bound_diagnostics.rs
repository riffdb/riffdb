// req: MCP-001, VEC-002
//! Hosted MCP answers a contract refused with an `RDB-C020` bound diagnostic
//! with the code's registered, value-free summary and the diagnostic's
//! source span, for both `riffdb_contract_validate` and
//! `riffdb_contract_deploy`, against a real `riffdbd`. Before the fix the
//! valued compiler summary went on the wire, the gRPC path's registered
//! schema refused it, and gRPC answered a details-free internal error.

use serde_json::{Value, json};

use crate::support::{CommitProfile, McpSession, ServerOptions, TestResult, TestWorkspace};

const REGISTERED_SUMMARY: &str = "a compiled artifact exceeds a fixed semantic bound";

pub(crate) async fn run() -> TestResult<()> {
    bound_diagnostics_carry_the_registered_summary_over_mcp().await
}

/// A model identity one byte past the 128-byte bound (ADR-0039 Amendment 3).
fn overlong_model_source() -> (String, String) {
    let model = "m".repeat(129);
    let source = format!(
        r#"contract BoundDiagnostics version 1 {{
  entity Document {{
    key (org_id: uuid, doc_id: uuid)
    field title: string<64>
    vector_field embedding(4, cosine, (title), staleness_slo 60, model "{model}", current_version "r1", replay_age_seconds 86400, replay_bytes 1048576, replay_backlog 1000)
  }}

  aggregate Documents {{
    root Document
    partition_by org_id
    conflict_key (org_id, doc_id)
  }}
}}
"#
    );
    (source, format!("\"{model}\""))
}

fn semantic_diagnostic<'a>(response: &'a Value, branch: &str) -> TestResult<&'a Value> {
    response["result"]["structuredContent"][branch]["semantic"]["diagnostics"]
        .get(0)
        .ok_or_else(|| format!("no {branch} semantic diagnostic in {response}").into())
}

fn assert_registered(
    diagnostic: &Value,
    source: &str,
    spanned: &str,
    case: &str,
) -> TestResult<()> {
    if diagnostic["code"] != json!("RDB-C020") || diagnostic["summary"] != json!(REGISTERED_SUMMARY)
    {
        return Err(format!("{case}: not the registered RDB-C020 summary: {diagnostic}").into());
    }
    let span = &diagnostic["primary_span"];
    let (Some(start), Some(end)) = (span["start"].as_u64(), span["end"].as_u64()) else {
        return Err(format!("{case}: no primary span: {diagnostic}").into());
    };
    let observed = source.get(start as usize..end as usize).unwrap_or_default();
    if observed != spanned {
        return Err(format!("{case}: span covers {observed:?}").into());
    }
    Ok(())
}

pub(crate) async fn bound_diagnostics_carry_the_registered_summary_over_mcp() -> TestResult<()> {
    let ws = TestWorkspace::new("mcp-bound-diagnostics")?;
    let mut server = ws.spawn_server(&ServerOptions {
        commit_profile: CommitProfile::StandardGroup,
        environment: "development",
        authorization_diagnostics: None,
    })?;
    ws.bootstrap_operator()?;
    let session = McpSession::connect(ws.mcp_address(), &ws.operator_credential_path)?;
    let (source, spanned) = overlong_model_source();

    let validated = session.call_tool(
        "riffdb_contract_validate",
        json!({ "source": source.clone() }),
    )?;
    assert_registered(
        semantic_diagnostic(&validated, "invalid")?,
        &source,
        &spanned,
        "validate",
    )?;
    let deployed = session.call_tool(
        "riffdb_contract_deploy",
        json!({ "source": source.clone() }),
    )?;
    assert_registered(
        semantic_diagnostic(&deployed, "invalid_source")?,
        &source,
        &spanned,
        "deploy",
    )?;
    server.shutdown()?;
    Ok(())
}
