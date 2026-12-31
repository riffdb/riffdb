// req: RAP-006, RAP-007, RAP-008, RAP-011, RAP-018
//! `OBL-0428-9`: proves every public gRPC method, MCP tool, resource and
//! notification, CLI command, SDK call, and stream kind is registered as either
//! a tested template or a closed-reason exemption (`ADR-0428` decision 7.7).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use riffdb_policy::{RowPolicyOperationClassV1, row_policy_operation_class};

use crate::TestResult;
use crate::registries::{
    CLI_COMMANDS, ExemptionReason, GRPC_OPERATIONS, MCP_NOTIFICATIONS, MCP_RESOURCES, MCP_TOOLS,
    RegisteredOperation, RegistrationKind, SDK_CALLS, STREAM_KINDS, SurfaceKind,
};

fn assert_exact_registry(
    label: &str,
    expected_surface: SurfaceKind,
    discovered: &BTreeSet<String>,
    registered: &[RegisteredOperation],
) -> TestResult<()> {
    let mut reg_names = BTreeSet::new();
    for entry in registered {
        if entry.surface != expected_surface {
            return Err(format!(
                "{label}: entry `{}` has wrong surface {:?}",
                entry.name, entry.surface
            )
            .into());
        }
        if !reg_names.insert(entry.name.to_owned()) {
            return Err(format!("{label}: duplicate registration `{}`", entry.name).into());
        }
    }
    let missing: Vec<_> = discovered.difference(&reg_names).cloned().collect();
    let stale: Vec<_> = reg_names.difference(discovered).cloned().collect();
    if !missing.is_empty() || !stale.is_empty() {
        return Err(format!(
            "{label} registration mismatch:\n  unregistered public operations: {missing:#?}\n  stale registry entries: {stale:#?}"
        )
        .into());
    }
    Ok(())
}

fn discover_grpc_rpcs(repo_root: &Path) -> TestResult<(BTreeSet<String>, BTreeSet<String>)> {
    let mut all_rpcs = BTreeSet::new();
    let mut streaming_rpcs = BTreeSet::new();
    for rel in [
        "proto/riffdb/v1/services.proto",
        "proto/riffdb/v1/session.proto",
        "proto/riffdb/app/v1/application.proto",
    ] {
        let source = fs::read_to_string(repo_root.join(rel))?;
        let mut current_service: Option<String> = None;
        for raw_line in source.lines() {
            let line = raw_line.trim();
            if let Some(rest) = line.strip_prefix("service ") {
                if let Some(name) = rest.split_whitespace().next() {
                    current_service = Some(name.trim_end_matches('{').to_owned());
                }
            } else if let Some(rest) = line.strip_prefix("rpc ") {
                let Some(service) = current_service.as_deref() else {
                    continue;
                };
                let Some((name_part, after_name)) = rest.split_once('(') else {
                    continue;
                };
                let rpc_name = name_part.trim();
                let full_name = format!("{service}.{rpc_name}");
                let (req_part, after_req) = after_name.split_once(')').unwrap_or((after_name, ""));
                let resp_part = after_req
                    .split_once("returns")
                    .and_then(|(_, rhs)| rhs.split_once('('))
                    .and_then(|(_, rhs)| rhs.split_once(')'))
                    .map_or("", |(inner, _)| inner);
                if req_part.contains("stream ") || resp_part.contains("stream ") {
                    streaming_rpcs.insert(format!("grpc::{full_name}"));
                }
                all_rpcs.insert(full_name);
            }
        }
    }
    Ok((all_rpcs, streaming_rpcs))
}

fn discover_mcp_fixed_tools(repo_root: &Path) -> TestResult<BTreeSet<String>> {
    let path = repo_root.join("crates/riffdb-api-mcp/fixtures/fixed-tool-registry-v1.json");
    let raw = fs::read_to_string(&path)?;
    let value: serde_json::Value = serde_json::from_str(&raw)?;
    let mut tools = BTreeSet::new();
    let list = value
        .get("tools")
        .and_then(serde_json::Value::as_array)
        .or_else(|| value.as_array())
        .ok_or("fixed-tool-registry-v1.json did not contain a tool array")?;
    for entry in list {
        let name = entry
            .get("name")
            .and_then(serde_json::Value::as_str)
            .ok_or("MCP fixed tool missing name")?;
        tools.insert(name.to_owned());
    }
    // Dynamic tool families exposed via McpInvocationTarget::Dynamic.
    let handler_src = fs::read_to_string(repo_root.join("crates/riffdb-api-mcp/src/handler.rs"))?;
    if !handler_src.contains("Dynamic(String)") {
        return Err(
            "expected McpInvocationTarget::Dynamic in riffdb-api-mcp/src/handler.rs".into(),
        );
    }
    tools.insert("dynamic::command".to_owned());
    tools.insert("dynamic::query".to_owned());
    tools.insert("dynamic::reactive".to_owned());
    Ok(tools)
}

fn parse_rust_enum_variants(source: &str, header: &str) -> TestResult<Vec<String>> {
    let (_, after) = source
        .split_once(header)
        .ok_or_else(|| format!("missing enum header `{header}`"))?;
    let mut depth = 1_usize;
    let mut end_offset = None;
    for (idx, ch) in after.char_indices() {
        match ch {
            '{' => depth += 1,
            '}' => {
                depth -= 1;
                if depth == 0 {
                    end_offset = Some(idx);
                    break;
                }
            }
            _ => {}
        }
    }
    let body = &after[..end_offset.ok_or_else(|| format!("unterminated enum `{header}`"))?];
    let mut variants = Vec::new();
    let mut brace_depth = 0_usize;
    let mut paren_depth = 0_usize;
    for line in body.lines() {
        let trimmed = line.trim();
        let at_top = brace_depth == 0 && paren_depth == 0;
        if at_top
            && !trimmed.is_empty()
            && !trimmed.starts_with("//")
            && !trimmed.starts_with('#')
            && trimmed
                .chars()
                .next()
                .is_some_and(|ch| ch.is_ascii_uppercase())
        {
            let ident: String = trimmed
                .chars()
                .take_while(|ch| ch.is_ascii_alphanumeric() || *ch == '_')
                .collect();
            if !ident.is_empty() {
                variants.push(ident);
            }
        }
        if !trimmed.starts_with("//") {
            for ch in trimmed.chars() {
                match ch {
                    '{' => brace_depth += 1,
                    '}' => brace_depth = brace_depth.saturating_sub(1),
                    '(' => paren_depth += 1,
                    ')' => paren_depth = paren_depth.saturating_sub(1),
                    _ => {}
                }
            }
        }
    }
    Ok(variants)
}

fn discover_mcp_resources(repo_root: &Path) -> TestResult<BTreeSet<String>> {
    let source = fs::read_to_string(repo_root.join("crates/riffdb-api-mcp/src/locator.rs"))?;
    Ok(
        parse_rust_enum_variants(&source, "pub enum McpResourceLocator {")?
            .into_iter()
            .collect(),
    )
}

fn discover_mcp_notifications(repo_root: &Path) -> TestResult<BTreeSet<String>> {
    let source = fs::read_to_string(repo_root.join("crates/riffdb-api-mcp/src/observer.rs"))?;
    let mut notifications: BTreeSet<String> =
        parse_rust_enum_variants(&source, "pub enum McpObserverNotification {")?
            .into_iter()
            .collect();
    let handler_src = fs::read_to_string(repo_root.join("crates/riffdb-api-mcp/src/handler.rs"))?;
    if handler_src.contains("notify_progress") {
        notifications.insert("notifications/progress".to_owned());
    }
    if handler_src.contains("CancelledNotificationParam") {
        notifications.insert("notifications/cancelled".to_owned());
    }
    Ok(notifications)
}

fn parse_rust_enum_variants_with_subcommands(
    source: &str,
    header: &str,
) -> TestResult<Vec<(String, Option<String>)>> {
    let (_, after) = source
        .split_once(header)
        .ok_or_else(|| format!("missing enum header `{header}`"))?;
    let mut depth = 1_usize;
    let mut end_offset = None;
    for (idx, ch) in after.char_indices() {
        match ch {
            '{' => depth += 1,
            '}' => {
                depth -= 1;
                if depth == 0 {
                    end_offset = Some(idx);
                    break;
                }
            }
            _ => {}
        }
    }
    let body = &after[..end_offset.ok_or_else(|| format!("unterminated enum `{header}`"))?];
    let mut variants: Vec<(String, Option<String>)> = Vec::new();
    let mut brace_depth = 0_usize;
    let mut paren_depth = 0_usize;
    let mut expect_subcommand_field = false;
    for line in body.lines() {
        let trimmed = line.trim();
        let at_top = brace_depth == 0 && paren_depth == 0;
        if at_top
            && !trimmed.is_empty()
            && !trimmed.starts_with("//")
            && !trimmed.starts_with('#')
            && trimmed
                .chars()
                .next()
                .is_some_and(|ch| ch.is_ascii_uppercase())
        {
            let ident: String = trimmed
                .chars()
                .take_while(|ch| ch.is_ascii_alphanumeric() || *ch == '_')
                .collect();
            if !ident.is_empty() {
                variants.push((ident, None));
                expect_subcommand_field = false;
            }
        } else if !at_top && trimmed.starts_with("#[command(subcommand)]") {
            expect_subcommand_field = true;
        } else if !at_top
            && expect_subcommand_field
            && !trimmed.starts_with("//")
            && !trimmed.starts_with('#')
        {
            if let Some((_, ty_part)) = trimmed.split_once(':') {
                let raw_ty = ty_part.trim().trim_end_matches(',').trim();
                let unwrapped = raw_ty
                    .strip_prefix("Option<")
                    .and_then(|s| s.strip_suffix('>'))
                    .unwrap_or(raw_ty)
                    .trim();
                let short_ty = unwrapped
                    .rsplit("::")
                    .next()
                    .unwrap_or(unwrapped)
                    .to_owned();
                if let Some(last) = variants.last_mut() {
                    last.1 = Some(short_ty);
                }
            }
            expect_subcommand_field = false;
        }
        if !trimmed.starts_with("//") {
            for ch in trimmed.chars() {
                match ch {
                    '{' => brace_depth += 1,
                    '}' => brace_depth = brace_depth.saturating_sub(1),
                    '(' => paren_depth += 1,
                    ')' => paren_depth = paren_depth.saturating_sub(1),
                    _ => {}
                }
            }
        }
    }
    Ok(variants)
}

fn discover_cli_commands(repo_root: &Path) -> TestResult<BTreeSet<String>> {
    let mut all_enums: BTreeMap<String, Vec<(String, Option<String>)>> = BTreeMap::new();
    for rel in [
        "crates/riffdb-cli/src/cli.rs",
        "crates/riffdb-cli/src/saga.rs",
    ] {
        let source = fs::read_to_string(repo_root.join(rel))?;
        for line in source.lines() {
            let trimmed = line.trim();
            for prefix in ["pub(crate) enum ", "pub enum ", "enum "] {
                if let Some(rest) = trimmed.strip_prefix(prefix)
                    && let Some((name, _)) = rest.split_once(" {")
                {
                    let header = format!("{prefix}{name} {{");
                    all_enums.insert(
                        name.to_owned(),
                        parse_rust_enum_variants_with_subcommands(&source, &header)?,
                    );
                }
            }
        }
    }

    fn walk(
        enum_name: &str,
        prefix: Option<&str>,
        enums: &BTreeMap<String, Vec<(String, Option<String>)>>,
        out: &mut BTreeSet<String>,
    ) -> TestResult<()> {
        let variants = enums
            .get(enum_name)
            .ok_or_else(|| format!("missing CLI subcommand enum `{enum_name}`"))?;
        for (variant, child_enum) in variants {
            let path = match prefix {
                Some(p) => format!("{p}.{variant}"),
                None => variant.clone(),
            };
            out.insert(path.clone());
            if let Some(child) = child_enum {
                walk(child, Some(&path), enums, out)?;
            }
        }
        Ok(())
    }

    let mut discovered = BTreeSet::new();
    walk("TopLevel", None, &all_enums, &mut discovered)?;
    Ok(discovered)
}

fn discover_impl_pub_async_methods(source: &str, type_name: &str) -> Vec<String> {
    let mut methods = Vec::new();
    for needle in [
        format!("impl {type_name} {{"),
        format!("impl crate::{type_name} {{"),
    ] {
        let mut cursor = source;
        while let Some((_, after)) = cursor.split_once(&needle) {
            let mut depth = 1_usize;
            let mut end = after.len();
            for (idx, ch) in after.char_indices() {
                match ch {
                    '{' => depth += 1,
                    '}' => {
                        depth -= 1;
                        if depth == 0 {
                            end = idx;
                            break;
                        }
                    }
                    _ => {}
                }
            }
            let block = &after[..end];
            let lines: Vec<&str> = block.lines().collect();
            let mut i = 0_usize;
            while i < lines.len() {
                let trimmed = lines[i].trim();
                if let Some(rest) = trimmed.strip_prefix("pub async fn ") {
                    let name: String = rest
                        .chars()
                        .take_while(|ch| ch.is_ascii_alphanumeric() || *ch == '_')
                        .collect();
                    if !name.is_empty() {
                        methods.push(name);
                    }
                } else {
                    for macro_prefix in ["unary!(", "unary_exchange!(", "unary_application!("] {
                        if let Some(rest) = trimmed.strip_prefix(macro_prefix) {
                            let arg_src = if rest.trim().is_empty() && i + 1 < lines.len() {
                                lines[i + 1].trim()
                            } else {
                                rest.trim()
                            };
                            let name: String = arg_src
                                .chars()
                                .take_while(|ch| ch.is_ascii_alphanumeric() || *ch == '_')
                                .collect();
                            if !name.is_empty() {
                                methods.push(name);
                            }
                        }
                    }
                }
                i += 1;
            }
            cursor = &after[end..];
        }
    }
    methods
}

fn collect_rs_files(dir: &Path, out: &mut Vec<std::path::PathBuf>) -> TestResult<()> {
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_dir() {
            collect_rs_files(&path, out)?;
        } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
            out.push(path);
        }
    }
    Ok(())
}

fn discover_sdk_calls(repo_root: &Path) -> TestResult<BTreeSet<String>> {
    let mut discovered = BTreeSet::new();

    // Driver host protocol & catalog enums
    let proto_src =
        fs::read_to_string(repo_root.join("crates/riffdb-driver-host/src/protocol.rs"))?;
    for v in parse_rust_enum_variants(&proto_src, "pub enum DriverRequest {")? {
        discovered.insert(format!("DriverRequest::{v}"));
    }
    let cat_src = fs::read_to_string(repo_root.join("crates/riffdb-driver-host/src/catalog.rs"))?;
    for (enum_name, header) in [
        ("OperationKind", "pub enum OperationKind {"),
        ("ReactiveKind", "pub enum ReactiveKind {"),
        ("VectorInspectionKind", "pub enum VectorInspectionKind {"),
    ] {
        for v in parse_rust_enum_variants(&cat_src, header)? {
            discovered.insert(format!("{enum_name}::{v}"));
        }
    }
    let op_proto_src =
        fs::read_to_string(repo_root.join("crates/riffdb-driver-host/src/operator_protocol.rs"))?;
    for v in parse_rust_enum_variants(&op_proto_src, "pub enum OperatorDriverRequest {")? {
        discovered.insert(format!("OperatorDriverRequest::{v}"));
    }

    // Scan EVERY `.rs` file under `crates/riffdb-client-rust/src/` so no
    // `StableApplicationClient` or `RiffDbClient` method (direct or macro-generated)
    // can ever escape discovery!
    let mut rs_files = Vec::new();
    collect_rs_files(
        &repo_root.join("crates/riffdb-client-rust/src"),
        &mut rs_files,
    )?;
    rs_files.sort();
    for path in rs_files {
        let src = fs::read_to_string(&path)?;
        for method in discover_impl_pub_async_methods(&src, "StableApplicationClient") {
            discovered.insert(format!("StableApplicationClient::{method}"));
        }
        for method in discover_impl_pub_async_methods(&src, "RiffDbClient") {
            discovered.insert(format!("RiffDbClient::{method}"));
        }
    }

    Ok(discovered)
}

fn service_operation_grpc_rpc(op: riffdb_types::ServiceOperationV1) -> &'static str {
    use riffdb_types::ServiceOperationV1 as Op;
    match op {
        Op::ValidateContract => "ContractService.ValidateContract",
        Op::ExplainCommand => "ContractService.ExplainCommand",
        Op::DeployContract => "ContractService.DeployContract",
        Op::GetActiveContract => "ContractService.GetActiveContract",
        Op::GetContractVersion => "ContractService.GetContractVersion",
        Op::DiscoverCommandTools => "ContractService.DiscoverCommandTools",
        Op::DiscoverResources => "ContractService.DiscoverResources",
        Op::GetReactiveWakeup => "ContractService.GetReactiveWakeup",
        Op::ExecuteCommand => "CommandService.Execute",
        Op::ResolveCommandOutcome => "CommandService.GetOutcome",
        Op::RecoverCommandOutcome => "CommandService.RecoverOutcome",
        Op::GetEntity => "QueryService.GetEntity",
        Op::ScanIndex => "QueryService.ScanIndex",
        Op::QueryProjection => "QueryService.QueryProjection",
        Op::GetProjectionStatus => "QueryService.GetProjectionStatus",
        Op::WatchNamedQuery => "QueryService.WatchNamedQuery",
        Op::GetCommit => "CommitService.GetCommit",
        Op::ScanCommits => "CommitService.ScanCommits",
        Op::SubscribeToCommits => "CommitService.SubscribeCommits",
        Op::TraceProvenance => "CommitService.TraceProvenance",
        Op::DescribeEvent => "EventService.DescribeEvent",
        Op::ReplayEvents => "EventService.ReplayEvents",
        Op::TailEvents => "EventService.TailEvents",
        Op::ConsumeEventStream => "EventService.ConsumeEventStream",
        Op::AcknowledgeEventStream => "EventService.AcknowledgeEventStream",
        Op::NegativeAcknowledgeEventStream => "EventService.NegativeAcknowledgeEventStream",
        Op::SeekEventStreamConsumer => "EventService.SeekEventStreamConsumer",
        Op::RetireEventStreamConsumer => "EventService.RetireEventStreamConsumer",
        Op::GetEventStreamConsumerStatus => "EventService.GetEventStreamConsumerStatus",
        Op::ConsumeContextualSubscription => "EventService.ConsumeContextualSubscription",
        Op::AcknowledgeContextualSubscription => "EventService.AcknowledgeContextualSubscription",
        Op::NegativeAcknowledgeContextualSubscription => {
            "EventService.NegativeAcknowledgeContextualSubscription"
        }
        Op::GetContextualSubscriptionStatus => "EventService.GetContextualSubscriptionStatus",
        Op::ExecuteContextualReaction => "EventService.ExecuteContextualReaction",
        Op::GetHealth => "AdminService.Health",
        Op::GetStatistics => "AdminService.Stats",
        Op::CreateCapability => "AdminService.CreateCapability",
        Op::RevokeCapability => "AdminService.RevokeCapability",
        Op::ListPendingOutboxDeliveries => "AdminService.ListPendingOutboxDeliveries",
        Op::ApplyContractMigration => "AdminService.ApplyContractMigration",
        Op::StartApplicationInstallation => "AdminService.StartApplicationInstallation",
        Op::GetApplicationInstallation => "AdminService.GetApplicationInstallation",
        Op::StartApplicationExport => "AdminService.StartApplicationExport",
        Op::GetApplicationExportPage => "AdminService.GetApplicationExportPage",
        Op::GetApplicationExport => "AdminService.GetApplicationExport",
        Op::CancelApplicationExport => "AdminService.CancelApplicationExport",
        Op::StartApplicationReimport => "AdminService.StartApplicationReimport",
        Op::ApplyApplicationReimportPage => "AdminService.ApplyApplicationReimportPage",
        Op::GetApplicationReimport => "AdminService.GetApplicationReimport",
        Op::CancelApplicationReimport => "AdminService.CancelApplicationReimport",
        Op::RegisterFollower => "AdminService.RegisterFollower",
        Op::RetireFollower => "AdminService.RetireFollower",
        Op::FenceReplicationPrimary => "AdminService.FenceReplicationPrimary",
        Op::StreamChangelog => "ReplicationService.StreamChangelog",
        Op::PromoteFollower => "AdminService.PromoteFollower",
        Op::AbandonSaga => "AdminService.AbandonSaga",
        Op::AcknowledgePromotionReceiptLoss => "AdminService.AcknowledgePromotionReceiptLoss",
        Op::GetClusterStatus => "AdminService.GetClusterStatus",
        Op::ChangeCluster => "AdminService.ChangeCluster",
        Op::DescribeContract => "ApplicationQueryService.DescribeContract",
        Op::CheckQuery => "ApplicationQueryService.CheckQuery",
        Op::ExplainQuery => "ApplicationQueryService.ExplainQuery",
        Op::ExecuteQuery => "ApplicationQueryService.ExecuteQuery",
        Op::DeployQueryModule => "ApplicationQueryService.DeployQueryModule",
        Op::DeployReactiveModule => "ApplicationQueryService.DeployReactiveModule",
        Op::ExecuteProjectedQuery => "ApplicationQueryService.ExecuteProjectedQuery",
        Op::InspectVectorState => "ApplicationQueryService.InspectVectorState",
    }
}

fn verify_exemptions_match_decision_4_classes() -> TestResult<()> {
    // Every ServiceOperationV1 classified as PolicyScoped, ByBoundScope, or
    // RefusedWithRowPolicyGrant MUST have a template (never exempted!).
    for declaration in riffdb_operation_registry::OPERATIONS {
        let class = row_policy_operation_class(declaration.operation);
        let grpc_rpc = service_operation_grpc_rpc(declaration.operation);
        let entry = GRPC_OPERATIONS
            .iter()
            .find(|candidate| candidate.name == grpc_rpc)
            .ok_or_else(|| {
                format!(
                    "operation registry entry `{:?}` ({grpc_rpc}) missing from GRPC_OPERATIONS",
                    declaration.operation
                )
            })?;
        match class {
            RowPolicyOperationClassV1::PolicyScoped
            | RowPolicyOperationClassV1::ByBoundScope
            | RowPolicyOperationClassV1::RefusedWithRowPolicyGrant => {
                if !matches!(entry.registration, RegistrationKind::Template(_)) {
                    return Err(format!(
                        "gRPC operation `{grpc_rpc}` has class {class:?} and MUST be registered as a template, not exempt"
                    )
                    .into());
                }
            }
            RowPolicyOperationClassV1::Administrative => {
                if entry.registration != RegistrationKind::Exempt(ExemptionReason::Administrative) {
                    return Err(format!(
                        "gRPC operation `{grpc_rpc}` is Administrative in decision 4 and must use ExemptionReason::Administrative"
                    )
                    .into());
                }
            }
            RowPolicyOperationClassV1::NoApplicationRows => {
                // Allowed to be either a Template (we test discovery/health/etc.) or NoApplicationRows.
                if matches!(
                    entry.registration,
                    RegistrationKind::Exempt(ExemptionReason::Administrative)
                ) {
                    return Err(format!(
                        "gRPC operation `{grpc_rpc}` is NoApplicationRows in decision 4, not Administrative"
                    )
                    .into());
                }
            }
        }
    }
    Ok(())
}

fn verify_all_registered_templates_are_implemented() -> TestResult<()> {
    let implemented: BTreeSet<&str> = crate::operations::IMPLEMENTED_TEMPLATES
        .iter()
        .copied()
        .collect();
    let mut used = BTreeSet::new();
    for (label, list) in [
        ("GRPC_OPERATIONS", GRPC_OPERATIONS),
        ("MCP_TOOLS", MCP_TOOLS),
        ("MCP_RESOURCES", MCP_RESOURCES),
        ("MCP_NOTIFICATIONS", MCP_NOTIFICATIONS),
        ("CLI_COMMANDS", CLI_COMMANDS),
        ("SDK_CALLS", SDK_CALLS),
        ("STREAM_KINDS", STREAM_KINDS),
    ] {
        for entry in list {
            if let RegistrationKind::Template(template_name) = entry.registration {
                if !implemented.contains(template_name) {
                    return Err(format!(
                        "{label}: entry `{}` references unimplemented template `{template_name}`",
                        entry.name
                    )
                    .into());
                }
                used.insert(template_name);
            }
        }
    }
    let unused: Vec<&&str> = implemented.difference(&used).collect();
    if !unused.is_empty() {
        return Err(format!("IMPLEMENTED_TEMPLATES contains unused entries: {unused:?}").into());
    }
    Ok(())
}

// req: RAP-006, RAP-007, RAP-008, RAP-011, RAP-018
pub(crate) fn every_public_operation_is_registered_with_the_noninterference_harness(
    repo_root: &Path,
) -> TestResult<()> {
    let (grpc_rpcs, mut stream_kinds) = discover_grpc_rpcs(repo_root)?;
    assert_exact_registry(
        "gRPC methods",
        SurfaceKind::GrpcMethod,
        &grpc_rpcs,
        GRPC_OPERATIONS,
    )?;

    let mcp_tools = discover_mcp_fixed_tools(repo_root)?;
    assert_exact_registry("MCP tools", SurfaceKind::McpTool, &mcp_tools, MCP_TOOLS)?;

    let mcp_resources = discover_mcp_resources(repo_root)?;
    assert_exact_registry(
        "MCP resources",
        SurfaceKind::McpResource,
        &mcp_resources,
        MCP_RESOURCES,
    )?;

    let mcp_notifications = discover_mcp_notifications(repo_root)?;
    assert_exact_registry(
        "MCP notifications",
        SurfaceKind::McpNotification,
        &mcp_notifications,
        MCP_NOTIFICATIONS,
    )?;

    let cli_commands = discover_cli_commands(repo_root)?;
    assert_exact_registry(
        "CLI commands",
        SurfaceKind::CliCommand,
        &cli_commands,
        CLI_COMMANDS,
    )?;

    let sdk_calls = discover_sdk_calls(repo_root)?;
    assert_exact_registry("SDK calls", SurfaceKind::SdkCall, &sdk_calls, SDK_CALLS)?;

    // Add MCP and SDK stream kinds discovered alongside gRPC streams.
    stream_kinds.insert("mcp::sse_notifications".to_owned());
    stream_kinds.insert("sdk::stream_named_query".to_owned());
    stream_kinds.insert("sdk::watch_named_query".to_owned());
    stream_kinds.insert("sdk::stream_event_consumer".to_owned());
    assert_exact_registry(
        "Stream kinds",
        SurfaceKind::StreamKind,
        &stream_kinds,
        STREAM_KINDS,
    )?;

    verify_exemptions_match_decision_4_classes()?;
    verify_all_registered_templates_are_implemented()?;
    Ok(())
}
