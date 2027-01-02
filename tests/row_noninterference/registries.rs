//! Authoritative registries for the `ADR-0428` decision 7 differential
//! noninterference gate (`OBL-0428-9`, `OBL-0428-11`).
//!
//! No exemption, canonicalisation, or seed is configurable outside these
//! committed registries (`WP-1028` interface-safety design test).

/// Closed hidden-data classes documented in `docs/security/ROW-SECURITY.md`.
pub(crate) const HIDDEN_DATA_CLASSES: [&str; 6] = [
    "Rows outside the caller's tenant or partition scope.",
    "Rows of entities the caller lacks permission to access, including protected entities the caller's grant does not name.",
    "Rows denied by the policy for the requested operation.",
    "Fields on visible rows outside the caller's field grant.",
    "Events with absent or hidden anchors, and unanchored events for protected consumers.",
    "Data derived from hidden rows, including aggregate, projection, index, corpus, and provider statistics and vector evidence that depend on them.",
];

/// Closed observable-answer channels documented in `docs/security/ROW-SECURITY.md`
/// (`ADR-0427` decision 3(a)-(j)).
pub(crate) const OBSERVABLE_CHANNELS: [&str; 10] = [
    "Result bytes, including rows, fields, aggregates, counts, ranks, scores, snippets, statistics, and explain and catalog output.",
    "Errors, including class, code, retryability, diagnostics, resource identity, and details.",
    "Bound answers, including `ResourceLimit`, `bounded_progress`, continuation indicators, and reported work.",
    "Positions and watermarks, including event IDs, `causing_event_id`, `observed_upper`, frontiers, heads, lag, `CommitToken`, `ProjectionFrontier`, staleness, build and rebuild progress, and history incarnation.",
    "Cursors and tokens, which must be byte-identical or opaque and unlinkable.",
    "Outcomes, stored outcomes, replays, lookups, provenance, audit records, and commit summaries the caller can read.",
    "Deliveries and their count and order, including event replay and tail, consumer leases, acknowledgements and status, contextual work, hydration and reactions, and live snapshots, diffs, resets and closures.",
    "Export pages and receipts.",
    "Availability, including stream closure and database readiness.",
    "Rendering of these answers in gRPC, MCP text, structured content, resources, notifications, CLI output and exit status, and SDK values.",
];

/// Closed accepted inferences documented in `docs/security/ROW-SECURITY.md`
/// (`ADR-0427` decision 5(a)-(g)).
pub(crate) const ACCEPTED_INFERENCES: [&str; 7] = [
    "Command occupancy",
    "Cascade child count",
    "Hidden work",
    "Commit volume",
    "Timing",
    "Concurrency",
    "Idempotency key occupancy",
];

/// Closed exemption reasons permitted by `ADR-0428` decision 7.7:
/// every public operation is either a tested template or an exemption naming
/// decision 4's administrative or no-application-rows class.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) enum ExemptionReason {
    /// Whole-database administrative, replication, offline maintenance, or
    /// local developer/operator administration outside `ADR-0427`
    /// (`ADR-0428` decision 4 administrative class).
    Administrative,
    /// Metadata, validation, planning, discovery, or local client/protocol
    /// helper returning no application rows (`ADR-0428` decision 4 no-rows class).
    NoApplicationRows,
}

/// Registration status for one public operation.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) enum RegistrationKind {
    /// Actively exercised by a differential noninterference template.
    Template(&'static str),
    /// Exempt strictly under one of `ADR-0428` decision 4's closed classes.
    Exempt(ExemptionReason),
}

/// Public surface family enumerated by `OBL-0428-9`.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) enum SurfaceKind {
    GrpcMethod,
    McpTool,
    McpResource,
    McpNotification,
    CliCommand,
    SdkCall,
    StreamKind,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RegisteredOperation {
    pub(crate) surface: SurfaceKind,
    pub(crate) name: &'static str,
    pub(crate) registration: RegistrationKind,
}

const fn tpl(
    surface: SurfaceKind,
    name: &'static str,
    template: &'static str,
) -> RegisteredOperation {
    RegisteredOperation {
        surface,
        name,
        registration: RegistrationKind::Template(template),
    }
}

const fn admin(surface: SurfaceKind, name: &'static str) -> RegisteredOperation {
    RegisteredOperation {
        surface,
        name,
        registration: RegistrationKind::Exempt(ExemptionReason::Administrative),
    }
}

const fn no_rows(surface: SurfaceKind, name: &'static str) -> RegisteredOperation {
    RegisteredOperation {
        surface,
        name,
        registration: RegistrationKind::Exempt(ExemptionReason::NoApplicationRows),
    }
}

/// Every public gRPC method across `proto/riffdb/v1/services.proto`,
/// `proto/riffdb/v1/session.proto`, and `proto/riffdb/app/v1/application.proto`.
pub(crate) const GRPC_OPERATIONS: &[RegisteredOperation] = &[
    // ReplicationService
    admin(
        SurfaceKind::GrpcMethod,
        "ReplicationService.StreamChangelog",
    ),
    // ContractService
    tpl(
        SurfaceKind::GrpcMethod,
        "ContractService.ValidateContract",
        "grpc_metadata_and_discovery",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "ContractService.ExplainCommand",
        "grpc_metadata_and_discovery",
    ),
    admin(SurfaceKind::GrpcMethod, "ContractService.DeployContract"),
    tpl(
        SurfaceKind::GrpcMethod,
        "ContractService.GetActiveContract",
        "grpc_metadata_and_discovery",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "ContractService.GetContractVersion",
        "grpc_metadata_and_discovery",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "ContractService.DiscoverCommandTools",
        "grpc_metadata_and_discovery",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "ContractService.DiscoverResources",
        "grpc_metadata_and_discovery",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "ContractService.GetReactiveWakeup",
        "grpc_refused_with_row_policy_grant",
    ),
    // CommandService
    tpl(
        SurfaceKind::GrpcMethod,
        "CommandService.Execute",
        "grpc_command_and_outcome",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "CommandService.ExecuteBatch",
        "grpc_command_and_outcome",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "CommandService.GetOutcome",
        "grpc_command_and_outcome",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "CommandService.RecoverOutcome",
        "grpc_command_and_outcome",
    ),
    // QueryService
    tpl(
        SurfaceKind::GrpcMethod,
        "QueryService.GetEntity",
        "grpc_refused_with_row_policy_grant",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "QueryService.ScanIndex",
        "grpc_refused_with_row_policy_grant",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "QueryService.QueryProjection",
        "grpc_refused_with_row_policy_grant",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "QueryService.GetProjectionStatus",
        "grpc_projection_status",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "QueryService.WatchNamedQuery",
        "grpc_live_query",
    ),
    // CommitService
    tpl(
        SurfaceKind::GrpcMethod,
        "CommitService.GetCommit",
        "grpc_refused_with_row_policy_grant",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "CommitService.ScanCommits",
        "grpc_refused_with_row_policy_grant",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "CommitService.SubscribeCommits",
        "grpc_refused_with_row_policy_grant",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "CommitService.TraceProvenance",
        "grpc_refused_with_row_policy_grant",
    ),
    // EventService
    tpl(
        SurfaceKind::GrpcMethod,
        "EventService.DescribeEvent",
        "grpc_metadata_and_discovery",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "EventService.ReplayEvents",
        "grpc_event_replay_and_tail",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "EventService.TailEvents",
        "grpc_event_replay_and_tail",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "EventService.ConsumeEventStream",
        "grpc_event_consumer",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "EventService.StreamEventConsumer",
        "grpc_event_consumer",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "EventService.AcknowledgeEventStream",
        "grpc_event_consumer",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "EventService.NegativeAcknowledgeEventStream",
        "grpc_event_consumer",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "EventService.SeekEventStreamConsumer",
        "grpc_event_consumer",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "EventService.RetireEventStreamConsumer",
        "grpc_event_consumer",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "EventService.GetEventStreamConsumerStatus",
        "grpc_event_consumer",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "EventService.ConsumeContextualSubscription",
        "grpc_contextual_subscription",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "EventService.AcknowledgeContextualSubscription",
        "grpc_contextual_subscription",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "EventService.NegativeAcknowledgeContextualSubscription",
        "grpc_contextual_subscription",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "EventService.GetContextualSubscriptionStatus",
        "grpc_contextual_subscription",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "EventService.ExecuteContextualReaction",
        "grpc_contextual_subscription",
    ),
    // AdminService
    tpl(
        SurfaceKind::GrpcMethod,
        "AdminService.Health",
        "grpc_metadata_and_discovery",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "AdminService.Stats",
        "grpc_refused_with_row_policy_grant",
    ),
    admin(SurfaceKind::GrpcMethod, "AdminService.CreateCapability"),
    admin(SurfaceKind::GrpcMethod, "AdminService.RevokeCapability"),
    tpl(
        SurfaceKind::GrpcMethod,
        "AdminService.ListPendingOutboxDeliveries",
        "grpc_refused_with_row_policy_grant",
    ),
    admin(SurfaceKind::GrpcMethod, "AdminService.CreateOfflineBackup"),
    admin(SurfaceKind::GrpcMethod, "AdminService.RestoreOfflineBackup"),
    admin(
        SurfaceKind::GrpcMethod,
        "AdminService.RestoreArchivedBackup",
    ),
    admin(SurfaceKind::GrpcMethod, "AdminService.RetireOfflineBackup"),
    admin(
        SurfaceKind::GrpcMethod,
        "AdminService.GetOfflineMaintenanceOperation",
    ),
    admin(
        SurfaceKind::GrpcMethod,
        "AdminService.StartOfflineStorageScrub",
    ),
    admin(
        SurfaceKind::GrpcMethod,
        "AdminService.CheckContractMigration",
    ),
    admin(
        SurfaceKind::GrpcMethod,
        "AdminService.ApplyContractMigration",
    ),
    admin(
        SurfaceKind::GrpcMethod,
        "AdminService.GetContractMigrationOperation",
    ),
    admin(
        SurfaceKind::GrpcMethod,
        "AdminService.PauseContractMigration",
    ),
    admin(
        SurfaceKind::GrpcMethod,
        "AdminService.ResumeContractMigration",
    ),
    admin(
        SurfaceKind::GrpcMethod,
        "AdminService.AbortContractMigration",
    ),
    admin(
        SurfaceKind::GrpcMethod,
        "AdminService.StartApplicationInstallation",
    ),
    admin(
        SurfaceKind::GrpcMethod,
        "AdminService.GetApplicationInstallation",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "AdminService.StartApplicationExport",
        "grpc_application_export",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "AdminService.GetApplicationExportPage",
        "grpc_application_export",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "AdminService.GetApplicationExport",
        "grpc_application_export",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "AdminService.CancelApplicationExport",
        "grpc_application_export",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "AdminService.StartApplicationReimport",
        "grpc_application_reimport",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "AdminService.ApplyApplicationReimportPage",
        "grpc_application_reimport",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "AdminService.GetApplicationReimport",
        "grpc_application_reimport",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "AdminService.CancelApplicationReimport",
        "grpc_application_reimport",
    ),
    admin(SurfaceKind::GrpcMethod, "AdminService.RegisterFollower"),
    admin(SurfaceKind::GrpcMethod, "AdminService.RetireFollower"),
    admin(
        SurfaceKind::GrpcMethod,
        "AdminService.FenceReplicationPrimary",
    ),
    admin(SurfaceKind::GrpcMethod, "AdminService.PromoteFollower"),
    admin(
        SurfaceKind::GrpcMethod,
        "AdminService.DemotePrimaryToFollower",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "AdminService.AbandonSaga",
        "grpc_saga",
    ),
    admin(
        SurfaceKind::GrpcMethod,
        "AdminService.AcknowledgePromotionReceiptLoss",
    ),
    admin(SurfaceKind::GrpcMethod, "AdminService.GetClusterStatus"),
    admin(SurfaceKind::GrpcMethod, "AdminService.ChangeCluster"),
    // ApplicationSessionService
    tpl(
        SurfaceKind::GrpcMethod,
        "ApplicationSessionService.Open",
        "grpc_bounded_session",
    ),
    // ApplicationQueryService
    tpl(
        SurfaceKind::GrpcMethod,
        "ApplicationQueryService.DescribeContract",
        "grpc_metadata_and_discovery",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "ApplicationQueryService.GetApplicationCatalog",
        "grpc_metadata_and_discovery",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "ApplicationQueryService.CheckQuery",
        "grpc_metadata_and_discovery",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "ApplicationQueryService.ExplainQuery",
        "grpc_metadata_and_discovery",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "ApplicationQueryService.ExecuteQuery",
        "grpc_query",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "ApplicationQueryService.StreamQuery",
        "sdk_rust",
    ),
    admin(
        SurfaceKind::GrpcMethod,
        "ApplicationQueryService.DeployQueryModule",
    ),
    admin(
        SurfaceKind::GrpcMethod,
        "ApplicationQueryService.DeployReactiveModule",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "ApplicationQueryService.GetQueryModule",
        "grpc_metadata_and_discovery",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "ApplicationQueryService.ExecuteProjectedQuery",
        "grpc_projected_query",
    ),
    tpl(
        SurfaceKind::GrpcMethod,
        "ApplicationQueryService.InspectVectorState",
        "grpc_vector_inspection",
    ),
];

/// Every fixed MCP tool plus dynamic tool families (`McpInvocationTarget`).
pub(crate) const MCP_TOOLS: &[RegisteredOperation] = &[
    tpl(
        SurfaceKind::McpTool,
        "riffdb_contract_validate",
        "mcp_tools",
    ),
    tpl(
        SurfaceKind::McpTool,
        "riffdb_contract_get_active",
        "mcp_tools",
    ),
    tpl(
        SurfaceKind::McpTool,
        "riffdb_contract_explain_command",
        "mcp_tools",
    ),
    admin(SurfaceKind::McpTool, "riffdb_contract_deploy"),
    tpl(
        SurfaceKind::McpTool,
        "riffdb_command_get_outcome",
        "mcp_tools",
    ),
    tpl(
        SurfaceKind::McpTool,
        "riffdb_entity_get",
        "mcp_refused_tools",
    ),
    tpl(
        SurfaceKind::McpTool,
        "riffdb_entity_scan_index",
        "mcp_refused_tools",
    ),
    tpl(
        SurfaceKind::McpTool,
        "riffdb_commit_get",
        "mcp_refused_tools",
    ),
    tpl(
        SurfaceKind::McpTool,
        "riffdb_commit_scan",
        "mcp_refused_tools",
    ),
    tpl(
        SurfaceKind::McpTool,
        "riffdb_provenance_trace",
        "mcp_refused_tools",
    ),
    tpl(
        SurfaceKind::McpTool,
        "riffdb_projection_query",
        "mcp_refused_tools",
    ),
    tpl(
        SurfaceKind::McpTool,
        "riffdb_projection_status",
        "mcp_tools",
    ),
    tpl(
        SurfaceKind::McpTool,
        "riffdb_outbox_list_pending",
        "mcp_refused_tools",
    ),
    tpl(SurfaceKind::McpTool, "riffdb_server_health", "mcp_tools"),
    tpl(
        SurfaceKind::McpTool,
        "dynamic::command",
        "mcp_dynamic_tools",
    ),
    tpl(SurfaceKind::McpTool, "dynamic::query", "mcp_dynamic_tools"),
    tpl(
        SurfaceKind::McpTool,
        "dynamic::reactive",
        "mcp_dynamic_tools",
    ),
];

/// Every `McpResourceLocator` variant.
pub(crate) const MCP_RESOURCES: &[RegisteredOperation] = &[
    tpl(SurfaceKind::McpResource, "ActiveContract", "mcp_resources"),
    tpl(SurfaceKind::McpResource, "ContractVersion", "mcp_resources"),
    tpl(SurfaceKind::McpResource, "EntitySchema", "mcp_resources"),
    tpl(SurfaceKind::McpResource, "CommandPlan", "mcp_resources"),
    tpl(
        SurfaceKind::McpResource,
        "CommandDocumentation",
        "mcp_resources",
    ),
    tpl(SurfaceKind::McpResource, "Outcome", "mcp_resources"),
    tpl(SurfaceKind::McpResource, "Commit", "mcp_refused_resources"),
    tpl(
        SurfaceKind::McpResource,
        "Provenance",
        "mcp_refused_resources",
    ),
    tpl(
        SurfaceKind::McpResource,
        "ProjectionStatus",
        "mcp_resources",
    ),
    tpl(SurfaceKind::McpResource, "ServerHealth", "mcp_resources"),
    tpl(
        SurfaceKind::McpResource,
        "ReactiveWakeup",
        "mcp_refused_resources",
    ),
    tpl(
        SurfaceKind::McpResource,
        "ApplicationGuidance",
        "mcp_resources",
    ),
];

/// Every MCP notification kind (`McpObserverNotification` + protocol progress/cancel).
pub(crate) const MCP_NOTIFICATIONS: &[RegisteredOperation] = &[
    tpl(
        SurfaceKind::McpNotification,
        "ToolsListChanged",
        "mcp_notifications",
    ),
    tpl(
        SurfaceKind::McpNotification,
        "ResourcesListChanged",
        "mcp_notifications",
    ),
    tpl(
        SurfaceKind::McpNotification,
        "ResourceUpdated",
        "mcp_notifications",
    ),
    tpl(
        SurfaceKind::McpNotification,
        "notifications/progress",
        "mcp_notifications",
    ),
    no_rows(SurfaceKind::McpNotification, "notifications/cancelled"),
];

/// Every CLI top-level command and nested subcommand in `crates/riffdb-cli/src/cli.rs`.
pub(crate) const CLI_COMMANDS: &[RegisteredOperation] = &[
    no_rows(SurfaceKind::CliCommand, "Lsp"),
    tpl(SurfaceKind::CliCommand, "Saga", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Saga.Start", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Saga.Get", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Saga.Await", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Saga.Cancel", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Saga.Resume", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Saga.Abandon", "cli_commands"),
    admin(SurfaceKind::CliCommand, "Outbox"),
    admin(SurfaceKind::CliCommand, "Outbox.Archive"),
    admin(SurfaceKind::CliCommand, "Outbox.Archive.Inspect"),
    admin(SurfaceKind::CliCommand, "Telemetry"),
    admin(SurfaceKind::CliCommand, "Telemetry.Summarize"),
    admin(SurfaceKind::CliCommand, "Tls"),
    admin(SurfaceKind::CliCommand, "Tls.Issue"),
    no_rows(SurfaceKind::CliCommand, "Init"),
    admin(SurfaceKind::CliCommand, "Push"),
    no_rows(SurfaceKind::CliCommand, "Generate"),
    no_rows(SurfaceKind::CliCommand, "Agent"),
    no_rows(SurfaceKind::CliCommand, "Agent.Init"),
    tpl(SurfaceKind::CliCommand, "Status", "cli_commands"),
    no_rows(SurfaceKind::CliCommand, "Diff"),
    admin(SurfaceKind::CliCommand, "Migrate"),
    admin(SurfaceKind::CliCommand, "Migrate.Plan"),
    admin(SurfaceKind::CliCommand, "Migrate.Check"),
    admin(SurfaceKind::CliCommand, "Migrate.Apply"),
    admin(SurfaceKind::CliCommand, "Migrate.Up"),
    admin(SurfaceKind::CliCommand, "Migrate.Status"),
    admin(SurfaceKind::CliCommand, "Migrate.Pause"),
    admin(SurfaceKind::CliCommand, "Migrate.Resume"),
    admin(SurfaceKind::CliCommand, "Migrate.Abort"),
    admin(SurfaceKind::CliCommand, "Migrate.Operation"),
    no_rows(SurfaceKind::CliCommand, "New"),
    admin(SurfaceKind::CliCommand, "Application"),
    admin(SurfaceKind::CliCommand, "Application.Conformance"),
    admin(SurfaceKind::CliCommand, "Application.Install"),
    admin(SurfaceKind::CliCommand, "Application.Installation"),
    admin(SurfaceKind::CliCommand, "Application.Migrate"),
    no_rows(SurfaceKind::CliCommand, "Application.Check"),
    no_rows(SurfaceKind::CliCommand, "Application.Preview"),
    no_rows(SurfaceKind::CliCommand, "Application.Lock"),
    no_rows(SurfaceKind::CliCommand, "Application.Generate"),
    no_rows(SurfaceKind::CliCommand, "Application.RuntimeCatalog"),
    admin(SurfaceKind::CliCommand, "Application.Deploy"),
    admin(SurfaceKind::CliCommand, "Application.BindDevRole"),
    admin(SurfaceKind::CliCommand, "Migration"),
    admin(SurfaceKind::CliCommand, "Migration.Plan"),
    admin(SurfaceKind::CliCommand, "Migration.Check"),
    admin(SurfaceKind::CliCommand, "Migration.Apply"),
    admin(SurfaceKind::CliCommand, "Migration.Up"),
    admin(SurfaceKind::CliCommand, "Migration.Status"),
    admin(SurfaceKind::CliCommand, "Migration.Pause"),
    admin(SurfaceKind::CliCommand, "Migration.Resume"),
    admin(SurfaceKind::CliCommand, "Migration.Abort"),
    admin(SurfaceKind::CliCommand, "Migration.Operation"),
    admin(SurfaceKind::CliCommand, "Check"),
    admin(SurfaceKind::CliCommand, "Dev"),
    admin(SurfaceKind::CliCommand, "Dev.Status"),
    admin(SurfaceKind::CliCommand, "Dev.Inspect"),
    tpl(SurfaceKind::CliCommand, "Contract", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Contract.Validate", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Contract.Explain", "cli_commands"),
    admin(SurfaceKind::CliCommand, "Contract.Deploy"),
    admin(SurfaceKind::CliCommand, "Contract.RetireBefore"),
    tpl(SurfaceKind::CliCommand, "Command", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Command.Batch", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Command.Run", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Command.Execute", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Command.Outcome", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Entity", "cli_refused_commands"),
    tpl(
        SurfaceKind::CliCommand,
        "Entity.Get",
        "cli_refused_commands",
    ),
    tpl(SurfaceKind::CliCommand, "Commit", "cli_refused_commands"),
    tpl(
        SurfaceKind::CliCommand,
        "Commit.Show",
        "cli_refused_commands",
    ),
    tpl(SurfaceKind::CliCommand, "Event", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Event.Describe", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Event.Replay", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Event.Tail", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Event.Consume", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Event.Ack", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Event.Nack", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Event.Seek", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Event.Retire", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Event.Status", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Contextual", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Contextual.Next", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Contextual.Ack", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Contextual.Nack", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Contextual.Status", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Contextual.React", "cli_commands"),
    tpl(
        SurfaceKind::CliCommand,
        "Projection",
        "cli_refused_commands",
    ),
    tpl(
        SurfaceKind::CliCommand,
        "Projection.Query",
        "cli_refused_commands",
    ),
    tpl(SurfaceKind::CliCommand, "Query", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Query.Describe", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Query.Check", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Query.Explain", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Query.Run", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Query.RunNamed", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Query.Watch", "cli_commands"),
    admin(SurfaceKind::CliCommand, "Query.Deploy"),
    tpl(SurfaceKind::CliCommand, "Query.Module", "cli_commands"),
    no_rows(SurfaceKind::CliCommand, "Query.Repl"),
    tpl(
        SurfaceKind::CliCommand,
        "Query.InspectVector",
        "cli_commands",
    ),
    tpl(SurfaceKind::CliCommand, "Query.Projected", "cli_commands"),
    admin(SurfaceKind::CliCommand, "Role"),
    no_rows(SurfaceKind::CliCommand, "Role.Check"),
    no_rows(SurfaceKind::CliCommand, "Role.Describe"),
    admin(SurfaceKind::CliCommand, "Role.Bind"),
    admin(SurfaceKind::CliCommand, "Role.Revoke"),
    admin(SurfaceKind::CliCommand, "Capability"),
    admin(SurfaceKind::CliCommand, "Capability.Bootstrap"),
    admin(SurfaceKind::CliCommand, "Capability.Create"),
    admin(SurfaceKind::CliCommand, "Capability.Revoke"),
    admin(SurfaceKind::CliCommand, "Capability.List"),
    admin(SurfaceKind::CliCommand, "Capability.Show"),
    admin(SurfaceKind::CliCommand, "Capability.Rotate"),
    admin(SurfaceKind::CliCommand, "Follower"),
    admin(SurfaceKind::CliCommand, "Follower.Status"),
    admin(SurfaceKind::CliCommand, "Follower.AcknowledgeReceiptLoss"),
    admin(SurfaceKind::CliCommand, "Follower.Rebootstrap"),
    admin(SurfaceKind::CliCommand, "Follower.Switchover"),
    admin(SurfaceKind::CliCommand, "Follower.Failover"),
    admin(SurfaceKind::CliCommand, "Follower.Promote"),
    admin(SurfaceKind::CliCommand, "Follower.FencePrimary"),
    admin(SurfaceKind::CliCommand, "Follower.Register"),
    admin(SurfaceKind::CliCommand, "Follower.Retire"),
    admin(SurfaceKind::CliCommand, "Cluster"),
    admin(SurfaceKind::CliCommand, "Cluster.Init"),
    admin(SurfaceKind::CliCommand, "Cluster.Status"),
    admin(SurfaceKind::CliCommand, "Cluster.Policy"),
    admin(SurfaceKind::CliCommand, "Cluster.Member"),
    admin(SurfaceKind::CliCommand, "Cluster.Member.Add"),
    admin(SurfaceKind::CliCommand, "Cluster.Member.Promote"),
    admin(SurfaceKind::CliCommand, "Cluster.Member.Remove"),
    admin(SurfaceKind::CliCommand, "Cluster.Member.Replace"),
    admin(SurfaceKind::CliCommand, "Cluster.Promote"),
    admin(SurfaceKind::CliCommand, "Cluster.Switchover"),
    tpl(SurfaceKind::CliCommand, "Server", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Server.Health", "cli_commands"),
    admin(SurfaceKind::CliCommand, "Backup"),
    admin(SurfaceKind::CliCommand, "Backup.Create"),
    admin(SurfaceKind::CliCommand, "Backup.Restore"),
    admin(SurfaceKind::CliCommand, "Backup.Retire"),
    admin(SurfaceKind::CliCommand, "Backup.Operation"),
    tpl(SurfaceKind::CliCommand, "Export", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Export.Start", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Export.Page", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Export.Status", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Export.Cancel", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Reimport", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Reimport.Start", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Reimport.Page", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Reimport.Status", "cli_commands"),
    tpl(SurfaceKind::CliCommand, "Reimport.Cancel", "cli_commands"),
    admin(SurfaceKind::CliCommand, "Storage"),
    admin(SurfaceKind::CliCommand, "Storage.Restore"),
    admin(SurfaceKind::CliCommand, "Storage.Scrub"),
    admin(SurfaceKind::CliCommand, "Storage.Preflight"),
    admin(SurfaceKind::CliCommand, "Storage.Compact"),
    admin(SurfaceKind::CliCommand, "Retention"),
    admin(SurfaceKind::CliCommand, "Retention.Status"),
    admin(SurfaceKind::CliCommand, "Retention.Hold"),
    admin(SurfaceKind::CliCommand, "Retention.Hold.Add"),
    admin(SurfaceKind::CliCommand, "Retention.Hold.Remove"),
    admin(SurfaceKind::CliCommand, "Retention.ProjectionDetach"),
    admin(SurfaceKind::CliCommand, "Retention.ProjectionReattach"),
    admin(SurfaceKind::CliCommand, "Retention.Prune"),
    no_rows(SurfaceKind::CliCommand, "Demo"),
    no_rows(SurfaceKind::CliCommand, "Demo.Budget"),
];

/// Every SDK driver-host call and Rust SDK public async operation.
pub(crate) const SDK_CALLS: &[RegisteredOperation] = &[
    // Local application driver host (`riffdb-driver-host`, shared by Go/Python/TypeScript SDKs)
    tpl(
        SurfaceKind::SdkCall,
        "DriverRequest::Handshake",
        "sdk_driver",
    ),
    tpl(SurfaceKind::SdkCall, "DriverRequest::Invoke", "sdk_driver"),
    tpl(SurfaceKind::SdkCall, "DriverRequest::Batch", "sdk_driver"),
    no_rows(SurfaceKind::SdkCall, "DriverRequest::Cancel"),
    tpl(SurfaceKind::SdkCall, "OperationKind::Command", "sdk_driver"),
    tpl(SurfaceKind::SdkCall, "OperationKind::Query", "sdk_driver"),
    tpl(
        SurfaceKind::SdkCall,
        "OperationKind::Reactive",
        "sdk_driver",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "OperationKind::VectorInspection",
        "sdk_driver",
    ),
    tpl(SurfaceKind::SdkCall, "ReactiveKind::Stream", "sdk_driver"),
    tpl(SurfaceKind::SdkCall, "ReactiveKind::Watch", "sdk_driver"),
    tpl(
        SurfaceKind::SdkCall,
        "ReactiveKind::Subscription",
        "sdk_driver",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "VectorInspectionKind::Staleness",
        "sdk_driver",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "VectorInspectionKind::ModelVersions",
        "sdk_driver",
    ),
    // Operator driver host (`riffdb-driver-host` reimport protocol)
    admin(SurfaceKind::SdkCall, "OperatorDriverRequest::Handshake"),
    tpl(
        SurfaceKind::SdkCall,
        "OperatorDriverRequest::Start",
        "grpc_application_reimport",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "OperatorDriverRequest::ApplyPage",
        "grpc_application_reimport",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "OperatorDriverRequest::Status",
        "grpc_application_reimport",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "OperatorDriverRequest::Cancel",
        "grpc_application_reimport",
    ),
    // Rust SDK: StableApplicationClient public async operations
    no_rows(
        SurfaceKind::SdkCall,
        "StableApplicationClient::connect_verified_tls",
    ),
    no_rows(
        SurfaceKind::SdkCall,
        "StableApplicationClient::connect_verified_tls_with_request_timeout",
    ),
    no_rows(SurfaceKind::SdkCall, "StableApplicationClient::connect_uri"),
    no_rows(SurfaceKind::SdkCall, "StableApplicationClient::connect"),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::open_bounded_session",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::verify_active_contract",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::describe_active_contract_identity",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::verify_active_contract_with_ancestry",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::preflight_application_features",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::inspect_vector_state",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::execute_named_query",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::execute_named_query_shared",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::execute_named_query_wire",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::execute_generated_query",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::execute_command",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::execute_generated_command",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::execute_generated_command_batch",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::execute_generated_command_batch_with_progress",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::execute_projected_query",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::consume_generated_events",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::consume_generated_contextual",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::execute_generated_contextual_reaction",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::watch_generated_query",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::consume_event_stream",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::consume_event_stream_after",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::consume_contextual_subscription",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::consume_contextual_subscription_after",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::acknowledge_contextual_item",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::acknowledge_contextual_lease",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::negative_acknowledge_contextual_item",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::negative_acknowledge_contextual_lease",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::contextual_subscription_status",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::execute_contextual_reaction",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::stream_event_consumer",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::acknowledge_event",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::acknowledge_event_lease",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::acknowledge_events",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::acknowledge_event_leases",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::negative_acknowledge_event",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::negative_acknowledge_event_lease",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::seek_event_consumer",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::seek_protected_event_consumer",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::event_consumer_status",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::watch_named_query",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::start_saga",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::get_saga",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::await_saga",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::cancel_saga",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "StableApplicationClient::resume_saga",
        "sdk_rust",
    ),
    // Rust SDK: RiffDbClient public async operations
    no_rows(SurfaceKind::SdkCall, "RiffDbClient::connect"),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::wait_for_projection",
        "grpc_projection_status",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::get_commit",
        "grpc_refused_with_row_policy_grant",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::scan_commits",
        "grpc_refused_with_row_policy_grant",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::replay_events",
        "grpc_event_replay_and_tail",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::tail_events",
        "grpc_event_replay_and_tail",
    ),
    admin(SurfaceKind::SdkCall, "RiffDbClient::create_capability"),
    admin(
        SurfaceKind::SdkCall,
        "RiffDbClient::create_bootstrap_capability",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::subscribe_commits",
        "grpc_refused_with_row_policy_grant",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::stream_event_consumer",
        "grpc_event_consumer",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::watch_named_query",
        "grpc_live_query",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::execute_with_retry",
        "grpc_command_and_outcome",
    ),
    admin(
        SurfaceKind::SdkCall,
        "RiffDbClient::create_capability_with_retry",
    ),
    admin(
        SurfaceKind::SdkCall,
        "RiffDbClient::create_bootstrap_capability_with_retry",
    ),
    admin(
        SurfaceKind::SdkCall,
        "RiffDbClient::create_offline_backup_with_retry",
    ),
    admin(
        SurfaceKind::SdkCall,
        "RiffDbClient::restore_offline_backup_with_retry",
    ),
    admin(
        SurfaceKind::SdkCall,
        "RiffDbClient::restore_archived_backup_with_retry",
    ),
    admin(
        SurfaceKind::SdkCall,
        "RiffDbClient::retire_offline_backup_with_retry",
    ),
    admin(
        SurfaceKind::SdkCall,
        "RiffDbClient::start_offline_storage_scrub_with_retry",
    ),
    admin(
        SurfaceKind::SdkCall,
        "RiffDbClient::check_contract_migration_with_retry",
    ),
    admin(
        SurfaceKind::SdkCall,
        "RiffDbClient::apply_contract_migration_with_retry",
    ),
    admin(
        SurfaceKind::SdkCall,
        "RiffDbClient::get_contract_migration_operation_with_retry",
    ),
    admin(
        SurfaceKind::SdkCall,
        "RiffDbClient::pause_contract_migration_with_retry",
    ),
    admin(
        SurfaceKind::SdkCall,
        "RiffDbClient::resume_contract_migration_with_retry",
    ),
    admin(
        SurfaceKind::SdkCall,
        "RiffDbClient::abort_contract_migration_with_retry",
    ),
    admin(
        SurfaceKind::SdkCall,
        "RiffDbClient::start_application_installation_with_retry",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::start_application_export_with_retry",
        "grpc_application_export",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::get_application_export_page_with_retry",
        "grpc_application_export",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::get_application_export_operation",
        "grpc_application_export",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::cancel_application_export_with_retry",
        "grpc_application_export",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::start_application_reimport_with_retry",
        "grpc_application_reimport",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::apply_application_reimport_page_with_retry",
        "grpc_application_reimport",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::get_application_reimport_operation",
        "grpc_application_reimport",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::cancel_application_reimport_with_retry",
        "grpc_application_reimport",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::execute_generated",
        "grpc_command_and_outcome",
    ),
    // Rust SDK: RiffDbClient TLS constructors, application helpers, and unary RPC wrappers
    no_rows(SurfaceKind::SdkCall, "RiffDbClient::connect_https"),
    no_rows(SurfaceKind::SdkCall, "RiffDbClient::connect_verified_tls"),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::execute_application_command",
        "grpc_command_and_outcome",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::execute_idempotent_transport_batch_with_retry",
        "grpc_command_and_outcome",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::execute_named_application_query",
        "grpc_query",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::execute_projected_query",
        "grpc_projected_query",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::execute_projected_query_raw",
        "grpc_projected_query",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::start_saga",
        "grpc_saga",
    ),
    tpl(SurfaceKind::SdkCall, "RiffDbClient::get_saga", "grpc_saga"),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::await_saga",
        "grpc_saga",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::cancel_saga",
        "grpc_saga",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::resume_saga",
        "grpc_saga",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::abandon_saga",
        "grpc_saga",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::describe_contract",
        "grpc_metadata_and_discovery",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::get_application_catalog",
        "grpc_metadata_and_discovery",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::check_query",
        "grpc_metadata_and_discovery",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::explain_query",
        "grpc_metadata_and_discovery",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::execute_query",
        "grpc_query",
    ),
    admin(SurfaceKind::SdkCall, "RiffDbClient::deploy_query_module"),
    admin(SurfaceKind::SdkCall, "RiffDbClient::deploy_reactive_module"),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::get_query_module",
        "grpc_metadata_and_discovery",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::inspect_vector_state",
        "grpc_vector_inspection",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::validate_contract",
        "grpc_metadata_and_discovery",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::explain_command",
        "grpc_metadata_and_discovery",
    ),
    admin(SurfaceKind::SdkCall, "RiffDbClient::deploy_contract"),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::get_active_contract",
        "grpc_metadata_and_discovery",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::get_contract_version",
        "grpc_metadata_and_discovery",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::discover_command_tools",
        "grpc_metadata_and_discovery",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::discover_resources",
        "grpc_metadata_and_discovery",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::get_reactive_wakeup",
        "grpc_refused_with_row_policy_grant",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::execute",
        "grpc_command_and_outcome",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::execute_batch",
        "grpc_command_and_outcome",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::get_outcome",
        "grpc_command_and_outcome",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::get_entity",
        "grpc_refused_with_row_policy_grant",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::scan_index",
        "grpc_refused_with_row_policy_grant",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::query_projection",
        "grpc_refused_with_row_policy_grant",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::get_projection_status",
        "grpc_projection_status",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::trace_provenance",
        "grpc_refused_with_row_policy_grant",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::describe_event",
        "grpc_metadata_and_discovery",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::consume_event_stream",
        "grpc_event_consumer",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::acknowledge_event_stream",
        "grpc_event_consumer",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::negative_acknowledge_event_stream",
        "grpc_event_consumer",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::seek_event_stream_consumer",
        "grpc_event_consumer",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::retire_event_stream_consumer",
        "grpc_event_consumer",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::get_event_stream_consumer_status",
        "grpc_event_consumer",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::consume_contextual_subscription",
        "grpc_contextual_subscription",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::acknowledge_contextual_subscription",
        "grpc_contextual_subscription",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::negative_acknowledge_contextual_subscription",
        "grpc_contextual_subscription",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::get_contextual_subscription_status",
        "grpc_contextual_subscription",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::execute_contextual_reaction",
        "grpc_contextual_subscription",
    ),
    admin(SurfaceKind::SdkCall, "RiffDbClient::register_follower"),
    admin(SurfaceKind::SdkCall, "RiffDbClient::promote_follower"),
    admin(
        SurfaceKind::SdkCall,
        "RiffDbClient::demote_primary_to_follower",
    ),
    admin(
        SurfaceKind::SdkCall,
        "RiffDbClient::acknowledge_promotion_receipt_loss",
    ),
    admin(SurfaceKind::SdkCall, "RiffDbClient::get_cluster_status"),
    admin(SurfaceKind::SdkCall, "RiffDbClient::change_cluster"),
    admin(SurfaceKind::SdkCall, "RiffDbClient::retire_follower"),
    admin(
        SurfaceKind::SdkCall,
        "RiffDbClient::fence_replication_primary",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::health",
        "grpc_metadata_and_discovery",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::stats",
        "grpc_refused_with_row_policy_grant",
    ),
    admin(SurfaceKind::SdkCall, "RiffDbClient::revoke_capability"),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::list_pending_outbox_deliveries",
        "grpc_refused_with_row_policy_grant",
    ),
    admin(SurfaceKind::SdkCall, "RiffDbClient::create_offline_backup"),
    admin(SurfaceKind::SdkCall, "RiffDbClient::restore_offline_backup"),
    admin(
        SurfaceKind::SdkCall,
        "RiffDbClient::restore_archived_backup",
    ),
    admin(SurfaceKind::SdkCall, "RiffDbClient::retire_offline_backup"),
    admin(
        SurfaceKind::SdkCall,
        "RiffDbClient::start_offline_storage_scrub",
    ),
    admin(
        SurfaceKind::SdkCall,
        "RiffDbClient::get_offline_maintenance_operation",
    ),
    admin(
        SurfaceKind::SdkCall,
        "RiffDbClient::check_contract_migration",
    ),
    admin(
        SurfaceKind::SdkCall,
        "RiffDbClient::apply_contract_migration",
    ),
    admin(
        SurfaceKind::SdkCall,
        "RiffDbClient::get_contract_migration_operation",
    ),
    admin(
        SurfaceKind::SdkCall,
        "RiffDbClient::pause_contract_migration",
    ),
    admin(
        SurfaceKind::SdkCall,
        "RiffDbClient::resume_contract_migration",
    ),
    admin(
        SurfaceKind::SdkCall,
        "RiffDbClient::abort_contract_migration",
    ),
    admin(
        SurfaceKind::SdkCall,
        "RiffDbClient::start_application_installation",
    ),
    admin(
        SurfaceKind::SdkCall,
        "RiffDbClient::get_application_installation",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::start_application_export",
        "grpc_application_export",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::get_application_export_page",
        "grpc_application_export",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::get_application_export",
        "grpc_application_export",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::cancel_application_export",
        "grpc_application_export",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::start_application_reimport",
        "grpc_application_reimport",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::apply_application_reimport_page",
        "grpc_application_reimport",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::get_application_reimport",
        "grpc_application_reimport",
    ),
    tpl(
        SurfaceKind::SdkCall,
        "RiffDbClient::cancel_application_reimport",
        "grpc_application_reimport",
    ),
];

/// Every public stream kind across gRPC, MCP, and SDKs.
pub(crate) const STREAM_KINDS: &[RegisteredOperation] = &[
    admin(
        SurfaceKind::StreamKind,
        "grpc::ReplicationService.StreamChangelog",
    ),
    tpl(
        SurfaceKind::StreamKind,
        "grpc::QueryService.WatchNamedQuery",
        "grpc_live_query",
    ),
    tpl(
        SurfaceKind::StreamKind,
        "grpc::CommitService.SubscribeCommits",
        "grpc_refused_with_row_policy_grant",
    ),
    tpl(
        SurfaceKind::StreamKind,
        "grpc::EventService.StreamEventConsumer",
        "grpc_event_consumer",
    ),
    tpl(
        SurfaceKind::StreamKind,
        "grpc::ApplicationQueryService.StreamQuery",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::StreamKind,
        "grpc::ApplicationSessionService.Open",
        "grpc_bounded_session",
    ),
    tpl(
        SurfaceKind::StreamKind,
        "mcp::sse_notifications",
        "mcp_notifications",
    ),
    tpl(
        SurfaceKind::StreamKind,
        "sdk::stream_named_query",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::StreamKind,
        "sdk::watch_named_query",
        "sdk_rust",
    ),
    tpl(
        SurfaceKind::StreamKind,
        "sdk::stream_event_consumer",
        "sdk_rust",
    ),
];
