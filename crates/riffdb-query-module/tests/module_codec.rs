//! Query-module identity and strict-codec acceptance tests.

use riffdb_contract_compiler::compile_contract_source;
use riffdb_query_module::{
    ApplicationManifest, CompiledNamedQuery, CompiledNamedQueryPlan, ManifestErrorKind,
    NamedQuerySource, QUERY_MODULE_FORMAT_VERSION_BOUNDED_LIMIT_V1,
    QUERY_MODULE_FORMAT_VERSION_BOUNDED_RESULT_PIPELINE_V1,
    QUERY_MODULE_FORMAT_VERSION_COVERED_RESULT_V1, QUERY_MODULE_FORMAT_VERSION_EXACT_AGGREGATE_V1,
    QUERY_MODULE_FORMAT_VERSION_OPERATIONAL_AGGREGATE_V1,
    QUERY_MODULE_FORMAT_VERSION_OPERATIONAL_V1, QueryModule, QueryModuleCandidate,
    QueryModuleErrorKind, QueryModuleName, QueryModuleVersion, generate_canonical_generation_model,
    generate_go_application_client, generate_go_client, generate_mcp_commands, generate_mcp_tools,
    generate_python_application_client, generate_python_client, generate_rust_application_client,
    generate_rust_client, generate_typescript_application_client, generate_typescript_client,
};
use std::io::Write as _;
use std::process::{Command, Stdio};
use std::sync::Arc;

const CONTRACT: &str = include_str!("../../../examples/app-baseline/contracts/ticketdesk.riff");
const WORKFLOW_CONTRACT: &str =
    include_str!("../../../fixtures/workflows/compiler/valid/workflow_surface.riff");
const WORKFLOW_QUERY: &str = r#"
query GetWork(
    $organization_id: WorkItem.organization_id,
    $work_id: WorkItem.work_id,
) {
    one work from WorkItem
        where organization_id == $organization_id
            && work_id == $work_id
        else NotFound

    return Found {
        work: work {
            organization_id
            work_id
            state
            lease_owner
            lease_expires_at
            lease_fence
            lease_attempts
        }
    }

    outcomes Found | NotFound
}
"#;

fn candidate(reversed: bool) -> QueryModuleCandidate {
    let mut queries = vec![
        NamedQuerySource::new(
            "ListTickets",
            include_str!("../../../queries/ticketdesk/list_tickets.riffq"),
        )
        .expect("list source"),
        NamedQuerySource::new(
            "TicketPage",
            include_str!("../../../queries/ticketdesk/ticket_page.riffq"),
        )
        .expect("page source"),
    ];
    if reversed {
        queries.reverse();
    }
    QueryModuleCandidate::new(
        QueryModuleName::new("ticketdesk").expect("module name"),
        QueryModuleVersion::new(1).expect("module version"),
        queries,
    )
    .expect("module candidate")
}

fn golden_candidate() -> QueryModuleCandidate {
    let queries = [
        (
            "BoardPage200",
            include_str!("../../../queries/ticketdesk/board_page_200.riffq"),
        ),
        (
            "BoardPage450",
            include_str!("../../../queries/ticketdesk/board_page_450.riffq"),
        ),
        (
            "BoardPage50",
            include_str!("../../../queries/ticketdesk/board_page_50.riffq"),
        ),
        (
            "GetTicket",
            include_str!("../../../queries/ticketdesk/get_ticket.riffq"),
        ),
        (
            "GetUser",
            include_str!("../../../queries/ticketdesk/get_user.riffq"),
        ),
        (
            "ListComments",
            include_str!("../../../queries/ticketdesk/list_comments.riffq"),
        ),
        (
            "ListTickets",
            include_str!("../../../queries/ticketdesk/list_tickets.riffq"),
        ),
        (
            "ListTicketsByAssignee",
            include_str!("../../../queries/ticketdesk/list_tickets_by_assignee.riffq"),
        ),
        (
            "ProjectMembers",
            include_str!("../../../queries/ticketdesk/project_members.riffq"),
        ),
        (
            "ProjectSummary",
            include_str!("../../../queries/ticketdesk/project_summary.riffq"),
        ),
        (
            "TicketPage",
            include_str!("../../../queries/ticketdesk/ticket_page.riffq"),
        ),
        (
            "TicketPagePaged",
            include_str!("../../../queries/ticketdesk/ticket_page_paged.riffq"),
        ),
        (
            "TicketQueue",
            include_str!("../../../queries/ticketdesk/ticket_queue.riffq"),
        ),
    ];
    QueryModuleCandidate::new(
        QueryModuleName::new("ticketdesk").expect("module name"),
        QueryModuleVersion::new(1).expect("module version"),
        queries
            .into_iter()
            .map(|(name, source)| NamedQuerySource::new(name, source).expect("query source"))
            .collect(),
    )
    .expect("golden module candidate")
}

// req: GEN-004
#[test]
fn template_generators_reproduce_golden_outputs_across_languages() {
    let bundle = compile_contract_source(CONTRACT).expect("contract");
    let module = QueryModule::compile(golden_candidate(), &bundle).expect("module");

    assert_eq!(
        generate_rust_client(&module, &bundle),
        include_str!("../../../fixtures/query-modules/ticketdesk.rs")
    );
    assert_eq!(
        generate_typescript_client(&module, &bundle),
        include_str!("../../../clients/typescript/ticketdesk/client.ts")
    );
    assert_eq!(
        generate_python_client(&module, &bundle).expect("Python"),
        include_str!("../../../clients/python/ticketdesk/generated.py")
    );

    let go = generate_go_client(&module, &bundle);
    let mut formatter = Command::new("gofmt")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("gofmt must be installed for generator conformance");
    formatter
        .stdin
        .take()
        .expect("gofmt stdin")
        .write_all(go.as_bytes())
        .expect("write Go source");
    let formatted = formatter.wait_with_output().expect("run gofmt");
    assert!(formatted.status.success());
    assert_eq!(
        formatted.stdout,
        include_bytes!("../../../clients/go/ticketdesk/client.go")
    );

    let model = generate_canonical_generation_model(&module, &bundle, &[]);
    let mut model_bytes = serde_json::to_vec_pretty(&model).expect("generation model JSON");
    model_bytes.push(b'\n');
    assert_eq!(
        model_bytes,
        include_bytes!("../../../fixtures/query-modules/ticketdesk.generation-model.json")
    );
}

#[test]
fn generated_mcp_tools_are_module_pinned_name_addressed_and_domain_shaped() {
    let bundle = compile_contract_source(CONTRACT).expect("contract");
    let module = QueryModule::compile(candidate(false), &bundle).expect("module");
    let tools = generate_mcp_tools(&module).expect("tools");

    assert_eq!(tools.len(), 2);
    assert_eq!(tools[0].name, "ticketdesk_list_tickets");
    assert_eq!(tools[1].name, "ticketdesk_ticket_page");
    assert_eq!(tools[0].operation_name, "ListTickets");
    assert_eq!(tools[1].operation_name, "TicketPage");
    assert!(
        tools
            .iter()
            .all(|tool| tool.module_hash == *module.identity().as_bytes())
    );
    let input: serde_json::Value =
        serde_json::from_str(&tools[0].input_schema).expect("input schema");
    let result: serde_json::Value =
        serde_json::from_str(&tools[1].result_schema).expect("result schema");
    assert_eq!(input["properties"]["organization_id"]["type"], "string");
    assert_eq!(input["properties"]["statuses"]["uniqueItems"], true);
    assert_eq!(
        result["oneOf"][0]["properties"]["outcome"]["const"],
        "Found"
    );
    assert_eq!(
        result["oneOf"][0]["properties"]["ticket"]["properties"]["title"]["type"],
        "string"
    );
    assert!(!tools[0].input_schema.contains("field_id"));
    assert!(!tools[0].result_schema.contains("entity_type_id"));

    let commands = generate_mcp_commands(&module, &bundle).expect("commands");
    assert_eq!(commands.len(), 11);
    assert_eq!(commands[0].name, "ticketdesk_add_project_member");
    for expected in [
        "ticketdesk_close_ticket_with_comment",
        "ticketdesk_open_ticket_with_labels",
        "ticketdesk_swap_member_roles",
    ] {
        assert!(commands.iter().any(|command| command.name == expected));
    }
    assert!(commands[0].input_schema.contains("idempotency_key"));
    assert!(commands[0].result_schema.contains("\"outcome\""));
    assert!(
        commands
            .iter()
            .all(|command| command.contract_bundle_hash == *bundle.bundle_hash().as_bytes())
    );
}

#[test]
fn identity_and_bytes_are_independent_of_input_order() {
    let bundle = compile_contract_source(CONTRACT).expect("contract");
    let first = QueryModule::compile(candidate(false), &bundle).expect("first module");
    let second = QueryModule::compile(candidate(true), &bundle).expect("second module");

    assert_eq!(first.identity(), second.identity());
    assert_eq!(first.canonical_bytes(), second.canonical_bytes());
    assert_eq!(first.queries()[0].name(), "ListTickets");
    assert_eq!(first.queries()[1].name(), "TicketPage");
}

#[test]
fn covered_result_module_uses_v7_and_round_trips_exactly() {
    let bundle = compile_contract_source(CONTRACT).expect("covered contract");
    let candidate = QueryModuleCandidate::new(
        QueryModuleName::new("ticketdesk_board").expect("module name"),
        QueryModuleVersion::new(1).expect("module version"),
        vec![
            NamedQuerySource::new(
                "BoardPage450",
                include_str!("../../../queries/ticketdesk/board_page_450.riffq"),
            )
            .expect("board source"),
        ],
    )
    .expect("candidate");
    let module = QueryModule::compile(candidate, &bundle).expect("covered module");
    assert_eq!(
        module.format_version(),
        QUERY_MODULE_FORMAT_VERSION_COVERED_RESULT_V1
    );
    assert!(
        module
            .query("BoardPage450")
            .and_then(CompiledNamedQuery::ordinary_program)
            .and_then(|program| program.steps()[0].covered_result_layout())
            .is_some()
    );
    let decoded = QueryModule::decode_and_validate(module.canonical_bytes(), &bundle)
        .expect("strict V7 round trip");
    assert_eq!(decoded.canonical_bytes(), module.canonical_bytes());
    assert_eq!(decoded.identity(), module.identity());

    let rust = generate_rust_client(&module, &bundle);
    assert!(rust.contains("fn decode_compact_result("));
    assert!(rust.contains("response.fields != vec![\"assignee_id\".to_owned()"));
    assert!(rust.contains("response.rows.len() > 450usize"));
    assert!(rust.contains("let [value_0, value_1, value_2, value_3, value_4, value_5]"));
    assert!(rust.contains("(1, 1, \"Open\") => TicketStatus::Open"));
    assert!(rust.contains("ApplicationUuid::from_bytes(bytes).into_string()"));
    assert!(!rust.contains("Ok(format!(\"{:02x}{:02x}"));
    assert!(!rust.contains("decode_compact_result(outcome: String, response: app_v1::CompactResultField) -> Result<Self::Output, ApplicationClientError> {\n        let mut fields = BTreeMap"));

    let typescript = generate_typescript_client(&module, &bundle);
    assert!(typescript.contains("function decodeBoardPage450Compact("));
    assert!(typescript.contains("compactDecoder: decodeBoardPage450Compact"));
    assert!(!typescript.contains("value.rows.map((row) => Object.fromEntries"));

    let go = generate_go_client(&module, &bundle);
    assert!(go.contains("func decodeBoardPage450Compact("));
    assert!(go.contains("options.AcceptCompactResult = true"));
    assert!(!go.contains("map[string]riffdb.Value{}; for _, row := range value.Rows"));

    let python = generate_python_client(&module, &bundle).expect("Python");
    assert!(python.contains("def _decode_board_page450_compact("));
    assert!(python.contains("accept_compact_result=True"));
    assert!(!python.contains("dict(zip(compact[\"fields\"], row))"));
}

#[test]
fn cloned_named_query_handles_share_immutable_checked_artifacts() {
    let bundle = compile_contract_source(CONTRACT).expect("contract");
    let module = QueryModule::compile(candidate(false), &bundle).expect("module");
    let query = module.query("TicketPage").expect("named query");

    let first_document = query.shared_document();
    let second_document = query.shared_document();
    let first_program = query.shared_ordinary_program().expect("ordinary");
    let second_program = query.shared_ordinary_program().expect("ordinary");

    assert!(Arc::ptr_eq(&first_document, &second_document));
    assert!(first_program.same_allocation(&second_program));
    assert_eq!(query.document(), first_document.as_ref());
    assert_eq!(
        query.ordinary_program().expect("ordinary"),
        first_program.as_ref()
    );
}

#[test]
fn operational_module_round_trips_a_complete_family_without_changing_v1_codec() {
    const OPERATIONAL_CONTRACT: &str = r#"
contract Operational version 1 {
  entity Ticket {
    key (organization_id: uuid, ticket_id: uuid)
    field status: string<32>
    field updated_at: timestamp
    index a_status (organization_id, status, updated_at, ticket_id)
    index z_all (organization_id, updated_at, ticket_id)
  }
  aggregate Tickets {
    root Ticket
    partition_by organization_id
    conflict_key (organization_id, ticket_id)
  }
}

"#;
    const QUERY: &str = r#"
query SearchTickets(
    $organization_id: Ticket.organization_id,
    $status: Ticket.status?
) {
    many tickets from Ticket
        where organization_id == $organization_id
          && when $status { status == $status }
        order by updated_at asc, ticket_id asc
        take 25
    return Found { tickets: tickets { ticket_id status updated_at } }
    outcomes Found
}
"#;
    let bundle = compile_contract_source(OPERATIONAL_CONTRACT).expect("contract");
    let operational_candidate = QueryModuleCandidate::new(
        QueryModuleName::new("operational").expect("name"),
        QueryModuleVersion::new(1).expect("version"),
        vec![NamedQuerySource::new("SearchTickets", QUERY).expect("query")],
    )
    .expect("candidate");
    let module = QueryModule::compile(operational_candidate, &bundle).expect("module");
    assert_eq!(
        u32::from_be_bytes(
            module.canonical_bytes()[20..24]
                .try_into()
                .expect("version")
        ),
        QUERY_MODULE_FORMAT_VERSION_OPERATIONAL_V1
    );
    let query = module.query("SearchTickets").expect("query");
    let CompiledNamedQueryPlan::OperationalV1(family) = query.plan() else {
        panic!("expected family");
    };
    assert_eq!(family.members().len(), 2);
    assert_eq!(query.plan().authorization(), family.authorization_union());
    assert_eq!(query.plan().identity(), family.identity().hash());
    assert!(query.ordinary_program().is_none());
    assert!(query.select_program(&[false]).is_some());
    assert!(query.select_program(&[true]).is_some());
    assert!(query.select_program(&[]).is_none());

    let rust = generate_rust_client(&module, &bundle);
    let typescript = generate_typescript_client(&module, &bundle);
    let python = generate_python_client(&module, &bundle).expect("Python");
    let go = generate_go_client(&module, &bundle);
    let mcp = generate_mcp_tools(&module).expect("MCP");
    assert!(rust.contains("pub status: Option<String>"));
    assert!(typescript.contains("readonly status?: string | null;"));
    assert!(python.contains("status: str | None = None"));
    let go_compact = go.split_whitespace().collect::<Vec<_>>().join(" ");
    assert!(go_compact.contains("Status *string"));
    let input: serde_json::Value = serde_json::from_str(&mcp[0].input_schema).expect("MCP input");
    assert!(
        !input["required"]
            .as_array()
            .expect("required")
            .iter()
            .any(|name| name == "status")
    );

    let decoded = QueryModule::decode_and_validate(module.canonical_bytes(), &bundle)
        .expect("strict operational decode");
    assert_eq!(decoded, module);

    let legacy_bundle = compile_contract_source(CONTRACT).expect("legacy contract");
    let legacy = QueryModule::compile(candidate(false), &legacy_bundle).expect("legacy module");
    // The claim under test is that compiling an operational family does not
    // drag a non-operational module up to the operational codec. The corpus
    // this module compiles now declares bounded limits, so its own codec is
    // the bounded-limit one -- what matters is that it is not V2.
    let legacy_version = u32::from_be_bytes(
        legacy.canonical_bytes()[20..24]
            .try_into()
            .expect("version"),
    );
    assert_ne!(legacy_version, QUERY_MODULE_FORMAT_VERSION_OPERATIONAL_V1);
    assert_eq!(legacy_version, QUERY_MODULE_FORMAT_VERSION_BOUNDED_LIMIT_V1);
}

#[test]
fn aggregate_module_round_trips_with_additive_v3_identity_and_name_only_explain() {
    const AGGREGATE_CONTRACT: &str = r#"
contract OperationalAggregate version 1 {
  entity Ticket {
    key (organization_id: uuid, ticket_id: uuid)
    field status: string<32>
    field story_points: i64
    field updated_at: timestamp
    index all_tickets (organization_id, updated_at, ticket_id)
  }
  aggregate Tickets {
    root Ticket
    partition_by organization_id
    conflict_key (organization_id, ticket_id)
  }
}
"#;
    const AGGREGATE_QUERY: &str = r#"
query TicketSummary($organization_id: Ticket.organization_id) {
    many tickets from Ticket
        where organization_id == $organization_id
        order by updated_at asc, ticket_id asc
        take 25
    aggregate summary from tickets {
        group by status
        count() as ticket_count
        sum(story_points) as total_points
    }
    return Found { summary: summary { status ticket_count total_points } }
    outcomes Found
}
"#;
    let bundle = compile_contract_source(AGGREGATE_CONTRACT).expect("contract");
    let candidate = QueryModuleCandidate::new(
        QueryModuleName::new("aggregate").expect("name"),
        QueryModuleVersion::new(1).expect("version"),
        vec![NamedQuerySource::new("TicketSummary", AGGREGATE_QUERY).expect("query")],
    )
    .expect("candidate");
    let module = QueryModule::compile(candidate, &bundle).expect("aggregate module");
    assert_eq!(
        module.format_version(),
        QUERY_MODULE_FORMAT_VERSION_OPERATIONAL_AGGREGATE_V1
    );
    let query = module.query("TicketSummary").expect("query");
    let family = query.operational_family().expect("family");
    assert_eq!(family.aggregates().len(), 1);
    let explain = query.explain_lines();
    assert!(explain.contains(&"operational.aggregate.summary.source=tickets".to_owned()));
    assert!(explain.contains(&"operational.aggregate.summary.maximum_groups=25".to_owned()));
    assert!(explain.contains(&"operational.aggregate.summary.measure.total_points=sum".to_owned()));
    assert!(!explain.iter().any(|line| line.contains("field_id")));

    let decoded = QueryModule::decode_and_validate(module.canonical_bytes(), &bundle)
        .expect("strict aggregate decode");
    assert_eq!(decoded, module);
}

#[test]
fn exact_aggregate_core_uses_v11_and_generates_one_structural_mean_schema() {
    const CONTRACT: &str = r#"
contract ExactAggregateCore version 1 {
  entity Entry {
    key (organization_id: uuid, entry_id: uuid)
    field category: optional<string<32>>
    field amount: i64
    field enabled: bool
    index by_entry (organization_id, entry_id)
  }
  aggregate Entries {
    root Entry
    partition_by organization_id
    conflict_key (organization_id, entry_id)
  }
}
"#;
    const QUERY: &str = r#"
query EntrySummary($organization_id: Entry.organization_id) {
    many entries from Entry
        where organization_id == $organization_id
        order by entry_id asc
        take 25
    aggregate summary from entries {
        count_present(category) as present_categories
        count_distinct(category) as distinct_categories
        count_distinct_present(category) as distinct_present_categories
        mean(amount) as mean_amount
        any(enabled) as any_enabled
        all(enabled) as all_enabled
    }
    return Found { summary: summary {
        present_categories distinct_categories distinct_present_categories
        mean_amount any_enabled all_enabled
    } }
    outcomes Found
}
"#;
    let bundle = compile_contract_source(CONTRACT).expect("contract");
    let candidate = QueryModuleCandidate::new(
        QueryModuleName::new("exact_aggregate_core").expect("name"),
        QueryModuleVersion::new(1).expect("version"),
        vec![NamedQuerySource::new("EntrySummary", QUERY).expect("query")],
    )
    .expect("candidate");
    let module = QueryModule::compile(candidate, &bundle).expect("module");
    assert_eq!(
        module.format_version(),
        QUERY_MODULE_FORMAT_VERSION_EXACT_AGGREGATE_V1
    );
    assert_eq!(
        QueryModule::decode_and_validate(module.canonical_bytes(), &bundle).expect("decode"),
        module
    );

    let rust = generate_rust_client(&module, &bundle);
    let go = generate_go_client(&module, &bundle);
    let typescript = generate_typescript_client(&module, &bundle);
    let python = generate_python_client(&module, &bundle).expect("python");
    for generated in [&rust, &go, &typescript, &python] {
        assert!(generated.contains("mean_amount"));
        assert!(generated.contains("total"));
        assert!(generated.contains("count"));
        assert!(generated.contains("any_enabled"));
        assert!(generated.contains("all_enabled"));
    }
    let tools = generate_mcp_tools(&module).expect("mcp");
    assert_eq!(tools.len(), 1);
    let schema: serde_json::Value =
        serde_json::from_str(&tools[0].result_schema).expect("result schema");
    assert_eq!(
        schema["oneOf"][0]["properties"]["summary"]["properties"]["mean_amount"]["properties"]["count"]
            ["type"],
        "integer"
    );
}

#[test]
fn strict_decode_recompiles_against_the_exact_contract() {
    let bundle = compile_contract_source(CONTRACT).expect("contract");
    let module = QueryModule::compile(candidate(false), &bundle).expect("module");
    let decoded =
        QueryModule::decode_and_validate(module.canonical_bytes(), &bundle).expect("decode");
    assert_eq!(decoded.identity(), module.identity());
    assert_eq!(
        decoded.query("TicketPage").expect("named query").name(),
        "TicketPage"
    );

    let mut damaged = module.canonical_bytes().to_vec();
    let last = damaged.len() - 1;
    damaged[last] ^= 1;
    let error = QueryModule::decode_and_validate(&damaged, &bundle).expect_err("damage rejects");
    assert!(matches!(
        error.kind(),
        QueryModuleErrorKind::InvalidEncoding | QueryModuleErrorKind::IdentityMismatch
    ));
}

#[test]
fn bounded_limit_uses_module_v12_and_freezes_its_generated_schema_maximum() {
    let bundle = compile_contract_source(CONTRACT).expect("contract");
    let source = include_str!("../../../queries/ticketdesk/list_tickets.riffq")
        .replace("$limit: Limit<499> = 25", "$limit: Limit<100> = 25");
    let candidate = QueryModuleCandidate::new(
        QueryModuleName::new("bounded_pages").expect("module name"),
        QueryModuleVersion::new(1).expect("module version"),
        vec![NamedQuerySource::new("ListTickets", source).expect("source")],
    )
    .expect("candidate");
    let module = QueryModule::compile(candidate, &bundle).expect("bounded module");
    assert_eq!(
        module.format_version(),
        QUERY_MODULE_FORMAT_VERSION_BOUNDED_LIMIT_V1
    );
    let decoded = QueryModule::decode_and_validate(module.canonical_bytes(), &bundle)
        .expect("decode bounded module");
    assert_eq!(decoded.identity(), module.identity());
    let tools = generate_mcp_tools(&module).expect("tools");
    let schema: serde_json::Value =
        serde_json::from_str(&tools[0].input_schema).expect("input schema");
    assert_eq!(schema["properties"]["limit"]["minimum"], 1);
    assert_eq!(schema["properties"]["limit"]["maximum"], 100);
    let rust = generate_rust_application_client(&module, &bundle, &[]);
    assert!(rust.contains("self.0.limit == 0 || self.0.limit > 100"));
    let go = generate_go_application_client(&module, &bundle, &[]);
    assert!(go.contains("*parameters.Limit == 0 || uint64(*parameters.Limit) > 100"));
    let typescript = generate_typescript_application_client(&module, &bundle, &[]);
    assert!(typescript.contains(
        "!Number.isSafeInteger(parameters.limit) || parameters.limit < 1 || parameters.limit > 100"
    ));
    let python = generate_python_application_client(&module, &bundle, &[]).expect("Python client");
    assert!(python.contains(
        "not isinstance(parameters.limit, int) or parameters.limit < 1 or parameters.limit > 100"
    ));
}

#[test]
fn extended_bounded_limits_use_additive_module_v14_and_round_trip() {
    let bundle = compile_contract_source(CONTRACT).expect("contract");
    let maximum = 500_u64;
    let source = format!(
        r#"query LargePage(
    $organization_id: Organization.organization_id,
    $project_id: Project.project_id,
    $statuses: Set<TicketStatus>,
    $after: Cursor?,
    $limit: Limit<{maximum}> = 500,
) {{
    many tickets from Ticket
        where organization_id == $organization_id
            && project_id == $project_id
            && status in $statuses
        order by status desc, ticket_id desc
        take $limit after $after
    return Found {{ tickets: tickets {{ ticket_id }} }}
    outcomes Found
}}"#
    );
    let candidate = QueryModuleCandidate::new(
        QueryModuleName::new("large_pages").expect("module name"),
        QueryModuleVersion::new(maximum).expect("module version"),
        vec![NamedQuerySource::new("LargePage", source).expect("source")],
    )
    .expect("candidate");
    let module = QueryModule::compile(candidate, &bundle).expect("extended bounded module");
    assert_eq!(
        module.format_version(),
        QUERY_MODULE_FORMAT_VERSION_BOUNDED_RESULT_PIPELINE_V1
    );
    let program = module
        .query("LargePage")
        .and_then(CompiledNamedQuery::ordinary_program)
        .expect("ordinary plan");
    assert_eq!(
        program.ir_version(),
        riffdb_query_ir::QUERY_IR_VERSION_BOUNDED_RESULT_PIPELINE_V1
    );
    assert_eq!(program.steps()[0].maximum_rows(), maximum);
    let decoded = QueryModule::decode_and_validate(module.canonical_bytes(), &bundle)
        .expect("strict V14 round trip");
    assert_eq!(decoded.canonical_bytes(), module.canonical_bytes());
    assert_eq!(decoded.identity(), module.identity());
}

#[test]
fn same_version_with_changed_source_has_a_distinct_identity() {
    let bundle = compile_contract_source(CONTRACT).expect("contract");
    let original = QueryModule::compile(candidate(false), &bundle).expect("module");
    let changed = QueryModuleCandidate::new(
        QueryModuleName::new("ticketdesk").expect("module name"),
        QueryModuleVersion::new(1).expect("module version"),
        vec![
            NamedQuerySource::new(
                "ListTickets",
                include_str!("../../../queries/ticketdesk/list_tickets.riffq")
                    .replace("$limit: Limit<499> = 25", "$limit: Limit<499> = 26"),
            )
            .expect("changed source"),
        ],
    )
    .expect("changed candidate");
    let changed = QueryModule::compile(changed, &bundle).expect("changed module");
    assert_ne!(changed.identity(), original.identity());
}

#[test]
fn generated_clients_are_reproducible_name_addressed_and_identity_pinned() {
    let bundle = compile_contract_source(CONTRACT).expect("contract");
    let module = QueryModule::compile(candidate(false), &bundle).expect("module");
    let rust = generate_rust_client(&module, &bundle);
    let typescript = generate_typescript_client(&module, &bundle);
    let python = generate_python_client(&module, &bundle).expect("Python");
    let go = generate_go_client(&module, &bundle);

    assert_eq!(rust, generate_rust_client(&module, &bundle));
    assert_eq!(typescript, generate_typescript_client(&module, &bundle));
    assert_eq!(
        python,
        generate_python_client(&module, &bundle).expect("Python")
    );
    assert_eq!(go, generate_go_client(&module, &bundle));
    assert!(rust.contains("pub struct ListTicketsParams"));
    assert!(rust.contains("\"TicketPage\",\n            Some(QUERY_MODULE_HASH)"));
    assert!(rust.contains("pub struct CreateTicketInput"));
    assert!(rust.contains("pub const CONTRACT_BUNDLE_HASH"));
    assert!(rust.contains("pub async fn open_bounded_session"));
    assert!(rust.contains("ApplicationSessionIdentity::new(CONTRACT_LINEAGE.to_owned()"));
    assert!(rust.contains("impl GeneratedQuery for TicketPageQuery"));
    assert!(rust.contains("pub struct TicketDeskClient"));
    assert!(rust.contains("execute_generated_command"));
    assert!(rust.contains("fn decode_outcome"));
    assert!(rust.contains("with_options(options)"));
    assert!(typescript.contains("export interface TicketPageParams"));
    assert!(typescript.contains("queryName: \"ListTickets\""));
    assert!(typescript.contains("export interface CreateTicketInput"));
    assert!(typescript.contains("export const CONTRACT_BUNDLE_HASH"));
    assert!(typescript.contains("export function acceptsIdentity"));
    assert!(typescript.contains("export class TicketDeskClient"));
    assert!(typescript.contains("executeNamedQuery"));
    assert!(typescript.contains("executeCommand"));
    assert!(
        typescript
            .contains("driverOperation: { name: \"ticketdesk_list_tickets\", inputSchemaHash: \"")
    );
    assert!(
        typescript
            .contains("driverOperation: { name: \"ticketdesk_create_ticket\", inputSchemaHash: \"")
    );
    assert!(typescript.contains("executeCommandBatch?<I, R>"));
    assert!(typescript.contains("this.transport.executeCommandBatch"));
    assert!(typescript.contains("export class RiffDbApplicationError"));
    assert!(typescript.contains("export function decodeApplicationError"));
    assert!(typescript.contains("\"RDB-AUTH-0214\""));
    assert!(typescript.contains("RiffDB application identity mismatch"));
    assert!(go.contains("package ticketdesk"));
    assert!(go.contains("func (client *Client) TicketPage("));
    assert!(go.contains("func (client *Client) CreateTicketBatch("));
    assert!(go.contains("ticketdesk_create_ticket"));
    assert!(python.contains("class TicketDeskClient:"));
    assert!(python.contains("class AsyncTicketDeskClient:"));
    assert!(python.contains("class CreateTicketInput:"));
    assert!(python.contains("def create_ticket_batch("));
    assert!(python.contains("CONTRACT_BUNDLE_HASH: Final[str]"));
    assert!(!rust.contains("pub field_id"));
    assert!(!typescript.contains("entity_type_id"));
}

#[test]
fn generated_workflow_commands_return_symbolic_successor_revisions() {
    let bundle = compile_contract_source(WORKFLOW_CONTRACT).expect("workflow contract");
    let candidate = QueryModuleCandidate::new(
        QueryModuleName::new("workflow_surface").expect("module name"),
        QueryModuleVersion::new(1).expect("module version"),
        vec![NamedQuerySource::new("GetWork", WORKFLOW_QUERY).expect("query source")],
    )
    .expect("module candidate");
    let module = QueryModule::compile(candidate, &bundle).expect("workflow module");

    let rust = generate_rust_client(&module, &bundle);
    let typescript = generate_typescript_client(&module, &bundle);
    let python = generate_python_client(&module, &bundle).expect("Python");
    let go = generate_go_client(&module, &bundle);

    assert!(rust.contains("fn workflow_successor_revisions"));
    assert!(rust.contains("WorkflowSuccessorRevision::generated(\"work\""));
    assert!(rust.contains("self.expected_revision.checked_add(1)"));
    assert!(rust.contains("response.outcome_type != \"Started\""));
    assert!(rust.contains("response.outcome_type != \"Claimed\""));
    assert!(typescript.contains("workflowRevisions"));
    assert!(typescript.contains("binding: \"work\""));
    assert!(python.contains("workflow_revisions"));
    assert!(python.contains("WorkflowSuccessorRevision(binding=\"work\""));
    assert!(go.contains("WorkflowRevisions"));
    assert!(go.contains("Binding: \"work\""));
}

#[test]
fn application_manifest_is_canonical_bounded_and_identity_bearing() {
    let source = include_str!("../../../fixtures/application-manifests/ticketdesk-v1.json");
    let manifest = ApplicationManifest::parse(source).expect("manifest");

    assert_eq!(manifest.application_name(), "ticketdesk");
    assert_eq!(manifest.contract().lineage(), "TicketDesk");
    assert_eq!(manifest.query_modules().len(), 1);
    assert_eq!(manifest.roles().len(), 2);
    assert_eq!(
        ApplicationManifest::decode_canonical(manifest.canonical_bytes())
            .expect("canonical round trip")
            .identity(),
        manifest.identity()
    );
    assert!(
        manifest
            .source_map()
            .span("contract.source")
            .is_some_and(|span| span.start() < span.end())
    );
    assert_ne!(
        manifest
            .source_map()
            .span("roles.TicketDeskAgent.environment"),
        manifest
            .source_map()
            .span("roles.TicketDeskApplication.environment")
    );

    let noncanonical = format!("\n{source}");
    let error = ApplicationManifest::decode_canonical(noncanonical.as_bytes())
        .expect_err("strict decoder rejects noncanonical source");
    assert_eq!(error.kind(), ManifestErrorKind::NonCanonical);
}

#[test]
fn unsupported_application_manifest_fixture_fails_closed() {
    let source = include_str!("../../../fixtures/application-manifests/pre-v1-unsupported.json");
    let error = ApplicationManifest::parse(source).expect_err("v0 must remain unsupported");
    assert!(matches!(
        error.kind(),
        ManifestErrorKind::InvalidShape | ManifestErrorKind::UnsupportedVersion
    ));
}

// req: DRV-005, DRV-006, DRV-007, DRV-008, DX-004, DX-016
#[test]
fn generated_typescript_and_go_clients_connect_and_serialize_json_ergonomically() {
    let bundle = compile_contract_source(CONTRACT).expect("contract");
    let module = QueryModule::compile(candidate(false), &bundle).expect("module");
    let typescript = generate_typescript_client(&module, &bundle);
    let go = generate_go_client(&module, &bundle);

    assert!(typescript.contains("export const CONTRACT_DRIVER_IDENTITY = {"));
    assert!(typescript.contains(
        "export function driverIdentity(role: string, database?: string): ContractDriverIdentity"
    ));
    assert!(typescript.contains(
        "public static driverIdentity(role: string, database?: string): ContractDriverIdentity"
    ));
    assert!(typescript.contains("public static async connect("));
    assert!(typescript.contains("public static async connectFromEnv("));

    assert!(go.contains("func DriverIdentity(role string, database ...string) riffdb.Identity"));
    assert!(go.contains("func Connect(ctx context.Context, socketPath string, role string, database ...string) (*Client, error)"));
    assert!(
        go.contains("func ConnectFromEnv(ctx context.Context, prefix ...string) (*Client, error)")
    );
    assert!(go.contains("func (client *Client) Close() error"));

    let ts_driver = include_str!("../../../clients/typescript/runtime/src/driver.ts");
    let ts_index = include_str!("../../../clients/typescript/runtime/src/index.ts");
    assert!(ts_driver.contains("static async connectFromEnv("));
    assert!(ts_index.contains("export function formatTimestampIso("));
    assert!(ts_index.contains("export function attachRecordToJson<"));

    let go_runtime = include_str!("../../../clients/go/runtime/runtime.go");
    assert!(go_runtime.contains("func (instant Instant) MarshalJSON() ([]byte, error)"));
    assert!(go_runtime.contains("func (instant *Instant) UnmarshalJSON(data []byte) error"));
    assert!(go_runtime.contains(
        "func ConnectFromEnv(ctx context.Context, base Identity, prefix string) (*Session, error)"
    ));
}

/// Builds a stored legacy module whose two queries collide on one snake_case
/// MCP tool name (`legacy_list_item`).
///
/// Fresh compilation rejects the collision, so the module is produced the way
/// a pre-lint deployment reaches a current server: as canonical stored bytes
/// accepted by `decode_and_validate`, which recompiles without the lint and
/// byte-compares the result. The bytes are the shared module header, a query
/// count of two, and the canonical query records of the two single-query
/// modules that each compile on their own.
fn stored_legacy_colliding_module(
    bundle: &riffdb_contract_ir::ContractBundle,
) -> (QueryModule, Vec<u8>) {
    let query = |name: &str| {
        NamedQuerySource::new(
            name,
            format!(
                r#"
query {name}($organization_id: Ticket.organization_id, $ticket_id: Ticket.ticket_id) {{
    one ticket from Ticket
        where organization_id == $organization_id && ticket_id == $ticket_id
        else NotFound
    return Found {{ ticket: ticket {{ ticket_id }} }}
    outcomes Found | NotFound
}}
"#
            ),
        )
        .expect("query source")
    };
    let candidate = |names: &[&str]| {
        QueryModuleCandidate::new(
            QueryModuleName::new("legacy").expect("name"),
            QueryModuleVersion::new(1).expect("version"),
            names.iter().map(|name| query(name)).collect(),
        )
        .expect("candidate")
    };
    let compile_err = QueryModule::compile(candidate(&["listItem", "list_item"]), bundle)
        .expect_err("new query module compilation must reject colliding snake_case MCP tool names");
    assert_eq!(compile_err.kind(), QueryModuleErrorKind::DuplicateQuery);

    // `<count: u32 BE = 1><name length: u32 BE><name>` opens the query list.
    let single = |name: &str| {
        let module = QueryModule::compile(candidate(&[name]), bundle).expect("single-query module");
        let bytes = module.canonical_bytes().to_vec();
        let mut marker = vec![
            0,
            0,
            0,
            1,
            0,
            0,
            0,
            u8::try_from(name.len()).expect("short name"),
        ];
        marker.extend_from_slice(name.as_bytes());
        let header_len = bytes
            .windows(marker.len())
            .position(|window| window == marker.as_slice())
            .expect("query list marker");
        (bytes, header_len)
    };
    let (first, header_len) = single("listItem");
    let (second, second_header_len) = single("list_item");
    assert_eq!(first[..header_len], second[..second_header_len]);
    let mut stored = first[..header_len].to_vec();
    stored.extend_from_slice(&2_u32.to_be_bytes());
    stored.extend_from_slice(&first[header_len + 4..]);
    stored.extend_from_slice(&second[second_header_len + 4..]);

    let legacy = QueryModule::decode_and_validate(&stored, bundle)
        .expect("stored legacy module with colliding tool names still loads");
    assert!(legacy.query("listItem").is_some() && legacy.query("list_item").is_some());
    (legacy, stored)
}

// req: MCP-001, SEC-001
#[test]
fn f166_prioritizing_visible_selects_authorized_colliding_query_before_snake_case_dedup() {
    let bundle = compile_contract_source(CONTRACT).expect("contract");
    let (legacy, _stored) = stored_legacy_colliding_module(&bundle);
    assert!(riffdb_query_module::has_legacy_mcp_tool_names(&legacy));

    // Strict generation still refuses the module; discovery must not use it.
    assert!(generate_mcp_tools(&legacy).is_err());

    // Both colliding queries are built, in one group, independent of any caller.
    let riffdb_query_module::DiscoverableMcpToolGroups {
        groups,
        invalid_tool_names,
    } = riffdb_query_module::generate_discoverable_mcp_tool_groups(&legacy)
        .expect("every validly named legacy tool builds");
    assert_eq!(invalid_tool_names, Vec::<String>::new());
    assert_eq!(groups.len(), 1);
    assert_eq!(
        groups[0]
            .iter()
            .map(|tool| (tool.name.as_str(), tool.operation_name.as_str()))
            .collect::<Vec<_>>(),
        [
            ("legacy_list_item", "listItem"),
            ("legacy_list_item", "list_item")
        ]
    );

    let select = |authorized: &[&str]| {
        riffdb_query_module::generate_discoverable_mcp_tools_prioritizing_visible(&legacy, |op| {
            authorized.contains(&op)
        })
        .expect("every validly named legacy tool builds")
    };
    // A principal authorized ONLY for the losing name discovers that operation.
    let (only_loser, skipped) = select(&["list_item"]);
    assert_eq!(skipped, 1);
    assert_eq!(only_loser.len(), 1);
    assert_eq!(only_loser[0].0.name, "legacy_list_item");
    assert_eq!(only_loser[0].0.operation_name, "list_item");
    assert!(only_loser[0].1);

    // A principal authorized only for the winning name discovers the winner.
    let (only_winner, _) = select(&["listItem"]);
    assert_eq!(only_winner.len(), 1);
    assert_eq!(only_winner[0].0.operation_name, "listItem");
    assert!(only_winner[0].1);

    // Authorized for both: the canonical first candidate, deterministically.
    let (both, _) = select(&["listItem", "list_item"]);
    assert_eq!(both.len(), 1);
    assert_eq!(both[0].0.operation_name, "listItem");
    assert!(both[0].1);

    // Authorized for neither: the entry stays (cardinality is the same for every
    // principal) but is marked invisible.
    let (neither, skipped_neither) = select(&[]);
    assert_eq!(skipped_neither, 1);
    assert_eq!(neither.len(), 1);
    assert!(!neither[0].1);

    // The colliding operations are distinct tools with their own schemas, so the
    // per-principal choice is observable in what discovery returns.
    assert_eq!(only_loser[0].0.module_hash, only_winner[0].0.module_hash);
    assert_ne!(
        only_loser[0].0.operation_name,
        only_winner[0].0.operation_name
    );
}

// req: MCP-001, SEC-001
#[test]
fn f166_non_colliding_module_keeps_cardinality_and_marks_unauthorized_tools_invisible() {
    let bundle = compile_contract_source(CONTRACT).expect("contract");
    let module = QueryModule::compile(candidate(false), &bundle).expect("valid module");
    assert!(!riffdb_query_module::has_legacy_mcp_tool_names(&module));
    let (only_page, skipped) =
        riffdb_query_module::generate_discoverable_mcp_tools_prioritizing_visible(&module, |op| {
            op == "TicketPage"
        })
        .expect("current module tools build");
    assert_eq!(skipped, 0);
    assert_eq!(only_page.len(), 2, "catalog cardinality stays invariant");
    assert!(
        only_page
            .iter()
            .any(|(t, v)| t.operation_name == "TicketPage" && *v)
    );
    assert!(
        only_page
            .iter()
            .any(|(t, v)| t.operation_name == "ListTickets" && !*v)
    );
}
