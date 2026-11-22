//! A contextual reaction whose reply is lost is re-executed, never recovered
//! by its submitted request (ADR-0382).
//!
//! The server binds a reaction command's idempotency value from the sealed
//! causation token and replaces whatever the caller put in the idempotency
//! field. Outcome recovery derives its key from the submitted request, so it
//! cannot find a reaction's outcome. The client instead re-executes the same
//! reaction with the same causation token; the server derives the same key and
//! replays the outcome it stored, so the command commits exactly once.

use std::collections::BTreeMap;
use std::time::Duration;

use riffdb_client_rust::{
    ApplicationCommand, ApplicationContextualBatch, ApplicationEventConsumer,
    ApplicationReactiveOperation, ApplicationValue, AttemptBudget, CallMetadata,
    StableApplicationClient, v1,
};
use serde_json::Value;

use crate::support::{
    CommitProfile, GRPC_AUDIENCE, ServerOptions, TestResult, TestWorkspace, app_uuid,
    decode_hex_32, require_cli_success, run_cli,
};
use crate::uncertainty_and_restart_recovery::TcpDropResponseProxy;

const REACTION_ROLE: &str = "TicketDeskReactionAgent";
const CONTRACT_VERSION: u64 = 1;
/// Bounded long poll for the one leased work item; not a sleep.
const CONTEXTUAL_WAIT_NANOS: u64 = 10_000_000_000;

pub(crate) async fn run() -> TestResult<()> {
    for profile in [CommitProfile::StandardGroup, CommitProfile::HardenedSync] {
        a_lost_reaction_reply_is_reexecuted_and_replays_its_stored_outcome(profile).await?;
    }
    Ok(())
}

fn command(name: &str, input: Vec<(&str, ApplicationValue)>) -> TestResult<ApplicationCommand> {
    Ok(ApplicationCommand::new(
        name.to_owned(),
        Some(CONTRACT_VERSION),
        input
            .into_iter()
            .map(|(field, value)| (field.to_owned(), value))
            .collect::<BTreeMap<_, _>>(),
    )?)
}

fn text(value: &str) -> ApplicationValue {
    ApplicationValue::String(value.to_owned())
}

/// The reaction's command. The caller's idempotency value is deliberately
/// different on every call: the server replaces it with the value bound
/// from the causation token.
fn comment_command(caller_idempotency: &str) -> TestResult<ApplicationCommand> {
    command(
        "CreateComment",
        vec![
            ("idempotency_key", text(caller_idempotency)),
            ("organization_id", app_uuid(1)),
            ("comment_id", app_uuid(5)),
            ("ticket_id", app_uuid(4)),
            ("author_id", app_uuid(2)),
            ("body", text("triaged after a lost reply")),
        ],
    )
}

async fn seed(client: &mut StableApplicationClient, metadata: &CallMetadata) -> TestResult<u64> {
    let steps = [
        command(
            "CreateOrganization",
            vec![
                ("idempotency_key", text("seed-organization")),
                ("organization_id", app_uuid(1)),
                ("name", text("Reaction Org")),
            ],
        )?,
        command(
            "CreateUser",
            vec![
                ("idempotency_key", text("seed-user")),
                ("organization_id", app_uuid(1)),
                ("user_id", app_uuid(2)),
                ("email", text("agent@example.com")),
                ("display_name", text("Agent")),
            ],
        )?,
        command(
            "CreateProject",
            vec![
                ("idempotency_key", text("seed-project")),
                ("organization_id", app_uuid(1)),
                ("project_id", app_uuid(3)),
                ("name", text("Triage")),
            ],
        )?,
        command(
            "CreateTicket",
            vec![
                ("idempotency_key", text("seed-ticket")),
                ("organization_id", app_uuid(1)),
                ("ticket_id", app_uuid(4)),
                ("project_id", app_uuid(3)),
                ("reporter_id", app_uuid(2)),
                ("assignee_id", app_uuid(2)),
                ("title", text("Lost reply")),
                ("status", ApplicationValue::Enum("Open".to_owned())),
            ],
        )?,
    ];
    let mut head = 0;
    for step in steps {
        let result = client
            .execute_command(step, AttemptBudget::new(1).ok_or("budget")?, metadata)
            .await
            .map_err(|error| format!("seed command: {error}"))?;
        assert!(!result.replayed, "seed commands commit fresh");
        head = result
            .commit_sequence
            .ok_or("seed commands are journaled")?;
    }
    Ok(head)
}

/// Creates a credential that may read commits and provenance, which the
/// operator bootstrap and the application role do not grant.
async fn connect_auditor(
    ws: &TestWorkspace,
) -> TestResult<(riffdb_client_rust::RiffDbClient, CallMetadata)> {
    let mut audiences = vec![GRPC_AUDIENCE.to_owned(), ws.mcp_audience()];
    audiences.sort_unstable();
    let request_path = ws.root().join("auditor-request.json");
    let credential_path = ws.root().join("auditor.credential");
    let request = serde_json::json!({
        "principal_id": "pg-auditor",
        "actor_kind": "human",
        "requested_lifetime_seconds": 3600,
        "audiences": audiences,
        "grant": {
            "tenant_scope": {"type": "global"},
            "partition_scope": {"type": "all"},
            "permissions": [
                {"type": "read_commit"},
                {"type": "scan_commits"},
                {"type": "read_provenance"}
            ],
            "field_visibility": [],
            "max_scan_rows": 5000,
            "approval_required": []
        }
    });
    std::fs::write(&request_path, serde_json::to_vec(&request)?)?;
    require_cli_success(
        run_cli(
            [
                "--config".into(),
                ws.operator_config_path.clone().into_os_string(),
                "capability".into(),
                "create".into(),
                "--request".into(),
                request_path.into_os_string(),
                "--credential-output".into(),
                credential_path.clone().into_os_string(),
            ],
            None,
        )?,
        "create commit and provenance reader capability",
    )?;
    let (client, metadata) = ws.connect_operator_grpc_with(&credential_path).await?;
    Ok((client, metadata))
}

async fn commits(
    operator: &mut riffdb_client_rust::RiffDbClient,
    metadata: &CallMetadata,
) -> TestResult<Vec<v1::Commit>> {
    let page = operator
        .scan_commits(
            v1::ScanCommitsRequest {
                request_id: riffdb_client_rust::generate_request_id()?
                    .into_bytes()
                    .to_vec(),
                page: Some(v1::PageRequest {
                    limit: Some(64),
                    cursor: None,
                }),
                observed_history_incarnation: None,
            },
            metadata,
        )
        .await
        .map_err(|error| format!("commit scan: {error}"))?
        .page
        .ok_or("commit scan returns a page")?;
    assert!(page.next_cursor.is_none(), "the scan covers every commit");
    Ok(page.items)
}

// req: DRV-001, OUT-001, CTX-004, CTX-007
async fn a_lost_reaction_reply_is_reexecuted_and_replays_its_stored_outcome(
    profile: CommitProfile,
) -> TestResult<()> {
    let ws = TestWorkspace::new("pg-reaction-reexecution")?;
    let mut server = ws.spawn_server(&ServerOptions {
        commit_profile: profile,
        environment: "development",
        authorization_diagnostics: None,
    })?;
    ws.bootstrap_operator()?;
    ws.write_ticketdesk_reaction_application(REACTION_ROLE, "development")?;
    let app = ws.lock_and_deploy_written(REACTION_ROLE)?;
    let lock: Value = serde_json::from_slice(&std::fs::read(
        ws.app_dir.join("riffdb.application.lock.json"),
    )?)?;
    let reactive_module_hash = decode_hex_32(
        lock["reactive_modules"][0]["module_hash"]
            .as_str()
            .ok_or("missing reactive_modules[0].module_hash in lock")?,
    )?;

    let (mut direct, metadata) = ws.connect_app_client(&app.role_credential_path).await?;
    let ticket_sequence = seed(&mut direct, &metadata).await?;

    let consumer = ApplicationEventConsumer::new(
        ApplicationReactiveOperation::new(
            reactive_module_hash,
            "TriageTicket",
            BTreeMap::from([("organization_id".to_owned(), app_uuid(1))]),
        )?,
        "triage-worker",
    )?;
    let tcp_proxy = TcpDropResponseProxy::spawn(ws.grpc_port).await?;
    let (mut proxied, proxied_metadata) = ws
        .connect_app_client_on_port(tcp_proxy.listen_port, &app.role_credential_path)
        .await?;
    let ApplicationContextualBatch { mut items, .. } = proxied
        .consume_contextual_subscription(&consumer, CONTEXTUAL_WAIT_NANOS, &proxied_metadata)
        .await
        .map_err(|error| format!("contextual pull: {error}"))?;
    assert_eq!(
        items.len(),
        1,
        "the ticket's event is leased as one work item"
    );
    let item = items.remove(0);
    assert_eq!(item.delivery.event.id.commit_sequence, ticket_sequence);
    let reaction = item
        .available_reactions
        .iter()
        .find(|reaction| reaction.name == "comment")
        .ok_or("the comment reaction is authorized")?
        .clone();

    // Sever the reply to the reaction after `riffdbd` has committed it and
    // started answering. The client must re-execute the same reaction with
    // the same causation token on a fresh connection; the server replays the
    // outcome it stored for the token-bound key.
    tcp_proxy.arm_drop_next_server_reply();
    let reexecuted = tokio::time::timeout(
        Duration::from_secs(60),
        proxied.execute_contextual_reaction(
            &consumer,
            &reaction,
            comment_command("caller-value-first")?,
            &proxied_metadata,
        ),
    )
    .await
    .map_err(|_| "the reaction's re-execution is bounded")?
    .map_err(|error| {
        format!("a lost reaction reply must resolve to the stored outcome: {error:?}")
    })?;
    assert_eq!(reexecuted.outcome.as_deref(), Some("Created"));
    assert!(
        reexecuted.replayed,
        "the re-executed reaction replays the stored outcome instead of committing again"
    );
    let comment_sequence = reexecuted
        .commit_sequence
        .ok_or("the reaction's outcome names its commit")?;
    assert_eq!(
        comment_sequence,
        ticket_sequence + 1,
        "the replayed outcome is the severed reaction's own commit"
    );

    // Executing the reaction again under yet another caller value replays
    // the same outcome: the key comes from the causation token.
    let again = direct
        .execute_contextual_reaction(
            &consumer,
            &reaction,
            comment_command("caller-value-second")?,
            &metadata,
        )
        .await
        .map_err(|error| format!("second re-execution: {error}"))?;
    assert!(again.replayed);
    assert_eq!(again.commit_sequence, Some(comment_sequence));
    assert_eq!(again.outcome_uri, reexecuted.outcome_uri);
    direct
        .acknowledge_contextual_item(&consumer, &item, &metadata)
        .await
        .map_err(|error| format!("acknowledgement: {error}"))?;

    // Exactly one commit for the reaction, carrying its provenance.
    let (mut operator, operator_metadata) = connect_auditor(&ws).await?;
    let all = commits(&mut operator, &operator_metadata).await?;
    let reaction_commits = all
        .iter()
        .filter(|commit| commit.command_id == reaction.command_id)
        .collect::<Vec<_>>();
    assert_eq!(
        reaction_commits.len(),
        1,
        "the lost reply and two re-executions committed the reaction once"
    );
    let commit = reaction_commits[0];
    assert_eq!(commit.commit_sequence, comment_sequence);
    assert_eq!(
        all.last().map(|last| last.commit_sequence),
        Some(comment_sequence),
        "nothing committed after the reaction"
    );
    assert_eq!(commit.plan_hash, reexecuted.plan_hash.to_vec());
    let provenance = operator
        .trace_provenance(
            v1::TraceProvenanceRequest {
                request_id: riffdb_client_rust::generate_request_id()?
                    .into_bytes()
                    .to_vec(),
                selector: Some(v1::ProvenanceSelection {
                    selection: Some(v1::provenance_selection::Selection::CommitSequence(
                        comment_sequence,
                    )),
                }),
            },
            &operator_metadata,
        )
        .await
        .map_err(|error| format!("provenance trace: {error}"))?;
    let Some(v1::trace_provenance_response::Result::Found(provenance)) = provenance.result else {
        return Err("the reaction's provenance is durably resolvable".into());
    };
    assert_eq!(provenance.commit_sequence, comment_sequence);
    assert_eq!(provenance.command_id, reaction.command_id);
    assert_eq!(provenance.admission_request_id, commit.admission_request_id);
    assert_eq!(provenance.plan_hash, commit.plan_hash);
    let actor = provenance.actor.ok_or("provenance names its actor")?;
    assert_eq!(actor.principal_id, "pg-primary-agent");
    assert_eq!(actor.actor_kind, v1::ActorKind::Agent as i32);

    drop(proxied);
    drop(tcp_proxy);
    server.shutdown()?;
    Ok(())
}
