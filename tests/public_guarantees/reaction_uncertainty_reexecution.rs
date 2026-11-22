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
    ApplicationClientError, ApplicationCommand, ApplicationContextualBatch,
    ApplicationEventConsumer, ApplicationReactiveOperation, ApplicationValue, AttemptBudget,
    CallMetadata, ClientError, PublicErrorKind, StableApplicationClient, v1,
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
    comment_on(caller_idempotency, 4, 5)
}

fn comment_on(
    caller_idempotency: &str,
    ticket: u32,
    comment: u32,
) -> TestResult<ApplicationCommand> {
    command(
        "CreateComment",
        vec![
            ("idempotency_key", text(caller_idempotency)),
            ("organization_id", app_uuid(1)),
            ("comment_id", app_uuid(comment)),
            ("ticket_id", app_uuid(ticket)),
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

    a_reaction_whose_lease_moved_on_after_a_lost_reply_replays_its_stored_outcome(
        &ws,
        &consumer,
        &tcp_proxy,
        (&mut proxied, &proxied_metadata),
        (&mut direct, &metadata),
        (&mut operator, &operator_metadata),
    )
    .await?;

    drop(proxied);
    drop(tcp_proxy);
    server.shutdown()?;
    Ok(())
}

/// A reaction commits, its reply is lost, and every re-execution is cut off
/// until the caller gives up with `OutcomeUnknown`. The event is then
/// redelivered under a new lease, so the first token's lease is stale. The
/// caller re-executes with the first token and receives the stored outcome
/// (replayed), not an authorization refusal: a reaction whose lease is no
/// longer live runs replay-only (ADR-0382, CTX-005). Another principal
/// presenting the same token receives no outcome.
// req: DRV-001, OUT-001, CTX-005, CTX-007
async fn a_reaction_whose_lease_moved_on_after_a_lost_reply_replays_its_stored_outcome(
    ws: &TestWorkspace,
    consumer: &ApplicationEventConsumer,
    tcp_proxy: &TcpDropResponseProxy,
    (proxied, proxied_metadata): (&mut StableApplicationClient, &CallMetadata),
    (direct, metadata): (&mut StableApplicationClient, &CallMetadata),
    (operator, operator_metadata): (&mut riffdb_client_rust::RiffDbClient, &CallMetadata),
) -> TestResult<()> {
    let ticket = direct
        .execute_command(
            command(
                "CreateTicket",
                vec![
                    ("idempotency_key", text("seed-ticket-redelivered")),
                    ("organization_id", app_uuid(1)),
                    ("ticket_id", app_uuid(6)),
                    ("project_id", app_uuid(3)),
                    ("reporter_id", app_uuid(2)),
                    ("assignee_id", app_uuid(2)),
                    ("title", text("Redelivered after a lost reply")),
                    ("status", ApplicationValue::Enum("Open".to_owned())),
                ],
            )?,
            AttemptBudget::new(1).ok_or("budget")?,
            metadata,
        )
        .await
        .map_err(|error| format!("second ticket: {error}"))?;
    let ticket_sequence = ticket.commit_sequence.ok_or("tickets are journaled")?;
    let mut items = direct
        .consume_contextual_subscription(consumer, CONTEXTUAL_WAIT_NANOS, metadata)
        .await
        .map_err(|error| format!("second contextual pull: {error}"))?
        .items;
    assert_eq!(items.len(), 1);
    let first_lease = items.remove(0);
    assert_eq!(
        first_lease.delivery.event.id.commit_sequence,
        ticket_sequence
    );
    let first_token = first_lease
        .available_reactions
        .iter()
        .find(|reaction| reaction.name == "comment")
        .ok_or("the comment reaction is authorized")?
        .clone();

    // The reply is cut after the commit and no re-execution can reach the
    // server, so the caller is left with `OutcomeUnknown`.
    tcp_proxy.arm_drop_next_server_reply_then_blackout();
    let unknown = tokio::time::timeout(
        Duration::from_secs(60),
        proxied.execute_contextual_reaction(
            consumer,
            &first_token,
            comment_on("lost-then-blacked-out", 6, 7)?,
            proxied_metadata,
        ),
    )
    .await
    .map_err(|_| "the cut-off re-executions are bounded")?
    .expect_err("an unreachable server leaves the reaction's outcome unknown");
    assert!(
        matches!(
            unknown,
            ApplicationClientError::Client(ClientError::OutcomeUnknown(_))
        ),
        "expected OutcomeUnknown while the server is unreachable, got: {unknown:?}"
    );
    tcp_proxy.end_blackout();

    // The event is redelivered under a new lease; the first token's lease is
    // now stale.
    direct
        .negative_acknowledge_contextual_item(consumer, &first_lease, 0, metadata)
        .await
        .map_err(|error| format!("negative acknowledgement: {error}"))?;
    let mut redelivered = direct
        .consume_contextual_subscription(consumer, CONTEXTUAL_WAIT_NANOS, metadata)
        .await
        .map_err(|error| format!("redelivery pull: {error}"))?
        .items;
    assert_eq!(redelivered.len(), 1, "the event is redelivered");
    let second_lease = redelivered.remove(0);
    assert_eq!(
        second_lease.delivery.event.id,
        first_lease.delivery.event.id
    );
    assert!(second_lease.delivery.attempt > first_lease.delivery.attempt);

    // Re-executing with the first token returns the stored outcome.
    let replayed = direct
        .execute_contextual_reaction(
            consumer,
            &first_token,
            comment_on("after-redelivery", 6, 7)?,
            metadata,
        )
        .await
        .map_err(|error| {
            format!("a stale-lease re-execution must return the stored outcome: {error:?}")
        })?;
    assert!(replayed.replayed, "the stored outcome is replayed");
    assert_eq!(replayed.outcome.as_deref(), Some("Created"));
    let comment_sequence = replayed
        .commit_sequence
        .ok_or("the replayed outcome names its commit")?;
    assert_eq!(
        comment_sequence,
        ticket_sequence + 1,
        "the replayed outcome is the cut-off reaction's own commit"
    );

    // Another principal bound to the same role presents the first token and
    // receives no outcome.
    let other_credential =
        ws.bind_role_credential(REACTION_ROLE, "pg-other-agent", "other-agent.credential")?;
    let (mut other, other_metadata) = ws.connect_app_client(&other_credential).await?;
    let refused = other
        .execute_contextual_reaction(
            consumer,
            &first_token,
            comment_on("another-principal", 6, 7)?,
            &other_metadata,
        )
        .await
        .expect_err("another principal's token presentation returns no outcome");
    assert!(
        matches!(
            &refused,
            ApplicationClientError::Client(ClientError::Public(error))
                if error.kind() == PublicErrorKind::AuthorizationDenied
        ),
        "another principal is refused without an outcome, got: {refused:?}"
    );

    // The redelivered lease's own token resolves to the same commit.
    let current_token = second_lease
        .available_reactions
        .iter()
        .find(|reaction| reaction.name == "comment")
        .ok_or("the comment reaction is authorized on redelivery")?;
    let current = direct
        .execute_contextual_reaction(
            consumer,
            current_token,
            comment_on("redelivered-token", 6, 7)?,
            metadata,
        )
        .await
        .map_err(|error| format!("redelivered token: {error}"))?;
    assert!(current.replayed);
    assert_eq!(current.commit_sequence, Some(comment_sequence));
    direct
        .acknowledge_contextual_item(consumer, &second_lease, metadata)
        .await
        .map_err(|error| format!("redelivered acknowledgement: {error}"))?;

    let all = commits(operator, operator_metadata).await?;
    assert_eq!(
        all.iter()
            .filter(|commit| commit.command_id == first_token.command_id)
            .count(),
        2,
        "each of the two reactions committed exactly once"
    );
    assert_eq!(
        all.last().map(|last| last.commit_sequence),
        Some(comment_sequence),
        "nothing committed after the cut-off reaction"
    );
    Ok(())
}
