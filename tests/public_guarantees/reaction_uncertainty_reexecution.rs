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
    a_stale_reaction_token_never_resumes_a_stored_pending_admission_and_a_live_redelivery_completes_it_once()
        .await?;
    a_resumed_pending_admission_behind_an_unpublished_commit_completes_once().await?;
    a_resumed_pending_admission_whose_reexecution_fails_records_one_execution_failure().await?;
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

/// Whether a workspace entry is server-owned database state: the redb file,
/// anything named after it, and the derived projections root.
fn is_database_state(ws: &TestWorkspace, name: &str) -> bool {
    let database = ws.database_path.file_name().and_then(|name| name.to_str());
    let projections = ws
        .server_config_path
        .with_extension("projections")
        .file_name()
        .and_then(|name| name.to_str().map(str::to_owned));
    database.is_some_and(|database| name == database || name.starts_with(&format!("{database}.")))
        || projections.is_some_and(|projections| name == projections)
}

/// Copies a stopped server's database state into `to`, replacing it.
fn copy_database_state(ws: &TestWorkspace, to: &std::path::Path) -> TestResult<()> {
    if to.exists() {
        std::fs::remove_dir_all(to)?;
    }
    std::fs::create_dir(to)?;
    for entry in std::fs::read_dir(ws.root())? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_str().ok_or("workspace entry name")?;
        if is_database_state(ws, name) {
            copy_tree(&entry.path(), &to.join(name))?;
        }
    }
    Ok(())
}

fn copy_tree(from: &std::path::Path, to: &std::path::Path) -> TestResult<()> {
    if from.is_dir() {
        std::fs::create_dir_all(to)?;
        for entry in std::fs::read_dir(from)? {
            let entry = entry?;
            copy_tree(&entry.path(), &to.join(entry.file_name()))?;
        }
        // The server refuses state directories with wider permissions.
        std::fs::set_permissions(to, std::fs::metadata(from)?.permissions())?;
    } else {
        std::fs::copy(from, to)?;
    }
    Ok(())
}

/// Replaces the stopped server's database state with a saved copy.
fn restore_database_state(ws: &TestWorkspace, saved: &std::path::Path) -> TestResult<()> {
    for entry in std::fs::read_dir(ws.root())? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_str().ok_or("workspace entry name")?;
        if is_database_state(ws, name) {
            if entry.path().is_dir() {
                std::fs::remove_dir_all(entry.path())?;
            } else {
                std::fs::remove_file(entry.path())?;
            }
        }
    }
    for entry in std::fs::read_dir(saved)? {
        let entry = entry?;
        copy_tree(&entry.path(), &ws.root().join(entry.file_name()))?;
    }
    Ok(())
}

/// Opens a stopped server's database through the storage API with the
/// workspace's digest key identities.
fn open_stopped_database(
    ws: &TestWorkspace,
) -> TestResult<riffdb_storage_redb::RedbOperationalPorts> {
    use riffdb_storage_api::{
        EvidencePageLimit, ReadableCapabilityDigestInventory, ReadableDigestKey,
        ReadableIdempotencyDigestInventory, StartupValidationInputs, StructuralEvidenceCursor,
        StructuralEvidenceOpen as _, StructuralEvidencePage, StructuralEvidenceSession as _,
        StructuralOpenOutcome,
    };
    use riffdb_types::{DigestKeyId, Timestamp};

    let key = || -> TestResult<ReadableDigestKey> {
        Ok(ReadableDigestKey::v1(
            DigestKeyId::new(1).ok_or("digest key id")?,
        ))
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_secs();
    let inputs = StartupValidationInputs::new(
        Timestamp::new(i64::try_from(now)?, 0)?,
        ReadableCapabilityDigestInventory::new(vec![key()?])?,
        ReadableIdempotencyDigestInventory::new(vec![key()?])?,
    );
    let store = riffdb_storage_redb::RedbStore::open(&ws.database_path)?;
    let mut session = store.begin_structural_evidence(inputs)?;
    let mut cursor =
        StructuralEvidenceCursor::start(session.database_id(), session.open_session_id());
    let end = loop {
        match session.read_structural_evidence(cursor, EvidencePageLimit::new(64).ok_or("page")?)? {
            StructuralEvidencePage::Page { findings, next, .. } => {
                assert!(
                    findings.is_empty(),
                    "a cleanly stopped store has no findings: {findings:?}"
                );
                cursor = next;
            }
            StructuralEvidencePage::ExactEnd(end) => break end,
        }
    };
    let (catalog, historical) =
        riffdb_catalog::validate_catalog_history(&mut session)?.into_parts();
    assert!(matches!(
        catalog,
        riffdb_catalog::CatalogHistoryOutcome::Ready(_)
    ));
    let StructuralOpenOutcome::Clean(opened) = session.finish(end, historical)? else {
        return Err("a current store needs no migration".into());
    };
    let ports = opened
        .into_parts()
        .3
        .into_operational_after_catalog_validation()?;
    ports.wait_for_exact_locator_fixture_completion()?;
    Ok(ports)
}

/// Reads the stored outcome of the command committed at `sequence` from a
/// stopped server's database.
fn read_committed_outcome(
    ws: &TestWorkspace,
    sequence: u64,
) -> TestResult<riffdb_storage_api::StoredOutcomeV1> {
    use riffdb_storage_api::AuthoritativePointReader;
    use riffdb_types::CommitSequence;

    let ports = open_stopped_database(ws)?;
    let commit = ports
        .read_commit(CommitSequence::new(sequence).ok_or("commit sequence")?)?
        .ok_or("the command's commit")?;
    let provenance = ports
        .read_provenance(commit.provenance_id())?
        .ok_or("the command's provenance")?;
    Ok(ports
        .read_stored_outcome(provenance.identity())?
        .ok_or("the command's stored outcome")?)
}

/// Reads every service-audit record from a stopped server's database.
fn service_audit_records(
    ws: &TestWorkspace,
) -> TestResult<Vec<riffdb_storage_api::StoredServiceAuditRecordV1>> {
    use riffdb_storage_api::{
        AdministrationAuditReader, AdministrationAuditScan, AdministrationAuditScanRequest,
        StorageScanLimit, StoredAdministrationAuditRecordV1,
    };

    let ports = open_stopped_database(ws)?;
    let mut after = None;
    let mut service = Vec::new();
    // Bounded: a test store holds a few hundred administration records.
    for _ in 0..64 {
        let request =
            AdministrationAuditScanRequest::new(after, StorageScanLimit::new(128).ok_or("limit")?);
        let (records, next) = match ports.scan_administration_audit(request)? {
            AdministrationAuditScan::Page {
                records,
                next_after,
            } => (records, Some(next_after)),
            AdministrationAuditScan::ExactEnd { records } => (records, None),
        };
        service.extend(records.into_iter().filter_map(|item| match item.value() {
            StoredAdministrationAuditRecordV1::Service(record) => Some(record.clone()),
            _ => None,
        }));
        match next {
            Some(next) => after = Some(next),
            None => return Ok(service),
        }
    }
    Err("the administration audit stream ends within its bound".into())
}

/// Asserts that `request_id`'s service audit is exactly one `Started` record
/// followed by one terminal record in `phase`, and returns the terminal.
fn assert_one_audit_lifecycle(
    records: &[riffdb_storage_api::StoredServiceAuditRecordV1],
    request_id: riffdb_types::RequestId,
    phase: riffdb_types::ServiceAuditPhaseV1,
) -> riffdb_storage_api::StoredServiceAuditRecordV1 {
    let lifecycle = records
        .iter()
        .filter(|record| record.request_id() == request_id)
        .collect::<Vec<_>>();
    assert_eq!(
        lifecycle.len(),
        2,
        "the resuming request has exactly one Started and one terminal record: {lifecycle:?}"
    );
    assert_eq!(
        lifecycle[0].phase(),
        riffdb_types::ServiceAuditPhaseV1::Started
    );
    assert_eq!(lifecycle[0].link(), riffdb_types::ServiceAuditLinkV1::None);
    assert_eq!(lifecycle[1].phase(), phase);
    assert!(
        lifecycle[0].administration_sequence() < lifecycle[1].administration_sequence(),
        "Started precedes the terminal record"
    );
    lifecycle[1].clone()
}

/// Asserts that the request that committed at `sequence` was audited as
/// exactly one `Started` record and one `Succeeded` record linked to that
/// commit. Later replays of the commit link it too, each from its own request.
fn assert_resumed_commit_audit(
    records: &[riffdb_storage_api::StoredServiceAuditRecordV1],
    sequence: u64,
) {
    let linked = records
        .iter()
        .filter(|record| {
            matches!(
                record.link(),
                riffdb_types::ServiceAuditLinkV1::Command { commit_sequence, .. }
                    if commit_sequence.get() == sequence
            )
        })
        .collect::<Vec<_>>();
    let first = linked
        .first()
        .expect("a terminal record links the resumed commit");
    let terminal = assert_one_audit_lifecycle(
        records,
        first.request_id(),
        riffdb_types::ServiceAuditPhaseV1::Succeeded,
    );
    assert_eq!(terminal, **first);
    let requests = linked
        .iter()
        .map(|record| record.request_id())
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        requests.len(),
        linked.len(),
        "each replay is its own request"
    );
}

/// Asserts the durable provenance of a commit that resumed `outcome`'s
/// pending admission.
async fn assert_resumed_provenance(
    operator: &mut riffdb_client_rust::RiffDbClient,
    metadata: &CallMetadata,
    commit: &v1::Commit,
    outcome: &riffdb_storage_api::StoredOutcomeV1,
) -> TestResult<()> {
    let Some(provenance) = trace(operator, metadata, commit.commit_sequence).await? else {
        return Err("the resumed commit's provenance is durably resolvable".into());
    };
    assert_eq!(provenance.commit_sequence, commit.commit_sequence);
    assert_eq!(
        provenance.admission_request_id,
        outcome.admission_request_id().into_bytes().to_vec(),
        "the provenance names the seeded admission"
    );
    assert_eq!(provenance.command_id, commit.command_id);
    assert_eq!(provenance.plan_hash, commit.plan_hash);
    let actor = provenance.actor.ok_or("provenance names its actor")?;
    assert_eq!(actor.principal_id, "pg-primary-agent");
    assert_eq!(actor.actor_kind, v1::ActorKind::Agent as i32);
    Ok(())
}

async fn trace(
    operator: &mut riffdb_client_rust::RiffDbClient,
    metadata: &CallMetadata,
    sequence: u64,
) -> TestResult<Option<v1::Provenance>> {
    let traced = operator
        .trace_provenance(
            v1::TraceProvenanceRequest {
                request_id: riffdb_client_rust::generate_request_id()?
                    .into_bytes()
                    .to_vec(),
                selector: Some(v1::ProvenanceSelection {
                    selection: Some(v1::provenance_selection::Selection::CommitSequence(
                        sequence,
                    )),
                }),
            },
            metadata,
        )
        .await
        .map_err(|error| format!("provenance trace: {error}"))?;
    Ok(match traced.result {
        Some(v1::trace_provenance_response::Result::Found(provenance)) => Some(provenance),
        _ => None,
    })
}

/// Seeds, through the storage API, the durable pending admission that an
/// earlier admission path would have left for exactly the facts of `outcome`.
fn seed_pending_admission(
    ws: &TestWorkspace,
    outcome: &riffdb_storage_api::StoredOutcomeV1,
) -> TestResult<()> {
    use riffdb_storage_api::{
        AdmissionRepository, AdmissionRequestV1, AdmissionResultV1, IdempotencyLookupCandidatesV1,
        PreEvaluationCommitContext, StoredPendingAdmissionV1,
    };
    use riffdb_types::hash_partition_key;

    let ports = open_stopped_database(ws)?;
    let pending = StoredPendingAdmissionV1::new_with_causation(
        outcome.identity().clone(),
        outcome.canonical_input_hash(),
        outcome.admission_request_id(),
        outcome.plan().clone(),
        outcome.logical_time(),
        outcome.actor().clone(),
        outcome.partition_key().clone(),
        outcome.admitted_claims().clone(),
        outcome.causation(),
    )?
    .with_service_values(outcome.service_values().clone())?;
    let context = PreEvaluationCommitContext::new(
        pending.clone(),
        hash_partition_key(pending.partition_key().as_bytes()),
        Vec::new(),
    )?;
    let request = AdmissionRequestV1::new(
        IdempotencyLookupCandidatesV1::new(vec![pending.identity().clone()])?,
        &context,
    )?;
    assert!(matches!(
        AdmissionRepository::admit_or_resolve(&ports, request)?,
        AdmissionResultV1::Created(_)
    ));
    Ok(())
}

/// A durable pending admission under a reaction's token-bound key exists in a
/// store written by an earlier admission path, and ADR-0384's offline
/// conversion carries it forward. The pending admission is seeded, through
/// the storage API, with exactly the facts the server froze for that
/// reaction (taken from the same reaction committed in a copy of the store).
/// After the event is redelivered, the first lease's token is stale: its
/// re-execution reports `OutcomeUnknown` and commits nothing, because a
/// reaction without a live lease is admitted replay-only and never resumes a
/// pending admission. The redelivered lease's token is live and resumes the
/// pending admission, which commits exactly once (ADR-0382 decision 6). The
/// resuming request's own `Started` audit record was never written, so the
/// terminal transaction writes it too (ADR-0382 decision 9); before that
/// rule, the resume stopped the server.
// req: CTX-004, CTX-005, CTX-007
async fn a_stale_reaction_token_never_resumes_a_stored_pending_admission_and_a_live_redelivery_completes_it_once()
-> TestResult<()> {
    let options = ServerOptions {
        commit_profile: CommitProfile::StandardGroup,
        environment: "development",
        authorization_diagnostics: None,
    };
    let ws = TestWorkspace::new("pg-reaction-seeded-pending")?;
    let mut server = ws
        .spawn_server(&options)
        .map_err(|error| format!("riffdbd the first start: {error}"))?;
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
    let consumer = ApplicationEventConsumer::new(
        ApplicationReactiveOperation::new(
            reactive_module_hash,
            "TriageTicket",
            BTreeMap::from([("organization_id".to_owned(), app_uuid(1))]),
        )?,
        "triage-worker",
    )?;
    let (mut direct, metadata) = ws.connect_app_client(&app.role_credential_path).await?;
    let ticket_sequence = seed(&mut direct, &metadata).await?;
    let mut items = direct
        .consume_contextual_subscription(&consumer, CONTEXTUAL_WAIT_NANOS, &metadata)
        .await
        .map_err(|error| format!("contextual pull: {error}"))?
        .items;
    assert_eq!(items.len(), 1);
    let first_lease = items.remove(0);
    let first_token = first_lease
        .available_reactions
        .iter()
        .find(|reaction| reaction.name == "comment")
        .ok_or("the comment reaction is authorized")?
        .clone();
    drop(direct);
    server.shutdown()?;

    // Learn the exact facts the server freezes for this reaction by
    // committing it in the store, then put the store back as it was.
    let saved = ws.root().join("before-reaction");
    copy_database_state(&ws, &saved)?;
    let mut server = ws
        .spawn_server(&options)
        .map_err(|error| format!("riffdbd the start on the copy: {error}"))?;
    let (mut direct, metadata) = ws.connect_app_client(&app.role_credential_path).await?;
    let committed = direct
        .execute_contextual_reaction(
            &consumer,
            &first_token,
            comment_command("learn-the-frozen-facts")?,
            &metadata,
        )
        .await
        .map_err(|error| format!("reaction in the copy: {error}"))?;
    let learned_sequence = committed
        .commit_sequence
        .ok_or("the reaction is journaled")?;
    drop(direct);
    server.shutdown()?;
    let outcome = read_committed_outcome(&ws, learned_sequence)?;
    assert!(
        outcome.causation().is_some(),
        "a reaction's admission carries its causation"
    );
    restore_database_state(&ws, &saved)?;
    seed_pending_admission(&ws, &outcome)?;

    let mut server = ws
        .spawn_server(&options)
        .map_err(|error| format!("riffdbd the start on the seeded store: {error}"))?;
    let (mut direct, metadata) = ws.connect_app_client(&app.role_credential_path).await?;
    direct
        .negative_acknowledge_contextual_item(&consumer, &first_lease, 0, &metadata)
        .await
        .map_err(|error| format!("negative acknowledgement: {error}"))?;
    let mut redelivered = direct
        .consume_contextual_subscription(&consumer, CONTEXTUAL_WAIT_NANOS, &metadata)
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

    // The stale token never resumes the pending admission.
    let stale = direct
        .execute_contextual_reaction(
            &consumer,
            &first_token,
            comment_command("stale-token")?,
            &metadata,
        )
        .await
        .expect_err("a stale token cannot complete a pending reaction");
    assert!(
        matches!(
            stale,
            ApplicationClientError::Client(ClientError::OutcomeUnknown(_))
        ),
        "a pending reaction under a stale token is unknown, got: {stale:?}"
    );
    let (mut operator, operator_metadata) = connect_auditor(&ws).await?;
    let before = commits(&mut operator, &operator_metadata).await?;
    assert_eq!(
        before.last().map(|last| last.commit_sequence),
        Some(ticket_sequence),
        "the stale token committed nothing"
    );

    // The live redelivery resumes the pending admission and commits once.
    let live_token = second_lease
        .available_reactions
        .iter()
        .find(|reaction| reaction.name == "comment")
        .ok_or("the comment reaction is authorized on redelivery")?
        .clone();
    let completed = direct
        .execute_contextual_reaction(
            &consumer,
            &live_token,
            comment_command("live-redelivery")?,
            &metadata,
        )
        .await
        .map_err(|error| format!("the live redelivery completes the reaction: {error:?}"))?;
    assert!(!completed.replayed, "the pending admission commits now");
    assert_eq!(completed.outcome.as_deref(), Some("Created"));
    let comment_sequence = completed
        .commit_sequence
        .ok_or("the completed reaction is journaled")?;
    let again = direct
        .execute_contextual_reaction(
            &consumer,
            &live_token,
            comment_command("live-redelivery-again")?,
            &metadata,
        )
        .await
        .map_err(|error| format!("a repeat replays: {error}"))?;
    assert!(again.replayed);
    assert_eq!(again.commit_sequence, Some(comment_sequence));
    direct
        .acknowledge_contextual_item(&consumer, &second_lease, &metadata)
        .await
        .map_err(|error| format!("acknowledgement: {error}"))?;

    let all = commits(&mut operator, &operator_metadata).await?;
    let reaction_commits = all
        .iter()
        .filter(|commit| commit.command_id == first_token.command_id)
        .collect::<Vec<_>>();
    assert_eq!(
        reaction_commits.len(),
        1,
        "the reaction committed exactly once"
    );
    assert_eq!(reaction_commits[0].commit_sequence, comment_sequence);
    assert_eq!(
        reaction_commits[0].admission_request_id,
        outcome.admission_request_id().into_bytes().to_vec(),
        "the commit resumed the seeded pending admission"
    );
    assert_resumed_provenance(
        &mut operator,
        &operator_metadata,
        reaction_commits[0],
        &outcome,
    )
    .await?;
    drop(direct);
    drop(operator);
    server.shutdown()?;
    assert_resumed_commit_audit(&service_audit_records(&ws)?, comment_sequence);
    Ok(())
}

fn create_user(key: &str, user: u32, email: &str) -> TestResult<ApplicationCommand> {
    command(
        "CreateUser",
        vec![
            ("idempotency_key", text(key)),
            ("organization_id", app_uuid(1)),
            ("user_id", app_uuid(user)),
            ("email", text(email)),
            ("display_name", text("Resumed")),
        ],
    )
}

fn is_execution_failure(error: &ApplicationClientError) -> bool {
    matches!(
        error,
        ApplicationClientError::Client(ClientError::Application(error))
            if error.code() == riffdb_client_rust::ApplicationErrorCode::CommandExecutionFailed
    )
}

/// How the resumed command's evaluation ends once the rival has committed.
#[derive(Clone, Copy, Debug)]
enum ResumedEnd {
    /// The rival takes a different email, so the resumed command commits.
    Commits,
    /// The rival takes the same email, so the resumed command fails.
    FailsOnUniqueEmail,
}

/// A stored pending admission resumed by the next request behind a commit the
/// writer has not yet published is evaluated on the writer-private frontier,
/// and the writer transaction's candidate recheck admits it (ADR-0382
/// decision 9). Before that rule, the resume stopped the server.
// req: OUT-001, TXN-010, TXN-042
async fn a_resumed_pending_admission_behind_an_unpublished_commit_completes_once() -> TestResult<()>
{
    resume_behind_an_unpublished_commit(ResumedEnd::Commits).await
}

/// A stored pending admission whose re-execution fails deterministically is
/// terminalized once as an execution failure, and the server keeps serving.
/// The resuming request's `Started` audit record was never written, so the
/// failure transaction writes it with the failure terminal, and the resume
/// runs behind the rival's unpublished commit on the writer-private frontier
/// (ADR-0382 decision 9). Before that rule, the resume stopped the server.
// req: OUT-003, TXN-010, TXN-042
async fn a_resumed_pending_admission_whose_reexecution_fails_records_one_execution_failure()
-> TestResult<()> {
    resume_behind_an_unpublished_commit(ResumedEnd::FailsOnUniqueEmail).await
}

/// Seeds a pending `CreateUser` admission, commits a rival user, and resumes
/// the pending admission with the next request.
async fn resume_behind_an_unpublished_commit(end: ResumedEnd) -> TestResult<()> {
    const RESUMED_EMAIL: &str = "taken@example.com";
    let rival_email = match end {
        ResumedEnd::Commits => "rival@example.com",
        ResumedEnd::FailsOnUniqueEmail => RESUMED_EMAIL,
    };
    let options = ServerOptions {
        commit_profile: CommitProfile::StandardGroup,
        environment: "development",
        authorization_diagnostics: None,
    };
    let ws = TestWorkspace::new(match end {
        ResumedEnd::Commits => "pg-seeded-pending-commit",
        ResumedEnd::FailsOnUniqueEmail => "pg-seeded-pending-failure",
    })?;
    let mut server = ws
        .spawn_server(&options)
        .map_err(|error| format!("riffdbd the first start: {error}"))?;
    ws.bootstrap_operator()?;
    ws.write_ticketdesk_reaction_application(REACTION_ROLE, "development")?;
    let app = ws.lock_and_deploy_written(REACTION_ROLE)?;
    let (mut direct, metadata) = ws.connect_app_client(&app.role_credential_path).await?;
    seed(&mut direct, &metadata).await?;
    drop(direct);
    server.shutdown()?;

    // Learn the exact facts the server freezes for the command by committing
    // it in the store, then put the store back as it was.
    let saved = ws.root().join("before-command");
    copy_database_state(&ws, &saved)?;
    let mut server = ws
        .spawn_server(&options)
        .map_err(|error| format!("riffdbd the start on the copy: {error}"))?;
    let (mut direct, metadata) = ws.connect_app_client(&app.role_credential_path).await?;
    let learned = direct
        .execute_command(
            create_user("resumed-user", 6, RESUMED_EMAIL)?,
            AttemptBudget::new(1).ok_or("budget")?,
            &metadata,
        )
        .await
        .map_err(|error| format!("command in the copy: {error}"))?;
    let learned_sequence = learned.commit_sequence.ok_or("the command is journaled")?;
    drop(direct);
    server.shutdown()?;
    let outcome = read_committed_outcome(&ws, learned_sequence)?;
    restore_database_state(&ws, &saved)?;
    seed_pending_admission(&ws, &outcome)?;

    let mut server = ws
        .spawn_server(&options)
        .map_err(|error| format!("riffdbd the start on the seeded store: {error}"))?;
    let (mut direct, metadata) = ws.connect_app_client(&app.role_credential_path).await?;
    let rival = direct
        .execute_command(
            create_user("rival-user", 7, rival_email)?,
            AttemptBudget::new(1).ok_or("budget")?,
            &metadata,
        )
        .await
        .map_err(|error| format!("the rival user: {error}"))?;
    let rival_sequence = rival.commit_sequence.ok_or("the rival is journaled")?;

    let resumed = direct
        .execute_command(
            create_user("resumed-user", 6, RESUMED_EMAIL)?,
            AttemptBudget::new(1).ok_or("budget")?,
            &metadata,
        )
        .await;
    let repeated = direct
        .execute_command(
            create_user("resumed-user", 6, RESUMED_EMAIL)?,
            AttemptBudget::new(1).ok_or("budget")?,
            &metadata,
        )
        .await;
    let resumed_sequence = match end {
        ResumedEnd::Commits => {
            let resumed =
                resumed.map_err(|error| format!("the resumed command commits: {error:?}"))?;
            assert!(!resumed.replayed, "the pending admission commits now");
            assert_eq!(resumed.outcome.as_deref(), Some("Created"));
            assert_eq!(resumed.commit_sequence, Some(rival_sequence + 1));
            let repeated = repeated.map_err(|error| format!("a repeat replays: {error:?}"))?;
            assert!(repeated.replayed);
            assert_eq!(repeated.commit_sequence, resumed.commit_sequence);
            resumed.commit_sequence
        }
        ResumedEnd::FailsOnUniqueEmail => {
            let failed = resumed.expect_err("the resumed command conflicts with the rival");
            assert!(
                is_execution_failure(&failed),
                "the resumed pending admission fails as an execution failure, got: {failed:?}"
            );
            let replayed = repeated.expect_err("the stored execution failure replays");
            assert!(
                is_execution_failure(&replayed),
                "the stored execution failure replays, got: {replayed:?}"
            );
            None
        }
    };

    // The server kept serving.
    let after = direct
        .execute_command(
            create_user("after-resume", 8, "after@example.com")?,
            AttemptBudget::new(1).ok_or("budget")?,
            &metadata,
        )
        .await
        .map_err(|error| format!("a later command: {error}"))?;
    assert_eq!(
        after.commit_sequence,
        Some(resumed_sequence.unwrap_or(rival_sequence) + 1)
    );
    let (mut operator, operator_metadata) = connect_auditor(&ws).await?;
    let seeded = outcome.admission_request_id().into_bytes().to_vec();
    let all = commits(&mut operator, &operator_metadata).await?;
    let resumed_commits = all
        .iter()
        .filter(|commit| commit.admission_request_id == seeded)
        .collect::<Vec<_>>();
    assert_eq!(
        resumed_commits
            .iter()
            .map(|commit| commit.commit_sequence)
            .collect::<Vec<_>>(),
        resumed_sequence.into_iter().collect::<Vec<_>>(),
        "the seeded pending admission commits exactly once, or not at all on failure"
    );
    match end {
        ResumedEnd::Commits => {
            assert_resumed_provenance(
                &mut operator,
                &operator_metadata,
                resumed_commits[0],
                &outcome,
            )
            .await?;
        }
        ResumedEnd::FailsOnUniqueEmail => {
            for commit in &all {
                let provenance = trace(&mut operator, &operator_metadata, commit.commit_sequence)
                    .await?
                    .ok_or("every commit has provenance")?;
                assert_ne!(
                    provenance.admission_request_id, seeded,
                    "no provenance names the failed seeded admission"
                );
            }
        }
    }
    drop(direct);
    drop(operator);
    server.shutdown()?;

    let audit = service_audit_records(&ws)?;
    match resumed_sequence {
        Some(sequence) => assert_resumed_commit_audit(&audit, sequence),
        None => {
            // The resuming request's failure is the first failed command
            // after the rival's commit; its replay comes later.
            let rival_terminal = audit
                .iter()
                .find(|record| {
                    matches!(
                        record.link(),
                        riffdb_types::ServiceAuditLinkV1::Command { commit_sequence, .. }
                            if commit_sequence.get() == rival_sequence
                    )
                })
                .ok_or("the rival's terminal audit record")?;
            let failed = audit
                .iter()
                .find(|record| {
                    record.administration_sequence() > rival_terminal.administration_sequence()
                        && record.operation() == riffdb_types::ServiceOperationV1::ExecuteCommand
                        && record.phase() == riffdb_types::ServiceAuditPhaseV1::Failed
                })
                .ok_or("the resumed command's failure is audited")?;
            let terminal = assert_one_audit_lifecycle(
                &audit,
                failed.request_id(),
                riffdb_types::ServiceAuditPhaseV1::Failed,
            );
            assert_eq!(terminal.link(), riffdb_types::ServiceAuditLinkV1::None);
            let ports = open_stopped_database(&ws)?;
            assert!(
                riffdb_storage_api::AuthoritativePointReader::read_stored_outcome(
                    &ports,
                    outcome.identity()
                )?
                .is_none(),
                "the failed seeded admission stores no outcome"
            );
        }
    }
    Ok(())
}
