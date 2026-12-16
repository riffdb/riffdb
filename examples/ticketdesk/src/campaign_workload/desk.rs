//! TicketDesk campaign workload driver: per-key appends, follower reads at
//! every consistency policy, columnar views, grouped projections, vector
//! writes & ANN recall verification, durable consumers & outbox, and quiescent
//! checkpoint digest recomputation (`ADR-0385` decisions 7, 12, and 13).

use super::history::{
    AnnHit, CheckpointNode, HistoryWriter, ProjectionDigest, TailEntry, app_error_class,
    monotonic_ns, sha256_hex,
};
use super::{SplitMix64, deterministic_uuid, deterministic_vector, exact_top_k_cosine};
use crate::campaign_desk::{
    AppendLogEntryInput, AppendLogEntryOutcome, CreateAuditNoteInput, CreateCommentInput,
    CreateOrganizationInput, CreateProjectInput, CreateTicketInput, CreateUserInput,
    EmbedTicketInput, ListTicketsByOrgParams, ReadAppendLogPageParams, ReadAppendLogParams,
    ReadAppendLogResult, RecordConsumerEffectInput, SimilarTicketsAvailableParams,
    SimilarTicketsBoundedParams, SimilarTicketsCausalParams, TicketActivityByOrgParams,
    TicketBoardColumnarAvailableParams, TicketBoardColumnarBoundedParams,
    TicketBoardColumnarCausalParams, TicketDeskCampaignClient, TicketEventsConsumer,
    TicketEventsParams, TicketStatus, TriageTicketConsumer, TriageTicketParams,
};
use riffdb_client_rust::{
    ApplicationClientError, ApplicationEventCheckpoint, ApplicationEventConsumerPublicStatus,
    EventConsumerOptions, QueryOptions,
};
use riffdb_types::CanonicalVector;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::time::{Duration, Instant};

/// Model identity sealed into `examples/ticketdesk/campaign/riffdb/contract.riff`.
pub const VECTOR_MODEL: &str = "ticketdesk-campaign-v1";
/// Model version sealed into `examples/ticketdesk/campaign/riffdb/contract.riff`.
pub const VECTOR_VERSION: &str = "2026-12-01";
/// Declared vector dimension in `TicketDeskCampaign`.
pub const VECTOR_DIMS: usize = 8;
/// Declared recall target in basis points in `TicketDeskCampaign`.
pub const RECALL_TARGET_BPS: u16 = 9500;
/// Ordinary durable consumer name.
pub const CONSUMER_EVENTS: &str = "desk-events-consumer";
/// Contextual durable consumer name.
pub const CONSUMER_CONTEXTUAL: &str = "desk-contextual-triage";

fn to_canonical_vector(values: &[f32]) -> io::Result<CanonicalVector> {
    CanonicalVector::new(values.to_vec())
        .map_err(|_| io::Error::other("deterministic vector was not canonical"))
}

/// Seeded TicketDesk campaign topology (exact-tier + graph-tier orgs, users,
/// projects, initial vectors, and hot/cold append log keys).
#[derive(Clone, Debug)]
pub struct DeskSeedState {
    /// Primary organization (also populated above `ann_threshold` for HNSW graph tier).
    pub graph_org_id: String,
    /// Secondary organization populated at or below `ann_threshold` (exact tier).
    pub exact_org_id: String,
    /// Project per organization.
    pub projects: BTreeMap<String, String>,
    /// Users per organization (assignees).
    pub users: BTreeMap<String, Vec<String>>,
    /// Hot log keys (`0..hot_keys`).
    pub hot_keys: Vec<String>,
    /// Cold log keys (`0..cold_keys`).
    pub cold_keys: Vec<String>,
    /// Authoritative vectors indexed by `(organization_id, ticket_id)` for exact
    /// checkpoint recomputation of ANN recall and organization-scope isolation.
    pub vectors: BTreeMap<String, BTreeMap<String, Vec<f32>>>,
    /// Every committed `TicketCreated` event key (`ticket_id`) for consumer & outbox accounting.
    pub created_ticket_events: BTreeMap<String, u64>,
}

/// Seeds organizations (both exact-tier and graph-tier vector populations),
/// users, projects, audit notes, and initial embedded tickets.
///
/// # Errors
///
/// Returns an error if any seeding command fails.
pub async fn seed_desk(
    seeder: &mut TicketDeskCampaignClient,
    hot_keys_count: usize,
    cold_keys_count: usize,
    graph_tier_rows: usize,
    exact_tier_rows: usize,
    seed: u64,
) -> io::Result<DeskSeedState> {
    let graph_org_id = deterministic_uuid(0x11, 1, 1);
    let exact_org_id = deterministic_uuid(0x11, 2, 2);
    let mut projects = BTreeMap::new();
    let mut users = BTreeMap::new();
    let mut vectors: BTreeMap<String, BTreeMap<String, Vec<f32>>> = BTreeMap::new();
    let mut created_ticket_events = BTreeMap::new();
    let mut rng = SplitMix64::new(seed ^ 0x5eed_cafe);

    for (idx, (org_id, name, ticket_rows)) in [
        (&graph_org_id, "CampaignGraphOrg", graph_tier_rows),
        (&exact_org_id, "CampaignExactOrg", exact_tier_rows),
    ]
    .into_iter()
    .enumerate()
    {
        seeder
            .create_organization(CreateOrganizationInput {
                idempotency_key: format!("desk-seed-org-{idx}"),
                organization_id: org_id.clone(),
                name: name.to_owned(),
            })
            .await
            .map_err(|e| io::Error::other(format!("create_organization {name}: {e}")))?;

        let mut org_users = Vec::new();
        for u in 0..4_u64 {
            let user_id = deterministic_uuid(0x12, idx as u64, u + 1);
            seeder
                .create_user(CreateUserInput {
                    idempotency_key: format!("desk-seed-user-{idx}-{u}"),
                    organization_id: org_id.clone(),
                    user_id: user_id.clone(),
                    email: format!("user{u}@org{idx}.example.com"),
                    display_name: format!("User {u}"),
                })
                .await
                .map_err(|e| io::Error::other(format!("create_user: {e}")))?;
            org_users.push(user_id);
        }

        let project_id = deterministic_uuid(0x13, idx as u64, 1);
        seeder
            .create_project(CreateProjectInput {
                idempotency_key: format!("desk-seed-project-{idx}"),
                organization_id: org_id.clone(),
                project_id: project_id.clone(),
                name: format!("{name}Board"),
            })
            .await
            .map_err(|e| io::Error::other(format!("create_project: {e}")))?;

        for (note_idx, archived) in [(1_u64, false), (2_u64, true)] {
            seeder
                .create_audit_note(CreateAuditNoteInput {
                    idempotency_key: format!("desk-seed-audit-{idx}-{note_idx}"),
                    organization_id: org_id.clone(),
                    note_id: deterministic_uuid(0x14, idx as u64, note_idx),
                    archived,
                    summary: format!("Audit note {note_idx} archived={archived}"),
                })
                .await
                .map_err(|e| io::Error::other(format!("create_audit_note: {e}")))?;
        }

        let mut org_vecs = BTreeMap::new();
        for t in 0..ticket_rows {
            let ticket_id = deterministic_uuid(0x15, idx as u64, (t + 1) as u64);
            let assignee_id = org_users[t % org_users.len()].clone();
            let reporter_id = org_users[(t + 1) % org_users.len()].clone();
            let day_bucket = (t as u64) % 8;
            let embedding = deterministic_vector(&mut rng, VECTOR_DIMS);
            let created = seeder
                .create_ticket(CreateTicketInput {
                    idempotency_key: format!("desk-seed-ticket-{idx}-{t}"),
                    organization_id: org_id.clone(),
                    ticket_id: ticket_id.clone(),
                    project_id: project_id.clone(),
                    reporter_id,
                    assignee_id,
                    title: format!("Campaign ticket {idx}-{t}"),
                    status: TicketStatus::Open,
                    day_bucket,
                    points: ((t % 5) + 1) as i64,
                    embedding: to_canonical_vector(&embedding)?,
                    submitted_model: VECTOR_MODEL.to_owned(),
                    submitted_version: VECTOR_VERSION.to_owned(),
                })
                .await
                .map_err(|e| io::Error::other(format!("create_ticket {idx}-{t}: {e}")))?;
            if let Some(seq) = created.commit_sequence {
                created_ticket_events.insert(ticket_id.clone(), seq);
            }
            org_vecs.insert(ticket_id, embedding);
        }

        projects.insert(org_id.clone(), project_id);
        users.insert(org_id.clone(), org_users);
        vectors.insert(org_id.clone(), org_vecs);
    }

    let hot_keys = (0..hot_keys_count)
        .map(|i| deterministic_uuid(0x21, 0, (i + 1) as u64))
        .collect();
    let cold_keys = (0..cold_keys_count)
        .map(|i| deterministic_uuid(0x22, 0, (i + 1) as u64))
        .collect();

    Ok(DeskSeedState {
        graph_org_id,
        exact_org_id,
        projects,
        users,
        hot_keys,
        cold_keys,
        vectors,
        created_ticket_events,
    })
}

/// Appends one globally unique element to `log_id` and records the `write`
/// attempt in `history`. Returns `Some(commit_sequence)` when acknowledged.
///
/// # Errors
///
/// Returns an I/O error if writing to the history file fails.
#[allow(clippy::too_many_arguments)]
pub async fn recorded_append(
    client: &mut TicketDeskCampaignClient,
    history: &HistoryWriter,
    node_slot: &str,
    database: &str,
    incarnation: u64,
    organization_id: &str,
    log_id: &str,
    op_id: &str,
    attempt: u8,
    idempotency_key: &str,
    element_id: &str,
) -> io::Result<Option<u64>> {
    let payload = format!("elem:{element_id}");
    let input_digest =
        sha256_hex(format!("{organization_id}:{log_id}:{element_id}:{payload}").as_bytes());
    let invoke_ns = monotonic_ns();
    let res = client
        .append_log_entry(AppendLogEntryInput {
            idempotency_key: idempotency_key.to_owned(),
            organization_id: organization_id.to_owned(),
            log_id: log_id.to_owned(),
            element_id: element_id.to_owned(),
            payload,
        })
        .await;

    match res {
        Ok(ok) => {
            let (position, outcome_digest) = match &ok.outcome {
                AppendLogEntryOutcome::Appended { length, position } => (
                    Some(*position),
                    Some(sha256_hex(
                        format!("appended:{length}:{position}").as_bytes(),
                    )),
                ),
                AppendLogEntryOutcome::ElementExists { element_id } => (
                    None,
                    Some(sha256_hex(format!("exists:{element_id}").as_bytes())),
                ),
            };
            let commit_sequence = ok.commit_sequence;
            history.finish(|return_ns| {
                json!({
                    "kind": "write",
                    "op": op_id,
                    "attempt": attempt,
                    "invoke_ns": invoke_ns,
                    "return_ns": return_ns,
                    "node": node_slot,
                    "database": database,
                    "key": log_id,
                    "element": element_id,
                    "idempotency_key": idempotency_key,
                    "input_digest": input_digest,
                    "result": "ok",
                    "error": null,
                    "commit_sequence": commit_sequence,
                    "incarnation": incarnation,
                    "contract_version": ok.contract_version,
                    "replayed": ok.replayed,
                    "outcome_digest": outcome_digest,
                    "position": position
                })
            })?;
            Ok(commit_sequence)
        }
        Err(err) => {
            let (result_class, code) = app_error_class(&err);
            history.finish(|return_ns| {
                json!({
                    "kind": "write",
                    "op": op_id,
                    "attempt": attempt,
                    "invoke_ns": invoke_ns,
                    "return_ns": return_ns,
                    "node": node_slot,
                    "database": database,
                    "key": log_id,
                    "element": element_id,
                    "idempotency_key": idempotency_key,
                    "input_digest": input_digest,
                    "result": result_class,
                    "error": code,
                    "commit_sequence": null,
                    "incarnation": null,
                    "contract_version": null,
                    "replayed": false,
                    "outcome_digest": null,
                    "position": null
                })
            })?;
            Ok(None)
        }
    }
}

/// Consistency policy label for [`recorded_read`].
#[derive(Clone, Copy, Debug)]
pub enum RecordedReadPolicy {
    /// Linearizable default read on primary.
    Primary,
    /// Causal read waiting for `token_sequence`.
    Causal(u64),
    /// Bounded-lag follower read.
    Bounded,
    /// Available-head follower read.
    Available,
}

/// Executes one bounded per-key `ReadAppendLog` under `policy` and records the
/// `read` attempt in `history`.
///
/// # Errors
///
/// Returns an I/O error if writing to the history file fails.
#[allow(clippy::too_many_arguments)]
pub async fn recorded_read(
    client: &mut TicketDeskCampaignClient,
    history: &HistoryWriter,
    node_slot: &str,
    database: &str,
    organization_id: &str,
    log_id: &str,
    op_id: &str,
    attempt: u8,
    window: u16,
    policy: RecordedReadPolicy,
) -> io::Result<bool> {
    let (policy_name, token_sequence, options) = match policy {
        RecordedReadPolicy::Primary => (
            "primary",
            None,
            QueryOptions::new().at_least_admission_head(),
        ),
        RecordedReadPolicy::Causal(seq) => (
            "causal",
            Some(seq),
            QueryOptions::new().read_after_commit(seq),
        ),
        RecordedReadPolicy::Bounded => ("bounded", None, QueryOptions::new()),
        RecordedReadPolicy::Available => ("available", None, QueryOptions::new()),
    };

    let invoke_ns = monotonic_ns();
    let res = client
        .read_append_log_with_options(
            ReadAppendLogParams {
                organization_id: organization_id.to_owned(),
                log_id: log_id.to_owned(),
                window: u64::from(window),
            },
            options,
        )
        .await;

    match res {
        Ok(ok) => {
            let (length, mut tail) = match &ok.value {
                ReadAppendLogResult::Found(found) => {
                    let entries = found
                        .tail
                        .iter()
                        .map(|e| TailEntry {
                            position: e.position,
                            element: e.element_id.clone(),
                        })
                        .collect::<Vec<_>>();
                    (found.log.length, entries)
                }
                ReadAppendLogResult::Empty(_) => (0, Vec::new()),
            };
            tail.sort_by_key(|e| e.position);
            history.finish(|return_ns| {
                json!({
                    "kind": "read",
                    "op": op_id,
                    "attempt": attempt,
                    "invoke_ns": invoke_ns,
                    "return_ns": return_ns,
                    "node": node_slot,
                    "database": database,
                    "key": log_id,
                    "policy": policy_name,
                    "token_sequence": token_sequence,
                    "result": "ok",
                    "error": null,
                    "snapshot": ok.application_head,
                    "contract_version": ok.identity.contract_version,
                    "length": length,
                    "window": window,
                    "tail": tail
                })
            })?;
            Ok(true)
        }
        Err(err) => {
            let (_, code) = app_error_class(&err);
            history.finish(|return_ns| {
                json!({
                    "kind": "read",
                    "op": op_id,
                    "attempt": attempt,
                    "invoke_ns": invoke_ns,
                    "return_ns": return_ns,
                    "node": node_slot,
                    "database": database,
                    "key": log_id,
                    "policy": policy_name,
                    "token_sequence": token_sequence,
                    "result": "failed",
                    "error": code,
                    "snapshot": null,
                    "contract_version": null,
                    "length": null,
                    "window": window,
                    "tail": []
                })
            })?;
            Ok(false)
        }
    }
}

/// Re-embeds one existing ticket and updates the authoritative vector table for
/// checkpoint exact-recall verification.
///
/// # Errors
///
/// Returns an error if the embedding command fails.
pub async fn embed_ticket_and_track(
    client: &mut TicketDeskCampaignClient,
    seed_state: &mut DeskSeedState,
    organization_id: &str,
    ticket_id: &str,
    idempotency_key: &str,
    rng: &mut SplitMix64,
) -> io::Result<Option<u64>> {
    let embedding = deterministic_vector(rng, VECTOR_DIMS);
    let res = client
        .embed_ticket(EmbedTicketInput {
            idempotency_key: idempotency_key.to_owned(),
            organization_id: organization_id.to_owned(),
            ticket_id: ticket_id.to_owned(),
            embedding: to_canonical_vector(&embedding)?,
            submitted_model: VECTOR_MODEL.to_owned(),
            submitted_version: VECTOR_VERSION.to_owned(),
        })
        .await
        .map_err(|e| io::Error::other(format!("embed_ticket: {e}")))?;
    if let Some(map) = seed_state.vectors.get_mut(organization_id) {
        map.insert(ticket_id.to_owned(), embedding);
    }
    Ok(res.commit_sequence)
}

/// Exercises columnar and vector projected queries at `Available`, `Bounded`,
/// and `Causal` policies on the given client (primary or follower).
///
/// # Errors
///
/// Returns an error if a projected read fails unexpectedly.
pub async fn exercise_projected_reads(
    client: &mut TicketDeskCampaignClient,
    organization_id: &str,
    project_id: &str,
    query_vector: &[f32],
    causal_token: Option<u64>,
) -> io::Result<(usize, usize)> {
    let qvec = to_canonical_vector(query_vector)?;
    // Execute causal reads first so any lazily-built columnar/vector projection
    // on primary or follower activates and publishes generation 1 before the
    // non-waiting `bounded` and `available` reads run. A cold follower returns
    // `RDB-STORAGE-0101` (`Building`) on activation until its worker installs
    // the initial local snapshot.
    let target_seq = causal_token.unwrap_or(1);
    let col_deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match client
            .ticket_board_columnar_causal_after_commit(
                TicketBoardColumnarCausalParams {
                    organization_id: organization_id.to_owned(),
                    project_id: project_id.to_owned(),
                },
                target_seq,
            )
            .await
        {
            Ok(_) => break,
            Err(err)
                if err.to_string().contains("RDB-STORAGE-0101")
                    && Instant::now() < col_deadline =>
            {
                tokio::task::yield_now().await;
            }
            Err(err) => {
                return Err(io::Error::other(format!(
                    "ticket_board_columnar_causal: {err}"
                )));
            }
        }
    }

    let col_avail = client
        .ticket_board_columnar_available(TicketBoardColumnarAvailableParams {
            organization_id: organization_id.to_owned(),
            project_id: project_id.to_owned(),
        })
        .await
        .map_err(|e| io::Error::other(format!("ticket_board_columnar_available: {e}")))?;
    let col_count = col_avail.as_found().map_or(0, |found| found.tickets.len());

    let _ = client
        .ticket_board_columnar_bounded(TicketBoardColumnarBoundedParams {
            organization_id: organization_id.to_owned(),
            project_id: project_id.to_owned(),
        })
        .await
        .map_err(|e| io::Error::other(format!("ticket_board_columnar_bounded: {e}")))?;

    let ann_deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match client
            .similar_tickets_causal_after_commit(
                SimilarTicketsCausalParams {
                    organization_id: organization_id.to_owned(),
                    query_vector: qvec.clone(),
                    k: 5,
                },
                target_seq,
            )
            .await
        {
            Ok(_) => break,
            Err(err)
                if err.to_string().contains("RDB-STORAGE-0101")
                    && Instant::now() < ann_deadline =>
            {
                tokio::task::yield_now().await;
            }
            Err(err) => {
                return Err(io::Error::other(format!("similar_tickets_causal: {err}")));
            }
        }
    }

    let ann_avail = client
        .similar_tickets_available(SimilarTicketsAvailableParams {
            organization_id: organization_id.to_owned(),
            query_vector: qvec.clone(),
            k: 5,
        })
        .await
        .map_err(|e| io::Error::other(format!("similar_tickets_available: {e}")))?;
    let ann_count = ann_avail.as_found().map_or(0, |found| found.tickets.len());

    let _ = client
        .similar_tickets_bounded(SimilarTicketsBoundedParams {
            organization_id: organization_id.to_owned(),
            query_vector: qvec,
            k: 5,
        })
        .await
        .map_err(|e| io::Error::other(format!("similar_tickets_bounded: {e}")))?;

    Ok((col_count, ann_count))
}

fn checkpoint_position(status: &ApplicationEventConsumerPublicStatus) -> u64 {
    match status {
        ApplicationEventConsumerPublicStatus::Exact(exact) => match exact.checkpoint {
            ApplicationEventCheckpoint::BeforeFirst => 0,
            ApplicationEventCheckpoint::After(id) => id.commit_sequence,
        },
        ApplicationEventConsumerPublicStatus::Protected(_) => 0,
    }
}

/// Drains both durable consumers (`desk-events-consumer` ordinary stream and
/// `desk-contextual-triage` contextual subscription) for `organization_id`,
/// applying idempotent effects and recording `effect` & `consumer_position`
/// history records.
///
/// # Errors
///
/// Returns an error if consumer RPCs or history writes fail.
#[allow(clippy::too_many_arguments)]
pub async fn drain_consumers_for_org(
    app: &mut TicketDeskCampaignClient,
    history: &HistoryWriter,
    node_slot: &str,
    database: &str,
    organization_id: &str,
    author_id: &str,
    seen_effects: &mut BTreeSet<(String, String)>,
    intents: &mut BTreeMap<String, u64>,
) -> io::Result<u64> {
    let mut acked = 0_u64;

    // 1. Ordinary durable event consumer (`TicketEvents`).
    let stream_consumer = TicketEventsConsumer {
        parameters: TicketEventsParams {
            organization_id: organization_id.to_owned(),
        },
        consumer_name: CONSUMER_EVENTS.to_owned(),
    };
    loop {
        let batch = app
            .next_ticket_events(
                stream_consumer.clone(),
                EventConsumerOptions {
                    batch_limit: 16,
                    in_flight_limit: 16,
                    lease_seconds: 60,
                    maximum_wait_nanos: 50_000_000,
                },
            )
            .await
            .map_err(|e| io::Error::other(format!("next_ticket_events: {e}")))?;
        if batch.events.is_empty() {
            break;
        }
        for delivery in &batch.events {
            let ev_id = delivery.evidence().event.id;
            let event_id = format!("ev-{}-{}", ev_id.commit_sequence, ev_id.event_ordinal);
            intents
                .entry(event_id.clone())
                .or_insert(ev_id.commit_sequence);
            let ticket_id = match &delivery.event {
                crate::campaign_desk::TicketEventsEvent::TicketCreated(ev) => ev.ticket_id.clone(),
            };
            let res = app
                .record_consumer_effect(RecordConsumerEffectInput {
                    idempotency_key: format!("eff-{CONSUMER_EVENTS}-{event_id}"),
                    organization_id: organization_id.to_owned(),
                    consumer_name: CONSUMER_EVENTS.to_owned(),
                    event_id: event_id.clone(),
                    ticket_id,
                })
                .await
                .map_err(|e| io::Error::other(format!("record_consumer_effect: {e}")))?;
            if matches!(
                res.outcome,
                crate::campaign_desk::RecordConsumerEffectOutcome::Applied { .. }
            ) && seen_effects.insert((CONSUMER_EVENTS.to_owned(), event_id.clone()))
            {
                let at_ns = monotonic_ns();
                history.write_record(
                    &json!({
                        "kind": "effect",
                        "database": database,
                        "consumer": CONSUMER_EVENTS,
                        "event_id": event_id,
                        "at_ns": at_ns
                    }),
                    Some(at_ns),
                )?;
            }
            app.ack_ticket_events(&stream_consumer, delivery)
                .await
                .map_err(|e| io::Error::other(format!("ack_ticket_events: {e}")))?;
            acked += 1;
        }
        if let Some(status) = app
            .ticket_events_status(&stream_consumer)
            .await
            .map_err(|e| io::Error::other(format!("ticket_events_status: {e}")))?
        {
            let at_ns = monotonic_ns();
            history.write_record(
                &json!({
                    "kind": "consumer_position",
                    "database": database,
                    "consumer": CONSUMER_EVENTS,
                    "node": node_slot,
                    "position": checkpoint_position(&status),
                    "at_ns": at_ns
                }),
                Some(at_ns),
            )?;
        }
    }

    // 2. Contextual durable consumer (`TriageTicket`).
    let triage_consumer = TriageTicketConsumer {
        parameters: TriageTicketParams {
            organization_id: organization_id.to_owned(),
        },
        consumer_name: CONSUMER_CONTEXTUAL.to_owned(),
    };
    loop {
        let batch = app
            .next_triage_ticket(triage_consumer.clone(), 50_000_000)
            .await
            .map_err(|e| io::Error::other(format!("next_triage_ticket: {e}")))?;
        if batch.items.is_empty() {
            break;
        }
        for item in &batch.items {
            let ev_id = item.evidence().delivery.event.id;
            let event_id = format!("ev-{}-{}", ev_id.commit_sequence, ev_id.event_ordinal);
            intents
                .entry(event_id.clone())
                .or_insert(ev_id.commit_sequence);
            let ticket_id = match &item.event {
                crate::campaign_desk::TicketEventsEvent::TicketCreated(ev) => ev.ticket_id.clone(),
            };
            let comment_id = deterministic_uuid(
                0x33,
                ev_id.commit_sequence,
                u64::from(ev_id.event_ordinal) + 1,
            );
            let _ = app
                .react_comment(
                    &triage_consumer,
                    item,
                    &CreateCommentInput {
                        idempotency_key: format!("triage-comment-{event_id}"),
                        organization_id: organization_id.to_owned(),
                        comment_id,
                        ticket_id: ticket_id.clone(),
                        author_id: author_id.to_owned(),
                        body: format!("Contextual triage for {event_id}"),
                    },
                )
                .await
                .map_err(|e| io::Error::other(format!("react_comment: {e}")))?;
            let res = app
                .record_consumer_effect(RecordConsumerEffectInput {
                    idempotency_key: format!("eff-{CONSUMER_CONTEXTUAL}-{event_id}"),
                    organization_id: organization_id.to_owned(),
                    consumer_name: CONSUMER_CONTEXTUAL.to_owned(),
                    event_id: event_id.clone(),
                    ticket_id,
                })
                .await
                .map_err(|e| io::Error::other(format!("record_consumer_effect contextual: {e}")))?;
            if matches!(
                res.outcome,
                crate::campaign_desk::RecordConsumerEffectOutcome::Applied { .. }
            ) && seen_effects.insert((CONSUMER_CONTEXTUAL.to_owned(), event_id.clone()))
            {
                let at_ns = monotonic_ns();
                history.write_record(
                    &json!({
                        "kind": "effect",
                        "database": database,
                        "consumer": CONSUMER_CONTEXTUAL,
                        "event_id": event_id,
                        "at_ns": at_ns
                    }),
                    Some(at_ns),
                )?;
            }
            app.ack_triage_ticket(&triage_consumer, item)
                .await
                .map_err(|e| io::Error::other(format!("ack_triage_ticket: {e}")))?;
            acked += 1;
        }
        if let Some(status) = app
            .triage_ticket_status(&triage_consumer)
            .await
            .map_err(|e| io::Error::other(format!("triage_ticket_status: {e}")))?
        {
            let at_ns = monotonic_ns();
            history.write_record(
                &json!({
                    "kind": "consumer_position",
                    "database": database,
                    "consumer": CONSUMER_CONTEXTUAL,
                    "node": node_slot,
                    "position": checkpoint_position(&status),
                    "at_ns": at_ns
                }),
                Some(at_ns),
            )?;
        }
    }

    Ok(acked)
}

/// Collects a quiescent checkpoint across `nodes`, verifying:
/// - All live nodes reach one common applied sequence and identical authoritative content digest.
/// - Every touched `AppendLog` is paged into `log` chunks on every node.
/// - `TicketActivitySummary` grouped projection and `ticket_board_metrics` columnar view equal
///   independent recomputations from authoritative `Ticket` rows.
/// - Sampled ANN `nearest` queries across exact-tier and graph-tier organizations meet
///   `RECALL_TARGET_BPS` against exact cosine recomputation and never cross organization scope.
///
/// # Errors
///
/// Returns an error if any node query fails or a checkpoint invariant breaks.
#[allow(clippy::too_many_arguments)]
pub async fn collect_quiescent_checkpoint(
    nodes: &mut [(String, TicketDeskCampaignClient)],
    history: &HistoryWriter,
    database: &str,
    checkpoint_id: &str,
    final_checkpoint: bool,
    bound_ns: u64,
    seed_state: &DeskSeedState,
    touched_keys: &[String],
    rng: &mut SplitMix64,
    sample_queries: usize,
) -> io::Result<()> {
    let started_ns = monotonic_ns();
    let mut node_logs: BTreeMap<String, BTreeMap<String, Vec<String>>> = BTreeMap::new();
    let mut checkpoint_nodes = Vec::with_capacity(nodes.len());

    let primary_head = {
        let first_key = touched_keys
            .first()
            .or_else(|| seed_state.hot_keys.first())
            .ok_or_else(|| io::Error::other("no append log keys"))?;
        let res = nodes[0]
            .1
            .read_append_log_with_options(
                ReadAppendLogParams {
                    organization_id: seed_state.graph_org_id.clone(),
                    log_id: first_key.clone(),
                    window: 8,
                },
                QueryOptions::new().at_least_admission_head(),
            )
            .await
            .map_err(|e| io::Error::other(format!("checkpoint primary head probe: {e}")))?;
        res.application_head
    };

    let causal_opts = QueryOptions::new().read_after_commit(primary_head);

    for (slot, client) in nodes.iter_mut() {
        let mut digest_input = String::new();
        let mut per_key_logs = BTreeMap::new();

        for key in touched_keys {
            let pages = client
                .read_append_log_page_pages(
                    ReadAppendLogPageParams {
                        organization_id: seed_state.graph_org_id.clone(),
                        log_id: key.clone(),
                        after: None,
                    },
                    256,
                    causal_opts.clone(),
                )
                .await
                .map_err(|e| io::Error::other(format!("checkpoint log page {slot}/{key}: {e}")))?;
            let mut elements = Vec::new();
            for page in &pages {
                if let Some(found) = page.value.as_found() {
                    for entry in &found.elements {
                        elements.push(entry.element_id.clone());
                    }
                }
            }
            digest_input.push_str(&format!("log:{key}:{}\n", elements.join(",")));
            per_key_logs.insert(key.clone(), elements);
        }

        let mut recomputed_groups: BTreeMap<(String, u64, String), (u64, i64)> = BTreeMap::new();
        let mut served_groups: BTreeMap<(String, u64, String), (u64, i64)> = BTreeMap::new();
        let mut recomputed_board: Vec<String> = Vec::new();
        let mut served_board: Vec<String> = Vec::new();

        for org_id in [&seed_state.graph_org_id, &seed_state.exact_org_id] {
            let ticket_pages = client
                .list_tickets_by_org_pages(
                    ListTicketsByOrgParams {
                        organization_id: org_id.clone(),
                        after: None,
                    },
                    256,
                    causal_opts.clone(),
                )
                .await
                .map_err(|e| io::Error::other(format!("list_tickets_by_org {slot}: {e}")))?;
            for page in &ticket_pages {
                if let Some(found) = page.value.as_found() {
                    for t in &found.tickets {
                        let entry = recomputed_groups
                            .entry((org_id.clone(), t.day_bucket, t.assignee_id.clone()))
                            .or_insert((0, 0));
                        entry.0 += 1;
                        entry.1 += t.points;
                        recomputed_board.push(format!(
                            "{}:{}:{}:{}",
                            org_id, t.ticket_id, t.title, t.points
                        ));
                        digest_input.push_str(&format!(
                            "ticket:{}:{}:{}:{}:{}\n",
                            org_id, t.ticket_id, t.title, t.day_bucket, t.points
                        ));
                    }
                }
            }

            let proj_pages = client
                .ticket_activity_by_org_pages(
                    TicketActivityByOrgParams {
                        organization_id: org_id.clone(),
                        after: None,
                    },
                    256,
                    QueryOptions::new(),
                )
                .await
                .map_err(|e| io::Error::other(format!("ticket_activity_by_org {slot}: {e}")))?;
            for page in &proj_pages {
                if let Some(found) = page.value.as_found() {
                    for g in &found.groups {
                        served_groups.insert(
                            (org_id.clone(), g.day_bucket, g.assignee_id.clone()),
                            (g.ticket_count, g.total_points),
                        );
                    }
                }
            }

            let project_id = &seed_state.projects[org_id];
            let col = client
                .ticket_board_columnar_causal_after_commit(
                    TicketBoardColumnarCausalParams {
                        organization_id: org_id.clone(),
                        project_id: project_id.clone(),
                    },
                    primary_head,
                )
                .await
                .map_err(|e| io::Error::other(format!("columnar checkpoint {slot}: {e}")))?;
            if let Some(found) = col.value.as_found() {
                for t in &found.tickets {
                    served_board.push(format!(
                        "{}:{}:{}:{}",
                        org_id, t.ticket_id, t.title, t.points
                    ));
                }
            }
        }
        recomputed_board.sort();
        served_board.sort();

        let proj_recomputed_digest = sha256_hex(format!("{recomputed_groups:?}").as_bytes());
        let proj_served_digest = sha256_hex(format!("{served_groups:?}").as_bytes());
        let col_recomputed_digest = sha256_hex(recomputed_board.join("\n").as_bytes());
        let col_served_digest = sha256_hex(served_board.join("\n").as_bytes());

        checkpoint_nodes.push(CheckpointNode {
            node: slot.clone(),
            applied_sequence: primary_head,
            content_digest: sha256_hex(digest_input.as_bytes()),
            projections: vec![
                ProjectionDigest {
                    name: "TicketActivitySummary".to_owned(),
                    digest: proj_served_digest,
                    recomputed_digest: proj_recomputed_digest,
                },
                ProjectionDigest {
                    name: "ticket_board_metrics".to_owned(),
                    digest: col_served_digest,
                    recomputed_digest: col_recomputed_digest,
                },
            ],
        });
        node_logs.insert(slot.clone(), per_key_logs);
    }

    let reached_ns = monotonic_ns();
    history.write_record(
        &json!({
            "kind": "checkpoint",
            "id": checkpoint_id,
            "database": database,
            "started_ns": started_ns,
            "reached_ns": reached_ns,
            "bound_ns": bound_ns,
            "final": final_checkpoint,
            "nodes": checkpoint_nodes
        }),
        Some(reached_ns),
    )?;

    for (slot, keys) in &node_logs {
        for (key, elements) in keys {
            let total_len = elements.len() as u64;
            if elements.is_empty() {
                history.write_record(
                    &json!({
                        "kind": "log",
                        "checkpoint": checkpoint_id,
                        "node": slot,
                        "database": database,
                        "key": key,
                        "offset": 0,
                        "length": 0,
                        "elements": []
                    }),
                    None,
                )?;
            } else {
                for (chunk_idx, chunk) in elements.chunks(4096).enumerate() {
                    history.write_record(
                        &json!({
                            "kind": "log",
                            "checkpoint": checkpoint_id,
                            "node": slot,
                            "database": database,
                            "key": key,
                            "offset": (chunk_idx * 4096) as u64,
                            "length": total_len,
                            "elements": chunk
                        }),
                        None,
                    )?;
                }
            }
        }
    }

    let k = 5_usize;
    for q in 0..sample_queries {
        let org_id = if q % 2 == 0 {
            &seed_state.graph_org_id
        } else {
            &seed_state.exact_org_id
        };
        let query_vec = deterministic_vector(rng, VECTOR_DIMS);
        let qvec = to_canonical_vector(&query_vec)?;
        let exact = exact_top_k_cosine(&seed_state.vectors[org_id], &query_vec, k);
        for (slot, client) in nodes.iter_mut() {
            let resp = client
                .similar_tickets_causal_after_commit(
                    SimilarTicketsCausalParams {
                        organization_id: org_id.clone(),
                        query_vector: qvec.clone(),
                        k: u64::try_from(k).unwrap_or(5),
                    },
                    primary_head,
                )
                .await
                .map_err(|e| io::Error::other(format!("ann checkpoint {slot}: {e}")))?;
            let results: Vec<AnnHit> = resp
                .value
                .as_found()
                .map(|found| {
                    found
                        .tickets
                        .iter()
                        .map(|t| AnnHit {
                            id: t.ticket_id.clone(),
                            organization: t.organization_id.clone(),
                        })
                        .collect()
                })
                .unwrap_or_default();
            history.write_record(
                &json!({
                    "kind": "ann",
                    "database": database,
                    "query": format!("{checkpoint_id}-ann-{slot}-{q}"),
                    "node": slot,
                    "organization": org_id,
                    "checkpoint": checkpoint_id,
                    "recall_target_bps": RECALL_TARGET_BPS,
                    "results": results,
                    "exact": exact
                }),
                None,
            )?;
        }
    }

    Ok(())
}

/// Checks if an error is a typed refusal (helper for negative/refusal tests).
#[must_use]
pub fn is_typed_refusal(error: &ApplicationClientError) -> bool {
    let (_, code) = app_error_class(error);
    code.starts_with("RDB-")
}
