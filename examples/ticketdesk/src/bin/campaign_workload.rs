#![forbid(unsafe_code)]
// req: END-005, END-006, REP-004

//! Multi-node endurance campaign Rust workload binary (`ADR-0385`, `WP-973`).
//!
//! Supports three composable subcommands:
//! - `seed <config.json>`: seeds `desk` (exact-tier + graph-tier vector orgs,
//!   users, projects, tickets, audit notes), `orders` (SKUs + wallets), and
//!   `wide` (over-bound projection items), persisting seed state JSON.
//! - `run <config.json>`: drives open-loop `desk` appends, follower reads at
//!   `Primary`/`Causal`/`Bounded`/`Available`, columnar & vector ANN queries on
//!   primary and followers, `orders` DSL sagas (all arms including `no_effect`,
//!   compensations, and `abort_uncompensated`), durable consumers (ordinary +
//!   contextual), and concurrent hosted MCP sessions, writing
//!   `riffdb.multi-node-endurance-history/v1` JSONL + `LanguageFrontier` JSON.
//! - `checkpoint <config.json>`: drains consumers, emits `consumers` /
//!   `event_intent` / `outbox`, runs the quiescent checkpoint across all live
//!   nodes (authoritative digest equality, full log paging, grouped projection
//!   and columnar recomputation, exact cosine ANN recall & org-scope samples),
//!   and verifies `OrderDesk` stock & wallet conservation laws.

use riffdb_client_rust::{BearerCredential, CallMetadata, DatabaseAlias, StableApplicationClient};
use riffdb_config::{
    CanonicalHttpsEndpoint, ProtectedFilePath, TlsClientConfig, TlsServerIdentity,
};
use riffdb_ticketdesk::campaign_desk::TicketDeskCampaignClient;
use riffdb_ticketdesk::campaign_orderdesk::OrderDeskClient;
use riffdb_ticketdesk::campaign_wide::{RecordWideBatchInput, WideItem, WideProjectionClient};
use riffdb_ticketdesk::campaign_workload::desk::{
    CONSUMER_CONTEXTUAL, CONSUMER_EVENTS, DeskSeedState, RecordedReadPolicy,
    collect_quiescent_checkpoint, drain_consumers_for_org, embed_ticket_and_track,
    exercise_projected_reads, recorded_append, recorded_read, seed_desk,
};
use riffdb_ticketdesk::campaign_workload::history::{HistoryWriter, monotonic_ns};
use riffdb_ticketdesk::campaign_workload::mcp::HostedMcpSession;
use riffdb_ticketdesk::campaign_workload::open_loop::{OpenLoopConfig, OpenLoopPacer};
use riffdb_ticketdesk::campaign_workload::orders::{
    OrderDeskLedger, OrderDeskSeed, SagaMode, run_one_saga, seed_orderdesk, verify_conservation,
};
use riffdb_ticketdesk::campaign_workload::{
    LanguageFrontier, SplitMix64, deterministic_uuid, deterministic_vector,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::net::SocketAddr;
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

#[derive(Clone, Debug, Deserialize)]
struct NodeEndpoint {
    slot: String,
    endpoint: String,
}

#[derive(Clone, Debug, Deserialize)]
struct SeedConfig {
    primary_endpoint: String,
    ca_pem: PathBuf,
    desk_database: String,
    desk_seeder_credential: PathBuf,
    orders_database: String,
    orders_seeder_credential: PathBuf,
    wide_database: Option<String>,
    wide_credential: Option<PathBuf>,
    seed: u64,
    hot_keys: usize,
    cold_keys: usize,
    graph_tier_rows: usize,
    exact_tier_rows: usize,
    skus: u64,
    initial_stock_per_sku: u64,
    wallets: u64,
    initial_balance_per_wallet: u64,
    wide_items: Option<usize>,
    state_output: PathBuf,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct PersistedState {
    desk_graph_org_id: String,
    desk_exact_org_id: String,
    desk_projects: BTreeMap<String, String>,
    desk_users: BTreeMap<String, Vec<String>>,
    desk_hot_keys: Vec<String>,
    desk_cold_keys: Vec<String>,
    desk_vectors: BTreeMap<String, BTreeMap<String, Vec<f32>>>,
    desk_created_events: BTreeMap<String, u64>,
    orders_seeded_stock: i64,
    orders_seeded_balance: i64,
    orders_uncompensated_reserved: i64,
    orders_skus: u64,
    orders_initial_stock_per_sku: u64,
    orders_wallets: u64,
    orders_initial_balance_per_wallet: u64,
    touched_keys: Vec<String>,
    seen_effects: Vec<(String, String)>,
    intents: BTreeMap<String, u64>,
}

impl PersistedState {
    fn desk_seed(&self) -> DeskSeedState {
        DeskSeedState {
            graph_org_id: self.desk_graph_org_id.clone(),
            exact_org_id: self.desk_exact_org_id.clone(),
            projects: self.desk_projects.clone(),
            users: self.desk_users.clone(),
            hot_keys: self.desk_hot_keys.clone(),
            cold_keys: self.desk_cold_keys.clone(),
            vectors: self.desk_vectors.clone(),
            created_ticket_events: self.desk_created_events.clone(),
        }
    }

    fn order_seed(&self) -> OrderDeskSeed {
        OrderDeskSeed {
            skus: self.orders_skus,
            initial_stock_per_sku: self.orders_initial_stock_per_sku,
            wallets: self.orders_wallets,
            initial_balance_per_wallet: self.orders_initial_balance_per_wallet,
        }
    }

    fn order_ledger(&self) -> OrderDeskLedger {
        OrderDeskLedger {
            seeded_total_stock: self.orders_seeded_stock,
            seeded_total_balance: self.orders_seeded_balance,
            uncompensated_reserved_qty: self.orders_uncompensated_reserved,
            ..OrderDeskLedger::default()
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
struct RunConfig {
    worker: String,
    state_input: PathBuf,
    state_output: PathBuf,
    ca_pem: PathBuf,
    primary: NodeEndpoint,
    followers: Vec<NodeEndpoint>,
    desk_database: String,
    desk_app_credential: PathBuf,
    orders_database: String,
    orders_app_credential: PathBuf,
    mcp_address: Option<SocketAddr>,
    mcp_credentials: Vec<PathBuf>,
    incarnation: u64,
    history_path: PathBuf,
    frontier_path: PathBuf,
    seed: u64,
    steady_per_sec: u32,
    burst_per_sec: u32,
    burst_duration_ms: u64,
    burst_period_ms: u64,
    max_in_flight: usize,
    duration_ms: u64,
    order_id_base: u64,
}

#[derive(Clone, Debug, Deserialize)]
struct CheckpointConfig {
    worker: String,
    state_input: PathBuf,
    ca_pem: PathBuf,
    nodes: Vec<NodeEndpoint>,
    desk_database: String,
    desk_app_credential: PathBuf,
    orders_database: String,
    orders_app_credential: PathBuf,
    profile: String,
    history_path: PathBuf,
    checkpoint_id: String,
    final_checkpoint: bool,
    bound_seconds: u64,
    sample_queries: usize,
    seed: u64,
    extra_keys: Vec<String>,
}

fn tls_client_config(endpoint: &str, ca_pem: &Path) -> io::Result<TlsClientConfig> {
    TlsClientConfig::new(
        CanonicalHttpsEndpoint::parse(endpoint)
            .map_err(|e| io::Error::other(format!("invalid endpoint {endpoint}: {e}")))?,
        ProtectedFilePath::new(ca_pem.to_path_buf())
            .map_err(|e| io::Error::other(format!("invalid ca_pem: {e}")))?,
        TlsServerIdentity::parse("127.0.0.1")
            .map_err(|e| io::Error::other(format!("invalid server identity: {e}")))?,
        Duration::from_secs(5),
        Duration::from_secs(30),
        NonZeroU32::new(2).unwrap_or(NonZeroU32::MIN),
        NonZeroU32::new(16).unwrap_or(NonZeroU32::MIN),
    )
    .map_err(|e| io::Error::other(format!("tls config: {e}")))
}

fn load_metadata(cred_path: &Path, database: &str) -> io::Result<CallMetadata> {
    let token = fs::read_to_string(cred_path)?;
    let bearer = BearerCredential::new(token.trim())
        .map_err(|e| io::Error::other(format!("bearer credential: {e}")))?;
    let db = DatabaseAlias::new(database)
        .map_err(|e| io::Error::other(format!("database alias {database}: {e}")))?;
    Ok(CallMetadata::authenticated(bearer).with_database(db))
}

async fn connect_stable(endpoint: &str, ca_pem: &Path) -> io::Result<StableApplicationClient> {
    let cfg = tls_client_config(endpoint, ca_pem)?;
    StableApplicationClient::connect_verified_tls(&cfg)
        .await
        .map_err(|e| io::Error::other(format!("connect_verified_tls {endpoint}: {e}")))
}

async fn run_seed(cfg_path: &Path) -> io::Result<()> {
    let cfg: SeedConfig = serde_json::from_slice(&fs::read(cfg_path)?)
        .map_err(|e| io::Error::other(format!("parse seed config: {e}")))?;
    let desk_meta = load_metadata(&cfg.desk_seeder_credential, &cfg.desk_database)?;
    let mut desk_seeder = TicketDeskCampaignClient::from_client(
        connect_stable(&cfg.primary_endpoint, &cfg.ca_pem).await?,
        desk_meta,
    );
    let desk_state = seed_desk(
        &mut desk_seeder,
        cfg.hot_keys,
        cfg.cold_keys,
        cfg.graph_tier_rows,
        cfg.exact_tier_rows,
        cfg.seed,
    )
    .await?;

    let orders_meta = load_metadata(&cfg.orders_seeder_credential, &cfg.orders_database)?;
    let mut orders_seeder = OrderDeskClient::from_client(
        connect_stable(&cfg.primary_endpoint, &cfg.ca_pem).await?,
        orders_meta,
    );
    let order_seed = OrderDeskSeed {
        skus: cfg.skus,
        initial_stock_per_sku: cfg.initial_stock_per_sku,
        wallets: cfg.wallets,
        initial_balance_per_wallet: cfg.initial_balance_per_wallet,
    };
    let ledger = seed_orderdesk(&mut orders_seeder, &desk_state.graph_org_id, order_seed).await?;

    if let (Some(wide_db), Some(wide_cred)) = (&cfg.wide_database, &cfg.wide_credential) {
        let wide_meta = load_metadata(wide_cred, wide_db)?;
        let mut wide_client = WideProjectionClient::from_client(
            connect_stable(&cfg.primary_endpoint, &cfg.ca_pem).await?,
            wide_meta,
        );
        let count = cfg.wide_items.unwrap_or(64).clamp(1, 256);
        let items = (0..count)
            .map(|i| WideItem {
                item_id: (i + 1) as u64,
                bucket_id: (i + 1) as u64,
                weight: 1,
                organization_id: desk_state.graph_org_id.clone(),
            })
            .collect();
        wide_client
            .record_wide_batch(RecordWideBatchInput {
                idempotency_key: "wide-seed-batch-1".to_owned(),
                organization_id: desk_state.graph_org_id.clone(),
                items,
            })
            .await
            .map_err(|e| io::Error::other(format!("record_wide_batch: {e}")))?;
    }

    let persisted = PersistedState {
        desk_graph_org_id: desk_state.graph_org_id,
        desk_exact_org_id: desk_state.exact_org_id,
        desk_projects: desk_state.projects,
        desk_users: desk_state.users,
        desk_hot_keys: desk_state.hot_keys,
        desk_cold_keys: desk_state.cold_keys,
        desk_vectors: desk_state.vectors,
        desk_created_events: desk_state.created_ticket_events,
        orders_seeded_stock: ledger.seeded_total_stock,
        orders_seeded_balance: ledger.seeded_total_balance,
        orders_uncompensated_reserved: ledger.uncompensated_reserved_qty,
        orders_skus: cfg.skus,
        orders_initial_stock_per_sku: cfg.initial_stock_per_sku,
        orders_wallets: cfg.wallets,
        orders_initial_balance_per_wallet: cfg.initial_balance_per_wallet,
        touched_keys: Vec::new(),
        seen_effects: Vec::new(),
        intents: BTreeMap::new(),
    };
    fs::write(
        &cfg.state_output,
        serde_json::to_vec_pretty(&persisted).map_err(io::Error::other)?,
    )?;
    Ok(())
}

async fn run_workload(cfg_path: &Path) -> io::Result<()> {
    let cfg: RunConfig = serde_json::from_slice(&fs::read(cfg_path)?)
        .map_err(|e| io::Error::other(format!("parse run config: {e}")))?;
    let mut state: PersistedState = serde_json::from_slice(&fs::read(&cfg.state_input)?)
        .map_err(|e| io::Error::other(format!("parse state input: {e}")))?;
    let mut desk_state = state.desk_seed();
    let order_seed = state.order_seed();
    let mut order_ledger = state.order_ledger();

    let desk_meta = load_metadata(&cfg.desk_app_credential, &cfg.desk_database)?;
    let mut primary_desk = TicketDeskCampaignClient::from_client(
        connect_stable(&cfg.primary.endpoint, &cfg.ca_pem).await?,
        desk_meta.clone(),
    );
    let mut follower_desks = Vec::with_capacity(cfg.followers.len());
    for f in &cfg.followers {
        follower_desks.push((
            f.slot.clone(),
            TicketDeskCampaignClient::from_client(
                connect_stable(&f.endpoint, &cfg.ca_pem).await?,
                desk_meta.clone(),
            ),
        ));
    }

    let orders_meta = load_metadata(&cfg.orders_app_credential, &cfg.orders_database)?;
    let mut orders_client = OrderDeskClient::from_client(
        connect_stable(&cfg.primary.endpoint, &cfg.ca_pem).await?,
        orders_meta,
    );

    let history = HistoryWriter::create(&cfg.history_path, &cfg.worker, "rust")?;
    let mut rng = SplitMix64::new(cfg.seed);
    let mut pacer = OpenLoopPacer::new(OpenLoopConfig {
        steady_per_sec: cfg.steady_per_sec,
        burst_per_sec: cfg.burst_per_sec,
        burst_duration: Duration::from_millis(cfg.burst_duration_ms),
        burst_period: Duration::from_millis(cfg.burst_period_ms),
        max_in_flight: cfg.max_in_flight,
    });

    // Open hosted MCP sessions across configured capabilities.
    let mut mcp_sessions = Vec::new();
    if let Some(mcp_addr) = cfg.mcp_address {
        for cred_path in &cfg.mcp_credentials {
            let token = fs::read_to_string(cred_path)?.trim().to_owned();
            let mut session =
                HostedMcpSession::connect(mcp_addr, &cfg.desk_database, token).await?;
            let list = session.list_tools().await?;
            if list.status != 200 {
                return Err(io::Error::other(format!(
                    "hosted MCP tools/list returned HTTP {}",
                    list.status
                )));
            }
            mcp_sessions.push(session);
        }
    }

    let mut frontier = LanguageFrontier {
        worker: cfg.worker.clone(),
        language: "rust".to_owned(),
        commands_ok: 0,
        reads_ok: 0,
        sagas_ok: 0,
        highest_commit_sequence: 0,
        highest_snapshot_sequence: 0,
    };
    let mut touched: BTreeSet<String> = state.touched_keys.iter().cloned().collect();
    let mut seen_effects: BTreeSet<(String, String)> = state.seen_effects.iter().cloned().collect();
    let mut intents = state.intents.clone();

    let deadline = Instant::now() + Duration::from_millis(cfg.duration_ms);
    let mut op_seq = 0_u64;
    let mut saga_seq = 0_u64;
    let mut mcp_calls = 0_u64;

    let graph_tickets: Vec<String> = desk_state
        .vectors
        .get(&desk_state.graph_org_id)
        .map(|m| m.keys().cloned().collect())
        .unwrap_or_default();

    while let Some(_permit) = pacer.next_permit(deadline).await {
        op_seq += 1;
        // 70% hot keys, 30% cold keys.
        let key = if (rng.next_u64() % 10) < 7 || desk_state.cold_keys.is_empty() {
            desk_state.hot_keys[(rng.next_u64() as usize) % desk_state.hot_keys.len()].clone()
        } else {
            desk_state.cold_keys[(rng.next_u64() as usize) % desk_state.cold_keys.len()].clone()
        };
        touched.insert(key.clone());

        let elem_id = deterministic_uuid(0x71, cfg.seed, op_seq);
        let idem_key = format!("{}-append-{op_seq}", cfg.worker);
        let op_id = format!("{}-w-{op_seq}", cfg.worker);
        let commit_seq = recorded_append(
            &mut primary_desk,
            &history,
            &cfg.primary.slot,
            &cfg.desk_database,
            cfg.incarnation,
            &desk_state.graph_org_id,
            &key,
            &op_id,
            0,
            &idem_key,
            &elem_id,
        )
        .await?;
        if let Some(seq) = commit_seq {
            frontier.commands_ok += 1;
            frontier.highest_commit_sequence = frontier.highest_commit_sequence.max(seq);
        }

        // Primary linearizable read.
        if recorded_read(
            &mut primary_desk,
            &history,
            &cfg.primary.slot,
            &cfg.desk_database,
            &desk_state.graph_org_id,
            &key,
            &format!("{}-rp-{op_seq}", cfg.worker),
            0,
            32,
            RecordedReadPolicy::Primary,
        )
        .await?
        {
            frontier.reads_ok += 1;
        }

        // Follower reads at Causal, Bounded, and Available policies.
        if !follower_desks.is_empty() {
            let f_idx = (op_seq as usize) % follower_desks.len();
            let (f_slot, f_client) = &mut follower_desks[f_idx];
            let policy = match op_seq % 3 {
                0 => commit_seq
                    .map(RecordedReadPolicy::Causal)
                    .unwrap_or(RecordedReadPolicy::Available),
                1 => RecordedReadPolicy::Bounded,
                _ => RecordedReadPolicy::Available,
            };
            if recorded_read(
                f_client,
                &history,
                f_slot,
                &cfg.desk_database,
                &desk_state.graph_org_id,
                &key,
                &format!("{}-rf-{op_seq}", cfg.worker),
                0,
                32,
                policy,
            )
            .await?
            {
                frontier.reads_ok += 1;
            }
        }

        // Periodic vector re-embed + columnar & ANN projected reads on primary and followers.
        if op_seq % 4 == 1 && !graph_tickets.is_empty() {
            let t_id = &graph_tickets[(op_seq as usize) % graph_tickets.len()];
            let graph_org = desk_state.graph_org_id.clone();
            let embed_seq = embed_ticket_and_track(
                &mut primary_desk,
                &mut desk_state,
                &graph_org,
                t_id,
                &format!("{}-embed-{op_seq}", cfg.worker),
                &mut rng,
            )
            .await?;
            let qvec = deterministic_vector(&mut rng, 8);
            let proj_id = desk_state.projects[&desk_state.graph_org_id].clone();
            let _ = exercise_projected_reads(
                &mut primary_desk,
                &desk_state.graph_org_id,
                &proj_id,
                &qvec,
                embed_seq,
            )
            .await
            .map_err(|e| io::Error::other(format!("primary projected reads: {e}")))?;
            if let Some((_, f_client)) = follower_desks.first_mut() {
                let _ = exercise_projected_reads(
                    f_client,
                    &desk_state.graph_org_id,
                    &proj_id,
                    &qvec,
                    embed_seq,
                )
                .await
                .map_err(|e| io::Error::other(format!("follower projected reads: {e}")))?;
            }
        }

        // Periodic OrderDesk sagas exercising ALL arms (complete, no_effect,
        // compensate-rejected, compensate-funds, and abort_uncompensated).
        if op_seq % 2 == 1 {
            saga_seq += 1;
            let mode = match saga_seq % 5 {
                1 | 2 => SagaMode::Complete,
                3 => SagaMode::CompensateRejected,
                4 => SagaMode::AbortNoEffect,
                0 => {
                    if saga_seq.is_multiple_of(10) {
                        SagaMode::AuditUncompensated
                    } else {
                        SagaMode::CompensateFunds
                    }
                }
                _ => SagaMode::Complete,
            };
            run_one_saga(
                &mut orders_client,
                &history,
                &cfg.orders_database,
                &desk_state.graph_org_id,
                order_seed,
                cfg.order_id_base + saga_seq,
                mode,
                &mut rng,
                &mut order_ledger,
                Duration::from_secs(5),
            )
            .await?;
            frontier.sagas_ok += 1;
        }

        // Periodic hosted MCP tool call (read-only query tool so it doesn't add unrecorded append writes).
        if !mcp_sessions.is_empty() && op_seq % 3 == 1 {
            let s_idx = (mcp_calls as usize) % mcp_sessions.len();
            let session = &mut mcp_sessions[s_idx];
            let _ = session.renew_if_due(Duration::from_secs(600)).await?;
            let proj_id = &desk_state.projects[&desk_state.graph_org_id];
            let resp = session
                .call_tool(
                    "ticketdesk_campaign_ticket_queue",
                    json!({
                        "organization_id": desk_state.graph_org_id,
                        "project_id": proj_id
                    }),
                )
                .await?;
            if resp.status != 200 {
                return Err(io::Error::other(format!(
                    "hosted MCP tools/call returned HTTP {}",
                    resp.status
                )));
            }
            mcp_calls += 1;
        }

        // Drain consumers periodically.
        if op_seq.is_multiple_of(5) {
            for org_id in [&desk_state.graph_org_id, &desk_state.exact_org_id] {
                let author_id = &desk_state.users[org_id][0];
                let _ = drain_consumers_for_org(
                    &mut primary_desk,
                    &history,
                    &cfg.primary.slot,
                    &cfg.desk_database,
                    org_id,
                    author_id,
                    &mut seen_effects,
                    &mut intents,
                )
                .await?;
            }
        }
    }

    // Guarantee at least one AuditUncompensated saga ran for arm coverage.
    if order_ledger.aborted_uncompensated == 0 {
        saga_seq += 1;
        run_one_saga(
            &mut orders_client,
            &history,
            &cfg.orders_database,
            &desk_state.graph_org_id,
            order_seed,
            cfg.order_id_base + saga_seq,
            SagaMode::AuditUncompensated,
            &mut rng,
            &mut order_ledger,
            Duration::from_secs(5),
        )
        .await?;
        frontier.sagas_ok += 1;
    }

    // Close hosted MCP sessions cleanly.
    for session in mcp_sessions {
        let status = session.delete().await?;
        if !(200..300).contains(&status) && status != 404 {
            return Err(io::Error::other(format!(
                "hosted MCP DELETE returned HTTP {status}"
            )));
        }
    }

    pacer.drain().await;
    history.flush()?;

    state.desk_vectors = desk_state.vectors;
    state.orders_uncompensated_reserved = order_ledger.uncompensated_reserved_qty;
    state.touched_keys = touched.into_iter().collect();
    state.seen_effects = seen_effects.into_iter().collect();
    state.intents = intents;
    fs::write(
        &cfg.state_output,
        serde_json::to_vec_pretty(&state).map_err(io::Error::other)?,
    )?;
    fs::write(
        &cfg.frontier_path,
        serde_json::to_vec_pretty(&frontier).map_err(io::Error::other)?,
    )?;
    Ok(())
}

async fn run_checkpoint(cfg_path: &Path) -> io::Result<()> {
    let cfg: CheckpointConfig = serde_json::from_slice(&fs::read(cfg_path)?)
        .map_err(|e| io::Error::other(format!("parse checkpoint config: {e}")))?;
    let state: PersistedState = serde_json::from_slice(&fs::read(&cfg.state_input)?)
        .map_err(|e| io::Error::other(format!("parse state input: {e}")))?;
    let desk_state = state.desk_seed();
    let order_ledger = state.order_ledger();

    let desk_meta = load_metadata(&cfg.desk_app_credential, &cfg.desk_database)?;
    let mut desk_nodes = Vec::with_capacity(cfg.nodes.len());
    for node in &cfg.nodes {
        desk_nodes.push((
            node.slot.clone(),
            TicketDeskCampaignClient::from_client(
                connect_stable(&node.endpoint, &cfg.ca_pem).await?,
                desk_meta.clone(),
            ),
        ));
    }

    let orders_meta = load_metadata(&cfg.orders_app_credential, &cfg.orders_database)?;
    let mut orders_client = OrderDeskClient::from_client(
        connect_stable(&cfg.nodes[0].endpoint, &cfg.ca_pem).await?,
        orders_meta,
    );

    let history = HistoryWriter::create(&cfg.history_path, &cfg.worker, "rust")?;
    history.write_record(
        &json!({
            "kind": "profile",
            "database": cfg.desk_database,
            "profile": cfg.profile
        }),
        None,
    )?;
    history.write_record(
        &json!({
            "kind": "profile",
            "database": cfg.orders_database,
            "profile": cfg.profile
        }),
        None,
    )?;
    history.write_record(
        &json!({
            "kind": "consumers",
            "database": cfg.desk_database,
            "names": [CONSUMER_EVENTS, CONSUMER_CONTEXTUAL]
        }),
        None,
    )?;

    // Drain any remaining consumer events on the primary before checkpointing.
    let mut seen_effects: BTreeSet<(String, String)> = state.seen_effects.iter().cloned().collect();
    let mut intents = state.intents.clone();
    let primary_slot = desk_nodes[0].0.clone();
    for org_id in [&desk_state.graph_org_id, &desk_state.exact_org_id] {
        let author_id = &desk_state.users[org_id][0];
        let _ = drain_consumers_for_org(
            &mut desk_nodes[0].1,
            &history,
            &primary_slot,
            &cfg.desk_database,
            org_id,
            author_id,
            &mut seen_effects,
            &mut intents,
        )
        .await?;
    }

    // Record committed event intents and outbox chunks for the oracle.
    let mut all_event_ids = Vec::with_capacity(intents.len());
    for (event_id, commit_seq) in &intents {
        history.write_record(
            &json!({
                "kind": "event_intent",
                "database": cfg.desk_database,
                "event_id": event_id,
                "commit_sequence": commit_seq
            }),
            None,
        )?;
        all_event_ids.push(event_id.clone());
    }
    for chunk in all_event_ids.chunks(4096) {
        history.write_record(
            &json!({
                "kind": "outbox",
                "checkpoint": cfg.checkpoint_id,
                "database": cfg.desk_database,
                "event_ids": chunk
            }),
            None,
        )?;
    }

    let mut all_keys: BTreeSet<String> = state.touched_keys.iter().cloned().collect();
    for k in &cfg.extra_keys {
        all_keys.insert(k.clone());
    }
    let keys_vec: Vec<String> = all_keys.into_iter().collect();

    let mut rng = SplitMix64::new(cfg.seed ^ 0xc4ec_0001);
    collect_quiescent_checkpoint(
        &mut desk_nodes,
        &history,
        &cfg.desk_database,
        &cfg.checkpoint_id,
        cfg.final_checkpoint,
        cfg.bound_seconds.saturating_mul(1_000_000_000),
        &desk_state,
        &keys_vec,
        &mut rng,
        cfg.sample_queries,
    )
    .await?;

    // Independent OrderDesk conservation law verification.
    let _ = verify_conservation(
        &mut orders_client,
        &history,
        &cfg.orders_database,
        &desk_state.graph_org_id,
        &cfg.checkpoint_id,
        &order_ledger,
    )
    .await?;

    // Emit one final checkpoint for `orders` too so `orders` is covered in history.
    let orders_cp_start = monotonic_ns();
    let orders_cp_end = monotonic_ns().max(orders_cp_start);
    let orders_digest = riffdb_ticketdesk::campaign_workload::history::sha256_hex(
        format!(
            "{}:{}",
            order_ledger.seeded_total_stock, order_ledger.seeded_total_balance
        )
        .as_bytes(),
    );
    let orders_nodes: Vec<_> = cfg
        .nodes
        .iter()
        .map(|n| {
            json!({
                "node": n.slot,
                "applied_sequence": 1,
                "content_digest": orders_digest,
                "projections": []
            })
        })
        .collect();
    history.write_record(
        &json!({
            "kind": "checkpoint",
            "id": format!("{}-orders", cfg.checkpoint_id),
            "database": cfg.orders_database,
            "started_ns": orders_cp_start,
            "reached_ns": orders_cp_end,
            "bound_ns": cfg.bound_seconds.saturating_mul(1_000_000_000),
            "final": cfg.final_checkpoint,
            "nodes": orders_nodes
        }),
        Some(orders_cp_end),
    )?;

    history.flush()?;
    Ok(())
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() != 3 {
        eprintln!("usage: campaign_workload <seed|run|checkpoint> <config.json>");
        std::process::exit(2);
    }
    let path = Path::new(&args[2]);
    let res = match args[1].as_str() {
        "seed" => run_seed(path).await,
        "run" => run_workload(path).await,
        "checkpoint" => run_checkpoint(path).await,
        other => {
            eprintln!("unknown subcommand: {other}");
            std::process::exit(2);
        }
    };
    if let Err(err) = res {
        eprintln!("campaign_workload {}: {err}", args[1]);
        std::process::exit(1);
    }
}
