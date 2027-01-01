//! Fair, real-scale, idiomatic RiffDB vs native PostgreSQL 19 (+ `pgvector` HNSW + `pg_trgm`)
//! comparison benchmark (`riffdb.fair-postgres-comparison/v1`).
//!
//! Design principles enforced by construction:
//! 1. **Live-to-live only:** Every RiffDB measurement goes over live `riffdbd` public gRPC
//!    (`StableApplicationClient`) with real storage, projections, and capability auth — never
//!    in-memory `Vec` fixtures.
//! 2. **Idiomatic PostgreSQL 19:**
//!    - Pure vector top-k uses real `pgvector` `vector(384)` with per-tenant list-partitioned
//!      `HNSW` indexes (`vector_cosine_ops`, `m = 16`, `ef_construction = 64`, `ef_search = 64`),
//!      matching RiffDB's `partition_by org_id` partitioned HNSW architecture. Fails closed if
//!      `pgvector` is not installed — never falls back to scalar columns.
//!    - Full-text search uses stored `tsvector` + `GIN` index + `websearch_to_tsquery('english', ...)`
//!      + `ts_rank_cd` + `ts_headline`, never custom SQL emulating RiffDB's internal BM25 formula.
//!    - Hybrid search is explicitly labeled **text-admitted vector rerank + RRF (not HNSW)** on
//!      both sides: native `GIN (body_tsv)` text retrieval + `pgvector` `embedding <=> $3` rerank
//!      vs RiffDB's `matching(..., hybrid_rrf_snippets_v1(embedding, $query_vec))`.
//!    - SLA quantiles use single-sort `PERCENTILE_DISC(ARRAY[0.50,0.90,0.95,0.99])` and native SQL
//!      `STDDEV_POP(duration_ms)`, never shipping raw arrays to client-side Rust.
//!    - `safe-app` enforces authorization in-statement (`EXISTS (...)`) with zero extra round-trips.
//! 3. **Real scale & varied query streams:** Multi-sentence documents, 384-dim clustered vectors,
//!    multi-tenant tables, and a rotating pool of 64 distinct parameterized queries (`32` in smoke).
//! 4. **Verified fairness gates:** Captures PostgreSQL `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)`
//!    plans (failing closed if HNSW or GIN indexes are bypassed) and measures **Recall@10** vs
//!    exact brute-force cosine ground truth on both engines.
//! 5. **Steady-state duration-based timing:** Timed for fixed wall-clock durations (`5 s` unary,
//!    `15 s` concurrent in `--full`) after explicit warmup instead of tiny 100-op bursts.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use postgres::{Client, NoTls, Statement};
use riffdb_auth::bootstrap_secret::BootstrapCredential as RetainedBootstrapCredential;
use riffdb_client_rust::{
    ApplicationClientError, ApplicationCommand, ApplicationContract, ApplicationErrorCode,
    ApplicationValue, AttemptBudget, BearerCredential, BootstrapCallMetadata,
    BootstrapCredential as TransportBootstrapCredential, CallMetadata, NamedQuery, QueryOptions,
    RiffDbClient, StableApplicationClient, app_v1, v1,
};
use riffdb_contract_compiler::compile_contract_source;
use riffdb_contract_ir::ContractBundle;
use riffdb_query_module::{
    ApplicationManifest, CompiledApplicationRole, NamedQuerySource, QueryModule,
    QueryModuleCandidate, QueryModuleName, QueryModuleVersion, compile_application_role,
};
use riffdb_types::{
    CanonicalVector, CapabilityGrantV1, CompiledLongPatternV1, LongPatternBoundsV1,
    LongPatternOperatorV1, LongPatternProfileV1,
};
use serde::{Deserialize, Serialize};
use tonic::transport::Endpoint;

use crate::{
    BASE_EPOCH_MS, ConcurrentComparisonCell, DAY_MS, LatencyDistribution, PostgresProfile,
    SpawnedRiffdbd, bootstrap_request, fresh_request_id_bytes, hex_encode, role_capability_request,
    timestamp_value, usd_value,
};

/// Schema version for JSON reports emitted by the fair comparison benchmark.
pub const FAIR_BENCH_SCHEMA_VERSION: &str = "riffdb.fair-postgres-comparison/v1";

/// Embedding dimensionality used across both RiffDB and PostgreSQL `pgvector` HNSW.
pub const FAIR_VECTOR_DIM: usize = 384;

const FAIR_CONTRACT_LINEAGE: &str = "FairPostgresBench";
const FAIR_CONTRACT_VERSION: u64 = 1;
const FAIR_MODULE_NAME: &str = "fair_postgres_bench";
const FAIR_MODULE_VERSION: u64 = 1;
const FAIR_ROLE_NAME: &str = "FairBenchApplication";

const FAIR_CONTRACT_SOURCE: &str = r#"
contract FairPostgresBench version 1 {
  entity SearchDoc {
    key (org_id: uuid, doc_id: u64)
    field project_id: string<32>
    field topic: string<32>
    field body: string<1024>
    vector_field embedding(384, cosine, (body), staleness_slo 60, model "fair-bench-384", current_version "v1", replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000, ann_threshold 64, recall_target_bps 9500)
    index by_org_doc (org_id, doc_id) cover (project_id, topic)
    text_index search((body weight 10), analyzer english_stem_v2, staleness_slo 60, replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000, result boolean_v1, max_terms 16, max_candidates 10000, max_results 2000)
  }

  entity DocProject {
    key (org_id: uuid, doc_id: u64, project_id: string<32>)
    field tier: string<32>
    index by_org_doc_project (org_id, doc_id, project_id) cover (tier)
    reference doc (org_id, doc_id) -> SearchDoc(org_id, doc_id)
  }

  entity ServiceLog {
    key (org_id: uuid, log_id: u64)
    field line: string<256>
    index by_org_log (org_id, log_id)
    pattern_index by_line_pattern(
      line, profile unicode_fold_v1,
      operators (equals, starts_with, ends_with, contains, like, ilike, not_like, not_ilike, matches_regex),
      max_source_bytes 256, max_matched_bytes 2048, max_rows 500,
      max_total_matched_bytes 16777216, max_grams_per_row 256,
      max_distinct_grams 65535, max_postings 262144, max_postings_bytes 16777216,
      max_pattern_bytes 256, max_pattern_atoms 128, max_candidates 500,
      max_verification_bytes 16777216, max_results 200, staleness_slo 60,
      replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000,
      retained_generations 8
    )
  }

  entity BillingInvoice {
    key (org_id: uuid, invoice_id: string<32>)
    field customer_tier: string<32>
    field status: string<32>
    field amount: money<USD>
    field discount: optional<money<USD>>
    field seats: optional<i64>
    field is_enterprise: bool
    field auto_pay: optional<bool>
    field issued_at: timestamp
    index by_org_issued_covering (org_id, issued_at, invoice_id) cover (amount, discount, seats, status, is_enterprise, auto_pay, customer_tier)
  }

  entity SlaTask {
    key (org_id: uuid, task_id: string<32>)
    field severity: string<32>
    field environment: string<32>
    field title: string<128>
    field duration_ms: i64
    field completed_at: timestamp
    index by_org_completed (org_id, completed_at, task_id) cover (severity, environment, title, duration_ms)
  }

  aggregate SearchDocs {
    root SearchDoc
    partition_by org_id
    conflict_key (org_id, doc_id)
  }

  aggregate DocProjects {
    root DocProject
    partition_by org_id
    conflict_key (org_id, doc_id, project_id)
  }

  aggregate ServiceLogs {
    root ServiceLog
    partition_by org_id
    conflict_key (org_id, log_id)
  }

  aggregate BillingInvoices {
    root BillingInvoice
    partition_by org_id
    conflict_key (org_id, invoice_id)
  }

  aggregate SlaTasks {
    root SlaTask
    partition_by org_id
    conflict_key (org_id, task_id)
  }

  command SeedSearchDoc {
    input idempotency_key: string<128>
    input org_id: uuid
    input doc_id: u64
    input project_id: string<32>
    input topic: string<32>
    input body: string<1024>
    input embedding: vector<384>
    input submitted_model: string<128>
    input submitted_version: string<128>
    idempotency_key idempotency_key
    create SearchDoc(org_id, doc_id) as d
      else DocExists { doc_id: doc_id }
    set d.project_id = project_id
    set d.topic = topic
    set d.body = body
    embed d.embedding = embedding from (submitted_model, submitted_version)
    return Created { doc_id: doc_id }
  }

  command SeedDocProject {
    input idempotency_key: string<128>
    input org_id: uuid
    input doc_id: u64
    input project_id: string<32>
    input tier: string<32>
    idempotency_key idempotency_key
    read SearchDoc(org_id, doc_id) as d else DocMissing { doc_id: doc_id }
    create DocProject(org_id, doc_id, project_id) as p
      else ProjectExists { project_id: project_id }
    set p.tier = tier
    return Created { project_id: project_id }
  }

  command SeedServiceLog {
    input idempotency_key: string<128>
    input org_id: uuid
    input log_id: u64
    input line: string<256>
    idempotency_key idempotency_key
    create ServiceLog(org_id, log_id) as l
      else LogExists { log_id: log_id }
    set l.line = line
    return Created { log_id: log_id }
  }

  command SeedBillingInvoice {
    input idempotency_key: string<128>
    input org_id: uuid
    input invoice_id: string<32>
    input customer_tier: string<32>
    input status: string<32>
    input amount: money<USD>
    input discount: optional<money<USD>>
    input seats: optional<i64>
    input is_enterprise: bool
    input auto_pay: optional<bool>
    input issued_at: timestamp
    idempotency_key idempotency_key
    create BillingInvoice(org_id, invoice_id) as inv
      else InvoiceExists { invoice_id: invoice_id }
    set inv.customer_tier = customer_tier
    set inv.status = status
    set inv.amount = amount
    set inv.discount = discount
    set inv.seats = seats
    set inv.is_enterprise = is_enterprise
    set inv.auto_pay = auto_pay
    set inv.issued_at = issued_at
    return Created { invoice_id: invoice_id }
  }

  command SeedSlaTask {
    input idempotency_key: string<128>
    input org_id: uuid
    input task_id: string<32>
    input severity: string<32>
    input environment: string<32>
    input title: string<128>
    input duration_ms: i64
    input completed_at: timestamp
    idempotency_key idempotency_key
    create SlaTask(org_id, task_id) as t
      else TaskExists { task_id: task_id }
    set t.severity = severity
    set t.environment = environment
    set t.title = title
    set t.duration_ms = duration_ms
    set t.completed_at = completed_at
    return Created { task_id: task_id }
  }
}
"#;

const QUERY_HNSW_VECTOR_TOPK_JOIN: &str = r#"
query HnswVectorTopkJoin($org_id: SearchDoc.org_id, $vec: SearchDoc.embedding) {
    source projected SearchDoc.embedding
    freshness causal inherit_session_commit true max_wait_ms 5000
    many docs from SearchDoc
        where org_id == $org_id
        nearest(embedding, $vec, 10)
    many projects from DocProject
        for each doc in docs
        where org_id == $org_id && doc_id == doc.doc_id
        order by project_id asc
        take 1 per doc
    return Found {
        docs: docs {
            doc_id
            project_id
            projects: projects { project_id tier }
        }
    }
    outcomes Found
}
"#;

const QUERY_FTS_BM25_SNIPPETS: &str = r#"
query FtsBm25Snippets(
    $org_id: SearchDoc.org_id,
    $query: SearchDoc.body,
    $limit: Limit<50> = 10,
    $offset: u64 = 0
) {
    many docs from SearchDoc
        where org_id == $org_id
        matching(search, conjunction, $query, riff_bm25_snippets_v1)
        order by doc_id asc
        take $limit offset $offset
    return Found {
        docs: docs {
            doc_id
            project_id
            body
        }
    }
    outcomes Found
}
"#;

const QUERY_HYBRID_TEXT_VECTOR_RERANK_RRF: &str = r#"
query HybridTextVectorRerankRrf(
    $org_id: SearchDoc.org_id,
    $query: SearchDoc.body,
    $query_vec: SearchDoc.embedding,
    $limit: Limit<50> = 10,
    $offset: u64 = 0
) {
    many docs from SearchDoc
        where org_id == $org_id
        matching(search, conjunction, $query, hybrid_rrf_snippets_v1(embedding, $query_vec))
        order by doc_id asc
        take $limit offset $offset
    return Found {
        docs: docs {
            doc_id
            project_id
            body
        }
    }
    outcomes Found
}
"#;

const QUERY_TRIGRAM_REGEX_SNIPPETS: &str = r#"
query TrigramRegexSnippets(
    $org_id: ServiceLog.org_id,
    $pattern: ServiceLog.line,
    $limit: Limit<50> = 50,
    $after: Cursor?
) {
    candidates matched_logs: ServiceLog.log_id
        from ServiceLog.log_id using by_line_pattern
            where org_id == $org_id
                && line matches_regex $pattern
        within 500
        else LimitExceeded

    many logs from ServiceLog
        where org_id == $org_id && log_id in matched_logs
        order by log_id asc
        take $limit after $after
        else LimitExceeded

    return Found {
        logs: logs {
            log_id
            line
        }
    }
    outcomes Found | LimitExceeded
}
"#;

const QUERY_BILLING_KPI_WINDOW: &str = r#"
query BillingKpiWindow(
    $org_id: BillingInvoice.org_id,
    $window_start: BillingInvoice.issued_at,
    $window_end: BillingInvoice.issued_at
) {
    many invoices from BillingInvoice
        where org_id == $org_id
          && issued_at >= $window_start
          && issued_at <= $window_end
        order by issued_at desc, invoice_id desc
        take 240

    aggregate summary from invoices {
        count() as invoice_count
        count() where status == "paid" as paid_count
        count() where status == "overdue" as overdue_count
        sum(amount) as gross_revenue
        sum(amount) where status == "paid" as paid_revenue
        sum(discount) where status == "paid" as discount_total
        sum(seats) where status == "paid" as paid_seats_total
        count() where status == "paid" && seats != null as paid_seats_count
        any(is_enterprise) where status == "overdue" as has_overdue_enterprise
        all(auto_pay) where status == "paid" as all_paid_autopay
    }

    return Found {
        summary: summary {
            invoice_count
            paid_count
            overdue_count
            gross_revenue
            paid_revenue
            discount_total
            paid_seats_total
            paid_seats_count
            has_overdue_enterprise
            all_paid_autopay
        }
    }
    outcomes Found
}
"#;

const QUERY_SLA_QUANTILES_WINDOW: &str = r#"
query SlaQuantilesWindow(
    $org_id: SlaTask.org_id,
    $window_start: SlaTask.completed_at,
    $window_end: SlaTask.completed_at,
    $breach_threshold_ms: SlaTask.duration_ms
) {
    many tasks from SlaTask
        where org_id == $org_id
          && completed_at >= $window_start
          && completed_at <= $window_end
        order by completed_at desc, task_id desc
        take 240

    aggregate sla_by_severity from tasks {
        group by severity
        count() as sample_count
        count() where duration_ms >= $breach_threshold_ms as breach_count
        median(duration_ms) as p50_ms
        p90(duration_ms) as p90_ms
        p95(duration_ms) as p95_ms
        p99(duration_ms) as p99_ms
        stddev(duration_ms) as stddev_ms
        first(title) as latest_title
        last(title) as oldest_title
        collect_distinct(environment) as environments
        order by p99_ms desc, severity asc
        take 8
    }

    return Found {
        sla_by_severity: sla_by_severity {
            severity
            sample_count
            breach_count
            p50_ms
            p90_ms
            p95_ms
            p99_ms
            stddev_ms
            latest_title
            oldest_title
            environments
        }
    }
    outcomes Found
}
"#;

const FAIR_QUERY_SOURCES: [(&str, &str); 6] = [
    ("BillingKpiWindow", QUERY_BILLING_KPI_WINDOW),
    ("FtsBm25Snippets", QUERY_FTS_BM25_SNIPPETS),
    ("HnswVectorTopkJoin", QUERY_HNSW_VECTOR_TOPK_JOIN),
    (
        "HybridTextVectorRerankRrf",
        QUERY_HYBRID_TEXT_VECTOR_RERANK_RRF,
    ),
    ("SlaQuantilesWindow", QUERY_SLA_QUANTILES_WINDOW),
    ("TrigramRegexSnippets", QUERY_TRIGRAM_REGEX_SNIPPETS),
];

/// Scale preset for the fair PostgreSQL 19 + `pgvector` benchmark.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FairScale {
    /// Fast end-to-end verification scale (1,600 384-dim docs, 600 logs, 1k invoices, 1k tasks).
    Smoke,
    /// Full steady-state benchmark scale (10,000 384-dim docs, 10,000 logs, 20,000 invoices, 20,000 tasks).
    Full,
}

impl FairScale {
    /// Stable scale identifier.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Smoke => "smoke",
            Self::Full => "full",
        }
    }

    /// Number of tenant organizations.
    #[must_use]
    pub const fn org_count(self) -> usize {
        match self {
            Self::Smoke => 2,
            Self::Full => 5,
        }
    }

    /// Search documents (with 384-dim embeddings) per organization.
    #[must_use]
    pub const fn docs_per_org(self) -> usize {
        match self {
            Self::Smoke => 800,
            Self::Full => 2_000,
        }
    }

    /// Structured log lines per organization (bounded to `pattern_index` `max_rows = 500` per partition).
    #[must_use]
    pub const fn logs_per_org(self) -> usize {
        match self {
            Self::Smoke => 300,
            Self::Full => 500,
        }
    }

    /// Billing invoices per organization.
    #[must_use]
    pub const fn invoices_per_org(self) -> usize {
        match self {
            Self::Smoke => 500,
            Self::Full => 4_000,
        }
    }

    /// SLA tasks per organization.
    #[must_use]
    pub const fn tasks_per_org(self) -> usize {
        match self {
            Self::Smoke => 500,
            Self::Full => 4_000,
        }
    }

    /// Distinct parameterized queries in each workload's rotating pool.
    #[must_use]
    pub const fn query_pool_size(self) -> usize {
        match self {
            Self::Smoke => 32,
            Self::Full => 64,
        }
    }

    /// Warmup duration before steady-state measurement starts.
    #[must_use]
    pub const fn warmup_duration(self) -> Duration {
        match self {
            Self::Smoke => Duration::from_millis(300),
            Self::Full => Duration::from_secs(2),
        }
    }

    /// Steady-state measurement window for each unary (`c = 1`) workload.
    #[must_use]
    pub const fn unary_duration(self) -> Duration {
        match self {
            Self::Smoke => Duration::from_secs(1),
            Self::Full => Duration::from_secs(5),
        }
    }

    /// Steady-state measurement window for each concurrent mix cell.
    #[must_use]
    pub const fn concurrent_duration(self) -> Duration {
        match self {
            Self::Smoke => Duration::from_secs(2),
            Self::Full => Duration::from_secs(15),
        }
    }

    /// Worker concurrency levels tested for the mixed workload.
    #[must_use]
    pub const fn concurrency_levels(self) -> &'static [usize] {
        match self {
            Self::Smoke => &[1, 4],
            Self::Full => &[1, 8, 32],
        }
    }
}

/// Closed list of fair head-to-head workloads.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FairWorkloadKind {
    /// Partitioned HNSW 384-dim cosine top-10 nearest neighbors + project join on both engines.
    HnswVectorTopkJoin,
    /// Native indexed English stemmed full-text search + snippets on both engines.
    FtsBm25Snippets,
    /// Text-admitted exact 384-dim cosine vector rerank + RRF + snippets (NOT HNSW on either side).
    HybridTextVectorRerankRrf,
    /// Trigram-indexed regex search + snippet extraction on both engines.
    TrigramRegexSnippets,
    /// Bounded 240-row time-window SLA quantiles + native SQL dispersion + tags over large task tables.
    SlaQuantilesWindow,
    /// Bounded 240-row time-window conditional billing KPI summary over large invoice tables.
    BillingKpiWindow,
}

impl FairWorkloadKind {
    /// All six fair comparison workloads in canonical order.
    pub const ALL: [Self; 6] = [
        Self::HnswVectorTopkJoin,
        Self::FtsBm25Snippets,
        Self::HybridTextVectorRerankRrf,
        Self::TrigramRegexSnippets,
        Self::SlaQuantilesWindow,
        Self::BillingKpiWindow,
    ];

    /// Stable snake_case identifier.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::HnswVectorTopkJoin => "hnsw_vector_topk_join",
            Self::FtsBm25Snippets => "fts_bm25_snippets",
            Self::HybridTextVectorRerankRrf => "hybrid_text_vector_rerank_rrf",
            Self::TrigramRegexSnippets => "trigram_regex_snippets",
            Self::SlaQuantilesWindow => "sla_quantiles_window",
            Self::BillingKpiWindow => "billing_kpi_window",
        }
    }

    /// Honest human-readable workload label (never conflating text-admitted rerank with HNSW).
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::HnswVectorTopkJoin => "HNSW Vector Top-10 + Project Join (384-dim cosine)",
            Self::FtsBm25Snippets => "Full-Text Search + Snippets (indexed FTS)",
            Self::HybridTextVectorRerankRrf => {
                "Hybrid Text-Admitted Vector Rerank RRF (384-dim, not HNSW)"
            }
            Self::TrigramRegexSnippets => "Trigram-Indexed Regex + Snippets",
            Self::SlaQuantilesWindow => "SLA Quantiles + Dispersion (240-row window)",
            Self::BillingKpiWindow => "Conditional Billing KPIs (240-row window)",
        }
    }

    /// Short methodology note describing what each engine runs.
    #[must_use]
    pub const fn methodology_note(self) -> &'static str {
        match self {
            Self::HnswVectorTopkJoin => {
                "RiffDB PartitionedHnswIndex nearest(k=10) vs PG19 pgvector list-partitioned HNSW (m=16, ef_construction=64, ef_search=64)"
            }
            Self::FtsBm25Snippets => {
                "RiffDB english_stem_v2 BM25 + snippets vs PG19 stored tsvector GIN + ts_rank_cd + ts_headline"
            }
            Self::HybridTextVectorRerankRrf => {
                "Both sides retrieve stemmed text hits first (RiffDB text_index vs PG19 GIN tsvector) then rerank those hits by exact 384-dim cosine + RRF (no HNSW)"
            }
            Self::TrigramRegexSnippets => {
                "RiffDB pattern_index 3-gram prefilter + Thompson NFA vs PG19 GiST gist_trgm_ops(siglen=256) + ~* + regexp_replace"
            }
            Self::SlaQuantilesWindow => {
                "RiffDB covering-index quantiles/stddev vs PG19 covering-index single-sort PERCENTILE_DISC(ARRAY[...]) + native STDDEV_POP"
            }
            Self::BillingKpiWindow => {
                "RiffDB covering-index conditional aggregates vs PG19 covering-index COUNT/SUM/BOOL FILTER aggregates"
            }
        }
    }
}

struct TopicSpec {
    slug: &'static str,
    terms: [&'static str; 4],
    sentence_a: &'static str,
    sentence_b: &'static str,
}

const TOPICS: [TopicSpec; 20] = [
    TopicSpec {
        slug: "raft_election",
        terms: ["raft", "quorum", "leader", "election"],
        sentence_a: "Consensus monitor observed repeated raft leader election churn while quorum heartbeats exceeded timeout budgets across availability zones.",
        sentence_b: "Operators inspected voter term transitions and follower append latency to stabilize cluster leadership.",
    },
    TopicSpec {
        slug: "wal_fsync",
        terms: ["journal", "fsync", "durability", "flush"],
        sentence_a: "Storage telemetry flagged elevated journal fsync tail latency during group durability flush intervals on primary NVMe volumes.",
        sentence_b: "Checkpoint pacing reduced write amplification while preserving synchronous commit guarantees.",
    },
    TopicSpec {
        slug: "tls_rotation",
        terms: ["certificate", "handshake", "rotation", "cipher"],
        sentence_a: "Edge ingress recorded intermittent certificate handshake refusals during automated rotation of mutual TLS leaf identities.",
        sentence_b: "Reloading the trust bundle restored cipher negotiation without dropping active client sessions.",
    },
    TopicSpec {
        slug: "grpc_flow",
        terms: ["stream", "backpressure", "window", "frame"],
        sentence_a: "Multiplexed transport diagnostics detected stream backpressure exhaustion when HTTP/2 flow control window updates stalled.",
        sentence_b: "Tuning frame buffer bounds eliminated head-of-line queuing across concurrent tenant sessions.",
    },
    TopicSpec {
        slug: "hnsw_recall",
        terms: ["vector", "neighbor", "embedding", "graph"],
        sentence_a: "Semantic search evaluation tracked vector neighbor recall drift after incremental embedding graph updates across dense clusters.",
        sentence_b: "Rebuilding upper graph layers restored cosine similarity accuracy within target latency budgets.",
    },
    TopicSpec {
        slug: "pool_exhaustion",
        terms: ["connection", "semaphore", "checkout", "timeout"],
        sentence_a: "Application gateways triggered connection semaphore saturation when checkout workers held idle transactions past deadline.",
        sentence_b: "Bounding pool checkout timeouts prevented cascading queue buildup during burst traffic.",
    },
    TopicSpec {
        slug: "snapshot_lag",
        terms: ["replica", "catchup", "snapshot", "watermark"],
        sentence_a: "Replication audit reported follower replica catchup lag while streaming incremental snapshot chunks behind primary watermark.",
        sentence_b: "Throttling background compaction freed read bandwidth for timely changelog convergence.",
    },
    TopicSpec {
        slug: "quota_throttle",
        terms: ["tenant", "ratelimit", "burst", "admission"],
        sentence_a: "Control plane metrics showed tenant ratelimit enforcement rejecting excess burst requests at the admission boundary.",
        sentence_b: "Fair-share token buckets isolated noisy workspaces from neighboring production workloads.",
    },
    TopicSpec {
        slug: "migration_backfill",
        terms: ["schema", "backfill", "lineage", "cutover"],
        sentence_a: "Online evolution tracker audited schema backfill progress across active lineage generations prior to version cutover.",
        sentence_b: "Dual-version forward shims kept legacy application binaries serving without downtime.",
    },
    TopicSpec {
        slug: "outbox_delivery",
        terms: ["webhook", "outbox", "delivery", "retry"],
        sentence_a: "Event dispatcher logged webhook outbox delivery backoff after downstream endpoints returned transient gateway errors.",
        sentence_b: "Idempotent retry tokens ensured exactly-once processing once remote receivers recovered.",
    },
    TopicSpec {
        slug: "saga_compensation",
        terms: ["workflow", "compensation", "rollback", "inventory"],
        sentence_a: "Orchestrator traced workflow compensation executing reverse rollback steps after downstream inventory reservation failed.",
        sentence_b: "Durable step receipts guaranteed deterministic recovery across coordinator restarts.",
    },
    TopicSpec {
        slug: "row_policy",
        terms: ["capability", "policy", "predicate", "isolation"],
        sentence_a: "Security verification audited capability policy predicate evaluation enforcing strict tenant row isolation on projections.",
        sentence_b: "Redaction guards stripped confidential fields prior to telemetry and diagnostic emission.",
    },
    TopicSpec {
        slug: "cursor_expiry",
        terms: ["pagination", "cursor", "continuation", "frontier"],
        sentence_a: "Query service returned bounded pagination cursor expiry notices when client continuation tokens outlived retention frontier.",
        sentence_b: "Restarting from the latest snapshot epoch preserved deterministic keyset ordering.",
    },
    TopicSpec {
        slug: "cache_eviction",
        terms: ["memory", "eviction", "resident", "allocator"],
        sentence_a: "Process profiler measured memory eviction pressure inside resident page caches under sustained multi-tenant allocator churn.",
        sentence_b: "Idle database hibernation reclaimed unused descriptors and lowered steady-state RSS.",
    },
    TopicSpec {
        slug: "backup_archive",
        terms: ["archive", "checksum", "restore", "bucket"],
        sentence_a: "Disaster recovery drill validated archive checksum manifests before executing point-in-time restore from object bucket storage.",
        sentence_b: "History incarnation fencing invalidated stale client cursors after offline recovery.",
    },
    TopicSpec {
        slug: "index_selectivity",
        terms: ["covering", "predicate", "cardinality", "planner"],
        sentence_a: "Query analyzer compared covering index predicate selectivity against skewed cardinality distributions in composite keys.",
        sentence_b: "Prefix alignment removed unnecessary heap lookups during bounded range scans.",
    },
    TopicSpec {
        slug: "mcp_gateway",
        terms: ["agent", "toolcall", "envelope", "provenance"],
        sentence_a: "Agent gateway recorded structured toolcall envelope validation and commit provenance attribution across autonomous sessions.",
        sentence_b: "Scoped capability lifetimes constrained unattended workflows to approved command surfaces.",
    },
    TopicSpec {
        slug: "billing_ledger",
        terms: ["invoice", "settlement", "ledger", "credit"],
        sentence_a: "Revenue pipeline reconciled invoice settlement entries against exact decimal ledger credits without floating-point rounding.",
        sentence_b: "Idempotency keys blocked duplicate debit attempts during network partition retries.",
    },
    TopicSpec {
        slug: "trigram_scanner",
        terms: ["pattern", "trigram", "regex", "matcher"],
        sentence_a: "Log indexer profiled pattern trigram candidate filtering ahead of linear-time regex matcher verification on alert streams.",
        sentence_b: "Mandatory gram extraction skipped over ninety percent of unrelated heartbeat lines.",
    },
    TopicSpec {
        slug: "quantile_rollup",
        terms: ["percentile", "dispersion", "cohort", "sla"],
        sentence_a: "Analytics aggregator computed percentile dispersion metrics by severity cohort to detect subtle SLA regressions.",
        sentence_b: "Bounded time windows kept tail latency predictable regardless of historical table depth.",
    },
];

const SERVICES: [&str; 8] = [
    "auth-edge",
    "billing-core",
    "search-indexer",
    "ledger-api",
    "agent-router",
    "sync-worker",
    "metrics-ingest",
    "control-plane",
];

const REGIONS: [&str; 4] = ["us-central1", "us-east4", "europe-west4", "asia-northeast1"];

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = x;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

fn rand_signed_unit(seed: u64) -> f32 {
    let bits = splitmix64(seed) >> 40; // 24-bit mantissa
    (bits as f32 / ((1_u32 << 24) as f32)) * 2.0 - 1.0
}

fn normalize_vector(mut v: Vec<f32>) -> Vec<f32> {
    let norm_sq: f64 = v.iter().map(|&x| f64::from(x) * f64::from(x)).sum();
    let inv = if norm_sq > 1e-12 {
        (1.0 / norm_sq.sqrt()) as f32
    } else {
        1.0
    };
    for x in &mut v {
        *x *= inv;
    }
    v
}

/// Generates a deterministic unit-normalized 384-dim semantic embedding clustered by topic
/// and sub-cluster so HNSW nearest-neighbor search has genuine cluster geometry.
fn deterministic_embedding(org_idx: usize, doc_id: u64, topic_idx: usize) -> Vec<f32> {
    let mut v = vec![0.0_f32; FAIR_VECTOR_DIM];
    // Strong topic centroid signal spread across 16 dedicated dimensions per topic (20 * 16 = 320).
    let base_dim = (topic_idx * 16) % FAIR_VECTOR_DIM;
    for offset in 0..16 {
        let sign = if (splitmix64((topic_idx as u64) * 97 + offset as u64) & 1) == 0 {
            1.0_f32
        } else {
            -1.0_f32
        };
        v[(base_dim + offset) % FAIR_VECTOR_DIM] += sign * 1.4;
    }
    // Secondary sub-cluster signal (8 sub-clusters per topic) across dims 320..384.
    let sub_cluster = (doc_id % 8) as usize;
    for offset in 0..8 {
        let d = 320 + ((sub_cluster * 8 + offset) % 64);
        v[d] += 0.65
            * rand_signed_unit(
                (topic_idx as u64) * 1009 + (sub_cluster as u64) * 31 + offset as u64,
            );
    }
    // Per-document perturbation across all 384 dimensions so neighbors have distinct rankings.
    let doc_seed = (org_idx as u64 + 1)
        .wrapping_mul(0x517c_c1b7_2722_0a95)
        .wrapping_add(doc_id.wrapping_mul(0x9e37_79b9));
    for (d, slot) in v.iter_mut().enumerate() {
        *slot +=
            0.22 * rand_signed_unit(doc_seed ^ ((d as u64).wrapping_mul(0x2545_f491_4f6c_dd1d)));
    }
    normalize_vector(v)
}

fn cosine_distance(a: &[f32], b: &[f32]) -> f64 {
    let mut dot = 0.0_f64;
    let mut na = 0.0_f64;
    let mut nb = 0.0_f64;
    for (&x, &y) in a.iter().zip(b.iter()) {
        let fx = f64::from(x);
        let fy = f64::from(y);
        dot += fx * fy;
        na += fx * fx;
        nb += fy * fy;
    }
    let denom = (na * nb).sqrt();
    if denom <= 1e-12 {
        1.0
    } else {
        1.0 - (dot / denom)
    }
}

fn format_pgvector_literal(vec: &[f32]) -> String {
    let mut out = String::with_capacity(vec.len() * 11 + 2);
    out.push('[');
    for (idx, val) in vec.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{val:.6}");
    }
    out.push(']');
    out
}

fn org_uuid_for(org_idx: usize) -> [u8; 16] {
    let mut b = [0u8; 16];
    b[0] = 0x01;
    b[1] = 0x9b;
    b[6] = 0x70;
    b[8] = 0x80;
    b[15] = (org_idx + 1) as u8;
    b
}

fn org_uuid_string(bytes: [u8; 16]) -> String {
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        bytes[6],
        bytes[7],
        bytes[8],
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15],
    )
}

fn regex_bounds_fair() -> LongPatternBoundsV1 {
    LongPatternBoundsV1::new(
        8_000, 144_000, 128, 1_000_000, 20_000, 100_000, 4_000_000, 10_000, 8_000, 144_000, 8_000,
        128, 1_000_000, 128,
    )
    .expect("long pattern bounds")
}

/// One seeded search document row.
#[derive(Clone, Debug)]
pub struct FairDocRow {
    /// Tenant UUID bytes.
    pub org_uuid: [u8; 16],
    /// Tenant UUID canonical text.
    pub org_id: String,
    /// Document numeric ID within tenant.
    pub doc_id: u64,
    /// Project ID (`proj-01`..`proj-08`).
    pub project_id: String,
    /// Project tier (`enterprise` or `growth`).
    pub project_tier: String,
    /// Semantic topic slug.
    pub topic: String,
    /// Multi-sentence incident text.
    pub body: String,
    /// Unit-normalized 384-dim embedding.
    pub embedding: Vec<f32>,
}

/// One seeded service log row.
#[derive(Clone, Debug)]
pub struct FairLogRow {
    /// Tenant UUID bytes.
    pub org_uuid: [u8; 16],
    /// Tenant UUID canonical text.
    pub org_id: String,
    /// Log numeric ID within tenant.
    pub log_id: u64,
    /// Structured log line.
    pub line: String,
}

/// One seeded billing invoice row.
#[derive(Clone, Debug)]
pub struct FairInvoiceRow {
    /// Tenant UUID bytes.
    pub org_uuid: [u8; 16],
    /// Tenant UUID canonical text.
    pub org_id: String,
    /// Invoice identifier.
    pub invoice_id: String,
    /// Customer tier.
    pub customer_tier: String,
    /// Invoice status (`paid`, `overdue`, `open`).
    pub status: String,
    /// Amount in cents.
    pub amount_cents: i128,
    /// Optional discount in cents.
    pub discount_cents: Option<i128>,
    /// Optional seat count.
    pub seats: Option<i64>,
    /// Enterprise flag.
    pub is_enterprise: bool,
    /// Optional auto-pay flag.
    pub auto_pay: Option<bool>,
    /// Issued timestamp in UTC ms.
    pub issued_at_ms: i64,
}

/// One seeded SLA task row.
#[derive(Clone, Debug)]
pub struct FairTaskRow {
    /// Tenant UUID bytes.
    pub org_uuid: [u8; 16],
    /// Tenant UUID canonical text.
    pub org_id: String,
    /// Task identifier.
    pub task_id: String,
    /// Severity level (`sev1`..`sev4`).
    pub severity: String,
    /// Environment name.
    pub environment: String,
    /// Task title.
    pub title: String,
    /// Resolution duration in milliseconds.
    pub duration_ms: i64,
    /// Completed timestamp in UTC ms.
    pub completed_at_ms: i64,
}

/// One parameterized vector query with exact brute-force top-10 ground truth.
#[derive(Clone, Debug)]
pub struct FairVectorQuery {
    /// Tenant UUID bytes.
    pub org_uuid: [u8; 16],
    /// Tenant UUID canonical text.
    pub org_id: String,
    /// Query 384-dim unit vector.
    pub vec: Vec<f32>,
    /// Pre-formatted pgvector literal (`[v0,v1,...]`).
    pub pg_vec_literal: String,
    /// Brute-force exact cosine top-10 `doc_id`s in this tenant (for Recall@10 scoring).
    pub exact_top10_doc_ids: Vec<u64>,
}

/// One parameterized text / hybrid query.
#[derive(Clone, Debug)]
pub struct FairTextQuery {
    /// Tenant UUID bytes.
    pub org_uuid: [u8; 16],
    /// Tenant UUID canonical text.
    pub org_id: String,
    /// Two-word English query matching 5%–10% of tenant docs.
    pub text: String,
    /// Corresponding 384-dim topic query vector for hybrid rerank.
    pub vec: Vec<f32>,
    /// Pre-formatted pgvector literal.
    pub pg_vec_literal: String,
}

/// One parameterized regex query.
#[derive(Clone, Debug)]
pub struct FairRegexQuery {
    /// Tenant UUID bytes.
    pub org_uuid: [u8; 16],
    /// Tenant UUID canonical text.
    pub org_id: String,
    /// Bounded regex pattern.
    pub pattern: String,
}

/// One parameterized bounded time-window analytics query.
#[derive(Clone, Debug)]
pub struct FairWindowQuery {
    /// Tenant UUID bytes.
    pub org_uuid: [u8; 16],
    /// Tenant UUID canonical text.
    pub org_id: String,
    /// Inclusive window start (UTC ms).
    pub window_start_ms: i64,
    /// Inclusive window end (UTC ms).
    pub window_end_ms: i64,
}

/// Complete deterministic multi-tenant dataset and rotating query pools.
#[derive(Clone, Debug)]
pub struct FairDataset {
    /// Scale preset.
    pub scale: FairScale,
    /// Seeded organization UUID bytes + text.
    pub orgs: Vec<([u8; 16], String)>,
    /// Seeded search documents.
    pub docs: Vec<FairDocRow>,
    /// Seeded service logs.
    pub logs: Vec<FairLogRow>,
    /// Seeded billing invoices.
    pub invoices: Vec<FairInvoiceRow>,
    /// Seeded SLA tasks.
    pub tasks: Vec<FairTaskRow>,
    /// Rotating vector query pool with exact ground truth.
    pub vector_queries: Vec<FairVectorQuery>,
    /// Rotating FTS & hybrid query pool.
    pub text_queries: Vec<FairTextQuery>,
    /// Rotating regex query pool.
    pub regex_queries: Vec<FairRegexQuery>,
    /// Rotating time-window analytics query pool.
    pub window_queries: Vec<FairWindowQuery>,
}

impl FairDataset {
    /// Deterministically generates the dataset and exact top-10 ground truth for `scale`.
    #[must_use]
    pub fn generate(scale: FairScale) -> Self {
        let org_count = scale.org_count();
        let docs_per_org = scale.docs_per_org();
        let logs_per_org = scale.logs_per_org();
        let invoices_per_org = scale.invoices_per_org();
        let tasks_per_org = scale.tasks_per_org();

        let mut orgs = Vec::with_capacity(org_count);
        let mut docs = Vec::with_capacity(org_count * docs_per_org);
        let mut logs = Vec::with_capacity(org_count * logs_per_org);
        let mut invoices = Vec::with_capacity(org_count * invoices_per_org);
        let mut tasks = Vec::with_capacity(org_count * tasks_per_org);

        let tiers = ["enterprise", "growth", "starter"];
        let severities = ["sev1", "sev2", "sev3", "sev4"];
        let environments = ["prod-us", "prod-eu", "prod-ap", "staging"];

        for org_idx in 0..org_count {
            let org_uuid = org_uuid_for(org_idx);
            let org_id = org_uuid_string(org_uuid);
            orgs.push((org_uuid, org_id.clone()));

            for doc_num in 1..=docs_per_org {
                let doc_id = doc_num as u64;
                let topic_idx = (doc_num - 1 + org_idx * 3) % TOPICS.len();
                let topic = &TOPICS[topic_idx];
                let proj_num = ((doc_num - 1) % 8) + 1;
                let project_id = format!("proj-{proj_num:02}");
                let project_tier = if proj_num % 2 == 0 {
                    "enterprise"
                } else {
                    "growth"
                }
                .to_owned();
                let service = SERVICES[(doc_num + org_idx) % SERVICES.len()];
                let region = REGIONS[(doc_num / 3 + org_idx) % REGIONS.len()];
                let body = format!(
                    "Incident {doc_id:05} on {service} in {region}: {} {}",
                    topic.sentence_a, topic.sentence_b
                );
                let embedding = deterministic_embedding(org_idx, doc_id, topic_idx);
                docs.push(FairDocRow {
                    org_uuid,
                    org_id: org_id.clone(),
                    doc_id,
                    project_id,
                    project_tier,
                    topic: topic.slug.to_owned(),
                    body,
                    embedding,
                });
            }

            // 8 distinct alert patterns (~1.25% selectivity each -> ~25 hits per 2,000 logs),
            // remainder ordinary heartbeat/metric lines so trigram prefiltering skips >95% of rows.
            for log_num in 1..=logs_per_org {
                let log_id = log_num as u64;
                let line = if log_num % 80 < 8 {
                    let bucket = log_num % 8;
                    let kind = if log_num % 2 == 0 { "lease" } else { "quorum" };
                    let conn = 4000 + bucket * 10 + (log_num % 10);
                    format!(
                        "error [conn-{conn:04}] svc={} region={} leader {kind} timeout seq={log_id}",
                        SERVICES[bucket],
                        REGIONS[bucket % REGIONS.len()]
                    )
                } else {
                    let svc = SERVICES[log_num % SERVICES.len()];
                    format!(
                        "info [conn-{:04}] svc={svc} heartbeat ok latency_us={}",
                        1000 + (log_num % 900),
                        120 + (log_num % 400)
                    )
                };
                logs.push(FairLogRow {
                    org_uuid,
                    org_id: org_id.clone(),
                    log_id,
                    line,
                });
            }

            // Spread invoices across 30 days so sliding 5-day windows scan bounded subsets of 4,000 rows.
            for inv_idx in 0..invoices_per_org {
                let inv_num = inv_idx + 1;
                let invoice_id = format!("inv-{inv_num:05}");
                let day_offset = (inv_idx % 30) as i64;
                let intra_day_ms = ((inv_idx * 1_733) % 80_000) as i64 * 1_000;
                let issued_at_ms = BASE_EPOCH_MS + day_offset * DAY_MS + intra_day_ms;
                let customer_tier = tiers[(inv_idx + org_idx) % tiers.len()].to_owned();
                let is_enterprise = customer_tier == "enterprise";
                let status = match inv_idx % 5 {
                    0..=2 => "paid",
                    3 => "overdue",
                    _ => "open",
                }
                .to_owned();
                let base_cents = match customer_tier.as_str() {
                    "enterprise" => 250_000_i128,
                    "growth" => 85_000_i128,
                    _ => 24_000_i128,
                };
                let amount_cents =
                    base_cents + ((inv_idx as i128 * 3_750) + (org_idx as i128 * 11_200));
                let discount_cents = if inv_idx % 3 == 0 {
                    None
                } else {
                    Some((amount_cents / 20) + ((inv_idx as i128 % 7) * 125))
                };
                let seats = if inv_idx % 4 == 0 {
                    None
                } else {
                    Some(10 + ((inv_idx as i64 * 7 + org_idx as i64 * 3) % 190))
                };
                let auto_pay = if inv_idx % 6 == 0 {
                    None
                } else if status == "paid" {
                    Some(inv_idx % 5 != 1)
                } else {
                    Some(inv_idx % 2 == 0)
                };
                invoices.push(FairInvoiceRow {
                    org_uuid,
                    org_id: org_id.clone(),
                    invoice_id,
                    customer_tier,
                    status,
                    amount_cents,
                    discount_cents,
                    seats,
                    is_enterprise,
                    auto_pay,
                    issued_at_ms,
                });
            }

            // Spread SLA tasks across 30 days.
            for task_idx in 0..tasks_per_org {
                let task_num = task_idx + 1;
                let task_id = format!("task-{task_num:05}");
                let day_offset = (task_idx % 30) as i64;
                let intra_day_ms = ((task_idx * 2_111) % 80_000) as i64 * 1_000;
                let completed_at_ms = BASE_EPOCH_MS + day_offset * DAY_MS + intra_day_ms;
                let severity = severities[(task_idx + org_idx) % severities.len()].to_owned();
                let environment =
                    environments[(task_idx / 2 + org_idx) % environments.len()].to_owned();
                let duration_ms =
                    120_000 + ((task_idx as i64 * 53_117 + org_idx as i64 * 91_009) % 7_200_000);
                let title = format!("{severity} {environment} remediation #{task_num:05}");
                tasks.push(FairTaskRow {
                    org_uuid,
                    org_id: org_id.clone(),
                    task_id,
                    severity,
                    environment,
                    title,
                    duration_ms,
                    completed_at_ms,
                });
            }
        }

        // Build rotating parameterized query pools (32 smoke / 64 full) across all orgs & topics.
        let pool_size = scale.query_pool_size();
        let mut vector_queries = Vec::with_capacity(pool_size);
        let mut text_queries = Vec::with_capacity(pool_size);
        let mut regex_queries = Vec::with_capacity(pool_size);
        let mut window_queries = Vec::with_capacity(pool_size);

        for q_idx in 0..pool_size {
            let org_idx = q_idx % org_count;
            let (org_uuid, ref org_id) = orgs[org_idx];
            let topic_idx = q_idx % TOPICS.len();
            let topic = &TOPICS[topic_idx];

            // Query vector: perturbed topic embedding (distinct from any single seeded doc).
            let q_vec = deterministic_embedding(org_idx + 99, 100_000 + q_idx as u64, topic_idx);
            let pg_vec_literal = format_pgvector_literal(&q_vec);

            // Compute exact brute-force top-10 cosine nearest neighbors in this org for Recall@10.
            let org_slice_start = org_idx * docs_per_org;
            let org_slice = &docs[org_slice_start..org_slice_start + docs_per_org];
            let mut scored: Vec<(f64, u64)> = org_slice
                .iter()
                .map(|doc| (cosine_distance(&doc.embedding, &q_vec), doc.doc_id))
                .collect();
            scored.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
            let exact_top10_doc_ids = scored.iter().take(10).map(|(_, id)| *id).collect();

            vector_queries.push(FairVectorQuery {
                org_uuid,
                org_id: org_id.clone(),
                vec: q_vec.clone(),
                pg_vec_literal: pg_vec_literal.clone(),
                exact_top10_doc_ids,
            });

            // Two-term English FTS query drawn from this topic's vocabulary.
            let t0 = topic.terms[q_idx % 2];
            let t1 = topic.terms[2 + (q_idx / 2) % 2];
            text_queries.push(FairTextQuery {
                org_uuid,
                org_id: org_id.clone(),
                text: format!("{t0} {t1}"),
                vec: q_vec,
                pg_vec_literal,
            });

            // Rotating trigram-indexed regex targeting one of the 8 alert buckets.
            let bucket = q_idx % 8;
            let pattern = format!(
                r"error \[conn-40{bucket}[0-9]\] svc={} region={} leader (lease|quorum) timeout",
                SERVICES[bucket],
                REGIONS[bucket % REGIONS.len()]
            );
            regex_queries.push(FairRegexQuery {
                org_uuid,
                org_id: org_id.clone(),
                pattern,
            });

            // Rotating 10-day sliding time window within the 30-day dataset.
            let start_day = (q_idx % 20) as i64;
            let window_start_ms = BASE_EPOCH_MS + start_day * DAY_MS;
            let window_end_ms = window_start_ms + 10 * DAY_MS;
            window_queries.push(FairWindowQuery {
                org_uuid,
                org_id: org_id.clone(),
                window_start_ms,
                window_end_ms,
            });
        }

        Self {
            scale,
            orgs,
            docs,
            logs,
            invoices,
            tasks,
            vector_queries,
            text_queries,
            regex_queries,
            window_queries,
        }
    }
}

/// Compiled contract, query module, manifest, and application role for the fair benchmark.
pub struct CompiledFairArtifacts {
    /// Compiled contract bundle.
    pub contract: ContractBundle,
    /// Compiled query module.
    pub query_module: QueryModule,
    /// Application manifest.
    pub manifest: ApplicationManifest,
    /// Compiled least-privilege application role.
    pub role: CompiledApplicationRole,
}

/// Compiles and validates the fair benchmark contract, query module, manifest, and role offline.
pub fn compile_fair_artifacts() -> Result<CompiledFairArtifacts, String> {
    let contract = compile_contract_source(FAIR_CONTRACT_SOURCE)
        .map_err(|diagnostics| format!("fair contract compile failed: {diagnostics:?}"))?;
    let queries = FAIR_QUERY_SOURCES
        .iter()
        .map(|(name, source)| NamedQuerySource::new(*name, *source).map_err(|e| format!("{e}")))
        .collect::<Result<Vec<_>, _>>()?;
    let candidate = QueryModuleCandidate::new(
        QueryModuleName::new(FAIR_MODULE_NAME).map_err(|e| format!("{e}"))?,
        QueryModuleVersion::new(FAIR_MODULE_VERSION)
            .ok_or_else(|| "invalid module version".to_owned())?,
        queries,
    )
    .map_err(|e| format!("{e}"))?;
    let query_module = QueryModule::compile(candidate, &contract)
        .map_err(|e| format!("fair query module compile: {e:?}"))?;

    let contract_hash_hex = hex_encode(contract.bundle_hash().as_bytes());
    let module_hash_hex = hex_encode(query_module.identity().as_bytes());
    let query_entries: Vec<serde_json::Value> = FAIR_QUERY_SOURCES
        .iter()
        .map(|(name, _)| {
            serde_json::json!({
                "name": name,
                "source": format!("queries/{FAIR_MODULE_NAME}/{name}.riffq")
            })
        })
        .collect();
    let query_names: Vec<&str> = FAIR_QUERY_SOURCES.iter().map(|(name, _)| *name).collect();
    let manifest_json = serde_json::json!({
        "application": "fair-postgres-bench",
        "contract": {
            "bundle_hash": contract_hash_hex,
            "lineage": FAIR_CONTRACT_LINEAGE,
            "source": "contracts/fair_postgres_bench.riff",
            "version": FAIR_CONTRACT_VERSION
        },
        "generation": {
            "mcp": "fixtures/query-modules/fair_postgres_bench.mcp.json",
            "rust": "fixtures/query-modules/fair_postgres_bench.rs",
            "typescript": "clients/typescript/fair_postgres_bench/client.ts"
        },
        "query_modules": [
            {
                "module_hash": module_hash_hex,
                "name": FAIR_MODULE_NAME,
                "queries": query_entries,
                "version": FAIR_MODULE_VERSION
            }
        ],
        "roles": [
            {
                "commands": [
                    "SeedBillingInvoice",
                    "SeedDocProject",
                    "SeedSearchDoc",
                    "SeedServiceLog",
                    "SeedSlaTask"
                ],
                "environment": "development",
                "name": FAIR_ROLE_NAME,
                "queries": query_names,
                "tenant_scope": "global"
            }
        ],
        "schema": "riffdb.application-manifest/v1",
        "seed_inputs": ["examples/ticketdesk/seed/dev.jsonl"]
    });
    let manifest = ApplicationManifest::parse(&manifest_json.to_string())
        .map_err(|e| format!("fair manifest parse failed: {e:?}"))?;
    let role = compile_application_role(
        &manifest,
        FAIR_ROLE_NAME,
        None,
        &contract,
        std::slice::from_ref(&query_module),
    )
    .map_err(|e| format!("fair compile_application_role failed: {e:?}"))?;

    Ok(CompiledFairArtifacts {
        contract,
        query_module,
        manifest,
        role,
    })
}

/// Captured PostgreSQL `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` summary for one workload.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PostgresExplainSummary {
    /// Workload identifier.
    pub workload: FairWorkloadKind,
    /// PostgreSQL profile inspected.
    pub profile: PostgresProfile,
    /// Distinct scan/join node types observed in the plan tree.
    pub node_types: Vec<String>,
    /// Distinct index names used in the plan tree.
    pub indexes_used: Vec<String>,
    /// Whether any `Seq Scan` node appeared on a data table.
    pub has_seq_scan: bool,
    /// Total execution time reported by `EXPLAIN ANALYZE` in milliseconds.
    pub execution_time_ms: f64,
}

/// Measured Recall@10 vs brute-force exact cosine ground truth across the query pool.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HnswRecallReport {
    /// Number of distinct 384-dim query vectors evaluated.
    pub queries_evaluated: usize,
    /// Mean Recall@10 for RiffDB `PartitionedHnswIndex`.
    pub riffdb_recall_at_10: f64,
    /// Mean Recall@10 for PostgreSQL `pgvector` HNSW (`ef_search = 64`).
    pub postgres_pgvector_recall_at_10: f64,
}

/// Unary (`c = 1`) steady-state comparison cell for one fair workload.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FairUnaryComparison {
    /// Workload identifier.
    pub workload: FairWorkloadKind,
    /// Honest workload label.
    pub label: String,
    /// Concise methodology description of both engines' plans.
    pub methodology_note: String,
    /// Live `riffdbd` public gRPC latency distribution.
    pub riffdb_grpc: LatencyDistribution,
    /// Native PostgreSQL 19 `minimal` latency distribution.
    pub postgres_minimal: LatencyDistribution,
    /// Native PostgreSQL 19 `safe-app` (in-statement auth) latency distribution.
    pub postgres_safe_app: LatencyDistribution,
}

/// Dataset & timing disclosure embedded in every fair benchmark report.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FairDatasetDisclosure {
    /// Scale preset (`smoke` or `full`).
    pub scale: String,
    /// Number of tenant organizations.
    pub org_count: usize,
    /// Total search documents with 384-dim embeddings.
    pub total_docs: usize,
    /// Embedding dimensionality (`384`).
    pub vector_dim: usize,
    /// Total structured log lines.
    pub total_logs: usize,
    /// Total billing invoices.
    pub total_invoices: usize,
    /// Total SLA tasks.
    pub total_tasks: usize,
    /// Rotating distinct queries per workload.
    pub query_pool_size: usize,
    /// Warmup duration in milliseconds.
    pub warmup_ms: u64,
    /// Unary measurement window in milliseconds.
    pub unary_duration_ms: u64,
    /// Concurrent measurement window in milliseconds.
    pub concurrent_duration_ms: u64,
}

/// Concurrent mixed-workload comparison under active cross-tenant durable background writes.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FairCrossTenantWriteCell {
    /// Number of concurrent reader workers across orgs `0..(org_count - 1)`.
    pub reader_concurrency: usize,
    /// Number of dedicated background writer workers committing durable inserts to the isolated last org.
    pub writer_concurrency: usize,
    /// Live `riffdbd` reader latency distribution during concurrent cross-tenant writes.
    pub riffdb: LatencyDistribution,
    /// Durable cross-tenant writes committed on RiffDB during the timed window.
    pub riffdb_bg_writes: u64,
    /// PostgreSQL `minimal` reader latency distribution during concurrent cross-tenant writes.
    pub postgres_minimal: LatencyDistribution,
    /// Durable cross-tenant writes committed on PostgreSQL `minimal` during the timed window.
    pub postgres_minimal_bg_writes: u64,
    /// PostgreSQL `safe-app` reader latency distribution during concurrent cross-tenant writes.
    pub postgres_safe_app: LatencyDistribution,
    /// Durable cross-tenant writes committed on PostgreSQL `safe-app` during the timed window.
    pub postgres_safe_app_bg_writes: u64,
}

/// Complete JSON report emitted by `riffdb-saas-query-bench fair`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FairBenchmarkReport {
    /// Schema version (`riffdb.fair-postgres-comparison/v1`).
    pub schema: String,
    /// Dataset & measurement disclosure.
    pub disclosure: FairDatasetDisclosure,
    /// PostgreSQL server version string.
    pub postgres_version: String,
    /// Installed `pgvector` extension version.
    pub pgvector_version: String,
    /// Seed duration for RiffDB (milliseconds).
    pub riffdb_seed_ms: u64,
    /// Seed + index build duration for PostgreSQL (milliseconds).
    pub postgres_seed_ms: u64,
    /// Measured HNSW Recall@10 across the query pool on both engines.
    pub hnsw_recall: HnswRecallReport,
    /// Verified PostgreSQL `EXPLAIN (ANALYZE)` plan summaries proving index usage.
    pub postgres_plans: Vec<PostgresExplainSummary>,
    /// Unary (`c = 1`) steady-state comparison across all 6 workloads.
    pub unary_workloads: Vec<FairUnaryComparison>,
    /// Unary (`c = 1`) uncached unique-window analytics comparison (0% scan-row/index-page cache hits).
    #[serde(default)]
    pub uncached_window_workloads: Vec<FairUnaryComparison>,
    /// Concurrent mixed-workload steady-state comparison (`c = 1, 8, 32`).
    pub concurrent_cells: Vec<ConcurrentComparisonCell>,
    /// Concurrent mixed-workload comparison under active cross-tenant background writes.
    #[serde(default)]
    pub cross_tenant_write_mixed: Option<FairCrossTenantWriteCell>,
}

// ---------------------------------------------------------------------------
// Live RiffDB gRPC runner
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct FairRiffdbRunner {
    endpoint: Endpoint,
    admin_auth: CallMetadata,
    role_grant: CapabilityGrantV1,
    transport: StableApplicationClient,
    metadata: CallMetadata,
    attempts: AttemptBudget,
    contract_bundle_hash: [u8; 32],
    query_module_hash: [u8; 32],
}

impl FairRiffdbRunner {
    async fn setup_and_seed(
        endpoint_url: &str,
        credential: &RetainedBootstrapCredential,
        dataset: &FairDataset,
    ) -> Result<(Self, Duration), String> {
        let artifacts = compile_fair_artifacts()?;
        let endpoint = Endpoint::from_shared(endpoint_url.to_owned())
            .map_err(|e| format!("invalid endpoint {endpoint_url}: {e}"))?
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(120))
            .tcp_nodelay(true);

        let mut admin_client = RiffDbClient::connect(endpoint.clone())
            .await
            .map_err(|e| format!("RiffDbClient connect failed: {e}"))?;

        let bootstrap_token = std::str::from_utf8(credential.token().expose_secret())
            .map_err(|e| format!("bootstrap token utf8: {e}"))?;
        let bootstrap_metadata = BootstrapCallMetadata::new(
            TransportBootstrapCredential::new(bootstrap_token).map_err(|e| format!("{e}"))?,
        );
        let admin_auth = CallMetadata::authenticated(
            BearerCredential::new(bootstrap_token).map_err(|e| format!("{e}"))?,
        );

        let created = admin_client
            .create_bootstrap_capability(bootstrap_request(credential)?, &bootstrap_metadata)
            .await
            .map_err(|e| format!("create_bootstrap_capability: {e}"))?;
        let Some(v1::create_capability_response::Result::Bootstrap(boot_res)) = created.result
        else {
            return Err("bootstrap capability response was not Bootstrap".to_owned());
        };
        let Some(v1::bootstrap_create_capability_result::Result::Created(_)) = boot_res.result
        else {
            return Err("bootstrap capability was not newly created".to_owned());
        };

        let deployed_contract = admin_client
            .deploy_contract(
                v1::DeployContractRequest {
                    request_id: fresh_request_id_bytes()?,
                    source: FAIR_CONTRACT_SOURCE.to_owned(),
                    expected_active_version: None,
                    expected_active_bundle_hash: Vec::new(),
                    expected_candidate_bundle_hash: Vec::new(),
                    retire_serving_versions_before: None,
                },
                &admin_auth,
            )
            .await
            .map_err(|e| format!("deploy_contract: {e}"))?;
        let Some(v1::deploy_contract_response::Result::Activated(activated_contract)) =
            deployed_contract.result
        else {
            return Err(format!(
                "deploy_contract did not activate: {deployed_contract:?}"
            ));
        };
        let contract_bundle_hash: [u8; 32] =
            activated_contract
                .bundle_hash
                .as_slice()
                .try_into()
                .map_err(|_| "invalid bundle_hash length".to_owned())?;

        let deployed_module = admin_client
            .deploy_query_module(
                app_v1::DeployQueryModuleRequest {
                    contract: Some(app_v1::ContractSelector {
                        lineage: FAIR_CONTRACT_LINEAGE.to_owned(),
                        version: FAIR_CONTRACT_VERSION,
                        bundle_hash: Vec::new(),
                    }),
                    module_name: FAIR_MODULE_NAME.to_owned(),
                    module_version: FAIR_MODULE_VERSION,
                    queries: FAIR_QUERY_SOURCES
                        .iter()
                        .map(|(name, source)| app_v1::NamedQuerySource {
                            name: (*name).to_owned(),
                            source: (*source).to_owned(),
                        })
                        .collect(),
                    request_id: fresh_request_id_bytes()?,
                    expected_active: Some(
                        app_v1::deploy_query_module_request::ExpectedActive::AnyActive(true),
                    ),
                },
                &admin_auth,
            )
            .await
            .map_err(|e| format!("deploy_query_module: {e}"))?;
        let Some(active_module) = deployed_module.module else {
            return Err(format!(
                "deploy_query_module did not activate: {deployed_module:?}"
            ));
        };
        let query_module_hash: [u8; 32] = active_module
            .module_hash
            .as_slice()
            .try_into()
            .map_err(|_| "invalid module_hash length".to_owned())?;

        let role_cap_resp = admin_client
            .create_capability(
                role_capability_request(artifacts.role.internal_grant())?,
                &admin_auth,
            )
            .await
            .map_err(|e| format!("create_capability: {e}"))?;
        let Some(v1::create_capability_response::Result::Normal(normal_res)) = role_cap_resp.result
        else {
            return Err("role capability response was not Normal".to_owned());
        };
        let Some(v1::normal_create_capability_result::Result::Created(created_cap)) =
            normal_res.result
        else {
            return Err("role capability was not Created".to_owned());
        };

        let transport = StableApplicationClient::connect(endpoint.clone())
            .await
            .map_err(|e| format!("StableApplicationClient connect: {e}"))?;
        let metadata = CallMetadata::authenticated(
            BearerCredential::new(&created_cap.token).map_err(|e| format!("{e}"))?,
        );
        let attempts = AttemptBudget::new(3).ok_or_else(|| "invalid AttemptBudget".to_owned())?;

        let runner = Self {
            endpoint,
            admin_auth,
            role_grant: artifacts.role.internal_grant().clone(),
            transport,
            metadata,
            attempts,
            contract_bundle_hash,
            query_module_hash,
        };

        let seed_t0 = Instant::now();
        runner.seed_all(dataset).await?;
        runner.await_projections_ready(dataset).await?;
        let seed_elapsed = seed_t0.elapsed();

        Ok((runner, seed_elapsed))
    }

    async fn fresh_worker_session(&self) -> Result<Self, String> {
        let mut admin_client = RiffDbClient::connect(self.endpoint.clone())
            .await
            .map_err(|e| format!("fresh_worker_session admin connect: {e}"))?;
        let role_cap_resp = admin_client
            .create_capability(role_capability_request(&self.role_grant)?, &self.admin_auth)
            .await
            .map_err(|e| format!("fresh_worker_session create_capability: {e}"))?;
        let Some(v1::create_capability_response::Result::Normal(normal_res)) = role_cap_resp.result
        else {
            return Err("worker role capability response was not Normal".to_owned());
        };
        let Some(v1::normal_create_capability_result::Result::Created(created_cap)) =
            normal_res.result
        else {
            return Err("worker role capability was not Created".to_owned());
        };
        let metadata = CallMetadata::authenticated(
            BearerCredential::new(&created_cap.token).map_err(|e| format!("{e}"))?,
        );
        let transport = StableApplicationClient::connect(self.endpoint.clone())
            .await
            .map_err(|e| format!("fresh_worker_session connect: {e}"))?;
        Ok(Self {
            endpoint: self.endpoint.clone(),
            admin_auth: self.admin_auth.clone(),
            role_grant: self.role_grant.clone(),
            transport,
            metadata,
            attempts: self.attempts,
            contract_bundle_hash: self.contract_bundle_hash,
            query_module_hash: self.query_module_hash,
        })
    }

    async fn run_command_wave(&self, commands: Vec<ApplicationCommand>) -> Result<(), String> {
        let semaphore = Arc::new(tokio::sync::Semaphore::new(64));
        let mut handles = Vec::with_capacity(commands.len());
        for cmd in commands {
            let sem = Arc::clone(&semaphore);
            let mut transport = self.transport.clone();
            let metadata = self.metadata.clone();
            let attempts = self.attempts;
            handles.push(tokio::spawn(async move {
                let _permit = sem.acquire_owned().await.map_err(|e| format!("{e}"))?;
                let resp = transport
                    .execute_command(cmd, attempts, &metadata)
                    .await
                    .map_err(|e| format!("fair seed execute_command: {e}"))?;
                if resp.outcome.as_deref() != Some("Created") {
                    return Err(format!("unexpected fair seed outcome: {:?}", resp.outcome));
                }
                Ok::<(), String>(())
            }));
        }
        for handle in handles {
            handle
                .await
                .map_err(|e| format!("fair seed task join: {e}"))??;
        }
        Ok(())
    }

    async fn seed_all(&self, dataset: &FairDataset) -> Result<(), String> {
        // Wave 1: root entities (SearchDoc, ServiceLog, BillingInvoice, SlaTask).
        let mut root_commands = Vec::with_capacity(
            dataset.docs.len() + dataset.logs.len() + dataset.invoices.len() + dataset.tasks.len(),
        );
        for doc in &dataset.docs {
            let vec = CanonicalVector::new(doc.embedding.clone())
                .map_err(|e| format!("canonical vector: {e}"))?;
            root_commands.push(
                ApplicationCommand::new(
                    "SeedSearchDoc",
                    Some(FAIR_CONTRACT_VERSION),
                    BTreeMap::from([
                        (
                            "idempotency_key".to_owned(),
                            ApplicationValue::String(format!(
                                "fair-doc-{}-{}",
                                doc.org_id, doc.doc_id
                            )),
                        ),
                        (
                            "org_id".to_owned(),
                            ApplicationValue::Uuid(doc.org_uuid.into()),
                        ),
                        ("doc_id".to_owned(), ApplicationValue::U64(doc.doc_id)),
                        (
                            "project_id".to_owned(),
                            ApplicationValue::String(doc.project_id.clone()),
                        ),
                        (
                            "topic".to_owned(),
                            ApplicationValue::String(doc.topic.clone()),
                        ),
                        (
                            "body".to_owned(),
                            ApplicationValue::String(doc.body.clone()),
                        ),
                        ("embedding".to_owned(), ApplicationValue::Vector(vec)),
                        (
                            "submitted_model".to_owned(),
                            ApplicationValue::String("fair-bench-384".to_owned()),
                        ),
                        (
                            "submitted_version".to_owned(),
                            ApplicationValue::String("v1".to_owned()),
                        ),
                    ]),
                )
                .map_err(|e| format!("{e}"))?,
            );
        }
        for log in &dataset.logs {
            root_commands.push(
                ApplicationCommand::new(
                    "SeedServiceLog",
                    Some(FAIR_CONTRACT_VERSION),
                    BTreeMap::from([
                        (
                            "idempotency_key".to_owned(),
                            ApplicationValue::String(format!(
                                "fair-log-{}-{}",
                                log.org_id, log.log_id
                            )),
                        ),
                        (
                            "org_id".to_owned(),
                            ApplicationValue::Uuid(log.org_uuid.into()),
                        ),
                        ("log_id".to_owned(), ApplicationValue::U64(log.log_id)),
                        (
                            "line".to_owned(),
                            ApplicationValue::String(log.line.clone()),
                        ),
                    ]),
                )
                .map_err(|e| format!("{e}"))?,
            );
        }
        for inv in &dataset.invoices {
            root_commands.push(
                ApplicationCommand::new(
                    "SeedBillingInvoice",
                    Some(FAIR_CONTRACT_VERSION),
                    BTreeMap::from([
                        (
                            "idempotency_key".to_owned(),
                            ApplicationValue::String(format!(
                                "fair-inv-{}-{}",
                                inv.org_id, inv.invoice_id
                            )),
                        ),
                        (
                            "org_id".to_owned(),
                            ApplicationValue::Uuid(inv.org_uuid.into()),
                        ),
                        (
                            "invoice_id".to_owned(),
                            ApplicationValue::String(inv.invoice_id.clone()),
                        ),
                        (
                            "customer_tier".to_owned(),
                            ApplicationValue::String(inv.customer_tier.clone()),
                        ),
                        (
                            "status".to_owned(),
                            ApplicationValue::String(inv.status.clone()),
                        ),
                        ("amount".to_owned(), usd_value(inv.amount_cents)),
                        (
                            "discount".to_owned(),
                            match inv.discount_cents {
                                Some(c) => usd_value(c),
                                None => ApplicationValue::Null,
                            },
                        ),
                        (
                            "seats".to_owned(),
                            match inv.seats {
                                Some(s) => ApplicationValue::I64(s),
                                None => ApplicationValue::Null,
                            },
                        ),
                        (
                            "is_enterprise".to_owned(),
                            ApplicationValue::Bool(inv.is_enterprise),
                        ),
                        (
                            "auto_pay".to_owned(),
                            match inv.auto_pay {
                                Some(flag) => ApplicationValue::Bool(flag),
                                None => ApplicationValue::Null,
                            },
                        ),
                        ("issued_at".to_owned(), timestamp_value(inv.issued_at_ms)),
                    ]),
                )
                .map_err(|e| format!("{e}"))?,
            );
        }
        for task in &dataset.tasks {
            root_commands.push(
                ApplicationCommand::new(
                    "SeedSlaTask",
                    Some(FAIR_CONTRACT_VERSION),
                    BTreeMap::from([
                        (
                            "idempotency_key".to_owned(),
                            ApplicationValue::String(format!(
                                "fair-task-{}-{}",
                                task.org_id, task.task_id
                            )),
                        ),
                        (
                            "org_id".to_owned(),
                            ApplicationValue::Uuid(task.org_uuid.into()),
                        ),
                        (
                            "task_id".to_owned(),
                            ApplicationValue::String(task.task_id.clone()),
                        ),
                        (
                            "severity".to_owned(),
                            ApplicationValue::String(task.severity.clone()),
                        ),
                        (
                            "environment".to_owned(),
                            ApplicationValue::String(task.environment.clone()),
                        ),
                        (
                            "title".to_owned(),
                            ApplicationValue::String(task.title.clone()),
                        ),
                        (
                            "duration_ms".to_owned(),
                            ApplicationValue::I64(task.duration_ms),
                        ),
                        (
                            "completed_at".to_owned(),
                            timestamp_value(task.completed_at_ms),
                        ),
                    ]),
                )
                .map_err(|e| format!("{e}"))?,
            );
        }
        self.run_command_wave(root_commands).await?;

        // Wave 2: DocProject child links referencing SearchDoc.
        let mut proj_commands = Vec::with_capacity(dataset.docs.len());
        for doc in &dataset.docs {
            proj_commands.push(
                ApplicationCommand::new(
                    "SeedDocProject",
                    Some(FAIR_CONTRACT_VERSION),
                    BTreeMap::from([
                        (
                            "idempotency_key".to_owned(),
                            ApplicationValue::String(format!(
                                "fair-docproj-{}-{}",
                                doc.org_id, doc.doc_id
                            )),
                        ),
                        (
                            "org_id".to_owned(),
                            ApplicationValue::Uuid(doc.org_uuid.into()),
                        ),
                        ("doc_id".to_owned(), ApplicationValue::U64(doc.doc_id)),
                        (
                            "project_id".to_owned(),
                            ApplicationValue::String(doc.project_id.clone()),
                        ),
                        (
                            "tier".to_owned(),
                            ApplicationValue::String(doc.project_tier.clone()),
                        ),
                    ]),
                )
                .map_err(|e| format!("{e}"))?,
            );
        }
        self.run_command_wave(proj_commands).await
    }

    async fn await_projections_ready(&self, dataset: &FairDataset) -> Result<(), String> {
        let deadline = Instant::now() + Duration::from_secs(120);
        // Probe every org's HNSW + text + pattern projections with admission-head freshness so all
        // HNSW graphs and inverted indexes are fully caught up before timing starts.
        for org_idx in 0..dataset.orgs.len() {
            let vq = &dataset.vector_queries[org_idx];
            loop {
                match self.run_vector_query(vq, true).await {
                    Ok(ids) if ids.len() == 10 => break,
                    Ok(_) if Instant::now() < deadline => {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    Err(err)
                        if err.contains("FreshnessUnsatisfied") && Instant::now() < deadline =>
                    {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    Err(err) => {
                        return Err(format!("HNSW readiness failed for org {org_idx}: {err}"));
                    }
                    Ok(ids) => {
                        return Err(format!(
                            "HNSW readiness returned {} rows for org {org_idx}",
                            ids.len()
                        ));
                    }
                }
            }
            let tq = &dataset.text_queries[org_idx];
            loop {
                match self.run_fts_query(tq, false).await {
                    Ok(count) if count > 0 => break,
                    Ok(_) if Instant::now() < deadline => {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    Err(err)
                        if err.contains("FreshnessUnsatisfied") && Instant::now() < deadline =>
                    {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    Err(err) => {
                        return Err(format!("FTS readiness failed for org {org_idx}: {err}"));
                    }
                    Ok(_) => {
                        return Err(format!("FTS readiness returned 0 rows for org {org_idx}"));
                    }
                }
            }
            loop {
                match self.run_hybrid_query(tq).await {
                    Ok(count) if count > 0 => break,
                    Ok(_) if Instant::now() < deadline => {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    Err(err)
                        if (err.contains("FreshnessUnsatisfied")
                            || err.contains("RDB-PROJECTION-0103"))
                            && Instant::now() < deadline =>
                    {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    Err(err) => {
                        return Err(format!("Hybrid readiness failed for org {org_idx}: {err}"));
                    }
                    Ok(_) => {
                        return Err(format!(
                            "Hybrid readiness returned 0 rows for org {org_idx}"
                        ));
                    }
                }
            }
            let rq = &dataset.regex_queries[org_idx];
            loop {
                match self.run_regex_query(rq).await {
                    Ok(ids) if !ids.is_empty() => break,
                    Ok(_) if Instant::now() < deadline => {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    Err(err)
                        if (err.contains("FreshnessUnsatisfied")
                            || err.contains("RDB-PROJECTION-0103"))
                            && Instant::now() < deadline =>
                    {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    Err(err) => {
                        return Err(format!("Regex readiness failed for org {org_idx}: {err}"));
                    }
                    Ok(_) => {
                        return Err(format!("Regex readiness returned 0 rows for org {org_idx}"));
                    }
                }
            }
        }
        Ok(())
    }

    fn contract_selector(&self) -> ApplicationContract {
        ApplicationContract::Exact {
            lineage: FAIR_CONTRACT_LINEAGE.to_owned(),
            version: FAIR_CONTRACT_VERSION,
            bundle_hash: Some(self.contract_bundle_hash),
        }
    }

    async fn run_vector_query(
        &self,
        q: &FairVectorQuery,
        at_least_head: bool,
    ) -> Result<Vec<u64>, String> {
        let vec = CanonicalVector::new(q.vec.clone()).map_err(|e| format!("{e}"))?;
        let mut query = NamedQuery::new(
            self.contract_selector(),
            "HnswVectorTopkJoin".to_owned(),
            Some(self.query_module_hash),
            BTreeMap::from([
                (
                    "org_id".to_owned(),
                    ApplicationValue::Uuid(q.org_uuid.into()),
                ),
                ("vec".to_owned(), ApplicationValue::Vector(vec)),
            ]),
            None,
        )
        .map_err(|e| format!("{e}"))?;
        if at_least_head {
            query = query
                .with_options(QueryOptions::new().at_least_admission_head())
                .map_err(|e| format!("{e}"))?;
        }
        let mut transport = self.transport.clone();
        let res = transport
            .execute_named_query_shared(query, &self.metadata)
            .await
            .map_err(|e| match &e {
                ApplicationClientError::Client(inner)
                    if inner.application_error().is_some_and(|ae| {
                        ae.code() == ApplicationErrorCode::FreshnessUnsatisfied
                    }) =>
                {
                    "HnswVectorTopkJoin: FreshnessUnsatisfied".to_owned()
                }
                _ => format!("HnswVectorTopkJoin: {e}"),
            })?;
        let docs = res.fields.get("docs").ok_or("missing docs field")?;
        let mut out = Vec::with_capacity(docs.records.len());
        for rec in &docs.records {
            let Some(ApplicationValue::U64(id)) = rec.fields.get("doc_id") else {
                return Err("missing doc_id".to_owned());
            };
            out.push(*id);
        }
        Ok(out)
    }

    async fn run_fts_query(&self, q: &FairTextQuery, at_least_head: bool) -> Result<usize, String> {
        let mut query = NamedQuery::new(
            self.contract_selector(),
            "FtsBm25Snippets".to_owned(),
            Some(self.query_module_hash),
            BTreeMap::from([
                (
                    "org_id".to_owned(),
                    ApplicationValue::Uuid(q.org_uuid.into()),
                ),
                ("query".to_owned(), ApplicationValue::String(q.text.clone())),
                ("limit".to_owned(), ApplicationValue::U64(10)),
                ("offset".to_owned(), ApplicationValue::U64(0)),
            ]),
            None,
        )
        .map_err(|e| format!("{e}"))?;
        if at_least_head {
            query = query
                .with_options(QueryOptions::new().at_least_admission_head())
                .map_err(|e| format!("{e}"))?;
        }
        let mut transport = self.transport.clone();
        let res = transport
            .execute_named_query_shared(query, &self.metadata)
            .await
            .map_err(|e| match &e {
                ApplicationClientError::Client(inner)
                    if inner.application_error().is_some_and(|ae| {
                        ae.code() == ApplicationErrorCode::FreshnessUnsatisfied
                    }) =>
                {
                    "FtsBm25Snippets: FreshnessUnsatisfied".to_owned()
                }
                _ => format!("FtsBm25Snippets: {e}"),
            })?;
        Ok(res.fields.get("docs").map_or(0, |f| f.records.len()))
    }

    async fn run_hybrid_query(&self, q: &FairTextQuery) -> Result<usize, String> {
        let vec = CanonicalVector::new(q.vec.clone()).map_err(|e| format!("{e}"))?;
        let query = NamedQuery::new(
            self.contract_selector(),
            "HybridTextVectorRerankRrf".to_owned(),
            Some(self.query_module_hash),
            BTreeMap::from([
                (
                    "org_id".to_owned(),
                    ApplicationValue::Uuid(q.org_uuid.into()),
                ),
                ("query".to_owned(), ApplicationValue::String(q.text.clone())),
                ("query_vec".to_owned(), ApplicationValue::Vector(vec)),
                ("limit".to_owned(), ApplicationValue::U64(10)),
                ("offset".to_owned(), ApplicationValue::U64(0)),
            ]),
            None,
        )
        .map_err(|e| format!("{e}"))?;
        let mut transport = self.transport.clone();
        let res = transport
            .execute_named_query_shared(query, &self.metadata)
            .await
            .map_err(|e| format!("HybridTextVectorRerankRrf: {e}"))?;
        Ok(res.fields.get("docs").map_or(0, |f| f.records.len()))
    }

    async fn run_regex_query(&self, q: &FairRegexQuery) -> Result<Vec<u64>, String> {
        let query = NamedQuery::new(
            self.contract_selector(),
            "TrigramRegexSnippets".to_owned(),
            Some(self.query_module_hash),
            BTreeMap::from([
                (
                    "org_id".to_owned(),
                    ApplicationValue::Uuid(q.org_uuid.into()),
                ),
                (
                    "pattern".to_owned(),
                    ApplicationValue::String(q.pattern.clone()),
                ),
                ("limit".to_owned(), ApplicationValue::U64(50)),
            ]),
            None,
        )
        .map_err(|e| format!("{e}"))?;
        let mut transport = self.transport.clone();
        let res = transport
            .execute_named_query_shared(query, &self.metadata)
            .await
            .map_err(|e| format!("TrigramRegexSnippets: {e}"))?;
        let logs = res.fields.get("logs").ok_or("missing logs field")?;
        let bounds = regex_bounds_fair();
        let compiled = CompiledLongPatternV1::compile_bounded(
            LongPatternOperatorV1::MatchesRegex,
            LongPatternProfileV1::UnicodeFoldV1,
            &q.pattern,
            bounds,
        )
        .map_err(|e| format!("compile pattern: {e:?}"))?;
        let mut ids = Vec::with_capacity(logs.records.len());
        for rec in &logs.records {
            let Some(ApplicationValue::U64(id)) = rec.fields.get("log_id") else {
                return Err("missing log_id".to_owned());
            };
            let Some(ApplicationValue::String(line)) = rec.fields.get("line") else {
                return Err("missing line".to_owned());
            };
            let _ = riffdb_projection::extract_pattern_snippet_v1(line, &compiled, 48)
                .ok_or("missing regex snippet")?;
            ids.push(*id);
        }
        Ok(ids)
    }

    async fn run_billing_query(&self, q: &FairWindowQuery) -> Result<u64, String> {
        let query = NamedQuery::new(
            self.contract_selector(),
            "BillingKpiWindow".to_owned(),
            Some(self.query_module_hash),
            BTreeMap::from([
                (
                    "org_id".to_owned(),
                    ApplicationValue::Uuid(q.org_uuid.into()),
                ),
                (
                    "window_start".to_owned(),
                    timestamp_value(q.window_start_ms),
                ),
                ("window_end".to_owned(), timestamp_value(q.window_end_ms)),
            ]),
            None,
        )
        .map_err(|e| format!("{e}"))?;
        let mut transport = self.transport.clone();
        let res = transport
            .execute_named_query_shared(query, &self.metadata)
            .await
            .map_err(|e| format!("BillingKpiWindow: {e}"))?;
        let rec = res
            .fields
            .get("summary")
            .and_then(|f| f.records.first())
            .ok_or("missing billing summary")?;
        let Some(ApplicationValue::U64(cnt)) = rec.fields.get("invoice_count") else {
            return Err("missing invoice_count".to_owned());
        };
        Ok(*cnt)
    }

    async fn run_sla_query(&self, q: &FairWindowQuery) -> Result<usize, String> {
        let query = NamedQuery::new(
            self.contract_selector(),
            "SlaQuantilesWindow".to_owned(),
            Some(self.query_module_hash),
            BTreeMap::from([
                (
                    "org_id".to_owned(),
                    ApplicationValue::Uuid(q.org_uuid.into()),
                ),
                (
                    "window_start".to_owned(),
                    timestamp_value(q.window_start_ms),
                ),
                ("window_end".to_owned(), timestamp_value(q.window_end_ms)),
                (
                    "breach_threshold_ms".to_owned(),
                    ApplicationValue::I64(3_600_000),
                ),
            ]),
            None,
        )
        .map_err(|e| format!("{e}"))?;
        let mut transport = self.transport.clone();
        let res = transport
            .execute_named_query_shared(query, &self.metadata)
            .await
            .map_err(|e| format!("SlaQuantilesWindow: {e}"))?;
        Ok(res
            .fields
            .get("sla_by_severity")
            .map_or(0, |f| f.records.len()))
    }

    async fn execute_workload(
        &self,
        workload: FairWorkloadKind,
        dataset: &FairDataset,
        query_idx: usize,
    ) -> Result<usize, String> {
        let idx = query_idx % dataset.scale.query_pool_size();
        match workload {
            FairWorkloadKind::HnswVectorTopkJoin => self
                .run_vector_query(&dataset.vector_queries[idx], false)
                .await
                .map(|v| v.len()),
            FairWorkloadKind::FtsBm25Snippets => {
                self.run_fts_query(&dataset.text_queries[idx], false).await
            }
            FairWorkloadKind::HybridTextVectorRerankRrf => {
                self.run_hybrid_query(&dataset.text_queries[idx]).await
            }
            FairWorkloadKind::TrigramRegexSnippets => self
                .run_regex_query(&dataset.regex_queries[idx])
                .await
                .map(|v| v.len()),
            FairWorkloadKind::SlaQuantilesWindow => {
                self.run_sla_query(&dataset.window_queries[idx]).await
            }
            FairWorkloadKind::BillingKpiWindow => self
                .run_billing_query(&dataset.window_queries[idx])
                .await
                .map(|c| c as usize),
        }
    }

    async fn commit_bg_billing_invoice(
        &self,
        org_uuid: [u8; 16],
        org_id: &str,
        seq: u64,
    ) -> Result<(), String> {
        let invoice_id = format!("bg-inv-{seq:08}");
        let issued_at_ms =
            BASE_EPOCH_MS + ((seq as i64 % 30) * DAY_MS) + ((seq as i64 % 60_000) * 1_000);
        let cmd = ApplicationCommand::new(
            "SeedBillingInvoice",
            Some(FAIR_CONTRACT_VERSION),
            BTreeMap::from([
                (
                    "idempotency_key".to_owned(),
                    ApplicationValue::String(format!("fair-bg-inv-{org_id}-{seq}")),
                ),
                ("org_id".to_owned(), ApplicationValue::Uuid(org_uuid.into())),
                (
                    "invoice_id".to_owned(),
                    ApplicationValue::String(invoice_id),
                ),
                (
                    "customer_tier".to_owned(),
                    ApplicationValue::String("enterprise".to_owned()),
                ),
                (
                    "status".to_owned(),
                    ApplicationValue::String("paid".to_owned()),
                ),
                (
                    "amount".to_owned(),
                    usd_value(250_000 + (seq as i128 % 10_000)),
                ),
                ("discount".to_owned(), usd_value(12_500)),
                ("seats".to_owned(), ApplicationValue::I64(42)),
                ("is_enterprise".to_owned(), ApplicationValue::Bool(true)),
                ("auto_pay".to_owned(), ApplicationValue::Bool(true)),
                ("issued_at".to_owned(), timestamp_value(issued_at_ms)),
            ]),
        )
        .map_err(|e| format!("{e}"))?;
        let mut transport = self.transport.clone();
        let resp = transport
            .execute_command(cmd, self.attempts, &self.metadata)
            .await
            .map_err(|e| format!("bg SeedBillingInvoice: {e}"))?;
        if resp.outcome.as_deref() != Some("Created") {
            return Err(format!(
                "unexpected bg SeedBillingInvoice outcome: {:?}",
                resp.outcome
            ));
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Idiomatic Native PostgreSQL 19 + pgvector HNSW + pg_trgm runner
// ---------------------------------------------------------------------------

fn pg_sql_for(workload: FairWorkloadKind, profile: PostgresProfile) -> &'static str {
    let safe = profile == PostgresProfile::SafeApp;
    match (workload, safe) {
        (FairWorkloadKind::HnswVectorTopkJoin, false) => {
            r#"
            SELECT d.doc_id, d.project_id, p.project_id, p.tier
            FROM (
                SELECT org_id, doc_id, project_id
                FROM fair_search_docs
                WHERE org_id = $1
                ORDER BY embedding <=> $2::text::vector
                LIMIT 10
            ) d
            JOIN fair_doc_projects p
              ON p.org_id = d.org_id AND p.doc_id = d.doc_id AND p.project_id = d.project_id
            "#
        }
        (FairWorkloadKind::HnswVectorTopkJoin, true) => {
            r#"
            SELECT d.doc_id, d.project_id, p.project_id, p.tier
            FROM (
                SELECT org_id, doc_id, project_id
                FROM fair_search_docs
                WHERE EXISTS (
                    SELECT 1 FROM fair_app_permission
                    WHERE principal = 'fair-bench-app' AND operation = 'hnsw_vector_topk_join'
                )
                  AND org_id = $1
                ORDER BY embedding <=> $2::text::vector
                LIMIT 10
            ) d
            JOIN fair_doc_projects p
              ON p.org_id = d.org_id AND p.doc_id = d.doc_id AND p.project_id = d.project_id
            "#
        }
        (FairWorkloadKind::FtsBm25Snippets, false) => {
            r#"
            WITH q AS (SELECT websearch_to_tsquery('english', $2) AS tsq)
            SELECT d.doc_id, d.project_id,
                   ts_headline('english', d.body, q.tsq, 'StartSel=<<, StopSel=>>, MaxFragments=1') AS snippet
            FROM fair_search_docs d, q
            WHERE d.org_id = $1
              AND d.body_tsv @@ q.tsq
            ORDER BY ts_rank_cd(d.body_tsv, q.tsq) DESC, d.doc_id ASC
            LIMIT 10
            "#
        }
        (FairWorkloadKind::FtsBm25Snippets, true) => {
            r#"
            WITH q AS (SELECT websearch_to_tsquery('english', $2) AS tsq)
            SELECT d.doc_id, d.project_id,
                   ts_headline('english', d.body, q.tsq, 'StartSel=<<, StopSel=>>, MaxFragments=1') AS snippet
            FROM fair_search_docs d, q
            WHERE EXISTS (
                SELECT 1 FROM fair_app_permission
                WHERE principal = 'fair-bench-app' AND operation = 'fts_bm25_snippets'
            )
              AND d.org_id = $1
              AND d.body_tsv @@ q.tsq
            ORDER BY ts_rank_cd(d.body_tsv, q.tsq) DESC, d.doc_id ASC
            LIMIT 10
            "#
        }
        (FairWorkloadKind::HybridTextVectorRerankRrf, false) => {
            r#"
            WITH q AS (SELECT websearch_to_tsquery('english', $2) AS tsq),
            text_hits AS (
                SELECT d.doc_id, d.project_id, d.body,
                       ts_rank_cd(d.body_tsv, q.tsq) AS text_score,
                       (d.embedding <=> $3::text::vector) AS vec_dist
                FROM fair_search_docs d, q
                WHERE d.org_id = $1
                  AND d.body_tsv @@ q.tsq
            ),
            ranked AS (
                SELECT doc_id, project_id, body,
                       row_number() OVER (ORDER BY text_score DESC, doc_id ASC) AS tr,
                       row_number() OVER (ORDER BY vec_dist ASC, doc_id ASC) AS vr
                FROM text_hits
            )
            SELECT r.doc_id, r.project_id,
                   ts_headline('english', r.body, q.tsq, 'StartSel=<<, StopSel=>>, MaxFragments=1') AS snippet
            FROM ranked r, q
            ORDER BY (1.0 / (60.0 + r.tr) + 1.0 / (60.0 + r.vr)) DESC, r.doc_id ASC
            LIMIT 10
            "#
        }
        (FairWorkloadKind::HybridTextVectorRerankRrf, true) => {
            r#"
            WITH q AS (SELECT websearch_to_tsquery('english', $2) AS tsq),
            text_hits AS (
                SELECT d.doc_id, d.project_id, d.body,
                       ts_rank_cd(d.body_tsv, q.tsq) AS text_score,
                       (d.embedding <=> $3::text::vector) AS vec_dist
                FROM fair_search_docs d, q
                WHERE EXISTS (
                    SELECT 1 FROM fair_app_permission
                    WHERE principal = 'fair-bench-app' AND operation = 'hybrid_text_vector_rerank_rrf'
                )
                  AND d.org_id = $1
                  AND d.body_tsv @@ q.tsq
            ),
            ranked AS (
                SELECT doc_id, project_id, body,
                       row_number() OVER (ORDER BY text_score DESC, doc_id ASC) AS tr,
                       row_number() OVER (ORDER BY vec_dist ASC, doc_id ASC) AS vr
                FROM text_hits
            )
            SELECT r.doc_id, r.project_id,
                   ts_headline('english', r.body, q.tsq, 'StartSel=<<, StopSel=>>, MaxFragments=1') AS snippet
            FROM ranked r, q
            ORDER BY (1.0 / (60.0 + r.tr) + 1.0 / (60.0 + r.vr)) DESC, r.doc_id ASC
            LIMIT 10
            "#
        }
        (FairWorkloadKind::TrigramRegexSnippets, false) => {
            r#"
            SELECT log_id, regexp_replace(lower(line), $2, '<<\&>>') AS snippet
            FROM fair_service_logs
            WHERE org_id = $1
              AND line ~* $2
            ORDER BY log_id ASC
            LIMIT 50
            "#
        }
        (FairWorkloadKind::TrigramRegexSnippets, true) => {
            r#"
            SELECT log_id, regexp_replace(lower(line), $2, '<<\&>>') AS snippet
            FROM fair_service_logs
            WHERE EXISTS (
                SELECT 1 FROM fair_app_permission
                WHERE principal = 'fair-bench-app' AND operation = 'trigram_regex_snippets'
            )
              AND org_id = $1
              AND line ~* $2
            ORDER BY log_id ASC
            LIMIT 50
            "#
        }
        (FairWorkloadKind::SlaQuantilesWindow, false) => {
            r#"
            WITH grouped AS (
                SELECT
                    severity,
                    COUNT(*)::BIGINT AS sample_count,
                    COUNT(*) FILTER (WHERE duration_ms >= 3600000)::BIGINT AS breach_count,
                    PERCENTILE_DISC(ARRAY[0.50, 0.90, 0.95, 0.99]) WITHIN GROUP (ORDER BY duration_ms ASC) AS quantiles_ms,
                    FLOOR(COALESCE(STDDEV_POP(duration_ms), 0))::BIGINT AS stddev_ms_floor,
                    ARRAY_AGG(title ORDER BY completed_at_ms DESC, task_id DESC) AS ordered_titles,
                    ARRAY_AGG(DISTINCT environment ORDER BY environment ASC) AS environments
                FROM (
                    SELECT severity, duration_ms, title, environment, completed_at_ms, task_id
                    FROM fair_sla_tasks
                    WHERE org_id = $1
                      AND completed_at_ms >= $2
                      AND completed_at_ms <= $3
                    ORDER BY completed_at_ms DESC, task_id DESC
                    LIMIT 240
                ) scanned
                GROUP BY severity
            )
            SELECT
                severity,
                sample_count,
                breach_count,
                quantiles_ms[1]::BIGINT AS p50_ms,
                quantiles_ms[2]::BIGINT AS p90_ms,
                quantiles_ms[3]::BIGINT AS p95_ms,
                quantiles_ms[4]::BIGINT AS p99_ms,
                stddev_ms_floor,
                ordered_titles[1] AS latest_title,
                ordered_titles[array_length(ordered_titles, 1)] AS oldest_title,
                environments
            FROM grouped
            ORDER BY p99_ms DESC, severity ASC
            LIMIT 8
            "#
        }
        (FairWorkloadKind::SlaQuantilesWindow, true) => {
            r#"
            WITH grouped AS (
                SELECT
                    severity,
                    COUNT(*)::BIGINT AS sample_count,
                    COUNT(*) FILTER (WHERE duration_ms >= 3600000)::BIGINT AS breach_count,
                    PERCENTILE_DISC(ARRAY[0.50, 0.90, 0.95, 0.99]) WITHIN GROUP (ORDER BY duration_ms ASC) AS quantiles_ms,
                    FLOOR(COALESCE(STDDEV_POP(duration_ms), 0))::BIGINT AS stddev_ms_floor,
                    ARRAY_AGG(title ORDER BY completed_at_ms DESC, task_id DESC) AS ordered_titles,
                    ARRAY_AGG(DISTINCT environment ORDER BY environment ASC) AS environments
                FROM (
                    SELECT severity, duration_ms, title, environment, completed_at_ms, task_id
                    FROM fair_sla_tasks
                    WHERE EXISTS (
                        SELECT 1 FROM fair_app_permission
                        WHERE principal = 'fair-bench-app' AND operation = 'sla_quantiles_window'
                    )
                      AND org_id = $1
                      AND completed_at_ms >= $2
                      AND completed_at_ms <= $3
                    ORDER BY completed_at_ms DESC, task_id DESC
                    LIMIT 240
                ) scanned
                GROUP BY severity
            )
            SELECT
                severity,
                sample_count,
                breach_count,
                quantiles_ms[1]::BIGINT AS p50_ms,
                quantiles_ms[2]::BIGINT AS p90_ms,
                quantiles_ms[3]::BIGINT AS p95_ms,
                quantiles_ms[4]::BIGINT AS p99_ms,
                stddev_ms_floor,
                ordered_titles[1] AS latest_title,
                ordered_titles[array_length(ordered_titles, 1)] AS oldest_title,
                environments
            FROM grouped
            ORDER BY p99_ms DESC, severity ASC
            LIMIT 8
            "#
        }
        (FairWorkloadKind::BillingKpiWindow, false) => {
            r#"
            SELECT
                COUNT(*)::BIGINT AS invoice_count,
                COUNT(*) FILTER (WHERE status = 'paid')::BIGINT AS paid_count,
                COUNT(*) FILTER (WHERE status = 'overdue')::BIGINT AS overdue_count,
                COALESCE(SUM(amount_cents), 0)::BIGINT AS gross_revenue_cents,
                COALESCE(SUM(amount_cents) FILTER (WHERE status = 'paid'), 0)::BIGINT AS paid_revenue_cents,
                COALESCE(SUM(discount_cents) FILTER (WHERE status = 'paid'), 0)::BIGINT AS discount_total_cents,
                (SUM(seats) FILTER (WHERE status = 'paid' AND seats IS NOT NULL))::BIGINT AS paid_seats_total,
                (COUNT(seats) FILTER (WHERE status = 'paid'))::BIGINT AS paid_seats_count,
                COALESCE(BOOL_OR(is_enterprise) FILTER (WHERE status = 'overdue'), FALSE) AS has_overdue_enterprise,
                COALESCE(BOOL_AND(auto_pay) FILTER (WHERE status = 'paid'), TRUE) AS all_paid_autopay
            FROM (
                SELECT amount_cents, discount_cents, seats, status, is_enterprise, auto_pay
                FROM fair_billing_invoices
                WHERE org_id = $1
                  AND issued_at_ms >= $2
                  AND issued_at_ms <= $3
                ORDER BY issued_at_ms DESC, invoice_id DESC
                LIMIT 240
            ) scanned
            "#
        }
        (FairWorkloadKind::BillingKpiWindow, true) => {
            r#"
            SELECT
                COUNT(*)::BIGINT AS invoice_count,
                COUNT(*) FILTER (WHERE status = 'paid')::BIGINT AS paid_count,
                COUNT(*) FILTER (WHERE status = 'overdue')::BIGINT AS overdue_count,
                COALESCE(SUM(amount_cents), 0)::BIGINT AS gross_revenue_cents,
                COALESCE(SUM(amount_cents) FILTER (WHERE status = 'paid'), 0)::BIGINT AS paid_revenue_cents,
                COALESCE(SUM(discount_cents) FILTER (WHERE status = 'paid'), 0)::BIGINT AS discount_total_cents,
                (SUM(seats) FILTER (WHERE status = 'paid' AND seats IS NOT NULL))::BIGINT AS paid_seats_total,
                (COUNT(seats) FILTER (WHERE status = 'paid'))::BIGINT AS paid_seats_count,
                COALESCE(BOOL_OR(is_enterprise) FILTER (WHERE status = 'overdue'), FALSE) AS has_overdue_enterprise,
                COALESCE(BOOL_AND(auto_pay) FILTER (WHERE status = 'paid'), TRUE) AS all_paid_autopay
            FROM (
                SELECT amount_cents, discount_cents, seats, status, is_enterprise, auto_pay
                FROM fair_billing_invoices
                WHERE EXISTS (
                    SELECT 1 FROM fair_app_permission
                    WHERE principal = 'fair-bench-app' AND operation = 'billing_kpi_window'
                )
                  AND org_id = $1
                  AND issued_at_ms >= $2
                  AND issued_at_ms <= $3
                ORDER BY issued_at_ms DESC, invoice_id DESC
                LIMIT 240
            ) scanned
            "#
        }
    }
}

struct FairPostgresWorker {
    client: Client,
    stmt_vector: Statement,
    stmt_fts: Statement,
    stmt_hybrid: Statement,
    stmt_regex: Statement,
    stmt_sla: Statement,
    stmt_billing: Statement,
}

impl FairPostgresWorker {
    fn seed_schema_and_data(
        postgres_url: &str,
        dataset: &FairDataset,
    ) -> Result<(String, String, Duration), String> {
        let mut client =
            Client::connect(postgres_url, NoTls).map_err(|e| format!("pg connect: {e}"))?;

        let pg_version: String = client
            .query_one("SHOW server_version", &[])
            .map_err(|e| format!("pg version: {e}"))?
            .get(0);

        // Fail closed if pgvector is absent — never substitute scalar column scans.
        client.batch_execute("CREATE EXTENSION IF NOT EXISTS vector;").map_err(|e| {
            format!(
                "fair comparison requires PostgreSQL `pgvector` extension (`CREATE EXTENSION vector` failed: {e}). \
                 Install pgvector for your PostgreSQL server before running the fair HNSW/hybrid benchmark."
            )
        })?;
        client
            .batch_execute("CREATE EXTENSION IF NOT EXISTS pg_trgm;")
            .map_err(|e| format!("CREATE EXTENSION pg_trgm failed: {e}"))?;

        let pgvector_version: String = client
            .query_one(
                "SELECT extversion FROM pg_extension WHERE extname = 'vector'",
                &[],
            )
            .map_err(|e| format!("pgvector version lookup failed: {e}"))?
            .get(0);

        let seed_t0 = Instant::now();

        client
            .batch_execute(
                r#"
                DROP TABLE IF EXISTS fair_doc_projects CASCADE;
                DROP TABLE IF EXISTS fair_search_docs CASCADE;
                DROP TABLE IF EXISTS fair_service_logs CASCADE;
                DROP TABLE IF EXISTS fair_billing_invoices CASCADE;
                DROP TABLE IF EXISTS fair_sla_tasks CASCADE;
                DROP TABLE IF EXISTS fair_app_permission CASCADE;

                CREATE TABLE fair_app_permission (
                    principal TEXT NOT NULL,
                    operation TEXT NOT NULL,
                    PRIMARY KEY (principal, operation)
                );

                CREATE TABLE fair_search_docs (
                    org_id TEXT NOT NULL,
                    doc_id BIGINT NOT NULL,
                    project_id TEXT NOT NULL,
                    topic TEXT NOT NULL,
                    body TEXT NOT NULL,
                    embedding vector(384) NOT NULL,
                    body_tsv TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', body)) STORED,
                    PRIMARY KEY (org_id, doc_id)
                ) PARTITION BY LIST (org_id);
                -- Keep 384-dim vectors inline (no out-of-line TOAST pointer chasing) so both
                -- HNSW planner page-count estimates and hybrid rerank vector reads are fast.
                ALTER TABLE fair_search_docs ALTER COLUMN embedding SET STORAGE PLAIN;

                CREATE TABLE fair_doc_projects (
                    org_id TEXT NOT NULL,
                    doc_id BIGINT NOT NULL,
                    project_id TEXT NOT NULL,
                    tier TEXT NOT NULL,
                    PRIMARY KEY (org_id, doc_id, project_id)
                );

                CREATE TABLE fair_service_logs (
                    org_id TEXT NOT NULL,
                    log_id BIGINT NOT NULL,
                    line TEXT NOT NULL,
                    PRIMARY KEY (org_id, log_id)
                ) PARTITION BY LIST (org_id);

                CREATE TABLE fair_billing_invoices (
                    org_id TEXT NOT NULL,
                    invoice_id TEXT NOT NULL,
                    customer_tier TEXT NOT NULL,
                    status TEXT NOT NULL,
                    amount_cents BIGINT NOT NULL,
                    discount_cents BIGINT NULL,
                    seats BIGINT NULL,
                    is_enterprise BOOLEAN NOT NULL,
                    auto_pay BOOLEAN NULL,
                    issued_at_ms BIGINT NOT NULL,
                    PRIMARY KEY (org_id, invoice_id)
                );

                CREATE TABLE fair_sla_tasks (
                    org_id TEXT NOT NULL,
                    task_id TEXT NOT NULL,
                    severity TEXT NOT NULL,
                    environment TEXT NOT NULL,
                    title TEXT NOT NULL,
                    duration_ms BIGINT NOT NULL,
                    completed_at_ms BIGINT NOT NULL,
                    PRIMARY KEY (org_id, task_id)
                );
                "#,
            )
            .map_err(|e| format!("pg create fair schema: {e}"))?;

        // Create dedicated per-org partitions so PostgreSQL gets partition-pruned HNSW & GIN indexes
        // matching RiffDB's `partition_by org_id` architecture.
        for (org_idx, (_, org_id)) in dataset.orgs.iter().enumerate() {
            client
                .batch_execute(&format!(
                    "CREATE TABLE fair_search_docs_p{org_idx} PARTITION OF fair_search_docs FOR VALUES IN ('{org_id}');
                     CREATE TABLE fair_service_logs_p{org_idx} PARTITION OF fair_service_logs FOR VALUES IN ('{org_id}');"
                ))
                .map_err(|e| format!("pg create partition {org_idx}: {e}"))?;
        }

        let mut tx = client
            .transaction()
            .map_err(|e| format!("pg begin seed tx: {e}"))?;

        let ins_perm = tx
            .prepare("INSERT INTO fair_app_permission (principal, operation) VALUES ($1, $2)")
            .map_err(|e| format!("{e}"))?;
        for wl in FairWorkloadKind::ALL {
            tx.execute(&ins_perm, &[&"fair-bench-app", &wl.as_str()])
                .map_err(|e| format!("{e}"))?;
        }

        let ins_doc = tx
            .prepare(
                "INSERT INTO fair_search_docs (org_id, doc_id, project_id, topic, body, embedding) \
                 VALUES ($1, $2, $3, $4, $5, $6::text::vector)",
            )
            .map_err(|e| format!("{e}"))?;
        let ins_proj = tx
            .prepare(
                "INSERT INTO fair_doc_projects (org_id, doc_id, project_id, tier) \
                 VALUES ($1, $2, $3, $4)",
            )
            .map_err(|e| format!("{e}"))?;
        for doc in &dataset.docs {
            let doc_id_i64 = doc.doc_id as i64;
            let vec_lit = format_pgvector_literal(&doc.embedding);
            tx.execute(
                &ins_doc,
                &[
                    &doc.org_id,
                    &doc_id_i64,
                    &doc.project_id,
                    &doc.topic,
                    &doc.body,
                    &vec_lit,
                ],
            )
            .map_err(|e| format!("pg insert doc: {e}"))?;
            tx.execute(
                &ins_proj,
                &[&doc.org_id, &doc_id_i64, &doc.project_id, &doc.project_tier],
            )
            .map_err(|e| format!("pg insert doc project: {e}"))?;
        }

        let ins_log = tx
            .prepare("INSERT INTO fair_service_logs (org_id, log_id, line) VALUES ($1, $2, $3)")
            .map_err(|e| format!("{e}"))?;
        for log in &dataset.logs {
            let log_id_i64 = log.log_id as i64;
            tx.execute(&ins_log, &[&log.org_id, &log_id_i64, &log.line])
                .map_err(|e| format!("pg insert log: {e}"))?;
        }

        let ins_inv = tx
            .prepare(
                "INSERT INTO fair_billing_invoices \
                 (org_id, invoice_id, customer_tier, status, amount_cents, discount_cents, seats, is_enterprise, auto_pay, issued_at_ms) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
            )
            .map_err(|e| format!("{e}"))?;
        for inv in &dataset.invoices {
            let amount_i64 = i64::try_from(inv.amount_cents).map_err(|e| format!("{e}"))?;
            let discount_i64 = inv
                .discount_cents
                .map(i64::try_from)
                .transpose()
                .map_err(|e| format!("{e}"))?;
            tx.execute(
                &ins_inv,
                &[
                    &inv.org_id,
                    &inv.invoice_id,
                    &inv.customer_tier,
                    &inv.status,
                    &amount_i64,
                    &discount_i64,
                    &inv.seats,
                    &inv.is_enterprise,
                    &inv.auto_pay,
                    &inv.issued_at_ms,
                ],
            )
            .map_err(|e| format!("pg insert invoice: {e}"))?;
        }

        let ins_task = tx
            .prepare(
                "INSERT INTO fair_sla_tasks \
                 (org_id, task_id, severity, environment, title, duration_ms, completed_at_ms) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7)",
            )
            .map_err(|e| format!("{e}"))?;
        for task in &dataset.tasks {
            tx.execute(
                &ins_task,
                &[
                    &task.org_id,
                    &task.task_id,
                    &task.severity,
                    &task.environment,
                    &task.title,
                    &task.duration_ms,
                    &task.completed_at_ms,
                ],
            )
            .map_err(|e| format!("pg insert task: {e}"))?;
        }
        tx.commit().map_err(|e| format!("pg commit seed: {e}"))?;

        // Build idiomatic PostgreSQL indexes AFTER bulk load (fastest & cleanest HNSW/GIN build).
        for org_idx in 0..dataset.orgs.len() {
            client
                .batch_execute(&format!(
                    "CREATE INDEX idx_fair_docs_p{org_idx}_hnsw \
                         ON fair_search_docs_p{org_idx} USING hnsw (embedding vector_cosine_ops) \
                         WITH (m = 16, ef_construction = 64);
                     CREATE INDEX idx_fair_docs_p{org_idx}_fts \
                         ON fair_search_docs_p{org_idx} USING GIN (body_tsv);
                     CREATE INDEX idx_fair_logs_p{org_idx}_trgm \
                         ON fair_service_logs_p{org_idx} USING GIST (line gist_trgm_ops(siglen=256));"
                ))
                .map_err(|e| format!("pg build partition {org_idx} indexes: {e}"))?;
        }
        client
            .batch_execute(
                r#"
                CREATE INDEX idx_fair_billing_covering
                    ON fair_billing_invoices (org_id, issued_at_ms DESC, invoice_id DESC)
                    INCLUDE (amount_cents, discount_cents, seats, status, is_enterprise, auto_pay, customer_tier);
                CREATE INDEX idx_fair_sla_covering
                    ON fair_sla_tasks (org_id, completed_at_ms DESC, task_id DESC)
                    INCLUDE (severity, environment, title, duration_ms);
                "#,
            )
            .map_err(|e| format!("pg build covering indexes: {e:?}"))?;
        client
            .batch_execute("VACUUM ANALYZE;")
            .map_err(|e| format!("pg vacuum analyze: {e:?}"))?;
        client
            .batch_execute("CHECKPOINT;")
            .map_err(|e| format!("pg checkpoint: {e:?}"))?;

        Ok((pg_version, pgvector_version, seed_t0.elapsed()))
    }

    fn connect(postgres_url: &str, profile: PostgresProfile) -> Result<Self, String> {
        let mut client =
            Client::connect(postgres_url, NoTls).map_err(|e| format!("pg worker connect: {e}"))?;
        // Standard SSD / warm-cache planner setting (`random_page_cost = 1.1`) alongside
        // `hnsw.ef_search = 64` so PostgreSQL naturally selects its partitioned HNSW index
        // instead of falling back to brute-force Seq Scan under spinning-disk defaults (4.0).
        client
            .batch_execute("SET hnsw.ef_search = 64; SET random_page_cost = 1.1;")
            .map_err(|e| format!("SET hnsw.ef_search / random_page_cost: {e}"))?;
        let stmt_vector = client
            .prepare(pg_sql_for(FairWorkloadKind::HnswVectorTopkJoin, profile))
            .map_err(|e| format!("prepare vector: {e}"))?;
        let stmt_fts = client
            .prepare(pg_sql_for(FairWorkloadKind::FtsBm25Snippets, profile))
            .map_err(|e| format!("prepare fts: {e}"))?;
        let stmt_hybrid = client
            .prepare(pg_sql_for(
                FairWorkloadKind::HybridTextVectorRerankRrf,
                profile,
            ))
            .map_err(|e| format!("prepare hybrid: {e}"))?;
        let stmt_regex = client
            .prepare(pg_sql_for(FairWorkloadKind::TrigramRegexSnippets, profile))
            .map_err(|e| format!("prepare regex: {e}"))?;
        let stmt_sla = client
            .prepare(pg_sql_for(FairWorkloadKind::SlaQuantilesWindow, profile))
            .map_err(|e| format!("prepare sla: {e}"))?;
        let stmt_billing = client
            .prepare(pg_sql_for(FairWorkloadKind::BillingKpiWindow, profile))
            .map_err(|e| format!("prepare billing: {e}"))?;

        Ok(Self {
            client,
            stmt_vector,
            stmt_fts,
            stmt_hybrid,
            stmt_regex,
            stmt_sla,
            stmt_billing,
        })
    }

    fn run_vector_query(&mut self, q: &FairVectorQuery) -> Result<Vec<u64>, String> {
        let rows = self
            .client
            .query(&self.stmt_vector, &[&q.org_id, &q.pg_vec_literal])
            .map_err(|e| format!("pg vector query: {e}"))?;
        Ok(rows.iter().map(|r| r.get::<_, i64>(0) as u64).collect())
    }

    fn run_regex_query(&mut self, q: &FairRegexQuery) -> Result<Vec<u64>, String> {
        let rows = self
            .client
            .query(&self.stmt_regex, &[&q.org_id, &q.pattern])
            .map_err(|e| format!("pg regex query: {e}"))?;
        Ok(rows.iter().map(|r| r.get::<_, i64>(0) as u64).collect())
    }

    fn run_billing_query(&mut self, q: &FairWindowQuery) -> Result<u64, String> {
        let row = self
            .client
            .query_one(
                &self.stmt_billing,
                &[&q.org_id, &q.window_start_ms, &q.window_end_ms],
            )
            .map_err(|e| format!("pg billing query: {e}"))?;
        Ok(row.get::<_, i64>(0) as u64)
    }

    fn run_sla_query(&mut self, q: &FairWindowQuery) -> Result<usize, String> {
        let rows = self
            .client
            .query(
                &self.stmt_sla,
                &[&q.org_id, &q.window_start_ms, &q.window_end_ms],
            )
            .map_err(|e| format!("pg sla query: {e}"))?;
        Ok(rows.len())
    }

    fn execute_workload(
        &mut self,
        workload: FairWorkloadKind,
        dataset: &FairDataset,
        query_idx: usize,
    ) -> Result<usize, String> {
        let idx = query_idx % dataset.scale.query_pool_size();
        match workload {
            FairWorkloadKind::HnswVectorTopkJoin => {
                let q = &dataset.vector_queries[idx];
                self.run_vector_query(q).map(|v| v.len())
            }
            FairWorkloadKind::FtsBm25Snippets => {
                let q = &dataset.text_queries[idx];
                let rows = self
                    .client
                    .query(&self.stmt_fts, &[&q.org_id, &q.text])
                    .map_err(|e| format!("pg fts query: {e}"))?;
                Ok(rows.len())
            }
            FairWorkloadKind::HybridTextVectorRerankRrf => {
                let q = &dataset.text_queries[idx];
                let rows = self
                    .client
                    .query(&self.stmt_hybrid, &[&q.org_id, &q.text, &q.pg_vec_literal])
                    .map_err(|e| format!("pg hybrid query: {e}"))?;
                Ok(rows.len())
            }
            FairWorkloadKind::TrigramRegexSnippets => {
                let q = &dataset.regex_queries[idx];
                self.run_regex_query(q).map(|v| v.len())
            }
            FairWorkloadKind::SlaQuantilesWindow => {
                let q = &dataset.window_queries[idx];
                let rows = self
                    .client
                    .query(
                        &self.stmt_sla,
                        &[&q.org_id, &q.window_start_ms, &q.window_end_ms],
                    )
                    .map_err(|e| format!("pg sla query: {e}"))?;
                Ok(rows.len())
            }
            FairWorkloadKind::BillingKpiWindow => {
                let q = &dataset.window_queries[idx];
                self.run_billing_query(q).map(|c| c as usize)
            }
        }
    }
}

fn collect_plan_nodes(
    node: &serde_json::Value,
    node_types: &mut BTreeSet<String>,
    indexes: &mut BTreeSet<String>,
    has_seq_scan: &mut bool,
) {
    if let Some(nt) = node.get("Node Type").and_then(|v| v.as_str()) {
        node_types.insert(nt.to_owned());
        if nt == "Seq Scan" {
            let rel = node
                .get("Relation Name")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            // Ignore tiny 6-row permission table scan.
            if rel != "fair_app_permission" {
                *has_seq_scan = true;
            }
        }
    }
    if let Some(idx_name) = node.get("Index Name").and_then(|v| v.as_str()) {
        indexes.insert(idx_name.to_owned());
    }
    if let Some(plans) = node.get("Plans").and_then(|v| v.as_array()) {
        for child in plans {
            collect_plan_nodes(child, node_types, indexes, has_seq_scan);
        }
    }
}

fn pg_quote_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

fn capture_and_verify_pg_plans(
    postgres_url: &str,
    dataset: &FairDataset,
) -> Result<Vec<PostgresExplainSummary>, String> {
    let mut client =
        Client::connect(postgres_url, NoTls).map_err(|e| format!("pg explain connect: {e}"))?;
    client
        .batch_execute("SET hnsw.ef_search = 64; SET random_page_cost = 1.1;")
        .map_err(|e| format!("SET hnsw.ef_search / random_page_cost: {e}"))?;

    let mut plans = Vec::new();
    for profile in [PostgresProfile::Minimal, PostgresProfile::SafeApp] {
        for workload in FairWorkloadKind::ALL {
            let prep_sql = format!(
                "DEALLOCATE ALL; PREPARE fair_explain_plan AS {};",
                pg_sql_for(workload, profile)
            );
            client.batch_execute(&prep_sql).map_err(|e| {
                format!("PREPARE {} ({:?}) failed: {e}", workload.as_str(), profile)
            })?;

            let exec_sql = match workload {
                FairWorkloadKind::HnswVectorTopkJoin => {
                    let q = &dataset.vector_queries[0];
                    format!(
                        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE fair_explain_plan({}, {});",
                        pg_quote_literal(&q.org_id),
                        pg_quote_literal(&q.pg_vec_literal)
                    )
                }
                FairWorkloadKind::FtsBm25Snippets => {
                    let q = &dataset.text_queries[0];
                    format!(
                        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE fair_explain_plan({}, {});",
                        pg_quote_literal(&q.org_id),
                        pg_quote_literal(&q.text)
                    )
                }
                FairWorkloadKind::HybridTextVectorRerankRrf => {
                    let q = &dataset.text_queries[0];
                    format!(
                        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE fair_explain_plan({}, {}, {});",
                        pg_quote_literal(&q.org_id),
                        pg_quote_literal(&q.text),
                        pg_quote_literal(&q.pg_vec_literal)
                    )
                }
                FairWorkloadKind::TrigramRegexSnippets => {
                    let q = &dataset.regex_queries[0];
                    format!(
                        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE fair_explain_plan({}, {});",
                        pg_quote_literal(&q.org_id),
                        pg_quote_literal(&q.pattern)
                    )
                }
                FairWorkloadKind::SlaQuantilesWindow | FairWorkloadKind::BillingKpiWindow => {
                    let q = &dataset.window_queries[0];
                    format!(
                        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE fair_explain_plan({}, {}, {});",
                        pg_quote_literal(&q.org_id),
                        q.window_start_ms,
                        q.window_end_ms
                    )
                }
            };

            let messages = client.simple_query(&exec_sql).map_err(|e| {
                format!("EXPLAIN {} ({:?}) failed: {e}", workload.as_str(), profile)
            })?;
            let mut json_text = String::new();
            for msg in messages {
                if let postgres::SimpleQueryMessage::Row(row) = msg
                    && let Some(chunk) = row.get(0)
                {
                    json_text.push_str(chunk);
                }
            }
            let _ = client.batch_execute("DEALLOCATE fair_explain_plan;");
            let json_val: serde_json::Value = serde_json::from_str(&json_text).map_err(|e| {
                format!(
                    "parse EXPLAIN JSON for {} ({:?}): {e}",
                    workload.as_str(),
                    profile
                )
            })?;
            let root = json_val
                .as_array()
                .and_then(|arr| arr.first())
                .ok_or_else(|| {
                    format!("EXPLAIN returned unexpected JSON for {}", workload.as_str())
                })?;
            let execution_time_ms = root
                .get("Execution Time")
                .and_then(|v| v.as_f64())
                .unwrap_or(0.0);
            let mut node_types = BTreeSet::new();
            let mut indexes = BTreeSet::new();
            let mut has_seq_scan = false;
            if let Some(plan) = root.get("Plan") {
                collect_plan_nodes(plan, &mut node_types, &mut indexes, &mut has_seq_scan);
            }

            // Fail closed if PostgreSQL failed to use the intended HNSW or GIN index.
            match workload {
                FairWorkloadKind::HnswVectorTopkJoin => {
                    if !indexes.iter().any(|i| i.contains("_hnsw")) {
                        return Err(format!(
                            "fairness gate failed: PG {:?} hnsw_vector_topk_join did not use HNSW index (indexes={indexes:?}, nodes={node_types:?})",
                            profile
                        ));
                    }
                }
                FairWorkloadKind::FtsBm25Snippets | FairWorkloadKind::HybridTextVectorRerankRrf => {
                    if !indexes.iter().any(|i| i.contains("_fts")) {
                        return Err(format!(
                            "fairness gate failed: PG {:?} {} did not use GIN FTS index (indexes={indexes:?}, nodes={node_types:?})",
                            profile,
                            workload.as_str()
                        ));
                    }
                }
                FairWorkloadKind::TrigramRegexSnippets => {
                    if !indexes.iter().any(|i| i.contains("_trgm")) {
                        return Err(format!(
                            "fairness gate failed: PG {:?} trigram_regex_snippets did not use pg_trgm index (indexes={indexes:?}, nodes={node_types:?})",
                            profile
                        ));
                    }
                }
                FairWorkloadKind::SlaQuantilesWindow | FairWorkloadKind::BillingKpiWindow => {}
            }

            plans.push(PostgresExplainSummary {
                workload,
                profile,
                node_types: node_types.into_iter().collect(),
                indexes_used: indexes.into_iter().collect(),
                has_seq_scan,
                execution_time_ms,
            });
        }
    }
    Ok(plans)
}

fn recall_at_k(exact: &[u64], observed: &[u64]) -> f64 {
    if exact.is_empty() {
        return 1.0;
    }
    let exact_set: BTreeSet<u64> = exact.iter().copied().collect();
    let hits = observed
        .iter()
        .take(exact.len())
        .filter(|id| exact_set.contains(id))
        .count();
    hits as f64 / exact.len() as f64
}

fn verify_correctness_and_recall(
    rt: &tokio::runtime::Runtime,
    riffdb: &FairRiffdbRunner,
    postgres_url: &str,
    dataset: &FairDataset,
) -> Result<HnswRecallReport, String> {
    let mut pg_min = FairPostgresWorker::connect(postgres_url, PostgresProfile::Minimal)?;
    let mut pg_safe = FairPostgresWorker::connect(postgres_url, PostgresProfile::SafeApp)?;

    // 1. Measure Recall@10 across ALL query vectors in the pool on both engines.
    let mut riff_recall_sum = 0.0_f64;
    let mut pg_recall_sum = 0.0_f64;
    for vq in &dataset.vector_queries {
        let riff_ids = rt.block_on(riffdb.run_vector_query(vq, false))?;
        let pg_min_ids = pg_min.run_vector_query(vq)?;
        let pg_safe_ids = pg_safe.run_vector_query(vq)?;
        if riff_ids.len() != 10 || pg_min_ids.len() != 10 || pg_safe_ids.len() != 10 {
            return Err(format!(
                "vector top-10 length mismatch: riff={} pg_min={} pg_safe={}",
                riff_ids.len(),
                pg_min_ids.len(),
                pg_safe_ids.len()
            ));
        }
        riff_recall_sum += recall_at_k(&vq.exact_top10_doc_ids, &riff_ids);
        pg_recall_sum += recall_at_k(&vq.exact_top10_doc_ids, &pg_min_ids);
    }
    let n = dataset.vector_queries.len() as f64;
    let riff_recall = riff_recall_sum / n;
    let pg_recall = pg_recall_sum / n;
    if riff_recall < 0.70 || pg_recall < 0.70 {
        return Err(format!(
            "HNSW recall too low for valid comparison: riffdb={riff_recall:.3} pgvector={pg_recall:.3}"
        ));
    }

    // 2. Verify FTS, Hybrid, Regex exact row-ID parity, Billing exact count parity, SLA non-empty.
    for idx in 0..dataset.orgs.len() {
        let fts_r = rt.block_on(riffdb.run_fts_query(&dataset.text_queries[idx], false))?;
        let fts_p = pg_min.execute_workload(FairWorkloadKind::FtsBm25Snippets, dataset, idx)?;
        if fts_r == 0 || fts_p == 0 {
            return Err(format!(
                "FTS returned empty results on query {idx}: riff={fts_r} pg={fts_p}"
            ));
        }
        let hyb_r = rt.block_on(riffdb.run_hybrid_query(&dataset.text_queries[idx]))?;
        let hyb_p =
            pg_min.execute_workload(FairWorkloadKind::HybridTextVectorRerankRrf, dataset, idx)?;
        if hyb_r == 0 || hyb_p == 0 {
            return Err(format!(
                "Hybrid returned empty results on query {idx}: riff={hyb_r} pg={hyb_p}"
            ));
        }
        let reg_r = rt.block_on(riffdb.run_regex_query(&dataset.regex_queries[idx]))?;
        let reg_p = pg_min.run_regex_query(&dataset.regex_queries[idx])?;
        if reg_r != reg_p || reg_r.is_empty() {
            return Err(format!(
                "Regex row-ID parity mismatch on query {idx}: riff={reg_r:?} pg={reg_p:?}"
            ));
        }
        let bill_r = rt.block_on(riffdb.run_billing_query(&dataset.window_queries[idx]))?;
        let bill_p = pg_min.run_billing_query(&dataset.window_queries[idx])?;
        if bill_r != bill_p {
            return Err(format!(
                "Billing count parity mismatch on query {idx}: riff={bill_r} pg={bill_p}"
            ));
        }
        let sla_r = rt.block_on(riffdb.run_sla_query(&dataset.window_queries[idx]))?;
        let sla_p = pg_min.execute_workload(FairWorkloadKind::SlaQuantilesWindow, dataset, idx)?;
        if sla_r != sla_p || sla_r == 0 {
            return Err(format!(
                "SLA group count mismatch on query {idx}: riff={sla_r} pg={sla_p}"
            ));
        }
    }

    Ok(HnswRecallReport {
        queries_evaluated: dataset.vector_queries.len(),
        riffdb_recall_at_10: riff_recall,
        postgres_pgvector_recall_at_10: pg_recall,
    })
}

async fn measure_riffdb_unary_duration(
    runner: &FairRiffdbRunner,
    workload: FairWorkloadKind,
    dataset: &FairDataset,
    warmup: Duration,
    duration: Duration,
) -> Result<LatencyDistribution, String> {
    let warm_end = Instant::now() + warmup;
    let mut op = 0usize;
    while Instant::now() < warm_end {
        let _ = runner.execute_workload(workload, dataset, op).await?;
        op += 1;
    }
    let mut samples = Vec::with_capacity(8_192);
    let wall_t0 = Instant::now();
    let end = wall_t0 + duration;
    while Instant::now() < end {
        let t0 = Instant::now();
        let _ = runner.execute_workload(workload, dataset, op).await?;
        samples.push(u64::try_from(t0.elapsed().as_micros()).unwrap_or(u64::MAX));
        op += 1;
    }
    Ok(LatencyDistribution::from_samples(
        samples,
        1,
        wall_t0.elapsed(),
    ))
}

fn measure_pg_unary_duration(
    worker: &mut FairPostgresWorker,
    workload: FairWorkloadKind,
    dataset: &FairDataset,
    warmup: Duration,
    duration: Duration,
) -> Result<LatencyDistribution, String> {
    let warm_end = Instant::now() + warmup;
    let mut op = 0usize;
    while Instant::now() < warm_end {
        let _ = worker.execute_workload(workload, dataset, op)?;
        op += 1;
    }
    let mut samples = Vec::with_capacity(8_192);
    let wall_t0 = Instant::now();
    let end = wall_t0 + duration;
    while Instant::now() < end {
        let t0 = Instant::now();
        let _ = worker.execute_workload(workload, dataset, op)?;
        samples.push(u64::try_from(t0.elapsed().as_micros()).unwrap_or(u64::MAX));
        op += 1;
    }
    Ok(LatencyDistribution::from_samples(
        samples,
        1,
        wall_t0.elapsed(),
    ))
}

async fn measure_riffdb_concurrent_duration(
    runner: &FairRiffdbRunner,
    dataset: &Arc<FairDataset>,
    concurrency: usize,
    warmup: Duration,
    duration: Duration,
) -> Result<LatencyDistribution, String> {
    let barrier = Arc::new(tokio::sync::Barrier::new(concurrency));
    let mut handles = Vec::with_capacity(concurrency);
    for worker_idx in 0..concurrency {
        let session = runner.fresh_worker_session().await?;
        let ds = Arc::clone(dataset);
        let b = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            let mut op = worker_idx * 17;
            let warm_end = Instant::now() + warmup;
            while Instant::now() < warm_end {
                let wl = FairWorkloadKind::ALL[op % FairWorkloadKind::ALL.len()];
                session.execute_workload(wl, &ds, op).await?;
                op += 1;
            }
            b.wait().await;
            let wall_t0 = Instant::now();
            let end = wall_t0 + duration;
            let mut local = Vec::with_capacity(8_192);
            while Instant::now() < end {
                let wl = FairWorkloadKind::ALL[op % FairWorkloadKind::ALL.len()];
                let t0 = Instant::now();
                session.execute_workload(wl, &ds, op).await?;
                local.push(u64::try_from(t0.elapsed().as_micros()).unwrap_or(u64::MAX));
                op += 1;
            }
            Ok::<(Vec<u64>, Duration), String>((local, wall_t0.elapsed()))
        }));
    }
    let mut all_samples = Vec::new();
    let mut max_wall = Duration::ZERO;
    for handle in handles {
        let (local, wall) = handle
            .await
            .map_err(|e| format!("riffdb concurrent worker join: {e}"))??;
        all_samples.extend(local);
        if wall > max_wall {
            max_wall = wall;
        }
    }
    Ok(LatencyDistribution::from_samples(
        all_samples,
        concurrency,
        max_wall,
    ))
}

fn measure_pg_concurrent_duration(
    postgres_url: &str,
    profile: PostgresProfile,
    dataset: &Arc<FairDataset>,
    concurrency: usize,
    warmup: Duration,
    duration: Duration,
) -> Result<LatencyDistribution, String> {
    let barrier = Arc::new(Barrier::new(concurrency));
    let mut handles = Vec::with_capacity(concurrency);
    for worker_idx in 0..concurrency {
        let url = postgres_url.to_owned();
        let ds = Arc::clone(dataset);
        let b = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            let mut worker = FairPostgresWorker::connect(&url, profile)?;
            let mut op = worker_idx * 17;
            let warm_end = Instant::now() + warmup;
            while Instant::now() < warm_end {
                let wl = FairWorkloadKind::ALL[op % FairWorkloadKind::ALL.len()];
                worker.execute_workload(wl, &ds, op)?;
                op += 1;
            }
            b.wait();
            let wall_t0 = Instant::now();
            let end = wall_t0 + duration;
            let mut local = Vec::with_capacity(8_192);
            while Instant::now() < end {
                let wl = FairWorkloadKind::ALL[op % FairWorkloadKind::ALL.len()];
                let t0 = Instant::now();
                worker.execute_workload(wl, &ds, op)?;
                local.push(u64::try_from(t0.elapsed().as_micros()).unwrap_or(u64::MAX));
                op += 1;
            }
            Ok::<(Vec<u64>, Duration), String>((local, wall_t0.elapsed()))
        }));
    }
    let mut all_samples = Vec::new();
    let mut max_wall = Duration::ZERO;
    for handle in handles {
        let (local, wall) = handle
            .join()
            .map_err(|_| "pg concurrent worker panicked".to_owned())??;
        all_samples.extend(local);
        if wall > max_wall {
            max_wall = wall;
        }
    }
    Ok(LatencyDistribution::from_samples(
        all_samples,
        concurrency,
        max_wall,
    ))
}

/// Generates a unique shifting 10-day window for every `op` so scan-row/index-page
/// caches experience 0% hit rate across tens of thousands of operations.
fn unique_window_query(dataset: &FairDataset, op: usize) -> FairWindowQuery {
    let org_idx = op % dataset.orgs.len();
    let (org_uuid, ref org_id) = dataset.orgs[org_idx];
    let shift_ms = ((op as i64) * 17) % (20 * DAY_MS);
    let window_start_ms = BASE_EPOCH_MS + shift_ms;
    let window_end_ms = window_start_ms + 10 * DAY_MS;
    FairWindowQuery {
        org_uuid,
        org_id: org_id.clone(),
        window_start_ms,
        window_end_ms,
    }
}

async fn measure_riffdb_uncached_window_duration(
    runner: &FairRiffdbRunner,
    workload: FairWorkloadKind,
    dataset: &FairDataset,
    warmup: Duration,
    duration: Duration,
) -> Result<LatencyDistribution, String> {
    let warm_end = Instant::now() + warmup;
    let mut op = 0usize;
    while Instant::now() < warm_end {
        let q = unique_window_query(dataset, op);
        match workload {
            FairWorkloadKind::SlaQuantilesWindow => {
                let _ = runner.run_sla_query(&q).await?;
            }
            FairWorkloadKind::BillingKpiWindow => {
                let _ = runner.run_billing_query(&q).await?;
            }
            _ => {
                return Err(format!(
                    "unsupported uncached window workload: {}",
                    workload.as_str()
                ));
            }
        }
        op += 1;
    }
    let mut samples = Vec::with_capacity(8_192);
    let wall_t0 = Instant::now();
    let end = wall_t0 + duration;
    while Instant::now() < end {
        let q = unique_window_query(dataset, op);
        let t0 = Instant::now();
        match workload {
            FairWorkloadKind::SlaQuantilesWindow => {
                let _ = runner.run_sla_query(&q).await?;
            }
            FairWorkloadKind::BillingKpiWindow => {
                let _ = runner.run_billing_query(&q).await?;
            }
            _ => {
                return Err(format!(
                    "unsupported uncached window workload: {}",
                    workload.as_str()
                ));
            }
        }
        samples.push(u64::try_from(t0.elapsed().as_micros()).unwrap_or(u64::MAX));
        op += 1;
    }
    Ok(LatencyDistribution::from_samples(
        samples,
        1,
        wall_t0.elapsed(),
    ))
}

fn measure_pg_uncached_window_duration(
    worker: &mut FairPostgresWorker,
    workload: FairWorkloadKind,
    dataset: &FairDataset,
    warmup: Duration,
    duration: Duration,
) -> Result<LatencyDistribution, String> {
    let warm_end = Instant::now() + warmup;
    let mut op = 0usize;
    while Instant::now() < warm_end {
        let q = unique_window_query(dataset, op);
        match workload {
            FairWorkloadKind::SlaQuantilesWindow => {
                let _ = worker.run_sla_query(&q)?;
            }
            FairWorkloadKind::BillingKpiWindow => {
                let _ = worker.run_billing_query(&q)?;
            }
            _ => {
                return Err(format!(
                    "unsupported uncached window workload: {}",
                    workload.as_str()
                ));
            }
        }
        op += 1;
    }
    let mut samples = Vec::with_capacity(8_192);
    let wall_t0 = Instant::now();
    let end = wall_t0 + duration;
    while Instant::now() < end {
        let q = unique_window_query(dataset, op);
        let t0 = Instant::now();
        match workload {
            FairWorkloadKind::SlaQuantilesWindow => {
                let _ = worker.run_sla_query(&q)?;
            }
            FairWorkloadKind::BillingKpiWindow => {
                let _ = worker.run_billing_query(&q)?;
            }
            _ => {
                return Err(format!(
                    "unsupported uncached window workload: {}",
                    workload.as_str()
                ));
            }
        }
        samples.push(u64::try_from(t0.elapsed().as_micros()).unwrap_or(u64::MAX));
        op += 1;
    }
    Ok(LatencyDistribution::from_samples(
        samples,
        1,
        wall_t0.elapsed(),
    ))
}

fn reader_query_indices_excluding_last_org(dataset: &FairDataset) -> Vec<usize> {
    let last_org = dataset.orgs.len().saturating_sub(1);
    (0..dataset.scale.query_pool_size())
        .filter(|&i| i % dataset.orgs.len() != last_org)
        .collect()
}

async fn measure_riffdb_cross_tenant_write_mixed(
    runner: &FairRiffdbRunner,
    dataset: &Arc<FairDataset>,
    reader_concurrency: usize,
    warmup: Duration,
    duration: Duration,
) -> Result<(LatencyDistribution, u64), String> {
    let reader_indices = Arc::new(reader_query_indices_excluding_last_org(dataset));
    let (writer_org_uuid, writer_org_id) = dataset
        .orgs
        .last()
        .cloned()
        .ok_or_else(|| "fair dataset has no orgs".to_owned())?;
    let barrier = Arc::new(tokio::sync::Barrier::new(reader_concurrency + 1));
    let stop = Arc::new(AtomicBool::new(false));

    let writer_session = runner.fresh_worker_session().await?;
    let writer_barrier = Arc::clone(&barrier);
    let writer_stop = Arc::clone(&stop);
    let writer_handle = tokio::spawn(async move {
        writer_barrier.wait().await;
        let mut seq = 1u64;
        let mut committed = 0u64;
        while !writer_stop.load(Ordering::Relaxed) {
            writer_session
                .commit_bg_billing_invoice(writer_org_uuid, &writer_org_id, seq)
                .await?;
            seq += 1;
            committed += 1;
        }
        Ok::<u64, String>(committed)
    });

    let mut handles = Vec::with_capacity(reader_concurrency);
    for worker_idx in 0..reader_concurrency {
        let session = runner.fresh_worker_session().await?;
        let ds = Arc::clone(dataset);
        let indices = Arc::clone(&reader_indices);
        let b = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            let mut op = worker_idx * 17;
            let warm_end = Instant::now() + warmup;
            while Instant::now() < warm_end {
                let wl = FairWorkloadKind::ALL[op % FairWorkloadKind::ALL.len()];
                let q_idx = indices[op % indices.len()];
                session.execute_workload(wl, &ds, q_idx).await?;
                op += 1;
            }
            b.wait().await;
            let wall_t0 = Instant::now();
            let end = wall_t0 + duration;
            let mut local = Vec::with_capacity(8_192);
            while Instant::now() < end {
                let wl = FairWorkloadKind::ALL[op % FairWorkloadKind::ALL.len()];
                let q_idx = indices[op % indices.len()];
                let t0 = Instant::now();
                session.execute_workload(wl, &ds, q_idx).await?;
                local.push(u64::try_from(t0.elapsed().as_micros()).unwrap_or(u64::MAX));
                op += 1;
            }
            Ok::<(Vec<u64>, Duration), String>((local, wall_t0.elapsed()))
        }));
    }

    let mut all_samples = Vec::new();
    let mut max_wall = Duration::ZERO;
    let mut reader_err: Option<String> = None;
    for handle in handles {
        match handle
            .await
            .map_err(|e| format!("riffdb cross-tenant reader join: {e}"))
            .and_then(|res| res)
        {
            Ok((local, wall)) => {
                all_samples.extend(local);
                if wall > max_wall {
                    max_wall = wall;
                }
            }
            Err(err) => {
                stop.store(true, Ordering::Relaxed);
                if reader_err.is_none() {
                    reader_err = Some(err);
                }
            }
        }
    }
    stop.store(true, Ordering::Relaxed);
    let bg_writes = writer_handle
        .await
        .map_err(|e| format!("riffdb cross-tenant writer join: {e}"))??;
    if let Some(err) = reader_err {
        return Err(err);
    }
    Ok((
        LatencyDistribution::from_samples(all_samples, reader_concurrency, max_wall),
        bg_writes,
    ))
}

fn measure_pg_cross_tenant_write_mixed(
    postgres_url: &str,
    profile: PostgresProfile,
    dataset: &Arc<FairDataset>,
    reader_concurrency: usize,
    warmup: Duration,
    duration: Duration,
) -> Result<(LatencyDistribution, u64), String> {
    let reader_indices = Arc::new(reader_query_indices_excluding_last_org(dataset));
    let (_, writer_org_id) = dataset
        .orgs
        .last()
        .cloned()
        .ok_or_else(|| "fair dataset has no orgs".to_owned())?;
    let barrier = Arc::new(Barrier::new(reader_concurrency + 1));
    let stop = Arc::new(AtomicBool::new(false));

    let writer_url = postgres_url.to_owned();
    let writer_barrier = Arc::clone(&barrier);
    let writer_stop = Arc::clone(&stop);
    let run_tag = profile.as_str().to_owned();
    let writer_handle = thread::spawn(move || {
        let mut client = Client::connect(&writer_url, NoTls)
            .map_err(|e| format!("pg bg writer connect: {e}"))?;
        let ins_inv = client
            .prepare(
                "INSERT INTO fair_billing_invoices \
                 (org_id, invoice_id, customer_tier, status, amount_cents, discount_cents, seats, is_enterprise, auto_pay, issued_at_ms) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
            )
            .map_err(|e| format!("pg bg writer prepare: {e}"))?;
        writer_barrier.wait();
        let mut seq = 1u64;
        let mut committed = 0u64;
        while !writer_stop.load(Ordering::Relaxed) {
            let invoice_id = format!("bg-{run_tag}-{seq:08}");
            let amount_i64 = 250_000_i64 + (seq as i64 % 10_000);
            let discount_i64 = Some(12_500_i64);
            let seats = Some(42_i64);
            let is_enterprise = true;
            let auto_pay = Some(true);
            let issued_at_ms =
                BASE_EPOCH_MS + ((seq as i64 % 30) * DAY_MS) + ((seq as i64 % 60_000) * 1_000);
            client
                .execute(
                    &ins_inv,
                    &[
                        &writer_org_id,
                        &invoice_id,
                        &"enterprise",
                        &"paid",
                        &amount_i64,
                        &discount_i64,
                        &seats,
                        &is_enterprise,
                        &auto_pay,
                        &issued_at_ms,
                    ],
                )
                .map_err(|e| format!("pg bg writer insert: {e}"))?;
            seq += 1;
            committed += 1;
        }
        Ok::<u64, String>(committed)
    });

    let mut handles = Vec::with_capacity(reader_concurrency);
    for worker_idx in 0..reader_concurrency {
        let url = postgres_url.to_owned();
        let ds = Arc::clone(dataset);
        let indices = Arc::clone(&reader_indices);
        let b = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            let mut worker = FairPostgresWorker::connect(&url, profile)?;
            let mut op = worker_idx * 17;
            let warm_end = Instant::now() + warmup;
            while Instant::now() < warm_end {
                let wl = FairWorkloadKind::ALL[op % FairWorkloadKind::ALL.len()];
                let q_idx = indices[op % indices.len()];
                worker.execute_workload(wl, &ds, q_idx)?;
                op += 1;
            }
            b.wait();
            let wall_t0 = Instant::now();
            let end = wall_t0 + duration;
            let mut local = Vec::with_capacity(8_192);
            while Instant::now() < end {
                let wl = FairWorkloadKind::ALL[op % FairWorkloadKind::ALL.len()];
                let q_idx = indices[op % indices.len()];
                let t0 = Instant::now();
                worker.execute_workload(wl, &ds, q_idx)?;
                local.push(u64::try_from(t0.elapsed().as_micros()).unwrap_or(u64::MAX));
                op += 1;
            }
            Ok::<(Vec<u64>, Duration), String>((local, wall_t0.elapsed()))
        }));
    }

    let mut all_samples = Vec::new();
    let mut max_wall = Duration::ZERO;
    let mut reader_err: Option<String> = None;
    for handle in handles {
        match handle
            .join()
            .map_err(|_| "pg cross-tenant reader panicked".to_owned())
            .and_then(|res| res)
        {
            Ok((local, wall)) => {
                all_samples.extend(local);
                if wall > max_wall {
                    max_wall = wall;
                }
            }
            Err(err) => {
                stop.store(true, Ordering::Relaxed);
                if reader_err.is_none() {
                    reader_err = Some(err);
                }
            }
        }
    }
    stop.store(true, Ordering::Relaxed);
    let bg_writes = writer_handle
        .join()
        .map_err(|_| "pg cross-tenant writer panicked".to_owned())??;
    if let Some(err) = reader_err {
        return Err(err);
    }
    Ok((
        LatencyDistribution::from_samples(all_samples, reader_concurrency, max_wall),
        bg_writes,
    ))
}

/// Runs the complete fair RiffDB (public gRPC) vs native PostgreSQL 19 + `pgvector` benchmark.
pub fn run_fair_benchmark(
    riffdbd_bin: &Path,
    work_dir: &Path,
    postgres_url: &str,
    scale: FairScale,
) -> Result<FairBenchmarkReport, String> {
    let dataset = Arc::new(FairDataset::generate(scale));

    eprintln!(
        "==> [fair] Seeding PostgreSQL ({} docs x {FAIR_VECTOR_DIM}-dim, {} logs, {} invoices, {} tasks) and building per-org HNSW/GIN indexes...",
        dataset.docs.len(),
        dataset.logs.len(),
        dataset.invoices.len(),
        dataset.tasks.len()
    );
    let (postgres_version, pgvector_version, pg_seed_elapsed) =
        FairPostgresWorker::seed_schema_and_data(postgres_url, &dataset)?;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("tokio runtime: {e}"))?;

    let fair_dir = work_dir.join("fair-bench");
    std::fs::create_dir_all(&fair_dir).map_err(|e| format!("create fair_dir: {e}"))?;
    let daemon = SpawnedRiffdbd::spawn(riffdbd_bin, &fair_dir)?;

    eprintln!("==> [fair] Seeding live riffdbd and awaiting HNSW/FTS projection readiness...");
    let (riffdb, riff_seed_elapsed) = rt.block_on(FairRiffdbRunner::setup_and_seed(
        &daemon.endpoint,
        &daemon.bootstrap_credential,
        &dataset,
    ))?;

    eprintln!("==> [fair] Verifying PostgreSQL EXPLAIN (ANALYZE) index plans...");
    let postgres_plans = capture_and_verify_pg_plans(postgres_url, &dataset)?;

    eprintln!(
        "==> [fair] Verifying correctness, parity, and HNSW Recall@10 across {} query vectors...",
        dataset.vector_queries.len()
    );
    let hnsw_recall = verify_correctness_and_recall(&rt, &riffdb, postgres_url, &dataset)?;

    let warmup = scale.warmup_duration();
    let unary_dur = scale.unary_duration();
    let conc_dur = scale.concurrent_duration();

    let mut pg_min = FairPostgresWorker::connect(postgres_url, PostgresProfile::Minimal)?;
    let mut pg_safe = FairPostgresWorker::connect(postgres_url, PostgresProfile::SafeApp)?;

    let mut unary_workloads = Vec::with_capacity(FairWorkloadKind::ALL.len());
    for workload in FairWorkloadKind::ALL {
        eprintln!(
            "==> [fair] Measuring unary c=1 steady-state ({}s): {}",
            unary_dur.as_secs(),
            workload.label()
        );
        let riff_stats = rt.block_on(measure_riffdb_unary_duration(
            &riffdb, workload, &dataset, warmup, unary_dur,
        ))?;
        let min_stats =
            measure_pg_unary_duration(&mut pg_min, workload, &dataset, warmup, unary_dur)?;
        let safe_stats =
            measure_pg_unary_duration(&mut pg_safe, workload, &dataset, warmup, unary_dur)?;
        unary_workloads.push(FairUnaryComparison {
            workload,
            label: workload.label().to_owned(),
            methodology_note: workload.methodology_note().to_owned(),
            riffdb_grpc: riff_stats,
            postgres_minimal: min_stats,
            postgres_safe_app: safe_stats,
        });
    }

    let mut uncached_window_workloads = Vec::with_capacity(2);
    for workload in [
        FairWorkloadKind::SlaQuantilesWindow,
        FairWorkloadKind::BillingKpiWindow,
    ] {
        eprintln!(
            "==> [fair] Measuring unary c=1 uncached unique-window ({}s): {}",
            unary_dur.as_secs(),
            workload.label()
        );
        let riff_stats = rt.block_on(measure_riffdb_uncached_window_duration(
            &riffdb, workload, &dataset, warmup, unary_dur,
        ))?;
        let min_stats = measure_pg_uncached_window_duration(
            &mut pg_min,
            workload,
            &dataset,
            warmup,
            unary_dur,
        )?;
        let safe_stats = measure_pg_uncached_window_duration(
            &mut pg_safe,
            workload,
            &dataset,
            warmup,
            unary_dur,
        )?;
        uncached_window_workloads.push(FairUnaryComparison {
            workload,
            label: format!("{} [unique uncached windows]", workload.label()),
            methodology_note: format!(
                "{} (every request uses unique shifting window bounds: 0% scan-row cache hit rate)",
                workload.methodology_note()
            ),
            riffdb_grpc: riff_stats,
            postgres_minimal: min_stats,
            postgres_safe_app: safe_stats,
        });
    }

    let mut concurrent_cells = Vec::new();
    for &concurrency in scale.concurrency_levels() {
        eprintln!(
            "==> [fair] Measuring 6-workload mixed steady-state (c={concurrency}, {}s)...",
            conc_dur.as_secs()
        );
        let riff_conc = rt.block_on(measure_riffdb_concurrent_duration(
            &riffdb,
            &dataset,
            concurrency,
            warmup,
            conc_dur,
        ))?;
        let min_conc = measure_pg_concurrent_duration(
            postgres_url,
            PostgresProfile::Minimal,
            &dataset,
            concurrency,
            warmup,
            conc_dur,
        )?;
        let safe_conc = measure_pg_concurrent_duration(
            postgres_url,
            PostgresProfile::SafeApp,
            &dataset,
            concurrency,
            warmup,
            conc_dur,
        )?;
        concurrent_cells.push(ConcurrentComparisonCell {
            workload_label: "fair_6_workload_mixed".to_owned(),
            concurrency,
            riffdb: riff_conc,
            postgres_minimal: min_conc,
            postgres_safe_app: safe_conc,
        });
    }

    let cross_tenant_readers = match scale {
        FairScale::Smoke => 4,
        FairScale::Full => 8,
    };
    eprintln!(
        "==> [fair] Measuring 6-workload mixed under cross-tenant durable background writes (readers={cross_tenant_readers}, writer=1, {}s)...",
        conc_dur.as_secs()
    );
    let (riff_ct, riff_bg_writes) = rt.block_on(measure_riffdb_cross_tenant_write_mixed(
        &riffdb,
        &dataset,
        cross_tenant_readers,
        warmup,
        conc_dur,
    ))?;
    let (min_ct, min_bg_writes) = measure_pg_cross_tenant_write_mixed(
        postgres_url,
        PostgresProfile::Minimal,
        &dataset,
        cross_tenant_readers,
        warmup,
        conc_dur,
    )?;
    let (safe_ct, safe_bg_writes) = measure_pg_cross_tenant_write_mixed(
        postgres_url,
        PostgresProfile::SafeApp,
        &dataset,
        cross_tenant_readers,
        warmup,
        conc_dur,
    )?;
    let cross_tenant_write_mixed = Some(FairCrossTenantWriteCell {
        reader_concurrency: cross_tenant_readers,
        writer_concurrency: 1,
        riffdb: riff_ct,
        riffdb_bg_writes: riff_bg_writes,
        postgres_minimal: min_ct,
        postgres_minimal_bg_writes: min_bg_writes,
        postgres_safe_app: safe_ct,
        postgres_safe_app_bg_writes: safe_bg_writes,
    });

    drop(daemon);

    Ok(FairBenchmarkReport {
        schema: FAIR_BENCH_SCHEMA_VERSION.to_owned(),
        disclosure: FairDatasetDisclosure {
            scale: scale.as_str().to_owned(),
            org_count: dataset.orgs.len(),
            total_docs: dataset.docs.len(),
            vector_dim: FAIR_VECTOR_DIM,
            total_logs: dataset.logs.len(),
            total_invoices: dataset.invoices.len(),
            total_tasks: dataset.tasks.len(),
            query_pool_size: scale.query_pool_size(),
            warmup_ms: u64::try_from(warmup.as_millis()).unwrap_or(u64::MAX),
            unary_duration_ms: u64::try_from(unary_dur.as_millis()).unwrap_or(u64::MAX),
            concurrent_duration_ms: u64::try_from(conc_dur.as_millis()).unwrap_or(u64::MAX),
        },
        postgres_version,
        pgvector_version,
        riffdb_seed_ms: u64::try_from(riff_seed_elapsed.as_millis()).unwrap_or(u64::MAX),
        postgres_seed_ms: u64::try_from(pg_seed_elapsed.as_millis()).unwrap_or(u64::MAX),
        hnsw_recall,
        postgres_plans,
        unary_workloads,
        uncached_window_workloads,
        concurrent_cells,
        cross_tenant_write_mixed,
    })
}

/// Formats a transparent Markdown report including corpus disclosure, HNSW Recall@10,
/// and PostgreSQL `EXPLAIN (ANALYZE)` index-usage verification.
#[must_use]
pub fn format_fair_markdown_summary(report: &FairBenchmarkReport) -> String {
    use std::fmt::Write as _;
    let d = &report.disclosure;
    let mut out = String::new();
    let _ = writeln!(
        out,
        "# Fair RiffDB vs Native PostgreSQL + pgvector Comparison"
    );
    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "- **Scale:** `{}` ({} orgs, {} multi-sentence docs × {}-dim cosine embeddings, {} logs, {} invoices, {} tasks)",
        d.scale,
        d.org_count,
        d.total_docs,
        d.vector_dim,
        d.total_logs,
        d.total_invoices,
        d.total_tasks
    );
    let _ = writeln!(
        out,
        "- **Query stream & timing:** {} rotating parameterized queries/workload; warmup {} ms, unary {} ms/workload, concurrent {} ms/cell",
        d.query_pool_size, d.warmup_ms, d.unary_duration_ms, d.concurrent_duration_ms
    );
    let _ = writeln!(
        out,
        "- **Engines:** Live `riffdbd` (public gRPC) vs PostgreSQL `{}` (`pgvector {}`, `pg_trgm`, per-org list-partitioned HNSW `m=16, ef_construction=64, ef_search=64`, in-statement `safe-app` auth)",
        report.postgres_version, report.pgvector_version
    );
    let _ = writeln!(
        out,
        "- **Seed + index build:** RiffDB `{} ms`, PostgreSQL `{} ms`",
        report.riffdb_seed_ms, report.postgres_seed_ms
    );
    let _ = writeln!(
        out,
        "- **HNSW Recall@10 ({} queries vs exact cosine ground truth):** RiffDB **{:.3}**, PostgreSQL `pgvector` **{:.3}**",
        report.hnsw_recall.queries_evaluated,
        report.hnsw_recall.riffdb_recall_at_10,
        report.hnsw_recall.postgres_pgvector_recall_at_10
    );
    let _ = writeln!(out);
    let _ = writeln!(out, "## Unary Steady-State Comparison (`c = 1`)");
    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "| Workload | Engine | Ops | QPS | p50 (µs) | p95 (µs) | p99 (µs) | Mean (µs) |"
    );
    let _ = writeln!(out, "|---|---|---:|---:|---:|---:|---:|---:|");
    for w in &report.unary_workloads {
        for (engine, stats) in [
            ("RiffDB (gRPC)", &w.riffdb_grpc),
            ("PG minimal", &w.postgres_minimal),
            ("PG safe-app", &w.postgres_safe_app),
        ] {
            let _ = writeln!(
                out,
                "| {} | {} | {} | {} | {} | {} | {} | {} |",
                w.label,
                engine,
                stats.operations,
                stats.qps,
                stats.p50_us,
                stats.p95_us,
                stats.p99_us,
                stats.mean_us
            );
        }
    }
    if !report.uncached_window_workloads.is_empty() {
        let _ = writeln!(out);
        let _ = writeln!(
            out,
            "## Uncached Unique-Window Analytics Comparison (`c = 1`, 0% Scan-Cache Hits)"
        );
        let _ = writeln!(out);
        let _ = writeln!(
            out,
            "| Workload | Engine | Ops | QPS | p50 (µs) | p95 (µs) | p99 (µs) | Mean (µs) |"
        );
        let _ = writeln!(out, "|---|---|---:|---:|---:|---:|---:|---:|");
        for w in &report.uncached_window_workloads {
            for (engine, stats) in [
                ("RiffDB (gRPC)", &w.riffdb_grpc),
                ("PG minimal", &w.postgres_minimal),
                ("PG safe-app", &w.postgres_safe_app),
            ] {
                let _ = writeln!(
                    out,
                    "| {} | {} | {} | {} | {} | {} | {} | {} |",
                    w.label,
                    engine,
                    stats.operations,
                    stats.qps,
                    stats.p50_us,
                    stats.p95_us,
                    stats.p99_us,
                    stats.mean_us
                );
            }
        }
    }
    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "## Concurrent 6-Workload Mixed Steady-State Comparison"
    );
    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "| Workers | Engine | Ops | QPS | p50 (µs) | p95 (µs) | p99 (µs) |"
    );
    let _ = writeln!(out, "|---:|---|---:|---:|---:|---:|---:|");
    for c in &report.concurrent_cells {
        for (engine, stats) in [
            ("RiffDB (gRPC)", &c.riffdb),
            ("PG minimal", &c.postgres_minimal),
            ("PG safe-app", &c.postgres_safe_app),
        ] {
            let _ = writeln!(
                out,
                "| {} | {} | {} | {} | {} | {} | {} |",
                c.concurrency,
                engine,
                stats.operations,
                stats.qps,
                stats.p50_us,
                stats.p95_us,
                stats.p99_us
            );
        }
    }
    if let Some(ct) = &report.cross_tenant_write_mixed {
        let _ = writeln!(out);
        let _ = writeln!(
            out,
            "## Concurrent 6-Workload Mixed Under Cross-Tenant Durable Writes (`readers = {}, writer = {}`)",
            ct.reader_concurrency, ct.writer_concurrency
        );
        let _ = writeln!(out);
        let _ = writeln!(
            out,
            "| Engine | Read Ops | Read QPS | p50 (µs) | p95 (µs) | p99 (µs) | Cross-Tenant Bg Writes |"
        );
        let _ = writeln!(out, "|---|---:|---:|---:|---:|---:|---:|");
        for (engine, stats, writes) in [
            ("RiffDB (gRPC)", &ct.riffdb, ct.riffdb_bg_writes),
            (
                "PG minimal",
                &ct.postgres_minimal,
                ct.postgres_minimal_bg_writes,
            ),
            (
                "PG safe-app",
                &ct.postgres_safe_app,
                ct.postgres_safe_app_bg_writes,
            ),
        ] {
            let _ = writeln!(
                out,
                "| {} | {} | {} | {} | {} | {} | {} |",
                engine,
                stats.operations,
                stats.qps,
                stats.p50_us,
                stats.p95_us,
                stats.p99_us,
                writes
            );
        }
    }
    let _ = writeln!(out);
    let _ = writeln!(out, "## PostgreSQL `EXPLAIN (ANALYZE)` Index Verification");
    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "| Workload | Profile | Indexes Used | Seq Scan? | Plan Exec (ms) |"
    );
    let _ = writeln!(out, "|---|---|---|---|---:|");
    for p in &report.postgres_plans {
        let _ = writeln!(
            out,
            "| `{}` | `{}` | `{}` | {} | {:.3} |",
            p.workload.as_str(),
            p.profile.as_str(),
            if p.indexes_used.is_empty() {
                "(none)".to_owned()
            } else {
                p.indexes_used.join(", ")
            },
            if p.has_seq_scan { "YES" } else { "no" },
            p.execution_time_ms
        );
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fair_bench_artifacts_and_ground_truth_compile_offline() {
        let artifacts = compile_fair_artifacts().expect("fair artifacts must compile");
        assert_eq!(artifacts.query_module.queries().len(), 6);
        for query_name in ["BillingKpiWindow", "SlaQuantilesWindow"] {
            let compiled = artifacts
                .query_module
                .queries()
                .iter()
                .find(|q| q.name() == query_name)
                .unwrap_or_else(|| panic!("missing compiled query {query_name}"));
            let programs: Vec<&riffdb_query_ir::QueryAccessProgramV1> = match compiled.plan() {
                riffdb_query_module::CompiledNamedQueryPlan::V1(program) => vec![program],
                riffdb_query_module::CompiledNamedQueryPlan::OperationalV1(family) => family
                    .members()
                    .iter()
                    .map(|member| member.program())
                    .collect(),
                riffdb_query_module::CompiledNamedQueryPlan::OrderFamilyV1(family) => family
                    .members()
                    .iter()
                    .map(|member| member.program())
                    .collect(),
                other => panic!("unexpected plan variant for {query_name}: {other:?}"),
            };
            assert!(!programs.is_empty(), "empty plan for {query_name}");
            for program in programs {
                assert!(
                    program.steps()[0].covered_result_layout().is_some(),
                    "{query_name} must attach CoveredResultLayoutV1 for zero-point-read index-only scan"
                );
                assert_eq!(
                    program.cost().point_reads(),
                    0,
                    "{query_name} must charge 0 point_reads under covering index"
                );
            }
        }
        let ds = FairDataset::generate(FairScale::Smoke);
        assert_eq!(ds.orgs.len(), 2);
        assert_eq!(ds.docs.len(), 1_600);
        assert_eq!(ds.docs[0].embedding.len(), FAIR_VECTOR_DIM);
        assert_eq!(ds.vector_queries.len(), 32);
        for vq in &ds.vector_queries {
            assert_eq!(vq.exact_top10_doc_ids.len(), 10);
        }
    }

    #[test]
    fn fair_bench_riffdb_live_smoke_verifies_all_six_workloads_and_hnsw_recall() {
        let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        let root = manifest_dir.join("../..");
        let bin_path = root.join("target/debug/riffdbd");
        if !bin_path.is_file() {
            let build = std::process::Command::new(env!("CARGO"))
                .current_dir(&root)
                .args([
                    "build",
                    "--locked",
                    "--bin",
                    "riffdbd",
                    "--target-dir",
                    "target",
                ])
                .status()
                .expect("build riffdbd");
            assert!(build.success(), "cargo build riffdbd failed");
        }
        let work_dir =
            std::env::temp_dir().join(format!("riffdb-fair-smoke-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&work_dir);
        std::fs::create_dir_all(&work_dir).expect("create temp dir");
        let daemon = SpawnedRiffdbd::spawn(&bin_path, &work_dir).expect("spawn riffdbd");
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .expect("tokio runtime");
        let dataset = FairDataset::generate(FairScale::Smoke);
        let (runner, _seed_elapsed) = rt
            .block_on(FairRiffdbRunner::setup_and_seed(
                &daemon.endpoint,
                &daemon.bootstrap_credential,
                &dataset,
            ))
            .expect("setup and seed fair smoke");

        // Verify HNSW Recall@10 across all 32 rotating 384-dim query vectors.
        let mut recall_sum = 0.0_f64;
        for vq in &dataset.vector_queries {
            let ids = rt
                .block_on(runner.run_vector_query(vq, false))
                .expect("vector query");
            assert_eq!(ids.len(), 10, "expected top-10 vector results");
            recall_sum += recall_at_k(&vq.exact_top10_doc_ids, &ids);
        }
        let mean_recall = recall_sum / dataset.vector_queries.len() as f64;
        assert!(
            mean_recall >= 0.85,
            "expected RiffDB HNSW Recall@10 >= 0.85, got {mean_recall:.3}"
        );

        // Verify all 6 workloads return valid non-empty results across the rotating pool.
        for (idx, wl) in FairWorkloadKind::ALL.iter().enumerate() {
            let count = rt
                .block_on(runner.execute_workload(*wl, &dataset, idx))
                .unwrap_or_else(|e| panic!("workload {} failed: {e}", wl.as_str()));
            assert!(count > 0, "workload {} returned 0 rows", wl.as_str());
        }

        // Verify all 6 workloads stay fresh and error-free under continuous cross-tenant writes.
        let ds_arc = Arc::new(dataset);
        let (ct_stats, bg_writes) = rt
            .block_on(measure_riffdb_cross_tenant_write_mixed(
                &runner,
                &ds_arc,
                4,
                Duration::from_millis(400),
                Duration::from_secs(2),
            ))
            .expect("cross-tenant concurrent read+write smoke must succeed without FreshnessUnsatisfied");
        assert!(ct_stats.operations > 0, "expected cross-tenant read ops");
        assert!(
            bg_writes > 0,
            "expected cross-tenant durable background writes"
        );

        drop(daemon);
        let _ = std::fs::remove_dir_all(&work_dir);
    }
}
