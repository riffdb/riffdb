//! Head-to-head RiffDB vs PostgreSQL benchmark for ADR-0339 query capabilities:
//! 1. `multi_page_cursor_scan`: Bounded public stream and compiled index continuation
//!    on an immutable seed vs PostgreSQL keyset pagination.
//! 2. `stemmed_fuzzy_bm25_with_snippets`: Porter2 English stemming (`english_stem_v2`), bounded Levenshtein
//!    fuzzy search (`edit_distance <= 1`), and UTF-8 snippet extraction vs PostgreSQL `tsvector` + `fuzzystrmatch`.
//! 3. `trigram_regex_with_snippets`: Trigram-prefiltered linear-time Thompson NFA regular expression
//!    search (`matches_regex`) + snippet extraction vs PostgreSQL `~*` regex + matched-span highlighting.
//! 4. `hnsw_vector_multi_source_join`: Partitioned HNSW (`PartitionedHnswIndex`) top-k `nearest(...)`
//!    joined with related `Project` entities at a unified snapshot epoch vs PostgreSQL vector top-k + `JOIN`.
//! 5. `hybrid_vector_bm25_rrf`: Single-query hybrid vector + `riff_bm25_v1` Reciprocal Rank Fusion
//!    (`hybrid_rrf_v1`) vs PostgreSQL CTE combining vector rank and fixed-point BM25 rank.
//! 6. `runtime_byte_budgeted_wide_page`: Runtime byte-budgeted cursor pagination over 1 MiB (`string<1048576>`)
//!    `TraceSpan` columns with `Limit<100>` vs PostgreSQL keyset pagination over wide text columns.
//! 7. `composable_eav_joined_order_nulls_last`: Composable multi-clause EAV candidate intersection (`RunDatum`)
//!    with parameterized joined-key `ORDER BY metric_ranks.sort_key ASC NULLS LAST` vs PostgreSQL multi-join + `LEFT JOIN ... NULLS LAST`.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use postgres::{Client, NoTls, Statement};
use riffdb_auth::bootstrap_secret::BootstrapCredential as RetainedBootstrapCredential;
use riffdb_client_rust::{
    ApplicationCommand, ApplicationContract, ApplicationValue, AttemptBudget, BearerCredential,
    BootstrapCallMetadata, BootstrapCredential as TransportBootstrapCredential, CallMetadata,
    NamedQuery, QueryOptions, RiffDbClient, StableApplicationClient, app_v1, v1,
};
use riffdb_columnar::{
    ColumnarProjectionDefinition, ColumnarSnapshot, LiveRow, NearestCandidate,
    NearestCandidateAdmission, NearestGraphCache, NearestQueryRequest, OrgKey, PrimaryKeyBytes,
    QueryBudget, RegisteredDefinition, nearest_query_snapshot_with_cache,
};
use riffdb_contract_compiler::compile_contract_source;
use riffdb_contract_ir::ContractBundle;
use riffdb_policy::PolicyScopedView;
use riffdb_projection::{
    LongPatternPartitionV1, TokenizedTextConfigV1, TokenizedTextFieldV1, TokenizedTextMutationV1,
    TokenizedTextPartitionIndexV1,
};
use riffdb_query_executor::{
    BoundPredicate, CoveredResultBatch, QueryBackendFault, QueryNearestPage, QueryParameters,
    QueryReadView, QueryResultValue, QueryRow as ExecQueryRow, QueryScanPage,
    execute_page_in_snapshot, execute_tokenized_text_v1, execute_tokenized_text_with_vector_v1,
};
use riffdb_query_ir::{QueryAccessProgramV1, QueryAccessStep, QueryPredicateOperator};
use riffdb_query_module::{
    ApplicationManifest, CompiledApplicationRole, CompiledTokenizedTextResultSetV1,
    NamedQuerySource, QueryModule, QueryModuleCandidate, QueryModuleName, QueryModuleVersion,
    compile_application_role, generate_rust_application_client,
    generate_typescript_application_client,
};
use riffdb_service::{QueryRow, join_vector_nearest_with_related_entities_v1};
use riffdb_types::{
    CanonicalRecord, CanonicalValue, CanonicalVector, CapabilityGrantV1, CommitSequence,
    CompiledLongPatternV1, DistanceMetric, EntityKeyBuilder, EntityKeyHash, EntityVersion,
    FrontierPosition, LongPatternBoundsV1, LongPatternOperatorV1, LongPatternProfileV1,
    OwnedCapacitySharedV1, PartitionKeyHash, ProjectionGeneration, TextAnalyzerV1,
};
use serde::{Deserialize, Serialize};
use tonic::transport::Endpoint;

use crate::{
    ConcurrentComparisonCell, LatencyDistribution, PostgresProfile, SeedScale, SpawnedRiffdbd,
    bootstrap_request, fresh_request_id_bytes, hex_encode, role_capability_request,
};

mod parity;
use parity::{Answer, app_text, app_u64, canonical_text, canonical_u64, verify};

fn regex_bounds() -> LongPatternBoundsV1 {
    LongPatternBoundsV1::new(
        8_000, 144_000, 128, 1_000_000, 20_000, 100_000, 4_000_000, 10_000, 8_000, 144_000, 8_000,
        128, 1_000_000, 128,
    )
    .expect("long pattern bounds")
}
const REGEX: &str = r"error \[conn-40[0-9]{2}\] leader (lease|quorum) timeout";
const SEARCH: &str = "conect fail";
fn log_line(idx: u64) -> String {
    if idx <= 6 {
        format!("error [conn-40{idx:02}] leader lease timeout")
    } else {
        format!("info [conn-10{idx:02}] heartbeat ok")
    }
}
fn incident(idx: u64) -> String {
    match idx {
        1..=8 => format!("Café connections failed {idx:03}"),
        9..=16 => format!("Café connected worker {idx:03}"),
        _ => format!("Café stable worker {idx:03}"),
    }
}
fn embedding(idx: u64) -> CanonicalVector {
    let base = idx as f32 * 0.05;
    CanonicalVector::new(vec![
        base,
        base * 0.5,
        1.0 / idx as f32,
        (idx % 7) as f32 * 0.1,
        0.25,
        0.75,
        (idx % 5) as f32 * 0.2,
        1.0,
    ])
    .expect("seed vector")
}

const ADV_CONTRACT_LINEAGE: &str = "AdvVectorTasks";
const ADV_CONTRACT_VERSION: u64 = 1;
const ADV_MODULE_NAME: &str = "adv_search_bench";
const ADV_MODULE_VERSION: u64 = 1;
const ADV_ROLE_NAME: &str = "AdvSearchBenchApplication";

const ADV_VECTOR_CONTRACT: &str = r#"
contract AdvVectorTasks version 1 {
  entity TaskVec {
    key (org_id: uuid, task_id: u64)
    field project_id: string<32>
    field priority_rank: i64
    field body: string<512>
    vector_field embedding(8, euclidean, (project_id), staleness_slo 60, model "bench", current_version "v1", replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000, ann_threshold 32, recall_target_bps 9500)
    index by_org_priority (org_id, priority_rank, task_id) cover (project_id, body)
    text_index search((body weight 10), analyzer english_stem_v2, staleness_slo 60, replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000, result boolean_v1, max_terms 16, max_candidates 10000, max_results 1000)
  }

  entity LogEntry {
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
      max_verification_bytes 16777216, max_results 499, staleness_slo 60,
      replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000,
      retained_generations 8
    )
  }

  entity AdvProject {
    key (org_id: uuid, task_id: u64, project_id: string<32>)
    field tier: string<32>
    index by_org_project (org_id, task_id, project_id) cover (tier)
    reference task (org_id, task_id) -> TaskVec(org_id, task_id)
  }

  enum RunOrder {
    MetricAsc,
    MetricDesc,
    StartTimeDesc,
    StartTimeAsc,
  }

  entity TraceSpan {
    key (org_id: uuid, span_id: string<32>)
    field start_time_ns: i64
    field packed_span_json: string<1048576>
    index by_start_time (org_id, start_time_ns, span_id)
  }

  entity ExperimentRun {
    key (org_id: uuid, run_id: string<32>)
    field status: string<32>
    field start_time: i64
    field packed_payload: string<1048576>
    index by_start_time (org_id, start_time, run_id)
  }

  entity RunDatum {
    key (org_id: uuid, run_id: string<32>, entry_id: string<96>)
    field kind: string<16>
    field item_key: string<64>
    field sort_key: i64
    index by_item_sort (org_id, kind, item_key, sort_key, run_id, entry_id)
    reference run (org_id, run_id) -> ExperimentRun(org_id, run_id)
  }

  aggregate TaskVecs {
    root TaskVec
    partition_by org_id
    conflict_key (org_id, task_id)
  }

  aggregate LogEntries {
    root LogEntry
    partition_by org_id
    conflict_key (org_id, log_id)
  }

  aggregate AdvProjects {
    root AdvProject
    partition_by org_id
    conflict_key (org_id, task_id, project_id)
  }

  aggregate TraceSpans {
    root TraceSpan
    partition_by org_id
    conflict_key (org_id, span_id)
  }

  aggregate ExperimentRuns {
    root ExperimentRun
    partition_by org_id
    conflict_key (org_id, run_id)
  }

  aggregate RunData {
    root RunDatum
    partition_by org_id
    conflict_key (org_id, run_id, entry_id)
  }

  command SeedTaskVec {
    input idempotency_key: string<128>
    input org_id: uuid
    input task_id: u64
    input project_id: string<32>
    input priority_rank: i64
    input body: string<512>
    input embedding: vector<8>
    input submitted_model: string<128>
    input submitted_version: string<128>
    idempotency_key idempotency_key
    create TaskVec(org_id, task_id) as t
      else TaskExists { task_id: task_id }
    set t.project_id = project_id
    set t.priority_rank = priority_rank
    set t.body = body
    embed t.embedding = embedding from (submitted_model, submitted_version)
    return Created { task_id: task_id }
  }

  command RefreshTaskVector {
    input idempotency_key: string<128>
    input org_id: uuid
    input task_id: u64
    input embedding: vector<8>
    input submitted_model: string<128>
    input submitted_version: string<128>
    idempotency_key idempotency_key
    mutate TaskVec(org_id, task_id) as task else Missing {}
    embed task.embedding = embedding from (submitted_model, submitted_version)
    return Refreshed {}
  }

  command SeedLogEntry {
    input idempotency_key: string<128>
    input org_id: uuid
    input log_id: u64
    input line: string<256>
    idempotency_key idempotency_key
    create LogEntry(org_id, log_id) as l
      else LogExists { log_id: log_id }
    set l.line = line
    return Created { log_id: log_id }
  }

  command SeedAdvProject {
    input idempotency_key: string<128>
    input org_id: uuid
    input project_id: string<32>
    input task_id: u64
    input tier: string<32>
    idempotency_key idempotency_key
    read TaskVec(org_id, task_id) as task else TaskMissing { task_id: task_id }
    create AdvProject(org_id, task_id, project_id) as p
      else ProjectExists { project_id: project_id }
    set p.tier = tier
    return Created { project_id: project_id }
  }

  command SeedTraceSpan {
    input idempotency_key: string<128>
    input org_id: uuid
    input span_id: string<32>
    input start_time_ns: i64
    input packed_span_json: string<1048576>
    idempotency_key idempotency_key
    create TraceSpan(org_id, span_id) as s
      else SpanExists { span_id: span_id }
    set s.start_time_ns = start_time_ns
    set s.packed_span_json = packed_span_json
    return Created { span_id: span_id }
  }

  command SeedExperimentRun {
    input idempotency_key: string<128>
    input org_id: uuid
    input run_id: string<32>
    input status: string<32>
    input start_time: i64
    input packed_payload: string<1048576>
    idempotency_key idempotency_key
    create ExperimentRun(org_id, run_id) as r
      else RunExists { run_id: run_id }
    set r.status = status
    set r.start_time = start_time
    set r.packed_payload = packed_payload
    return Created { run_id: run_id }
  }

  command SeedRunDatum {
    input idempotency_key: string<128>
    input org_id: uuid
    input run_id: string<32>
    input entry_id: string<96>
    input kind: string<16>
    input item_key: string<64>
    input sort_key: i64
    idempotency_key idempotency_key
    read ExperimentRun(org_id, run_id) as r
      else RunNotFound { run_id: run_id }
    create RunDatum(org_id, run_id, entry_id) as d
      else DatumExists { entry_id: entry_id }
    set d.kind = kind
    set d.item_key = item_key
    set d.sort_key = sort_key
    return Created { entry_id: entry_id }
  }
}
"#;

const PAGINATE_TASKS_QUERY: &str = r#"
query PaginateTasks(
    $org_id: TaskVec.org_id,
    $limit: Limit<32> = 32,
    $after: Cursor?
) {
    many tasks from TaskVec
        where org_id == $org_id
        order by priority_rank asc, task_id asc
        take $limit after $after
        else SnapshotExpired

    return Found {
        tasks: tasks {
            task_id
            priority_rank
            project_id
        }
    }

    outcomes Found | SnapshotExpired
}
"#;

const SEARCH_INCIDENTS_FUZZY_SNIPPETS_QUERY: &str = r#"
query SearchIncidentsFuzzySnippets(
    $org_id: TaskVec.org_id,
    $query: TaskVec.body,
    $limit: Limit<499> = 10,
    $offset: u64 = 0
) {
    many incidents from TaskVec
        where org_id == $org_id
        matching(search, fuzzy, 1, $query, riff_bm25_snippets_v1)
        order by task_id asc
        take $limit offset $offset

    return Found {
        incidents: incidents {
            task_id
            body
        }
    }

    outcomes Found
}
"#;

const SEARCH_LOGS_REGEX_QUERY: &str = r#"
query SearchLogsRegex(
    $org_id: LogEntry.org_id,
    $pattern: LogEntry.line,
    $limit: Limit<50> = 50,
    $after: Cursor?
) {
    candidates matched_logs: LogEntry.log_id
        from LogEntry.log_id using by_line_pattern
            where org_id == $org_id
                && line matches_regex $pattern
        within 500
        else LimitExceeded

    many logs from LogEntry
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

const SEARCH_INCIDENTS_HYBRID_RRF_QUERY: &str = r#"
query SearchIncidentsHybridRrf(
    $org_id: TaskVec.org_id,
    $query: TaskVec.body,
    $query_vec: TaskVec.embedding,
    $limit: Limit<499> = 10,
    $offset: u64 = 0
) {
    many incidents from TaskVec
        where org_id == $org_id
        matching(search, fuzzy, 1, $query, hybrid_rrf_snippets_v1(embedding, $query_vec))
        order by task_id asc
        take $limit offset $offset

    return Found {
        incidents: incidents {
            task_id
            project_id
            body
        }
    }

    outcomes Found
}
"#;

const NEAREST_PROJECTS_QUERY: &str = r#"
query NearestProjects($org_id: TaskVec.org_id, $vec: TaskVec.embedding) {
    source projected TaskVec.embedding
    freshness causal inherit_session_commit true max_wait_ms 5000
    many tasks from TaskVec
        where org_id == $org_id
        nearest(embedding, $vec, 10)
    many projects from AdvProject
        for each task in tasks
        where org_id == $org_id && task_id == task.task_id
        order by project_id asc
        take 1 per task
    return Found {
        tasks: tasks {
            task_id
            project_id
            projects: projects { project_id tier }
        }
    }
    outcomes Found
}
"#;

const PAGINATE_WIDE_TRACE_SPANS_QUERY: &str = r#"
query PaginateWideTraceSpans(
    $org_id: TraceSpan.org_id,
    $limit: Limit<100> = 100,
    $after: Cursor?
) {
    many spans from TraceSpan
        where org_id == $org_id
        order by start_time_ns asc, span_id asc
        take $limit after $after
        else SnapshotExpired

    return Found {
        spans: spans {
            span_id
            start_time_ns
            packed_span_json
        }
    }

    outcomes Found | SnapshotExpired
}
"#;

const SEARCH_RUNS_COMPOSABLE_QUERY: &str = r#"
query SearchRunsComposable(
    $org_id: ExperimentRun.org_id,
    $c1_kind: RunDatum.kind,
    $c1_item_key: RunDatum.item_key,
    $c1_min_sort_key: RunDatum.sort_key?,
    $c1_max_sort_key: RunDatum.sort_key?,
    $c2_kind: RunDatum.kind?,
    $c2_item_key: RunDatum.item_key?,
    $c2_min_sort_key: RunDatum.sort_key?,
    $c2_max_sort_key: RunDatum.sort_key?,
    $c3_kind: RunDatum.kind?,
    $c3_item_key: RunDatum.item_key?,
    $c3_min_sort_key: RunDatum.sort_key?,
    $c3_max_sort_key: RunDatum.sort_key?,
    $c4_kind: RunDatum.kind?,
    $c4_item_key: RunDatum.item_key?,
    $c4_min_sort_key: RunDatum.sort_key?,
    $c4_max_sort_key: RunDatum.sort_key?,
    $filter_status: ExperimentRun.status?,
    $min_start_time: ExperimentRun.start_time?,
    $max_start_time: ExperimentRun.start_time?,
    $order_metric_key: RunDatum.item_key?,
    $order: RunOrder,
    $limit: Limit<100> = 100,
    $after: Cursor?
) {
    candidates matched_runs: ExperimentRun.run_id from intersect {
        RunDatum.run_id using by_item_sort
            where org_id == $org_id
                && kind == $c1_kind
                && item_key == $c1_item_key
                && when $c1_min_sort_key { sort_key >= $c1_min_sort_key }
                && when $c1_max_sort_key { sort_key <= $c1_max_sort_key },
        RunDatum.run_id using by_item_sort
            where org_id == $org_id
                && when $c2_kind { kind == $c2_kind }
                && when $c2_item_key { item_key == $c2_item_key }
                && when $c2_min_sort_key { sort_key >= $c2_min_sort_key }
                && when $c2_max_sort_key { sort_key <= $c2_max_sort_key },
        RunDatum.run_id using by_item_sort
            where org_id == $org_id
                && when $c3_kind { kind == $c3_kind }
                && when $c3_item_key { item_key == $c3_item_key }
                && when $c3_min_sort_key { sort_key >= $c3_min_sort_key }
                && when $c3_max_sort_key { sort_key <= $c3_max_sort_key },
        RunDatum.run_id using by_item_sort
            where org_id == $org_id
                && when $c4_kind { kind == $c4_kind }
                && when $c4_item_key { item_key == $c4_item_key }
                && when $c4_min_sort_key { sort_key >= $c4_min_sort_key }
                && when $c4_max_sort_key { sort_key <= $c4_max_sort_key },
    } within 200 else LimitExceeded

    many metric_ranks from RunDatum
        where org_id == $org_id
            && kind == "metric"
            && when $order_metric_key { item_key == $order_metric_key }
        order by sort_key asc, run_id asc, entry_id asc
        take 200

    many runs from ExperimentRun
        where org_id == $org_id
            && run_id in matched_runs
            && when $filter_status { status == $filter_status }
            && when $min_start_time { start_time >= $min_start_time }
            && when $max_start_time { start_time <= $max_start_time }
        order by $order {
            MetricAsc: metric_ranks.sort_key asc nulls last, start_time desc, run_id asc;
            MetricDesc: metric_ranks.sort_key desc nulls last, start_time desc, run_id asc;
            StartTimeDesc: start_time desc, run_id asc;
            StartTimeAsc: start_time asc, run_id asc;
        }
        take $limit after $after else LimitExceeded

    return Found {
        runs: runs {
            run_id
            status
            start_time
            packed_payload
        }
    }

    outcomes Found | LimitExceeded
}
"#;

const ADV_SEARCH_QUERY_SOURCES: [(&str, &str); 7] = [
    ("NearestProjects", NEAREST_PROJECTS_QUERY),
    ("PaginateTasks", PAGINATE_TASKS_QUERY),
    ("PaginateWideTraceSpans", PAGINATE_WIDE_TRACE_SPANS_QUERY),
    (
        "SearchIncidentsFuzzySnippets",
        SEARCH_INCIDENTS_FUZZY_SNIPPETS_QUERY,
    ),
    (
        "SearchIncidentsHybridRrf",
        SEARCH_INCIDENTS_HYBRID_RRF_QUERY,
    ),
    ("SearchLogsRegex", SEARCH_LOGS_REGEX_QUERY),
    ("SearchRunsComposable", SEARCH_RUNS_COMPOSABLE_QUERY),
];

/// Compiled contract, query module, manifest, and application role for the ADR-0339 search benchmark.
pub struct CompiledAdvSearchArtifacts {
    /// Compiled contract bundle.
    pub contract: ContractBundle,
    /// Compiled RiffQL query module.
    pub query_module: QueryModule,
    /// Parsed application manifest.
    pub manifest: ApplicationManifest,
    /// Compiled application role.
    pub role: CompiledApplicationRole,
}

/// Compiles the ADR-0339 search contract, query module, manifest, application role, and generated clients.
pub fn compile_adv_search_artifacts() -> Result<CompiledAdvSearchArtifacts, String> {
    let contract = compile_contract_source(ADV_VECTOR_CONTRACT)
        .map_err(|diagnostics| format!("adv contract compile failed: {diagnostics:?}"))?;
    let queries = ADV_SEARCH_QUERY_SOURCES
        .iter()
        .map(|(name, source)| NamedQuerySource::new(*name, *source).map_err(|e| format!("{e}")))
        .collect::<Result<Vec<_>, _>>()?;
    let candidate = QueryModuleCandidate::new(
        QueryModuleName::new(ADV_MODULE_NAME).map_err(|e| format!("{e}"))?,
        QueryModuleVersion::new(ADV_MODULE_VERSION)
            .ok_or_else(|| "invalid module version".to_owned())?,
        queries,
    )
    .map_err(|e| format!("{e}"))?;
    let query_module = QueryModule::compile(candidate, &contract)
        .map_err(|e| format!("adv query compile: {e:?}"))?;

    let generated_rust = generate_rust_application_client(&query_module, &contract, &[]);
    let generated_ts = generate_typescript_application_client(&query_module, &contract, &[]);
    for (name, _) in ADV_SEARCH_QUERY_SOURCES {
        if !generated_rust.contains(name) || !generated_ts.contains(name) {
            return Err(format!("generated SDK client missing query {name}"));
        }
    }

    let contract_hash_hex = hex_encode(contract.bundle_hash().as_bytes());
    let module_hash_hex = hex_encode(query_module.identity().as_bytes());
    let query_entries: Vec<serde_json::Value> = ADV_SEARCH_QUERY_SOURCES
        .iter()
        .map(|(name, _)| {
            serde_json::json!({
                "name": name,
                "source": format!("queries/{ADV_MODULE_NAME}/{name}.riffq")
            })
        })
        .collect();
    let query_names: Vec<&str> = ADV_SEARCH_QUERY_SOURCES
        .iter()
        .map(|(name, _)| *name)
        .collect();
    let manifest_json = serde_json::json!({
        "application": "adv-search-bench",
        "contract": {
            "bundle_hash": contract_hash_hex,
            "lineage": ADV_CONTRACT_LINEAGE,
            "source": "contracts/adv_vector_tasks.riff",
            "version": ADV_CONTRACT_VERSION
        },
        "generation": {
            "mcp": "fixtures/query-modules/adv_search_bench.mcp.json",
            "rust": "fixtures/query-modules/adv_search_bench.rs",
            "typescript": "clients/typescript/adv_search_bench/client.ts"
        },
        "query_modules": [
            {
                "module_hash": module_hash_hex,
                "name": ADV_MODULE_NAME,
                "queries": query_entries,
                "version": ADV_MODULE_VERSION
            }
        ],
        "roles": [
            {
                "commands": [
                    "RefreshTaskVector",
                    "SeedAdvProject",
                    "SeedExperimentRun",
                    "SeedLogEntry",
                    "SeedRunDatum",
                    "SeedTaskVec",
                    "SeedTraceSpan"
                ],
                "environment": "development",
                "name": ADV_ROLE_NAME,
                "queries": query_names,
                "tenant_scope": "global"
            }
        ],
        "schema": "riffdb.application-manifest/v1",
        "seed_inputs": ["examples/ticketdesk/seed/dev.jsonl"]
    });
    let manifest = ApplicationManifest::parse(&manifest_json.to_string())
        .map_err(|e| format!("adv manifest parse failed: {e:?}"))?;
    let role = compile_application_role(
        &manifest,
        ADV_ROLE_NAME,
        None,
        &contract,
        std::slice::from_ref(&query_module),
    )
    .map_err(|e| format!("adv compile_application_role failed: {e:?}"))?;

    Ok(CompiledAdvSearchArtifacts {
        contract,
        query_module,
        manifest,
        role,
    })
}

/// Identifier for each ADR-0339 head-to-head query benchmark workload.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdvancedSearchWorkloadKind {
    /// Snapshot-pinned multi-page cursor scan across pages (`WP-909`).
    MultiPageCursorScan,
    /// Porter2 English stemming + bounded Levenshtein fuzzy BM25 + snippet extraction (`WP-911`).
    StemmedFuzzyBm25WithSnippets,
    /// Trigram-prefiltered Thompson NFA regex + snippet extraction (`WP-911`).
    TrigramRegexWithSnippets,
    /// Multi-segment HNSW top-k vector search joined with related entities (`WP-910`).
    HnswVectorMultiSourceJoin,
    /// Single-query hybrid vector + BM25 Reciprocal Rank Fusion (`WP-910`).
    HybridVectorBm25Rrf,
    /// Runtime byte-budgeted cursor pagination over 1 MiB (`string<1048576>`) columns with `Limit<100>`.
    RuntimeByteBudgetedWidePage,
    /// Composable multi-clause EAV candidate intersection + joined-key `ORDER BY ... NULLS LAST`.
    ComposableEavJoinedOrderNullsLast,
}

impl AdvancedSearchWorkloadKind {
    /// All 7 benchmark workloads in canonical execution order.
    pub const ALL: [Self; 7] = [
        Self::MultiPageCursorScan,
        Self::StemmedFuzzyBm25WithSnippets,
        Self::TrigramRegexWithSnippets,
        Self::HnswVectorMultiSourceJoin,
        Self::HybridVectorBm25Rrf,
        Self::RuntimeByteBudgetedWidePage,
        Self::ComposableEavJoinedOrderNullsLast,
    ];

    /// Canonical snake_case workload identifier.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::MultiPageCursorScan => "multi_page_cursor_scan",
            Self::StemmedFuzzyBm25WithSnippets => "stemmed_fuzzy_bm25_with_snippets",
            Self::TrigramRegexWithSnippets => "trigram_regex_with_snippets",
            Self::HnswVectorMultiSourceJoin => "hnsw_vector_multi_source_join",
            Self::HybridVectorBm25Rrf => "hybrid_vector_bm25_rrf",
            Self::RuntimeByteBudgetedWidePage => "runtime_byte_budgeted_wide_page",
            Self::ComposableEavJoinedOrderNullsLast => "composable_eav_joined_order_nulls_last",
        }
    }

    /// Human-readable description of the RiffDB construct exercised.
    #[must_use]
    pub const fn construct_description(self) -> &'static str {
        match self {
            Self::MultiPageCursorScan => {
                "Covered executor continuation and public 4-page stream (32 rows/page, 128 rows total)"
            }
            Self::StemmedFuzzyBm25WithSnippets => {
                "english_stem_v2 + Levenshtein fuzzy (d<=1) + extract_snippet_v1"
            }
            Self::TrigramRegexWithSnippets => {
                "long_pattern_v1 MatchesRegex (3-gram prefilter + Thompson NFA) + snippet"
            }
            Self::HnswVectorMultiSourceJoin => {
                "PartitionedHnswIndex nearest(k=10) + related Project entity join"
            }
            Self::HybridVectorBm25Rrf => {
                "Text-admitted Euclidean rank + riff_bm25_v1 integer RRF (k=60)"
            }
            Self::RuntimeByteBudgetedWidePage => {
                "Runtime 4 MiB byte-budgeted cursor page over string<1048576> with Limit<100>"
            }
            Self::ComposableEavJoinedOrderNullsLast => {
                "Composable 4-clause RunDatum intersection + joined ORDER BY metric_ranks.sort_key ASC NULLS LAST"
            }
        }
    }
}

/// Unary latency comparison cell for one ADR-0339 workload.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct UnaryAdvancedSearchComparison {
    /// Workload identifier.
    pub workload: AdvancedSearchWorkloadKind,
    /// Description of the RiffDB construct exercised.
    pub construct_description: String,
    /// RiffDB compiled-plan unary latency distribution (`c = 1`).
    pub riffdb: LatencyDistribution,
    /// RiffDB public-client (`StableApplicationClient` over live `riffdbd` gRPC) unary latency distribution (`c = 1`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub riffdb_public_client: Option<LatencyDistribution>,
    /// PostgreSQL `minimal` unary latency distribution (`c = 1`).
    pub postgres_minimal: LatencyDistribution,
    /// PostgreSQL `safe-app` unary latency distribution (`c = 1`).
    pub postgres_safe_app: LatencyDistribution,
}

/// Search routing for the measured vector joins within one shared-cache mix.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct VectorRoutes {
    /// Joined reads served by the warmed graph.
    pub hnsw: usize,
    /// Joined reads served by the exact evaluator while the cache was busy.
    pub exact: usize,
}

/// Complete ADR-0339 benchmark report section.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdvancedSearchAndCursorBenchReport {
    /// Number of workloads passing pre-timing count and ordered-result checks.
    pub verified_parity_checks: usize,
    /// Observed row counts for the workloads whose ordered results matched on all paths.
    #[serde(default)]
    pub verified_ordered_rows: BTreeMap<String, usize>,
    /// In-process measured join counts by concurrency, excluding warmup.
    #[serde(default)]
    pub vector_routes: BTreeMap<usize, VectorRoutes>,
    /// Unary (`c = 1`) latency comparison across all 7 workloads.
    pub unary_workloads: Vec<UnaryAdvancedSearchComparison>,
    /// Concurrent throughput and tail latency across the 7-workload mix.
    pub concurrent_cells: Vec<ConcurrentComparisonCell>,
}

struct AllowAllAdmission;
impl NearestCandidateAdmission for AllowAllAdmission {
    type Error = std::convert::Infallible;
    fn admit(&mut self, _row: NearestCandidate<'_>) -> Result<bool, Self::Error> {
        Ok(true)
    }
}

fn adv_bench_predicates_match(row: &ExecQueryRow, predicates: &[BoundPredicate]) -> bool {
    predicates.iter().all(|pred| {
        if matches!(pred.value(), CanonicalValue::Null) {
            return true;
        }
        let Some(val) = row.field(pred.field()) else {
            return false;
        };
        match pred.operator() {
            QueryPredicateOperator::Equal => val == pred.value(),
            QueryPredicateOperator::NotEqual => val != pred.value(),
            QueryPredicateOperator::Less => match (val, pred.value()) {
                (CanonicalValue::I64(a), CanonicalValue::I64(b)) => a < b,
                (CanonicalValue::U64(a), CanonicalValue::U64(b)) => a < b,
                (CanonicalValue::String(a), CanonicalValue::String(b)) => a.as_str() < b.as_str(),
                _ => false,
            },
            QueryPredicateOperator::LessEqual => match (val, pred.value()) {
                (CanonicalValue::I64(a), CanonicalValue::I64(b)) => a <= b,
                (CanonicalValue::U64(a), CanonicalValue::U64(b)) => a <= b,
                (CanonicalValue::String(a), CanonicalValue::String(b)) => a.as_str() <= b.as_str(),
                _ => false,
            },
            QueryPredicateOperator::Greater => match (val, pred.value()) {
                (CanonicalValue::I64(a), CanonicalValue::I64(b)) => a > b,
                (CanonicalValue::U64(a), CanonicalValue::U64(b)) => a > b,
                (CanonicalValue::String(a), CanonicalValue::String(b)) => a.as_str() > b.as_str(),
                _ => false,
            },
            QueryPredicateOperator::GreaterEqual => match (val, pred.value()) {
                (CanonicalValue::I64(a), CanonicalValue::I64(b)) => a >= b,
                (CanonicalValue::U64(a), CanonicalValue::U64(b)) => a >= b,
                (CanonicalValue::String(a), CanonicalValue::String(b)) => a.as_str() >= b.as_str(),
                _ => false,
            },
            _ => false,
        }
    })
}

struct AdvBenchInMemoryReadView<'a> {
    tasks: &'a [ExecQueryRow],
    trace_spans: &'a [ExecQueryRow],
    experiment_runs: &'a [ExecQueryRow],
    run_data: &'a [ExecQueryRow],
}

impl QueryReadView for AdvBenchInMemoryReadView<'_> {
    type Error = ();

    fn fault(&self, _error: &Self::Error) -> QueryBackendFault {
        QueryBackendFault::Unavailable
    }

    fn application_head(&self) -> u64 {
        1
    }

    fn point(
        &mut self,
        _step: &QueryAccessStep,
        _predicates: &[BoundPredicate],
        _policy: &PolicyScopedView,
    ) -> Result<Option<ExecQueryRow>, Self::Error> {
        Ok(None)
    }

    fn dependent_point_batch(
        &mut self,
        _step: &QueryAccessStep,
        predicates: &[Vec<BoundPredicate>],
        _policy: &PolicyScopedView,
    ) -> Result<Vec<Option<ExecQueryRow>>, Self::Error> {
        Ok(predicates
            .iter()
            .map(|preds| {
                self.experiment_runs
                    .iter()
                    .find(|r| adv_bench_predicates_match(r, preds))
                    .cloned()
            })
            .collect())
    }

    fn scan(
        &mut self,
        step: &QueryAccessStep,
        predicates: &[BoundPredicate],
        limit: u64,
        _after: Option<&[u8]>,
        _after_inclusive: bool,
        _policy: &PolicyScopedView,
    ) -> Result<QueryScanPage, Self::Error> {
        let source = if step.entity() == "TraceSpan" {
            self.trace_spans
        } else {
            self.run_data
        };
        let mut matched = source
            .iter()
            .filter(|r| adv_bench_predicates_match(r, predicates))
            .cloned()
            .collect::<Vec<_>>();
        let limit_usize = usize::try_from(limit).unwrap_or(usize::MAX);
        if matched.len() > limit_usize {
            matched.truncate(limit_usize);
            QueryScanPage::continued(matched, 1, limit + 1, vec![1, 1]).ok_or(())
        } else {
            Ok(QueryScanPage::exact_end(matched, 1))
        }
    }

    fn scan_covered(
        &mut self,
        step: &QueryAccessStep,
        predicates: &[BoundPredicate],
        limit: u64,
        after: Option<&[u8]>,
        _policy: &PolicyScopedView,
    ) -> Result<Option<CoveredResultBatch>, Self::Error> {
        let Some(layout) = step.covered_result_layout() else {
            return Ok(None);
        };
        let tasks = step.entity() == "TaskVec";
        let source = if tasks { self.tasks } else { self.run_data };
        let start = after
            .map(|token| token.try_into().map(u64::from_be_bytes).map_err(|_| ()))
            .transpose()?
            .unwrap_or(0) as usize;
        let matched = source
            .get(start..)
            .ok_or(())?
            .iter()
            .filter(|r| adv_bench_predicates_match(r, predicates))
            .take(usize::try_from(limit).unwrap_or(usize::MAX))
            .map(|r| {
                layout
                    .fields()
                    .iter()
                    .map(|f| r.field(f.name()).expect("covered field").clone())
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        let scanned = matched.len() as u64;
        let end = start + matched.len();
        let next = (tasks && end < source.len()).then(|| (end as u64).to_be_bytes().to_vec());
        CoveredResultBatch::checked(
            layout.clone(),
            matched,
            1,
            scanned + u64::from(next.is_some()),
            0,
            next,
        )
        .map(Some)
        .ok_or(())
    }

    fn nearest(
        &mut self,
        _step: &QueryAccessStep,
        _predicates: &[BoundPredicate],
        _k: u32,
        _policy: &PolicyScopedView,
    ) -> Result<QueryNearestPage, Self::Error> {
        Err(())
    }
}

/// Pre-built deterministic RiffDB state for the 7 benchmark workloads.
pub struct RiffdbAdvancedSearchState {
    cursor_rows: Vec<ExecQueryRow>,
    cursor_program: OwnedCapacitySharedV1<QueryAccessProgramV1>,
    cursor_params: QueryParameters,
    text_columns: [riffdb_types::FieldId; 3],
    tokenized_index: TokenizedTextPartitionIndexV1,
    fuzzy_snippets_query: OwnedCapacitySharedV1<CompiledTokenizedTextResultSetV1>,
    hybrid_rrf_query: OwnedCapacitySharedV1<CompiledTokenizedTextResultSetV1>,
    long_pattern_partition: LongPatternPartitionV1,
    compiled_regex: CompiledLongPatternV1,
    ann_def: RegisteredDefinition,
    ann_snapshot: ColumnarSnapshot,
    ann_cache: NearestGraphCache,
    ann_request: NearestQueryRequest,
    related_project_rows: Vec<QueryRow>,
    paginate_wide_spans_program: OwnedCapacitySharedV1<QueryAccessProgramV1>,
    paginate_wide_spans_params: QueryParameters,
    trace_span_rows: Vec<ExecQueryRow>,
    search_runs_composable_program: OwnedCapacitySharedV1<QueryAccessProgramV1>,
    search_runs_composable_params: QueryParameters,
    experiment_run_rows: Vec<ExecQueryRow>,
    run_datum_rows: Vec<ExecQueryRow>,
}

impl RiffdbAdvancedSearchState {
    /// Builds deterministic RiffDB state covering 128 paginated tasks, 128 technical incident documents,
    /// 64 structured log lines, and 128 8-dimensional embedding vectors across 8 projects.
    #[must_use]
    pub fn build_deterministic() -> Self {
        // 1. Multi-page cursor dataset: 128 ordered tasks split into 4 bounded pages of 32 rows.
        let mut cursor_rows = Vec::with_capacity(128);
        for idx in 1..=128_u64 {
            cursor_rows.push(
                ExecQueryRow::checked(
                    "TaskVec".into(),
                    BTreeMap::from([
                        ("org_id".to_owned(), CanonicalValue::Uuid([7; 16])),
                        ("task_id".to_owned(), CanonicalValue::U64(idx)),
                        ("priority_rank".to_owned(), CanonicalValue::I64(idx as i64)),
                        (
                            "project_id".to_owned(),
                            CanonicalValue::string(format!("proj-{:02}", (idx - 1) % 8 + 1))
                                .unwrap(),
                        ),
                        (
                            "body".to_owned(),
                            CanonicalValue::string(incident(idx)).unwrap(),
                        ),
                    ]),
                )
                .expect("task"),
            );
        }

        // 2. Compile the RiffQL named queries
        // and build the TokenizedTextPartitionIndexV1 matching the compiled plan identity.
        let bundle = compile_contract_source(ADV_VECTOR_CONTRACT).expect("compile vector contract");
        let search_candidate = QueryModuleCandidate::new(
            QueryModuleName::new("adv_search_bench").expect("module name"),
            QueryModuleVersion::new(1).expect("v1"),
            vec![
                NamedQuerySource::new("PaginateTasks", PAGINATE_TASKS_QUERY).unwrap(),
                NamedQuerySource::new("PaginateWideTraceSpans", PAGINATE_WIDE_TRACE_SPANS_QUERY)
                    .expect("paginate wide trace spans query"),
                NamedQuerySource::new(
                    "SearchIncidentsFuzzySnippets",
                    SEARCH_INCIDENTS_FUZZY_SNIPPETS_QUERY,
                )
                .expect("fuzzy snippets query"),
                NamedQuerySource::new(
                    "SearchIncidentsHybridRrf",
                    SEARCH_INCIDENTS_HYBRID_RRF_QUERY,
                )
                .expect("hybrid rrf query"),
                NamedQuerySource::new("SearchRunsComposable", SEARCH_RUNS_COMPOSABLE_QUERY)
                    .expect("search runs composable query"),
            ],
        )
        .expect("search candidate");
        let search_module =
            QueryModule::compile(search_candidate, &bundle).expect("compile search module");
        let generated_rust_client = generate_rust_application_client(&search_module, &bundle, &[]);
        assert!(generated_rust_client.contains("SearchIncidentsFuzzySnippets"));
        assert!(generated_rust_client.contains("SearchIncidentsHybridRrf"));
        assert!(generated_rust_client.contains("PaginateWideTraceSpans"));
        assert!(generated_rust_client.contains("SearchRunsComposable"));
        let fuzzy_snippets_query = search_module
            .query("SearchIncidentsFuzzySnippets")
            .and_then(|q| q.shared_tokenized_text_result())
            .expect("compiled fuzzy snippets query");
        let hybrid_rrf_query = search_module
            .query("SearchIncidentsHybridRrf")
            .and_then(|q| q.shared_tokenized_text_result())
            .expect("compiled hybrid rrf query");
        let paginate_wide_spans_program = search_module
            .query("PaginateWideTraceSpans")
            .and_then(|q| q.shared_ordinary_program())
            .expect("compiled paginate wide trace spans program");
        let search_runs_composable_program = search_module
            .query("SearchRunsComposable")
            .and_then(|q| q.order_family())
            .and_then(|f| {
                f.members()
                    .iter()
                    .find(|m| m.variant_name() == "MetricAsc")
                    .map(|m| m.shared_program())
            })
            .expect("compiled search runs composable MetricAsc program");

        let entity_schema = &bundle.schema().entities()[0];
        let entity_id = entity_schema.id();
        let find_field = |name: &str| {
            entity_schema
                .record()
                .fields()
                .iter()
                .find(|f| f.name() == name)
                .expect("field")
                .id()
        };
        let task_id_field = find_field("task_id");
        let proj_field = find_field("project_id");
        let body_field = find_field("body");
        let vec_field = find_field("embedding");
        let plan_fields = fuzzy_snippets_query
            .tokenized_plan()
            .fields()
            .iter()
            .map(|f| TokenizedTextFieldV1::new(f.field(), f.weight()).expect("weight"))
            .collect();
        let config = TokenizedTextConfigV1::new(
            fuzzy_snippets_query.tokenized_plan().index_identity(),
            TextAnalyzerV1::EnglishStemV2,
            plan_fields,
        )
        .expect("tokenized config");
        let mut tokenized_index = TokenizedTextPartitionIndexV1::new(
            config,
            PartitionKeyHash::from_bytes([0x11; 32]),
            ProjectionGeneration::new(1).expect("gen 1"),
        );
        let mut mutations = Vec::with_capacity(128);
        let org_uuid = [7_u8; 16];
        for idx in 1..=128_u64 {
            let mut kb = EntityKeyBuilder::new(entity_id);
            kb.push_uuid(&org_uuid).expect("org uuid");
            kb.push_u64(idx).expect("key u64");
            let key = kb.finish().expect("entity key");
            let proj_id = format!("proj-{:02}", ((idx - 1) % 8) + 1);
            let body = incident(idx);
            let cvec = embedding(idx);
            let record = CanonicalRecord::new(vec![
                (task_id_field, CanonicalValue::U64(idx)),
                (
                    proj_field,
                    CanonicalValue::string(proj_id).expect("proj str"),
                ),
                (
                    body_field,
                    CanonicalValue::string(body.clone()).expect("body str"),
                ),
                (vec_field, CanonicalValue::Vector(cvec)),
            ])
            .expect("doc record");
            mutations.push(
                TokenizedTextMutationV1::upsert(key, vec![(body_field, body)], record)
                    .expect("upsert"),
            );
        }
        tokenized_index
            .apply(CommitSequence::new(10).expect("epoch 10"), &mutations)
            .expect("apply tokenized mutations");

        // 3. LongPatternPartitionV1 with 64 log lines and a trigram-prefiltered Thompson NFA regex.
        let bounds = regex_bounds();
        let mut long_pattern_partition =
            LongPatternPartitionV1::new(LongPatternProfileV1::UnicodeFoldV1, bounds);
        for idx in 1..=64_u8 {
            let mut key_bytes = [0_u8; 32];
            key_bytes[31] = idx;
            let key_hash = EntityKeyHash::from_bytes(key_bytes);
            let log_line = log_line(idx as u64);
            long_pattern_partition
                .upsert(key_hash, &log_line, vec![idx])
                .expect("upsert long pattern");
        }
        let compiled_regex = CompiledLongPatternV1::compile_bounded(
            LongPatternOperatorV1::MatchesRegex,
            LongPatternProfileV1::UnicodeFoldV1,
            r"error \[conn-40[0-9]{2}\] leader (lease|quorum) timeout",
            bounds,
        )
        .expect("compile regex");

        // 4. Columnar HNSW snapshot + NearestGraphCache with 128 8-dimensional vectors.
        let org_field = find_field("org_id");
        let proj_field = find_field("project_id");
        let ann_def = RegisteredDefinition::register(
            ColumnarProjectionDefinition {
                name: "task_vectors".into(),
                entity_name: "TaskVec".into(),
                projected_fields: vec![proj_field, vec_field],
                org_scope_field: org_field,
            },
            &bundle,
        )
        .expect("register vector def");

        let org_uuid = [7_u8; 16];
        let org_key = OrgKey::from_value(&CanonicalValue::Uuid(org_uuid)).expect("org key");
        let mut ann_snapshot = ColumnarSnapshot::empty();
        ann_snapshot.visible_frontier =
            FrontierPosition::AppliedThrough(CommitSequence::new(10).expect("epoch 10"));
        let delta = ann_snapshot.delta.entry(org_key).or_default();
        let mut first_vec = None;
        for idx in 1..=128_u64 {
            let mut kb = EntityKeyBuilder::new(entity_id);
            kb.push_uuid(&org_uuid).expect("org uuid");
            kb.push_u64(idx).expect("task u64");
            let pk = PrimaryKeyBytes::from_entity_key_bytes(
                kb.finish().expect("key").as_bytes().to_vec(),
            );
            let cvec = embedding(idx);
            if first_vec.is_none() {
                first_vec = Some(cvec.clone());
            }
            let proj_id = format!("proj-{:02}", ((idx - 1) % 8) + 1);
            delta.insert(
                pk,
                LiveRow {
                    entity_version: EntityVersion::new(1).expect("v1"),
                    cells: vec![
                        CanonicalValue::string(proj_id).expect("proj str"),
                        CanonicalValue::Vector(cvec),
                    ],
                },
            );
        }
        let ann_request = NearestQueryRequest {
            org_scope: CanonicalValue::Uuid(org_uuid),
            vector_field: vec_field,
            query_vector: first_vec.expect("first vec"),
            k: 10,
            metric: DistanceMetric::Euclidean,
            predicates: Vec::new(),
            budget: QueryBudget {
                max_scanned_rows: 10_000,
                ..QueryBudget::default()
            },
        };
        let ann_cache = NearestGraphCache::new();
        // Start the cold build and wait for it. The unary join must use the warm graph.
        let mut admission = AllowAllAdmission;
        let _ = nearest_query_snapshot_with_cache(
            &ann_def,
            &ann_snapshot,
            &ann_request,
            &mut admission,
            Some((&ann_cache, b"adv-bench-cache-key")),
        )
        .expect("warm HNSW build");

        ann_cache.wait_for_idle();
        let mut related_project_rows = Vec::with_capacity(8);
        for proj_num in 1..=8_u64 {
            let proj_id = format!("proj-{proj_num:02}");
            let mut fields = BTreeMap::new();
            fields.insert(
                Arc::<str>::from("project_id"),
                CanonicalValue::string(proj_id).expect("proj_id"),
            );
            fields.insert(
                Arc::<str>::from("name"),
                CanonicalValue::string(format!("Project {proj_num:02}")).expect("name"),
            );
            fields.insert(
                Arc::<str>::from("tier"),
                CanonicalValue::string(if proj_num % 2 == 0 {
                    "enterprise"
                } else {
                    "growth"
                })
                .expect("tier"),
            );
            related_project_rows
                .push(QueryRow::from_shared(Arc::from("Project"), fields).expect("project row"));
        }

        // 5. Runtime byte-budgeted wide TraceSpan rows (16 rows: 2 x 32 KiB + 14 x 2 KiB).
        let mut trace_span_rows = Vec::with_capacity(16);
        for idx in 1..=16_u64 {
            let span_id = format!("span-{idx:04}");
            let start_time_ns = (idx as i64) * 1_000_000;
            let payload_len = if idx <= 2 { 32_000 } else { 2_000 };
            let fill = if idx <= 2 { "x" } else { "y" };
            let packed_span_json = format!(
                "{{\"span_id\":\"{span_id}\",\"prompt\":\"{}\"}}",
                fill.repeat(payload_len)
            );
            trace_span_rows.push(
                ExecQueryRow::checked(
                    "TraceSpan".to_owned(),
                    BTreeMap::from([
                        ("org_id".to_owned(), CanonicalValue::Uuid(org_uuid)),
                        (
                            "span_id".to_owned(),
                            CanonicalValue::string(span_id).expect("span_id"),
                        ),
                        (
                            "start_time_ns".to_owned(),
                            CanonicalValue::I64(start_time_ns),
                        ),
                        (
                            "packed_span_json".to_owned(),
                            CanonicalValue::string(packed_span_json).expect("packed_span_json"),
                        ),
                    ]),
                )
                .expect("trace span row"),
            );
        }
        let paginate_wide_spans_params = QueryParameters::checked(BTreeMap::from([
            ("org_id".to_owned(), CanonicalValue::Uuid(org_uuid)),
            ("limit".to_owned(), CanonicalValue::U64(100)),
        ]))
        .expect("paginate wide spans params");

        // 6. Composable EAV ExperimentRun (32 rows) + RunDatum rows with joined ORDER BY NULLS LAST.
        let mut experiment_run_rows = Vec::with_capacity(32);
        let mut run_datum_rows = Vec::new();
        for idx in 1..=32_u64 {
            let run_id = format!("run-{idx:04}");
            let status = if idx <= 24 { "FINISHED" } else { "FAILED" };
            let start_time = (idx as i64) * 1_000;
            let packed_payload = format!(
                "{{\"run_id\":\"{run_id}\",\"summary\":\"{}\"}}",
                "z".repeat(512)
            );
            experiment_run_rows.push(
                ExecQueryRow::checked(
                    "ExperimentRun".to_owned(),
                    BTreeMap::from([
                        ("org_id".to_owned(), CanonicalValue::Uuid(org_uuid)),
                        (
                            "run_id".to_owned(),
                            CanonicalValue::string(run_id.clone()).expect("run_id"),
                        ),
                        (
                            "status".to_owned(),
                            CanonicalValue::string(status).expect("status"),
                        ),
                        ("start_time".to_owned(), CanonicalValue::I64(start_time)),
                        (
                            "packed_payload".to_owned(),
                            CanonicalValue::string(packed_payload).expect("packed_payload"),
                        ),
                    ]),
                )
                .expect("experiment run row"),
            );

            let val_loss = if idx <= 8 || idx > 16 {
                (idx as i64) * 10
            } else {
                500
            };
            let optimizer_sort = if (17..=24).contains(&idx) {
                99_i64
            } else {
                10_i64
            };
            let stage_sort = 20_i64;
            let mut entries = vec![
                ("metric", "val_loss", val_loss),
                ("param", "optimizer", optimizer_sort),
                ("tag", "stage", stage_sort),
            ];
            if idx <= 6 {
                entries.push(("metric", "latency", (7 - idx as i64) * 100));
            }
            for (kind, item_key, sort_key) in entries {
                let entry_id = format!("{kind}:{item_key}");
                run_datum_rows.push(
                    ExecQueryRow::checked(
                        "RunDatum".to_owned(),
                        BTreeMap::from([
                            ("org_id".to_owned(), CanonicalValue::Uuid(org_uuid)),
                            (
                                "run_id".to_owned(),
                                CanonicalValue::string(run_id.clone()).expect("run_id"),
                            ),
                            (
                                "entry_id".to_owned(),
                                CanonicalValue::string(entry_id).expect("entry_id"),
                            ),
                            (
                                "kind".to_owned(),
                                CanonicalValue::string(kind).expect("kind"),
                            ),
                            (
                                "item_key".to_owned(),
                                CanonicalValue::string(item_key).expect("item_key"),
                            ),
                            ("sort_key".to_owned(), CanonicalValue::I64(sort_key)),
                        ]),
                    )
                    .expect("run datum row"),
                );
            }
        }
        run_datum_rows.sort_by(|a, b| {
            let ka = (
                match a.field("kind") {
                    Some(CanonicalValue::String(s)) => s.as_str(),
                    _ => "",
                },
                match a.field("item_key") {
                    Some(CanonicalValue::String(s)) => s.as_str(),
                    _ => "",
                },
                match a.field("sort_key") {
                    Some(CanonicalValue::I64(v)) => *v,
                    _ => 0,
                },
                match a.field("run_id") {
                    Some(CanonicalValue::String(s)) => s.as_str(),
                    _ => "",
                },
                match a.field("entry_id") {
                    Some(CanonicalValue::String(s)) => s.as_str(),
                    _ => "",
                },
            );
            let kb = (
                match b.field("kind") {
                    Some(CanonicalValue::String(s)) => s.as_str(),
                    _ => "",
                },
                match b.field("item_key") {
                    Some(CanonicalValue::String(s)) => s.as_str(),
                    _ => "",
                },
                match b.field("sort_key") {
                    Some(CanonicalValue::I64(v)) => *v,
                    _ => 0,
                },
                match b.field("run_id") {
                    Some(CanonicalValue::String(s)) => s.as_str(),
                    _ => "",
                },
                match b.field("entry_id") {
                    Some(CanonicalValue::String(s)) => s.as_str(),
                    _ => "",
                },
            );
            ka.cmp(&kb)
        });
        let search_runs_composable_params = QueryParameters::checked(BTreeMap::from([
            ("org_id".to_owned(), CanonicalValue::Uuid(org_uuid)),
            (
                "c1_kind".to_owned(),
                CanonicalValue::string("metric").expect("metric"),
            ),
            (
                "c1_item_key".to_owned(),
                CanonicalValue::string("val_loss").expect("val_loss"),
            ),
            ("c1_max_sort_key".to_owned(), CanonicalValue::I64(150)),
            (
                "c2_kind".to_owned(),
                CanonicalValue::string("param").expect("param"),
            ),
            (
                "c2_item_key".to_owned(),
                CanonicalValue::string("optimizer").expect("optimizer"),
            ),
            ("c2_min_sort_key".to_owned(), CanonicalValue::I64(10)),
            ("c2_max_sort_key".to_owned(), CanonicalValue::I64(10)),
            (
                "c3_kind".to_owned(),
                CanonicalValue::string("tag").expect("tag"),
            ),
            (
                "c3_item_key".to_owned(),
                CanonicalValue::string("stage").expect("stage"),
            ),
            ("c3_min_sort_key".to_owned(), CanonicalValue::I64(20)),
            ("c3_max_sort_key".to_owned(), CanonicalValue::I64(20)),
            (
                "filter_status".to_owned(),
                CanonicalValue::string("FINISHED").expect("FINISHED"),
            ),
            (
                "order_metric_key".to_owned(),
                CanonicalValue::string("latency").expect("latency"),
            ),
            ("limit".to_owned(), CanonicalValue::U64(100)),
        ]))
        .expect("search runs composable params");

        Self {
            cursor_rows,
            cursor_program: search_module
                .query("PaginateTasks")
                .and_then(|q| q.shared_ordinary_program())
                .unwrap(),
            cursor_params: QueryParameters::checked(BTreeMap::from([
                ("org_id".to_owned(), CanonicalValue::Uuid([7; 16])),
                ("limit".to_owned(), CanonicalValue::U64(32)),
            ]))
            .unwrap(),
            text_columns: [task_id_field, body_field, proj_field],
            tokenized_index,
            fuzzy_snippets_query,
            hybrid_rrf_query,
            long_pattern_partition,
            compiled_regex,
            ann_def,
            ann_snapshot,
            ann_cache,
            ann_request,
            related_project_rows,
            paginate_wide_spans_program,
            paginate_wide_spans_params,
            trace_span_rows,
            search_runs_composable_program,
            search_runs_composable_params,
            experiment_run_rows,
            run_datum_rows,
        }
    }

    /// Executes one ADR-0339 workload in RiffDB and returns the result count.
    pub fn execute_workload(&self, workload: AdvancedSearchWorkloadKind) -> Result<usize, String> {
        self.observe(workload).map(|rows| rows.len())
    }
    fn observe(&self, workload: AdvancedSearchWorkloadKind) -> Result<Vec<Answer>, String> {
        self.read(workload, None)
    }
    fn read(
        &self,
        workload: AdvancedSearchWorkloadKind,
        mix: Option<&mut VectorRoutes>,
    ) -> Result<Vec<Answer>, String> {
        match workload {
            AdvancedSearchWorkloadKind::MultiPageCursorScan => {
                let mut view = AdvBenchInMemoryReadView {
                    tasks: &self.cursor_rows,
                    trace_spans: &[],
                    experiment_runs: &[],
                    run_data: &[],
                };
                let policy = PolicyScopedView::test_unprotected_fixture(
                    self.cursor_program
                        .steps()
                        .iter()
                        .map(|step| step.internal_entity_id()),
                );
                let mut prior = None;
                let mut results = Vec::new();
                for page in 0..4 {
                    let snap = execute_page_in_snapshot(
                        &self.cursor_program,
                        &self.cursor_params,
                        prior.as_ref(),
                        &mut view,
                        &policy,
                    )
                    .map_err(|e| format!("cursor: {e:?}"))?;
                    let Some(covered) = snap.covered_result() else {
                        return Err("missing covered cursor tasks".into());
                    };
                    let tasks = covered.rows();
                    let pos = |field: &str| {
                        covered
                            .fields()
                            .position(|name| name == field)
                            .ok_or("missing covered field")
                    };
                    let id = pos("task_id")?;
                    let rank_pos = pos("priority_rank")?;
                    let project = pos("project_id")?;
                    if tasks.len() != 32
                        || snap.application_head() != 1
                        || snap.continuation().is_some() != (page < 3)
                    {
                        return Err("compiled cursor boundary".into());
                    }
                    for row in tasks {
                        let Some(CanonicalValue::I64(rank)) = row.get(rank_pos) else {
                            return Err("missing rank".into());
                        };
                        results.push(Answer::Task(
                            canonical_u64(row.get(id))?,
                            *rank,
                            canonical_text(row.get(project))?,
                        ));
                    }
                    if let Some(token) = snap.continuation() {
                        prior = Some(
                            riffdb_query_executor::QueryContinuation::checked(
                                snap.continuation_binding()
                                    .ok_or("cursor binding")?
                                    .to_owned(),
                                token.to_vec(),
                                snap.index_epochs().clone(),
                            )
                            .ok_or("cursor invalid")?,
                        );
                    }
                }
                Ok(results)
            }
            AdvancedSearchWorkloadKind::StemmedFuzzyBm25WithSnippets => {
                let page = execute_tokenized_text_v1(
                    self.fuzzy_snippets_query.tokenized_plan(),
                    &self.tokenized_index,
                    ProjectionGeneration::new(1).expect("gen 1"),
                    CommitSequence::new(10).expect("epoch 10"),
                    SEARCH,
                    0,
                    10,
                )
                .map_err(|e| format!("compiled fuzzy snippets query failed: {e}"))?;
                if page.exact_total() != 16 || page.epoch().get() != 10 {
                    return Err("text corpus or epoch mismatch".into());
                }
                page.rows()
                    .iter()
                    .map(|row| {
                        let field = |id| {
                            row.output()
                                .fields()
                                .iter()
                                .find(|(k, _)| *k == id)
                                .map(|(_, v)| v)
                        };
                        let [id, body, _] = self.text_columns;
                        Ok(Answer::Hit(
                            canonical_u64(field(id))?,
                            canonical_text(field(body))?,
                            None,
                        ))
                    })
                    .collect()
            }
            AdvancedSearchWorkloadKind::TrigramRegexWithSnippets => {
                let observed = self
                    .long_pattern_partition
                    .query_observed(&self.compiled_regex, None)
                    .map_err(|e| format!("regex query failed: {e:?}"))?;
                if self.compiled_regex.mandatory_grams().is_empty() || observed.scanned_rows() >= 64
                {
                    return Err("regex prefilter missing".into());
                }
                observed
                    .results()
                    .iter()
                    .map(|row| {
                        let [id] = row.release() else {
                            return Err("log identity".into());
                        };
                        Ok(Answer::Log(
                            u64::from(*id),
                            self.long_pattern_partition
                                .extract_row_snippet(row.key(), &self.compiled_regex, 48)
                                .ok_or("missing snippet")?,
                        ))
                    })
                    .collect()
            }
            AdvancedSearchWorkloadKind::HnswVectorMultiSourceJoin => {
                let mut admission = AllowAllAdmission;
                let nearest = nearest_query_snapshot_with_cache(
                    &self.ann_def,
                    &self.ann_snapshot,
                    &self.ann_request,
                    &mut admission,
                    Some((&self.ann_cache, b"adv-bench-cache-key")),
                )
                .map_err(|e| format!("nearest query failed: {e}"))?;
                // A contended shared graph cache can legitimately route a mixed
                // read to exact search. Count both routes without retry or omission.
                // The dedicated unary comparison and parity gate require HNSW.
                match (nearest.search_kind, mix) {
                    (riffdb_columnar::NearestSearchKind::Approximate, counts)
                        if nearest
                            .ann_stats
                            .is_some_and(|stats| stats.node_count == 128) =>
                    {
                        if let Some(counts) = counts {
                            counts.hnsw += 1
                        }
                    }
                    (riffdb_columnar::NearestSearchKind::Exact, Some(counts)) => counts.exact += 1,
                    _ => return Err("expected warm 128-node HNSW graph".into()),
                }
                let epoch = CommitSequence::new(10).expect("epoch 10");
                let primary_rows = nearest
                    .rows
                    .iter()
                    .map(|row| {
                        let mut m = BTreeMap::new();
                        if let Some(task_id) = row.primary_key.get(1) {
                            m.insert(Arc::<str>::from("task_id"), task_id.clone());
                        }
                        if let Some(proj_val) = row.cells.first() {
                            m.insert(Arc::<str>::from("project_id"), proj_val.clone());
                        }
                        m
                    })
                    .collect::<Vec<_>>();
                let joined = join_vector_nearest_with_related_entities_v1(
                    epoch,
                    epoch,
                    "TaskVec",
                    primary_rows,
                    "project_id",
                    "Project",
                    "project",
                    &self.related_project_rows,
                )
                .map_err(|e| format!("vector join failed: {e:?}"))?;
                joined
                    .iter()
                    .map(|row| {
                        let [child] = row
                            .nested()
                            .get("project")
                            .ok_or("missing related project")?
                            .as_slice()
                        else {
                            return Err("project multiplicity".into());
                        };
                        Ok(Answer::Project(
                            canonical_u64(row.fields().get("task_id"))?,
                            canonical_text(row.fields().get("project_id"))?,
                            canonical_text(child.fields().get("project_id"))?,
                            canonical_text(child.fields().get("tier"))?,
                        ))
                    })
                    .collect()
            }
            AdvancedSearchWorkloadKind::HybridVectorBm25Rrf => {
                let page = execute_tokenized_text_with_vector_v1(
                    self.hybrid_rrf_query.tokenized_plan(),
                    &self.tokenized_index,
                    ProjectionGeneration::new(1).expect("gen 1"),
                    CommitSequence::new(10).expect("epoch 10"),
                    SEARCH,
                    Some(self.ann_request.query_vector.components()),
                    0,
                    10,
                )
                .map_err(|e| format!("compiled hybrid rrf query failed: {e}"))?;
                if page.exact_total() != 16 || page.epoch().get() != 10 {
                    return Err("text corpus or epoch mismatch".into());
                }
                page.rows()
                    .iter()
                    .map(|row| {
                        let field = |id| {
                            row.output()
                                .fields()
                                .iter()
                                .find(|(k, _)| *k == id)
                                .map(|(_, v)| v)
                        };
                        let [id, body, project] = self.text_columns;
                        Ok(Answer::Hit(
                            canonical_u64(field(id))?,
                            canonical_text(field(body))?,
                            Some(canonical_text(field(project))?),
                        ))
                    })
                    .collect()
            }
            AdvancedSearchWorkloadKind::RuntimeByteBudgetedWidePage => {
                let mut view = AdvBenchInMemoryReadView {
                    tasks: &[],
                    trace_spans: &self.trace_span_rows,
                    experiment_runs: &[],
                    run_data: &[],
                };
                let policy = PolicyScopedView::test_unprotected_fixture(
                    self.paginate_wide_spans_program
                        .steps()
                        .iter()
                        .map(|step| step.internal_entity_id()),
                );
                let snapshot = execute_page_in_snapshot(
                    &self.paginate_wide_spans_program,
                    &self.paginate_wide_spans_params,
                    None,
                    &mut view,
                    &policy,
                )
                .map_err(|e| format!("PaginateWideTraceSpans failed: {e:?}"))?;
                let Some(QueryResultValue::Many(spans)) = snapshot.fields().get("spans") else {
                    return Err("PaginateWideTraceSpans missing spans".to_owned());
                };
                spans
                    .iter()
                    .map(|r| {
                        let Some(CanonicalValue::I64(t)) = r.field("start_time_ns") else {
                            return Err("span time".into());
                        };
                        Ok(Answer::Span(
                            canonical_text(r.field("span_id"))?,
                            *t,
                            canonical_text(r.field("packed_span_json"))?,
                        ))
                    })
                    .collect()
            }
            AdvancedSearchWorkloadKind::ComposableEavJoinedOrderNullsLast => {
                let mut view = AdvBenchInMemoryReadView {
                    tasks: &[],
                    trace_spans: &[],
                    experiment_runs: &self.experiment_run_rows,
                    run_data: &self.run_datum_rows,
                };
                let policy = PolicyScopedView::test_unprotected_fixture(
                    self.search_runs_composable_program
                        .steps()
                        .iter()
                        .map(|step| step.internal_entity_id()),
                );
                let snapshot = execute_page_in_snapshot(
                    &self.search_runs_composable_program,
                    &self.search_runs_composable_params,
                    None,
                    &mut view,
                    &policy,
                )
                .map_err(|e| format!("SearchRunsComposable failed: {e:?}"))?;
                let Some(QueryResultValue::Many(runs)) = snapshot.fields().get("runs") else {
                    return Err("SearchRunsComposable missing runs".to_owned());
                };
                runs.iter()
                    .map(|r| {
                        let Some(CanonicalValue::I64(t)) = r.field("start_time") else {
                            return Err("run time".into());
                        };
                        Ok(Answer::Run(
                            canonical_text(r.field("run_id"))?,
                            canonical_text(r.field("status"))?,
                            *t,
                            canonical_text(r.field("packed_payload"))?,
                        ))
                    })
                    .collect()
            }
        }
    }
}

struct PostgresAdvancedSearchWorker {
    client: Client,
    profile: PostgresProfile,
    stmt_cursor_page: Statement,
    stmt_stemmed_fuzzy_bm25: Statement,
    stmt_trigram_regex: Statement,
    stmt_vector_join: Statement,
    stmt_hybrid_rrf: Statement,
    stmt_wide_trace_spans: Statement,
    stmt_composable_runs: Statement,
}

impl PostgresAdvancedSearchWorker {
    fn seed_schema_and_data(postgres_url: &str) -> Result<(), String> {
        let mut client =
            Client::connect(postgres_url, NoTls).map_err(|e| format!("pg connect: {e}"))?;
        client
            .batch_execute(
                r#"
                CREATE EXTENSION IF NOT EXISTS pg_trgm;
                CREATE EXTENSION IF NOT EXISTS fuzzystrmatch;

                DROP TABLE IF EXISTS adv_bench_tasks CASCADE;
                DROP TABLE IF EXISTS adv_bench_projects CASCADE;
                DROP TABLE IF EXISTS adv_bench_terms;
                DROP TABLE IF EXISTS adv_bench_docs CASCADE;
                DROP TABLE IF EXISTS adv_bench_logs CASCADE;
                DROP TABLE IF EXISTS adv_bench_trace_spans CASCADE;
                DROP TABLE IF EXISTS adv_bench_run_data CASCADE;
                DROP TABLE IF EXISTS adv_bench_runs CASCADE;

                CREATE TABLE adv_bench_projects (
                    project_id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    tier TEXT NOT NULL
                );

                CREATE TABLE adv_bench_tasks (
                    task_id BIGINT PRIMARY KEY,
                    priority_rank BIGINT NOT NULL,
                    project_id TEXT NOT NULL REFERENCES adv_bench_projects(project_id),
                    emb_0 REAL NOT NULL,
                    emb_1 REAL NOT NULL,
                    emb_2 REAL NOT NULL,
                    emb_3 REAL NOT NULL,
                    emb_4 REAL NOT NULL,
                    emb_5 REAL NOT NULL,
                    emb_6 REAL NOT NULL,
                    emb_7 REAL NOT NULL
                );
                CREATE INDEX idx_adv_bench_tasks_rank ON adv_bench_tasks (priority_rank ASC, task_id ASC);

                CREATE TABLE adv_bench_docs (
                    doc_id BIGINT PRIMARY KEY,
                    body TEXT NOT NULL
                );
                CREATE TABLE adv_bench_terms (
                    doc_id BIGINT NOT NULL REFERENCES adv_bench_docs(doc_id),
                    pos BIGINT NOT NULL, word TEXT NOT NULL, stem TEXT NOT NULL,
                    PRIMARY KEY (doc_id, pos)
                );
                CREATE INDEX adv_terms_by_stem ON adv_bench_terms(stem,doc_id);

                CREATE TABLE adv_bench_logs (
                    log_id SMALLINT PRIMARY KEY,
                    line TEXT NOT NULL
                );
                CREATE INDEX idx_adv_bench_logs_trgm ON adv_bench_logs USING GIN (line gin_trgm_ops);

                CREATE TABLE adv_bench_trace_spans (
                    span_id TEXT PRIMARY KEY,
                    start_time_ns BIGINT NOT NULL,
                    packed_span_json TEXT NOT NULL
                );
                CREATE INDEX idx_adv_bench_trace_spans_start ON adv_bench_trace_spans (start_time_ns ASC, span_id ASC);

                CREATE TABLE adv_bench_runs (
                    run_id TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    start_time BIGINT NOT NULL,
                    packed_payload TEXT NOT NULL
                );
                CREATE INDEX idx_adv_bench_runs_start ON adv_bench_runs (start_time DESC, run_id ASC);

                CREATE TABLE adv_bench_run_data (
                    run_id TEXT NOT NULL REFERENCES adv_bench_runs(run_id),
                    entry_id TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    item_key TEXT NOT NULL,
                    sort_key BIGINT NOT NULL,
                    PRIMARY KEY (run_id, entry_id)
                );
                CREATE INDEX idx_adv_bench_run_data_item_sort ON adv_bench_run_data (kind, item_key, sort_key, run_id, entry_id);
                "#,
            )
            .map_err(|e| format!("pg create adv_bench schema: {e}"))?;

        let mut tx = client
            .transaction()
            .map_err(|e| format!("pg tx start: {e}"))?;
        for proj_num in 1..=8_u64 {
            let proj_id = format!("proj-{proj_num:02}");
            let name = format!("Project {proj_num:02}");
            tx.execute(
                "INSERT INTO adv_bench_projects (project_id, name, tier) VALUES ($1, $2, $3)",
                &[
                    &proj_id,
                    &name,
                    &if proj_num % 2 == 0 {
                        "enterprise"
                    } else {
                        "growth"
                    },
                ],
            )
            .map_err(|e| format!("pg insert project: {e}"))?;
        }
        for idx in 1..=128_u64 {
            let task_id = idx as i64;
            let rank = idx as i64;
            let proj_id = format!("proj-{:02}", ((idx - 1) % 8) + 1);
            let base = idx as f32 * 0.05;
            let e0 = base;
            let e1 = base * 0.5;
            let e2 = 1.0 / (idx as f32);
            let e3 = (idx % 7) as f32 * 0.1;
            let e4 = 0.25_f32;
            let e5 = 0.75_f32;
            let e6 = (idx % 5) as f32 * 0.2;
            let e7 = 1.0_f32;
            tx.execute(
                "INSERT INTO adv_bench_tasks (task_id, priority_rank, project_id, emb_0, emb_1, emb_2, emb_3, emb_4, emb_5, emb_6, emb_7) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
                &[&task_id, &rank, &proj_id, &e0, &e1, &e2, &e3, &e4, &e5, &e6, &e7],
            )
            .map_err(|e| format!("pg insert task: {e}"))?;
        }
        for idx in 1..=128_i64 {
            let body = incident(idx as u64);
            tx.execute(
                "INSERT INTO adv_bench_docs (doc_id, body) VALUES ($1, $2)",
                &[&idx, &body],
            )
            .map_err(|e| format!("pg insert doc: {e}"))?;
        }
        for idx in 1..=64_i16 {
            let log_line = log_line(idx as u64);
            tx.execute(
                "INSERT INTO adv_bench_logs (log_id, line) VALUES ($1, $2)",
                &[&idx, &log_line],
            )
            .map_err(|e| format!("pg insert log: {e}"))?;
        }
        for idx in 1..=16_u64 {
            let span_id = format!("span-{idx:04}");
            let start_time_ns = (idx as i64) * 1_000_000;
            let payload_len = if idx <= 2 { 32_000 } else { 2_000 };
            let fill = if idx <= 2 { "x" } else { "y" };
            let packed_span_json = format!(
                "{{\"span_id\":\"{span_id}\",\"prompt\":\"{}\"}}",
                fill.repeat(payload_len)
            );
            tx.execute(
                "INSERT INTO adv_bench_trace_spans (span_id, start_time_ns, packed_span_json) VALUES ($1, $2, $3)",
                &[&span_id, &start_time_ns, &packed_span_json],
            )
            .map_err(|e| format!("pg insert trace span: {e}"))?;
        }
        for idx in 1..=32_u64 {
            let run_id = format!("run-{idx:04}");
            let status = if idx <= 24 { "FINISHED" } else { "FAILED" };
            let start_time = (idx as i64) * 1_000;
            let packed_payload = format!(
                "{{\"run_id\":\"{run_id}\",\"summary\":\"{}\"}}",
                "z".repeat(512)
            );
            tx.execute(
                "INSERT INTO adv_bench_runs (run_id, status, start_time, packed_payload) VALUES ($1, $2, $3, $4)",
                &[&run_id, &status, &start_time, &packed_payload],
            )
            .map_err(|e| format!("pg insert run: {e}"))?;

            let val_loss = if idx <= 8 || idx > 16 {
                (idx as i64) * 10
            } else {
                500
            };
            let optimizer_sort = if (17..=24).contains(&idx) {
                99_i64
            } else {
                10_i64
            };
            let stage_sort = 20_i64;
            let mut entries = vec![
                ("metric", "val_loss", val_loss),
                ("param", "optimizer", optimizer_sort),
                ("tag", "stage", stage_sort),
            ];
            if idx <= 6 {
                entries.push(("metric", "latency", (7 - idx as i64) * 100));
            }
            for (kind, item_key, sort_key) in entries {
                let entry_id = format!("{kind}:{item_key}");
                tx.execute(
                    "INSERT INTO adv_bench_run_data (run_id, entry_id, kind, item_key, sort_key) VALUES ($1, $2, $3, $4, $5)",
                    &[&run_id, &entry_id, &kind, &item_key, &sort_key],
                )
                .map_err(|e| format!("pg insert run datum: {e}"))?;
            }
        }
        // A positional posting for each token of the fixed four-word corpus.
        // Index-time stemming and document statistics are outside query timing on both engines.
        tx.batch_execute(r#"
            INSERT INTO adv_bench_terms
            SELECT doc_id, pos, word, (tsvector_to_array(to_tsvector('english',word)))[1]
            FROM adv_bench_docs CROSS JOIN LATERAL
                unnest(string_to_array(body,' ')) WITH ORDINALITY AS words(word,pos);
            CREATE VIEW adv_text_rank AS
            WITH terms AS (
                SELECT stem, min(levenshtein_less_equal(stem,query_term,1)) AS edits
                FROM (SELECT DISTINCT stem FROM adv_bench_terms) vocabulary
                CROSS JOIN unnest(tsvector_to_array(to_tsvector('english','conect fail'))) q(query_term)
                GROUP BY stem
            ), weights AS (
                SELECT stem, edits, 1000000::bigint * ((SELECT count(*) FROM adv_bench_docs) - count(*) + 1)
                    / (count(*) + 1) AS idf
                FROM adv_bench_terms JOIN terms USING(stem)
                WHERE edits <= 1 GROUP BY stem,edits
            )
            SELECT doc_id,
                string_agg(CASE WHEN idf IS NULL THEN word ELSE '<<'||word||'>>' END, ' ' ORDER BY pos) AS snippet,
                sum(10 * idf * (CASE edits WHEN 0 THEN 10000 ELSE 7500 END) / 10000)::bigint AS score
            FROM adv_bench_terms LEFT JOIN weights USING(stem)
            GROUP BY doc_id HAVING count(idf)>0;
            CREATE VIEW adv_distance AS
            SELECT task_id, project_id,
                (emb_0::float8 - 0.05::real)^2 + (emb_1::float8 - 0.025::real)^2 +
                (emb_2::float8 - 1)^2 + (emb_3::float8 - 0.1::real)^2 +
                (emb_4::float8 - 0.25)^2 + (emb_5::float8 - 0.75)^2 +
                (emb_6::float8 - 0.2::real)^2 + (emb_7::float8 - 1)^2 AS distance
            FROM adv_bench_tasks;
        "#).map_err(|e|format!("prepare search corpus: {e}"))?;
        tx.commit().map_err(|e| format!("pg commit: {e}"))?;
        client
            .batch_execute(
                "VACUUM ANALYZE adv_bench_terms, adv_bench_projects, adv_bench_tasks, adv_bench_docs, adv_bench_logs, adv_bench_trace_spans, adv_bench_runs, adv_bench_run_data;",
            )
            .map_err(|e| format!("pg vacuum analyze: {e}"))?;
        Ok(())
    }

    fn connect(postgres_url: &str, profile: PostgresProfile) -> Result<Self, String> {
        let mut client =
            Client::connect(postgres_url, NoTls).map_err(|e| format!("pg connect: {e}"))?;
        let stmt_cursor_page = client
            .prepare(
                "SELECT task_id, priority_rank, project_id FROM adv_bench_tasks WHERE priority_rank > $1 ORDER BY priority_rank ASC, task_id ASC LIMIT 32",
            )
            .map_err(|e| format!("prepare cursor_page: {e}"))?;
        let stmt_stemmed_fuzzy_bm25 = client
            .prepare(
                r#"
                SELECT doc_id, snippet, score FROM adv_text_rank
                ORDER BY score DESC, doc_id ASC LIMIT 10
                "#,
            )
            .map_err(|e| format!("prepare stemmed_fuzzy: {e}"))?;
        let stmt_trigram_regex = client
            .prepare(
                r#"
                SELECT log_id, regexp_replace(lower(line), $1, '<<\&>>') AS snippet
                FROM adv_bench_logs
                WHERE line ~* $1
                ORDER BY log_id ASC
                "#,
            )
            .map_err(|e| format!("prepare trigram_regex: {e}"))?;
        let stmt_vector_join = client
            .prepare(
                r#"
                SELECT t.task_id, t.project_id, p.project_id, p.tier
                FROM adv_distance t
                JOIN adv_bench_projects p ON p.project_id = t.project_id
                ORDER BY t.distance ASC, t.task_id ASC LIMIT 10
                "#,
            )
            .map_err(|e| format!("prepare vector_join: {e}"))?;
        let stmt_hybrid_rrf = client
            .prepare(
                r#"
                WITH ranked AS (
                    SELECT doc_id, project_id, snippet,
                        row_number() OVER (ORDER BY distance, doc_id) AS vr,
                        row_number() OVER (ORDER BY score DESC, doc_id) AS tr
                    FROM adv_text_rank JOIN adv_distance ON doc_id=task_id
                )
                SELECT doc_id, snippet, project_id,
                    5000 * (1000000 / (60+vr)) + 5000 * (1000000 / (60+tr)) AS fused
                FROM ranked ORDER BY fused DESC, doc_id ASC LIMIT 10
                "#,
            )
            .map_err(|e| format!("prepare hybrid_rrf: {e}"))?;
        let stmt_wide_trace_spans = client
            .prepare(
                "SELECT span_id, start_time_ns, packed_span_json FROM adv_bench_trace_spans WHERE start_time_ns > $1 ORDER BY start_time_ns ASC, span_id ASC LIMIT 100",
            )
            .map_err(|e| format!("prepare wide_trace_spans: {e}"))?;
        let stmt_composable_runs = client
            .prepare(
                r#"
                SELECT r.run_id, r.status, r.start_time, r.packed_payload, m_ord.sort_key
                FROM adv_bench_runs r
                JOIN adv_bench_run_data d1
                  ON d1.run_id = r.run_id AND d1.kind = $1 AND d1.item_key = $2 AND d1.sort_key <= $3
                JOIN adv_bench_run_data d2
                  ON d2.run_id = r.run_id AND d2.kind = $4 AND d2.item_key = $5 AND d2.sort_key = $6
                JOIN adv_bench_run_data d3
                  ON d3.run_id = r.run_id AND d3.kind = $7 AND d3.item_key = $8 AND d3.sort_key = $9
                LEFT JOIN adv_bench_run_data m_ord
                  ON m_ord.run_id = r.run_id AND m_ord.kind = 'metric' AND m_ord.item_key = $10
                WHERE r.status = $11
                ORDER BY m_ord.sort_key ASC NULLS LAST, r.start_time DESC, r.run_id ASC
                LIMIT 100
                "#,
            )
            .map_err(|e| format!("prepare composable_runs: {e}"))?;
        Ok(Self {
            client,
            profile,
            stmt_cursor_page,
            stmt_stemmed_fuzzy_bm25,
            stmt_trigram_regex,
            stmt_vector_join,
            stmt_hybrid_rrf,
            stmt_wide_trace_spans,
            stmt_composable_runs,
        })
    }

    fn execute_workload(&mut self, workload: AdvancedSearchWorkloadKind) -> Result<usize, String> {
        self.observe(workload, false).map(|rows| rows.len())
    }
    fn observe(
        &mut self,
        workload: AdvancedSearchWorkloadKind,
        check_scores: bool,
    ) -> Result<Vec<Answer>, String> {
        if self.profile == PostgresProfile::SafeApp {
            self.client
                .batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;")
                .map_err(|e| format!("pg begin repeatable read: {e}"))?;
        }
        let res = match workload {
            AdvancedSearchWorkloadKind::MultiPageCursorScan => {
                let mut last_rank = 0_i64;
                let mut answers = Vec::new();
                for _ in 0..4 {
                    let rows = self
                        .client
                        .query(&self.stmt_cursor_page, &[&last_rank])
                        .map_err(|e| format!("pg cursor query: {e}"))?;
                    if let Some(last) = rows.last() {
                        last_rank = last.get::<_, i64>(1);
                    }
                    if rows.len() != 32 {
                        return Err("PostgreSQL cursor page length".into());
                    }
                    for row in rows {
                        answers.push(Answer::Task(
                            row.get::<_, i64>(0) as u64,
                            row.get(1),
                            row.get(2),
                        ))
                    }
                }
                Ok(answers)
            }
            AdvancedSearchWorkloadKind::StemmedFuzzyBm25WithSnippets => {
                let rows = self
                    .client
                    .query(&self.stmt_stemmed_fuzzy_bm25, &[])
                    .map_err(|e| format!("pg stemmed fuzzy query: {e}"))?;
                if check_scores {
                    parity::verify_scores(false, &rows, 2)?;
                }
                Ok(rows
                    .iter()
                    .map(|row| Answer::Hit(row.get::<_, i64>(0) as u64, row.get(1), None))
                    .collect())
            }
            AdvancedSearchWorkloadKind::TrigramRegexWithSnippets => {
                let rows = self
                    .client
                    .query(&self.stmt_trigram_regex, &[&REGEX])
                    .map_err(|e| format!("pg trigram regex query: {e}"))?;
                Ok(rows
                    .iter()
                    .map(|row| Answer::Log(row.get::<_, i16>(0) as u64, row.get(1)))
                    .collect())
            }
            AdvancedSearchWorkloadKind::HnswVectorMultiSourceJoin => {
                let rows = self
                    .client
                    .query(&self.stmt_vector_join, &[])
                    .map_err(|e| format!("pg vector join query: {e}"))?;
                Ok(rows
                    .iter()
                    .map(|row| {
                        Answer::Project(
                            row.get::<_, i64>(0) as u64,
                            row.get(1),
                            row.get(2),
                            row.get(3),
                        )
                    })
                    .collect())
            }
            AdvancedSearchWorkloadKind::HybridVectorBm25Rrf => {
                let rows = self
                    .client
                    .query(&self.stmt_hybrid_rrf, &[])
                    .map_err(|e| format!("pg hybrid rrf query: {e}"))?;
                if check_scores {
                    parity::verify_scores(true, &rows, 3)?;
                }
                Ok(rows
                    .iter()
                    .map(|row| {
                        Answer::Hit(row.get::<_, i64>(0) as u64, row.get(1), Some(row.get(2)))
                    })
                    .collect())
            }
            AdvancedSearchWorkloadKind::RuntimeByteBudgetedWidePage => {
                let last_start = 0_i64;
                let rows = self
                    .client
                    .query(&self.stmt_wide_trace_spans, &[&last_start])
                    .map_err(|e| format!("pg wide trace spans query: {e}"))?;
                Ok(rows
                    .iter()
                    .map(|row| Answer::Span(row.get(0), row.get(1), row.get(2)))
                    .collect())
            }
            AdvancedSearchWorkloadKind::ComposableEavJoinedOrderNullsLast => {
                let c1_kind = "metric";
                let c1_key = "val_loss";
                let c1_max = 150_i64;
                let c2_kind = "param";
                let c2_key = "optimizer";
                let c2_sort = 10_i64;
                let c3_kind = "tag";
                let c3_key = "stage";
                let c3_sort = 20_i64;
                let ord_key = "latency";
                let status = "FINISHED";
                let rows = self
                    .client
                    .query(
                        &self.stmt_composable_runs,
                        &[
                            &c1_kind, &c1_key, &c1_max, &c2_kind, &c2_key, &c2_sort, &c3_kind,
                            &c3_key, &c3_sort, &ord_key, &status,
                        ],
                    )
                    .map_err(|e| format!("pg composable runs query: {e}"))?;
                Ok(rows
                    .iter()
                    .map(|row| Answer::Run(row.get(0), row.get(1), row.get(2), row.get(3)))
                    .collect())
            }
        };
        if self.profile == PostgresProfile::SafeApp {
            self.client
                .batch_execute("COMMIT;")
                .map_err(|e| format!("pg end read: {e}"))?;
        }
        res
    }
}

/// Live `riffdbd` benchmark runner executing ADR-0339 named queries over `StableApplicationClient`.
#[derive(Clone)]
pub struct RiffdbPublicSearchRunner {
    endpoint: Endpoint,
    admin_auth: CallMetadata,
    role_grant: CapabilityGrantV1,
    transport: StableApplicationClient,
    metadata: CallMetadata,
    attempts: AttemptBudget,
    contract_bundle_hash: [u8; 32],
    query_module_hash: [u8; 32],
}

impl RiffdbPublicSearchRunner {
    /// Bootstraps a live `riffdbd` instance, deploys `AdvVectorTasks` and `adv_search_bench`,
    /// issues the least-privilege application role capability, and seeds 128 `TaskVec`,
    /// 64 `LogEntry`, and 128 `AdvProject` links to eight projects.
    pub async fn setup_and_seed(
        endpoint_url: &str,
        credential: &RetainedBootstrapCredential,
    ) -> Result<Self, String> {
        let artifacts = compile_adv_search_artifacts()?;
        let endpoint = Endpoint::from_shared(endpoint_url.to_owned())
            .map_err(|e| format!("invalid endpoint {endpoint_url}: {e}"))?
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(60))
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
                    source: ADV_VECTOR_CONTRACT.to_owned(),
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
                        lineage: ADV_CONTRACT_LINEAGE.to_owned(),
                        version: ADV_CONTRACT_VERSION,
                        bundle_hash: Vec::new(),
                    }),
                    module_name: ADV_MODULE_NAME.to_owned(),
                    module_version: ADV_MODULE_VERSION,
                    queries: ADV_SEARCH_QUERY_SOURCES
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

        let role_grant = artifacts.role.internal_grant().clone();
        let runner = Self {
            endpoint,
            admin_auth,
            role_grant,
            transport,
            metadata,
            attempts,
            contract_bundle_hash,
            query_module_hash,
        };
        runner.seed_all().await?;
        runner.nearest_projects(true).await?;
        Ok(runner)
    }

    /// Opens an independent HTTP/2 connection and capability session for one concurrent worker.
    pub async fn fresh_worker_session(&self) -> Result<Self, String> {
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

    async fn seed_all(&self) -> Result<(), String> {
        let org_uuid = [7_u8; 16];
        let mut commands = Vec::with_capacity(128 + 64 + 16 + 32);

        for idx in 1..=128_u64 {
            let proj_id = format!("proj-{:02}", ((idx - 1) % 8) + 1);
            let body = incident(idx);
            let vec_vals = embedding(idx);
            commands.push(
                ApplicationCommand::new(
                    "SeedTaskVec",
                    Some(ADV_CONTRACT_VERSION),
                    BTreeMap::from([
                        (
                            "idempotency_key".to_owned(),
                            ApplicationValue::String(format!("seed-adv-task-{idx}")),
                        ),
                        ("org_id".to_owned(), ApplicationValue::Uuid(org_uuid.into())),
                        ("task_id".to_owned(), ApplicationValue::U64(idx)),
                        ("project_id".to_owned(), ApplicationValue::String(proj_id)),
                        (
                            "priority_rank".to_owned(),
                            ApplicationValue::I64(idx as i64),
                        ),
                        ("body".to_owned(), ApplicationValue::String(body)),
                        ("embedding".to_owned(), ApplicationValue::Vector(vec_vals)),
                        (
                            "submitted_model".to_owned(),
                            ApplicationValue::String("bench".to_owned()),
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

        for idx in 1..=64_u64 {
            let line = log_line(idx);
            commands.push(
                ApplicationCommand::new(
                    "SeedLogEntry",
                    Some(ADV_CONTRACT_VERSION),
                    BTreeMap::from([
                        (
                            "idempotency_key".to_owned(),
                            ApplicationValue::String(format!("seed-adv-log-{idx}")),
                        ),
                        ("org_id".to_owned(), ApplicationValue::Uuid(org_uuid.into())),
                        ("log_id".to_owned(), ApplicationValue::U64(idx)),
                        ("line".to_owned(), ApplicationValue::String(line)),
                    ]),
                )
                .map_err(|e| format!("{e}"))?,
            );
        }

        for idx in 1..=16_u64 {
            let span_id = format!("span-{idx:04}");
            let start_time_ns = (idx as i64) * 1_000_000;
            let payload_len = if idx <= 2 { 32_000 } else { 2_000 };
            let fill = if idx <= 2 { "x" } else { "y" };
            let packed_span_json = format!(
                "{{\"span_id\":\"{span_id}\",\"prompt\":\"{}\"}}",
                fill.repeat(payload_len)
            );
            commands.push(
                ApplicationCommand::new(
                    "SeedTraceSpan",
                    Some(ADV_CONTRACT_VERSION),
                    BTreeMap::from([
                        (
                            "idempotency_key".to_owned(),
                            ApplicationValue::String(format!("seed-adv-span-{idx}")),
                        ),
                        ("org_id".to_owned(), ApplicationValue::Uuid(org_uuid.into())),
                        ("span_id".to_owned(), ApplicationValue::String(span_id)),
                        (
                            "start_time_ns".to_owned(),
                            ApplicationValue::I64(start_time_ns),
                        ),
                        (
                            "packed_span_json".to_owned(),
                            ApplicationValue::String(packed_span_json),
                        ),
                    ]),
                )
                .map_err(|e| format!("{e}"))?,
            );
        }

        for idx in 1..=32_u64 {
            let run_id = format!("run-{idx:04}");
            let status = if idx <= 24 { "FINISHED" } else { "FAILED" };
            let start_time = (idx as i64) * 1_000;
            let packed_payload = format!(
                "{{\"run_id\":\"{run_id}\",\"summary\":\"{}\"}}",
                "z".repeat(512)
            );
            commands.push(
                ApplicationCommand::new(
                    "SeedExperimentRun",
                    Some(ADV_CONTRACT_VERSION),
                    BTreeMap::from([
                        (
                            "idempotency_key".to_owned(),
                            ApplicationValue::String(format!("seed-adv-run-{idx}")),
                        ),
                        ("org_id".to_owned(), ApplicationValue::Uuid(org_uuid.into())),
                        (
                            "run_id".to_owned(),
                            ApplicationValue::String(run_id.clone()),
                        ),
                        (
                            "status".to_owned(),
                            ApplicationValue::String(status.to_owned()),
                        ),
                        ("start_time".to_owned(), ApplicationValue::I64(start_time)),
                        (
                            "packed_payload".to_owned(),
                            ApplicationValue::String(packed_payload),
                        ),
                    ]),
                )
                .map_err(|e| format!("{e}"))?,
            );
        }

        // First commit the parent runs and spans before seeding child RunDatum rows (foreign key reference).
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
                    .map_err(|e| format!("seed execute_command: {e}"))?;
                if resp.outcome.as_deref() != Some("Created") {
                    return Err(format!(
                        "unexpected seed command outcome: {:?}",
                        resp.outcome
                    ));
                }
                Ok::<(), String>(())
            }));
        }
        for handle in handles {
            handle.await.map_err(|e| format!("seed task join: {e}"))??;
        }

        let mut datum_commands = Vec::new();
        for idx in 1..=128_u64 {
            let proj_idx = (idx - 1) % 8 + 1;
            let proj_id = format!("proj-{proj_idx:02}");
            let tier = if proj_idx % 2 == 0 {
                "enterprise"
            } else {
                "growth"
            };
            datum_commands.push(
                ApplicationCommand::new(
                    "SeedAdvProject",
                    Some(ADV_CONTRACT_VERSION),
                    BTreeMap::from([
                        (
                            "idempotency_key".to_owned(),
                            ApplicationValue::String(format!("seed-adv-proj-{idx}")),
                        ),
                        ("org_id".to_owned(), ApplicationValue::Uuid(org_uuid.into())),
                        ("project_id".to_owned(), ApplicationValue::String(proj_id)),
                        ("task_id".to_owned(), ApplicationValue::U64(idx)),
                        ("tier".to_owned(), ApplicationValue::String(tier.to_owned())),
                    ]),
                )
                .map_err(|e| format!("{e}"))?,
            );
        }

        for idx in 1..=32_u64 {
            let run_id = format!("run-{idx:04}");
            let val_loss = if idx <= 8 || idx > 16 {
                (idx as i64) * 10
            } else {
                500
            };
            let optimizer_sort = if (17..=24).contains(&idx) {
                99_i64
            } else {
                10_i64
            };
            let stage_sort = 20_i64;
            let mut entries = vec![
                ("metric", "val_loss", val_loss),
                ("param", "optimizer", optimizer_sort),
                ("tag", "stage", stage_sort),
            ];
            if idx <= 6 {
                entries.push(("metric", "latency", (7 - idx as i64) * 100));
            }
            for (kind, item_key, sort_key) in entries {
                let entry_id = format!("{kind}:{item_key}");
                datum_commands.push(
                    ApplicationCommand::new(
                        "SeedRunDatum",
                        Some(ADV_CONTRACT_VERSION),
                        BTreeMap::from([
                            (
                                "idempotency_key".to_owned(),
                                ApplicationValue::String(format!(
                                    "seed-adv-datum-{idx}-{entry_id}"
                                )),
                            ),
                            ("org_id".to_owned(), ApplicationValue::Uuid(org_uuid.into())),
                            (
                                "run_id".to_owned(),
                                ApplicationValue::String(run_id.clone()),
                            ),
                            ("entry_id".to_owned(), ApplicationValue::String(entry_id)),
                            ("kind".to_owned(), ApplicationValue::String(kind.to_owned())),
                            (
                                "item_key".to_owned(),
                                ApplicationValue::String(item_key.to_owned()),
                            ),
                            ("sort_key".to_owned(), ApplicationValue::I64(sort_key)),
                        ]),
                    )
                    .map_err(|e| format!("{e}"))?,
                );
            }
        }
        let mut datum_handles = Vec::with_capacity(datum_commands.len());
        for cmd in datum_commands {
            let sem = Arc::clone(&semaphore);
            let mut transport = self.transport.clone();
            let metadata = self.metadata.clone();
            let attempts = self.attempts;
            datum_handles.push(tokio::spawn(async move {
                let _permit = sem.acquire_owned().await.map_err(|e| format!("{e}"))?;
                let resp = transport
                    .execute_command(cmd, attempts, &metadata)
                    .await
                    .map_err(|e| format!("seed datum execute_command: {e}"))?;
                if resp.outcome.as_deref() != Some("Created") {
                    return Err(format!(
                        "unexpected seed datum command outcome: {:?}",
                        resp.outcome
                    ));
                }
                Ok::<(), String>(())
            }));
        }
        for handle in datum_handles {
            handle
                .await
                .map_err(|e| format!("seed datum task join: {e}"))??;
        }
        // End the immutable read fixture with a vector write. The joined
        // index and projected vector epoch must share the same application head.
        let refresh = ApplicationCommand::new(
            "RefreshTaskVector",
            Some(ADV_CONTRACT_VERSION),
            BTreeMap::from([
                (
                    "idempotency_key".to_owned(),
                    ApplicationValue::String("final-vector".to_owned()),
                ),
                ("org_id".to_owned(), ApplicationValue::Uuid(org_uuid.into())),
                ("task_id".to_owned(), ApplicationValue::U64(1)),
                (
                    "embedding".to_owned(),
                    ApplicationValue::Vector(embedding(1)),
                ),
                (
                    "submitted_model".to_owned(),
                    ApplicationValue::String("bench".to_owned()),
                ),
                (
                    "submitted_version".to_owned(),
                    ApplicationValue::String("v1".to_owned()),
                ),
            ]),
        )
        .map_err(|e| e.to_string())?;
        let result = self
            .transport
            .clone()
            .execute_command(refresh, self.attempts, &self.metadata)
            .await
            .map_err(|e| e.to_string())?;
        if result.outcome.as_deref() != Some("Refreshed") {
            return Err("vector refresh refused".into());
        }
        Ok(())
    }

    async fn nearest_projects(
        &self,
        preparing: bool,
    ) -> Result<Arc<riffdb_client_rust::NamedQueryResult>, String> {
        use riffdb_client_rust::{ApplicationClientError, ApplicationErrorCode};
        let org_uuid = [7u8; 16];
        let mut transport = self.transport.clone();
        let query = NamedQuery::new(
            self.contract_selector(),
            "NearestProjects".to_owned(),
            Some(self.query_module_hash),
            BTreeMap::from([
                ("org_id".to_owned(), ApplicationValue::Uuid(org_uuid.into())),
                ("vec".to_owned(), ApplicationValue::Vector(embedding(1))),
            ]),
            None,
        )
        .map_err(|e| format!("{e}"))?;
        let query = query
            .with_options(QueryOptions::new().at_least_admission_head())
            .map_err(|e| format!("{e}"))?;

        // On initial deployment the provider may still be publishing the final seed.
        // A successful fenced read is the readiness signal. Never retry a measured read.
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            match transport
                .execute_named_query_shared(query.clone(), &self.metadata)
                .await
            {
                Ok(result) => return Ok(result),
                Err(ApplicationClientError::Client(error))
                    if preparing
                        && Instant::now() < deadline
                        && error.application_error().is_some_and(|e| {
                            e.code() == ApplicationErrorCode::FreshnessUnsatisfied
                        }) =>
                {
                    continue;
                }
                Err(e) => return Err(format!("NearestProjects: {e}")),
            }
        }
    }

    fn contract_selector(&self) -> ApplicationContract {
        ApplicationContract::Exact {
            lineage: ADV_CONTRACT_LINEAGE.to_owned(),
            version: ADV_CONTRACT_VERSION,
            bundle_hash: Some(self.contract_bundle_hash),
        }
    }

    /// Executes one benchmark workload over the public `StableApplicationClient` gRPC surface.
    pub async fn execute_workload(
        &self,
        workload: AdvancedSearchWorkloadKind,
    ) -> Result<usize, String> {
        self.observe(workload).await.map(|rows| rows.len())
    }

    async fn observe(&self, workload: AdvancedSearchWorkloadKind) -> Result<Vec<Answer>, String> {
        let org_uuid = [7_u8; 16];
        let mut transport = self.transport.clone();
        match workload {
            AdvancedSearchWorkloadKind::MultiPageCursorScan => {
                let query = NamedQuery::new(
                    self.contract_selector(),
                    "PaginateTasks".to_owned(),
                    Some(self.query_module_hash),
                    BTreeMap::from([
                        ("org_id".to_owned(), ApplicationValue::Uuid(org_uuid.into())),
                        ("limit".to_owned(), ApplicationValue::U64(32)),
                    ]),
                    None,
                )
                .map_err(|e| format!("{e}"))?
                .with_options(QueryOptions::new().at_least_admission_head())
                .map_err(|e| format!("{e}"))?;
                let mut stream = transport
                    .stream_named_query(query, &self.metadata)
                    .with_max_pages(4);
                let mut answers = Vec::new();
                let mut epoch = None;
                for _ in 0..4 {
                    let Some(page) = stream
                        .next_page()
                        .await
                        .map_err(|e| format!("PaginateTasks stream page: {e}"))?
                    else {
                        break;
                    };
                    if page.outcome != "Found" {
                        return Err(format!(
                            "PaginateTasks unexpected outcome: {}",
                            page.outcome
                        ));
                    }
                    let Some(field) = page.fields.get("tasks") else {
                        return Err("PaginateTasks missing tasks field".to_owned());
                    };
                    if field.records.len() != 32
                        || page.next_cursor.is_some() != (answers.len() < 96)
                        || epoch
                            .replace(page.application_head)
                            .is_some_and(|head| head != page.application_head)
                    {
                        return Err("task stream page or epoch mismatch".into());
                    }
                    for row in &field.records {
                        let Some(ApplicationValue::I64(rank)) = row.fields.get("priority_rank")
                        else {
                            return Err("rank".into());
                        };
                        answers.push(Answer::Task(
                            app_u64(row.fields.get("task_id"))?,
                            *rank,
                            app_text(row.fields.get("project_id"))?,
                        ));
                    }
                }
                Ok(answers)
            }
            AdvancedSearchWorkloadKind::StemmedFuzzyBm25WithSnippets => {
                let query = NamedQuery::new(
                    self.contract_selector(),
                    "SearchIncidentsFuzzySnippets".to_owned(),
                    Some(self.query_module_hash),
                    BTreeMap::from([
                        ("org_id".to_owned(), ApplicationValue::Uuid(org_uuid.into())),
                        (
                            "query".to_owned(),
                            ApplicationValue::String(SEARCH.to_owned()),
                        ),
                        ("limit".to_owned(), ApplicationValue::U64(10)),
                        ("offset".to_owned(), ApplicationValue::U64(0)),
                    ]),
                    None,
                )
                .map_err(|e| format!("{e}"))?;
                let res = transport
                    .execute_named_query_shared(query, &self.metadata)
                    .await
                    .map_err(|e| format!("SearchIncidentsFuzzySnippets: {e}"))?;
                let Some(field) = res.fields.get("incidents") else {
                    return Err("SearchIncidentsFuzzySnippets missing incidents field".to_owned());
                };
                field
                    .records
                    .iter()
                    .map(|rec| {
                        Ok(Answer::Hit(
                            app_u64(rec.fields.get("task_id"))?,
                            app_text(rec.fields.get("body"))?,
                            None,
                        ))
                    })
                    .collect()
            }
            AdvancedSearchWorkloadKind::TrigramRegexWithSnippets => {
                let query = NamedQuery::new(
                    self.contract_selector(),
                    "SearchLogsRegex".to_owned(),
                    Some(self.query_module_hash),
                    BTreeMap::from([
                        ("org_id".to_owned(), ApplicationValue::Uuid(org_uuid.into())),
                        (
                            "pattern".to_owned(),
                            ApplicationValue::String(REGEX.to_owned()),
                        ),
                        ("limit".to_owned(), ApplicationValue::U64(50)),
                    ]),
                    None,
                )
                .map_err(|e| format!("{e}"))?;
                let res = transport
                    .execute_named_query_shared(query, &self.metadata)
                    .await
                    .map_err(|e| format!("SearchLogsRegex: {e}"))?;
                let Some(field) = res.fields.get("logs") else {
                    return Err("SearchLogsRegex missing logs field".to_owned());
                };
                let bounds = regex_bounds();
                let pattern = CompiledLongPatternV1::compile_bounded(
                    LongPatternOperatorV1::MatchesRegex,
                    LongPatternProfileV1::UnicodeFoldV1,
                    REGEX,
                    bounds,
                )
                .map_err(|_| "pattern")?;
                field
                    .records
                    .iter()
                    .map(|rec| {
                        let line = app_text(rec.fields.get("line"))?;
                        let snippet =
                            riffdb_projection::extract_pattern_snippet_v1(&line, &pattern, 48)
                                .ok_or("missing public snippet")?;
                        Ok(Answer::Log(app_u64(rec.fields.get("log_id"))?, snippet))
                    })
                    .collect()
            }
            AdvancedSearchWorkloadKind::HnswVectorMultiSourceJoin => {
                let res = self.nearest_projects(false).await?;
                let tasks = res.fields.get("tasks").ok_or("missing tasks")?;
                tasks
                    .records
                    .iter()
                    .map(|task| {
                        let Some(ApplicationValue::List(projects)) = task.fields.get("projects")
                        else {
                            return Err("missing projects".into());
                        };
                        let [ApplicationValue::Record(child)] = projects.as_slice() else {
                            return Err("missing task project".into());
                        };
                        Ok(Answer::Project(
                            app_u64(task.fields.get("task_id"))?,
                            app_text(task.fields.get("project_id"))?,
                            app_text(child.get("project_id"))?,
                            app_text(child.get("tier"))?,
                        ))
                    })
                    .collect()
            }
            AdvancedSearchWorkloadKind::HybridVectorBm25Rrf => {
                let qvec = embedding(1);
                let query = NamedQuery::new(
                    self.contract_selector(),
                    "SearchIncidentsHybridRrf".to_owned(),
                    Some(self.query_module_hash),
                    BTreeMap::from([
                        ("org_id".to_owned(), ApplicationValue::Uuid(org_uuid.into())),
                        (
                            "query".to_owned(),
                            ApplicationValue::String(SEARCH.to_owned()),
                        ),
                        ("query_vec".to_owned(), ApplicationValue::Vector(qvec)),
                        ("limit".to_owned(), ApplicationValue::U64(10)),
                        ("offset".to_owned(), ApplicationValue::U64(0)),
                    ]),
                    None,
                )
                .map_err(|e| format!("{e}"))?;
                let res = transport
                    .execute_named_query_shared(query, &self.metadata)
                    .await
                    .map_err(|e| format!("SearchIncidentsHybridRrf: {e}"))?;
                let Some(field) = res.fields.get("incidents") else {
                    return Err("SearchIncidentsHybridRrf missing incidents field".to_owned());
                };
                field
                    .records
                    .iter()
                    .map(|rec| {
                        Ok(Answer::Hit(
                            app_u64(rec.fields.get("task_id"))?,
                            app_text(rec.fields.get("body"))?,
                            Some(app_text(rec.fields.get("project_id"))?),
                        ))
                    })
                    .collect()
            }
            AdvancedSearchWorkloadKind::RuntimeByteBudgetedWidePage => {
                let query = NamedQuery::new(
                    self.contract_selector(),
                    "PaginateWideTraceSpans".to_owned(),
                    Some(self.query_module_hash),
                    BTreeMap::from([
                        ("org_id".to_owned(), ApplicationValue::Uuid(org_uuid.into())),
                        ("limit".to_owned(), ApplicationValue::U64(100)),
                    ]),
                    None,
                )
                .map_err(|e| format!("{e}"))?
                .with_options(QueryOptions::new().at_least_admission_head())
                .map_err(|e| format!("{e}"))?;
                let mut stream = transport
                    .stream_named_query(query, &self.metadata)
                    .with_max_pages(4);
                let mut answers = Vec::new();
                let mut epoch = None;
                for _ in 0..4 {
                    let Some(page) = stream
                        .next_page()
                        .await
                        .map_err(|e| format!("PaginateWideTraceSpans stream page: {e}"))?
                    else {
                        break;
                    };
                    if page.outcome != "Found" {
                        return Err(format!(
                            "PaginateWideTraceSpans unexpected outcome: {}",
                            page.outcome
                        ));
                    }
                    let Some(field) = page.fields.get("spans") else {
                        return Err("PaginateWideTraceSpans missing spans field".to_owned());
                    };
                    if epoch
                        .replace(page.application_head)
                        .is_some_and(|head| head != page.application_head)
                    {
                        return Err("span epoch mismatch".into());
                    }
                    for row in &field.records {
                        let Some(ApplicationValue::I64(t)) = row.fields.get("start_time_ns") else {
                            return Err("span time".into());
                        };
                        answers.push(Answer::Span(
                            app_text(row.fields.get("span_id"))?,
                            *t,
                            app_text(row.fields.get("packed_span_json"))?,
                        ));
                    }
                }
                Ok(answers)
            }
            AdvancedSearchWorkloadKind::ComposableEavJoinedOrderNullsLast => {
                let query = NamedQuery::new(
                    self.contract_selector(),
                    "SearchRunsComposable".to_owned(),
                    Some(self.query_module_hash),
                    BTreeMap::from([
                        ("org_id".to_owned(), ApplicationValue::Uuid(org_uuid.into())),
                        (
                            "c1_kind".to_owned(),
                            ApplicationValue::String("metric".to_owned()),
                        ),
                        (
                            "c1_item_key".to_owned(),
                            ApplicationValue::String("val_loss".to_owned()),
                        ),
                        ("c1_max_sort_key".to_owned(), ApplicationValue::I64(150)),
                        (
                            "c2_kind".to_owned(),
                            ApplicationValue::String("param".to_owned()),
                        ),
                        (
                            "c2_item_key".to_owned(),
                            ApplicationValue::String("optimizer".to_owned()),
                        ),
                        ("c2_min_sort_key".to_owned(), ApplicationValue::I64(10)),
                        ("c2_max_sort_key".to_owned(), ApplicationValue::I64(10)),
                        (
                            "c3_kind".to_owned(),
                            ApplicationValue::String("tag".to_owned()),
                        ),
                        (
                            "c3_item_key".to_owned(),
                            ApplicationValue::String("stage".to_owned()),
                        ),
                        ("c3_min_sort_key".to_owned(), ApplicationValue::I64(20)),
                        ("c3_max_sort_key".to_owned(), ApplicationValue::I64(20)),
                        (
                            "filter_status".to_owned(),
                            ApplicationValue::String("FINISHED".to_owned()),
                        ),
                        (
                            "order_metric_key".to_owned(),
                            ApplicationValue::String("latency".to_owned()),
                        ),
                        (
                            "order".to_owned(),
                            ApplicationValue::Enum("MetricAsc".to_owned()),
                        ),
                        ("limit".to_owned(), ApplicationValue::U64(100)),
                    ]),
                    None,
                )
                .map_err(|e| format!("{e}"))?
                .with_options(QueryOptions::new().at_least_admission_head())
                .map_err(|e| format!("{e}"))?;
                let res = transport
                    .execute_named_query_shared(query, &self.metadata)
                    .await
                    .map_err(|e| format!("SearchRunsComposable: {e}"))?;
                let Some(field) = res.fields.get("runs") else {
                    return Err("SearchRunsComposable missing runs field".to_owned());
                };
                field
                    .records
                    .iter()
                    .map(|r| {
                        let Some(ApplicationValue::I64(t)) = r.fields.get("start_time") else {
                            return Err("run time".into());
                        };
                        Ok(Answer::Run(
                            app_text(r.fields.get("run_id"))?,
                            app_text(r.fields.get("status"))?,
                            *t,
                            app_text(r.fields.get("packed_payload"))?,
                        ))
                    })
                    .collect()
            }
        }
    }
}

/// Runs the 7 head-to-head query benchmarks against PostgreSQL (`minimal` and `safe-app`).
pub fn run_advanced_search_and_cursor_benchmark(
    postgres_url: &str,
    scale: SeedScale,
) -> Result<AdvancedSearchAndCursorBenchReport, String> {
    run_advanced_search_and_cursor_benchmark_with_riffdbd(None, postgres_url, scale)
}

/// Runs the 7 head-to-head query benchmarks against PostgreSQL (`minimal` and `safe-app`),
/// optionally including public-client (`StableApplicationClient` over live `riffdbd` gRPC) timings.
pub fn run_advanced_search_and_cursor_benchmark_with_riffdbd(
    riffdbd_env: Option<(&tokio::runtime::Runtime, &Path, &Path)>,
    postgres_url: &str,
    scale: SeedScale,
) -> Result<AdvancedSearchAndCursorBenchReport, String> {
    let riff_state = Arc::new(RiffdbAdvancedSearchState::build_deterministic());
    PostgresAdvancedSearchWorker::seed_schema_and_data(postgres_url)?;

    let mut spawned_daemon = None;
    let public_runner = if let Some((rt, riffdbd_bin, work_dir)) = riffdbd_env {
        let adv_dir = work_dir.join("adv-search-bench");
        std::fs::create_dir_all(&adv_dir).map_err(|e| format!("create adv_dir: {e}"))?;
        let daemon = SpawnedRiffdbd::spawn(riffdbd_bin, &adv_dir)?;
        let runner = rt.block_on(RiffdbPublicSearchRunner::setup_and_seed(
            &daemon.endpoint,
            &daemon.bootstrap_credential,
        ))?;
        spawned_daemon = Some(daemon);
        Some((rt, runner))
    } else {
        None
    };

    // Every engine must match the independent ordered reference before warmup.
    let mut pg_min = PostgresAdvancedSearchWorker::connect(postgres_url, PostgresProfile::Minimal)?;
    let mut pg_safe =
        PostgresAdvancedSearchWorker::connect(postgres_url, PostgresProfile::SafeApp)?;
    let mut verified_ordered_rows = BTreeMap::new();
    for workload in AdvancedSearchWorkloadKind::ALL {
        let observed = riff_state.observe(workload)?;
        verify(workload, "in-process", &observed)?;
        verify(workload, "minimal", &pg_min.observe(workload, true)?)?;
        verify(workload, "safe-app", &pg_safe.observe(workload, true)?)?;
        if let Some((rt, runner)) = &public_runner {
            verify(workload, "gRPC", &rt.block_on(runner.observe(workload))?)?;
        }
        verified_ordered_rows.insert(workload.as_str().to_owned(), observed.len());
    }

    let warmup = scale.warmup_iterations();
    let iterations = scale.unary_iterations();
    let mut unary_workloads = Vec::with_capacity(AdvancedSearchWorkloadKind::ALL.len());
    for workload in AdvancedSearchWorkloadKind::ALL {
        let riff_stats = measure_riffdb_unary(&riff_state, workload, warmup, iterations)?;
        let riffdb_public_client = if let Some((rt, runner)) = &public_runner {
            Some(rt.block_on(measure_riffdb_public_unary(
                runner, workload, warmup, iterations,
            ))?)
        } else {
            None
        };
        let min_stats = measure_pg_unary(&mut pg_min, workload, warmup, iterations)?;
        let safe_stats = measure_pg_unary(&mut pg_safe, workload, warmup, iterations)?;
        unary_workloads.push(UnaryAdvancedSearchComparison {
            workload,
            construct_description: workload.construct_description().to_owned(),
            riffdb: riff_stats,
            riffdb_public_client,
            postgres_minimal: min_stats,
            postgres_safe_app: safe_stats,
        });
    }

    let mut concurrent_cells = Vec::new();
    let mut vector_routes = BTreeMap::new();
    for &concurrency in scale.concurrency_levels() {
        let ops_per_worker = scale.ops_per_worker();
        let (riff_conc, routes) =
            measure_riffdb_concurrent(&riff_state, concurrency, ops_per_worker)?;
        vector_routes.insert(concurrency, routes);
        let min_conc = measure_pg_concurrent(
            postgres_url,
            PostgresProfile::Minimal,
            concurrency,
            ops_per_worker,
        )?;
        let safe_conc = measure_pg_concurrent(
            postgres_url,
            PostgresProfile::SafeApp,
            concurrency,
            ops_per_worker,
        )?;
        concurrent_cells.push(ConcurrentComparisonCell {
            workload_label: "adr_0339_search_cursor_vector_mix".to_owned(),
            concurrency,
            riffdb: riff_conc,
            postgres_minimal: min_conc.clone(),
            postgres_safe_app: safe_conc.clone(),
        });
        if let Some((rt, runner)) = &public_runner {
            let pub_conc = rt.block_on(measure_riffdb_public_concurrent(
                runner,
                concurrency,
                ops_per_worker,
            ))?;
            concurrent_cells.push(ConcurrentComparisonCell {
                workload_label: "adr_0339_public_client_grpc_mix".to_owned(),
                concurrency,
                riffdb: pub_conc,
                postgres_minimal: min_conc,
                postgres_safe_app: safe_conc,
            });
        }
    }

    drop(spawned_daemon);

    Ok(AdvancedSearchAndCursorBenchReport {
        verified_parity_checks: verified_ordered_rows.len(),
        verified_ordered_rows,
        vector_routes,
        unary_workloads,
        concurrent_cells,
    })
}

async fn measure_riffdb_public_unary(
    runner: &RiffdbPublicSearchRunner,
    workload: AdvancedSearchWorkloadKind,
    warmup: usize,
    iterations: usize,
) -> Result<LatencyDistribution, String> {
    for _ in 0..warmup {
        let _ = runner.execute_workload(workload).await?;
    }
    let mut samples = Vec::with_capacity(iterations);
    let wall_t0 = Instant::now();
    for _ in 0..iterations {
        let t0 = Instant::now();
        let _ = runner.execute_workload(workload).await?;
        samples.push(u64::try_from(t0.elapsed().as_micros()).unwrap_or(u64::MAX));
    }
    Ok(LatencyDistribution::from_samples(
        samples,
        1,
        wall_t0.elapsed(),
    ))
}

async fn measure_riffdb_public_concurrent(
    runner: &RiffdbPublicSearchRunner,
    concurrency: usize,
    ops_per_worker: usize,
) -> Result<LatencyDistribution, String> {
    let barrier = Arc::new(tokio::sync::Barrier::new(concurrency));
    let mut handles = Vec::with_capacity(concurrency);
    for worker_idx in 0..concurrency {
        let worker_session = runner.fresh_worker_session().await?;
        let barrier_clone = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            for w in 0..2 {
                let wl = AdvancedSearchWorkloadKind::ALL
                    [(worker_idx + w) % AdvancedSearchWorkloadKind::ALL.len()];
                worker_session.execute_workload(wl).await?;
            }
            barrier_clone.wait().await;
            let wall_t0 = Instant::now();
            let mut local = Vec::with_capacity(ops_per_worker);
            for op in 0..ops_per_worker {
                let wl = AdvancedSearchWorkloadKind::ALL
                    [(worker_idx + op) % AdvancedSearchWorkloadKind::ALL.len()];
                let t0 = Instant::now();
                worker_session.execute_workload(wl).await?;
                local.push(u64::try_from(t0.elapsed().as_micros()).unwrap_or(u64::MAX));
            }
            Ok::<(Vec<u64>, Duration), String>((local, wall_t0.elapsed()))
        }));
    }
    let mut all_samples = Vec::with_capacity(concurrency * ops_per_worker);
    let mut max_wall = Duration::ZERO;
    for handle in handles {
        let (local, wall) = handle
            .await
            .map_err(|e| format!("public search worker join: {e}"))??;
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

fn measure_riffdb_unary(
    state: &RiffdbAdvancedSearchState,
    workload: AdvancedSearchWorkloadKind,
    warmup: usize,
    iterations: usize,
) -> Result<LatencyDistribution, String> {
    for _ in 0..warmup {
        let _ = state.execute_workload(workload)?;
    }
    let mut samples = Vec::with_capacity(iterations);
    let wall_t0 = Instant::now();
    for _ in 0..iterations {
        let t0 = Instant::now();
        let _ = state.execute_workload(workload)?;
        samples.push(u64::try_from(t0.elapsed().as_micros()).unwrap_or(u64::MAX));
    }
    Ok(LatencyDistribution::from_samples(
        samples,
        1,
        wall_t0.elapsed(),
    ))
}

fn measure_pg_unary(
    worker: &mut PostgresAdvancedSearchWorker,
    workload: AdvancedSearchWorkloadKind,
    warmup: usize,
    iterations: usize,
) -> Result<LatencyDistribution, String> {
    for _ in 0..warmup {
        let _ = worker.execute_workload(workload)?;
    }
    let mut samples = Vec::with_capacity(iterations);
    let wall_t0 = Instant::now();
    for _ in 0..iterations {
        let t0 = Instant::now();
        let _ = worker.execute_workload(workload)?;
        samples.push(u64::try_from(t0.elapsed().as_micros()).unwrap_or(u64::MAX));
    }
    Ok(LatencyDistribution::from_samples(
        samples,
        1,
        wall_t0.elapsed(),
    ))
}

fn measure_riffdb_concurrent(
    state: &Arc<RiffdbAdvancedSearchState>,
    concurrency: usize,
    ops_per_worker: usize,
) -> Result<(LatencyDistribution, VectorRoutes), String> {
    let barrier = Arc::new(Barrier::new(concurrency));
    let mut handles = Vec::with_capacity(concurrency);
    for worker_idx in 0..concurrency {
        let state_clone = Arc::clone(state);
        let barrier_clone = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            let mut routes = VectorRoutes::default();
            for w in 0..2 {
                let wl = AdvancedSearchWorkloadKind::ALL
                    [(worker_idx + w) % AdvancedSearchWorkloadKind::ALL.len()];
                state_clone.read(wl, Some(&mut routes))?;
            }
            routes = VectorRoutes::default();
            barrier_clone.wait();
            let wall_t0 = Instant::now();
            let mut local = Vec::with_capacity(ops_per_worker);
            for op in 0..ops_per_worker {
                let wl = AdvancedSearchWorkloadKind::ALL
                    [(worker_idx + op) % AdvancedSearchWorkloadKind::ALL.len()];
                let t0 = Instant::now();
                state_clone.read(wl, Some(&mut routes))?;
                local.push(u64::try_from(t0.elapsed().as_micros()).unwrap_or(u64::MAX));
            }
            Ok::<_, String>((local, wall_t0.elapsed(), routes))
        }));
    }
    let mut all_samples = Vec::with_capacity(concurrency * ops_per_worker);
    let mut max_wall = Duration::ZERO;
    let mut totals = VectorRoutes::default();
    for handle in handles {
        let (local, wall, routes) = handle
            .join()
            .map_err(|_| "riffdb worker panicked".to_owned())??;
        totals.hnsw += routes.hnsw;
        totals.exact += routes.exact;
        all_samples.extend(local);
        if wall > max_wall {
            max_wall = wall;
        }
    }
    Ok((
        LatencyDistribution::from_samples(all_samples, concurrency, max_wall),
        totals,
    ))
}

fn measure_pg_concurrent(
    postgres_url: &str,
    profile: PostgresProfile,
    concurrency: usize,
    ops_per_worker: usize,
) -> Result<LatencyDistribution, String> {
    let barrier = Arc::new(Barrier::new(concurrency));
    let mut handles = Vec::with_capacity(concurrency);
    for worker_idx in 0..concurrency {
        let url = postgres_url.to_owned();
        let barrier_clone = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            let mut worker = PostgresAdvancedSearchWorker::connect(&url, profile)?;
            for w in 0..2 {
                let wl = AdvancedSearchWorkloadKind::ALL
                    [(worker_idx + w) % AdvancedSearchWorkloadKind::ALL.len()];
                worker.execute_workload(wl)?;
            }
            barrier_clone.wait();
            let wall_t0 = Instant::now();
            let mut local = Vec::with_capacity(ops_per_worker);
            for op in 0..ops_per_worker {
                let wl = AdvancedSearchWorkloadKind::ALL
                    [(worker_idx + op) % AdvancedSearchWorkloadKind::ALL.len()];
                let t0 = Instant::now();
                worker.execute_workload(wl)?;
                local.push(u64::try_from(t0.elapsed().as_micros()).unwrap_or(u64::MAX));
            }
            Ok::<(Vec<u64>, Duration), String>((local, wall_t0.elapsed()))
        }));
    }
    let mut all_samples = Vec::with_capacity(concurrency * ops_per_worker);
    let mut max_wall = Duration::ZERO;
    for handle in handles {
        let (local, wall) = handle
            .join()
            .map_err(|_| "pg worker panicked".to_owned())??;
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

#[cfg(test)]
mod tests {
    use super::*;

    // req: QRY-001, QRY-002, PRJ-001, VEC-006, VEC-010
    #[test]
    fn advanced_search_and_cursor_riffdb_scenarios_verify_parity() {
        let artifacts =
            compile_adv_search_artifacts().expect("ADR-0339 contract and queries must compile");
        assert_eq!(artifacts.query_module.queries().len(), 7);
        let state = RiffdbAdvancedSearchState::build_deterministic();
        for kind in AdvancedSearchWorkloadKind::ALL {
            let actual = state.observe(kind).unwrap();
            assert_eq!(actual, parity::reference(kind), "{kind:?}");
        }
        assert_eq!(
            state.execute_workload(AdvancedSearchWorkloadKind::MultiPageCursorScan),
            Ok(128)
        );
        assert_eq!(
            state.execute_workload(AdvancedSearchWorkloadKind::StemmedFuzzyBm25WithSnippets),
            Ok(10)
        );
        assert_eq!(
            state.execute_workload(AdvancedSearchWorkloadKind::TrigramRegexWithSnippets),
            Ok(6)
        );
        assert_eq!(
            state.execute_workload(AdvancedSearchWorkloadKind::HnswVectorMultiSourceJoin),
            Ok(10)
        );
        assert_eq!(
            state.execute_workload(AdvancedSearchWorkloadKind::HybridVectorBm25Rrf),
            Ok(10)
        );
        assert_eq!(
            state.execute_workload(AdvancedSearchWorkloadKind::RuntimeByteBudgetedWidePage),
            Ok(16)
        );
        assert_eq!(
            state.execute_workload(AdvancedSearchWorkloadKind::ComposableEavJoinedOrderNullsLast),
            Ok(8)
        );
    }

    // req: VEC-006, VEC-010
    #[test]
    fn shared_cache_mix_accounts_for_every_join_without_counting_warmup() {
        let state = Arc::new(RiffdbAdvancedSearchState::build_deterministic());
        // Seven requests per worker visit every workload once at any starting offset.
        let (stats, routes) = measure_riffdb_concurrent(&state, 4, 7).unwrap();
        assert_eq!(stats.operations, 28);
        assert_eq!(routes.hnsw + routes.exact, 4);
    }

    // req: QRY-001, QRY-002, PRJ-001, VEC-006, VEC-010
    #[test]
    fn public_search_runner_checks_all_seven_workloads_over_live_riffdbd() {
        let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        let root = manifest_dir.join("../..");
        let bin_path = root.join("target/debug/riffdbd");
        // A skipped public client check would let the in-process oracle validate itself.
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
                .expect("build live daemon");
            assert!(build.success(), "the live gRPC test requires riffdbd");
        }
        let work_dir =
            std::env::temp_dir().join(format!("riffdb-adv-search-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&work_dir);
        std::fs::create_dir_all(&work_dir).expect("create temp dir");
        let daemon = SpawnedRiffdbd::spawn(&bin_path, &work_dir).expect("spawn riffdbd");
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .expect("tokio runtime");
        let runner = rt
            .block_on(RiffdbPublicSearchRunner::setup_and_seed(
                &daemon.endpoint,
                &daemon.bootstrap_credential,
            ))
            .expect("setup and seed public search runner");
        assert!(
            work_dir.join("projections").is_dir(),
            "projection state must stay inside the trial"
        );
        // Equal counts hid disjoint logs. Require the same six leader timeout rows as SQL.
        let probe = NamedQuery::new(
            runner.contract_selector(),
            "SearchLogsRegex".to_owned(),
            Some(runner.query_module_hash),
            BTreeMap::from([
                (
                    "org_id".to_owned(),
                    ApplicationValue::Uuid([7_u8; 16].into()),
                ),
                (
                    "pattern".to_owned(),
                    ApplicationValue::String(
                        r"error \[conn-40[0-9]{2}\] leader (lease|quorum) timeout".to_owned(),
                    ),
                ),
                ("limit".to_owned(), ApplicationValue::U64(50)),
            ]),
            None,
        )
        .unwrap();
        let response = rt
            .block_on(
                runner
                    .transport
                    .clone()
                    .execute_named_query_shared(probe, &runner.metadata),
            )
            .unwrap();
        for kind in AdvancedSearchWorkloadKind::ALL {
            let actual = rt.block_on(runner.observe(kind)).unwrap();
            assert_eq!(actual, parity::reference(kind), "{kind:?}");
        }
        assert_eq!(
            response.fields["logs"]
                .records
                .iter()
                .map(|row| row.fields["log_id"].clone())
                .collect::<Vec<_>>(),
            (1..=6).map(ApplicationValue::U64).collect::<Vec<_>>()
        );
        assert_eq!(
            rt.block_on(runner.execute_workload(AdvancedSearchWorkloadKind::MultiPageCursorScan)),
            Ok(128)
        );
        assert_eq!(
            rt.block_on(
                runner.execute_workload(AdvancedSearchWorkloadKind::StemmedFuzzyBm25WithSnippets)
            ),
            Ok(10)
        );
        assert_eq!(
            rt.block_on(
                runner.execute_workload(AdvancedSearchWorkloadKind::TrigramRegexWithSnippets)
            ),
            Ok(6)
        );
        assert_eq!(
            rt.block_on(
                runner.execute_workload(AdvancedSearchWorkloadKind::HnswVectorMultiSourceJoin)
            ),
            Ok(10)
        );
        assert_eq!(
            rt.block_on(runner.execute_workload(AdvancedSearchWorkloadKind::HybridVectorBm25Rrf)),
            Ok(10)
        );
        assert_eq!(
            rt.block_on(
                runner.execute_workload(AdvancedSearchWorkloadKind::RuntimeByteBudgetedWidePage)
            ),
            Ok(16)
        );
        assert_eq!(
            rt.block_on(
                runner.execute_workload(
                    AdvancedSearchWorkloadKind::ComposableEavJoinedOrderNullsLast
                )
            ),
            Ok(8)
        );
        let conc = rt
            .block_on(measure_riffdb_public_concurrent(&runner, 8, 5))
            .expect("concurrent public search workloads");
        assert_eq!(conc.operations, 40);
        drop(daemon);
        let _ = std::fs::remove_dir_all(&work_dir);
    }
}
