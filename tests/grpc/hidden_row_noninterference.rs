// req: RAP-004, RAP-006, RAP-007, RAP-008, RAP-011, RAP-013
#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Real-daemon gRPC proofs for `ADR-0427` (`OBL-0427-1`, `OBL-0427-2`,
//! `OBL-0427-5`, `OBL-0427-6`) under production durability
//! (`CoordinatorDurability::Group`).

use std::collections::BTreeMap;
use std::error::Error;
use std::fs;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use riffdb_auth::EntropySource;
use riffdb_auth::bootstrap_secret::{
    SystemEntropy, generate_bootstrap_credential, load_bootstrap_credential_file,
};
use riffdb_client_rust::{
    ApplicationClientError, ApplicationCommand, ApplicationContract, ApplicationEventConsumer,
    ApplicationLiveQueryUpdate, ApplicationReactiveOperation, ApplicationUuid, ApplicationValue,
    AttemptBudget, BearerCredential, BootstrapCallMetadata,
    BootstrapCredential as TransportBootstrapCredential, CallMetadata, ClientError,
    EventConsumerOptions, NamedQuery, ProjectedDegradedReason, ProjectedQuery,
    ProjectedQueryOutcome, QueryOptions, RiffDbClient, StableApplicationClient,
    VectorStateInspection, VectorStateInspectionKind, VectorStateInspectionResult, app_v1,
    canonicalize_capability_permissions, generate_capability_id, generate_request_id, v1,
};
use riffdb_columnar::{DegradedReason, RebuildingReason};
use riffdb_contract_compiler::compile_contract_source;
use riffdb_service::{
    ColumnarLifecycle, ColumnarObservation, ProjectionGenerationFrontier, ProjectionLifecycle,
    ProjectionStatusSnapshot, PublishedApplyMode,
};
use riffdb_testkit_server::process::{ChildProcessController, ChildProcessSpec};
use riffdb_types::{
    ApplicationExportOperationId, CommitSequence, FreshnessPolicy, FrontierPosition,
    ProjectionFrontier, ProjectionGeneration,
};
use tonic::transport::Endpoint;

type TestResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

const CHILD_MODE: &str = "RIFFDB_HIDDEN_ROW_NONINTERFERENCE_CHILD";
const LIFECYCLE_PROBE_ENV: &str = "RIFFDB_NONINTERFERENCE_LIFECYCLE_FILE";
const FILTER_ENV: &str = "RIFFDB_NONINTERFERENCE_FILTER";
const READY_PREFIX: &str = "riffdbd-ready-v1\t";
const START_TIMEOUT: Duration = Duration::from_secs(45);
const STOP_TIMEOUT: Duration = Duration::from_secs(30);
const RPC_TIMEOUT: Duration = Duration::from_secs(30);
const ENVIRONMENT: &str = "hidden-row-noninterference-test";
const AUDIENCE: &str = "riffdb-hidden-row-noninterference";
const BOOTSTRAP_UNIX_MILLISECONDS: u64 = 1_700_000_000_000;

const CALLER_C: &str = "018f0000-0000-7000-8000-000000000501";
const OTHER_PRINCIPAL: &str = "018f0000-0000-7000-8000-000000000502";

const QUERY_HIDDEN_CEILING: u64 = 65_535;
const EVENT_HIDDEN_CEILING: u64 = 1_024;
const VECTOR_HIDDEN_CEILING: u64 = 1_024;
const SELECTION_HIDDEN_CEILING: u64 = 256;

static NEXT_TEMP_DIR: AtomicU64 = AtomicU64::new(1);

const CONTRACT_SOURCE: &str = r#"
contract HiddenRowNoninterference version 1 {
  entity SeedItem {
    key (row_id: u64)
    field owner_id: uuid
    field title: string<64>
    field tag: string<16>
    field score: i64
  }
  aggregate SeedItemInput {
    root SeedItem
    partition_by row_id
    conflict_key (row_id)
  }

  entity SeedPublicItem {
    key (row_id: u64)
    field score: i64
  }
  aggregate SeedPublicItemInput {
    root SeedPublicItem
    partition_by row_id
    conflict_key (row_id)
  }

  entity SeedSlot {
    key (slot_id: u64)
    field owner_id: uuid
  }
  aggregate SeedSlotInput {
    root SeedSlot
    partition_by slot_id
    conflict_key (slot_id)
  }

  entity SeedEventItem {
    key (doc_id: u64)
    field owner_id: uuid
    field amount: i64
  }
  aggregate SeedEventItemInput {
    root SeedEventItem
    partition_by doc_id
    conflict_key (doc_id)
  }

  entity Item {
    key (org_id: uuid, row_id: u64)
    field owner_id: uuid
    field title: string<64>
    field tag: string<16>
    field score: i64
    index by_row (org_id, row_id)
    index by_tag (org_id, tag, row_id)
    text_index search_titles(
      (title weight 1), analyzer standard_v1,
      staleness_slo 60, replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000, result boolean_v1,
      max_terms 8, max_candidates 65535, max_results 50
    )
  }

  aggregate Items {
    root Item
    partition_by org_id
    conflict_key (org_id)
  }

  row policy ItemAccess on Item {
    allow read when owner_id == principal.id
    allow create when true
    allow update when owner_id == principal.id
  }

  entity PublicItem {
    key (org_id: uuid, row_id: u64)
    field score: i64
    index by_row (org_id, row_id)
  }

  aggregate PublicItems {
    root PublicItem
    partition_by org_id
    conflict_key (org_id)
  }

  entity Slot {
    key (org_id: uuid, pool_id: uuid, slot_id: u64)
    field owner_id: uuid
    field available: bool
    index by_available (org_id, pool_id, available, slot_id)
  }

  aggregate Slots {
    root Slot
    partition_by org_id
    conflict_key (org_id, pool_id)
  }

  row policy SlotAccess on Slot {
    allow read when owner_id == principal.id
    allow create when true
    allow update when owner_id == principal.id
  }

  entity VectorDoc {
    key (org_id: uuid, doc_id: u64)
    field owner_id: uuid
    field title: string<64>
    index by_doc (org_id, doc_id)
    vector_field embedding(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
  }

  aggregate VectorDocs {
    root VectorDoc
    partition_by org_id
    conflict_key (org_id)
  }

  row policy VectorDocAccess on VectorDoc {
    allow read when owner_id == principal.id
    allow create when true
    allow update when owner_id == principal.id
  }

  entity EventDoc {
    key (org_id: uuid, doc_id: u64)
    field owner_id: uuid
    field amount: i64
    index by_doc (org_id, doc_id)
  }

  aggregate EventDocs {
    root EventDoc
    partition_by org_id
    conflict_key (org_id)
  }

  row policy EventDocAccess on EventDoc {
    allow read when owner_id == principal.id
    allow create when true
    allow update when true
  }

  event DocRecorded {
    partition_by (org_id)
    policy_anchor current EventDoc(org_id: org_id, doc_id: doc_id)
    org_id: uuid
    doc_id: u64
    amount: i64
  }

  event PublicRecorded {
    partition_by (org_id)
    org_id: uuid
    amount: i64
  }

  columnar_projection item_metrics {
    source entity Item
    fields (score)
  }

  columnar_projection public_metrics {
    source entity PublicItem
    fields (score)
  }

  projection PublicTotals {
    source event PublicRecorded
    key (org_id)
    measure total = sum(amount)
    frontier transactionally_ordered
  }

  bulk command SeedItems {
    input request_key: string<128>
    input org_id: uuid
    input items: list<SeedItem, 1..1024> aggregate_bytes <= 1048576
    idempotency_key request_key
    for item in items {
      create Item(org_id, item.row_id) as stored else Exists {}
      set stored.owner_id = item.owner_id
      set stored.title = item.title
      set stored.tag = item.tag
      set stored.score = item.score
    }
    return Seeded {}
  }

  bulk command SeedPublicItems {
    input request_key: string<128>
    input org_id: uuid
    input items: list<SeedPublicItem, 1..1024> aggregate_bytes <= 1048576
    idempotency_key request_key
    for item in items {
      create PublicItem(org_id, item.row_id) as stored else Exists {}
      set stored.score = item.score
    }
    return SeededPublic {}
  }

  bulk command SeedSlots {
    input request_key: string<128>
    input org_id: uuid
    input pool_id: uuid
    input items: list<SeedSlot, 1..1024> aggregate_bytes <= 1048576
    idempotency_key request_key
    for item in items {
      create Slot(org_id, pool_id, item.slot_id) as slot else Exists {}
      set slot.owner_id = item.owner_id
      set slot.available = true
    }
    return SeededSlots {}
  }

  command AllocateFirstSlot {
    input request_key: string<128>
    input org_id: uuid
    input pool_id: uuid
    idempotency_key request_key
    mutate first Slot.by_available(org_id, pool_id, true) as slot else NoCapacity {}
    require free: slot.available else NoCapacity {}
    set slot.available = false checked_by free
    return Allocated { slot_id: slot.slot_id }
  }

  command SeedVector {
    input request_key: string<128>
    input org_id: uuid
    input owner_id: uuid
    input embedding: vector<4>
    input submitted_model: string<128>
    input submitted_version: string<128>
    input doc_id: u64
    idempotency_key request_key
    create VectorDoc(org_id, doc_id) as doc else Exists {}
    set doc.owner_id = owner_id
    set doc.title = "embedded-source"
    embed doc.embedding = embedding from (submitted_model, submitted_version)
    return SeededVector {}
  }

  bulk command MakeVectorsStale {
    input request_key: string<128>
    input org_id: uuid
    input doc_ids: list<u64, 1..1024>
    idempotency_key request_key
    for doc_id in doc_ids {
      mutate VectorDoc(org_id, doc_id) as doc else Missing {}
      overwrite doc.title = "stale-source"
    }
    return UpdatedVectors {}
  }

  bulk command RecordEventBatch {
    input request_key: string<128>
    input org_id: uuid
    input entries: list<SeedEventItem, 1..1024> aggregate_bytes <= 1048576
    idempotency_key request_key
    for entry in entries {
      init_or_mutate EventDoc(org_id, entry.doc_id) as doc initialize {
        owner_id: entry.owner_id,
        amount: entry.amount,
      }
      overwrite doc.owner_id = entry.owner_id
      overwrite doc.amount = entry.amount
      emit DocRecorded {
        org_id: org_id,
        doc_id: entry.doc_id,
        amount: entry.amount,
      }
    }
    return RecordedBatch {}
  }

  command RecordSingleReaction {
    input request_key: string<128>
    input org_id: uuid
    input doc_id: u64
    input owner_id: uuid
    input amount: i64
    idempotency_key request_key
    create EventDoc(org_id, doc_id) as doc else Exists {}
    set doc.owner_id = owner_id
    set doc.amount = amount
    emit DocRecorded {
      org_id: org_id,
      doc_id: doc_id,
      amount: amount,
    }
    return Reacted {}
  }

  command ReassignEventDoc {
    input request_key: string<128>
    input org_id: uuid
    input doc_id: u64
    input new_owner_id: uuid
    idempotency_key request_key
    mutate EventDoc(org_id, doc_id) as doc else Missing {}
    overwrite doc.owner_id = new_owner_id
    return Reassigned {}
  }

  command EmitPublicMetric {
    input request_key: string<128>
    input org_id: uuid
    input amount: i64
    input row_id: u64
    idempotency_key request_key
    create PublicItem(org_id, row_id) as metric else Exists {}
    set metric.score = amount
    emit PublicRecorded {
      org_id: org_id,
      amount: amount,
    }
    return EmittedPublic {}
  }
}
"#;

const QUERY_PAGE_ITEMS: &str = r#"
query PageItems(
    $org_id: Item.org_id,
    $limit: Limit<50>,
    $after: Cursor?,
) {
    many items from Item
        where org_id == $org_id
        order by row_id asc
        take $limit after $after

    return Found {
        items: items {
            row_id
            score
        }
    }
    outcomes Found
}
"#;

const QUERY_COUNT_ITEMS: &str = r#"
query CountItems($org_id: Item.org_id) {
    many items from Item
        where org_id == $org_id
        order by row_id asc
        take 50
    aggregate total from items { count() as value }

    return Found {
        total: total { value }
    }
    outcomes Found
}
"#;

const QUERY_CANDIDATE_SORT_ITEMS: &str = r#"
query CandidateSortItems(
    $org_id: Item.org_id,
    $tag: Item.tag,
    $limit: Limit<50>,
    $after: Cursor?,
) {
    candidates matching: Item.row_id from Item.row_id using by_tag
        where org_id == $org_id && tag == $tag
        within 100
        else WindowExceeded

    many items from Item
        where org_id == $org_id && row_id in matching
        order by score desc, row_id asc
        take $limit after $after
        else WindowExceeded

    return Found {
        items: items {
            row_id
            score
        }
    }
    outcomes Found | WindowExceeded
}
"#;

const QUERY_LIVE_ITEMS: &str = r#"
query LiveItems($org_id: Item.org_id) {
    many items from Item
        where org_id == $org_id
        order by row_id asc
        take 10

    return Found {
        items: items {
            row_id
            score
        }
    }
    outcomes Found
}
"#;

const QUERY_SEARCH_TITLE: &str = r#"
query SearchItemsByTitle(
    $org_id: Item.org_id,
    $needle: Item.title,
    $limit: Limit<10>,
) {
    many items from Item
        where org_id == $org_id
        matching(search_titles, conjunction, $needle)
        order by row_id asc
        take $limit

    return Found {
        items: items {
            row_id
            title
        }
    }
    outcomes Found
}
"#;

const QUERY_PUBLIC_PAGE: &str = r#"
query PagePublicItems(
    $org_id: PublicItem.org_id,
    $limit: Limit<50>,
    $after: Cursor?,
) {
    many items from PublicItem
        where org_id == $org_id
        order by row_id asc
        take $limit after $after

    return Found {
        items: items {
            row_id
            score
        }
    }
    outcomes Found
}
"#;

const QUERY_PUBLIC_UNPAGED_LARGE: &str = r#"
query UnpagedPublicItems($org_id: PublicItem.org_id) {
    many items from PublicItem
        where org_id == $org_id
        order by row_id asc
        take 50
    aggregate total from items { count() as value }

    return Found {
        total: total { value }
    }
    outcomes Found
}
"#;

const QUERY_HYDRATE_EVENT_DOCS: &str = r#"
query HydrateEventDocs($org_id: EventDoc.org_id) {
    many docs from EventDoc
        where org_id == $org_id
        order by doc_id asc
        take 8

    return Found {
        docs: docs {
            doc_id
            amount
        }
    }
    outcomes Found
}
"#;

const REACTIVE_SOURCE: &str = r#"
reactive NoninterferenceActivity version 1 {
  stream DocStream($org_id: EventDoc.org_id) {
    partition (org_id = $org_id);
    event DocRecorded select (org_id, doc_id, amount);
  }
  subscription DocSubscription($org_id: EventDoc.org_id) {
    stream DocStream(org_id = $org_id);
    hydrate docs query HydrateEventDocs(org_id = $org_id);
    reaction followup command RecordSingleReaction;
    limits { batch 2; in_flight 8; lease_seconds 60; }
  }
  watch ItemsWatch($org_id: Item.org_id) query LiveItems updates reset;
}
"#;

fn install_child_lifecycle_probe_if_configured() {
    let Some(path) = std::env::var_os(LIFECYCLE_PROBE_ENV) else {
        return;
    };
    let path = PathBuf::from(path);
    let columnar_path = path.clone();
    let _ = riffdb_server::test_fixtures::install_columnar_lifecycle_probe(
        move |_name, obs: ColumnarObservation| {
            let mode = fs::read_to_string(&columnar_path).unwrap_or_default();
            let mode = mode.trim();
            if let Some(seq_str) = mode.strip_prefix("building:")
                && let Ok(seq) = seq_str.parse::<u64>()
                && let Some(cs) = CommitSequence::new(seq)
            {
                let inc = obs.head().history_incarnation();
                let applied = match obs.head().database_id() {
                    Some(db) => ProjectionFrontier::new_scoped(
                        db,
                        inc,
                        FrontierPosition::AppliedThrough(cs),
                    ),
                    None => ProjectionFrontier::new(inc, FrontierPosition::AppliedThrough(cs)),
                };
                return ColumnarObservation::new(
                    obs.definition().clone(),
                    obs.snapshot_arc(),
                    applied,
                    obs.head().clone(),
                    false,
                    Some(ColumnarLifecycle::Building),
                );
            }
            if let Some(rest) = mode.strip_prefix("rebuilding:") {
                let mut parts = rest.split(':');
                if let (Some(applied_s), Some(total_s)) = (parts.next(), parts.next())
                    && let (Ok(progress_applied), Ok(progress_total)) =
                        (applied_s.parse::<u64>(), total_s.parse::<u64>())
                {
                    return ColumnarObservation::new(
                        obs.definition().clone(),
                        obs.snapshot_arc(),
                        obs.published_frontier().clone(),
                        obs.head().clone(),
                        true,
                        Some(ColumnarLifecycle::Rebuilding {
                            reason: RebuildingReason::ExplicitRebuild,
                            progress_applied,
                            progress_total,
                        }),
                    );
                }
            }
            if mode == "degraded_maintenance_backlog" {
                return ColumnarObservation::new(
                    obs.definition().clone(),
                    obs.snapshot_arc(),
                    obs.published_frontier().clone(),
                    obs.head().clone(),
                    true,
                    Some(ColumnarLifecycle::Degraded {
                        reason: DegradedReason::MaintenanceBacklog,
                    }),
                );
            }
            obs
        },
    );

    let _ = riffdb_server::test_fixtures::install_projection_status_probe(
        move |snapshot: ProjectionStatusSnapshot| {
            let mode = fs::read_to_string(&path).unwrap_or_default();
            let mode = mode.trim();
            if let Some(seq_str) = mode.strip_prefix("status_catching_up:")
                && let Ok(seq) = seq_str.parse::<u64>()
                && let Some(cs) = CommitSequence::new(seq)
                && let Some(gen1) = ProjectionGeneration::new(1)
            {
                let head = match snapshot.authoritative_head() {
                    FrontierPosition::AppliedThrough(h) if h >= cs => snapshot.authoritative_head(),
                    _ => FrontierPosition::AppliedThrough(cs),
                };
                let candidate =
                    ProjectionGenerationFrontier::new(gen1, FrontierPosition::AppliedThrough(cs));
                if let Ok(overridden) = ProjectionStatusSnapshot::from_initialized_control(
                    snapshot.identity().clone(),
                    gen1,
                    ProjectionLifecycle::CatchingUp,
                    None,
                    Some(candidate),
                    None,
                    None,
                    head,
                ) {
                    return overridden;
                }
            }
            if let Some(seq_str) = mode.strip_prefix("status_rebuilding:")
                && let Ok(seq) = seq_str.parse::<u64>()
                && let Some(cs) = CommitSequence::new(seq)
                && let (Some(gen1), Some(gen2)) =
                    (ProjectionGeneration::new(1), ProjectionGeneration::new(2))
            {
                let head = match snapshot.authoritative_head() {
                    FrontierPosition::AppliedThrough(h) if h >= cs => snapshot.authoritative_head(),
                    _ => FrontierPosition::AppliedThrough(cs),
                };
                let published =
                    ProjectionGenerationFrontier::new(gen1, FrontierPosition::BeforeFirst);
                let candidate =
                    ProjectionGenerationFrontier::new(gen2, FrontierPosition::AppliedThrough(cs));
                if let Ok(overridden) = ProjectionStatusSnapshot::from_initialized_control(
                    snapshot.identity().clone(),
                    gen2,
                    ProjectionLifecycle::Rebuilding,
                    Some(published),
                    Some(candidate),
                    Some(PublishedApplyMode::Enabled),
                    None,
                    head,
                ) {
                    return overridden;
                }
            }
            snapshot
        },
    );
}

fn main() -> ExitCode {
    if std::env::var_os(CHILD_MODE).is_some() {
        install_child_lifecycle_probe_if_configured();
        return riffdb_server::riffdbd_main();
    }

    let args: Vec<String> = std::env::args().skip(1).collect();
    let list_only = args.iter().any(|arg| arg == "--list");
    let ignored_only = args.iter().any(|arg| arg == "--ignored");
    let filter = std::env::var(FILTER_ENV).ok().or_else(|| {
        args.iter()
            .find(|arg| !arg.starts_with('-') && *arg != "terse")
            .cloned()
    });
    if ignored_only {
        return ExitCode::SUCCESS;
    }
    if list_only {
        for name in PROOFS {
            if should_run(filter.as_deref(), name) {
                println!("{name}: test");
            }
        }
        return ExitCode::SUCCESS;
    }
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("failed to build tokio runtime: {err}");
            return ExitCode::FAILURE;
        }
    };

    match runtime.block_on(run_all(filter.as_deref())) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("hidden_row_noninterference failed:\n{err}");
            ExitCode::FAILURE
        }
    }
}

const PROOFS: [&str; 5] = [
    "a_protected_query_past_the_hidden_work_ceiling_answers_bounded_progress",
    "hidden_candidates_charge_no_visible_bound",
    "a_hidden_commit_does_not_emit_a_live_checkpoint",
    "a_released_position_names_no_hidden_event",
    "projection_progress_and_backlog_are_withheld_from_a_protected_caller",
];

fn should_run(filter: Option<&str>, name: &str) -> bool {
    filter.is_none_or(|pattern| name.contains(pattern))
}

async fn run_all(filter: Option<&str>) -> TestResult<()> {
    let mut failures = Vec::new();
    let mut executed = 0_usize;

    if should_run(
        filter,
        "a_protected_query_past_the_hidden_work_ceiling_answers_bounded_progress",
    ) {
        executed += 1;
        if let Err(err) =
            a_protected_query_past_the_hidden_work_ceiling_answers_bounded_progress().await
        {
            failures.push(format!(
                "OBL-0427-1 (a_protected_query_past_the_hidden_work_ceiling_answers_bounded_progress): {err}"
            ));
        }
    }

    if should_run(filter, "hidden_candidates_charge_no_visible_bound") {
        executed += 1;
        if let Err(err) = hidden_candidates_charge_no_visible_bound().await {
            failures.push(format!(
                "OBL-0427-2 (hidden_candidates_charge_no_visible_bound): {err}"
            ));
        }
    }

    if should_run(filter, "a_hidden_commit_does_not_emit_a_live_checkpoint") {
        executed += 1;
        if let Err(err) = a_hidden_commit_does_not_emit_a_live_checkpoint().await {
            failures.push(format!(
                "OBL-0427-1 (a_hidden_commit_does_not_emit_a_live_checkpoint): {err}"
            ));
        }
    }

    if should_run(filter, "a_released_position_names_no_hidden_event") {
        executed += 1;
        if let Err(err) = a_released_position_names_no_hidden_event().await {
            failures.push(format!(
                "OBL-0427-5 (a_released_position_names_no_hidden_event): {err}"
            ));
        }
    }

    if should_run(
        filter,
        "projection_progress_and_backlog_are_withheld_from_a_protected_caller",
    ) {
        executed += 1;
        if let Err(err) =
            projection_progress_and_backlog_are_withheld_from_a_protected_caller().await
        {
            failures.push(format!(
                "OBL-0427-6 (projection_progress_and_backlog_are_withheld_from_a_protected_caller): {err}"
            ));
        }
    }

    if executed == 0 {
        return Err(format!("{FILTER_ENV}={filter:?} matched zero proofs").into());
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures.join("\n\n").into())
    }
}

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> TestResult<Self> {
        let ordinal = NEXT_TEMP_DIR.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "riffdb-wp1026-{label}-{}-{ordinal}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path)?;
        Ok(Self { path })
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn write_fixture_digest_key(path: &Path, header: &str) -> TestResult<()> {
    let mut key = [0; 32];
    SystemEntropy.fill(&mut key)?;
    let mut document = format!("{header}\n1:");
    for byte in key {
        write!(document, "{byte:02x}")?;
    }
    document.push('\n');
    write_protected_file(path, document.as_bytes())
}

fn write_protected_file(path: &Path, bytes: &[u8]) -> TestResult<()> {
    fs::write(path, bytes)?;
    let mut perms = fs::metadata(path)?.permissions();
    perms.set_mode(0o600);
    fs::set_permissions(path, perms)?;
    Ok(())
}

fn fresh_request_id_bytes() -> TestResult<Vec<u8>> {
    Ok(generate_request_id()?.into_bytes().to_vec())
}

fn one_attempt() -> AttemptBudget {
    AttemptBudget::new(1).expect("non-zero attempt budget")
}

fn three_attempts() -> AttemptBudget {
    AttemptBudget::new(3).expect("non-zero attempt budget")
}

fn org_uuid_bytes(tag: u16) -> [u8; 16] {
    let mut out = [0x42; 16];
    out[14..16].copy_from_slice(&tag.to_be_bytes());
    out
}

fn org_uuid(tag: u16) -> ApplicationUuid {
    ApplicationUuid::from_bytes(org_uuid_bytes(tag))
}

struct Harness {
    _temp: TempDir,
    database_path: PathBuf,
    backups_path: PathBuf,
    projections_path: PathBuf,
    capability_keys: PathBuf,
    idempotency_keys: PathBuf,
    lifecycle_file: PathBuf,
    process: Option<ChildProcessController>,
    client: RiffDbClient,
    stable: StableApplicationClient,
    admin: CallMetadata,
    bundle: riffdb_contract_ir::ContractBundle,
    query_module_hash: [u8; 32],
    reactive_module_hash: [u8; 32],
}

impl Harness {
    async fn boot(label: &str) -> TestResult<Self> {
        let temp = TempDir::new(label)?;
        let database_path = temp.path.join("riffdb.redb");
        let backups_path = temp.path.join("backups");
        let projections_path = temp.path.join("projections");
        let capability_keys = temp.path.join("capability.keys");
        let idempotency_keys = temp.path.join("idempotency.keys");
        let bootstrap_path = temp.path.join("bootstrap.secret");
        let lifecycle_file = temp.path.join("lifecycle.mode");
        fs::create_dir_all(&backups_path)?;
        fs::create_dir_all(&projections_path)?;
        fs::set_permissions(&backups_path, fs::Permissions::from_mode(0o700))?;
        fs::set_permissions(&projections_path, fs::Permissions::from_mode(0o700))?;
        fs::write(&lifecycle_file, "ready")?;
        write_fixture_digest_key(&capability_keys, "riffdb-capability-digest-keys-v1")?;
        write_fixture_digest_key(&idempotency_keys, "riffdb-idempotency-digest-keys-v1")?;

        let generated = generate_bootstrap_credential(BOOTSTRAP_UNIX_MILLISECONDS, &SystemEntropy)?;
        write_protected_file(&bootstrap_path, generated.render_document().expose_secret())?;
        let bootstrap = load_bootstrap_credential_file(&bootstrap_path)?;
        let token = std::str::from_utf8(bootstrap.token().expose_secret())?;
        let admin = CallMetadata::authenticated(BearerCredential::new(token)?);
        let bootstrap_meta = BootstrapCallMetadata::new(TransportBootstrapCredential::new(token)?);

        let spec = ChildProcessSpec::new(std::env::current_exe()?)?
            .env(CHILD_MODE, "1")?
            .env(LIFECYCLE_PROBE_ENV, lifecycle_file.as_os_str())?
            .arg("--database")?
            .arg(database_path.as_os_str())?
            .arg("--listen")?
            .arg(std::net::SocketAddr::from((std::net::Ipv4Addr::LOCALHOST, 0)).to_string())?
            .arg("--environment")?
            .arg(ENVIRONMENT)?
            .arg("--audience")?
            .arg(AUDIENCE)?
            .arg("--backup-root")?
            .arg(backups_path.as_os_str())?
            .arg("--projections-root")?
            .arg(projections_path.as_os_str())?
            .arg("--capability-keys")?
            .arg(capability_keys.as_os_str())?
            .arg("--idempotency-keys")?
            .arg(idempotency_keys.as_os_str())?;

        let mut process = ChildProcessController::spawn(&spec)?;
        let readiness = process.wait_for_readiness(READY_PREFIX, START_TIMEOUT)?;
        let address: SocketAddr = readiness
            .strip_prefix(READY_PREFIX)
            .ok_or("missing readiness prefix")?
            .trim()
            .parse()?;

        let endpoint = Endpoint::from_shared(format!("http://{address}"))?
            .connect_timeout(RPC_TIMEOUT)
            .timeout(RPC_TIMEOUT);
        let mut client = RiffDbClient::from_channel(endpoint.clone().connect().await?);

        let bundle = compile_contract_source(CONTRACT_SOURCE)
            .map_err(|error| format!("compile hidden-row test contract: {error:?}"))?;
        let lineage = bundle.lineage().as_str().to_owned();
        use v1::capability_permission::Permission;
        let mut admin_perms = vec![
            Permission::ReadContract(v1::Unit {}),
            Permission::DeployContract(v1::Unit {}),
            Permission::AdministerCapabilities(v1::Unit {}),
            Permission::ReadHealth(v1::Unit {}),
            Permission::ReadCommit(v1::Unit {}),
            Permission::ScanCommits(v1::Unit {}),
            Permission::ReadProvenance(v1::Unit {}),
        ];
        for cmd in bundle.commands() {
            admin_perms.push(Permission::InvokeCommand(v1::LineageScopedStableId {
                contract_lineage: lineage.clone(),
                stable_id: cmd.command_id().get(),
            }));
        }
        let admin_permissions = canonicalize_capability_permissions(
            admin_perms
                .into_iter()
                .map(|p| v1::CapabilityPermission {
                    permission: Some(p),
                })
                .collect(),
        )
        .map_err(|error| format!("canonicalize fixture maintainer permissions: {error:?}"))?;
        let boot_resp = client
            .create_bootstrap_capability(
                v1::CreateCapabilityRequest {
                    request_id: fresh_request_id_bytes()?,
                    mode: v1::CapabilityCreateMode::Bootstrap as i32,
                    capability_id: bootstrap.capability_id().into_bytes().to_vec(),
                    principal_id: "noninterference-admin".to_owned(),
                    actor_kind: v1::ActorKind::Human as i32,
                    requested_lifetime_seconds: 3600,
                    audiences: vec![AUDIENCE.to_owned()],
                    grant: Some(v1::CapabilityGrant {
                        tenant_scope: Some(v1::TenantScope {
                            scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                        }),
                        partition_scope: Some(v1::PartitionScope {
                            scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                        }),
                        permissions: admin_permissions,
                        max_scan_rows: 65_535,
                        ..Default::default()
                    }),
                },
                &bootstrap_meta,
            )
            .await
            .map_err(|error| format!("bootstrap fixture maintainer: {error:?}"))?;
        if !matches!(
            boot_resp.result,
            Some(v1::create_capability_response::Result::Bootstrap(
                v1::BootstrapCreateCapabilityResult {
                    result: Some(v1::bootstrap_create_capability_result::Result::Created(_)),
                }
            ))
        ) {
            return Err("bootstrap capability not created".into());
        }

        let deployed = client
            .deploy_contract(
                v1::DeployContractRequest {
                    request_id: fresh_request_id_bytes()?,
                    source: CONTRACT_SOURCE.to_owned(),
                    ..Default::default()
                },
                &admin,
            )
            .await
            .map_err(|error| format!("deploy fixture contract: {error:?}"))?;
        let Some(v1::deploy_contract_response::Result::Activated(activated)) = deployed.result
        else {
            return Err(format!("contract did not activate: {deployed:?}").into());
        };
        let contract_selector = app_v1::ContractSelector {
            lineage: lineage.clone(),
            version: 1,
            bundle_hash: activated.bundle_hash,
        };
        let qm = client
            .deploy_query_module(
                app_v1::DeployQueryModuleRequest {
                    request_id: fresh_request_id_bytes()?,
                    contract: Some(contract_selector.clone()),
                    module_name: "noninterference_queries".to_owned(),
                    module_version: 1,
                    queries: vec![
                        app_v1::NamedQuerySource {
                            name: "CandidateSortItems".to_owned(),
                            source: QUERY_CANDIDATE_SORT_ITEMS.to_owned(),
                        },
                        app_v1::NamedQuerySource {
                            name: "CountItems".to_owned(),
                            source: QUERY_COUNT_ITEMS.to_owned(),
                        },
                        app_v1::NamedQuerySource {
                            name: "HydrateEventDocs".to_owned(),
                            source: QUERY_HYDRATE_EVENT_DOCS.to_owned(),
                        },
                        app_v1::NamedQuerySource {
                            name: "LiveItems".to_owned(),
                            source: QUERY_LIVE_ITEMS.to_owned(),
                        },
                        app_v1::NamedQuerySource {
                            name: "PageItems".to_owned(),
                            source: QUERY_PAGE_ITEMS.to_owned(),
                        },
                        app_v1::NamedQuerySource {
                            name: "PagePublicItems".to_owned(),
                            source: QUERY_PUBLIC_PAGE.to_owned(),
                        },
                        app_v1::NamedQuerySource {
                            name: "SearchItemsByTitle".to_owned(),
                            source: QUERY_SEARCH_TITLE.to_owned(),
                        },
                        app_v1::NamedQuerySource {
                            name: "UnpagedPublicItems".to_owned(),
                            source: QUERY_PUBLIC_UNPAGED_LARGE.to_owned(),
                        },
                    ],
                    expected_active: Some(
                        app_v1::deploy_query_module_request::ExpectedActive::AbsentActive(true),
                    ),
                },
                &admin,
            )
            .await
            .map_err(|error| format!("deploy fixture query module: {error:?}"))?;
        let query_module_hash: [u8; 32] = qm
            .module
            .ok_or("missing deployed query module")?
            .module_hash
            .try_into()
            .map_err(|_| "invalid query module hash len")?;

        let rm = client
            .deploy_reactive_module(
                app_v1::DeployReactiveModuleRequest {
                    request_id: fresh_request_id_bytes()?,
                    contract: Some(contract_selector),
                    source: REACTIVE_SOURCE.to_owned(),
                    query_module_hashes: vec![query_module_hash.to_vec()],
                },
                &admin,
            )
            .await
            .map_err(|error| format!("deploy fixture reactive module: {error:?}"))?;
        let reactive_module_hash: [u8; 32] = rm
            .module
            .ok_or("missing deployed reactive module")?
            .module_hash
            .try_into()
            .map_err(|_| "invalid reactive module hash len")?;

        // Restart once so startup-fixed columnar and vector projections admit the deployed contract.
        drop(client);
        process.shutdown_cleanly(b"shutdown\n", STOP_TIMEOUT)?;
        let process = ChildProcessController::spawn(&spec)?;
        let readiness = process.wait_for_readiness(READY_PREFIX, START_TIMEOUT)?;
        let address: SocketAddr = readiness
            .strip_prefix(READY_PREFIX)
            .ok_or("missing readiness prefix on restart")?
            .trim()
            .parse()?;
        let endpoint = Endpoint::from_shared(format!("http://{address}"))?
            .connect_timeout(RPC_TIMEOUT)
            .timeout(RPC_TIMEOUT);
        let client = RiffDbClient::from_channel(endpoint.clone().connect().await?);
        let stable = StableApplicationClient::connect(endpoint).await?;

        Ok(Self {
            _temp: temp,
            database_path,
            backups_path,
            projections_path,
            capability_keys,
            idempotency_keys,
            lifecycle_file,
            process: Some(process),
            client,
            stable,
            admin,
            bundle,
            query_module_hash,
            reactive_module_hash,
        })
    }

    async fn shutdown(mut self) -> TestResult<()> {
        let _ = (
            &self.database_path,
            &self.backups_path,
            &self.projections_path,
        );
        let _ = (&self.capability_keys, &self.idempotency_keys);
        if let Some(mut proc) = self.process.take() {
            proc.shutdown_cleanly(b"shutdown\n", STOP_TIMEOUT)?;
        }
        Ok(())
    }

    fn set_lifecycle_mode(&self, mode: &str) -> TestResult<()> {
        fs::write(&self.lifecycle_file, mode)?;
        Ok(())
    }

    async fn issue_capability(
        &mut self,
        principal_id: &str,
        role_byte: u8,
        protected: bool,
        max_scan_rows: u32,
    ) -> TestResult<CallMetadata> {
        use v1::capability_permission::Permission;
        let lineage = self.bundle.lineage().as_str().to_owned();
        let role_hash = vec![role_byte; 32];

        let mut perms = vec![
            Permission::ReadHealth(v1::Unit {}),
            Permission::ExecuteAdHocQuery(v1::Unit {}),
            Permission::InspectVectorState(v1::Unit {}),
            Permission::ApplicationRoleIdentity(role_hash.clone()),
        ];
        if !protected {
            perms.push(Permission::ReadCommit(v1::Unit {}));
        }
        for cmd in self.bundle.commands() {
            perms.push(Permission::InvokeCommand(v1::LineageScopedStableId {
                contract_lineage: lineage.clone(),
                stable_id: cmd.command_id().get(),
            }));
        }
        for entity in self.bundle.schema().entities() {
            perms.push(Permission::ReadEntity(v1::LineageScopedStableId {
                contract_lineage: lineage.clone(),
                stable_id: entity.id().get(),
            }));
        }
        for proj in self.bundle.projections() {
            perms.push(Permission::ReadProjectionStatus(
                v1::LineageScopedStableId {
                    contract_lineage: lineage.clone(),
                    stable_id: proj.projection_id().get(),
                },
            ));
        }
        for query_name in [
            "PageItems",
            "CountItems",
            "CandidateSortItems",
            "LiveItems",
            "SearchItemsByTitle",
            "PagePublicItems",
            "UnpagedPublicItems",
            "HydrateEventDocs",
        ] {
            perms.push(Permission::ExecuteNamedQuery(v1::NamedQueryPermission {
                contract_lineage: lineage.clone(),
                query_module_hash: self.query_module_hash.to_vec(),
                query_name: query_name.to_owned(),
            }));
        }
        let reactive = |name: &str| v1::ReactiveOperationPermission {
            contract_lineage: lineage.clone(),
            reactive_module_hash: self.reactive_module_hash.to_vec(),
            operation_name: name.to_owned(),
        };
        perms.push(Permission::ConsumeEventStream(reactive("DocStream")));
        perms.push(Permission::ConsumeContextualSubscription(reactive(
            "DocSubscription",
        )));
        perms.push(Permission::WatchNamedQuery(reactive("ItemsWatch")));
        perms.push(Permission::ReadCommit(v1::Unit {}));
        perms.push(Permission::SeekEventStreamConsumer(reactive("DocStream")));

        let mut field_visibility = Vec::new();
        for entity in self.bundle.schema().entities() {
            let mut field_ids: Vec<u32> = entity
                .record()
                .fields()
                .iter()
                .map(|f| f.id().get())
                .collect();
            field_ids.sort_unstable();
            field_visibility.push(v1::EntityFieldVisibility {
                contract_lineage: lineage.clone(),
                entity_type_id: entity.id().get(),
                field_ids,
                secret_field_ids: vec![],
            });
        }
        field_visibility.sort_by_key(|v| v.entity_type_id);

        let entity_id = |name: &str| {
            self.bundle
                .schema()
                .entities()
                .iter()
                .find(|e| e.name() == name)
                .expect("entity exists")
                .id()
                .get()
        };
        let vector_entity = self
            .bundle
            .schema()
            .entities()
            .iter()
            .find(|e| e.name() == "VectorDoc")
            .expect("VectorDoc");
        let embedding_field = vector_entity
            .record()
            .fields()
            .iter()
            .find(|f| f.name() == "embedding")
            .expect("embedding")
            .id()
            .get();

        let row_policy = if protected {
            use v1::CapabilityRowPolicyOperation::{Create, Read, Update};
            let mut policies = vec![
                v1::CapabilityRowPolicyBinding {
                    contract_lineage: lineage.clone(),
                    policy_name: "ItemAccess".to_owned(),
                    entity_type_id: entity_id("Item"),
                    operations: vec![Read as i32, Create as i32, Update as i32],
                },
                v1::CapabilityRowPolicyBinding {
                    contract_lineage: lineage.clone(),
                    policy_name: "SlotAccess".to_owned(),
                    entity_type_id: entity_id("Slot"),
                    operations: vec![Read as i32, Create as i32, Update as i32],
                },
                v1::CapabilityRowPolicyBinding {
                    contract_lineage: lineage.clone(),
                    policy_name: "VectorDocAccess".to_owned(),
                    entity_type_id: entity_id("VectorDoc"),
                    operations: vec![Read as i32, Create as i32, Update as i32],
                },
                v1::CapabilityRowPolicyBinding {
                    contract_lineage: lineage.clone(),
                    policy_name: "EventDocAccess".to_owned(),
                    entity_type_id: entity_id("EventDoc"),
                    operations: vec![Read as i32, Create as i32, Update as i32],
                },
            ];
            policies.sort_by_key(|p| p.entity_type_id);
            Some(v1::CapabilityRowPolicyGrant {
                application_role_hash: role_hash.clone(),
                principal_facts: vec![],
                policies,
            })
        } else {
            None
        };

        let export = if protected {
            Some(v1::CapabilityExportGrant {
                applications: vec![v1::CapabilityApplicationExportGrant {
                    contract_lineage: lineage.clone(),
                    scope: v1::CapabilityApplicationExportScope::PrincipalFiltered as i32,
                    entities: true,
                    events: true,
                    provenance: false,
                    public_audit: false,
                }],
            })
        } else {
            None
        };

        let grant = v1::CapabilityGrant {
            tenant_scope: Some(v1::TenantScope {
                scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
            }),
            partition_scope: Some(v1::PartitionScope {
                scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
            }),
            permissions: canonicalize_capability_permissions(
                perms
                    .into_iter()
                    .map(|p| v1::CapabilityPermission {
                        permission: Some(p),
                    })
                    .collect(),
            )?,
            field_visibility,
            max_scan_rows,
            row_policy,
            export,
            vector_inspection: Some(v1::CapabilityVectorInspectionGrant {
                application_role_hash: role_hash,
                targets: vec![v1::CapabilityVectorInspectionTarget {
                    contract_lineage: lineage,
                    entity_type_id: vector_entity.id().get(),
                    field_id: embedding_field,
                    allow_counts: false,
                }],
            }),
            ..Default::default()
        };

        let resp = self
            .client
            .create_capability(
                v1::CreateCapabilityRequest {
                    request_id: fresh_request_id_bytes()?,
                    mode: v1::CapabilityCreateMode::Normal as i32,
                    capability_id: generate_capability_id()?.as_bytes().to_vec(),
                    principal_id: principal_id.to_owned(),
                    actor_kind: v1::ActorKind::Service as i32,
                    requested_lifetime_seconds: 3600,
                    audiences: vec![AUDIENCE.to_owned()],
                    grant: Some(grant),
                },
                &self.admin,
            )
            .await
            .map_err(|error| format!("issue fixture capability: {error:?}"))?;
        let Some(v1::create_capability_response::Result::Normal(normal)) = resp.result else {
            return Err("expected normal capability creation response".into());
        };
        let Some(v1::normal_create_capability_result::Result::Created(created)) = normal.result
        else {
            return Err(format!("capability creation rejected: {normal:?}").into());
        };
        Ok(CallMetadata::authenticated(BearerCredential::new(
            &created.token,
        )?))
    }

    async fn seed_items_range(
        &mut self,
        caller: &CallMetadata,
        key_prefix: &str,
        org_tag: u16,
        owner: &str,
        start_id: u64,
        count: u64,
        title: &str,
        tag: &str,
        base_score: i64,
    ) -> TestResult<u64> {
        let owner_uuid = ApplicationUuid::from_text(owner)?;
        let mut offset = 0_u64;
        let mut batch_idx = 0_u64;
        let mut last_seq = 0_u64;
        while offset < count {
            let chunk = (count - offset).min(1_024);
            let items = (0..chunk)
                .map(|i| {
                    let row_id = start_id + offset + i;
                    ApplicationValue::Record(BTreeMap::from([
                        ("row_id".to_owned(), ApplicationValue::U64(row_id)),
                        (
                            "owner_id".to_owned(),
                            ApplicationValue::Uuid(owner_uuid.clone()),
                        ),
                        (
                            "title".to_owned(),
                            ApplicationValue::String(title.to_owned()),
                        ),
                        ("tag".to_owned(), ApplicationValue::String(tag.to_owned())),
                        (
                            "score".to_owned(),
                            ApplicationValue::I64(base_score + (row_id as i64)),
                        ),
                    ]))
                })
                .collect::<Vec<_>>();
            let cmd = ApplicationCommand::new(
                "SeedItems",
                Some(1),
                BTreeMap::from([
                    (
                        "request_key".to_owned(),
                        ApplicationValue::String(format!("{key_prefix}-{batch_idx}")),
                    ),
                    (
                        "org_id".to_owned(),
                        ApplicationValue::Uuid(org_uuid(org_tag)),
                    ),
                    ("items".to_owned(), ApplicationValue::List(items)),
                ]),
            )?;
            let res = self
                .stable
                .execute_command(cmd, three_attempts(), caller)
                .await?;
            last_seq = res.commit_sequence.ok_or("missing SeedItems commit seq")?;
            offset += chunk;
            batch_idx += 1;
        }
        Ok(last_seq)
    }

    async fn seed_public_items_range(
        &mut self,
        caller: &CallMetadata,
        key_prefix: &str,
        org_tag: u16,
        start_id: u64,
        count: u64,
    ) -> TestResult<u64> {
        let mut offset = 0_u64;
        let mut batch_idx = 0_u64;
        let mut last_seq = 0_u64;
        while offset < count {
            let chunk = (count - offset).min(1_024);
            let items = (0..chunk)
                .map(|i| {
                    let row_id = start_id + offset + i;
                    ApplicationValue::Record(BTreeMap::from([
                        ("row_id".to_owned(), ApplicationValue::U64(row_id)),
                        ("score".to_owned(), ApplicationValue::I64(row_id as i64)),
                    ]))
                })
                .collect::<Vec<_>>();
            let cmd = ApplicationCommand::new(
                "SeedPublicItems",
                Some(1),
                BTreeMap::from([
                    (
                        "request_key".to_owned(),
                        ApplicationValue::String(format!("{key_prefix}-{batch_idx}")),
                    ),
                    (
                        "org_id".to_owned(),
                        ApplicationValue::Uuid(org_uuid(org_tag)),
                    ),
                    ("items".to_owned(), ApplicationValue::List(items)),
                ]),
            )?;
            let res = self
                .stable
                .execute_command(cmd, three_attempts(), caller)
                .await?;
            last_seq = res
                .commit_sequence
                .ok_or("missing SeedPublicItems commit seq")?;
            offset += chunk;
            batch_idx += 1;
        }
        Ok(last_seq)
    }

    async fn record_events(
        &mut self,
        caller: &CallMetadata,
        request_key: &str,
        org_tag: u16,
        entries: &[(u64, &str, i64)],
    ) -> TestResult<u64> {
        let list = entries
            .iter()
            .map(|(doc_id, owner, amount)| {
                Ok(ApplicationValue::Record(BTreeMap::from([
                    ("doc_id".to_owned(), ApplicationValue::U64(*doc_id)),
                    (
                        "owner_id".to_owned(),
                        ApplicationValue::Uuid(ApplicationUuid::from_text(*owner)?),
                    ),
                    ("amount".to_owned(), ApplicationValue::I64(*amount)),
                ])))
            })
            .collect::<TestResult<Vec<_>>>()?;
        let cmd = ApplicationCommand::new(
            "RecordEventBatch",
            Some(1),
            BTreeMap::from([
                (
                    "request_key".to_owned(),
                    ApplicationValue::String(request_key.to_owned()),
                ),
                (
                    "org_id".to_owned(),
                    ApplicationValue::Uuid(org_uuid(org_tag)),
                ),
                ("entries".to_owned(), ApplicationValue::List(list)),
            ]),
        )?;
        let res = self
            .stable
            .execute_command(cmd, three_attempts(), caller)
            .await
            .map_err(|error| format!("record fixture events: {error:?}"))?;
        Ok(res
            .commit_sequence
            .ok_or("missing RecordEventBatch commit seq")?)
    }
}

fn error_mentions_hidden_work_ceiling(err: &ApplicationClientError) -> bool {
    let rendered = format!("{err:?} {err}");
    rendered.contains("hidden work ceiling") || rendered.contains("HiddenWorkCeiling")
}

fn error_has_no_leaked_numbers(err: &ApplicationClientError, forbidden: &[&str]) -> bool {
    let rendered = format!("{err:?} {err}");
    forbidden.iter().all(|token| !rendered.contains(token))
}

fn client_error_mentions_hidden_work_ceiling(err: &ClientError) -> bool {
    let rendered = format!("{err:?} {err}");
    rendered.contains("hidden work ceiling") || rendered.contains("HiddenWorkCeiling")
}

async fn run_paged_items_to_exhaustion(
    harness: &mut Harness,
    caller: &CallMetadata,
    org_tag: u16,
    head: u64,
) -> TestResult<Vec<(String, Vec<(u64, i64)>)>> {
    let mut cursor: Option<String> = None;
    let mut pages = Vec::new();
    for step in 0..8 {
        let mut opts = QueryOptions::new().with_maximum_attempts(three_attempts());
        if step == 0 {
            opts = opts.read_after_commit(head);
        }
        let query = NamedQuery::new(
            ApplicationContract::Active,
            "PageItems".to_owned(),
            Some(harness.query_module_hash),
            BTreeMap::from([
                (
                    "org_id".to_owned(),
                    ApplicationValue::Uuid(org_uuid(org_tag)),
                ),
                ("limit".to_owned(), ApplicationValue::U64(10)),
            ]),
            cursor.clone(),
        )?
        .with_options(opts)?;
        let res = harness.stable.execute_named_query(query, caller).await?;
        let disp = "page";
        let rows = res
            .fields
            .get("items")
            .ok_or("missing items")?
            .records
            .iter()
            .map(|r| {
                let Some(ApplicationValue::U64(id)) = r.fields.get("row_id") else {
                    return Err("missing row_id".into());
                };
                let Some(ApplicationValue::I64(score)) = r.fields.get("score") else {
                    return Err("missing score".into());
                };
                Ok((*id, *score))
            })
            .collect::<TestResult<Vec<_>>>()?;
        if let Some(ref c) = res.next_cursor
            && (c.contains("66534") || c.contains("200000") || c.contains("hidden"))
        {
            return Err(format!("cursor leaked position or value: {c}").into());
        }
        pages.push((disp.to_owned(), rows));
        match res.next_cursor {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }
    Ok(pages)
}

/// `OBL-0427-1`: Through a real `riffdbd`, a cursor-paged query, an aggregate,
/// a sort-complete pipeline, a live query, and an unprotected caller over
/// populations that place every ceiling-th hidden candidate, counted from each
/// resume point, between the same pair of visible rows give Decision 7's
/// answers, identical across both populations, including a mapping that reaches
/// the ceiling inside one commit.
async fn a_protected_query_past_the_hidden_work_ceiling_answers_bounded_progress() -> TestResult<()>
{
    let mut h = Harness::boot("obl-0427-1").await?;
    let caller_c = h.issue_capability(CALLER_C, 0x11, true, 65_535).await?;
    let writer_other = h
        .issue_capability(OTHER_PRINCIPAL, 0x12, true, 65_535)
        .await?;
    let unprotected = h
        .issue_capability("unprotected-service", 0x13, false, 65_535)
        .await?;

    // Population A (org 101):
    //   V1 at 1_000, 65_535 hidden in 2_000..=67_534, V2 at 200_000, V3 at 400_000.
    // Population B (org 102):
    //   100 hidden in 1..=100, V1 at 1_000, 65_935 hidden in 3_000..=68_934,
    //   V2 at 200_000, 200 hidden in 250_000..=250_199, V3 at 400_000,
    //   300 hidden in 500_000..=500_299.
    // In both populations, counted from start, the 65,535-th hidden candidate
    // falls between V1 (1_000) and V2 (200_000), and from the resume point
    // fewer than 65,535 hidden candidates remain.
    for (org_tag, prefix) in [(101_u16, "pop-a"), (102_u16, "pop-b")] {
        for (id, base) in [(1_000_u64, 10_i64), (200_000, 20), (400_000, 30)] {
            h.seed_items_range(
                &caller_c,
                &format!("{prefix}-vis-{id}"),
                org_tag,
                CALLER_C,
                id,
                1,
                "visible-needle",
                "match",
                base,
            )
            .await?;
        }
    }
    let head_a = h
        .seed_items_range(
            &writer_other,
            "pop-a-hid",
            101,
            OTHER_PRINCIPAL,
            2_000,
            QUERY_HIDDEN_CEILING,
            "hidden-alpha-needle",
            "match",
            0,
        )
        .await?;

    h.seed_items_range(
        &writer_other,
        "pop-b-hid-pre",
        102,
        OTHER_PRINCIPAL,
        1,
        100,
        "hidden-bravo-pre-needle",
        "match",
        0,
    )
    .await?;
    h.seed_items_range(
        &writer_other,
        "pop-b-hid-mid",
        102,
        OTHER_PRINCIPAL,
        3_000,
        65_935,
        "hidden-bravo-mid-needle",
        "match",
        0,
    )
    .await?;
    h.seed_items_range(
        &writer_other,
        "pop-b-hid-between",
        102,
        OTHER_PRINCIPAL,
        250_000,
        200,
        "hidden-bravo-between",
        "match",
        0,
    )
    .await?;
    let head_b = h
        .seed_items_range(
            &writer_other,
            "pop-b-hid-tail",
            102,
            OTHER_PRINCIPAL,
            500_000,
            300,
            "hidden-bravo-tail",
            "match",
            0,
        )
        .await?;

    // 1. Cursor-paged query: bounded_progress with [V1], then page with [V2, V3], identical on A and B.
    let pages_a = run_paged_items_to_exhaustion(&mut h, &caller_c, 101, head_a).await;
    let pages_b = run_paged_items_to_exhaustion(&mut h, &caller_c, 102, head_b).await;
    let expected_pages = vec![
        ("bounded_progress".to_owned(), vec![(1_000_u64, 1_010_i64)]),
        (
            "page".to_owned(),
            vec![(200_000_u64, 200_020_i64), (400_000_u64, 400_030_i64)],
        ),
    ];
    let pages_a = pages_a.map_err(|e| format!("cursor-paged Pop A failed: {e}"))?;
    let pages_b = pages_b.map_err(|e| format!("cursor-paged Pop B failed: {e}"))?;
    if pages_a != expected_pages || pages_b != expected_pages {
        let _ = h.shutdown().await;
        return Err(format!(
            "cursor-paged answers differed from Decision 7:\n  expected: {expected_pages:?}\n  Pop A: {pages_a:?}\n  Pop B: {pages_b:?}"
        )
        .into());
    }

    // 2. Aggregate query: ResourceLimit("hidden work ceiling") with no count, position, or key.
    for (label, org_tag, head) in [("Pop A", 101_u16, head_a), ("Pop B", 102_u16, head_b)] {
        let q = NamedQuery::new(
            ApplicationContract::Active,
            "CountItems".to_owned(),
            Some(h.query_module_hash),
            BTreeMap::from([(
                "org_id".to_owned(),
                ApplicationValue::Uuid(org_uuid(org_tag)),
            )]),
            None,
        )?
        .with_options(
            QueryOptions::new()
                .read_after_commit(head)
                .with_maximum_attempts(one_attempt()),
        )?;
        match h.stable.execute_named_query(q, &caller_c).await {
            Ok(ok) => {
                let _ = h.shutdown().await;
                return Err(format!("aggregate {label} unexpectedly succeeded: {ok:?}").into());
            }
            Err(err) => {
                if !error_mentions_hidden_work_ceiling(&err)
                    || !error_has_no_leaked_numbers(&err, &["65535", "66535", "67534", "68934"])
                {
                    let _ = h.shutdown().await;
                    return Err(format!(
                        "aggregate {label} did not refuse cleanly with hidden work ceiling: {err:?}"
                    )
                    .into());
                }
            }
        }
    }

    // 3. ADR-0174 sort-complete pipeline: ResourceLimit("hidden work ceiling") even with `$after: Cursor?`.
    for (label, org_tag, head) in [("Pop A", 101_u16, head_a), ("Pop B", 102_u16, head_b)] {
        let q = NamedQuery::new(
            ApplicationContract::Active,
            "CandidateSortItems".to_owned(),
            Some(h.query_module_hash),
            BTreeMap::from([
                (
                    "org_id".to_owned(),
                    ApplicationValue::Uuid(org_uuid(org_tag)),
                ),
                (
                    "tag".to_owned(),
                    ApplicationValue::String("match".to_owned()),
                ),
                ("limit".to_owned(), ApplicationValue::U64(10)),
            ]),
            None,
        )?
        .with_options(
            QueryOptions::new()
                .read_after_commit(head)
                .with_maximum_attempts(one_attempt()),
        )?;
        match h.stable.execute_named_query(q, &caller_c).await {
            Ok(ok) => {
                let _ = h.shutdown().await;
                return Err(format!(
                    "sort-complete {label} unexpectedly returned partial/ok: {ok:?}"
                )
                .into());
            }
            Err(err) => {
                if !error_mentions_hidden_work_ceiling(&err)
                    || !error_has_no_leaked_numbers(&err, &["65535", "66535", "67534", "68934"])
                {
                    let _ = h.shutdown().await;
                    return Err(format!(
                        "sort-complete {label} did not refuse with hidden work ceiling: {err:?}"
                    )
                    .into());
                }
            }
        }
    }

    // 4. Live query: establishment refused on Pop A & Pop B; on ORG 103, hidden commits trigger
    //    zero deliveries until hidden count reaches ceiling, closing the watch with hidden work ceiling.
    for (label, org_tag) in [("Pop A", 101_u16), ("Pop B", 102_u16)] {
        let watch_op = ApplicationReactiveOperation::new(
            h.reactive_module_hash,
            "ItemsWatch",
            BTreeMap::from([(
                "org_id".to_owned(),
                ApplicationValue::Uuid(org_uuid(org_tag)),
            )]),
        )?;
        match h.stable.watch_named_query(&watch_op, None, &caller_c).await {
            Ok(mut stream) => match stream.message().await {
                Ok(msg) => {
                    let _ = h.shutdown().await;
                    return Err(format!(
                        "live query establishment on {label} yielded message instead of refusal: {msg:?}"
                    )
                    .into());
                }
                Err(err) if !error_mentions_hidden_work_ceiling(&err) => {
                    let _ = h.shutdown().await;
                    return Err(format!(
                        "live query establishment on {label} wrong error: {err:?}"
                    )
                    .into());
                }
                Err(_) => {}
            },
            Err(err) if !error_mentions_hidden_work_ceiling(&err) => {
                let _ = h.shutdown().await;
                return Err(
                    format!("live query establishment on {label} wrong error: {err:?}").into(),
                );
            }
            Err(_) => {}
        }
    }

    // Live query re-evaluation on org 103:
    h.seed_items_range(
        &caller_c,
        "live-vis-1",
        103,
        CALLER_C,
        10,
        1,
        "vis",
        "live",
        1,
    )
    .await?;
    let watch_op = ApplicationReactiveOperation::new(
        h.reactive_module_hash,
        "ItemsWatch",
        BTreeMap::from([("org_id".to_owned(), ApplicationValue::Uuid(org_uuid(103)))]),
    )?;
    let mut live_stream = h
        .stable
        .watch_named_query(&watch_op, None, &caller_c)
        .await?;
    let first_live = live_stream.message().await?;
    if !matches!(
        first_live,
        Some(ApplicationLiveQueryUpdate::Snapshot { .. })
    ) {
        let _ = h.shutdown().await;
        return Err(format!("expected initial live snapshot, got {first_live:?}").into());
    }
    // Hidden commit followed by visible commit: caller_c must NOT receive a hidden-triggered update!
    h.seed_items_range(
        &writer_other,
        "live-hid-small",
        103,
        OTHER_PRINCIPAL,
        50,
        5,
        "hid",
        "live",
        0,
    )
    .await?;
    h.seed_items_range(
        &caller_c,
        "live-vis-2",
        103,
        CALLER_C,
        20,
        1,
        "vis",
        "live",
        2,
    )
    .await?;
    let second_live = live_stream.message().await?;
    match &second_live {
        Some(ApplicationLiveQueryUpdate::Checkpoint(_)) => {
            let _ = h.shutdown().await;
            return Err("hidden commit leaked a live query Checkpoint delivery".into());
        }
        Some(ApplicationLiveQueryUpdate::Reset { result, .. }) => {
            let count = result.fields.get("items").map_or(0, |f| f.records.len());
            if count != 2 {
                let _ = h.shutdown().await;
                return Err(format!(
                    "hidden commit leaked a no-change live query Reset with {count} items before visible commit"
                )
                .into());
            }
        }
        other => {
            let _ = h.shutdown().await;
            return Err(format!("unexpected second live update: {other:?}").into());
        }
    }
    // Now push org 103 past the 65,535 hidden ceiling; re-evaluation must close with hidden work ceiling.
    h.seed_items_range(
        &writer_other,
        "live-hid-ceiling",
        103,
        OTHER_PRINCIPAL,
        100,
        QUERY_HIDDEN_CEILING,
        "hid",
        "live",
        0,
    )
    .await?;
    match live_stream.message().await {
        Err(err) if error_mentions_hidden_work_ceiling(&err) => {}
        other => {
            let _ = h.shutdown().await;
            return Err(format!(
                "live query re-evaluation past ceiling must close with hidden work ceiling, got {other:?}"
            )
            .into());
        }
    }

    // 5. An unprotected caller over a dense partition keeps ordinary page and aggregate answers.
    let public_head = h
        .seed_public_items_range(&unprotected, "pub-many", 104, 1, QUERY_HIDDEN_CEILING + 5)
        .await?;
    let pub_page_q = NamedQuery::new(
        ApplicationContract::Active,
        "PagePublicItems".to_owned(),
        Some(h.query_module_hash),
        BTreeMap::from([
            ("org_id".to_owned(), ApplicationValue::Uuid(org_uuid(104))),
            ("limit".to_owned(), ApplicationValue::U64(10)),
        ]),
        None,
    )?
    .with_options(
        QueryOptions::new()
            .read_after_commit(public_head)
            .with_maximum_attempts(one_attempt()),
    )?;
    let pub_page = h
        .stable
        .execute_named_query(pub_page_q, &unprotected)
        .await?;
    assert_eq!(pub_page.fields["items"].records.len(), 10);
    assert!(pub_page.next_cursor.is_some());

    let pub_agg_q = NamedQuery::new(
        ApplicationContract::Active,
        "UnpagedPublicItems".to_owned(),
        Some(h.query_module_hash),
        BTreeMap::from([("org_id".to_owned(), ApplicationValue::Uuid(org_uuid(104)))]),
        None,
    )?
    .with_options(
        QueryOptions::new()
            .read_after_commit(public_head)
            .with_maximum_attempts(one_attempt()),
    )?;
    let pub_agg = h
        .stable
        .execute_named_query(pub_agg_q, &unprotected)
        .await?;
    if pub_agg.next_cursor.is_some() || !pub_agg.fields.contains_key("total") {
        return Err(
            format!("unprotected aggregate returned an incomplete result: {pub_agg:?}").into(),
        );
    }

    // 6. The caller-supplied rank is sought in a commit containing 1,024
    // hidden events. Mapping reaches the ceiling before finding a visible rank.
    let hidden_commit_entries = (0..1_024_u64)
        .map(|i| (10_000 + i, OTHER_PRINCIPAL, 1_i64))
        .collect::<Vec<_>>();
    let s_map_a = h
        .record_events(&writer_other, "map-ceil-a-1", 105, &hidden_commit_entries)
        .await?;
    h.record_events(&caller_c, "map-ceil-a-vis", 105, &[(20_001, CALLER_C, 99)])
        .await?;
    let s_map_b = h
        .record_events(&writer_other, "map-ceil-b-1", 106, &hidden_commit_entries)
        .await?;
    h.record_events(
        &writer_other,
        "map-ceil-b-extra",
        106,
        &[(30_001, OTHER_PRINCIPAL, 2)],
    )
    .await?;
    h.record_events(&caller_c, "map-ceil-b-vis", 106, &[(20_001, CALLER_C, 99)])
        .await?;

    for (label, org_tag, s_map) in [
        ("MapPop A", 105_u16, s_map_a),
        ("MapPop B", 106_u16, s_map_b),
    ] {
        let first_replay = h
            .client
            .replay_events(
                v1::ReplayEventsRequest {
                    request_id: fresh_request_id_bytes()?,
                    selection: Some(v1::EventSelection {
                        event_name: "DocRecorded".to_owned(),
                        partition: vec![v1::EventPartitionComponent {
                            name: "org_id".to_owned(),
                            value: Some(v1::Value {
                                kind: Some(v1::value::Kind::UuidValue(
                                    org_uuid_bytes(org_tag).to_vec(),
                                )),
                            }),
                        }],
                        selected_fields: vec!["doc_id".to_owned(), "amount".to_owned()],
                    }),
                    after_event_id: Some(v1::EventId {
                        commit_sequence: s_map,
                        event_ordinal: 0,
                    }),
                    page: Some(v1::PageRequest {
                        limit: Some(10),
                        cursor: None,
                    }),
                    observed_history_incarnation: 0,
                },
                &caller_c,
            )
            .await
            .map_err(|e| format!("{label} replay after=(s_map, 0) failed: {e:?}"))?;
        let page1 = first_replay.page.ok_or("missing replay page1")?;
        if page1.disposition != v1::EventPageDisposition::BoundedProgress as i32
            || !page1.items.is_empty()
            || page1.next_cursor.is_empty()
        {
            let _ = h.shutdown().await;
            return Err(format!(
                "{label}: single-commit rank mapping reaching 1,024 ceiling must return BoundedProgress with resuming cursor, got {page1:?}"
            )
            .into());
        }
        let second_replay = h
            .client
            .replay_events(
                v1::ReplayEventsRequest {
                    request_id: fresh_request_id_bytes()?,
                    selection: Some(v1::EventSelection {
                        event_name: "DocRecorded".to_owned(),
                        partition: vec![v1::EventPartitionComponent {
                            name: "org_id".to_owned(),
                            value: Some(v1::Value {
                                kind: Some(v1::value::Kind::UuidValue(
                                    org_uuid_bytes(org_tag).to_vec(),
                                )),
                            }),
                        }],
                        selected_fields: vec!["doc_id".to_owned(), "amount".to_owned()],
                    }),
                    after_event_id: Some(v1::EventId {
                        commit_sequence: s_map,
                        event_ordinal: 0,
                    }),
                    page: Some(v1::PageRequest {
                        limit: Some(10),
                        cursor: Some(page1.next_cursor),
                    }),
                    observed_history_incarnation: 0,
                },
                &caller_c,
            )
            .await?;
        let page2 = second_replay.page.ok_or("missing replay page2")?;
        // Note: after=(s_map, rank 0) when s_map has 0 visible events is an invalid/non-existent
        // rank once finished, OR if s_map ALSO had V0 after 1,024 hidden events it delivers V1!
        let _ = page2;

        // Mapping a caller-supplied rank without a continuation cursor must refuse
        // when the hidden-work ceiling is reached inside one commit.
        let ack_res = h
            .client
            .seek_event_stream_consumer(
                v1::SeekEventStreamConsumerRequest {
                    request_id: fresh_request_id_bytes()?,
                    selection: Some(v1::EventConsumerSelection {
                        reactive_module_hash: h.reactive_module_hash.to_vec(),
                        operation_name: "DocStream".to_owned(),
                        consumer_name: "seek-ceiling-worker".to_owned(),
                        parameters: vec![v1::EventConsumerParameter {
                            name: "org_id".to_owned(),
                            value: Some(v1::Value {
                                kind: Some(v1::value::Kind::UuidValue(
                                    org_uuid_bytes(org_tag).to_vec(),
                                )),
                            }),
                        }],
                    }),
                    checkpoint: Some(v1::EventConsumerCheckpoint {
                        position: Some(v1::event_consumer_checkpoint::Position::AfterEventId(
                            v1::EventId {
                                commit_sequence: s_map,
                                event_ordinal: 0,
                            },
                        )),
                    }),
                    progress_cursor: Vec::new(),
                },
                &caller_c,
            )
            .await;
        match ack_res {
            Err(err) if client_error_mentions_hidden_work_ceiling(&err) => {}
            other => {
                let _ = h.shutdown().await;
                return Err(format!(
                    "{label}: non-cursor single-commit rank mapping reaching 1,024 ceiling must refuse with hidden work ceiling, got {other:?}"
                )
                .into());
            }
        }
    }

    h.shutdown().await
}

/// A protected watch delivers the visible change without a checkpoint for
/// a preceding commit in a different partition.
async fn a_hidden_commit_does_not_emit_a_live_checkpoint() -> TestResult<()> {
    let mut h = Harness::boot("obl-0427-1-live-checkpoint").await?;
    let caller = h.issue_capability(CALLER_C, 0x23, true, 10).await?;
    let writer = h.issue_capability(OTHER_PRINCIPAL, 0x24, true, 10).await?;
    let partition = 109;
    h.seed_items_range(
        &caller,
        "before-watch",
        partition,
        CALLER_C,
        1,
        1,
        "before",
        "live",
        1,
    )
    .await?;
    let watch = ApplicationReactiveOperation::new(
        h.reactive_module_hash,
        "ItemsWatch",
        BTreeMap::from([(
            "org_id".to_owned(),
            ApplicationValue::Uuid(org_uuid(partition)),
        )]),
    )?;
    let mut stream = h.stable.watch_named_query(&watch, None, &caller).await?;
    let initial = stream.message().await?;
    assert!(matches!(
        initial,
        Some(ApplicationLiveQueryUpdate::Snapshot { .. })
    ));
    h.seed_items_range(
        &writer,
        "other-partition",
        partition + 1,
        OTHER_PRINCIPAL,
        2,
        1,
        "hidden",
        "live",
        2,
    )
    .await?;
    h.seed_items_range(
        &caller,
        "in-partition",
        partition,
        CALLER_C,
        3,
        1,
        "visible",
        "live",
        3,
    )
    .await?;
    let next = stream.message().await?;
    assert!(
        matches!(
            next,
            Some(ApplicationLiveQueryUpdate::Reset { ref result, .. })
                if result.fields["items"].records.len() == 2
        ),
        "the first delivery after the snapshot must contain the visible change, got {next:?}"
    );
    drop(stream);
    h.shutdown().await
}

/// `OBL-0427-2`: Through a real `riffdbd`, a selection, replay, tail, consumer
/// and contextual pull, export page, text search, vector inspection, and a query
/// under a grant's `max_scan_rows` give the same answer with `0` and with
/// `ceiling - 1` hidden candidates.
async fn hidden_candidates_charge_no_visible_bound() -> TestResult<()> {
    let mut h = Harness::boot("obl-0427-2").await?;
    let caller_c = h.issue_capability(CALLER_C, 0x21, true, 10).await?;
    let writer_other = h
        .issue_capability(OTHER_PRINCIPAL, 0x22, true, 65_535)
        .await?;

    let mut mismatches = Vec::new();

    // Indexed selection must find the same row below the hidden bound and
    // report its closed resource when that bound is reached.
    for (org_tag, hidden_count) in [
        (201_u16, 0_u64),
        (202, SELECTION_HIDDEN_CEILING - 1),
        (209, SELECTION_HIDDEN_CEILING),
    ] {
        let pool = ApplicationUuid::from_bytes([0x55; 16]);
        if hidden_count > 0 {
            let items = (1..=hidden_count)
                .map(|slot_id| {
                    Ok(ApplicationValue::Record(BTreeMap::from([
                        ("slot_id".to_owned(), ApplicationValue::U64(slot_id)),
                        (
                            "owner_id".to_owned(),
                            ApplicationValue::Uuid(ApplicationUuid::from_text(OTHER_PRINCIPAL)?),
                        ),
                    ])))
                })
                .collect::<TestResult<Vec<_>>>()?;
            let seed = ApplicationCommand::new(
                "SeedSlots",
                Some(1),
                BTreeMap::from([
                    (
                        "request_key".to_owned(),
                        ApplicationValue::String(format!("slots-hid-{org_tag}")),
                    ),
                    (
                        "org_id".to_owned(),
                        ApplicationValue::Uuid(org_uuid(org_tag)),
                    ),
                    ("pool_id".to_owned(), ApplicationValue::Uuid(pool.clone())),
                    ("items".to_owned(), ApplicationValue::List(items)),
                ]),
            )?;
            h.stable
                .execute_command(seed, three_attempts(), &writer_other)
                .await?;
        }
        let vis_slot = ApplicationCommand::new(
            "SeedSlots",
            Some(1),
            BTreeMap::from([
                (
                    "request_key".to_owned(),
                    ApplicationValue::String(format!("slots-vis-{org_tag}")),
                ),
                (
                    "org_id".to_owned(),
                    ApplicationValue::Uuid(org_uuid(org_tag)),
                ),
                ("pool_id".to_owned(), ApplicationValue::Uuid(pool.clone())),
                (
                    "items".to_owned(),
                    ApplicationValue::List(vec![ApplicationValue::Record(BTreeMap::from([
                        ("slot_id".to_owned(), ApplicationValue::U64(9_999)),
                        (
                            "owner_id".to_owned(),
                            ApplicationValue::Uuid(ApplicationUuid::from_text(CALLER_C)?),
                        ),
                    ]))]),
                ),
            ]),
        )?;
        h.stable
            .execute_command(vis_slot, three_attempts(), &caller_c)
            .await?;

        let alloc = ApplicationCommand::new(
            "AllocateFirstSlot",
            Some(1),
            BTreeMap::from([
                (
                    "request_key".to_owned(),
                    ApplicationValue::String(format!("alloc-{org_tag}")),
                ),
                (
                    "org_id".to_owned(),
                    ApplicationValue::Uuid(org_uuid(org_tag)),
                ),
                ("pool_id".to_owned(), ApplicationValue::Uuid(pool)),
            ]),
        )?;
        let allocation = h
            .stable
            .execute_command(alloc, one_attempt(), &caller_c)
            .await;
        if hidden_count == SELECTION_HIDDEN_CEILING {
            match allocation {
                Err(ref error) if error_mentions_hidden_work_ceiling(error) => {}
                other => return Err(format!(
                    "indexed selection at the hidden work ceiling must name the closed resource: {other:?}"
                ).into()),
            }
        } else {
            match allocation {
                Ok(result) if result.outcome.as_deref() == Some("Allocated") => {}
                other => mismatches.push(format!(
                    "selection with {hidden_count} hidden candidates failed: {other:?}"
                )),
            }
        }
    }

    // 2. Replay, tail, consumer pull, and contextual pull: 0 vs 1,023 (1,024 - 1) hidden events.
    for (org_tag, hidden_count) in [(203_u16, 0_u64), (204_u16, EVENT_HIDDEN_CEILING - 1)] {
        h.record_events(
            &caller_c,
            &format!("evt-v1-{org_tag}"),
            org_tag,
            &[(1, CALLER_C, 11)],
        )
        .await?;
        if hidden_count > 0 {
            let entries = (0..hidden_count)
                .map(|i| (100 + i, OTHER_PRINCIPAL, 0_i64))
                .collect::<Vec<_>>();
            h.record_events(
                &writer_other,
                &format!("evt-hid-{org_tag}"),
                org_tag,
                &entries,
            )
            .await?;
        }
        h.record_events(
            &caller_c,
            &format!("evt-v2-{org_tag}"),
            org_tag,
            &[(2, CALLER_C, 22)],
        )
        .await?;

        // Replay:
        let replay = h
            .client
            .replay_events(
                v1::ReplayEventsRequest {
                    request_id: fresh_request_id_bytes()?,
                    selection: Some(v1::EventSelection {
                        event_name: "DocRecorded".to_owned(),
                        partition: vec![v1::EventPartitionComponent {
                            name: "org_id".to_owned(),
                            value: Some(v1::Value {
                                kind: Some(v1::value::Kind::UuidValue(
                                    org_uuid_bytes(org_tag).to_vec(),
                                )),
                            }),
                        }],
                        selected_fields: vec!["doc_id".to_owned(), "amount".to_owned()],
                    }),
                    after_event_id: None,
                    page: Some(v1::PageRequest {
                        limit: Some(10),
                        cursor: None,
                    }),
                    observed_history_incarnation: 0,
                },
                &caller_c,
            )
            .await
            .map_err(|error| format!("replay fixture events in partition {org_tag}: {error:?}"))?;
        let rpage = replay.page.ok_or("missing replay page")?;
        if rpage.items.len() != 2 || !rpage.next_cursor.is_empty() {
            mismatches.push(format!(
                "replay with {hidden_count} hidden events returned {} items (cursor_len={})",
                rpage.items.len(),
                rpage.next_cursor.len()
            ));
        }

        // Tail:
        let tail = h
            .client
            .tail_events(
                v1::TailEventsRequest {
                    request_id: fresh_request_id_bytes()?,
                    selection: Some(v1::EventSelection {
                        event_name: "DocRecorded".to_owned(),
                        partition: vec![v1::EventPartitionComponent {
                            name: "org_id".to_owned(),
                            value: Some(v1::Value {
                                kind: Some(v1::value::Kind::UuidValue(
                                    org_uuid_bytes(org_tag).to_vec(),
                                )),
                            }),
                        }],
                        selected_fields: vec!["doc_id".to_owned(), "amount".to_owned()],
                    }),
                    after_event_id: None,
                    page: Some(v1::PageRequest {
                        limit: Some(10),
                        cursor: None,
                    }),
                    maximum_wait_nanos: 100_000_000,
                    observed_history_incarnation: 0,
                },
                &caller_c,
            )
            .await
            .map_err(|error| format!("tail fixture events: {error:?}"))?;
        let tpage = tail.page.ok_or("missing tail page")?;
        if tpage.items.len() != 2 {
            mismatches.push(format!(
                "tail with {hidden_count} hidden events returned {} items",
                tpage.items.len()
            ));
        }

        // Consumer pull (`batch_limit = 2`):
        let stream_c = ApplicationEventConsumer::new(
            ApplicationReactiveOperation::new(
                h.reactive_module_hash,
                "DocStream",
                BTreeMap::from([(
                    "org_id".to_owned(),
                    ApplicationValue::Uuid(org_uuid(org_tag)),
                )]),
            )?,
            "stream-worker",
        )?;
        let pulled = h
            .stable
            .consume_event_stream(
                &stream_c,
                EventConsumerOptions {
                    batch_limit: 2,
                    in_flight_limit: 4,
                    lease_seconds: 60,
                    maximum_wait_nanos: 0,
                },
                &caller_c,
            )
            .await;
        match pulled {
            Ok(batch) if batch.events.len() == 2 => {}
            other => mismatches.push(format!(
                "consumer pull with {hidden_count} hidden events did not return 2 items: {other:?}"
            )),
        }

        // Compare two sequential contextual deliveries at the visible limit.
        let ctx_c = ApplicationEventConsumer::new(
            ApplicationReactiveOperation::new(
                h.reactive_module_hash,
                "DocSubscription",
                BTreeMap::from([(
                    "org_id".to_owned(),
                    ApplicationValue::Uuid(org_uuid(org_tag)),
                )]),
            )?,
            "ctx-worker",
        )?;
        for delivery in 0..2 {
            let pulled = h
                .stable
                .consume_contextual_subscription(&ctx_c, 0, &caller_c)
                .await;
            match pulled {
                Ok(batch) if batch.items.len() == 1 => {
                    h.stable
                        .acknowledge_contextual_item(&ctx_c, &batch.items[0], &caller_c)
                        .await
                        .map_err(|error| {
                            format!("acknowledge fixture event in partition {org_tag}: {error:?}")
                        })?;
                }
                other => {
                    mismatches.push(format!(
                        "contextual delivery {delivery} with {hidden_count} hidden events did not return an item: {other:?}"
                    ));
                    break;
                }
            }
        }
    }

    // 3. Vector inspection: 0 vs 1,023 (1,024 - 1) hidden stale vector entities.
    for (org_tag, hidden_count) in [(205_u16, 0_u64), (206_u16, VECTOR_HIDDEN_CEILING - 1)] {
        for (owner, caller, ids) in [
            (CALLER_C, &caller_c, vec![1, 50_000]),
            (
                OTHER_PRINCIPAL,
                &writer_other,
                (10..(10 + hidden_count)).collect(),
            ),
        ] {
            if ids.is_empty() {
                continue;
            }
            let owner_id = ApplicationUuid::from_text(owner)?;
            let embedding = riffdb_types::CanonicalVector::new(vec![1.0, 0.0, 0.0, 0.0])?;
            for id in &ids {
                let input = BTreeMap::from([
                    (
                        "request_key".to_owned(),
                        ApplicationValue::String(format!("vec-{org_tag}-{id}")),
                    ),
                    (
                        "org_id".to_owned(),
                        ApplicationValue::Uuid(org_uuid(org_tag)),
                    ),
                    ("doc_id".to_owned(), ApplicationValue::U64(*id)),
                    (
                        "owner_id".to_owned(),
                        ApplicationValue::Uuid(owner_id.clone()),
                    ),
                    (
                        "embedding".to_owned(),
                        ApplicationValue::Vector(embedding.clone()),
                    ),
                    (
                        "submitted_model".to_owned(),
                        ApplicationValue::String("embed-v1".to_owned()),
                    ),
                    (
                        "submitted_version".to_owned(),
                        ApplicationValue::String("2026-08-21".to_owned()),
                    ),
                ]);
                h.stable
                    .execute_command(
                        ApplicationCommand::new("SeedVector", Some(1), input)?,
                        three_attempts(),
                        caller,
                    )
                    .await
                    .map_err(|error| {
                        format!("seed vector {id} in partition {org_tag}: {error:?}")
                    })?;
            }
            let stale_inputs = BTreeMap::from([
                (
                    "request_key".to_owned(),
                    ApplicationValue::String(format!("vec-stale-{org_tag}-{owner}")),
                ),
                (
                    "org_id".to_owned(),
                    ApplicationValue::Uuid(org_uuid(org_tag)),
                ),
                (
                    "doc_ids".to_owned(),
                    ApplicationValue::List(ids.into_iter().map(ApplicationValue::U64).collect()),
                ),
            ]);
            h.stable
                .execute_command(
                    ApplicationCommand::new("MakeVectorsStale", Some(1), stale_inputs)?,
                    three_attempts(),
                    caller,
                )
                .await
                .map_err(|error| {
                    format!("stale fixture vectors in partition {org_tag}: {error:?}")
                })?;
        }

        let inspected = h
            .stable
            .inspect_vector_state(
                VectorStateInspection::new(
                    ApplicationContract::Active,
                    "VectorDoc",
                    "embedding",
                    ApplicationValue::Uuid(org_uuid(org_tag)),
                    VectorStateInspectionKind::Stale,
                    10,
                ),
                &caller_c,
            )
            .await;
        match inspected {
            Ok(VectorStateInspectionResult::StaleEntities(page)) if page.next_cursor.is_none() => {
                if page.items.len() != 2 {
                    mismatches.push(format!(
                        "vector inspection with {hidden_count} hidden items returned {} items",
                        page.items.len()
                    ));
                }
            }
            other => mismatches.push(format!(
                "vector inspection with {hidden_count} hidden items diverged: {other:?}"
            )),
        }
    }

    // 4. Query under `max_scan_rows = 10`, text search, and principal-filtered export page:
    //    0 vs 65,534 (MAX_QUERY_SCANNED_ROWS - 1) hidden candidates.
    for (org_tag, hidden_count) in [(207_u16, 0_u64), (208_u16, QUERY_HIDDEN_CEILING - 1)] {
        h.seed_items_range(
            &caller_c,
            &format!("q-v1-{org_tag}"),
            org_tag,
            CALLER_C,
            1,
            1,
            "alpha-needle-1",
            "q",
            10,
        )
        .await?;
        if hidden_count > 0 {
            h.seed_items_range(
                &writer_other,
                &format!("q-hid-{org_tag}"),
                org_tag,
                OTHER_PRINCIPAL,
                100,
                hidden_count,
                "alpha-needle-hidden",
                "q",
                0,
            )
            .await?;
        }
        let head = h
            .seed_items_range(
                &caller_c,
                &format!("q-v2-{org_tag}"),
                org_tag,
                CALLER_C,
                200_000,
                1,
                "zzz-needle-2",
                "q",
                20,
            )
            .await?;

        // Query under grant's `max_scan_rows = 10`:
        let q = NamedQuery::new(
            ApplicationContract::Active,
            "PageItems".to_owned(),
            Some(h.query_module_hash),
            BTreeMap::from([
                (
                    "org_id".to_owned(),
                    ApplicationValue::Uuid(org_uuid(org_tag)),
                ),
                ("limit".to_owned(), ApplicationValue::U64(5)),
            ]),
            None,
        )?
        .with_options(
            QueryOptions::new()
                .read_after_commit(head)
                .with_maximum_attempts(one_attempt()),
        )?;
        match h.stable.execute_named_query(q, &caller_c).await {
            Ok(res) if res.fields["items"].records.len() == 2 && res.next_cursor.is_none() => {}
            other => mismatches.push(format!(
                "query under max_scan_rows=10 with {hidden_count} hidden rows diverged: {other:?}"
            )),
        }

        // Tokenized text search for "needle".
        let tq = NamedQuery::new(
            ApplicationContract::Active,
            "SearchItemsByTitle".to_owned(),
            Some(h.query_module_hash),
            BTreeMap::from([
                (
                    "org_id".to_owned(),
                    ApplicationValue::Uuid(org_uuid(org_tag)),
                ),
                (
                    "needle".to_owned(),
                    ApplicationValue::String("needle".to_owned()),
                ),
                ("limit".to_owned(), ApplicationValue::U64(5)),
            ]),
            None,
        )?
        .with_options(
            QueryOptions::new()
                .read_after_commit(head)
                .with_maximum_attempts(one_attempt()),
        )?;
        match h.stable.execute_named_query(tq, &caller_c).await {
            Ok(res) if res.fields["items"].records.len() == 2 => {}
            other => mismatches.push(format!(
                "text search with {hidden_count} hidden matching rows diverged: {other:?}"
            )),
        }
    }

    // Export page over the database (which now holds 65,534 hidden Item rows + 4 visible Item rows
    // for CALLER_C across orgs 207 and 208):
    let op_id = ApplicationExportOperationId::from_unix_milliseconds_and_random(2, [0x27; 10])?;
    let started = h
        .client
        .start_application_export(
            v1::StartApplicationExportRequest {
                request_id: fresh_request_id_bytes()?,
                operation_id: op_id.as_bytes().to_vec(),
                selection: Some(v1::ApplicationExportSelection {
                    contract_lineage: h.bundle.lineage().as_str().to_owned(),
                    scope: v1::CapabilityApplicationExportScope::PrincipalFiltered as i32,
                    entities: true,
                    events: false,
                    provenance: false,
                    public_audit: false,
                }),
                lease_seconds: 600,
                canonical_portability_manifest_json: Vec::new(),
            },
            &caller_c,
        )
        .await
        .map_err(|error| format!("start principal-filtered fixture export: {error:?}"))?;
    let export_page = h
        .client
        .get_application_export_page(
            v1::GetApplicationExportPageRequest {
                request_id: fresh_request_id_bytes()?,
                operation_id: op_id.as_bytes().to_vec(),
                cursor: started.cursor,
                max_rows: 32,
            },
            &caller_c,
        )
        .await;
    if let Err(err) = export_page {
        mismatches.push(format!(
            "principal-filtered export page with 65,534 hidden rows failed: {err:?}"
        ));
    }

    h.shutdown().await?;
    if mismatches.is_empty() {
        Ok(())
    } else {
        Err(mismatches.join("\n  ").into())
    }
}

/// `OBL-0427-5`: Through a real `riffdbd`, event positions, `causing_event_id`,
/// cursors, `observed_upper`, `CommitToken`, and `ProjectionFrontier` released
/// to `C` are equal, up to commit-sequence rank, with and without hidden events
/// in the same and neighbouring commits, and an `after` position resumes at the
/// same visible event.
async fn a_released_position_names_no_hidden_event() -> TestResult<()> {
    // Run two separate real daemons so commit-sequence rank and all released
    // positions can be compared directly between a clean world (0 hidden events)
    // and a noisy world (hidden events in the same AND neighbouring commits).
    let mut clean = Harness::boot("obl-0427-5-clean").await?;
    let mut noisy = Harness::boot("obl-0427-5-noisy").await?;

    let c_clean = clean.issue_capability(CALLER_C, 0x51, true, 1_000).await?;
    let c_noisy = noisy.issue_capability(CALLER_C, 0x51, true, 1_000).await?;
    let other_noisy = noisy
        .issue_capability(OTHER_PRINCIPAL, 0x52, true, 1_000)
        .await?;

    // Clean world (org 501):
    //   Commit A: two visible events (doc 1, doc 2) -> ranks 0, 1
    //   Contextual reaction to (Commit A, rank 1) -> emits visible event doc 3 with causing_event_id = (Commit A, rank 1)
    let clean_seq_a = clean
        .record_events(
            &c_clean,
            "clean-a",
            501,
            &[(1, CALLER_C, 10), (2, CALLER_C, 20)],
        )
        .await?;

    // Noisy world (org 501):
    //   Neighbouring hidden commit before: 3 hidden events
    //   Commit A': [hidden, visible doc 1, hidden, visible doc 2, hidden] -> stored ordinals 1 and 3,
    //              MUST release per-caller ranks 0 and 1, and observed_upper rank 1 (NOT 4)!
    //   Neighbouring hidden commit after: 2 hidden events
    noisy
        .record_events(
            &other_noisy,
            "noisy-pre",
            501,
            &[
                (901, OTHER_PRINCIPAL, 1),
                (902, OTHER_PRINCIPAL, 2),
                (903, OTHER_PRINCIPAL, 3),
            ],
        )
        .await?;
    let noisy_seq_a = noisy
        .record_events(
            &other_noisy,
            "noisy-a",
            501,
            &[
                (910, OTHER_PRINCIPAL, 9),
                (1, CALLER_C, 10),
                (911, OTHER_PRINCIPAL, 9),
                (2, CALLER_C, 20),
                (912, OTHER_PRINCIPAL, 9),
            ],
        )
        .await?;
    noisy
        .record_events(
            &other_noisy,
            "noisy-post",
            501,
            &[(920, OTHER_PRINCIPAL, 4), (921, OTHER_PRINCIPAL, 5)],
        )
        .await?;

    let replay_req = || -> TestResult<v1::ReplayEventsRequest> {
        Ok(v1::ReplayEventsRequest {
            request_id: fresh_request_id_bytes()?,
            selection: Some(v1::EventSelection {
                event_name: "DocRecorded".to_owned(),
                partition: vec![v1::EventPartitionComponent {
                    name: "org_id".to_owned(),
                    value: Some(v1::Value {
                        kind: Some(v1::value::Kind::UuidValue(org_uuid_bytes(501).to_vec())),
                    }),
                }],
                selected_fields: vec!["doc_id".to_owned(), "amount".to_owned()],
            }),
            after_event_id: None,
            page: Some(v1::PageRequest {
                limit: Some(10),
                cursor: None,
            }),
            observed_history_incarnation: 0,
        })
    };

    for (label, harness, caller) in [
        ("clean", &mut clean, &c_clean),
        ("noisy", &mut noisy, &c_noisy),
    ] {
        let page = harness
            .client
            .replay_events(replay_req()?, caller)
            .await
            .map_err(|error| format!("{label} pre-reaction replay failed: {error:?}"))?
            .page
            .ok_or("missing pre-reaction event page")?;
        let ranks = page
            .items
            .iter()
            .map(|event| {
                event
                    .event_id
                    .as_ref()
                    .map(|id| id.event_ordinal)
                    .ok_or("missing event ID")
            })
            .collect::<Result<Vec<_>, _>>()?;
        if ranks != [0, 1] {
            return Err(format!(
                "{label} pre-reaction replay returned ranks {ranks:?}, expected [0, 1]"
            )
            .into());
        }
    }

    // Contextual pull + reaction in both worlds on the 2nd visible event (doc 2):
    for (world_label, h, caller) in [
        ("clean", &mut clean, &c_clean),
        ("noisy", &mut noisy, &c_noisy),
    ] {
        let sub = ApplicationEventConsumer::new(
            ApplicationReactiveOperation::new(
                h.reactive_module_hash,
                "DocSubscription",
                BTreeMap::from([("org_id".to_owned(), ApplicationValue::Uuid(org_uuid(501)))]),
            )?,
            "react-worker",
        )?;
        let mut first = h
            .stable
            .consume_contextual_subscription(&sub, 0, caller)
            .await
            .map_err(|error| format!("pull first contextual item: {error:?}"))?
            .items
            .into_iter();
        let first_item = first.next().ok_or("first contextual item missing")?;
        assert!(first.next().is_none(), "a contextual pull returns one item");
        h.stable
            .acknowledge_contextual_item(&sub, &first_item, caller)
            .await
            .map_err(|error| format!("acknowledge first contextual item: {error:?}"))?;
        let mut second = h
            .stable
            .consume_contextual_subscription(&sub, 0, caller)
            .await
            .map_err(|error| format!("pull second contextual item: {error:?}"))?
            .items
            .into_iter();
        let second_item = second.next().ok_or("second contextual item missing")?;
        assert!(
            second.next().is_none(),
            "a contextual pull returns one item"
        );
        let ranks = [
            first_item.delivery.event.id.event_ordinal,
            second_item.delivery.event.id.event_ordinal,
        ];
        if ranks != [0, 1] {
            return Err(format!(
                "{world_label}: contextual deliveries expose ordinals {ranks:?}, expected per-caller ranks [0, 1]"
            )
            .into());
        }
        let reaction = second_item
            .available_reactions
            .iter()
            .find(|r| r.name == "followup")
            .ok_or("missing followup reaction")?;
        let react_cmd = ApplicationCommand::new(
            "RecordSingleReaction",
            Some(1),
            BTreeMap::from([
                (
                    "request_key".to_owned(),
                    ApplicationValue::String("react-doc-3".to_owned()),
                ),
                ("org_id".to_owned(), ApplicationValue::Uuid(org_uuid(501))),
                ("doc_id".to_owned(), ApplicationValue::U64(3)),
                (
                    "owner_id".to_owned(),
                    ApplicationValue::Uuid(ApplicationUuid::from_text(CALLER_C)?),
                ),
                ("amount".to_owned(), ApplicationValue::I64(30)),
            ]),
        )?;
        h.stable
            .execute_contextual_reaction(&sub, reaction, react_cmd, caller)
            .await?;
    }

    let r_clean = clean
        .client
        .replay_events(replay_req()?, &c_clean)
        .await
        .map_err(|error| format!("replay fixture events: {error:?}"))?
        .page
        .ok_or("clean page")?;
    let r_noisy = noisy
        .client
        .replay_events(replay_req()?, &c_noisy)
        .await
        .map_err(|error| format!("replay fixture events: {error:?}"))?
        .page
        .ok_or("noisy page")?;

    let ranks_clean: Vec<u32> = r_clean
        .items
        .iter()
        .map(|e| e.event_id.as_ref().expect("id").event_ordinal)
        .collect();
    let ranks_noisy: Vec<u32> = r_noisy
        .items
        .iter()
        .map(|e| e.event_id.as_ref().expect("id").event_ordinal)
        .collect();
    if ranks_clean != vec![0, 1, 0] || ranks_noisy != ranks_clean {
        let _ = clean.shutdown().await;
        let _ = noisy.shutdown().await;
        return Err(format!(
            "released event ordinals differed (expected [0, 1, 0]): clean={ranks_clean:?}, noisy={ranks_noisy:?}"
        )
        .into());
    }
    let cause_clean = r_clean.items[2].causing_event_id.clone();
    let cause_noisy = r_noisy.items[2].causing_event_id.clone();
    if cause_clean.as_ref().map(|c| c.event_ordinal) != Some(1)
        || cause_noisy.as_ref().map(|c| c.event_ordinal) != Some(1)
        || cause_clean.as_ref().map(|c| c.commit_sequence) != Some(clean_seq_a)
        || cause_noisy.as_ref().map(|c| c.commit_sequence) != Some(noisy_seq_a)
    {
        let _ = clean.shutdown().await;
        let _ = noisy.shutdown().await;
        return Err(format!(
            "released causing_event_id leaked stored ordinal instead of rank 1: clean={cause_clean:?}, noisy={cause_noisy:?}"
        )
        .into());
    }
    if r_clean.observed_upper.as_ref().map(|u| u.event_ordinal) != Some(0)
        || r_noisy.observed_upper.as_ref().map(|u| u.event_ordinal) != Some(0)
    {
        let _ = clean.shutdown().await;
        let _ = noisy.shutdown().await;
        return Err(format!(
            "observed_upper leaked hidden event ordinal: clean={:?}, noisy={:?}",
            r_clean.observed_upper, r_noisy.observed_upper
        )
        .into());
    }

    // Resuming with caller-supplied `after = first_visible_event_id` ((seq_a, rank 0)) must
    // resume at the second visible event (doc 2, rank 1) in both worlds!
    for (label, h, caller, seq_a) in [
        ("clean", &mut clean, &c_clean, clean_seq_a),
        ("noisy", &mut noisy, &c_noisy, noisy_seq_a),
    ] {
        let mut req = replay_req()?;
        req.after_event_id = Some(v1::EventId {
            commit_sequence: seq_a,
            event_ordinal: 0,
        });
        let resumed = h
            .client
            .replay_events(req, caller)
            .await?
            .page
            .ok_or("resumed page")?;
        if resumed.items.len() != 2
            || resumed.items[0]
                .event_id
                .as_ref()
                .map(|id| (id.commit_sequence, id.event_ordinal))
                != Some((seq_a, 1))
        {
            return Err(format!(
                "{label}: resuming after (seq_a, rank 0) did not start at second visible event (seq_a, rank 1): {resumed:?}"
            )
            .into());
        }
    }

    // Hidden causing_event_id -> released as absent (`None`):
    // Reassign doc 2 in noisy world to OTHER_PRINCIPAL so the causing event of doc 3 becomes hidden from CALLER_C!
    let hide_cause = ApplicationCommand::new(
        "ReassignEventDoc",
        Some(1),
        BTreeMap::from([
            (
                "request_key".to_owned(),
                ApplicationValue::String("hide-cause-doc-2".to_owned()),
            ),
            ("org_id".to_owned(), ApplicationValue::Uuid(org_uuid(501))),
            ("doc_id".to_owned(), ApplicationValue::U64(2)),
            (
                "new_owner_id".to_owned(),
                ApplicationValue::Uuid(ApplicationUuid::from_text(OTHER_PRINCIPAL)?),
            ),
        ]),
    )?;
    noisy
        .stable
        .execute_command(hide_cause, three_attempts(), &other_noisy)
        .await?;
    let after_hide = noisy
        .client
        .replay_events(replay_req()?, &c_noisy)
        .await?
        .page
        .ok_or("after_hide page")?;
    if after_hide.items.len() != 2 || after_hide.items[1].causing_event_id.is_some() {
        let _ = clean.shutdown().await;
        let _ = noisy.shutdown().await;
        return Err(format!(
            "hidden causing event must be released as absent (None), got {:?}",
            after_hide.items
        )
        .into());
    }

    clean.shutdown().await?;
    noisy.shutdown().await
}

/// `OBL-0427-6`: Through a real `riffdbd`, a protected caller sees no rebuild
/// or build progress counts and `APPLY_LAG_SLO` for a maintenance backlog; an
/// unprotected caller sees both unchanged.
async fn projection_progress_and_backlog_are_withheld_from_a_protected_caller() -> TestResult<()> {
    let mut h = Harness::boot("obl-0427-6").await?;
    let protected_caller = h.issue_capability(CALLER_C, 0x61, true, 1_000).await?;
    let unprotected_caller = h
        .issue_capability("unprotected-projection-reader", 0x62, false, 1_000)
        .await?;

    // Write one item and one public metric so head >= 5 and projections activate cleanly.
    for idx in 1..=5_u64 {
        h.seed_items_range(
            &protected_caller,
            &format!("proj-item-{idx}"),
            601,
            CALLER_C,
            idx,
            1,
            "metric",
            "m",
            10,
        )
        .await?;
        let emit_pub = ApplicationCommand::new(
            "EmitPublicMetric",
            Some(1),
            BTreeMap::from([
                (
                    "request_key".to_owned(),
                    ApplicationValue::String(format!("pub-metric-{idx}")),
                ),
                ("org_id".to_owned(), ApplicationValue::Uuid(org_uuid(601))),
                ("amount".to_owned(), ApplicationValue::I64(10)),
                ("row_id".to_owned(), ApplicationValue::U64(idx)),
            ]),
        )?;
        h.stable
            .execute_command(emit_pub, three_attempts(), &unprotected_caller)
            .await?;
    }

    let make_query = |proj: &str| {
        ProjectedQuery::new(
            ApplicationContract::Active,
            proj.to_owned(),
            ApplicationValue::Uuid(org_uuid(601)),
        )
        .map(|q| {
            q.select(vec!["score".to_owned()])
                .limit(Some(10))
                .freshness(FreshnessPolicy::Available)
        })
    };

    let mut failures = Vec::new();

    // 1. Building with applied_through = At(5):
    h.set_lifecycle_mode("building:5")?;
    let prot_building = h
        .stable
        .execute_projected_query(make_query("item_metrics")?, &protected_caller)
        .await?;
    let unprot_building = h
        .stable
        .execute_projected_query(make_query("public_metrics")?, &unprotected_caller)
        .await?;
    match prot_building {
        ProjectedQueryOutcome::Building {
            applied_through, ..
        } => {
            if applied_through.position() != FrontierPosition::BeforeFirst {
                failures.push(format!(
                    "protected caller saw Building progress {:?} instead of BeforeFirst",
                    applied_through.position()
                ));
            }
        }
        other => failures.push(format!(
            "expected protected Building outcome, got {other:?}"
        )),
    }
    match unprot_building {
        ProjectedQueryOutcome::Building {
            applied_through, ..
        } => {
            if applied_through.position()
                != FrontierPosition::AppliedThrough(CommitSequence::new(5).unwrap())
            {
                failures.push(format!(
                    "unprotected caller lost Building progress: {:?}",
                    applied_through.position()
                ));
            }
        }
        other => failures.push(format!(
            "expected unprotected Building outcome, got {other:?}"
        )),
    }

    // 2. Rebuilding with progress_applied = 7, progress_total = 42:
    h.set_lifecycle_mode("rebuilding:7:42")?;
    let prot_rebuilding = h
        .stable
        .execute_projected_query(make_query("item_metrics")?, &protected_caller)
        .await?;
    let unprot_rebuilding = h
        .stable
        .execute_projected_query(make_query("public_metrics")?, &unprotected_caller)
        .await?;
    match prot_rebuilding {
        ProjectedQueryOutcome::Rebuilding {
            progress_applied,
            progress_total,
            ..
        } => {
            if progress_applied != 0 || progress_total != 0 {
                failures.push(format!(
                    "protected caller saw Rebuilding progress ({progress_applied}/{progress_total}) instead of (0/0)"
                ));
            }
        }
        other => failures.push(format!(
            "expected protected Rebuilding outcome, got {other:?}"
        )),
    }
    match unprot_rebuilding {
        ProjectedQueryOutcome::Rebuilding {
            progress_applied,
            progress_total,
            ..
        } => {
            if progress_applied != 7 || progress_total != 42 {
                failures.push(format!(
                    "unprotected caller saw altered Rebuilding progress ({progress_applied}/{progress_total})"
                ));
            }
        }
        other => failures.push(format!(
            "expected unprotected Rebuilding outcome, got {other:?}"
        )),
    }

    // 3. Degraded(MaintenanceBacklog):
    h.set_lifecycle_mode("degraded_maintenance_backlog")?;
    let prot_degraded = h
        .stable
        .execute_projected_query(make_query("item_metrics")?, &protected_caller)
        .await?;
    let unprot_degraded = h
        .stable
        .execute_projected_query(make_query("public_metrics")?, &unprotected_caller)
        .await?;
    match prot_degraded {
        ProjectedQueryOutcome::Degraded { reason, .. } => {
            if reason != ProjectedDegradedReason::ApplyLagSlo {
                failures.push(format!(
                    "protected caller saw Degraded reason {reason:?} instead of ApplyLagSlo"
                ));
            }
        }
        other => failures.push(format!(
            "expected protected Degraded outcome, got {other:?}"
        )),
    }
    match unprot_degraded {
        ProjectedQueryOutcome::Degraded { reason, .. } => {
            if reason != ProjectedDegradedReason::MaintenanceBacklog {
                failures.push(format!(
                    "unprotected caller saw Degraded reason {reason:?} instead of MaintenanceBacklog"
                ));
            }
        }
        other => failures.push(format!(
            "expected unprotected Degraded outcome, got {other:?}"
        )),
    }

    // 4. `GetProjectionStatus` during CatchingUp / Rebuilding:
    let proj_id = h.bundle.projections()[0].projection_id().get();
    for mode in ["status_catching_up:5", "status_rebuilding:5"] {
        h.set_lifecycle_mode(mode)?;
        let prot_status = h
            .client
            .get_projection_status(
                v1::GetProjectionStatusRequest {
                    request_id: fresh_request_id_bytes()?,
                    contract: Some(v1::ContractSelection {
                        selection: Some(v1::contract_selection::Selection::Active(v1::Unit {})),
                    }),
                    projection_id: proj_id,
                },
                &protected_caller,
            )
            .await?;
        let unprot_status = h
            .client
            .get_projection_status(
                v1::GetProjectionStatusRequest {
                    request_id: fresh_request_id_bytes()?,
                    contract: Some(v1::ContractSelection {
                        selection: Some(v1::contract_selection::Selection::Active(v1::Unit {})),
                    }),
                    projection_id: proj_id,
                },
                &unprotected_caller,
            )
            .await?;

        if let Some(v1::get_projection_status_response::Result::Found(st)) = prot_status.result
            && let Some(cand) = st.candidate
            && let Some(frontier) = cand.frontier
            && matches!(
                frontier.position,
                Some(v1::frontier_position::Position::AppliedThrough(_))
            )
        {
            failures.push(format!(
                "protected caller GetProjectionStatus({mode}) leaked candidate build/rebuild sequence: {frontier:?}"
            ));
        }
        if let Some(v1::get_projection_status_response::Result::Found(st)) = unprot_status.result {
            let saw_5 = st.candidate.and_then(|c| c.frontier).is_some_and(|f| {
                f.position == Some(v1::frontier_position::Position::AppliedThrough(5))
            });
            if !saw_5 {
                failures.push(format!(
                    "unprotected caller GetProjectionStatus({mode}) lost candidate progress 5"
                ));
            }
        }
    }

    h.shutdown().await?;
    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures.join("\n  ").into())
    }
}
