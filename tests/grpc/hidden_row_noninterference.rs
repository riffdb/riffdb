// req: RAP-004, RAP-006, RAP-007, RAP-008, RAP-011, RAP-013
#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Real-daemon gRPC proofs for `ADR-0427` (`OBL-0427-1`, `OBL-0427-2`,
//! `OBL-0427-5`, `OBL-0427-6`) under production durability
//! (`CoordinatorDurability::Group`).

use std::collections::BTreeMap;
use std::error::Error;
use std::fmt::Write as _;
use std::fs;
use std::net::{Ipv4Addr, SocketAddr};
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

#[path = "hidden_row_noninterference_regressions.rs"]
mod regressions;
#[path = "hidden_row_noninterference/row_policy_defects.rs"]
mod row_policy_defects;
#[path = "hidden_row_noninterference/snapshot_ownership_isolation.rs"]
mod snapshot_ownership_isolation;
#[path = "hidden_row_noninterference/storage_corruption_readiness.rs"]
mod storage_corruption_readiness;
#[path = "hidden_row_noninterference/tokenized_rebuild_budget.rs"]
mod tokenized_rebuild_budget;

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

  entity SeedItemTag {
    key (tag: string<16>)
    field viewer_id: uuid
  }
  aggregate SeedItemTagInput {
    root SeedItemTag
    partition_by tag
    conflict_key (tag)
  }

  entity SeedItemNote {
    key (note_id: u64)
    field row_id: u64
    field viewer_id: uuid
  }
  aggregate SeedItemNoteInput {
    root SeedItemNote
    partition_by note_id
    conflict_key (note_id)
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

  entity ItemTag {
    key (org_id: uuid, tag: string<16>)
    field viewer_id: uuid
  }

  aggregate ItemTags {
    root ItemTag
    partition_by org_id
    conflict_key (org_id)
  }

  row policy ItemTagAccess on ItemTag {
    allow read when viewer_id == principal.id
    allow create when true
  }

  entity ItemNote {
    key (org_id: uuid, row_id: u64, note_id: u64)
    field viewer_id: uuid
    index by_item (org_id, row_id, note_id)
  }

  aggregate ItemNotes {
    root ItemNote
    partition_by org_id
    conflict_key (org_id)
  }

  row policy ItemNoteAccess on ItemNote {
    allow read when viewer_id == principal.id
    allow create when true
  }

  entity TextPayloadDoc {
    key (org_id: uuid, row_id: u64)
    field owner_id: uuid
    field title: string<64>
    field unrelated_payload: string<65536>
    index by_row (org_id, row_id)
    text_index search_payload_docs(
      (title weight 1), analyzer standard_v1,
      staleness_slo 60, replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000, result boolean_v1,
      max_terms 8, max_candidates 65535, max_results 50
    )
  }

  aggregate TextPayloadDocs {
    root TextPayloadDoc
    child TextPayloadGrant
    partition_by org_id
    conflict_key (org_id)
  }

  entity TextPayloadGrant {
    key (org_id: uuid, row_id: u64, grant_id: u64)
    field payload: string<65536>
    index by_row (org_id, row_id) cover (payload)
  }


  row policy TextPayloadDocAccess on TextPayloadDoc {
    allow read when owner_id == principal.id || exists TextPayloadGrant.by_row(org_id, row_id)
    allow create when true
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
    delete_policy no_inbound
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
    allow delete when true
  }

  event DocRecorded {
    partition_by (org_id)
    policy_anchor current EventDoc(org_id: org_id, doc_id: doc_id)
    org_id: uuid
    doc_id: u64
    amount: i64
  }

  event OtherDocRecorded {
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

  bulk command SeedItemTags {
    input request_key: string<128>
    input org_id: uuid
    input tags: list<SeedItemTag, 1..64>
    idempotency_key request_key
    for entry in tags {
      create ItemTag(org_id, entry.tag) as stored else Exists {}
      set stored.viewer_id = entry.viewer_id
    }
    return Seeded {}
  }

  bulk command SeedItemNotes {
    input request_key: string<128>
    input org_id: uuid
    input notes: list<SeedItemNote, 1..1024> aggregate_bytes <= 1048576
    idempotency_key request_key
    for entry in notes {
      create ItemNote(org_id, entry.row_id, entry.note_id) as stored else Exists {}
      set stored.viewer_id = entry.viewer_id
    }
    return Seeded {}
  }

  bulk command SeedTextPayloadItems {
    input request_key: string<128>
    input org_id: uuid
    input owner_id: uuid
    input payload: string<65536>
    input title: string<64>
    input row_ids: list<u64, 1..8>
    idempotency_key request_key
    for row_id in row_ids {
      create TextPayloadDoc(org_id, row_id) as item else Exists {}
      set item.owner_id = owner_id
      set item.title = title
      set item.unrelated_payload = payload
    }
    return SeededPayloadItems {}
  }

  bulk command SeedItemsCompact {
    input request_key: string<128>
    input org_id: uuid
    input owner_id: uuid
    input title: string<64>
    input row_ids: list<u64, 1..1024>
    idempotency_key request_key
    for row_id in row_ids {
      create Item(org_id, row_id) as item else Exists {}
      set item.owner_id = owner_id
      set item.title = title
      set item.tag = "a"
      set item.score = 1
    }
    return SeededItemsCompact {}
  }

  command SeedTextPayloadGrant {
    input request_key: string<128>
    input org_id: uuid
    input payload: string<65536>
    input row_id: u64
    input grant_id: u64
    idempotency_key request_key
    create TextPayloadGrant(org_id, row_id, grant_id) as grant else Exists {}
    set grant.payload = payload
    return SeededPayloadGrant {}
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

  bulk command SeedHydrationDocs {
    input request_key: string<128>
    input org_id: uuid
    input entries: list<SeedEventItem, 1..1024> aggregate_bytes <= 1048576
    idempotency_key request_key
    for entry in entries {
      create EventDoc(org_id, entry.doc_id) as doc else Exists {}
      set doc.owner_id = entry.owner_id
      set doc.amount = entry.amount
    }
    return SeededDocs {}
  }

  command DeleteEventDoc {
    input request_key: string<128>
    input org_id: uuid
    input doc_id: u64
    idempotency_key request_key
    delete EventDoc(org_id, doc_id) as doc else DocMissing {}
    return DocDeleted {}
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

  bulk command RecordMixedAckBatch {
    input request_key: string<128>
    input org_id: uuid
    input hidden: list<SeedEventItem, 1..1024> aggregate_bytes <= 1048576
    input visible_doc_id: u64
    input visible_owner_id: uuid
    idempotency_key request_key
    create EventDoc(org_id, visible_doc_id) as visible_doc else Exists {}
    for entry in hidden {
      create EventDoc(org_id, entry.doc_id) as hidden_doc else Exists {}
      set hidden_doc.owner_id = entry.owner_id
      set hidden_doc.amount = entry.amount
      emit OtherDocRecorded {
        org_id: org_id,
        doc_id: entry.doc_id,
        amount: entry.amount,
      }
    }
    set visible_doc.owner_id = visible_owner_id
    set visible_doc.amount = 0
    emit DocRecorded {
      org_id: org_id,
      doc_id: visible_doc_id,
      amount: 0,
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

const QUERY_PAGE_ITEMS_WITH_TAGS: &str = r#"
query PageItemsWithTags(
    $org_id: Item.org_id,
    $limit: Limit<50>,
    $after: Cursor?,
) {
    many items from Item
        where org_id == $org_id
        order by row_id asc
        take $limit after $after

    many tags from ItemTag
        where org_id == $org_id && tag in distinct(items.tag)
        take 50

    return Found {
        items: items {
            row_id
        }
        tags: tags {
            tag
        }
    }
    outcomes Found
}
"#;

const QUERY_PAGE_ITEMS_WITH_NOTES: &str = r#"
query PageItemsWithNotes(
    $org_id: Item.org_id,
    $limit: Limit<50>,
    $after: Cursor?,
) {
    many items from Item
        where org_id == $org_id
        order by row_id asc
        take $limit after $after

    many notes from ItemNote
        for each item in items
        where org_id == $org_id && row_id == item.row_id
        order by note_id asc
        take 4 per item

    return Found {
        items: items {
            row_id
            notes: notes {
                note_id
            }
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

const QUERY_SEARCH_PAYLOAD_DOCS: &str = r#"
query SearchPayloadDocs($org_id: TextPayloadDoc.org_id, $needle: TextPayloadDoc.title, $limit: Limit<10>) {
    many items from TextPayloadDoc
        where org_id == $org_id
        matching(search_payload_docs, conjunction, $needle)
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

const QUERY_HYDRATE_EVENT_POINT: &str = r#"
query HydrateEventPoint($org_id: EventDoc.org_id) {
    one doc from EventDoc
        where org_id == $org_id && doc_id == 0
        else NotFound

    return Found {
        doc: doc { doc_id }
    }
    outcomes Found | NotFound
}
"#;

const EVENT_GRANT_SOURCE: &str = r#"
  entity EventDocGrant {
    key (org_id: uuid, doc_id: u64, grant_id: u64)
    index by_doc (org_id, doc_id)
  }
  bulk command SeedEventDocGrants {
    input request_key: string<128>
    input org_id: uuid
    input doc_id: u64
    input grant_ids: list<u64, 1..32>
    idempotency_key request_key
    for grant_id in grant_ids {
      create EventDocGrant(org_id, doc_id, grant_id) as stored else Exists {}
    }
    return GrantsSeeded {}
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
  subscription TwoHydrationScans($org_id: EventDoc.org_id) {
    stream DocStream(org_id = $org_id);
    hydrate first query HydrateEventDocs(org_id = $org_id);
    hydrate second query HydrateEventDocs(org_id = $org_id);
    limits { batch 1; in_flight 8; lease_seconds 60; }
  }
  subscription HydrationScansAndPoint($org_id: EventDoc.org_id) {
    stream DocStream(org_id = $org_id);
    hydrate first query HydrateEventDocs(org_id = $org_id);
    hydrate second query HydrateEventDocs(org_id = $org_id);
    hydrate point query HydrateEventPoint(org_id = $org_id);
    limits { batch 1; in_flight 8; lease_seconds 60; }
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
        regressions::install_child_commit_notification_probe();
        regressions::install_child_protected_lease_probe();
        // The defect control owns the contextual-hydration probe in its own boot.
        match row_policy_defects::install_child_row_policy_defect_control() {
            Ok(true) => {}
            Ok(false) => regressions::install_child_contextual_preparation_probe(),
            Err(error) => {
                eprintln!("row-policy defect control: {error}");
                return ExitCode::FAILURE;
            }
        }
        let _fixture_provider_work =
            match snapshot_ownership_isolation::install_child_wp1035_probes() {
                Ok(Some(work)) => work,
                Ok(None) => match tokenized_rebuild_budget::install_child_wp1033_probes() {
                    Ok(Some(work)) => work,
                    Ok(None) => match regressions::reserve_fixture_provider_work() {
                        Ok(work) => work,
                        Err(error) => {
                            eprintln!("fixture provider work: {error}");
                            return ExitCode::FAILURE;
                        }
                    },
                    Err(error) => {
                        eprintln!("wp1033 probes: {error}");
                        return ExitCode::FAILURE;
                    }
                },
                Err(error) => {
                    eprintln!("wp1035 probes: {error}");
                    return ExitCode::FAILURE;
                }
            };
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

const PROOFS: [&str; 37] = [
    "a_protected_query_past_the_hidden_work_ceiling_answers_bounded_progress",
    "hidden_candidates_charge_no_visible_bound",
    "protected_event_pulls_charge_hidden_and_visible_work_separately",
    "contextual_hydration_has_one_hidden_work_allowance",
    "contextual_hydration_only_materializes_admitted_rows",
    "a_catalog_change_during_hydration_does_not_restart_its_hidden_allowance",
    "a_hydrated_lease_refuses_only_commits_inside_its_read_set",
    "a_cursor_page_cut_by_dependent_hidden_work_resumes_at_its_root_row",
    "contextual_preparation_cannot_outlive_its_rank_view",
    "an_expired_hydrated_lease_does_not_spend_an_attempt",
    "a_new_protected_reaction_cannot_use_a_retired_trigger_bundle",
    "ordinary_commit_wakeups_do_not_report_hidden_progress",
    "protected_text_rebuild_ignores_hidden_payload_size",
    "protected_text_rebuild_ignores_hidden_uncheckpointed_write_volume",
    "idle_provider_slot_releases_uncheckpointed_overlay_after_selection",
    "protected_text_relationship_ignores_unrelated_cover",
    "tokenized_over_budget_partition_answers_query_unavailable_in_bounded_attempts",
    "tokenized_transient_budget_pressure_completes_after_release",
    "protected_text_visible_cutoff_stops_at_exact_boundary",
    "protected_text_relationship_transient_budget_contention_repro",
    "contextual_reaction_persists_the_commit_time_cause_rank",
    "principal_filtered_export_resumes_at_the_hidden_ceiling",
    "principal_filtered_event_export_releases_visible_ranks",
    "principal_filtered_event_export_charges_hidden_candidates_only",
    "principal_filtered_provenance_export_charges_hidden_candidates_only",
    "protected_consumer_resumes_after_hidden_ceiling_with_visible_items",
    "protected_consumer_full_batch_does_not_skip_unleased_events",
    "protected_consumer_acknowledgement_shares_rank_and_prefix_work",
    "a_hidden_commit_does_not_emit_a_live_checkpoint",
    "indexed_selection_ceiling_names_the_hidden_work_resource",
    "a_protected_consumer_seeks_after_a_visible_rank",
    "a_released_position_names_no_hidden_event",
    "protected_replay_resumes_a_causal_rank_at_the_hidden_ceiling",
    "protected_projected_admission_bounds_hidden_and_visible_rows_independently",
    "projection_progress_and_backlog_are_withheld_from_a_protected_caller",
    "a_row_policy_defect_answers_its_request_and_keeps_the_database_ready",
    "only_authoritative_storage_corruption_fails_readiness",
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

    if should_run(filter, "contextual_hydration_has_one_hidden_work_allowance") {
        executed += 1;
        if let Err(err) = regressions::contextual_hydration_has_one_hidden_work_allowance().await {
            failures.push(format!("contextual hydration hidden allowance: {err}"));
        }
    }

    if should_run(
        filter,
        "contextual_hydration_only_materializes_admitted_rows",
    ) {
        executed += 1;
        if let Err(err) = regressions::contextual_hydration_only_materializes_admitted_rows().await
        {
            failures.push(format!("contextual hydration materialization: {err}"));
        }
    }

    if should_run(
        filter,
        "a_catalog_change_during_hydration_does_not_restart_its_hidden_allowance",
    ) {
        executed += 1;
        if let Err(err) =
            regressions::a_catalog_change_during_hydration_does_not_restart_its_hidden_allowance()
                .await
        {
            failures.push(format!("hydration catalog retry: {err}"));
        }
    }

    if should_run(
        filter,
        "a_hydrated_lease_refuses_only_commits_inside_its_read_set",
    ) {
        executed += 1;
        if let Err(err) =
            regressions::a_hydrated_lease_refuses_only_commits_inside_its_read_set().await
        {
            failures.push(format!("hydrated lease read set: {err}"));
        }
    }

    if should_run(
        filter,
        "a_cursor_page_cut_by_dependent_hidden_work_resumes_at_its_root_row",
    ) {
        executed += 1;
        if let Err(err) =
            regressions::a_cursor_page_cut_by_dependent_hidden_work_resumes_at_its_root_row().await
        {
            failures.push(format!(
                "OBL-0427-7 (a_cursor_page_cut_by_dependent_hidden_work_resumes_at_its_root_row): {err}"
            ));
        }
    }

    if should_run(
        filter,
        "ordinary_commit_wakeups_do_not_report_hidden_progress",
    ) {
        executed += 1;
        if let Err(err) = regressions::ordinary_commit_wakeups_do_not_report_hidden_progress().await
        {
            failures.push(format!("empty route wakeups: {err}"));
        }
    }

    if should_run(filter, "protected_text_rebuild_ignores_hidden_payload_size") {
        executed += 1;
        if let Err(err) = regressions::protected_text_rebuild_ignores_hidden_payload_size().await {
            failures.push(format!("protected text rebuild: {err}"));
        }
    }
    if should_run(
        filter,
        "protected_text_rebuild_ignores_hidden_uncheckpointed_write_volume",
    ) {
        executed += 1;
        if let Err(err) =
            snapshot_ownership_isolation::protected_text_rebuild_ignores_hidden_uncheckpointed_write_volume()
                .await
        {
            failures.push(format!(
                "WP-1035 hidden uncheckpointed write volume: {err}"
            ));
        }
    }
    if should_run(
        filter,
        "idle_provider_slot_releases_uncheckpointed_overlay_after_selection",
    ) {
        executed += 1;
        if let Err(err) =
            snapshot_ownership_isolation::idle_provider_slot_releases_uncheckpointed_overlay_after_selection()
                .await
        {
            failures.push(format!(
                "WP-1035 idle slot overlay release: {err}"
            ));
        }
    }
    if should_run(
        filter,
        "protected_text_relationship_ignores_unrelated_cover",
    ) {
        executed += 1;
        if let Err(err) = regressions::protected_text_relationship_ignores_unrelated_cover().await {
            failures.push(format!("protected text relationship cover: {err}"));
        }
    }
    if should_run(
        filter,
        "tokenized_over_budget_partition_answers_query_unavailable_in_bounded_attempts",
    ) {
        executed += 1;
        if let Err(err) = tokenized_rebuild_budget::tokenized_over_budget_partition_answers_query_unavailable_in_bounded_attempts().await {
            failures.push(format!("WP-1033 over-budget tokenized rebuild: {err}"));
        }
    }
    if should_run(
        filter,
        "tokenized_transient_budget_pressure_completes_after_release",
    ) {
        executed += 1;
        if let Err(err) =
            tokenized_rebuild_budget::tokenized_transient_budget_pressure_completes_after_release()
                .await
        {
            failures.push(format!("WP-1033 transient budget pressure: {err}"));
        }
    }
    if should_run(
        filter,
        "protected_text_visible_cutoff_stops_at_exact_boundary",
    ) {
        executed += 1;
        if let Err(err) =
            tokenized_rebuild_budget::protected_text_visible_cutoff_stops_at_exact_boundary().await
        {
            failures.push(format!("WP-1033 visible-cutoff boundary: {err}"));
        }
    }
    if should_run(
        filter,
        "protected_text_relationship_transient_budget_contention_repro",
    ) {
        executed += 1;
        if let Err(err) =
            tokenized_rebuild_budget::protected_text_relationship_transient_budget_contention_repro(
            )
            .await
        {
            failures.push(format!("WP-1033 contention repro: {err}"));
        }
    }

    if should_run(
        filter,
        "contextual_preparation_cannot_outlive_its_rank_view",
    ) {
        executed += 1;
        if let Err(err) = regressions::contextual_preparation_cannot_outlive_its_rank_view().await {
            failures.push(format!("contextual preparation rank view: {err}"));
        }
    }
    if should_run(
        filter,
        "an_expired_hydrated_lease_does_not_spend_an_attempt",
    ) {
        executed += 1;
        if let Err(err) = regressions::an_expired_hydrated_lease_does_not_spend_an_attempt().await {
            failures.push(format!("contextual preparation expiry: {err}"));
        }
    }
    if should_run(
        filter,
        "a_new_protected_reaction_cannot_use_a_retired_trigger_bundle",
    ) {
        executed += 1;
        if let Err(err) =
            regressions::a_new_protected_reaction_cannot_use_a_retired_trigger_bundle().await
        {
            failures.push(format!("contextual trigger catalog fence: {err}"));
        }
    }
    if should_run(
        filter,
        "contextual_reaction_persists_the_commit_time_cause_rank",
    ) {
        executed += 1;
        if let Err(err) =
            regressions::contextual_reaction_persists_the_commit_time_cause_rank().await
        {
            failures.push(format!("commit-time contextual cause rank: {err}"));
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

    if should_run(
        filter,
        "protected_event_pulls_charge_hidden_and_visible_work_separately",
    ) {
        executed += 1;
        if let Err(err) = protected_event_pulls_charge_hidden_and_visible_work_separately().await {
            failures.push(format!("protected contextual pull: {err}"));
        }
    }

    if should_run(
        filter,
        "protected_consumer_resumes_after_hidden_ceiling_with_visible_items",
    ) {
        executed += 1;
        if let Err(err) = protected_consumer_resumes_after_hidden_ceiling_with_visible_items().await
        {
            failures.push(format!("OBL-0427-1 (protected consumer progress): {err}"));
        }
    }

    if should_run(
        filter,
        "protected_consumer_full_batch_does_not_skip_unleased_events",
    ) {
        executed += 1;
        if let Err(err) = protected_consumer_full_batch_does_not_skip_unleased_events().await {
            failures.push(format!("protected consumer full batch: {err}"));
        }
    }
    if should_run(
        filter,
        "protected_consumer_acknowledgement_shares_rank_and_prefix_work",
    ) {
        executed += 1;
        if let Err(err) = protected_consumer_acknowledgement_shares_rank_and_prefix_work().await {
            failures.push(format!(
                "protected consumer acknowledgement shared budget: {err}"
            ));
        }
    }

    if should_run(
        filter,
        "principal_filtered_export_resumes_at_the_hidden_ceiling",
    ) {
        executed += 1;
        if let Err(err) = principal_filtered_export_resumes_at_the_hidden_ceiling().await {
            failures.push(format!(
                "OBL-0427-1 (principal-filtered export progress): {err}"
            ));
        }
    }

    if should_run(
        filter,
        "principal_filtered_event_export_releases_visible_ranks",
    ) {
        executed += 1;
        if let Err(err) = principal_filtered_event_export_releases_visible_ranks().await {
            failures.push(format!("principal-filtered event export positions: {err}"));
        }
    }

    if should_run(
        filter,
        "principal_filtered_event_export_charges_hidden_candidates_only",
    ) {
        executed += 1;
        if let Err(err) = principal_filtered_event_export_charges_hidden_candidates_only().await {
            failures.push(format!("principal-filtered event export work: {err}"));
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

    if should_run(
        filter,
        "principal_filtered_provenance_export_charges_hidden_candidates_only",
    ) {
        executed += 1;
        if let Err(err) =
            principal_filtered_provenance_export_charges_hidden_candidates_only().await
        {
            failures.push(format!("principal-filtered provenance export work: {err}"));
        }
    }

    if should_run(
        filter,
        "indexed_selection_ceiling_names_the_hidden_work_resource",
    ) {
        executed += 1;
        if let Err(err) = indexed_selection_ceiling_names_the_hidden_work_resource().await {
            failures.push(format!(
                "OBL-0427-1 (indexed_selection_ceiling_names_the_hidden_work_resource): {err}"
            ));
        }
    }

    if should_run(filter, "a_protected_consumer_seeks_after_a_visible_rank") {
        executed += 1;
        if let Err(err) = a_protected_consumer_seeks_after_a_visible_rank().await {
            failures.push(format!("OBL-0427-5 (protected consumer seek): {err}"));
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
        "protected_replay_resumes_a_causal_rank_at_the_hidden_ceiling",
    ) {
        executed += 1;
        if let Err(err) = protected_replay_resumes_a_causal_rank_at_the_hidden_ceiling().await {
            failures.push(format!("protected replay causal progress: {err}"));
        }
    }

    if should_run(
        filter,
        "protected_projected_admission_bounds_hidden_and_visible_rows_independently",
    ) {
        executed += 1;
        if let Err(err) =
            protected_projected_admission_bounds_hidden_and_visible_rows_independently().await
        {
            failures.push(format!("OBL-0427-2 (projected admission): {err}"));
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

    if should_run(
        filter,
        "a_row_policy_defect_answers_its_request_and_keeps_the_database_ready",
    ) {
        executed += 1;
        if let Err(err) =
            row_policy_defects::a_row_policy_defect_answers_its_request_and_keeps_the_database_ready()
                .await
        {
            failures.push(format!(
                "OBL-0428-5 (a_row_policy_defect_answers_its_request_and_keeps_the_database_ready): {err}"
            ));
        }
    }

    if should_run(
        filter,
        "only_authoritative_storage_corruption_fails_readiness",
    ) {
        executed += 1;
        if let Err(err) =
            storage_corruption_readiness::only_authoritative_storage_corruption_fails_readiness()
                .await
        {
            failures.push(format!(
                "OBL-0428-6 (only_authoritative_storage_corruption_fails_readiness): {err}"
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

fn write_protected_file(path: &Path, bytes: &[u8]) -> TestResult<()> {
    fs::write(path, bytes)?;
    let mut perms = fs::metadata(path)?.permissions();
    perms.set_mode(0o600);
    fs::set_permissions(path, perms)?;
    Ok(())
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
    temp: TempDir,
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

fn provides_fixture_query(bundle: &riffdb_contract_ir::ContractBundle, name: &str) -> bool {
    !matches!(name, "SearchItemsByTitle" | "SearchPayloadDocs")
        || !bundle.schema().text_index_specs().is_empty()
}

impl Harness {
    async fn boot(label: &str) -> TestResult<Self> {
        Self::boot_with_rpc_timeout(label, RPC_TIMEOUT).await
    }

    async fn boot_with_rpc_timeout(label: &str, rpc_timeout: Duration) -> TestResult<Self> {
        Self::boot_with_contract(label, rpc_timeout, CONTRACT_SOURCE.to_owned(), false).await
    }

    async fn boot_with_contract(
        label: &str,
        rpc_timeout: Duration,
        contract: String,
        hardened: bool,
    ) -> TestResult<Self> {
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
        if [
            regressions::HYDRATION_TRACE_FIXTURE,
            regressions::HYDRATION_CATALOG_FIXTURE,
        ]
        .contains(&label)
        {
            fs::create_dir(temp.path.join(regressions::HYDRATION_TRACE_DIRECTORY))?;
        }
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
            .arg(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)).to_string())?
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
            .arg(idempotency_keys.as_os_str())?
            .stderr_log(temp.path.join("daemon.stderr"));
        let uses_defect_control = matches!(
            label,
            row_policy_defects::ROW_POLICY_DEFECT_FIXTURE
                | storage_corruption_readiness::STORAGE_CORRUPTION_FIXTURE
        );
        let spec = if uses_defect_control {
            let outbox_dir = temp.path.join("outbox");
            fs::create_dir_all(&outbox_dir)?;
            fs::set_permissions(&outbox_dir, fs::Permissions::from_mode(0o700))?;
            let config_path = temp.path.join("server.toml");
            fs::write(
                &config_path,
                format!(
                    "[maintenance.outbox]\nkind = 'durable_local'\ndirectory = '{}'\nquota_encoded_bytes = 1048576\n",
                    outbox_dir.display()
                ),
            )?;
            spec.arg("--config")?.arg(config_path.as_os_str())?.env(
                row_policy_defects::ROW_POLICY_DEFECT_SOCKET_ENV,
                lifecycle_file
                    .with_file_name(row_policy_defects::ROW_POLICY_DEFECT_SOCKET)
                    .as_os_str(),
            )?
        } else {
            spec
        };
        let spec = if hardened {
            spec.arg("--redb-commit-profile")?.arg("hardened")?
        } else {
            spec
        };

        let mut process = ChildProcessController::spawn(&spec)?;
        let readiness = process.wait_for_readiness(READY_PREFIX, START_TIMEOUT)?;
        let address: SocketAddr = readiness
            .strip_prefix(READY_PREFIX)
            .ok_or("missing readiness prefix")?
            .trim()
            .parse()?;

        let endpoint = Endpoint::from_shared(format!("http://{address}"))?
            .connect_timeout(RPC_TIMEOUT)
            .timeout(rpc_timeout);
        let mut client = RiffDbClient::from_channel(endpoint.clone().connect().await?);

        let bundle = compile_contract_source(&contract)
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
                    rotates_capability_id: None,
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
                    source: contract,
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
                            name: "HydrateEventPoint".to_owned(),
                            source: QUERY_HYDRATE_EVENT_POINT.to_owned(),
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
                            name: "PageItemsWithNotes".to_owned(),
                            source: QUERY_PAGE_ITEMS_WITH_NOTES.to_owned(),
                        },
                        app_v1::NamedQuerySource {
                            name: "PageItemsWithTags".to_owned(),
                            source: QUERY_PAGE_ITEMS_WITH_TAGS.to_owned(),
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
                            name: "SearchPayloadDocs".to_owned(),
                            source: QUERY_SEARCH_PAYLOAD_DOCS.to_owned(),
                        },
                        app_v1::NamedQuerySource {
                            name: "UnpagedPublicItems".to_owned(),
                            source: QUERY_PUBLIC_UNPAGED_LARGE.to_owned(),
                        },
                    ]
                    .into_iter()
                    .filter(|query| provides_fixture_query(&bundle, &query.name))
                    .collect(),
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
            .timeout(rpc_timeout);
        let client = RiffDbClient::from_channel(endpoint.clone().connect().await?);
        let stable = StableApplicationClient::connect(endpoint).await?;

        Ok(Self {
            temp,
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

    async fn stop_daemon(&mut self) -> TestResult<()> {
        if let Some(mut proc) = self.process.take() {
            proc.shutdown_cleanly(b"shutdown\n", STOP_TIMEOUT)?;
        }
        Ok(())
    }

    async fn restart_daemon(&mut self, rpc_timeout: Duration) -> TestResult<()> {
        let stderr_log = self.temp.path.join("daemon.stderr");
        let _ = fs::write(&stderr_log, "");
        let config_path = self.temp.path.join("server.toml");
        let spec = ChildProcessSpec::new(std::env::current_exe()?)?
            .env(CHILD_MODE, "1")?
            .env(LIFECYCLE_PROBE_ENV, self.lifecycle_file.as_os_str())?
            .arg("--database")?
            .arg(self.database_path.as_os_str())?
            .arg("--listen")?
            .arg(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)).to_string())?
            .arg("--environment")?
            .arg(ENVIRONMENT)?
            .arg("--audience")?
            .arg(AUDIENCE)?
            .arg("--backup-root")?
            .arg(self.backups_path.as_os_str())?
            .arg("--projections-root")?
            .arg(self.projections_path.as_os_str())?
            .arg("--capability-keys")?
            .arg(self.capability_keys.as_os_str())?
            .arg("--idempotency-keys")?
            .arg(self.idempotency_keys.as_os_str())?
            .arg("--config")?
            .arg(config_path.as_os_str())?
            .env(
                row_policy_defects::ROW_POLICY_DEFECT_SOCKET_ENV,
                self.lifecycle_file
                    .with_file_name(row_policy_defects::ROW_POLICY_DEFECT_SOCKET)
                    .as_os_str(),
            )?
            .stderr_log(stderr_log);
        let process = ChildProcessController::spawn(&spec)?;
        let readiness = process.wait_for_readiness(READY_PREFIX, START_TIMEOUT)?;
        let address: SocketAddr = readiness
            .strip_prefix(READY_PREFIX)
            .ok_or("missing readiness prefix")?
            .trim()
            .parse()?;
        let endpoint = Endpoint::from_shared(format!("http://{address}"))?
            .connect_timeout(RPC_TIMEOUT)
            .timeout(rpc_timeout);
        self.client = RiffDbClient::from_channel(endpoint.clone().connect().await?);
        self.stable = StableApplicationClient::connect(endpoint).await?;
        self.process = Some(process);
        Ok(())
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
            "PageItemsWithTags",
            "PageItemsWithNotes",
            "CountItems",
            "CandidateSortItems",
            "LiveItems",
            "SearchItemsByTitle",
            "SearchPayloadDocs",
            "PagePublicItems",
            "UnpagedPublicItems",
            "HydrateEventDocs",
        ] {
            if !provides_fixture_query(&self.bundle, query_name) {
                continue;
            }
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
        perms.push(Permission::ConsumeContextualSubscription(reactive(
            "TwoHydrationScans",
        )));
        perms.push(Permission::ConsumeContextualSubscription(reactive(
            "HydrationScansAndPoint",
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
            use v1::CapabilityRowPolicyOperation::{Create, Delete, Read, Update};
            let mut policies = vec![
                v1::CapabilityRowPolicyBinding {
                    contract_lineage: lineage.clone(),
                    policy_name: "ItemAccess".to_owned(),
                    entity_type_id: entity_id("Item"),
                    operations: vec![Read as i32, Create as i32, Update as i32],
                },
                v1::CapabilityRowPolicyBinding {
                    contract_lineage: lineage.clone(),
                    policy_name: "ItemTagAccess".to_owned(),
                    entity_type_id: entity_id("ItemTag"),
                    operations: vec![Read as i32, Create as i32],
                },
                v1::CapabilityRowPolicyBinding {
                    contract_lineage: lineage.clone(),
                    policy_name: "ItemNoteAccess".to_owned(),
                    entity_type_id: entity_id("ItemNote"),
                    operations: vec![Read as i32, Create as i32],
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
                    operations: vec![Read as i32, Create as i32, Update as i32, Delete as i32],
                },
                v1::CapabilityRowPolicyBinding {
                    contract_lineage: lineage.clone(),
                    policy_name: "TextPayloadDocAccess".to_owned(),
                    entity_type_id: entity_id("TextPayloadDoc"),
                    operations: vec![Read as i32, Create as i32],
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
                    provenance: true,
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
                    rotates_capability_id: None,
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

    #[expect(
        clippy::too_many_arguments,
        reason = "each proof pins the row order, policy inputs, and visible payload"
    )]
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
        self.write_event_docs("RecordEventBatch", caller, request_key, org_tag, entries)
            .await
    }

    async fn write_event_docs(
        &mut self,
        command: &str,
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
            command,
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
    matches!(err, ApplicationClientError::Client(error) if client_error_mentions_hidden_work_ceiling(error))
}

fn error_has_no_leaked_numbers(err: &ApplicationClientError, forbidden: &[&str]) -> bool {
    let rendered = format!("{err:?} {err}");
    forbidden.iter().all(|token| !rendered.contains(token))
}

fn client_error_mentions_hidden_work_ceiling(err: &ClientError) -> bool {
    use riffdb_errors::ExecutionLimitResource::HiddenWorkCeiling;

    match err {
        ClientError::Application(error) => error.execution_resource() == Some(HiddenWorkCeiling),
        ClientError::Public(error) => error.execution_resource() == Some(HiddenWorkCeiling),
        _ => false,
    }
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
        if let Some(cursor) = cursor.take() {
            opts = opts.after(cursor);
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
            None,
        )?
        .with_options(opts)?;
        let res = harness.stable.execute_named_query(query, caller).await?;
        let disp = res.disposition.as_str();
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
    let second_frontier = match second_live {
        Some(ApplicationLiveQueryUpdate::Reset {
            result,
            cursor,
            history_incarnation,
            application_head,
            ..
        }) if result
            .fields
            .get("items")
            .is_some_and(|f| f.records.len() == 2) =>
        {
            (cursor, history_incarnation, application_head)
        }
        other => {
            let _ = h.shutdown().await;
            return Err(
                format!("expected the visible change on the live watch, got {other:?}").into(),
            );
        }
    };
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
    // The fixture writes its batches while the subscription is running.
    // Already-queued periodic keepalives must repeat the last visible frontier.
    let terminal = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            match live_stream.message().await {
                Ok(Some(ApplicationLiveQueryUpdate::Checkpoint(checkpoint)))
                    if (
                        &checkpoint.cursor,
                        checkpoint.history_incarnation,
                        checkpoint.application_head,
                    ) == (&second_frontier.0, second_frontier.1, second_frontier.2) => {}
                terminal => break terminal,
            }
        }
    })
    .await?;
    match terminal {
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
    if pub_agg.disposition.as_str() != "page"
        || pub_agg.fields["total"].records[0].fields.get("value")
            != Some(&ApplicationValue::U64(50))
    {
        return Err(format!(
            "unprotected aggregate did not count its 50-row input window: {pub_agg:?}"
        )
        .into());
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

    let replay_request = |org_tag, after_event_id, cursor| -> TestResult<v1::ReplayEventsRequest> {
        Ok(v1::ReplayEventsRequest {
            request_id: fresh_request_id_bytes()?,
            selection: Some(v1::EventSelection {
                event_name: "DocRecorded".to_owned(),
                partition: vec![v1::EventPartitionComponent {
                    name: "org_id".to_owned(),
                    value: Some(v1::Value {
                        kind: Some(v1::value::Kind::UuidValue(org_uuid_bytes(org_tag).to_vec())),
                    }),
                }],
                selected_fields: vec!["doc_id".to_owned(), "amount".to_owned()],
            }),
            after_event_id,
            page: Some(v1::PageRequest {
                limit: Some(10),
                cursor,
            }),
            observed_history_incarnation: 0,
        })
    };
    let leading = h
        .client
        .replay_events(replay_request(105, None, None)?, &caller_c)
        .await?;
    riffdb_proto::validate_public_message(&leading).map_err(|error| {
        format!("leading hidden progress must pass public wire validation: {error:?}")
    })?;
    let leading = leading.page.ok_or("missing leading hidden progress page")?;
    assert_eq!(
        leading.disposition,
        v1::EventPageDisposition::BoundedProgress as i32
    );
    assert!(
        leading.items.is_empty()
            && leading.observed_upper.is_none()
            && !leading.next_cursor.is_empty()
    );

    for (label, org_tag, s_map) in [
        ("MapPop A", 105_u16, s_map_a),
        ("MapPop B", 106_u16, s_map_b),
    ] {
        let first_replay = h
            .client
            .replay_events(
                replay_request(
                    org_tag,
                    Some(v1::EventId {
                        commit_sequence: s_map,
                        event_ordinal: 0,
                    }),
                    None,
                )?,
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
                replay_request(org_tag, None, Some(page1.next_cursor))?,
                &caller_c,
            )
            .await?;
        let page2 = second_replay.page.ok_or("missing replay page2")?;
        let delivered = page2.items.first().and_then(|item| item.event_id.as_ref());
        if page2.disposition != v1::EventPageDisposition::Page as i32
            || page2.items.len() != 1
            || delivered.is_none_or(|id| id.commit_sequence <= s_map || id.event_ordinal != 0)
            || page2.observed_upper.as_ref() != delivered
            || !page2.next_cursor.is_empty()
        {
            return Err(format!("{label}: resuming the hidden commit did not reach the next visible event: {page2:?}").into());
        }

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

async fn allocate_from_fixture(
    h: &mut Harness,
    caller: &CallMetadata,
    writer_other: &CallMetadata,
    org_tag: u16,
    hidden_count: u64,
) -> TestResult<Result<riffdb_client_rust::ApplicationCommandResult, ApplicationClientError>> {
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
            .execute_command(seed, three_attempts(), writer_other)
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
        .execute_command(vis_slot, three_attempts(), caller)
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
    Ok(h.stable.execute_command(alloc, one_attempt(), caller).await)
}

async fn indexed_selection_ceiling_names_the_hidden_work_resource() -> TestResult<()> {
    let mut h = Harness::boot("obl-0427-selection-resource").await?;
    let caller = h.issue_capability(CALLER_C, 0x23, true, 10).await?;
    let writer = h
        .issue_capability(OTHER_PRINCIPAL, 0x24, true, 65_535)
        .await?;
    for (partition, count) in [(209, SELECTION_HIDDEN_CEILING), (210, 1_000)] {
        for attempt in ["first execution", "replay"] {
            let result = allocate_from_fixture(&mut h, &caller, &writer, partition, count).await?;
            match result {
                Err(ref error) if error_mentions_hidden_work_ceiling(error) => {}
                other => return Err(format!(
                    "indexed selection {attempt} at the hidden work ceiling must name the closed resource: {other:?}"
                ).into()),
            }
        }
        let lookup = h
            .client
            .get_outcome(
                v1::GetOutcomeRequest {
                    request_id: fresh_request_id_bytes()?,
                    contract_lineage: h.bundle.lineage().as_str().to_owned(),
                    command_name: "AllocateFirstSlot".to_owned(),
                    idempotency_key: format!("alloc-{partition}"),
                    outcome_uri: None,
                },
                &caller,
            )
            .await;
        match lookup {
            Err(ref error) if client_error_mentions_hidden_work_ceiling(error) => {}
            other => {
                return Err(format!(
                    "indexed selection outcome lookup must retain the closed resource: {other:?}"
                )
                .into());
            }
        }
    }
    h.shutdown().await
}

async fn protected_event_pulls_charge_hidden_and_visible_work_separately() -> TestResult<()> {
    let mut h = Harness::boot("protected-event-pulls").await?;
    let caller = h.issue_capability(CALLER_C, 0x21, true, 10).await?;
    let writer = h
        .issue_capability(OTHER_PRINCIPAL, 0x22, true, 65_535)
        .await?;
    let mut mismatches = Vec::new();
    compare_protected_event_pulls(&mut h, &caller, &writer, &mut mismatches).await?;
    h.shutdown().await?;
    if mismatches.is_empty() {
        Ok(())
    } else {
        Err(mismatches.join("\n").into())
    }
}

async fn principal_filtered_export_resumes_at_the_hidden_ceiling() -> TestResult<()> {
    let mut h = Harness::boot("export-progress").await?;
    let caller = h.issue_capability(CALLER_C, 0x73, true, 1_000).await?;
    let writer = h
        .issue_capability(OTHER_PRINCIPAL, 0x74, true, 65_535)
        .await?;
    let org = 210;
    h.seed_items_range(
        &caller,
        "export-first",
        org,
        CALLER_C,
        1,
        1,
        "first",
        "export",
        11,
    )
    .await?;
    h.seed_items_range(
        &writer,
        "export-hidden",
        org,
        OTHER_PRINCIPAL,
        100,
        QUERY_HIDDEN_CEILING,
        "hidden",
        "export",
        0,
    )
    .await?;
    h.seed_items_range(
        &caller,
        "export-last",
        org,
        CALLER_C,
        200_000,
        1,
        "last",
        "export",
        22,
    )
    .await?;
    let op_id = ApplicationExportOperationId::from_unix_milliseconds_and_random(2, [0x52; 10])?;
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
            &caller,
        )
        .await?;
    let page_request = |cursor| -> TestResult<v1::GetApplicationExportPageRequest> {
        Ok(v1::GetApplicationExportPageRequest {
            request_id: fresh_request_id_bytes()?,
            operation_id: op_id.as_bytes().to_vec(),
            cursor,
            max_rows: 32,
        })
    };
    let first = h
        .client
        .get_application_export_page(page_request(started.cursor)?, &caller)
        .await?
        .page
        .ok_or("missing initial export page")?;
    if !first.bounded_progress
        || first.operation_complete
        || first.canonical_json_lines.len() != 1
        || first.next_cursor.is_empty()
    {
        return Err(format!(
            "expected the one visible row before the ceiling and an opaque continuation, got {} rows with completion {}",
            first.canonical_json_lines.len(), first.operation_complete,
        ).into());
    }
    let last = h
        .client
        .get_application_export_page(page_request(first.next_cursor)?, &caller)
        .await?
        .page
        .ok_or("missing resumed export page")?;
    if last.bounded_progress || !last.operation_complete || last.canonical_json_lines.len() != 1 {
        return Err(format!(
            "expected only the visible row after the ceiling, got {} rows with completion {}",
            last.canonical_json_lines.len(),
            last.operation_complete,
        )
        .into());
    }
    h.shutdown().await
}

async fn principal_filtered_event_export_releases_visible_ranks() -> TestResult<()> {
    let mut h = Harness::boot("export-event-ranks").await?;
    let caller = h.issue_capability(CALLER_C, 0x78, true, 1_000).await?;
    let writer = h
        .issue_capability(OTHER_PRINCIPAL, 0x7b, true, 1_000)
        .await?;
    let first = h
        .record_events(
            &caller,
            "export-visible",
            216,
            &[(1, CALLER_C, 11), (2, CALLER_C, 22)],
        )
        .await?;
    let second = h
        .record_events(
            &writer,
            "export-mixed",
            217,
            &[
                (3, OTHER_PRINCIPAL, 0),
                (1, CALLER_C, 11),
                (4, OTHER_PRINCIPAL, 0),
                (2, CALLER_C, 22),
            ],
        )
        .await?;
    let op_id = ApplicationExportOperationId::from_unix_milliseconds_and_random(2, [0x57; 10])?;
    let started = h
        .client
        .start_application_export(
            v1::StartApplicationExportRequest {
                request_id: fresh_request_id_bytes()?,
                operation_id: op_id.as_bytes().to_vec(),
                selection: Some(v1::ApplicationExportSelection {
                    contract_lineage: h.bundle.lineage().as_str().to_owned(),
                    scope: v1::CapabilityApplicationExportScope::PrincipalFiltered as i32,
                    entities: false,
                    events: true,
                    provenance: false,
                    public_audit: false,
                }),
                lease_seconds: 600,
                canonical_portability_manifest_json: Vec::new(),
            },
            &caller,
        )
        .await
        .map_err(|error| format!("start event export: {error:?}"))?;
    let mut cursor = started.cursor;
    let mut positions = Vec::new();
    for page_index in 0..8 {
        let page = h
            .client
            .get_application_export_page(
                v1::GetApplicationExportPageRequest {
                    request_id: fresh_request_id_bytes()?,
                    operation_id: op_id.as_bytes().to_vec(),
                    cursor,
                    max_rows: 1,
                },
                &caller,
            )
            .await
            .map_err(|error| {
                let stderr = riffdb_testkit_server::process::stderr_log_tail(
                    &h.temp.path.join("daemon.stderr"),
                    12,
                );
                format!("get event export page {page_index}: {error:?}\n{stderr}")
            })?
            .page
            .ok_or("missing export page")?;
        for bytes in &page.canonical_json_lines {
            let row: serde_json::Value = serde_json::from_slice(bytes)?;
            let sequence = row["commit_sequence"]
                .as_str()
                .ok_or("missing commit sequence")?
                .parse::<u64>()?;
            let rank = row["event_ordinal"]
                .as_u64()
                .ok_or("missing event ordinal")?;
            let event_id = row["event_id"]
                .as_str()
                .ok_or("missing event ID")?
                .to_owned();
            positions.push((sequence, rank, event_id));
        }
        if page.operation_complete {
            break;
        }
        cursor = page.next_cursor;
    }
    let expected = [(first, 0), (first, 1), (second, 0), (second, 1)]
        .map(|(sequence, rank)| (sequence, rank, format!("{sequence}:{rank}")));
    if positions != expected {
        return Err(format!(
            "export resumed with event positions {positions:?}, expected {expected:?}"
        )
        .into());
    }
    h.shutdown().await
}

async fn principal_filtered_event_export_charges_hidden_candidates_only() -> TestResult<()> {
    let mut h =
        Harness::boot_with_rpc_timeout("export-event-work", Duration::from_secs(180)).await?;
    let caller = h.issue_capability(CALLER_C, 0x58, true, 1_000).await?;
    let writer = h
        .issue_capability(OTHER_PRINCIPAL, 0x59, true, 1_000)
        .await?;
    let org = 218;
    // Reopening a command row for each candidate must not count as an
    // additional hidden event. This population stays below the export ceiling.
    for batch in 0..1_064_u64 {
        let entries = (0..32)
            .map(|offset| (100 + batch * 32 + offset, OTHER_PRINCIPAL, 0))
            .collect::<Vec<_>>();
        h.record_events(&writer, &format!("export-hidden-{batch}"), org, &entries)
            .await?;
    }
    let visible = h
        .record_events(&caller, "export-visible-last", org, &[(1, CALLER_C, 11)])
        .await?;
    let operation = ApplicationExportOperationId::from_unix_milliseconds_and_random(2, [0x58; 10])?;
    let start = h
        .client
        .start_application_export(
            v1::StartApplicationExportRequest {
                request_id: fresh_request_id_bytes()?,
                operation_id: operation.as_bytes().to_vec(),
                selection: Some(v1::ApplicationExportSelection {
                    contract_lineage: h.bundle.lineage().as_str().to_owned(),
                    scope: v1::CapabilityApplicationExportScope::PrincipalFiltered as i32,
                    entities: false,
                    events: true,
                    provenance: false,
                    public_audit: false,
                }),
                lease_seconds: 600,
                canonical_portability_manifest_json: Vec::new(),
            },
            &caller,
        )
        .await
        .map_err(|error| format!("start protected event export: {error:?}"))?;
    let page = h
        .client
        .get_application_export_page(
            v1::GetApplicationExportPageRequest {
                request_id: fresh_request_id_bytes()?,
                operation_id: operation.as_bytes().to_vec(),
                cursor: start.cursor,
                max_rows: 1,
            },
            &caller,
        )
        .await
        .map_err(|error| format!("read protected event export page: {error:?}"))?
        .page
        .ok_or("missing protected event export page")?;
    assert!(!page.bounded_progress);
    let [line] = page.canonical_json_lines.as_slice() else {
        return Err(format!(
            "one visible event must fit the first page below the hidden ceiling, got {}",
            page.canonical_json_lines.len()
        )
        .into());
    };
    let row: serde_json::Value = serde_json::from_slice(line)?;
    assert_eq!(
        row["commit_sequence"].as_str(),
        Some(visible.to_string().as_str())
    );
    assert_eq!(row["event_ordinal"].as_u64(), Some(0));
    h.shutdown().await
}

async fn principal_filtered_provenance_export_charges_hidden_candidates_only() -> TestResult<()> {
    let mut h =
        Harness::boot_with_rpc_timeout("export-provenance-work", Duration::from_secs(180)).await?;
    let caller = h.issue_capability(CALLER_C, 0x5a, true, 1_000).await?;
    let writer = h
        .issue_capability(OTHER_PRINCIPAL, 0x5b, true, 1_000)
        .await?;
    let mut writers = tokio::task::JoinSet::new();
    // Each command creates one hidden provenance candidate. The corresponding
    // physical command rows and duplicate probes must not force an early page.
    for worker in 0..4_u16 {
        let mut client = h.stable.clone();
        let metadata = writer.clone();
        writers.spawn(async move {
            let owner = ApplicationUuid::from_text(OTHER_PRINCIPAL)?;
            for row in 1..=6_251 {
                let command = ApplicationCommand::new(
                    "SeedItems",
                    Some(1),
                    BTreeMap::from([
                        (
                            "request_key".to_owned(),
                            ApplicationValue::String(format!("provenance-{worker}-{row}")),
                        ),
                        (
                            "org_id".to_owned(),
                            ApplicationValue::Uuid(org_uuid(220 + worker)),
                        ),
                        (
                            "items".to_owned(),
                            ApplicationValue::List(vec![ApplicationValue::Record(BTreeMap::from(
                                [
                                    ("row_id".to_owned(), ApplicationValue::U64(row)),
                                    ("owner_id".to_owned(), ApplicationValue::Uuid(owner.clone())),
                                    (
                                        "title".to_owned(),
                                        ApplicationValue::String("hidden".to_owned()),
                                    ),
                                    (
                                        "tag".to_owned(),
                                        ApplicationValue::String("export".to_owned()),
                                    ),
                                    ("score".to_owned(), ApplicationValue::I64(0)),
                                ],
                            ))]),
                        ),
                    ]),
                )?;
                client
                    .execute_command(command, three_attempts(), &metadata)
                    .await?;
            }
            Ok::<_, Box<dyn Error + Send + Sync>>(())
        });
    }
    while let Some(result) = writers.join_next().await {
        result??;
    }
    let visible = h
        .seed_items_range(
            &caller,
            "provenance-visible",
            225,
            CALLER_C,
            1,
            1,
            "visible",
            "export",
            11,
        )
        .await?;
    let operation = ApplicationExportOperationId::from_unix_milliseconds_and_random(2, [0x5a; 10])?;
    let start = h
        .client
        .start_application_export(
            v1::StartApplicationExportRequest {
                request_id: fresh_request_id_bytes()?,
                operation_id: operation.as_bytes().to_vec(),
                selection: Some(v1::ApplicationExportSelection {
                    contract_lineage: h.bundle.lineage().as_str().to_owned(),
                    scope: v1::CapabilityApplicationExportScope::PrincipalFiltered as i32,
                    entities: false,
                    events: true,
                    provenance: true,
                    public_audit: false,
                }),
                lease_seconds: 600,
                canonical_portability_manifest_json: Vec::new(),
            },
            &caller,
        )
        .await?;
    let page_request = |cursor| -> TestResult<_> {
        Ok(v1::GetApplicationExportPageRequest {
            request_id: fresh_request_id_bytes()?,
            operation_id: operation.as_bytes().to_vec(),
            cursor,
            max_rows: 1,
        })
    };
    let event_page = h
        .client
        .get_application_export_page(page_request(start.cursor)?, &caller)
        .await?
        .page
        .ok_or("missing event export page")?;
    assert!(event_page.class_complete && event_page.canonical_json_lines.is_empty());
    let provenance_page = h
        .client
        .get_application_export_page(page_request(event_page.next_cursor)?, &caller)
        .await
        .map_err(|error| format!("read protected provenance export page: {error:?}"))?
        .page
        .ok_or("missing provenance export page")?;
    assert!(!provenance_page.bounded_progress);
    let [line] = provenance_page.canonical_json_lines.as_slice() else {
        return Err(format!("one visible provenance record must fit the first page below the hidden ceiling, got {}", provenance_page.canonical_json_lines.len()).into());
    };
    let row: serde_json::Value = serde_json::from_slice(line)?;
    assert_eq!(
        row["commit_sequence"].as_str(),
        Some(visible.to_string().as_str())
    );
    h.shutdown().await
}

async fn protected_consumer_resumes_after_hidden_ceiling_with_visible_items() -> TestResult<()> {
    use riffdb_client_rust::{
        ApplicationEventConsumerPublicStatus, ApplicationEventMutationResult,
        ApplicationEventPullDisposition,
    };

    let mut h = Harness::boot("consumer-progress").await?;
    let caller = h.issue_capability(CALLER_C, 0x71, true, 1_000).await?;
    let writer = h
        .issue_capability(OTHER_PRINCIPAL, 0x72, true, 1_000)
        .await?;
    let org_tag = 209;
    let first = h
        .record_events(&caller, "progress-first", org_tag, &[(1, CALLER_C, 11)])
        .await?;
    let hidden = (0..EVENT_HIDDEN_CEILING)
        .map(|id| (100 + id, OTHER_PRINCIPAL, 0))
        .collect::<Vec<_>>();
    let (before, inside) = hidden.split_at(hidden.len() / 2);
    h.record_events(&writer, "progress-hidden", org_tag, before)
        .await?;
    let mut inside = inside.to_vec();
    inside.push((2, CALLER_C, 22));
    let last = h
        .record_events(&writer, "progress-last", org_tag, &inside)
        .await?;
    let consumer = ApplicationEventConsumer::new(
        ApplicationReactiveOperation::new(
            h.reactive_module_hash,
            "DocStream",
            BTreeMap::from([(
                "org_id".to_owned(),
                ApplicationValue::Uuid(org_uuid(org_tag)),
            )]),
        )?,
        "stream-progress",
    )?;
    let options = || EventConsumerOptions {
        batch_limit: 2,
        in_flight_limit: 4,
        lease_seconds: 60,
        maximum_wait_nanos: 0,
    };
    let page = h
        .stable
        .consume_event_stream(&consumer, options(), &caller)
        .await?;
    if page.disposition != ApplicationEventPullDisposition::BoundedProgress
        || page.events.len() != 1
        || page.events[0].event.id.commit_sequence != first
    {
        return Err(format!("expected the visible event before the ceiling and BoundedProgress, got {:?} with {} items", page.disposition, page.events.len()).into());
    }
    let ApplicationEventConsumerPublicStatus::Protected(status) = page.status else {
        return Err("protected consumer did not return a cursor".into());
    };
    let resumed = h
        .stable
        .consume_event_stream_after(&consumer, options(), Some(status.progress_cursor), &caller)
        .await?;
    if resumed.disposition != ApplicationEventPullDisposition::Ready
        || resumed.events.len() != 1
        || resumed.events[0].event.id.commit_sequence != last
        || resumed.events[0].event.id.event_ordinal != 0
    {
        return Err(format!(
            "expected only the event after the resumed ceiling, got {:?} with {} items",
            resumed.disposition,
            resumed.events.len()
        )
        .into());
    }
    assert_eq!(
        h.stable
            .acknowledge_event(&consumer, &page.events[0], &caller)
            .await?,
        ApplicationEventMutationResult::Applied,
    );
    let at_capacity = h
        .stable
        .consume_event_stream(
            &consumer,
            EventConsumerOptions {
                in_flight_limit: 1,
                ..options()
            },
            &caller,
        )
        .await?;
    if at_capacity.disposition != ApplicationEventPullDisposition::BoundedProgress
        || !at_capacity.events.is_empty()
    {
        return Err(format!("with a full lease window the pull must advance the hidden checkpoint prefix, got {:?} with {} items", at_capacity.disposition, at_capacity.events.len()).into());
    }
    assert_eq!(
        h.stable
            .acknowledge_event(&consumer, &resumed.events[0], &caller)
            .await?,
        ApplicationEventMutationResult::Applied,
    );
    h.shutdown().await
}

// req: RAP-006, RAP-007
async fn protected_consumer_acknowledgement_shares_rank_and_prefix_work() -> TestResult<()> {
    use riffdb_client_rust::{
        ApplicationEventConsumerPublicStatus, ApplicationEventMutationResult,
        ApplicationEventPullDisposition,
    };

    let mut h = Harness::boot("consumer-ack-work").await?;
    let caller = h.issue_capability(CALLER_C, 0x71, true, 1_000).await?;
    let writer = h
        .issue_capability(OTHER_PRINCIPAL, 0x72, true, 1_000)
        .await?;
    let org_tag = 211;
    h.record_events(&caller, "ack-first", org_tag, &[(1, CALLER_C, 11)])
        .await?;
    let half = EVENT_HIDDEN_CEILING / 2;
    let selected = (0..half)
        .map(|id| (100 + id, OTHER_PRINCIPAL, 0))
        .collect::<Vec<_>>();
    h.record_events(&writer, "ack-selected", org_tag, &selected)
        .await?;
    let hidden_owner = ApplicationUuid::from_text(OTHER_PRINCIPAL)?;
    let item = |doc_id, owner_id| {
        ApplicationValue::Record(BTreeMap::from([
            ("doc_id".to_owned(), ApplicationValue::U64(doc_id)),
            ("owner_id".to_owned(), ApplicationValue::Uuid(owner_id)),
            ("amount".to_owned(), ApplicationValue::I64(0)),
        ]))
    };
    let unselected = (0..half)
        .map(|id| item(2_000 + id, hidden_owner.clone()))
        .collect();
    let response = h
        .stable
        .execute_command(
            ApplicationCommand::new(
                "RecordMixedAckBatch",
                Some(1),
                BTreeMap::from([
                    (
                        "request_key".to_owned(),
                        ApplicationValue::String("ack-unselected".to_owned()),
                    ),
                    (
                        "org_id".to_owned(),
                        ApplicationValue::Uuid(org_uuid(org_tag)),
                    ),
                    ("hidden".to_owned(), ApplicationValue::List(unselected)),
                    ("visible_doc_id".to_owned(), ApplicationValue::U64(2)),
                    (
                        "visible_owner_id".to_owned(),
                        ApplicationValue::Uuid(ApplicationUuid::from_text(CALLER_C)?),
                    ),
                ]),
            )?,
            three_attempts(),
            &writer,
        )
        .await?;
    let last_sequence = response
        .commit_sequence
        .ok_or("missing mixed event commit")?;
    let consumer = ApplicationEventConsumer::new(
        ApplicationReactiveOperation::new(
            h.reactive_module_hash,
            "DocStream",
            BTreeMap::from([(
                "org_id".to_owned(),
                ApplicationValue::Uuid(org_uuid(org_tag)),
            )]),
        )?,
        "shared-acknowledgement-budget",
    )?;
    let options = || EventConsumerOptions {
        batch_limit: 2,
        in_flight_limit: 4,
        lease_seconds: 60,
        maximum_wait_nanos: 0,
    };
    let first = h
        .stable
        .consume_event_stream(&consumer, options(), &caller)
        .await?;
    assert_eq!(
        first.disposition,
        ApplicationEventPullDisposition::BoundedProgress
    );
    let [first_event] = first.events.as_slice() else {
        return Err("expected one visible lease before the hidden ceiling".into());
    };
    let ApplicationEventConsumerPublicStatus::Protected(progress) = first.status else {
        return Err("protected consumer did not return progress".into());
    };
    let last = h
        .stable
        .consume_event_stream_after(
            &consumer,
            options(),
            Some(progress.progress_cursor),
            &caller,
        )
        .await?;
    let [last_event] = last.events.as_slice() else {
        return Err("expected the visible lease following the hidden ceiling".into());
    };
    assert_eq!(last_event.event.id.commit_sequence, last_sequence);
    assert_eq!(last_event.event.id.event_ordinal, 0);

    // The unresolved first lease holds the checkpoint before both hidden
    // populations. The rank and prefix each examine half of the single ceiling.
    let over_budget = h
        .stable
        .acknowledge_event(&consumer, last_event, &caller)
        .await;
    match over_budget {
        Err(error) if error_mentions_hidden_work_ceiling(&error) => {}
        other => return Err(format!("expected the shared hidden ceiling, got {other:?}").into()),
    }
    assert_eq!(
        h.stable
            .acknowledge_event(&consumer, first_event, &caller)
            .await?,
        ApplicationEventMutationResult::Applied,
    );
    // A pull can now advance around the hidden selected prefix. Retrying the
    // same lease must apply when the rank and prefix together fit the ceiling.
    h.stable
        .consume_event_stream(&consumer, options(), &caller)
        .await?;
    assert_eq!(
        h.stable
            .acknowledge_event(&consumer, last_event, &caller)
            .await?,
        ApplicationEventMutationResult::Applied,
    );
    h.shutdown().await
}

async fn protected_consumer_full_batch_does_not_skip_unleased_events() -> TestResult<()> {
    use riffdb_client_rust::{
        ApplicationEventConsumerPublicStatus, ApplicationEventPullDisposition,
    };

    let mut h = Harness::boot("consumer-full-batch").await?;
    let caller = h.issue_capability(CALLER_C, 0x79, true, 1_000).await?;
    let writer = h
        .issue_capability(OTHER_PRINCIPAL, 0x7a, true, 1_000)
        .await?;
    let org_tag = 215;
    let visible = h
        .record_events(
            &caller,
            "batch-visible",
            org_tag,
            &[(1, CALLER_C, 11), (2, CALLER_C, 22)],
        )
        .await?;
    let hidden = (0..EVENT_HIDDEN_CEILING)
        .map(|id| (100 + id, OTHER_PRINCIPAL, 0))
        .collect::<Vec<_>>();
    h.record_events(&writer, "batch-hidden", org_tag, &hidden)
        .await?;
    let consumer = ApplicationEventConsumer::new(
        ApplicationReactiveOperation::new(
            h.reactive_module_hash,
            "DocStream",
            BTreeMap::from([(
                "org_id".to_owned(),
                ApplicationValue::Uuid(org_uuid(org_tag)),
            )]),
        )?,
        "stream-full-batch",
    )?;
    let options = || EventConsumerOptions {
        batch_limit: 1,
        in_flight_limit: 4,
        lease_seconds: 60,
        maximum_wait_nanos: 0,
    };
    let page = h
        .stable
        .consume_event_stream(&consumer, options(), &caller)
        .await?;
    let ApplicationEventConsumerPublicStatus::Protected(status) = page.status else {
        return Err("protected consumer did not return a cursor".into());
    };
    let resumed = h
        .stable
        .consume_event_stream_after(&consumer, options(), Some(status.progress_cursor), &caller)
        .await?;
    let ids = |events: &[riffdb_client_rust::ApplicationEventDelivery]| {
        events
            .iter()
            .map(|event| (event.event.id.commit_sequence, event.event.id.event_ordinal))
            .collect::<Vec<_>>()
    };
    if page.disposition != ApplicationEventPullDisposition::Ready
        || ids(&page.events) != [(visible, 0)]
        || ids(&resumed.events) != [(visible, 1)]
    {
        return Err(format!(
            "full batch returned {:?} with {:?}, then its continuation returned {:?}; expected Ready with the first visible lease, then the second",
            page.disposition, ids(&page.events), ids(&resumed.events),
        ).into());
    }
    h.shutdown().await
}

async fn compare_protected_event_pulls(
    h: &mut Harness,
    caller_c: &CallMetadata,
    writer_other: &CallMetadata,
    mismatches: &mut Vec<String>,
) -> TestResult<()> {
    // 2. Replay, tail, consumer pull, and contextual pull: 0 vs 1,023 (1,024 - 1) hidden events.
    for (org_tag, hidden_count) in [(203_u16, 0_u64), (204_u16, EVENT_HIDDEN_CEILING - 1)] {
        h.record_events(
            caller_c,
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
                writer_other,
                &format!("evt-hid-{org_tag}"),
                org_tag,
                &entries,
            )
            .await?;
        }
        h.record_events(
            caller_c,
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
                caller_c,
            )
            .await
            .map_err(|error| {
                let stderr = riffdb_testkit_server::process::stderr_log_tail(
                    &h.temp.path.join("daemon.stderr"),
                    12,
                );
                format!("replay fixture events in partition {org_tag}: {error:?}\n{stderr}")
            })?;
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
                caller_c,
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
                caller_c,
            )
            .await;
        match pulled {
            Ok(batch) if batch.events.len() == 2 => {
                for delivery in &batch.events {
                    let answer = h
                        .stable
                        .acknowledge_event(&stream_c, delivery, caller_c)
                        .await;
                    if !matches!(
                        answer,
                        Ok(riffdb_client_rust::ApplicationEventMutationResult::Applied)
                    ) {
                        mismatches.push(format!("consumer acknowledgement after {hidden_count} hidden events: {answer:?}"));
                    }
                }
            }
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
                .consume_contextual_subscription(&ctx_c, 0, caller_c)
                .await;
            match pulled {
                Ok(batch) if batch.items.len() == 1 => {
                    h.stable
                        .acknowledge_contextual_item(&ctx_c, &batch.items[0], caller_c)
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

    Ok(())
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

    // Indexed selection must find the same row below the hidden bound.
    for (org_tag, hidden_count) in [(201, 0), (202, SELECTION_HIDDEN_CEILING - 1)] {
        match allocate_from_fixture(&mut h, &caller_c, &writer_other, org_tag, hidden_count).await?
        {
            Ok(result) if result.outcome.as_deref() == Some("Allocated") => {}
            other => mismatches.push(format!(
                "selection with {hidden_count} hidden candidates failed: {other:?}"
            )),
        }
    }

    compare_protected_event_pulls(&mut h, &caller_c, &writer_other, &mut mismatches).await?;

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
        // A cold text provider builds asynchronously. Compare settled answers
        // after it has published the seeded frontier, with a bounded deadline.
        let provider_deadline = std::time::Instant::now() + START_TIMEOUT;
        let text = loop {
            let result = h.stable.execute_named_query(tq.clone(), &caller_c).await;
            let waiting_for_frontier = result
                .as_ref()
                .err()
                .and_then(ApplicationClientError::semantic_error)
                .is_some_and(|error| {
                    error.code() == riffdb_errors::ApplicationErrorCode::FreshnessUnsatisfied
                });
            if !waiting_for_frontier || std::time::Instant::now() >= provider_deadline {
                break result;
            }
            tokio::task::yield_now().await;
        };
        match text {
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

async fn a_protected_consumer_seeks_after_a_visible_rank() -> TestResult<()> {
    use riffdb_client_rust::{ApplicationEventCheckpoint, ApplicationEventMutationResult};

    let mut h = Harness::boot("protected-seek").await?;
    let caller = h.issue_capability(CALLER_C, 0x75, true, 1_000).await?;
    let writer = h
        .issue_capability(OTHER_PRINCIPAL, 0x76, true, 1_000)
        .await?;
    let org = 211;
    h.record_events(
        &writer,
        "seek-events",
        org,
        &[
            (90, OTHER_PRINCIPAL, 0),
            (1, CALLER_C, 11),
            (91, OTHER_PRINCIPAL, 0),
            (2, CALLER_C, 22),
        ],
    )
    .await?;
    let consumer = ApplicationEventConsumer::new(
        ApplicationReactiveOperation::new(
            h.reactive_module_hash,
            "DocStream",
            BTreeMap::from([("org_id".to_owned(), ApplicationValue::Uuid(org_uuid(org)))]),
        )?,
        "stream-seek",
    )?;
    let options = || EventConsumerOptions {
        batch_limit: 1,
        in_flight_limit: 4,
        lease_seconds: 60,
        maximum_wait_nanos: 0,
    };
    let first = h
        .stable
        .consume_event_stream(&consumer, options(), &caller)
        .await?
        .events
        .into_iter()
        .next()
        .ok_or("missing first event")?;
    assert_eq!(first.event.id.event_ordinal, 0);
    assert_eq!(
        h.stable
            .seek_event_consumer(
                &consumer,
                ApplicationEventCheckpoint::After(first.event.id),
                &caller,
            )
            .await?,
        ApplicationEventMutationResult::OutstandingLease,
    );
    assert_eq!(
        h.stable
            .acknowledge_event(&consumer, &first, &caller)
            .await?,
        ApplicationEventMutationResult::Applied,
    );
    let result = h
        .stable
        .seek_event_consumer(
            &consumer,
            ApplicationEventCheckpoint::After(first.event.id),
            &caller,
        )
        .await;
    if !matches!(result, Ok(ApplicationEventMutationResult::Applied)) {
        return Err(format!("seeking after the first visible rank failed: {result:?}").into());
    }
    let issued = h
        .stable
        .consume_event_stream(&consumer, options(), &caller)
        .await?
        .events
        .into_iter()
        .next()
        .ok_or("missing event after seek")?;
    assert_eq!(
        issued.event.id.commit_sequence,
        first.event.id.commit_sequence
    );
    assert_eq!(issued.event.id.event_ordinal, 1);
    assert_eq!(
        issued.event.fields.get("doc_id"),
        Some(&ApplicationValue::U64(2))
    );
    let hidden = (0..EVENT_HIDDEN_CEILING)
        .map(|id| (1_000 + id, OTHER_PRINCIPAL, 0))
        .collect::<Vec<_>>();
    let hidden_commit = h
        .record_events(&writer, "seek-hidden", org, &hidden)
        .await?;
    let position = riffdb_client_rust::ApplicationEventId {
        commit_sequence: hidden_commit,
        event_ordinal: 0,
    };
    let refusal = h
        .stable
        .seek_event_consumer(
            &consumer,
            ApplicationEventCheckpoint::After(position),
            &caller,
        )
        .await
        .expect_err("consumer seek has no progress cursor");
    assert!(error_mentions_hidden_work_ceiling(&refusal));
    h.shutdown().await
}

fn record_followup_command(org_tag: u16) -> TestResult<ApplicationCommand> {
    record_followup_command_with_version(org_tag, Some(1))
}

fn record_followup_command_with_version(
    org_tag: u16,
    version: Option<u64>,
) -> TestResult<ApplicationCommand> {
    Ok(ApplicationCommand::new(
        "RecordSingleReaction",
        version,
        BTreeMap::from([
            (
                "request_key".to_owned(),
                ApplicationValue::String("react-doc-3".to_owned()),
            ),
            (
                "org_id".to_owned(),
                ApplicationValue::Uuid(org_uuid(org_tag)),
            ),
            ("doc_id".to_owned(), ApplicationValue::U64(3)),
            (
                "owner_id".to_owned(),
                ApplicationValue::Uuid(ApplicationUuid::from_text(CALLER_C)?),
            ),
            ("amount".to_owned(), ApplicationValue::I64(30)),
        ]),
    )?)
}

async fn protected_replay_resumes_a_causal_rank_at_the_hidden_ceiling() -> TestResult<()> {
    let mut h = Harness::boot("replay-causal-progress").await?;
    let caller = h.issue_capability(CALLER_C, 0x68, true, 1_000).await?;
    let writer = h
        .issue_capability(OTHER_PRINCIPAL, 0x69, true, 1_000)
        .await?;
    let org_tag = 218;
    let mut trigger_events = (0..EVENT_HIDDEN_CEILING - 1)
        .map(|id| (100 + id, OTHER_PRINCIPAL, 0))
        .collect::<Vec<_>>();
    trigger_events.push((1, CALLER_C, 11));
    let trigger = h
        .record_events(&writer, "causal-prefix", org_tag, &trigger_events)
        .await?;
    let after = h
        .record_events(&caller, "causal-after", org_tag, &[(2, CALLER_C, 22)])
        .await?;
    h.record_events(
        &writer,
        "causal-hidden",
        org_tag,
        &[(10_000, OTHER_PRINCIPAL, 0)],
    )
    .await?;
    let subscription = ApplicationEventConsumer::new(
        ApplicationReactiveOperation::new(
            h.reactive_module_hash,
            "DocSubscription",
            BTreeMap::from([(
                "org_id".to_owned(),
                ApplicationValue::Uuid(org_uuid(org_tag)),
            )]),
        )?,
        "causal-progress-worker",
    )?;
    let delivery = h
        .stable
        .consume_contextual_subscription(&subscription, 0, &caller)
        .await?;
    let item = delivery.items.first().ok_or("missing visible trigger")?;
    assert_eq!(item.delivery.event.id.commit_sequence, trigger);
    assert_eq!(item.delivery.event.id.event_ordinal, 0);
    let reaction = item
        .available_reactions
        .iter()
        .find(|reaction| reaction.name == "followup")
        .ok_or("missing followup reaction")?;
    h.stable
        .execute_contextual_reaction(
            &subscription,
            reaction,
            record_followup_command(org_tag)?,
            &caller,
        )
        .await?;

    let request = |cursor: Option<Vec<u8>>| -> TestResult<v1::ReplayEventsRequest> {
        Ok(v1::ReplayEventsRequest {
            request_id: fresh_request_id_bytes()?,
            selection: Some(v1::EventSelection {
                event_name: "DocRecorded".to_owned(),
                partition: vec![v1::EventPartitionComponent {
                    name: "org_id".to_owned(),
                    value: Some(v1::Value {
                        kind: Some(v1::value::Kind::UuidValue(org_uuid_bytes(org_tag).to_vec())),
                    }),
                }],
                selected_fields: vec!["doc_id".to_owned(), "amount".to_owned()],
            }),
            after_event_id: cursor.is_none().then_some(v1::EventId {
                commit_sequence: after,
                event_ordinal: 0,
            }),
            page: Some(v1::PageRequest {
                limit: Some(10),
                cursor,
            }),
            observed_history_incarnation: 0,
        })
    };
    let first = h
        .client
        .replay_events(request(None)?, &caller)
        .await
        .map_err(|error| {
            format!("expected bounded progress inside the causal commit, got {error:?}")
        })?
        .page
        .ok_or("missing causal progress page")?;
    assert_eq!(
        first.disposition,
        v1::EventPageDisposition::BoundedProgress as i32
    );
    assert!(first.items.is_empty());
    assert!(!first.next_cursor.is_empty());
    let resumed = h
        .client
        .replay_events(request(Some(first.next_cursor))?, &caller)
        .await
        .map_err(|error| format!("resume the interrupted causal mapping: {error:?}"))?
        .page
        .ok_or("missing causal continuation")?;
    assert_eq!(resumed.items.len(), 1);
    assert_eq!(
        resumed.items[0].causing_event_id,
        Some(v1::EventId {
            commit_sequence: trigger,
            event_ordinal: 0,
        })
    );
    assert!(resumed.next_cursor.is_empty());
    h.shutdown().await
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
    let mut token_exposes_stored_ordinal = false;
    let mut noisy_reaction = None;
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
        if world_label == "noisy" {
            let mut stored_id = [0_u8; 12];
            stored_id[..8].copy_from_slice(&noisy_seq_a.to_be_bytes());
            stored_id[8..].copy_from_slice(&3_u32.to_be_bytes());
            token_exposes_stored_ordinal = reaction
                .causation_token()
                .windows(stored_id.len())
                .any(|bytes| bytes == stored_id);
        }
        let result = h
            .stable
            .execute_contextual_reaction(&sub, reaction, record_followup_command(501)?, caller)
            .await
            .map_err(|error| format!("{world_label} execute contextual reaction: {error:?}"))?;
        let replayed = h
            .stable
            .execute_contextual_reaction(&sub, reaction, record_followup_command(501)?, caller)
            .await
            .map_err(|error| format!("{world_label} replay contextual reaction: {error:?}"))?;
        assert!(!result.replayed);
        assert!(replayed.replayed);
        assert_eq!(result.commit_sequence, replayed.commit_sequence);
        if world_label == "noisy" {
            noisy_reaction = result.commit_sequence.and_then(CommitSequence::new);
        }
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
    let cause_clean = r_clean.items[2].causing_event_id;
    let cause_noisy = r_noisy.items[2].causing_event_id;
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
            .await
            .map_err(|error| format!("{label} replay after visible rank 0: {error:?}"))?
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

    let consume_causal_event = |name: &str| -> TestResult<v1::ConsumeEventStreamRequest> {
        Ok(v1::ConsumeEventStreamRequest {
            request_id: fresh_request_id_bytes()?,
            selection: Some(v1::EventConsumerSelection {
                reactive_module_hash: noisy.reactive_module_hash.to_vec(),
                operation_name: "DocStream".to_owned(),
                parameters: vec![v1::EventConsumerParameter {
                    name: "org_id".to_owned(),
                    value: Some(v1::Value {
                        kind: Some(v1::value::Kind::UuidValue(org_uuid_bytes(501).to_vec())),
                    }),
                }],
                consumer_name: name.to_owned(),
            }),
            batch_limit: 3,
            in_flight_limit: 4,
            lease_seconds: 60,
            maximum_wait_nanos: 0,
            progress_cursor: Vec::new(),
        })
    };
    let consumed = noisy
        .client
        .consume_event_stream(consume_causal_event("cause-visible")?, &c_noisy)
        .await
        .map_err(|error| format!("pull event with visible cause: {error:?}"))?;
    let cause = consumed
        .events
        .last()
        .and_then(|item| item.event.as_ref())
        .and_then(|event| event.causing_event_id.as_ref())
        .map(|id| (id.commit_sequence, id.event_ordinal));
    if consumed.events.len() != 3 || cause != Some((noisy_seq_a, 1)) {
        return Err(format!(
            "the protected consumer released causing_event_id {cause:?}; expected caller rank 1"
        )
        .into());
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
        .await
        .map_err(|error| format!("reassign causing event's row: {error:?}"))?;
    let after_hide = noisy
        .client
        .replay_events(replay_req()?, &c_noisy)
        .await
        .map_err(|error| format!("replay after hiding the cause: {error:?}"))?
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

    let consumed = noisy
        .client
        .consume_event_stream(consume_causal_event("cause-hidden")?, &c_noisy)
        .await
        .map_err(|error| format!("pull event with hidden cause: {error:?}"))?;
    let hidden_cause = consumed
        .events
        .last()
        .and_then(|item| item.event.as_ref())
        .and_then(|event| event.causing_event_id.as_ref());
    if consumed.events.len() != 2 || hidden_cause.is_some() {
        return Err(format!(
            "the protected consumer must withhold a hidden cause, got {hidden_cause:?}"
        )
        .into());
    }

    noisy
        .seed_items_range(
            &other_noisy,
            "frontier-hidden",
            501,
            OTHER_PRINCIPAL,
            100,
            2,
            "hidden",
            "frontier",
            0,
        )
        .await?;
    for (label, h, caller) in [
        ("clean", &mut clean, &c_clean),
        ("noisy", &mut noisy, &c_noisy),
    ] {
        let head = h
            .seed_items_range(
                caller,
                "frontier-visible",
                501,
                CALLER_C,
                1,
                1,
                "visible",
                "frontier",
                10,
            )
            .await?;
        let query = ProjectedQuery::new(
            ApplicationContract::Active,
            "item_metrics".to_owned(),
            ApplicationValue::Uuid(org_uuid(501)),
        )?
        .select(vec!["score".to_owned()])
        .limit(Some(4))
        .freshness(FreshnessPolicy::Available);
        let settle_by = std::time::Instant::now() + START_TIMEOUT;
        loop {
            match h.stable.execute_projected_query(query.clone(), caller).await? {
                ProjectedQueryOutcome::Ready { rows, frontier, commit_token, .. }
                    if frontier.position() == FrontierPosition::AppliedThrough(
                        CommitSequence::new(head).ok_or("missing application frontier")?,
                    ) =>
                {
                    let token = commit_token.ok_or("a sequenced projection must give a CommitToken")?;
                    assert_eq!(token.frontier(), frontier, "{label} frontier and token positions");
                    assert_eq!(rows.len(), 1, "{label} projected visible row count");
                    assert_eq!(rows[0].cells.first(), Some(&riffdb_types::CanonicalValue::I64(11)));
                    break;
                }
                ProjectedQueryOutcome::Ready { .. } | ProjectedQueryOutcome::Building { .. }
                    | ProjectedQueryOutcome::Lagging { .. }
                    if std::time::Instant::now() < settle_by => tokio::task::yield_now().await,
                other => return Err(format!("{label}: expected a sequenced visible projection at the sealed commit, got {other:?}").into()),
            }
        }
    }

    if token_exposes_stored_ordinal {
        return Err("the contextual token contains the stored triggering event ordinal".into());
    }
    let reaction = noisy_reaction.ok_or("missing committed contextual reaction")?;
    let trigger = CommitSequence::new(noisy_seq_a).ok_or("missing triggering commit")?;
    check_stored_contextual_cause(&mut noisy, reaction, trigger, 3, Some(1))
        .map_err(|error| format!("validate the reopened contextual outcome: {error:?}"))?;
    clean.shutdown().await?;
    noisy.shutdown().await
}

fn check_stored_contextual_cause(
    harness: &mut Harness,
    reaction: CommitSequence,
    trigger: CommitSequence,
    stored_ordinal: u32,
    released_rank: Option<u32>,
) -> TestResult<()> {
    use riffdb_storage_api::{
        AuthoritativePointReader, EvidencePageLimit, ReadableCapabilityDigestInventory,
        ReadableDigestKey, ReadableIdempotencyDigestInventory, StartupValidationInputs,
        StructuralEvidenceCursor, StructuralEvidenceOpen, StructuralEvidencePage,
        StructuralEvidenceSession,
    };
    use riffdb_types::{DigestKeyId, EventId, Timestamp};

    let mut process = harness.process.take().ok_or("missing running daemon")?;
    process.shutdown_cleanly(b"shutdown\n", STOP_TIMEOUT)?;
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?;
    let key = DigestKeyId::new(1).ok_or("missing fixture digest key")?;
    let inputs = StartupValidationInputs::new(
        Timestamp::new(i64::try_from(now.as_secs())?, now.subsec_nanos())?,
        ReadableCapabilityDigestInventory::new(vec![ReadableDigestKey::v1(key)])?,
        ReadableIdempotencyDigestInventory::new(vec![ReadableDigestKey::v1(key)])?,
    );
    let mut session = riffdb_storage_redb::RedbStore::open(&harness.database_path)?
        .begin_structural_evidence(inputs)?;
    let mut cursor =
        StructuralEvidenceCursor::start(session.database_id(), session.open_session_id());
    let limit = EvidencePageLimit::new(64).ok_or("missing evidence page limit")?;
    let end = loop {
        match session.read_structural_evidence(cursor, limit)? {
            StructuralEvidencePage::Page { findings, next, .. } => {
                assert!(
                    findings.is_empty(),
                    "unexpected structural findings {findings:?}"
                );
                cursor = next;
            }
            StructuralEvidencePage::ExactEnd(end) => break end,
        }
    };
    let (_, history) = riffdb_catalog::validate_catalog_history(&mut session)?.into_parts();
    let (_, _, _, dormant) = session.finish(end, history)?.into_parts();
    let ports = dormant.into_operational_after_catalog_validation()?;
    ports.wait_for_exact_locator_fixture_completion()?;
    let commit = ports
        .read_commit(reaction)?
        .ok_or("missing retained reaction commit")?;
    let provenance = ports
        .read_provenance(commit.provenance_id())?
        .ok_or("missing retained reaction provenance")?;
    let outcome = ports
        .read_stored_outcome(provenance.identity())?
        .ok_or("missing retained reaction outcome")?;
    let cause = outcome
        .causation()
        .ok_or("missing retained outcome causation")?;
    assert_eq!(
        cause.causing_event_id(),
        EventId::new(trigger, stored_ordinal)
    );
    assert_eq!(
        cause.released_event_id(),
        released_rank.map(|rank| EventId::new(trigger, rank)),
        "the reopened outcome must retain the rank released to the committing lineage",
    );
    Ok(())
}

async fn protected_projected_admission_bounds_hidden_and_visible_rows_independently()
-> TestResult<()> {
    let mut h = Harness::boot("protected-projected-admission").await?;
    let reader = h.issue_capability(CALLER_C, 0x77, true, 1_000).await?;
    let writer = h
        .issue_capability(OTHER_PRINCIPAL, 0x78, true, 65_535)
        .await?;
    let org = 212;
    h.seed_items_range(
        &reader,
        "projected-first",
        org,
        CALLER_C,
        1,
        1,
        "first",
        "projection",
        11,
    )
    .await?;
    h.seed_items_range(
        &writer,
        "projected-hidden",
        org,
        OTHER_PRINCIPAL,
        100,
        99_999,
        "hidden",
        "projection",
        0,
    )
    .await?;
    let last = h
        .seed_items_range(
            &reader,
            "projected-last",
            org,
            CALLER_C,
            200_000,
            1,
            "last",
            "projection",
            22,
        )
        .await?;
    let query = ProjectedQuery::new(
        ApplicationContract::Active,
        "item_metrics".to_owned(),
        ApplicationValue::Uuid(org_uuid(org)),
    )?
    .select(vec!["score".to_owned()])
    .limit(Some(4))
    .freshness(FreshnessPolicy::Available);
    let settle_by = std::time::Instant::now() + START_TIMEOUT;
    loop {
        match h
            .stable
            .execute_projected_query(query.clone(), &reader)
            .await
        {
            Ok(ProjectedQueryOutcome::Ready { frontier, rows, .. }) if matches!(frontier.position(), FrontierPosition::AppliedThrough(sequence) if sequence.get() >= last) =>
            {
                let values = rows.iter().map(|row| row.cells.first()).collect::<Vec<_>>();
                if values
                    != [
                        Some(&riffdb_types::CanonicalValue::I64(12)),
                        Some(&riffdb_types::CanonicalValue::I64(200_022)),
                    ]
                {
                    return Err(format!(
                        "protected projection returned unexpected cells {values:?}"
                    )
                    .into());
                }
                break;
            }
            Ok(
                ProjectedQueryOutcome::Ready { .. }
                | ProjectedQueryOutcome::Building { .. }
                | ProjectedQueryOutcome::Lagging { .. },
            ) if std::time::Instant::now() < settle_by => tokio::task::yield_now().await,
            other => {
                return Err(format!(
                    "projected admission refused 99,999 hidden and two visible rows: {other:?}"
                )
                .into());
            }
        }
    }
    h.shutdown().await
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
