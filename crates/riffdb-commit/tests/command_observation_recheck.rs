#![forbid(unsafe_code)]
#![cfg(feature = "test-fixtures")]
// req: RAP-007, RAP-011

//! ADR-0424 decision 4 at the commit crate's public boundary: the
//! transaction-current verifier re-proves every observation decision a
//! command took before evaluation. Relationship evidence is outside the read
//! set, so a grant or revocation staged ahead of the command in the same
//! writer group leaves its read set valid; only the recheck sees the changed
//! decision, rolls the candidate back and reevaluates it.
//!
//! The production coordinator runs with its evaluation pool under group
//! durability. A storage pause at the epoch open holds the writer on an
//! unrelated command while the relationship write and the protected read are
//! queued, so both are evaluated against the same predecessor state and
//! applied in FIFO order: the relationship write first.

use std::collections::BTreeMap;
use std::num::{NonZeroU16, NonZeroU32, NonZeroU64};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use riffdb_catalog::{
    ResolvedExecutablePlan, ValidatedContractBundle, resolve_executable_plan,
    validate_catalog_history,
};
use riffdb_commit::{
    AdministrationAuditInputView, AdministrationClock, AdministrationClockError, AdmissionClock,
    AdmissionClockError, ApplicationCommitNotificationError, ApplicationCommitNotificationSink,
    CommandExecutionError, CommandExecutionErrorKind, CommandExecutionPreparation,
    CommandExecutionResult, CommandExecutor, CommandIdempotencyInspectionRequest,
    CommandIdempotencyInspector, CommandRequestControl, CommittedOutcomeDisposition,
    CoordinatorWorkloadCapacity, PostEvaluationAuthorizationError, PostEvaluationCommandAuthorizer,
    ProvenanceIdSource, ProvenanceIdSourceError, RunningCommandCoordinator, ServiceUuidV7Source,
    ServiceUuidV7SourceError, changed_observation_rechecks_for_test,
    stage_before_next_selection_commit_for_test, take_before_selection_commit_result_for_test,
};
use riffdb_conflict::{ConflictManagerConfig, ShardedConflictManager};
use riffdb_contract_compiler::compile_contract_source;
use riffdb_contract_ir::RecordSchema;
use riffdb_idempotency::{
    IdempotencyDigestCandidatesV1, IdempotencyDigestError, IdempotencyDigestProvider,
};
use riffdb_invariant::derive_input_command_facts;
use riffdb_policy::{
    AgentSessionAdmissionPolicy, AuthorizationClock, AuthorizationClockError,
    AuthorizedCommandExecution, CommandExecutionClass, CurrentAuthorizer, Decision,
    NoopAuthorizationTelemetry, OperationRequest, UntrustedInvocationClaims,
};
use riffdb_storage_api::{
    ActiveCatalogPointerV1, AuditPrincipalV1, BootstrapDigestCandidatesV1,
    BootstrapServiceAuditStartV1, CapabilityBootstrapAdministrationRepository,
    CapabilityBootstrapIntentV1, CapabilityBootstrapResult, CapabilityRequestedRecordV1,
    CatalogActivationIntentV1, CatalogActivationResult, CatalogAdministrationRepository,
    EvidencePageLimit, ExecutablePlanRef, IdempotencyKeyDigest, ReadableCapabilityDigestInventory,
    ReadableDigestKey, ReadableIdempotencyDigestInventory, StartupValidationInputs,
    StructuralEvidenceCursor, StructuralEvidenceOpen, StructuralEvidencePage,
    StructuralEvidenceSession,
};
use riffdb_storage_redb::{
    RedbCheckpointTestPoint as Point, RedbDormantPorts, RedbOperationalPorts, RedbStore,
    RedbTestController,
};
use riffdb_testkit::authorization::{
    AuthorizationFixture, AuthorizationFixtureConfig, AuthorizationFixtureTimes,
};
use riffdb_testkit::scratch::ScratchDir;
use riffdb_types::{
    ActorId, ActorKind, ApplicationRoleHash, ApprovalId, Audience, CanonicalRecord, CanonicalValue,
    CapabilityGrantV1, CapabilityId, CapabilityPermissionKindV1, CapabilityPermissionV1,
    CapabilityPermissionsV1, CapabilityPrincipalFactsV1, CapabilityRowPolicyBindingV1,
    CapabilityRowPolicyGrantV1, CapabilityRowPolicyOperationV1, CapabilityTokenDigest,
    CommitSequence, DatabaseId, DigestKeyId, Environment, IdempotencyKey, PartitionScopeV1,
    ProvenanceId, RequestId, RowPolicyName, ServiceAuditLinkV1, ServiceAuditPhaseV1,
    ServiceAuditTargetV1, ServiceAuditTargetsV1, ServiceIngressKindV1, ServiceOperationV1,
    TenantScope, Timestamp,
};

#[path = "command_observation_recheck/cause_prefix.rs"]
mod cause_prefix;

const ENVIRONMENT: &str = "observation-recheck-test";
/// The test principal. `principal.id` is a uuid in the row policy.
const PRINCIPAL: &str = "018f0000-0000-7000-8000-000000000202";
const PRINCIPAL_UUID: [u8; 16] = [
    0x01, 0x8f, 0, 0, 0, 0, 0x70, 0, 0x80, 0, 0, 0, 0, 0, 0x02, 0x02,
];
const AUDIENCE: &str = "riffdb-observation-recheck";
const ORG: [u8; 16] = [0x41; 16];
const SECRET: &str = "visible-only-with-a-grant";

/// `Document` rows are unpublished, so the principal reads one only while a
/// `DocumentGrant` names it. `MarkDocumentSeen` reads the row and returns its
/// secret; the grant row is evidence of the policy, never part of the read
/// set.
const SOURCE: &str = r#"
contract ObservationRecheck version 1 {
  entity Document {
    key (org_id: uuid, doc_id: uuid)
    field published: bool
    field secret: string<64>
    delete_policy no_inbound
  }
  entity DocumentGrant {
    key (org_id: uuid, doc_id: uuid, subject_id: uuid)
    index by_document_subject (org_id, doc_id, subject_id)
    delete_policy no_inbound
  }
  entity Marker {
    key (org_id: uuid, marker_id: uuid)
    field seen: bool
  }
  aggregate Documents {
    root Document
    child DocumentGrant
    partition_by org_id
    conflict_key (org_id, doc_id)
  }
  aggregate Markers {
    root Marker
    partition_by org_id
    conflict_key (org_id, marker_id)
  }
  entity Vault {
    key (org_id: uuid, vault_id: uuid)
    field open: bool
    field blob: string<1000000>
  }
  aggregate Vaults {
    root Vault
    partition_by org_id
    conflict_key (org_id, vault_id)
  }
  entity Big {
    key (org_id: uuid, big_id: uuid)
    field body: string<1040000>
  }
  aggregate Bigs {
    root Big
    partition_by org_id
    conflict_key (org_id, big_id)
  }
  row policy VaultAccess on Vault {
    allow read when open == true
    allow create when open == false || open == true
  }
  command CreateVault {
    input request_key: string<128>
    input org_id: uuid
    input vault_id: uuid
    input open: bool
    input blob: string<1000000>
    idempotency_key request_key
    create Vault(org_id, vault_id) as vault else VaultExists {}
    set vault.open = open
    set vault.blob = blob
    return VaultCreated {}
  }
  command CreateBig {
    input request_key: string<128>
    input org_id: uuid
    input big_id: uuid
    input body: string<1040000>
    idempotency_key request_key
    create Big(org_id, big_id) as big else BigExists {}
    set big.body = body
    return BigCreated {}
  }
  command ReadAll {
    input request_key: string<128>
    input org_id: uuid
    input vault_id: uuid
    input marker_id: uuid
    input big0: uuid
    input big1: uuid
    input big2: uuid
    input big3: uuid
    input big4: uuid
    input big5: uuid
    input big6: uuid
    input big7: uuid
    input big8: uuid
    input big9: uuid
    input big10: uuid
    input big11: uuid
    input big12: uuid
    input big13: uuid
    input big14: uuid
    input big15: uuid
    idempotency_key request_key
    read Vault(org_id, vault_id) as vault else VaultMissing {}
    read Big(org_id, big0) as b0 else BigMissing {}
    read Big(org_id, big1) as b1 else BigMissing {}
    read Big(org_id, big2) as b2 else BigMissing {}
    read Big(org_id, big3) as b3 else BigMissing {}
    read Big(org_id, big4) as b4 else BigMissing {}
    read Big(org_id, big5) as b5 else BigMissing {}
    read Big(org_id, big6) as b6 else BigMissing {}
    read Big(org_id, big7) as b7 else BigMissing {}
    read Big(org_id, big8) as b8 else BigMissing {}
    read Big(org_id, big9) as b9 else BigMissing {}
    read Big(org_id, big10) as b10 else BigMissing {}
    read Big(org_id, big11) as b11 else BigMissing {}
    read Big(org_id, big12) as b12 else BigMissing {}
    read Big(org_id, big13) as b13 else BigMissing {}
    read Big(org_id, big14) as b14 else BigMissing {}
    read Big(org_id, big15) as b15 else BigMissing {}
    create Marker(org_id, marker_id) as marker else MarkerExists {}
    set marker.seen = true
    return ReadDone {}
  }
  row policy DocumentAccess on Document {
    allow read when published == true
      || exists DocumentGrant.by_document_subject(org_id, doc_id, principal.id)
    allow create when published == false
    allow delete when exists DocumentGrant.by_document_subject(org_id, doc_id, principal.id)
  }
  command CreateDocument {
    input request_key: string<128>
    input org_id: uuid
    input doc_id: uuid
    input secret: string<64>
    idempotency_key request_key
    create Document(org_id, doc_id) as stored else DocumentExists {}
    set stored.published = false
    set stored.secret = secret
    return Created {}
  }
  command GrantDocument {
    input request_key: string<128>
    input org_id: uuid
    input doc_id: uuid
    input subject_id: uuid
    idempotency_key request_key
    create DocumentGrant(org_id, doc_id, subject_id) as grant else GrantExists {}
    return Granted {}
  }
  command RevokeDocument {
    input request_key: string<128>
    input org_id: uuid
    input doc_id: uuid
    input subject_id: uuid
    idempotency_key request_key
    delete DocumentGrant(org_id, doc_id, subject_id) as grant else NoGrant {}
    return Revoked {}
  }
  command MarkDocumentSeen {
    input request_key: string<128>
    input org_id: uuid
    input doc_id: uuid
    input marker_id: uuid
    idempotency_key request_key
    read Document(org_id, doc_id) as doc else Missing {}
    create Marker(org_id, marker_id) as marker else MarkerExists {}
    set marker.seen = true
    return Marked { secret: doc.secret }
  }
  entity Folder {
    key (org_id: uuid, folder_id: uuid)
    field body: string<200000>
    delete_policy cascade {
      relationship Page.page_folder using Page.by_folder maximum 16
    }
  }
  entity Page {
    key (org_id: uuid, folder_id: uuid, page_id: uuid)
    field open: bool
    field body: string<200000>
    index by_folder (org_id, folder_id)
    reference page_folder (org_id, folder_id) -> Folder(org_id, folder_id)
    delete_policy no_inbound
  }
  aggregate Folders {
    root Folder
    child Page
    partition_by org_id
    conflict_key (org_id, folder_id)
  }
  row policy PageAccess on Page {
    allow read when open == true
    allow create when open == false || open == true
    allow update when open == false || open == true
    allow delete when open == false || open == true
  }
  command CreateFolder {
    input request_key: string<128>
    input org_id: uuid
    input folder_id: uuid
    input body: string<200000>
    idempotency_key request_key
    create Folder(org_id, folder_id) as folder else FolderExists {}
    set folder.body = body
    return FolderCreated {}
  }
  command CreatePage {
    input request_key: string<128>
    input org_id: uuid
    input folder_id: uuid
    input page_id: uuid
    input open: bool
    input body: string<200000>
    idempotency_key request_key
    read Folder(org_id, folder_id) as folder else FolderMissing {}
    create Page(org_id, folder_id, page_id) as page else PageExists {}
    set page.open = open
    set page.body = body
    return PageCreated {}
  }
  command ShrinkPage {
    input request_key: string<128>
    input org_id: uuid
    input folder_id: uuid
    input page_id: uuid
    idempotency_key request_key
    mutate Page(org_id, folder_id, page_id) as page else PageMissing {}
    overwrite page.body = "s"
    return PageShrunk {}
  }
  bulk command DeleteFolder {
    input request_key: string<128>
    input org_id: uuid
    input folder_ids: list<uuid, 1..1>
    input big0: uuid
    input big1: uuid
    input big2: uuid
    input big3: uuid
    input big4: uuid
    input big5: uuid
    input big6: uuid
    input big7: uuid
    input big8: uuid
    input big9: uuid
    input big10: uuid
    input big11: uuid
    idempotency_key request_key
    read Big(org_id, big0) as b0 else BigMissing {}
    read Big(org_id, big1) as b1 else BigMissing {}
    read Big(org_id, big2) as b2 else BigMissing {}
    read Big(org_id, big3) as b3 else BigMissing {}
    read Big(org_id, big4) as b4 else BigMissing {}
    read Big(org_id, big5) as b5 else BigMissing {}
    read Big(org_id, big6) as b6 else BigMissing {}
    read Big(org_id, big7) as b7 else BigMissing {}
    read Big(org_id, big8) as b8 else BigMissing {}
    read Big(org_id, big9) as b9 else BigMissing {}
    read Big(org_id, big10) as b10 else BigMissing {}
    read Big(org_id, big11) as b11 else BigMissing {}
    for folder_id in folder_ids {
      delete Folder(org_id, folder_id) as folder else FolderMissing {}
        cascade TooManyPages {}
    }
    return FolderDeleted {}
  }
  bulk command DeleteFolderBesideSixteenBigs {
    input request_key: string<128>
    input org_id: uuid
    input folder_ids: list<uuid, 1..1>
    input big0: uuid
    input big1: uuid
    input big2: uuid
    input big3: uuid
    input big4: uuid
    input big5: uuid
    input big6: uuid
    input big7: uuid
    input big8: uuid
    input big9: uuid
    input big10: uuid
    input big11: uuid
    input big12: uuid
    input big13: uuid
    input big14: uuid
    input big15: uuid
    idempotency_key request_key
    read Big(org_id, big0) as b0 else BigMissing {}
    read Big(org_id, big1) as b1 else BigMissing {}
    read Big(org_id, big2) as b2 else BigMissing {}
    read Big(org_id, big3) as b3 else BigMissing {}
    read Big(org_id, big4) as b4 else BigMissing {}
    read Big(org_id, big5) as b5 else BigMissing {}
    read Big(org_id, big6) as b6 else BigMissing {}
    read Big(org_id, big7) as b7 else BigMissing {}
    read Big(org_id, big8) as b8 else BigMissing {}
    read Big(org_id, big9) as b9 else BigMissing {}
    read Big(org_id, big10) as b10 else BigMissing {}
    read Big(org_id, big11) as b11 else BigMissing {}
    read Big(org_id, big12) as b12 else BigMissing {}
    read Big(org_id, big13) as b13 else BigMissing {}
    read Big(org_id, big14) as b14 else BigMissing {}
    read Big(org_id, big15) as b15 else BigMissing {}
    for folder_id in folder_ids {
      delete Folder(org_id, folder_id) as folder else FolderMissing {}
        cascade TooManyPages {}
    }
    return FolderDeleted {}
  }
  command CreateVaultBesideBigs {
    input request_key: string<128>
    input org_id: uuid
    input vault_id: uuid
    input big0: uuid
    input big1: uuid
    input big2: uuid
    input big3: uuid
    input big4: uuid
    input big5: uuid
    input big6: uuid
    input big7: uuid
    input big8: uuid
    input big9: uuid
    input big10: uuid
    input big11: uuid
    input big12: uuid
    input big13: uuid
    input big14: uuid
    input big15: uuid
    idempotency_key request_key
    read Big(org_id, big0) as b0 else BigMissing {}
    read Big(org_id, big1) as b1 else BigMissing {}
    read Big(org_id, big2) as b2 else BigMissing {}
    read Big(org_id, big3) as b3 else BigMissing {}
    read Big(org_id, big4) as b4 else BigMissing {}
    read Big(org_id, big5) as b5 else BigMissing {}
    read Big(org_id, big6) as b6 else BigMissing {}
    read Big(org_id, big7) as b7 else BigMissing {}
    read Big(org_id, big8) as b8 else BigMissing {}
    read Big(org_id, big9) as b9 else BigMissing {}
    read Big(org_id, big10) as b10 else BigMissing {}
    read Big(org_id, big11) as b11 else BigMissing {}
    read Big(org_id, big12) as b12 else BigMissing {}
    read Big(org_id, big13) as b13 else BigMissing {}
    read Big(org_id, big14) as b14 else BigMissing {}
    read Big(org_id, big15) as b15 else BigMissing {}
    create Vault(org_id, vault_id) as vault else VaultExists {}
    set vault.open = false
    set vault.blob = "v"
    return VaultCreated {}
  }
  entity Shelf {
    key (org_id: uuid, shelf_id: uuid)
    delete_policy cascade {
      relationship Card.card_shelf using Card.by_shelf maximum 4
    }
  }
  entity Card {
    key (org_id: uuid, shelf_id: uuid, card_id: uuid)
    field open: bool
    field removable: bool
    index by_shelf (org_id, shelf_id)
    reference card_shelf (org_id, shelf_id) -> Shelf(org_id, shelf_id)
    delete_policy no_inbound
  }
  aggregate Shelves {
    root Shelf
    child Card
    partition_by org_id
    conflict_key (org_id, shelf_id)
  }
  row policy CardAccess on Card {
    allow read when open == true
    allow create when open == false || open == true
    allow delete when removable == true
  }
  command CreateShelf {
    input request_key: string<128>
    input org_id: uuid
    input shelf_id: uuid
    idempotency_key request_key
    create Shelf(org_id, shelf_id) as shelf else ShelfExists {}
    return ShelfCreated {}
  }
  command CreateShelfCard {
    input request_key: string<128>
    input org_id: uuid
    input shelf_id: uuid
    input card_id: uuid
    input open: bool
    input removable: bool
    idempotency_key request_key
    read Shelf(org_id, shelf_id) as shelf else ShelfMissing {}
    create Card(org_id, shelf_id, card_id) as card else CardExists {}
    set card.open = open
    set card.removable = removable
    return CardCreated {}
  }
  bulk command DeleteShelf {
    input request_key: string<128>
    input org_id: uuid
    input shelf_ids: list<uuid, 1..1>
    idempotency_key request_key
    for shelf_id in shelf_ids {
      delete Shelf(org_id, shelf_id) as shelf else ShelfMissing {}
        cascade TooManyCards {}
    }
    return ShelfDeleted {}
  }
  entity Album {
    key (org_id: uuid, album_id: uuid)
    field body: string<800000>
    delete_policy cascade {
      relationship Photo.photo_album using Photo.by_album maximum 12
      relationship Sticker.sticker_album using Sticker.by_album maximum 12
      relationship Poster.poster_album using Poster.by_album maximum 2
    }
  }
  entity Poster {
    key (org_id: uuid, album_id: uuid, poster_id: uuid)
    field body: string<800000>
    index by_album (org_id, album_id)
    reference poster_album (org_id, album_id) -> Album(org_id, album_id)
    delete_policy no_inbound
  }
  entity Sticker {
    key (org_id: uuid, album_id: uuid, sticker_id: uuid)
    field open: bool
    field body: string<80000>
    index by_album (org_id, album_id)
    reference sticker_album (org_id, album_id) -> Album(org_id, album_id)
    delete_policy no_inbound
  }
  entity Photo {
    key (org_id: uuid, album_id: uuid, photo_id: uuid)
    field open: bool
    field title: string<64>
    field body: string<5000>
    index by_album (org_id, album_id)
    reference photo_album (org_id, album_id) -> Album(org_id, album_id)
    vector_field embedding(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    delete_policy no_inbound
  }
  aggregate Albums {
    root Album
    child Photo
    child Sticker
    child Poster
    partition_by org_id
    conflict_key (org_id, album_id)
  }
  row policy PhotoAccess on Photo {
    allow read when open == true
    allow create when open == false || open == true
    allow delete when open == false || open == true
  }
  row policy StickerAccess on Sticker {
    allow read when open == true
    allow create when open == false || open == true
    allow delete when open == false || open == true
  }
  entity Tag {
    key (org_id: uuid, tag_id: uuid)
    field title: string<64>
    field n: i64
    vector_field v0(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    vector_field v1(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    vector_field v2(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    vector_field v3(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    vector_field v4(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    vector_field v5(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    vector_field v6(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    vector_field v7(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    vector_field v8(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    vector_field v9(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    vector_field v10(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    vector_field v11(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    vector_field v12(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    vector_field v13(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    vector_field v14(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    vector_field v15(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    vector_field v16(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    vector_field v17(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    vector_field v18(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    vector_field v19(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    vector_field v20(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    vector_field v21(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    vector_field v22(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    vector_field v23(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    vector_field v24(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    vector_field v25(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    vector_field v26(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    vector_field v27(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    vector_field v28(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    vector_field v29(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    vector_field v30(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
    vector_field v31(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
  }
  aggregate Tags {
    root Tag
    partition_by org_id
    conflict_key (org_id, tag_id)
  }
  entity Label {
    key (org_id: uuid, label_id: uuid)
    field title: string<64>
    field n: i64
    vector_field v0(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
  }
  aggregate Labels {
    root Label
    partition_by org_id
    conflict_key (org_id, label_id)
  }
  command CreateAlbum {
    input request_key: string<128>
    input org_id: uuid
    input album_id: uuid
    input body: string<800000>
    idempotency_key request_key
    create Album(org_id, album_id) as album else AlbumExists {}
    set album.body = body
    return AlbumCreated {}
  }
  command CreatePhoto {
    input request_key: string<128>
    input org_id: uuid
    input album_id: uuid
    input photo_id: uuid
    input open: bool
    input body: string<5000>
    input embedding: vector<4>
    input model: string<128>
    input model_version: string<128>
    idempotency_key request_key
    read Album(org_id, album_id) as album else AlbumMissing {}
    create Photo(org_id, album_id, photo_id) as photo else PhotoExists {}
    set photo.open = open
    set photo.title = "t"
    set photo.body = body
    embed photo.embedding = embedding
      from (model, model_version)
    return PhotoCreated {}
  }
  command CreateSticker {
    input request_key: string<128>
    input org_id: uuid
    input album_id: uuid
    input sticker_id: uuid
    input open: bool
    input body: string<80000>
    idempotency_key request_key
    read Album(org_id, album_id) as album else AlbumMissing {}
    create Sticker(org_id, album_id, sticker_id) as sticker else StickerExists {}
    set sticker.open = open
    set sticker.body = body
    return StickerCreated {}
  }
  command CreatePoster {
    input request_key: string<128>
    input org_id: uuid
    input album_id: uuid
    input poster_id: uuid
    input body: string<800000>
    idempotency_key request_key
    read Album(org_id, album_id) as album else AlbumMissing {}
    create Poster(org_id, album_id, poster_id) as poster else PosterExists {}
    set poster.body = body
    return PosterCreated {}
  }
  bulk command DeleteAlbum {
    input request_key: string<128>
    input org_id: uuid
    input album_ids: list<uuid, 1..1>
    idempotency_key request_key
    for album_id in album_ids {
      delete Album(org_id, album_id) as album else AlbumMissing {}
        cascade TooManyChildren {}
    }
    return AlbumDeleted {}
  }
  command CreateTag {
    input request_key: string<128>
    input org_id: uuid
    input tag_id: uuid
    input embedding: vector<4>
    input model: string<128>
    input model_version: string<128>
    idempotency_key request_key
    create Tag(org_id, tag_id) as tag else TagExists {}
    set tag.title = "t"
    set tag.n = 0
    embed tag.v0 = embedding
      from (model, model_version)
    embed tag.v1 = embedding
      from (model, model_version)
    embed tag.v2 = embedding
      from (model, model_version)
    embed tag.v3 = embedding
      from (model, model_version)
    embed tag.v4 = embedding
      from (model, model_version)
    embed tag.v5 = embedding
      from (model, model_version)
    embed tag.v6 = embedding
      from (model, model_version)
    embed tag.v7 = embedding
      from (model, model_version)
    embed tag.v8 = embedding
      from (model, model_version)
    embed tag.v9 = embedding
      from (model, model_version)
    embed tag.v10 = embedding
      from (model, model_version)
    embed tag.v11 = embedding
      from (model, model_version)
    embed tag.v12 = embedding
      from (model, model_version)
    embed tag.v13 = embedding
      from (model, model_version)
    embed tag.v14 = embedding
      from (model, model_version)
    embed tag.v15 = embedding
      from (model, model_version)
    embed tag.v16 = embedding
      from (model, model_version)
    embed tag.v17 = embedding
      from (model, model_version)
    embed tag.v18 = embedding
      from (model, model_version)
    embed tag.v19 = embedding
      from (model, model_version)
    embed tag.v20 = embedding
      from (model, model_version)
    embed tag.v21 = embedding
      from (model, model_version)
    embed tag.v22 = embedding
      from (model, model_version)
    embed tag.v23 = embedding
      from (model, model_version)
    embed tag.v24 = embedding
      from (model, model_version)
    embed tag.v25 = embedding
      from (model, model_version)
    embed tag.v26 = embedding
      from (model, model_version)
    embed tag.v27 = embedding
      from (model, model_version)
    embed tag.v28 = embedding
      from (model, model_version)
    embed tag.v29 = embedding
      from (model, model_version)
    embed tag.v30 = embedding
      from (model, model_version)
    embed tag.v31 = embedding
      from (model, model_version)
    return TagCreated {}
  }
  command CreateLabel {
    input request_key: string<128>
    input org_id: uuid
    input label_id: uuid
    input embedding: vector<4>
    input model: string<128>
    input model_version: string<128>
    idempotency_key request_key
    create Label(org_id, label_id) as label else LabelExists {}
    set label.title = "t"
    set label.n = 0
    embed label.v0 = embedding
      from (model, model_version)
    return LabelCreated {}
  }
}
"#;

const COMMANDS: [&str; 23] = [
    "CreateVault",
    "CreateBig",
    "ReadAll",
    "CreateDocument",
    "GrantDocument",
    "RevokeDocument",
    "MarkDocumentSeen",
    "CreateFolder",
    "CreatePage",
    "ShrinkPage",
    "DeleteFolder",
    "DeleteFolderBesideSixteenBigs",
    "CreateVaultBesideBigs",
    "CreateShelf",
    "CreateShelfCard",
    "DeleteShelf",
    "CreateAlbum",
    "CreatePhoto",
    "CreateSticker",
    "CreatePoster",
    "DeleteAlbum",
    "CreateTag",
    "CreateLabel",
];

struct RecheckDatabase {
    /// Each test's own capability, so fixture-only counters keyed by
    /// capability never mix tests running on other threads.
    capability_seed: u8,
    path: PathBuf,
    extent_profile: riffdb_storage_redb::JournalExtentProfile,
    checked_bundle: ValidatedContractBundle,
    plans: BTreeMap<&'static str, ResolvedExecutablePlan>,
    request_counter: AtomicU64,
    _scratch: ScratchDir,
}

impl RecheckDatabase {
    fn create(label: &str, capability_seed: u8) -> Self {
        Self::create_with(label, capability_seed, None)
    }

    /// The fixture contract, with `generated` (a command's name and source)
    /// added to it when given.
    fn create_with(
        label: &str,
        capability_seed: u8,
        generated: Option<(&'static str, &str)>,
    ) -> Self {
        let names = generated.map(|(name, _)| vec![name]).unwrap_or_default();
        Self::create_in(
            label,
            capability_seed,
            &names,
            generated.map(|(_, source)| source),
            riffdb_storage_redb::JournalExtentProfile::Standard,
        )
    }

    /// The fixture contract with `source` added, its `names` commands
    /// resolved, on a store of `extent_profile`.
    fn create_in(
        label: &str,
        capability_seed: u8,
        names: &[&'static str],
        source: Option<&str>,
        extent_profile: riffdb_storage_redb::JournalExtentProfile,
    ) -> Self {
        let source = match source {
            Some(command) => {
                let end = SOURCE.rfind('}').expect("contract end");
                format!("{}{command}\n{}", &SOURCE[..end], &SOURCE[end..])
            }
            None => SOURCE.to_owned(),
        };
        Self::create_from_source_in(label, capability_seed, names, &source, extent_profile)
    }

    fn create_from_source_in(
        label: &str,
        capability_seed: u8,
        names: &[&'static str],
        source: &str,
        extent_profile: riffdb_storage_redb::JournalExtentProfile,
    ) -> Self {
        let scratch = ScratchDir::new(&format!("observation-recheck-{label}")).expect("scratch");
        let path = scratch.join("recheck.redb");
        let checked_bundle = ValidatedContractBundle::from_compiler_bundle(
            compile_contract_source(source).expect("compile ObservationRecheck"),
        )
        .expect("validate bundle");

        let mut store = RedbStore::open_with_commit_and_extent_profile(
            &path,
            riffdb_storage_redb::RedbCommitProfile::Standard,
            extent_profile,
        )
        .expect("create redb store");
        store
            .initialize_database(database_id())
            .expect("initialize database");
        let mut ports = open_operational(store);
        // The verifier matches the stored capability record, so the
        // principal's capability is persisted exactly as it authenticates.
        let bootstrap = CapabilityBootstrapIntentV1::new(
            authorization_fixture(&checked_bundle, capability_seed)
                .authenticated_principal()
                .capability_id(),
            CapabilityRequestedRecordV1::new(
                database_id(),
                environment(),
                ActorId::new(PRINCIPAL).expect("principal"),
                ActorKind::Human,
                NonZeroU32::new(200).expect("lifetime"),
                vec![Audience::new(AUDIENCE).expect("audience")],
                principal_grant(&checked_bundle),
            )
            .expect("requested capability record"),
            BootstrapDigestCandidatesV1::new(vec![token_digest(0x5a)], token_digest(0x5a))
                .expect("bootstrap digests"),
            timestamp(100),
            timestamp(300),
            BootstrapServiceAuditStartV1::new(
                request_id_from_counter(2),
                timestamp(100),
                ServiceIngressKindV1::Grpc,
                ServiceAuditTargetsV1::new([ServiceAuditTargetV1::Capability(
                    authorization_fixture(&checked_bundle, capability_seed)
                        .authenticated_principal()
                        .capability_id(),
                )])
                .expect("bootstrap target"),
                None,
            )
            .expect("bootstrap audit start"),
        )
        .expect("bootstrap intent");
        assert!(matches!(
            ports
                .bootstrap_capability(&bootstrap)
                .expect("persist the principal's capability"),
            CapabilityBootstrapResult::BootstrapCreated { .. }
        ));
        let stored_bundle = checked_bundle.to_stored().expect("encode stored bundle");
        let activation = ports
            .activate_catalog(&CatalogActivationIntentV1::new(
                None,
                stored_bundle.clone(),
                request_id_from_counter(1),
                catalog_principal(),
                timestamp(1_700_000_000),
                None,
            ))
            .expect("activate ObservationRecheck bundle");
        assert!(matches!(
            activation,
            CatalogActivationResult::Activated { active, .. }
                if active == ActiveCatalogPointerV1::from_bundle(&stored_bundle)
        ));
        let plans = COMMANDS
            .into_iter()
            .chain(names.iter().copied())
            .map(|name| {
                let plan = checked_bundle
                    .bundle()
                    .commands()
                    .iter()
                    .find(|plan| plan.name() == name)
                    .expect("fixture command");
                let reference = ExecutablePlanRef::new(
                    checked_bundle.lineage().clone(),
                    checked_bundle.contract_version(),
                    checked_bundle.bundle_hash(),
                    plan.command_id(),
                    plan.plan_hash(),
                );
                (
                    name,
                    resolve_executable_plan(&ports, &reference).expect("resolve plan"),
                )
            })
            .collect();
        drop(ports);
        Self {
            capability_seed,
            path,
            extent_profile,
            checked_bundle,
            plans,
            request_counter: AtomicU64::new(10),
            _scratch: scratch,
        }
    }

    fn open_with_controller(&self, controller: RedbTestController) -> RedbOperationalPorts {
        if self.extent_profile != riffdb_storage_redb::JournalExtentProfile::Standard {
            drop(controller);
            return open_operational(
                RedbStore::open_with_commit_and_extent_profile(
                    &self.path,
                    riffdb_storage_redb::RedbCommitProfile::Standard,
                    self.extent_profile,
                )
                .expect("open database in its extent profile"),
            );
        }
        open_operational(
            RedbStore::open_with_test_controller(&self.path, controller)
                .expect("open database with a storage schedule"),
        )
    }

    fn outcome_name(&self, command: &str, outcome: &CommandExecutionResult) -> String {
        let CommandExecutionResult::Committed(committed) = outcome else {
            panic!("{command} must commit a business outcome, got {outcome:?}");
        };
        let outcome_id = committed.stored_outcome().declared_outcome().outcome_id();
        self.checked_bundle
            .bundle()
            .commands()
            .iter()
            .find(|plan| plan.name() == command)
            .expect("fixture command")
            .outcomes()
            .iter()
            .find(|candidate| candidate.id() == outcome_id)
            .expect("declared outcome")
            .name()
            .to_owned()
    }

    async fn prepare(
        &self,
        inspector: &CommandIdempotencyInspector,
        command: &'static str,
        key_text: String,
        fields: Vec<(&'static str, CanonicalValue)>,
    ) -> CommandExecutionPreparation {
        self.prepare_with_capability_seed(
            inspector,
            command,
            key_text,
            fields,
            self.capability_seed,
        )
        .await
    }

    async fn prepare_with_capability_seed(
        &self,
        inspector: &CommandIdempotencyInspector,
        command: &'static str,
        key_text: String,
        fields: Vec<(&'static str, CanonicalValue)>,
        capability_seed: u8,
    ) -> CommandExecutionPreparation {
        self.prepare_with_authorizer(
            inspector,
            command,
            key_text,
            fields,
            capability_seed,
            |authorizer| Box::new(authorizer),
        )
        .await
    }

    async fn prepare_with_authorizer(
        &self,
        inspector: &CommandIdempotencyInspector,
        command: &'static str,
        key_text: String,
        fields: Vec<(&'static str, CanonicalValue)>,
        capability_seed: u8,
        wrap: impl FnOnce(CommandAuthorizer) -> Box<dyn PostEvaluationCommandAuthorizer>,
    ) -> CommandExecutionPreparation {
        let resolved = &self.plans[command];
        let plan = resolved.plan();
        let reference = resolved.reference();
        let mut fields = fields;
        fields.push((
            "request_key",
            CanonicalValue::string(&key_text).expect("request key"),
        ));
        let input = input_record(plan.input().record(), fields);
        let facts = derive_input_command_facts(plan, input.clone()).expect("input facts");
        let caller_key = IdempotencyKey::new(&key_text).expect("caller key");
        let inspected = inspector
            .inspect(CommandIdempotencyInspectionRequest::new(
                database_id(),
                environment(),
                TenantScope::Global,
                ActorId::new(PRINCIPAL).expect("principal"),
                reference.contract_lineage().clone(),
                reference.command_id(),
                caller_key,
            ))
            .await
            .expect("inspect idempotency");
        let idempotency = inspected
            .confirm_selected_plan(
                &input,
                plan.idempotency_input().expect("idempotency input"),
                reference.clone(),
            )
            .expect("confirm selected plan");
        let request_id =
            request_id_from_counter(self.request_counter.fetch_add(1, Ordering::Relaxed));
        let authorize = CommandAuthorizer {
            capability_seed,
            bundle: self.checked_bundle.clone(),
            command,
            partition: facts.partition_key().clone(),
        };
        let (control, _cancellation) = CommandRequestControl::new(
            Instant::now()
                .checked_add(Duration::from_secs(30))
                .expect("deadline"),
        );
        CommandExecutionPreparation::new(
            database_id(),
            &environment(),
            resolved.clone(),
            input,
            idempotency,
            facts,
            authorize.authorize().expect("authorize command"),
            request_id,
            ServiceIngressKindV1::Grpc,
            control,
        )
        .expect("command preparation")
        .with_audited_lifecycle(Box::new(StartedCommandAuditInput::new(
            request_id,
            authorization_fixture(&self.checked_bundle, capability_seed)
                .authenticated_principal()
                .capability_id(),
        )))
        .expect("audited lifecycle")
        .with_post_evaluation_authorizer(wrap(authorize))
        .expect("post-evaluation authorizer")
    }
}

/// One coordinator over the production evaluation pool, group durability,
/// and a storage schedule that can hold the writer at an epoch open.
struct Harness {
    database: RecheckDatabase,
    coordinator: Option<RunningCommandCoordinator>,
    executor: CommandExecutor,
    inspector: CommandIdempotencyInspector,
    runtime: tokio::runtime::Runtime,
    // Dropped after the coordinator fields above are released, so a failed
    // assertion never leaves a storage worker paused at shutdown.
    pauses: riffdb_storage_redb::RedbCheckpointTestSchedule,
}

impl Harness {
    fn capability(&self) -> CapabilityId {
        authorization_fixture(&self.database.checked_bundle, self.database.capability_seed)
            .authenticated_principal()
            .capability_id()
    }

    fn new(label: &str, capability_seed: u8) -> Self {
        Self::with_database(RecheckDatabase::create(label, capability_seed))
    }

    /// A harness whose contract adds the generated command `name`.
    fn with_generated(label: &str, capability_seed: u8, name: &'static str, source: &str) -> Self {
        Self::with_database(RecheckDatabase::create_with(
            label,
            capability_seed,
            Some((name, source)),
        ))
    }

    fn with_database(database: RecheckDatabase) -> Self {
        Self::with_database_on(database, true)
    }

    /// A harness whose writer evaluates in `parallel` (detached groups) or
    /// serially (each command staged into the open epoch), both under group
    /// durability.
    fn with_database_on(database: RecheckDatabase, parallel: bool) -> Self {
        Self::with_database_capacity(database, parallel, 16)
    }

    fn with_database_capacity(database: RecheckDatabase, parallel: bool, capacity: u16) -> Self {
        let (controller, pauses) = RedbTestController::checkpoint_schedule();
        let ports = database.open_with_controller(controller);
        if !parallel {
            let coordinator = RunningCommandCoordinator::start(
                CoordinatorWorkloadCapacity::new(capacity).expect("capacity"),
                riffdb_commit::CoordinatorDurability::Group,
                ports,
                Arc::new(
                    ShardedConflictManager::new(ConflictManagerConfig::default())
                        .expect("conflict manager"),
                ),
                Arc::new(FixedClock(timestamp(1_700_000_010))),
                Arc::new(SequentialUuidV7Source::new(0x200)),
                Arc::new(FixedClock(timestamp(1_700_000_010))),
                Arc::new(FixedClock(timestamp(200))),
                Arc::new(SequentialUuidV7Source::new(0x800)),
                Arc::new(NoopCommitNotifications),
            )
            .expect("start coordinator");
            return Self::around(database, coordinator, pauses);
        }
        let reads = ports.shared_ports();
        let coordinator = RunningCommandCoordinator::start_with_parallel_evaluation_fixture(
            CoordinatorWorkloadCapacity::new(capacity).expect("capacity"),
            ports,
            reads,
            Arc::new(
                ShardedConflictManager::new(ConflictManagerConfig::default())
                    .expect("conflict manager"),
            ),
            Arc::new(FixedClock(timestamp(1_700_000_010))),
            Arc::new(SequentialUuidV7Source::new(0x200)),
            Arc::new(FixedClock(timestamp(1_700_000_010))),
            Arc::new(FixedClock(timestamp(200))),
            Arc::new(SequentialUuidV7Source::new(0x800)),
            Arc::new(NoopCommitNotifications),
        )
        .expect("start coordinator");
        Self::around(database, coordinator, pauses)
    }

    fn around(
        database: RecheckDatabase,
        coordinator: RunningCommandCoordinator,
        pauses: riffdb_storage_redb::RedbCheckpointTestSchedule,
    ) -> Self {
        let executor = coordinator.command_executor();
        let inspector =
            coordinator.command_idempotency_inspector(Arc::new(DeterministicKeyDigests));
        Self {
            database,
            coordinator: Some(coordinator),
            executor,
            inspector,
            runtime: tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .expect("runtime"),
            pauses,
        }
    }

    fn prepare(
        &self,
        command: &'static str,
        fields: Vec<(&'static str, CanonicalValue)>,
    ) -> CommandExecutionPreparation {
        let key = format!(
            "{command}-{}",
            self.database.request_counter.load(Ordering::Relaxed)
        );
        self.prepare_with_key(command, key, fields)
    }

    fn prepare_with_key(
        &self,
        command: &'static str,
        key: String,
        fields: Vec<(&'static str, CanonicalValue)>,
    ) -> CommandExecutionPreparation {
        self.runtime
            .block_on(self.database.prepare(&self.inspector, command, key, fields))
    }

    fn prepare_with_capability_seed(
        &self,
        command: &'static str,
        key: String,
        fields: Vec<(&'static str, CanonicalValue)>,
        capability_seed: u8,
    ) -> CommandExecutionPreparation {
        self.runtime
            .block_on(self.database.prepare_with_capability_seed(
                &self.inspector,
                command,
                key,
                fields,
                capability_seed,
            ))
    }

    fn execute(
        &self,
        preparation: CommandExecutionPreparation,
    ) -> Result<CommandExecutionResult, CommandExecutionError> {
        self.runtime.block_on(async {
            self.executor
                .reserve_capacity()
                .await
                .expect("capacity")
                .submit(preparation)
                .expect("submit")
                .completion()
                .await
        })
    }

    /// Holds the writer at the epoch open of an unrelated command, queues a
    /// duplicate of it, then `first` and `second`, and releases the writer.
    /// The dispatcher forms one group of the three queued commands. The
    /// duplicate shares the held command's idempotency identity, so the
    /// writer first drains the held unit's publication and evaluates the
    /// group against the published state (the duplicate replays). `first`
    /// and `second` are then evaluated in parallel against the same state
    /// and staged in FIFO order: `first`'s write precedes `second`'s
    /// verifier in the same write transaction.
    fn execute_queued_behind_held_writer(
        &self,
        (holder, duplicate): (CommandExecutionPreparation, CommandExecutionPreparation),
        first: CommandExecutionPreparation,
        second: CommandExecutionPreparation,
    ) -> [CommandExecutionResult; 4] {
        self.try_execute_queued_behind_held_writer((holder, duplicate), first, second)
            .map(|result| result.expect("command completes"))
    }

    fn try_execute_queued_behind_held_writer(
        &self,
        (holder, duplicate): (CommandExecutionPreparation, CommandExecutionPreparation),
        first: CommandExecutionPreparation,
        second: CommandExecutionPreparation,
    ) -> [Result<CommandExecutionResult, CommandExecutionError>; 4] {
        self.pauses.arm(Point::BeforeCommandApply);
        let submit = |preparation| {
            self.runtime
                .block_on(self.executor.reserve_capacity())
                .expect("capacity")
                .submit(preparation)
                .expect("submit")
        };
        let held = submit(holder);
        self.pauses.wait(Point::BeforeCommandApply);
        let duplicate = submit(duplicate);
        let first = submit(first);
        let second = submit(second);
        self.pauses.release(Point::BeforeCommandApply);
        [held, duplicate, first, second].map(|receipt| self.runtime.block_on(receipt.completion()))
    }

    /// Holds the writer at the epoch open of an unrelated command, queues a
    /// duplicate of it and then `group` in order, and releases the writer:
    /// the dispatcher forms one group of every queued command. Returns the
    /// held command's answer, the duplicate's, and each of `group`'s.
    fn execute_group_behind_held_writer(
        &self,
        (holder, duplicate): (CommandExecutionPreparation, CommandExecutionPreparation),
        group: Vec<CommandExecutionPreparation>,
    ) -> Vec<CommandExecutionResult> {
        self.pauses.arm(Point::BeforeCommandApply);
        let submit = |preparation| {
            self.runtime
                .block_on(self.executor.reserve_capacity())
                .expect("capacity")
                .submit(preparation)
                .expect("submit")
        };
        let held = submit(holder);
        self.pauses.wait(Point::BeforeCommandApply);
        let mut receipts = vec![held, submit(duplicate)];
        receipts.extend(group.into_iter().map(submit));
        self.pauses.release(Point::BeforeCommandApply);
        receipts
            .into_iter()
            .map(|receipt| {
                self.runtime
                    .block_on(receipt.completion())
                    .expect("command completes")
            })
            .collect()
    }

    fn create_document(&self, doc: u8) {
        let created = self
            .execute(self.prepare(
                "CreateDocument",
                vec![
                    ("org_id", CanonicalValue::Uuid(ORG)),
                    ("doc_id", CanonicalValue::Uuid([doc; 16])),
                    ("secret", CanonicalValue::string(SECRET).expect("secret")),
                ],
            ))
            .expect("CreateDocument completes");
        assert_eq!(
            self.database.outcome_name("CreateDocument", &created),
            "Created"
        );
    }

    fn grant(&self, command: &'static str, doc: u8) -> CommandExecutionPreparation {
        self.prepare(
            command,
            vec![
                ("org_id", CanonicalValue::Uuid(ORG)),
                ("doc_id", CanonicalValue::Uuid([doc; 16])),
                ("subject_id", CanonicalValue::Uuid(PRINCIPAL_UUID)),
            ],
        )
    }

    fn mark_seen(&self, doc: u8, marker: u8) -> CommandExecutionPreparation {
        self.prepare(
            "MarkDocumentSeen",
            vec![
                ("org_id", CanonicalValue::Uuid(ORG)),
                ("doc_id", CanonicalValue::Uuid([doc; 16])),
                ("marker_id", CanonicalValue::Uuid([marker; 16])),
            ],
        )
    }

    /// An unrelated command and an exact duplicate of it.
    fn holder(&self, doc: u8) -> (CommandExecutionPreparation, CommandExecutionPreparation) {
        let key = format!("holder-{doc}");
        let fields = || {
            vec![
                ("org_id", CanonicalValue::Uuid(ORG)),
                ("doc_id", CanonicalValue::Uuid([doc; 16])),
                ("secret", CanonicalValue::string("holder").expect("secret")),
            ]
        };
        (
            self.prepare_with_key("CreateDocument", key.clone(), fields()),
            self.prepare_with_key("CreateDocument", key, fields()),
        )
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        // Release every pause before the coordinator joins its writer.
        self.pauses.release(Point::BeforeCommandApply);
        if let Some(coordinator) = self.coordinator.take()
            && !std::thread::panicking()
        {
            coordinator.shutdown().expect("coordinator drains");
        }
    }
}

fn assert_holder_and_replay(
    harness: &Harness,
    held: &CommandExecutionResult,
    replayed: &CommandExecutionResult,
) {
    assert_eq!(
        harness.database.outcome_name("CreateDocument", held),
        "Created"
    );
    let CommandExecutionResult::Committed(replay) = replayed else {
        panic!("the duplicate replays the held command, got {replayed:?}");
    };
    assert_eq!(replay.disposition(), CommittedOutcomeDisposition::Replay);
    assert_eq!(committed_sequence(held), committed_sequence(replayed));
}

fn committed_sequence(result: &CommandExecutionResult) -> CommitSequence {
    let CommandExecutionResult::Committed(committed) = result else {
        panic!("expected a committed outcome, got {result:?}");
    };
    committed.stored_outcome().commit_sequence()
}

fn returned_secret(result: &CommandExecutionResult) -> Option<String> {
    let CommandExecutionResult::Committed(committed) = result else {
        panic!("expected a committed outcome, got {result:?}");
    };
    committed
        .stored_outcome()
        .declared_outcome()
        .value()
        .fields()
        .iter()
        .find_map(|(_, value)| match value {
            CanonicalValue::String(text) => Some(text.as_str().to_owned()),
            _ => None,
        })
}

// req: RAP-007, RAP-011
#[test]
fn a_visibility_change_before_commit_reevaluates_the_command() {
    const DOCUMENT: u8 = 0x11;
    let harness = Harness::new("visibility-change", 0x51);
    harness.create_document(DOCUMENT);

    // Without a grant the unpublished row is hidden: MarkDocumentSeen
    // answers Missing, exactly as for a missing key.
    let hidden = harness
        .execute(harness.mark_seen(DOCUMENT, 0x21))
        .expect("MarkDocumentSeen completes");
    assert_eq!(
        harness.database.outcome_name("MarkDocumentSeen", &hidden),
        "Missing"
    );

    // A grant staged ahead of the read in the same writer group. The read
    // was evaluated while the row was hidden; its read set (the Document
    // version and the Marker's absence) is unchanged by the grant, so only
    // the recheck can see that the row became visible before commit.
    let rechecks = changed_observation_rechecks_for_test(harness.capability());
    let [held, replayed, granted, seen] = harness.execute_queued_behind_held_writer(
        harness.holder(0x12),
        harness.grant("GrantDocument", DOCUMENT),
        harness.mark_seen(DOCUMENT, 0x22),
    );
    assert_holder_and_replay(&harness, &held, &replayed);
    assert_eq!(
        harness.database.outcome_name("GrantDocument", &granted),
        "Granted"
    );
    assert!(committed_sequence(&granted) < committed_sequence(&seen));
    assert_eq!(
        harness.database.outcome_name("MarkDocumentSeen", &seen),
        "Marked",
        "a command committed after the grant must be reevaluated and see the row"
    );
    assert_eq!(returned_secret(&seen).as_deref(), Some(SECRET));
    assert_eq!(
        changed_observation_rechecks_for_test(harness.capability()),
        rechecks + 1,
        "the verifier found the changed decision once and the command reevaluated"
    );

    // The reverse: a revocation staged ahead of a read that was evaluated
    // while the row was visible. Releasing the secret would disclose a row
    // the principal could no longer read when the command committed.
    let rechecks = changed_observation_rechecks_for_test(harness.capability());
    let [held, replayed, revoked, after] = harness.execute_queued_behind_held_writer(
        harness.holder(0x13),
        harness.grant("RevokeDocument", DOCUMENT),
        harness.mark_seen(DOCUMENT, 0x23),
    );
    assert_holder_and_replay(&harness, &held, &replayed);
    assert_eq!(
        harness.database.outcome_name("RevokeDocument", &revoked),
        "Revoked"
    );
    assert!(committed_sequence(&revoked) < committed_sequence(&after));
    assert_eq!(
        harness.database.outcome_name("MarkDocumentSeen", &after),
        "Missing",
        "a command committed after the revocation must be reevaluated and not see the row"
    );
    assert_eq!(returned_secret(&after), None);
    assert_eq!(
        changed_observation_rechecks_for_test(harness.capability()),
        rechecks + 1,
        "the verifier found the changed decision once and the command reevaluated"
    );
}

fn principal_grant(bundle: &ValidatedContractBundle) -> CapabilityGrantV1 {
    let lineage = bundle.lineage().clone();
    let role = ApplicationRoleHash::from_bytes([0x63; 32]);
    let mut permissions = bundle
        .bundle()
        .commands()
        .iter()
        .map(|plan| CapabilityPermissionV1::InvokeCommand(lineage.clone(), plan.command_id()))
        .collect::<Vec<_>>();
    permissions.push(CapabilityPermissionV1::ApplicationRoleIdentity(role));
    permissions.push(cause_prefix::permission(lineage.clone()));
    permissions.push(
        CapabilityPermissionV1::unparameterized(CapabilityPermissionKindV1::AdministerCapabilities)
            .expect("administer permission"),
    );
    let document = bundle
        .bundle()
        .schema()
        .entities()
        .iter()
        .find(|entity| entity.name() == "Document")
        .expect("Document entity")
        .id();
    let vault = bundle
        .bundle()
        .schema()
        .entities()
        .iter()
        .find(|entity| entity.name() == "Vault")
        .expect("Vault entity")
        .id();
    let card = bundle
        .bundle()
        .schema()
        .entities()
        .iter()
        .find(|entity| entity.name() == "Card")
        .expect("Card entity")
        .id();
    let page = bundle
        .bundle()
        .schema()
        .entities()
        .iter()
        .find(|entity| entity.name() == "Page")
        .expect("Page entity")
        .id();
    let entity = |name: &str| {
        bundle
            .bundle()
            .schema()
            .entities()
            .iter()
            .find(|entity| entity.name() == name)
            .unwrap_or_else(|| panic!("{name} entity"))
            .id()
    };
    let album_children = ["Photo", "Sticker"].map(|name| {
        CapabilityRowPolicyBindingV1::new(
            lineage.clone(),
            RowPolicyName::new(format!("{name}Access")).expect("policy"),
            entity(name),
            vec![
                CapabilityRowPolicyOperationV1::Read,
                CapabilityRowPolicyOperationV1::Create,
                CapabilityRowPolicyOperationV1::Delete,
            ],
        )
        .expect("row policy binding")
    });
    let extra_cascade_child = bundle
        .bundle()
        .schema()
        .entities()
        .iter()
        .find(|candidate| candidate.name() == "CrateItem")
        .map(|candidate| {
            CapabilityRowPolicyBindingV1::new(
                lineage.clone(),
                RowPolicyName::new("CrateItemAccess").expect("policy"),
                candidate.id(),
                vec![
                    CapabilityRowPolicyOperationV1::Read,
                    CapabilityRowPolicyOperationV1::Create,
                    CapabilityRowPolicyOperationV1::Delete,
                ],
            )
            .expect("row policy binding")
        });
    let selection_slots: Vec<_> = [
        ("FirstSlot", "FirstSlotAccess"),
        ("AnySlot", "AnySlotAccess"),
        ("PolicyBudgetRow", "PolicyBudgetAccess"),
        ("LongSlot", "LongSlotAccess"),
    ]
    .into_iter()
    .filter_map(|(entity_name, policy_name)| {
        bundle
            .bundle()
            .schema()
            .entities()
            .iter()
            .find(|candidate| candidate.name() == entity_name)
            .map(|candidate| {
                CapabilityRowPolicyBindingV1::new(
                    lineage.clone(),
                    RowPolicyName::new(policy_name).expect("policy"),
                    candidate.id(),
                    vec![
                        CapabilityRowPolicyOperationV1::Read,
                        CapabilityRowPolicyOperationV1::Create,
                        CapabilityRowPolicyOperationV1::Update,
                    ],
                )
                .expect("row policy binding")
            })
    })
    .collect();
    CapabilityGrantV1::new(
        TenantScope::Global,
        PartitionScopeV1::All,
        CapabilityPermissionsV1::new(permissions).expect("permissions"),
        Vec::new(),
        NonZeroU16::new(64).expect("row bound"),
        Vec::new(),
    )
    .expect("base grant")
    .with_row_policy(
        CapabilityRowPolicyGrantV1::new(
            role,
            CapabilityPrincipalFactsV1::empty(),
            vec![
                CapabilityRowPolicyBindingV1::new(
                    lineage.clone(),
                    RowPolicyName::new("VaultAccess").expect("policy"),
                    vault,
                    vec![
                        CapabilityRowPolicyOperationV1::Read,
                        CapabilityRowPolicyOperationV1::Create,
                    ],
                )
                .expect("row policy binding"),
                CapabilityRowPolicyBindingV1::new(
                    lineage.clone(),
                    RowPolicyName::new("PageAccess").expect("policy"),
                    page,
                    vec![
                        CapabilityRowPolicyOperationV1::Read,
                        CapabilityRowPolicyOperationV1::Create,
                        CapabilityRowPolicyOperationV1::Update,
                        CapabilityRowPolicyOperationV1::Delete,
                    ],
                )
                .expect("row policy binding"),
                CapabilityRowPolicyBindingV1::new(
                    lineage.clone(),
                    RowPolicyName::new("CardAccess").expect("policy"),
                    card,
                    vec![
                        CapabilityRowPolicyOperationV1::Read,
                        CapabilityRowPolicyOperationV1::Create,
                        CapabilityRowPolicyOperationV1::Delete,
                    ],
                )
                .expect("row policy binding"),
                CapabilityRowPolicyBindingV1::new(
                    lineage,
                    RowPolicyName::new("DocumentAccess").expect("policy"),
                    document,
                    vec![
                        CapabilityRowPolicyOperationV1::Read,
                        CapabilityRowPolicyOperationV1::Create,
                        CapabilityRowPolicyOperationV1::Delete,
                    ],
                )
                .expect("row policy binding"),
            ]
            .into_iter()
            .chain(album_children)
            .chain(extra_cascade_child)
            .chain(selection_slots)
            .collect(),
        )
        .expect("row policy grant"),
    )
    .expect("row policy capability grant")
}

fn authorization_fixture(
    bundle: &ValidatedContractBundle,
    capability_seed: u8,
) -> AuthorizationFixture {
    AuthorizationFixture::new(
        AuthorizationFixtureConfig::new(
            database_id(),
            environment(),
            ActorId::new(PRINCIPAL).expect("principal"),
            ActorKind::Human,
            Audience::new(AUDIENCE).expect("audience"),
            AuthorizationFixtureTimes::new(timestamp(100), timestamp(300), timestamp(150)),
            principal_grant(bundle),
        )
        .with_capability_seed(capability_seed),
    )
    .expect("authorization fixture")
}

struct CommandAuthorizer {
    capability_seed: u8,
    bundle: ValidatedContractBundle,
    command: &'static str,
    partition: riffdb_types::PartitionKey,
}

impl PostEvaluationCommandAuthorizer for CommandAuthorizer {
    fn authorize(&self) -> Result<AuthorizedCommandExecution, PostEvaluationAuthorizationError> {
        let plan = self
            .bundle
            .bundle()
            .commands()
            .iter()
            .find(|plan| plan.name() == self.command)
            .expect("fixture command");
        let fixture = authorization_fixture(&self.bundle, self.capability_seed);
        let resolver = fixture.current_capability_resolver();
        let decision = CurrentAuthorizer::new(
            &resolver,
            &FixedClock(timestamp(200)),
            &NoopAuthorizationTelemetry,
            database_id(),
            environment(),
        )
        .authorize(
            fixture.authenticated_principal(),
            OperationRequest::execute_command(
                self.bundle.lineage().clone(),
                plan.contract_version(),
                plan.command_id(),
                CommandExecutionClass::Mutation,
                self.partition.clone(),
            ),
        )
        .expect("authorize command");
        let Decision::Allow(proof) = decision else {
            panic!("the principal's capability allows the command");
        };
        Ok(proof
            .into_command_execution(
                UntrustedInvocationClaims::new(None, None, None, None, None),
                AgentSessionAdmissionPolicy::Discard,
            )
            .expect("authorized command execution"))
    }
}

fn open_operational(store: RedbStore) -> RedbOperationalPorts {
    let digest_key = DigestKeyId::new(1).expect("digest key ID");
    let inputs = StartupValidationInputs::new(
        timestamp(1_700_000_000),
        ReadableCapabilityDigestInventory::new(vec![ReadableDigestKey::v1(digest_key)])
            .expect("capability digest inventory"),
        ReadableIdempotencyDigestInventory::new(vec![ReadableDigestKey::v1(digest_key)])
            .expect("idempotency digest inventory"),
    );
    let mut session = store
        .begin_structural_evidence(inputs)
        .expect("begin structural validation");
    let limit = EvidencePageLimit::new(64).expect("evidence page limit");
    let mut cursor =
        StructuralEvidenceCursor::start(session.database_id(), session.open_session_id());
    let structural_end = loop {
        match session
            .read_structural_evidence(cursor, limit)
            .expect("read structural evidence")
        {
            StructuralEvidencePage::Page { findings, next, .. } => {
                assert!(findings.is_empty(), "unexpected findings: {findings:?}");
                cursor = next;
            }
            StructuralEvidencePage::ExactEnd(end) => break end,
        }
    };
    let (history, historical_end) = validate_catalog_history(&mut session)
        .expect("validate catalog history")
        .into_parts();
    let opened = session
        .finish(structural_end, historical_end)
        .expect("finish structural validation");
    assert!(history.matches(opened.database_id(), opened.open_session_id()));
    let (_, _, _, dormant): (_, _, _, RedbDormantPorts) = opened.into_parts();
    dormant
        .into_operational_after_catalog_validation()
        .expect("activate operational ports")
}

fn input_record(schema: &RecordSchema, fields: Vec<(&str, CanonicalValue)>) -> CanonicalRecord {
    let by_name = fields.into_iter().collect::<BTreeMap<_, _>>();
    CanonicalRecord::new(
        schema
            .fields()
            .iter()
            .map(|field| {
                (
                    field.id(),
                    by_name
                        .get(field.name())
                        .unwrap_or_else(|| panic!("missing field {}", field.name()))
                        .clone(),
                )
            })
            .collect(),
    )
    .expect("canonical input record")
}

struct DeterministicKeyDigests;

impl IdempotencyDigestProvider for DeterministicKeyDigests {
    fn digest_candidates(
        &self,
        key: &IdempotencyKey,
    ) -> Result<IdempotencyDigestCandidatesV1, IdempotencyDigestError> {
        let mut bytes = [0_u8; 32];
        for lane in 0_u64..4 {
            let mut acc = 0xcbf2_9ce4_8422_2325_u64 ^ lane.wrapping_mul(0x9e37_79b9_7f4a_7c15);
            for &b in key.expose_secret().as_bytes() {
                acc ^= u64::from(b);
                acc = acc.wrapping_mul(0x0000_0100_0000_01b3);
            }
            let start = usize::try_from(lane).expect("lane") * 8;
            bytes[start..start + 8].copy_from_slice(&acc.to_le_bytes());
        }
        IdempotencyDigestCandidatesV1::new(vec![IdempotencyKeyDigest::from_hmac_bytes(
            DigestKeyId::new(1).expect("digest key ID"),
            bytes,
        )])
    }
}

struct FixedClock(Timestamp);

impl AdmissionClock for FixedClock {
    fn now(&self) -> Result<Timestamp, AdmissionClockError> {
        Ok(self.0)
    }
}

impl AdministrationClock for FixedClock {
    fn now(&self) -> Result<Timestamp, AdministrationClockError> {
        Ok(self.0)
    }
}

impl AuthorizationClock for FixedClock {
    fn now(&self) -> Result<Timestamp, AuthorizationClockError> {
        Ok(self.0)
    }
}

struct SequentialUuidV7Source {
    counter: AtomicU64,
}

impl SequentialUuidV7Source {
    const fn new(start: u64) -> Self {
        Self {
            counter: AtomicU64::new(start),
        }
    }
}

impl ServiceUuidV7Source for SequentialUuidV7Source {
    fn next_uuid_v7(&self) -> Result<[u8; 16], ServiceUuidV7SourceError> {
        Ok(uuid_v7_from_counter(
            self.counter.fetch_add(1, Ordering::Relaxed),
        ))
    }
}

impl ProvenanceIdSource for SequentialUuidV7Source {
    fn next_provenance_id(&self) -> Result<ProvenanceId, ProvenanceIdSourceError> {
        ProvenanceId::from_bytes(uuid_v7_from_counter(
            self.counter.fetch_add(1, Ordering::Relaxed),
        ))
        .map_err(|_| ProvenanceIdSourceError)
    }
}

struct NoopCommitNotifications;

impl ApplicationCommitNotificationSink for NoopCommitNotifications {
    fn publish_first_commit(
        &self,
        _: CommitSequence,
    ) -> Result<(), ApplicationCommitNotificationError> {
        Ok(())
    }
}

struct StartedCommandAuditInput {
    request_id: RequestId,
    principal_id: ActorId,
    capability_id: CapabilityId,
    capability_revision: NonZeroU64,
    targets: ServiceAuditTargetsV1,
}

impl StartedCommandAuditInput {
    fn new(request_id: RequestId, capability_id: CapabilityId) -> Self {
        Self {
            request_id,
            principal_id: ActorId::new(PRINCIPAL).expect("principal"),
            capability_id,
            capability_revision: NonZeroU64::MIN,
            targets: ServiceAuditTargetsV1::empty(),
        }
    }
}

impl AdministrationAuditInputView for StartedCommandAuditInput {
    fn request_id(&self) -> &RequestId {
        &self.request_id
    }

    fn operation(&self) -> &ServiceOperationV1 {
        &ServiceOperationV1::ExecuteCommand
    }

    fn phase(&self) -> &ServiceAuditPhaseV1 {
        &ServiceAuditPhaseV1::Started
    }

    fn principal_id(&self) -> &ActorId {
        &self.principal_id
    }

    fn actor_kind(&self) -> &ActorKind {
        &ActorKind::Human
    }

    fn capability_id(&self) -> &CapabilityId {
        &self.capability_id
    }

    fn capability_revision(&self) -> &NonZeroU64 {
        &self.capability_revision
    }

    fn ingress(&self) -> &ServiceIngressKindV1 {
        &ServiceIngressKindV1::Grpc
    }

    fn targets(&self) -> &ServiceAuditTargetsV1 {
        &self.targets
    }

    fn approval_id(&self) -> Option<&ApprovalId> {
        None
    }

    fn link(&self) -> &ServiceAuditLinkV1 {
        &ServiceAuditLinkV1::None
    }
}

fn catalog_principal() -> AuditPrincipalV1 {
    AuditPrincipalV1::new(
        ActorId::new("observation-recheck-maintainer").expect("catalog principal"),
        ActorKind::Human,
        CapabilityId::from_bytes(uuid_v7_from_counter(1)).expect("catalog capability UUIDv7"),
        NonZeroU64::MIN,
    )
}

fn token_digest(fill: u8) -> CapabilityTokenDigest {
    CapabilityTokenDigest::from_hmac_bytes(DigestKeyId::new(1).expect("digest key"), [fill; 32])
}

fn database_id() -> DatabaseId {
    DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x74; 10])
        .expect("database UUIDv7")
}

fn environment() -> Environment {
    Environment::new(ENVIRONMENT).expect("environment")
}

fn request_id_from_counter(counter: u64) -> RequestId {
    RequestId::from_bytes(uuid_v7_from_counter(counter)).expect("request UUIDv7")
}

fn timestamp(seconds: i64) -> Timestamp {
    Timestamp::new(seconds, 0).expect("timestamp")
}

fn uuid_v7_from_counter(counter: u64) -> [u8; 16] {
    let millis = 1_700_000_000_000_u64.wrapping_add(counter);
    let mut bytes = [0_u8; 16];
    bytes[0..6].copy_from_slice(&millis.to_be_bytes()[2..8]);
    bytes[6] = 0x70 | (u8::try_from((counter >> 8) & 0x0f).expect("nibble"));
    bytes[7] = u8::try_from(counter & 0xff).expect("byte");
    bytes[8] = 0x80 | u8::try_from((counter >> 16) & 0x3f).expect("bits");
    bytes[9..16].copy_from_slice(&counter.to_be_bytes()[1..8]);
    bytes
}

fn outcome_or_failure(harness: &Harness, command: &str, result: &CommandExecutionResult) -> String {
    match result {
        CommandExecutionResult::Committed(_) => harness.database.outcome_name(command, result),
        CommandExecutionResult::ExecutionFailed(failed) => format!("{:?}", failed.code()),
        other => format!("{other:?}"),
    }
}

fn hidden_delete_cascade_source() -> String {
    let with_cascade = SOURCE
        .replacen(
            "  entity Document {\n    key (org_id: uuid, doc_id: uuid)\n    field published: bool\n    field secret: string<64>\n    delete_policy no_inbound\n  }",
            "  entity Document {\n    key (org_id: uuid, doc_id: uuid)\n    field published: bool\n    field secret: string<64>\n    delete_policy cascade {\n      relationship Note.note_document using Note.by_document maximum 16\n    }\n  }\n  entity Note {\n    key (org_id: uuid, doc_id: uuid, note_id: uuid)\n    field body: string<200000>\n    index by_document (org_id, doc_id)\n    reference note_document (org_id, doc_id) -> Document(org_id, doc_id)\n    delete_policy no_inbound\n  }",
            1,
        )
        .replacen(
            "  aggregate Documents {\n    root Document\n    child DocumentGrant\n    partition_by org_id\n    conflict_key (org_id, doc_id)\n  }",
            "  aggregate Documents {\n    root Document\n    child DocumentGrant\n    child Note\n    partition_by org_id\n    conflict_key (org_id, doc_id)\n  }",
            1,
        );
    let end = with_cascade.rfind('}').expect("contract end");
    let mut delete_doc = String::from(
        "  bulk command DeleteDocument {\n    input request_key: string<128>\n    \
         input org_id: uuid\n    input doc_ids: list<uuid, 1..1>\n",
    );
    for big in 0..16 {
        delete_doc.push_str(&format!("    input big{big}: uuid\n"));
    }
    delete_doc.push_str("    idempotency_key request_key\n");
    for big in 0..16 {
        delete_doc.push_str(&format!(
            "    read Big(org_id, big{big}) as b{big} else BigMissing {{}}\n"
        ));
    }
    delete_doc.push_str(
        "    for doc_id in doc_ids {\n      delete Document(org_id, doc_id) as doc \
         else Missing {}\n        cascade TooManyNotes {}\n    }\n    return Deleted {}\n  }\n",
    );
    format!(
        "{}\n  command CreateNote {{\n    input request_key: string<128>\n    input org_id: uuid\n    input doc_id: uuid\n    input note_id: uuid\n    input body: string<200000>\n    idempotency_key request_key\n    read Document(org_id, doc_id) as doc else Missing {{}}\n    create Note(org_id, doc_id, note_id) as note else NoteExists {{}}\n    set note.body = body\n    return NoteCreated {{}}\n  }}\n{delete_doc}{}",
        &with_cascade[..end],
        &with_cascade[end..]
    )
}

// req: RAP-007, RAP-011
#[test]
fn a_hidden_delete_row_answers_absent_whatever_its_cascade_holds() {
    const DOCUMENT: u8 = 0x31;
    const NEVER_CREATED: u8 = 0x3f;
    // Five 200 KB children stay well within the 4 MiB write-graph cap, while
    // together with the command's sixteen 1 MB visible reads they exceed the
    // 16 MiB command read-state bound (ADR-0424 Amendment 8).
    const NOTES: u8 = 5;
    let harness = Harness::with_database(RecheckDatabase::create_from_source_in(
        "hidden-cascade",
        0x52,
        &["CreateNote", "DeleteDocument"],
        &hidden_delete_cascade_source(),
        riffdb_storage_redb::JournalExtentProfile::Standard,
    ));
    let megabyte = "b".repeat(MEGABYTE);
    harness.create_bigs(16, &megabyte);
    harness.create_document(DOCUMENT);
    let granted = harness
        .execute(harness.grant("GrantDocument", DOCUMENT))
        .expect("GrantDocument completes");
    assert_eq!(
        harness.database.outcome_name("GrantDocument", &granted),
        "Granted"
    );
    let body = "n".repeat(PAGE_MAX_BODY);
    for note in 0..NOTES {
        let created = harness
            .execute(harness.prepare(
                "CreateNote",
                vec![
                    ("org_id", CanonicalValue::Uuid(ORG)),
                    ("doc_id", CanonicalValue::Uuid([DOCUMENT; 16])),
                    ("note_id", CanonicalValue::Uuid([note; 16])),
                    ("body", CanonicalValue::string(&body).expect("body")),
                ],
            ))
            .expect("CreateNote completes");
        assert_eq!(
            harness.database.outcome_name("CreateNote", &created),
            "NoteCreated"
        );
    }
    let delete = |doc: u8| {
        let mut fields = vec![
            ("org_id", CanonicalValue::Uuid(ORG)),
            (
                "doc_ids",
                CanonicalValue::list(vec![CanonicalValue::Uuid([doc; 16])]).expect("doc ids"),
            ),
        ];
        let names = [
            "big0", "big1", "big2", "big3", "big4", "big5", "big6", "big7", "big8", "big9",
            "big10", "big11", "big12", "big13", "big14", "big15",
        ];
        for (big, name) in names.into_iter().enumerate() {
            fields.push((name, CanonicalValue::Uuid([0x50 | big as u8; 16])));
        }
        let result = harness.execute(harness.prepare("DeleteDocument", fields));
        match result {
            Ok(result) => outcome_or_failure(&harness, "DeleteDocument", &result),
            Err(error) => format!("{error:?}"),
        }
    };
    // While the principal may see the parent, its children's bytes stop the
    // delete at the bound: the case is near the bound, so a hidden row that
    // still charged them would answer differently.
    let visible = delete(DOCUMENT);
    assert!(
        visible.contains("ResourceLimit"),
        "a visible parent's delete must stop at the read-state bound: {visible}"
    );
    let revoked = harness
        .execute(harness.grant("RevokeDocument", DOCUMENT))
        .expect("RevokeDocument completes");
    assert_eq!(
        harness.database.outcome_name("RevokeDocument", &revoked),
        "Revoked"
    );

    let absent = delete(NEVER_CREATED);
    assert_eq!(absent, "Missing");
    // The parent is now hidden from the principal: its delete must answer
    // exactly as for a key that was never created, whatever children it has.
    assert_eq!(
        delete(DOCUMENT),
        absent,
        "a hidden row's cascade children must not change the answer"
    );
}

// req: RAP-007
#[test]
fn a_hidden_read_row_answers_absent_whatever_its_size() {
    let harness = Harness::new("hidden-size", 0x53);
    let blob = "b".repeat(1_000_000);
    // 0x41 is closed, so the principal's Read policy hides it; 0x42 is open.
    for (vault, open) in [(0x41u8, false), (0x42u8, true)] {
        let created = harness
            .execute(harness.prepare(
                "CreateVault",
                vec![
                    ("org_id", CanonicalValue::Uuid(ORG)),
                    ("vault_id", CanonicalValue::Uuid([vault; 16])),
                    ("open", CanonicalValue::Bool(open)),
                    ("blob", CanonicalValue::string(&blob).expect("blob")),
                ],
            ))
            .expect("CreateVault completes");
        assert_eq!(
            harness.database.outcome_name("CreateVault", &created),
            "VaultCreated"
        );
    }
    for big in 0..16u8 {
        let created = harness
            .execute(harness.prepare(
                "CreateBig",
                vec![
                    ("org_id", CanonicalValue::Uuid(ORG)),
                    ("big_id", CanonicalValue::Uuid([0x50 | big; 16])),
                    ("body", CanonicalValue::string(&blob).expect("body")),
                ],
            ))
            .expect("CreateBig completes");
        assert_eq!(
            harness.database.outcome_name("CreateBig", &created),
            "BigCreated"
        );
    }
    let read_all = |vault: u8, marker: u8| {
        let mut fields = vec![
            ("org_id", CanonicalValue::Uuid(ORG)),
            ("vault_id", CanonicalValue::Uuid([vault; 16])),
            ("marker_id", CanonicalValue::Uuid([marker; 16])),
        ];
        let names = [
            "big0", "big1", "big2", "big3", "big4", "big5", "big6", "big7", "big8", "big9",
            "big10", "big11", "big12", "big13", "big14", "big15",
        ];
        for (big, name) in names.into_iter().enumerate() {
            fields.push((name, CanonicalValue::Uuid([0x50 | big as u8; 16])));
        }
        match harness.execute(harness.prepare("ReadAll", fields)) {
            Ok(result) => outcome_or_failure(&harness, "ReadAll", &result),
            Err(error) => format!("{error:?}"),
        }
    };
    // A visible vault's bytes stop the read at the read-state bound, so a
    // hidden one that were still charged would answer differently.
    let visible = read_all(0x42, 0x60);
    assert!(
        visible.contains("ResourceLimit"),
        "a visible vault's read must stop at the read-state bound: {visible}"
    );
    let absent = read_all(0x4f, 0x61);
    assert_eq!(absent, "VaultMissing");
    assert_eq!(
        read_all(0x41, 0x62),
        absent,
        "a hidden row's size must not change the answer"
    );
}

const MEGABYTE: usize = 1_000_000;
const PAGE_MAX_BODY: usize = 200_000;
const ALBUM_MAX_BODY: usize = 800_000;

impl Harness {
    fn expect_outcome(
        &self,
        command: &'static str,
        fields: Vec<(&'static str, CanonicalValue)>,
        expected: &str,
    ) {
        let result = self
            .execute(self.prepare(command, fields))
            .unwrap_or_else(|error| panic!("{command} completes: {error:?}"));
        assert_eq!(self.database.outcome_name(command, &result), expected);
    }

    /// Commits one small Big with id byte `big` and returns its sequence.
    fn commit_sequence_now(&self, big: u8) -> CommitSequence {
        let result = self
            .execute(self.prepare(
                "CreateBig",
                vec![
                    ("org_id", CanonicalValue::Uuid(ORG)),
                    ("big_id", CanonicalValue::Uuid([big; 16])),
                    ("body", CanonicalValue::string("s").expect("body")),
                ],
            ))
            .expect("CreateBig completes");
        committed_sequence(&result)
    }

    /// Bigs `0x50 | n` for `n` below `count`, each holding `body`.
    fn create_bigs(&self, count: u8, body: &str) {
        for big in 0..count {
            self.expect_outcome(
                "CreateBig",
                vec![
                    ("org_id", CanonicalValue::Uuid(ORG)),
                    ("big_id", CanonicalValue::Uuid([0x50 | big; 16])),
                    ("body", CanonicalValue::string(body).expect("body")),
                ],
                "BigCreated",
            );
        }
    }

    /// A folder whose body is `folder_body` and whose `pages` closed pages,
    /// hidden from the principal's Read policy, each hold `page_body`.
    fn create_folder(&self, folder: u8, folder_body: &str, pages: u8, open: bool, page_body: &str) {
        self.expect_outcome(
            "CreateFolder",
            vec![
                ("org_id", CanonicalValue::Uuid(ORG)),
                ("folder_id", CanonicalValue::Uuid([folder; 16])),
                ("body", CanonicalValue::string(folder_body).expect("body")),
            ],
            "FolderCreated",
        );
        for page in 0..pages {
            self.expect_outcome(
                "CreatePage",
                vec![
                    ("org_id", CanonicalValue::Uuid(ORG)),
                    ("folder_id", CanonicalValue::Uuid([folder; 16])),
                    ("page_id", CanonicalValue::Uuid([page; 16])),
                    ("open", CanonicalValue::Bool(open)),
                    ("body", CanonicalValue::string(page_body).expect("body")),
                ],
                "PageCreated",
            );
        }
    }

    fn delete_folders_preparation(&self, folders: &[u8]) -> CommandExecutionPreparation {
        let key = format!(
            "DeleteFolder-{}",
            self.database.request_counter.load(Ordering::Relaxed)
        );
        self.delete_folders_preparation_with_key(folders, key)
    }

    fn delete_folders_preparation_with_key(
        &self,
        folders: &[u8],
        key: String,
    ) -> CommandExecutionPreparation {
        let mut fields = vec![
            ("org_id", CanonicalValue::Uuid(ORG)),
            (
                "folder_ids",
                CanonicalValue::list(
                    folders
                        .iter()
                        .map(|folder| CanonicalValue::Uuid([*folder; 16]))
                        .collect(),
                )
                .expect("folder ids"),
            ),
        ];
        let names = [
            "big0", "big1", "big2", "big3", "big4", "big5", "big6", "big7", "big8", "big9",
            "big10", "big11",
        ];
        for (big, name) in names.into_iter().enumerate() {
            fields.push((name, CanonicalValue::Uuid([0x50 | big as u8; 16])));
        }
        self.prepare_with_key("DeleteFolder", key, fields)
    }

    /// The answer `DeleteFolder` gives for `folders`: its outcome name, or
    /// the execution failure it ends with.
    fn delete_folders(&self, folders: &[u8]) -> String {
        match self.execute(self.delete_folders_preparation(folders)) {
            Ok(result) => outcome_or_failure(self, "DeleteFolder", &result),
            Err(error) => format!("{error:?}"),
        }
    }

    fn delete_folders_sixteen_bigs(&self, folders: &[u8]) -> String {
        let mut fields = vec![
            ("org_id", CanonicalValue::Uuid(ORG)),
            (
                "folder_ids",
                CanonicalValue::list(
                    folders
                        .iter()
                        .map(|folder| CanonicalValue::Uuid([*folder; 16]))
                        .collect(),
                )
                .expect("folder ids"),
            ),
        ];
        let names = [
            "big0", "big1", "big2", "big3", "big4", "big5", "big6", "big7", "big8", "big9",
            "big10", "big11", "big12", "big13", "big14", "big15",
        ];
        for (big, name) in names.into_iter().enumerate() {
            fields.push((name, CanonicalValue::Uuid([0x50 | big as u8; 16])));
        }
        match self.execute(self.prepare("DeleteFolderBesideSixteenBigs", fields)) {
            Ok(result) => outcome_or_failure(self, "DeleteFolderBesideSixteenBigs", &result),
            Err(error) => format!("{error:?}"),
        }
    }
}

// req: RAP-007
#[test]
fn a_hidden_occupied_create_row_answers_its_duplicate_outcome_whatever_its_size() {
    let harness = Harness::new("hidden-create", 0x54);
    let megabyte = "b".repeat(MEGABYTE);
    // Both vaults are closed, so the principal's Read policy hides them.
    for (vault, blob) in [(0x41u8, megabyte.as_str()), (0x43u8, "s")] {
        harness.expect_outcome(
            "CreateVault",
            vec![
                ("org_id", CanonicalValue::Uuid(ORG)),
                ("vault_id", CanonicalValue::Uuid([vault; 16])),
                ("open", CanonicalValue::Bool(false)),
                ("blob", CanonicalValue::string(blob).expect("blob")),
            ],
            "VaultCreated",
        );
    }
    harness.create_bigs(16, &megabyte);
    let create = |vault: u8| {
        let mut fields = vec![
            ("org_id", CanonicalValue::Uuid(ORG)),
            ("vault_id", CanonicalValue::Uuid([vault; 16])),
        ];
        let names = [
            "big0", "big1", "big2", "big3", "big4", "big5", "big6", "big7", "big8", "big9",
            "big10", "big11", "big12", "big13", "big14", "big15",
        ];
        for (big, name) in names.into_iter().enumerate() {
            fields.push((name, CanonicalValue::Uuid([0x50 | big as u8; 16])));
        }
        match harness.execute(harness.prepare("CreateVaultBesideBigs", fields)) {
            Ok(result) => outcome_or_failure(&harness, "CreateVaultBesideBigs", &result),
            Err(error) => format!("{error:?}"),
        }
    };
    let small = create(0x43);
    assert_eq!(small, "VaultExists");
    // Sixteen visible 1 MB reads leave less than 1 MB of the read-state
    // bound, so an occupied row that were still read and charged would stop
    // the create at the bound.
    assert_eq!(
        create(0x41),
        small,
        "an occupied row's size must not change a create's answer"
    );
}

// req: RAP-007
#[test]
fn hidden_cascade_children_never_change_a_visible_delete_answer() {
    let harness = Harness::new("hidden-children", 0x55);
    let megabyte = "p".repeat(MEGABYTE);
    let page_body = "p".repeat(PAGE_MAX_BODY);
    harness.create_bigs(16, &megabyte);
    // The principal may delete both folders and every page, but reads no
    // closed page. 0x71's five pages hold 200 KB each, 0x72's are small.
    harness.create_folder(0x71, "f", 5, false, &page_body);
    harness.create_folder(0x72, "f", 5, false, "p");
    let small = harness.delete_folders_sixteen_bigs(&[0x72]);
    assert_eq!(small, "FolderDeleted");
    // The command's sixteen visible 1 MB reads and the five hidden 200 KB
    // children together exceed the 16 MiB read-state bound: hidden children
    // that were still charged as read would stop the delete at the bound.
    assert_eq!(
        harness.delete_folders_sixteen_bigs(&[0x71]),
        small,
        "hidden children's size must not change a visible delete's answer"
    );
}

// req: RAP-007
#[test]
fn hidden_cascade_children_within_the_maximum_delete_whatever_their_size() {
    let harness = Harness::new("hidden-within-maximum", 0x56);
    let page_body = "p".repeat(PAGE_MAX_BODY);
    harness.create_bigs(12, "b");
    // Sixteen hidden 200 KB children, the declared maximum: a hidden child's
    // prior image is charged in no write bound, so they delete as small
    // ones do (ADR-0424 Amendment 7).
    harness.create_folder(0x73, "f", 16, false, &page_body);
    harness.create_folder(0x74, "f", 16, false, "p");
    assert_eq!(harness.delete_folders(&[0x74]), "FolderDeleted");
    assert_eq!(harness.delete_folders(&[0x73]), "FolderDeleted");
    // One more than the maximum answers the cascade refusal, whatever the
    // children hold (DEL-007).
    harness.create_folder(0x75, "f", 17, false, &page_body);
    harness.create_folder(0x76, "f", 17, false, "p");
    assert_eq!(harness.delete_folders(&[0x75]), "TooManyPages");
    assert_eq!(harness.delete_folders(&[0x76]), "TooManyPages");
}

// req: RAP-007, TXN-041
#[test]
fn only_visible_writes_past_the_write_bound_answer_resource_limit() {
    let harness = Harness::new("hidden-staging", 0x57);
    let page_body = "p".repeat(PAGE_MAX_BODY);
    let folder_body = "f".repeat(PAGE_MAX_BODY);
    harness.create_bigs(12, "b");
    // Fifteen hidden 200 KB children beside the parent's own 200 KB delete
    // record: the hidden children are charged in no write bound, so the
    // delete answers as it does with small children.
    harness.create_folder(0x75, &folder_body, 15, false, &page_body);
    harness.create_folder(0x76, &folder_body, 15, false, "p");
    assert_eq!(harness.delete_folders(&[0x76]), "FolderDeleted");
    assert_eq!(
        harness.delete_folders(&[0x75]),
        "FolderDeleted",
        "hidden children's size must not change the answer"
    );
    // Visible children are charged: past the bound they stop the delete
    // with ResourceLimit, never the cascade refusal.
    harness.create_folder(0x77, &folder_body, 15, true, &page_body);
    let visible = harness.delete_folders(&[0x77]);
    assert!(
        visible.contains("ResourceLimit"),
        "visible children past the bound answer ResourceLimit: {visible}"
    );
}

// req: TXN-041
#[test]
fn a_write_set_over_the_cap_on_its_own_answers_resource_limit() {
    let harness = Harness::new("write-set-cap", 0x58);
    let page_body = "p".repeat(PAGE_MAX_BODY);
    harness.create_bigs(12, "b");
    // Twelve visible 200 KB children fit the read-state and evaluated command
    // bounds, but their delete records, each charged with its complete prior
    // image twice in the conservative envelope bound, pass the 4 MiB cap on
    // their own. No other command is in flight, so no retry can fit.
    harness.create_folder(0x78, "f", 12, true, &page_body);
    let sequence_before = harness.commit_sequence_now(0x5c);
    let key = "write-set-cap-delete".to_owned();
    for attempt in ["first", "retry"] {
        let answer = match harness
            .execute(harness.delete_folders_preparation_with_key(&[0x78], key.clone()))
        {
            Ok(result) => panic!("{attempt}: the over-cap delete committed: {result:?}"),
            Err(error) => error.kind(),
        };
        assert_eq!(
            answer,
            CommandExecutionErrorKind::ResourceLimit,
            "{attempt}: a write set over the cap on its own is a non-retryable resource limit"
        );
    }
    // Nothing was written: the next commit takes the very next sequence.
    let sequence_after = harness.commit_sequence_now(0x5d);
    assert_eq!(
        sequence_after.get(),
        sequence_before.get() + 1,
        "the refused delete assigned no sequence"
    );
}

// req: RAP-007
#[test]
fn a_hidden_child_the_principal_may_not_delete_answers_the_cascade_refusal() {
    let harness = Harness::new("hidden-undeletable", 0x5a);
    let org = || ("org_id", CanonicalValue::Uuid(ORG));
    let shelf = |id: u8| ("shelf_id", CanonicalValue::Uuid([id; 16]));
    // 0x61 is empty, 0x62 holds a closed card the principal may delete, and
    // 0x63 a closed card it may not: Read hides both cards.
    for (id, removable) in [(0x61u8, None), (0x62, Some(true)), (0x63, Some(false))] {
        harness.expect_outcome("CreateShelf", vec![org(), shelf(id)], "ShelfCreated");
        if let Some(removable) = removable {
            harness.expect_outcome(
                "CreateShelfCard",
                vec![
                    org(),
                    shelf(id),
                    ("card_id", CanonicalValue::Uuid([0x01; 16])),
                    ("open", CanonicalValue::Bool(false)),
                    ("removable", CanonicalValue::Bool(removable)),
                ],
                "CardCreated",
            );
        }
    }
    let delete = |id: u8| {
        let shelf_ids =
            CanonicalValue::list(vec![CanonicalValue::Uuid([id; 16])]).expect("shelf ids");
        match harness.execute(harness.prepare("DeleteShelf", vec![org(), ("shelf_ids", shelf_ids)]))
        {
            Ok(result) => outcome_or_failure(&harness, "DeleteShelf", &result),
            Err(error) => format!("{:?}", error.kind()),
        }
    };
    assert_eq!(delete(0x61), "ShelfDeleted");
    assert_eq!(
        delete(0x62),
        "ShelfDeleted",
        "a hidden child the principal may delete is deleted with its parent"
    );
    // The deletable hidden card went with its shelf: a recreated shelf
    // takes the same card key afresh.
    harness.expect_outcome("CreateShelf", vec![org(), shelf(0x62)], "ShelfCreated");
    harness.expect_outcome(
        "CreateShelfCard",
        vec![
            org(),
            shelf(0x62),
            ("card_id", CanonicalValue::Uuid([0x01; 16])),
            ("open", CanonicalValue::Bool(false)),
            ("removable", CanonicalValue::Bool(true)),
        ],
        "CardCreated",
    );

    let refuse = |key: &str| {
        let shelf_ids =
            CanonicalValue::list(vec![CanonicalValue::Uuid([0x63; 16])]).expect("shelf ids");
        harness
            .execute(harness.prepare_with_key(
                "DeleteShelf",
                key.to_owned(),
                vec![org(), ("shelf_ids", shelf_ids)],
            ))
            .expect("the refusal is a committed outcome")
    };
    let refused = refuse("undeletable-refusal");
    assert_eq!(
        outcome_or_failure(&harness, "DeleteShelf", &refused),
        "TooManyCards",
        "a hidden child the principal may not delete answers the cascade refusal"
    );
    let replayed = refuse("undeletable-refusal");
    let (CommandExecutionResult::Committed(first), CommandExecutionResult::Committed(replay)) =
        (&refused, &replayed)
    else {
        panic!("the refusal and its replay are committed outcomes");
    };
    assert_eq!(replay.disposition(), CommittedOutcomeDisposition::Replay);
    assert_eq!(
        replay.stored_outcome().commit_sequence(),
        first.stored_outcome().commit_sequence()
    );
    assert_eq!(
        replay.stored_outcome().provenance_id(),
        first.stored_outcome().provenance_id(),
        "the replay returns the refusal's own provenance"
    );
    // A fresh attempt under another key refuses again with its own
    // provenance: the refusal deleted neither the shelf nor the card.
    let again = refuse("undeletable-refusal-again");
    let CommandExecutionResult::Committed(again) = &again else {
        panic!("a second refusal is a committed outcome");
    };
    assert_eq!(
        again.disposition(),
        CommittedOutcomeDisposition::FirstCommit
    );
    assert_ne!(
        again.stored_outcome().provenance_id(),
        first.stored_outcome().provenance_id()
    );
    harness.expect_outcome(
        "CreateShelfCard",
        vec![
            org(),
            shelf(0x63),
            ("card_id", CanonicalValue::Uuid([0x01; 16])),
            ("open", CanonicalValue::Bool(true)),
            ("removable", CanonicalValue::Bool(true)),
        ],
        "CardExists",
    );
}

/// ADR-0424 Amendment 5: hidden cascade children are charged outside the
/// read state. A visible delete padded to the largest read set that still
/// deletes with no hidden child gives the same answer with 1 and with 12
/// hidden children, and one byte more refuses all three alike, so padding
/// cannot count hidden children. RED before Amendment 5: one hidden child
/// answered `ResourceLimit` where none deleted the folder. The read state is
/// filled by reads, not by deleted rows, so the delete's write set stays
/// within the 4 MiB command write cap (ADR-0039 Amendment 2).
// req: RAP-007
#[test]
fn hidden_cascade_children_never_tip_the_read_state_bound() {
    let harness = Harness::new("read-state-margin", 0x6e);
    let big_body = "p".repeat(1_040_000);
    harness.create_bigs(16, &big_body);
    // Visible reads: 16 x 1.04 MB bigs, the folder, three small open pages and
    // one open padding page. Four visible and 12 hidden children stay within
    // the cascade's declared maximum of 16.
    let mut next_folder: u8 = 0x80;
    let mut delete = |padding: usize, hidden: u8| -> String {
        let folder = next_folder;
        next_folder += 1;
        harness.create_folder(folder, "f", 0, true, "p");
        let page = |page_id: u8, open: bool, body: &str| {
            harness.expect_outcome(
                "CreatePage",
                vec![
                    ("org_id", CanonicalValue::Uuid(ORG)),
                    ("folder_id", CanonicalValue::Uuid([folder; 16])),
                    ("page_id", CanonicalValue::Uuid([page_id; 16])),
                    ("open", CanonicalValue::Bool(open)),
                    ("body", CanonicalValue::string(body).expect("body")),
                ],
                "PageCreated",
            );
        };
        page(0xb0, true, &"v".repeat(padding));
        for visible in 0..3u8 {
            page(0xa0 | visible, true, "v");
        }
        for hidden_page in 0..hidden {
            page(hidden_page, false, "p");
        }
        let mut fields = vec![
            ("org_id", CanonicalValue::Uuid(ORG)),
            (
                "folder_ids",
                CanonicalValue::list(vec![CanonicalValue::Uuid([folder; 16])]).expect("folder ids"),
            ),
        ];
        let names = [
            "big0", "big1", "big2", "big3", "big4", "big5", "big6", "big7", "big8", "big9",
            "big10", "big11", "big12", "big13", "big14", "big15",
        ];
        for (big, name) in names.into_iter().enumerate() {
            fields.push((name, CanonicalValue::Uuid([0x50 | big as u8; 16])));
        }
        match harness.execute(harness.prepare("DeleteFolderBesideSixteenBigs", fields)) {
            Ok(result) => outcome_or_failure(&harness, "DeleteFolderBesideSixteenBigs", &result),
            Err(error) => format!("{:?}", error.kind()),
        }
    };
    // The largest padding that still deletes with no hidden child.
    let (mut fits, mut over) = (1usize, PAGE_MAX_BODY);
    assert_eq!(delete(fits, 0), "FolderDeleted");
    assert_eq!(delete(over, 0), "ResourceLimit");
    while over - fits > 1 {
        let middle = fits + (over - fits) / 2;
        if delete(middle, 0) == "FolderDeleted" {
            fits = middle;
        } else {
            over = middle;
        }
    }
    for hidden in [0, 1, 12] {
        assert_eq!(
            delete(fits, hidden),
            "FolderDeleted",
            "{hidden} hidden children changed the answer at the margin"
        );
        assert_eq!(
            delete(over, hidden),
            "ResourceLimit",
            "{hidden} hidden children changed the answer past the margin"
        );
    }
}

/// A delete of one folder after `reads` reads of one small `Big` row: every
/// read is one visible read target.
fn delete_beside_reads_source(reads: usize) -> String {
    let mut source = String::from(
        "  bulk command DeleteBesideReads {\n    input request_key: string<128>\n    \
         input org_id: uuid\n    input pad: uuid\n    input folder_ids: list<uuid, 1..1>\n    \
         idempotency_key request_key\n",
    );
    for read in 0..reads {
        source.push_str(&format!(
            "    read Big(org_id, pad) as pad{read} else PadMissing {{}}\n"
        ));
    }
    source.push_str(
        "    for folder_id in folder_ids {\n      delete Folder(org_id, folder_id) as folder \
         else FolderMissing {}\n        cascade TooManyPages {}\n    }\n    \
         return FolderDeleted {}\n  }\n",
    );
    source
}

/// Index declarations of a `Wide` row: one delta each when it is created.
const WIDE_INDEXES: [&str; 20] = [
    "(a)",
    "(b)",
    "(c)",
    "(a, b)",
    "(b, a)",
    "(a, c)",
    "(c, a)",
    "(b, c)",
    "(c, b)",
    "(a, b, c)",
    "(a, c, b)",
    "(b, a, c)",
    "(b, c, a)",
    "(c, a, b)",
    "(c, b, a)",
    "(org_id, a)",
    "(org_id, b)",
    "(org_id, c)",
    "(org_id, b, a)",
    "(org_id, c, a)",
];

/// A delete of one folder beside creates deriving `deltas` visible index
/// deltas: a `Wide` row derives 20 and a `Narrow` row one. A command stays
/// within 256 mutation instances, so its deltas come from wide rows.
fn delete_beside_creates_source(deltas: usize) -> String {
    let (wides, narrows) = (deltas / WIDE_INDEXES.len(), deltas % WIDE_INDEXES.len());
    let mut source =
        String::from("  entity Wide {\n    key (org_id: uuid, a: uuid, b: uuid, c: uuid)\n");
    for (ordinal, index) in WIDE_INDEXES.iter().enumerate() {
        source.push_str(&format!("    index w{ordinal} {index}\n"));
    }
    source.push_str(
        "  }\n  aggregate Wides {\n    root Wide\n    partition_by org_id\n    \
         conflict_key (org_id)\n  }\n  entity Narrow {\n    \
         key (org_id: uuid, narrow_id: uuid)\n    index n0 (narrow_id)\n  }\n  \
         aggregate Narrows {\n    root Narrow\n    partition_by org_id\n    \
         conflict_key (org_id)\n  }\n  bulk command DeleteBesideCreates {\n    \
         input request_key: string<128>\n    input org_id: uuid\n    \
         input folder_ids: list<uuid, 1..1>\n",
    );
    for wide in 0..wides {
        source.push_str(&format!(
            "    input wide{wide}a: uuid\n    input wide{wide}b: uuid\n    input wide{wide}c: uuid\n"
        ));
    }
    for narrow in 0..narrows {
        source.push_str(&format!("    input narrow{narrow}: uuid\n"));
    }
    source.push_str("    idempotency_key request_key\n");
    for wide in 0..wides {
        source.push_str(&format!(
            "    create Wide(org_id, wide{wide}a, wide{wide}b, wide{wide}c) as made_wide{wide} \
             else WideExists {{}}\n"
        ));
    }
    for narrow in 0..narrows {
        source.push_str(&format!(
            "    create Narrow(org_id, narrow{narrow}) as made_narrow{narrow} else NarrowExists {{}}\n"
        ));
    }
    source.push_str(
        "    for folder_id in folder_ids {\n      delete Folder(org_id, folder_id) as folder \
         else FolderMissing {}\n        cascade TooManyPages {}\n    }\n    \
         return FolderDeleted {}\n  }\n",
    );
    source
}

/// A `'static` input name for a generated command.
fn input_name(name: String) -> &'static str {
    Box::leak(name.into_boxed_str())
}

/// Padded deletes in a fresh database whose contract pads the delete by
/// `padding`, one per entry of `hidden_counts`, each removing a fresh folder
/// holding that many hidden pages: its outcome, or the execution
/// failure it ends with.
fn padded_deletes(padding: usize, hidden_counts: &[u8], by_creates: bool) -> Vec<String> {
    let (name, source) = if by_creates {
        ("DeleteBesideCreates", delete_beside_creates_source(padding))
    } else {
        ("DeleteBesideReads", delete_beside_reads_source(padding))
    };
    let harness = Harness::with_generated(&format!("count-margin-{padding}"), 0x6f, name, &source);
    harness.expect_outcome(
        "CreateBig",
        vec![
            ("org_id", CanonicalValue::Uuid(ORG)),
            ("big_id", CanonicalValue::Uuid([0x5f; 16])),
            ("body", CanonicalValue::string("b").expect("body")),
        ],
        "BigCreated",
    );
    hidden_counts
        .iter()
        .enumerate()
        .map(|(case, hidden)| {
            let folders = [0x10 + case as u8];
            for folder in &folders {
                harness.create_folder(*folder, "f", 0, true, "p");
            }
            for page in 0..*hidden {
                harness.expect_outcome(
                    "CreatePage",
                    vec![
                        ("org_id", CanonicalValue::Uuid(ORG)),
                        ("folder_id", CanonicalValue::Uuid([folders[0]; 16])),
                        ("page_id", CanonicalValue::Uuid([page; 16])),
                        ("open", CanonicalValue::Bool(false)),
                        ("body", CanonicalValue::string("p").expect("body")),
                    ],
                    "PageCreated",
                );
            }
            let mut fields = vec![
                ("org_id", CanonicalValue::Uuid(ORG)),
                (
                    "folder_ids",
                    CanonicalValue::list(
                        folders
                            .iter()
                            .map(|folder| CanonicalValue::Uuid([*folder; 16]))
                            .collect(),
                    )
                    .expect("folder ids"),
                ),
            ];
            if by_creates {
                let row = |ordinal: usize| {
                    let mut key = [case as u8; 16];
                    key[..8].copy_from_slice(&(ordinal as u64).to_be_bytes());
                    CanonicalValue::Uuid(key)
                };
                for wide in 0..padding / WIDE_INDEXES.len() {
                    for part in ["a", "b", "c"] {
                        fields.push((input_name(format!("wide{wide}{part}")), row(wide)));
                    }
                }
                for narrow in 0..padding % WIDE_INDEXES.len() {
                    fields.push((input_name(format!("narrow{narrow}")), row(0x1000 + narrow)));
                }
            } else {
                fields.push(("pad", CanonicalValue::Uuid([0x5f; 16])));
            }
            match harness.execute(harness.prepare(name, fields)) {
                Ok(result) => outcome_or_failure(&harness, name, &result),
                Err(error) => format!("{:?}", error.kind()),
            }
        })
        .collect()
}

/// The fixture contract with the padded delete added, as source.
fn padded_source(padding: usize, by_creates: bool) -> String {
    let command = if by_creates {
        delete_beside_creates_source(padding)
    } else {
        delete_beside_reads_source(padding)
    };
    let end = SOURCE.rfind('}').expect("contract end");
    format!("{}{command}\n{}", &SOURCE[..end], &SOURCE[end..])
}

/// The largest padding in `fits..over` whose delete with no hidden child
/// still deletes, by bisection over fresh databases. The search stops below
/// the first padding the compiler refuses.
fn count_margin(mut fits: usize, mut over: usize, by_creates: bool) -> usize {
    while compile_contract_source(&padded_source(over - 1, by_creates)).is_err() {
        over -= 1;
    }
    assert_eq!(padded_deletes(fits, &[0], by_creates), ["FolderDeleted"]);
    while over - fits > 1 {
        let middle = fits + (over - fits) / 2;
        if padded_deletes(middle, &[0], by_creates) == ["FolderDeleted"] {
            fits = middle;
        } else {
            over = middle;
        }
    }
    fits
}

/// ADR-0424 Amendment 6: a cascade's children count against the read-target
/// and index-delta bounds at its declared maximum, in place of those
/// discovered. A visible delete padded to the largest read-target count, and
/// then to the largest index-delta count, that still deletes with no hidden
/// child gives the same answer with 1 and with 12 hidden children, and one
/// more padding refuses all three alike. RED before Amendment 6: one hidden
/// child passed the bound where none deleted the folder.
// req: RAP-007
#[test]
fn hidden_cascade_children_never_tip_a_count_bound() {
    // The folder cascade reserves `16 + 1` pages: 17 read targets beside the
    // folder and its discovery range, and 17 deltas of the page's one index.
    for (by_creates, expected) in [(false, 4_096 - 17 - 2), (true, 4_096 - 17)] {
        let margin = count_margin(3_900, 4_096, by_creates);
        assert_eq!(
            margin, expected,
            "the reserve sets the margin (creates: {by_creates})"
        );
        assert_eq!(
            padded_deletes(margin, &[0, 1, 12], by_creates),
            ["FolderDeleted", "FolderDeleted", "FolderDeleted"],
            "hidden children changed the answer at the margin (creates: {by_creates})"
        );
        let past = padded_deletes(margin + 1, &[0, 1, 12], by_creates);
        assert!(
            past.iter().all(|answer| answer == "ResourceLimit"),
            "hidden children changed the answer past the margin (creates: {by_creates}): {past:?}"
        );
    }
}
/// A cascade delete that finds no child commits beside mutations whose
/// canonical order differs from their statement order, and the coordinator
/// keeps serving. RED before the fix: the runtime left a cascade's mutations
/// in statement order while the storage boundary required canonical order
/// whenever no child was found, so the delete failed as an integrity defect
/// and stopped the coordinator.
// req: DEL-010
#[test]
fn a_childless_cascade_beside_other_mutations_commits() {
    assert_eq!(
        padded_deletes(WIDE_INDEXES.len() + 1, &[0, 0], true),
        ["FolderDeleted", "FolderDeleted"]
    );
}

/// The album fixture's cascade children: `Photo` carries vector evidence,
/// `Sticker` none, and `Poster`s are always visible.
#[derive(Clone, Copy)]
enum AlbumChild {
    Photo,
    Sticker,
    Poster,
}

/// Children of one kind, all visible or all hidden, each holding `body`.
#[derive(Clone, Copy)]
struct Children<'a> {
    kind: AlbumChild,
    count: u8,
    open: bool,
    body: &'a str,
}

impl<'a> Children<'a> {
    const NONE: Self = Self::hidden(AlbumChild::Sticker, 0, "");

    const fn hidden(kind: AlbumChild, count: u8, body: &'a str) -> Self {
        Self {
            kind,
            count,
            open: false,
            body,
        }
    }

    const fn visible(kind: AlbumChild, count: u8, body: &'a str) -> Self {
        Self {
            kind,
            count,
            open: true,
            body,
        }
    }
}

/// Album deletes in one database: each creates a fresh album with the given
/// children and deletes it, through `DeleteAlbum` or a generated command.
struct Albums {
    harness: Harness,
    command: &'static str,
    next: std::cell::Cell<u8>,
}

impl Albums {
    fn new(label: &str, seed: u8) -> Self {
        Self {
            harness: Harness::new(label, seed),
            command: "DeleteAlbum",
            next: std::cell::Cell::new(0x10),
        }
    }

    fn with_generated(label: &str, seed: u8, name: &'static str, source: &str) -> Self {
        Self {
            harness: Harness::with_generated(label, seed, name, source),
            command: name,
            next: std::cell::Cell::new(0x10),
        }
    }

    fn create_child(&self, album: u8, child: AlbumChild, ordinal: u8, open: bool, body: &str) {
        let id = |byte: u8| {
            let mut id = [album; 16];
            id[0] = byte;
            id[1] = ordinal;
            CanonicalValue::Uuid(id)
        };
        let common = |key: &'static str, byte: u8| {
            vec![
                ("org_id", CanonicalValue::Uuid(ORG)),
                ("album_id", CanonicalValue::Uuid([album; 16])),
                (key, id(byte)),
                ("body", CanonicalValue::string(body).expect("body")),
            ]
        };
        match child {
            AlbumChild::Photo => {
                let mut fields = common("photo_id", 0xa0);
                fields.push(("open", CanonicalValue::Bool(open)));
                fields.extend(embedding_fields());
                self.harness
                    .expect_outcome("CreatePhoto", fields, "PhotoCreated");
            }
            AlbumChild::Sticker => {
                let mut fields = common("sticker_id", 0xb0);
                fields.push(("open", CanonicalValue::Bool(open)));
                self.harness
                    .expect_outcome("CreateSticker", fields, "StickerCreated");
            }
            AlbumChild::Poster => {
                self.harness.expect_outcome(
                    "CreatePoster",
                    common("poster_id", 0xc0),
                    "PosterCreated",
                );
            }
        }
    }

    /// Deletes a fresh album whose body is `body` bytes, with `posters`
    /// visible 1 MB posters and `children`; `extra` adds the generated
    /// command's inputs.
    fn delete(
        &self,
        body: usize,
        posters: u8,
        children: Children<'_>,
        extra: &[(&'static str, CanonicalValue)],
    ) -> String {
        let album = self.next.get();
        self.next.set(album + 1);
        let harness = &self.harness;
        harness.expect_outcome(
            "CreateAlbum",
            vec![
                ("org_id", CanonicalValue::Uuid(ORG)),
                ("album_id", CanonicalValue::Uuid([album; 16])),
                (
                    "body",
                    CanonicalValue::string("a".repeat(body)).expect("body"),
                ),
            ],
            "AlbumCreated",
        );
        let poster = "p".repeat(ALBUM_MAX_BODY);
        for ordinal in 0..posters {
            self.create_child(album, AlbumChild::Poster, ordinal, true, &poster);
        }
        for ordinal in 0..children.count {
            self.create_child(album, children.kind, ordinal, children.open, children.body);
        }
        let mut fields = vec![
            ("org_id", CanonicalValue::Uuid(ORG)),
            (
                "album_ids",
                CanonicalValue::list(vec![CanonicalValue::Uuid([album; 16])]).expect("ids"),
            ),
        ];
        fields.extend(extra.iter().cloned());
        match harness.execute(harness.prepare(self.command, fields)) {
            Ok(result) => outcome_or_failure(harness, self.command, &result),
            Err(error) => format!("{error:?}"),
        }
    }

    /// The fewest visible 1 MB posters that bring an album delete's write set
    /// to within an album body of at most 1 MB of the command write cap, with
    /// that body's margin. The search keeps the proof at the margin whatever
    /// the cap and the cascade's reserve.
    fn margin_posters(&self) -> (u8, usize) {
        (0..=2)
            .map(|posters| (posters, self.margin_at(posters)))
            .find(|(_, (_, bounded))| *bounded)
            .map(|(posters, (fits, _))| (posters, fits))
            .expect("two posters pass the write cap")
    }

    /// The largest album body, at most `ALBUM_MAX_BODY`, whose delete beside
    /// `posters` visible posters and no hidden child still deletes, by
    /// bisection, and whether a body of `ALBUM_MAX_BODY` answers otherwise.
    fn margin_at(&self, posters: u8) -> (usize, bool) {
        let none = Children::NONE;
        let (mut fits, mut over) = (1_usize, ALBUM_MAX_BODY);
        assert_eq!(self.delete(fits, posters, none, &[]), "AlbumDeleted");
        if self.delete(over, posters, none, &[]) == "AlbumDeleted" {
            return (over, false);
        }
        while over - fits > 1 {
            let middle = fits + (over - fits) / 2;
            if self.delete(middle, posters, none, &[]) == "AlbumDeleted" {
                fits = middle;
            } else {
                over = middle;
            }
        }
        (fits, true)
    }
}

fn embedding_fields() -> [(&'static str, CanonicalValue); 3] {
    [
        (
            "embedding",
            CanonicalValue::Vector(
                riffdb_types::CanonicalVector::new(vec![1.0, 0.0, 0.0, 0.0]).expect("vector"),
            ),
        ),
        ("model", CanonicalValue::string("embed-v1").expect("model")),
        (
            "model_version",
            CanonicalValue::string("2026-08-21").expect("version"),
        ),
    ]
}

/// Asserts that every `hidden` case answers as no hidden child does at the
/// write margin and one visible byte past it, then that those answers are a
/// delete and `ResourceLimit`.
fn assert_write_margin_answers(albums: &Albums, hidden: &[Children<'_>]) {
    let (posters, fits) = albums.margin_posters();
    for body in [fits, fits + 1] {
        let visible = albums.delete(body, posters, Children::NONE, &[]);
        for children in hidden {
            let (count, size) = (children.count, children.body.len());
            assert_eq!(
                albums.delete(body, posters, *children, &[]),
                visible,
                "{count} hidden children of {size} bytes changed the answer to an album \
                 body of {body} bytes"
            );
        }
        if body == fits {
            assert_eq!(visible, "AlbumDeleted");
        } else {
            assert!(visible.contains("ResourceLimit"), "{visible}");
        }
    }
}

/// ADR-0424 Amendment 7: a held hidden child's prior image is charged in no
/// write bound, and each cascade relationship reserves its declared maximum
/// of key-only deletes in every case. At the write-set margin and one visible
/// byte past it, one and twelve hidden children, of one byte or 300 KB, give
/// the answer no hidden child gives: a delete, then `ResourceLimit`.
// req: RAP-007, TXN-041
#[test]
fn hidden_cascade_children_never_tip_the_write_bound() {
    let albums = Albums::new("hidden-write-bound", 0x7e);
    let large = "h".repeat(80_000);
    let hidden = [
        (1, "h"),
        (1, large.as_str()),
        (12, "h"),
        (12, large.as_str()),
    ]
    .map(|(count, body)| Children::hidden(AlbumChild::Sticker, count, body));
    assert_write_margin_answers(&albums, &hidden);
}

/// An album delete beside `tags` mutated `Tag` rows of 32 vector productions
/// each and `labels` `Label` rows of one, whose evidence targets bring the
/// command to within one of the 4,096 target bound.
fn delete_album_beside_tags_source(tags: usize, labels: usize) -> String {
    let mut source = String::from(
        "  bulk command DeleteAlbumBesideTags {\n    input request_key: string<128>\n    \
         input org_id: uuid\n    input album_ids: list<uuid, 1..1>\n",
    );
    for tag in 0..tags {
        source.push_str(&format!("    input tag{tag}: uuid\n"));
    }
    for label in 0..labels {
        source.push_str(&format!("    input label{label}: uuid\n"));
    }
    source.push_str("    idempotency_key request_key\n");
    for tag in 0..tags {
        source.push_str(&format!(
            "    mutate Tag(org_id, tag{tag}) as touched_tag{tag} else TagMissing {{}}\n"
        ));
    }
    for label in 0..labels {
        source.push_str(&format!(
            "    mutate Label(org_id, label{label}) as touched_label{label} else LabelMissing {{}}\n"
        ));
    }
    source.push_str(
        "    for album_id in album_ids {\n      delete Album(org_id, album_id) as album \
         else AlbumMissing {}\n        cascade TooManyChildren {}\n    }\n",
    );
    for tag in 0..tags {
        source.push_str(&format!("    overwrite touched_tag{tag}.n = 1\n"));
    }
    for label in 0..labels {
        source.push_str(&format!("    overwrite touched_label{label}.n = 1\n"));
    }
    source.push_str("    return AlbumDeleted {}\n  }\n");
    source
}

/// Vector productions of each `Tag` in the fixture.
const TAG_PRODUCTIONS: usize = 32;

/// Answers of album deletes beside `labels` labels at the evidence target
/// margin, for no hidden child and for each `hidden` case.
fn target_margin_deletes(labels: usize, hidden: &[(AlbumChild, u8)]) -> Vec<String> {
    // Every relationship's `maximum + 1` children are reserved: twelve plus
    // one photos of one production each.
    let reserved = 13;
    let tags = (riffdb_storage_api::MAX_VALIDATION_TARGETS - reserved) / TAG_PRODUCTIONS;
    let albums = Albums::with_generated(
        &format!("hidden-evidence-targets-{labels}"),
        0x7c,
        "DeleteAlbumBesideTags",
        &delete_album_beside_tags_source(tags, labels),
    );
    let mut extra = Vec::new();
    for (name, command, count) in [("tag", "CreateTag", tags), ("label", "CreateLabel", labels)] {
        for ordinal in 0..count {
            let mut id = [0x7c; 16];
            id[0] = if name == "tag" { 0xd0 } else { 0xe0 };
            id[1..3].copy_from_slice(&(ordinal as u16).to_be_bytes());
            let mut fields = vec![
                ("org_id", CanonicalValue::Uuid(ORG)),
                (input_name(format!("{name}_id")), CanonicalValue::Uuid(id)),
            ];
            fields.extend(embedding_fields());
            albums.harness.expect_outcome(
                command,
                fields,
                if name == "tag" {
                    "TagCreated"
                } else {
                    "LabelCreated"
                },
            );
            extra.push((
                input_name(format!("{name}{ordinal}")),
                CanonicalValue::Uuid(id),
            ));
        }
    }
    std::iter::once((AlbumChild::Sticker, 0))
        .chain(hidden.iter().copied())
        .map(|(kind, count)| albums.delete(1, 0, Children::hidden(kind, count, "h"), &extra))
        .collect()
}

/// ADR-0424 Amendment 7: a held hidden child's vector evidence transition
/// is charged in no write bound and its evidence read targets in no target
/// bound; each relationship reserves its maximum in every case. Photos carry
/// evidence and stickers none. At the write margin, at the evidence target
/// margin, and one and thirteen targets past it, hidden children with and
/// without evidence give the answer no hidden child gives: a delete at each
/// margin and `ResourceLimit` past it.
// req: RAP-007, TXN-041
#[test]
fn hidden_cascade_vector_evidence_never_tips_a_bound() {
    let hidden = [
        (AlbumChild::Photo, 1),
        (AlbumChild::Photo, 12),
        (AlbumChild::Sticker, 1),
        (AlbumChild::Sticker, 12),
    ];
    let albums = Albums::new("hidden-evidence-write", 0x7d);
    assert_write_margin_answers(
        &albums,
        &hidden.map(|(kind, count)| Children::hidden(kind, count, "h")),
    );

    // Tags fill the target bound to within the labels: the reserve plus the
    // visible targets is exactly 4,096 with `fit` labels.
    let fit = riffdb_storage_api::MAX_VALIDATION_TARGETS
        - 13
        - (riffdb_storage_api::MAX_VALIDATION_TARGETS - 13) / TAG_PRODUCTIONS * TAG_PRODUCTIONS;
    for labels in [fit, fit + 1, fit + 13] {
        let answers = target_margin_deletes(labels, &hidden);
        let (visible, hidden_answers) = answers.split_first().expect("answers");
        assert!(
            hidden_answers.iter().all(|answer| answer == visible),
            "hidden children changed the answer beside {labels} labels: {answers:?}"
        );
        if labels == fit {
            assert_eq!(visible, "AlbumDeleted");
        } else {
            assert!(visible.contains("ResourceLimit"), "{visible}");
        }
    }
}

/// A cascade's children follow the command's own bindings in its mutations.
/// A child whose entity type orders before a vector-bearing binding's must
/// still read its vector evidence in canonical target order: the delete
/// commits rather than failing as an internal defect.
// req: TXN-041
#[test]
fn a_vector_child_cascade_beside_a_later_vector_binding_deletes() {
    let albums = Albums::with_generated(
        "vector-child-order",
        0x7b,
        "DeleteAlbumBesideTags",
        &delete_album_beside_tags_source(0, 1),
    );
    let mut id = [0x7b; 16];
    id[0] = 0xe0;
    let mut fields = vec![
        ("org_id", CanonicalValue::Uuid(ORG)),
        ("label_id", CanonicalValue::Uuid(id)),
    ];
    fields.extend(embedding_fields());
    albums
        .harness
        .expect_outcome("CreateLabel", fields, "LabelCreated");
    let label = [("label0", CanonicalValue::Uuid(id))];
    for children in [
        Children::visible(AlbumChild::Photo, 1, "h"),
        Children::hidden(AlbumChild::Photo, 1, "h"),
    ] {
        assert_eq!(albums.delete(1, 0, children, &label), "AlbumDeleted");
    }
}

/// A command emitting six events of one `pad`, beside a shelf delete (a
/// cascade of up to four cards) or a plain shelf create.
fn padded_events_source(create: bool) -> String {
    let mut source = String::from(
        "  event Padded {\n    partition_by (org_id)\n    org_id: uuid\n    \
         pad: string<1000000>\n  }\n",
    );
    source.push_str(if create {
        "  command ShelfWithEvents {\n"
    } else {
        "  bulk command ShelfWithEvents {\n"
    });
    source.push_str(
        "    input request_key: string<128>\n    input org_id: uuid\n    \
         input shelf_ids: list<uuid, 1..1>\n",
    );
    if create {
        source.push_str("    input shelf_id: uuid\n");
    }
    source.push_str("    input pad: string<1000000>\n    idempotency_key request_key\n");
    if create {
        source.push_str("    create Shelf(org_id, shelf_id) as shelf else ShelfExists {}\n");
    } else {
        source.push_str(
            "    for shelf_id in shelf_ids {\n      delete Shelf(org_id, shelf_id) as shelf \
             else ShelfMissing {}\n        cascade TooManyCards {}\n    }\n",
        );
    }
    for _ in 0..4 {
        source.push_str("    emit Padded { org_id: org_id, pad: pad }\n");
    }
    source.push_str("    return ShelfDeleted {}\n  }\n");
    source
}

/// Runs the padded-event command once over a fresh store holding shelf
/// `0x10` with `hidden` hidden deletable cards, then a plain shelf create,
/// and returns both answers.
fn padded_events_answers(label: &str, create: bool, hidden: u8, pad: usize) -> (String, String) {
    let harness = Harness::with_generated(
        label,
        0x60,
        "ShelfWithEvents",
        &padded_events_source(create),
    );
    let org = || ("org_id", CanonicalValue::Uuid(ORG));
    let shelf = |id: u8| ("shelf_id", CanonicalValue::Uuid([id; 16]));
    harness.expect_outcome("CreateShelf", vec![org(), shelf(0x10)], "ShelfCreated");
    for card in 0..hidden {
        harness.expect_outcome(
            "CreateShelfCard",
            vec![
                org(),
                shelf(0x10),
                ("card_id", CanonicalValue::Uuid([card + 1; 16])),
                ("open", CanonicalValue::Bool(false)),
                ("removable", CanonicalValue::Bool(true)),
            ],
            "CardCreated",
        );
    }
    let mut fields = vec![
        org(),
        (
            "shelf_ids",
            CanonicalValue::list(vec![CanonicalValue::Uuid([0x10; 16])]).expect("shelf ids"),
        ),
        ("pad", CanonicalValue::string("e".repeat(pad)).expect("pad")),
    ];
    if create {
        fields.push(shelf(0x77));
    }
    let answer = match harness.execute(harness.prepare("ShelfWithEvents", fields)) {
        Ok(result) => outcome_or_failure(&harness, "ShelfWithEvents", &result),
        Err(error) => format!("{error:?}"),
    };
    let following = match harness.execute(harness.prepare("CreateShelf", vec![org(), shelf(0x20)]))
    {
        Ok(result) => outcome_or_failure(&harness, "CreateShelf", &result),
        Err(error) => format!("{error:?}"),
    };
    (answer, following)
}

/// A command with no hidden row whose visible events pass the semantic
/// staged-write bound is the command's own overflow: it answers
/// `ResourceLimit` with nothing written, and the coordinator keeps serving,
/// so the next command commits (ADR-0039 Amendment 1, ADR-0424 Amendment 7).
// req: TXN-041
#[test]
fn a_visible_event_overflow_answers_resource_limit_and_the_coordinator_keeps_serving() {
    for create in [true, false] {
        for pad in [950_000, 1_000_000] {
            let (answer, following) =
                padded_events_answers("visible-event-overflow", create, 0, pad);
            assert!(
                answer.contains("ResourceLimit"),
                "pad {pad} (create {create}) answered {answer}"
            );
            assert_eq!(following, "ShelfCreated", "pad {pad} (create {create})");
        }
    }
}

/// ADR-0039 Amendment 2 fixtures: `PutBlob` writes one `Blob` of up to 1 MB,
/// about 2 MB of write set once its post-image is charged twice;
/// `PutBulkItems` creates four rows per item, 4,096 rows for 1,024 items,
/// each with a body of up to 200 bytes.
const FRAME_SOURCE: &str = r#"
  entity Blob {
    key (org_id: uuid, blob_id: uuid)
    field body: string<1000000>
  }
  aggregate Blobs {
    root Blob
    partition_by org_id
    conflict_key (org_id, blob_id)
  }
  command PutBlob {
    input request_key: string<128>
    input org_id: uuid
    input blob_id: uuid
    input body: string<1000000>
    idempotency_key request_key
    create Blob(org_id, blob_id) as blob else BlobExists {}
    set blob.body = body
    return BlobPut {}
  }
  entity BulkRun {
    key (org_id: uuid)
  }
  entity BulkA {
    key (org_id: uuid, item_id: u64)
    field body: string<200>
  }
  entity BulkB {
    key (org_id: uuid, item_id: u64)
    field body: string<200>
  }
  entity BulkC {
    key (org_id: uuid, item_id: u64)
    field body: string<200>
  }
  entity BulkD {
    key (org_id: uuid, item_id: u64)
    field body: string<200>
  }
  aggregate BulkRuns {
    root BulkRun
    child BulkA
    child BulkB
    child BulkC
    child BulkD
    partition_by org_id
    conflict_key (org_id)
  }
  bulk command PutBulkItems {
    input request_key: string<128>
    input org_id: uuid
    input items: list<BulkA, 1..1024>
    idempotency_key request_key
    for item in items {
      create BulkA(org_id, item.item_id) as a else ExistsA {}
      create BulkB(org_id, item.item_id) as b else ExistsB {}
      create BulkC(org_id, item.item_id) as c else ExistsC {}
      create BulkD(org_id, item.item_id) as d else ExistsD {}
      set a.body = item.body
      set b.body = item.body
      set c.body = item.body
      set d.body = item.body
    }
    return BulkPut {}
  }
"#;

const FRAME_COMMANDS: [&str; 2] = ["PutBlob", "PutBulkItems"];

fn frame_database(
    label: &str,
    seed: u8,
    profile: riffdb_storage_redb::JournalExtentProfile,
) -> RecheckDatabase {
    RecheckDatabase::create_in(
        &format!("frame-{label}"),
        seed,
        &FRAME_COMMANDS,
        Some(FRAME_SOURCE),
        profile,
    )
}

fn frame_harness(label: &str, seed: u8, parallel: bool) -> Harness {
    Harness::with_database_on(
        frame_database(
            label,
            seed,
            riffdb_storage_redb::JournalExtentProfile::Standard,
        ),
        parallel,
    )
}

impl Harness {
    fn put_blob(&self, key: &str, blob: u8, bytes: usize) -> CommandExecutionPreparation {
        self.prepare_with_key(
            "PutBlob",
            key.to_owned(),
            vec![
                ("org_id", CanonicalValue::Uuid(ORG)),
                ("blob_id", CanonicalValue::Uuid([blob; 16])),
                (
                    "body",
                    CanonicalValue::string("b".repeat(bytes)).expect("body"),
                ),
            ],
        )
    }

    /// `PutBulkItems` over `items` items numbered from `first`, each body of
    /// `body` bytes.
    fn put_bulk_items(
        &self,
        key: &str,
        first: u64,
        items: u64,
        body: usize,
    ) -> CommandExecutionPreparation {
        let body = CanonicalValue::string("i".repeat(body)).expect("body");
        let entries = (first..first + items)
            .map(|item| {
                bulk_item_record(
                    &self.database.checked_bundle,
                    vec![
                        ("org_id", CanonicalValue::Uuid(ORG)),
                        ("item_id", CanonicalValue::U64(item)),
                        ("body", body.clone()),
                    ],
                )
            })
            .collect();
        self.prepare_with_key(
            "PutBulkItems",
            key.to_owned(),
            vec![
                ("org_id", CanonicalValue::Uuid(ORG)),
                ("items", CanonicalValue::list(entries).expect("items")),
            ],
        )
    }

    fn answer(&self, command: &str, preparation: CommandExecutionPreparation) -> String {
        match self.execute(preparation) {
            Ok(result) => outcome_or_failure(self, command, &result),
            Err(error) => format!("{error:?}"),
        }
    }
}

/// One `BulkA` element record, in the entity's field order.
fn bulk_item_record(
    bundle: &ValidatedContractBundle,
    fields: Vec<(&str, CanonicalValue)>,
) -> CanonicalValue {
    let entity = bundle
        .bundle()
        .schema()
        .entities()
        .iter()
        .find(|entity| entity.name() == "BulkA")
        .expect("BulkA");
    CanonicalValue::Record(input_record(entity.record(), fields))
}

fn answer_of(harness: &Harness, command: &str, result: &CommandExecutionResult) -> String {
    outcome_or_failure(harness, command, result)
}

/// Several 2 MB commands queued into one epoch, staged one by one into the
/// open epoch, each commit: the ones the frame cannot hold beside the earlier
/// ones meet `BatchFull` and are retried in a fresh epoch. None answers
/// `OutcomeUnknown`, the coordinator is not fenced, and a following command
/// commits (ADR-0039 Amendment 2 decision 3).
// req: TXN-041
#[test]
fn concurrent_large_commands_never_fence_the_coordinator() {
    assert_large_group_commits(&frame_harness("staged-group", 0x91, false));
}

/// The same through the parallel writer's detached group.
// req: TXN-041
#[test]
fn a_detached_group_never_overfills_its_frame() {
    assert_large_group_commits(&frame_harness("detached-group", 0x92, true));
}

fn assert_large_group_commits(harness: &Harness) {
    let group = (0..4)
        .map(|blob| harness.put_blob(&format!("large-{blob}"), 0xa0 + blob, 1_000_000))
        .collect();
    let answers = harness.execute_group_behind_held_writer(harness.holder(0x91), group);
    let (held, rest) = answers.split_first().expect("held");
    let (replayed, group) = rest.split_first().expect("duplicate");
    assert_holder_and_replay(harness, held, replayed);
    for (ordinal, answer) in group.iter().enumerate() {
        assert_eq!(
            answer_of(harness, "PutBlob", answer),
            "BlobPut",
            "large command {ordinal} answered {answer:?}"
        );
    }
    assert_eq!(
        harness.answer("PutBlob", harness.put_blob("after-group", 0xaf, 10)),
        "BlobPut",
        "the coordinator keeps serving"
    );
}

/// The over-cap command: 1,024 items create 4,096 rows of 100-byte bodies,
/// past 4 MiB of encoded write set though its declared graph compiles.
const OVER_CAP_ITEMS: u64 = 1_024;
/// Under the cap: 768 items create 3,072 rows of the same bodies.
const UNDER_CAP_ITEMS: u64 = 768;
const BULK_BODY: usize = 100;

/// A command whose own write set passes 4 MiB answers `ResourceLimit` with
/// nothing written and the coordinator serving; a smaller one of the same
/// shape commits (ADR-0039 Amendment 2 decision 1).
// req: TXN-041, BLK-017
#[test]
fn a_command_over_four_mib_answers_resource_limit() {
    let harness = frame_harness("over-cap", 0x93, true);
    let over = harness.answer(
        "PutBulkItems",
        harness.put_bulk_items("over-cap", 1, OVER_CAP_ITEMS, BULK_BODY),
    );
    assert!(over.contains("ResourceLimit"), "{over}");
    assert_eq!(
        harness.answer("PutBlob", harness.put_blob("after-over", 0xb0, 10)),
        "BlobPut"
    );
    // Nothing was written: the same items commit afterwards in a command
    // under the cap.
    assert_eq!(
        harness.answer(
            "PutBulkItems",
            harness.put_bulk_items("under-cap", 1, UNDER_CAP_ITEMS, BULK_BODY),
        ),
        "BulkPut"
    );
}

/// A refused command's retry under its key answers the same `ResourceLimit`,
/// and nothing was written in between.
// req: TXN-041
#[test]
fn a_frame_refusal_replays_its_answer_under_its_key() {
    let harness = frame_harness("refusal-replay", 0x94, true);
    for attempt in 0..2 {
        let answer = harness.answer(
            "PutBulkItems",
            harness.put_bulk_items("refused", 1, OVER_CAP_ITEMS, BULK_BODY),
        );
        assert!(
            answer.contains("ResourceLimit"),
            "attempt {attempt}: {answer}"
        );
    }
    assert_eq!(
        harness.answer("PutBlob", harness.put_blob("after-refusal", 0xb1, 10)),
        "BlobPut"
    );
}

/// Items of the Compact command: under the 4 MiB cap, but with a frame past
/// Compact's 4 MiB logical frame.
const COMPACT_ITEMS: u64 = 900;
const COMPACT_BODY: usize = 40;

/// On a Compact store a command under the cap whose frame the profile's
/// 4 MiB logical frame cannot hold answers `ResourceLimit` and the
/// coordinator keeps serving; the same command commits on a Standard store
/// (ADR-0039 Amendment 2 decision 5).
// req: TXN-041
#[test]
fn a_compact_store_refuses_a_command_its_frame_cannot_hold() {
    let compact = Harness::with_database_on(
        frame_database(
            "compact",
            0x95,
            riffdb_storage_redb::JournalExtentProfile::Compact,
        ),
        true,
    );
    let refused = compact.answer(
        "PutBulkItems",
        compact.put_bulk_items("compact", 1, COMPACT_ITEMS, COMPACT_BODY),
    );
    assert!(refused.contains("ResourceLimit"), "{refused}");
    assert_eq!(
        compact.answer("PutBlob", compact.put_blob("after-compact", 0xb2, 10)),
        "BlobPut"
    );
    let standard = frame_harness("compact-contrast", 0x96, true);
    assert_eq!(
        standard.answer(
            "PutBulkItems",
            standard.put_bulk_items("standard", 1, COMPACT_ITEMS, COMPACT_BODY),
        ),
        "BulkPut"
    );
}

/// One `Tag` or `Label` create in `ORG` with every vector production
/// embedded, under its own idempotency key.
fn embedded_create(
    harness: &Harness,
    command: &'static str,
    id: [u8; 16],
) -> CommandExecutionPreparation {
    let key = if command == "CreateTag" {
        "tag_id"
    } else {
        "label_id"
    };
    let mut fields = vec![
        ("org_id", CanonicalValue::Uuid(ORG)),
        (key, CanonicalValue::Uuid(id)),
    ];
    fields.extend(embedding_fields());
    harness.prepare(command, fields)
}

/// ADR-0039 Amendment 3: each maintained vector row is put once per command
/// and charged at its bounded type maximum, so `CreateTag`'s 32 vector
/// productions fit the 4 MiB command write cap, on a fresh store and again
/// over the rows the first tag wrote. RED against Amendment 2 as implemented
/// in WP-1030: 32 maximal observation rows answered `ResourceLimit`.
// req: TXN-041, VEC-002
#[test]
fn a_tag_with_thirty_two_vector_fields_commits() {
    let harness = Harness::new("tag-thirty-two", 0x5a);
    for ordinal in 0..2u8 {
        let mut id = [0x5a; 16];
        id[0] = 0xd0;
        id[1] = ordinal;
        let result = harness
            .execute(embedded_create(&harness, "CreateTag", id))
            .expect("CreateTag completes");
        assert_eq!(answer_of(&harness, "CreateTag", &result), "TagCreated");
    }
}

/// ADR-0039 Amendment 3: detached commands in one epoch that share one
/// observation row and the lineage health row each commit, and a following
/// command commits. RED against Amendment 2 as implemented in WP-1030.
// req: TXN-041
#[test]
fn a_detached_group_sharing_an_observation_row_commits() {
    let harness = Harness::new("shared-observation-row", 0x5b);
    let group = (0..6u8)
        .map(|ordinal| {
            let mut id = [0x5b; 16];
            id[0] = if ordinal % 2 == 0 { 0xd0 } else { 0xe0 };
            id[1] = ordinal;
            embedded_create(
                &harness,
                if ordinal % 2 == 0 {
                    "CreateTag"
                } else {
                    "CreateLabel"
                },
                id,
            )
        })
        .collect();
    let results = harness.execute_group_behind_held_writer(harness.holder(0x5b), group);
    for (ordinal, result) in results.iter().skip(2).enumerate() {
        let command = if ordinal % 2 == 0 {
            "CreateTag"
        } else {
            "CreateLabel"
        };
        let expected = if ordinal % 2 == 0 {
            "TagCreated"
        } else {
            "LabelCreated"
        };
        assert_eq!(
            answer_of(&harness, command, result),
            expected,
            "member {ordinal}"
        );
    }
    let mut id = [0x5b; 16];
    id[0] = 0xe0;
    id[1] = 0x7f;
    let following = harness
        .execute(embedded_create(&harness, "CreateLabel", id))
        .expect("CreateLabel completes");
    assert_eq!(
        answer_of(&harness, "CreateLabel", &following),
        "LabelCreated"
    );
}

/// One entity type whose collection command creates up to 1,024 rows in one
/// partition, each with one 4-dimension embedding (the `BLK-070` shape).
const EMBEDDED_ITEMS_SOURCE: &str = r#"
  entity EmbeddedItem {
    key (org_id: uuid, item_id: u64)
    field title: string<8>
    vector_field embedding(4, cosine, (title), staleness_slo 60, model "embed-v1", current_version "2026-08-21", replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000)
  }
  aggregate EmbeddedItems {
    root EmbeddedItem
    partition_by org_id
    conflict_key (org_id)
  }
  bulk command PutEmbeddedItems {
    input request_key: string<128>
    input org_id: uuid
    input model: string<128>
    input model_version: string<128>
    input items: list<EmbeddedItem, 1..1024>
    idempotency_key request_key
    for item in items {
      create EmbeddedItem(org_id, item.item_id) as stored else ItemExists {}
      set stored.title = item.title
      embed stored.embedding = item.embedding from (model, model_version)
    }
    return ItemsPut {}
  }
"#;

/// ADR-0039 Amendment 3: one command creating 1,000 entities in one
/// partition, each with a small embedding, maintains one observation row and
/// the health row, each charged once, so it fits the 4 MiB command write cap
/// and commits. RED against Amendment 2 as implemented in WP-1030, which
/// charged every visible transition at its row's maximum.
// req: TXN-041, BLK-070
#[test]
fn a_thousand_embedded_entities_commit_in_one_command() {
    let harness = Harness::with_generated(
        "thousand-embedded",
        0x5c,
        "PutEmbeddedItems",
        EMBEDDED_ITEMS_SOURCE,
    );
    let entity = harness
        .database
        .checked_bundle
        .bundle()
        .schema()
        .entities()
        .iter()
        .find(|entity| entity.name() == "EmbeddedItem")
        .expect("EmbeddedItem")
        .clone();
    let [embedding, model, model_version] = embedding_fields();
    let items = (0..1_000u64)
        .map(|item| {
            CanonicalValue::Record(input_record(
                entity.record(),
                vec![
                    ("org_id", CanonicalValue::Uuid(ORG)),
                    ("item_id", CanonicalValue::U64(item)),
                    ("title", CanonicalValue::string("t").expect("title")),
                    embedding.clone(),
                ],
            ))
        })
        .collect();
    let result = harness
        .execute(harness.prepare(
            "PutEmbeddedItems",
            vec![
                ("org_id", CanonicalValue::Uuid(ORG)),
                model,
                model_version,
                ("items", CanonicalValue::list(items).expect("items")),
            ],
        ))
        .expect("PutEmbeddedItems completes");
    assert_eq!(answer_of(&harness, "PutEmbeddedItems", &result), "ItemsPut");
}

/// ADR-0039 Amendment 3 item 7: with service audits charged at their own
/// encoded size instead of 64 KiB each, 256 typical commands queued behind a
/// held writer commit together in one durability epoch.
// req: TXN-041
#[test]
fn typical_commands_fill_an_epoch_to_the_command_ceiling() {
    let ceiling = riffdb_storage_api::MAX_GROUPED_WRITE_TRANSITIONS;
    assert_eq!(ceiling, 256);
    let database = RecheckDatabase::create("epoch-ceiling", 0x5d);
    let harness = Harness::with_database_capacity(database, true, 512);
    let submit = |preparation| {
        harness
            .runtime
            .block_on(harness.executor.reserve_capacity())
            .expect("capacity")
            .submit(preparation)
            .expect("submit")
    };
    let prepare_doc = |ordinal: usize| {
        let mut doc_id = [0x5d; 16];
        doc_id[0] = 0xc0;
        doc_id[1..3].copy_from_slice(&(ordinal as u16).to_be_bytes());
        harness.prepare_with_key(
            "CreateDocument",
            format!("epoch-fill-{ordinal}"),
            vec![
                ("org_id", CanonicalValue::Uuid(ORG)),
                ("doc_id", CanonicalValue::Uuid(doc_id)),
                ("secret", CanonicalValue::string("typical").expect("secret")),
            ],
        )
    };

    // Prepare every command before holding the writer: `prepare` inspects
    // idempotency through the coordinator actor.
    let holder = prepare_doc(0);
    let prepared: Vec<_> = (1..=ceiling).map(prepare_doc).collect();
    let following_prepared = prepare_doc(ceiling + 1);

    // Hold the writer inside `holder`'s singleton epoch while queuing 256
    // conflict-free typical commands.
    harness.pauses.arm(Point::BeforeCommandApply);
    let held = submit(holder);
    harness.pauses.wait(Point::BeforeCommandApply);

    let queued: Vec<_> = prepared.into_iter().map(submit).collect();

    // Advance `holder` to its seal, then let the 256-command group enter its
    // durability epoch.
    harness.pauses.arm(Point::AfterCommandSeal);
    harness.pauses.release(Point::BeforeCommandApply);
    harness.pauses.wait(Point::AfterCommandSeal);

    harness.pauses.arm(Point::BeforeCommandApply);
    harness.pauses.release(Point::AfterCommandSeal);
    harness.pauses.wait(Point::BeforeCommandApply);

    let held_result = harness
        .runtime
        .block_on(held.completion())
        .expect("holder commits");
    let CommandExecutionResult::Committed(held_committed) = &held_result else {
        panic!("expected holder to commit: {held_result:?}");
    };
    assert_eq!(
        held_committed.stored_outcome().commit_sequence(),
        CommitSequence::first()
    );

    // Let the 256-command group stage and pause at its single epoch seal.
    harness.pauses.arm(Point::AfterCommandSeal);
    harness.pauses.release(Point::BeforeCommandApply);
    harness.pauses.wait(Point::AfterCommandSeal);

    let mut futures: Vec<_> = queued
        .into_iter()
        .map(|receipt| Box::pin(receipt.completion()))
        .collect();
    let mut noop_cx = std::task::Context::from_waker(std::task::Waker::noop());
    let completed_at_seal: usize = futures
        .iter_mut()
        .map(|f| usize::from(f.as_mut().poll(&mut noop_cx).is_ready()))
        .sum();
    assert_eq!(
        completed_at_seal, 0,
        "queued commands must still be awaiting durability at AfterCommandSeal"
    );

    // Arm `BeforeCommandApply` BEFORE releasing `AfterCommandSeal`: if any of
    // the 256 commands spilled (`BatchFull`) into a second durability epoch,
    // the writer would block in `BeforeCommandApply` and never complete all
    // 256 futures.
    harness.pauses.arm(Point::BeforeCommandApply);
    harness.pauses.release(Point::AfterCommandSeal);

    let mut sequences = Vec::with_capacity(ceiling);
    for (idx, future) in futures.into_iter().enumerate() {
        let result = harness
            .runtime
            .block_on(future)
            .unwrap_or_else(|err| panic!("member {idx} failed: {err:?}"));
        assert_eq!(answer_of(&harness, "CreateDocument", &result), "Created");
        let CommandExecutionResult::Committed(committed) = result else {
            panic!("member {idx} did not commit");
        };
        assert_eq!(
            committed.disposition(),
            CommittedOutcomeDisposition::FirstCommit
        );
        sequences.push(committed.stored_outcome().commit_sequence().get());
    }
    sequences.sort_unstable();
    let expected: Vec<u64> = (2..=(ceiling as u64 + 1)).collect();
    assert_eq!(sequences, expected);

    // Prove `BeforeCommandApply` remained armed untouched across the entire
    // 256-command group by submitting one following command and observing it
    // enter that armed pause.
    let following = submit(following_prepared);
    harness.pauses.wait(Point::BeforeCommandApply);
    harness.pauses.release(Point::BeforeCommandApply);
    let following_result = harness
        .runtime
        .block_on(following.completion())
        .expect("following command commits");
    assert_eq!(
        answer_of(&harness, "CreateDocument", &following_result),
        "Created"
    );
}

fn blk_069_four_mutation_source(key_ty: &str) -> String {
    let end = SOURCE.rfind('}').expect("contract end");
    format!(
        "{}\n  entity BlkSummary {{\n    key (run_id: {key_ty})\n    field revision: u64\n  }}\n  entity BlkCandidate {{ key (run_id: {key_ty}, item_id: u64) }}\n  entity BlkItemA {{ key (run_id: {key_ty}, item_id: u64) }}\n  entity BlkItemB {{ key (run_id: {key_ty}, item_id: u64) }}\n  entity BlkItemC {{ key (run_id: {key_ty}, item_id: u64) }}\n  entity BlkItemD {{ key (run_id: {key_ty}, item_id: u64) }}\n  aggregate BlkItems {{\n    root BlkSummary\n    child BlkCandidate\n    child BlkItemA\n    child BlkItemB\n    child BlkItemC\n    child BlkItemD\n    partition_by run_id\n    conflict_key (run_id)\n  }}\n  bulk command ApplyBlkCandidates {{\n    input request_key: string<128>\n    input run_id: {key_ty}\n    input candidates: list<BlkCandidate, 1..1024> aggregate_bytes <= 1048576\n    idempotency_key request_key\n    for candidate in candidates {{\n      create BlkItemA(run_id, candidate.item_id) as a else ExistsA {{}}\n      create BlkItemB(run_id, candidate.item_id) as b else ExistsB {{}}\n      create BlkItemC(run_id, candidate.item_id) as c else ExistsC {{}}\n      create BlkItemD(run_id, candidate.item_id) as d else ExistsD {{}}\n    }}\n    return Applied {{}}\n  }}\n{}",
        &SOURCE[..end],
        &SOURCE[end..]
    )
}

/// ADR-0039 Amendment 2 (`BLK-069`): the small-key (`u64`) 4,096-mutation
/// collection shape compiles under V23, fits the 4 MiB write-set and frame
/// bounds, commits all 4,096 authoritative mutations atomically, and replays
/// its stored outcome.
// req: BLK-069, TXN-041
#[test]
fn four_thousand_ninety_six_small_key_mutations_commit() {
    let harness = Harness::with_database(RecheckDatabase::create_from_source_in(
        "blk-069-small-key",
        0x5e,
        &["ApplyBlkCandidates"],
        &blk_069_four_mutation_source("u64"),
        riffdb_storage_redb::JournalExtentProfile::Standard,
    ));
    let plan = harness.database.plans["ApplyBlkCandidates"].plan();
    assert_eq!(plan.maximum_mutation_instances(), 4_096);
    assert!(plan.requires_ir_v23());

    let run_id = CanonicalValue::U64(7);
    let candidate_schema = harness
        .database
        .checked_bundle
        .bundle()
        .schema()
        .entities()
        .iter()
        .find(|entity| entity.name() == "BlkCandidate")
        .expect("BlkCandidate")
        .record()
        .clone();
    let entries: Vec<_> = (0..1_024u64)
        .map(|item| {
            CanonicalValue::Record(input_record(
                &candidate_schema,
                vec![
                    ("run_id", run_id.clone()),
                    ("item_id", CanonicalValue::U64(item)),
                ],
            ))
        })
        .collect();
    let first = harness
        .execute(harness.prepare_with_key(
            "ApplyBlkCandidates",
            "blk-069-commit".to_owned(),
            vec![
                ("run_id", run_id.clone()),
                (
                    "candidates",
                    CanonicalValue::list(entries.clone()).expect("list"),
                ),
            ],
        ))
        .expect("4,096 small-key mutations commit");
    assert_eq!(answer_of(&harness, "ApplyBlkCandidates", &first), "Applied");

    let replay = harness
        .execute(harness.prepare_with_key(
            "ApplyBlkCandidates",
            "blk-069-commit".to_owned(),
            vec![
                ("run_id", run_id.clone()),
                ("candidates", CanonicalValue::list(entries).expect("list")),
            ],
        ))
        .expect("replay completes");
    let CommandExecutionResult::Committed(replayed) = &replay else {
        panic!("expected committed replay: {replay:?}");
    };
    assert_eq!(replayed.disposition(), CommittedOutcomeDisposition::Replay);
    assert_eq!(committed_sequence(&first), committed_sequence(&replay));

    // Prove the 4,096th row (item 1,023) was durably persisted.
    let probe = CanonicalValue::Record(input_record(
        &candidate_schema,
        vec![
            ("run_id", run_id.clone()),
            ("item_id", CanonicalValue::U64(1_023)),
        ],
    ));
    harness.expect_outcome(
        "ApplyBlkCandidates",
        vec![
            ("run_id", run_id),
            (
                "candidates",
                CanonicalValue::list(vec![probe]).expect("list"),
            ),
        ],
        "ExistsA",
    );
}

/// ADR-0039 Amendment 2 (`BLK-069`): the 32-byte-key 4,096-mutation runtime
/// counterpart compiles (canonical write graph ~507 KB <= 4 MiB), exceeds the
/// 4 MiB encoded write-set cap at runtime, and answers `ResourceLimit` with
/// nothing written while keeping the coordinator serving.
// req: BLK-069, TXN-041
#[test]
fn maximum_key_four_thousand_ninety_six_runtime_counterpart_answers_resource_limit() {
    let harness = Harness::with_database(RecheckDatabase::create_from_source_in(
        "blk-069-wide-key",
        0x5f,
        &["ApplyBlkCandidates"],
        &blk_069_four_mutation_source("string<32>"),
        riffdb_storage_redb::JournalExtentProfile::Standard,
    ));
    let run_id = CanonicalValue::string("r".repeat(32)).expect("32-byte key");
    let candidate_schema = harness
        .database
        .checked_bundle
        .bundle()
        .schema()
        .entities()
        .iter()
        .find(|entity| entity.name() == "BlkCandidate")
        .expect("BlkCandidate")
        .record()
        .clone();
    let entries_for = |count: u64| -> Vec<CanonicalValue> {
        (0..count)
            .map(|item| {
                CanonicalValue::Record(input_record(
                    &candidate_schema,
                    vec![
                        ("run_id", run_id.clone()),
                        ("item_id", CanonicalValue::U64(item)),
                    ],
                ))
            })
            .collect()
    };
    let error = harness
        .execute(harness.prepare_with_key(
            "ApplyBlkCandidates",
            "blk-069-32b-over".to_owned(),
            vec![
                ("run_id", run_id.clone()),
                (
                    "candidates",
                    CanonicalValue::list(entries_for(1_024)).expect("list"),
                ),
            ],
        ))
        .expect_err("32-byte-key 4,096 mutations exceed 4 MiB encoded write set");
    assert_eq!(error.kind(), CommandExecutionErrorKind::ResourceLimit);

    // Nothing was written and the coordinator keeps serving: 512 elements on
    // the same item keys commit cleanly.
    harness.expect_outcome(
        "ApplyBlkCandidates",
        vec![
            ("run_id", run_id.clone()),
            (
                "candidates",
                CanonicalValue::list(entries_for(512)).expect("list"),
            ),
        ],
        "Applied",
    );
}

const UNPROTECTED_PARENT_CASCADE_SOURCE: &str = r#"
  entity CrateSlot {
    key (org_id: uuid, slot_id: uuid)
  }
  entity CrateBox {
    key (org_id: uuid, slot_id: uuid, box_id: uuid)
    delete_policy cascade {
      relationship CrateItem.item_box using CrateItem.by_box maximum 4
    }
  }
  entity CrateItem {
    key (org_id: uuid, slot_id: uuid, item_id: uuid)
    field box_slot_id: uuid
    field box_id: uuid
    field open: bool
    index by_box (org_id, box_slot_id, box_id)
    reference item_box (org_id, box_slot_id, box_id) -> CrateBox(org_id, slot_id, box_id)
    delete_policy no_inbound
  }
  aggregate CrateSlots {
    root CrateSlot
    child CrateBox
    child CrateItem
    child CrateItemReadGrant
    child CrateItemDeleteGrant
    partition_by org_id
    conflict_key (org_id, slot_id)
  }
  entity CrateItemReadGrant {
    key (org_id: uuid, slot_id: uuid, box_id: uuid, subject_id: uuid)
    index by_box_subject (org_id, slot_id, box_id, subject_id)
    delete_policy no_inbound
  }
  entity CrateItemDeleteGrant {
    key (org_id: uuid, slot_id: uuid, box_id: uuid, subject_id: uuid)
    index by_box_subject (org_id, slot_id, box_id, subject_id)
    delete_policy no_inbound
  }
  row policy CrateItemAccess on CrateItem {
    allow read when open == true
      || exists CrateItemReadGrant.by_box_subject(org_id, slot_id, box_id, principal.id)
    allow create when open == false || open == true
    allow delete when exists CrateItemDeleteGrant.by_box_subject(org_id, slot_id, box_id, principal.id)
  }
  command CreateCrateBox {
    input request_key: string<128>
    input org_id: uuid
    input slot_id: uuid
    input box_id: uuid
    idempotency_key request_key
    create CrateBox(org_id, slot_id, box_id) as b else BoxExists {}
    return BoxCreated {}
  }
  command CreateCrateItem {
    input request_key: string<128>
    input org_id: uuid
    input slot_id: uuid
    input box_slot_id: uuid
    input box_id: uuid
    input item_id: uuid
    input open: bool
    idempotency_key request_key
    read CrateBox(org_id, box_slot_id, box_id) as b else BoxMissing {}
    create CrateItem(org_id, slot_id, item_id) as item else ItemExists {}
    set item.box_slot_id = box_slot_id
    set item.box_id = box_id
    set item.open = open
    return ItemCreated {}
  }
  command GrantCrateItemRead {
    input request_key: string<128>
    input org_id: uuid
    input slot_id: uuid
    input box_id: uuid
    input subject_id: uuid
    idempotency_key request_key
    create CrateItemReadGrant(org_id, slot_id, box_id, subject_id) as grant else GrantExists {}
    return Granted {}
  }
  command GrantCrateItemDelete {
    input request_key: string<128>
    input org_id: uuid
    input slot_id: uuid
    input box_id: uuid
    input subject_id: uuid
    idempotency_key request_key
    create CrateItemDeleteGrant(org_id, slot_id, box_id, subject_id) as grant else GrantExists {}
    return Granted {}
  }
  command RevokeCrateItemDelete {
    input request_key: string<128>
    input org_id: uuid
    input slot_id: uuid
    input box_id: uuid
    input subject_id: uuid
    idempotency_key request_key
    delete CrateItemDeleteGrant(org_id, slot_id, box_id, subject_id) as grant else NoGrant {}
    return Revoked {}
  }
  bulk command DeleteCrateBox {
    input request_key: string<128>
    input org_id: uuid
    input slot_id: uuid
    input box_ids: list<uuid, 1..1>
    idempotency_key request_key
    for box_id in box_ids {
      delete CrateBox(org_id, slot_id, box_id) as b else BoxMissing {}
        cascade CannotDeleteBox {}
    }
    return BoxDeleted {}
  }
"#;

/// ADR-0424 decision 4 & Amendment 4: deleting an unprotected cascade parent
/// whose cascade reaches protected children still carries `ObservationDecisions`
/// into commit-time verification (`recheck_observations`), so relationship
/// changes or an inactive stored capability ahead of commit reevaluate or deny
/// instead of leaking `AuthorizationDenied` or committing a stale cascade refusal.
// req: RAP-007, RAP-011
#[test]
fn an_unprotected_cascade_parent_rechecks_its_protected_children_before_commit() {
    const BOX_SLOT: [u8; 16] = [0x01; 16];
    const GRANT_SLOT: [u8; 16] = [0x02; 16];
    let harness = Harness::with_database(RecheckDatabase::create_in(
        "unprotected-parent-cascade",
        0x60,
        &[
            "CreateCrateBox",
            "CreateCrateItem",
            "GrantCrateItemRead",
            "GrantCrateItemDelete",
            "RevokeCrateItemDelete",
            "DeleteCrateBox",
        ],
        Some(UNPROTECTED_PARENT_CASCADE_SOURCE),
        riffdb_storage_redb::JournalExtentProfile::Standard,
    ));
    let org = || ("org_id", CanonicalValue::Uuid(ORG));
    let box_slot = || ("slot_id", CanonicalValue::Uuid(BOX_SLOT));
    let grant_slot = || ("slot_id", CanonicalValue::Uuid(GRANT_SLOT));
    let box_id = |id: u8| ("box_id", CanonicalValue::Uuid([id; 16]));
    let create_box_and_item = |id: u8, item: u8| {
        harness.expect_outcome(
            "CreateCrateBox",
            vec![org(), box_slot(), box_id(id)],
            "BoxCreated",
        );
        harness.expect_outcome(
            "CreateCrateItem",
            vec![
                org(),
                grant_slot(),
                ("box_slot_id", CanonicalValue::Uuid(BOX_SLOT)),
                box_id(id),
                ("item_id", CanonicalValue::Uuid([item; 16])),
                ("open", CanonicalValue::Bool(false)),
            ],
            "ItemCreated",
        );
    };
    let delete_box = |id: u8, key: &str| {
        let box_ids = CanonicalValue::list(vec![CanonicalValue::Uuid([id; 16])]).expect("box ids");
        harness.prepare_with_key(
            "DeleteCrateBox",
            key.to_owned(),
            vec![org(), box_slot(), ("box_ids", box_ids)],
        )
    };
    let grant_cmd = |cmd: &'static str, id: u8| {
        harness.prepare(
            cmd,
            vec![
                org(),
                grant_slot(),
                box_id(id),
                ("subject_id", CanonicalValue::Uuid(PRINCIPAL_UUID)),
            ],
        )
    };

    // 1. Subcase A (`hidden + deletable` -> `hidden + undeletable` ahead of commit):
    //    `RevokeCrateItemDelete` commits before `DeleteCrateBox` in the same group.
    //    `DeleteCrateBox` must recheck, reevaluate, and commit `CannotDeleteBox`,
    //    never reject with `AuthorizationDenied`.
    create_box_and_item(0x71, 0x71);
    harness.expect_outcome(
        "GrantCrateItemDelete",
        vec![
            org(),
            grant_slot(),
            box_id(0x71),
            ("subject_id", CanonicalValue::Uuid(PRINCIPAL_UUID)),
        ],
        "Granted",
    );

    let rechecks = changed_observation_rechecks_for_test(harness.capability());
    let [held, replayed, revoked, after_revoke] = harness.try_execute_queued_behind_held_writer(
        harness.holder(0x81),
        grant_cmd("RevokeCrateItemDelete", 0x71),
        delete_box(0x71, "delete-after-revoke"),
    );
    let held = held.expect("holder completes");
    let replayed = replayed.expect("replay completes");
    let revoked = revoked.expect("revoke completes");
    let after_revoke =
        after_revoke.expect("revoked delete grant must reevaluate to cascade refusal, not error");
    assert_holder_and_replay(&harness, &held, &replayed);
    assert_eq!(
        harness
            .database
            .outcome_name("RevokeCrateItemDelete", &revoked),
        "Revoked"
    );
    assert!(committed_sequence(&revoked) < committed_sequence(&after_revoke));
    assert_eq!(
        harness
            .database
            .outcome_name("DeleteCrateBox", &after_revoke),
        "CannotDeleteBox",
        "hidden child whose Delete grant was revoked ahead of commit must commit cascade refusal"
    );
    assert_eq!(
        changed_observation_rechecks_for_test(harness.capability()),
        rechecks + 1,
        "recheck_observations must observe the revoked Delete grant on the protected cascade child"
    );

    // 2. Subcase B (`hidden + undeletable` cut-off -> `hidden + deletable` ahead of commit):
    //    Box 0x71 still exists with its hidden undeletable child. Staging
    //    `GrantCrateItemDelete` ahead of `DeleteCrateBox` must recheck, reevaluate,
    //    and delete both parent and child instead of committing stale `CannotDeleteBox`.
    let rechecks = changed_observation_rechecks_for_test(harness.capability());
    let [held, replayed, granted, after_grant] = harness.execute_queued_behind_held_writer(
        harness.holder(0x82),
        grant_cmd("GrantCrateItemDelete", 0x71),
        delete_box(0x71, "delete-after-grant"),
    );
    assert_holder_and_replay(&harness, &held, &replayed);
    assert_eq!(
        harness
            .database
            .outcome_name("GrantCrateItemDelete", &granted),
        "Granted"
    );
    assert!(committed_sequence(&granted) < committed_sequence(&after_grant));
    assert_eq!(
        harness
            .database
            .outcome_name("DeleteCrateBox", &after_grant),
        "BoxDeleted",
        "hidden child whose Delete grant arrived ahead of commit must reevaluate and delete"
    );
    assert_eq!(
        changed_observation_rechecks_for_test(harness.capability()),
        rechecks + 1,
        "recheck_observations must observe the newly granted Delete on the cut-off cascade child"
    );
    // Both CrateBox(0x71) and CrateItem(0x71) were deleted.
    create_box_and_item(0x71, 0x71);

    // 3. Subcase C (`hidden + undeletable` cut-off -> `visible + undeletable` ahead of commit):
    //    Box 0x72 has a hidden undeletable child (no Delete grant). Staging
    //    `GrantCrateItemRead` ahead of `DeleteCrateBox` makes the child visible,
    //    so reevaluation includes the child in the delete set and refuses
    //    `AuthorizationDenied` rather than committing stale `CannotDeleteBox`.
    create_box_and_item(0x72, 0x72);
    let rechecks = changed_observation_rechecks_for_test(harness.capability());
    let [held, replayed, read_granted, after_read_grant] = harness
        .try_execute_queued_behind_held_writer(
            harness.holder(0x83),
            grant_cmd("GrantCrateItemRead", 0x72),
            delete_box(0x72, "delete-after-read-grant"),
        );
    assert_holder_and_replay(&harness, &held.expect("holder"), &replayed.expect("replay"));
    assert_eq!(
        harness.database.outcome_name(
            "GrantCrateItemRead",
            &read_granted.expect("read grant completes")
        ),
        "Granted"
    );
    let read_err = after_read_grant
        .expect_err("visible child without Delete grant must refuse AuthorizationDenied");
    assert_eq!(
        read_err.kind(),
        CommandExecutionErrorKind::AuthorizationDenied
    );
    assert_eq!(
        changed_observation_rechecks_for_test(harness.capability()),
        rechecks + 1,
        "recheck_observations must observe the child becoming visible ahead of commit"
    );

    // 4. Subcase D (inactive capability in storage on the 0-mutation cut-off path):
    //    Box 0x73 has a hidden undeletable child (`0` mutations, withheld predecessor).
    //    A capability absent from stored `CAPABILITIES` (`seed = 0x99`) must be
    //    denied at `recheck_observations`, never commit `CannotDeleteBox`.
    create_box_and_item(0x73, 0x73);
    let sequence_before = harness.commit_sequence_now(0x84);
    let box_ids = CanonicalValue::list(vec![CanonicalValue::Uuid([0x73; 16])]).expect("box ids");
    let inactive_err = harness
        .execute(harness.prepare_with_capability_seed(
            "DeleteCrateBox",
            "delete-with-inactive-capability".to_owned(),
            vec![org(), box_slot(), ("box_ids", box_ids)],
            0x99,
        ))
        .expect_err("inactive capability on cut-off cascade must be refused AuthorizationDenied");
    assert_eq!(
        inactive_err.kind(),
        CommandExecutionErrorKind::AuthorizationDenied
    );
    let sequence_after = harness.commit_sequence_now(0x85);
    assert_eq!(
        sequence_after.get(),
        sequence_before.get() + 1,
        "denied cut-off delete must assign no commit sequence"
    );
}

const SELECTION_RECHECK_ADDITIONS: &str = r#"
  entity FirstSlot {
    key (org_id: uuid, pool_id: uuid, slot_id: uuid)
    field available: bool
    field secret: string<64>
    index by_available (org_id, pool_id, available, slot_id)
    delete_policy no_inbound
  }
  entity FirstSlotGrant {
    key (org_id: uuid, pool_id: uuid, slot_id: uuid, subject_id: uuid)
    index by_slot_subject (org_id, pool_id, slot_id, subject_id)
    delete_policy no_inbound
  }
  aggregate FirstSlots {
    root FirstSlot
    child FirstSlotGrant
    partition_by org_id
    conflict_key (org_id, pool_id)
  }
  row policy FirstSlotAccess on FirstSlot {
    allow read when exists FirstSlotGrant.by_slot_subject(org_id, pool_id, slot_id, principal.id)
    allow create when available == true || available == false
    allow update when exists FirstSlotGrant.by_slot_subject(org_id, pool_id, slot_id, principal.id)
  }
  entity AnySlot {
    key (org_id: uuid, pool_id: uuid, slot_id: uuid)
    field available: bool
    field secret: string<64>
    index by_available (org_id, pool_id, available, slot_id)
    delete_policy no_inbound
  }
  entity AnySlotGrant {
    key (org_id: uuid, pool_id: uuid, slot_id: uuid, subject_id: uuid)
    index by_slot_subject (org_id, pool_id, slot_id, subject_id)
    delete_policy no_inbound
  }
  aggregate AnySlots {
    root AnySlot
    child AnySlotGrant
    partition_by org_id
    conflict_key (org_id, pool_id, slot_id)
  }
  row policy AnySlotAccess on AnySlot {
    allow read when exists AnySlotGrant.by_slot_subject(org_id, pool_id, slot_id, principal.id)
    allow create when available == true || available == false
    allow update when exists AnySlotGrant.by_slot_subject(org_id, pool_id, slot_id, principal.id)
  }
  bulk command SeedFirstSlots {
    input request_key: string<128>
    input org_id: uuid
    input pool_id: uuid
    input slot_ids: list<uuid, 1..200>
    input secret: string<64>
    idempotency_key request_key
    for slot_id in slot_ids {
      create FirstSlot(org_id, pool_id, slot_id) as slot else DuplicateFirstSlot {}
      set slot.available = true
      set slot.secret = secret
    }
    return SeededFirst {}
  }
  bulk command SeedAnySlots {
    input request_key: string<128>
    input org_id: uuid
    input pool_id: uuid
    input slot_ids: list<uuid, 1..200>
    input secret: string<64>
    idempotency_key request_key
    for slot_id in slot_ids {
      create AnySlot(org_id, pool_id, slot_id) as slot else DuplicateAnySlot {}
      set slot.available = true
      set slot.secret = secret
    }
    return SeededAny {}
  }
  command GrantFirstSlot {
    input request_key: string<128>
    input org_id: uuid
    input pool_id: uuid
    input slot_id: uuid
    input subject_id: uuid
    idempotency_key request_key
    create FirstSlotGrant(org_id, pool_id, slot_id, subject_id) as grant else FirstGrantExists {}
    return SlotGranted {}
  }
  command RevokeFirstSlot {
    input request_key: string<128>
    input org_id: uuid
    input pool_id: uuid
    input slot_id: uuid
    input subject_id: uuid
    idempotency_key request_key
    delete FirstSlotGrant(org_id, pool_id, slot_id, subject_id) as grant else NoFirstSlotGrant {}
    return SlotRevoked {}
  }
  command GrantAnySlot {
    input request_key: string<128>
    input org_id: uuid
    input pool_id: uuid
    input slot_id: uuid
    input subject_id: uuid
    idempotency_key request_key
    create AnySlotGrant(org_id, pool_id, slot_id, subject_id) as grant else AnyGrantExists {}
    return SlotGranted {}
  }
  command RevokeAnySlot {
    input request_key: string<128>
    input org_id: uuid
    input pool_id: uuid
    input slot_id: uuid
    input subject_id: uuid
    idempotency_key request_key
    delete AnySlotGrant(org_id, pool_id, slot_id, subject_id) as grant else NoAnySlotGrant {}
    return SlotRevoked {}
  }
  command AllocateFirst {
    input request_key: string<128>
    input org_id: uuid
    input pool_id: uuid
    idempotency_key request_key
    mutate first FirstSlot.by_available(org_id, pool_id, true) as slot else NoCapacity {}
    require free: slot.available else NoCapacity {}
    set slot.available = false checked_by free
    return Allocated { slot_id: slot.slot_id, secret: slot.secret }
  }
  command AllocateAny {
    input request_key: string<128>
    input org_id: uuid
    input pool_id: uuid
    idempotency_key request_key
    mutate any AnySlot.by_available(org_id, pool_id, true) as slot else NoCapacity {}
    require free: slot.available else NoCapacity {}
    set slot.available = false checked_by free
    return Allocated { slot_id: slot.slot_id, secret: slot.secret }
  }
  command FaultAllocateFirst {
    input request_key: string<128>
    input org_id: uuid
    input pool_id: uuid
    input bump: i64
    idempotency_key request_key
    mutate first FirstSlot.by_available(org_id, pool_id, true) as slot else NoCapacity {}
    require free: slot.available else NoCapacity {}
    set slot.available = false checked_by free
    return Allocated { slot_id: slot.slot_id, secret: slot.secret, total: bump + 1 }
  }
  command FaultAllocateAny {
    input request_key: string<128>
    input org_id: uuid
    input pool_id: uuid
    input bump: i64
    idempotency_key request_key
    mutate any AnySlot.by_available(org_id, pool_id, true) as slot else NoCapacity {}
    require free: slot.available else NoCapacity {}
    set slot.available = false checked_by free
    return Allocated { slot_id: slot.slot_id, secret: slot.secret, total: bump + 1 }
  }
"#;

fn selection_slot_uuid(ordinal: u16) -> [u8; 16] {
    let mut bytes = [0u8; 16];
    bytes[0] = 0x01;
    bytes[1] = 0x8f;
    bytes[6] = 0x70;
    bytes[8] = 0x80;
    let be = ordinal.to_be_bytes();
    bytes[14] = be[0];
    bytes[15] = be[1];
    bytes
}

// req: RAP-011
#[test]
fn provider_relationship_pages_continue_past_unrelated_cover_bytes() {
    use riffdb_storage_api::{
        IndexRangePrefixBuilder, OwnedSnapshotReader, ProviderPolicySourceReaderV1,
        SnapshotIndexDirectionV1, SnapshotIndexRangeRequestV1, StorageScanLimit,
    };
    use riffdb_types::exact_provider_budget_v1::ProviderBudget;
    use riffdb_types::{EntityKeyBuilder, IndexEntryKeyBuilder};

    let mut harness = Harness::with_generated(
        "provider-relationship-cover",
        0x88,
        "CreateCoveredEvidence",
        r#"
  entity CoveredEvidence {
    key (org_id: uuid, row_id: u64)
    field body: string<700000>
    index by_org_row (org_id, row_id) cover (body)
  }
  aggregate CoveredEvidenceRows {
    root CoveredEvidence
    partition_by org_id
    conflict_key (org_id, row_id)
  }
  command CreateCoveredEvidence {
    input request_key: string<128>
    input org_id: uuid
    input row_id: u64
    input body: string<700000>
    idempotency_key request_key
    create CoveredEvidence(org_id, row_id) as row else EvidenceExists {}
    set row.body = body
    return EvidenceCreated {}
  }
"#,
    );
    let entity = harness
        .database
        .checked_bundle
        .bundle()
        .schema()
        .entities()
        .iter()
        .find(|entity| entity.name() == "CoveredEvidence")
        .unwrap();
    let index = entity.indexes()[0].id();
    let body = CanonicalValue::string("a".repeat(700_000)).unwrap();
    let mut expected = Vec::new();
    for id in 1..=7 {
        harness.expect_outcome(
            "CreateCoveredEvidence",
            vec![
                ("org_id", CanonicalValue::Uuid(ORG)),
                ("row_id", CanonicalValue::U64(id)),
                ("body", body.clone()),
            ],
            "EvidenceCreated",
        );
        let mut entity_key = EntityKeyBuilder::new(entity.id());
        entity_key.push_uuid(&ORG).unwrap().push_u64(id).unwrap();
        let mut index_key = IndexEntryKeyBuilder::new(index);
        index_key.push_uuid(&ORG).unwrap().push_u64(id).unwrap();
        expected.push(index_key.finish(entity_key.finish().unwrap()).unwrap());
    }
    harness.coordinator.take().unwrap().shutdown().unwrap();
    let ports = open_operational(RedbStore::open(&harness.database.path).unwrap());
    let snapshot = ports.open_owned_snapshot().unwrap();
    let budget = ProviderBudget::new();
    let mut prefix = IndexRangePrefixBuilder::new(index);
    prefix.push_uuid(&ORG).unwrap();
    let lower = prefix.finish().as_bytes().to_vec();
    let mut upper = lower.clone();
    *upper.last_mut().unwrap() += 1;
    let mut seen = Vec::new();
    let mut after = None;
    for _ in 0..2 {
        let request = SnapshotIndexRangeRequestV1::new(
            lower.clone(),
            true,
            upper.clone(),
            false,
            SnapshotIndexDirectionV1::Forward,
            after.take(),
            StorageScanLimit::new(7).unwrap(),
        )
        .unwrap();
        let page = snapshot
            .read_provider_policy_index_range_v1(&request, &budget)
            .expect("unrelated cover bytes must not refuse relationship evidence");
        seen.extend(
            page.entries()
                .iter()
                .map(|entry| entry.value().key().clone()),
        );
        after = page.next_after().map(|key| key.as_bytes().to_vec());
        if after.is_none() {
            break;
        }
    }
    assert_eq!(seen, expected);
    assert!(after.is_none());
    assert_eq!(budget.observation().unwrap().owned_bytes, 0);
}

// req: RAP-007, RAP-011, PERF-005
#[test]
fn a_selector_uses_its_own_aggregate_partition_beside_an_input_addressed_binding() {
    let additions = format!(
        "{SELECTION_RECHECK_ADDITIONS}{}",
        r#"
  command AllocateBesideBig {
    input request_key: string<128>
    input org_id: uuid
    input pool_id: uuid
    input big_id: uuid
    idempotency_key request_key
    mutate Big(org_id, big_id) as big else BigMissing {}
    mutate first FirstSlot.by_available(org_id, pool_id, true) as slot else NoCapacity {}
    require free: slot.available else NoCapacity {}
    set slot.available = false checked_by free
    overwrite big.body = "allocated"
    return Allocated {}
  }
"#,
    );
    let harness = Harness::with_database(RecheckDatabase::create_in(
        "selection-owning-partition",
        0x89,
        &["SeedFirstSlots", "GrantFirstSlot", "AllocateBesideBig"],
        Some(&additions),
        riffdb_storage_redb::JournalExtentProfile::Standard,
    ));
    let org = CanonicalValue::Uuid(ORG);
    let pool = CanonicalValue::Uuid([0x52; 16]);
    let big = CanonicalValue::Uuid([0x53; 16]);
    let slot = CanonicalValue::Uuid(selection_slot_uuid(1));
    harness.expect_outcome(
        "CreateBig",
        vec![
            ("org_id", org.clone()),
            ("big_id", big.clone()),
            ("body", CanonicalValue::string("initial").unwrap()),
        ],
        "BigCreated",
    );
    harness.expect_outcome(
        "SeedFirstSlots",
        vec![
            ("org_id", org.clone()),
            ("pool_id", pool.clone()),
            (
                "slot_ids",
                CanonicalValue::list(vec![slot.clone()]).unwrap(),
            ),
            ("secret", CanonicalValue::string("slot").unwrap()),
        ],
        "SeededFirst",
    );
    harness.expect_outcome(
        "GrantFirstSlot",
        vec![
            ("org_id", org.clone()),
            ("pool_id", pool.clone()),
            ("slot_id", slot),
            ("subject_id", CanonicalValue::Uuid(PRINCIPAL_UUID)),
        ],
        "SlotGranted",
    );
    harness.expect_outcome(
        "AllocateBesideBig",
        vec![("org_id", org), ("pool_id", pool), ("big_id", big)],
        "Allocated",
    );
}

// req: RAP-007, RAP-011
#[test]
fn hidden_selection_witnesses_spend_no_ordinary_write_bytes() {
    use riffdb_storage_api::AuthoritativePointReader;

    let mut harness = Harness::with_database(RecheckDatabase::create_in(
        "selection-write-budget",
        0x8a,
        &["SeedLongSlots", "AllocateLargePayload"],
        Some(
            r#"
  entity LongSlot {
    key (org_id: uuid, pool_id: uuid, slot_id: string<3000>)
    field available: bool
    field owner_id: uuid
    index by_available (org_id, pool_id, available)
  }
  aggregate LongSlots {
    root LongSlot
    partition_by org_id
    conflict_key (org_id, pool_id)
  }
  row policy LongSlotAccess on LongSlot {
    allow read when owner_id == principal.id
    allow create when available == true
    allow update when owner_id == principal.id
  }
  bulk command SeedLongSlots {
    input request_key: string<128>
    input org_id: uuid
    input pool_id: uuid
    input owner_id: uuid
    input slots: list<string<3000>, 1..50>
    idempotency_key request_key
    for slot_id in slots {
      create LongSlot(org_id, pool_id, slot_id) as slot else SlotExists {}
      set slot.available = true
      set slot.owner_id = owner_id
    }
    return SlotsSeeded {}
  }
  event SelectionPayload {
    partition_by (org_id)
    org_id: uuid
    pad: string<1000000>
  }
  command AllocateLargePayload {
    input request_key: string<128>
    input org_id: uuid
    input pool_id: uuid
    input pad: string<1000000>
    idempotency_key request_key
    mutate first LongSlot.by_available(org_id, pool_id, true) as slot else NoCapacity {}
    require free: slot.available else NoCapacity {}
    set slot.available = false checked_by free
    emit SelectionPayload { org_id: org_id, pad: pad }
    emit SelectionPayload { org_id: org_id, pad: pad }
    emit SelectionPayload { org_id: org_id, pad: pad }
    emit SelectionPayload { org_id: org_id, pad: pad }
    return Allocated {}
  }
"#,
        ),
        riffdb_storage_redb::JournalExtentProfile::Standard,
    ));
    let pad = CanonicalValue::string("x".repeat(333_500)).unwrap();
    let mut sequences = Vec::new();
    for (pool, hidden) in [(0xb3, 0), (0xb4, 100)] {
        let pool = CanonicalValue::Uuid([pool; 16]);
        let seed = |owner, slots| {
            harness.expect_outcome(
                "SeedLongSlots",
                vec![
                    ("org_id", CanonicalValue::Uuid(ORG)),
                    ("pool_id", pool.clone()),
                    ("owner_id", CanonicalValue::Uuid(owner)),
                    ("slots", CanonicalValue::list(slots).unwrap()),
                ],
                "SlotsSeeded",
            );
        };
        seed(
            PRINCIPAL_UUID,
            vec![CanonicalValue::string(format!("z000{}", "a".repeat(2990))).unwrap()],
        );
        for batch in 0..hidden / 50 {
            seed(
                [0xb5; 16],
                (0..50)
                    .map(|index| {
                        CanonicalValue::string(format!(
                            "a{:03}{}",
                            50 * batch + index,
                            "a".repeat(2990),
                        ))
                        .unwrap()
                    })
                    .collect(),
            );
        }
        let result = harness
            .execute(harness.prepare(
                "AllocateLargePayload",
                vec![
                    ("org_id", CanonicalValue::Uuid(ORG)),
                    ("pool_id", pool),
                    ("pad", pad.clone()),
                ],
            ))
            .unwrap_or_else(|error| panic!("allocation with {hidden} hidden witnesses: {error:?}"));
        assert_eq!(
            harness
                .database
                .outcome_name("AllocateLargePayload", &result),
            "Allocated",
        );
        sequences.push(committed_sequence(&result));
    }
    harness.coordinator.take().unwrap().shutdown().unwrap();
    let ports = open_operational(RedbStore::open(&harness.database.path).unwrap());
    let dependency_count = |sequence| {
        ports
            .read_commit(sequence)
            .unwrap()
            .unwrap()
            .read_dependencies()
            .as_slice()
            .len()
    };
    assert_eq!(
        dependency_count(sequences[1]),
        dependency_count(sequences[0]) + 100
    );
}

// req: RAP-007, RAP-011
#[test]
fn hidden_selection_witnesses_fit_beside_the_full_writer_policy_budget() {
    use std::fmt::Write as _;

    const ROWS: usize = riffdb_storage_api::MAX_VALIDATION_TARGETS / 2 - 32;
    const FINAL_SLOT: u16 = 67;
    let selection = SELECTION_RECHECK_ADDITIONS.replace(
        "    child FirstSlotGrant\n",
        "    child FirstSlotGrant\n    child PolicyBudgetRow\n    child PolicyBudgetGrant\n",
    );
    let mut additions = format!(
        "{selection}{}",
        r#"
  entity PolicyBudgetRow {
    key (org_id: uuid, pool_id: uuid, slot_id: uuid, row_id: u64)
  }
  entity PolicyBudgetGrant {
    key (org_id: uuid, pool_id: uuid, slot_id: uuid, row_id: u64, subject_id: uuid)
    index by_row_subject (org_id, pool_id, slot_id, row_id, subject_id)
  }
  row policy PolicyBudgetAccess on PolicyBudgetRow {
    allow create when org_id == org_id
    allow read when exists PolicyBudgetGrant.by_row_subject(org_id, pool_id, slot_id, row_id, principal.id)
    allow update when exists PolicyBudgetGrant.by_row_subject(org_id, pool_id, slot_id, row_id, org_id)
  }
  bulk command SeedPolicyBudget {
    input request_key: string<128>
    input org_id: uuid
    input pool_id: uuid
    input root_id: uuid
    input subject_id: uuid
    input rows: list<u64, 1..256>
    idempotency_key request_key
    for row_id in rows {
      create PolicyBudgetRow(org_id, pool_id, root_id, row_id) as row else DuplicateBudgetRow {}
      create PolicyBudgetGrant(org_id, pool_id, root_id, row_id, subject_id) as reader else DuplicateBudgetReader {}
      create PolicyBudgetGrant(org_id, pool_id, root_id, row_id, org_id) as updater else DuplicateBudgetUpdater {}
    }
    return BudgetSeeded {}
  }
  command AllocateBesidePolicyBudget {
    input request_key: string<128>
    input org_id: uuid
    input pool_id: uuid
    input root_id: uuid
    input allocate: bool
    idempotency_key request_key
    mutate first FirstSlot.by_available(org_id, pool_id, true) as slot else NoCapacity {}
"#,
    );
    for id in 1..=ROWS {
        writeln!(
            additions,
            "    mutate PolicyBudgetRow(org_id, pool_id, root_id, {id}) as checked{id} else BudgetRowMissing {{}}"
        )
        .unwrap();
    }
    additions.push_str(
        r#"
    require should_allocate: allocate else Checked {}
    require free: slot.available else NoCapacity {}
    set slot.available = false checked_by free
    return Allocated { slot_id: slot.slot_id }
  }
"#,
    );
    let harness = Harness::with_database(RecheckDatabase::create_in(
        "selection-policy-budget",
        0x87,
        &[
            "SeedPolicyBudget",
            "SeedFirstSlots",
            "GrantFirstSlot",
            "AllocateFirst",
            "AllocateBesidePolicyBudget",
        ],
        Some(&additions),
        riffdb_storage_redb::JournalExtentProfile::Standard,
    ));
    let ids = (1..=u64::try_from(ROWS).unwrap())
        .map(CanonicalValue::U64)
        .collect::<Vec<_>>();
    let pool = CanonicalValue::Uuid([0xb1; 16]);
    let root = CanonicalValue::Uuid(selection_slot_uuid(1));
    let seed = |slots: std::ops::RangeInclusive<u16>| {
        harness.expect_outcome(
            "SeedFirstSlots",
            vec![
                ("org_id", CanonicalValue::Uuid(ORG)),
                ("pool_id", pool.clone()),
                ("secret", CanonicalValue::string("slot").unwrap()),
                (
                    "slot_ids",
                    CanonicalValue::list(
                        slots
                            .map(|id| CanonicalValue::Uuid(selection_slot_uuid(id)))
                            .collect(),
                    )
                    .unwrap(),
                ),
            ],
            "SeededFirst",
        );
    };
    seed(1..=1);
    for batch in ids.chunks(256) {
        harness.expect_outcome(
            "SeedPolicyBudget",
            vec![
                ("org_id", CanonicalValue::Uuid(ORG)),
                ("pool_id", pool.clone()),
                ("root_id", root.clone()),
                ("subject_id", CanonicalValue::Uuid(PRINCIPAL_UUID)),
                ("rows", CanonicalValue::list(batch.to_vec()).unwrap()),
            ],
            "BudgetSeeded",
        );
    }

    // The ordinary Write/Read probes and one selected witness fit. The next
    // window also rechecks 65 hidden witnesses in the same logical partition.
    for selected in [1, FINAL_SLOT] {
        if selected == FINAL_SLOT {
            seed(2..=FINAL_SLOT);
        }
        harness.expect_outcome(
            "GrantFirstSlot",
            vec![
                ("org_id", CanonicalValue::Uuid(ORG)),
                ("pool_id", pool.clone()),
                (
                    "slot_id",
                    CanonicalValue::Uuid(selection_slot_uuid(selected)),
                ),
                ("subject_id", CanonicalValue::Uuid(PRINCIPAL_UUID)),
            ],
            "SlotGranted",
        );
        let result = harness
            .execute(harness.prepare(
                "AllocateBesidePolicyBudget",
                vec![
                    ("org_id", CanonicalValue::Uuid(ORG)),
                    ("pool_id", pool.clone()),
                    ("root_id", root.clone()),
                    ("allocate", CanonicalValue::Bool(false)),
                ],
            ))
            .unwrap_or_else(|error| panic!("allocation through slot {selected}: {error:?}"));
        assert_eq!(
            harness
                .database
                .outcome_name("AllocateBesidePolicyBudget", &result),
            "Checked",
        );
        if selected == 1 {
            harness.expect_outcome(
                "AllocateFirst",
                vec![
                    ("org_id", CanonicalValue::Uuid(ORG)),
                    ("pool_id", pool.clone()),
                ],
                "Allocated",
            );
        }
    }
    harness.expect_outcome(
        "AllocateBesidePolicyBudget",
        vec![
            ("org_id", CanonicalValue::Uuid(ORG)),
            ("pool_id", pool),
            ("root_id", root),
            ("allocate", CanonicalValue::Bool(true)),
        ],
        "Allocated",
    );
}

/// ADR-0425 decision 4, OBL-0425-5: At the commit crate's public boundary, with
/// a test-fixtures hook held between evaluation and commit, a relationship row
/// that makes a passed-over candidate visible (mutate first, empty and ceiling
/// outcomes) or the selected candidate hidden causes one rollback and
/// reevaluation, and the answer matches commit-time visibility; for a non-empty
/// mutate any, a passed-over candidate becoming visible causes none.
// req: RAP-006, RAP-007, RAP-011
#[test]
fn a_selection_visibility_change_before_commit_reevaluates_the_command() {
    use riffdb_contract_ir::CommandExplain;
    use riffdb_storage_api::AuthoritativePointReader;

    let mut harness = Harness::with_database(RecheckDatabase::create_in(
        "selection-visibility-recheck",
        0x68,
        &[
            "CreateDocument",
            "SeedFirstSlots",
            "SeedAnySlots",
            "GrantFirstSlot",
            "RevokeFirstSlot",
            "GrantAnySlot",
            "RevokeAnySlot",
            "AllocateFirst",
            "AllocateAny",
            "FaultAllocateFirst",
            "FaultAllocateAny",
        ],
        Some(SELECTION_RECHECK_ADDITIONS),
        riffdb_storage_redb::JournalExtentProfile::Standard,
    ));

    let probe_conflicts: Arc<dyn riffdb_conflict::ConflictManager> = Arc::new(
        ShardedConflictManager::new(ConflictManagerConfig::default()).expect("probe conflicts"),
    );
    let probe_clock: Arc<dyn AdmissionClock> = Arc::new(FixedClock(timestamp(1_700_000_010)));
    let probe_uuids: Arc<dyn ServiceUuidV7Source> = Arc::new(SequentialUuidV7Source::new(0x9000));

    let execute_with_intervening_relationship_write =
        |harness: &Harness,
         intervening_cmd: &'static str,
         pool: u8,
         ordinal: u16,
         alloc: CommandExecutionPreparation| {
            let key_text = format!(
                "{intervening_cmd}-intervening-{}",
                harness
                    .database
                    .request_counter
                    .fetch_add(1, Ordering::Relaxed)
            );
            let intervening = harness.prepare_with_key(
                intervening_cmd,
                key_text,
                vec![
                    ("org_id", CanonicalValue::Uuid(ORG)),
                    ("pool_id", CanonicalValue::Uuid([pool; 16])),
                    (
                        "slot_id",
                        CanonicalValue::Uuid(selection_slot_uuid(ordinal)),
                    ),
                    ("subject_id", CanonicalValue::Uuid(PRINCIPAL_UUID)),
                ],
            );
            stage_before_next_selection_commit_for_test(
                intervening,
                Arc::clone(&probe_conflicts),
                Arc::clone(&probe_clock),
                Arc::clone(&probe_uuids),
            );
            let alloc_res = harness.execute(alloc).expect("allocation completes");
            let intervening_res = take_before_selection_commit_result_for_test()
                .expect("hook fired between evaluation and commit")
                .expect("intervening relationship write committed");
            (intervening_res, alloc_res)
        };

    let seed_batch = |harness: &Harness,
                      cmd: &'static str,
                      tag: &str,
                      pool: u8,
                      ordinals: &[u16],
                      secret: &str| {
        for (chunk_idx, chunk) in ordinals.chunks(200).enumerate() {
            let items = chunk
                .iter()
                .map(|ordinal| CanonicalValue::Uuid(selection_slot_uuid(*ordinal)))
                .collect();
            let res = harness
                .execute(harness.prepare_with_key(
                    cmd,
                    format!("{cmd}-{tag}-pool-{pool}-{chunk_idx}"),
                    vec![
                        ("org_id", CanonicalValue::Uuid(ORG)),
                        ("pool_id", CanonicalValue::Uuid([pool; 16])),
                        ("slot_ids", CanonicalValue::list(items).expect("list")),
                        ("secret", CanonicalValue::string(secret).expect("secret")),
                    ],
                ))
                .expect("seed pool");
            assert!(matches!(
                harness.database.outcome_name(cmd, &res).as_str(),
                "SeededFirst" | "SeededAny"
            ));
        }
    };
    let seed_pool = |harness: &Harness, cmd: &'static str, pool: u8, slots: &[(u16, &str)]| {
        for (idx, (ordinal, secret)) in slots.iter().enumerate() {
            seed_batch(
                harness,
                cmd,
                &format!("s{idx}"),
                pool,
                std::slice::from_ref(ordinal),
                secret,
            );
        }
    };

    let grant_cmd = |harness: &Harness, cmd: &'static str, pool: u8, ordinal: u16| {
        harness.prepare(
            cmd,
            vec![
                ("org_id", CanonicalValue::Uuid(ORG)),
                ("pool_id", CanonicalValue::Uuid([pool; 16])),
                (
                    "slot_id",
                    CanonicalValue::Uuid(selection_slot_uuid(ordinal)),
                ),
                ("subject_id", CanonicalValue::Uuid(PRINCIPAL_UUID)),
            ],
        )
    };
    let alloc_cmd = |harness: &Harness, cmd: &'static str, key: &str, pool: u8| {
        harness.prepare_with_key(
            cmd,
            key.to_owned(),
            vec![
                ("org_id", CanonicalValue::Uuid(ORG)),
                ("pool_id", CanonicalValue::Uuid([pool; 16])),
            ],
        )
    };

    let mut verified_commits = Vec::new();

    // 1. mutate first: passed-over hidden candidate (slot 1) ahead of admitted
    //    slot 2 becomes visible before commit -> 1 rollback and reevaluation,
    //    selecting slot 1 instead of slot 2.
    const POOL_FIRST_SKIP: u8 = 0xa1;
    seed_pool(
        &harness,
        "SeedFirstSlots",
        POOL_FIRST_SKIP,
        &[(1, "slot-1-became-visible"), (2, "slot-2-was-visible")],
    );
    harness
        .execute(grant_cmd(&harness, "GrantFirstSlot", POOL_FIRST_SKIP, 2))
        .expect("grant slot 2");
    let rechecks = changed_observation_rechecks_for_test(harness.capability());
    let (granted, allocated) = execute_with_intervening_relationship_write(
        &harness,
        "GrantFirstSlot",
        POOL_FIRST_SKIP,
        1,
        alloc_cmd(
            &harness,
            "AllocateFirst",
            "recheck-first-skip",
            POOL_FIRST_SKIP,
        ),
    );
    assert_eq!(
        harness.database.outcome_name("GrantFirstSlot", &granted),
        "SlotGranted"
    );
    assert!(committed_sequence(&granted) < committed_sequence(&allocated));
    assert_eq!(
        harness.database.outcome_name("AllocateFirst", &allocated),
        "Allocated"
    );
    assert_eq!(
        returned_secret(&allocated).as_deref(),
        Some("slot-1-became-visible"),
        "mutate first must reevaluate and select newly visible slot 1"
    );
    assert_eq!(
        changed_observation_rechecks_for_test(harness.capability()),
        rechecks + 1,
        "passed-over mutate first candidate becoming visible causes one rollback"
    );
    verified_commits.push((
        "AllocateFirst",
        "recheck-first-skip",
        POOL_FIRST_SKIP,
        allocated,
        vec!["slot-2-was-visible"],
    ));

    // 2. Empty outcomes (mutate first and mutate any): hidden-only pool
    //    evaluates NoCapacity, Grant*Slot makes passed-over slot 1 visible
    //    before commit -> 1 rollback and reevaluation -> Allocated on slot 1.
    for (seed_cmd, grant_name, alloc_name, pool) in [
        ("SeedFirstSlots", "GrantFirstSlot", "AllocateFirst", 0xa2u8),
        ("SeedAnySlots", "GrantAnySlot", "AllocateAny", 0xa3u8),
    ] {
        seed_pool(&harness, seed_cmd, pool, &[(1, "empty-to-visible-secret")]);
        let rechecks = changed_observation_rechecks_for_test(harness.capability());
        let key = format!("recheck-empty-{alloc_name}");
        let (granted, allocated) = execute_with_intervening_relationship_write(
            &harness,
            grant_name,
            pool,
            1,
            alloc_cmd(&harness, alloc_name, &key, pool),
        );
        assert_eq!(
            harness.database.outcome_name(grant_name, &granted),
            "SlotGranted"
        );
        assert!(committed_sequence(&granted) < committed_sequence(&allocated));
        assert_eq!(
            harness.database.outcome_name(alloc_name, &allocated),
            "Allocated",
            "{alloc_name} empty outcome must reevaluate when passed-over candidate becomes visible"
        );
        assert_eq!(
            returned_secret(&allocated).as_deref(),
            Some("empty-to-visible-secret")
        );
        assert_eq!(
            changed_observation_rechecks_for_test(harness.capability()),
            rechecks + 1,
            "{alloc_name} empty outcome visibility change causes one rollback"
        );
        verified_commits.push((
            alloc_name,
            Box::leak(key.into_boxed_str()),
            pool,
            allocated,
            vec![],
        ));
    }

    // 3. Ceiling outcomes (mutate first and mutate any): 256 hidden candidates
    //    evaluate ResourceLimit, Grant*Slot makes passed-over slot 10 visible
    //    before commit -> 1 rollback in recheck_selected_fault_policy and
    //    reevaluation -> Allocated on slot 10.
    for (seed_cmd, grant_name, alloc_name, pool) in [
        ("SeedFirstSlots", "GrantFirstSlot", "AllocateFirst", 0xa4u8),
        ("SeedAnySlots", "GrantAnySlot", "AllocateAny", 0xa5u8),
    ] {
        let hidden_before: Vec<u16> = (1u16..10).collect();
        let hidden_after: Vec<u16> = (11u16..=256).collect();
        seed_batch(
            &harness,
            seed_cmd,
            "ceil-before",
            pool,
            &hidden_before,
            "ceiling-still-hidden-secret",
        );
        seed_batch(
            &harness,
            seed_cmd,
            "ceil-10",
            pool,
            &[10],
            "ceiling-slot-10-visible",
        );
        seed_batch(
            &harness,
            seed_cmd,
            "ceil-after",
            pool,
            &hidden_after,
            "ceiling-still-hidden-secret",
        );
        let rechecks = changed_observation_rechecks_for_test(harness.capability());
        let key = format!("recheck-ceiling-{alloc_name}");
        let (granted, allocated) = execute_with_intervening_relationship_write(
            &harness,
            grant_name,
            pool,
            10,
            alloc_cmd(&harness, alloc_name, &key, pool),
        );
        assert_eq!(
            harness.database.outcome_name(grant_name, &granted),
            "SlotGranted"
        );
        assert!(committed_sequence(&granted) < committed_sequence(&allocated));
        assert_eq!(
            harness.database.outcome_name(alloc_name, &allocated),
            "Allocated",
            "{alloc_name} ceiling outcome must reevaluate when passed-over candidate becomes visible"
        );
        assert_eq!(
            returned_secret(&allocated).as_deref(),
            Some("ceiling-slot-10-visible")
        );
        assert_eq!(
            changed_observation_rechecks_for_test(harness.capability()),
            rechecks + 1,
            "{alloc_name} ceiling outcome visibility change causes one rollback"
        );
        verified_commits.push((
            alloc_name,
            Box::leak(key.into_boxed_str()),
            pool,
            allocated,
            vec!["ceiling-still-hidden-secret"],
        ));
    }

    // 4. Selected candidate becoming hidden (mutate first and mutate any):
    //    slot 1 is granted when evaluated, Revoke*Slot hides it before commit
    //    -> 1 rollback and reevaluation -> NoCapacity (never AuthorizationDenied
    //    and never releasing slot 1's secret).
    for (seed_cmd, grant_name, revoke_name, alloc_name, pool) in [
        (
            "SeedFirstSlots",
            "GrantFirstSlot",
            "RevokeFirstSlot",
            "AllocateFirst",
            0xa6u8,
        ),
        (
            "SeedAnySlots",
            "GrantAnySlot",
            "RevokeAnySlot",
            "AllocateAny",
            0xa7u8,
        ),
    ] {
        seed_pool(&harness, seed_cmd, pool, &[(1, "revoked-selected-secret")]);
        harness
            .execute(grant_cmd(&harness, grant_name, pool, 1))
            .expect("grant slot 1");
        let rechecks = changed_observation_rechecks_for_test(harness.capability());
        let key = format!("recheck-selected-hidden-{alloc_name}");
        let (revoked, after_revoke) = execute_with_intervening_relationship_write(
            &harness,
            revoke_name,
            pool,
            1,
            alloc_cmd(&harness, alloc_name, &key, pool),
        );
        assert_eq!(
            harness.database.outcome_name(revoke_name, &revoked),
            "SlotRevoked"
        );
        assert!(committed_sequence(&revoked) < committed_sequence(&after_revoke));
        assert_eq!(
            harness.database.outcome_name(alloc_name, &after_revoke),
            "NoCapacity",
            "{alloc_name} selected candidate becoming hidden must reevaluate to NoCapacity"
        );
        assert_eq!(returned_secret(&after_revoke), None);
        assert_eq!(
            changed_observation_rechecks_for_test(harness.capability()),
            rechecks + 1,
            "{alloc_name} selected candidate becoming hidden causes one rollback"
        );
        verified_commits.push((
            alloc_name,
            Box::leak(key.into_boxed_str()),
            pool,
            after_revoke,
            vec!["revoked-selected-secret"],
        ));
    }

    // 5. Non-empty mutate any: hidden slot 1 lies ahead of visible slot 2.
    //    AllocateAny selects slot 2; GrantAnySlot(slot 1) makes passed-over slot 1
    //    visible before commit -> ZERO rollbacks, commits Allocated on slot 2.
    const POOL_ANY_NONEMPTY: u8 = 0xa8;
    seed_pool(
        &harness,
        "SeedAnySlots",
        POOL_ANY_NONEMPTY,
        &[(1, "passed-over-any-slot-1"), (2, "selected-any-slot-2")],
    );
    harness
        .execute(grant_cmd(&harness, "GrantAnySlot", POOL_ANY_NONEMPTY, 2))
        .expect("grant slot 2");
    let rechecks = changed_observation_rechecks_for_test(harness.capability());
    let (granted, any_allocated) = execute_with_intervening_relationship_write(
        &harness,
        "GrantAnySlot",
        POOL_ANY_NONEMPTY,
        1,
        alloc_cmd(
            &harness,
            "AllocateAny",
            "recheck-any-no-rollback",
            POOL_ANY_NONEMPTY,
        ),
    );
    assert_eq!(
        harness.database.outcome_name("GrantAnySlot", &granted),
        "SlotGranted"
    );
    assert!(committed_sequence(&granted) < committed_sequence(&any_allocated));
    assert_eq!(
        harness.database.outcome_name("AllocateAny", &any_allocated),
        "Allocated"
    );
    assert_eq!(
        returned_secret(&any_allocated).as_deref(),
        Some("selected-any-slot-2"),
        "non-empty mutate any keeps its selected slot 2"
    );
    assert_eq!(
        changed_observation_rechecks_for_test(harness.capability()),
        rechecks,
        "for a non-empty mutate any, a passed-over candidate becoming visible causes zero rollbacks"
    );
    verified_commits.push((
        "AllocateAny",
        "recheck-any-no-rollback",
        POOL_ANY_NONEMPTY,
        any_allocated,
        vec!["passed-over-any-slot-1"],
    ));

    // 6. Selected candidate becoming hidden when a post-selection execution
    //    fault occurred (mutate first and mutate any):
    //    (a) Only slot 1 is granted. FaultAllocate* admits slot 1 and hits
    //        ArithmeticFault on `bump + 1` (`bump = i64::MAX`), then Revoke*Slot
    //        hides slot 1 before begin_execution_failure_transition commits ->
    //        1 rollback and reevaluation -> NoCapacity (zero persisted execution
    //        failure and zero released secret).
    //    (b) Slots 1 and 2 are both granted. FaultAllocate* admits slot 1 and
    //        faults, Revoke*Slot hides slot 1 -> 1 rollback and reevaluation ->
    //        passes over hidden slot 1, admits still-visible slot 2, faults,
    //        passes check_fault (Unchanged), and commits ArithmeticFault.
    let fault_alloc_cmd = |harness: &Harness, cmd: &'static str, key: &str, pool: u8| {
        harness.prepare_with_key(
            cmd,
            key.to_owned(),
            vec![
                ("org_id", CanonicalValue::Uuid(ORG)),
                ("pool_id", CanonicalValue::Uuid([pool; 16])),
                ("bump", CanonicalValue::I64(i64::MAX)),
            ],
        )
    };
    let mut verified_fault_replays = Vec::new();
    for (seed_cmd, grant_name, revoke_name, fault_cmd, pool_empty, pool_next) in [
        (
            "SeedFirstSlots",
            "GrantFirstSlot",
            "RevokeFirstSlot",
            "FaultAllocateFirst",
            0xa9u8,
            0xaau8,
        ),
        (
            "SeedAnySlots",
            "GrantAnySlot",
            "RevokeAnySlot",
            "FaultAllocateAny",
            0xabu8,
            0xacu8,
        ),
    ] {
        // (a) Single admitted candidate hidden before fault commit -> NoCapacity.
        seed_pool(
            &harness,
            seed_cmd,
            pool_empty,
            &[(1, "fault-revoked-selected-secret")],
        );
        harness
            .execute(grant_cmd(&harness, grant_name, pool_empty, 1))
            .expect("grant slot 1 for fault");
        let rechecks = changed_observation_rechecks_for_test(harness.capability());
        let key_empty = format!("recheck-fault-selected-hidden-{fault_cmd}");
        let (revoked, after_fault_revoke) = execute_with_intervening_relationship_write(
            &harness,
            revoke_name,
            pool_empty,
            1,
            fault_alloc_cmd(&harness, fault_cmd, &key_empty, pool_empty),
        );
        assert_eq!(
            harness.database.outcome_name(revoke_name, &revoked),
            "SlotRevoked"
        );
        assert!(committed_sequence(&revoked) < committed_sequence(&after_fault_revoke));
        assert_eq!(
            harness
                .database
                .outcome_name(fault_cmd, &after_fault_revoke),
            "NoCapacity",
            "{fault_cmd} post-selection fault whose selected candidate became hidden must reevaluate to NoCapacity without persisting ExecutionFailed"
        );
        assert_eq!(returned_secret(&after_fault_revoke), None);
        assert_eq!(
            changed_observation_rechecks_for_test(harness.capability()),
            rechecks + 1,
            "{fault_cmd} post-selection fault visibility change causes one rollback"
        );
        let CommandExecutionResult::Committed(first_no_cap) = &after_fault_revoke else {
            panic!("expected Committed NoCapacity after post-selection fault reevaluation");
        };
        let replay_no_cap = harness
            .execute(fault_alloc_cmd(&harness, fault_cmd, &key_empty, pool_empty))
            .expect("replay NoCapacity succeeds");
        let CommandExecutionResult::Committed(replayed_no_cap) = &replay_no_cap else {
            panic!("expected Committed NoCapacity replay, never ExecutionFailed");
        };
        assert_eq!(
            replayed_no_cap.disposition(),
            CommittedOutcomeDisposition::Replay
        );
        assert_eq!(
            replayed_no_cap.stored_outcome(),
            first_no_cap.stored_outcome()
        );
        verified_fault_replays.push((
            first_no_cap.stored_outcome().clone(),
            vec!["fault-revoked-selected-secret"],
        ));

        // (b) Slot 1 and slot 2 admitted; slot 1 hidden before fault commit ->
        //     1 rollback, reevaluates onto slot 2, passes check_fault, and
        //     terminalizes ArithmeticFault.
        seed_pool(
            &harness,
            seed_cmd,
            pool_next,
            &[
                (1, "fault-hidden-slot-1-secret"),
                (2, "fault-visible-slot-2-secret"),
            ],
        );
        harness
            .execute(grant_cmd(&harness, grant_name, pool_next, 1))
            .expect("grant slot 1");
        harness
            .execute(grant_cmd(&harness, grant_name, pool_next, 2))
            .expect("grant slot 2");
        let rechecks_next = changed_observation_rechecks_for_test(harness.capability());
        let key_next = format!("recheck-fault-next-slot-{fault_cmd}");
        let (revoked_next, faulted_next) = execute_with_intervening_relationship_write(
            &harness,
            revoke_name,
            pool_next,
            1,
            fault_alloc_cmd(&harness, fault_cmd, &key_next, pool_next),
        );
        assert_eq!(
            harness.database.outcome_name(revoke_name, &revoked_next),
            "SlotRevoked"
        );
        let CommandExecutionResult::ExecutionFailed(failed) = &faulted_next else {
            panic!("expected ExecutionFailed on second admitted slot, got {faulted_next:?}");
        };
        assert_eq!(
            failed.code(),
            riffdb_types::ExecutionFailureCode::ArithmeticFault
        );
        assert_eq!(
            changed_observation_rechecks_for_test(harness.capability()),
            rechecks_next + 1,
            "{fault_cmd} hiding slot 1 rolls back once before faulting on slot 2"
        );
    }

    // Verify explain output for both protected selectors names policy filtering
    // and the 256 ceiling with no data or count.
    for cmd_name in ["AllocateFirst", "AllocateAny"] {
        let plan = harness
            .database
            .checked_bundle
            .bundle()
            .commands()
            .iter()
            .find(|c| c.name() == cmd_name)
            .expect("command plan");
        let explain = CommandExplain::from_plan(plan).render_text();
        assert!(
            explain.contains("policy-filtered=update")
                && explain.contains("policy-inspection-ceiling=256"),
            "{cmd_name} explain must state policy filter and 256 ceiling: {explain}"
        );
    }

    // Verify replay, persisted idempotency outcome, commit record, and
    // provenance for every case above, plus absence of every hidden secret.
    let mut persisted_checks = Vec::new();
    for (cmd_name, key, pool, first_res, forbidden) in verified_commits {
        let CommandExecutionResult::Committed(first_committed) = &first_res else {
            panic!("expected committed result");
        };
        let replay_res = harness
            .execute(alloc_cmd(&harness, cmd_name, key, pool))
            .expect("replay succeeds");
        let CommandExecutionResult::Committed(replay_committed) = &replay_res else {
            panic!("expected committed replay");
        };
        assert_eq!(
            replay_committed.disposition(),
            CommittedOutcomeDisposition::Replay
        );
        assert_eq!(
            replay_committed.stored_outcome(),
            first_committed.stored_outcome()
        );
        for token in &forbidden {
            assert!(
                !format!(
                    "{:?}",
                    first_committed.stored_outcome().declared_outcome().value()
                )
                .contains(token),
                "released outcome leaked {token}"
            );
            assert!(
                !format!(
                    "{:?}",
                    replay_committed.stored_outcome().declared_outcome().value()
                )
                .contains(token),
                "replayed outcome leaked {token}"
            );
        }
        persisted_checks.push((first_committed.stored_outcome().clone(), forbidden));
    }
    persisted_checks.extend(verified_fault_replays);

    harness.pauses.release(Point::BeforeCommandApply);
    if let Some(coordinator) = harness.coordinator.take() {
        coordinator.shutdown().expect("coordinator drains");
    }
    let reopened = open_operational(RedbStore::open(&harness.database.path).expect("reopen"));
    for (expected_outcome, forbidden) in persisted_checks {
        let stored = reopened
            .read_stored_outcome(expected_outcome.identity())
            .expect("read stored outcome")
            .expect("stored outcome present");
        assert_eq!(stored, expected_outcome);
        let commit = reopened
            .read_commit(expected_outcome.commit_sequence())
            .expect("read commit")
            .expect("commit present");
        assert_eq!(
            commit.declared_outcome(),
            expected_outcome.declared_outcome()
        );
        let prov = reopened
            .read_provenance(expected_outcome.provenance_id())
            .expect("read provenance")
            .expect("provenance present");
        assert_eq!(
            prov.outcome_id(),
            expected_outcome.declared_outcome().outcome_id()
        );
        assert_eq!(prov.commit_sequence(), expected_outcome.commit_sequence());
        for token in &forbidden {
            assert!(!format!("{:?}", commit.declared_outcome().value()).contains(token));
        }
    }
}
