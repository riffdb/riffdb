#![forbid(unsafe_code)]

//! Columnar projection engine core (ADR-0086 prototype).
//!
//! # Rebuildability
//!
//! Entity-row projections are **snapshot-rebuildable only** (ADR-0086 §1).
//! Commit records carry entity references (target, version, post-image hash)
//! without post-images. Row values are loaded from current authoritative entity
//! state via `AuthoritativePointReader::read_entity`, gated by
//! `CommittedEntityReferenceV2::matches`. Intermediate versions that raced
//! ahead of the commit being applied are never taken from current state at the
//! earlier sequence; they wait for their own commit (D4).
//!
//! # Central invariant — apply protocol (D4)
//!
//! Commits are consumed in total order from
//! `AuthoritativeScanReader::scan_commits`. For each projected entity
//! reference R in commit C:
//!
//! 1. Read the current entity record.
//! 2. If `R.matches(&record)`, apply that exact post-image into the working
//!    delta (upsert by primary key, store `entity_version`).
//! 3. If the live version is greater than `R.entity_version`, **do not** apply
//!    the newer record at C. Record the entity in a deferred set. The commit
//!    that produced the live version will apply it when reached.
//!
//! **Frontier rules:**
//!
//! - The *processed* position advances for every commit (including irrelevant
//!   ones).
//! - The *published* (visible) frontier advances to F only when the deferred
//!   set is empty after processing F — frontier holdback. Resolving a deferral
//!   jumps the published frontier forward over the held range in one atomic
//!   snapshot swap.
//! - Publication is an atomic swap of
//!   `Arc<ColumnarSnapshot { segments, delta, visible_frontier }>` **after** a
//!   commit's full effects are in the working state. Readers never observe a
//!   partially applied commit or a mid-holdback half-state.
//!
//! Projection state is derived and rebuildable. The commit log and entity state
//! are authoritative (AGENTS.md boundary #8).
//!
//! # Deletes and tombstones
//!
//! Entity deletes are observed from commit provenance (`affected_entities` minus
//! live `entity_references`), masked from in-memory delta and immutable segments
//! via `segment_masked` in V1 (and physically compacted out of touched org
//! segments on checkpoint), and propagated through V2 streaming tail collapse
//! so deleted rows are removed from snapshot merges without altering segment
//! file formats. Forward-race deletes (entity created/updated at commit N and
//! deleted at N+1 before the worker reaches N) open a holdback resolved by the
//! later delete commit.
//!
//! # What this crate is not
//!
//! - No public wire/RPC surface (CP2).
//! - No query grammar or parser (ADR-0087 grammar is out of CP1).
//! - No threads, tokio, timers, or runtime.
//! - No dependency on `riffdb-projection` or `riffdb-storage-redb`.

mod apply;
// WP-712 mechanics remain inert until ADR-0161's differential and performance
// gates select them from the production query path.
mod ann_cache;
#[expect(
    dead_code,
    reason = "WP-712 batch mechanics remain inert until ADR-0161 selects them"
)]
mod batch;
mod checkpoint;
mod definition;
mod engine;
mod error;
mod generation_root;
mod generation_v2;
mod hnsw;
pub use ann_cache::NearestGraphCache;
#[cfg(feature = "test-fixtures")]
pub use ann_cache::ReadyGraphMemory;
pub use hnsw::{
    MAX_HNSW_SEGMENTS_PER_PARTITION, MAX_HNSW_SHARD_ROWS, MAX_PARTITIONED_HNSW_ROWS,
    PartitionedHnswIndex,
};
mod hooks;
mod identity;
mod manifest_v2;
pub mod nearest;
mod outcome;
mod prepared_generation;
mod query;
mod segment_v2;
mod store;
mod streaming_v2;

pub use apply::ApplyProgress;
#[doc(hidden)]
pub use apply::WorkerApplyOutcome;
pub use checkpoint::{CheckpointError, ColumnarAmplification, ManifestV1, SegmentInventoryEntry};
pub use definition::{
    COLUMNAR_LAYOUT_VERSION_V1, COLUMNAR_LAYOUT_VERSION_V2, ColumnarProjectionDefinition,
    DefinitionError, DefinitionFingerprint, LAYOUT_VERSION, ProviderDescriptorError,
    RegisteredDefinition, VectorAnnConfig, VectorProviderProfileV1,
};
pub use engine::{ColumnarEngine, ColumnarSnapshotRebuild, OpenOptions};
pub use error::{ColumnarError, StorageFailure};
pub use generation_root::{
    COLUMNAR_GENERATION_ROOT_FILE_NAME_V1, COLUMNAR_GENERATION_ROOT_FORMAT_VERSION_V1,
    ColumnarGenerationRootError, ColumnarGenerationRootV1, ColumnarGenerationRootV1Entry,
    MAX_COLUMNAR_GENERATION_ROOT_V1_BYTES, MAX_COLUMNAR_GENERATION_ROOT_V1_PARTITIONS,
    PhysicalGenerationFingerprintV1,
};
pub use generation_v2::{ColumnarV2GenerationError, ValidatedColumnarV2Generation};
pub use identity::{
    ColumnarDefinitionSemanticsV1, ColumnarIdentityError, ColumnarProjectionSpecV1,
    ColumnarSpecReplayLimitsV1, ColumnarVectorSpecExtensionV1,
    MAX_COLUMNAR_DEFINITION_SEMANTICS_V1_BYTES, MAX_COLUMNAR_PROJECTION_SPEC_PAYLOAD_V1_BYTES,
    MAX_COLUMNAR_VECTOR_EXTENSION_V1_BYTES,
};
pub use manifest_v2::{
    ColumnarManifestV2, ColumnarManifestV2Entry, MAX_COLUMNAR_MANIFEST_V2_BYTES,
    MAX_COLUMNAR_MANIFEST_V2_SEGMENTS,
};
pub use outcome::{
    ColumnarOutcome, DegradedReason, ProjectionBuilding, ProjectionDegraded, ProjectionInvalid,
    ProjectionLagging, ProjectionReady, ProjectionRebuilding, RebuildingReason,
    VectorStalenessThresholdsV1, frontier_lag_sequences, lagging_for,
};
pub use prepared_generation::{PreparedColumnarGenerationRepository, PreparedColumnarGenerationV1};
pub use query::{
    AggregateOp, AggregateValue, AnnExecutionStats, ColumnPredicate, ColumnarQueryRequest,
    ColumnarSnapshotRef, ColumnarTimeBucket, GroupBySpec, MAX_COLUMNAR_DISTINCT_VALUES_V1,
    NearestCandidate, NearestCandidateAdmission, NearestQueryAdmissionError, NearestQueryRequest,
    NearestQueryResult, NearestResultRow, NearestSearchKind, OrderSpec, QueryBudget, QueryError,
    QueryResult, QueryRow, QueryRowPosition, QueryRows, QueryRowsPage, SortDirection,
    nearest_query_snapshot_with_admission, nearest_query_snapshot_with_cache, query_snapshot_page,
    query_snapshot_with_policy_admission,
};
#[cfg(any(test, feature = "test-fixtures"))]
#[doc(hidden)]
pub use query::{nearest_query_snapshot, query_snapshot};
pub use riffdb_types::ColumnarProjectionSourceV1;
pub use segment_v2::{
    COLUMNAR_ENCODING_REGISTRY_VERSION_V1, COLUMNAR_MANIFEST_FORMAT_VERSION_V1,
    COLUMNAR_MANIFEST_FORMAT_VERSION_V2, COLUMNAR_SEGMENT_FORMAT_VERSION_V2, MAX_SEGMENT_V2_BYTES,
    MAX_SEGMENT_V2_COLUMNS, MAX_SEGMENT_V2_ROWS, SegmentV2, SegmentV2Cell, SegmentV2Codec,
    SegmentV2Column, SegmentV2Error, SegmentV2Identity, SegmentV2LogicalType, SegmentV2Predicate,
    SegmentV2PruningDecision, SegmentV2SegmentId,
};
pub use store::{
    ColumnarSnapshot, LiveRow, MergedRow, OrgDelta, OrgKey, PrimaryKeyBytes, RetainedPart,
    SegmentId, encode_org_scope_key,
};
#[doc(hidden)]
pub use streaming_v2::{
    ColumnarV2StreamingError, V2_SNAPSHOT_BUILD_MAX_BYTES, V2_SNAPSHOT_BUILD_MAX_FILES,
};

#[doc(hidden)]
pub use hooks::{ColumnarTestBoundary, ColumnarTestController};

#[cfg(test)]
mod ann_cache_query_tests;
