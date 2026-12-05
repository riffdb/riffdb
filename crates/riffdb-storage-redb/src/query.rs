#![expect(
    clippy::expect_used,
    reason = "validated query snapshots retain the requested bound and resolved generation"
)]

//! One-transaction owned composite-query snapshots for redb.

#[cfg(test)]
use std::cell::Cell;
use std::collections::BTreeMap;
#[cfg(test)]
use std::sync::Mutex;
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use riffdb_policy::{
    AuthorizedIndexedRelationshipLookupV1, AuthorizedProjectedRowAdmissionV1,
    AuthorizedQueryRowPolicyContextV1, MAX_PROJECTED_POLICY_CANDIDATES_V1,
    ProjectedPolicyCandidateObservationV1,
};
use riffdb_query_executor::{
    BoundPredicate, CoveredResultBatch, LongPatternCandidateBatch, MAX_QUERY_SCANNED_ROWS,
    QueryBackendFault, QueryContinuation, QueryExecutionError, QueryExecutionPort,
    QueryExecutionRequest, QueryNearestPage, QueryOwnedSnapshot, QueryParameters, QueryReadView,
    QueryRow, QueryScanPage, VectorInspectionCandidateV1, VectorInspectionSnapshotV1,
    VectorInspectionTargetV1, covered_row_matches_predicates_v1, execute_in_snapshot,
    execute_page_in_snapshot, execute_policy_operational_page_in_snapshot,
    execute_policy_page_in_snapshot, execute_policy_provider_page_in_snapshot,
    execute_provider_page_in_snapshot, validate_query_execution_group,
};
use riffdb_query_ir::{
    AccessDirection, CoveredResultSourceV1, QueryAccessKind, QueryAccessProgramV1, QueryAccessStep,
    QueryEntityLineageRuleV1, QueryIndexLineageRuleV1, QueryPredicateOperator,
};
use riffdb_storage_api::{
    DurableIndexSchemaBindingV1, EntityTarget, IndexLayoutEpoch, PartitionIndexTarget,
    StorageError, StorageErrorKind, VectorObservationTargetV1,
};
use riffdb_types::{
    ApplicationRoleHash, CanonicalRecord, CanonicalValue, ContractLineage, EntityKey, EntityTypeId,
    FieldId, IndexEntryKey, IndexId,
};

use crate::codec::{
    decode_entity_record_v1, decode_entity_record_v1_profiled, decode_index_entry_v2,
    decode_index_epoch_v1, decode_vector_evidence_index_v1, decode_vector_observation_v1,
};
use crate::error::storage_error;
use crate::journal::JournalTable;
use crate::keys::{
    decode_index_entry_key, decode_vector_evidence_index_key, encode_entity_key,
    encode_partition_index_key, encode_vector_evidence_index_key,
    encode_vector_evidence_index_prefix, encode_vector_observation_key,
};
use crate::store::{
    CommitTailProfileV1, CompositeReadAcquireProfileV1, RedbOperationalPorts, RedbReadAccess,
};

impl RedbOperationalPorts {
    pub(crate) fn begin_composite_read_profiled(
        &self,
    ) -> Result<(RedbReadAccess, CompositeReadAcquireProfileV1), StorageError> {
        self.shared.begin_composite_operational_read_profiled()
    }
}

impl RedbReadAccess {
    pub(crate) fn composite_overlay_diagnostic(&self) -> (u64, u64) {
        match self {
            Self::Composite(view) => (
                u64::try_from(view.overlay().transition_count()).unwrap_or(u64::MAX),
                u64::try_from(view.overlay().charged_bytes()).unwrap_or(u64::MAX),
            ),
            Self::Current(_) | Self::Durable(_) => (0, 0),
        }
    }

    pub(crate) fn application_frontier_profiled(
        &self,
    ) -> Result<(Option<riffdb_types::CommitSequence>, CommitTailProfileV1), StorageError> {
        Ok((
            crate::reads::read_snapshot_head(self)?,
            CommitTailProfileV1::default(),
        ))
    }
}

const PUBLICATION_OUTER_LOCK: usize = 0;
const PUBLICATION_VIEW_CAPTURE: usize = 1;
const FRONTIER_CAPTURE: usize = 2;
const POINT_LOOKUP: usize = 3;
const ENVELOPE_IDENTITY_BOUNDS: usize = 4;
const PAYLOAD_CHECKSUM: usize = 5;
const WIRE_PREFLIGHT: usize = 6;
const PROST_DECODE: usize = 7;
const CANONICAL_REENCODE: usize = 8;
const SEMANTIC_RECONSTRUCT: usize = 9;
const TARGET_VALIDATE: usize = 10;
const ROW_POLICY: usize = 11;
const ROW_MATERIALIZE: usize = 12;
const INDEX_EPOCH_READ: usize = 13;
const INDEX_RANGE_READ: usize = 14;
const INDEX_ENTRY_DECODE: usize = 15;
const SCAN_SETUP: usize = 16;
/// Exclusive end of the disjoint nested-stage run measured inside view calls.
///
/// `point_open_table`, `point_btree_get` and `point_value_copy` follow it and
/// decompose `point_lookup`, so they are already inside the subtracted total.
const NESTED_STAGE_END: usize = 17;
const POINT_OPEN_TABLE: usize = 17;
const POINT_BTREE_GET: usize = 18;
const POINT_VALUE_COPY: usize = 19;
const VIEW_CALL_RESIDUAL: usize = 20;
const PROGRAM_DRIVE_EXCLUSIVE: usize = 21;

#[derive(Clone, Copy, Default)]
struct QueryExecuteProfile {
    stage_ns: [u64; crate::QUERY_EXECUTE_STAGE_LABELS_V1.len()],
    overlay_transitions: u64,
    overlay_bytes: u64,
    authority_tail_bytes: u64,
    authority_tail_commands: u64,
    entity_point_reads: u64,
    index_rows: u64,
    index_range_reads: u64,
    program_steps: u64,
    /// Wall time spent inside every storage read-view callback of one execute.
    view_total_ns: u64,
}

static QUERY_EXECUTE_DIAGNOSTICS: OnceLock<bool> = OnceLock::new();

pub(crate) fn query_execute_diagnostics_enabled() -> bool {
    *QUERY_EXECUTE_DIAGNOSTICS.get_or_init(|| {
        std::env::var_os("RIFFDB_QUERY_EXECUTE_DIAGNOSTICS").is_some_and(|value| value == "1")
    })
}

fn record_query_execute_profile(profile: QueryExecuteProfile) {
    let QueryExecuteProfile {
        stage_ns: _,
        overlay_transitions: _,
        overlay_bytes: _,
        authority_tail_bytes: _,
        authority_tail_commands: _,
        entity_point_reads: _,
        index_rows: _,
        index_range_reads: _,
        program_steps: _,
        view_total_ns: _,
    } = profile;
}

fn elapsed_nanos(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

/// Per-table open counts for falsifying lazy opens (test-only).
#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct QueryTableOpenCounts {
    commits: u64,
    entities: u64,
    indexes: u64,
    epochs: u64,
}

/// Serializes counting assertions against concurrent query-running tests.
#[cfg(test)]
static QUERY_TABLE_OPEN_TEST_LOCK: Mutex<()> = Mutex::new(());

#[cfg(test)]
thread_local! {
    static QUERY_MAX_RANGE_READ: Cell<usize> = const { Cell::new(0) };
    static QUERY_TABLE_OPEN_COUNTS: Cell<QueryTableOpenCounts> =
        const { Cell::new(QueryTableOpenCounts {
            commits: 0,
            entities: 0,
            indexes: 0,
            epochs: 0,
        }) };
}

#[cfg(test)]
fn reset_query_table_open_counts() {
    QUERY_TABLE_OPEN_COUNTS.set(QueryTableOpenCounts::default());
    QUERY_MAX_RANGE_READ.set(0);
}

#[cfg(test)]
fn query_table_open_counts() -> QueryTableOpenCounts {
    QUERY_TABLE_OPEN_COUNTS.get()
}

#[derive(Clone, Copy)]
enum QueryTableKind {
    Commits,
    Entities,
    Indexes,
    Epochs,
}

/// Test-only observation of composite-query table opens. Compiled out of
/// normal builds (same pattern as `note_query_module_pool_dispatch`).
#[cfg(test)]
fn note_query_table_open(kind: QueryTableKind) {
    QUERY_TABLE_OPEN_COUNTS.with(|counts| {
        let mut next = counts.get();
        let counter = match kind {
            QueryTableKind::Commits => &mut next.commits,
            QueryTableKind::Entities => &mut next.entities,
            QueryTableKind::Indexes => &mut next.indexes,
            QueryTableKind::Epochs => &mut next.epochs,
        };
        *counter = counter.saturating_add(1);
        counts.set(next);
    });
}

#[cfg(not(test))]
const fn note_query_table_open(_kind: QueryTableKind) {}

impl QueryExecutionPort for RedbOperationalPorts {
    fn execute_query_page(
        &self,
        program: &QueryAccessProgramV1,
        parameters: &QueryParameters,
        prior: Option<&QueryContinuation>,
    ) -> Result<QueryOwnedSnapshot, QueryExecutionError> {
        let diagnostics = query_execute_diagnostics_enabled();
        let (transaction, acquire_profile) = if diagnostics {
            self.begin_composite_read_profiled()
                .map_err(map_storage_query_error)?
        } else {
            (
                self.begin_composite_read()
                    .map_err(map_storage_query_error)?,
                Default::default(),
            )
        };
        note_query_table_open(QueryTableKind::Commits);
        let frontier_started = diagnostics.then(Instant::now);
        let (frontier, authority_profile) = if diagnostics {
            transaction
                .application_frontier_profiled()
                .map_err(map_storage_query_error)?
        } else {
            (
                transaction
                    .application_frontier()
                    .map_err(map_storage_query_error)?,
                Default::default(),
            )
        };
        let head = frontier.map_or(0, riffdb_types::CommitSequence::get);
        let mut profile = diagnostics.then(QueryExecuteProfile::default);
        if let Some(profile) = profile.as_mut() {
            profile.stage_ns[PUBLICATION_OUTER_LOCK] = acquire_profile.outer_lock_ns;
            profile.stage_ns[PUBLICATION_VIEW_CAPTURE] = acquire_profile.view_capture_ns;
            profile.stage_ns[FRONTIER_CAPTURE] = frontier_started.map_or(0, elapsed_nanos);
            let (transitions, bytes) = transaction.composite_overlay_diagnostic();
            profile.overlay_transitions = transitions;
            profile.overlay_bytes = bytes;
            profile.authority_tail_bytes = authority_profile.physical_bytes;
            profile.authority_tail_commands = authority_profile.logical_commands;
        }
        // Entities / index / epoch tables open on first touch only.
        let mut view = RedbQueryView::new(&transaction, head, program, parameters, profile);
        let drive_started = diagnostics.then(Instant::now);
        let result = execute_page_in_snapshot(program, parameters, prior, &mut view);
        if let Some(mut profile) = view.profile.take() {
            let drive_ns = drive_started.map_or(0, elapsed_nanos);
            let nested_ns = profile.stage_ns[POINT_LOOKUP..NESTED_STAGE_END]
                .iter()
                .copied()
                .fold(0_u64, u64::saturating_add);
            profile.stage_ns[VIEW_CALL_RESIDUAL] = profile.view_total_ns.saturating_sub(nested_ns);
            profile.stage_ns[PROGRAM_DRIVE_EXCLUSIVE] =
                drive_ns.saturating_sub(profile.view_total_ns);
            record_query_execute_profile(profile);
        }
        result
    }

    fn execute_query_group(
        &self,
        requests: &[QueryExecutionRequest<'_>],
    ) -> Result<Vec<QueryOwnedSnapshot>, QueryExecutionError> {
        validate_query_execution_group(requests)?;
        let transaction = self
            .begin_composite_read()
            .map_err(map_storage_query_error)?;
        note_query_table_open(QueryTableKind::Commits);
        let head = transaction
            .application_frontier()
            .map_err(map_storage_query_error)?
            .map_or(0, riffdb_types::CommitSequence::get);
        requests
            .iter()
            .map(|request| {
                let mut view = RedbQueryView::new(
                    &transaction,
                    head,
                    request.program(),
                    request.parameters(),
                    None,
                );
                execute_in_snapshot(request.program(), request.parameters(), &mut view)
            })
            .collect()
    }

    fn execute_policy_query_group(
        &self,
        requests: &[QueryExecutionRequest<'_>],
        policy: &AuthorizedQueryRowPolicyContextV1,
    ) -> Result<Vec<QueryOwnedSnapshot>, QueryExecutionError> {
        validate_query_execution_group(requests)?;
        let transaction = self
            .begin_composite_read()
            .map_err(map_storage_query_error)?;
        note_query_table_open(QueryTableKind::Commits);
        let head = transaction
            .application_frontier()
            .map_err(map_storage_query_error)?
            .map_or(0, riffdb_types::CommitSequence::get);
        requests
            .iter()
            .map(|request| {
                let mut view = RedbQueryView::new(
                    &transaction,
                    head,
                    request.program(),
                    request.parameters(),
                    None,
                );
                execute_policy_page_in_snapshot(
                    request.program(),
                    request.parameters(),
                    None,
                    &mut view,
                    policy,
                )
            })
            .collect()
    }

    fn authorize_projected_candidates(
        &self,
        entity: EntityTypeId,
        candidates: &[EntityKey],
        policy: &AuthorizedQueryRowPolicyContextV1,
    ) -> Result<AuthorizedProjectedRowAdmissionV1, QueryExecutionError> {
        if candidates.len() > MAX_PROJECTED_POLICY_CANDIDATES_V1 {
            return Err(QueryExecutionError::BoundExceeded);
        }
        let transaction = self
            .begin_composite_read()
            .map_err(map_storage_query_error)?;
        note_query_table_open(QueryTableKind::Entities);
        let mut indexes_opened = false;
        let mut relationship_cache = BTreeMap::new();
        let mut observations = Vec::with_capacity(candidates.len());
        for key in candidates {
            let target = EntityTarget::new(entity, key.clone())
                .map_err(|_| QueryExecutionError::BackendIntegrity)?;
            let Some(encoded) = transaction
                .read_value(JournalTable::Entities, encode_entity_key(key))
                .map_err(map_storage_query_error)?
            else {
                observations.push(ProjectedPolicyCandidateObservationV1::missing(key.clone()));
                continue;
            };
            let record = decode_entity_record_v1(&encoded)
                .map_err(map_storage_query_error)?
                .into_parts()
                .0;
            if record.target() != &target {
                return Err(QueryExecutionError::BackendIntegrity);
            }
            let lookups = policy
                .relationship_lookups(entity, record.fields())
                .map_err(|_| QueryExecutionError::BackendIntegrity)?;
            if !lookups.is_empty() && !indexes_opened {
                note_query_table_open(QueryTableKind::Indexes);
                indexes_opened = true;
            }
            let evidence = lookups
                .into_iter()
                .map(|lookup| {
                    cached_authoritative_indexed_relationship_exists(
                        &transaction,
                        &mut relationship_cache,
                        lookup,
                    )
                })
                .collect::<Result<Vec<_>, _>>()
                .map_err(map_storage_query_error)?;
            observations.push(ProjectedPolicyCandidateObservationV1::current(
                key.clone(),
                record.fields().clone(),
                evidence,
            ));
        }
        policy
            .authorize_projected_candidates(entity, observations)
            .map_err(|_| QueryExecutionError::BackendIntegrity)
    }

    fn inspect_vector_evidence(
        &self,
        target: &VectorInspectionTargetV1,
        policy: Option<&AuthorizedQueryRowPolicyContextV1>,
    ) -> Result<VectorInspectionSnapshotV1, QueryExecutionError> {
        let transaction = self
            .begin_composite_read()
            .map_err(map_storage_query_error)?;
        inspect_vector_evidence_in_transaction(&transaction, target, policy)
    }

    fn inspect_vector_evidence_bounded(
        &self,
        target: &VectorInspectionTargetV1,
        max_candidates: usize,
        policy: Option<&AuthorizedQueryRowPolicyContextV1>,
    ) -> Result<Vec<VectorInspectionSnapshotV1>, QueryExecutionError> {
        let transaction = self
            .begin_composite_read()
            .map_err(map_storage_query_error)?;
        let page_limit = usize::from(target.limit().get());
        let max_pages = max_candidates.div_ceil(page_limit.max(1)).max(1);
        let mut after = target.after().cloned();
        let mut pages = Vec::with_capacity(max_pages.min(16));
        let mut total_candidates = 0usize;
        for _ in 0..max_pages {
            let page_target = VectorInspectionTargetV1::new(
                target.lineage().clone(),
                target.partition().clone(),
                target.entity(),
                target.field(),
                after.take(),
                target.limit(),
            );
            let page = inspect_vector_evidence_in_transaction(&transaction, &page_target, policy)?;
            let exact_end = page.exact_end();
            let next = page.continuation().cloned();
            total_candidates = total_candidates.saturating_add(page.candidates().len());
            pages.push(page);
            if exact_end || total_candidates > max_candidates {
                break;
            }
            let Some(next) = next else {
                return Err(QueryExecutionError::BackendIntegrity);
            };
            after = Some(next);
        }
        Ok(pages)
    }

    fn execute_operational_query_page(
        &self,
        program: &QueryAccessProgramV1,
        aggregates: &[riffdb_query_ir::OperationalAggregateV1],
        parameters: &QueryParameters,
        prior: Option<&QueryContinuation>,
    ) -> Result<QueryOwnedSnapshot, QueryExecutionError> {
        let transaction = self
            .begin_composite_read()
            .map_err(map_storage_query_error)?;
        note_query_table_open(QueryTableKind::Commits);
        let head = transaction
            .application_frontier()
            .map_err(map_storage_query_error)?
            .map_or(0, riffdb_types::CommitSequence::get);
        let mut view = RedbQueryView::new(&transaction, head, program, parameters, None);
        riffdb_query_executor::execute_operational_page_in_snapshot(
            program, aggregates, parameters, prior, &mut view,
        )
    }

    fn execute_policy_query_page(
        &self,
        program: &QueryAccessProgramV1,
        parameters: &QueryParameters,
        prior: Option<&QueryContinuation>,
        policy: &AuthorizedQueryRowPolicyContextV1,
    ) -> Result<QueryOwnedSnapshot, QueryExecutionError> {
        let transaction = self
            .begin_composite_read()
            .map_err(map_storage_query_error)?;
        note_query_table_open(QueryTableKind::Commits);
        let head = transaction
            .application_frontier()
            .map_err(map_storage_query_error)?
            .map_or(0, riffdb_types::CommitSequence::get);
        let mut view = RedbQueryView::new(&transaction, head, program, parameters, None);
        execute_policy_page_in_snapshot(program, parameters, prior, &mut view, policy)
    }

    fn execute_policy_operational_query_page(
        &self,
        program: &QueryAccessProgramV1,
        aggregates: &[riffdb_query_ir::OperationalAggregateV1],
        parameters: &QueryParameters,
        prior: Option<&QueryContinuation>,
        policy: &AuthorizedQueryRowPolicyContextV1,
    ) -> Result<QueryOwnedSnapshot, QueryExecutionError> {
        let transaction = self
            .begin_composite_read()
            .map_err(map_storage_query_error)?;
        note_query_table_open(QueryTableKind::Commits);
        let head = transaction
            .application_frontier()
            .map_err(map_storage_query_error)?
            .map_or(0, riffdb_types::CommitSequence::get);
        let mut view = RedbQueryView::new(&transaction, head, program, parameters, None);
        execute_policy_operational_page_in_snapshot(
            program, aggregates, parameters, prior, &mut view, policy,
        )
    }

    fn execute_provider_query_page(
        &self,
        program: &QueryAccessProgramV1,
        parameters: &QueryParameters,
        prior: Option<&QueryContinuation>,
        policy_shape: ApplicationRoleHash,
        proof: &riffdb_projection::ResultSetEpochProofV1,
        batches: &[LongPatternCandidateBatch],
    ) -> Result<QueryOwnedSnapshot, QueryExecutionError> {
        let transaction = self
            .begin_composite_read()
            .map_err(map_storage_query_error)?;
        note_query_table_open(QueryTableKind::Commits);
        let head = transaction
            .application_frontier()
            .map_err(map_storage_query_error)?
            .map_or(0, riffdb_types::CommitSequence::get);
        let mut view = RedbQueryView::new(&transaction, head, program, parameters, None);
        execute_provider_page_in_snapshot(
            program,
            parameters,
            prior,
            &mut view,
            policy_shape,
            proof,
            batches,
        )
    }

    fn execute_policy_provider_query_page(
        &self,
        program: &QueryAccessProgramV1,
        parameters: &QueryParameters,
        prior: Option<&QueryContinuation>,
        policy: &AuthorizedQueryRowPolicyContextV1,
        policy_shape: ApplicationRoleHash,
        proof: &riffdb_projection::ResultSetEpochProofV1,
        batches: &[LongPatternCandidateBatch],
    ) -> Result<QueryOwnedSnapshot, QueryExecutionError> {
        let transaction = self
            .begin_composite_read()
            .map_err(map_storage_query_error)?;
        note_query_table_open(QueryTableKind::Commits);
        let head = transaction
            .application_frontier()
            .map_err(map_storage_query_error)?
            .map_or(0, riffdb_types::CommitSequence::get);
        let mut view = RedbQueryView::new(&transaction, head, program, parameters, None);
        execute_policy_provider_page_in_snapshot(
            program,
            parameters,
            prior,
            &mut view,
            policy,
            policy_shape,
            proof,
            batches,
        )
    }
}

fn inspect_vector_evidence_in_transaction(
    transaction: &RedbReadAccess,
    target: &VectorInspectionTargetV1,
    policy: Option<&AuthorizedQueryRowPolicyContextV1>,
) -> Result<VectorInspectionSnapshotV1, QueryExecutionError> {
    let lower_target = VectorObservationTargetV1::new(
        target.lineage().clone(),
        target.partition().clone(),
        target.entity(),
        target.field(),
    );
    if target
        .after()
        .is_some_and(|after| after.entity_type_id() != target.entity())
    {
        return Err(QueryExecutionError::InvalidProgram);
    }
    let frontier = transaction
        .application_frontier()
        .map_err(map_storage_query_error)?;
    let observation_key = encode_vector_observation_key(&lower_target)
        .map_err(|_| QueryExecutionError::BackendIntegrity)?;
    let observation = transaction
        .read_value(JournalTable::VectorObservations, &observation_key)
        .map_err(map_storage_query_error)?
        .map(|bytes| {
            decode_vector_observation_v1(&bytes)
                .map(|decoded| decoded.into_parts().0)
                .map_err(map_storage_query_error)
        })
        .transpose()?;
    if observation
        .as_ref()
        .is_some_and(|observation| observation.target() != &lower_target)
    {
        return Err(QueryExecutionError::BackendIntegrity);
    }

    let prefix = encode_vector_evidence_index_prefix(&lower_target)
        .map_err(|_| QueryExecutionError::BackendIntegrity)?;
    let upper = exclusive_prefix_end(&prefix).ok_or(QueryExecutionError::BackendIntegrity)?;
    let start = target
        .after()
        .map_or_else(
            || Ok(prefix.clone()),
            |after| encode_vector_evidence_index_key(&lower_target, after),
        )
        .map_err(|_| QueryExecutionError::BackendIntegrity)?;
    let limit = usize::from(target.limit().get());
    let rows = transaction
        .read_range(
            JournalTable::VectorEvidenceIndex,
            &start,
            &upper,
            limit.saturating_add(2),
        )
        .map_err(map_storage_query_error)?;
    let mut candidates = Vec::with_capacity(limit);
    let mut more = false;
    for (key, value) in rows {
        let (decoded_target, entity_key) = decode_vector_evidence_index_key(&key)
            .map_err(|_| QueryExecutionError::BackendIntegrity)?;
        if target.after().is_some_and(|after| after == &entity_key) {
            continue;
        }
        if candidates.len() == limit {
            more = true;
            break;
        }
        let entry = decode_vector_evidence_index_v1(&value)
            .map_err(map_storage_query_error)?
            .into_parts()
            .0;
        if decoded_target != lower_target
            || entry.target() != &lower_target
            || entry.entity_key() != &entity_key
        {
            return Err(QueryExecutionError::BackendIntegrity);
        }
        candidates.push(VectorInspectionCandidateV1::new(
            entity_key,
            entry.newest_source_write(),
            entry
                .embedding_write()
                .map(|write| (write.sequence(), write.metadata().clone())),
        ));
    }
    let continuation = more.then(|| {
        candidates
            .last()
            .expect("non-exact bounded vector page is nonempty")
            .entity_key()
            .clone()
    });
    let admission = match policy {
        Some(policy) => {
            let mut relationship_cache = BTreeMap::new();
            let mut observations = Vec::with_capacity(candidates.len());
            for candidate in &candidates {
                let key = candidate.entity_key();
                let entity_target = EntityTarget::new(target.entity(), key.clone())
                    .map_err(|_| QueryExecutionError::BackendIntegrity)?;
                let Some(encoded) = transaction
                    .read_value(JournalTable::Entities, encode_entity_key(key))
                    .map_err(map_storage_query_error)?
                else {
                    observations.push(ProjectedPolicyCandidateObservationV1::missing(key.clone()));
                    continue;
                };
                let record = decode_entity_record_v1(&encoded)
                    .map_err(map_storage_query_error)?
                    .into_parts()
                    .0;
                if record.target() != &entity_target {
                    return Err(QueryExecutionError::BackendIntegrity);
                }
                let lookups = policy
                    .relationship_lookups(target.entity(), record.fields())
                    .map_err(|_| QueryExecutionError::BackendIntegrity)?;
                let evidence = lookups
                    .into_iter()
                    .map(|lookup| {
                        cached_authoritative_indexed_relationship_exists(
                            transaction,
                            &mut relationship_cache,
                            lookup,
                        )
                    })
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(map_storage_query_error)?;
                observations.push(ProjectedPolicyCandidateObservationV1::current(
                    key.clone(),
                    record.fields().clone(),
                    evidence,
                ));
            }
            Some(
                policy
                    .authorize_projected_candidates(target.entity(), observations)
                    .map_err(|_| QueryExecutionError::BackendIntegrity)?,
            )
        }
        None => None,
    };
    let (total_entities, stale_entities, model_counts, revision) = observation.map_or_else(
        || (0, 0, BTreeMap::new(), None),
        |observation| {
            (
                observation.total_entities(),
                observation.source_stale_entities(),
                observation
                    .model_counts()
                    .map(|(metadata, count)| (metadata.clone(), count))
                    .collect(),
                Some(observation.revision()),
            )
        },
    );
    Ok(VectorInspectionSnapshotV1::new(
        total_entities,
        stale_entities,
        model_counts,
        revision,
        frontier,
        candidates,
        continuation,
        !more,
        admission,
    ))
}

fn map_storage_query_error(error: StorageError) -> QueryExecutionError {
    match storage_query_fault(&error) {
        QueryBackendFault::Unavailable => QueryExecutionError::BackendUnavailable,
        QueryBackendFault::Integrity => QueryExecutionError::BackendIntegrity,
        QueryBackendFault::LimitExceeded => QueryExecutionError::BackendLimitExceeded,
    }
}

const fn storage_query_fault(error: &StorageError) -> QueryBackendFault {
    match error.kind() {
        StorageErrorKind::Unavailable | StorageErrorKind::CommitStatusUnknown => {
            QueryBackendFault::Unavailable
        }
        StorageErrorKind::LimitExceeded => QueryBackendFault::LimitExceeded,
        StorageErrorKind::CorruptData
        | StorageErrorKind::IncompatibleFormat
        | StorageErrorKind::InvariantViolation
        | StorageErrorKind::SequenceExhausted
        | StorageErrorKind::HistoryPruned
        | StorageErrorKind::RequestConflict => QueryBackendFault::Integrity,
    }
}

#[derive(Clone, Eq, PartialEq)]
struct RelationshipLookupCacheKey(AuthorizedIndexedRelationshipLookupV1);

impl Ord for RelationshipLookupCacheKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (
            self.0.target_entity(),
            self.0.index_id(),
            self.0.partition(),
            self.0.index_prefix(),
        )
            .cmp(&(
                other.0.target_entity(),
                other.0.index_id(),
                other.0.partition(),
                other.0.index_prefix(),
            ))
    }
}

impl PartialOrd for RelationshipLookupCacheKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

struct RedbQueryView<'a> {
    transaction: &'a RedbReadAccess,
    entities_touched: bool,
    indexes_touched: bool,
    epochs_touched: bool,
    head: u64,
    program: &'a QueryAccessProgramV1,
    parameters: &'a QueryParameters,
    profile: Option<QueryExecuteProfile>,
    relationship_cache: BTreeMap<RelationshipLookupCacheKey, bool>,
}

impl<'a> RedbQueryView<'a> {
    fn new(
        transaction: &'a RedbReadAccess,
        head: u64,
        program: &'a QueryAccessProgramV1,
        parameters: &'a QueryParameters,
        profile: Option<QueryExecuteProfile>,
    ) -> Self {
        Self {
            transaction,
            entities_touched: false,
            indexes_touched: false,
            epochs_touched: false,
            head,
            program,
            parameters,
            profile,
            relationship_cache: BTreeMap::new(),
        }
    }
    fn touch_entities(&mut self) {
        if !self.entities_touched {
            note_query_table_open(QueryTableKind::Entities);
            self.entities_touched = true;
        }
    }

    fn touch_indexes(&mut self) {
        if !self.indexes_touched {
            note_query_table_open(QueryTableKind::Indexes);
            self.indexes_touched = true;
        }
    }

    fn touch_epochs(&mut self) {
        if !self.epochs_touched {
            note_query_table_open(QueryTableKind::Epochs);
            self.epochs_touched = true;
        }
    }

    fn read_entity(
        &mut self,
        target: &EntityTarget,
    ) -> Result<Option<riffdb_storage_api::StoredEntityRecordV1>, StorageError> {
        self.touch_entities();
        let key = encode_entity_key(target.key());
        let lookup_started = self.profile.as_ref().map(|_| {
            crate::journal::reset_point_read_substages();
            Instant::now()
        });
        let outcome = self.transaction.read_value(JournalTable::Entities, key);
        if let (Some(profile), Some(started)) = (self.profile.as_mut(), lookup_started) {
            profile.stage_ns[POINT_LOOKUP] =
                profile.stage_ns[POINT_LOOKUP].saturating_add(elapsed_nanos(started));
            profile.entity_point_reads = profile.entity_point_reads.saturating_add(1);
            let [open_ns, get_ns, copy_ns] = crate::journal::point_read_substages();
            profile.stage_ns[POINT_OPEN_TABLE] =
                profile.stage_ns[POINT_OPEN_TABLE].saturating_add(open_ns);
            profile.stage_ns[POINT_BTREE_GET] =
                profile.stage_ns[POINT_BTREE_GET].saturating_add(get_ns);
            profile.stage_ns[POINT_VALUE_COPY] =
                profile.stage_ns[POINT_VALUE_COPY].saturating_add(copy_ns);
        }
        let Some(encoded) = outcome? else {
            return Ok(None);
        };
        let decoded = if let Some(profile) = self.profile.as_mut() {
            let (decoded, decode) = decode_entity_record_v1_profiled(&encoded)?;
            profile.stage_ns[ENVELOPE_IDENTITY_BOUNDS] = profile.stage_ns[ENVELOPE_IDENTITY_BOUNDS]
                .saturating_add(decode.identity_bounds_ns);
            profile.stage_ns[PAYLOAD_CHECKSUM] =
                profile.stage_ns[PAYLOAD_CHECKSUM].saturating_add(decode.checksum_ns);
            profile.stage_ns[WIRE_PREFLIGHT] =
                profile.stage_ns[WIRE_PREFLIGHT].saturating_add(decode.wire_preflight_ns);
            profile.stage_ns[PROST_DECODE] =
                profile.stage_ns[PROST_DECODE].saturating_add(decode.prost_decode_ns);
            profile.stage_ns[CANONICAL_REENCODE] =
                profile.stage_ns[CANONICAL_REENCODE].saturating_add(decode.canonical_reencode_ns);
            profile.stage_ns[SEMANTIC_RECONSTRUCT] = profile.stage_ns[SEMANTIC_RECONSTRUCT]
                .saturating_add(decode.semantic_reconstruct_ns);
            decoded.into_parts().0
        } else {
            decode_entity_record_v1(&encoded)?.into_parts().0
        };
        let validate_started = self.profile.as_ref().map(|_| Instant::now());
        if decoded.target() != target {
            return Err(corrupt());
        }
        if let (Some(profile), Some(started)) = (self.profile.as_mut(), validate_started) {
            profile.stage_ns[TARGET_VALIDATE] =
                profile.stage_ns[TARGET_VALIDATE].saturating_add(elapsed_nanos(started));
        }
        Ok(Some(decoded))
    }

    fn read_epoch(&mut self, target: &PartitionIndexTarget) -> Result<u64, StorageError> {
        let started = self.profile.as_ref().map(|_| Instant::now());
        let epoch = self.read_epoch_inner(target);
        if let (Some(profile), Some(started)) = (self.profile.as_mut(), started) {
            profile.stage_ns[INDEX_EPOCH_READ] =
                profile.stage_ns[INDEX_EPOCH_READ].saturating_add(elapsed_nanos(started));
        }
        epoch
    }

    fn read_epoch_inner(&mut self, target: &PartitionIndexTarget) -> Result<u64, StorageError> {
        self.touch_epochs();
        let key = encode_partition_index_key(target);
        let Some(encoded) = self
            .transaction
            .read_value(JournalTable::IndexEpochs, &key)?
        else {
            return Ok(0);
        };
        let epoch = decode_index_epoch_v1(&encoded)?.into_parts().0;
        if epoch.target() != target {
            return Err(corrupt());
        }
        Ok(epoch.epoch().get())
    }

    /// Reads one bounded secondary-index window, charging the storage segment
    /// to `index_range_read` rather than leaving it in the drive residual.
    fn read_index_range(
        &mut self,
        direction: AccessDirection,
        start_inclusive: &[u8],
        end_exclusive: &[u8],
        max_rows: usize,
    ) -> Result<Vec<riffdb_storage_api::CompositeRow>, StorageError> {
        #[cfg(test)]
        QUERY_MAX_RANGE_READ.set(QUERY_MAX_RANGE_READ.get().max(max_rows));
        let started = self.profile.as_ref().map(|_| Instant::now());
        let rows = match direction {
            AccessDirection::Forward => self.transaction.read_range(
                JournalTable::SecondaryIndexes,
                start_inclusive,
                end_exclusive,
                max_rows,
            ),
            AccessDirection::Reverse => self.transaction.read_range_reverse(
                JournalTable::SecondaryIndexes,
                start_inclusive,
                end_exclusive,
                max_rows,
            ),
        };
        if let (Some(profile), Some(started)) = (self.profile.as_mut(), started) {
            profile.stage_ns[INDEX_RANGE_READ] =
                profile.stage_ns[INDEX_RANGE_READ].saturating_add(elapsed_nanos(started));
            profile.index_range_reads = profile.index_range_reads.saturating_add(1);
            if let Ok(rows) = &rows {
                profile.index_rows = profile
                    .index_rows
                    .saturating_add(u64::try_from(rows.len()).unwrap_or(u64::MAX));
            }
        }
        rows
    }

    fn note_program_step(&mut self) {
        if let Some(profile) = self.profile.as_mut() {
            profile.program_steps = profile.program_steps.saturating_add(1);
        }
    }

    /// Opens one read-view callback window, returning its start instant.
    fn begin_view_call(&self) -> Option<Instant> {
        self.profile.as_ref().map(|_| Instant::now())
    }

    /// Closes the window opened by [`Self::begin_view_call`].
    fn end_view_call(&mut self, started: Option<Instant>) {
        if let (Some(profile), Some(started)) = (self.profile.as_mut(), started) {
            profile.view_total_ns = profile.view_total_ns.saturating_add(elapsed_nanos(started));
        }
    }
}

impl QueryReadView for RedbQueryView<'_> {
    type Error = StorageError;

    fn fault(&self, error: &Self::Error) -> QueryBackendFault {
        storage_query_fault(error)
    }

    fn application_head(&self) -> u64 {
        self.head
    }

    fn point(
        &mut self,
        step: &QueryAccessStep,
        predicates: &[BoundPredicate],
        policy: Option<&AuthorizedQueryRowPolicyContextV1>,
    ) -> Result<Option<QueryRow>, Self::Error> {
        let call = self.begin_view_call();
        let result = self.point_inner(step, predicates, policy);
        self.end_view_call(call);
        result
    }

    fn dependent_point_batch(
        &mut self,
        step: &QueryAccessStep,
        predicates: &[Vec<BoundPredicate>],
        policy: Option<&AuthorizedQueryRowPolicyContextV1>,
    ) -> Result<Vec<Option<QueryRow>>, Self::Error> {
        let call = self.begin_view_call();
        let result = self.dependent_point_batch_inner(step, predicates, policy);
        self.end_view_call(call);
        result
    }

    fn scan(
        &mut self,
        step: &QueryAccessStep,
        predicates: &[BoundPredicate],
        limit: u64,
        after: Option<&[u8]>,
        after_inclusive: bool,
        policy: Option<&AuthorizedQueryRowPolicyContextV1>,
    ) -> Result<QueryScanPage, Self::Error> {
        let call = self.begin_view_call();
        let result = self.scan_inner(step, predicates, limit, after, after_inclusive, policy);
        self.end_view_call(call);
        result
    }

    fn scan_covered(
        &mut self,
        step: &QueryAccessStep,
        predicates: &[BoundPredicate],
        limit: u64,
        after: Option<&[u8]>,
        policy: Option<&AuthorizedQueryRowPolicyContextV1>,
    ) -> Result<Option<CoveredResultBatch>, Self::Error> {
        let call = self.begin_view_call();
        let result = self.scan_covered_inner(step, predicates, limit, after, policy);
        self.end_view_call(call);
        result
    }

    fn nearest(
        &mut self,
        _step: &QueryAccessStep,
        _predicates: &[BoundPredicate],
        _k: u32,
        _policy: Option<&AuthorizedQueryRowPolicyContextV1>,
    ) -> Result<QueryNearestPage, Self::Error> {
        // Row-store does not support vector nearest-neighbor search (ADR-0091).
        // Nearest queries must be routed through the columnar projection engine.
        Err(invariant())
    }
}

impl RedbQueryView<'_> {
    fn point_inner(
        &mut self,
        step: &QueryAccessStep,
        predicates: &[BoundPredicate],
        policy: Option<&AuthorizedQueryRowPolicyContextV1>,
    ) -> Result<Option<QueryRow>, StorageError> {
        self.note_program_step();
        let started = self.profile.as_ref().map(|_| Instant::now());
        let plan = RowMaterializePlan::for_step(self.program, step)?;
        if let (Some(profile), Some(started)) = (self.profile.as_mut(), started) {
            profile.stage_ns[SCAN_SETUP] =
                profile.stage_ns[SCAN_SETUP].saturating_add(elapsed_nanos(started));
        }
        self.point_with_plan(step, predicates, &plan, policy)
    }

    fn dependent_point_batch_inner(
        &mut self,
        step: &QueryAccessStep,
        predicates: &[Vec<BoundPredicate>],
        policy: Option<&AuthorizedQueryRowPolicyContextV1>,
    ) -> Result<Vec<Option<QueryRow>>, StorageError> {
        if !matches!(
            step.access(),
            QueryAccessKind::DependentPointBatch { .. }
                | QueryAccessKind::CandidateRootHydration { .. }
        ) {
            return Err(invariant());
        }
        self.note_program_step();
        let started = self.profile.as_ref().map(|_| Instant::now());
        // One plan for the whole batch (not per predicate/row).
        let plan = RowMaterializePlan::for_step(self.program, step)?;
        if let (Some(profile), Some(started)) = (self.profile.as_mut(), started) {
            profile.stage_ns[SCAN_SETUP] =
                profile.stage_ns[SCAN_SETUP].saturating_add(elapsed_nanos(started));
        }
        predicates
            .iter()
            .map(|predicates| self.point_with_plan(step, predicates, &plan, policy))
            .collect()
    }

    fn scan_inner(
        &mut self,
        step: &QueryAccessStep,
        predicates: &[BoundPredicate],
        limit: u64,
        after: Option<&[u8]>,
        after_inclusive: bool,
        policy: Option<&AuthorizedQueryRowPolicyContextV1>,
    ) -> Result<QueryScanPage, StorageError> {
        self.note_program_step();
        let setup_started = self.profile.as_ref().map(|_| Instant::now());
        let direction = match step.access() {
            QueryAccessKind::Index { direction, .. }
            | QueryAccessKind::PartitionSetIndex { direction, .. }
            | QueryAccessKind::ExpansionIndex { direction, .. } => direction,
            _ => return Err(invariant()),
        };
        let schema = step.internal_index_key_schema().ok_or_else(invariant)?;
        let partition_value = predicates
            .iter()
            .find(|predicate| {
                predicate.operator() == riffdb_query_ir::QueryPredicateOperator::Equal
            })
            .filter(|predicate| {
                step.predicates().iter().any(|source| {
                    source.field() == predicate.field()
                        && matches!(
                            source.value(),
                            riffdb_query_ir::QueryPredicateValue::Parameter(name)
                                if name == self.program.partition_parameter()
                        )
                })
            })
            .map(BoundPredicate::value)
            .ok_or_else(invariant)?;
        let partition = step
            .internal_partition_key_schema()
            .encode_partition(std::slice::from_ref(partition_value))
            .map_err(|_| invariant())?;
        let index_id = step.internal_index_id().ok_or_else(invariant)?;
        let expected_index_binding =
            expected_index_schema_binding_v1(self.program, step, index_id)?;
        let index_lineage_rule =
            lookup_index_lineage_rule_v1(self.program, step.internal_entity_id(), index_id);
        let generation_target = PartitionIndexTarget::new(partition, index_id);
        if let (Some(profile), Some(started)) = (self.profile.as_mut(), setup_started) {
            profile.stage_ns[SCAN_SETUP] =
                profile.stage_ns[SCAN_SETUP].saturating_add(elapsed_nanos(started));
        }
        let epoch = self.read_epoch(&generation_target)?;
        let setup_started = self.profile.as_ref().map(|_| Instant::now());
        let page_limit =
            usize::try_from(limit).map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?;
        let fetch_limit = page_limit.saturating_add(1);
        let byte_budget = riffdb_query_executor::step_page_byte_budget_v1(step);
        let mut page_bytes = 0usize;
        let mut effective_page_limit = page_limit;
        let mut entries = Vec::<(IndexEntryKey, QueryRow)>::new();
        let scan_ceiling = usize::try_from(MAX_QUERY_SCANNED_ROWS)
            .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?;
        let mut inspected = 0usize;
        let mut partition_candidates = 0usize;
        let schedule = riffdb_query_executor::bound_index_range_schedule_v1(step, predicates)
            .map_err(|_| invariant())?;
        let plan = RowMaterializePlan::for_step(self.program, step)?;
        if let (Some(profile), Some(started)) = (self.profile.as_mut(), setup_started) {
            profile.stage_ns[SCAN_SETUP] =
                profile.stage_ns[SCAN_SETUP].saturating_add(elapsed_nanos(started));
        }

        'ranges: for range in schedule.ranges() {
            let Some(window) = range.resume_window(*direction, after, after_inclusive) else {
                continue;
            };
            let inclusive_end = window.include_end_equal().then(|| {
                let mut end = window.end_exclusive().to_vec();
                end.push(0);
                end
            });
            let mut batch_start = window.start_inclusive().to_vec();
            let mut batch_end = inclusive_end
                .as_deref()
                .unwrap_or_else(|| window.end_exclusive())
                .to_vec();
            loop {
                let remaining_scan = scan_ceiling.saturating_sub(inspected);
                if remaining_scan == 0 {
                    return Err(storage_error(StorageErrorKind::LimitExceeded));
                }
                // Fetch only the remaining result lookahead. Filtered rows cause
                // another bounded read, never a truncated logical range.
                let batch_limit =
                    remaining_scan.min(fetch_limit.saturating_sub(entries.len()).max(1));
                self.touch_indexes();
                let rows =
                    self.read_index_range(*direction, &batch_start, &batch_end, batch_limit)?;
                let inspected_this_prefix = rows.len();
                let last_key = rows.last().map(|row| row.0.to_vec());
                inspected = inspected
                    .checked_add(inspected_this_prefix)
                    .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
                for entry in rows {
                    if matches!(direction, AccessDirection::Forward)
                        && window.skip_start_equal()
                        && entry.0.as_ref() == window.start_inclusive()
                    {
                        continue;
                    }
                    let entry_started = self.profile.as_ref().map(|_| Instant::now());
                    let decoded = decode_current_index_entry(entry)?;
                    if decoded.1.partition_key() != generation_target.partition_key() {
                        if let (Some(profile), Some(started)) =
                            (self.profile.as_mut(), entry_started)
                        {
                            profile.stage_ns[INDEX_ENTRY_DECODE] = profile.stage_ns
                                [INDEX_ENTRY_DECODE]
                                .saturating_add(elapsed_nanos(started));
                        }
                        continue;
                    }
                    partition_candidates = partition_candidates
                        .checked_add(1)
                        .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
                    let _ = validate_index_entry_binding_v1(
                        &decoded.1,
                        self.program.contract().lineage(),
                        step.internal_entity_id(),
                        index_id,
                        expected_index_binding.as_ref(),
                        index_lineage_rule,
                        false,
                    )?;
                    // This scan reads the owning entity row, so the index key's
                    // leading component values are never looked at. Validating the
                    // key without materializing them keeps every rejection this
                    // path had and drops two per-row vectors plus a key copy.
                    let entity_key = schema
                        .decode_index_entity_key(&decoded.0)
                        .map_err(|_| corrupt())?;
                    let target = EntityTarget::new(step.internal_entity_id(), entity_key)
                        .map_err(|_| corrupt())?;
                    if let (Some(profile), Some(started)) = (self.profile.as_mut(), entry_started) {
                        profile.stage_ns[INDEX_ENTRY_DECODE] = profile.stage_ns[INDEX_ENTRY_DECODE]
                            .saturating_add(elapsed_nanos(started));
                    }
                    let record = self.read_entity(&target)?.ok_or_else(corrupt)?;
                    let null_fill = plan.resolve_null_fill(&record)?;
                    let policy_row = normalized_policy_record(&record, null_fill)?;
                    let policy_started = self.profile.as_ref().map(|_| Instant::now());
                    let allowed =
                        self.allows_policy_record(policy, step.internal_entity_id(), &policy_row)?;
                    if let (Some(profile), Some(started)) = (self.profile.as_mut(), policy_started)
                    {
                        profile.stage_ns[ROW_POLICY] =
                            profile.stage_ns[ROW_POLICY].saturating_add(elapsed_nanos(started));
                    }
                    if !allowed {
                        continue;
                    }
                    let materialize_started = self.profile.as_ref().map(|_| Instant::now());
                    let row = plan.materialize_with_null_fill(&record, null_fill)?;
                    if let (Some(profile), Some(started)) =
                        (self.profile.as_mut(), materialize_started)
                    {
                        profile.stage_ns[ROW_MATERIALIZE] = profile.stage_ns[ROW_MATERIALIZE]
                            .saturating_add(elapsed_nanos(started));
                    }
                    if let Some(budget) = byte_budget {
                        let row_bytes =
                            riffdb_query_executor::estimated_query_row_result_bytes_v1(step, &row);
                        if !entries.is_empty()
                            && entries.len() < effective_page_limit
                            && page_bytes.saturating_add(row_bytes) > budget
                        {
                            effective_page_limit = entries.len();
                        }
                        page_bytes = page_bytes.saturating_add(row_bytes);
                    }
                    entries.push((decoded.0, row));
                    if entries.len() > effective_page_limit {
                        break 'ranges;
                    }
                }
                if inspected_this_prefix == remaining_scan {
                    return Err(storage_error(StorageErrorKind::LimitExceeded));
                }
                if inspected_this_prefix < batch_limit {
                    break;
                }
                let last_key = last_key.ok_or_else(invariant)?;
                match direction {
                    AccessDirection::Forward => {
                        batch_start = last_key;
                        batch_start.push(0);
                    }
                    AccessDirection::Reverse => batch_end = last_key,
                }
            }
        }
        // Continuation only when an extra matching entry was observed. Bound is
        // the last included key; the peeked row is never returned. Charge the
        // peeked observation to scanned_rows for accurate fuel accounting.
        let has_more = entries.len() > effective_page_limit;
        if has_more {
            entries.truncate(effective_page_limit);
        }
        let scanned_rows = u64::try_from(partition_candidates)
            .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?;
        let continuation = has_more
            .then(|| entries.last().map(|entry| entry.0.as_bytes().to_vec()))
            .flatten();
        let rows = entries.into_iter().map(|(_, row)| row).collect();
        match continuation {
            Some(continuation) => {
                QueryScanPage::continued(rows, epoch, scanned_rows.max(1), continuation)
                    .ok_or_else(invariant)
            }
            None => {
                QueryScanPage::policy_exact_end(rows, epoch, scanned_rows).ok_or_else(invariant)
            }
        }
    }

    fn scan_covered_inner(
        &mut self,
        step: &QueryAccessStep,
        predicates: &[BoundPredicate],
        limit: u64,
        after: Option<&[u8]>,
        policy: Option<&AuthorizedQueryRowPolicyContextV1>,
    ) -> Result<Option<CoveredResultBatch>, StorageError> {
        let Some(layout) = step.covered_result_layout() else {
            return Ok(None);
        };
        self.note_program_step();
        let setup_started = self.profile.as_ref().map(|_| Instant::now());
        if policy.is_some() {
            return Err(invariant());
        }
        let QueryAccessKind::Index { direction, .. } = step.access() else {
            return Err(invariant());
        };
        let schema = step.internal_index_key_schema().ok_or_else(invariant)?;
        let partition_value = self
            .parameters
            .get(self.program.partition_parameter())
            .ok_or_else(invariant)?;
        let partition = step
            .internal_partition_key_schema()
            .encode_partition(std::slice::from_ref(partition_value))
            .map_err(|_| invariant())?;
        let index_id = step.internal_index_id().ok_or_else(invariant)?;
        let expected_index_binding =
            expected_index_schema_binding_v1(self.program, step, index_id)?;
        let index_lineage_rule =
            lookup_index_lineage_rule_v1(self.program, step.internal_entity_id(), index_id);
        let generation_target = PartitionIndexTarget::new(partition, index_id);
        if let (Some(profile), Some(started)) = (self.profile.as_mut(), setup_started) {
            profile.stage_ns[SCAN_SETUP] =
                profile.stage_ns[SCAN_SETUP].saturating_add(elapsed_nanos(started));
        }
        let epoch = self.read_epoch(&generation_target)?;
        let setup_started = self.profile.as_ref().map(|_| Instant::now());
        let page_limit =
            usize::try_from(limit).map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?;
        let fetch_limit = page_limit.saturating_add(1);
        let byte_budget = riffdb_query_executor::step_page_byte_budget_v1(step);
        let mut page_bytes = 0usize;
        let mut effective_page_limit = page_limit;
        let scan_ceiling = usize::try_from(MAX_QUERY_SCANNED_ROWS)
            .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?;
        let mut entries = Vec::<(IndexEntryKey, Vec<CanonicalValue>)>::new();
        let mut inspected = 0usize;
        let mut partition_candidates = 0usize;
        // CanonicalRecord already stores fields in stable-ID order. Normalize
        // the compiler witness once, rather than allocating and sorting two
        // temporary ID vectors for every candidate row.
        let mut expected_cover_ids = layout.internal_cover_field_ids().to_vec();
        expected_cover_ids.sort_unstable();
        let layout_cover_positions = layout
            .fields()
            .iter()
            .map(|field| match field.internal_source() {
                CoveredResultSourceV1::Cover => expected_cover_ids
                    .binary_search(&field.internal_field_id())
                    .map_err(|_| invariant()),
                CoveredResultSourceV1::IndexKey(_) | CoveredResultSourceV1::EntityKey(_) => {
                    Ok(usize::MAX)
                }
            })
            .collect::<Result<Vec<_>, _>>()?;
        let schedule = riffdb_query_executor::bound_index_range_schedule_v1(step, predicates)
            .map_err(|_| invariant())?;
        if let (Some(profile), Some(started)) = (self.profile.as_mut(), setup_started) {
            profile.stage_ns[SCAN_SETUP] =
                profile.stage_ns[SCAN_SETUP].saturating_add(elapsed_nanos(started));
        }

        'ranges: for range in schedule.ranges() {
            let Some(window) = range.resume_window(*direction, after, false) else {
                continue;
            };
            let mut batch_start = window.start_inclusive().to_vec();
            let mut batch_end = window.end_exclusive().to_vec();
            loop {
                let remaining_scan = scan_ceiling.saturating_sub(inspected);
                if remaining_scan == 0 {
                    return Err(storage_error(StorageErrorKind::LimitExceeded));
                }
                // Fetch only the remaining result lookahead. Filtered rows cause
                // another bounded read, never a truncated logical range.
                let batch_limit =
                    remaining_scan.min(fetch_limit.saturating_sub(entries.len()).max(1));
                self.touch_indexes();
                let rows =
                    self.read_index_range(*direction, &batch_start, &batch_end, batch_limit)?;
                let inspected_this_prefix = rows.len();
                let last_key = rows.last().map(|row| row.0.to_vec());
                inspected = inspected
                    .checked_add(inspected_this_prefix)
                    .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
                let entries_started = self.profile.as_ref().map(|_| Instant::now());
                for entry in rows {
                    if matches!(direction, AccessDirection::Forward)
                        && window.skip_start_equal()
                        && entry.0.as_ref() == window.start_inclusive()
                    {
                        continue;
                    }
                    let (entry_key, stored) = decode_current_index_entry(entry)?;
                    if stored.partition_key() != generation_target.partition_key() {
                        continue;
                    }
                    partition_candidates = partition_candidates
                        .checked_add(1)
                        .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
                    let exact_cover = validate_index_entry_binding_v1(
                        &stored,
                        self.program.contract().lineage(),
                        step.internal_entity_id(),
                        index_id,
                        expected_index_binding.as_ref(),
                        index_lineage_rule,
                        true,
                    )?;
                    let covered_fields = stored.covered_values().fields();
                    validate_covered_fields_v1(covered_fields, &expected_cover_ids, exact_cover)?;
                    let decoded_key = schema.decode_index(&entry_key).map_err(|_| corrupt())?;
                    let entity_values = step
                        .internal_entity_key_schema()
                        .decode_entity(decoded_key.entity_key())
                        .map_err(|_| corrupt())?;
                    let values = layout
                        .fields()
                        .iter()
                        .zip(&layout_cover_positions)
                        .map(|(field, cover_position)| match field.internal_source() {
                            CoveredResultSourceV1::IndexKey(position) => decoded_key
                                .values()
                                .get(usize::from(position))
                                .cloned()
                                .ok_or_else(corrupt),
                            CoveredResultSourceV1::EntityKey(position) => entity_values
                                .get(usize::from(position))
                                .cloned()
                                .ok_or_else(corrupt),
                            CoveredResultSourceV1::Cover => extract_covered_field_v1(
                                covered_fields,
                                *cover_position,
                                field.internal_field_id(),
                                exact_cover,
                            ),
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    if !covered_row_matches_predicates_v1(layout, &values, predicates)
                        .map_err(|_| invariant())?
                    {
                        continue;
                    }
                    if let Some(budget) = byte_budget {
                        let row_bytes =
                            riffdb_query_executor::estimated_covered_row_result_bytes_v1(
                                step, &values,
                            );
                        if !entries.is_empty()
                            && entries.len() < effective_page_limit
                            && page_bytes.saturating_add(row_bytes) > budget
                        {
                            effective_page_limit = entries.len();
                        }
                        page_bytes = page_bytes.saturating_add(row_bytes);
                    }
                    entries.push((entry_key, values));
                    if entries.len() > effective_page_limit {
                        if let (Some(profile), Some(started)) =
                            (self.profile.as_mut(), entries_started)
                        {
                            profile.stage_ns[INDEX_ENTRY_DECODE] = profile.stage_ns
                                [INDEX_ENTRY_DECODE]
                                .saturating_add(elapsed_nanos(started));
                        }
                        break 'ranges;
                    }
                }
                if let (Some(profile), Some(started)) = (self.profile.as_mut(), entries_started) {
                    profile.stage_ns[INDEX_ENTRY_DECODE] =
                        profile.stage_ns[INDEX_ENTRY_DECODE].saturating_add(elapsed_nanos(started));
                }
                if inspected_this_prefix == remaining_scan {
                    return Err(storage_error(StorageErrorKind::LimitExceeded));
                }
                if inspected_this_prefix < batch_limit {
                    break;
                }
                let last_key = last_key.ok_or_else(invariant)?;
                match direction {
                    AccessDirection::Forward => {
                        batch_start = last_key;
                        batch_start.push(0);
                    }
                    AccessDirection::Reverse => batch_end = last_key,
                }
            }
        }

        let has_more = entries.len() > effective_page_limit;
        if has_more {
            entries.truncate(effective_page_limit);
        }
        let scanned_rows = u64::try_from(partition_candidates)
            .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?;
        let continuation = has_more
            .then(|| entries.last().map(|entry| entry.0.as_bytes().to_vec()))
            .flatten();
        let rows = entries.into_iter().map(|(_, row)| row).collect();
        CoveredResultBatch::checked(layout.clone(), rows, epoch, scanned_rows, 0, continuation)
            .map(Some)
            .ok_or_else(invariant)
    }

    fn point_with_plan(
        &mut self,
        step: &QueryAccessStep,
        predicates: &[BoundPredicate],
        plan: &RowMaterializePlan,
        policy: Option<&AuthorizedQueryRowPolicyContextV1>,
    ) -> Result<Option<QueryRow>, StorageError> {
        let key_fields = match step.access() {
            QueryAccessKind::Point { key_fields }
            | QueryAccessKind::DependentPointBatch { key_fields, .. }
            | QueryAccessKind::CandidateRootHydration { key_fields, .. } => key_fields,
            QueryAccessKind::Index { .. }
            | QueryAccessKind::ExpansionIndex { .. }
            | QueryAccessKind::PartitionSetIndex { .. }
            | QueryAccessKind::LongPatternCandidate { .. } => {
                return Err(invariant());
            }
            QueryAccessKind::Nearest { .. } => return Err(invariant()),
        };
        let key_schema = step.internal_entity_key_schema();
        let mut values = Vec::with_capacity(key_fields.len());
        for (pos, field) in key_fields.iter().enumerate() {
            let value = exact_value(predicates, field)?;
            if matches!(value, CanonicalValue::Null) {
                return Ok(None);
            }
            let Some(coerced) =
                riffdb_query_executor::coerce_point_key_component_value(key_schema, pos, value)
            else {
                return Ok(None);
            };
            values.push(coerced);
        }
        let key = key_schema.encode_entity(&values).map_err(|_| invariant())?;
        let target = EntityTarget::new(step.internal_entity_id(), key).map_err(|_| invariant())?;
        let Some(record) = self.read_entity(&target)? else {
            return Ok(None);
        };
        let null_fill = plan.resolve_null_fill(&record)?;
        let policy_row = normalized_policy_record(&record, null_fill)?;
        let policy_started = self.profile.as_ref().map(|_| Instant::now());
        let allowed = self.allows_policy_record(policy, step.internal_entity_id(), &policy_row)?;
        if let (Some(profile), Some(started)) = (self.profile.as_mut(), policy_started) {
            profile.stage_ns[ROW_POLICY] =
                profile.stage_ns[ROW_POLICY].saturating_add(elapsed_nanos(started));
        }
        if !allowed {
            return Ok(None);
        }
        let materialize_started = self.profile.as_ref().map(|_| Instant::now());
        let result = plan
            .materialize_with_null_fill(&record, null_fill)
            .map(Some);
        if let (Some(profile), Some(started)) = (self.profile.as_mut(), materialize_started) {
            profile.stage_ns[ROW_MATERIALIZE] =
                profile.stage_ns[ROW_MATERIALIZE].saturating_add(elapsed_nanos(started));
        }
        result
    }

    fn allows_policy_record(
        &mut self,
        policy: Option<&AuthorizedQueryRowPolicyContextV1>,
        entity: riffdb_types::EntityTypeId,
        row: &riffdb_types::CanonicalRecord,
    ) -> Result<bool, StorageError> {
        let Some(policy) = policy else {
            return Ok(true);
        };
        if !policy.protects(entity) {
            return Ok(true);
        }
        let lookups = policy
            .relationship_lookups(entity, row)
            .map_err(|_| invariant())?;
        let mut evidence = Vec::with_capacity(lookups.len());
        for lookup in lookups {
            let cache_key = RelationshipLookupCacheKey(lookup);
            if let Some(exists) = self.relationship_cache.get(&cache_key) {
                evidence.push(*exists);
                continue;
            }
            let exists = self.indexed_relationship_exists(&cache_key.0)?;
            self.relationship_cache.insert(cache_key, exists);
            evidence.push(exists);
        }
        match policy.allows(entity, row, &evidence) {
            riffdb_policy::RowPolicyVerdictV1::Allow => Ok(true),
            riffdb_policy::RowPolicyVerdictV1::Deny => Ok(false),
            riffdb_policy::RowPolicyVerdictV1::Integrity => Err(invariant()),
        }
    }

    fn indexed_relationship_exists(
        &mut self,
        lookup: &AuthorizedIndexedRelationshipLookupV1,
    ) -> Result<bool, StorageError> {
        let upper = exclusive_prefix_end(lookup.index_prefix()).ok_or_else(invariant)?;
        self.touch_indexes();
        let maximum = usize::try_from(MAX_QUERY_SCANNED_ROWS)
            .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?;
        let rows = self.read_index_range(
            AccessDirection::Forward,
            lookup.index_prefix(),
            &upper,
            maximum,
        )?;
        if rows.len() == maximum {
            return Err(storage_error(StorageErrorKind::LimitExceeded));
        }
        let started = self.profile.as_ref().map(|_| Instant::now());
        for row in rows {
            let (_, entry) = decode_current_index_entry(row)?;
            if entry.partition_key() == lookup.partition() {
                if let (Some(profile), Some(started)) = (self.profile.as_mut(), started) {
                    profile.stage_ns[INDEX_ENTRY_DECODE] =
                        profile.stage_ns[INDEX_ENTRY_DECODE].saturating_add(elapsed_nanos(started));
                }
                return Ok(true);
            }
        }
        if let (Some(profile), Some(started)) = (self.profile.as_mut(), started) {
            profile.stage_ns[INDEX_ENTRY_DECODE] =
                profile.stage_ns[INDEX_ENTRY_DECODE].saturating_add(elapsed_nanos(started));
        }
        Ok(false)
    }
}

fn decode_current_index_entry(
    entry: riffdb_storage_api::CompositeRow,
) -> Result<(IndexEntryKey, riffdb_storage_api::StoredIndexEntryV2), StorageError> {
    let (physical_key, encoded) = entry;
    let key = decode_index_entry_key(&physical_key).map_err(|_| corrupt())?;
    let decoded = decode_index_entry_v2(&encoded)?.into_parts().0;
    if decoded.key() != &key {
        return Err(corrupt());
    }
    Ok((key, decoded))
}

fn exclusive_prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut upper = prefix.to_vec();
    let position = upper.iter().rposition(|byte| *byte != u8::MAX)?;
    upper[position] = upper[position].saturating_add(1);
    upper.truncate(position + 1);
    Some(upper)
}

fn cached_authoritative_indexed_relationship_exists(
    transaction: &RedbReadAccess,
    cache: &mut BTreeMap<RelationshipLookupCacheKey, bool>,
    lookup: AuthorizedIndexedRelationshipLookupV1,
) -> Result<bool, StorageError> {
    let key = RelationshipLookupCacheKey(lookup);
    if let Some(exists) = cache.get(&key) {
        return Ok(*exists);
    }
    let exists = authoritative_indexed_relationship_exists(transaction, &key.0)?;
    cache.insert(key, exists);
    Ok(exists)
}

fn authoritative_indexed_relationship_exists(
    transaction: &RedbReadAccess,
    lookup: &AuthorizedIndexedRelationshipLookupV1,
) -> Result<bool, StorageError> {
    let upper = exclusive_prefix_end(lookup.index_prefix()).ok_or_else(invariant)?;
    let maximum = usize::try_from(MAX_QUERY_SCANNED_ROWS)
        .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?;
    let rows = transaction.read_range(
        JournalTable::SecondaryIndexes,
        lookup.index_prefix(),
        &upper,
        maximum,
    )?;
    if rows.len() == maximum {
        return Err(storage_error(StorageErrorKind::LimitExceeded));
    }
    for row in rows {
        let (_, entry) = decode_current_index_entry(row)?;
        if entry.partition_key() == lookup.partition() {
            return Ok(true);
        }
    }
    Ok(false)
}

fn exact_value(predicates: &[BoundPredicate], field: &str) -> Result<CanonicalValue, StorageError> {
    predicates
        .iter()
        .find(|predicate| {
            predicate.field() == field && predicate.operator() == QueryPredicateOperator::Equal
        })
        .map(|predicate| predicate.value().clone())
        .ok_or_else(invariant)
}

/// Per-step field-name interning for one-pass row materialization.
///
/// Callers build this once per access step (scan loop, single point, or whole
/// dependent-point batch) and share it across every row of that step so
/// entity/field `Arc<str>` names are not reconstructed per row.
struct RowMaterializePlan {
    entity: Arc<str>,
    lineage: ContractLineage,
    lineage_rule: Option<QueryEntityLineageRuleV1>,
    /// Needed `(FieldId, name)` pairs sorted by field ID for a dual-pointer merge
    /// against the canonically ordered stored record.
    needed: Vec<(FieldId, Arc<str>)>,
}

impl RowMaterializePlan {
    fn for_step(
        program: &QueryAccessProgramV1,
        step: &QueryAccessStep,
    ) -> Result<Self, StorageError> {
        let access = program
            .internal_entity_access(step.entity())
            .ok_or_else(invariant)?;
        let mut needed = access
            .internal_fields()
            .map(|(name, id)| (id, Arc::<str>::from(name)))
            .collect::<Vec<_>>();
        needed.sort_by_key(|(id, _)| id.get());
        let lineage = program.contract().lineage().clone();
        let lineage_rule = program
            .internal_lineage_materialization()
            .and_then(|mat| mat.entity_rule(step.internal_entity_id()).cloned());
        Ok(Self {
            entity: Arc::<str>::from(step.entity()),
            lineage,
            lineage_rule,
            needed,
        })
    }

    fn resolve_null_fill<'a>(
        &'a self,
        record: &riffdb_storage_api::StoredEntityRecordV1,
    ) -> Result<&'a [FieldId], StorageError> {
        let binding = record.schema_binding();
        if binding.lineage() != &self.lineage {
            return Err(corrupt());
        }
        match &self.lineage_rule {
            Some(rule) => rule
                .null_fill_for_writer(binding.contract_version(), binding.bundle_hash())
                .ok_or_else(corrupt),
            None => Ok(&[]),
        }
    }

    fn materialize_with_null_fill(
        &self,
        record: &riffdb_storage_api::StoredEntityRecordV1,
        null_fill: &[FieldId],
    ) -> Result<QueryRow, StorageError> {
        let stored = record.fields().fields();
        let mut fields = BTreeMap::new();
        let mut store_index = 0usize;
        // Merge requires needed FieldIds unique (name uniqueness is plan-checked;
        // duplicate FieldIds would yield CorruptData rather than last-wins map).
        for (need_id, name) in &self.needed {
            while store_index < stored.len() && stored[store_index].0.get() < need_id.get() {
                store_index += 1;
            }
            if store_index < stored.len() && stored[store_index].0 == *need_id {
                fields.insert(Arc::clone(name), stored[store_index].1.clone());
                store_index += 1;
            } else if null_fill.binary_search(need_id).is_ok() {
                fields.insert(Arc::clone(name), CanonicalValue::Null);
            } else {
                return Err(corrupt());
            }
        }
        QueryRow::from_shared(Arc::clone(&self.entity), fields)
            .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))
    }
}

fn expected_index_schema_binding_v1(
    program: &QueryAccessProgramV1,
    step: &QueryAccessStep,
    index_id: IndexId,
) -> Result<Option<DurableIndexSchemaBindingV1>, StorageError> {
    let descriptor = step
        .internal_operational_index_descriptor()
        .ok_or_else(invariant)?;
    Ok(descriptor.index_layout_epoch().map(|epoch| {
        DurableIndexSchemaBindingV1::new(
            program.contract().lineage().clone(),
            step.internal_entity_id(),
            index_id,
            IndexLayoutEpoch::new(epoch),
        )
    }))
}

fn lookup_index_lineage_rule_v1(
    program: &QueryAccessProgramV1,
    entity_id: EntityTypeId,
    index_id: IndexId,
) -> Option<&QueryIndexLineageRuleV1> {
    program
        .internal_lineage_materialization()
        .and_then(|mat| mat.entity_rule(entity_id))
        .and_then(|rule| rule.index_rule(index_id))
}

fn validate_index_entry_binding_v1(
    entry: &riffdb_storage_api::StoredIndexEntryV2,
    expected_lineage: &ContractLineage,
    expected_entity: EntityTypeId,
    expected_index: IndexId,
    expected_exact: Option<&DurableIndexSchemaBindingV1>,
    lineage_rule: Option<&QueryIndexLineageRuleV1>,
    require_cover: bool,
) -> Result<bool, StorageError> {
    if let Some(legacy) = entry.legacy_key_binding() {
        if legacy.lineage() != expected_lineage || entry.key().index_id() != expected_index {
            return Err(corrupt());
        }
        return Ok(true);
    }
    let actual = entry.schema_binding();
    if let Some(expected) = expected_exact {
        if actual == expected {
            return Ok(true);
        }
        if actual.lineage() == expected_lineage
            && actual.entity_type_id() == expected_entity
            && actual.index_id() == expected_index
            && lineage_rule.is_some_and(|rule| {
                let epoch = actual.index_layout_epoch().as_non_zero();
                if require_cover {
                    rule.allows_cover_epoch(epoch)
                } else {
                    rule.allows_key_epoch(epoch)
                }
            })
        {
            return Ok(false);
        }
        return Err(corrupt());
    }
    if actual.lineage() != expected_lineage
        || actual.entity_type_id() != expected_entity
        || actual.index_id() != expected_index
    {
        return Err(corrupt());
    }
    Ok(true)
}

fn validate_covered_fields_v1(
    covered: &[(FieldId, CanonicalValue)],
    expected_cover_ids: &[FieldId],
    exact_cover: bool,
) -> Result<(), StorageError> {
    if exact_cover {
        if covered.len() != expected_cover_ids.len()
            || covered
                .iter()
                .zip(expected_cover_ids.iter())
                .any(|((actual, _), expected)| actual != expected)
        {
            return Err(corrupt());
        }
        return Ok(());
    }
    if covered.len() < expected_cover_ids.len()
        || expected_cover_ids.iter().any(|expected| {
            covered
                .binary_search_by_key(expected, |(id, _)| *id)
                .is_err()
        })
    {
        return Err(corrupt());
    }
    Ok(())
}

fn extract_covered_field_v1(
    covered: &[(FieldId, CanonicalValue)],
    exact_position: usize,
    field_id: FieldId,
    exact_cover: bool,
) -> Result<CanonicalValue, StorageError> {
    if exact_cover {
        covered
            .get(exact_position)
            .map(|(_, value)| value.clone())
            .ok_or_else(corrupt)
    } else {
        covered
            .binary_search_by_key(&field_id, |(id, _)| *id)
            .ok()
            .and_then(|pos| covered.get(pos))
            .map(|(_, value)| value.clone())
            .ok_or_else(corrupt)
    }
}

fn normalized_policy_record<'a>(
    record: &'a riffdb_storage_api::StoredEntityRecordV1,
    null_fill: &[FieldId],
) -> Result<std::borrow::Cow<'a, CanonicalRecord>, StorageError> {
    if null_fill.is_empty() {
        return Ok(std::borrow::Cow::Borrowed(record.fields()));
    }
    let existing = record.fields().fields();
    let mut merged = Vec::with_capacity(existing.len().saturating_add(null_fill.len()));
    merged.extend(existing.iter().cloned());
    for field_id in null_fill {
        if existing
            .binary_search_by_key(&field_id.get(), |(id, _)| id.get())
            .is_err()
        {
            merged.push((*field_id, CanonicalValue::Null));
        }
    }
    merged.sort_by_key(|(id, _)| id.get());
    CanonicalRecord::new(merged)
        .map(std::borrow::Cow::Owned)
        .map_err(|_| corrupt())
}

const fn invariant() -> StorageError {
    storage_error(StorageErrorKind::InvariantViolation)
}

const fn corrupt() -> StorageError {
    storage_error(StorageErrorKind::CorruptData)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;

    use riffdb_contract_compiler::compile_contract_source;
    use riffdb_query_compiler::compile_query;
    use riffdb_query_executor::{
        QueryContinuation, QueryExecutionPort, QueryParameters, QueryResultValue,
        StorageQueryExecutor,
    };
    use riffdb_query_ir::SymbolicCatalog;
    use riffdb_riffql_syntax::parse_query;
    use riffdb_storage_api::{
        ApplicationSequenceAllocator, DurableKeySchemaBindingV1, EntityTarget,
        StoredEntityRecordV1, StoredIndexEntryV2,
    };
    use riffdb_types::{
        AggregateTypeId, CanonicalRecord, CanonicalValue, CommitSequence, DatabaseId,
        EntityVersion, PartitionKeyBuilder, Timestamp,
    };

    use super::*;
    use crate::codec::{
        encode_application_sequence_allocator_v1, encode_entity_record_v1, encode_index_entry_v2,
    };
    use crate::keys::{encode_application_sequence_key, encode_entity_key};
    use crate::layout::{COMMITS, ENTITIES, META, META_APPLICATION_SEQUENCE, SECONDARY_INDEXES};
    use crate::store::RedbStore;

    const CONTRACT: &str = include_str!("../../../examples/app-baseline/contracts/ticketdesk.riff");
    const POINT_QUERY: &str = r#"
query PointTicket(
    $organization_id: Organization.organization_id,
    $ticket_id: Ticket.ticket_id,
) {
    one ticket from Ticket
        where organization_id == $organization_id && ticket_id == $ticket_id
        else NotFound
    return Found { ticket: ticket { ticket_id title } }
    outcomes Found | NotFound
}
"#;
    const MEMBERS_QUERY: &str = r#"
query ProjectMembers(
    $organization_id: Organization.organization_id,
    $project_id: Project.project_id,
    $after: Cursor?,
) {
    many memberships from ProjectMember
        where organization_id == $organization_id && project_id == $project_id
        order by user_id asc
        take 1 after $after
    return Found { members: memberships { user_id role } }
    outcomes Found
}
"#;
    const MEMBERS_RANGE_QUERY: &str = r#"
query ProjectMembersInRange(
    $organization_id: Organization.organization_id,
    $project_id: Project.project_id,
    $lower: ProjectMember.user_id,
    $upper: ProjectMember.user_id,
    $after: Cursor?,
) {
    many memberships from ProjectMember
        where organization_id == $organization_id && project_id == $project_id
          && user_id >= $lower && user_id < $upper
        order by user_id asc
        take 1 after $after
    return Found { members: memberships { user_id role } }
    outcomes Found
}
"#;
    const BINARY_TEXT_INTERVAL_CONTRACT: &str =
        include_str!("../../../fixtures/riffql/wp700-binary-text-interval-contract.riff");
    const BINARY_TEXT_INTERVAL_QUERY: &str =
        include_str!("../../../fixtures/riffql/wp700-binary-text-strict-window.riffq");
    const BINARY_TEXT_COMPLEMENT_QUERY: &str =
        include_str!("../../../fixtures/riffql/wp700-binary-text-complement.riffq");
    const BOARD_QUERY: &str = include_str!("../../../queries/ticketdesk/board_page_450.riffq");
    const EXPANSION_QUERY: &str =
        include_str!("../../../fixtures/riffql/ticket_comments_expansion.riffql");

    fn step_index_binding(
        binding: &DurableKeySchemaBindingV1,
        step: &QueryAccessStep,
        index_key: &IndexEntryKey,
    ) -> DurableIndexSchemaBindingV1 {
        let descriptor = step
            .internal_operational_index_descriptor()
            .expect("index descriptor");
        DurableIndexSchemaBindingV1::new(
            binding.lineage().clone(),
            step.internal_entity_id(),
            index_key.index_id(),
            IndexLayoutEpoch::new(
                descriptor
                    .index_layout_epoch()
                    .unwrap_or_else(|| std::num::NonZeroU64::new(1).expect("nonzero")),
            ),
        )
    }

    fn expansion_rows(
        binding: &DurableKeySchemaBindingV1,
        status: &CanonicalValue,
        program: &QueryAccessProgramV1,
    ) -> (Vec<StoredEntityRecordV1>, Vec<StoredIndexEntryV2>) {
        let organization = CanonicalValue::Uuid([1; 16]);
        let project = CanonicalValue::Uuid([2; 16]);
        let mut entities = Vec::new();
        let mut indexes = Vec::new();
        for step in program.steps() {
            let access = program
                .internal_entity_access(step.entity())
                .expect("entity access");
            let rows = if step.entity() == "Ticket" { 2 } else { 16 };
            for ordinal in 0..rows {
                let ticket_ordinal = if step.entity() == "Ticket" {
                    ordinal + 1
                } else {
                    ordinal / 8 + 1
                };
                let ticket = CanonicalValue::Uuid([ticket_ordinal as u8 + 2; 16]);
                let comment = CanonicalValue::Uuid([ordinal as u8 + 20; 16]);
                let entity_values = if step.entity() == "Ticket" {
                    vec![organization.clone(), ticket.clone()]
                } else {
                    vec![organization.clone(), ticket.clone(), comment.clone()]
                };
                let entity_key = step
                    .internal_entity_key_schema()
                    .encode_entity(&entity_values)
                    .expect("entity key");
                let fields = if step.entity() == "Ticket" {
                    vec![
                        ("organization_id", organization.clone()),
                        ("ticket_id", ticket.clone()),
                        ("project_id", project.clone()),
                        ("status", status.clone()),
                    ]
                } else {
                    vec![
                        ("organization_id", organization.clone()),
                        ("ticket_id", ticket.clone()),
                        ("comment_id", comment.clone()),
                        (
                            "created_at",
                            CanonicalValue::Timestamp(
                                Timestamp::new(1_700_000_000 + i64::from(ordinal), 0)
                                    .expect("timestamp"),
                            ),
                        ),
                    ]
                };
                entities.push(
                    StoredEntityRecordV1::new(
                        EntityTarget::new(step.internal_entity_id(), entity_key.clone())
                            .expect("target"),
                        EntityVersion::first(),
                        binding.contract_version(),
                        binding.clone(),
                        CanonicalRecord::new(
                            fields
                                .into_iter()
                                .map(|(name, value)| {
                                    (access.internal_field_id(name).expect("field ID"), value)
                                })
                                .collect(),
                        )
                        .expect("fields"),
                    )
                    .expect("entity"),
                );
                let index_values = if step.entity() == "Ticket" {
                    vec![
                        organization.clone(),
                        project.clone(),
                        status.clone(),
                        ticket,
                    ]
                } else {
                    vec![
                        organization.clone(),
                        ticket,
                        CanonicalValue::Timestamp(
                            Timestamp::new(1_700_000_000 + i64::from(ordinal), 0)
                                .expect("timestamp"),
                        ),
                        comment,
                    ]
                };
                let index_key = step
                    .internal_index_key_schema()
                    .expect("index schema")
                    .encode_index(&index_values, entity_key)
                    .expect("index key");
                let index_binding = step_index_binding(binding, step, &index_key);
                indexes.push(
                    StoredIndexEntryV2::new(
                        index_key,
                        index_binding,
                        CanonicalRecord::new(Vec::new()).expect("cover"),
                        step.internal_partition_key_schema()
                            .encode_partition(std::slice::from_ref(&organization))
                            .expect("partition"),
                    )
                    .expect("index"),
                );
            }
        }
        (entities, indexes)
    }
    /// Whole-directory scope: the database and every side file it grows live
    /// in one [`crate::test_path::ScopedDirectory`] removed on drop — pass,
    /// fail, or panic.
    struct TestPath(
        PathBuf,
        // Held only so `Drop` removes the whole scope.
        #[expect(
            dead_code,
            reason = "RAII guard keeps scoped test directory alive until Drop"
        )]
        crate::test_path::ScopedDirectory,
    );

    impl TestPath {
        fn new() -> Self {
            let scope = crate::test_path::ScopedDirectory::new("query");
            Self(scope.join("db.redb"), scope)
        }
    }

    fn binary_text_rows(
        binding: &DurableKeySchemaBindingV1,
        program: &QueryAccessProgramV1,
    ) -> (Vec<StoredEntityRecordV1>, Vec<StoredIndexEntryV2>) {
        let step = &program.steps()[0];
        let access = program.internal_entity_access("Item").expect("Item access");
        let organization = CanonicalValue::Uuid([0x71; 16]);
        let mut records = Vec::new();
        let mut indexes = Vec::new();
        for (ordinal, code) in ["a", "ab", "abacus", "ac", "doc-3", "doc6"]
            .into_iter()
            .enumerate()
        {
            let item = CanonicalValue::Uuid([u8::try_from(ordinal + 1).expect("ordinal"); 16]);
            let code = CanonicalValue::string(code).expect("code");
            let entity_key = step
                .internal_entity_key_schema()
                .encode_entity(&[organization.clone(), item.clone()])
                .expect("entity key");
            let fields = CanonicalRecord::new(vec![
                (
                    access
                        .internal_field_id("organization_id")
                        .expect("organization"),
                    organization.clone(),
                ),
                (
                    access.internal_field_id("item_id").expect("item"),
                    item.clone(),
                ),
                (
                    access.internal_field_id("code").expect("code"),
                    code.clone(),
                ),
            ])
            .expect("fields");
            records.push(
                StoredEntityRecordV1::new(
                    EntityTarget::new(step.internal_entity_id(), entity_key.clone())
                        .expect("target"),
                    EntityVersion::first(),
                    binding.contract_version(),
                    binding.clone(),
                    fields.clone(),
                )
                .expect("entity"),
            );
            let CanonicalValue::String(code) = code else {
                unreachable!("constructed string")
            };
            let index_values = [
                organization.clone(),
                CanonicalValue::bytes(code.as_str().as_bytes().to_vec()).expect("ordered bytes"),
                item,
            ];
            let index_key = step
                .internal_index_key_schema()
                .expect("index schema")
                .encode_index(&index_values, entity_key)
                .expect("index key");
            let index_binding = step_index_binding(binding, step, &index_key);
            indexes.push(
                StoredIndexEntryV2::new(
                    index_key,
                    index_binding,
                    CanonicalRecord::new(Vec::new()).expect("cover"),
                    step.internal_partition_key_schema()
                        .encode_partition(std::slice::from_ref(&organization))
                        .expect("partition"),
                )
                .expect("index row"),
            );
        }
        (records, indexes)
    }

    fn redb_binary_text_pages(
        ports: &RedbOperationalPorts,
        program: &QueryAccessProgramV1,
        parameters: &QueryParameters,
    ) -> Vec<String> {
        QUERY_MAX_RANGE_READ.set(0);
        let mut prior = None;
        let mut codes = Vec::new();
        loop {
            let snapshot = ports
                .execute_query_page(program, parameters, prior.as_ref())
                .expect("binary-text page");
            let Some(QueryResultValue::Many(rows)) = snapshot.fields().get("items") else {
                panic!("items result")
            };
            codes.extend(rows.iter().map(|row| match row.field("code") {
                Some(CanonicalValue::String(code)) => code.as_str().to_owned(),
                other => panic!("code field: {other:?}"),
            }));
            let Some(after) = snapshot.continuation() else {
                break;
            };
            prior = Some(
                QueryContinuation::checked(
                    snapshot
                        .continuation_binding()
                        .expect("continuation binding")
                        .to_owned(),
                    after.to_vec(),
                    snapshot.index_epochs().clone(),
                )
                .expect("continuation"),
            );
        }
        assert!(
            QUERY_MAX_RANGE_READ.get() <= 2,
            "take 1 reads at most one row plus lookahead per storage call"
        );
        codes
    }

    #[test]
    fn query_table_open_counts_are_isolated_from_parallel_test_threads() {
        reset_query_table_open_counts();
        let worker_counts = std::thread::spawn(|| {
            reset_query_table_open_counts();
            note_query_table_open(QueryTableKind::Commits);
            note_query_table_open(QueryTableKind::Entities);
            query_table_open_counts()
        })
        .join()
        .expect("counter thread");

        assert_eq!(
            worker_counts,
            QueryTableOpenCounts {
                commits: 1,
                entities: 1,
                indexes: 0,
                epochs: 0,
            }
        );
        assert_eq!(
            query_table_open_counts(),
            QueryTableOpenCounts::default(),
            "another test thread must not perturb this thread's capture"
        );

        note_query_table_open(QueryTableKind::Indexes);
        let other_counts = std::thread::spawn(query_table_open_counts)
            .join()
            .expect("second counter thread");
        assert_eq!(other_counts, QueryTableOpenCounts::default());
        assert_eq!(
            query_table_open_counts(),
            QueryTableOpenCounts {
                commits: 0,
                entities: 0,
                indexes: 1,
                epochs: 0,
            }
        );
    }

    // req: OQ-114, OQ-115
    #[test]
    fn expansion_redb_matches_independent_oracle() {
        let bundle = compile_contract_source(CONTRACT).expect("contract");
        let catalog = SymbolicCatalog::from_bundle(&bundle).expect("catalog");
        let program = compile_query(&parse_query(EXPANSION_QUERY).expect("query"), &catalog)
            .expect("program");
        let status = bundle
            .schema()
            .enums()
            .iter()
            .find(|enumeration| enumeration.name() == "TicketStatus")
            .expect("TicketStatus");
        let status = CanonicalValue::Enum {
            type_id: status.id(),
            variant_id: status
                .variants()
                .iter()
                .find(|variant| variant.name() == "Open")
                .expect("Open")
                .id(),
        };
        let binding = DurableKeySchemaBindingV1::new(
            bundle.lineage().clone(),
            bundle.contract_version(),
            bundle.bundle_hash(),
        );
        let (entities, indexes) = expansion_rows(&binding, &status, &program);
        let path = TestPath::new();
        let mut store = RedbStore::open(&path.0).expect("store");
        store
            .initialize_database(
                DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x69; 10])
                    .expect("database ID"),
            )
            .expect("initialize");
        let ports = RedbStore {
            shared: Arc::clone(&store.shared),
        }
        .into_contract_migration_ports()
        .expect("activate query fixture source");
        let write = ports.begin_write().expect("write");
        {
            let mut table = write
                .transaction()
                .expect("transaction")
                .open_table(ENTITIES)
                .expect("entities");
            for record in &entities {
                let encoded = encode_entity_record_v1(record).expect("encoded entity");
                table
                    .insert(encode_entity_key(record.target().key()), encoded.as_bytes())
                    .expect("insert entity");
            }
        }
        {
            let mut table = write
                .transaction()
                .expect("transaction")
                .open_table(SECONDARY_INDEXES)
                .expect("indexes");
            for index in &indexes {
                let encoded = encode_index_entry_v2(index).expect("encoded index");
                table
                    .insert(index.key().as_bytes(), encoded.as_bytes())
                    .expect("insert index");
            }
        }
        write.commit().expect("seed commit");
        let parameters = QueryParameters::checked(BTreeMap::from([
            ("organization_id".to_owned(), CanonicalValue::Uuid([1; 16])),
            ("project_id".to_owned(), CanonicalValue::Uuid([2; 16])),
            ("status".to_owned(), status),
        ]))
        .expect("parameters");
        let _table_open_serial = QUERY_TABLE_OPEN_TEST_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let snapshot = ports
            .execute_query(&program, &parameters)
            .expect("expansion");
        let Some(QueryResultValue::Many(tickets)) = snapshot.fields().get("tickets") else {
            panic!("ticket rows")
        };
        assert_eq!(tickets.len(), 2);
        assert_eq!(
            tickets[0].nested_rows("comments").expect("comments").len(),
            8
        );
        assert_eq!(
            tickets[1].nested_rows("comments").expect("comments").len(),
            8
        );
        assert_eq!(
            tickets[0].field("ticket_id"),
            Some(&CanonicalValue::Uuid([3; 16]))
        );
        assert_eq!(
            tickets[1].nested_rows("comments").expect("comments")[7].field("comment_id"),
            Some(&CanonicalValue::Uuid([35; 16]))
        );
    }

    // req: DEP-001
    #[test]
    fn point_query_frontier_does_not_decode_retained_command_history() {
        let bundle = compile_contract_source(CONTRACT).expect("contract");
        let catalog = SymbolicCatalog::from_bundle(&bundle).expect("catalog");
        let program =
            compile_query(&parse_query(POINT_QUERY).expect("parse"), &catalog).expect("program");
        let step = &program.steps()[0];
        let organization = CanonicalValue::Uuid([1; 16]);
        let ticket = CanonicalValue::Uuid([2; 16]);
        let key = step
            .internal_entity_key_schema()
            .encode_entity(&[organization.clone(), ticket.clone()])
            .expect("key");
        let target = EntityTarget::new(step.internal_entity_id(), key).expect("target");
        let access = program
            .internal_entity_access("Ticket")
            .expect("Ticket access");
        let fields = CanonicalRecord::new(vec![
            (
                access
                    .internal_field_id("organization_id")
                    .expect("organization field"),
                organization.clone(),
            ),
            (
                access.internal_field_id("ticket_id").expect("ticket field"),
                ticket.clone(),
            ),
            (
                access.internal_field_id("title").expect("title field"),
                CanonicalValue::string("one transaction").expect("title"),
            ),
        ])
        .expect("fields");
        let record = StoredEntityRecordV1::new(
            target,
            EntityVersion::first(),
            bundle.contract_version(),
            DurableKeySchemaBindingV1::new(
                bundle.lineage().clone(),
                bundle.contract_version(),
                bundle.bundle_hash(),
            ),
            fields,
        )
        .expect("record");

        let path = TestPath::new();
        let mut store = RedbStore::open(&path.0).expect("store");
        let database_id =
            DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x11; 10])
                .expect("database ID");
        store.initialize_database(database_id).expect("initialize");
        let ports = RedbStore {
            shared: Arc::clone(&store.shared),
        }
        .into_contract_migration_ports()
        .expect("activate query fixture source");
        let access_write = ports.begin_write().expect("write");
        {
            let encoded = encode_entity_record_v1(&record).expect("encode");
            let mut table = access_write
                .transaction()
                .expect("transaction")
                .open_table(ENTITIES)
                .expect("entities");
            table
                .insert(encode_entity_key(record.target().key()), encoded.as_bytes())
                .expect("insert");
        }
        access_write.commit().expect("commit entity seed");
        drop(ports);
        drop(store);

        let reopened = RedbStore::open(&path.0).expect("reopen store");
        let ports = crate::store::RedbDormantPorts {
            shared: reopened.shared,
        }
        .into_operational_after_catalog_validation()
        .expect("activate restarted ports");

        // The restarted operational query must derive its frontier from the
        // allocator, not repeat the command-segment validation owned by
        // startup and recovery. An opaque post-activation row makes any
        // accidental decode fail this real QueryExecutionPort regression.
        let first = CommitSequence::first();
        let access_write = ports.begin_write().expect("write opaque authority");
        {
            let mut table = access_write
                .transaction()
                .expect("transaction")
                .open_table(COMMITS)
                .expect("commits");
            table
                .insert(
                    encode_application_sequence_key(first).as_slice(),
                    &[0x5a_u8; 4096][..],
                )
                .expect("insert opaque retained command history");
        }
        {
            let allocator = encode_application_sequence_allocator_v1(
                ApplicationSequenceAllocator::Next(first.checked_next().expect("second")),
            )
            .expect("allocator");
            let mut table = access_write
                .transaction()
                .expect("transaction")
                .open_table(META)
                .expect("meta");
            table
                .insert(META_APPLICATION_SEQUENCE, allocator.as_bytes())
                .expect("advance allocator");
        }
        access_write.commit().expect("commit opaque authority");

        let parameters = QueryParameters::checked(BTreeMap::from([
            ("organization_id".to_owned(), organization),
            ("ticket_id".to_owned(), ticket),
        ]))
        .expect("parameters");
        let _serial = QUERY_TABLE_OPEN_TEST_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        reset_query_table_open_counts();
        let snapshot = ports.execute_query(&program, &parameters).expect("query");
        let executor = StorageQueryExecutor::new(&ports);
        let inverted = executor
            .execute_query(&program, &parameters)
            .expect("executor-over-storage point query");
        assert_eq!(inverted, snapshot);
        capture_snapshot("redb-named-point-found", &inverted);
        assert_eq!(snapshot.outcome(), "Found");
        assert!(matches!(
            snapshot.fields().get("ticket"),
            Some(QueryResultValue::One(row)) if row.field("title").is_some()
        ));
        let opens = query_table_open_counts();
        assert_eq!(
            opens,
            QueryTableOpenCounts {
                commits: 1,
                entities: 1,
                indexes: 0,
                epochs: 0,
            },
            "point query opens only commits (head) and entities; eager open would also open indexes/epochs"
        );
        let absent_parameters = QueryParameters::checked(BTreeMap::from([
            ("organization_id".to_owned(), CanonicalValue::Uuid([1; 16])),
            ("ticket_id".to_owned(), CanonicalValue::Uuid([9; 16])),
        ]))
        .expect("absent parameters");
        let absent = ports
            .execute_query(&program, &absent_parameters)
            .expect("declared NotFound outcome");
        let inverted_absent = executor
            .execute_query(&program, &absent_parameters)
            .expect("inverted declared NotFound outcome");
        assert_eq!(inverted_absent, absent);
        capture_snapshot("redb-named-point-not-found", &inverted_absent);
        let missing_parameters =
            QueryParameters::checked(BTreeMap::new()).expect("empty parameters");
        let missing = ports
            .execute_query(&program, &missing_parameters)
            .expect_err("missing parameter refusal");
        let inverted_missing = executor
            .execute_query(&program, &missing_parameters)
            .expect_err("inverted missing parameter refusal");
        assert_eq!(inverted_missing, missing);
        capture_error("redb-missing-parameter-refusal", &inverted_missing);
    }

    // req: DEP-001
    #[test]
    fn index_page_batches_entity_reads_inside_the_same_redb_transaction() {
        let bundle = compile_contract_source(CONTRACT).expect("contract");
        let catalog = SymbolicCatalog::from_bundle(&bundle).expect("catalog");
        let program =
            compile_query(&parse_query(MEMBERS_QUERY).expect("parse"), &catalog).expect("program");
        let step = &program.steps()[0];
        let organization = CanonicalValue::Uuid([1; 16]);
        let project = CanonicalValue::Uuid([2; 16]);
        let binding = DurableKeySchemaBindingV1::new(
            bundle.lineage().clone(),
            bundle.contract_version(),
            bundle.bundle_hash(),
        );
        let access = program
            .internal_entity_access("ProjectMember")
            .expect("access");
        let mut records = Vec::new();
        let mut indexes = Vec::new();
        for (ordinal, partition_ordinal) in [(2_u8, 9_u8), (3_u8, 1_u8), (4_u8, 1_u8)] {
            let user = CanonicalValue::Uuid([ordinal; 16]);
            let key = step
                .internal_entity_key_schema()
                .encode_entity(&[organization.clone(), project.clone(), user.clone()])
                .expect("entity key");
            let target = EntityTarget::new(step.internal_entity_id(), key.clone()).expect("target");
            let fields = CanonicalRecord::new(vec![
                (
                    access
                        .internal_field_id("organization_id")
                        .expect("organization"),
                    organization.clone(),
                ),
                (
                    access.internal_field_id("project_id").expect("project"),
                    project.clone(),
                ),
                (
                    access.internal_field_id("user_id").expect("user"),
                    user.clone(),
                ),
                (
                    access.internal_field_id("role").expect("role"),
                    CanonicalValue::string("member").expect("role"),
                ),
            ])
            .expect("fields");
            records.push(
                StoredEntityRecordV1::new(
                    target,
                    EntityVersion::first(),
                    bundle.contract_version(),
                    binding.clone(),
                    fields,
                )
                .expect("record"),
            );
            let index_key = step
                .internal_index_key_schema()
                .expect("index schema")
                .encode_index(&[organization.clone(), project.clone(), user], key)
                .expect("index key");
            let mut partition =
                PartitionKeyBuilder::new(AggregateTypeId::new(4).expect("aggregate"));
            partition
                .push_uuid(&[partition_ordinal; 16])
                .expect("partition component");
            let index_binding = step_index_binding(&binding, step, &index_key);
            indexes.push(
                StoredIndexEntryV2::new(
                    index_key,
                    index_binding,
                    CanonicalRecord::new(Vec::new()).expect("cover"),
                    partition.finish().expect("partition"),
                )
                .expect("index row"),
            );
        }

        let path = TestPath::new();
        let mut store = RedbStore::open(&path.0).expect("store");
        let database_id =
            DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x12; 10])
                .expect("database ID");
        store.initialize_database(database_id).expect("initialize");
        let ports = RedbStore {
            shared: Arc::clone(&store.shared),
        }
        .into_contract_migration_ports()
        .expect("activate query fixture source");
        let access_write = ports.begin_write().expect("write");
        {
            let mut table = access_write
                .transaction()
                .expect("transaction")
                .open_table(ENTITIES)
                .expect("entities");
            for record in &records {
                let encoded = encode_entity_record_v1(record).expect("encode entity");
                table
                    .insert(encode_entity_key(record.target().key()), encoded.as_bytes())
                    .expect("insert entity");
            }
        }
        {
            let mut table = access_write
                .transaction()
                .expect("transaction")
                .open_table(SECONDARY_INDEXES)
                .expect("indexes");
            for index in &indexes {
                let encoded = encode_index_entry_v2(index).expect("encode index");
                table
                    .insert(index.key().as_bytes(), encoded.as_bytes())
                    .expect("insert index");
            }
        }
        access_write.commit().expect("commit");

        let parameters = QueryParameters::checked(BTreeMap::from([
            ("organization_id".to_owned(), organization.clone()),
            ("project_id".to_owned(), project.clone()),
        ]))
        .expect("parameters");
        let _serial = QUERY_TABLE_OPEN_TEST_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        reset_query_table_open_counts();
        let snapshot = ports.execute_query(&program, &parameters).expect("query");
        let executor = StorageQueryExecutor::new(&ports);
        let inverted = executor
            .execute_query(&program, &parameters)
            .expect("executor-over-storage first page");
        assert_eq!(inverted, snapshot);
        capture_snapshot("redb-named-page-1", &inverted);
        let opens = query_table_open_counts();
        assert_eq!(
            opens,
            QueryTableOpenCounts {
                commits: 1,
                entities: 1,
                indexes: 1,
                epochs: 1,
            },
            "index-step query opens commits, entities, indexes, and epochs exactly once each"
        );
        assert!(matches!(
            snapshot.fields().get("members"),
            Some(QueryResultValue::Many(rows)) if rows.len() == 1
        ));
        let first_user = match snapshot.fields().get("members") {
            Some(QueryResultValue::Many(rows)) => rows[0].field("user_id").cloned(),
            _ => None,
        };
        assert_ne!(
            first_user,
            Some(CanonicalValue::Uuid([2; 16])),
            "a foreign-partition index row must not consume the page limit"
        );
        let cursor = QueryContinuation::checked(
            snapshot
                .continuation_binding()
                .expect("continuation binding")
                .to_owned(),
            snapshot.continuation().expect("continuation").to_vec(),
            snapshot.index_epochs().clone(),
        )
        .expect("cursor");
        let mut stale_epochs = snapshot.index_epochs().clone();
        for epoch in stale_epochs.values_mut() {
            *epoch = epoch.saturating_add(1);
        }
        let stale = QueryContinuation::checked(
            snapshot
                .continuation_binding()
                .expect("continuation binding")
                .to_owned(),
            snapshot.continuation().expect("continuation").to_vec(),
            stale_epochs,
        )
        .expect("stale cursor");
        let stale_error = ports
            .execute_query_page(&program, &parameters, Some(&stale))
            .expect_err("stale cursor refusal");
        let inverted_stale = executor
            .execute_query_page(&program, &parameters, Some(&stale))
            .expect_err("inverted stale cursor refusal");
        assert_eq!(inverted_stale, stale_error);
        capture_error("redb-stale-cursor-refusal", &inverted_stale);
        let second = ports
            .execute_query_page(&program, &parameters, Some(&cursor))
            .expect("second page");
        let inverted_second = executor
            .execute_query_page(&program, &parameters, Some(&cursor))
            .expect("inverted second page");
        assert_eq!(inverted_second, second);
        capture_snapshot("redb-named-page-2", &inverted_second);
        assert!(matches!(
            second.fields().get("members"),
            Some(QueryResultValue::Many(rows))
                if rows.len() == 1 && rows[0].field("user_id").cloned() != first_user
        ));

        let range_program = compile_query(
            &parse_query(MEMBERS_RANGE_QUERY).expect("parse range"),
            &catalog,
        )
        .expect("range program");
        let range_parameters = QueryParameters::checked(BTreeMap::from([
            ("organization_id".to_owned(), organization),
            ("project_id".to_owned(), project),
            ("lower".to_owned(), CanonicalValue::Uuid([3; 16])),
            ("upper".to_owned(), CanonicalValue::Uuid([5; 16])),
        ]))
        .expect("range parameters");
        let range_first = ports
            .execute_query_page(&range_program, &range_parameters, None)
            .expect("first range page");
        let inverted_range_first = executor
            .execute_query_page(&range_program, &range_parameters, None)
            .expect("inverted first range page");
        assert_eq!(inverted_range_first, range_first);
        capture_snapshot("redb-range-page-1", &inverted_range_first);
        assert!(matches!(
            range_first.fields().get("members"),
            Some(QueryResultValue::Many(rows))
                if rows.len() == 1
                    && rows[0].field("user_id") == Some(&CanonicalValue::Uuid([3; 16]))
        ));
        let range_cursor = QueryContinuation::checked(
            range_first
                .continuation_binding()
                .expect("range continuation binding")
                .to_owned(),
            range_first
                .continuation()
                .expect("range continuation")
                .to_vec(),
            range_first.index_epochs().clone(),
        )
        .expect("range cursor");
        let range_second = ports
            .execute_query_page(&range_program, &range_parameters, Some(&range_cursor))
            .expect("second range page");
        let inverted_range_second = executor
            .execute_query_page(&range_program, &range_parameters, Some(&range_cursor))
            .expect("inverted second range page");
        assert_eq!(inverted_range_second, range_second);
        capture_snapshot("redb-range-page-2", &inverted_range_second);
        assert!(matches!(
            range_second.fields().get("members"),
            Some(QueryResultValue::Many(rows))
                if rows.len() == 1
                    && rows[0].field("user_id") == Some(&CanonicalValue::Uuid([4; 16]))
        ));
        assert!(range_second.continuation().is_none());
    }

    // req: OQ-056, OQ-057, OQ-058, OQ-059, OQ-060
    #[test]
    fn contradictory_binary_text_interval_returns_empty_without_index_storage_work() {
        let bundle = compile_contract_source(BINARY_TEXT_INTERVAL_CONTRACT).expect("contract");
        let catalog = SymbolicCatalog::from_bundle(&bundle).expect("catalog");
        let program = compile_query(
            &parse_query(BINARY_TEXT_INTERVAL_QUERY).expect("query"),
            &catalog,
        )
        .expect("binary-text interval program");
        let parameters = QueryParameters::checked(BTreeMap::from([
            (
                "organization_id".to_owned(),
                CanonicalValue::Uuid([0x71; 16]),
            ),
            (
                "lower".to_owned(),
                CanonicalValue::string("z").expect("lower"),
            ),
            (
                "upper".to_owned(),
                CanonicalValue::string("a").expect("upper"),
            ),
        ]))
        .expect("parameters");

        let path = TestPath::new();
        let mut store = RedbStore::open(&path.0).expect("store");
        store
            .initialize_database(
                DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x70; 10])
                    .expect("database ID"),
            )
            .expect("initialize");
        let ports = RedbStore {
            shared: Arc::clone(&store.shared),
        }
        .into_contract_migration_ports()
        .expect("activate query fixture source");

        let _serial = QUERY_TABLE_OPEN_TEST_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        reset_query_table_open_counts();
        let snapshot = ports
            .execute_query(&program, &parameters)
            .expect("contradictory interval is exact empty");
        assert!(matches!(
            snapshot.fields().get("items"),
            Some(QueryResultValue::Many(rows)) if rows.is_empty()
        ));
        assert!(snapshot.continuation().is_none());
        assert_eq!(
            query_table_open_counts().indexes,
            0,
            "an empty normalized schedule must not open the secondary-index table"
        );
    }

    // req: DEP-001, OQ-039, OQ-056, OQ-060
    #[test]
    fn oversized_binary_text_endpoint_is_redacted_and_refused_before_storage() {
        let bundle = compile_contract_source(BINARY_TEXT_INTERVAL_CONTRACT).expect("contract");
        let catalog = SymbolicCatalog::from_bundle(&bundle).expect("catalog");
        let program = compile_query(
            &parse_query(BINARY_TEXT_INTERVAL_QUERY).expect("query"),
            &catalog,
        )
        .expect("binary-text interval program");
        let submitted = "private-endpoint-value";
        let parameters = QueryParameters::checked(BTreeMap::from([
            (
                "organization_id".to_owned(),
                CanonicalValue::Uuid([0x71; 16]),
            ),
            (
                "lower".to_owned(),
                CanonicalValue::string(submitted).expect("submitted endpoint"),
            ),
            (
                "upper".to_owned(),
                CanonicalValue::string("z").expect("upper"),
            ),
        ]))
        .expect("parameters");

        let path = TestPath::new();
        let mut store = RedbStore::open(&path.0).expect("store");
        store
            .initialize_database(
                DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x73; 10])
                    .expect("database ID"),
            )
            .expect("initialize");
        let ports = RedbStore {
            shared: Arc::clone(&store.shared),
        }
        .into_contract_migration_ports()
        .expect("activate query fixture source");

        let _serial = QUERY_TABLE_OPEN_TEST_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        reset_query_table_open_counts();
        let error = ports
            .execute_query(&program, &parameters)
            .expect_err("string<16> endpoint must fail before storage");
        let inverted_error = StorageQueryExecutor::new(&ports)
            .execute_query(&program, &parameters)
            .expect_err("inverted string<16> endpoint must fail before storage");
        assert_eq!(inverted_error, error);
        capture_error("redb-invalid-parameter-refusal", &inverted_error);
        assert_eq!(
            error,
            QueryExecutionError::InvalidParameter {
                parameter: "lower".to_owned()
            }
        );
        assert!(!format!("{error:?}").contains(submitted));
        assert_eq!(query_table_open_counts().indexes, 0);
        assert_eq!(query_table_open_counts().entities, 0);
    }

    // req: OQ-036, OQ-043, OQ-057, OQ-058, OQ-059
    #[test]
    fn binary_text_interval_redb_backend_matches_the_shared_cursor_truth_table() {
        let bundle = compile_contract_source(BINARY_TEXT_INTERVAL_CONTRACT).expect("contract");
        let catalog = SymbolicCatalog::from_bundle(&bundle).expect("catalog");
        let forward = compile_query(
            &parse_query(BINARY_TEXT_INTERVAL_QUERY).expect("forward query"),
            &catalog,
        )
        .expect("forward program");
        let binding = DurableKeySchemaBindingV1::new(
            bundle.lineage().clone(),
            bundle.contract_version(),
            bundle.bundle_hash(),
        );
        let (records, indexes) = binary_text_rows(&binding, &forward);

        let path = TestPath::new();
        let mut store = RedbStore::open(&path.0).expect("store");
        store
            .initialize_database(
                DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x72; 10])
                    .expect("database ID"),
            )
            .expect("initialize");
        let ports = RedbStore {
            shared: Arc::clone(&store.shared),
        }
        .into_contract_migration_ports()
        .expect("activate query fixture source");
        let write = ports.begin_write().expect("write");
        {
            let mut table = write
                .transaction()
                .expect("transaction")
                .open_table(ENTITIES)
                .expect("entities");
            for record in &records {
                let encoded = encode_entity_record_v1(record).expect("encoded entity");
                table
                    .insert(encode_entity_key(record.target().key()), encoded.as_bytes())
                    .expect("insert entity");
            }
        }
        {
            let mut table = write
                .transaction()
                .expect("transaction")
                .open_table(SECONDARY_INDEXES)
                .expect("indexes");
            for index in &indexes {
                let encoded = encode_index_entry_v2(index).expect("encoded index");
                table
                    .insert(index.key().as_bytes(), encoded.as_bytes())
                    .expect("insert index");
            }
        }
        write.commit().expect("seed commit");

        let organization = CanonicalValue::Uuid([0x71; 16]);
        let interval_parameters = QueryParameters::checked(BTreeMap::from([
            ("organization_id".to_owned(), organization.clone()),
            (
                "lower".to_owned(),
                CanonicalValue::string("ab").expect("lower"),
            ),
            (
                "upper".to_owned(),
                CanonicalValue::string("doc6").expect("upper"),
            ),
        ]))
        .expect("parameters");
        assert_eq!(
            redb_binary_text_pages(&ports, &forward, &interval_parameters),
            ["abacus", "ac", "doc-3"]
        );

        let reverse_source = BINARY_TEXT_INTERVAL_QUERY
            .replace("code asc", "code desc")
            .replace("item_id asc", "item_id desc");
        let reverse = compile_query(
            &parse_query(&reverse_source).expect("reverse query"),
            &catalog,
        )
        .expect("reverse program");
        assert_eq!(
            redb_binary_text_pages(&ports, &reverse, &interval_parameters),
            ["doc-3", "ac", "abacus"]
        );

        let complement = compile_query(
            &parse_query(BINARY_TEXT_COMPLEMENT_QUERY).expect("complement query"),
            &catalog,
        )
        .expect("complement program");
        let complement_parameters = QueryParameters::checked(BTreeMap::from([
            ("organization_id".to_owned(), organization),
            (
                "excluded".to_owned(),
                CanonicalValue::string("ac").expect("excluded"),
            ),
        ]))
        .expect("complement parameters");
        assert_eq!(
            redb_binary_text_pages(&ports, &complement, &complement_parameters),
            ["a", "ab", "abacus", "doc-3", "doc6"]
        );
    }

    #[test]
    fn covered_index_page_never_opens_or_reads_the_entity_table() {
        let bundle = compile_contract_source(CONTRACT).expect("covered contract");
        let catalog = SymbolicCatalog::from_bundle(&bundle).expect("catalog");
        let program =
            compile_query(&parse_query(BOARD_QUERY).expect("parse"), &catalog).expect("program");
        let step = &program.steps()[0];
        assert!(step.covered_result_layout().is_some());

        let organization = CanonicalValue::Uuid([1; 16]);
        let project = CanonicalValue::Uuid([2; 16]);
        let ticket = CanonicalValue::Uuid([3; 16]);
        let reporter = CanonicalValue::Uuid([4; 16]);
        let assignee = CanonicalValue::Uuid([5; 16]);
        let status_schema = bundle
            .schema()
            .enums()
            .iter()
            .find(|enumeration| enumeration.name() == "TicketStatus")
            .expect("status enum");
        let status = CanonicalValue::Enum {
            type_id: status_schema.id(),
            variant_id: status_schema
                .variants()
                .iter()
                .find(|variant| variant.name() == "Open")
                .expect("Open")
                .id(),
        };
        let entity_key = step
            .internal_entity_key_schema()
            .encode_entity(&[organization.clone(), ticket.clone()])
            .expect("entity key");
        let index_key = step
            .internal_index_key_schema()
            .expect("index schema")
            .encode_index(
                &[
                    organization.clone(),
                    project.clone(),
                    status.clone(),
                    ticket,
                ],
                entity_key,
            )
            .expect("index key");
        let access = program
            .internal_entity_access("Ticket")
            .expect("Ticket access");
        let covered_values = CanonicalRecord::new(vec![
            (
                access.internal_field_id("title").expect("title"),
                CanonicalValue::string("covered ticket").expect("title value"),
            ),
            (
                access.internal_field_id("reporter_id").expect("reporter"),
                reporter,
            ),
            (
                access.internal_field_id("assignee_id").expect("assignee"),
                assignee,
            ),
        ])
        .expect("covered values");
        let binding = DurableKeySchemaBindingV1::new(
            bundle.lineage().clone(),
            bundle.contract_version(),
            bundle.bundle_hash(),
        );
        let partition = step
            .internal_partition_key_schema()
            .encode_partition(std::slice::from_ref(&organization))
            .expect("partition");
        let index_binding = step_index_binding(&binding, step, &index_key);
        let index = StoredIndexEntryV2::new(
            index_key.clone(),
            index_binding.clone(),
            covered_values,
            partition.clone(),
        )
        .expect("covered index");

        let path = TestPath::new();
        let mut store = RedbStore::open(&path.0).expect("store");
        let database_id =
            DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x13; 10])
                .expect("database ID");
        store.initialize_database(database_id).expect("initialize");
        let ports = RedbStore {
            shared: Arc::clone(&store.shared),
        }
        .into_contract_migration_ports()
        .expect("activate query fixture source");
        let access_write = ports.begin_write().expect("write");
        {
            let mut table = access_write
                .transaction()
                .expect("transaction")
                .open_table(SECONDARY_INDEXES)
                .expect("indexes");
            let encoded = encode_index_entry_v2(&index).expect("encode index");
            table
                .insert(index.key().as_bytes(), encoded.as_bytes())
                .expect("insert index");
        }
        access_write.commit().expect("commit");

        let parameters = QueryParameters::checked(BTreeMap::from([
            ("organization_id".to_owned(), organization),
            ("project_id".to_owned(), project),
            ("status".to_owned(), status),
        ]))
        .expect("parameters");
        let _serial = QUERY_TABLE_OPEN_TEST_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        reset_query_table_open_counts();
        let snapshot = ports.execute_query(&program, &parameters).expect("query");
        let covered = snapshot
            .covered_result()
            .expect("positional result retained");
        assert_eq!(covered.result_name(), "tickets");
        assert_eq!(covered.entity(), "Ticket");
        assert_eq!(covered.rows().len(), 1);
        let title_position = covered
            .fields()
            .position(|field| field == "title")
            .expect("title position");
        assert_eq!(
            covered.rows()[0][title_position],
            CanonicalValue::string("covered ticket").expect("title")
        );
        assert_eq!(
            query_table_open_counts(),
            QueryTableOpenCounts {
                commits: 1,
                entities: 0,
                indexes: 1,
                epochs: 1,
            },
            "sealed cover execution must not open the entity table"
        );

        let missing_cover = StoredIndexEntryV2::new(
            index_key,
            index_binding,
            CanonicalRecord::new(vec![
                (
                    access.internal_field_id("title").expect("title"),
                    CanonicalValue::string("covered ticket").expect("title value"),
                ),
                (
                    access.internal_field_id("reporter_id").expect("reporter"),
                    CanonicalValue::Uuid([4; 16]),
                ),
            ])
            .expect("missing cover record"),
            partition,
        )
        .expect("structurally encodable but semantically incomplete cover");
        let access_write = ports.begin_write().expect("write corrupt cover");
        {
            let mut table = access_write
                .transaction()
                .expect("transaction")
                .open_table(SECONDARY_INDEXES)
                .expect("indexes");
            let encoded = encode_index_entry_v2(&missing_cover).expect("encode missing cover");
            table
                .insert(missing_cover.key().as_bytes(), encoded.as_bytes())
                .expect("replace index");
        }
        access_write.commit().expect("commit corrupt cover");
        reset_query_table_open_counts();
        assert_eq!(
            ports.execute_query(&program, &parameters),
            Err(QueryExecutionError::BackendIntegrity),
            "a marked plan must fail closed rather than hydrate on incomplete coverage"
        );
        assert_eq!(query_table_open_counts().entities, 0);
    }

    #[test]
    fn exact_end_page_mints_no_continuation_when_page_fills_the_range() {
        const EXACT_END_QUERY: &str = r#"
query list_members_exact(
    $organization_id: Organization.organization_id,
    $project_id: Project.project_id,
) {
    many memberships from ProjectMember
        where organization_id == $organization_id && project_id == $project_id
        order by user_id asc
        take 2
    return Found { members: memberships { user_id role } }
    outcomes Found
}
"#;
        let bundle = compile_contract_source(CONTRACT).expect("contract");
        let catalog = SymbolicCatalog::from_bundle(&bundle).expect("catalog");
        let program = compile_query(&parse_query(EXACT_END_QUERY).expect("parse"), &catalog)
            .expect("program");
        let step = &program.steps()[0];
        let organization = CanonicalValue::Uuid([1; 16]);
        let project = CanonicalValue::Uuid([2; 16]);
        let binding = DurableKeySchemaBindingV1::new(
            bundle.lineage().clone(),
            bundle.contract_version(),
            bundle.bundle_hash(),
        );
        let access = program
            .internal_entity_access("ProjectMember")
            .expect("access");
        let mut records = Vec::new();
        let mut indexes = Vec::new();
        for (ordinal, partition_ordinal) in [(2_u8, 9_u8), (3_u8, 1_u8), (4_u8, 1_u8)] {
            let user = CanonicalValue::Uuid([ordinal; 16]);
            let key = step
                .internal_entity_key_schema()
                .encode_entity(&[organization.clone(), project.clone(), user.clone()])
                .expect("entity key");
            let target = EntityTarget::new(step.internal_entity_id(), key.clone()).expect("target");
            let fields = CanonicalRecord::new(vec![
                (
                    access
                        .internal_field_id("organization_id")
                        .expect("organization"),
                    organization.clone(),
                ),
                (
                    access.internal_field_id("project_id").expect("project"),
                    project.clone(),
                ),
                (
                    access.internal_field_id("user_id").expect("user"),
                    user.clone(),
                ),
                (
                    access.internal_field_id("role").expect("role"),
                    CanonicalValue::string("member").expect("role"),
                ),
            ])
            .expect("fields");
            records.push(
                StoredEntityRecordV1::new(
                    target,
                    EntityVersion::first(),
                    bundle.contract_version(),
                    binding.clone(),
                    fields,
                )
                .expect("record"),
            );
            let index_key = step
                .internal_index_key_schema()
                .expect("index schema")
                .encode_index(&[organization.clone(), project.clone(), user], key)
                .expect("index key");
            let mut partition =
                PartitionKeyBuilder::new(AggregateTypeId::new(4).expect("aggregate"));
            partition
                .push_uuid(&[partition_ordinal; 16])
                .expect("partition component");
            let index_binding = step_index_binding(&binding, step, &index_key);
            indexes.push(
                StoredIndexEntryV2::new(
                    index_key,
                    index_binding,
                    CanonicalRecord::new(Vec::new()).expect("cover"),
                    partition.finish().expect("partition"),
                )
                .expect("index row"),
            );
        }

        let path = TestPath::new();
        let mut store = RedbStore::open(&path.0).expect("store");
        let database_id =
            DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x22; 10])
                .expect("database ID");
        store.initialize_database(database_id).expect("initialize");
        let ports = RedbStore {
            shared: Arc::clone(&store.shared),
        }
        .into_contract_migration_ports()
        .expect("activate query fixture source");
        let access_write = ports.begin_write().expect("write");
        {
            let mut table = access_write
                .transaction()
                .expect("transaction")
                .open_table(ENTITIES)
                .expect("entities");
            for record in &records {
                let encoded = encode_entity_record_v1(record).expect("encode entity");
                table
                    .insert(encode_entity_key(record.target().key()), encoded.as_bytes())
                    .expect("insert entity");
            }
        }
        {
            let mut table = access_write
                .transaction()
                .expect("transaction")
                .open_table(SECONDARY_INDEXES)
                .expect("indexes");
            for index in &indexes {
                let encoded = encode_index_entry_v2(index).expect("encode index");
                table
                    .insert(index.key().as_bytes(), encoded.as_bytes())
                    .expect("insert index");
            }
        }
        access_write.commit().expect("commit");

        let parameters = QueryParameters::checked(BTreeMap::from([
            ("organization_id".to_owned(), organization),
            ("project_id".to_owned(), project),
        ]))
        .expect("parameters");
        let _serial = QUERY_TABLE_OPEN_TEST_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let snapshot = ports.execute_query(&program, &parameters).expect("query");
        assert!(matches!(
            snapshot.fields().get("members"),
            Some(QueryResultValue::Many(rows)) if rows.len() == 2
        ));
        assert!(
            snapshot.continuation().is_none() && snapshot.continuation_binding().is_none(),
            "exact-end page must not mint a continuation"
        );
    }

    /// Lazy open of a missing ENTITIES table yields the same backend integrity
    /// classification as the pre-R3 eager path.
    // req: DEP-001
    #[test]
    fn missing_entities_table_on_point_query_is_backend_integrity() {
        use riffdb_query_executor::QueryExecutionError;

        let bundle = compile_contract_source(CONTRACT).expect("contract");
        let catalog = SymbolicCatalog::from_bundle(&bundle).expect("catalog");
        let program =
            compile_query(&parse_query(POINT_QUERY).expect("parse"), &catalog).expect("program");
        let organization = CanonicalValue::Uuid([1; 16]);
        let ticket = CanonicalValue::Uuid([2; 16]);

        let path = TestPath::new();
        let mut store = RedbStore::open(&path.0).expect("store");
        let database_id =
            DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x13; 10])
                .expect("database ID");
        store.initialize_database(database_id).expect("initialize");
        let ports = RedbStore {
            shared: Arc::clone(&store.shared),
        }
        .into_contract_migration_ports()
        .expect("activate query fixture source");
        // Drop the entities table after init so first touch fails.
        {
            // Corrupt the engine directly: the operational transaction owner
            // deliberately exposes no unreceipted table deletion capability.
            let transaction = store.shared.database.begin_write().expect("write");
            transaction.delete_table(ENTITIES).expect("delete entities");
            store.shared.commit_durable(transaction).expect("commit");
        }
        let parameters = QueryParameters::checked(BTreeMap::from([
            ("organization_id".to_owned(), organization),
            ("ticket_id".to_owned(), ticket),
        ]))
        .expect("parameters");
        let _serial = QUERY_TABLE_OPEN_TEST_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let error = ports
            .execute_query(&program, &parameters)
            .expect_err("missing entities must fail");
        let inverted_error = StorageQueryExecutor::new(&ports)
            .execute_query(&program, &parameters)
            .expect_err("inverted missing entities must fail");
        assert_eq!(inverted_error, error);
        capture_error("redb-backend-integrity-refusal", &inverted_error);
        assert_eq!(
            error,
            QueryExecutionError::BackendIntegrity,
            "lazy first-touch of a missing ENTITIES table must keep the pre-R3 integrity taxonomy"
        );
    }

    fn capture_snapshot(name: &str, snapshot: &QueryOwnedSnapshot) {
        let Some(root) = std::env::var_os("RIFFDB_WP754_FIXTURE_OUTPUT") else {
            return;
        };
        let path = std::path::PathBuf::from(root).join(format!("{name}.bin"));
        std::fs::create_dir_all(path.parent().expect("fixture parent")).expect("fixture directory");
        std::fs::write(
            path,
            riffdb_query_executor::encode_query_snapshot_fixture_v1(name, snapshot),
        )
        .expect("write fixture");
    }

    fn capture_error(name: &str, error: &QueryExecutionError) {
        let Some(root) = std::env::var_os("RIFFDB_WP754_FIXTURE_OUTPUT") else {
            return;
        };
        let path = std::path::PathBuf::from(root).join(format!("{name}.bin"));
        std::fs::create_dir_all(path.parent().expect("fixture parent")).expect("fixture directory");
        std::fs::write(
            path,
            riffdb_query_executor::encode_query_error_fixture_v1(name, error),
        )
        .expect("write fixture");
    }

    // req: OQ-041, OQ-043
    #[test]
    fn dependent_point_batch_preserves_position_and_missing_semantics() {
        use riffdb_query_executor::{BoundPredicate, QueryReadView};
        use riffdb_query_ir::{QueryAccessKind, QueryPredicateOperator};

        let bundle = compile_contract_source(CONTRACT).expect("contract");
        let catalog = SymbolicCatalog::from_bundle(&bundle).expect("catalog");
        let program = compile_query(
            &parse_query(include_str!(
                "../../../queries/ticketdesk/ticket_page.riffq"
            ))
            .expect("parse"),
            &catalog,
        )
        .expect("program");
        let step = program
            .steps()
            .iter()
            .find(|step| matches!(step.access(), QueryAccessKind::DependentPointBatch { .. }))
            .expect("labels dependent batch step");
        assert!(step.cursor_parameter().is_none());
        let QueryAccessKind::DependentPointBatch { key_fields, .. } = step.access() else {
            unreachable!();
        };
        let organization = CanonicalValue::Uuid([1; 16]);
        let binding = DurableKeySchemaBindingV1::new(
            bundle.lineage().clone(),
            bundle.contract_version(),
            bundle.bundle_hash(),
        );
        let access = program
            .internal_entity_access("Label")
            .expect("Label access");
        let label_record = |ordinal: u8| {
            let label = CanonicalValue::Uuid([ordinal; 16]);
            let key = step
                .internal_entity_key_schema()
                .encode_entity(&[organization.clone(), label.clone()])
                .expect("label key");
            StoredEntityRecordV1::new(
                EntityTarget::new(step.internal_entity_id(), key).expect("label target"),
                EntityVersion::first(),
                bundle.contract_version(),
                binding.clone(),
                CanonicalRecord::new(vec![
                    (
                        access
                            .internal_field_id("organization_id")
                            .expect("organization field"),
                        organization.clone(),
                    ),
                    (
                        access.internal_field_id("label_id").expect("label field"),
                        label,
                    ),
                    (
                        access.internal_field_id("name").expect("name field"),
                        CanonicalValue::string(format!("label-{ordinal}")).expect("label name"),
                    ),
                ])
                .expect("label fields"),
            )
            .expect("label record")
        };

        let path = TestPath::new();
        let mut store = RedbStore::open(&path.0).expect("store");
        let database_id =
            DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x63; 10])
                .expect("database ID");
        store.initialize_database(database_id).expect("initialize");
        let ports = RedbStore {
            shared: Arc::clone(&store.shared),
        }
        .into_contract_migration_ports()
        .expect("activate query fixture source");
        let write = ports.begin_write().expect("write");
        {
            let mut table = write
                .transaction()
                .expect("transaction")
                .open_table(ENTITIES)
                .expect("entities");
            for record in [label_record(1), label_record(2)] {
                let encoded = encode_entity_record_v1(&record).expect("encoded entity");
                table
                    .insert(encode_entity_key(record.target().key()), encoded.as_bytes())
                    .expect("insert entity");
            }
        }
        write.commit().expect("seed commit");

        let predicates = |ordinal: u8| {
            key_fields
                .iter()
                .map(|field| {
                    BoundPredicate::new(
                        field.clone(),
                        QueryPredicateOperator::Equal,
                        if field == "organization_id" {
                            organization.clone()
                        } else {
                            CanonicalValue::Uuid([ordinal; 16])
                        },
                    )
                })
                .collect::<Vec<_>>()
        };
        let parameters = QueryParameters::checked(BTreeMap::from([(
            "organization_id".to_owned(),
            organization.clone(),
        )]))
        .expect("parameters");
        let _table_open_serial = QUERY_TABLE_OPEN_TEST_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let transaction = ports.begin_composite_read().expect("read snapshot");
        let mut view = RedbQueryView::new(&transaction, 0, &program, &parameters, None);
        let observed = view
            .dependent_point_batch(step, &[predicates(2), predicates(1), predicates(3)], None)
            .expect("batch");
        assert_eq!(observed.len(), 3);
        assert_eq!(
            observed[0].as_ref().and_then(|row| row.field("label_id")),
            Some(&CanonicalValue::Uuid([2; 16]))
        );
        assert_eq!(
            observed[1].as_ref().and_then(|row| row.field("label_id")),
            Some(&CanonicalValue::Uuid([1; 16]))
        );
        assert!(observed[2].is_none());
    }

    // req: QRY-001, QRY-002
    #[test]
    fn runtime_byte_budgeted_pagination_stops_at_4_mib_and_resumes_on_redb() {
        const WIDE_CONTRACT: &str = r#"
contract WideTraces version 1 {
  entity TraceSpan {
    key (trace_id: string<64>, span_id: string<64>)
    field start_time_ns: i64
    field packed_span_json: string<1048576>
    index by_start_time (trace_id, start_time_ns, span_id)
  }
  aggregate TraceSpans {
    root TraceSpan
    partition_by trace_id
    conflict_key (trace_id, span_id)
  }
}
"#;
        const WIDE_QUERY: &str = r#"
query ListTraceSpans(
    $trace_id: TraceSpan.trace_id,
    $limit: Limit<100> = 100,
    $after: Cursor?
) {
    many spans from TraceSpan
        where trace_id == $trace_id
        order by start_time_ns asc, span_id asc
        take $limit after $after
        else SnapshotExpired
    return Found { spans: spans { trace_id span_id start_time_ns packed_span_json } }
    outcomes Found | SnapshotExpired
}
"#;
        let bundle = compile_contract_source(WIDE_CONTRACT).expect("wide contract");
        let catalog = SymbolicCatalog::from_bundle(&bundle).expect("catalog");
        let program =
            compile_query(&parse_query(WIDE_QUERY).expect("parse"), &catalog).expect("program");
        let step = &program.steps()[0];
        let trace_id = CanonicalValue::string("tr-1").expect("trace_id");
        let binding = DurableKeySchemaBindingV1::new(
            bundle.lineage().clone(),
            bundle.contract_version(),
            bundle.bundle_hash(),
        );
        let access = program
            .internal_entity_access("TraceSpan")
            .expect("TraceSpan access");
        let mut records = Vec::new();
        let mut indexes = Vec::new();
        for (idx, payload_len) in [
            (1_i64, 900_000_usize),
            (2, 900_000),
            (3, 900_000),
            (4, 900_000),
            (5, 900_000),
            (6, 2_048),
        ] {
            let span_id = CanonicalValue::string(format!("sp-{idx}")).expect("span_id");
            let start_time = CanonicalValue::I64(idx * 10);
            let payload = CanonicalValue::string("x".repeat(payload_len)).expect("payload");
            let key = step
                .internal_entity_key_schema()
                .encode_entity(&[trace_id.clone(), span_id.clone()])
                .expect("entity key");
            let target = EntityTarget::new(step.internal_entity_id(), key.clone()).expect("target");
            let fields = CanonicalRecord::new(vec![
                (
                    access.internal_field_id("trace_id").expect("trace_id"),
                    trace_id.clone(),
                ),
                (
                    access.internal_field_id("span_id").expect("span_id"),
                    span_id.clone(),
                ),
                (
                    access
                        .internal_field_id("start_time_ns")
                        .expect("start_time_ns"),
                    start_time.clone(),
                ),
                (
                    access
                        .internal_field_id("packed_span_json")
                        .expect("packed_span_json"),
                    payload,
                ),
            ])
            .expect("fields");
            records.push(
                StoredEntityRecordV1::new(
                    target,
                    EntityVersion::first(),
                    bundle.contract_version(),
                    binding.clone(),
                    fields,
                )
                .expect("record"),
            );
            let index_key = step
                .internal_index_key_schema()
                .expect("index schema")
                .encode_index(&[trace_id.clone(), start_time, span_id], key)
                .expect("index key");
            let mut partition =
                PartitionKeyBuilder::new(AggregateTypeId::new(1).expect("aggregate"));
            partition.push_str("tr-1").expect("partition string");
            let index_binding = step_index_binding(&binding, step, &index_key);
            indexes.push(
                StoredIndexEntryV2::new(
                    index_key,
                    index_binding,
                    CanonicalRecord::new(Vec::new()).expect("cover"),
                    partition.finish().expect("partition"),
                )
                .expect("index row"),
            );
        }

        let path = TestPath::new();
        let mut store = RedbStore::open(&path.0).expect("store");
        let database_id =
            DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x77; 10])
                .expect("database ID");
        store.initialize_database(database_id).expect("initialize");
        let ports = RedbStore {
            shared: Arc::clone(&store.shared),
        }
        .into_contract_migration_ports()
        .expect("activate query fixture source");
        let write = ports.begin_write().expect("write");
        {
            let mut table = write
                .transaction()
                .expect("transaction")
                .open_table(ENTITIES)
                .expect("entities");
            for record in &records {
                let encoded = encode_entity_record_v1(record).expect("encode entity");
                table
                    .insert(encode_entity_key(record.target().key()), encoded.as_bytes())
                    .expect("insert entity");
            }
        }
        {
            let mut table = write
                .transaction()
                .expect("transaction")
                .open_table(SECONDARY_INDEXES)
                .expect("indexes");
            for index in &indexes {
                let encoded = encode_index_entry_v2(index).expect("encode index");
                table
                    .insert(index.key().as_bytes(), encoded.as_bytes())
                    .expect("insert index");
            }
        }
        write.commit().expect("commit");

        let parameters = QueryParameters::checked(BTreeMap::from([
            ("trace_id".to_owned(), trace_id),
            ("limit".to_owned(), CanonicalValue::U64(100)),
        ]))
        .expect("parameters");
        let _serial = QUERY_TABLE_OPEN_TEST_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let page1 = ports.execute_query(&program, &parameters).expect("page 1");
        let Some(QueryResultValue::Many(spans1)) = page1.fields().get("spans") else {
            panic!("spans page 1");
        };
        assert_eq!(spans1.len(), 2);
        assert!(page1.continuation().is_some());

        let continuation1 = QueryContinuation::checked(
            page1
                .continuation_binding()
                .expect("continuation binding")
                .to_owned(),
            page1.continuation().expect("continuation bytes").to_vec(),
            page1.index_epochs().clone(),
        )
        .expect("continuation 1");
        let page2 = ports
            .execute_query_page(&program, &parameters, Some(&continuation1))
            .expect("page 2");
        let Some(QueryResultValue::Many(spans2)) = page2.fields().get("spans") else {
            panic!("spans page 2");
        };
        assert_eq!(spans2.len(), 2);
        assert!(page2.continuation().is_some());

        let continuation2 = QueryContinuation::checked(
            page2
                .continuation_binding()
                .expect("continuation binding")
                .to_owned(),
            page2.continuation().expect("continuation bytes").to_vec(),
            page2.index_epochs().clone(),
        )
        .expect("continuation 2");
        let page3 = ports
            .execute_query_page(&program, &parameters, Some(&continuation2))
            .expect("page 3");
        let Some(QueryResultValue::Many(spans3)) = page3.fields().get("spans") else {
            panic!("spans page 3");
        };
        assert_eq!(spans3.len(), 2);
        assert!(page3.continuation().is_none());
    }
}
