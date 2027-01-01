//! Shared vector evidence, freshness, policy and nearest-query semantics.
use super::*;

pub(super) fn execute(
    request: VectorProjectionRequest,
    observation: ColumnarObservation,
    storage: &(impl AuthoritativePointReader + ?Sized),
    executor: &(impl riffdb_query_executor::QueryExecutionPort + ?Sized),
    cache: Option<(
        &riffdb_columnar::NearestGraphCache,
        riffdb_types::ProjectionGeneration,
    )>,
) -> Result<VectorProjectionResult, VectorProjectionPortError> {
    match observation.lifecycle() {
        Some(ColumnarLifecycle::Building) => return Err(VectorProjectionPortError::Building),
        Some(ColumnarLifecycle::Rebuilding { .. }) => {
            return Err(VectorProjectionPortError::Rebuilding);
        }
        Some(ColumnarLifecycle::Degraded { .. }) => {
            return Err(VectorProjectionPortError::Degraded);
        }
        Some(ColumnarLifecycle::Invalid { .. }) => {
            return Err(VectorProjectionPortError::Integrity);
        }
        Some(ColumnarLifecycle::Ready) | None => {}
    }
    if !observation.has_published()
        || observation.definition().entity_type_id() != request.entity()
        || !observation
            .definition()
            .projected_fields()
            .contains(&request.field())
    {
        return Err(VectorProjectionPortError::Integrity);
    }
    let FrontierPosition::AppliedThrough(epoch) = observation.published_frontier().position()
    else {
        return Err(VectorProjectionPortError::Building);
    };
    if request
        .minimum_epoch()
        .is_some_and(|minimum| epoch < minimum)
    {
        return Err(VectorProjectionPortError::FreshnessUnsatisfied);
    }
    let observed_lag_commits = match observation.head().position() {
        FrontierPosition::AppliedThrough(head) => {
            if head < epoch {
                return Err(VectorProjectionPortError::Integrity);
            }
            head.get().saturating_sub(epoch.get())
        }
        FrontierPosition::BeforeFirst if request.max_lag_commits().is_some() => {
            return Err(VectorProjectionPortError::FreshnessUnsatisfied);
        }
        FrontierPosition::BeforeFirst => 0,
    };
    let observed_lag_ms = if request.max_lag_ms().is_some() {
        let FrontierPosition::AppliedThrough(head) = observation.head().position() else {
            return Err(VectorProjectionPortError::FreshnessUnsatisfied);
        };
        trusted_commit_lag_ms(storage, epoch, head)?
    } else {
        0
    };
    let candidate_ceiling =
        production_vector_candidate_ceiling(observation.definition(), request.field());
    let page_limit = std::num::NonZeroU16::new(500).expect("fixed inspection bound is nonzero");
    let target = riffdb_query_executor::VectorInspectionTargetV1::new(
        request.lineage().clone(),
        request.partition().clone(),
        request.entity(),
        request.field(),
        None,
        page_limit,
    );
    let evidence_pages =
        riffdb_query_executor::QueryExecutionPort::inspect_vector_evidence_bounded(
            executor,
            &target,
            candidate_ceiling,
            request.row_policy().as_ref(),
        )
        .map_err(map_vector_execution_error)?;

    // Fast path for unprotected warm queries: if every returned evidence page
    // carries no row-policy proof and matches an already-validated immutable
    // `(page_slice_ptrs, epoch, current_model, candidate_ceiling)` entry pinned
    // by its `Arc<[VectorInspectionCandidateV1]>` handles, reuse the sorted
    // `Arc<[EntityKey]>` without re-scanning or cloning 2,000 keys per query.
    let unprotected_fast_hit = if !request.row_policy().protects(request.entity())
        && !evidence_pages.is_empty()
        && evidence_pages.iter().all(|page| page.admission().is_none())
    {
        lookup_prepared_unprotected_admission(
            &evidence_pages,
            epoch,
            request.current_model(),
            candidate_ceiling,
        )
    } else {
        None
    };

    let mut retained_evidences = Vec::new();
    let (current, total_stale_entities, evidence_head, reached_exact_end, saw_policy_admission) =
        if let Some((prepared, live_frontier)) = unprotected_fast_hit {
            (
                Arc::clone(&prepared.current),
                prepared.total_stale_entities,
                live_frontier,
                prepared.reached_exact_end,
                false,
            )
        } else {
            let mut evidence_frontier: Option<CommitSequence> = None;
            let mut observed_stale_entities: Option<u64> = None;
            let total_expected = evidence_pages
                .iter()
                .map(|page| page.candidates().len())
                .sum::<usize>();
            let strictly_ascending = {
                let mut prev: Option<&EntityKey> = None;
                let mut ascending = true;
                'check: for evidence in &evidence_pages {
                    for candidate in evidence.candidates() {
                        let key = candidate.entity_key();
                        if prev.is_some_and(|p| key <= p) {
                            ascending = false;
                            break 'check;
                        }
                        prev = Some(key);
                    }
                }
                ascending
            };
            let mut all_candidates_count: usize = 0;
            let mut all_candidates_dedup = (!strictly_ascending).then(BTreeSet::new);
            let mut current: Vec<EntityKey> = Vec::with_capacity(total_expected);
            let mut current_sorted = strictly_ascending;
            // Under row policy the freshness gate counts only admitted stale rows:
            // a hidden row must not refuse or shape the caller's read (RAP-007).
            let mut admitted_stale = BTreeSet::new();
            let mut saw_policy_admission = false;
            let mut reached_exact_end = false;
            let mut page_pins = Vec::with_capacity(evidence_pages.len());

            for evidence in evidence_pages {
                let Some(page_frontier) = evidence.frontier() else {
                    return Err(VectorProjectionPortError::FreshnessUnsatisfied);
                };
                if let Some(expected) = evidence_frontier {
                    if page_frontier != expected {
                        return Err(VectorProjectionPortError::FreshnessUnsatisfied);
                    }
                } else {
                    evidence_frontier = Some(page_frontier);
                }
                // `evidence.stale_entities()` is the partition-wide stale count from the
                // single snapshot; record it once instead of multiplying by page count (F-153).
                if let Some(expected_stale) = observed_stale_entities {
                    if evidence.stale_entities() != expected_stale {
                        return Err(VectorProjectionPortError::FreshnessUnsatisfied);
                    }
                } else {
                    observed_stale_entities = Some(evidence.stale_entities());
                }
                let has_admission = evidence.admission().is_some();
                if !has_admission {
                    page_pins.push(Arc::clone(evidence.candidates_shared()));
                }
                let mut page_keys = has_admission.then(BTreeSet::new);
                for candidate in evidence.candidates() {
                    let key = candidate.entity_key();
                    if let Some(keys) = page_keys.as_mut() {
                        keys.insert(key.clone());
                    }
                    if let Some(dedup) = all_candidates_dedup.as_mut() {
                        dedup.insert(key.clone());
                    } else {
                        all_candidates_count = all_candidates_count.saturating_add(1);
                    }
                    // One frontier (ADR-0412 decision 2): the candidate is ranked with
                    // its vector at the published epoch, so it is admitted only when
                    // the current embedding write checked here at the head is the one
                    // that epoch reflects. A write after the epoch leaves it out of
                    // this answer rather than ranking an unchecked vector.
                    if candidate
                        .embedding_write()
                        .is_some_and(|(written, metadata)| {
                            *written <= epoch && metadata == request.current_model()
                        })
                    {
                        if current_sorted
                            && current
                                .last()
                                .is_some_and(|last| key.as_bytes() <= last.as_bytes())
                        {
                            current_sorted = false;
                        }
                        current.push(key.clone());
                    }
                }
                if let Some(admission) = evidence.admission() {
                    let page_keys = page_keys
                        .as_ref()
                        .expect("populated when admission is some");
                    if !admission.covers(request.entity(), page_keys) {
                        return Err(VectorProjectionPortError::Integrity);
                    }
                    admitted_stale.extend(
                        evidence
                            .candidates()
                            .iter()
                            .filter(|candidate| {
                                admission.admits(candidate.entity_key()) && source_stale(candidate)
                            })
                            .map(|candidate| candidate.entity_key().clone()),
                    );
                    saw_policy_admission = true;
                } else if saw_policy_admission || request.row_policy().protects(request.entity()) {
                    return Err(VectorProjectionPortError::Integrity);
                }
                let exact_end = evidence.exact_end();
                if saw_policy_admission {
                    retained_evidences.push(evidence);
                }
                // A size bound, not a freshness condition (ADR-0412 decision 4): it is
                // refused at once and never retried by the freshness wait.
                let total_distinct_candidates = all_candidates_dedup
                    .as_ref()
                    .map_or(all_candidates_count, BTreeSet::len);
                if total_distinct_candidates > candidate_ceiling {
                    return Err(VectorProjectionPortError::Unavailable);
                }
                if exact_end {
                    reached_exact_end = true;
                    break;
                }
            }
            if !current_sorted {
                current.sort_unstable_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
                current.dedup();
            }

            // The partition-wide count includes rows the caller cannot see, so it
            // gates only a read with whole-partition authority.
            let total_stale_entities = if saw_policy_admission {
                u64::try_from(admitted_stale.len())
                    .map_err(|_| VectorProjectionPortError::Integrity)?
            } else {
                observed_stale_entities.unwrap_or(0)
            };

            let Some(evidence_head) = evidence_frontier else {
                return Err(VectorProjectionPortError::FreshnessUnsatisfied);
            };
            let current = Arc::new(current);
            if !saw_policy_admission
                && !request.row_policy().protects(request.entity())
                && reached_exact_end
                && !page_pins.is_empty()
            {
                insert_prepared_unprotected_admission(PreparedUnprotectedAdmission {
                    page_pins,
                    epoch,
                    current_model: request.current_model().clone(),
                    candidate_ceiling,
                    total_stale_entities,
                    reached_exact_end,
                    current: Arc::clone(&current),
                });
            }
            (
                current,
                total_stale_entities,
                evidence_head,
                reached_exact_end,
                saw_policy_admission,
            )
        };
    if evidence_head < epoch {
        return Err(VectorProjectionPortError::Integrity);
    }
    let effective_lag_commits =
        observed_lag_commits.max(evidence_head.get().saturating_sub(epoch.get()));
    let effective_lag_ms = if request.max_lag_ms().is_some() {
        observed_lag_ms.max(trusted_commit_lag_ms(storage, epoch, evidence_head)?)
    } else {
        0
    };
    let staleness = riffdb_columnar::VectorStalenessThresholdsV1 {
        stale_entity_threshold: request.stale_entity_threshold(),
        max_lag_commits: request.max_lag_commits(),
        max_lag_ms: request.max_lag_ms(),
    };
    // The evidence stopped at its page bound before the partition ended: the
    // partition exceeds what one read may admit (ADR-0412 decision 4).
    if !reached_exact_end {
        return Err(VectorProjectionPortError::Unavailable);
    }
    // Each class serves on its own condition (ADR-0412 decision 1): the token or
    // captured admission head was checked against the epoch above, a bounded
    // read checks its lag here, and no class requires the epoch to equal the
    // head at which the evidence was read.
    if !staleness.is_satisfied(
        total_stale_entities,
        effective_lag_commits,
        effective_lag_ms,
    ) {
        return Err(VectorProjectionPortError::FreshnessUnsatisfied);
    }
    let policy_pages = retained_evidences
        .iter()
        .filter_map(|evidence| evidence.admission())
        .collect::<Vec<_>>();
    let mut admission = ProductionVectorAdmission {
        entity: request.entity(),
        key_schema: observation.definition().primary_key_schema(),
        current,
        cursor: 0,
        policy_pages: saw_policy_admission.then_some(policy_pages.as_slice()),
    };
    let nearest_request = NearestQueryRequest {
        org_scope: request.partition_value().clone(),
        vector_field: request.field(),
        query_vector: request.query_vector().clone(),
        k: request.k(),
        metric: request.metric(),
        predicates: request.predicates().to_vec(),
        budget: QueryBudget {
            max_scanned_rows: candidate_ceiling,
            max_group_cardinality: 1,
        },
    };
    let context =
        cache.and_then(|(_, generation)| graph_context(&request, &observation, generation));
    let nearest = riffdb_columnar::nearest_query_snapshot_with_cache(
        observation.definition(),
        observation.snapshot(),
        &nearest_request,
        &mut admission,
        cache
            .zip(context.as_deref())
            .map(|((cache, _), context)| (cache, context)),
    )
    .map_err(map_vector_nearest_error)?;
    Ok(VectorProjectionResult::new(
        nearest,
        observation.published_frontier().clone(),
        observation.head().clone(),
    ))
}

/// Bounded cache of validated, unprotected current-model entity key sets pinned
/// to the exact immutable `Arc<[VectorInspectionCandidateV1]>` pages returned
/// by `inspect_vector_evidence_bounded`. Because the cache retains `Arc` pins
/// to every candidate page slice, a pointer match guarantees identical evidence.
const MAX_PREPARED_UNPROTECTED_ADMISSIONS: usize = 32;

struct PreparedUnprotectedAdmission {
    page_pins: Vec<Arc<[riffdb_query_executor::VectorInspectionCandidateV1]>>,
    epoch: CommitSequence,
    current_model: riffdb_types::EmbeddingMetadata,
    candidate_ceiling: usize,
    total_stale_entities: u64,
    reached_exact_end: bool,
    current: Arc<Vec<EntityKey>>,
}

impl PreparedUnprotectedAdmission {
    fn matches_and_frontier(
        &self,
        evidence_pages: &[riffdb_query_executor::VectorInspectionSnapshotV1],
        epoch: CommitSequence,
        current_model: &riffdb_types::EmbeddingMetadata,
        candidate_ceiling: usize,
    ) -> Option<CommitSequence> {
        if self.epoch != epoch
            || self.candidate_ceiling != candidate_ceiling
            || &self.current_model != current_model
            || self.page_pins.len() != evidence_pages.len()
        {
            return None;
        }
        let live_frontier = evidence_pages.first()?.frontier()?;
        for (pin, page) in self.page_pins.iter().zip(evidence_pages.iter()) {
            if !Arc::ptr_eq(pin, page.candidates_shared())
                || page.frontier() != Some(live_frontier)
                || page.stale_entities() != self.total_stale_entities
            {
                return None;
            }
        }
        Some(live_frontier)
    }
}

static SHARED_PREPARED_UNPROTECTED_ADMISSIONS: std::sync::OnceLock<
    std::sync::RwLock<Vec<Arc<PreparedUnprotectedAdmission>>>,
> = std::sync::OnceLock::new();

fn shared_prepared_unprotected_admissions()
-> &'static std::sync::RwLock<Vec<Arc<PreparedUnprotectedAdmission>>> {
    SHARED_PREPARED_UNPROTECTED_ADMISSIONS.get_or_init(|| {
        std::sync::RwLock::new(Vec::with_capacity(MAX_PREPARED_UNPROTECTED_ADMISSIONS))
    })
}

std::thread_local! {
    static LOCAL_PREPARED_UNPROTECTED_ADMISSIONS: std::cell::RefCell<
        Vec<Arc<PreparedUnprotectedAdmission>>,
    > = const { std::cell::RefCell::new(Vec::new()) };
}

fn lookup_prepared_unprotected_admission(
    evidence_pages: &[riffdb_query_executor::VectorInspectionSnapshotV1],
    epoch: CommitSequence,
    current_model: &riffdb_types::EmbeddingMetadata,
    candidate_ceiling: usize,
) -> Option<(Arc<PreparedUnprotectedAdmission>, CommitSequence)> {
    if let Some(hit) = LOCAL_PREPARED_UNPROTECTED_ADMISSIONS.with(|cell| {
        let guard = cell.try_borrow().ok()?;
        guard.iter().rev().find_map(|entry| {
            entry
                .matches_and_frontier(evidence_pages, epoch, current_model, candidate_ceiling)
                .map(|frontier| (Arc::clone(entry), frontier))
        })
    }) {
        return Some(hit);
    }
    let shared_hit = shared_prepared_unprotected_admissions()
        .read()
        .ok()
        .and_then(|guard| {
            guard.iter().rev().find_map(|entry| {
                entry
                    .matches_and_frontier(evidence_pages, epoch, current_model, candidate_ceiling)
                    .map(|frontier| (Arc::clone(entry), frontier))
            })
        });
    if let Some((ref hit, _)) = shared_hit {
        LOCAL_PREPARED_UNPROTECTED_ADMISSIONS.with(|cell| {
            if let Ok(mut guard) = cell.try_borrow_mut() {
                if guard.len() >= MAX_PREPARED_UNPROTECTED_ADMISSIONS {
                    guard.remove(0);
                }
                guard.push(Arc::clone(hit));
            }
        });
    }
    shared_hit
}

fn insert_prepared_unprotected_admission(entry: PreparedUnprotectedAdmission) {
    let entry = Arc::new(entry);
    if let Ok(mut guard) = shared_prepared_unprotected_admissions().write() {
        if guard.len() >= MAX_PREPARED_UNPROTECTED_ADMISSIONS {
            guard.remove(0);
        }
        guard.push(Arc::clone(&entry));
    }
    LOCAL_PREPARED_UNPROTECTED_ADMISSIONS.with(|cell| {
        if let Ok(mut guard) = cell.try_borrow_mut() {
            if guard.len() >= MAX_PREPARED_UNPROTECTED_ADMISSIONS {
                guard.remove(0);
            }
            guard.push(entry);
        }
    });
}

/// Whether a candidate's declared source fields were written after its
/// embedding, or exist without one: the authoritative stale classification
/// (`VectorEvidenceClassificationV1`) applied to one admitted row.
fn source_stale(candidate: &riffdb_query_executor::VectorInspectionCandidateV1) -> bool {
    candidate.newest_source_write().is_some_and(|source| {
        candidate
            .embedding_write()
            .is_none_or(|(embedding, _)| source > *embedding)
    })
}

/// Rows one organization may merge before a production vector query refuses,
/// for a field that declares no approximate tier.
///
/// A field with no ANN declaration has asked for exact search and nothing else,
/// so this bound is the server's own and is deliberately small.
const UNDECLARED_VECTOR_CANDIDATE_CEILING: usize = 500;

/// Rows one organization may merge before a production vector query refuses.
///
/// A declared ANN tier engages only *above* the contract's `row_threshold`, and
/// the merge happens before that test, so a ceiling below the declared
/// threshold would refuse the query first and the declared tier could never run
/// (ADR-0255). A field that declares one is therefore served up to
/// `MAX_VECTOR_ANN_THRESHOLD_ROWS_PER_ORG`, which is the per-organization row
/// count the declaration's own bound is expressed in: the contract author chose
/// to be measured against it.
fn production_vector_candidate_ceiling(
    definition: &riffdb_columnar::RegisteredDefinition,
    field: FieldId,
) -> usize {
    if definition.vector_ann_config(field).is_some() {
        riffdb_contract_ir::MAX_VECTOR_ANN_THRESHOLD_ROWS_PER_ORG as usize
    } else {
        UNDECLARED_VECTOR_CANDIDATE_CEILING
    }
}

fn trusted_commit_lag_ms(
    storage: &(impl AuthoritativePointReader + ?Sized),
    frontier: CommitSequence,
    head: CommitSequence,
) -> Result<u64, VectorProjectionPortError> {
    if head < frontier {
        return Err(VectorProjectionPortError::Integrity);
    }
    if head == frontier {
        return Ok(0);
    }
    let frontier_time = AuthoritativePointReader::read_commit(storage, frontier)
        .map_err(|_| VectorProjectionPortError::Unavailable)?
        .ok_or(VectorProjectionPortError::Integrity)?
        .logical_time()
        .timestamp();
    let head_time = AuthoritativePointReader::read_commit(storage, head)
        .map_err(|_| VectorProjectionPortError::Unavailable)?
        .ok_or(VectorProjectionPortError::Integrity)?
        .logical_time()
        .timestamp();
    if head_time < frontier_time {
        return Err(VectorProjectionPortError::Integrity);
    }
    trusted_timestamp_lag_ms(frontier_time, head_time)
}

// Generation-local cache ownership additionally binds the exact provider/source.
// This is an ephemeral equality key, never a persisted encoding or hash proof.
fn graph_context(
    request: &VectorProjectionRequest,
    observation: &ColumnarObservation,
    generation: riffdb_types::ProjectionGeneration,
) -> Option<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut append = |value: &[u8]| -> Option<()> {
        if bytes.len().checked_add(value.len())?.checked_add(8)? > 64 * 1024 {
            return None;
        }
        bytes.extend_from_slice(&(value.len() as u64).to_be_bytes());
        bytes.extend_from_slice(value);
        Some(())
    };
    append(request.source_name().as_bytes())?;
    append(request.lineage().as_str().as_bytes())?;
    append(request.partition().as_bytes())?;
    append(&generation.get().to_be_bytes())?;
    append(
        &observation
            .published_frontier()
            .history_incarnation()
            .to_be_bytes(),
    )?;
    let FrontierPosition::AppliedThrough(frontier) = observation.published_frontier().position()
    else {
        return None;
    };
    append(&frontier.to_be_bytes())?;
    append(observation.definition().fingerprint().as_bytes())?;
    append(request.current_model().model_identity().as_bytes())?;
    append(request.current_model().model_version().as_bytes())?;
    if request.row_policy().protects(request.entity()) {
        append(
            &request
                .row_policy()
                .internal_vector_cache_identity(request.entity())?,
        )?;
    } else {
        append(&[])?;
    }
    Some(bytes)
}

#[cfg(test)]
mod ceiling_tests {
    use super::*;
    use riffdb_columnar::ColumnarProjectionDefinition;
    use riffdb_contract_compiler::compile_contract_source;

    const DECLARED: &str = r#"
contract AnnDocs version 1 {
  entity Document {
    key (org_id: uuid, doc_id: uuid)
    field title: string<64>
    vector_field embedding(12, cosine, (title), staleness_slo 60, ann_threshold 4096, recall_target_bps 9500)
  }
  aggregate Documents {
    root Document
    partition_by org_id
    conflict_key (org_id, doc_id)
  }
}
"#;

    const UNDECLARED: &str = r#"
contract AnnDocs version 1 {
  entity Document {
    key (org_id: uuid, doc_id: uuid)
    field title: string<64>
    vector_field embedding(12, cosine, (title), staleness_slo 60)
  }
  aggregate Documents {
    root Document
    partition_by org_id
    conflict_key (org_id, doc_id)
  }
}
"#;

    fn definition(source: &str) -> (riffdb_columnar::RegisteredDefinition, FieldId) {
        let bundle = compile_contract_source(source).expect("contract compiles");
        let field = |name: &str| {
            bundle.schema().entities()[0]
                .record()
                .fields()
                .iter()
                .find(|candidate| candidate.name() == name)
                .expect("field")
                .id()
        };
        let embedding = field("embedding");
        let registered = riffdb_columnar::RegisteredDefinition::register(
            ColumnarProjectionDefinition {
                name: "document_vectors".into(),
                entity_name: "Document".into(),
                projected_fields: vec![field("title"), embedding],
                org_scope_field: field("org_id"),
            },
            &bundle,
        )
        .expect("register");
        (registered, embedding)
    }

    /// A declared approximate tier engages only *above* the contract's
    /// `ann_threshold`, and the merge that feeds it happens first. A ceiling
    /// below the declared threshold refuses the query before the tier can run,
    /// which is what made a declaration of 500 or more inert (ADR-0255).
    // req: VEC-010
    #[test]
    fn a_declared_approximate_tier_is_served_up_to_its_declarable_bound() {
        let (registered, field) = definition(DECLARED);
        let ceiling = production_vector_candidate_ceiling(&registered, field);
        let declared = registered
            .vector_ann_config(field)
            .expect("the contract declares an approximate tier")
            .row_threshold() as usize;
        assert!(
            ceiling > declared,
            "a declared threshold of {declared} must be reachable, not refused first"
        );
        assert_eq!(
            ceiling,
            riffdb_contract_ir::MAX_VECTOR_ANN_THRESHOLD_ROWS_PER_ORG as usize,
            "the bound is the per-organization row count the declaration is expressed in"
        );
    }

    /// A field that declares no approximate tier asked for exact search and
    /// nothing else, so the server keeps its own smaller bound.
    // req: VEC-010
    #[test]
    fn an_undeclared_field_keeps_the_servers_own_ceiling() {
        let (registered, field) = definition(UNDECLARED);
        assert!(registered.vector_ann_config(field).is_none());
        assert_eq!(
            production_vector_candidate_ceiling(&registered, field),
            UNDECLARED_VECTOR_CANDIDATE_CEILING
        );
    }
}

/// ADR-0412: the projection serves at its published epoch E while the
/// admission evidence is read at a later storage head H.
#[cfg(test)]
mod frontier_admission_tests {
    use super::*;
    use riffdb_columnar::{ColumnarSnapshot, LiveRow, OrgKey, PrimaryKeyBytes};
    use riffdb_query_executor::{
        QueryExecutionError, QueryExecutionPort, VectorInspectionCandidateV1,
        VectorInspectionSnapshotV1, VectorInspectionTargetV1,
    };
    use riffdb_types::{
        AggregateTypeId, CanonicalValue, CanonicalVector, ContractLineage, DistanceMetric,
        EmbeddingMetadata, EntityKeyBuilder, EntityTypeId, EntityVersion, PartitionKeyBuilder,
    };

    /// Published projection epoch E.
    const EPOCH: u64 = 5;
    /// Storage head H at which the admission evidence is read.
    const HEAD: u64 = 7;
    const ORGANIZATION: [u8; 16] = [0x41; 16];

    fn sequence(value: u64) -> CommitSequence {
        CommitSequence::new(value).expect("nonzero sequence")
    }

    fn model() -> EmbeddingMetadata {
        EmbeddingMetadata::new("embed-v1", "2026-08-21").expect("model")
    }

    fn document_key(entity: EntityTypeId, document: [u8; 16]) -> EntityKey {
        let mut key = EntityKeyBuilder::new(entity);
        key.push_uuid(&ORGANIZATION).expect("organization");
        key.push_uuid(&document).expect("document");
        key.finish().expect("entity key")
    }

    fn candidate(entity: EntityTypeId, document: u8, embedded: u64) -> VectorInspectionCandidateV1 {
        VectorInspectionCandidateV1::new(
            document_key(entity, [document; 16]),
            Some(sequence(embedded)),
            Some((sequence(embedded), model())),
        )
    }

    /// Hands the view one exact evidence page read at `HEAD`.
    struct EvidenceAtHead {
        candidates: Vec<VectorInspectionCandidateV1>,
        /// Whether the page reaches the partition's exact end; otherwise it
        /// continues after its last candidate.
        exact_end: bool,
    }

    impl QueryExecutionPort for EvidenceAtHead {
        fn execute_query_page(
            &self,
            _program: &riffdb_query_ir::QueryAccessProgramV1,
            _parameters: &riffdb_query_executor::QueryParameters,
            _prior: Option<&riffdb_query_executor::QueryContinuation>,
            _policy: &riffdb_policy::PolicyScopedView,
        ) -> Result<riffdb_query_executor::QueryOwnedSnapshot, QueryExecutionError> {
            Err(QueryExecutionError::InvalidProgram)
        }

        fn execute_query_group(
            &self,
            _requests: &[riffdb_query_executor::QueryExecutionRequest<'_>],
            _policy: &riffdb_policy::PolicyScopedView,
        ) -> Result<Vec<riffdb_query_executor::QueryOwnedSnapshot>, QueryExecutionError> {
            Err(QueryExecutionError::InvalidProgram)
        }

        fn inspect_vector_evidence(
            &self,
            _target: &VectorInspectionTargetV1,
            _policy: &riffdb_policy::PolicyScopedView,
        ) -> Result<VectorInspectionSnapshotV1, QueryExecutionError> {
            Ok(VectorInspectionSnapshotV1::new(
                self.candidates.len() as u64,
                0,
                BTreeMap::new(),
                Some(sequence(HEAD)),
                Some(sequence(HEAD)),
                self.candidates.clone(),
                (!self.exact_end)
                    .then(|| self.candidates.last().map(|last| last.entity_key().clone()))
                    .flatten(),
                self.exact_end,
                None,
            ))
        }
    }

    fn vector_field(definition: &RegisteredDefinition) -> FieldId {
        definition
            .projected_fields()
            .iter()
            .zip(definition.projected_types())
            .find_map(|(field, value_type)| {
                (value_type.tag() == ValueTypeTag::Vector).then_some(*field)
            })
            .expect("vector field")
    }

    /// One observation at epoch `EPOCH`, behind the head `HEAD`, holding
    /// `documents` with their vectors at that epoch, and a request against it.
    fn observation_and_request(
        definition: &RegisteredDefinition,
        documents: &[(u8, [f32; 4])],
        minimum_epoch: Option<u64>,
    ) -> (ColumnarObservation, VectorProjectionRequest) {
        let entity = definition.entity_type_id();
        let mut snapshot = ColumnarSnapshot::empty();
        let delta = snapshot
            .delta
            .entry(OrgKey::from_value(&CanonicalValue::Uuid(ORGANIZATION)).expect("org key"))
            .or_default();
        for (document, components) in documents {
            let cells = definition
                .projected_types()
                .iter()
                .map(|value_type| {
                    if value_type.tag() == ValueTypeTag::Vector {
                        CanonicalValue::Vector(
                            CanonicalVector::new(components.to_vec()).expect("vector"),
                        )
                    } else {
                        CanonicalValue::string("title").expect("title")
                    }
                })
                .collect();
            delta.insert(
                PrimaryKeyBytes::from_entity_key_bytes(
                    document_key(entity, [*document; 16]).as_bytes().to_vec(),
                ),
                LiveRow {
                    entity_version: EntityVersion::new(1).expect("version"),
                    cells,
                },
            );
        }
        snapshot.visible_frontier = FrontierPosition::AppliedThrough(sequence(EPOCH));
        let observation = ColumnarObservation::new(
            definition.clone(),
            Arc::new(snapshot),
            ProjectionFrontier::new(1, FrontierPosition::AppliedThrough(sequence(EPOCH))),
            ProjectionFrontier::new(1, FrontierPosition::AppliedThrough(sequence(HEAD))),
            true,
            Some(ColumnarLifecycle::Ready),
        );
        let mut partition = PartitionKeyBuilder::new(AggregateTypeId::first());
        partition.push_uuid(&ORGANIZATION).expect("partition");
        let request = VectorProjectionRequest::new(
            "Document.embedding".to_owned(),
            ContractLineage::new("VectorBoard").expect("lineage"),
            partition.finish().expect("partition"),
            CanonicalValue::Uuid(ORGANIZATION),
            entity,
            vector_field(definition),
            model(),
            0,
            CanonicalVector::new(vec![1.0, 0.0, 0.0, 0.0]).expect("query vector"),
            10,
            DistanceMetric::Cosine,
            Vec::new(),
            riffdb_types::OwnedCapacitySharedV1::new(
                riffdb_policy::PolicyScopedView::test_unprotected_fixture([entity]),
            ),
            minimum_epoch.map(sequence),
            None,
        );
        (observation, request)
    }

    fn vector_definition(
        label: &str,
    ) -> (
        Arc<ColumnarRuntime>,
        tempfile::TempDir,
        RegisteredDefinition,
    ) {
        let (runtime, scope) = super::super::tests::production_vector_runtime(label);
        let definition = runtime
            .control_binding("Document.embedding")
            .expect("vector binding")
            .definition()
            .clone();
        (runtime, scope, definition)
    }

    /// Decision 2: a candidate re-embedded after E is left out, because its
    /// vector at E is not the one whose model was checked at H; candidates
    /// embedded before E and exactly at E are ranked with their vectors at E.
    /// Decision 1: an available read and a causal token at E are served
    /// although E is behind H; a token above E is not.
    // req: VEC-005, VEC-010, VEC-011
    #[test]
    fn a_candidate_reembedded_after_the_epoch_is_excluded_and_one_at_or_before_it_is_ranked() {
        let (runtime, _scope, definition) = vector_definition("frontier-admission");
        let entity = definition.entity_type_id();
        // Document 2 is the closest at E, so leaving it out is admission, not rank.
        let documents = [
            (1, [0.9, 0.1, 0.0, 0.0]),
            (2, [1.0, 0.0, 0.0, 0.0]),
            (3, [0.8, 0.2, 0.0, 0.0]),
        ];
        let evidence = EvidenceAtHead {
            candidates: vec![
                candidate(entity, 1, EPOCH - 1),
                candidate(entity, 2, EPOCH + 1),
                candidate(entity, 3, EPOCH),
            ],
            exact_end: true,
        };
        for minimum_epoch in [None, Some(EPOCH)] {
            let (observation, request) =
                observation_and_request(&definition, &documents, minimum_epoch);
            let result = execute(request, observation, runtime.storage(), &evidence, None)
                .expect("served at E although the evidence head is ahead of it");
            let ranked = result
                .nearest()
                .rows
                .iter()
                .map(|row| match row.primary_key.get(1) {
                    Some(CanonicalValue::Uuid(document)) => document[0],
                    other => panic!("unexpected document id {other:?}"),
                })
                .collect::<Vec<_>>();
            assert_eq!(
                ranked,
                vec![1, 3],
                "the candidate re-embedded after E is excluded; those at or before E are ranked"
            );
            let (_, frontier, _) = result.into_parts();
            assert_eq!(
                frontier.position(),
                FrontierPosition::AppliedThrough(sequence(EPOCH)),
                "the response reports the epoch it ranked at"
            );
        }

        let (observation, request) =
            observation_and_request(&definition, &documents, Some(EPOCH + 1));
        assert_eq!(
            execute(request, observation, runtime.storage(), &evidence, None).err(),
            Some(VectorProjectionPortError::FreshnessUnsatisfied),
            "a token above E is not served from E"
        );
    }

    /// Decision 4: candidates over the ceiling are a size bound, refused as
    /// unavailable at once, never as a freshness condition the wait retries.
    // req: VEC-005
    #[test]
    fn candidates_over_the_ceiling_are_unavailable_not_unfresh() {
        let (runtime, _scope, definition) = vector_definition("frontier-ceiling");
        let entity = definition.entity_type_id();
        let ceiling = production_vector_candidate_ceiling(&definition, vector_field(&definition));
        let evidence = EvidenceAtHead {
            candidates: (0..=ceiling as u64)
                .map(|ordinal| {
                    let mut document = [0u8; 16];
                    document[..8].copy_from_slice(&ordinal.to_be_bytes());
                    VectorInspectionCandidateV1::new(
                        document_key(entity, document),
                        Some(sequence(1)),
                        Some((sequence(1), model())),
                    )
                })
                .collect(),
            exact_end: true,
        };
        let (observation, request) = observation_and_request(&definition, &[], None);
        assert_eq!(
            execute(request, observation, runtime.storage(), &evidence, None).err(),
            Some(VectorProjectionPortError::Unavailable)
        );
    }

    /// Decision 4: evidence that stops at its page bound before the partition's
    /// exact end is the same size bound as an over-ceiling count. It is refused
    /// as unavailable at once, not as a freshness condition the wait retries.
    // req: VEC-005
    #[test]
    fn evidence_that_stops_at_its_page_bound_is_unavailable_not_unfresh() {
        let (runtime, _scope, definition) = vector_definition("frontier-page-bound");
        let entity = definition.entity_type_id();
        let documents = [(1, [1.0, 0.0, 0.0, 0.0]), (2, [0.9, 0.1, 0.0, 0.0])];
        let evidence = EvidenceAtHead {
            candidates: vec![candidate(entity, 1, EPOCH), candidate(entity, 2, EPOCH)],
            exact_end: false,
        };
        let (observation, request) = observation_and_request(&definition, &documents, None);
        assert_eq!(
            execute(request, observation, runtime.storage(), &evidence, None).err(),
            Some(VectorProjectionPortError::Unavailable)
        );
    }

    /// Per-partition admission caching must survive unrelated cross-tenant commits
    /// (which advance the global evidence frontier while keeping the partition's
    /// pinned `Arc<[VectorInspectionCandidateV1]>` page unchanged) AND must still
    /// compute live commit lag against the updated frontier.
    // req: VEC-005, VEC-010, VEC-011
    #[test]
    fn prepared_unprotected_admission_survives_unrelated_frontier_advance_and_checks_live_lag() {
        use std::sync::atomic::{AtomicU64, Ordering};

        struct CachedArcEvidence {
            page: VectorInspectionSnapshotV1,
            live_frontier: AtomicU64,
        }

        impl QueryExecutionPort for CachedArcEvidence {
            fn execute_query_page(
                &self,
                _program: &riffdb_query_ir::QueryAccessProgramV1,
                _parameters: &riffdb_query_executor::QueryParameters,
                _prior: Option<&riffdb_query_executor::QueryContinuation>,
                _policy: &riffdb_policy::PolicyScopedView,
            ) -> Result<riffdb_query_executor::QueryOwnedSnapshot, QueryExecutionError>
            {
                Err(QueryExecutionError::InvalidProgram)
            }

            fn execute_query_group(
                &self,
                _requests: &[riffdb_query_executor::QueryExecutionRequest<'_>],
                _policy: &riffdb_policy::PolicyScopedView,
            ) -> Result<Vec<riffdb_query_executor::QueryOwnedSnapshot>, QueryExecutionError>
            {
                Err(QueryExecutionError::InvalidProgram)
            }

            fn inspect_vector_evidence(
                &self,
                _target: &VectorInspectionTargetV1,
                _policy: &riffdb_policy::PolicyScopedView,
            ) -> Result<VectorInspectionSnapshotV1, QueryExecutionError> {
                let frontier = sequence(self.live_frontier.load(Ordering::Relaxed));
                Ok(self
                    .page
                    .clone_unprotected_with_frontier(Some(frontier))
                    .expect("unprotected evidence page"))
            }
        }

        let (runtime, _scope, definition) = vector_definition("frontier-cross-tenant-cache");
        let entity = definition.entity_type_id();
        let documents = [
            (1, [1.0, 0.0, 0.0, 0.0]),
            (2, [0.9, 0.1, 0.0, 0.0]),
            (3, [0.8, 0.2, 0.0, 0.0]),
        ];
        let base_page = VectorInspectionSnapshotV1::new(
            3,
            0,
            BTreeMap::new(),
            Some(sequence(HEAD)),
            Some(sequence(HEAD)),
            vec![
                candidate(entity, 1, EPOCH),
                candidate(entity, 2, EPOCH),
                candidate(entity, 3, EPOCH),
            ],
            None,
            true,
            None,
        );
        let evidence = CachedArcEvidence {
            page: base_page,
            live_frontier: AtomicU64::new(HEAD),
        };

        // First call populates `PreparedUnprotectedAdmission` pinned to `base_page`'s Arc slice.
        let (observation, request) = observation_and_request(&definition, &documents, None);
        let first = execute(
            request.with_max_lag_commits(Some(5)),
            observation,
            runtime.storage(),
            &evidence,
            None,
        )
        .expect("initial read within max_lag_commits=5 succeeds");
        assert_eq!(first.nearest().rows.len(), 3);

        // Simulate unrelated cross-tenant commits advancing global frontier from 7 -> 20
        // without mutating this partition's cached Arc candidates slice.
        evidence.live_frontier.store(HEAD + 13, Ordering::Relaxed);

        // Without a tight lag ceiling, the prepared admission hit serves cleanly.
        let (observation, request) = observation_and_request(&definition, &documents, None);
        let second = execute(request, observation, runtime.storage(), &evidence, None)
            .expect("cached admission survives unrelated frontier advance");
        assert_eq!(second.nearest().rows.len(), 3);

        // With `max_lag_commits = Some(5)`, the cached hit MUST still enforce live lag
        // (`(HEAD + 13) - EPOCH = 16 > 5`) rather than returning stale `HEAD - EPOCH = 3`.
        let (observation, request) = observation_and_request(&definition, &documents, None);
        assert_eq!(
            execute(
                request.with_max_lag_commits(Some(5)),
                observation,
                runtime.storage(),
                &evidence,
                None,
            )
            .err(),
            Some(VectorProjectionPortError::FreshnessUnsatisfied),
            "cached admission hit must evaluate max_lag_commits against live evidence frontier"
        );
    }
}
