//! Fenced derived-state validation and new-generation recovery.

use std::collections::{BTreeMap, VecDeque};
use std::error::Error;
use std::fmt;
use std::num::NonZeroU16;
use std::ops::Bound;

use riffdb_catalog::ResolvedProjectionPlan;
use riffdb_storage_api::{
    AuthoritativeScanReader, CheckedProjectionSchema, CleanProjectionGenerationV1,
    CommitScanPageV1, CommitScanRequest, ProjectionControlResult, ProjectionMutationRepository,
    ProjectionQueryReader, ProjectionRecoveryContinuationV1, ProjectionRecoveryExpectedPageV1,
    ProjectionRecoveryFindingV1, ProjectionRecoveryPageLimit, ProjectionRecoveryRepository,
    ProjectionRecoveryValidationRequestV1, ProjectionRecoveryValidationResultV1,
    ProjectionRowPrior, ProjectionRowUpdateV1, StorageScanLimit, StoredCommitRecordV1,
    StoredProjectionApplyV1, StoredProjectionControlV1, StoredProjectionStateV1,
};
use riffdb_types::{
    CanonicalRecord, CommitSequence, FrontierPosition, ProjectionApplyKey, ProjectionGeneration,
    ProjectionGroupKey,
};

use crate::{
    EvaluatedProjectionCommit, ProjectionController, ProjectionCoreErrorKind,
    ProjectionEvaluationError, ProjectionEvaluationErrorKind, ProjectionHooks,
    evaluate_projection_commit, map_storage_error, map_storage_value_error,
};

const REPLAY_SCAN_PAGE_ROWS: u16 = 500;
const MAX_RUNNING_RECOVERY_STATE_BYTES: usize = 64 * 1024 * 1024;

/// Closed recovery-orchestration failure.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum ProjectionRecoveryErrorKind {
    /// Authoritative replay or checked projection evaluation failed.
    Evaluation(ProjectionEvaluationErrorKind),
    /// A lifecycle/storage controller operation failed.
    Control(ProjectionCoreErrorKind),
    /// A storage result violated the closed recovery state machine.
    Integrity,
    /// Validation replay needed authoritative history that retention has
    /// pruned and no retained checkpoint covered it. This says nothing about
    /// the generation's own evidence: no commit is known to be missing from
    /// what the generation still has to apply.
    HistoryPruned,
}

impl ProjectionRecoveryErrorKind {
    const fn safe_message(self) -> &'static str {
        match self {
            Self::Evaluation(_) => "projection recovery replay failed",
            Self::Control(_) => "projection recovery control failed",
            Self::Integrity => "projection recovery state is inconsistent",
            Self::HistoryPruned => "projection recovery replay history was pruned",
        }
    }
}

/// Redaction-safe recovery failure.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct ProjectionRecoveryError {
    kind: ProjectionRecoveryErrorKind,
}

impl ProjectionRecoveryError {
    const fn new(kind: ProjectionRecoveryErrorKind) -> Self {
        Self { kind }
    }

    /// Returns the closed failure classification.
    #[must_use]
    pub const fn kind(self) -> ProjectionRecoveryErrorKind {
        self.kind
    }
}

impl fmt::Debug for ProjectionRecoveryError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ProjectionRecoveryError")
            .field("kind", &self.kind)
            .finish()
    }
}

impl fmt::Display for ProjectionRecoveryError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.kind.safe_message())
    }
}

impl Error for ProjectionRecoveryError {}

/// Classifies a failed authoritative commit scan during validation replay,
/// keeping a pruned prefix distinct from a commit missing inside the range
/// the scan was able to read.
fn map_replay_scan_error(error: riffdb_storage_api::StorageError) -> ProjectionRecoveryError {
    if error.kind() == riffdb_storage_api::StorageErrorKind::HistoryPruned {
        ProjectionRecoveryError::new(ProjectionRecoveryErrorKind::HistoryPruned)
    } else {
        map_storage_error(error).into()
    }
}

impl From<ProjectionEvaluationError> for ProjectionRecoveryError {
    fn from(error: ProjectionEvaluationError) -> Self {
        Self::new(ProjectionRecoveryErrorKind::Evaluation(error.kind()))
    }
}

/// Result of validating and, when necessary, recovering one retained generation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProjectionRecoveryOutcome {
    /// Replay marker hashes, final rows, and the fenced control all matched.
    Clean(CleanProjectionGenerationV1),
    /// The authoritative head or complete control changed; validation must restart.
    FenceChanged,
    /// A mismatch was degraded and a disjoint replacement generation was allocated.
    RebuildAllocated {
        /// Retained generation whose evidence did not match replay.
        failed_generation: ProjectionGeneration,
        /// Fresh never-reused candidate generation.
        replacement_generation: ProjectionGeneration,
    },
}

/// Fenced validation result before any recovery control transition.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProjectionGenerationValidationOutcome {
    /// Replay marker hashes and final rows matched through exact end.
    Clean(CleanProjectionGenerationV1),
    /// The complete control or authoritative head changed during validation.
    FenceChanged,
    /// Derived marker or row evidence differed from authoritative replay.
    Finding(ProjectionRecoveryFindingV1),
}

/// Replays and validates one retained generation under exact control/head fences.
///
/// Marker expectations are paged in sequence order. Final state is derived one
/// next canonical key at a time, so recovery never retains the complete group
/// namespace in memory.
pub fn validate_projection_generation<R>(
    repository: &R,
    resolved: &ResolvedProjectionPlan,
    schema: CheckedProjectionSchema,
    expected_control: &StoredProjectionControlV1,
    expected_authoritative_head: FrontierPosition,
    generation: ProjectionGeneration,
    marker_page_limit: ProjectionRecoveryPageLimit,
) -> Result<ProjectionGenerationValidationOutcome, ProjectionRecoveryError>
where
    R: AuthoritativeScanReader + ProjectionRecoveryRepository,
{
    validate_generation(
        repository,
        resolved,
        schema,
        expected_control,
        expected_authoritative_head,
        generation,
        marker_page_limit,
    )
}

/// Validates a generation and allocates a fresh rebuild on a derived mismatch.
///
/// A fence race returns `FenceChanged` without mutating control. A finding first
/// records a closed integrity failure and then uses the accepted degraded
/// recovery transition; the failed generation is never repaired in place.
pub fn validate_and_recover_projection_generation<R, H>(
    controller: &mut ProjectionController<R, H>,
    resolved: &ResolvedProjectionPlan,
    schema: CheckedProjectionSchema,
    expected_control: &StoredProjectionControlV1,
    expected_authoritative_head: FrontierPosition,
    generation: ProjectionGeneration,
    marker_page_limit: ProjectionRecoveryPageLimit,
) -> Result<ProjectionRecoveryOutcome, ProjectionRecoveryError>
where
    R: AuthoritativeScanReader
        + ProjectionRecoveryRepository
        + ProjectionMutationRepository
        + ProjectionQueryReader,
    H: ProjectionHooks,
{
    let validation = validate_generation(
        controller.repository(),
        resolved,
        schema,
        expected_control,
        expected_authoritative_head,
        generation,
        marker_page_limit,
    )?;
    let finding = match validation {
        ProjectionGenerationValidationOutcome::Clean(clean) => {
            return Ok(ProjectionRecoveryOutcome::Clean(clean));
        }
        ProjectionGenerationValidationOutcome::FenceChanged => {
            return Ok(ProjectionRecoveryOutcome::FenceChanged);
        }
        ProjectionGenerationValidationOutcome::Finding(finding) => finding,
    };

    let degraded = controller
        .record_failure(
            finding.identity(),
            finding.generation(),
            riffdb_storage_api::ProjectionFailureCodeV1::ProjectionStateIntegrity,
            None,
        )
        .map_err(|error| {
            ProjectionRecoveryError::new(ProjectionRecoveryErrorKind::Control(error.kind()))
        })?;
    if matches!(degraded, ProjectionControlResult::StateChanged) {
        return Ok(ProjectionRecoveryOutcome::FenceChanged);
    }
    if !matches!(degraded, ProjectionControlResult::Updated(_)) {
        return Err(ProjectionRecoveryError::new(
            ProjectionRecoveryErrorKind::Integrity,
        ));
    }

    let recovered = controller
        .recover_degraded(finding.identity())
        .map_err(|error| {
            ProjectionRecoveryError::new(ProjectionRecoveryErrorKind::Control(error.kind()))
        })?;
    let ProjectionControlResult::Updated(control) = recovered else {
        if matches!(recovered, ProjectionControlResult::StateChanged) {
            return Ok(ProjectionRecoveryOutcome::FenceChanged);
        }
        return Err(ProjectionRecoveryError::new(
            ProjectionRecoveryErrorKind::Integrity,
        ));
    };
    let replacement = control
        .candidate()
        .map(|position| position.generation())
        .filter(|replacement| *replacement > finding.generation())
        .ok_or_else(|| ProjectionRecoveryError::new(ProjectionRecoveryErrorKind::Integrity))?;
    Ok(ProjectionRecoveryOutcome::RebuildAllocated {
        failed_generation: finding.generation(),
        replacement_generation: replacement,
    })
}

#[allow(clippy::mutable_key_type)]
fn validate_generation<R>(
    repository: &R,
    resolved: &ResolvedProjectionPlan,
    schema: CheckedProjectionSchema,
    expected_control: &StoredProjectionControlV1,
    expected_authoritative_head: FrontierPosition,
    generation: ProjectionGeneration,
    marker_page_limit: ProjectionRecoveryPageLimit,
) -> Result<ProjectionGenerationValidationOutcome, ProjectionRecoveryError>
where
    R: AuthoritativeScanReader + ProjectionRecoveryRepository,
{
    if expected_control.identity() != schema.identity()
        || resolved.identity() != schema.identity()
        || expected_control.frontier_for(generation).is_none()
    {
        return Err(ProjectionRecoveryError::new(
            ProjectionRecoveryErrorKind::Integrity,
        ));
    }
    let retained_frontier = expected_control
        .frontier_for(generation)
        .ok_or_else(|| ProjectionRecoveryError::new(ProjectionRecoveryErrorKind::Integrity))?;
    if retained_frontier > expected_authoritative_head {
        return Err(ProjectionRecoveryError::new(
            ProjectionRecoveryErrorKind::Integrity,
        ));
    }
    let source_base = repository
        .read_generation_source_base(&schema, generation)
        .map_err(map_replay_scan_error)?
        .map(|base| base.applied_through());
    if let Some(base_seq) = source_base
        && FrontierPosition::AppliedThrough(base_seq) > retained_frontier
    {
        return Err(ProjectionRecoveryError::new(
            ProjectionRecoveryErrorKind::Integrity,
        ));
    }
    let mut continuation =
        source_base.map(|seq| ProjectionRecoveryContinuationV1::Markers { after: seq });
    let mut replay = FencedReplay::new(
        repository,
        resolved,
        &schema,
        generation,
        expected_authoritative_head,
        retained_frontier,
        source_base,
    );

    loop {
        let expected_page = match continuation.as_ref() {
            None | Some(ProjectionRecoveryContinuationV1::Markers { .. }) => replay
                .marker_page(continuation.as_ref(), marker_page_limit)
                .map(ProjectionRecoveryExpectedPageV1::markers),
            Some(ProjectionRecoveryContinuationV1::Rows { after, .. }) => replay
                .next_state_row_page(after.as_ref(), marker_page_limit)
                .map(ProjectionRecoveryExpectedPageV1::rows),
        };
        let expected_page = match expected_page {
            Ok(page) => page,
            Err(ReplayError::InitialFenceChanged) => {
                return Ok(ProjectionGenerationValidationOutcome::FenceChanged);
            }
            Err(ReplayError::Recovery(error)) => return Err(error),
        };
        let page_limit = match &expected_page {
            ProjectionRecoveryExpectedPageV1::Markers(markers) => {
                nonempty_recovery_limit(markers.len(), marker_page_limit)?
            }
            ProjectionRecoveryExpectedPageV1::Rows(rows) => {
                nonempty_recovery_limit(rows.len(), marker_page_limit)?
            }
        };
        let request = ProjectionRecoveryValidationRequestV1::new(
            schema.clone(),
            expected_control.clone(),
            expected_authoritative_head,
            generation,
            page_limit,
            continuation.clone(),
            expected_page,
        )
        .map_err(map_storage_value_error)?;
        match repository
            .validate_projection_recovery_page(&request)
            .map_err(map_storage_error)?
        {
            ProjectionRecoveryValidationResultV1::Page { continuation: next } => {
                if !continuation_progresses(continuation.as_ref(), &next) {
                    return Err(ProjectionRecoveryError::new(
                        ProjectionRecoveryErrorKind::Integrity,
                    ));
                }
                continuation = Some(next);
            }
            ProjectionRecoveryValidationResultV1::ExactEnd(clean) => {
                return Ok(ProjectionGenerationValidationOutcome::Clean(clean));
            }
            ProjectionRecoveryValidationResultV1::Finding(finding) => {
                return Ok(ProjectionGenerationValidationOutcome::Finding(finding));
            }
            ProjectionRecoveryValidationResultV1::FenceChanged => {
                return Ok(ProjectionGenerationValidationOutcome::FenceChanged);
            }
        }
    }
}

#[derive(Debug)]
enum ReplayError {
    InitialFenceChanged,
    Recovery(ProjectionRecoveryError),
}

impl From<ProjectionRecoveryError> for ReplayError {
    fn from(error: ProjectionRecoveryError) -> Self {
        Self::Recovery(error)
    }
}

impl From<ProjectionEvaluationError> for ReplayError {
    fn from(error: ProjectionEvaluationError) -> Self {
        Self::Recovery(error.into())
    }
}

type RunningGroupState = (
    CanonicalRecord,
    Vec<riffdb_storage_api::ProjectionMeanAccumulatorV1>,
    CommitSequence,
);

struct FencedReplay<'a, R> {
    repository: &'a R,
    resolved: &'a ResolvedProjectionPlan,
    schema: &'a CheckedProjectionSchema,
    generation: ProjectionGeneration,
    expected_authoritative_head: FrontierPosition,
    retained_frontier: FrontierPosition,
    source_base: Option<CommitSequence>,
    // Streaming bounded page buffer over the authoritative source base (<= 128 rows / 4 MiB).
    source_page_buffer: VecDeque<StoredProjectionStateV1>,
    source_page_after_raw_key: Option<Vec<u8>>,
    source_page_exhausted: bool,
    // Single-pass streaming accumulator (P-08) capped at `running_byte_limit`.
    // For seeded generations, holds only groups touched by tail commits after `source_base`.
    running_state: BTreeMap<ProjectionGroupKey, RunningGroupState>,
    running_frontier: FrontierPosition,
    running_bytes: usize,
    running_byte_limit: usize,
    running_capped: bool,
    // Sequential forward commit scan cursor so each commit is read at most once.
    scan_buffer: VecDeque<StoredCommitRecordV1>,
    scan_next_request: Option<CommitScanRequest>,
    scan_started: bool,
    scan_exhausted: bool,
}

fn estimate_running_entry_bytes(key: &ProjectionGroupKey, state: &RunningGroupState) -> usize {
    let record_bytes = riffdb_types::canonical_record_encoded_len(&state.0).unwrap_or(256);
    key.as_bytes()
        .len()
        .saturating_add(record_bytes)
        .saturating_add(state.1.len().saturating_mul(32))
        .saturating_add(96)
}

impl<'a, R> FencedReplay<'a, R>
where
    R: AuthoritativeScanReader + ProjectionRecoveryRepository,
{
    #[allow(clippy::mutable_key_type)]
    fn new(
        repository: &'a R,
        resolved: &'a ResolvedProjectionPlan,
        schema: &'a CheckedProjectionSchema,
        generation: ProjectionGeneration,
        expected_authoritative_head: FrontierPosition,
        retained_frontier: FrontierPosition,
        source_base: Option<CommitSequence>,
    ) -> Self {
        let running_frontier = match source_base {
            Some(seq) => FrontierPosition::AppliedThrough(seq),
            None => FrontierPosition::BeforeFirst,
        };
        Self {
            repository,
            resolved,
            schema,
            generation,
            expected_authoritative_head,
            retained_frontier,
            source_base,
            source_page_buffer: VecDeque::new(),
            source_page_after_raw_key: None,
            source_page_exhausted: source_base.is_none(),
            running_state: BTreeMap::new(),
            running_frontier,
            running_bytes: 0,
            running_byte_limit: MAX_RUNNING_RECOVERY_STATE_BYTES,
            running_capped: false,
            scan_buffer: VecDeque::new(),
            scan_next_request: None,
            scan_started: false,
            scan_exhausted: false,
        }
    }

    fn peek_source_row_after(
        &mut self,
        after: Option<&ProjectionGroupKey>,
    ) -> Result<Option<&StoredProjectionStateV1>, ReplayError> {
        loop {
            while let Some(front) = self.source_page_buffer.front() {
                if after.is_some_and(|after_key| front.key() <= after_key) {
                    self.source_page_buffer.pop_front();
                } else {
                    return Ok(self.source_page_buffer.front());
                }
            }
            if self.source_page_exhausted {
                return Ok(None);
            }
            let page = self
                .repository
                .scan_generation_source_rows_page(
                    self.schema,
                    self.generation,
                    self.source_page_after_raw_key.as_deref(),
                )
                .map_err(map_replay_scan_error)?;
            self.source_page_after_raw_key = page.last_raw_key;
            if page.complete || page.rows.is_empty() {
                self.source_page_exhausted = true;
            }
            self.source_page_buffer.extend(page.rows);
        }
    }

    fn lookup_prior_in_running_or_source(
        &self,
        key: &ProjectionGroupKey,
    ) -> Result<Option<RunningGroupState>, ReplayError> {
        if let Some(existing) = self.running_state.get(key) {
            return Ok(Some(existing.clone()));
        }
        if self.source_base.is_some()
            && let Some(base_row) = self
                .repository
                .read_generation_source_row(self.schema, self.generation, key)
                .map_err(map_replay_scan_error)?
        {
            return Ok(Some((
                base_row.measures().clone(),
                base_row.mean_accumulators().to_vec(),
                base_row.last_changed_sequence(),
            )));
        }
        Ok(None)
    }

    fn record_running_update(&mut self, key: &ProjectionGroupKey, next: RunningGroupState) {
        if self.running_capped {
            return;
        }
        let added = estimate_running_entry_bytes(key, &next);
        let removed = self
            .running_state
            .get(key)
            .map_or(0, |old| estimate_running_entry_bytes(key, old));
        let updated_bytes = self
            .running_bytes
            .saturating_sub(removed)
            .saturating_add(added);
        if updated_bytes > self.running_byte_limit {
            self.running_capped = true;
            self.running_state.clear();
            self.running_bytes = 0;
            return;
        }
        self.running_bytes = updated_bytes;
        self.running_state.insert(key.clone(), next);
    }

    fn next_streamed_commit(
        &mut self,
        target: CommitSequence,
    ) -> Result<StoredCommitRecordV1, ReplayError> {
        if FrontierPosition::AppliedThrough(target) > self.expected_authoritative_head {
            return Err(ReplayError::from(ProjectionRecoveryError::new(
                ProjectionRecoveryErrorKind::Integrity,
            )));
        }
        let limit = StorageScanLimit::new(REPLAY_SCAN_PAGE_ROWS)
            .ok_or_else(|| ProjectionRecoveryError::new(ProjectionRecoveryErrorKind::Integrity))?;
        loop {
            while let Some(front) = self.scan_buffer.front() {
                match front.commit_sequence().cmp(&target) {
                    std::cmp::Ordering::Less => {
                        self.scan_buffer.pop_front();
                    }
                    std::cmp::Ordering::Equal => {
                        if let Some(commit) = self.scan_buffer.pop_front() {
                            return Ok(commit);
                        }
                    }
                    std::cmp::Ordering::Greater => {
                        return Err(ReplayError::from(ProjectionEvaluationError::new(
                            ProjectionEvaluationErrorKind::MissingCommit,
                        )));
                    }
                }
            }
            if self.scan_exhausted {
                return Err(ReplayError::from(ProjectionEvaluationError::new(
                    ProjectionEvaluationErrorKind::MissingCommit,
                )));
            }
            let request = if !self.scan_started {
                self.scan_started = true;
                match (self.source_base, self.expected_authoritative_head) {
                    (Some(base_seq), FrontierPosition::AppliedThrough(inclusive_upper)) => {
                        CommitScanRequest::continuing(base_seq, inclusive_upper, limit)
                            .map_err(map_storage_value_error)?
                    }
                    _ => CommitScanRequest::initial(limit),
                }
            } else {
                let Some(next_req) = self.scan_next_request.take() else {
                    self.scan_exhausted = true;
                    return Err(ReplayError::from(ProjectionEvaluationError::new(
                        ProjectionEvaluationErrorKind::MissingCommit,
                    )));
                };
                next_req
            };
            let page = self
                .repository
                .scan_commits(request)
                .map_err(map_replay_scan_error)?;
            if page.inclusive_upper() != self.expected_authoritative_head {
                if request.inclusive_upper().is_none() {
                    return Err(ReplayError::InitialFenceChanged);
                }
                return Err(ReplayError::from(ProjectionRecoveryError::new(
                    ProjectionRecoveryErrorKind::Integrity,
                )));
            }
            for charged in page.records() {
                self.scan_buffer.push_back(charged.value().clone());
            }
            match page {
                CommitScanPageV1::Page {
                    next_after,
                    inclusive_upper,
                    ..
                } => {
                    let FrontierPosition::AppliedThrough(inclusive_upper) = inclusive_upper else {
                        return Err(ReplayError::from(ProjectionRecoveryError::new(
                            ProjectionRecoveryErrorKind::Integrity,
                        )));
                    };
                    self.scan_next_request = Some(
                        CommitScanRequest::continuing(next_after, inclusive_upper, limit)
                            .map_err(map_storage_value_error)?,
                    );
                }
                CommitScanPageV1::ExactEnd { .. } => {
                    self.scan_exhausted = true;
                }
            }
        }
    }

    fn advance_running_through(&mut self, target: FrontierPosition) -> Result<(), ReplayError> {
        let FrontierPosition::AppliedThrough(target_seq) = target else {
            return Ok(());
        };
        while !self.running_capped && self.running_frontier < target {
            let next_seq = match self.running_frontier {
                FrontierPosition::BeforeFirst => CommitSequence::first(),
                FrontierPosition::AppliedThrough(prev) => prev.checked_next().ok_or_else(|| {
                    ReplayError::from(ProjectionRecoveryError::new(
                        ProjectionRecoveryErrorKind::Integrity,
                    ))
                })?,
            };
            if next_seq > target_seq {
                break;
            }
            let commit = self.next_streamed_commit(next_seq)?;
            let evaluated = self.evaluate(&commit)?;
            for (key, delta) in evaluated.grouped_deltas() {
                let (measures, mean_accumulators) =
                    match self.lookup_prior_in_running_or_source(key)? {
                        None => (delta.clone(), evaluated.group_mean_accumulators(key)?),
                        Some((prior_measures, prior_means, _)) => {
                            evaluated.combine_with_prior(key, &prior_measures, &prior_means)?
                        }
                    };
                self.record_running_update(key, (measures, mean_accumulators, next_seq));
            }
            self.running_frontier = FrontierPosition::AppliedThrough(next_seq);
        }
        Ok(())
    }

    fn marker_page(
        &mut self,
        continuation: Option<&ProjectionRecoveryContinuationV1>,
        limit: ProjectionRecoveryPageLimit,
    ) -> Result<Vec<StoredProjectionApplyV1>, ReplayError> {
        let FrontierPosition::AppliedThrough(frontier) = self.retained_frontier else {
            return Ok(Vec::new());
        };
        let mut next = match continuation {
            None => Some(CommitSequence::first()),
            Some(ProjectionRecoveryContinuationV1::Markers { after }) => after.checked_next(),
            Some(ProjectionRecoveryContinuationV1::Rows { .. }) => {
                return Err(ReplayError::from(ProjectionRecoveryError::new(
                    ProjectionRecoveryErrorKind::Integrity,
                )));
            }
        };
        let maximum = usize::from(limit.get().get());
        let mut markers = Vec::with_capacity(maximum);
        while let Some(sequence) = next
            && sequence <= frontier
            && markers.len() < maximum
        {
            let request = self.replay_apply_request(sequence)?;
            markers.push(StoredProjectionApplyV1::new(
                ProjectionApplyKey::new(self.schema.identity().clone(), self.generation, sequence),
                request.apply_hash(),
            ));
            next = sequence.checked_next();
        }
        Ok(markers)
    }

    fn next_state_row_page(
        &mut self,
        after: Option<&ProjectionGroupKey>,
        limit: ProjectionRecoveryPageLimit,
    ) -> Result<Vec<StoredProjectionStateV1>, ReplayError> {
        let max_rows = usize::from(limit.get().get()).min(128);
        let max_bytes = 2 * 1024 * 1024_usize;
        let mut page = Vec::new();
        let mut bytes = 0_usize;
        let mut cursor = after.cloned();
        while page.len() < max_rows {
            let Some(row) = self.next_state_row(cursor.as_ref())? else {
                break;
            };
            let row_bytes = row
                .key()
                .as_bytes()
                .len()
                .saturating_add(
                    riffdb_types::canonical_record_encoded_len(row.measures()).unwrap_or(256),
                )
                .saturating_add(128);
            if !page.is_empty() && bytes.saturating_add(row_bytes) > max_bytes {
                // Re-insert into source buffer only if we didn't consume it; easier:
                // only stop after pushing so we never drop a popped row!
                page.push(row);
                break;
            }
            bytes = bytes.saturating_add(row_bytes);
            cursor = Some(row.key().clone());
            page.push(row);
            if bytes >= max_bytes {
                break;
            }
        }
        Ok(page)
    }

    fn next_state_row(
        &mut self,
        after: Option<&ProjectionGroupKey>,
    ) -> Result<Option<StoredProjectionStateV1>, ReplayError> {
        if !self.running_capped {
            self.advance_running_through(self.retained_frontier)?;
            if !self.running_capped {
                let tail_next = match after {
                    None => self.running_state.iter().next(),
                    Some(after_key) => self
                        .running_state
                        .range((Bound::Excluded(after_key), Bound::Unbounded))
                        .next(),
                }
                .map(|(k, v)| (k.clone(), v.clone()));
                if self.source_base.is_none() {
                    return match tail_next {
                        None => Ok(None),
                        Some((key, (measures, mean_accumulators, last_changed))) => {
                            StoredProjectionStateV1::new_with_mean_accumulators(
                                self.schema,
                                key,
                                measures,
                                last_changed,
                                mean_accumulators,
                            )
                            .map(Some)
                            .map_err(map_storage_value_error)
                            .map_err(ReplayError::from)
                        }
                    };
                }
                let source_next_key = self
                    .peek_source_row_after(after)?
                    .map(|row| row.key().clone());
                return match (source_next_key, tail_next) {
                    (None, None) => Ok(None),
                    (Some(_), None) => Ok(self.source_page_buffer.pop_front()),
                    (None, Some((key, (measures, mean_accumulators, last_changed)))) => {
                        StoredProjectionStateV1::new_with_mean_accumulators(
                            self.schema,
                            key,
                            measures,
                            last_changed,
                            mean_accumulators,
                        )
                        .map(Some)
                        .map_err(map_storage_value_error)
                        .map_err(ReplayError::from)
                    }
                    (
                        Some(src_key),
                        Some((tail_key, (measures, mean_accumulators, last_changed))),
                    ) => match src_key.cmp(&tail_key) {
                        std::cmp::Ordering::Less => Ok(self.source_page_buffer.pop_front()),
                        std::cmp::Ordering::Equal => {
                            let _ = self.source_page_buffer.pop_front();
                            StoredProjectionStateV1::new_with_mean_accumulators(
                                self.schema,
                                tail_key,
                                measures,
                                last_changed,
                                mean_accumulators,
                            )
                            .map(Some)
                            .map_err(map_storage_value_error)
                            .map_err(ReplayError::from)
                        }
                        std::cmp::Ordering::Greater => {
                            StoredProjectionStateV1::new_with_mean_accumulators(
                                self.schema,
                                tail_key,
                                measures,
                                last_changed,
                                mean_accumulators,
                            )
                            .map(Some)
                            .map_err(map_storage_value_error)
                            .map_err(ReplayError::from)
                        }
                    },
                };
            }
        }
        let Some(next_key) = self.next_group_key(after)? else {
            return Ok(None);
        };
        let Some((measures, mean_accumulators, last_changed)) =
            self.replay_key_through(&next_key, self.retained_frontier)?
        else {
            return Err(ReplayError::from(ProjectionRecoveryError::new(
                ProjectionRecoveryErrorKind::Integrity,
            )));
        };
        StoredProjectionStateV1::new_with_mean_accumulators(
            self.schema,
            next_key,
            measures,
            last_changed,
            mean_accumulators,
        )
        .map(Some)
        .map_err(map_storage_value_error)
        .map_err(ReplayError::from)
    }

    fn next_group_key(
        &mut self,
        after: Option<&ProjectionGroupKey>,
    ) -> Result<Option<ProjectionGroupKey>, ReplayError> {
        let mut next: Option<ProjectionGroupKey> = self
            .peek_source_row_after(after)?
            .map(|row| row.key().clone());
        self.scan_through(self.retained_frontier, |commit| {
            let evaluated = self.evaluate(commit)?;
            for key in evaluated.grouped_deltas().keys() {
                if after.is_none_or(|after| key > after)
                    && next.as_ref().is_none_or(|candidate| key < candidate)
                {
                    next = Some(key.clone());
                }
            }
            Ok(ScanDirective::Continue)
        })?;
        Ok(next)
    }

    fn replay_apply_request(
        &mut self,
        sequence: CommitSequence,
    ) -> Result<riffdb_storage_api::ProjectionApplyRequestV1, ReplayError> {
        let expected_frontier = predecessor(sequence);
        if !self.running_capped && self.running_frontier <= expected_frontier {
            self.advance_running_through(expected_frontier)?;
            if !self.running_capped && self.running_frontier == expected_frontier {
                let commit = self.next_streamed_commit(sequence)?;
                let evaluated = self.evaluate(&commit)?;
                let mut updates = Vec::with_capacity(evaluated.changed_group_count());
                for (key, delta) in evaluated.grouped_deltas() {
                    let (prior, measures, mean_accumulators) = match self
                        .lookup_prior_in_running_or_source(key)?
                    {
                        None => (
                            ProjectionRowPrior::Absent,
                            delta.clone(),
                            evaluated.group_mean_accumulators(key)?,
                        ),
                        Some((prior_measures, prior_means, last_changed)) => {
                            let (combined, combined_means) =
                                evaluated.combine_with_prior(key, &prior_measures, &prior_means)?;
                            (
                                ProjectionRowPrior::Present(last_changed),
                                combined,
                                combined_means,
                            )
                        }
                    };
                    self.record_running_update(
                        key,
                        (measures.clone(), mean_accumulators.clone(), sequence),
                    );
                    if self.running_capped {
                        // P-08: crossing the byte cap mid-commit cleared
                        // `running_state`; fall through to the stateless path
                        // so every key in this commit gets exact prior state.
                        break;
                    }
                    updates.push(
                        ProjectionRowUpdateV1::new_with_mean_accumulators(
                            self.schema,
                            key.clone(),
                            prior,
                            measures,
                            mean_accumulators,
                        )
                        .map_err(map_storage_value_error)?,
                    );
                }
                if !self.running_capped {
                    self.running_frontier = FrontierPosition::AppliedThrough(sequence);
                    return riffdb_storage_api::ProjectionApplyRequestV1::new(
                        self.schema.clone(),
                        self.generation,
                        sequence,
                        expected_frontier,
                        updates,
                    )
                    .map_err(map_storage_value_error)
                    .map_err(ReplayError::from);
                }
            }
        }
        let commit = self.find_commit(sequence)?;
        let evaluated = self.evaluate(&commit)?;
        let mut updates = Vec::with_capacity(evaluated.changed_group_count());
        for (key, delta) in evaluated.grouped_deltas() {
            let prior = self.replay_key_through(key, expected_frontier)?;
            let (prior, measures, mean_accumulators) = match prior {
                None => (
                    ProjectionRowPrior::Absent,
                    delta.clone(),
                    evaluated.group_mean_accumulators(key)?,
                ),
                Some((prior_measures, prior_means, last_changed)) => {
                    let (combined, combined_means) =
                        evaluated.combine_with_prior(key, &prior_measures, &prior_means)?;
                    (
                        ProjectionRowPrior::Present(last_changed),
                        combined,
                        combined_means,
                    )
                }
            };
            updates.push(
                ProjectionRowUpdateV1::new_with_mean_accumulators(
                    self.schema,
                    key.clone(),
                    prior,
                    measures,
                    mean_accumulators,
                )
                .map_err(map_storage_value_error)?,
            );
        }
        riffdb_storage_api::ProjectionApplyRequestV1::new(
            self.schema.clone(),
            self.generation,
            sequence,
            expected_frontier,
            updates,
        )
        .map_err(map_storage_value_error)
        .map_err(ReplayError::from)
    }

    fn replay_key_through(
        &self,
        key: &ProjectionGroupKey,
        frontier: FrontierPosition,
    ) -> Result<
        Option<(
            CanonicalRecord,
            Vec<riffdb_storage_api::ProjectionMeanAccumulatorV1>,
            CommitSequence,
        )>,
        ReplayError,
    > {
        let requires_mean_accumulators =
            self.resolved
                .projection_plan()
                .measures()
                .iter()
                .any(|measure| {
                    measure.aggregation() == riffdb_contract_ir::ProjectionAggregation::Mean
                });
        let mut state: Option<(
            CanonicalRecord,
            Vec<riffdb_storage_api::ProjectionMeanAccumulatorV1>,
            CommitSequence,
        )> = None;
        if let Some(base_seq) = self.source_base
            && frontier >= FrontierPosition::AppliedThrough(base_seq)
            && let Some(row) = self
                .repository
                .read_generation_source_row(self.schema, self.generation, key)
                .map_err(map_replay_scan_error)?
        {
            if requires_mean_accumulators && row.mean_accumulators().is_empty() {
                return Err(ReplayError::from(ProjectionRecoveryError::new(
                    ProjectionRecoveryErrorKind::Integrity,
                )));
            }
            state = Some((
                row.measures().clone(),
                row.mean_accumulators().to_vec(),
                row.last_changed_sequence(),
            ));
        }
        self.scan_through(frontier, |commit| {
            let evaluated = self.evaluate(commit)?;
            if let Some(delta) = evaluated.grouped_deltas().get(key) {
                let (measures, mean_accumulators) = match state.as_ref() {
                    None => (delta.clone(), evaluated.group_mean_accumulators(key)?),
                    Some((current, current_means, _)) => {
                        evaluated.combine_with_prior(key, current, current_means)?
                    }
                };
                state = Some((measures, mean_accumulators, commit.commit_sequence()));
            }
            Ok(ScanDirective::Continue)
        })?;
        Ok(state)
    }

    fn find_commit(&self, target: CommitSequence) -> Result<StoredCommitRecordV1, ReplayError> {
        let mut found = None;
        self.scan_through(FrontierPosition::AppliedThrough(target), |commit| {
            if commit.commit_sequence() == target {
                found = Some(commit.clone());
                Ok(ScanDirective::Stop)
            } else {
                Ok(ScanDirective::Continue)
            }
        })?;
        found.ok_or_else(|| {
            ReplayError::from(ProjectionEvaluationError::new(
                ProjectionEvaluationErrorKind::MissingCommit,
            ))
        })
    }

    fn evaluate(
        &self,
        commit: &StoredCommitRecordV1,
    ) -> Result<EvaluatedProjectionCommit, ReplayError> {
        evaluate_projection_commit(self.resolved, self.schema.clone(), self.generation, commit)
            .map_err(ReplayError::from)
    }

    fn scan_through(
        &self,
        target: FrontierPosition,
        mut visit: impl FnMut(&StoredCommitRecordV1) -> Result<ScanDirective, ReplayError>,
    ) -> Result<(), ReplayError> {
        if target == FrontierPosition::BeforeFirst {
            return Ok(());
        }
        if target > self.expected_authoritative_head {
            return Err(ReplayError::from(ProjectionRecoveryError::new(
                ProjectionRecoveryErrorKind::Integrity,
            )));
        }
        if let Some(base_seq) = self.source_base
            && target <= FrontierPosition::AppliedThrough(base_seq)
        {
            return Ok(());
        }
        let limit = StorageScanLimit::new(REPLAY_SCAN_PAGE_ROWS)
            .ok_or_else(|| ProjectionRecoveryError::new(ProjectionRecoveryErrorKind::Integrity))?;
        let mut request = match (self.source_base, self.expected_authoritative_head) {
            (Some(base_seq), FrontierPosition::AppliedThrough(inclusive_upper)) => {
                CommitScanRequest::continuing(base_seq, inclusive_upper, limit)
                    .map_err(map_storage_value_error)?
            }
            _ => CommitScanRequest::initial(limit),
        };
        loop {
            let page = self
                .repository
                .scan_commits(request)
                .map_err(map_replay_scan_error)?;
            if page.inclusive_upper() != self.expected_authoritative_head {
                // An initial scan captures the current head. A legal append
                // after the caller's capture invalidates its fence, not its
                // retained projection evidence. A continuation already binds
                // the original head; inconsistent continuation bytes still fail.
                if request.inclusive_upper().is_none() {
                    return Err(ReplayError::InitialFenceChanged);
                }
                return Err(ReplayError::from(ProjectionRecoveryError::new(
                    ProjectionRecoveryErrorKind::Integrity,
                )));
            }
            for charged in page.records() {
                let commit = charged.value();
                if FrontierPosition::AppliedThrough(commit.commit_sequence()) > target {
                    return Ok(());
                }
                if matches!(visit(commit)?, ScanDirective::Stop)
                    || FrontierPosition::AppliedThrough(commit.commit_sequence()) == target
                {
                    return Ok(());
                }
            }
            match page {
                CommitScanPageV1::Page {
                    next_after,
                    inclusive_upper,
                    ..
                } => {
                    let FrontierPosition::AppliedThrough(inclusive_upper) = inclusive_upper else {
                        return Err(ReplayError::from(ProjectionRecoveryError::new(
                            ProjectionRecoveryErrorKind::Integrity,
                        )));
                    };
                    request = CommitScanRequest::continuing(next_after, inclusive_upper, limit)
                        .map_err(map_storage_value_error)?;
                }
                CommitScanPageV1::ExactEnd { .. } => {
                    return Err(ReplayError::from(ProjectionEvaluationError::new(
                        ProjectionEvaluationErrorKind::MissingCommit,
                    )));
                }
            }
        }
    }
}

#[derive(Clone, Copy)]
enum ScanDirective {
    Continue,
    Stop,
}

fn predecessor(sequence: CommitSequence) -> FrontierPosition {
    if sequence == CommitSequence::first() {
        FrontierPosition::BeforeFirst
    } else {
        FrontierPosition::AppliedThrough(
            CommitSequence::new(sequence.get() - 1).expect("non-first predecessor is nonzero"),
        )
    }
}

fn nonempty_recovery_limit(
    count: usize,
    fallback: ProjectionRecoveryPageLimit,
) -> Result<ProjectionRecoveryPageLimit, ProjectionRecoveryError> {
    if count == 0 {
        return Ok(fallback);
    }
    let count = u16::try_from(count)
        .ok()
        .and_then(NonZeroU16::new)
        .ok_or_else(|| ProjectionRecoveryError::new(ProjectionRecoveryErrorKind::Integrity))?;
    ProjectionRecoveryPageLimit::new(count)
        .map_err(map_storage_value_error)
        .map_err(ProjectionRecoveryError::from)
}

fn continuation_progresses(
    prior: Option<&ProjectionRecoveryContinuationV1>,
    next: &ProjectionRecoveryContinuationV1,
) -> bool {
    match (prior, next) {
        (None, ProjectionRecoveryContinuationV1::Markers { .. })
        | (None, ProjectionRecoveryContinuationV1::Rows { after: None, .. })
        | (
            Some(ProjectionRecoveryContinuationV1::Markers { .. }),
            ProjectionRecoveryContinuationV1::Rows { after: None, .. },
        ) => true,
        (
            Some(ProjectionRecoveryContinuationV1::Markers { after: prior }),
            ProjectionRecoveryContinuationV1::Markers { after: next },
        ) => next > prior,
        (
            Some(ProjectionRecoveryContinuationV1::Rows {
                after: prior,
                validated_rows: prior_count,
            }),
            ProjectionRecoveryContinuationV1::Rows {
                after: next,
                validated_rows: next_count,
            },
        ) => {
            next_count > prior_count
                && match (prior, next) {
                    (None, Some(_)) => true,
                    (Some(prior), Some(next)) => next > prior,
                    (None | Some(_), None) => false,
                }
        }
        _ => false,
    }
}

#[cfg(test)]
mod p08_tests {
    use super::*;
    use riffdb_catalog::{ActiveCatalogSnapshot, ValidatedContractBundle};
    use riffdb_contract_compiler::compile_contract_source;
    use riffdb_storage_api::{
        ActiveCatalogPointerV1, AuthoritativeIndexScanPage, AuthoritativeIndexScanRequest,
        CatalogRepository, DeclaredOutcome, DurabilityMode, EncodedContentCharge, EncodedPageItem,
        ExecutablePlanRef, ReadDependencies, StorageError, StoredContractBundleV1,
        StoredDurableEventV1, StoredReadDependenciesV1, derive_event_hash_v1,
    };
    use riffdb_types::{
        ActorId, ActorKind, AdmittedActorContext, AggregateTypeId, CanonicalInputHash,
        CanonicalValue, ContractLineage, EventId, LogicalTime, OutcomeId, PartitionKeyBuilder,
        ProjectionIdentity, ProvenanceId, RequestId, TenantScope, Timestamp, hash_partition_key,
    };

    struct SimpleCatalogRepo {
        active: ActiveCatalogPointerV1,
        bundle: StoredContractBundleV1,
    }

    impl CatalogRepository for SimpleCatalogRepo {
        fn read_active_catalog(&self) -> Result<Option<ActiveCatalogPointerV1>, StorageError> {
            Ok(Some(self.active.clone()))
        }
        fn read_contract_bundle(
            &self,
            lineage: &ContractLineage,
            version: riffdb_types::ContractVersion,
        ) -> Result<Option<StoredContractBundleV1>, StorageError> {
            if self.bundle.lineage() == lineage && self.bundle.contract_version() == version {
                Ok(Some(self.bundle.clone()))
            } else {
                Ok(None)
            }
        }
    }

    struct MemCommitScan {
        commits: Vec<StoredCommitRecordV1>,
    }

    impl AuthoritativeScanReader for MemCommitScan {
        fn scan_commits(
            &self,
            request: CommitScanRequest,
        ) -> Result<CommitScanPageV1, StorageError> {
            let head = self
                .commits
                .last()
                .map_or(FrontierPosition::BeforeFirst, |c| {
                    FrontierPosition::AppliedThrough(c.commit_sequence())
                });
            let matching: Vec<EncodedPageItem<StoredCommitRecordV1>> = self
                .commits
                .iter()
                .filter(|c| {
                    request
                        .after()
                        .is_none_or(|after| c.commit_sequence() > after)
                })
                .cloned()
                .map(|c| {
                    EncodedPageItem::new(c, EncodedContentCharge::new(64).expect("nonzero charge"))
                })
                .collect();
            CommitScanPageV1::exact_end(request, head, matching).map_err(|_| {
                StorageError::new(
                    riffdb_storage_api::StorageErrorKind::InvariantViolation,
                    None,
                )
            })
        }

        fn scan_index(
            &self,
            _request: AuthoritativeIndexScanRequest,
        ) -> Result<AuthoritativeIndexScanPage, StorageError> {
            unreachable!("not used by recovery replay")
        }
    }

    impl ProjectionRecoveryRepository for MemCommitScan {
        fn scan_projection_controls(
            &self,
            _after: Option<&ProjectionIdentity>,
            _limit: ProjectionRecoveryPageLimit,
        ) -> Result<riffdb_storage_api::ProjectionControlScanV1, StorageError> {
            unreachable!("not used by replay unit test")
        }

        fn validate_projection_recovery_page(
            &self,
            _request: &ProjectionRecoveryValidationRequestV1,
        ) -> Result<ProjectionRecoveryValidationResultV1, StorageError> {
            unreachable!("not used by replay unit test")
        }
    }

    fn test_uuid(seed: u8) -> [u8; 16] {
        let mut bytes = [seed; 16];
        bytes[6] = 0x70 | (seed & 0x0f);
        bytes[8] = 0x80 | (seed & 0x3f);
        bytes
    }

    #[test]
    fn mid_commit_running_state_cap_crossing_falls_back_cleanly_for_all_keys() {
        let contract = r#"
contract P08RecoveryTest version 1 {
  entity Row {
    key (id: i64)
    field seen: u64
  }
  event Added {
    group: i64
    amount: i64
  }
  aggregate Rows {
    root Row
    partition_by id
    conflict_key (id)
  }
  command Add {
    input request_key: string<128>
    input id: i64
    input group: i64
    input amount: i64
    idempotency_key request_key
    create Row(id) as row else Exists { id: id }
    set row.seen = 1
    emit Added { group: group, amount: amount }
    return AddedOutcome { row: row }
  }
  projection Totals {
    source event Added
    key (group)
    measure item_count = count()
    measure total = sum(amount)
    frontier transactionally_ordered
  }
}
"#;
        let ir = compile_contract_source(contract).expect("compile contract");
        let validated =
            ValidatedContractBundle::from_compiler_bundle(ir).expect("validated bundle");
        let stored = validated.to_stored().expect("stored bundle");
        let catalog_repo = SimpleCatalogRepo {
            active: ActiveCatalogPointerV1::from_bundle(&stored),
            bundle: stored,
        };
        let active = ActiveCatalogSnapshot::read(&catalog_repo)
            .expect("load active")
            .expect("active catalog");
        let proj = validated
            .bundle()
            .projections()
            .first()
            .expect("projection");
        let identity = ProjectionIdentity::new(
            validated.lineage().clone(),
            proj.projection_id(),
            proj.plan_hash(),
        );
        let resolved = active.resolve_projection(&identity).expect("resolved");
        let schema = CheckedProjectionSchema::new(
            validated
                .bundle()
                .bound_projection_group_schema(proj.projection_id())
                .expect("bound schema"),
        );
        let event_schema = validated
            .bundle()
            .schema()
            .event(proj.source_event())
            .expect("event schema");
        let field_id = |name: &str| {
            event_schema
                .payload()
                .fields()
                .iter()
                .find(|f| f.name() == name)
                .expect("field")
                .id()
        };
        let group_f = field_id("group");
        let amount_f = field_id("amount");
        let cmd = validated.bundle().commands().first().expect("command");
        let make_commit = |seq: u64, pairs: &[(i64, i64)]| {
            let sequence = CommitSequence::new(seq).expect("nonzero seq");
            let plan = ExecutablePlanRef::new(
                validated.lineage().clone(),
                validated.contract_version(),
                validated.bundle_hash(),
                cmd.command_id(),
                cmd.plan_hash(),
            );
            let events: Vec<StoredDurableEventV1> = pairs
                .iter()
                .enumerate()
                .map(|(idx, (g, a))| {
                    let event_id = EventId::new(sequence, idx as u32);
                    let payload = CanonicalRecord::new(vec![
                        (group_f, CanonicalValue::I64(*g)),
                        (amount_f, CanonicalValue::I64(*a)),
                    ])
                    .expect("payload");
                    let et = proj.source_event();
                    let hash = derive_event_hash_v1(event_id, et, &payload).expect("hash");
                    StoredDurableEventV1::new(event_id, et, payload, hash).expect("event")
                })
                .collect();
            let event_ids = events.iter().map(StoredDurableEventV1::event_id).collect();
            let actor = AdmittedActorContext::new(
                ActorId::new("p08-test").expect("actor"),
                ActorKind::Service,
                TenantScope::Global,
                None,
            );
            let mut pk = PartitionKeyBuilder::new(AggregateTypeId::first());
            pk.push_i64(1).expect("pk");
            let partition_hash = hash_partition_key(pk.finish().expect("finish").as_bytes());
            let deps = StoredReadDependenciesV1::from_live(
                &ReadDependencies::new(Vec::new()).expect("deps"),
            )
            .expect("stored deps");
            StoredCommitRecordV1::new(
                sequence,
                RequestId::from_bytes(test_uuid(seq as u8)).expect("req"),
                plan,
                CanonicalInputHash::from_bytes([0x22; 32]),
                actor,
                LogicalTime::new(Timestamp::new(10_000, 0).expect("ts")),
                partition_hash,
                Vec::new(),
                deps,
                Vec::new(),
                events,
                DeclaredOutcome::new(
                    OutcomeId::first(),
                    CanonicalRecord::new(Vec::new()).expect("empty"),
                )
                .expect("outcome"),
                ProvenanceId::from_bytes(test_uuid((seq as u8).wrapping_add(0x40))).expect("prov"),
                event_ids,
                DurabilityMode::Memory,
            )
            .expect("commit")
        };

        // Commit 1 seeds groups 2 and 3. Commit 2 introduces NEW group 1 FIRST
        // (overflowing `running_byte_limit` on the very first key of commit 2!)
        // and then updates existing groups 2 and 3. Because group 1 is processed
        // before groups 2 and 3, an unfixed implementation that cleared `running`
        // mid-commit would lose `Present(seq1)` for groups 2 and 3!
        let c1 = make_commit(1, &[(2, 20), (3, 30)]);
        let c2 = make_commit(2, &[(1, 100), (2, 5), (3, 7)]);
        let repo = MemCommitScan {
            commits: vec![c1, c2],
        };
        let seq1 = CommitSequence::new(1).expect("seq1");
        let seq2 = CommitSequence::new(2).expect("seq2");
        let head = FrontierPosition::AppliedThrough(seq2);

        // Run once uncapped (ground truth) and once with a cap that fits the
        // 2 entries from commit 1 but overflows on the VERY FIRST key of commit 2!
        let mut uncapped = FencedReplay::new(
            &repo,
            &resolved,
            &schema,
            ProjectionGeneration::first(),
            head,
            head,
            None,
        );
        let expected_c2 = uncapped.replay_apply_request(seq2).expect("uncapped c2");

        let mut capped = FencedReplay::new(
            &repo,
            &resolved,
            &schema,
            ProjectionGeneration::first(),
            head,
            head,
            None,
        );
        // Set limit so commit 1 (groups 2 & 3) fits, then group 1 (first key in commit 2) overflows!
        let _ = capped.replay_apply_request(seq1).expect("capped c1");
        assert!(!capped.running_capped);
        capped.running_byte_limit = capped.running_bytes;
        let actual_c2 = capped.replay_apply_request(seq2).expect("capped c2");
        assert!(capped.running_capped, "commit 2 must trigger cap crossing");
        assert_eq!(
            actual_c2.apply_hash(),
            expected_c2.apply_hash(),
            "mid-commit cap crossing on first key must preserve Present(seq1) for subsequent keys 2 and 3"
        );
        // Verify groups 2 and 3 both kept Present(seq1) rather than being emitted as Absent.
        let present_count = actual_c2
            .row_updates()
            .iter()
            .filter(|u| u.prior() == ProjectionRowPrior::Present(seq1))
            .count();
        assert_eq!(present_count, 2);
        let absent_count = actual_c2
            .row_updates()
            .iter()
            .filter(|u| u.prior() == ProjectionRowPrior::Absent)
            .count();
        assert_eq!(absent_count, 1);
    }
}
