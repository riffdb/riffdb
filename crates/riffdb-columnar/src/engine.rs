//! Columnar engine open, apply, query, checkpoint, and compact.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use riffdb_storage_api::{
    AuthoritativePointReader, AuthoritativeScanReader, ColumnarControlError, MAX_SCAN_PAGE_ENTRIES,
    StoredColumnarProjectionGenerationV1, StoredEntityRecordV1,
};
use riffdb_types::{FrontierPosition, ProjectionFrontier};

use crate::apply::{ApplyProgress, ApplyState, WorkerApplyOutcome};
use crate::checkpoint::{CheckpointDir, CheckpointError, ManifestV1};
use crate::definition::{DefinitionFingerprint, RegisteredDefinition};
use crate::error::ColumnarError;
use crate::hooks::ColumnarTestController;
use crate::outcome::{ColumnarOutcome, ProjectionBuilding, ProjectionReady};
#[cfg(any(test, feature = "test-fixtures"))]
use crate::query::query_snapshot;
use crate::query::{ColumnarQueryRequest, QueryResult};
use crate::store::{
    ColumnarSnapshot, LiveRow, OrgKey, PrimaryKeyBytes, WorkingState, project_cells,
};
use crate::{
    ColumnarProjectionSpecV1, PreparedColumnarGenerationV1, ValidatedColumnarV2Generation,
};

/// Bounded-page builder for one complete authoritative snapshot generation.
///
/// Pages remain private until [`Self::install`] atomically replaces an engine's
/// published state. A failed or interrupted build therefore cannot expose a
/// partial generation or advance its frontier.
pub struct ColumnarSnapshotRebuild {
    definition: RegisteredDefinition,
    working: WorkingState,
}

impl ColumnarSnapshotRebuild {
    /// Starts a private generation for one exact registered definition.
    #[must_use]
    pub fn new(definition: RegisteredDefinition) -> Self {
        Self {
            definition,
            working: WorkingState::default(),
        }
    }

    /// Adds one storage-bounded authoritative entity page.
    pub fn apply_page(&mut self, records: &[StoredEntityRecordV1]) -> Result<(), ColumnarError> {
        if records.len() > MAX_SCAN_PAGE_ENTRIES {
            return Err(ColumnarError::Integrity(
                "snapshot page exceeds storage bound",
            ));
        }
        for record in records {
            if record.target().entity_type_id() != self.definition.entity_type_id() {
                return Err(ColumnarError::Integrity("snapshot entity type mismatch"));
            }
            let null_fill = self.definition.null_fill_for_writer(
                record.written_by_contract(),
                record.schema_binding().bundle_hash(),
            );
            let (org_value, cells) = project_cells(
                record.fields().fields(),
                self.definition.projected_fields(),
                self.definition.org_scope_field(),
                null_fill,
            )?;
            let org = OrgKey::from_value(&org_value)?;
            let key =
                PrimaryKeyBytes::from_entity_key_bytes(record.target().key().as_bytes().to_vec());
            let row = LiveRow {
                entity_version: record.entity_version(),
                cells,
            };
            if let Some(existing) = self
                .working
                .delta
                .get(&org)
                .and_then(|delta| delta.get(&key))
                && existing.entity_version != row.entity_version
            {
                return Err(ColumnarError::Integrity("duplicate snapshot entity"));
            }
            self.working.upsert_live(org, key, row);
        }
        Ok(())
    }

    /// Atomically publishes the complete private generation at its exact
    /// authoritative snapshot frontier.
    pub fn install(
        mut self,
        engine: &mut ColumnarEngine,
        frontier: FrontierPosition,
    ) -> Result<(), ColumnarError> {
        if self.definition.fingerprint() != engine.definition.fingerprint() {
            return Err(ColumnarError::Integrity("snapshot definition mismatch"));
        }
        self.working.processed = frontier;
        let published = Arc::new(self.working.to_snapshot(frontier));
        engine.apply = ApplyState {
            definition: self.definition,
            working: self.working,
            published,
            deferred: std::collections::BTreeMap::new(),
            #[cfg(test)]
            publish_observer: None,
        };
        engine.has_published = true;
        Ok(())
    }
}

/// Options for opening a columnar projection directory.
#[derive(Clone, Debug)]
pub struct OpenOptions {
    /// Storage directory for segment files and MANIFEST.
    pub directory: PathBuf,
    /// History incarnation of the authoritative database (ADR-0072 / ADR-0086).
    ///
    /// Bound into every [`ProjectionFrontier`] returned by this engine so a
    /// restore can never satisfy a pre-restore causal token.
    pub history_incarnation: u64,
    /// `None` retains the legacy uncontrolled manifest behavior for fixtures.
    controlled_manifest: Option<Option<(u64, [u8; 32])>>,
}

impl OpenOptions {
    /// Opens under history incarnation `1` (bootstrap default).
    #[must_use]
    pub fn new(directory: impl Into<PathBuf>) -> Self {
        Self {
            directory: directory.into(),
            history_incarnation: 1,
            controlled_manifest: None,
        }
    }

    /// Sets the history incarnation used for frontier tokens.
    #[must_use]
    pub fn with_history_incarnation(mut self, history_incarnation: u64) -> Self {
        self.history_incarnation = history_incarnation;
        self
    }

    /// Selects only the exact control-bound immutable manifest, or no artifact.
    #[must_use]
    pub fn with_controlled_manifest(mut self, selected: Option<(u64, [u8; 32])>) -> Self {
        self.controlled_manifest = Some(selected);
        self
    }
}

/// Columnar projection engine (pull-based apply API).
pub struct ColumnarEngine {
    definition: RegisteredDefinition,
    apply: ApplyState,
    checkpoint: CheckpointDir,
    /// True after at least one successful publication (including empty at BeforeFirst after open with manifest).
    has_published: bool,
    /// Durable frontier from last successful checkpoint / open.
    durable_frontier: FrontierPosition,
    /// True once a MANIFEST describing this engine's durable state exists,
    /// either loaded at open or written by a checkpoint in this process.
    has_manifest: bool,
    /// History incarnation bound into published frontiers (immutable for engine life).
    history_incarnation: u64,
    /// V2 generations are immutable and may be queried but never advanced or
    /// checkpointed in place.
    writable_layout_v1: bool,
    validated_v1_reopen: Option<ValidatedV1Reopen>,
}

#[derive(Clone, Copy)]
struct ValidatedV1Reopen {
    artifact: (u64, [u8; 32]),
    frontier: FrontierPosition,
}

impl ColumnarEngine {
    /// Opens or creates a projection directory for `definition`.
    ///
    /// Fingerprint mismatch against an existing MANIFEST returns
    /// [`ColumnarError::Checkpoint`] with [`CheckpointError::FingerprintMismatch`];
    /// callers may map that to [`ColumnarOutcome::Invalid`].
    pub fn open(
        definition: RegisteredDefinition,
        options: OpenOptions,
    ) -> Result<Self, ColumnarError> {
        Self::open_reusing_snapshot(definition, options, None)
    }

    /// Opens a V1 projection directory while reusing verified immutable
    /// segments from an in-memory snapshot of the same controlled directory (`P-09`).
    pub fn open_reusing_snapshot(
        definition: RegisteredDefinition,
        options: OpenOptions,
        reusable: Option<&ColumnarSnapshot>,
    ) -> Result<Self, ColumnarError> {
        let controlled = options.controlled_manifest.is_some();
        let selected_artifact = options.controlled_manifest.flatten();
        let checkpoint = CheckpointDir::new(options.directory, controlled)?;
        let mut apply = ApplyState::new(definition.clone());
        let mut has_published = false;
        let mut durable_frontier = FrontierPosition::BeforeFirst;
        let mut has_manifest = false;
        let mut validated_v1_reopen = None;

        match checkpoint.load_manifest(options.controlled_manifest.flatten())? {
            None => {
                // Fresh directory: building until first publication after apply.
                // Sweep stray files from a checkpoint torn before the first
                // manifest rename (orphan segments, temp manifests) so a later
                // checkpoint can never collide with them.
                if !controlled {
                    checkpoint.sweep_stray_files()?;
                }
            }
            Some(manifest) => {
                if manifest.fingerprint != definition.fingerprint() {
                    return Err(ColumnarError::Checkpoint(
                        CheckpointError::FingerprintMismatch {
                            expected: definition.fingerprint(),
                            found: manifest.fingerprint,
                        },
                    ));
                }
                let working = checkpoint.open_from_manifest_reusing(
                    &manifest,
                    definition.fingerprint(),
                    reusable,
                )?;
                // Visible regresses to durable; replay will catch up.
                apply.working = working;
                apply.published = Arc::new(apply.working.to_snapshot(manifest.durable_frontier));
                has_published = true;
                durable_frontier = manifest.durable_frontier;
                has_manifest = true;
                if let Some(artifact) = selected_artifact {
                    validated_v1_reopen = Some(ValidatedV1Reopen {
                        artifact,
                        frontier: manifest.durable_frontier,
                    });
                }
            }
        }

        Ok(Self {
            definition,
            apply,
            checkpoint,
            has_published,
            durable_frontier,
            has_manifest,
            history_incarnation: options.history_incarnation,
            writable_layout_v1: true,
            validated_v1_reopen,
        })
    }

    /// Installs one already fully validated immutable V2 generation as a
    /// query-only engine. No request path reopens or revalidates its files.
    #[doc(hidden)]
    pub fn from_validated_v2(
        definition: RegisteredDefinition,
        generation: ValidatedColumnarV2Generation,
    ) -> Result<Self, ColumnarError> {
        if generation.root().definition_fingerprint() != definition.fingerprint() {
            return Err(ColumnarError::Integrity("V2 definition mismatch"));
        }
        let history_incarnation = generation.root().history_incarnation();
        let durable_frontier = generation.root().frontier();
        let snapshot = Arc::clone(generation.snapshot());
        let working = WorkingState {
            segments: snapshot.segments.clone(),
            delta: snapshot.delta.clone(),
            segment_masked: snapshot.segment_masked.clone(),
            processed: durable_frontier,
        };
        let checkpoint = CheckpointDir::validated_read_only(generation.directory().to_path_buf());
        Ok(Self {
            definition: definition.clone(),
            apply: ApplyState {
                definition,
                working,
                published: snapshot,
                deferred: std::collections::BTreeMap::new(),
                #[cfg(test)]
                publish_observer: None,
            },
            checkpoint,
            has_published: true,
            durable_frontier,
            has_manifest: true,
            history_incarnation,
            writable_layout_v1: false,
            validated_v1_reopen: None,
        })
    }

    /// Mints a process-bound control witness only from this exact controlled
    /// V1 reopen and a matching compiler-bound specification/pointer.
    #[doc(hidden)]
    pub fn prepared_v1_generation(
        &self,
        spec: &ColumnarProjectionSpecV1,
        generation: StoredColumnarProjectionGenerationV1,
        process_generation: [u8; 16],
    ) -> Result<PreparedColumnarGenerationV1, ColumnarControlError> {
        let validated = self.validated_v1_reopen.ok_or(ColumnarControlError)?;
        crate::prepared_generation::validate_v1_pointer_shape(&generation)?;
        if generation
            .artifact()
            .map(|artifact| (artifact.length(), artifact.checksum()))
            != Some(validated.artifact)
            || generation.frontier() != validated.frontier
            || generation.history_incarnation() != self.history_incarnation
            || generation.definition_fingerprint() != self.definition.fingerprint()
        {
            return Err(ColumnarControlError);
        }
        PreparedColumnarGenerationV1::from_validated(spec, generation, process_generation)
    }

    /// Returns the exact immutable V1 artifact validated when this controlled
    /// engine was opened. Query-only V2 and uncontrolled engines return none.
    #[doc(hidden)]
    #[must_use]
    pub fn controlled_v1_artifact_identity(&self) -> Option<(u64, [u8; 32])> {
        self.validated_v1_reopen.map(|validated| validated.artifact)
    }

    /// Reclaims controlled V1 manifests and segments not named by any durable
    /// pointer or still-live captured view.
    #[doc(hidden)]
    pub fn reclaim_controlled_v1_artifacts(
        directory: &Path,
        retained: &[(u64, [u8; 32])],
    ) -> Result<(), ColumnarError> {
        CheckpointDir::reclaim_controlled_v1_artifacts(directory, retained, None)
            .map_err(ColumnarError::Checkpoint)
    }

    /// Test-only variant of controlled V1 reclamation with one fixed crash controller.
    #[doc(hidden)]
    pub fn reclaim_controlled_v1_artifacts_with_test_controller(
        directory: &Path,
        retained: &[(u64, [u8; 32])],
        controller: &ColumnarTestController,
    ) -> Result<(), ColumnarError> {
        CheckpointDir::reclaim_controlled_v1_artifacts(directory, retained, Some(controller))
            .map_err(ColumnarError::Checkpoint)
    }

    /// Installs a test controller for crash injection (never used in production).
    #[doc(hidden)]
    pub fn install_test_controller(&mut self, controller: ColumnarTestController) {
        self.checkpoint.install_controller(controller);
    }

    /// Registered definition.
    #[must_use]
    pub fn definition(&self) -> &RegisteredDefinition {
        &self.definition
    }

    /// History incarnation bound into frontiers returned by this engine.
    #[must_use]
    pub const fn history_incarnation(&self) -> u64 {
        self.history_incarnation
    }

    /// Published snapshot (may be empty before first publication).
    #[must_use]
    pub fn published_snapshot(&self) -> Arc<ColumnarSnapshot> {
        Arc::clone(&self.apply.published)
    }

    /// Processed frontier (may lead published during holdback).
    #[must_use]
    pub fn processed_frontier(&self) -> ProjectionFrontier {
        ProjectionFrontier::new(self.history_incarnation, self.apply.working.processed)
    }

    /// Published visible frontier.
    #[must_use]
    pub fn published_frontier(&self) -> ProjectionFrontier {
        ProjectionFrontier::new(
            self.history_incarnation,
            self.apply.published.visible_frontier,
        )
    }

    /// Durable checkpoint frontier.
    #[must_use]
    pub fn durable_frontier(&self) -> ProjectionFrontier {
        ProjectionFrontier::new(self.history_incarnation, self.durable_frontier)
    }

    /// Raw position of the published frontier (without incarnation wrapper).
    #[must_use]
    pub fn published_frontier_position(&self) -> FrontierPosition {
        self.apply.published.visible_frontier
    }

    /// Deferred-set size (observability for CP3).
    #[must_use]
    pub fn deferred_set_size(&self) -> usize {
        self.apply.deferred.len()
    }

    /// Cumulative segment-rewrite amplification since this engine was opened.
    #[must_use]
    pub const fn amplification(&self) -> crate::checkpoint::ColumnarAmplification {
        self.checkpoint.amplification()
    }

    /// Live row count across published segments and the working delta.
    ///
    /// Counts with repetition across segments, so it is an upper bound on
    /// distinct rows and an exact measure of per-checkpoint rewrite cost.
    #[must_use]
    pub fn resident_segment_rows(&self) -> u64 {
        self.apply
            .working
            .segments
            .iter()
            .map(|segment| segment.rows.len() as u64)
            .sum()
    }

    /// Pulls and applies all commits currently available from `reader`.
    pub fn apply_available(
        &mut self,
        reader: &(impl AuthoritativeScanReader + AuthoritativePointReader),
    ) -> Result<ApplyProgress, ColumnarError> {
        if !self.writable_layout_v1 {
            return Err(ColumnarError::InvalidState(
                "immutable V2 generation cannot apply in place",
            ));
        }
        let progress = self.apply.apply_available(reader)?;
        self.record_completed_apply(&progress);
        Ok(progress)
    }

    /// Applies the existing frozen catch-up pass for the production columnar
    /// worker, observing its server-owned stop token only after a complete
    /// nonterminal storage page and before the next page request.
    ///
    /// This workspace-internal seam is not re-exported by an application, SDK,
    /// transport, or operator surface. Ordinary callers use
    /// [`Self::apply_available`].
    #[doc(hidden)]
    pub fn apply_available_for_worker(
        &mut self,
        reader: &(impl AuthoritativeScanReader + AuthoritativePointReader),
        stop_before_next_page: impl FnMut() -> bool,
    ) -> Result<WorkerApplyOutcome, ColumnarError> {
        if !self.writable_layout_v1 {
            return Err(ColumnarError::InvalidState(
                "immutable V2 generation cannot apply in place",
            ));
        }
        let outcome = self
            .apply
            .apply_available_for_worker(reader, stop_before_next_page)?;
        match &outcome {
            WorkerApplyOutcome::Completed(progress) => self.record_completed_apply(progress),
            WorkerApplyOutcome::AbandonedUnpublished => {
                // A supersession holdback may already have published its exact
                // safe prefix. Preserve that publication while leaving the
                // later working delta private.
                if self.apply.published.visible_frontier > FrontierPosition::BeforeFirst {
                    self.has_published = true;
                }
            }
        }
        Ok(outcome)
    }

    fn record_completed_apply(&mut self, progress: &ApplyProgress) {
        if self.apply.published.visible_frontier != FrontierPosition::BeforeFirst
            || (progress.caught_up && self.apply.deferred.is_empty())
        {
            // First publication may remain BeforeFirst on empty log; mark ready
            // when we have published anything or caught up with empty deferred.
            if self.apply.published.visible_frontier > FrontierPosition::BeforeFirst
                || progress.caught_up
            {
                self.has_published = true;
            }
        }
        // Publication on empty log at BeforeFirst after catch-up.
        if progress.caught_up
            && self.apply.deferred.is_empty()
            && self.apply.published.visible_frontier == self.apply.working.processed
        {
            self.has_published = true;
        }
    }

    /// Lifecycle status for the current published state vs `head`.
    #[must_use]
    pub fn outcome(&self, head: FrontierPosition) -> ColumnarOutcome {
        if !self.has_published {
            return ColumnarOutcome::Building(ProjectionBuilding {
                applied_through: ProjectionFrontier::new(
                    self.history_incarnation,
                    self.apply.working.processed,
                ),
                head: ProjectionFrontier::new(self.history_incarnation, head),
            });
        }
        ColumnarOutcome::Ready(ProjectionReady {
            snapshot: Arc::clone(&self.apply.published),
            frontier: self.published_frontier(),
            head: ProjectionFrontier::new(self.history_incarnation, head),
            result: None,
        })
    }

    /// Fixture-only unfiltered query against the published snapshot for unit tests.
    #[cfg(any(test, feature = "test-fixtures"))]
    #[doc(hidden)]
    pub fn query(&self, request: &ColumnarQueryRequest) -> Result<QueryResult, ColumnarError> {
        if !self.has_published {
            return Err(ColumnarError::InvalidState("projection is still building"));
        }
        query_snapshot(&self.definition, &self.apply.published, request).map_err(Into::into)
    }

    /// Executes a policy-admitted query against the published snapshot.
    pub fn query_with_admission(
        &self,
        request: &ColumnarQueryRequest,
        admission: &riffdb_policy::AuthorizedProjectedRowAdmissionV1,
    ) -> Result<QueryResult, ColumnarError> {
        if !self.has_published {
            return Err(ColumnarError::InvalidState("projection is still building"));
        }
        crate::query::query_snapshot_with_policy_admission(
            &self.definition,
            &self.apply.published,
            request,
            admission,
        )
        .map_err(Into::into)
    }

    /// Checkpoints the race-free visible frontier to durable storage.
    ///
    /// Flushes delta into segment files (data fsync before manifest rename).
    ///
    /// # Errors
    ///
    /// Returns [`CheckpointError::HoldbackActive`] while a supersession
    /// holdback window is open (published behind processed or a non-empty
    /// deferred set): flushing the working delta then would persist
    /// applied-but-unpublished effects of a half-visible commit. Retry after
    /// the next apply pull applies the superseding commit.
    pub fn checkpoint(&mut self) -> Result<ManifestV1, ColumnarError> {
        if !self.writable_layout_v1 {
            return Err(ColumnarError::InvalidState(
                "immutable V2 generation cannot checkpoint in place",
            ));
        }
        self.ensure_no_holdback()?;
        let durable = self.apply.published.visible_frontier;
        // The worker forces a checkpoint on a poll cadence whether or not
        // anything changed. With an empty delta no segment is produced, the
        // retained inventory is unchanged, and the durable frontier has not
        // moved, so the manifest this would write is identical to the one
        // already on disk. Skip the write and its two fsyncs rather than
        // restating durable facts. Nothing that was durable becomes
        // non-durable: the skip is taken only when a manifest already records
        // exactly this state.
        if self.has_manifest
            && self.apply.working.delta.is_empty()
            && self.apply.working.segment_masked.is_empty()
            && self.durable_frontier == durable
        {
            return Ok(self.checkpoint.unchanged_manifest(
                &self.apply.working,
                self.definition.fingerprint(),
                durable,
            ));
        }
        // Only checkpoint at published frontier (race-free by D4).
        let manifest = self.checkpoint.checkpoint(
            &mut self.apply.working,
            self.definition.fingerprint(),
            durable,
        )?;
        // After checkpoint, published snapshot should reflect emptied delta + new segments.
        self.apply.published = Arc::new(self.apply.working.to_snapshot(durable));
        self.durable_frontier = durable;
        self.has_manifest = true;
        Ok(manifest)
    }

    /// Compacts the working delta into segments at the frozen published frontier (D10).
    ///
    /// Result-invariant: logical query results at the frontier are unchanged.
    /// Each org is rewritten to one segment; superseded segment files are swept
    /// on the next open.
    ///
    /// # Errors
    ///
    /// Refuses with [`CheckpointError::HoldbackActive`] during a holdback
    /// window, exactly like [`Self::checkpoint`].
    pub fn compact(&mut self) -> Result<(), ColumnarError> {
        if !self.writable_layout_v1 {
            return Err(ColumnarError::InvalidState(
                "immutable V2 generation cannot compact in place",
            ));
        }
        self.ensure_no_holdback()?;
        let frontier = self.apply.published.visible_frontier;
        let _ = self.checkpoint.checkpoint(
            &mut self.apply.working,
            self.definition.fingerprint(),
            frontier,
        )?;
        self.apply.published = Arc::new(self.apply.working.to_snapshot(frontier));
        self.durable_frontier = frontier;
        self.has_manifest = true;
        Ok(())
    }

    /// Refuses durability operations while published lags processed or a
    /// deferral is outstanding (the working delta then holds effects beyond
    /// the published frontier — flushing would persist a half-applied commit).
    fn ensure_no_holdback(&self) -> Result<(), ColumnarError> {
        let published = self.apply.published.visible_frontier;
        let processed = self.apply.working.processed;
        if published != processed || !self.apply.deferred.is_empty() {
            return Err(ColumnarError::Checkpoint(CheckpointError::HoldbackActive {
                published,
                processed,
                deferred: self.apply.deferred.len(),
            }));
        }
        Ok(())
    }

    /// Definition fingerprint.
    #[must_use]
    pub fn fingerprint(&self) -> DefinitionFingerprint {
        self.definition.fingerprint()
    }

    /// Storage directory.
    #[must_use]
    pub fn directory(&self) -> &std::path::Path {
        self.checkpoint.root()
    }
}
