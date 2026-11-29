//! Iterative `Changelog V3` delta catch-up applier for online contract migrations
//! (`ADR-0352` Decision 1.3, `MIG-022`).

use std::collections::{BTreeMap, BTreeSet};

use riffdb_catalog::{MigrationFinding, PreparedMigrationRow, ValidatedMigrationPlan};
use riffdb_projection::{MigrationProjectionBuildPort, MigrationProjectionCandidates};
use riffdb_storage_api::{
    AuthoritativeNamespaceV1, CATCH_UP_LAGGING_NONCONVERGING_BATCH_THRESHOLD,
    CUTOVER_MAX_LAG_COMMITS, ChangelogAttributionV3, ChangelogHistoryPointV3, EntityTarget,
    MAX_DELTA_CATCH_UP_COMMITS_PER_BATCH, MigrationCutover, MigrationStageError,
    OnlineMigrationDeltaEntityChangeV1, OnlineMigrationDeltaPriorCleanupV1,
    OnlineMigrationDeltaResolvedActionV1, OnlineMigrationDeltaResolvedTransactionV1,
    OnlineMigrationDeltaSliceV1, OnlineMigrationDeltaStagePort, StoredEntityRecordV1,
};
use riffdb_types::{AdministrationSequence, ContractMigrationValidationDigest, ProjectionId};

use super::{NoProjectionBuilder, final_validation_digest, validate_stage_identity};

/// Stateful lag convergence tracker across iterative `CatchingUp` batches (`MIG-022`).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct MigrationDeltaCatchUpTracker {
    previous_lag_commits: Option<u64>,
    nonconverging_batches: u32,
}

impl MigrationDeltaCatchUpTracker {
    /// Creates a fresh catch-up lag tracker.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            previous_lag_commits: None,
            nonconverging_batches: 0,
        }
    }

    /// Observes the post-batch lag (`live_seq - stage_seq`) and batch length,
    /// returning whether `CatchUpLagging` should be surfaced without blocking `v1`.
    pub fn observe_batch(&mut self, batch_len: usize, lag_commits: u64) -> bool {
        if lag_commits <= CUTOVER_MAX_LAG_COMMITS {
            self.previous_lag_commits = Some(lag_commits);
            self.nonconverging_batches = 0;
            return false;
        }
        if batch_len == MAX_DELTA_CATCH_UP_COMMITS_PER_BATCH
            && self
                .previous_lag_commits
                .is_some_and(|prev| lag_commits >= prev)
        {
            self.nonconverging_batches = self.nonconverging_batches.saturating_add(1);
        } else if self
            .previous_lag_commits
            .is_some_and(|prev| lag_commits < prev)
        {
            self.nonconverging_batches = 0;
        }
        self.previous_lag_commits = Some(lag_commits);
        self.nonconverging_batches >= CATCH_UP_LAGGING_NONCONVERGING_BATCH_THRESHOLD
    }
}

/// Outcome of replaying one bounded `<= 64`-transaction `Changelog V3` delta slice (`MIG-022`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MigrationDeltaStepOutcome {
    /// More than `CUTOVER_MAX_LAG_COMMITS` (`32`) transactions remain; continue `CatchingUp`.
    CatchingUp {
        /// Stage V3 tail after this slice.
        stage_point: ChangelogHistoryPointV3,
        /// Live primary V3 tail observed for this slice.
        live_point: ChangelogHistoryPointV3,
        /// Cumulative delta application commits applied on the stage.
        delta_commits_applied: u64,
        /// Remaining `live_seq - stage_seq` lag.
        lag_commits: u64,
        /// Structured non-blocking saturation warning (`ADR-0352` Decision 1.3).
        catch_up_lagging: bool,
    },
    /// `live_seq - stage_seq <= CUTOVER_MAX_LAG_COMMITS` (`32`); projections and
    /// `<stage>.locator.riffsnapshot` are refreshed and ready for `CuttingOver`.
    Converged {
        /// Stage V3 tail after this slice.
        stage_point: ChangelogHistoryPointV3,
        /// Live primary V3 tail observed for this slice.
        live_point: ChangelogHistoryPointV3,
        /// Cumulative delta application commits applied on the stage.
        delta_commits_applied: u64,
        /// Remaining `live_seq - stage_seq` lag (`<= 32`).
        lag_commits: u64,
        /// Rebuilt/caught-up successor projection IDs.
        required_projections: Vec<ProjectionId>,
        /// Updated validation digest covering live entity count + projection readiness.
        validation_digest: ContractMigrationValidationDigest,
    },
}

/// Commit-owned delta catch-up coordinator (`ADR-0352` Decision 1.3, `MIG-022`).
pub struct MigrationDeltaCatchUpApplier;

impl MigrationDeltaCatchUpApplier {
    /// Replays one bounded `<= 64`-transaction `Changelog V3` delta slice without projections.
    pub fn apply_slice<S: OnlineMigrationDeltaStagePort>(
        plan: &ValidatedMigrationPlan,
        stage: &mut S,
        slice: OnlineMigrationDeltaSliceV1,
        tracker: &mut MigrationDeltaCatchUpTracker,
    ) -> Result<MigrationDeltaStepOutcome, MigrationFinding> {
        Self::apply_slice_with_projection_builder(
            plan,
            stage,
            slice,
            tracker,
            &mut NoProjectionBuilder,
        )
    }

    /// Replays one bounded `<= 64`-transaction `Changelog V3` delta slice,
    /// passing every mutated `v1` entity post-image or deletion through
    /// `ValidatedMigrationPlan`, enforcing $O(1)$ unique and relationship
    /// invariants, and catching up successor projections on convergence (`MIG-022`).
    pub fn apply_slice_with_projection_builder<S, P>(
        plan: &ValidatedMigrationPlan,
        stage: &mut S,
        slice: OnlineMigrationDeltaSliceV1,
        tracker: &mut MigrationDeltaCatchUpTracker,
        projection_builder: &mut P,
    ) -> Result<MigrationDeltaStepOutcome, MigrationFinding>
    where
        S: OnlineMigrationDeltaStagePort,
        P: MigrationProjectionBuildPort,
    {
        validate_stage_identity(plan, stage)?;
        let current_point = stage
            .stage_delta_v3_point()
            .map_err(MigrationFinding::from_stage_error)?;
        if current_point != slice.stage_point_before() {
            return Err(MigrationFinding::from_stage_error(
                MigrationStageError::Integrity,
            ));
        }

        let batch_len = slice.transactions().len();
        let live_point = slice.live_point();
        let mut resolved_txns = Vec::with_capacity(batch_len);
        let mut latest_prepared_by_source: BTreeMap<EntityTarget, PreparedMigrationRow> =
            BTreeMap::new();
        let mut deleted_targets: BTreeSet<EntityTarget> = BTreeSet::new();

        for txn in slice.transactions() {
            if matches!(
                txn.receipt().attribution(),
                ChangelogAttributionV3::ContractMigrationCutover
                    | ChangelogAttributionV3::Promotion
                    | ChangelogAttributionV3::RestoreAnchor
            ) || txn.receipt().mutations().iter().any(|mutation| {
                matches!(
                    mutation.namespace().as_v1(),
                    Some(
                        AuthoritativeNamespaceV1::CatalogActive
                            | AuthoritativeNamespaceV1::ContractMigrations
                            | AuthoritativeNamespaceV1::ContractWriteRetirements
                    )
                )
            }) {
                return Err(MigrationFinding::from_stage_error(
                    MigrationStageError::Integrity,
                ));
            }
            let mut actions = Vec::with_capacity(txn.entity_changes().len());
            for change in txn.entity_changes() {
                match change {
                    OnlineMigrationDeltaEntityChangeV1::Upsert {
                        target,
                        v1_record,
                        v1_chain_head,
                    } => {
                        if v1_record.target() != target {
                            return Err(MigrationFinding::from_stage_error(
                                MigrationStageError::Integrity,
                            ));
                        }
                        let prepared = plan.prepare_delta_row(v1_record.clone())?;
                        let action = if prepared.is_retired() {
                            OnlineMigrationDeltaResolvedActionV1::Retired {
                                v1_source: v1_record.clone(),
                                v1_chain_head: v1_chain_head.clone(),
                            }
                        } else if let Some(post_image) = prepared.post_image() {
                            OnlineMigrationDeltaResolvedActionV1::Transformed {
                                v1_source: v1_record.clone(),
                                post_image: post_image.clone(),
                                rebuilt_indexes: prepared.rebuilt_indexes().to_vec(),
                                v1_chain_head: v1_chain_head.clone(),
                            }
                        } else {
                            OnlineMigrationDeltaResolvedActionV1::Unchanged {
                                v1_record: v1_record.clone(),
                                rebuilt_indexes: prepared.rebuilt_indexes().to_vec(),
                                v1_chain_head: v1_chain_head.clone(),
                            }
                        };
                        deleted_targets.remove(target);
                        latest_prepared_by_source.insert(target.clone(), prepared);
                        actions.push(action);
                    }
                    OnlineMigrationDeltaEntityChangeV1::Delete {
                        target,
                        v1_deleted_chain_head,
                    } => {
                        latest_prepared_by_source.remove(target);
                        deleted_targets.insert(target.clone());
                        actions.push(OnlineMigrationDeltaResolvedActionV1::Deleted {
                            target: target.clone(),
                            v1_deleted_chain_head: v1_deleted_chain_head.clone(),
                        });
                    }
                }
            }
            resolved_txns.push(OnlineMigrationDeltaResolvedTransactionV1::new(
                txn.receipt().clone(),
                actions,
            ));
        }

        let deleted_targets_vec = deleted_targets.iter().cloned().collect::<Vec<_>>();
        let prepared_upserts = latest_prepared_by_source.into_values().collect::<Vec<_>>();
        let post_checks = plan.build_delta_post_checks(&deleted_targets_vec, &prepared_upserts)?;

        let (stage_point, live_entity_count) = if resolved_txns.is_empty() {
            (
                current_point,
                stage
                    .migration_journal_state(plan.migration_bundle_hash())
                    .map_err(MigrationFinding::from_stage_error)?
                    .map_or(0, |j| j.checked_rows()),
            )
        } else {
            let mut cleanup_finding: Option<MigrationFinding> = None;
            let applied = stage.apply_resolved_delta_slice(
                resolved_txns,
                &post_checks,
                |prior_v1_row: &StoredEntityRecordV1| match plan
                    .prepare_delta_row(prior_v1_row.clone())
                {
                    Ok(prior_prepared) => {
                        let remove_stage_entity = if prior_prepared.is_retired() {
                            None
                        } else {
                            Some(prior_prepared.effective_target().clone())
                        };
                        let remove_rekeyed_chain_head =
                            if !prior_prepared.is_retired() && prior_prepared.is_rekeyed() {
                                Some(prior_prepared.effective_target().clone())
                            } else {
                                None
                            };
                        let obsolete_stage_indexes = prior_prepared
                            .rebuilt_indexes()
                            .iter()
                            .map(|entry| entry.key().clone())
                            .collect();
                        Ok(OnlineMigrationDeltaPriorCleanupV1 {
                            remove_stage_entity,
                            remove_rekeyed_chain_head,
                            obsolete_stage_indexes,
                        })
                    }
                    Err(finding) => {
                        cleanup_finding = Some(finding);
                        Err(MigrationStageError::Integrity)
                    }
                },
            );
            match applied {
                Ok(pair) => pair,
                Err(err) => {
                    if let Some(finding) = cleanup_finding {
                        return Err(finding);
                    }
                    return Err(MigrationFinding::from_stage_error(err));
                }
            }
        };

        // Re-verify post-apply for empty-slice edge cases (non-empty slices are
        // already atomically verified inside `apply_resolved_delta_slice` before commit).
        if !prepared_upserts.is_empty() && stage_point == current_point {
            plan.validate_delta_prepared_rows_post_apply(stage, &prepared_upserts)?;
        }

        let delta_commits_applied = stage
            .delta_commits_applied()
            .map_err(MigrationFinding::from_stage_error)?;
        let lag_commits = live_point
            .sequence()
            .get()
            .saturating_sub(stage_point.sequence().get());
        let catch_up_lagging = tracker.observe_batch(batch_len, lag_commits);

        if lag_commits > CUTOVER_MAX_LAG_COMMITS {
            return Ok(MigrationDeltaStepOutcome::CatchingUp {
                stage_point,
                live_point,
                delta_commits_applied,
                lag_commits,
                catch_up_lagging,
            });
        }

        let projections = MigrationProjectionCandidates::from_catalog_set(
            plan.rebuilt_projections(),
        )
        .map_err(|_| MigrationFinding::from_stage_error(MigrationStageError::LimitExceeded))?;
        // Successor projections are caught up through the stage's own applied
        // application frontier, not the snapshot's: every replayed delta
        // commit is history the projection must fold before cutover
        // (`ADR-0352` Decision 1.3). The snapshot frontier
        // (`migration_frozen_frontier`) only bounds the backfill build.
        let stage_frontier = stage_point.frontier().application();
        let projection_readiness = projections
            .rebuild(stage_frontier, projection_builder)
            .map_err(|_| MigrationFinding::from_stage_error(MigrationStageError::Integrity))?;
        let required_projections = projection_readiness.projection_ids();
        stage
            .refresh_online_ready_for_cutover(&required_projections)
            .map_err(MigrationFinding::from_stage_error)?;
        let semantic_digest = plan.delta_semantic_validation_digest(live_entity_count);
        let validation_digest = final_validation_digest(semantic_digest, &projection_readiness);

        Ok(MigrationDeltaStepOutcome::Converged {
            stage_point,
            live_point,
            delta_commits_applied,
            lag_commits,
            required_projections,
            validation_digest,
        })
    }

    /// Commits the final `ContractMigrationCutover` administration entry on a
    /// converged online stage (`stage_point == final_point`, `lag == 0`) inside
    /// `CuttingOver` (`ADR-0352` Decision 1.4, `MIG-015`, `MIG-022`).
    pub fn finalize_converged_cutover<S: OnlineMigrationDeltaStagePort>(
        plan: &ValidatedMigrationPlan,
        stage: &mut S,
        final_point: ChangelogHistoryPointV3,
        required_projections: Vec<ProjectionId>,
        validation_digest: ContractMigrationValidationDigest,
    ) -> Result<AdministrationSequence, MigrationFinding> {
        let cutover = Self::converged_cutover(
            plan,
            stage,
            final_point,
            required_projections,
            validation_digest,
        )?;
        let applied = stage
            .finalize_migration(cutover)
            .map_err(MigrationFinding::from_stage_error)?;
        Ok(applied.administration_sequence())
    }

    /// Checks a converged online stage exactly as
    /// [`Self::finalize_converged_cutover`] does and returns the
    /// `ContractMigrationCutover` it would commit, committing nothing. The
    /// primary's proposal composes `C` from it (`ADR-0380` decision 7).
    pub fn converged_cutover<S: OnlineMigrationDeltaStagePort>(
        plan: &ValidatedMigrationPlan,
        stage: &mut S,
        final_point: ChangelogHistoryPointV3,
        required_projections: Vec<ProjectionId>,
        validation_digest: ContractMigrationValidationDigest,
    ) -> Result<MigrationCutover, MigrationFinding> {
        validate_stage_identity(plan, stage)?;
        let stage_point = stage
            .stage_delta_v3_point()
            .map_err(MigrationFinding::from_stage_error)?;
        if stage_point != final_point {
            return Err(MigrationFinding::from_stage_error(
                MigrationStageError::Integrity,
            ));
        }
        if stage
            .has_unresolved_retiring_admissions()
            .map_err(MigrationFinding::from_stage_error)?
        {
            return Err(MigrationFinding::from_stage_error(
                MigrationStageError::PendingAdmission,
            ));
        }
        stage
            .validate_migration_stage_structure()
            .map_err(MigrationFinding::from_stage_error)?;
        let candidate = plan
            .candidate()
            .to_stored()
            .map_err(|_| MigrationFinding::from_stage_error(MigrationStageError::Integrity))?;
        Ok(MigrationCutover::new(
            plan.parent_bundle_hash(),
            candidate,
            plan.migration_bundle_hash(),
            required_projections,
            plan.parent_lineage_hashes().to_vec(),
            validation_digest,
        )
        .with_serving_floor_preservation(
            plan.preserves_serving_floor(),
            plan.canonical_migration_bundle().to_vec(),
        ))
    }
}
