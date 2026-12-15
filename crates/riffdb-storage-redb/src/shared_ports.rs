//! Shared handles for the activated redb port bundle.
//!
//! Mutation exclusion is the exclusive mutation gate, not handle uniqueness.
//! Readers obtained through [`RedbOperationalPorts::shared_ports`] never take a
//! process-wide lock around storage access and never expose `&mut self` ports.

use std::sync::Arc;

use redb::{ReadableDatabase, ReadableTable};
use riffdb_columnar::{PreparedColumnarGenerationRepository, PreparedColumnarGenerationV1};
use riffdb_storage_api::{
    ActiveCatalogPointerV1, ActiveQueryModulePointerV1, AdmissionLookupResultV1,
    AdmissionRepository, AdmissionRequestV1, AdmissionResultV1, ApplicationCommandTransactionPort,
    AuditedAdmissionRepository, AuditedAdmissionRequestV1, AuditedAdmissionResultV1,
    AuthoritativeEntityPartitionScanPage, AuthoritativeEntityPartitionScanRequest,
    AuthoritativeIndexScanPage, AuthoritativeIndexScanRequest, AuthoritativePointReader,
    AuthoritativeScanReader, CapabilityAdministrationTransactionPort, CapabilityCreateCandidateV1,
    CapabilityInventoryPageV1, CapabilityInventoryReader, CapabilityLookupResult, CapabilityReader,
    CapabilityRevokeCandidateV1, CatalogRepository, ColumnarProjectionControlRepository,
    ColumnarProjectionControlWriteResultV1, ColumnarProjectionFailureReasonV1,
    ColumnarProjectionLayoutV1, ColumnarProjectionReplayLimitsV1,
    ColumnarProjectionRetentionRepository, CommitScanPageV1, CommitScanRequest,
    DeferredCommandEpochPort, EntityTarget, ExecutionFailureAdmissionResult,
    ExecutionFailureTransitionPort, ExecutionFailureTransitionRequestV1,
    FilteredAuthoritativeIndexScanPage, FilteredAuthoritativeIndexScanRequest,
    FilteredAuthoritativeScanReader, FreshColumnarProjectionControlV1, IdempotencyIdentity,
    IdempotencyLookupCandidatesV1, OutboxClaimV1, OutboxDeadLetterV1, OutboxPageLimit,
    OutboxRenewV1, OutboxRepository, OutboxRetryV1, OutboxStatusReadResultV1, OutboxSucceedV1,
    OutboxTransitionResultV1, PendingOutboxScanV1, ProjectionApplySnapshot,
    ProjectionApplySnapshotReader, ProjectionApplySnapshotRequest, ProjectionControlScanV1,
    ProjectionQueryReader, ProjectionQueryRequest, ProjectionQueryResult,
    ProjectionRecoveryPageLimit, ProjectionRecoveryRepository,
    ProjectionRecoveryValidationRequestV1, ProjectionRecoveryValidationResultV1, ProjectionStatus,
    QueryModuleRepository, ReadSnapshot, SagaCoordinationRepository, SnapshotReader,
    SnapshotRequest, StorageError, StorageErrorKind, StorageScanLimit, StoredCapabilityRecordV1,
    StoredColumnarProjectionControlV1, StoredCommitRecordV1, StoredContractBundleV1,
    StoredContractMigrationEdgeV1, StoredDurableEventV1, StoredEntityRecordV1, StoredOutcomeV1,
    StoredProvenanceRecordV1, StoredQueryModuleV1, StoredVectorProjectionControlV1,
    UndeliveredOutboxStatusScanRequestV1, UndeliveredOutboxStatusScanV1, VectorEvidenceIndexPageV1,
    VectorEvidenceIndexRepository, VectorEvidenceIndexScanRequestV1, VectorObservationCountsV1,
    VectorObservationRepository, VectorObservationTargetV1, VectorProjectionControlRepository,
    VectorProjectionControlWriteResultV1, VectorProjectionSourceV1,
};
use riffdb_types::{
    CapabilityId, CapabilityTokenDigest, ColumnarProjectionSourceV1, ColumnarProjectionSpecHashV1,
    CommitSequence, ContractBundleHash, ContractLineage, ContractVersion, DefinitionFingerprint,
    EventId, FrontierPosition, ProjectionIdentity, ProvenanceId, QueryModuleHash,
    SagaAdmissionStorageOutcomeV1, SagaCasOutcomeV1, SagaCompareExpectedV1, SagaId,
    StoredSagaInstanceV2, Timestamp,
};

use crate::store::{RedbOperationalPorts, SharedRedb};

/// Cloneable handle over one activated redb database. Mutations through this
/// handle still use the storage mutation gate.
///
/// Obtained only via [`RedbOperationalPorts::shared_ports`]. Implements every
/// `&self` semantic storage port by constructing a temporary
/// [`RedbOperationalPorts`] that shares the same underlying database. Mutation
/// exclusion remains the exclusive mutation gate, not handle uniqueness.
#[derive(Clone)]
pub struct RedbSharedPorts(Arc<SharedRedb>);

/// What [`RedbSharedPorts::seal_for_held_cutover`] found under the
/// sole-writer lease.
#[derive(Debug)]
pub enum CutoverSealOutcome<T> {
    /// The tail was `P`: the store flag is set and the critical section ran.
    Sealed(T),
    /// The store committed past `P`, or is write-fenced: nothing was set.
    TailMoved,
    /// The tail was `P`, but the caller's time check refused before
    /// anything was set (`ADR-0380` Amendment 3 item 3): nothing was set.
    Late,
}

impl RedbSharedPorts {
    /// Checks whether the shared saga schedule contains claimable work.
    pub fn has_claimable_saga(&self) -> Result<bool, StorageError> {
        self.operational().has_claimable_saga()
    }

    /// Reads the earliest eligible wakeup from the shared saga schedule.
    pub fn next_saga_wakeup_at(&self) -> Result<Option<Timestamp>, StorageError> {
        self.operational().next_saga_wakeup_at()
    }

    /// Current count of every undelivered intent, including claims, scheduled
    /// retries and dead letters. Delivered intents are excluded. This counts
    /// the durable `OUTBOX_PENDING` ranges of one composite view (ADR-0420
    /// Amendment 1), proportional to the backlog; it never scans history,
    /// drains, changes a hold or supplies deletion authority.
    #[doc(hidden)]
    pub fn pending_outbox_delivery_count(&self) -> Result<u64, StorageError> {
        self.operational().pending_outbox_delivery_count()
    }

    /// Graph-owned attempt count, sum and maximum microseconds for each closed
    /// outbox writer stage. Concurrent samples are diagnostic, not atomic
    /// completion receipts. Begin-held includes the other begin stages.
    #[doc(hidden)]
    pub fn outbox_stage_census_v1(&self) -> [[u64; 3]; crate::OUTBOX_NATIVE_STAGES_V1] {
        self.0.outbox_stage_census.snapshot()
    }

    /// Reads the current snapshot-visible application frontier, deriving and
    /// validating it once per immutable read root.
    #[doc(hidden)]
    pub fn read_application_frontier(&self) -> Result<Option<CommitSequence>, StorageError> {
        self.operational()
            .begin_composite_read()?
            .application_frontier()
    }

    /// Returns the already validated application frontier when the current read
    /// root is resident and its frontier cell has already been populated.
    #[doc(hidden)]
    #[must_use]
    pub fn try_cached_application_frontier(&self) -> Option<Option<CommitSequence>> {
        self.read_application_frontier().ok()
    }

    /// The instance identity of this open store, which every replication role
    /// state written for it records (`ADR-0398` decision 4).
    #[doc(hidden)]
    pub fn read_store_instance_id(&self) -> Result<riffdb_types::StoreInstanceId, StorageError> {
        let access = self.operational().begin_composite_read()?;
        let transaction: &redb::ReadTransaction = match &access {
            crate::store::RedbReadAccess::Current(root)
            | crate::store::RedbReadAccess::Durable(root) => root,
            crate::store::RedbReadAccess::Composite(view) => view.checkpoint_root(),
        };
        crate::follower_lifecycle::required_store_instance(transaction)
    }

    /// Reads the current snapshot-visible V3 changelog history state (`ADR-0353`).
    #[doc(hidden)]
    pub fn read_current_history_state_v3(
        &self,
    ) -> Result<riffdb_storage_api::ChangelogHistoryStateV3, StorageError> {
        let access = self.operational().begin_composite_read()?;
        crate::changelog_v3_cursor::capture_history_position_v1(&access)
    }

    /// Proves that every local V3 receipt strictly after `handoff_point` through
    /// `local_tail` is strictly a non-mutating hold, primary fence, or standalone
    /// service-audit receipt (zero divergent commands, sagas, outbox transitions,
    /// consumer mutations, or administrative state changes).
    #[doc(hidden)]
    pub fn verify_post_handoff_receipts_hold_or_fence_only_v3(
        &self,
        lineage: riffdb_storage_api::ChangelogLineageV3,
        handoff_point: riffdb_storage_api::ChangelogHistoryPointV3,
        local_tail: riffdb_storage_api::ChangelogHistoryPointV3,
    ) -> Result<bool, StorageError> {
        use riffdb_storage_api::{
            AuthoritativeNamespaceV1 as N, AuthoritativeNamespaceV3, ChangelogAttributionV3,
            ReplicationAuthorityClassV1, ReplicationTransferV1,
        };
        if local_tail.sequence() == handoff_point.sequence() {
            return Ok(local_tail == handoff_point);
        }
        if local_tail.sequence() < handoff_point.sequence()
            || local_tail.frontier().application() != handoff_point.frontier().application()
        {
            return Ok(false);
        }
        let pin = self.operational().published_changelog_snapshot_v3()?;
        let mut cursor = match pin.changelog_receipts_v3(lineage, handoff_point) {
            Ok(cursor) => cursor,
            Err(riffdb_storage_api::ChangelogCursorErrorV3::Storage(err)) => return Err(err),
            Err(_) => return Ok(false),
        };
        let is_control_only_mutation = |mutation: &riffdb_storage_api::AuthoritativeMutationV3| {
            let ns = mutation.namespace();
            ns == AuthoritativeNamespaceV3::from(N::NextChangelogTransaction)
                || ns == AuthoritativeNamespaceV3::from(N::ChangelogHistoryState)
                || ns.class()
                    == ReplicationAuthorityClassV1::ReplicationControl(
                        ReplicationTransferV1::SourceOnly,
                    )
                || ns.table()
                    == redb::TableHandle::name(&crate::layout::VALIDATED_PREFIX_ENTITY_HEADS)
                || matches!(
                    ns.metadata_key(),
                    Some(
                        crate::layout::META_CLEAN_CLOSE_LIFECYCLE
                            | crate::layout::META_VALIDATED_PREFIX_CHECKPOINT
                    )
                )
        };
        let is_audit_only_mutation = |mutation: &riffdb_storage_api::AuthoritativeMutationV3| {
            let ns = mutation.namespace();
            if ns == AuthoritativeNamespaceV3::from(N::Audit)
                || ns == AuthoritativeNamespaceV3::from(N::AuditByRequest)
                || ns == AuthoritativeNamespaceV3::from(N::AuditByRequestLocators)
            {
                return mutation.expected_hash().is_none();
            }
            ns == AuthoritativeNamespaceV3::from(N::NextAdministrationSequence)
                || is_control_only_mutation(mutation)
        };
        let mut saw_tail = false;
        while let Some(receipt) = match cursor.next_receipt() {
            Ok(receipt) => receipt,
            Err(riffdb_storage_api::ChangelogCursorErrorV3::Storage(err)) => return Err(err),
            Err(_) => return Ok(false),
        } {
            if receipt.binding().covered_frontier.application()
                != receipt.binding().predecessor_frontier.application()
            {
                return Ok(false);
            }
            let allowed = match receipt.attribution() {
                ChangelogAttributionV3::ReplicationSourceHold
                | ChangelogAttributionV3::PrimaryFence
                | ChangelogAttributionV3::CleanClose
                | ChangelogAttributionV3::DirtyActivation => {
                    receipt.mutations().iter().all(is_control_only_mutation)
                }
                // A promotion retirement is audit-only: its Audit row, its
                // request-index row and the administration allocator (ADR-0379);
                // an epoch step is its Audit row and the allocator (ADR-0403).
                ChangelogAttributionV3::JournaledServiceAudit
                | ChangelogAttributionV3::DirectApplicationOrServiceAuditGroup
                | ChangelogAttributionV3::PromotionRetirement
                | ChangelogAttributionV3::EpochStep => {
                    receipt.mutations().iter().all(is_audit_only_mutation)
                }
                _ => false,
            };
            if !allowed {
                return Ok(false);
            }
            if receipt.binding().sequence == local_tail.sequence() {
                saw_tail = true;
                break;
            }
        }
        Ok(saw_tail)
    }

    /// Returns whether at least `required_followers` quorum voters in `progress`
    /// have durably acknowledged `target` (treating trailing pure
    /// `ReplicationSourceHold` receipts with unchanged frontier as already
    /// acknowledged, matching ack-churn suppression in `store_changelog_source_control`).
    #[doc(hidden)]
    pub fn has_quorum_acknowledged_changelog_point_v3(
        &self,
        progress: &riffdb_storage_api::ReplicationSourceProgressV3,
        target: riffdb_storage_api::ChangelogHistoryPointV3,
        required_followers: std::num::NonZeroU32,
    ) -> Result<bool, StorageError> {
        let Some(kth) = progress.kth_follower_acknowledged(required_followers) else {
            return Ok(false);
        };
        if kth.sequence() >= target.sequence() {
            return Ok(true);
        }
        if kth.frontier() != target.frontier() {
            return Ok(false);
        }
        let delta = target.sequence().get().saturating_sub(kth.sequence().get());
        if delta > 256 {
            return Ok(false);
        }
        let pin = self.operational().published_changelog_snapshot_v3()?;
        let mut cursor = match pin.changelog_receipts_v3(progress.history().lineage(), kth) {
            Ok(cursor) => cursor,
            Err(riffdb_storage_api::ChangelogCursorErrorV3::Storage(err)) => return Err(err),
            Err(_) => return Ok(false),
        };
        let mut saw_target = false;
        while let Some(receipt) = match cursor.next_receipt() {
            Ok(receipt) => receipt,
            Err(riffdb_storage_api::ChangelogCursorErrorV3::Storage(err)) => return Err(err),
            Err(_) => return Ok(false),
        } {
            if receipt.attribution()
                != riffdb_storage_api::ChangelogAttributionV3::ReplicationSourceHold
            {
                return Ok(false);
            }
            if receipt.binding().sequence == target.sequence() {
                saw_target = true;
                break;
            }
        }
        Ok(saw_target)
    }
}

impl RedbSharedPorts {
    pub(crate) fn new(shared: Arc<SharedRedb>) -> Self {
        Self(shared)
    }

    /// [`RedbOperationalPorts::read_commit_remembering`].
    #[doc(hidden)]
    pub fn read_commit_remembering(
        &self,
        sequence: CommitSequence,
        segments: &crate::RedbSegmentMemo,
    ) -> Result<Option<StoredCommitRecordV1>, StorageError> {
        self.operational()
            .read_commit_remembering(sequence, segments)
    }

    /// [`RedbOperationalPorts::read_durable_event_remembering`].
    #[doc(hidden)]
    pub fn read_durable_event_remembering(
        &self,
        event_id: EventId,
        segments: &crate::RedbSegmentMemo,
    ) -> Result<Option<StoredDurableEventV1>, StorageError> {
        self.operational()
            .read_durable_event_remembering(event_id, segments)
    }

    /// Temporary operational view for trait delegation inside this crate only.
    ///
    /// Not public: callers outside this crate must use the `&self` port traits
    /// implemented on [`RedbSharedPorts`]. Concurrent writers still serialize on
    /// the mutation gate, not handle uniqueness.
    #[must_use]
    pub(crate) fn operational(&self) -> RedbOperationalPorts {
        RedbOperationalPorts {
            shared: Arc::clone(&self.0),
        }
    }

    /// Captures the published durable view the replication source frames
    /// from, read-only, for sizing a follower's lag in frame bytes
    /// (`ADR-0380` decision 2). Never the writer.
    pub fn published_changelog_snapshot_v3(
        &self,
    ) -> Result<Arc<dyn riffdb_storage_api::PublishedDurableSnapshot>, StorageError> {
        self.operational().published_changelog_snapshot_v3()
    }

    /// Opens the ADR-0182 background scrub over this shared read handle: the
    /// complete exact-end walk on a pinned MVCC snapshot, holding no mutation
    /// lease while the writer stays live.
    pub fn begin_background_scrub(
        &self,
        inputs: riffdb_storage_api::StartupValidationInputs,
    ) -> Result<crate::startup::RedbBackgroundScrubSession, riffdb_storage_api::StorageError> {
        crate::startup::begin_background_scrub_on_shared(&self.0, inputs)
    }

    pub(crate) fn create_online_snapshot_backup(
        &self,
        backup_directory: &std::path::Path,
        build: &riffdb_storage_api::BackupBuildMetadataV1,
    ) -> Result<riffdb_storage_api::OfflineBackupManifestV1, StorageError> {
        crate::backup::create_online_snapshot_backup(&self.0, backup_directory, build)
    }

    /// Runs the complete structural, retained-history, and catalog-semantic
    /// integrity scrub over a pinned snapshot of this live shared handle
    /// without draining or closing the live `RedbStore` (`ADR-0336` Decision 2).
    pub fn run_online_integrity_scrub(
        &self,
        inputs: riffdb_storage_api::StartupValidationInputs,
    ) -> Result<crate::startup::OfflineIntegrityScrubReceiptV1, StorageError> {
        crate::startup::run_online_integrity_scrub_on_shared(&self.0, inputs)
    }

    /// Observes the current replication source progress over a composite read
    /// view without holding a mutation lease (`ADR-0337` Decision 1).
    pub fn observe_replication_source_progress_v3(
        &self,
    ) -> Result<
        riffdb_storage_api::ReplicationSourceProgressV3,
        riffdb_storage_api::ChangelogCursorErrorV3,
    > {
        let access = self.operational().begin_composite_read()?;
        crate::changelog_v3_cursor::progress::observe(&access)
    }

    /// Observes the current replication source progress over a composite read
    /// view, filtering quorum acknowledgement rankings to configured voter hold
    /// IDs when provided (`ADR-0337` Decision 1).
    pub fn observe_replication_source_progress_for_voters_v3(
        &self,
        voters: Option<&[riffdb_storage_api::ReplicationSourceHoldIdV1]>,
    ) -> Result<
        riffdb_storage_api::ReplicationSourceProgressV3,
        riffdb_storage_api::ChangelogCursorErrorV3,
    > {
        let access = self.operational().begin_composite_read()?;
        crate::changelog_v3_cursor::progress::observe_for_voters(&access, voters)
    }

    /// Observes source progress for release (`ADR-0413` Amendment 1
    /// decisions 1 and 2): the follower population and history as
    /// [`Self::observe_replication_source_progress_for_voters_v3`] does, but
    /// the acknowledgement ranking holds only `acknowledged`, the points this
    /// primary process counted in memory, each counted only under the exact
    /// current lineage and epoch it was received under. A persisted hold never
    /// counts toward a release.
    pub fn observe_replication_source_release_progress_v3(
        &self,
        voters: Option<&[riffdb_storage_api::ReplicationSourceHoldIdV1]>,
        acknowledged: &[(
            riffdb_storage_api::ReplicationSourceHoldIdV1,
            riffdb_storage_api::ChangelogLineageV3,
            riffdb_storage_api::ChangelogHistoryPointV3,
        )],
    ) -> Result<
        riffdb_storage_api::ReplicationSourceProgressV3,
        riffdb_storage_api::ChangelogCursorErrorV3,
    > {
        let access = self.operational().begin_composite_read()?;
        crate::changelog_v3_cursor::progress::observe_counting(
            &access,
            voters,
            crate::changelog_v3_cursor::progress::Counting::InMemory(acknowledged),
        )
    }

    /// Observes source progress for health and statistics (`ADR-0413`
    /// Amendment 1 decision 5): each follower's in-memory point once it has
    /// acknowledged to this process under the current epoch, its persisted
    /// hold before that.
    pub fn observe_replication_source_health_progress_v3(
        &self,
        voters: Option<&[riffdb_storage_api::ReplicationSourceHoldIdV1]>,
        acknowledged: &[(
            riffdb_storage_api::ReplicationSourceHoldIdV1,
            riffdb_storage_api::ChangelogLineageV3,
            riffdb_storage_api::ChangelogHistoryPointV3,
        )],
    ) -> Result<
        riffdb_storage_api::ReplicationSourceProgressV3,
        riffdb_storage_api::ChangelogCursorErrorV3,
    > {
        let access = self.operational().begin_composite_read()?;
        crate::changelog_v3_cursor::progress::observe_counting(
            &access,
            voters,
            crate::changelog_v3_cursor::progress::Counting::InMemoryElsePersisted(acknowledged),
        )
    }

    /// Binds the points this store's replication source counts in memory
    /// (`ADR-0413` Amendment 1 decisions 1 and 2), so the registration
    /// maintenance step judges a follower's budget as health does (decision
    /// 5). A later composition over the same store replaces the binding;
    /// before any, every follower is judged from its persisted hold.
    pub fn bind_counted_acknowledgements(
        &self,
        source: Arc<dyn crate::CountedAcknowledgementSource>,
    ) {
        self.0.hold_advance_offers.bind_counted(source);
    }

    /// Whether a registration maintenance step is pending, judged as health
    /// is (`ADR-0413` Amendment 1 decision 5): from each follower's bound
    /// in-memory point once it has acknowledged to this process, its
    /// persisted hold before that. A hint only; the step revalidates under
    /// its own barrier.
    pub fn observe_registration_maintenance_pending_v3(
        &self,
    ) -> Result<bool, riffdb_storage_api::ChangelogCursorErrorV3> {
        let acknowledged = self.0.hold_advance_offers.counted();
        let access = self.operational().begin_composite_read()?;
        crate::changelog_v3_cursor::progress::observe_counting(
            &access,
            None,
            crate::changelog_v3_cursor::progress::Counting::InMemoryElsePersisted(&acknowledged),
        )
        .map(|progress| progress.registration_maintenance_pending())
    }

    /// Observes whether the target follower is registered and how many other
    /// registered followers of `voters` remain, in a single composite read for
    /// retirement gating (`D-09`).
    pub fn observe_follower_retire_assessment_for_voters_v3(
        &self,
        voters: Option<&[riffdb_storage_api::ReplicationSourceHoldIdV1]>,
        target_hold_id: riffdb_storage_api::ReplicationSourceHoldIdV1,
    ) -> Result<
        crate::changelog_v3_cursor::progress::FollowerRetireAssessmentV3,
        riffdb_storage_api::ChangelogCursorErrorV3,
    > {
        let access = self.operational().begin_composite_read()?;
        crate::changelog_v3_cursor::progress::observe_follower_retire_assessment_for_voters(
            &access,
            voters,
            target_hold_id,
        )
    }

    #[doc(hidden)]
    pub fn register_replication_source_hold_v3(
        &self,
        hold: riffdb_storage_api::ReplicationSourceHoldV1,
    ) -> Result<bool, riffdb_storage_api::ChangelogCursorErrorV3> {
        self.operational()
            .replication_source_control()
            .register(hold)
    }

    #[doc(hidden)]
    pub fn advance_replication_source_hold_v3(
        &self,
        hold: riffdb_storage_api::ReplicationSourceHoldV1,
    ) -> Result<bool, riffdb_storage_api::ChangelogCursorErrorV3> {
        self.operational()
            .replication_source_control()
            .advance_acknowledgement(hold)
    }

    /// Pins a non-V3-sequence-consuming online migration source hold at the
    /// current validated `Changelog V3` tail (`MIG-021`) so live V3 receipt and
    /// application-commit reclamation never prune `anchor_seq` while staging or
    /// delta catch-up is active.
    pub fn pin_online_migration_source_hold_v3(
        &self,
        hold_id: riffdb_storage_api::ReplicationSourceHoldIdV1,
    ) -> Result<
        (
            riffdb_storage_api::ChangelogHistoryStateV3,
            Option<CommitSequence>,
        ),
        riffdb_storage_api::ChangelogCursorErrorV3,
    > {
        let access = self.operational().begin_composite_read()?;
        let history = crate::changelog_v3_cursor::history(&access)?;
        let application_frontier = access.application_frontier()?;
        drop(crate::changelog_v3_cursor::open(
            &access,
            history.lineage(),
            history.tail(),
        )?);
        self.0.derived_source_pins.register_migration_hold(
            hold_id,
            history.lineage(),
            history.tail(),
            application_frontier,
        )?;
        Ok((history, application_frontier))
    }

    /// Restores or advances an existing online migration source hold after a
    /// process restart or delta catch-up pass, proving that the requested V3
    /// point is still retained in `HISTORY`.
    pub fn restore_online_migration_source_hold_v3(
        &self,
        hold_id: riffdb_storage_api::ReplicationSourceHoldIdV1,
        lineage: riffdb_storage_api::ChangelogLineageV3,
        point: riffdb_storage_api::ChangelogHistoryPointV3,
        application_frontier: Option<CommitSequence>,
    ) -> Result<(), riffdb_storage_api::ChangelogCursorErrorV3> {
        let access = self.operational().begin_composite_read()?;
        let current = crate::changelog_v3_cursor::history(&access)?;
        if current.lineage() != lineage {
            return Err(riffdb_storage_api::ChangelogCursorErrorV3::ForeignLineage);
        }
        drop(crate::changelog_v3_cursor::open(&access, lineage, point)?);
        self.0.derived_source_pins.register_migration_hold(
            hold_id,
            lineage,
            point,
            application_frontier,
        )?;
        Ok(())
    }

    /// Releases an online migration source hold when migration completes,
    /// aborts, or fails closed (`MIG-021`, `MIG-022`).
    pub fn release_online_migration_source_hold_v3(
        &self,
        hold_id: &riffdb_storage_api::ReplicationSourceHoldIdV1,
    ) -> Result<bool, StorageError> {
        self.0.derived_source_pins.release_migration_hold(hold_id)
    }

    /// Inspects an active online migration source hold registered on this handle.
    pub fn online_migration_source_hold_v3(
        &self,
        hold_id: &riffdb_storage_api::ReplicationSourceHoldIdV1,
    ) -> Result<
        Option<(
            riffdb_storage_api::ChangelogLineageV3,
            riffdb_storage_api::ChangelogHistoryPointV3,
            Option<CommitSequence>,
        )>,
        StorageError,
    > {
        Ok(self
            .0
            .derived_source_pins
            .migration_hold(hold_id)?
            .map(|entry| (entry.lineage, entry.point, entry.application_frontier)))
    }

    /// Reads up to `MAX_DELTA_CATCH_UP_COMMITS_PER_BATCH` (`64`) committed V3
    /// delta transactions after `stage_point` over the composite read view (`MIG-022`).
    pub fn read_online_migration_delta_slice(
        &self,
        lineage: riffdb_storage_api::ChangelogLineageV3,
        stage_point: riffdb_storage_api::ChangelogHistoryPointV3,
    ) -> Result<riffdb_storage_api::OnlineMigrationDeltaSliceV1, StorageError> {
        crate::migration_stage::delta_stage::read_delta_slice_from_shared(
            &self.operational(),
            lineage,
            stage_point,
        )
    }

    /// Returns whether any `IDEMPOTENCY_PENDING` admission rows currently exist
    /// across the checkpoint + journal suffix (`MIG-022`).
    pub fn has_pending_idempotency_admissions(&self) -> Result<bool, StorageError> {
        let access = self.operational().begin_composite_read()?;
        Ok(!access
            .read_range_to(
                crate::journal::JournalTable::IdempotencyPending,
                &[],
                None,
                1,
            )?
            .is_empty())
    }

    /// Checkpoints any `Group`-durability journal suffix on the live database
    /// inside `CuttingOver` after in-flight `v1` commits drain (`MIG-022`).
    pub fn flush_journal_checkpoint_for_online_cutover(&self) -> Result<(), StorageError> {
        self.operational().checkpoint_journal_suffix_for_migration()
    }

    /// Emits `OnlineMigrationPrepareV1` on `Changelog V3` (`MIG-023`) unless a
    /// `Prepare` or `Cutover` is already present for `operation_id`, binding
    /// `candidate_bundle`, `migration_bundle`, and the pre-prepare V3 point for
    /// follower staging. A retained `Abort` is replaced.
    pub fn emit_online_migration_prepare_v3(
        &self,
        database_id: riffdb_types::DatabaseId,
        operation_id: riffdb_types::ContractMigrationOperationId,
        input_hash: riffdb_types::ContractMigrationInputHash,
        artifacts: riffdb_storage_api::ContractMigrationArtifactsV1,
        candidate_bundle: &[u8],
        migration_bundle: &[u8],
    ) -> Result<(), StorageError> {
        let sync_key = crate::keys::encode_online_migration_sync_key(operation_id);
        let access = self.operational().begin_attributed_write(
            riffdb_storage_api::ChangelogAttributionV3::ContractMigrationBatch,
        )?;
        let transaction = access.transaction()?;
        {
            let table = transaction
                .open_table(crate::layout::CONTRACT_MIGRATION_JOURNAL)
                .map_err(crate::error::table_error)?;
            // A retained `Prepare` or `Cutover` is never replaced. An `Abort`
            // ended that attempt, so a later acceptance of the same operation
            // publishes a fresh `Prepare` at the current history point.
            if let Some(existing) = table
                .get(sync_key.as_slice())
                .map_err(crate::error::precommit_storage_error)?
                && !matches!(
                    riffdb_storage_api::OnlineMigrationReplicationEventV1::decode_canonical(
                        existing.value()
                    ),
                    Ok(riffdb_storage_api::OnlineMigrationReplicationEventV1::Abort(_))
                )
            {
                return Ok(());
            }
        }
        let history = {
            let read = self
                .0
                .database
                .begin_read()
                .map_err(crate::error::transaction_error)?;
            crate::changelog_v3_roots::read_checkpoint_roots(&read)?
                .ok_or_else(|| StorageError::new(StorageErrorKind::CorruptData, None))?
        };
        let prepare = riffdb_storage_api::OnlineMigrationPrepareV1::new(
            database_id,
            operation_id,
            input_hash,
            artifacts,
            history.tail(),
            candidate_bundle.to_vec(),
            migration_bundle.to_vec(),
        )
        .map_err(|_| StorageError::new(StorageErrorKind::LimitExceeded, None))?;
        let encoded = riffdb_storage_api::OnlineMigrationReplicationEventV1::Prepare(prepare)
            .encode_canonical()
            .map_err(|_| StorageError::new(StorageErrorKind::LimitExceeded, None))?;
        transaction
            .open_table(crate::layout::CONTRACT_MIGRATION_JOURNAL)
            .map_err(crate::error::table_error)?
            .insert(sync_key.as_slice(), encoded.as_slice())
            .map_err(crate::error::precommit_storage_error)?;
        access.commit()
    }

    /// Emits `OnlineMigrationAbortV1` on `Changelog V3` (`MIG-023`) when an
    /// active `Prepare` sync record exists for `operation_id`.
    pub fn emit_online_migration_abort_v3(
        &self,
        database_id: riffdb_types::DatabaseId,
        operation_id: riffdb_types::ContractMigrationOperationId,
        failure: Option<riffdb_storage_api::ContractMigrationReceiptFailureV1>,
    ) -> Result<(), StorageError> {
        let sync_key = crate::keys::encode_online_migration_sync_key(operation_id);
        let access = self.operational().begin_attributed_write(
            riffdb_storage_api::ChangelogAttributionV3::ContractMigrationBatch,
        )?;
        let transaction = access.transaction()?;
        let should_emit = {
            let table = transaction
                .open_table(crate::layout::CONTRACT_MIGRATION_JOURNAL)
                .map_err(crate::error::table_error)?;
            let existing = table
                .get(sync_key.as_slice())
                .map_err(crate::error::precommit_storage_error)?;
            match existing {
                Some(guard) => matches!(
                    riffdb_storage_api::OnlineMigrationReplicationEventV1::decode_canonical(
                        guard.value()
                    ),
                    Ok(riffdb_storage_api::OnlineMigrationReplicationEventV1::Prepare(_))
                ),
                None => false,
            }
        };
        if !should_emit {
            return Ok(());
        }
        let encoded = riffdb_storage_api::OnlineMigrationReplicationEventV1::Abort(
            riffdb_storage_api::OnlineMigrationAbortV1::new(database_id, operation_id, failure)
                .map_err(|_| StorageError::new(StorageErrorKind::InvariantViolation, None))?,
        )
        .encode_canonical()
        .map_err(|_| StorageError::new(StorageErrorKind::LimitExceeded, None))?;
        transaction
            .open_table(crate::layout::CONTRACT_MIGRATION_JOURNAL)
            .map_err(crate::error::table_error)?
            .insert(sync_key.as_slice(), encoded.as_slice())
            .map_err(crate::error::precommit_storage_error)?;
        access.commit()
    }

    /// Reads the store's durable history tail from a published checkpoint
    /// root. A primary at `Proposed` compares it with `P` before it writes
    /// `Activating` (`ADR-0380` decisions 1 and 10): any transaction after
    /// `P` has ended the attempt.
    pub fn changelog_history_tail_v3(
        &self,
    ) -> Result<riffdb_storage_api::ChangelogHistoryPointV3, StorageError> {
        let root = self.0.capture_checkpoint_root()?;
        crate::changelog_v3_roots::read_checkpoint_roots(&root)?
            .map(riffdb_storage_api::ChangelogHistoryStateV3::tail)
            .ok_or_else(|| StorageError::new(StorageErrorKind::CorruptData, None))
    }

    /// The `Activating` critical section of a held contract cutover
    /// (`ADR-0380` decisions 1, 5 and 10).
    ///
    /// Under the store's sole-writer lease, which every authoritative commit
    /// of this store takes, the coordinator's included, it publishes and
    /// checkpoints every submitted frame, reads the durable tail and compares
    /// it with `expected` (`P`). Only when they are equal does it set the
    /// reversible store flag that refuses every later authoritative write
    /// site and run `under_seal` (which sets the coordinator backstop and
    /// writes `Activating`) before the lease is released. So no transaction
    /// can land between the check and the durable `Activating` phase, and
    /// none can land after it. A write-fenced store, or one past `P`, is
    /// reported as [`CutoverSealOutcome::TailMoved`] with nothing set.
    ///
    /// The flag stays set when `under_seal` fails: `Activating` may already
    /// be durable, so the store fails closed.
    pub fn seal_for_held_cutover<T, E>(
        &self,
        expected: riffdb_storage_api::ChangelogHistoryPointV3,
        under_seal: impl FnOnce() -> Result<T, E>,
    ) -> Result<CutoverSealOutcome<Result<T, E>>, StorageError> {
        self.seal_for_held_cutover_in_time(expected, || true, under_seal)
    }

    /// As [`Self::seal_for_held_cutover`], with `in_time` asked under the
    /// lease once the tail is found at `P` and before anything is set: a
    /// refusal reports [`CutoverSealOutcome::Late`] with nothing set, so an
    /// attempt past its hold deadline never raises the store flag to the
    /// activation's level (`ADR-0380` Amendment 3 item 3).
    pub fn seal_for_held_cutover_in_time<T, E>(
        &self,
        expected: riffdb_storage_api::ChangelogHistoryPointV3,
        in_time: impl FnOnce() -> bool,
        under_seal: impl FnOnce() -> Result<T, E>,
    ) -> Result<CutoverSealOutcome<Result<T, E>>, StorageError> {
        let _lease = self.0.mutation_gate.acquire()?;
        if self
            .0
            .write_fenced
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Ok(CutoverSealOutcome::TailMoved);
        }
        self.0.publish_pending_journal_prefix()?;
        self.0.checkpoint_published_journal_suffix_for_barrier()?;
        if self.changelog_history_tail_v3()? != expected {
            return Ok(CutoverSealOutcome::TailMoved);
        }
        if !in_time() {
            return Ok(CutoverSealOutcome::Late);
        }
        self.0.cutover_seal.store(
            crate::store::CUTOVER_SEAL_ACTIVATING,
            std::sync::atomic::Ordering::SeqCst,
        );
        Ok(CutoverSealOutcome::Sealed(under_seal()))
    }

    /// Sets the store flag for a cutover that becomes `Proposed` (`ADR-0380`
    /// decision 5): from now every authoritative write site refuses
    /// retryably, except a primary fence with its own service audits, which
    /// ends the attempt by design (Amendment 1), and the proposal's own
    /// withdrawal, which clears the flag as it commits.
    pub fn seal_for_cutover_proposal(&self) {
        self.0.cutover_seal.store(
            crate::store::CUTOVER_SEAL_PROPOSED,
            std::sync::atomic::Ordering::SeqCst,
        );
    }

    /// Whether the store flag is set, for a `Proposed` or an `Activating`
    /// cutover (`ADR-0380` decision 5).
    #[must_use]
    pub fn is_cutover_sealed(&self) -> bool {
        self.0.cutover_sealed()
    }

    /// Clears the store flag. The swap calls it only once every writer of
    /// this predecessor has stopped, so that closing the store can record its
    /// clean close, which the rename then discards (`ADR-0380` decision 10);
    /// a proposal that ends without a withdrawal (a fenced predecessor)
    /// clears it too.
    pub fn release_cutover_seal(&self) {
        self.0.cutover_seal.store(
            crate::store::CUTOVER_SEAL_OPEN,
            std::sync::atomic::Ordering::SeqCst,
        );
    }

    /// Commits the withdrawal of cutover attempt `attempt` (`ADR-0380`
    /// decision 12): the operation's retained `Prepare` sync row is rewritten
    /// as sync event format 2, the same `Prepare` with `withdrawn_attempt`, in
    /// its own `ContractMigrationBatch` transaction. Returns `false`, writing
    /// nothing, when the row already names this attempt or a later one. Any
    /// other row (none, `Cutover` or `Abort`) refuses.
    pub fn emit_online_migration_withdrawal_v3(
        &self,
        operation_id: riffdb_types::ContractMigrationOperationId,
        attempt: std::num::NonZeroU64,
    ) -> Result<bool, StorageError> {
        let sync_key = crate::keys::encode_online_migration_sync_key(operation_id);
        let access = self.operational().begin_proposal_withdrawal_write()?;
        let transaction = access.transaction()?;
        let prepare = {
            let table = transaction
                .open_table(crate::layout::CONTRACT_MIGRATION_JOURNAL)
                .map_err(crate::error::table_error)?;
            let existing = table
                .get(sync_key.as_slice())
                .map_err(crate::error::precommit_storage_error)?
                .ok_or_else(|| StorageError::new(StorageErrorKind::InvariantViolation, None))?;
            match riffdb_storage_api::OnlineMigrationReplicationEventV1::decode_canonical(
                existing.value(),
            ) {
                Ok(riffdb_storage_api::OnlineMigrationReplicationEventV1::Prepare(prepare))
                    if prepare.operation_id() == operation_id =>
                {
                    prepare
                }
                Ok(_) => {
                    return Err(StorageError::new(
                        StorageErrorKind::InvariantViolation,
                        None,
                    ));
                }
                Err(_) => return Err(StorageError::new(StorageErrorKind::CorruptData, None)),
            }
        };
        if prepare
            .withdrawn_attempt()
            .is_some_and(|withdrawn| withdrawn >= attempt)
        {
            access.abort()?;
            self.clear_proposed_cutover_seal();
            return Ok(false);
        }
        let encoded = riffdb_storage_api::OnlineMigrationReplicationEventV1::Prepare(
            prepare
                .with_withdrawn_attempt(attempt)
                .map_err(|_| StorageError::new(StorageErrorKind::InvariantViolation, None))?,
        )
        .encode_canonical()
        .map_err(|_| StorageError::new(StorageErrorKind::LimitExceeded, None))?;
        transaction
            .open_table(crate::layout::CONTRACT_MIGRATION_JOURNAL)
            .map_err(crate::error::table_error)?
            .insert(sync_key.as_slice(), encoded.as_slice())
            .map_err(crate::error::precommit_storage_error)?;
        access.commit()?;
        // The withdrawal is the transaction after `P`: the flag that held
        // every other writer back is cleared as it commits (`ADR-0380`
        // decisions 5 and 12).
        self.clear_proposed_cutover_seal();
        crate::migration_stage::cutover_stage::cutover_edge(
            crate::migration_stage::cutover_stage::CutoverEdge::WithdrawalCommitted,
        );
        Ok(true)
    }

    /// Clears a `Proposed` store flag once the withdrawal committed; an
    /// `Activating` flag is never cleared here.
    fn clear_proposed_cutover_seal(&self) {
        let _ = self.0.cutover_seal.compare_exchange(
            crate::store::CUTOVER_SEAL_PROPOSED,
            crate::store::CUTOVER_SEAL_OPEN,
            std::sync::atomic::Ordering::SeqCst,
            std::sync::atomic::Ordering::SeqCst,
        );
    }

    pub(crate) fn shared_redb(&self) -> &Arc<SharedRedb> {
        &self.0
    }

    /// Locates the committed `ContractMigrationCutover` V3 changelog point for
    /// `administration_sequence` by scanning retained `HISTORY` in reverse
    /// order, stopping as soon as the administration frontier drops below
    /// `administration_sequence` (`ADR-0380` decision 15).
    pub fn find_contract_migration_cutover_point(
        &self,
        administration_sequence: riffdb_types::AdministrationSequence,
    ) -> Result<Option<riffdb_storage_api::ChangelogHistoryPointV3>, StorageError> {
        use redb::ReadableDatabase as _;
        use redb::ReadableTable as _;
        let read = self
            .0
            .database
            .begin_read()
            .map_err(crate::error::transaction_error)?;
        let table = match read.open_table(crate::changelog_v3_activation::HISTORY) {
            Ok(table) => table,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
            Err(err) => return Err(crate::error::table_error(err)),
        };
        let mut iter = table
            .iter()
            .map_err(crate::error::precommit_storage_error)?;
        while let Some(entry) = iter.next_back() {
            let (_, value) = entry.map_err(crate::error::precommit_storage_error)?;
            let receipt = crate::history_stub::decode_history_value(value.value())?;
            let covered_admin = receipt.binding().covered_frontier.administration();
            if receipt.attribution()
                == riffdb_storage_api::ChangelogAttributionV3::ContractMigrationCutover
                && covered_admin == Some(administration_sequence)
            {
                let point = riffdb_storage_api::ChangelogHistoryPointV3::from_receipt(&receipt)
                    .map_err(|_| StorageError::new(StorageErrorKind::CorruptData, None))?;
                return Ok(Some(point));
            }
            if covered_admin.is_none_or(|seq| seq < administration_sequence) {
                break;
            }
        }
        Ok(None)
    }

    #[doc(hidden)]
    pub fn record_application_commit_sequence_for_test(
        &self,
        commit_sequence: CommitSequence,
    ) -> Result<riffdb_storage_api::ChangelogHistoryStateV3, StorageError> {
        let access = self.operational().begin_attributed_write(
            riffdb_storage_api::ChangelogAttributionV3::DirectApplicationOrServiceAuditGroup,
        )?;
        let next_seq = commit_sequence
            .get()
            .checked_add(1)
            .and_then(CommitSequence::new)
            .ok_or_else(|| StorageError::new(StorageErrorKind::InvariantViolation, None))?;
        let encoded = riffdb_storage_api::proto_codec::encode_application_sequence_allocator_v1(
            riffdb_storage_api::ApplicationSequenceAllocator::Next(next_seq),
        )
        .map_err(crate::error::codec_error)?;
        access
            .transaction()?
            .open_table(crate::layout::META)?
            .insert(crate::layout::META_APPLICATION_SEQUENCE, encoded.as_bytes())
            .map_err(crate::error::precommit_storage_error)?;
        access.commit()?;
        let read = self
            .0
            .database
            .begin_read()
            .map_err(crate::error::transaction_error)?;
        crate::changelog_v3_roots::validate_retained_history(&read)?
            .ok_or_else(|| StorageError::new(StorageErrorKind::CorruptData, None))
    }

    /// Reloads the active catalog pair from the bounded root proven during
    /// clean-close startup. It is unavailable on every other startup path.
    #[doc(hidden)]
    pub fn load_clean_startup_active_catalog(
        &self,
    ) -> Result<Option<(ActiveCatalogPointerV1, StoredContractBundleV1)>, StorageError> {
        if !self
            .0
            .bounded_startup
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(StorageError::new(
                StorageErrorKind::InvariantViolation,
                None,
            ));
        }
        let transaction = self
            .0
            .database
            .begin_read()
            .map_err(crate::error::transaction_error)?;
        crate::clean_close::load_bound_active_catalog(&transaction)
    }

    /// Loads every active query-module pointer and its matching module body.
    ///
    /// Used by the process view at construction so idempotent re-activation after
    /// restart does not integrity-fail on a cold empty view.
    pub fn load_active_query_modules(
        &self,
    ) -> Result<Vec<(ActiveQueryModulePointerV1, StoredQueryModuleV1)>, StorageError> {
        crate::administration::load_active_query_modules(&self.operational())
    }
}

impl std::fmt::Debug for RedbSharedPorts {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("RedbSharedPorts([SHARED_READ])")
    }
}

impl AdmissionRepository for RedbSharedPorts {
    fn admit_or_resolve(
        &self,
        request: AdmissionRequestV1,
    ) -> Result<AdmissionResultV1, StorageError> {
        AdmissionRepository::admit_or_resolve(&self.operational(), request)
    }

    fn admit_or_resolve_group(
        &self,
        requests: Vec<AdmissionRequestV1>,
    ) -> Result<Vec<AdmissionResultV1>, StorageError> {
        AdmissionRepository::admit_or_resolve_group(&self.operational(), requests)
    }

    fn lookup_admission(
        &self,
        candidates: IdempotencyLookupCandidatesV1,
    ) -> Result<AdmissionLookupResultV1, StorageError> {
        AdmissionRepository::lookup_admission(&self.operational(), candidates)
    }

    fn lookup_admission_group(
        &self,
        candidates: Vec<IdempotencyLookupCandidatesV1>,
    ) -> Result<Vec<AdmissionLookupResultV1>, StorageError> {
        AdmissionRepository::lookup_admission_group(&self.operational(), candidates)
    }
}

impl AuditedAdmissionRepository for RedbSharedPorts {
    fn admit_or_resolve_audited_group(
        &self,
        requests: Vec<AuditedAdmissionRequestV1>,
    ) -> Result<Vec<AuditedAdmissionResultV1>, StorageError> {
        AuditedAdmissionRepository::admit_or_resolve_audited_group(&self.operational(), requests)
    }
}

impl SnapshotReader for RedbSharedPorts {
    fn read_snapshot(&self, request: SnapshotRequest) -> Result<ReadSnapshot, StorageError> {
        SnapshotReader::read_snapshot(&self.operational(), request)
    }

    fn read_snapshot_group(
        &self,
        requests: Vec<SnapshotRequest>,
    ) -> Result<Vec<ReadSnapshot>, StorageError> {
        SnapshotReader::read_snapshot_group(&self.operational(), requests)
    }

    fn read_decided_snapshot_group(
        &self,
        requests: Vec<(
            SnapshotRequest,
            Option<&mut dyn riffdb_storage_api::SnapshotObservationDecider>,
        )>,
    ) -> Result<Vec<ReadSnapshot>, StorageError> {
        SnapshotReader::read_decided_snapshot_group(&self.operational(), requests)
    }
}

impl ApplicationCommandTransactionPort for RedbSharedPorts {
    type EmptyBatch = <RedbOperationalPorts as ApplicationCommandTransactionPort>::EmptyBatch;

    fn begin_empty_batch(&self) -> Result<Self::EmptyBatch, StorageError> {
        ApplicationCommandTransactionPort::begin_empty_batch(&self.operational())
    }

    fn await_write_headroom(
        &self,
        lane: riffdb_storage_api::WriteAdmissionLane,
        wait: &riffdb_storage_api::WriteAdmissionWait,
    ) -> Result<(), StorageError> {
        ApplicationCommandTransactionPort::await_write_headroom(&self.operational(), lane, wait)
    }
}

impl DeferredCommandEpochPort for RedbSharedPorts {
    type Epoch = <RedbOperationalPorts as DeferredCommandEpochPort>::Epoch;

    fn begin_deferred_command_epoch_within(
        &self,
        wait: &riffdb_storage_api::WriteAdmissionWait,
    ) -> Result<Self::Epoch, StorageError> {
        DeferredCommandEpochPort::begin_deferred_command_epoch_within(&self.operational(), wait)
    }
}

impl ExecutionFailureTransitionPort for RedbSharedPorts {
    type Rechecked = <RedbOperationalPorts as ExecutionFailureTransitionPort>::Rechecked;

    fn begin_execution_failure(
        &self,
        request: ExecutionFailureTransitionRequestV1,
    ) -> Result<ExecutionFailureAdmissionResult<Self::Rechecked>, StorageError> {
        ExecutionFailureTransitionPort::begin_execution_failure(&self.operational(), request)
    }
}

impl CatalogRepository for RedbSharedPorts {
    fn read_active_catalog(&self) -> Result<Option<ActiveCatalogPointerV1>, StorageError> {
        CatalogRepository::read_active_catalog(&self.operational())
    }

    fn read_contract_bundle(
        &self,
        lineage: &ContractLineage,
        contract_version: ContractVersion,
    ) -> Result<Option<StoredContractBundleV1>, StorageError> {
        CatalogRepository::read_contract_bundle(&self.operational(), lineage, contract_version)
    }

    fn read_contract_migration_edge(
        &self,
        predecessor: ContractBundleHash,
    ) -> Result<Option<StoredContractMigrationEdgeV1>, StorageError> {
        CatalogRepository::read_contract_migration_edge(&self.operational(), predecessor)
    }

    fn read_contract_migration_bundle(
        &self,
        migration: riffdb_types::MigrationBundleHash,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        CatalogRepository::read_contract_migration_bundle(&self.operational(), migration)
    }

    fn read_serving_floor_version(
        &self,
        lineage: &ContractLineage,
    ) -> Result<Option<ContractVersion>, StorageError> {
        CatalogRepository::read_serving_floor_version(&self.operational(), lineage)
    }
}

impl VectorObservationRepository for RedbSharedPorts {
    fn read_vector_observation(
        &self,
        target: &VectorObservationTargetV1,
    ) -> Result<Option<VectorObservationCountsV1>, StorageError> {
        VectorObservationRepository::read_vector_observation(&self.operational(), target)
    }

    fn read_vector_health_observation(
        &self,
        lineage: &ContractLineage,
    ) -> Result<Option<riffdb_storage_api::VectorHealthObservationV1>, StorageError> {
        VectorObservationRepository::read_vector_health_observation(&self.operational(), lineage)
    }

    fn read_vector_health_observation_with_probe(
        &self,
        lineage: &ContractLineage,
    ) -> Result<riffdb_storage_api::VectorHealthObservationReadV1, StorageError> {
        use riffdb_storage_api::VectorHealthObservationReadV1 as Read;
        // One capture serves both reads, so a first vector write cannot commit
        // between the absent health row and the probe.
        let access = self.operational().begin_composite_read()?;
        let key = crate::keys::encode_vector_health_observation_key(lineage)
            .map_err(|_| StorageError::new(StorageErrorKind::InvariantViolation, None))?;
        if let Some(bytes) =
            access.read_value(crate::journal::JournalTable::VectorObservations, &key)?
        {
            let decoded = riffdb_storage_api::decode_vector_health_observation_v1(&bytes)
                .map_err(crate::error::codec_error)?;
            return Ok(Read::Present(decoded.into_parts().0));
        }
        Ok(
            if lineage_partition_observation_present(&access, lineage)? {
                Read::MissingCrossLink
            } else {
                Read::Empty
            },
        )
    }
}

/// ADR-0136 Amendment 1 decision 2: whether any partition observation row
/// exists under `lineage`, by one overlay-aware first-key read, never a count.
/// Partition rows are keyed by the length-prefixed lineage, so neither the
/// zero-prefixed health row nor a lineage that is a byte-prefix of this one
/// falls in the range.
fn lineage_partition_observation_present(
    access: &crate::store::RedbReadAccess,
    lineage: &ContractLineage,
) -> Result<bool, StorageError> {
    let prefix = crate::keys::encode_vector_observation_lineage_prefix(lineage)
        .map_err(|_| StorageError::new(StorageErrorKind::InvariantViolation, None))?;
    let upper = prefix_upper_bound(&prefix);
    Ok(!access
        .read_range_to(
            crate::journal::JournalTable::VectorObservations,
            &prefix,
            upper.as_deref(),
            1,
        )?
        .is_empty())
}

/// The least key greater than every key starting with `prefix`, or `None`
/// when no such bound exists.
fn prefix_upper_bound(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() {
        if last != u8::MAX {
            end.push(last.saturating_add(1));
            return Some(end);
        }
    }
    None
}

impl VectorEvidenceIndexRepository for RedbSharedPorts {
    fn scan_vector_evidence_index(
        &self,
        request: &VectorEvidenceIndexScanRequestV1,
    ) -> Result<VectorEvidenceIndexPageV1, StorageError> {
        VectorEvidenceIndexRepository::scan_vector_evidence_index(&self.operational(), request)
    }
}

impl VectorProjectionControlRepository for RedbSharedPorts {
    fn read_vector_projection_control(
        &self,
        source: &VectorProjectionSourceV1,
    ) -> Result<Option<StoredVectorProjectionControlV1>, StorageError> {
        VectorProjectionControlRepository::read_vector_projection_control(
            &self.operational(),
            source,
        )
    }

    fn compare_and_set_vector_projection_control(
        &self,
        expected: Option<&StoredVectorProjectionControlV1>,
        replacement: &StoredVectorProjectionControlV1,
    ) -> Result<VectorProjectionControlWriteResultV1, StorageError> {
        VectorProjectionControlRepository::compare_and_set_vector_projection_control(
            &self.operational(),
            expected,
            replacement,
        )
    }

    fn attached_vector_projection_frontiers(
        &self,
    ) -> Result<Vec<riffdb_types::FrontierPosition>, StorageError> {
        VectorProjectionControlRepository::attached_vector_projection_frontiers(&self.operational())
    }
}

impl ColumnarProjectionControlRepository for RedbSharedPorts {
    fn initialize_fresh_v1(
        &self,
        controls: &[FreshColumnarProjectionControlV1],
    ) -> Result<ColumnarProjectionControlWriteResultV1, StorageError> {
        ColumnarProjectionControlRepository::initialize_fresh_v1(&self.operational(), controls)
    }

    fn reset_for_current_history_incarnation(
        &self,
        expected: &StoredColumnarProjectionControlV1,
    ) -> Result<ColumnarProjectionControlWriteResultV1, StorageError> {
        ColumnarProjectionControlRepository::reset_for_current_history_incarnation(
            &self.operational(),
            expected,
        )
    }

    fn begin_v2_candidate(
        &self,
        expected: &StoredColumnarProjectionControlV1,
        physical_generation_fingerprint: [u8; 32],
    ) -> Result<ColumnarProjectionControlWriteResultV1, StorageError> {
        ColumnarProjectionControlRepository::begin_v2_candidate(
            &self.operational(),
            expected,
            physical_generation_fingerprint,
        )
    }

    fn allocate_same_spec_candidate(
        &self,
        expected: &StoredColumnarProjectionControlV1,
        physical_generation_fingerprint: [u8; 32],
    ) -> Result<ColumnarProjectionControlWriteResultV1, StorageError> {
        ColumnarProjectionControlRepository::allocate_same_spec_candidate(
            &self.operational(),
            expected,
            physical_generation_fingerprint,
        )
    }

    fn allocate_unservable_rebuild_candidate(
        &self,
        expected: &StoredColumnarProjectionControlV1,
        target_definition_fingerprint: DefinitionFingerprint,
        target_spec_hash: ColumnarProjectionSpecHashV1,
        replay_limits: ColumnarProjectionReplayLimitsV1,
        layout: ColumnarProjectionLayoutV1,
        physical_generation_fingerprint: Option<[u8; 32]>,
    ) -> Result<ColumnarProjectionControlWriteResultV1, StorageError> {
        ColumnarProjectionControlRepository::allocate_unservable_rebuild_candidate(
            &self.operational(),
            expected,
            target_definition_fingerprint,
            target_spec_hash,
            replay_limits,
            layout,
            physical_generation_fingerprint,
        )
    }

    fn record_candidate_failure(
        &self,
        expected: &StoredColumnarProjectionControlV1,
        reason: ColumnarProjectionFailureReasonV1,
    ) -> Result<ColumnarProjectionControlWriteResultV1, StorageError> {
        ColumnarProjectionControlRepository::record_candidate_failure(
            &self.operational(),
            expected,
            reason,
        )
    }

    fn replace_failed_candidate(
        &self,
        expected: &StoredColumnarProjectionControlV1,
        layout: ColumnarProjectionLayoutV1,
        physical_generation_fingerprint: Option<[u8; 32]>,
    ) -> Result<ColumnarProjectionControlWriteResultV1, StorageError> {
        ColumnarProjectionControlRepository::replace_failed_candidate(
            &self.operational(),
            expected,
            layout,
            physical_generation_fingerprint,
        )
    }

    fn retarget_initial_candidate(
        &self,
        expected: &StoredColumnarProjectionControlV1,
        target_definition_fingerprint: DefinitionFingerprint,
        target_spec_hash: ColumnarProjectionSpecHashV1,
        replay_limits: ColumnarProjectionReplayLimitsV1,
    ) -> Result<ColumnarProjectionControlWriteResultV1, StorageError> {
        ColumnarProjectionControlRepository::retarget_initial_candidate(
            &self.operational(),
            expected,
            target_definition_fingerprint,
            target_spec_hash,
            replay_limits,
        )
    }

    fn record_published_failure(
        &self,
        expected: &StoredColumnarProjectionControlV1,
    ) -> Result<ColumnarProjectionControlWriteResultV1, StorageError> {
        ColumnarProjectionControlRepository::record_published_failure(&self.operational(), expected)
    }

    fn recover_expected_control(
        &self,
        source: &ColumnarProjectionSourceV1,
    ) -> Result<Option<StoredColumnarProjectionControlV1>, StorageError> {
        ColumnarProjectionControlRepository::recover_expected_control(&self.operational(), source)
    }

    fn mark_invalid(
        &self,
        expected: &StoredColumnarProjectionControlV1,
        reason: ColumnarProjectionFailureReasonV1,
    ) -> Result<ColumnarProjectionControlWriteResultV1, StorageError> {
        ColumnarProjectionControlRepository::mark_invalid(&self.operational(), expected, reason)
    }
}

impl PreparedColumnarGenerationRepository for RedbSharedPorts {
    fn record_durable_snapshot(
        &self,
        expected: &StoredColumnarProjectionControlV1,
        prepared: &PreparedColumnarGenerationV1,
        process_generation: [u8; 16],
    ) -> Result<ColumnarProjectionControlWriteResultV1, StorageError> {
        PreparedColumnarGenerationRepository::record_durable_snapshot(
            &self.operational(),
            expected,
            prepared,
            process_generation,
        )
    }

    fn record_candidate_frontier(
        &self,
        expected: &StoredColumnarProjectionControlV1,
        replacement: &PreparedColumnarGenerationV1,
        process_generation: [u8; 16],
    ) -> Result<ColumnarProjectionControlWriteResultV1, StorageError> {
        PreparedColumnarGenerationRepository::record_candidate_frontier(
            &self.operational(),
            expected,
            replacement,
            process_generation,
        )
    }

    fn advance_published_v1(
        &self,
        expected: &StoredColumnarProjectionControlV1,
        replacement: &PreparedColumnarGenerationV1,
        process_generation: [u8; 16],
    ) -> Result<ColumnarProjectionControlWriteResultV1, StorageError> {
        PreparedColumnarGenerationRepository::advance_published_v1(
            &self.operational(),
            expected,
            replacement,
            process_generation,
        )
    }

    fn publish_prepared_generation(
        &self,
        expected: &StoredColumnarProjectionControlV1,
        prepared: &PreparedColumnarGenerationV1,
        process_generation: [u8; 16],
    ) -> Result<ColumnarProjectionControlWriteResultV1, StorageError> {
        PreparedColumnarGenerationRepository::publish_prepared_generation(
            &self.operational(),
            expected,
            prepared,
            process_generation,
        )
    }
}

impl ColumnarProjectionRetentionRepository for RedbSharedPorts {
    fn retention_watermark_sequence(&self) -> Result<u64, StorageError> {
        ColumnarProjectionRetentionRepository::retention_watermark_sequence(&self.operational())
    }

    fn columnar_projection_retention_frontiers(
        &self,
    ) -> Result<Vec<(ColumnarProjectionSourceV1, Option<FrontierPosition>)>, StorageError> {
        ColumnarProjectionRetentionRepository::columnar_projection_retention_frontiers(
            &self.operational(),
        )
    }
}

impl QueryModuleRepository for RedbSharedPorts {
    fn read_query_module(
        &self,
        module_hash: QueryModuleHash,
    ) -> Result<Option<StoredQueryModuleV1>, StorageError> {
        QueryModuleRepository::read_query_module(&self.operational(), module_hash)
    }

    fn read_active_query_module(
        &self,
        lineage: &ContractLineage,
        contract_version: ContractVersion,
        contract_bundle_hash: ContractBundleHash,
    ) -> Result<Option<ActiveQueryModulePointerV1>, StorageError> {
        QueryModuleRepository::read_active_query_module(
            &self.operational(),
            lineage,
            contract_version,
            contract_bundle_hash,
        )
    }
}

impl riffdb_storage_api::ReactiveModuleRepository for RedbSharedPorts {
    fn read_reactive_module(
        &self,
        module_hash: riffdb_types::ReactiveModuleHash,
    ) -> Result<Option<riffdb_storage_api::StoredReactiveModuleV1>, StorageError> {
        riffdb_storage_api::ReactiveModuleRepository::read_reactive_module(
            &self.operational(),
            module_hash,
        )
    }
}

impl SagaCoordinationRepository for RedbSharedPorts {
    fn read_command_commit_capability(
        &self,
        request_id: riffdb_types::RequestId,
    ) -> Result<Option<(riffdb_types::CapabilityId, std::num::NonZeroU64)>, StorageError> {
        self.operational()
            .read_command_commit_capability(request_id)
    }

    fn admit_or_get_saga(
        &self,
        instance: &StoredSagaInstanceV2,
        saga_id_field: riffdb_types::FieldId,
    ) -> Result<SagaAdmissionStorageOutcomeV1, StorageError> {
        self.operational()
            .admit_or_get_saga(instance, saga_id_field)
    }

    fn read_saga(&self, saga_id: SagaId) -> Result<Option<StoredSagaInstanceV2>, StorageError> {
        self.operational().read_saga(saga_id)
    }

    fn compare_and_swap_saga(
        &self,
        expected: SagaCompareExpectedV1,
        next: &StoredSagaInstanceV2,
    ) -> Result<SagaCasOutcomeV1, StorageError> {
        self.operational().compare_and_swap_saga(expected, next)
    }

    fn drop_pending_saga_step_if_no_terminal(
        &self,
        expected_revision: riffdb_storage_api::SagaRevision,
        next: &StoredSagaInstanceV2,
        candidates: &riffdb_storage_api::IdempotencyLookupCandidatesV1,
    ) -> Result<riffdb_storage_api::SagaDropPendingOutcomeV1, StorageError> {
        self.operational().drop_pending_saga_step_if_no_terminal(
            expected_revision,
            next,
            candidates,
        )
    }

    fn claim_due_sagas(
        &self,
        owner_id: [u8; 16],
        now: Timestamp,
        lease_expires_at: Timestamp,
        max_claims: usize,
        cursor_partition_hash: u64,
    ) -> Result<Vec<StoredSagaInstanceV2>, StorageError> {
        self.operational().claim_due_sagas(
            owner_id,
            now,
            lease_expires_at,
            max_claims,
            cursor_partition_hash,
        )
    }
}

impl CapabilityReader for RedbSharedPorts {
    fn read_capability(
        &self,
        capability_id: CapabilityId,
    ) -> Result<Option<StoredCapabilityRecordV1>, StorageError> {
        CapabilityReader::read_capability(&self.operational(), capability_id)
    }

    fn resolve_capability_digests(
        &self,
        candidates: &[CapabilityTokenDigest],
    ) -> Result<CapabilityLookupResult, StorageError> {
        CapabilityReader::resolve_capability_digests(&self.operational(), candidates)
    }

    fn read_saga_for_authority(
        &self,
        saga_id: riffdb_storage_api::SagaId,
    ) -> Result<Option<riffdb_storage_api::StoredSagaInstanceV2>, StorageError> {
        CapabilityReader::read_saga_for_authority(&self.operational(), saga_id)
    }
}

impl CapabilityInventoryReader for RedbSharedPorts {
    fn scan_capabilities(
        &self,
        after: Option<CapabilityId>,
        limit: StorageScanLimit,
    ) -> Result<CapabilityInventoryPageV1, StorageError> {
        CapabilityInventoryReader::scan_capabilities(&self.operational(), after, limit)
    }
}

impl CapabilityAdministrationTransactionPort for RedbSharedPorts {
    type CreateCandidate =
        <RedbOperationalPorts as CapabilityAdministrationTransactionPort>::CreateCandidate;
    type RevokeCandidate =
        <RedbOperationalPorts as CapabilityAdministrationTransactionPort>::RevokeCandidate;

    fn begin_capability_create(
        &self,
        candidate: CapabilityCreateCandidateV1,
    ) -> Result<Self::CreateCandidate, StorageError> {
        CapabilityAdministrationTransactionPort::begin_capability_create(
            &self.operational(),
            candidate,
        )
    }

    fn begin_capability_revoke(
        &self,
        candidate: CapabilityRevokeCandidateV1,
    ) -> Result<Self::RevokeCandidate, StorageError> {
        CapabilityAdministrationTransactionPort::begin_capability_revoke(
            &self.operational(),
            candidate,
        )
    }
}

impl riffdb_storage_api::ReplicationAdministrationTransactionPort for RedbSharedPorts {
    type Candidate = <RedbOperationalPorts as riffdb_storage_api::ReplicationAdministrationTransactionPort>::Candidate;
    fn begin_replication_administration(
        &self,
        candidate: riffdb_storage_api::ReplicationAdministrationCandidateV1,
    ) -> Result<Self::Candidate, StorageError> {
        riffdb_storage_api::ReplicationAdministrationTransactionPort::begin_replication_administration(&self.operational(), candidate)
    }
}

impl riffdb_storage_api::ReplicationRegistrationMaintenancePort for RedbSharedPorts {
    fn advance_prepared_follower_acknowledgement_v3(
        &self,
        request: riffdb_storage_api::ReplicationFollowerAcknowledgementV3,
    ) -> Result<bool, riffdb_storage_api::ChangelogCursorErrorV3> {
        riffdb_storage_api::ReplicationRegistrationMaintenancePort::advance_prepared_follower_acknowledgement_v3(&self.operational(), request)
    }

    fn maintain_replication_registration(
        &self,
        timestamp: riffdb_types::Timestamp,
    ) -> Result<riffdb_storage_api::ReplicationRegistrationMaintenanceResultV1, StorageError> {
        riffdb_storage_api::ReplicationRegistrationMaintenancePort::maintain_replication_registration(&self.operational(), timestamp)
    }
}

impl riffdb_storage_api::ControlRegistrationPort for RedbSharedPorts {
    fn register_control_member(
        &self,
        request: riffdb_storage_api::ControlRegistrationRequestV1,
        timestamp: riffdb_types::Timestamp,
        authorize: &mut dyn FnMut(riffdb_types::LeadershipEpochV1) -> bool,
    ) -> Result<riffdb_storage_api::ControlRegistrationOutcomeV1, StorageError> {
        riffdb_storage_api::ControlRegistrationPort::register_control_member(
            &self.operational(),
            request,
            timestamp,
            authorize,
        )
    }

    fn discard_member_suffix(
        &self,
        request: riffdb_storage_api::SuffixDiscardRequestV1,
        timestamp: riffdb_types::Timestamp,
        authorize: &mut dyn FnMut(riffdb_types::LeadershipEpochV1) -> bool,
    ) -> Result<riffdb_storage_api::SuffixDiscardOutcomeV1, StorageError> {
        riffdb_storage_api::ControlRegistrationPort::discard_member_suffix(
            &self.operational(),
            request,
            timestamp,
            authorize,
        )
    }
    fn permit_accepted_loss(
        &self,
        request: riffdb_storage_api::AcceptedLossPermissionRequestV1,
        timestamp: riffdb_types::Timestamp,
        authorize: &mut dyn FnMut(riffdb_types::LeadershipEpochV1) -> bool,
    ) -> Result<riffdb_storage_api::AcceptedLossPermissionOutcomeV1, StorageError> {
        riffdb_storage_api::ControlRegistrationPort::permit_accepted_loss(
            &self.operational(),
            request,
            timestamp,
            authorize,
        )
    }
    fn record_handoff(
        &self,
        authorize: &mut dyn FnMut(riffdb_types::LeadershipEpochV1) -> bool,
        acknowledged: &mut dyn FnMut(riffdb_storage_api::ChangelogHistoryPointV3) -> bool,
    ) -> Result<riffdb_storage_api::ControlHandoffOutcomeV1, StorageError> {
        riffdb_storage_api::ControlRegistrationPort::record_handoff(
            &self.operational(),
            authorize,
            acknowledged,
        )
    }

    fn revert_handoff(
        &self,
        authorize: &mut dyn FnMut(riffdb_types::LeadershipEpochV1) -> bool,
    ) -> Result<riffdb_storage_api::ControlHandoffOutcomeV1, StorageError> {
        riffdb_storage_api::ControlRegistrationPort::revert_handoff(&self.operational(), authorize)
    }
}

impl riffdb_storage_api::EpochStepPort for RedbSharedPorts {
    fn step_epoch(
        &self,
        request: riffdb_storage_api::EpochStepRequestV1,
    ) -> Result<riffdb_storage_api::EpochStepOutcomeV1, StorageError> {
        riffdb_storage_api::EpochStepPort::step_epoch(&self.operational(), request)
    }
}

impl riffdb_storage_api::PrimaryFenceTransactionPort for RedbSharedPorts {
    type Candidate =
        <RedbOperationalPorts as riffdb_storage_api::PrimaryFenceTransactionPort>::Candidate;
    fn begin_primary_fence_transaction(
        &self,
        candidate: riffdb_storage_api::PrimaryFenceCandidateV1,
    ) -> Result<Self::Candidate, StorageError> {
        riffdb_storage_api::PrimaryFenceTransactionPort::begin_primary_fence_transaction(
            &self.operational(),
            candidate,
        )
    }
}

impl riffdb_storage_api::ReplicationPrimaryAdmissionReadPort for RedbSharedPorts {
    fn read_replication_primary_admission(
        &self,
    ) -> Result<riffdb_storage_api::ReplicationPrimaryAdmissionV1, StorageError> {
        riffdb_storage_api::ReplicationPrimaryAdmissionReadPort::read_replication_primary_admission(
            &self.operational(),
        )
    }
}

impl AuthoritativePointReader for RedbSharedPorts {
    fn read_entity(
        &self,
        target: &EntityTarget,
    ) -> Result<Option<StoredEntityRecordV1>, StorageError> {
        AuthoritativePointReader::read_entity(&self.operational(), target)
    }

    fn read_stored_outcome(
        &self,
        identity: &IdempotencyIdentity,
    ) -> Result<Option<StoredOutcomeV1>, StorageError> {
        AuthoritativePointReader::read_stored_outcome(&self.operational(), identity)
    }

    fn read_commit(
        &self,
        sequence: CommitSequence,
    ) -> Result<Option<StoredCommitRecordV1>, StorageError> {
        AuthoritativePointReader::read_commit(&self.operational(), sequence)
    }

    fn read_provenance(
        &self,
        provenance_id: ProvenanceId,
    ) -> Result<Option<StoredProvenanceRecordV1>, StorageError> {
        AuthoritativePointReader::read_provenance(&self.operational(), provenance_id)
    }

    fn read_durable_event(
        &self,
        event_id: EventId,
    ) -> Result<Option<StoredDurableEventV1>, StorageError> {
        AuthoritativePointReader::read_durable_event(&self.operational(), event_id)
    }
}

impl AuthoritativeScanReader for RedbSharedPorts {
    fn scan_entity_partition(
        &self,
        request: AuthoritativeEntityPartitionScanRequest,
    ) -> Result<AuthoritativeEntityPartitionScanPage, StorageError> {
        AuthoritativeScanReader::scan_entity_partition(&self.operational(), request)
    }

    fn scan_index(
        &self,
        request: AuthoritativeIndexScanRequest,
    ) -> Result<AuthoritativeIndexScanPage, StorageError> {
        AuthoritativeScanReader::scan_index(&self.operational(), request)
    }

    fn scan_commits(&self, request: CommitScanRequest) -> Result<CommitScanPageV1, StorageError> {
        AuthoritativeScanReader::scan_commits(&self.operational(), request)
    }
}

impl riffdb_storage_api::PartitionEventRouteReader for RedbSharedPorts {
    fn scan_partition_event_routes(
        &self,
        request: riffdb_storage_api::EventRouteScanRequestV1,
    ) -> Result<riffdb_storage_api::EventRouteScanV1, StorageError> {
        riffdb_storage_api::PartitionEventRouteReader::scan_partition_event_routes(
            &self.operational(),
            request,
        )
    }
}

impl FilteredAuthoritativeScanReader for RedbSharedPorts {
    fn scan_index_filtered(
        &self,
        request: FilteredAuthoritativeIndexScanRequest,
    ) -> Result<FilteredAuthoritativeIndexScanPage, StorageError> {
        FilteredAuthoritativeScanReader::scan_index_filtered(&self.operational(), request)
    }
}

impl RedbSharedPorts {
    /// Reads one entity with its snapshot's application head (annex 4.9).
    pub fn read_entity_at_snapshot_head(
        &self,
        target: &EntityTarget,
    ) -> Result<(Option<StoredEntityRecordV1>, Option<CommitSequence>), StorageError> {
        self.operational().read_entity_at_snapshot_head(target)
    }

    /// Scans one filtered index page with its snapshot's application head.
    pub fn scan_index_filtered_at_snapshot_head(
        &self,
        request: FilteredAuthoritativeIndexScanRequest,
    ) -> Result<(FilteredAuthoritativeIndexScanPage, Option<CommitSequence>), StorageError> {
        self.operational()
            .scan_index_filtered_at_snapshot_head(request)
    }

    /// Resolves a bounded derived batch after an uncertain write without writing.
    pub fn resolve_projection_batch(
        &self,
        request: &riffdb_storage_api::ProjectionApplyBatchV1,
    ) -> Result<riffdb_storage_api::ProjectionApplyBatchResult, StorageError> {
        riffdb_storage_api::ProjectionMutationRepository::resolve_projection_batch(
            &self.operational(),
            request,
        )
    }
}

impl ProjectionApplySnapshotReader for RedbSharedPorts {
    fn capture_apply_batch_snapshot(
        &self,
        identity: &riffdb_types::ProjectionIdentity,
    ) -> Result<Box<dyn riffdb_storage_api::ProjectionBatchSnapshot>, StorageError> {
        ProjectionApplySnapshotReader::capture_apply_batch_snapshot(&self.operational(), identity)
    }

    fn read_apply_snapshot(
        &self,
        request: &ProjectionApplySnapshotRequest,
    ) -> Result<ProjectionApplySnapshot, StorageError> {
        ProjectionApplySnapshotReader::read_apply_snapshot(&self.operational(), request)
    }
}

impl ProjectionQueryReader for RedbSharedPorts {
    fn query_projection(
        &self,
        request: &ProjectionQueryRequest,
    ) -> Result<ProjectionQueryResult, StorageError> {
        ProjectionQueryReader::query_projection(&self.operational(), request)
    }

    fn read_projection_status(
        &self,
        identity: &ProjectionIdentity,
    ) -> Result<ProjectionStatus, StorageError> {
        ProjectionQueryReader::read_projection_status(&self.operational(), identity)
    }
}

impl ProjectionRecoveryRepository for RedbSharedPorts {
    fn scan_projection_controls(
        &self,
        after: Option<&ProjectionIdentity>,
        limit: ProjectionRecoveryPageLimit,
    ) -> Result<ProjectionControlScanV1, StorageError> {
        ProjectionRecoveryRepository::scan_projection_controls(&self.operational(), after, limit)
    }

    fn validate_projection_recovery_page(
        &self,
        request: &ProjectionRecoveryValidationRequestV1,
    ) -> Result<ProjectionRecoveryValidationResultV1, StorageError> {
        ProjectionRecoveryRepository::validate_projection_recovery_page(
            &self.operational(),
            request,
        )
    }

    fn read_generation_source_base(
        &self,
        schema: &riffdb_storage_api::CheckedProjectionSchema,
        generation: riffdb_types::ProjectionGeneration,
    ) -> Result<Option<riffdb_storage_api::GenerationSourceBaseV1>, StorageError> {
        ProjectionRecoveryRepository::read_generation_source_base(
            &self.operational(),
            schema,
            generation,
        )
    }

    fn read_generation_source_base_frontier(
        &self,
        schema: &riffdb_storage_api::CheckedProjectionSchema,
        generation: riffdb_types::ProjectionGeneration,
    ) -> Result<Option<riffdb_types::CommitSequence>, StorageError> {
        ProjectionRecoveryRepository::read_generation_source_base_frontier(
            &self.operational(),
            schema,
            generation,
        )
    }

    fn read_generation_source_row(
        &self,
        schema: &riffdb_storage_api::CheckedProjectionSchema,
        generation: riffdb_types::ProjectionGeneration,
        group_key: &riffdb_types::ProjectionGroupKey,
    ) -> Result<Option<riffdb_storage_api::StoredProjectionStateV1>, StorageError> {
        ProjectionRecoveryRepository::read_generation_source_row(
            &self.operational(),
            schema,
            generation,
            group_key,
        )
    }

    fn scan_generation_source_rows_page(
        &self,
        schema: &riffdb_storage_api::CheckedProjectionSchema,
        generation: riffdb_types::ProjectionGeneration,
        after: Option<&[u8]>,
    ) -> Result<riffdb_storage_api::ProjectionSourceSeedRowPageV1, StorageError> {
        ProjectionRecoveryRepository::scan_generation_source_rows_page(
            &self.operational(),
            schema,
            generation,
            after,
        )
    }

    fn read_selected_source_applied_through(
        &self,
        identity: &ProjectionIdentity,
    ) -> Result<Option<riffdb_types::CommitSequence>, StorageError> {
        ProjectionRecoveryRepository::read_selected_source_applied_through(
            &self.operational(),
            identity,
        )
    }

    fn retention_rollover_demand(&self) -> u64 {
        ProjectionRecoveryRepository::retention_rollover_demand(&self.operational())
    }

    fn read_retention_watermark_and_event_free_prefix(
        &self,
        after_exclusive: u64,
    ) -> Result<(u64, bool), StorageError> {
        ProjectionRecoveryRepository::read_retention_watermark_and_event_free_prefix(
            &self.operational(),
            after_exclusive,
        )
    }
}

impl OutboxRepository for RedbSharedPorts {
    fn has_undelivered_outbox(&self) -> Result<bool, StorageError> {
        OutboxRepository::has_undelivered_outbox(&self.operational())
    }

    fn read_outbox_status(
        &self,
        event_id: EventId,
    ) -> Result<OutboxStatusReadResultV1, StorageError> {
        OutboxRepository::read_outbox_status(&self.operational(), event_id)
    }

    fn scan_pending_outbox(
        &self,
        after: Option<EventId>,
        limit: OutboxPageLimit,
    ) -> Result<PendingOutboxScanV1, StorageError> {
        OutboxRepository::scan_pending_outbox(&self.operational(), after, limit)
    }

    fn scan_undelivered_outbox_statuses(
        &self,
        request: UndeliveredOutboxStatusScanRequestV1,
    ) -> Result<UndeliveredOutboxStatusScanV1, StorageError> {
        OutboxRepository::scan_undelivered_outbox_statuses(&self.operational(), request)
    }

    fn claim_outbox(
        &mut self,
        _transition: &OutboxClaimV1,
    ) -> Result<OutboxTransitionResultV1, StorageError> {
        Err(shared_ports_mutation_denied())
    }

    fn renew_outbox(
        &mut self,
        _transition: &OutboxRenewV1,
    ) -> Result<OutboxTransitionResultV1, StorageError> {
        Err(shared_ports_mutation_denied())
    }

    fn succeed_outbox(
        &mut self,
        _transition: &OutboxSucceedV1,
    ) -> Result<OutboxTransitionResultV1, StorageError> {
        Err(shared_ports_mutation_denied())
    }

    fn retry_outbox(
        &mut self,
        _transition: &OutboxRetryV1,
    ) -> Result<OutboxTransitionResultV1, StorageError> {
        Err(shared_ports_mutation_denied())
    }

    fn dead_letter_outbox(
        &mut self,
        _transition: &OutboxDeadLetterV1,
    ) -> Result<OutboxTransitionResultV1, StorageError> {
        Err(shared_ports_mutation_denied())
    }
}

fn shared_ports_mutation_denied() -> StorageError {
    StorageError::new(StorageErrorKind::InvariantViolation, None)
}

#[cfg(test)]
mod vector_probe_tests {
    use riffdb_storage_api::{ChangelogAttributionV3, VectorObservationTargetV1};
    use riffdb_types::{
        AggregateTypeId, ContractLineage, EntityTypeId, FieldId, PartitionKeyBuilder,
    };

    fn lineage(name: &str) -> ContractLineage {
        ContractLineage::new(name).unwrap()
    }

    fn partition_key(lineage: &ContractLineage, field: u32) -> Vec<u8> {
        crate::keys::encode_vector_observation_key(&VectorObservationTargetV1::new(
            lineage.clone(),
            {
                let mut key = PartitionKeyBuilder::new(AggregateTypeId::first());
                key.push_str("org-a").unwrap();
                key.finish().unwrap()
            },
            EntityTypeId::new(1).unwrap(),
            FieldId::new(field).unwrap(),
        ))
        .unwrap()
    }

    fn probe(keys: &[Vec<u8>], probed: &ContractLineage) -> bool {
        let (_scope, ports, _) = crate::changelog_v3_control_tests::fixture();
        if !keys.is_empty() {
            let write = crate::changelog_v3_write::CapturedImmediateWrite::begin(
                &ports.shared.database,
                crate::RedbCommitProfile::Standard,
                ChangelogAttributionV3::OutboxTransition,
            )
            .unwrap();
            {
                let mut table = write
                    .open_table(crate::layout::VECTOR_OBSERVATIONS)
                    .unwrap();
                for key in keys {
                    // The probe reads keys only; it never decodes a value.
                    table.insert(key.as_slice(), b"row".as_slice()).unwrap();
                }
            }
            write.finish().unwrap().commit(&ports.shared).unwrap();
        }
        let access = ports
            .shared_ports()
            .operational()
            .begin_composite_read()
            .unwrap();
        super::lineage_partition_observation_present(&access, probed).unwrap()
    }

    // req: VEC-003, VEC-004
    #[test]
    fn partition_observation_probe_reads_only_this_lineage_partition_range() {
        let docs = lineage("Docs");
        let doc = lineage("Doc");
        let health = crate::keys::encode_vector_health_observation_key(&docs).unwrap();

        assert!(!probe(&[], &docs), "an empty table has no partition row");
        assert!(
            !probe(std::slice::from_ref(&health), &docs),
            "the lineage's own health row is not a partition row"
        );
        assert!(
            !probe(&[partition_key(&doc, 2)], &docs),
            "a byte-prefix lineage's partition row is another lineage's"
        );
        assert!(
            !probe(&[partition_key(&docs, 2)], &doc),
            "a byte-extension lineage's partition row is another lineage's"
        );
        assert!(
            !probe(&[health.clone(), partition_key(&doc, 2)], &docs),
            "health row plus another lineage's partition row is still none"
        );
        assert!(
            probe(&[partition_key(&docs, 3)], &docs),
            "a row for a second declared field is a partition row"
        );
        assert!(
            probe(&[health, partition_key(&docs, 2)], &docs),
            "a partition row beside the health row is found"
        );
    }
}

#[cfg(test)]
mod post_handoff_tests {
    use riffdb_storage_api::{
        ChangelogAttributionV3, ReplicationSourceHoldIdV1, ReplicationSourceHoldKindV1,
        ReplicationSourceHoldV1,
    };

    #[test]
    fn post_handoff_verification_accepts_hold_only_and_refuses_frontier_neutral_outbox_mutation() {
        let (_scope, ports, _) = crate::changelog_v3_control_tests::fixture();
        let shared = ports.shared_ports();
        let before = shared.read_current_history_state_v3().unwrap();
        let handoff = before.tail();

        // Registering a replication hold advances sequence without advancing
        // application or administration frontiers; post-handoff check accepts it.
        let hold = ReplicationSourceHoldV1::new(
            ReplicationSourceHoldIdV1::new([0xA7; 16]).unwrap(),
            ReplicationSourceHoldKindV1::FollowerAcknowledgement,
            before.lineage(),
            handoff,
        );
        shared.register_replication_source_hold_v3(hold).unwrap();
        let after_hold = shared.read_current_history_state_v3().unwrap();
        assert_eq!(after_hold.tail().frontier(), handoff.frontier());
        assert!(after_hold.tail().sequence() > handoff.sequence());
        assert!(
            shared
                .verify_post_handoff_receipts_hold_or_fence_only_v3(
                    after_hold.lineage(),
                    handoff,
                    after_hold.tail(),
                )
                .unwrap(),
            "hold-only post-handoff suffix must be admitted"
        );

        // Appending a frontier-neutral non-hold mutation (OutboxTransition)
        // leaves both application and administration frontiers equal to handoff,
        // yet MUST be refused so divergent state is never silently abandoned.
        let write = crate::changelog_v3_write::CapturedImmediateWrite::begin(
            &ports.shared.database,
            crate::RedbCommitProfile::Standard,
            ChangelogAttributionV3::OutboxTransition,
        )
        .unwrap();
        write
            .open_table(crate::layout::OUTBOX_STATUS)
            .unwrap()
            .insert(b"post-handoff-divergent".as_slice(), b"value".as_slice())
            .unwrap();
        write.finish().unwrap().commit(&ports.shared).unwrap();

        let after_outbox = shared.read_current_history_state_v3().unwrap();
        assert_eq!(after_outbox.tail().frontier(), handoff.frontier());
        assert!(after_outbox.tail().sequence() > after_hold.tail().sequence());
        assert!(
            !shared
                .verify_post_handoff_receipts_hold_or_fence_only_v3(
                    after_outbox.lineage(),
                    handoff,
                    after_outbox.tail(),
                )
                .unwrap(),
            "frontier-neutral non-hold post-handoff mutation must be refused"
        );
    }

    #[test]
    fn post_handoff_verification_admits_direct_audit_only_and_quorum_point_skips_trailing_holds() {
        use std::num::NonZeroU32;
        let (_scope, ports, _) = crate::changelog_v3_control_tests::fixture();
        let shared = ports.shared_ports();
        let before = shared.read_current_history_state_v3().unwrap();
        let handoff = before.tail();

        // Register a follower hold at `handoff`, advancing the raw tail by +1
        // with a pure `ReplicationSourceHold` receipt at unchanged frontier.
        let hold = ReplicationSourceHoldV1::new(
            ReplicationSourceHoldIdV1::new([0xB8; 16]).unwrap(),
            ReplicationSourceHoldKindV1::FollowerAcknowledgement,
            before.lineage(),
            handoff,
        );
        shared.register_replication_source_hold_v3(hold).unwrap();
        let progress = shared.observe_replication_source_progress_v3().unwrap();
        let tail_after_hold = progress.history().tail();
        assert!(tail_after_hold.sequence() > handoff.sequence());
        assert_eq!(tail_after_hold.frontier(), handoff.frontier());
        // High #4: follower hold is at `handoff` (< tail_after_hold), yet every
        // receipt in `(handoff, tail_after_hold]` is a pure ReplicationSourceHold,
        // so quorum acknowledgement for `tail_after_hold` MUST already be satisfied.
        assert!(
            shared
                .has_quorum_acknowledged_changelog_point_v3(
                    &progress,
                    tail_after_hold,
                    NonZeroU32::new(1).unwrap(),
                )
                .unwrap(),
            "trailing pure ReplicationSourceHold receipt must not stall quorum wait"
        );

        // Append a real `DirectApplicationOrServiceAuditGroup` receipt via
        // `ServiceAuditAppendRepository::append_service_audit` (matching fenced
        // primary denial audits during switchover).
        {
            use riffdb_storage_api::{
                AuditPrincipalV1, ServiceAuditAppendIntentV1, ServiceAuditAppendRepository,
            };
            let intent = ServiceAuditAppendIntentV1::new(
                riffdb_types::RequestId::from_unix_milliseconds_and_random(7, [0x44; 10]).unwrap(),
                riffdb_types::Timestamp::new(1_700_000_000, 0).unwrap(),
                riffdb_types::ServiceOperationV1::GetHealth,
                riffdb_types::ServiceAuditPhaseV1::Denied,
                AuditPrincipalV1::new(
                    riffdb_types::ActorId::new("fenced-switchover-caller").unwrap(),
                    riffdb_types::ActorKind::Human,
                    riffdb_types::CapabilityId::from_unix_milliseconds_and_random(7, [0x45; 10])
                        .unwrap(),
                    std::num::NonZeroU64::MIN,
                ),
                riffdb_types::ServiceIngressKindV1::Grpc,
                riffdb_types::ServiceAuditTargetsV1::empty(),
                None,
                riffdb_types::ServiceAuditLinkV1::None,
            )
            .unwrap();
            let mut mutable_ports = ports;
            mutable_ports.append_service_audit(&intent).unwrap();
        }

        let after_audit = shared.read_current_history_state_v3().unwrap();
        assert!(
            shared
                .verify_post_handoff_receipts_hold_or_fence_only_v3(
                    after_audit.lineage(),
                    handoff,
                    after_audit.tail(),
                )
                .unwrap(),
            "direct audit-only post-handoff receipt must be admitted for switchover demotion"
        );
        // That non-hold receipt MUST NOT be skipped by quorum wait.
        let progress_after_audit = shared.observe_replication_source_progress_v3().unwrap();
        assert!(
            !shared
                .has_quorum_acknowledged_changelog_point_v3(
                    &progress_after_audit,
                    after_audit.tail(),
                    NonZeroU32::new(1).unwrap(),
                )
                .unwrap(),
            "non-hold receipt after follower hold must still require follower acknowledgement"
        );
    }
}
