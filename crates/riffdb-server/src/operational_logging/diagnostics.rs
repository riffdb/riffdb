//! Fixed, pre-redacted evidence owners. No variant accepts a rendered string.

use riffdb_storage_redb::StorageEvidence;

use crate::process_graph::{ProductionGraphShutdownError, ProductionGraphShutdownStageEvidence};

pub(crate) enum Diagnostic<'a> {
    ProcessBaseline,
    Shutdown,
    Extents,
    JournalSpares([u64; 15]),
    Receipts,
    SourceValidation,
    SourceAdmission,
    SourceTurn,
    SourceReclamation,
    DurableFlushGroups,
    /// ADR-0420 decision 6: the positive locator cache's bound and bytes.
    LocatorCache([u64; 2]),
    OutboxNative([[u64; 3]; riffdb_storage_redb::OUTBOX_NATIVE_STAGES_V1]),
    OutboxArchive([[u64; 3]; 3]),
    OutboxFrames([u64; riffdb_storage_redb::OUTBOX_FRAME_CENSUS_FIELDS_V1]),
    Startup,
    GraphStageLabels,
    Checkpoint(ProductionGraphShutdownStageEvidence),
    FailedCheckpoint(&'a ProductionGraphShutdownError),
    RetentionReclamation(&'a riffdb_storage_redb::OnlineRetentionPhases),
    RetentionAdmission([u64; 8]),
    RetentionDrain(Option<[u64; 11]>),
    DebugProfile,
    PromotionRetryReady,
    // Storage evidence drained from each store's bounded outlet
    // (`ADR-0407` decision 2), one variant per versioned line.
    BootstrapCustodyWork([u64; 4]),
    RetentionSourceBytesV1([u64; 10]),
    RetentionSourceBytesV2([u64; 18]),
    BackendReadProbe([u64; 2]),
    RetentionExtentRetired([u64; 4]),
    RetentionPhysicalBytes([u64; 13]),
    RetentionPhysicalBytesRefusal(riffdb_storage_api::StorageErrorKind),
    RetentionLogicalBytes([u64; 11]),
    RetentionLogicalBytesRefusal(riffdb_storage_api::StorageErrorKind),
    StorageEvidenceDropped {
        samples: u64,
        unregistered_stores: u64,
    },
    /// Closed per-phase timings for an online contract migration cutover
    /// attempt that ended before activating (`ADR-0380`). Fixed static labels
    /// and integer counters only — no user, database, or key material.
    OnlineCutoverEnded {
        reason: &'static str,
        ended_attempts: u32,
        in_phase: &'static str,
        timings: [u64; 12],
    },
    /// Closed per-stage counters for a source bootstrap artifact build.
    /// Integer counters only — no user, database, or key material.
    BootstrapSource {
        pages: u32,
        build_commits: u64,
        build_ms: u64,
    },
    /// Closed per-stage counters for a follower bootstrap receive,
    /// materialization, rebuild, and activation. Integer counters only.
    BootstrapReceiver {
        pages: u32,
        transfer_commits: u64,
        materialize_commits: u64,
        transfer_ms: u64,
        materialize_ms: u64,
        rebuild_ms: u64,
        activate_ms: u64,
    },
    /// Closed per-stage timings for a live follower promotion cutover and
    /// reconciliation. Integer counters only — no user or key material.
    PromotionStages {
        designated: bool,
        drain_ms: u64,
        read_state_ms: u64,
        cutover_ms: u64,
        reconcile_ms: u64,
        total_ms: u64,
    },
    /// Closed failure diagnostic for live follower promotion cutover or
    /// reconciliation. Static stage and closed error-kind labels only.
    PromotionFailed {
        designated: bool,
        stage: &'static str,
        reason: &'static str,
    },
}

impl Diagnostic<'_> {
    pub(crate) fn render(&self) -> String {
        match self {
            Self::ProcessBaseline => "riffdb-process-memory-baseline-v1".to_owned(),
            Self::Shutdown => crate::shutdown_census::format_v1_line(),
            Self::Extents => crate::shutdown_census::format_extent_line(),
            Self::JournalSpares(values) => riffdb_storage_redb::render_writer_spare_census_v1(*values),
            Self::Receipts => crate::shutdown_census::format_receipt_line(),
            Self::SourceValidation => crate::shutdown_census::format_source_validation_line(),
            Self::SourceAdmission => crate::shutdown_census::format_source_admission_line(),
            Self::SourceTurn => crate::shutdown_census::format_source_turn_line(),
            Self::SourceReclamation => crate::shutdown_census::format_source_reclamation_line(),
            Self::DurableFlushGroups => crate::shutdown_census::format_durable_flush_group_line(),
            Self::LocatorCache([bound, bytes]) => format!("riffdb-locator-census-v1\tcache_bound_bytes={bound}\tcache_bytes={bytes}"),
            Self::OutboxNative(values) => crate::outbox_worker::format_native_stages(*values),
            Self::OutboxArchive(values) => crate::outbox_worker::format_archive_stages(*values),
            Self::OutboxFrames(values) => crate::outbox_worker::format_outbox_frames(*values),
            Self::Startup => crate::startup_census::format_v1_line(),
            Self::GraphStageLabels => ProductionGraphShutdownStageEvidence::format_labels_v1_line(),
            Self::Checkpoint(evidence) => evidence.format_checkpoint_close_v1_line(),
            Self::FailedCheckpoint(error) => error.checkpoint_close_receipt()
                .map(|receipt| receipt.format_v1_line())
                .unwrap_or_else(|| "riffdb-graceful-checkpoint-close-v1\tavailable=0".to_owned()),
            Self::RetentionReclamation(phases) => crate::shutdown_census::format_source_reclamation_sample(phases),
            Self::RetentionAdmission(values) => crate::shutdown_census::format_source_admission_census(*values),
            Self::RetentionDrain(None) => "riffdb-retention-source-drain-v1\tavailable=0".to_owned(),
            Self::RetentionDrain(Some([unpublished,unaccounted,oversized,transitions,bytes,unpublished_transitions,unpublished_bytes,sequence_matches,administration_matches,hash_matches,frames])) => format!("riffdb-retention-source-drain-v1\tavailable=1\tunpublished={unpublished}\tunaccounted={unaccounted}\toversized={oversized}\tsuffix_transitions={transitions}\tsuffix_bytes={bytes}\tunpublished_transitions={unpublished_transitions}\tunpublished_bytes={unpublished_bytes}\tsequence_matches={sequence_matches}\tadministration_matches={administration_matches}\thash_matches={hash_matches}\tsuffix_frames={frames}"),
            Self::PromotionRetryReady => "riffdb-promotion-retry-ready-v1".to_owned(),
            Self::BootstrapCustodyWork(values) => StorageEvidence::BootstrapCustodyWork(*values).render_line(),
            Self::RetentionSourceBytesV1(values) => StorageEvidence::SourceBytesV1(*values).render_line(),
            Self::RetentionSourceBytesV2(values) => StorageEvidence::SourceBytesV2(*values).render_line(),
            Self::BackendReadProbe(values) => StorageEvidence::BackendReadProbe(*values).render_line(),
            Self::RetentionExtentRetired(values) => StorageEvidence::ExtentRetired(*values).render_line(),
            Self::RetentionPhysicalBytes(values) => StorageEvidence::PhysicalBytes(*values).render_line(),
            Self::RetentionPhysicalBytesRefusal(kind) => StorageEvidence::PhysicalBytesRefusal(*kind).render_line(),
            Self::RetentionLogicalBytes(values) => StorageEvidence::LogicalBytes(*values).render_line(),
            Self::RetentionLogicalBytesRefusal(kind) => StorageEvidence::LogicalBytesRefusal(*kind).render_line(),
            Self::StorageEvidenceDropped { samples, unregistered_stores } => format!("riffdb-storage-evidence-dropped-v1\tdropped={samples}\tunregistered_stores={unregistered_stores}"),
            Self::OnlineCutoverEnded {
                reason,
                ended_attempts,
                in_phase,
                timings: [
                    gate_drain_ms,
                    holds_ms,
                    audits_ms,
                    freeze_ms,
                    stage_ms,
                    stage_flush_ms,
                    stage_open_ms,
                    stage_delta_ms,
                    stage_converged_ms,
                    stage_compose_ms,
                    settle_ms,
                    total_ms,
                ],
            } => format!(
                "riffdb-online-cutover-ended-v1\treason={reason}\tended_attempts={ended_attempts}\tin_phase={in_phase}\tgate_drain_ms={gate_drain_ms}\tholds_ms={holds_ms}\taudits_ms={audits_ms}\tfreeze_ms={freeze_ms}\tstage_ms={stage_ms}\tstage_flush_ms={stage_flush_ms}\tstage_open_ms={stage_open_ms}\tstage_delta_ms={stage_delta_ms}\tstage_converged_ms={stage_converged_ms}\tstage_compose_ms={stage_compose_ms}\tsettle_ms={settle_ms}\ttotal_ms={total_ms}"
            ),
            Self::BootstrapSource {
                pages,
                build_commits,
                build_ms,
            } => format!(
                "riffdb-bootstrap-source-v1\tpages={pages}\tbuild_commits={build_commits}\tbuild_ms={build_ms}"
            ),
            Self::BootstrapReceiver {
                pages,
                transfer_commits,
                materialize_commits,
                transfer_ms,
                materialize_ms,
                rebuild_ms,
                activate_ms,
            } => format!(
                "riffdb-bootstrap-receiver-v1\tpages={pages}\ttransfer_commits={transfer_commits}\tmaterialize_commits={materialize_commits}\ttransfer_ms={transfer_ms}\tmaterialize_ms={materialize_ms}\trebuild_ms={rebuild_ms}\tactivate_ms={activate_ms}"
            ),
            Self::PromotionStages {
                designated,
                drain_ms,
                read_state_ms,
                cutover_ms,
                reconcile_ms,
                total_ms,
            } => format!(
                "riffdb-promotion-stages-v1\tdesignated={}\tdrain_ms={drain_ms}\tread_state_ms={read_state_ms}\tcutover_ms={cutover_ms}\treconcile_ms={reconcile_ms}\ttotal_ms={total_ms}",
                u8::from(*designated)
            ),
            Self::PromotionFailed {
                designated,
                stage,
                reason,
            } => format!(
                "riffdb-promotion-failed-v1\tdesignated={}\tstage={stage}\treason={reason}",
                u8::from(*designated)
            ),
            Self::DebugProfile => "riffdb-census-profile-warning-v1\tdebug build: stage costs are inflated unevenly against I/O; use a release build for performance evidence".to_owned(),
        }
    }
}

pub(crate) fn emit(diagnostic: Diagnostic<'_>) {
    super::emit(super::OperationalEvent::Diagnostic(diagnostic));
}
