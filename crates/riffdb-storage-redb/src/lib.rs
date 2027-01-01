#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    deny(
        clippy::expect_used,
        clippy::panic,
        clippy::unreachable,
        clippy::unwrap_used
    )
)]

//! Durable redb implementation of RiffDB's semantic storage ports.

/// Fixed stack reservation for dedicated production threads in a release
/// build, storage and server alike.
#[doc(hidden)]
pub const RELEASE_THREAD_STACK_BYTES: usize = 384 * 1024;

/// Fixed stack reservation for dedicated production threads, the one
/// constant the storage and server threads share.
///
/// A debug build reserves 1 MiB. Its frames are several times larger: an
/// outbox drain materializing the published suffix under the writer lease
/// (ADR-0417 decision 9) through redb's B-tree insert measured 361 KiB of
/// stack at a 384 KiB overflow, 173 KiB of it inside redb. A release build
/// completed the same sustained outbox load with every worker stack at
/// 128 KiB, so it keeps [`RELEASE_THREAD_STACK_BYTES`] with at least three
/// times its measured peak (WP-1010).
#[doc(hidden)]
pub const PRODUCTION_THREAD_STACK_BYTES: usize = if cfg!(debug_assertions) {
    1024 * 1024
} else {
    RELEASE_THREAD_STACK_BYTES
};

pub use riffdb_storage_api::{
    AlphaFormatEpoch, DurableFormatAction, DurableFormatIdentity, DurableFormatMarker,
    DurableFormatReaderVersion, DurableFormatWriter, FormatWriter, REDB_LAYOUT_VERSION,
    SafeFormatCommand, StorageFormatEpoch, current_durable_format_manifest,
    current_durable_format_marker, decode_durable_format_marker, encode_durable_format_marker,
};

mod administration;
mod archive_job_custody;
#[cfg(test)]
mod backend_error_kind_tests;
#[doc(hidden)]
pub use archive_job_custody::RedbArchiveJobEngineCustodyV1;
mod application;
mod application_export;
mod application_export_ledger;
mod application_installation;
mod backup;
mod cache_profile;
mod entity_mutation_tracker;
#[doc(hidden)]
pub use backup::RedbPrivateRestoreAuthorization;
pub use cache_profile::RedbCacheProfile;
#[cfg(feature = "benchmark-support")]
#[doc(hidden)]
pub mod benchmark_support;
pub mod boottime;
mod catalog_dispatch;
mod changelog;
mod changelog_source_reclamation_journal;
mod changelog_v3;
mod changelog_v3_activation;
mod changelog_v3_capture;
#[cfg(test)]
mod changelog_v3_control_tests;
mod changelog_v3_cursor;
mod changelog_v3_journal;
mod changelog_v3_retained_validation;
mod changelog_v3_roots;
mod changelog_v3_write;
mod checkpoint_census;
mod outbox_frame_census;
mod outbox_pending;
mod outbox_ports;
mod outbox_stage_census;
#[cfg(feature = "projection-source-driver")]
mod source_driver_entry;
#[cfg(feature = "projection-source-driver")]
#[doc(hidden)]
pub use source_driver_entry::{
    ProjectionSourceScheduleSnapshot, SourceD10StepOutcome, SourcePublicationOutcome,
};
mod source_pins;
mod source_reader;
mod source_validation_pin;
mod source_validation_read;
pub use outbox_frame_census::{OUTBOX_FRAME_CENSUS_FIELDS_V1, OUTBOX_FRAME_CENSUS_LABELS_V1};
#[doc(hidden)]
pub use outbox_stage_census::{OUTBOX_NATIVE_STAGE_LABELS_V1, OUTBOX_NATIVE_STAGES_V1};
mod checkpoint_rewrite;
mod checkpoint_root;
mod clean_close;
mod codec;
mod columnar_projection_control;
mod command_authority;
mod command_locator_read;
mod command_locators;
mod follower_validation_view;
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub use journal::received_receipts::FollowerJournalFailpoint;

/// The last command segment one bounded request decoded, reused only for
/// identical row bytes (`ADR-0286`), so a request reading many events or
/// commits of one segment decodes it once. Every result and refusal is the
/// one a read without it yields. Hold one per request, never across them.
#[doc(hidden)]
#[derive(Default)]
pub struct RedbSegmentMemo(pub(crate) command_authority::SegmentMemo);
mod command_prefix;
mod command_segment_preparation;
mod compaction;
mod control_store;
mod deferred_rows;
mod derivation_evidence;
mod source_turn_evidence;
pub use control_store::{
    CONTROL_STORE_SUFFIX, ControlDurabilityBoundary, ControlKillPhase, ControlKillPoint,
    RedbControlStore, control_store_path,
};
#[cfg(feature = "test-fixtures")]
pub use control_store::{arm_control_store_create_kill, arm_control_store_create_race};
#[cfg(feature = "test-fixtures")]
mod capacity_fixture;
mod composite_view;
mod consumer;
mod consumer_ports;
mod consumer_view;
mod derived;
#[cfg(feature = "test-fixtures")]
mod durable_fixtures;
mod engine_owner;
mod error;
mod evidence_outlet;
#[cfg(feature = "test-fixtures")]
mod fixtures;
#[cfg(test)]
#[path = "fresh_store_fixture_tests.rs"]
mod fresh_store_fixture;
#[cfg(feature = "test-fixtures")]
mod primary_fence_attribution_fixtures;
#[cfg(feature = "test-fixtures")]
mod prunable_history_fixture;
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub use primary_fence_attribution_fixtures::{
    PrimaryFenceAttributionPlantFixture, plant_primary_fence_attribution_fixture,
};
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub use prunable_history_fixture::prunable_history_store_fixture;
#[cfg(feature = "test-fixtures")]
mod primary_fence_lineage_fixtures;
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub use primary_fence_lineage_fixtures::{
    PrimaryFenceLineagePlantFixture, fenced_former_primary_fixture,
    plant_primary_fence_lineage_fixture, promote_follower_fixture, promoted_source_fixture,
};
#[cfg(feature = "test-fixtures")]
mod promotion_retirement_fixtures;
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub use promotion_retirement_fixtures::{
    PromotionRetirementPlantFixture, plant_promotion_retirement_fixture,
    rebind_receipt_loss_acknowledgement_fixture,
};
mod follower_lifecycle;
mod format_preflight;
mod gate;
mod history_stub;
mod hooks;
mod joined_maintenance_worker;
mod journal;
mod journal_lz4;
mod keys;
mod layout;
mod native_initial_dependency;
mod native_source_fresh;
mod source_execution_domain;
mod source_prefix_pin;
use store::source_usage_domain;
mod source_usage_footprint;
mod store_identity_probe;
pub use store_identity_probe::{
    ProbedStoreIdentity, probe_store_database_id, probe_store_identity,
};
mod source_working_domain;
#[doc(hidden)]
pub use joined_maintenance_worker::RedbJoinedMaintenanceWorkerControl;
pub use source_execution_domain::SourceExecutionBootstrapV1;

mod locator_source;
mod maintenance;
mod media;
mod migration_stage;
mod native_file_custody;
mod online_migration;
mod primary_admission_roots;
mod primary_fence_write;
mod projection_replay;
mod promotion_cutover;
mod provider_family;
#[cfg(feature = "test-fixtures")]
mod switchover_forgery_fixture;
mod vote_fence;
#[doc(hidden)]
pub use promotion_cutover::encode_committed_promotion_anchor_receipt;
pub use promotion_cutover::{StagePromotionInspection, inspect_stage_promotion_evidence};
mod replication_registration_links;
mod restore_history;
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub use migration_stage::{RedbMigrationStageFixture, RedbMigrationStageSnapshot};
mod derived_source_pin;
mod owned_snapshot;
pub use derived_source_pin::RedbDerivedSourcePin;
#[cfg(test)]
mod query;
mod query_diagnostics;
mod reads;
mod retention;
mod saga;
mod shared_ports;
mod source_charge;
mod source_continuation;
mod source_keys;
mod startup;
mod store;
#[cfg(test)]
mod test_audit;
#[cfg(test)]
mod test_path;

/// Fixed-cardinality, redaction-safe process-generation command-frame census.
///
/// This diagnostic surface is consumed by the release benchmark harness. It
/// carries only aggregate counts and byte totals in a closed order.
#[doc(hidden)]
#[must_use]
pub fn writer_command_frame_census_v1() -> [u64; 6] {
    journal::command_frame_census()
}

/// Fixed-cardinality command-bearing physical journal-flush census.
///
/// Values are physical flushes, command frames, logical commands, complete
/// frame bytes, maximum command frames covered by one flush, cumulative
/// write-plus-sync microseconds, and maximum write-plus-sync microseconds.
#[doc(hidden)]
#[must_use]
pub fn writer_command_flush_census_v1() -> [u64; 7] {
    journal::command_flush_census()
}

/// Fixed-cardinality commands-per-durable-flush bucket count (`1`, `2`, `3..=4`,
/// `5..=8`, `9..=16`, `17..=32`, `33..=64`, `65..=128`, `129..=256`, `>256`).
#[doc(hidden)]
pub const COMMANDS_PER_DURABLE_FLUSH_BUCKETS_V1: usize =
    journal::COMMANDS_PER_DURABLE_FLUSH_BUCKETS;

/// Fixed-cardinality commands-per-durable-flush histogram and epoch-seal reason
/// counters (`(buckets, epoch_queue_drained_seals, epoch_ceiling_seals)`).
#[doc(hidden)]
#[must_use]
pub fn writer_durable_flush_group_census_v1()
-> ([u64; COMMANDS_PER_DURABLE_FLUSH_BUCKETS_V1], u64, u64) {
    journal::command_durable_flush_group_census()
}

/// Fixed-cardinality journal queue/encode/write/sync stage census.
///
/// Values are command-frame queue observations, queue sum/max microseconds,
/// command-bearing flushes, and encode/write/sync sum/max microseconds.
#[doc(hidden)]
#[must_use]
pub fn writer_journal_stage_census_v1() -> [u64; 10] {
    journal::command_journal_stage_census()
}

/// Fixed-cardinality ordered command-publication stage census.
///
/// Legacy V1: the receipt-block slots cover only the wait inside publication,
/// after the normal command completion path already waited once. They cannot
/// attribute the full journal wait. Use V2 for complete wait-call coverage.
/// Other slots are publications, residence, durable-to-publication and work.
#[doc(hidden)]
#[must_use]
pub fn writer_publication_stage_census_v1() -> [u64; 9] {
    store::command_publication_stage_census()
}

/// Corrected command-publication and journal-receipt wait census.
///
/// The first nine slots retain V1 order, but receipt-wait sum/max now cover
/// every blocking-method invocation on command-bearing receipts, including
/// the first wait, ready rechecks and errors. Final slots are wait-call and
/// wait-error counts. Polling is excluded. Concurrent waits may overlap, so
/// their sum is not a partition of writer wall or a per-publication duration.
/// Diagnostic only: no persistent identity, protocol or durability changes.
#[doc(hidden)]
#[must_use]
pub fn writer_publication_stage_census_v2() -> [u64; 11] {
    let mut stages = store::command_publication_stage_census();
    let [calls, errors, sum_us, max_us] = journal::command_receipt_wait_census();
    stages[3] = sum_us;
    stages[4] = max_us;
    [
        stages[0], stages[1], stages[2], stages[3], stages[4], stages[5], stages[6], stages[7],
        stages[8], calls, errors,
    ]
}

/// Actual asynchronous checkpoint starts, selected transition/command/byte
/// totals, transition min/max, byte min/max, nonexclusive trigger counts
/// (transitions/bytes/physical/reanchor), materializations, installations and
/// failures. Process generation totals; a shutdown snapshot can retain an
/// unfinished checkpoint. These are counts, not inferred checkpoint rates.
/// Journaled outbox transition frames by kind with the transitions they
/// carry, and the writer-lease and wait microseconds they took, in
/// [`OUTBOX_FRAME_CENSUS_LABELS_V1`] order. Process totals.
#[doc(hidden)]
#[must_use]
pub fn outbox_frame_census_v1() -> [u64; OUTBOX_FRAME_CENSUS_FIELDS_V1] {
    outbox_frame_census::FRAMES.snapshot()
}

/// The process-wide positive command-locator cache (ADR-0420 decision 6):
/// its enforced bound and its charged entry bytes. Counts only.
#[doc(hidden)]
#[must_use]
pub fn command_locator_cache_census_v1() -> [u64; 2] {
    command_locator_read::locator_cache_census()
}

#[doc(hidden)]
#[must_use]
pub fn writer_checkpoint_census_v1() -> [u64; 15] {
    checkpoint_census::CHECKPOINTS.snapshot()
}

/// The peak composite overlay charge, in bytes, that any selected asynchronous
/// checkpoint covered: the overlay's high-water mark against its ceiling.
#[doc(hidden)]
#[must_use]
pub fn writer_overlay_census_v1() -> u64 {
    checkpoint_census::peak_overlay_charge()
}

/// Journal spare-extent preparation census (ADR-0317 Amendments 1 and 2 as
/// amended by ADR-0417), reported beside the checkpoint census: background
/// preparations started, spares published, failed fills, rotations that
/// found no published spare and completed one on their own path (in total,
/// then by trigger: fullness, reanchor), rotations by trigger (fullness,
/// reanchor), in-place checkpoints by trigger (scheduled, on-demand),
/// admissions refused by a failed fill, paced pauses, the least extent
/// fullness (millionths of the rotation threshold) at which a preparation
/// started (zero when none started), background extent-maintenance jobs
/// started, and admissions that found the extent due to rotate while a
/// checkpoint owned the slot and waited for it off the writer lease. Process
/// generation totals.
#[doc(hidden)]
#[must_use]
pub fn writer_spare_census_v1() -> [u64; 15] {
    journal::spare_census()
}

/// The versioned `riffdb-journal-spare-census-v1` line for
/// [`writer_spare_census_v1`] values.
#[doc(hidden)]
#[must_use]
pub fn render_writer_spare_census_v1(values: [u64; 15]) -> String {
    let [
        started,
        prepared,
        failed,
        rotation_waits,
        waits_fullness,
        waits_reanchor,
        rotations_fullness,
        rotations_reanchor,
        in_place_scheduled,
        in_place_on_demand,
        fill_refusals,
        paced_pauses,
        min_start,
        maintenance_jobs,
        checkpoint_waits,
    ] = values;
    format!(
        "riffdb-journal-spare-census-v1\tstarted={started}\tprepared={prepared}\tfailed={failed}\trotation_waits={rotation_waits}\twaits_fullness={waits_fullness}\twaits_reanchor={waits_reanchor}\trotations_fullness={rotations_fullness}\trotations_reanchor={rotations_reanchor}\tin_place_scheduled={in_place_scheduled}\tin_place_on_demand={in_place_on_demand}\tfill_refusals={fill_refusals}\tpaced_pauses={paced_pauses}\tmin_start_progress_ppm={min_start}\tmaintenance_jobs={maintenance_jobs}\tcheckpoint_rotation_waits={checkpoint_waits}"
    )
}

/// Installs, once per process, the source of the epoch this node's persisted
/// control-plane vote maps to. While it maps above the store's lineage
/// epoch, the store writes no history receipt of its own: every receipt at
/// the physical receipt owner except the drain of journaled commands is
/// refused as unavailable, and the `CleanClose` and `DirtyActivation`
/// lifecycle receipts are deferred (ADR-0408 decision 7). Without it nothing
/// is fenced. Returns whether this call installed it.
pub fn install_vote_epoch_source(
    source: std::sync::Arc<dyn Fn() -> Option<riffdb_types::LeadershipEpochV1> + Send + Sync>,
) -> bool {
    vote_fence::install(source)
}

/// Installs (or refreshes) the per-database persisted-vote fence (`ADR-0444`).
pub fn install_vote_epoch_source_for_database(
    database_id: riffdb_types::DatabaseId,
    source: std::sync::Arc<dyn Fn() -> Option<riffdb_types::LeadershipEpochV1> + Send + Sync>,
) {
    vote_fence::install_for_database(database_id, source);
}

/// Enters a per-node vote-epoch source scope for single-threaded deterministic
/// multi-node simulation (ADR-0423 decision 3). Test-fixtures only.
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
#[must_use]
pub fn enter_vote_epoch_source(
    source: std::sync::Arc<dyn Fn() -> Option<riffdb_types::LeadershipEpochV1> + Send + Sync>,
) -> vote_fence::VoteEpochGuard {
    vote_fence::enter(source)
}

/// ADR-0423 decision 5 negative-control hooks for storage invariants.
/// Absent from release builds.
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub mod seam_storage_neg_controls {
    use std::sync::atomic::{AtomicBool, Ordering};

    static RELEASE_BEFORE_QUORUM: AtomicBool = AtomicBool::new(false);
    static WRITE_PAST_HANDOFF: AtomicBool = AtomicBool::new(false);
    static PERMISSION_SURVIVES_SWITCHOVER: AtomicBool = AtomicBool::new(false);

    /// Arms or disarms the `NoAcknowledgedLoss` negative control.
    pub fn set_release_before_quorum(armed: bool) {
        RELEASE_BEFORE_QUORUM.store(armed, Ordering::SeqCst);
    }

    /// Arms or disarms the `NoCrossingOverAcknowledgedData` (`S_handoff`) negative control.
    pub fn set_write_past_handoff(armed: bool) {
        WRITE_PAST_HANDOFF.store(armed, Ordering::SeqCst);
    }

    /// Arms or disarms the `Permissions` negative control.
    pub fn set_permission_survives_switchover(armed: bool) {
        PERMISSION_SURVIVES_SWITCHOVER.store(armed, Ordering::SeqCst);
    }

    pub(crate) fn release_before_quorum() -> bool {
        RELEASE_BEFORE_QUORUM.load(Ordering::SeqCst)
    }

    pub(crate) fn write_past_handoff() -> bool {
        WRITE_PAST_HANDOFF.load(Ordering::SeqCst)
    }

    pub(crate) fn permission_survives_switchover() -> bool {
        PERMISSION_SURVIVES_SWITCHOVER.load(Ordering::SeqCst)
    }
}

#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub use vote_fence::VoteEpochGuard;

/// The epoch step a canonical `EpochStep` receipt records, for archive
/// consumers that cross a step (ADR-0403 decisions 6 and 9); `None` for any
/// other receipt or a noncanonical one.
#[must_use]
pub fn archive_epoch_step_of_receipt_v1(
    receipt: &riffdb_storage_api::AuthoritativeTransactionV3,
) -> Option<riffdb_storage_api::StoredEpochStepAdministrationV1> {
    store::changelog_source_control::epoch_step::step_of_receipt(receipt).ok()
}

/// Reports whether background journal extent retirement or spare-extent
/// preparation is currently issuing heavy device I/O.
#[doc(hidden)]
#[must_use]
pub fn journal_extent_maintenance_active_v1() -> bool {
    journal::extent_maintenance_active()
}

/// Fixed execute-stage order for the bounded query-growth diagnostic.
///
/// Stages `point_lookup` through `scan_setup` are physically disjoint segments
/// nested inside the storage read-view callbacks the program drive makes.
/// `view_call_residual` is what remains inside those callbacks, and
/// `program_drive_exclusive` is what remains in the executor once every
/// callback is removed. The three `point_*` sub-stages decompose `point_lookup`
/// itself and are therefore already counted inside it: they are deliberately
/// excluded from the residual subtraction.
#[doc(hidden)]
pub const QUERY_EXECUTE_STAGE_LABELS_V1: [&str; 22] = [
    "publication_outer_lock",
    "publication_view_capture",
    "frontier_capture",
    "point_lookup",
    "envelope_identity_bounds",
    "payload_checksum",
    "wire_preflight",
    "prost_decode",
    "canonical_reencode",
    "semantic_reconstruct",
    "target_validate",
    "row_policy",
    "row_materialize",
    "index_epoch_read",
    "index_range_read",
    "index_entry_decode",
    "scan_setup",
    "point_open_table",
    "point_btree_get",
    "point_value_copy",
    "view_call_residual",
    "program_drive_exclusive",
];

/// Trailing fixed-cardinality census values emitted after the stage vector.
///
/// Order: overlay transition sum/max, overlay byte sum/max, authority-tail
/// byte sum/max, authority-tail command sum/max, entity point-read sum/max,
/// index-row sum/max, index-range-read sum/max, program-step sum/max.
#[doc(hidden)]
pub const QUERY_EXECUTE_TRAILING_VALUES_V1: usize = 16;

/// Number of query-execute samples merged into one ordinal window.
#[doc(hidden)]
pub const QUERY_EXECUTE_WINDOW_WIDTH_V1: usize = 256;
/// Maximum retained ordinal windows; the final window absorbs later samples.
#[doc(hidden)]
pub const QUERY_EXECUTE_WINDOW_COUNT_V1: usize = 64;

/// One bounded query-execute ordinal window.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct QueryExecuteWindowV1 {
    pub count: u64,
    pub stage_ns: [u64; QUERY_EXECUTE_STAGE_LABELS_V1.len()],
    pub overlay_transitions_sum: u64,
    pub overlay_transitions_max: u64,
    pub overlay_bytes_sum: u64,
    pub overlay_bytes_max: u64,
    pub authority_tail_bytes_sum: u64,
    pub authority_tail_bytes_max: u64,
    pub authority_tail_commands_sum: u64,
    pub authority_tail_commands_max: u64,
    pub entity_point_reads_sum: u64,
    pub entity_point_reads_max: u64,
    pub index_rows_sum: u64,
    pub index_rows_max: u64,
    pub index_range_reads_sum: u64,
    pub index_range_reads_max: u64,
    pub program_steps_sum: u64,
    pub program_steps_max: u64,
}

/// Complete fixed-cardinality process-generation query-execute census.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct QueryExecuteCensusV1 {
    pub total_count: u64,
    pub windows: [QueryExecuteWindowV1; QUERY_EXECUTE_WINDOW_COUNT_V1],
}

/// Returns the retired storage-owned V1 census, empty after WP-754.
///
/// Query execution now lives above storage; reporting zero-filled storage
/// stages as executor timing would be false evidence.
#[doc(hidden)]
#[must_use]
pub fn query_execute_census_v1() -> QueryExecuteCensusV1 {
    query_diagnostics::query_execute_census_v1()
}
mod transient;
mod validated_prefix;
mod vector_projection_control;

#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub use backup::backup_restore_selection_commitment_fixture;
pub use backup::{
    RedbOfflineBackup, RedbOfflineRestore, read_history_incarnation, stamp_history_incarnation,
    stamp_pre_fence_history_incarnation,
};
pub use catalog_dispatch::replication_catalog_digest;
pub use changelog_v3_cursor::progress::FollowerRetireAssessmentV3;
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub use changelog_v3_roots::{
    complete_history_validations_for_test, reset_complete_history_validations_for_test,
};
#[doc(hidden)]
pub use consumer::{
    EventConsumerAcknowledgementBatchV1, EventConsumerAcknowledgementEvaluationV1,
    ProtectedEventConsumerLeaseV1, ProtectedEventConsumerLeaseValidationResultV1,
    ProtectedEventConsumerLeaseValidationV1, ProtectedEventConsumerResolutionV1,
    ProtectedEventReplayDispositionV1, ProtectedEventReplayPageV1, ProtectedEventReplayResultV1,
    ProtectedEventReplayV1,
};
pub use consumer_ports::RedbEventConsumerPorts;
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub use durable_fixtures::{MigrationDurableFixture, migration_durable_fixture_set};
pub use evidence_outlet::{
    STORAGE_EVIDENCE_OUTLET_CAPACITY, StorageEvidence, StorageEvidenceDrain,
};
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub use fixtures::{
    HistoryStubCensusFixture, MALFORMED_POPULATION_ROW_FIXTURE, SealedJournalExtentSummaryFixture,
    SourceHistoryReclamationFixture, append_columnar_worker_commit_fixture,
    append_columnar_worker_commit_with_crosslinks_fixture, create_compatible_backup_fixture,
    downgrade_all_index_rows_to_v1_fixture, history_stub_census_fixture,
    hydrate_history_stubs_fixture, hydrate_overlay_commits_fixture,
    initialize_projection_source_database_fixture, join_extent_sealing_fixture,
    legacy_journal_fixture_bytes, occupy_source_working_capacity_fixture, overlay_commits_fixture,
    plant_malformed_population_row_fixture, plant_unreadable_projection_frontier_fixture,
    read_malformed_population_row_fixture, read_validated_prefix_checkpoint_bytes_fixture,
    read_validated_prefix_checkpoint_commit_sequence_fixture,
    replace_audit_row_with_stray_fence_fixture, replace_primary_admission_fixture,
    replace_with_legacy_journal_fixture, resolve_history_row_fixture,
    sealed_journal_extents_fixture, source_history_reclamation_fixture,
    strip_validated_prefix_checkpoint_fixture, unseal_journal_extent_fixture,
    withdraw_completed_validation_fixture,
};
pub use format_preflight::{
    RedbDurableFormatPreflight, RedbDurableFormatPreflightError, durable_format_fence_marker_path,
    durable_format_marker_path, preflight_durable_format_path,
};
#[doc(hidden)]
#[cfg(feature = "test-fixtures")]
pub use hooks::{RedbCheckpointTestPoint, RedbCheckpointTestSchedule};
pub use hooks::{RedbTestController, RedbTestEvent, RedbTestOperation, RedbTestPhase};
pub use journal::{
    COMPACT_EXTENT_DATA_BYTES, COMPACT_LAZY_SPARE_THRESHOLD_BYTES, COMPACT_MAX_JOURNAL_FRAME_BYTES,
    JournalExtentProfile, read_live_journal_database_id,
};
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub use maintenance::validate_maintenance_receipt_fixture;
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub use maintenance::validate_migration_receipt_fixture;
pub use maintenance::{
    ArchiveFrameSummaryV1, ArchivePitrResolutionError, ArchivePitrResolutionV1,
    ControlRollbackWriter, DEFAULT_ONLINE_STAGE_COPY_CHUNK_BYTES, MaintenanceArtifactHandle,
    MaintenanceMigrationReadV1, MaintenanceMigrationReceiptV1, MaintenanceReceiptReader,
    OfflineBackupNameRefusalV1, OfflineMaintenanceReceiptReadV1, PrimarySuffixV1,
    RedbArchiveFrames, RedbArchiveOpenError, RedbArchiveProjectionRebuild, RedbArchiveRepository,
    RedbArchiveRestoreStage, RedbBootstrapCandidate, RedbBootstrapCatalogSession,
    RedbBootstrapCustodyRead, RedbBootstrapMaterializationInput, RedbBootstrapMaterializer,
    RedbBootstrapReceiverRepository, RedbBootstrapRepository, RedbBootstrapSourceBuild,
    RedbBootstrapStage, RedbBootstrapVerification, RedbFollowerAcknowledgementPreparation,
    RedbFollowerColumnarBuild, RedbFollowerColumnarScratch, RedbHeldBootstrapSource,
    RedbMaintenanceOperationEvidence, RedbMaintenanceReconciliation, RedbMaintenanceStorage,
    RedbMigrationDiskReservation, RedbPreparedArchiveRestore, RedbPrivateArchiveRestoreCandidate,
    RedbPublishedBootstrapCandidate, RedbReplayedArchiveRestore, RedbSealedArchiveRestore,
    RedbSealedStagedRestore, RedbStagedRestore, RedbSuspendedFollowerAcknowledgement,
    RedbValidatedBootstrapCandidate, RedbValidatedPrivateArchiveRestore, RedbVerifiedArchiveBackup,
    RedbVerifiedBootstrapTransfer,
};
pub use maintenance::{
    PromotionDiscoveryV1, PromotionReceiptFindingV1, PromotionReceiptLossAcknowledgementFailureV1,
    PromotionReceiptLossAcknowledgementModeV1, PromotionReceiptLossAcknowledgementV1,
    PromotionRetirementOutcomeV1, RetiredPromotionJoinV1, RetiredPromotionReceiptV1,
    RetiredPromotionV1, ValidatedPromotionSourceV1,
};
#[doc(hidden)]
pub use maintenance::{
    RedbMaintenanceFailpoint, RedbMaintenanceTestController, RedbMaintenanceTestEvent,
};
#[doc(hidden)]
pub use media::{
    ExtentPreparationPacing, JournalMedia, JournalMediaDirectory, JournalMediaFile, MediaFile,
    MediaFileMetadata, RealJournalMedia, RedbStorageMedia,
};
pub use migration_stage::{
    FollowerMigrationSnapshotHandle, OnlineFollowerStageStanding, OnlineSourceStageStanding,
    RedbContractMigrationContext, RedbContractMigrationImmutableWitness,
    RedbContractMigrationPreflight, RedbContractMigrationStage, RedbMigrationProjectionPorts,
    RedbProposalAuditLog, complete_interrupted_follower_online_migration_cutover_if_needed,
    decode_delta_transaction, discard_follower_online_migration_stage,
    discard_follower_prepared_marker, discard_stale_follower_prepared_marker,
    extract_online_migration_sync_events, follower_online_migration_delta_spill_path,
    follower_online_migration_stage_path, follower_prepared_marker_path,
    online_follower_stage_standing, online_source_stage_standing,
    publish_follower_online_migration_stage, publish_follower_online_migration_stage_at_history,
    read_active_follower_prepared_marker, read_closed_store_history, read_follower_prepared_marker,
    snapshot_follower_for_online_migration, sweep_orphaned_follower_online_migration_stages,
    sweep_stale_follower_prepared_markers, try_resume_follower_online_migration_stage,
    write_follower_prepared_marker_durably,
};
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub use online_migration::read_online_migration_sync_event_fixture;
pub use online_migration::{
    ActivatingCutoverResolution, MembershipCutoverSettlement, RedbOnlineMigrationController,
};
pub use outbox_ports::RedbOutboxPorts;
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub use retention::OfflineStatusViewHold;
pub use retention::{
    ONLINE_RETENTION_STEP_SEQUENCES, OnlineRetentionHold, OnlineRetentionPhases,
    OnlineRetentionStep, RedbOfflineRetention, RedbOnlineRetentionLane, RetentionStatusV1,
};
pub use shared_ports::{CutoverSealOutcome, RedbSharedPorts};
pub use startup::{
    BackgroundScrubHistoricalPage, BackgroundScrubPage, OfflineIntegrityScrubReceiptV1,
    RedbBackgroundScrubSession, RedbCompletionAuthority, RedbHistoricalEvidenceEnd,
    RedbOfflineIntegrityScrub, RedbStructuralEvidenceEnd, RedbStructuralEvidenceSession,
};
pub use store::changelog_source_control::hold_advance::CountedAcknowledgementSource;
#[cfg(any(test, feature = "test-fixtures"))]
#[doc(hidden)]
pub use store::fixture_store_instance_id;
#[doc(hidden)]
pub use store::{REPAIR_PROGRESS_SENTINEL, reset_last_repair_progress_for_tests};
pub use store::{
    RedbCommitProfile, RedbDormantPorts, RedbDurabilityEpoch, RedbFollowerApplier,
    RedbFollowerProjectionPorts, RedbFollowerProjectionRecovery,
    RedbFollowerRecoveryCatalogSession, RedbFollowerStore, RedbHoldAdvanceOffers,
    RedbOperationalPorts, RedbStore, last_repair_progress_basis_points,
};
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub use switchover_forgery_fixture::{
    SwitchoverControlForgeryV1, audit_row_digest_fixture, forge_switchover_anchor_receipt_fixture,
    resolve_anchor_control_fixture,
};
#[doc(hidden)]
pub use validated_prefix::{
    GracefulCheckpointCloseReceiptV1, GracefulCheckpointDispositionV1, GracefulLifecycleOutcomeV1,
};

pub use administration::{
    OfflineCapabilityInspectionV1, OfflineCapabilityListPageV1, OfflineCapabilitySummaryV1,
    RedbOfflineCapabilityInventory,
};
pub use compaction::{MAX_COMPACTION_PASSES, RedbOfflineCompaction, StorageCompactionResultV1};
pub use owned_snapshot::RedbOwnedSnapshot;
#[cfg(feature = "test-fixtures")]
pub use owned_snapshot::{
    arm_transient_io_entity_read, disarm_transient_io_entity_read,
    install_entity_materialization_probe,
};

#[path = "store/source_native_numerical_pool.rs"]
mod source_native_numerical_pool;

#[cfg(unix)]
pub use maintenance::{
    SourceMaintenanceAccessV1, SourceOfflineStorageSlotV1, SourceOrdinaryMaintenanceV1,
};

#[cfg(test)]
mod source_usage_architecture_tests;

#[cfg(test)]
mod streaming_covered_tests;

#[cfg(any(test, feature = "projection-source-driver"))]
mod source_staging_backend;

#[cfg(test)]
mod source_staging_virtual;

#[cfg(any(test, feature = "projection-source-driver"))]
mod source_evaluation_work;

#[cfg(any(test, feature = "projection-source-driver"))]
#[allow(unreachable_pub)]
pub(crate) mod source_checkpoint_adapter;
