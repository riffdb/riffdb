//! Checked production startup gate for one redb-backed database.

#[path = "startup_archive_evidence.rs"]
mod archive_evidence;
#[path = "startup_promotion.rs"]
pub(crate) mod promotion;

use std::error::Error;
use std::fmt;
use std::path::Path;

use riffdb_catalog::{CatalogError, ValidatedCatalogHistory, ValidatedContractBundle};
use riffdb_commit::{
    DatabaseInitializationDecision, DatabaseInitializationExecutor, InitializedDatabase,
};
use riffdb_storage_api::{
    AdministrationSequenceAllocator, ApplicationSequenceAllocator, EvidencePageLimit,
    RetainedMetadataV1, StartupValidationInputs, StorageError, StructuralEvidenceCursor,
    StructuralEvidenceEnd, StructuralEvidencePage, StructuralEvidenceSession, StructurallyOpened,
};
use riffdb_storage_redb::{
    RedbCommitProfile, RedbDormantPorts, RedbDurableFormatPreflight,
    RedbDurableFormatPreflightError, RedbOperationalPorts, RedbStore,
    preflight_durable_format_path,
};
use riffdb_types::{ContractBundleHash, ContractLineage, ContractVersion, DatabaseId};

use crate::identifiers::{DatabaseIdCandidateSource, ServerIdentifierSourceError};
use crate::startup_census::{StartupStage, timed};

const STARTUP_EVIDENCE_PAGE_ITEMS: u32 = 500;

#[cfg(feature = "test-fixtures")]
const EXTERNAL_KILL_BARRIER_ENV: &str = "RIFFDB_TEST_REDB_EXTERNAL_KILL_BARRIER";

/// Checked durable lifecycle selected from the same startup snapshot.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ValidatedStartupLifecycle {
    /// No durable bootstrap marker exists; only restricted Health and bootstrap are legal.
    BootstrapRequired,
    /// Bootstrap is durable, but no active contract exists yet.
    DeploymentRequired,
    /// Bootstrap and an exactly matching active contract are durable.
    ActiveContract,
}

/// Independent capacity state of both authoritative sequence allocators.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ValidatedAllocatorCapacity {
    /// Both allocators can assign another sequence.
    Available,
    /// Only the application allocator is exhausted.
    ApplicationExhausted,
    /// Only the administration allocator is exhausted.
    AdministrationExhausted,
    /// Neither allocator can assign another sequence.
    BothExhausted,
}

/// The private result of joining storage and catalog startup evidence.
///
/// Construction activates the redb ports exactly once, after every checked
/// same-session join. It is not itself a public or durable readiness format.
pub(crate) struct CheckedRedbStartup {
    database_id: DatabaseId,
    retained_metadata: RetainedMetadataV1,
    catalog_history: ValidatedCatalogHistory,
    lifecycle: ValidatedStartupLifecycle,
    allocator_capacity: ValidatedAllocatorCapacity,
    operational_ports: RedbOperationalPorts,
    replication_publisher:
        Option<std::sync::Arc<crate::replication_publication::ReplicationPublication>>,
    replication_publications: Option<crate::replication_publication::ReplicationPublishedSnapshots>,
    promotion: Option<riffdb_storage_api::StoredPromotionAdministrationV1>,
}

impl CheckedRedbStartup {
    pub(crate) const fn database_id(&self) -> DatabaseId {
        self.database_id
    }

    pub(crate) const fn retained_metadata(&self) -> &RetainedMetadataV1 {
        &self.retained_metadata
    }

    pub(crate) const fn catalog_history(&self) -> &ValidatedCatalogHistory {
        &self.catalog_history
    }

    pub(crate) const fn lifecycle(&self) -> ValidatedStartupLifecycle {
        self.lifecycle
    }

    pub(crate) const fn allocator_capacity(&self) -> ValidatedAllocatorCapacity {
        self.allocator_capacity
    }

    /// Compares complete receipt-bound staged authority after fresh startup.
    /// Repeated interrupted startups may append only empty DirtyActivation
    /// receipts. Every replicated-authoritative row and the original anchor
    /// remain exact. Both cursors retain at most one bounded item at a time.
    pub(crate) fn matches_archive_restore_evidence(
        &self,
        expected: Box<dyn riffdb_storage_api::AuthoritativeStateCursorV3>,
    ) -> Result<bool, ()> {
        archive_evidence::matches(&self.operational_ports, expected)
    }

    /// Immutable original control, retained only after complete source validation
    /// and exact external receipt reconciliation for this runtime generation.
    pub(crate) fn take_promotion(
        &mut self,
    ) -> Option<riffdb_storage_api::StoredPromotionAdministrationV1> {
        self.promotion.take()
    }

    pub(crate) fn take_replication_publisher(
        &mut self,
    ) -> Option<std::sync::Arc<crate::replication_publication::ReplicationPublication>> {
        self.replication_publisher.take()
    }

    pub(crate) fn take_replication_publications(
        &mut self,
    ) -> Option<crate::replication_publication::ReplicationPublishedSnapshots> {
        self.replication_publications.take()
    }

    /// Reads `(leadership_epoch, transaction_sequence)` from the already-open
    /// store so pre-participation rollback checks never need to re-open a
    /// locked `database.redb` (ADR-0387 Amendment 10).
    pub(crate) fn durable_history_tail(&self) -> Option<(u64, u64)> {
        let history = self
            .operational_ports
            .read_current_history_state_v3()
            .ok()?;
        Some((
            history.lineage().leadership_epoch().get(),
            history.tail().sequence().get(),
        ))
    }

    pub(crate) fn into_parts(
        self,
    ) -> (
        DatabaseId,
        RetainedMetadataV1,
        ValidatedCatalogHistory,
        ValidatedStartupLifecycle,
        ValidatedAllocatorCapacity,
        RedbOperationalPorts,
    ) {
        (
            self.database_id,
            self.retained_metadata,
            self.catalog_history,
            self.lifecycle,
            self.allocator_capacity,
            self.operational_ports,
        )
    }
}

impl fmt::Debug for CheckedRedbStartup {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CheckedRedbStartup")
            .field("database_id", &self.database_id)
            .field("catalog_history", &"[CHECKED]")
            .field("lifecycle", &self.lifecycle)
            .field("allocator_capacity", &self.allocator_capacity)
            .field("operational_ports", &"[ACTIVATED]")
            .finish()
    }
}

/// Closed fail-closed reason for rejecting a startup proof join.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum StartupIntegrityFailure {
    InitializationIdentityMismatch,
    StructuralContinuationMismatch,
    StructuralFinding,
    CatalogSessionMismatch,
    RetainedIdentityMismatch,
    ActiveCatalogMismatch,
    InvalidBootstrapLifecycle,
    PrivateRestoreInputMismatch,
}

/// One completed startup pass. Before 1.0 a pass never yields an index
/// migration (`ADR-0399`): a legacy row fails catalog validation instead.
struct RedbStartupPass {
    catalog_history: ValidatedCatalogHistory,
    structurally_opened: StructurallyOpened<RedbDormantPorts>,
}

/// Closed source-free durable-format reason discovered before redb can open,
/// or by the catalog and origin decision right after it (`ADR-0399`
/// decisions 2 and 3).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum StartupFormatFailure {
    /// The marker or filesystem inventory could not prove a safe action, or
    /// another release's markers were found: the typed unsupported format.
    Preflight(RedbDurableFormatPreflightError),
    /// The release marker pair is present but the store's catalog is not V3
    /// or its origin is not `FreshV3` (`require_fresh_v3_origin`); the store
    /// was written by another build. The repairing open that precedes the
    /// check may repair engine allocator state but changes no row or marker.
    UnsupportedOrigin,
    /// The store's markers, catalog and origin are this release's, but
    /// validation found a secondary-index row in an encoding this release does
    /// not read (a V1 row). The open had already committed its own lifecycle
    /// writes, so only the logical content and the format markers are
    /// unchanged (`ADR-0399` decision 3).
    EarlierIndexRowEncoding,
    /// As [`Self::EarlierIndexRowEncoding`], for a saga row or saga journal
    /// frame in an encoding this release does not read (a V1 saga, `ADR-0381`
    /// decision 11). A `.sagalog` keeps its storage-class refusal line.
    EarlierSagaEncoding,
}

impl StartupFormatFailure {
    /// The typed refusal for an open-time storage error, when it names one.
    /// Only the origin check maps to [`Self::UnsupportedOrigin`]; every other
    /// cause keeps the storage-class refusal or its own reason.
    fn from_storage(error: &StorageError) -> Option<Self> {
        use riffdb_storage_api::FormatRefusalCause;
        match error.format_cause()? {
            FormatRefusalCause::UnsupportedOrigin => Some(Self::UnsupportedOrigin),
            FormatRefusalCause::EarlierIndexRowEncoding => Some(Self::EarlierIndexRowEncoding),
            FormatRefusalCause::EarlierSagaEncoding => Some(Self::EarlierSagaEncoding),
            FormatRefusalCause::EarlierRelease
            | FormatRefusalCause::NewerRelease
            | FormatRefusalCause::NotAStore => None,
        }
    }

    /// The closed remedy the structured failure event names for a store a
    /// newer release wrote (`ADR-0401` decision 2). Every other format
    /// refusal keeps its existing event, which carries the refusal text.
    pub(crate) fn newer_release_remedy(&self) -> Option<riffdb_storage_api::FormatRemedy> {
        match self {
            Self::Preflight(RedbDurableFormatPreflightError::Unsupported(refusal))
                if refusal.is_newer_release() =>
            {
                Some(refusal.remedy())
            }
            Self::Preflight(_)
            | Self::UnsupportedOrigin
            | Self::EarlierIndexRowEncoding
            | Self::EarlierSagaEncoding => None,
        }
    }

    fn write_row_encoding(
        formatter: &mut fmt::Formatter<'_>,
        what: &str,
        reason: &str,
    ) -> fmt::Result {
        let binary = riffdb_storage_api::current_durable_format_manifest().identity();
        write!(
            formatter,
            "unsupported_format: the store holds a {what} encoding this release does not read; reason={reason} binary=alpha-{}.{}; action=create_new_database; next: {}; the logical content and format markers are unchanged",
            binary.epoch().get(),
            binary.writer().get(),
            riffdb_storage_api::SafeFormatCommand::CreateNewDatabase.render(),
        )
    }
}

impl fmt::Display for StartupFormatFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Preflight(error) => write!(
                formatter,
                "durable-format preflight failed before database open: {error}; no data was changed"
            ),
            Self::UnsupportedOrigin => {
                let binary = riffdb_storage_api::current_durable_format_manifest().identity();
                write!(
                    formatter,
                    "unsupported_format: this release does not open data written by another release; retained=alpha-{}.{} origin=not_fresh_v3 binary=alpha-{}.{}; action=create_new_database; next: {}; the open may repair engine allocator state; no row and no marker was changed",
                    binary.epoch().get(),
                    binary.writer().get(),
                    binary.epoch().get(),
                    binary.writer().get(),
                    riffdb_storage_api::SafeFormatCommand::CreateNewDatabase.render(),
                )
            }
            Self::EarlierIndexRowEncoding => {
                Self::write_row_encoding(formatter, "secondary-index row", "earlier_row_encoding")
            }
            Self::EarlierSagaEncoding => {
                Self::write_row_encoding(formatter, "saga row", "earlier_saga_encoding")
            }
        }
    }
}

/// Private startup failure retaining only already-safe lower classifications.
#[derive(Clone, Eq, PartialEq)]
pub(crate) enum RedbStartupError {
    Format(StartupFormatFailure),
    Storage(StorageError),
    Catalog(CatalogError),
    Identifier(ServerIdentifierSourceError),
    Integrity(StartupIntegrityFailure),
}

impl fmt::Debug for RedbStartupError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Format(error) => formatter.debug_tuple("Format").field(error).finish(),
            Self::Storage(error) => formatter.debug_tuple("Storage").field(error).finish(),
            Self::Catalog(error) => formatter.debug_tuple("Catalog").field(error).finish(),
            Self::Identifier(_) => formatter.write_str("Identifier([REDACTED])"),
            Self::Integrity(reason) => formatter.debug_tuple("Integrity").field(reason).finish(),
        }
    }
}

impl fmt::Display for RedbStartupError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Format(error) => error.fmt(formatter),
            Self::Storage(_) | Self::Catalog(_) | Self::Identifier(_) | Self::Integrity(_) => {
                formatter.write_str("database startup validation failed")
            }
        }
    }
}

impl Error for RedbStartupError {}

impl From<StorageError> for RedbStartupError {
    fn from(error: StorageError) -> Self {
        // The refusal names what was found: only the origin check is the
        // origin refusal, and an earlier row encoding names its row kind.
        match StartupFormatFailure::from_storage(&error) {
            Some(failure) => Self::Format(failure),
            None => Self::Storage(error),
        }
    }
}

impl From<CatalogError> for RedbStartupError {
    fn from(error: CatalogError) -> Self {
        // Catalog validation refuses a V1 secondary-index row with that cause.
        // Before 1.0 that is the typed unsupported-format refusal naming it
        // (`ADR-0399` decisions 1 and 3); no other catalog failure is.
        if error.format_cause()
            == Some(riffdb_storage_api::FormatRefusalCause::EarlierIndexRowEncoding)
        {
            return Self::Format(StartupFormatFailure::EarlierIndexRowEncoding);
        }
        Self::Catalog(error)
    }
}

impl From<ServerIdentifierSourceError> for RedbStartupError {
    fn from(error: ServerIdentifierSourceError) -> Self {
        Self::Identifier(error)
    }
}

/// Opens and completely validates one production redb database.
#[cfg(test)]
pub(crate) fn open_redb_startup(
    path: &Path,
    inputs: StartupValidationInputs,
    database_ids: &DatabaseIdCandidateSource,
) -> Result<CheckedRedbStartup, RedbStartupError> {
    open_redb_startup_with_commit_profile(path, inputs, database_ids, RedbCommitProfile::Standard)
}

/// Opens and validates one database under the selected application profile
/// and the Standard extent profile. Production opens name the configured
/// extent profile through [`open_redb_startup_with_extent_profile`].
#[cfg(test)]
pub(crate) fn open_redb_startup_with_commit_profile(
    path: &Path,
    inputs: StartupValidationInputs,
    database_ids: &DatabaseIdCandidateSource,
    application_commit_profile: RedbCommitProfile,
) -> Result<CheckedRedbStartup, RedbStartupError> {
    open_redb_startup_with_extent_profile(
        path,
        inputs,
        database_ids,
        application_commit_profile,
        riffdb_storage_redb::JournalExtentProfile::Standard,
    )
}

/// Opens and validates one database under the selected application and journal extent profiles.
pub(crate) fn open_redb_startup_with_extent_profile(
    path: &Path,
    inputs: StartupValidationInputs,
    database_ids: &DatabaseIdCandidateSource,
    application_commit_profile: RedbCommitProfile,
    extent_profile: riffdb_storage_redb::JournalExtentProfile,
) -> Result<CheckedRedbStartup, RedbStartupError> {
    open_redb_startup_with_profiles(
        path,
        inputs,
        database_ids,
        application_commit_profile,
        crate::config::DatabaseStorageProfiles {
            extent_profile,
            cache_profile: riffdb_storage_redb::RedbCacheProfile::Standard,
        },
    )
}

/// Opens and validates one database under the selected application, journal
/// extent, and cache sizing profiles (`ADR-0446` Decision 1).
pub(crate) fn open_redb_startup_with_profiles(
    path: &Path,
    inputs: StartupValidationInputs,
    database_ids: &DatabaseIdCandidateSource,
    application_commit_profile: RedbCommitProfile,
    profiles: crate::config::DatabaseStorageProfiles,
) -> Result<CheckedRedbStartup, RedbStartupError> {
    let (publication, reader) = crate::replication_publication::ReplicationPublication::channel();
    let store = timed(StartupStage::StoreOpen, || {
        preflight_redb_startup_format(path)?;
        open_redb_store(
            path,
            application_commit_profile,
            profiles.extent_profile,
            profiles.cache_profile,
            publication.clone(),
        )
    })?;
    complete_redb_startup_with_publication(store, inputs, database_ids, publication, reader)
}

/// Fresh ordinary restore readiness bound by the native persisted receipt.
pub(crate) fn open_published_restore_startup(
    storage: &riffdb_storage_redb::RedbMaintenanceStorage,
    operation_id: riffdb_types::OfflineMaintenanceOperationId,
    inputs: StartupValidationInputs,
    application_commit_profile: RedbCommitProfile,
) -> Result<CheckedRedbStartup, RedbStartupError> {
    let (publication, reader) = crate::replication_publication::ReplicationPublication::channel();
    let session = timed(StartupStage::EvidenceBegin, || {
        preflight_redb_startup_format(storage.configured_database_file())?;
        storage
            .begin_published_restore_readiness(
                operation_id,
                inputs,
                application_commit_profile,
                publication.clone(),
            )
            .map_err(RedbStartupError::from)
    })?;
    let database_id = session.database_id();
    let RedbStartupPass {
        catalog_history,
        structurally_opened,
    } = run_redb_evidence_session(session, database_id)?;
    let mut checked = complete_ready_redb_startup(catalog_history, structurally_opened)?;
    riffdb_storage_api::ChangelogPublicationPort::observe_published_snapshot_v3(
        publication.as_ref(),
        checked
            .operational_ports
            .published_changelog_snapshot_v3()?,
    );
    checked.replication_publisher = Some(publication);
    checked.replication_publications = Some(reader);
    Ok(checked)
}

/// Preserves the ordinary startup proof joins while refusing private-stage repair.
#[cfg(test)]
pub(crate) fn open_staged_redb_startup_with_commit_profile(
    stage: &riffdb_storage_redb::RedbStagedRestore,
    inputs: StartupValidationInputs,
    database_ids: &DatabaseIdCandidateSource,
    application_commit_profile: RedbCommitProfile,
) -> Result<CheckedRedbStartup, RedbStartupError> {
    let (publication, reader) = crate::replication_publication::ReplicationPublication::channel();
    let store = timed(StartupStage::StoreOpen, || {
        preflight_redb_startup_format(stage.staged_database_file())?;
        stage
            .open_authorization_store(application_commit_profile, publication.clone())
            .map_err(RedbStartupError::from)
    })?;
    complete_redb_startup_with_publication(store, inputs, database_ids, publication, reader)
}

fn complete_redb_startup_with_publication(
    store: RedbStore,
    inputs: StartupValidationInputs,
    database_ids: &DatabaseIdCandidateSource,
    publication: std::sync::Arc<crate::replication_publication::ReplicationPublication>,
    reader: crate::replication_publication::ReplicationPublishedSnapshots,
) -> Result<CheckedRedbStartup, RedbStartupError> {
    let mut checked = complete_redb_startup(store, inputs, || {
        Ok((
            database_ids.next_database_id()?,
            database_ids.next_store_instance_id()?,
        ))
    })?;
    // Seed after the unchanged startup proof join and V3 activation. Restart
    // serves retained history immediately even if no new command arrives.
    riffdb_storage_api::ChangelogPublicationPort::observe_published_snapshot_v3(
        publication.as_ref(),
        checked
            .operational_ports
            .published_changelog_snapshot_v3()?,
    );
    checked.replication_publisher = Some(publication);
    checked.replication_publications = Some(reader);
    Ok(checked)
}

#[cfg(not(feature = "test-fixtures"))]
fn open_redb_store(
    path: &Path,
    application_commit_profile: RedbCommitProfile,
    extent_profile: riffdb_storage_redb::JournalExtentProfile,
    cache_profile: riffdb_storage_redb::RedbCacheProfile,
    publication: std::sync::Arc<dyn riffdb_storage_api::ChangelogPublicationPort>,
) -> Result<RedbStore, RedbStartupError> {
    RedbStore::open_with_commit_profile_and_changelog_port_profiles(
        path,
        application_commit_profile,
        extent_profile,
        cache_profile,
        publication,
    )
    .map_err(RedbStartupError::from)
}

#[cfg(feature = "test-fixtures")]
fn open_redb_store(
    path: &Path,
    application_commit_profile: RedbCommitProfile,
    extent_profile: riffdb_storage_redb::JournalExtentProfile,
    cache_profile: riffdb_storage_redb::RedbCacheProfile,
    publication: std::sync::Arc<dyn riffdb_storage_api::ChangelogPublicationPort>,
) -> Result<RedbStore, RedbStartupError> {
    let Some(marker) = std::env::var_os(EXTERNAL_KILL_BARRIER_ENV) else {
        return RedbStore::open_with_commit_profile_and_changelog_port_profiles(
            path,
            application_commit_profile,
            extent_profile,
            cache_profile,
            publication,
        )
        .map_err(RedbStartupError::from);
    };
    RedbStore::open_with_test_controller_and_changelog_publication_port(
        path,
        application_commit_profile,
        riffdb_storage_redb::RedbTestController::wait_before_commit_for_external_kill(
            riffdb_storage_redb::RedbTestOperation::DeferredCommandBatch,
            marker,
        ),
        publication,
    )
    .map_err(RedbStartupError::from)
}

/// AFC-002 and `ADR-0399` decision 3 on every role path: a store whose
/// decoded markers are another release's, or whose markers do not decode, is
/// refused with the ordinary startup format refusal before the maintenance
/// owner is acquired and before any role discovery or maintenance-receipt
/// reconciliation reads or repairs it. An ambiguous or unavailable inventory
/// may be this release's own interrupted publication, which reconciliation
/// completes first. It is then decided by whichever check reaches it next:
/// on a follower, promotion discovery can refuse it before the ordinary
/// startup preflight runs.
pub(crate) fn refuse_foreign_format_before_role_recovery(
    path: &Path,
) -> Result<(), RedbStartupError> {
    foreign_format_refusal(path).map_or(Ok(()), |refusal| Err(RedbStartupError::Format(refusal)))
}

/// The format refusal [`refuse_foreign_format_before_role_recovery`] decides,
/// as the typed failure itself: markers only, nothing written.
pub(crate) fn foreign_format_refusal(path: &Path) -> Option<StartupFormatFailure> {
    match preflight_durable_format_path(path) {
        Err(
            error @ (RedbDurableFormatPreflightError::Unsupported(_)
            | RedbDurableFormatPreflightError::Marker(_)
            | RedbDurableFormatPreflightError::EarlierJournalEncoding
            | RedbDurableFormatPreflightError::NotAStore),
        ) => Some(StartupFormatFailure::Preflight(error)),
        Ok(_)
        | Err(
            RedbDurableFormatPreflightError::AmbiguousInventory
            | RedbDurableFormatPreflightError::Unavailable,
        ) => None,
    }
}

/// ADR-0399 decision 2: only no store or the exact release marker pair
/// passes; every other inventory is refused before any engine open.
fn preflight_redb_startup_format(path: &Path) -> Result<(), RedbStartupError> {
    match preflight_durable_format_path(path) {
        Ok(
            RedbDurableFormatPreflight::InitializeCurrent | RedbDurableFormatPreflight::OpenCurrent,
        ) => Ok(()),
        Err(error) => Err(RedbStartupError::Format(StartupFormatFailure::Preflight(
            error,
        ))),
    }
}

fn complete_redb_startup<Candidate>(
    store: RedbStore,
    inputs: StartupValidationInputs,
    candidate: Candidate,
) -> Result<CheckedRedbStartup, RedbStartupError>
where
    Candidate:
        FnOnce()
            -> Result<(DatabaseId, riffdb_types::StoreInstanceId), ServerIdentifierSourceError>,
{
    let initialized = match DatabaseInitializationExecutor::new(store).probe()? {
        DatabaseInitializationDecision::Existing(initialized) => initialized,
        DatabaseInitializationDecision::NeedsInitialization(permit) => {
            let (database_id, store_instance) = candidate()?;
            permit
                .initialize(database_id, store_instance)?
                .into_initialized_database()
        }
    };
    complete_initialized_redb_startup(initialized, inputs)
}

fn complete_initialized_redb_startup(
    initialized: InitializedDatabase<RedbStore>,
    inputs: StartupValidationInputs,
) -> Result<CheckedRedbStartup, RedbStartupError> {
    let RedbStartupPass {
        catalog_history,
        structurally_opened,
    } = run_redb_startup_pass(initialized, inputs)?;
    complete_ready_redb_startup(catalog_history, structurally_opened)
}

fn run_redb_startup_pass(
    initialized: InitializedDatabase<RedbStore>,
    inputs: StartupValidationInputs,
) -> Result<RedbStartupPass, RedbStartupError> {
    let initialized_database_id = initialized.database_id();
    let session = timed(StartupStage::EvidenceBegin, || {
        initialized.begin_structural_evidence(inputs)
    })?;
    run_redb_evidence_session(session, initialized_database_id)
}

fn run_redb_evidence_session(
    mut session: riffdb_storage_redb::RedbStructuralEvidenceSession,
    initialized_database_id: DatabaseId,
) -> Result<RedbStartupPass, RedbStartupError> {
    report_clean_close_startup_selection(&session);
    if session.database_id() != initialized_database_id {
        return Err(RedbStartupError::Integrity(
            StartupIntegrityFailure::InitializationIdentityMismatch,
        ));
    }

    let structural_end = timed(StartupStage::StructuralDrain, || {
        drive_structural_evidence(&mut session)
    })?;
    let validation = timed(StartupStage::CatalogHistory, || {
        session.validate_startup_catalog_history()
    })?;
    let (catalog_outcome, historical_end) = validation.into_parts();
    crate::startup_census::record_recovery_owned_bytes(session.recovery_owned_peak_bytes());
    let storage_outcome = timed(StartupStage::EvidenceFinish, || {
        session.finish(structural_end, historical_end)
    })
    .map_err(RedbStartupError::from)?;
    let catalog_history = catalog_outcome;
    let opened = storage_outcome;
    if !catalog_history.matches(initialized_database_id, opened.open_session_id()) {
        return Err(RedbStartupError::Integrity(
            StartupIntegrityFailure::CatalogSessionMismatch,
        ));
    }
    Ok(RedbStartupPass {
        catalog_history,
        structurally_opened: opened,
    })
}

/// Names the startup path this open selected, and why, on one stderr line.
///
/// Emitted immediately after the validation session opens — before the pass
/// itself runs — because the cost being diagnosed is the pass. On a large
/// database the complete pass is tens of minutes of SHA-256 and record
/// decoding, and until this line existed the nine preconditions that decline
/// the ADR-0157 bounded path all presented as the identical symptom: a start
/// that never becomes ready. Waiting for the pass to finish before reporting
/// would report only what an operator already knows.
///
/// The reason is a closed enum discriminant carrying no path, key, value, or
/// identity — the same disclosure rule the startup-refusal lines follow. Purely
/// observational: it cannot select startup behavior.
fn report_clean_close_startup_selection(
    session: &riffdb_storage_redb::RedbStructuralEvidenceSession,
) {
    crate::operational_logging::emit(
        crate::operational_logging::OperationalEvent::StartupSelection(session),
    );
}

fn complete_ready_redb_startup(
    catalog_history: ValidatedCatalogHistory,
    structurally_opened: StructurallyOpened<RedbDormantPorts>,
) -> Result<CheckedRedbStartup, RedbStartupError> {
    let (database_id, open_session_id, retained_metadata, dormant_ports) =
        structurally_opened.into_parts();
    let (lifecycle, allocator_capacity) = validate_ready_join(
        &catalog_history,
        database_id,
        open_session_id,
        &retained_metadata,
    )?;

    // This is the sole activation call. Later replication seeding uses only the
    // validated operational reader; it cannot replace or bypass this proof join.
    let operational_ports = timed(StartupStage::PortActivation, || {
        dormant_ports.into_operational_after_catalog_validation()
    })?;
    // An old saga format the start can see without reading every saga: a
    // `.sagalog` beside a catalog V3 store (`ADR-0381` decision 11). It is the
    // storage-class `IncompatibleFormat` refusal, not the catalog or origin
    // refusal: the store's own catalog and origin already validated.
    operational_ports
        .refuse_legacy_saga_log()
        .map_err(RedbStartupError::Storage)?;
    Ok(CheckedRedbStartup {
        database_id,
        retained_metadata,
        catalog_history,
        lifecycle,
        allocator_capacity,
        operational_ports,
        replication_publisher: None,
        replication_publications: None,
        promotion: None,
    })
}

/// The ordinary startup joins over native owned restore evidence, releasing
/// only the immutable staged authorization reader. No source activation occurs.
pub(crate) struct CheckedPrivateRestoreAuthorization {
    database_id: DatabaseId,
    reader: riffdb_storage_redb::RedbOwnedSnapshot,
}

impl CheckedPrivateRestoreAuthorization {
    pub(crate) fn into_reader(self) -> (DatabaseId, riffdb_storage_redb::RedbOwnedSnapshot) {
        (self.database_id, self.reader)
    }
}

pub(crate) fn complete_owned_staged_authorization_join(
    evidence: riffdb_storage_redb::RedbPrivateRestoreAuthorization,
    inputs: &StartupValidationInputs,
) -> Result<CheckedPrivateRestoreAuthorization, RedbStartupError> {
    if !evidence.matches_inputs(inputs) {
        return Err(RedbStartupError::Integrity(
            StartupIntegrityFailure::PrivateRestoreInputMismatch,
        ));
    }
    let (database_id, session, retained_metadata, catalog_history, reader) =
        evidence.into_parts()?;
    // Reuse every ordinary catalog/session, retained identity, active catalog,
    // bootstrap lifecycle and both allocator-capacity predicate unchanged.
    let (_lifecycle, _allocator_capacity) =
        validate_ready_join(&catalog_history, database_id, session, &retained_metadata)?;
    Ok(CheckedPrivateRestoreAuthorization {
        database_id,
        reader,
    })
}

fn validate_ready_join(
    catalog: &ValidatedCatalogHistory,
    database_id: DatabaseId,
    session: riffdb_storage_api::OpenSessionId,
    retained: &RetainedMetadataV1,
) -> Result<(ValidatedStartupLifecycle, ValidatedAllocatorCapacity), RedbStartupError> {
    if !catalog.matches(database_id, session) {
        return Err(RedbStartupError::Integrity(
            StartupIntegrityFailure::CatalogSessionMismatch,
        ));
    }
    validate_retained_join(
        database_id,
        retained,
        catalog.active().map(active_catalog_identity),
    )
}

/// Complete unchanged structural/catalog/retained proof join, releasing only a
/// follower applier. There is no initialization, migration, or source activation.
pub(crate) struct CheckedRedbFollowerStartup {
    pub(crate) database_id: DatabaseId,
    pub(crate) retained_metadata: RetainedMetadataV1,
    pub(crate) catalog_history: ValidatedCatalogHistory,
    pub(crate) lifecycle: ValidatedStartupLifecycle,
    pub(crate) allocator_capacity: ValidatedAllocatorCapacity,
    pub(crate) applier: riffdb_storage_redb::RedbFollowerApplier,
}

/// Move-only evidence retained from the same unchanged startup that released
/// the receiver's sole applier. It grants no storage mutation capability.
pub(crate) struct FollowerStartupEvidence {
    pub(crate) database_id: DatabaseId,
    pub(crate) retained_metadata: RetainedMetadataV1,
    pub(crate) catalog_history: ValidatedCatalogHistory,
    pub(crate) lifecycle: ValidatedStartupLifecycle,
    pub(crate) allocator_capacity: ValidatedAllocatorCapacity,
}
impl CheckedRedbFollowerStartup {
    pub(crate) fn into_parts(
        self,
    ) -> (
        riffdb_storage_redb::RedbFollowerApplier,
        FollowerStartupEvidence,
    ) {
        (
            self.applier,
            FollowerStartupEvidence {
                database_id: self.database_id,
                retained_metadata: self.retained_metadata,
                catalog_history: self.catalog_history,
                lifecycle: self.lifecycle,
                allocator_capacity: self.allocator_capacity,
            },
        )
    }
}

#[cfg(test)]
pub(crate) fn open_redb_follower_startup(
    path: &Path,
    inputs: StartupValidationInputs,
) -> Result<CheckedRedbFollowerStartup, RedbStartupError> {
    open_redb_follower_startup_cancellable(
        path,
        inputs,
        std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
    )
}

#[cfg(test)]
pub(crate) fn open_redb_follower_startup_cancellable(
    path: &Path,
    inputs: StartupValidationInputs,
    cancellation: std::sync::Arc<std::sync::atomic::AtomicBool>,
) -> Result<CheckedRedbFollowerStartup, RedbStartupError> {
    open_redb_follower_startup_with_profiles_cancellable(
        path,
        inputs,
        RedbCommitProfile::Standard,
        riffdb_storage_redb::JournalExtentProfile::Standard,
        cancellation,
    )
}

pub(crate) fn open_redb_follower_startup_with_profiles_cancellable(
    path: &Path,
    inputs: StartupValidationInputs,
    commit_profile: RedbCommitProfile,
    extent_profile: riffdb_storage_redb::JournalExtentProfile,
    cancellation: std::sync::Arc<std::sync::atomic::AtomicBool>,
) -> Result<CheckedRedbFollowerStartup, RedbStartupError> {
    open_redb_follower_startup_with_all_profiles_cancellable(
        path,
        inputs,
        commit_profile,
        extent_profile,
        riffdb_storage_redb::RedbCacheProfile::Standard,
        cancellation,
    )
}

pub(crate) fn open_redb_follower_startup_with_all_profiles_cancellable(
    path: &Path,
    inputs: StartupValidationInputs,
    commit_profile: RedbCommitProfile,
    extent_profile: riffdb_storage_redb::JournalExtentProfile,
    cache_profile: riffdb_storage_redb::RedbCacheProfile,
    cancellation: std::sync::Arc<std::sync::atomic::AtomicBool>,
) -> Result<CheckedRedbFollowerStartup, RedbStartupError> {
    crate::replication_bootstrap::check_cancel(&cancellation)?;
    let store = crate::replication_bootstrap::recover_follower_projections(
        riffdb_storage_redb::RedbFollowerStore::open_with_profiles(
            path,
            commit_profile,
            extent_profile,
            cache_profile,
        )?,
        inputs.clone(),
        std::sync::Arc::clone(&cancellation),
    )?;
    let session = store
        .begin_structural_evidence_cancellable(inputs, std::sync::Arc::clone(&cancellation))?;
    let database_id = session.database_id();
    let evidence = run_redb_evidence_session(session, database_id);
    crate::replication_bootstrap::check_cancel(&cancellation)?;
    let RedbStartupPass {
        catalog_history,
        structurally_opened,
    } = evidence?;
    let (database_id, session, retained_metadata, dormant) = structurally_opened.into_parts();
    let (lifecycle, allocator_capacity) =
        validate_ready_join(&catalog_history, database_id, session, &retained_metadata)?;
    let applier = dormant.into_follower_after_catalog_validation_cancellable(&cancellation)?;
    if let Ok(active_prepares) = applier.read_active_online_migration_prepares_sync() {
        let active_ops: Vec<_> = active_prepares
            .iter()
            .map(riffdb_storage_api::OnlineMigrationPrepareV1::operation_id)
            .collect();
        let _ =
            riffdb_storage_redb::sweep_orphaned_follower_online_migration_stages(path, &active_ops);
        // A marker whose store has moved past its P, or whose operation is no
        // longer active, is removed (`ADR-0380` decisions 12 and 16).
        if let Ok(history) = applier.journal_tail_history() {
            riffdb_storage_redb::sweep_stale_follower_prepared_markers(path, &history, &active_ops)
                .map_err(RedbStartupError::Storage)?;
        }
    }
    Ok(CheckedRedbFollowerStartup {
        database_id,
        retained_metadata,
        catalog_history,
        lifecycle,
        allocator_capacity,
        applier,
    })
}

fn drive_structural_evidence<S>(session: &mut S) -> Result<S::StructuralEnd, RedbStartupError>
where
    S: StructuralEvidenceSession,
{
    let mut cursor =
        StructuralEvidenceCursor::start(session.database_id(), session.open_session_id());
    let limit = EvidencePageLimit::new(STARTUP_EVIDENCE_PAGE_ITEMS).ok_or(
        RedbStartupError::Integrity(StartupIntegrityFailure::StructuralContinuationMismatch),
    )?;
    loop {
        match session.read_structural_evidence(cursor, limit)? {
            StructuralEvidencePage::Page {
                start,
                findings,
                next,
            } => {
                if start != cursor
                    || next.database_id() != cursor.database_id()
                    || next.open_session_id() != cursor.open_session_id()
                    || next.position() <= cursor.position()
                {
                    return Err(RedbStartupError::Integrity(
                        StartupIntegrityFailure::StructuralContinuationMismatch,
                    ));
                }
                if !findings.is_empty() {
                    return Err(RedbStartupError::Integrity(
                        StartupIntegrityFailure::StructuralFinding,
                    ));
                }
                cursor = next;
            }
            StructuralEvidencePage::ExactEnd(end) => {
                if end.cursor() != cursor {
                    return Err(RedbStartupError::Integrity(
                        StartupIntegrityFailure::StructuralContinuationMismatch,
                    ));
                }
                return Ok(end);
            }
        }
    }
}

fn active_catalog_identity(
    active: &ValidatedContractBundle,
) -> (&ContractLineage, ContractVersion, ContractBundleHash) {
    (
        active.lineage(),
        active.contract_version(),
        active.bundle_hash(),
    )
}

fn validate_retained_join(
    database_id: DatabaseId,
    retained: &RetainedMetadataV1,
    validated_active: Option<(&ContractLineage, ContractVersion, ContractBundleHash)>,
) -> Result<(ValidatedStartupLifecycle, ValidatedAllocatorCapacity), RedbStartupError> {
    if retained.database_id() != database_id {
        return Err(RedbStartupError::Integrity(
            StartupIntegrityFailure::RetainedIdentityMismatch,
        ));
    }
    match (retained.active_catalog(), validated_active) {
        (None, None) => {}
        (Some(pointer), Some((lineage, version, hash)))
            if pointer.lineage() == lineage
                && pointer.contract_version() == version
                && pointer.bundle_hash() == hash => {}
        _ => {
            return Err(RedbStartupError::Integrity(
                StartupIntegrityFailure::ActiveCatalogMismatch,
            ));
        }
    }

    let lifecycle = match (
        retained.capability_bootstrap(),
        retained.active_catalog().is_some(),
    ) {
        (None, false) => ValidatedStartupLifecycle::BootstrapRequired,
        (Some(marker), false) if marker.database_id() == database_id => {
            ValidatedStartupLifecycle::DeploymentRequired
        }
        (Some(marker), true) if marker.database_id() == database_id => {
            ValidatedStartupLifecycle::ActiveContract
        }
        _ => {
            return Err(RedbStartupError::Integrity(
                StartupIntegrityFailure::InvalidBootstrapLifecycle,
            ));
        }
    };
    let allocator_capacity = match (
        retained.application_sequence(),
        retained.administration_sequence(),
    ) {
        (ApplicationSequenceAllocator::Next(_), AdministrationSequenceAllocator::Next(_)) => {
            ValidatedAllocatorCapacity::Available
        }
        (ApplicationSequenceAllocator::Exhausted, AdministrationSequenceAllocator::Next(_)) => {
            ValidatedAllocatorCapacity::ApplicationExhausted
        }
        (ApplicationSequenceAllocator::Next(_), AdministrationSequenceAllocator::Exhausted) => {
            ValidatedAllocatorCapacity::AdministrationExhausted
        }
        (ApplicationSequenceAllocator::Exhausted, AdministrationSequenceAllocator::Exhausted) => {
            ValidatedAllocatorCapacity::BothExhausted
        }
    };
    // Fixture builds only: `RIFFDB_TEST_APPLICATION_ALLOCATOR_EXHAUSTED=1`
    // reports an exhausted application allocator for every bootstrapped
    // store, so a real daemon can be brought to the `Exhausted` lifecycle
    // stage without 2^64 commits. A store still awaiting bootstrap is left
    // alone: exhaustion without a marker is an integrity failure.
    #[cfg(feature = "test-fixtures")]
    let allocator_capacity = if allocator_capacity == ValidatedAllocatorCapacity::Available
        && lifecycle != ValidatedStartupLifecycle::BootstrapRequired
        && std::env::var_os("RIFFDB_TEST_APPLICATION_ALLOCATOR_EXHAUSTED")
            .is_some_and(|value| value == "1")
    {
        ValidatedAllocatorCapacity::ApplicationExhausted
    } else {
        allocator_capacity
    };
    Ok((lifecycle, allocator_capacity))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use riffdb_storage_api::{
        ActiveCatalogPointerV1, CapabilityBootstrapMarkerV1, DormantPortBundle,
        HISTORY_INCARNATION_INITIAL, HistoricalBundleEvidence, HistoricalEvidenceCursor,
        HistoricalEvidenceEnd, HistoricalEvidencePage, OpenSessionId,
        ReadableCapabilityDigestInventory, ReadableDigestKey, ReadableIdempotencyDigestInventory,
        StorageErrorKind, StorageFormatVersion, StructuralFinding, StructuralFindingCode,
        StructuralFindingScope,
    };
    use riffdb_types::{
        AdministrationSequence, CapabilityId, CommitSequence, DigestKeyId, Timestamp,
    };

    use super::*;

    fn database_id(seed: u8) -> DatabaseId {
        DatabaseId::from_unix_milliseconds_and_random(u64::from(seed), [seed; 10])
            .expect("test database ID")
    }

    fn capability_id(seed: u8) -> CapabilityId {
        CapabilityId::from_unix_milliseconds_and_random(u64::from(seed), [seed; 10])
            .expect("test capability ID")
    }

    fn startup_inputs() -> StartupValidationInputs {
        let digest = ReadableDigestKey::v1(DigestKeyId::new(1).expect("digest key ID"));
        StartupValidationInputs::new(
            Timestamp::new(0, 0).expect("test timestamp"),
            ReadableCapabilityDigestInventory::new(vec![digest]).expect("capability inventory"),
            ReadableIdempotencyDigestInventory::new(vec![digest]).expect("idempotency inventory"),
        )
    }

    /// Whole-directory scope plus the database path inside it; dropping the
    /// scope removes the database and every side file it grows (journal,
    /// checkpoint, spare, durable-format marker, …) on pass, fail, or panic.
    fn temporary_database_scope() -> (tempfile::TempDir, std::path::PathBuf) {
        let scope = tempfile::TempDir::with_prefix("riffdb-server-startup-")
            .expect("create startup test scope directory");
        let path = scope.path().join("db.redb");
        (scope, path)
    }

    fn bootstrap_marker(database_id: DatabaseId) -> CapabilityBootstrapMarkerV1 {
        CapabilityBootstrapMarkerV1::new(
            database_id,
            capability_id(9),
            AdministrationSequence::first(),
        )
    }

    fn active_identity() -> (ContractLineage, ContractVersion, ContractBundleHash) {
        (
            ContractLineage::new("legal_spend").expect("lineage"),
            ContractVersion::new(1).expect("contract version"),
            ContractBundleHash::from_bytes([7; 32]),
        )
    }

    fn retained(
        database_id: DatabaseId,
        application: ApplicationSequenceAllocator,
        administration: AdministrationSequenceAllocator,
        active: Option<ActiveCatalogPointerV1>,
        marker: Option<CapabilityBootstrapMarkerV1>,
    ) -> RetainedMetadataV1 {
        RetainedMetadataV1::new(
            StorageFormatVersion::V1,
            database_id,
            application,
            administration,
            HISTORY_INCARNATION_INITIAL,
            active,
            marker,
        )
        .expect("retained metadata")
    }

    #[test]
    fn empty_database_initializes_and_reopen_never_samples_candidate_source() {
        let (_scope, path) = temporary_database_scope();
        let installed = database_id(1);
        let discarded = database_id(2);
        let calls = AtomicUsize::new(0);

        let first = complete_redb_startup(
            RedbStore::open(&path).expect("open empty redb"),
            startup_inputs(),
            || {
                calls.fetch_add(1, Ordering::Relaxed);
                Ok((
                    installed,
                    riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                        .unwrap(),
                ))
            },
        )
        .expect("initialize and validate");
        assert_eq!(first.database_id(), installed);
        assert_eq!(
            first.lifecycle(),
            ValidatedStartupLifecycle::BootstrapRequired
        );
        assert_eq!(
            first.allocator_capacity(),
            ValidatedAllocatorCapacity::Available
        );
        drop(first);

        let reopened = complete_redb_startup(
            RedbStore::open(&path).expect("reopen redb"),
            startup_inputs(),
            || {
                calls.fetch_add(1, Ordering::Relaxed);
                Ok((
                    discarded,
                    riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                        .unwrap(),
                ))
            },
        )
        .expect("validate reopened database");
        assert_eq!(reopened.database_id(), installed);
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        drop(reopened);
        // Explicit form of what the deleted cleanup used to observe by
        // accident (remove_file on an absent marker errored): a successful
        // startup publishes the durable-format marker beside the database.
        assert!(
            riffdb_storage_redb::durable_format_marker_path(&path).exists(),
            "successful startup must publish the durable-format marker"
        );
    }

    // req: REC-005, CVT-012
    #[test]
    fn an_unmarked_store_is_refused_before_open_as_unsupported_format() {
        let (_scope, path) = temporary_database_scope();
        // An earlier release's store is a redb container with no marker.
        let mut original = b"redb\x1a\x0a\xa9\x0d\x0a".to_vec();
        original.extend_from_slice(b"pre-manifest database bytes remain untouched");
        std::fs::write(&path, &original).expect("write predecessor placeholder");

        let error = preflight_redb_startup_format(&path).expect_err("refused");
        let RedbStartupError::Format(StartupFormatFailure::Preflight(preflight)) = error else {
            panic!("unexpected startup failure classification");
        };
        let manifest = riffdb_storage_api::current_durable_format_manifest();
        let current = preflight.current_identity().expect("retained identity");
        assert_eq!(current.writer().get(), 0);
        assert_eq!(preflight.binary_identity(), manifest.identity());
        assert_eq!(
            preflight.next_command(),
            riffdb_storage_api::SafeFormatCommand::CreateNewDatabase
        );
        assert_eq!(std::fs::read(&path).expect("read predecessor"), original);
        assert!(!riffdb_storage_redb::durable_format_marker_path(&path).exists());

        let rendered =
            RedbStartupError::Format(StartupFormatFailure::Preflight(preflight)).to_string();
        assert!(rendered.contains("unsupported_format"), "{rendered}");
        assert!(rendered.contains(&format!(
            "retained=alpha-{}.0 binary=alpha-{}.{}",
            manifest.epoch().get(),
            manifest.epoch().get(),
            manifest.writer().get()
        )));
        assert!(rendered.contains("action=create_new_database"));
        assert!(!rendered.contains("upgrade"), "{rendered}");
        assert!(rendered.ends_with("no data was changed"));
    }

    /// ADR-0401 decision 2: a store a newer release wrote is refused before
    /// open with the newer-release remedy on the plain line and the failure
    /// event, never a new database; an earlier store names no such remedy.
    // req: AFC-015
    #[test]
    fn a_newer_store_is_refused_before_open_naming_the_newer_release() {
        use riffdb_storage_api::{
            AlphaFormatEpoch, DurableFormatMarker, DurableFormatWriter, FormatRemedy,
            NEWER_RELEASE_DIAGNOSTIC, current_durable_format_fence_marker,
            current_durable_format_marker, encode_durable_format_marker,
            encode_durable_format_marker_v1,
        };
        let (_scope, path) = temporary_database_scope();
        std::fs::write(&path, b"newer database bytes").expect("write store placeholder");
        std::fs::write(
            riffdb_storage_redb::durable_format_fence_marker_path(&path),
            encode_durable_format_marker_v1(current_durable_format_fence_marker()),
        )
        .expect("write fence");
        let current = current_durable_format_marker();
        let binary = current.identity();
        let newer = DurableFormatMarker::new(
            current.storage_epoch(),
            current.physical_layout_version(),
            current.min_reader_version(),
            DurableFormatWriter::new(binary.writer().get() + 1),
        );
        let marker_path = riffdb_storage_redb::durable_format_marker_path(&path);
        std::fs::write(&marker_path, encode_durable_format_marker(newer)).expect("write marker");

        let error = preflight_redb_startup_format(&path).expect_err("refused");
        let RedbStartupError::Format(failure) = &error else {
            panic!("unexpected startup failure classification");
        };
        assert_eq!(
            failure.newer_release_remedy(),
            Some(FormatRemedy::UseNewerRelease)
        );
        let rendered = error.to_string();
        assert_eq!(
            rendered,
            format!(
                "durable-format preflight failed before database open: unsupported_format: {NEWER_RELEASE_DIAGNOSTIC}; retained=alpha-{e}.{} binary=alpha-{e}.{}; action=use_newer_release; fix=run_the_newer_release_that_wrote_this_database; next: run the RiffDB release that wrote this database, or a later one; no data was changed",
                binary.writer().get() + 1,
                binary.writer().get(),
                e = binary.epoch().get(),
            )
        );
        assert_eq!(
            std::fs::read(&marker_path).expect("read marker"),
            encode_durable_format_marker(newer)
        );

        let earlier = DurableFormatMarker::new(
            AlphaFormatEpoch::new(binary.epoch().get()).expect("epoch"),
            current.physical_layout_version(),
            current.min_reader_version(),
            DurableFormatWriter::new(binary.writer().get() - 1),
        );
        std::fs::write(&marker_path, encode_durable_format_marker(earlier)).expect("write marker");
        let RedbStartupError::Format(failure) =
            preflight_redb_startup_format(&path).expect_err("refused")
        else {
            panic!("unexpected startup failure classification");
        };
        assert_eq!(failure.newer_release_remedy(), None);
        assert!(failure.to_string().contains("action=create_new_database"));
    }

    /// Each refusal names what was found: only the origin check is the origin
    /// refusal; an earlier index or saga encoding names its row kind; another
    /// release's markers or backup keep the storage-class line; and a catalog
    /// failure is the index-row refusal only when it carries that cause.
    // req: SGC-011, STO-022
    #[test]
    fn startup_format_refusals_name_their_own_cause() {
        use riffdb_storage_api::{FormatRefusalCause, FormatRemedy, StorageErrorKind};
        let refused = |cause| {
            RedbStartupError::from(StorageError::incompatible_format(
                FormatRemedy::CreateNewDatabase,
                cause,
            ))
        };
        let origin = refused(FormatRefusalCause::UnsupportedOrigin);
        assert_eq!(
            origin,
            RedbStartupError::Format(StartupFormatFailure::UnsupportedOrigin)
        );
        let origin = origin.to_string();
        assert!(origin.contains("origin=not_fresh_v3"), "{origin}");
        assert!(
            origin.ends_with(
                "the open may repair engine allocator state; no row and no marker was changed"
            ),
            "{origin}"
        );

        let saga = refused(FormatRefusalCause::EarlierSagaEncoding);
        assert_eq!(
            saga,
            RedbStartupError::Format(StartupFormatFailure::EarlierSagaEncoding)
        );
        let index = refused(FormatRefusalCause::EarlierIndexRowEncoding);
        assert_eq!(
            index,
            RedbStartupError::Format(StartupFormatFailure::EarlierIndexRowEncoding)
        );
        for (rendered, what, reason) in [
            (saga.to_string(), "saga row", "earlier_saga_encoding"),
            (
                index.to_string(),
                "secondary-index row",
                "earlier_row_encoding",
            ),
        ] {
            assert!(
                rendered.starts_with(&format!(
                    "unsupported_format: the store holds a {what} encoding this release does not read; reason={reason} binary=alpha-"
                )),
                "{rendered}"
            );
            assert!(
                rendered.contains("action=create_new_database"),
                "{rendered}"
            );
            assert!(
                rendered.ends_with("the logical content and format markers are unchanged"),
                "{rendered}"
            );
            assert!(
                !rendered.contains("origin=") && !rendered.contains("another release"),
                "{rendered}"
            );
        }

        let earlier = StorageError::incompatible_format(
            FormatRemedy::CreateNewDatabase,
            FormatRefusalCause::EarlierRelease,
        );
        assert_eq!(
            RedbStartupError::from(earlier.clone()),
            RedbStartupError::Storage(earlier)
        );

        // Only the index-row cause turns a catalog failure into a format
        // refusal; any other catalog IncompatibleFormat stays a catalog failure.
        let index_row = CatalogError::from(StorageError::incompatible_format(
            FormatRemedy::CreateNewDatabase,
            FormatRefusalCause::EarlierIndexRowEncoding,
        ));
        assert_eq!(
            RedbStartupError::from(index_row),
            RedbStartupError::Format(StartupFormatFailure::EarlierIndexRowEncoding)
        );
        for other in [
            StorageError::new(StorageErrorKind::IncompatibleFormat, None),
            StorageError::incompatible_format(
                FormatRemedy::CreateNewDatabase,
                FormatRefusalCause::EarlierSagaEncoding,
            ),
        ] {
            let catalog = CatalogError::from(other);
            assert_eq!(
                RedbStartupError::from(catalog.clone()),
                RedbStartupError::Catalog(catalog)
            );
        }
    }

    struct FakeDormantPorts;

    impl DormantPortBundle for FakeDormantPorts {
        type CompletionAuthority = ();
    }

    #[derive(Debug, Eq, PartialEq)]
    struct FakeStructuralEnd(StructuralEvidenceCursor);

    impl StructuralEvidenceEnd for FakeStructuralEnd {
        fn cursor(&self) -> StructuralEvidenceCursor {
            self.0
        }
    }

    #[derive(Debug, Eq, PartialEq)]
    struct FakeHistoricalEnd(HistoricalEvidenceCursor);

    impl HistoricalEvidenceEnd for FakeHistoricalEnd {
        fn cursor(&self) -> HistoricalEvidenceCursor {
            self.0
        }
    }

    struct FindingSession {
        database_id: DatabaseId,
        open_session_id: OpenSessionId,
        response: StructuralResponse,
    }

    enum StructuralResponse {
        Finding,
        MismatchedContinuation,
    }

    impl StructuralEvidenceSession for FindingSession {
        type DormantPorts = FakeDormantPorts;
        type StructuralEnd = FakeStructuralEnd;
        type HistoricalEnd = FakeHistoricalEnd;

        fn database_id(&self) -> DatabaseId {
            self.database_id
        }

        fn open_session_id(&self) -> OpenSessionId {
            self.open_session_id
        }

        fn read_structural_evidence(
            &mut self,
            cursor: StructuralEvidenceCursor,
            _limit: EvidencePageLimit,
        ) -> Result<StructuralEvidencePage<Self::StructuralEnd>, StorageError> {
            let (start, findings) = match self.response {
                StructuralResponse::Finding => (
                    cursor,
                    vec![StructuralFinding::new(
                        StructuralFindingScope::Authoritative,
                        StructuralFindingCode::CrossLinkMismatch,
                    )],
                ),
                StructuralResponse::MismatchedContinuation => (
                    cursor.advanced(1).expect("mismatched test start"),
                    Vec::new(),
                ),
            };
            let next = start.advanced(1).expect("advancing test cursor");
            StructuralEvidencePage::page(start, findings, next)
                .map_err(|_| StorageError::new(StorageErrorKind::InvariantViolation, None))
        }

        fn read_historical_evidence(
            &mut self,
            _cursor: HistoricalEvidenceCursor,
            _limit: EvidencePageLimit,
        ) -> Result<HistoricalEvidencePage<Self::HistoricalEnd>, StorageError> {
            Err(StorageError::new(StorageErrorKind::Unavailable, None))
        }

        fn read_historical_bundle(
            &mut self,
            _lineage: &ContractLineage,
            _contract_version: ContractVersion,
            _bundle_hash: ContractBundleHash,
        ) -> Result<Option<HistoricalBundleEvidence>, StorageError> {
            Err(StorageError::new(StorageErrorKind::Unavailable, None))
        }

        fn read_integrity_entity(
            &mut self,
            _target: &riffdb_storage_api::EntityTarget,
        ) -> Result<Option<riffdb_storage_api::StoredEntityRecordV1>, StorageError> {
            Err(StorageError::new(StorageErrorKind::Unavailable, None))
        }

        fn read_integrity_unique_occupancy(
            &mut self,
            _target: &riffdb_storage_api::UniqueIndexTarget,
        ) -> Result<riffdb_storage_api::UniqueOccupancyKind, StorageError> {
            Err(StorageError::new(StorageErrorKind::Unavailable, None))
        }

        fn read_integrity_secondary_index_entry(
            &mut self,
            _key: &riffdb_types::IndexEntryKey,
        ) -> Result<bool, StorageError> {
            Err(StorageError::new(StorageErrorKind::Unavailable, None))
        }

        fn finish(
            self,
            _structural_end: Self::StructuralEnd,
            _historical_end: Self::HistoricalEnd,
        ) -> Result<StructurallyOpened<Self::DormantPorts>, StorageError> {
            Err(StorageError::new(StorageErrorKind::Unavailable, None))
        }
    }

    #[test]
    fn any_structural_finding_fails_before_catalog_validation_or_activation() {
        let mut session = FindingSession {
            database_id: database_id(3),
            open_session_id: OpenSessionId::new(1).expect("open session"),
            response: StructuralResponse::Finding,
        };

        assert_eq!(
            drive_structural_evidence(&mut session),
            Err(RedbStartupError::Integrity(
                StartupIntegrityFailure::StructuralFinding
            ))
        );
    }

    #[test]
    fn structural_pages_must_continue_from_the_exact_requested_cursor() {
        let mut session = FindingSession {
            database_id: database_id(7),
            open_session_id: OpenSessionId::new(2).expect("open session"),
            response: StructuralResponse::MismatchedContinuation,
        };

        assert_eq!(
            drive_structural_evidence(&mut session),
            Err(RedbStartupError::Integrity(
                StartupIntegrityFailure::StructuralContinuationMismatch
            ))
        );
    }

    #[test]
    fn active_pointer_mismatch_fails_the_same_session_join() {
        let database_id = database_id(4);
        let (lineage, version, hash) = active_identity();
        let metadata = retained(
            database_id,
            ApplicationSequenceAllocator::initial(),
            AdministrationSequenceAllocator::initial(),
            Some(ActiveCatalogPointerV1::new(lineage.clone(), version, hash)),
            Some(bootstrap_marker(database_id)),
        );
        let different_hash = ContractBundleHash::from_bytes([8; 32]);

        assert_eq!(
            validate_retained_join(
                database_id,
                &metadata,
                Some((&lineage, version, different_hash)),
            ),
            Err(RedbStartupError::Integrity(
                StartupIntegrityFailure::ActiveCatalogMismatch
            ))
        );
    }

    #[test]
    fn bootstrap_lifecycle_and_allocator_capacity_are_classified_independently() {
        let database_id = database_id(5);
        let initial = RetainedMetadataV1::initial(database_id);
        assert_eq!(
            validate_retained_join(database_id, &initial, None),
            Ok((
                ValidatedStartupLifecycle::BootstrapRequired,
                ValidatedAllocatorCapacity::Available,
            ))
        );

        let deployment = retained(
            database_id,
            ApplicationSequenceAllocator::initial(),
            AdministrationSequenceAllocator::Exhausted,
            None,
            Some(bootstrap_marker(database_id)),
        );
        assert_eq!(
            validate_retained_join(database_id, &deployment, None),
            Ok((
                ValidatedStartupLifecycle::DeploymentRequired,
                ValidatedAllocatorCapacity::AdministrationExhausted,
            ))
        );

        let application_exhausted = retained(
            database_id,
            ApplicationSequenceAllocator::Exhausted,
            AdministrationSequenceAllocator::initial(),
            None,
            Some(bootstrap_marker(database_id)),
        );
        assert_eq!(
            validate_retained_join(database_id, &application_exhausted, None),
            Ok((
                ValidatedStartupLifecycle::DeploymentRequired,
                ValidatedAllocatorCapacity::ApplicationExhausted,
            ))
        );

        let (lineage, version, hash) = active_identity();
        let active = ActiveCatalogPointerV1::new(lineage.clone(), version, hash);
        let exhausted = retained(
            database_id,
            ApplicationSequenceAllocator::Exhausted,
            AdministrationSequenceAllocator::Exhausted,
            Some(active),
            Some(bootstrap_marker(database_id)),
        );
        assert_eq!(
            validate_retained_join(database_id, &exhausted, Some((&lineage, version, hash)),),
            Ok((
                ValidatedStartupLifecycle::ActiveContract,
                ValidatedAllocatorCapacity::BothExhausted,
            ))
        );
    }

    #[test]
    fn active_catalog_before_bootstrap_is_rejected() {
        let database_id = database_id(6);
        let (lineage, version, hash) = active_identity();
        let metadata = retained(
            database_id,
            ApplicationSequenceAllocator::next(CommitSequence::first()),
            AdministrationSequenceAllocator::initial(),
            Some(ActiveCatalogPointerV1::new(lineage.clone(), version, hash)),
            None,
        );

        assert_eq!(
            validate_retained_join(database_id, &metadata, Some((&lineage, version, hash)),),
            Err(RedbStartupError::Integrity(
                StartupIntegrityFailure::InvalidBootstrapLifecycle
            ))
        );
    }
}
