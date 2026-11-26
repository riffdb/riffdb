//! Conversion intake of the stopped-node catalog conversion (`ADR-0384`
//! decisions 7 and 8, CVT-006): the eligibility of a store that this owner
//! holds exclusively, decided from read transactions and file reads only.
//!
//! The only write any of this performs is the engine's own allocator repair of
//! a store left needing it by a crash, which every binary, the one that wrote
//! the store included, performs on its first open and which keeps every row
//! of the last durable engine commit (decision 8). Nothing here recovers a
//! journal, migrates a registry, removes a temporary file, takes an archive
//! lock or changes a marker.
use super::*;
use crate::error::{precommit_storage_error, table_error};
use redb::{ReadableTable as _, ReadableTableMetadata as _};
use riffdb_storage_api::{
    ChangelogHistoryStateV3, FollowerRegistrationPhaseV1, MAX_REPLICATION_SOURCE_HOLDS_V1,
    OnlineMigrationReplicationEventV1, ReplicationPromotionPhaseV1, ReplicationSourceHoldStateV1,
    proto_codec::decode_replication_source_hold,
};
use riffdb_types::FrontierPosition;
use std::sync::Arc;

/// The authoritative catalog of a store the conversion inspects.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConversionCatalogV1 {
    /// Catalog V2: created by every tagged release and by main until the cut.
    V2,
    /// Catalog V3: created fresh; there is nothing to convert.
    V3,
}

/// One refusal of decision 8, decided before any change to markers or logical
/// content. Counts are bounded by the inventories they count.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConversionIntakeRefusalV1 {
    /// The store is an attached follower.
    AttachedFollower,
    /// The store is a fenced former primary.
    Fenced,
    /// Follower registrations that are not `Retired`.
    LiveRegistrations {
        /// How many.
        count: u64,
    },
    /// Legacy (unregistered) source holds.
    LegacyHolds {
        /// How many.
        count: u64,
    },
    /// A configured archive has not shipped every application commit and
    /// administration transaction of the history tail.
    ArchiveBehind {
        /// Application commits and administration transactions unshipped.
        unshipped: u64,
    },
    /// A projection checkpoint is behind the application tail.
    ProjectionBehind {
        /// How many.
        count: u64,
    },
    /// A derived-provider (columnar) checkpoint is behind the application tail.
    DerivedProviderBehind {
        /// How many.
        count: u64,
    },
    /// An online contract migration is in flight.
    OnlineMigrationInFlight,
    /// An offline maintenance receipt (backup, restore, archive, retirement,
    /// scrub, offline contract migration or native publication) is not terminal.
    OpenMaintenanceReceipt,
    /// A promotion operation has a receipt that is not terminal and no
    /// attempt that succeeded or failed closed (`ADR-0384` decision 8).
    UnresolvedPromotionOrFence,
    /// The committed promotion's receipt does not join its control row.
    PromotionReceiptContradicts,
    /// The committed promotion has no receipt, and its absence was not accepted.
    PromotionReceiptMissing,
}

/// One archive configured for the store: its repository and base backup.
#[derive(Clone, Copy, Debug)]
pub struct ConversionArchiveV1<'a> {
    /// The archive repository directory.
    pub repository: &'a Path,
    /// The base backup directory the repository is bound to.
    pub backup: &'a Path,
}

/// What the intake read from the held store.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ConversionIntakeV1 {
    /// The store's authoritative catalog.
    pub catalog: ConversionCatalogV1,
    /// The first refusal found, in decision 8's order; `None` when eligible.
    pub refusal: Option<ConversionIntakeRefusalV1>,
    /// Whether the engine needed (and received) allocator repair.
    pub engine_repaired: bool,
    /// Whether the committed promotion's receipt joined (`Some(true)`), was
    /// accepted absent (`Some(false)`), or no promotion is current (`None`).
    pub promotion_receipt_joined: Option<bool>,
}

/// The store a conversion run works on, under the held owner: the owner's
/// configured database, or a dry run's copy in a scratch directory
/// (`ADR-0384` decision 9), which reads the original's maintenance store
/// read-only and writes nothing to the backup root.
pub struct ConversionStoreV1<'owner> {
    pub(super) owner: &'owner RedbMaintenanceStorage,
    pub(super) database: PathBuf,
    pub(super) parent: PinnedDirectory,
    /// The predecessor registry admission for this store's database, set by
    /// [`ConversionStoreV1::assess`] and revoked when the store drops.
    admission: std::sync::OnceLock<crate::conversion_admission::ConversionAdmission>,
    /// For a dry run's copy, the scratch bytes it reserved: the copied bytes
    /// plus the hydration estimate (`ADR-0384` decision 9).
    reserved: Option<u64>,
}

/// Proof that a caller is the conversion intake: its field is private to this
/// module, so only the intake can mint a predecessor registry admission.
#[derive(Debug)]
pub(crate) struct IntakeCustody(());

impl IntakeCustody {
    #[cfg(test)]
    pub(crate) const fn for_test() -> Self {
        Self(())
    }
}

impl RedbMaintenanceStorage {
    /// The owner's configured database as a conversion target.
    pub fn conversion_store(&self) -> Result<ConversionStoreV1<'_>, StorageError> {
        self.verify_path_custody()?;
        let parent = self.database_file.parent().ok_or_else(invariant)?;
        let store = ConversionStoreV1 {
            owner: self,
            database: self.database_file.clone(),
            parent: PinnedDirectory::open(parent)?,
            admission: std::sync::OnceLock::new(),
            reserved: None,
        };
        self.verify_path_custody()?;
        Ok(store)
    }
}

impl ConversionStoreV1<'_> {
    /// Decides the store's record registry against its predecessor's
    /// (`ADR-0384` decision 7) and mints this store's admission of those
    /// registries for the database identity its `META` records. A registry
    /// the predecessor never wrote is an incompatible format: AFC-012's
    /// unknown-format refusal, before any step. Read-only.
    fn admit_predecessor_registry(
        &self,
        read: &redb::ReadTransaction,
        epoch_one: bool,
    ) -> Result<(), StorageError> {
        use crate::conversion_admission::{ConversionAdmission, PredecessorRegistries};
        let registries = if epoch_one {
            PredecessorRegistries::V025
        } else {
            PredecessorRegistries::MainEpochTwo
        };
        let meta = read.open_table(crate::layout::META).map_err(table_error)?;
        let registry = meta
            .get(crate::layout::META_RECORD_REGISTRY)
            .map_err(crate::error::precommit_storage_error)?
            .ok_or_else(|| storage_error(StorageErrorKind::IncompatibleFormat))?;
        let registry =
            *riffdb_storage_api::proto_codec::decode_record_registry_digest(registry.value())
                .map_err(crate::error::codec_error)?
                .value();
        if !registries.admits(&registry) {
            return Err(storage_error(StorageErrorKind::IncompatibleFormat));
        }
        if self.admission.get().is_some() {
            return Ok(());
        }
        let value = meta
            .get(crate::layout::META_DATABASE_ID)
            .map_err(crate::error::precommit_storage_error)?
            .ok_or_else(corrupt)?;
        let database = *riffdb_storage_api::proto_codec::decode_database_identity_v1(value.value())
            .map_err(crate::error::codec_error)?
            .value();
        let _ = self.admission.set(ConversionAdmission::for_database(
            &IntakeCustody(()),
            database,
            registries,
        ));
        Ok(())
    }

    /// The database file this target converts.
    pub fn database(&self) -> &Path {
        &self.database
    }

    /// Decides decision 8's eligibility of the held store. The markers must
    /// already have been classified by the caller as a v0.2.5 or main store;
    /// a record registry that predecessor never wrote is an incompatible
    /// format, and the store's own registry is admitted for this database
    /// while the store lives.
    pub fn assess(
        &self,
        epoch_one: bool,
        archives: &[ConversionArchiveV1<'_>],
        accept_missing_promotion_receipt: bool,
    ) -> Result<ConversionIntakeV1, StorageError> {
        self.owner.verify_path_custody()?;
        let name = self.database.file_name().ok_or_else(invariant)?;
        let file = self.parent.open_file_read_write(name)?.into_std();
        let engine = super::inspection_engine::InspectionEngine::open(&file)?;
        let engine_repaired = engine.is_repairing();
        let read = engine.begin_read()?;
        self.admit_predecessor_registry(&read, epoch_one)?;
        let _resolver =
            crate::history_stub::HistoryResolver::register_beside(&self.database, &read);
        let mut intake = ConversionIntakeV1 {
            catalog: ConversionCatalogV1::V2,
            refusal: None,
            engine_repaired,
            promotion_receipt_joined: None,
        };
        // The catalog is decided first: an unknown one, catalog V1 included,
        // is AFC-012's unknown-format refusal before any other read decides.
        let history =
            crate::changelog_v3_roots::read_checkpoint_roots(&read)?.ok_or_else(corrupt)?;
        intake.catalog = catalog_of(&history)?;
        if intake.catalog == ConversionCatalogV1::V3 {
            return Ok(intake);
        }
        if crate::follower_lifecycle::is_attached(&read)? {
            intake.refusal = Some(ConversionIntakeRefusalV1::AttachedFollower);
            return Ok(intake);
        }
        intake.refusal = self.first_refusal(
            &read,
            &history,
            archives,
            accept_missing_promotion_receipt,
            &mut intake.promotion_receipt_joined,
        )?;
        drop(read);
        drop(engine);
        self.owner.verify_path_custody()?;
        Ok(intake)
    }

    fn first_refusal(
        &self,
        read: &redb::ReadTransaction,
        history: &ChangelogHistoryStateV3,
        archives: &[ConversionArchiveV1<'_>],
        accept_missing_promotion_receipt: bool,
        joined: &mut Option<bool>,
    ) -> Result<Option<ConversionIntakeRefusalV1>, StorageError> {
        use ConversionIntakeRefusalV1 as R;
        let meta = read.open_table(crate::layout::META).map_err(table_error)?;
        if crate::primary_admission_roots::read(&meta)?
            .is_some_and(|admission| admission.fence().is_some())
        {
            return Ok(Some(R::Fenced));
        }
        drop(meta);
        let (live, legacy) = source_holds(read)?;
        if live > 0 {
            return Ok(Some(R::LiveRegistrations { count: live }));
        }
        if legacy > 0 {
            return Ok(Some(R::LegacyHolds { count: legacy }));
        }
        for archive in archives {
            let unshipped =
                unshipped_through(archive_shipped(*archive)?, history.tail().frontier());
            if unshipped > 0 {
                return Ok(Some(R::ArchiveBehind { unshipped }));
            }
        }
        let application_tail = match crate::store::read_commit_tail(read)? {
            Some(sequence) => FrontierPosition::AppliedThrough(sequence),
            None => FrontierPosition::BeforeFirst,
        };
        let behind = self.projections_behind(read, application_tail)?;
        if behind > 0 {
            return Ok(Some(R::ProjectionBehind { count: behind }));
        }
        let behind = derived_providers_behind(read, application_tail)?;
        if behind > 0 {
            return Ok(Some(R::DerivedProviderBehind { count: behind }));
        }
        if self.online_migration_in_flight(read)? {
            return Ok(Some(R::OnlineMigrationInFlight));
        }
        if self.maintenance_receipt_open()? {
            return Ok(Some(R::OpenMaintenanceReceipt));
        }
        let (inventory, _) = self.owner.read_promotion_inventory()?;
        let attempts = inventory
            .receipts()
            .iter()
            .map(|receipt| (receipt.request().operation_id(), attempt_outcome(receipt)))
            .collect::<Vec<_>>();
        if promotion_unresolved(&attempts) {
            return Ok(Some(R::UnresolvedPromotionOrFence));
        }
        if let Some(record) = crate::promotion_cutover::current_record(read)? {
            match join_promotion_receipt(&inventory, &record, accept_missing_promotion_receipt) {
                Ok(evidence) => *joined = Some(evidence),
                Err(refusal) => return Ok(Some(refusal)),
            }
        }
        Ok(None)
    }

    /// Projection checkpoints behind the application tail, in the store's own
    /// `PROJECTION_FRONTIER` and in the `<database>.derived` sidecar's, as
    /// retention reads them: a projection detached from the retention minimum
    /// (`riffdb retention projection-detach`) is skipped, since retention
    /// already prunes the history it would catch up from. Read-only; a
    /// sidecar needing allocator repair is repaired like the store.
    fn projections_behind(
        &self,
        read: &redb::ReadTransaction,
        tail: FrontierPosition,
    ) -> Result<u64, StorageError> {
        let detached =
            crate::retention::detached_projection_ids(&crate::retention::load_holds(read)?);
        let mut behind = match read.open_table(crate::layout::PROJECTION_FRONTIER) {
            Ok(table) => projection_controls_behind(&table, &detached, tail)?,
            Err(redb::TableError::TableDoesNotExist(_)) => 0,
            Err(error) => return Err(table_error(error)),
        };
        let sidecar = crate::store::derived_store_path(&self.database);
        let Some(name) = sidecar.file_name() else {
            return Err(invariant());
        };
        if self.parent.regular_file_length(name)?.is_none() {
            return Ok(behind);
        }
        let file = self.parent.open_file_read_write(name)?.into_std();
        let engine = super::inspection_engine::InspectionEngine::open(&file)?;
        let derived = engine.begin_read()?;
        match derived.open_table(crate::layout::PROJECTION_FRONTIER) {
            Ok(table) => {
                behind = behind
                    .checked_add(projection_controls_behind(&table, &detached, tail)?)
                    .ok_or_else(limit_exceeded)?;
            }
            Err(redb::TableError::TableDoesNotExist(_)) => {}
            Err(error) => return Err(table_error(error)),
        }
        Ok(behind)
    }

    /// Whether an online contract migration is in flight: a local receipt
    /// that is not terminal, a `Prepare` sync row, or a `Cutover` sync row
    /// whose cutover the store does not show committed. The cutover commit
    /// writes the `Cutover` row, the active catalog and the operation's
    /// `Complete` journal row in one transaction, so a `Cutover` row beside
    /// that journal row is a completed migration whatever the local receipts
    /// say; a promoted follower holds it with no receipt at all.
    fn online_migration_in_flight(
        &self,
        read: &redb::ReadTransaction,
    ) -> Result<bool, StorageError> {
        let root = self
            .owner
            .backup_root
            .join(MAINTENANCE_DIRECTORY_NAME)
            .join(super::online_migration_store::ONLINE_MIGRATIONS_DIRECTORY_NAME);
        match fs::symlink_metadata(&root) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(io_unavailable(error)),
            Ok(metadata) if !metadata.file_type().is_dir() => return Err(corrupt()),
            Ok(_) => {
                let mut count = 0usize;
                for entry in fs::read_dir(&root).map_err(io_unavailable)? {
                    let entry = entry.map_err(io_unavailable)?;
                    count = count.checked_add(1).ok_or_else(limit_exceeded)?;
                    if count > MAX_OFFLINE_MAINTENANCE_RECEIPTS_V1 {
                        return Err(limit_exceeded());
                    }
                    if let Some(receipt) =
                        super::online_migration_store::read_online_receipt_in(&entry.path())?
                        && !receipt.current_phase().is_terminal()
                    {
                        return Ok(true);
                    }
                }
            }
        }
        let table = match read.open_table(crate::layout::CONTRACT_MIGRATION_JOURNAL) {
            Ok(table) => table,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(false),
            Err(error) => return Err(table_error(error)),
        };
        for row in table
            .range::<&[u8]>(crate::keys::online_migration_sync_key_range())
            .map_err(precommit_storage_error)?
        {
            let (_, value) = row.map_err(precommit_storage_error)?;
            let event = OnlineMigrationReplicationEventV1::decode_canonical(value.value())
                .map_err(|_| corrupt())?;
            match event {
                OnlineMigrationReplicationEventV1::Prepare(_) => return Ok(true),
                OnlineMigrationReplicationEventV1::Cutover(cutover)
                    if !cutover_committed(&table, cutover.operation_id())? =>
                {
                    return Ok(true);
                }
                OnlineMigrationReplicationEventV1::Cutover(_)
                | OnlineMigrationReplicationEventV1::Abort(_) => {}
            }
        }
        Ok(false)
    }

    /// Any non-terminal offline maintenance receipt, offline contract
    /// migration receipt or unfinished native publication, read without
    /// removing a temporary file.
    fn maintenance_receipt_open(&self) -> Result<bool, StorageError> {
        let publication =
            super::native_publication::IntentInventory::read(&self.owner.receipts_directory_guard)?;
        if publication.current.is_some() || publication.temporary_name().is_some() {
            return Ok(true);
        }
        let (receipts, retirements, archives, scrubs, _) =
            match self.owner.read_complete_inventory_mode(false, false) {
                Ok(inventory) => inventory,
                // A crash left an unpublished receipt temporary: an operation
                // was in progress and only the old binary finishes it.
                Err(error) if error.kind() == StorageErrorKind::CorruptData => return Ok(true),
                Err(error) => return Err(error),
            };
        let open = receipts
            .receipts()
            .iter()
            .any(|receipt| !receipt.current_phase().is_terminal())
            || retirements
                .receipts()
                .iter()
                .any(|receipt| !receipt.current_phase().is_terminal())
            || archives
                .receipts()
                .iter()
                .any(|receipt| !receipt.current_phase().is_terminal())
            || scrubs
                .receipts()
                .iter()
                .any(|receipt| !receipt.current_phase().is_terminal());
        if open {
            return Ok(true);
        }
        Ok(self
            .owner
            .validate_migration_inventory_mode(false)?
            .iter()
            .any(|receipt| !receipt.current_phase().is_terminal()))
    }
}

const MAX_INTAKE_CONTROLS: u64 = 4096;

/// The store's authoritative catalog. Only V2 is converted and V3 needs
/// nothing; every other digest is an incompatible format, which the host
/// reports as AFC-012's unknown-format refusal with nothing changed.
///
/// Catalog V1 is refused here as `ADR-0384` decision 7 directs when its
/// probe finds no store reaching v0.2.5 can be V1. The probe (WP-969,
/// `docs/architecture/CATALOG-V3-SITE-INVENTORY.md` section 16): every
/// tag from v0.1.0 to v0.2.5 creates catalog V2 natively; only v0.2.5's
/// activation of a store without V3 history could write V1, and the one
/// release without that history, poc-v0.1.0, cannot reach v0.2.5 (its
/// post-backup commit defeats the exact backup match and its table layout
/// is refused as corrupt). V1 promotions therefore do not exist either:
/// v0.2.5's promotion cutover and fence writers require catalog V2 and
/// poc-v0.1.0 has no promotion.
/// ADR-0379 decision 13's receipt join of the committed promotion `record`:
/// the exact `Succeeded` receipt of its attempt joins (`true`); with no
/// promotion receipt of any kind present, only the operator's explicit
/// acceptance records the loss (`false`); anything else refuses. Shared by
/// intake and by the post-cut retirement, which repeats it.
pub(super) fn join_promotion_receipt(
    inventory: &riffdb_storage_api::ReplicationPromotionReceiptInventoryV1,
    record: &riffdb_storage_api::StoredPromotionAdministrationV1,
    accept_missing_promotion_receipt: bool,
) -> Result<bool, ConversionIntakeRefusalV1> {
    use ConversionIntakeRefusalV1 as R;
    let attempt = inventory
        .receipts()
        .iter()
        .find(|attempt| attempt.request_id() == record.attempt().request_id());
    match attempt {
        None if inventory.receipts().is_empty() && accept_missing_promotion_receipt => Ok(false),
        None if inventory.receipts().is_empty() => Err(R::PromotionReceiptMissing),
        Some(attempt)
            if attempt.monotonically_extends(record.attempt())
                && attempt.phase() == ReplicationPromotionPhaseV1::Succeeded =>
        {
            Ok(true)
        }
        _ => Err(R::PromotionReceiptContradicts),
    }
}

pub(super) fn catalog_of(
    history: &ChangelogHistoryStateV3,
) -> Result<ConversionCatalogV1, StorageError> {
    let digest = history.lineage().catalog_digest();
    if digest == riffdb_storage_api::AuthoritativeStateCatalogV2.digest() {
        Ok(ConversionCatalogV1::V2)
    } else if digest == riffdb_storage_api::AuthoritativeStateCatalogV3.digest() {
        Ok(ConversionCatalogV1::V3)
    } else {
        Err(storage_error(StorageErrorKind::IncompatibleFormat))
    }
}

/// Registrations that are not `Retired`, and legacy holds.
fn source_holds(read: &redb::ReadTransaction) -> Result<(u64, u64), StorageError> {
    let holds = match read.open_table(crate::changelog_v3_activation::SOURCE_HOLDS) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok((0, 0)),
        Err(error) => return Err(table_error(error)),
    };
    if holds.len().map_err(precommit_storage_error)? > MAX_REPLICATION_SOURCE_HOLDS_V1 {
        return Err(limit_exceeded());
    }
    let (mut live, mut legacy) = (0u64, 0u64);
    for row in holds.iter().map_err(precommit_storage_error)? {
        let (_, value) = row.map_err(precommit_storage_error)?;
        match *decode_replication_source_hold(value.value())
            .map_err(crate::error::codec_error)?
            .value()
        {
            ReplicationSourceHoldStateV1::Legacy(_) => legacy += 1,
            ReplicationSourceHoldStateV1::Registered(policy)
                if policy.phase() != FollowerRegistrationPhaseV1::Retired =>
            {
                live += 1;
            }
            ReplicationSourceHoldStateV1::Registered(_) => {}
        }
    }
    Ok((live, legacy))
}

/// The attached projection controls in `table` whose published or candidate
/// checkpoint is behind `tail`.
fn projection_controls_behind<T>(
    table: &T,
    detached: &std::collections::BTreeSet<String>,
    tail: FrontierPosition,
) -> Result<u64, StorageError>
where
    T: redb::ReadableTable<&'static [u8], &'static [u8]>,
{
    if table.len().map_err(precommit_storage_error)? > MAX_INTAKE_CONTROLS {
        return Err(limit_exceeded());
    }
    let mut behind = 0u64;
    for row in table.iter().map_err(precommit_storage_error)? {
        let (_, value) = row.map_err(precommit_storage_error)?;
        let control = riffdb_storage_api::proto_codec::decode_projection_control_v1(value.value())
            .map_err(crate::error::codec_error)?;
        let control = control.value();
        if detached.contains(&control.identity().projection_id().get().to_string()) {
            continue;
        }
        if [control.published(), control.candidate()]
            .iter()
            .flatten()
            .any(|position| position.frontier() < tail)
        {
            behind = behind.checked_add(1).ok_or_else(limit_exceeded)?;
        }
    }
    Ok(behind)
}

/// Whether the store's journal row for `operation` is the `Complete` row its
/// cutover commit writes; anything else leaves the cutover undecided.
fn cutover_committed<T>(
    journal: &T,
    operation: riffdb_types::ContractMigrationOperationId,
) -> Result<bool, StorageError>
where
    T: redb::ReadableTable<&'static [u8], &'static [u8]>,
{
    let key = crate::keys::encode_contract_migration_operation_key(operation);
    let Some(value) = journal
        .get(key.as_slice())
        .map_err(precommit_storage_error)?
    else {
        return Ok(false);
    };
    let row = riffdb_storage_api::proto_codec::decode_contract_migration_journal_v1(value.value())
        .map_err(crate::error::codec_error)?
        .into_parts()
        .0;
    Ok(row.step() == riffdb_storage_api::ContractMigrationJournalStepV1::Complete)
}

/// Columnar derived-provider checkpoints in the store, behind the tail.
fn derived_providers_behind(
    read: &redb::ReadTransaction,
    tail: FrontierPosition,
) -> Result<u64, StorageError> {
    let table = match read.open_table(crate::layout::COLUMNAR_PROJECTION_CONTROLS) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(0),
        Err(error) => return Err(table_error(error)),
    };
    if table.len().map_err(precommit_storage_error)? > MAX_INTAKE_CONTROLS {
        return Err(limit_exceeded());
    }
    let mut behind = 0u64;
    for row in table.iter().map_err(precommit_storage_error)? {
        let (_, value) = row.map_err(precommit_storage_error)?;
        let control = crate::codec::decode_columnar_projection_control_v1(value.value())?
            .into_parts()
            .0;
        if [control.published(), control.candidate()]
            .into_iter()
            .flatten()
            .any(|generation| generation.frontier() < tail)
        {
            behind = behind.checked_add(1).ok_or_else(limit_exceeded)?;
        }
    }
    Ok(behind)
}

/// The frontiers an archive has shipped through, from its `CURRENT` manifest
/// or, before its first frame, its base backup's fence. Read-only: no lock,
/// no recovery and no temporary-file cleanup.
///
/// The comparison is of the dual frontier, not the history sequence: a clean
/// close appends a control transaction that advances neither frontier, after
/// the collector has stopped, so the old binary never ships it and a store
/// whose archive holds every commit would otherwise be refused forever.
fn archive_shipped(
    archive: ConversionArchiveV1<'_>,
) -> Result<riffdb_types::DualFrontier, StorageError> {
    if let Some(manifest) =
        crate::maintenance::archive_repository::read_current_manifest(archive.repository)?
    {
        return Ok(manifest.covered().frontier());
    }
    backup_history_tail(archive.backup)
}

/// Application commits and administration transactions in `tail` past
/// `shipped`.
fn unshipped_through(shipped: riffdb_types::DualFrontier, tail: riffdb_types::DualFrontier) -> u64 {
    let application = |frontier: riffdb_types::DualFrontier| {
        frontier.application().map_or(0, |sequence| sequence.get())
    };
    let administration = |frontier: riffdb_types::DualFrontier| {
        frontier
            .administration()
            .map_or(0, |sequence| sequence.get())
    };
    application(tail)
        .saturating_sub(application(shipped))
        .saturating_add(administration(tail).saturating_sub(administration(shipped)))
}

/// The history tail fenced by the immutable backup at `path`, which the
/// predecessor binary wrote and the current binary cannot restore: its
/// manifest and artifact checksums are verified, then its database artifact
/// is read through a read-only engine; nothing is repaired or replayed.
fn backup_history_tail(path: &Path) -> Result<riffdb_types::DualFrontier, StorageError> {
    use redb::ReadableDatabase as _;
    let (manifest, _) = crate::backup::validate_immutable_backup(path)?;
    let directory = PinnedDirectory::open(path)?;
    let file = directory
        .open_file(std::ffi::OsStr::new(
            crate::backup::DATABASE_ARTIFACT_FILE_NAME,
        ))?
        .into_std();
    let database = crate::maintenance::archive_backup::read_only_database(&file)?;
    let read = database
        .begin_read()
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
    let history = crate::changelog_v3_roots::read_checkpoint_roots(&read)?.ok_or_else(corrupt)?;
    if history.lineage().database_id() != manifest.database_id() {
        return Err(corrupt());
    }
    Ok(history.tail().frontier())
}

/// What step (iii)'s complete predecessor validation established.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ConversionPredecessorV1 {
    /// The predecessor catalog the validation ran under.
    pub catalog: ConversionCatalogV1,
    /// ADR-0326 decision 7's legacy-controls commitment.
    pub legacy_controls_commitment: [u8; 32],
    /// How many legacy control facts it commits.
    pub legacy_control_count: u64,
    /// Retired registration policies the cut removes.
    pub retired_policies: u64,
    /// The promotion receipt join, as in [`ConversionIntakeV1`].
    pub promotion_receipt_joined: Option<bool>,
}

impl ConversionStoreV1<'_> {
    /// Step (ii) of `ADR-0384` decision 10 on the held store, under its
    /// markers as found: (a) host-only recovery to the tail; (b) with the
    /// extent resolver registered, hydrate every `COMMITS` and `HISTORY`
    /// stub, then verify none remains; (c) remove every sealed extent in
    /// generation order, then the locator snapshot, then the active journal,
    /// checkpoint, spare, preparing spare, sealing and recycled files
    /// (`ADR-0396`); (d) sync the
    /// parent directory. The `.sagalog` stays. Every sub-step is durable and
    /// repeatable, `edge` is called after each, and no journal file is removed
    /// before every stub is hydrated and verified.
    pub fn prepare_journal_free(&self, edge: &dyn Fn(&'static str)) -> Result<(), StorageError> {
        self.owner.verify_path_custody()?;
        let marker = crate::format_preflight::preflight_durable_format_path(&self.database)
            .map_err(|_| storage_error(StorageErrorKind::IncompatibleFormat))?;
        let unchanged_marker = |storage: &Self| -> Result<(), StorageError> {
            storage.owner.verify_path_custody()?;
            if crate::format_preflight::preflight_durable_format_path(&storage.database).ok()
                != Some(marker)
            {
                return Err(storage_error(StorageErrorKind::IncompatibleFormat));
            }
            Ok(())
        };
        if crate::journal::journal_path(&self.database).exists()
            || crate::journal::sealing_journal_path(&self.database).exists()
        {
            let (file, promotion) = self.promotion_binding()?;
            crate::RedbStore::recover_for_conversion(
                &self.database,
                promotion.map(|binding| (&file, binding)),
            )?;
        }
        unchanged_marker(self)?;
        edge("recovered");
        {
            let name = self.database.file_name().ok_or_else(invariant)?;
            let file = self.parent.open_file_read_write(name)?.into_std();
            let database = redb::Database::builder()
                .create_file(file)
                .map_err(crate::error::database_error)?;
            let database_id = {
                use redb::ReadableDatabase as _;
                let read = database
                    .begin_read()
                    .map_err(crate::error::transaction_error)?;
                crate::store::read_identity_from_read_transaction(&read)?
            };
            let _resolver = crate::history_stub::HistoryResolver::register(
                database_id,
                &self.database,
                Arc::new(crate::media::RealJournalMedia),
            );
            crate::history_stub::hydrate_history_stubs(&database)?;
            crate::history_stub::verify_no_surviving_stubs(&database)?;
        }
        unchanged_marker(self)?;
        edge("hydrated");
        for path in journal_artifacts(&self.database)? {
            match fs::remove_file(&path) {
                Ok(()) => edge("journal-file-removed"),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(io_unavailable(error)),
            }
        }
        self.parent.sync()?;
        unchanged_marker(self)?;
        edge("journal-free");
        Ok(())
    }

    /// Step (iii) of `ADR-0384` decision 10: the complete ordinary source
    /// validation of the held, journal-free store, then ADR-0326 decision 7's
    /// legacy-controls commitment, the hold observation and the promotion
    /// receipt join, read from that same unchanged store.
    ///
    /// Decision 8's refusals are decided again on the recovered store: the
    /// intake read the last durable engine commit, and a journal recovered in
    /// step (ii) can extend the tail past an archive or a checkpoint that the
    /// intake found current. Such a refusal is returned typed; the store is
    /// then prepared, still served by its writer, and not converted.
    pub fn validate_predecessor(
        &self,
        inputs: StartupValidationInputs,
        cancellation: Arc<std::sync::atomic::AtomicBool>,
        archives: &[ConversionArchiveV1<'_>],
        accept_missing_promotion_receipt: bool,
    ) -> Result<Result<ConversionPredecessorV1, ConversionIntakeRefusalV1>, StorageError> {
        self.owner.verify_path_custody()?;
        for path in journal_artifacts(&self.database)? {
            if path.exists() {
                return Err(storage_error(StorageErrorKind::Unavailable));
            }
        }
        {
            let (file, promotion) = self.promotion_binding()?;
            crate::startup::validate_for_conversion(
                &self.database,
                promotion.map(|binding| (&file, binding)),
                inputs,
                Arc::clone(&cancellation),
            )?;
        }
        self.owner.verify_path_custody()?;
        let name = self.database.file_name().ok_or_else(invariant)?;
        let file = self.parent.open_file_read_write(name)?.into_std();
        let engine = super::inspection_engine::InspectionEngine::open(&file)?;
        if engine.is_repairing() {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        let read = engine.begin_read()?;
        let history =
            crate::changelog_v3_roots::read_checkpoint_roots(&read)?.ok_or_else(corrupt)?;
        let catalog = catalog_of(&history)?;
        if catalog == ConversionCatalogV1::V3 {
            return Err(storage_error(StorageErrorKind::IncompatibleFormat));
        }
        let cancelled = || {
            if cancellation.load(std::sync::atomic::Ordering::Acquire) {
                Err(storage_error(StorageErrorKind::Unavailable))
            } else {
                Ok(())
            }
        };
        let controls =
            crate::startup::attest_predecessor_legacy_controls(&read, history, &cancelled)?;
        let mut joined = None;
        if crate::follower_lifecycle::is_attached(&read)? {
            return Ok(Err(ConversionIntakeRefusalV1::AttachedFollower));
        }
        if let Some(refusal) = self.first_refusal(
            &read,
            &history,
            archives,
            accept_missing_promotion_receipt,
            &mut joined,
        )? {
            return Ok(Err(refusal));
        }
        let retired_policies = retired_policies(&read)?;
        Ok(Ok(ConversionPredecessorV1 {
            catalog,
            legacy_controls_commitment: *controls.commitment.as_bytes(),
            legacy_control_count: controls.control_count,
            retired_policies,
            promotion_receipt_joined: joined,
        }))
    }
}

impl ConversionStoreV1<'_> {
    /// The held database file and, for a promoted store, its committed
    /// promotion binding, read from the store alone.
    fn promotion_binding(
        &self,
    ) -> Result<
        (
            std::fs::File,
            Option<Arc<super::PromotionValidationBinding>>,
        ),
        StorageError,
    > {
        let name = self.database.file_name().ok_or_else(invariant)?;
        let file = self.parent.open_file_read_write(name)?.into_std();
        let binding = {
            let engine = super::inspection_engine::InspectionEngine::open(&file)?;
            let read = engine.begin_read()?;
            let _resolver =
                crate::history_stub::HistoryResolver::register_beside(&self.database, &read);
            super::PromotionValidationBinding::for_conversion(&read)?
        };
        Ok((file, binding.map(Arc::new)))
    }
}

/// The journal files and locator snapshot of decision 10 (ii)(c), in the
/// order `ADR-0396` decision 1 fixes: every sealed extent in generation
/// order, then the locator snapshot, then the active journal, checkpoint,
/// spare, preparing spare, sealing and recycled files. Removing the active
/// journal first leaves sealed extents that v0.2.5 cannot close cleanly beside
/// and that the host's recovery refuses once v0.2.5 has written a new journal.
fn journal_artifacts(database: &Path) -> Result<Vec<PathBuf>, StorageError> {
    let mut sealed = crate::backup::sealed_extents_beside(database)?;
    sealed.sort_by_key(|(generation, _)| *generation);
    let mut artifacts = sealed.into_iter().map(|(_, path)| path).collect::<Vec<_>>();
    artifacts.push(crate::locator_snapshot_path(database));
    artifacts.extend([
        crate::journal::journal_path(database),
        crate::journal::checkpoint_journal_path(database),
        crate::journal::spare_journal_path(database),
        crate::journal::preparing_spare_journal_path(database),
        crate::journal::sealing_journal_path(database),
        crate::journal::recycled_journal_path(database),
    ]);
    Ok(artifacts)
}

fn retired_policies(read: &redb::ReadTransaction) -> Result<u64, StorageError> {
    let holds = match read.open_table(crate::changelog_v3_activation::SOURCE_HOLDS) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(0),
        Err(error) => return Err(table_error(error)),
    };
    holds.len().map_err(precommit_storage_error)
}

/// Why a dry run refused its scratch directory before copying anything.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConversionDryRunRefusalV1 {
    /// The scratch directory is missing, not a directory or unreadable.
    ScratchUnavailable,
    /// The scratch directory is inside the database's data directory.
    ScratchInsideDataDirectory,
    /// The scratch directory is not empty.
    ScratchNotEmpty,
    /// The scratch filesystem lacks the copy plus the hydration estimate.
    InsufficientSpace {
        /// The exact byte count the dry run requires.
        required: u64,
    },
}

/// The hydration estimate, as a percentage of the journal files' lengths,
/// that a dry run reserves beyond the copied files (`ADR-0384` decision 9).
/// Hydration rewrites each journal-resolved stub as the value its frame holds,
/// so the engine grows by at most the frame bytes the journal files contain,
/// and those files' lengths (preallocated capacity included) bound them.
/// Measured by `the_dry_run_prepares_a_copy_and_never_changes_the_original`
/// and recorded in the catalog V3 site inventory: recovery, hydration and
/// journal removal of a killed v0.2.5 store left it smaller than its copied
/// non-journal files, so one journal length of margin is conservative.
pub const CONVERSION_HYDRATION_MARGIN_PERCENT: u64 = 100;

impl RedbMaintenanceStorage {
    /// Copies every store-owned sibling of the held database (the database
    /// file and every `<db>.<suffix>` file or directory beside it) into
    /// `scratch`, after refusing a scratch directory that is unavailable,
    /// inside the data directory, not empty, or on a filesystem without the
    /// copied bytes plus the hydration estimate. The original is only read;
    /// its engine is never opened. A copy that still runs short is removed and
    /// refused with the same count. `available_limit` can only lower the space
    /// observed. The caller seals the copy with
    /// [`ConversionStoreV1::seal_dry_run_copy`] before converting it.
    pub fn begin_conversion_dry_run(
        &self,
        scratch: &Path,
        available_limit: Option<u64>,
    ) -> Result<Result<ConversionStoreV1<'_>, ConversionDryRunRefusalV1>, StorageError> {
        use ConversionDryRunRefusalV1 as R;
        self.verify_path_custody()?;
        let Ok(scratch) = fs::canonicalize(scratch) else {
            return Ok(Err(R::ScratchUnavailable));
        };
        if !fs::symlink_metadata(&scratch).is_ok_and(|metadata| metadata.is_dir()) {
            return Ok(Err(R::ScratchUnavailable));
        }
        let data_directory = self.database_file.parent().ok_or_else(invariant)?;
        let data_directory = fs::canonicalize(data_directory).map_err(io_unavailable)?;
        if scratch.starts_with(&data_directory) {
            return Ok(Err(R::ScratchInsideDataDirectory));
        }
        match fs::read_dir(&scratch) {
            Ok(mut entries) => {
                if entries.next().is_some() {
                    return Ok(Err(R::ScratchNotEmpty));
                }
            }
            Err(_) => return Ok(Err(R::ScratchUnavailable)),
        }
        let siblings = store_siblings(&self.database_file)?;
        let (mut copied, mut journal) = (0u64, 0u64);
        for (name, bytes) in &siblings {
            copied = copied.checked_add(*bytes).ok_or_else(limit_exceeded)?;
            if is_journal_file(&self.database_file, name) {
                journal = journal.checked_add(*bytes).ok_or_else(limit_exceeded)?;
            }
        }
        let required = conversion_dry_run_required_bytes(copied, journal)?;
        let available = available_bytes(&scratch)?;
        if available_limit.map_or(available, |limit| limit.min(available)) < required {
            return Ok(Err(R::InsufficientSpace { required }));
        }
        let directory = PinnedDirectory::open(&scratch)?;
        let name = self.database_file.file_name().ok_or_else(invariant)?;
        let copy = ConversionStoreV1 {
            owner: self,
            database: scratch.join(name),
            parent: directory,
            admission: std::sync::OnceLock::new(),
            reserved: Some(required),
        };
        for (name, _) in &siblings {
            match copy_entry(&data_directory.join(name), &scratch.join(name)) {
                Ok(()) => {}
                Err(error) => {
                    copy.discard_copy()?;
                    return if error.raw_os_error() == Some(28) {
                        Ok(Err(R::InsufficientSpace { required }))
                    } else {
                        Err(io_unavailable(error))
                    };
                }
            }
        }
        Ok(Ok(copy))
    }
}

/// The bytes a dry run requires: the copied bytes plus the hydration estimate,
/// [`CONVERSION_HYDRATION_MARGIN_PERCENT`] of the copied journal bytes.
pub fn conversion_dry_run_required_bytes(copied: u64, journal: u64) -> Result<u64, StorageError> {
    journal
        .checked_mul(CONVERSION_HYDRATION_MARGIN_PERCENT)
        .map(|bytes| bytes / 100)
        .and_then(|estimate| estimate.checked_add(copied))
        .ok_or_else(limit_exceeded)
}

const MAX_STORE_SIBLINGS: usize = 16_384;

/// Every store-owned sibling's name and its bytes (a directory's recursively).
fn store_siblings(database: &Path) -> Result<Vec<(std::ffi::OsString, u64)>, StorageError> {
    let directory = database.parent().ok_or_else(invariant)?;
    let base = database.file_name().ok_or_else(invariant)?;
    let mut prefix = base.to_owned();
    prefix.push(".");
    let mut siblings = Vec::new();
    for entry in fs::read_dir(directory).map_err(io_unavailable)? {
        let entry = entry.map_err(io_unavailable)?;
        let name = entry.file_name();
        if name != base
            && !name
                .as_encoded_bytes()
                .starts_with(prefix.as_encoded_bytes())
        {
            continue;
        }
        if siblings.len() >= MAX_STORE_SIBLINGS {
            return Err(limit_exceeded());
        }
        let bytes = entry_bytes(&entry.path(), 0)?;
        siblings.push((name, bytes));
    }
    siblings.sort();
    Ok(siblings)
}

fn entry_bytes(path: &Path, depth: u8) -> Result<u64, StorageError> {
    let metadata = fs::symlink_metadata(path).map_err(io_unavailable)?;
    if metadata.is_file() {
        return Ok(metadata.len());
    }
    if !metadata.is_dir() || depth >= 8 {
        return Err(storage_error(StorageErrorKind::Unavailable));
    }
    let mut total = 0u64;
    for (index, entry) in fs::read_dir(path).map_err(io_unavailable)?.enumerate() {
        if index >= MAX_STORE_SIBLINGS {
            return Err(limit_exceeded());
        }
        let entry = entry.map_err(io_unavailable)?;
        total = total
            .checked_add(entry_bytes(&entry.path(), depth + 1)?)
            .ok_or_else(limit_exceeded)?;
    }
    Ok(total)
}

fn is_journal_file(database: &Path, name: &std::ffi::OsStr) -> bool {
    let Some(base) = database.file_name() else {
        return false;
    };
    name.as_encoded_bytes()
        .strip_prefix(base.as_encoded_bytes())
        .is_some_and(|suffix| suffix.starts_with(b".riffjournal"))
}

/// Copies a regular file or directory tree, keeping permissions, and syncs it.
fn copy_entry(from: &Path, to: &Path) -> std::io::Result<()> {
    let metadata = fs::symlink_metadata(from)?;
    if metadata.is_dir() {
        fs::create_dir(to)?;
        for entry in fs::read_dir(from)? {
            let entry = entry?;
            copy_entry(&entry.path(), &to.join(entry.file_name()))?;
        }
        fs::set_permissions(to, metadata.permissions())?;
        File::open(to)?.sync_all()
    } else if metadata.is_file() {
        fs::copy(from, to)?;
        File::open(to)?.sync_all()
    } else {
        Err(std::io::Error::from(std::io::ErrorKind::InvalidInput))
    }
}

impl ConversionStoreV1<'_> {
    /// Syncs a dry run's copied entries into the scratch directory and checks
    /// the original's custody again. On either failure the copy is discarded,
    /// leaving the scratch directory empty, and the failure is returned.
    pub fn seal_dry_run_copy(&self) -> Result<(), StorageError> {
        let sealed = self
            .parent
            .sync()
            .and_then(|()| self.owner.verify_path_custody());
        if let Err(error) = sealed {
            self.discard_copy()?;
            return Err(error);
        }
        Ok(())
    }

    /// For a dry run's copy, the bytes it reserved when the scratch filesystem
    /// can no longer hold them: the bytes now in the scratch directory plus
    /// the space still available there are less than the reservation
    /// (`ADR-0384` decision 9, a filesystem that still runs short).
    /// `available_limit` models the scratch filesystem's free space when the
    /// copy began, so it can only lower the space observed. `None` for a store
    /// that is not a dry run's copy, or one whose reservation still fits.
    pub fn dry_run_space_short(
        &self,
        available_limit: Option<u64>,
    ) -> Result<Option<u64>, StorageError> {
        let Some(reserved) = self.reserved else {
            return Ok(None);
        };
        let scratch = self.database.parent().ok_or_else(invariant)?;
        let in_use = entry_bytes(scratch, 0)?;
        let available = available_bytes(scratch)?;
        let available = available_limit.map_or(available, |limit| {
            limit.saturating_sub(in_use).min(available)
        });
        Ok((in_use.saturating_add(available) < reserved).then_some(reserved))
    }

    /// Removes every file of a dry run's copy, leaving the scratch directory
    /// empty. Refused for the owner's configured database.
    pub fn discard_copy(&self) -> Result<(), StorageError> {
        if self.database == self.owner.database_file {
            return Err(invariant());
        }
        let scratch = self.database.parent().ok_or_else(invariant)?;
        for entry in fs::read_dir(scratch).map_err(io_unavailable)? {
            let path = entry.map_err(io_unavailable)?.path();
            if fs::symlink_metadata(&path)
                .map_err(io_unavailable)?
                .is_dir()
            {
                fs::remove_dir_all(&path).map_err(io_unavailable)?;
            } else {
                fs::remove_file(&path).map_err(io_unavailable)?;
            }
        }
        self.parent.sync()
    }

    /// The bytes of every store-owned sibling of this target, for the dry
    /// run's final-size report.
    pub fn store_bytes(&self) -> Result<u64, StorageError> {
        store_siblings(&self.database)?
            .into_iter()
            .try_fold(0u64, |total, (_, bytes)| {
                total.checked_add(bytes).ok_or_else(limit_exceeded)
            })
    }
}

/// What one promotion attempt's receipt says about its operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum AttemptOutcome {
    /// Not terminal: the attempt may have been interrupted at any step.
    Open,
    /// Succeeded or failed closed: the operation's outcome is decided.
    Resolving,
    /// Terminal without deciding the operation, such as an authorization
    /// denial before any step.
    Other,
}

fn attempt_outcome(receipt: &riffdb_storage_api::ReplicationPromotionReceiptV1) -> AttemptOutcome {
    use riffdb_storage_api::ReplicationPromotionStepV1 as Step;
    match receipt.steps().last() {
        Some(Step::FailedClosed(_) | Step::Phase(ReplicationPromotionPhaseV1::Succeeded)) => {
            AttemptOutcome::Resolving
        }
        _ if receipt.is_terminal() => AttemptOutcome::Other,
        _ => AttemptOutcome::Open,
    }
}

/// `ADR-0384` decision 8: a non-terminal promotion receipt refuses the store
/// only while no attempt of the same operation succeeded or failed closed. The
/// previous build never closes an interrupted attempt's receipt once a retry
/// of its operation decides it, so that retry resolves it.
fn promotion_unresolved<K: PartialEq>(attempts: &[(K, AttemptOutcome)]) -> bool {
    attempts.iter().any(|(operation, outcome)| {
        *outcome == AttemptOutcome::Open
            && !attempts.iter().any(|(sibling, outcome)| {
                sibling == operation && *outcome == AttemptOutcome::Resolving
            })
    })
}

fn available_bytes(directory: &Path) -> Result<u64, StorageError> {
    #[cfg(unix)]
    {
        let directory = File::open(directory).map_err(io_unavailable)?;
        let stats = rustix::fs::fstatvfs(&directory)
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        stats
            .f_bavail
            .checked_mul(stats.f_frsize)
            .ok_or_else(limit_exceeded)
    }
    #[cfg(not(unix))]
    {
        let _ = directory;
        Err(storage_error(StorageErrorKind::Unavailable))
    }
}

#[cfg(test)]
mod promotion_rule_tests {
    use super::{AttemptOutcome as O, promotion_unresolved};

    /// An open attempt refuses until an attempt of the same operation succeeds
    /// or fails closed; a denial, or another operation's outcome, never
    /// resolves it.
    #[test]
    fn an_open_attempt_is_resolved_only_by_a_decided_sibling() {
        assert!(!promotion_unresolved::<u8>(&[]));
        assert!(promotion_unresolved(&[(1, O::Open)]));
        assert!(!promotion_unresolved(&[(1, O::Open), (1, O::Resolving)]));
        assert!(!promotion_unresolved(&[
            (1, O::Resolving),
            (1, O::Open),
            (1, O::Open)
        ]));
        assert!(promotion_unresolved(&[(1, O::Open), (1, O::Other)]));
        assert!(promotion_unresolved(&[(1, O::Open), (2, O::Resolving)]));
        assert!(promotion_unresolved(&[
            (1, O::Open),
            (1, O::Resolving),
            (2, O::Open)
        ]));
        assert!(!promotion_unresolved(&[(1, O::Other), (2, O::Resolving)]));
    }
}
