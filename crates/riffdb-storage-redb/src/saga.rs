//! Durable redb implementation of [`SagaCoordinationRepository`] (`ADR-0334`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, OnceLock, Weak};

use redb::{ReadableDatabase, ReadableTable};
use riffdb_storage_api::{ChangelogAttributionV3, MAX_GROUPED_WRITE_TRANSITIONS};
use riffdb_storage_api::{
    IdempotencyLookupCandidatesV1, SagaAdmissionStorageOutcomeV1, SagaCasOutcomeV1,
    SagaCompareExpectedV1, SagaCoordinationRepository, SagaDropPendingOutcomeV1, SagaId,
    SagaLeaseStateV1, SagaLifecycleStatusV1, SagaRevision, StorageError, StorageErrorKind,
    StoredApplicationInstallationCampaignV1, StoredSagaInstanceV2,
};
use riffdb_types::{
    ActorId, ApplicationInstallationCampaignId, ApplicationInstallationPlanHash,
    ContractBundleHash, ContractLineage, ContractVersion, DatabaseId, Environment, FieldId,
    HashDomain, IdempotencyKey, TenantScope, Timestamp, hash,
};
use riffdb_types::{SagaInstanceErrorV1, SagaRowFormatV1, is_encoded_saga_instance};

use crate::codec::{
    decode_application_installation_campaign_v1, encode_application_installation_campaign_v1,
};
use crate::error::{precommit_storage_error, storage_error};
use crate::hooks::RedbTestOperation;
use crate::journal::JournalTable;
use crate::store::{RedbOperationalPorts, RedbReadAccess, RedbWriteAccess};

const SAGA_TABLE: JournalTable = JournalTable::ApplicationInstallationCampaigns;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct SagaAdmissionIndexKey {
    database_id: DatabaseId,
    environment: Environment,
    tenant_scope: TenantScope,
    starter_principal_id: ActorId,
    contract_lineage: ContractLineage,
    saga_name: String,
    caller_idempotency_key: IdempotencyKey,
}

impl SagaAdmissionIndexKey {
    fn from_instance(instance: &StoredSagaInstanceV2) -> Self {
        Self {
            database_id: instance.database_id(),
            environment: instance.environment().clone(),
            tenant_scope: instance.tenant_scope().clone(),
            starter_principal_id: instance.starter_principal_id().clone(),
            contract_lineage: instance.contract_lineage().clone(),
            saga_name: instance.saga_name().to_owned(),
            caller_idempotency_key: instance.caller_idempotency_key().clone(),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct SagaScheduleEntry {
    partition_hash: u64,
    lifecycle_status: SagaLifecycleStatusV1,
    retry_count: u8,
    next_wakeup_at: Timestamp,
    saga_id: SagaId,
}

impl SagaScheduleEntry {
    const fn from_instance(instance: &StoredSagaInstanceV2) -> Self {
        Self {
            partition_hash: instance.partition_hash(),
            lifecycle_status: instance.lifecycle_status(),
            retry_count: instance.retry_count(),
            next_wakeup_at: instance.next_wakeup_at(),
            saga_id: instance.saga_id(),
        }
    }

    const fn is_auto_claimable(&self) -> bool {
        self.lifecycle_status.is_auto_claimable(self.retry_count)
    }
}

pub(crate) struct SagaIndexState {
    by_admission_key: BTreeMap<SagaAdmissionIndexKey, SagaId>,
    active_schedule: BTreeSet<SagaScheduleEntry>,
    active_by_id: BTreeMap<SagaId, (SagaScheduleEntry, Option<Timestamp>)>,
}

impl SagaIndexState {
    fn empty() -> Self {
        Self {
            by_admission_key: BTreeMap::new(),
            active_schedule: BTreeSet::new(),
            active_by_id: BTreeMap::new(),
        }
    }

    fn upsert(&mut self, instance: &StoredSagaInstanceV2) {
        let saga_id = instance.saga_id();
        self.by_admission_key
            .insert(SagaAdmissionIndexKey::from_instance(instance), saga_id);
        if let Some((prior_entry, _)) = self.active_by_id.remove(&saga_id) {
            self.active_schedule.remove(&prior_entry);
        }
        if !instance.lifecycle_status().is_terminal() {
            let entry = SagaScheduleEntry::from_instance(instance);
            let lease_expires_at = instance.lease().map(SagaLeaseStateV1::expires_at);
            self.active_schedule.insert(entry);
            self.active_by_id.insert(saga_id, (entry, lease_expires_at));
        }
    }

    fn has_due_candidate(&self, now: Timestamp) -> bool {
        self.active_by_id.values().any(|(entry, lease_expires_at)| {
            entry.is_auto_claimable()
                && entry.next_wakeup_at <= now
                && lease_expires_at.is_none_or(|expires| expires <= now)
        })
    }

    fn has_claimable_saga(&self) -> bool {
        self.active_by_id
            .values()
            .any(|(entry, _)| entry.is_auto_claimable())
    }

    fn next_claimable_wakeup_at(&self) -> Option<Timestamp> {
        self.active_by_id
            .values()
            .filter(|(entry, _)| entry.is_auto_claimable())
            .map(|(entry, lease_expires_at)| match lease_expires_at {
                Some(expires) if *expires > entry.next_wakeup_at => *expires,
                _ => entry.next_wakeup_at,
            })
            .min()
    }

    fn select_due_candidate_ids(
        &self,
        now: Timestamp,
        max_claims: usize,
        cursor_partition_hash: u64,
    ) -> Vec<SagaId> {
        if max_claims == 0 || self.active_schedule.is_empty() {
            return Vec::new();
        }
        let mut selected = Vec::with_capacity(max_claims);
        let is_due = |entry: &SagaScheduleEntry| -> bool {
            if !entry.is_auto_claimable() || entry.next_wakeup_at > now {
                return false;
            }
            self.active_by_id
                .get(&entry.saga_id)
                .is_some_and(|(_, lease_expires_at)| {
                    lease_expires_at.is_none_or(|expires| expires <= now)
                })
        };
        for entry in self
            .active_schedule
            .iter()
            .filter(|entry| entry.partition_hash >= cursor_partition_hash)
            .chain(
                self.active_schedule
                    .iter()
                    .filter(|entry| entry.partition_hash < cursor_partition_hash),
            )
        {
            if is_due(entry) {
                selected.push(entry.saga_id);
                if selected.len() == max_claims {
                    break;
                }
            }
        }
        selected
    }
}

pub(crate) fn encode_saga_envelope(
    instance: &StoredSagaInstanceV2,
) -> Result<StoredApplicationInstallationCampaignV1, StorageError> {
    let campaign_id =
        ApplicationInstallationCampaignId::from_bytes(instance.saga_id().into_bytes())
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
    let plan_hash =
        ApplicationInstallationPlanHash::from_bytes(instance.saga_plan_hash().into_bytes());
    StoredApplicationInstallationCampaignV1::new(
        campaign_id,
        instance.contract_lineage().clone(),
        plan_hash,
        instance.encode_canonical_bytes(),
    )
    .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))
}

/// The saga row layout a store with this declared catalog holds: V2 on a
/// catalog V3 store, V1 on every earlier catalog (`ADR-0381` decision 11).
pub(crate) fn saga_row_format_of_catalog(catalog: Option<[u8; 32]>) -> SagaRowFormatV1 {
    if catalog == Some(riffdb_storage_api::AuthoritativeStateCatalogV3.digest()) {
        SagaRowFormatV1::V2
    } else {
        SagaRowFormatV1::V1
    }
}

/// The saga row layout of the store whose `META` table this is.
pub(crate) fn saga_row_format_from_meta(
    meta: &impl ReadableTable<&'static str, &'static [u8]>,
) -> Result<SagaRowFormatV1, StorageError> {
    Ok(saga_row_format_of_catalog(
        crate::catalog_dispatch::declared_catalog(meta)?,
    ))
}

/// Maps a saga row decode failure. An old-format row on a catalog V3 store is
/// the typed `IncompatibleFormat`, never "not a saga" (`ADR-0381` decision
/// 11), with this release's only remedy for an earlier format (`ADR-0399`).
fn saga_decode_error(error: SagaInstanceErrorV1) -> StorageError {
    if error == SagaInstanceErrorV1::LegacyFormatUnsupported {
        StorageError::incompatible_format(
            riffdb_storage_api::FormatRemedy::CreateNewDatabase,
            riffdb_storage_api::FormatRefusalCause::EarlierSagaEncoding,
        )
    } else {
        storage_error(StorageErrorKind::CorruptData)
    }
}

/// Decodes one row of the shared campaign table as a saga in either layout,
/// or `None` when it is an installation campaign. Used where the layout is
/// checked separately (journal frame shape) or does not matter.
pub(crate) fn decode_saga_row_if_present(
    key: &[u8],
    value: &[u8],
) -> Result<Option<StoredSagaInstanceV2>, StorageError> {
    decode_saga_row_with(key, value, None)
}

/// Decodes one row of the shared campaign table as a saga a store holding
/// `format` rows may read, or `None` when it is an installation campaign.
pub(crate) fn decode_saga_row_for_format(
    key: &[u8],
    value: &[u8],
    format: SagaRowFormatV1,
) -> Result<Option<StoredSagaInstanceV2>, StorageError> {
    decode_saga_row_with(key, value, Some(format))
}

fn decode_saga_row_with(
    key: &[u8],
    value: &[u8],
    format: Option<SagaRowFormatV1>,
) -> Result<Option<StoredSagaInstanceV2>, StorageError> {
    let campaign = decode_application_installation_campaign_v1(value)?
        .into_parts()
        .0;
    if key != campaign.campaign_id().as_bytes() {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    if !is_encoded_saga_instance(campaign.canonical_state()) {
        return Ok(None);
    }
    let saga = match format {
        Some(format) => StoredSagaInstanceV2::decode_for_format(campaign.canonical_state(), format),
        None => StoredSagaInstanceV2::decode_canonical_bytes(campaign.canonical_state()),
    }
    .map_err(saga_decode_error)?;
    if saga.saga_id().as_bytes() != key
        || saga.contract_lineage() != campaign.contract_lineage()
        || saga.saga_plan_hash().as_bytes() != campaign.plan_hash().as_bytes()
    {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    Ok(Some(saga))
}

pub(crate) fn has_non_terminal_saga_for_contract_bundle<T>(
    table: &T,
    format: SagaRowFormatV1,
    bundle_hash: ContractBundleHash,
) -> Result<bool, StorageError>
where
    T: ReadableTable<&'static [u8], &'static [u8]>,
{
    if let Some(registry) = SAGA_COORDINATORS.get() {
        let guard = registry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (weak, coord) in guard.iter() {
            if weak.strong_count() == 0 {
                continue;
            }
            if let Ok(state_guard) = coord.state.lock()
                && let Some(ref mem) = state_guard.cached_state
                && mem.sagas_by_id.values().any(|saga| {
                    saga.contract_bundle_hash() == bundle_hash
                        && !saga.lifecycle_status().is_terminal()
                })
            {
                return Ok(true);
            }
        }
    }
    for entry in table.iter().map_err(precommit_storage_error)? {
        let (key, value) = entry.map_err(precommit_storage_error)?;
        if let Some(saga) = decode_saga_row_for_format(key.value(), value.value(), format)?
            && saga.contract_bundle_hash() == bundle_hash
            && !saga.lifecycle_status().is_terminal()
        {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(crate) fn has_non_terminal_saga_before_version<T>(
    table: &T,
    format: SagaRowFormatV1,
    database_id: DatabaseId,
    lineage: &ContractLineage,
    floor_version: ContractVersion,
) -> Result<bool, StorageError>
where
    T: ReadableTable<&'static [u8], &'static [u8]>,
{
    if let Some(registry) = SAGA_COORDINATORS.get() {
        let guard = registry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (weak, coord) in guard.iter() {
            if weak.strong_count() == 0 {
                continue;
            }
            if let Ok(state_guard) = coord.state.lock()
                && let Some(ref mem) = state_guard.cached_state
                && mem.sagas_by_id.values().any(|saga| {
                    saga.database_id() == database_id
                        && saga.contract_lineage() == lineage
                        && saga.contract_version() < floor_version
                        && !saga.lifecycle_status().is_terminal()
                })
            {
                return Ok(true);
            }
        }
    }
    for entry in table.iter().map_err(precommit_storage_error)? {
        let (key, value) = entry.map_err(precommit_storage_error)?;
        if let Some(saga) = decode_saga_row_for_format(key.value(), value.value(), format)?
            && saga.database_id() == database_id
            && saga.contract_lineage() == lineage
            && saga.contract_version() < floor_version
            && !saga.lifecycle_status().is_terminal()
        {
            return Ok(true);
        }
    }
    Ok(false)
}

const SAGA_WAL_MAGIC: [u8; 8] = *b"RDBSAGA1";
const SAGA_WAL_HEADER_BYTES: usize = 8 + 4 + 32;
const MAX_SAGA_WAL_FRAME_PAYLOAD_BYTES: usize = 1024 * 1024;

pub(crate) fn saga_wal_path(database_path: &Path) -> PathBuf {
    let mut path = database_path.as_os_str().to_os_string();
    path.push(".sagalog");
    PathBuf::from(path)
}

/// A `.sagalog` at `wal_path` beside a catalog V3 store is the typed format
/// refusal (`ADR-0381` decision 11, `ADR-0399`).
fn refuse_saga_log(wal_path: &Path) -> Result<(), StorageError> {
    match std::fs::symlink_metadata(wal_path) {
        Ok(_) => Err(saga_decode_error(
            SagaInstanceErrorV1::LegacyFormatUnsupported,
        )),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(_) => Err(storage_error(StorageErrorKind::Unavailable)),
    }
}

struct SagaMemoryState {
    sagas_by_id: BTreeMap<SagaId, StoredSagaInstanceV2>,
    index: SagaIndexState,
}

impl SagaMemoryState {
    fn empty() -> Self {
        Self {
            sagas_by_id: BTreeMap::new(),
            index: SagaIndexState::empty(),
        }
    }

    fn upsert(&mut self, instance: StoredSagaInstanceV2) {
        self.index.upsert(&instance);
        self.sagas_by_id.insert(instance.saga_id(), instance);
    }
}

fn build_saga_memory_state(
    read: &RedbReadAccess,
    database_path: &Path,
    format: SagaRowFormatV1,
) -> Result<SagaMemoryState, StorageError> {
    let mut state = SagaMemoryState::empty();
    let mut start = Vec::new();
    loop {
        // Campaign records share this physical table, so use a small page to
        // bound scratch even when neighboring records have large envelopes.
        let rows = read.read_range_to(SAGA_TABLE, &start, None, 8)?;
        let Some((last, _)) = rows.last() else { break };
        start = last.to_vec();
        start.push(0);
        for (key, value) in rows {
            if let Some(saga) = decode_saga_row_for_format(&key, &value, format)? {
                state.upsert(saga);
            }
        }
    }
    let wal_path = saga_wal_path(database_path);
    // No release writes a `.sagalog`; the offline conversion folds and deletes
    // any it finds. On a catalog V3 store one is the typed format refusal
    // naming that conversion (`ADR-0381` decision 11).
    if format == SagaRowFormatV1::V2 {
        return refuse_saga_log(&wal_path).map(|()| state);
    }
    visit_legacy_saga_log(database_path, |saga| {
        if saga.row_format() != format {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        if state
            .sagas_by_id
            .get(&saga.saga_id())
            .is_none_or(|current| current.revision() < saga.revision())
        {
            state.upsert(saga);
        }
        Ok(())
    })?;
    Ok(state)
}

/// Visits every saga frame of the `.sagalog` beside `database_path`, in log
/// order, or none when there is none. The file is read one frame at a time,
/// so at most one frame payload (`MAX_SAGA_WAL_FRAME_PAYLOAD_BYTES`) is held.
/// No release writes the log; a catalog V2 store folds it over its rows, and
/// the offline conversion folds it and deletes it (`ADR-0381` decision 11).
pub(crate) fn visit_legacy_saga_log(
    database_path: &Path,
    mut visit: impl FnMut(StoredSagaInstanceV2) -> Result<(), StorageError>,
) -> Result<(), StorageError> {
    use std::io::Read as _;
    let file = match std::fs::File::open(saga_wal_path(database_path)) {
        Ok(file) => file,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(_) => return Err(storage_error(StorageErrorKind::Unavailable)),
    };
    let mut reader = std::io::BufReader::new(file);
    // Fills `buffer`, or reports a torn trailing write at EOF after an
    // unclean crash, which ends the log.
    let mut fill = |buffer: &mut [u8]| -> Result<bool, StorageError> {
        let mut filled = 0;
        while filled < buffer.len() {
            match reader.read(&mut buffer[filled..]) {
                Ok(0) => return Ok(false),
                Ok(read) => filled += read,
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
                Err(_) => return Err(storage_error(StorageErrorKind::Unavailable)),
            }
        }
        Ok(true)
    };
    let mut header = [0u8; SAGA_WAL_HEADER_BYTES];
    let mut payload = Vec::new();
    while fill(&mut header)? {
        if header[..8] != SAGA_WAL_MAGIC {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        let len = u32::from_le_bytes([header[8], header[9], header[10], header[11]]) as usize;
        if len > MAX_SAGA_WAL_FRAME_PAYLOAD_BYTES {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        payload.clear();
        payload.resize(len, 0);
        if !fill(&mut payload)? {
            break;
        }
        let actual_hash = hash(HashDomain::CanonicalValue, &payload);
        if actual_hash.as_bytes() != &header[12..SAGA_WAL_HEADER_BYTES] {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        let campaign = decode_application_installation_campaign_v1(&payload)?
            .into_parts()
            .0;
        let Some(saga) = decode_saga_row_if_present(campaign.campaign_id().as_bytes(), &payload)?
        else {
            return Err(storage_error(StorageErrorKind::CorruptData));
        };
        visit(saga)?;
    }
    Ok(())
}

enum SagaWriteRequest {
    Admit {
        instance: Box<StoredSagaInstanceV2>,
        saga_id_field: FieldId,
    },
    Cas {
        expected: SagaCompareExpectedV1,
        next: Box<StoredSagaInstanceV2>,
    },
    ClaimDue {
        owner_id: [u8; 16],
        now: Timestamp,
        lease_expires_at: Timestamp,
        max_claims: usize,
        cursor_partition_hash: u64,
    },
    /// ADR-0378: drop the pending forward step unless a terminal admission
    /// exists under its identity in this same transaction.
    DropPendingIfNoTerminal {
        expected_revision: SagaRevision,
        next: Box<StoredSagaInstanceV2>,
        candidates: Box<IdempotencyLookupCandidatesV1>,
    },
}

enum SagaWriteResponse {
    Admit(Result<SagaAdmissionStorageOutcomeV1, StorageError>),
    Cas(Result<SagaCasOutcomeV1, StorageError>),
    ClaimDue(Result<Vec<StoredSagaInstanceV2>, StorageError>),
    DropPending(Result<SagaDropPendingOutcomeV1, StorageError>),
}

struct SagaBatchItem {
    request: SagaWriteRequest,
    response: Mutex<Option<SagaWriteResponse>>,
}

impl SagaBatchItem {
    fn new(request: SagaWriteRequest) -> Self {
        Self {
            request,
            response: Mutex::new(None),
        }
    }

    fn set_response(&self, resp: SagaWriteResponse) {
        if let Ok(mut guard) = self.response.lock() {
            *guard = Some(resp);
        }
    }

    fn is_ready(&self) -> bool {
        self.response.lock().is_ok_and(|guard| guard.is_some())
    }

    fn take_response(&self) -> SagaWriteResponse {
        self.response
            .lock()
            .ok()
            .and_then(|mut guard| guard.take())
            .unwrap_or_else(|| {
                SagaWriteResponse::Admit(Err(storage_error(StorageErrorKind::Unavailable)))
            })
    }
}

struct SagaCoordinatorState {
    writer_active: bool,
    pending: Vec<Arc<SagaBatchItem>>,
    cached_state: Option<SagaMemoryState>,
}

struct SagaStoreCoordinator {
    state: Mutex<SagaCoordinatorState>,
    done_cv: Condvar,
    /// The store's saga row layout, read once from its declared catalog. A
    /// running store's catalog never changes (`ADR-0384` decision 1).
    row_format: OnceLock<SagaRowFormatV1>,
}

impl SagaStoreCoordinator {
    fn new() -> Self {
        Self {
            row_format: OnceLock::new(),
            state: Mutex::new(SagaCoordinatorState {
                writer_active: false,
                pending: Vec::new(),
                cached_state: None,
            }),
            done_cv: Condvar::new(),
        }
    }
}

type SagaCoordinatorEntry = (Weak<crate::store::SharedRedb>, Arc<SagaStoreCoordinator>);

static SAGA_COORDINATORS: OnceLock<Mutex<Vec<SagaCoordinatorEntry>>> = OnceLock::new();

pub(crate) fn invalidate_all_saga_coordinators() {
    if let Some(registry) = SAGA_COORDINATORS.get() {
        let guard = registry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (weak, coord) in guard.iter() {
            if weak.strong_count() == 0 {
                continue;
            }
            if let Ok(mut state_guard) = coord.state.lock() {
                state_guard.cached_state = None;
            }
        }
    }
}

fn coordinator_for(shared: &Arc<crate::store::SharedRedb>) -> Arc<SagaStoreCoordinator> {
    let registry = SAGA_COORDINATORS.get_or_init(|| Mutex::new(Vec::new()));
    let mut guard = registry
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    guard.retain(|(weak, _)| weak.strong_count() > 0);
    // Matched by address, never by upgrading: an upgrade here could become
    // another store's last owner and run its close on this thread, after its
    // owner's drop had returned. A live Weak keeps its allocation, so no
    // other store can share the address.
    for (weak, coord) in guard.iter() {
        if std::ptr::eq(weak.as_ptr(), Arc::as_ptr(shared)) {
            return Arc::clone(coord);
        }
    }
    let coord = Arc::new(SagaStoreCoordinator::new());
    guard.push((Arc::downgrade(shared), Arc::clone(&coord)));
    coord
}

/// The saga row layout of one open store, read once from its declared
/// catalog: a running store's catalog never changes (`ADR-0384` decision 1).
pub(crate) fn saga_row_format_for_shared(
    shared: &Arc<crate::store::SharedRedb>,
) -> Result<SagaRowFormatV1, StorageError> {
    let coord = coordinator_for(shared);
    if let Some(format) = coord.row_format.get() {
        return Ok(*format);
    }
    let read = shared
        .database
        .begin_read()
        .map_err(crate::error::transaction_error)?;
    let meta = read
        .open_table(crate::layout::META)
        .map_err(crate::error::table_error)?;
    let format = saga_row_format_from_meta(&meta)?;
    Ok(*coord.row_format.get_or_init(|| format))
}

impl RedbOperationalPorts {
    fn saga_coordinator(&self) -> Arc<SagaStoreCoordinator> {
        coordinator_for(&self.shared)
    }

    pub(crate) fn has_saga_id_bytes(&self, raw_id: &[u8; 16]) -> Result<bool, StorageError> {
        let Ok(saga_id) = SagaId::from_bytes(*raw_id) else {
            return Ok(false);
        };
        Ok(self.read_saga(saga_id)?.is_some())
    }

    fn load_saga_memory_state(&self) -> Result<SagaMemoryState, StorageError> {
        let format = self.saga_row_format()?;
        build_saga_memory_state(&self.begin_composite_read()?, self.database_path(), format)
    }

    /// Refuses, at start-up, a catalog V3 store with a `.sagalog` beside it,
    /// with the typed format error naming the offline conversion (`ADR-0381`
    /// decision 11), before any saga is read. A catalog V2 store reads its log.
    pub fn refuse_legacy_saga_log(&self) -> Result<(), StorageError> {
        if self.saga_row_format()? != SagaRowFormatV1::V2 {
            return Ok(());
        }
        refuse_saga_log(&saga_wal_path(self.database_path()))
    }

    /// The saga row layout this store holds, from its declared catalog.
    pub(crate) fn saga_row_format(&self) -> Result<SagaRowFormatV1, StorageError> {
        saga_row_format_for_shared(&self.shared)
    }

    fn submit_saga_write(&self, request: SagaWriteRequest) -> SagaWriteResponse {
        let coord = self.saga_coordinator();
        let item = Arc::new(SagaBatchItem::new(request));
        let mut guard = coord
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.pending.push(Arc::clone(&item));

        if guard.writer_active {
            while !item.is_ready() {
                guard = coord
                    .done_cv
                    .wait(guard)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
            }
            return item.take_response();
        }

        guard.writer_active = true;
        while !guard.pending.is_empty() {
            let batch_size = guard.pending.len().min(MAX_GROUPED_WRITE_TRANSITIONS);
            let mut batch = guard.pending.drain(..batch_size).collect();
            drop(guard);

            let restored_state = self.execute_saga_write_batch(&coord, &mut batch);

            guard = coord
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.cached_state.is_none() {
                guard.cached_state = restored_state;
            }
            coord.done_cv.notify_all();
        }
        guard.writer_active = false;
        coord.done_cv.notify_all();
        drop(guard);
        item.take_response()
    }

    fn execute_saga_write_batch(
        &self,
        coord: &SagaStoreCoordinator,
        batch: &mut Vec<Arc<SagaBatchItem>>,
    ) -> Option<SagaMemoryState> {
        match self.execute_saga_write_batch_inner(coord, batch) {
            Ok(mem_state) => Some(mem_state),
            Err(err) => {
                Self::fail_batch(batch, &err);
                None
            }
        }
    }

    fn execute_saga_write_batch_inner(
        &self,
        coord: &SagaStoreCoordinator,
        batch: &mut Vec<Arc<SagaBatchItem>>,
    ) -> Result<SagaMemoryState, StorageError> {
        let journaled = self.standard_writer_journal_enabled();
        let access = if journaled {
            self.begin_deferred_service_audit_write()?
        } else {
            self.begin_attributed_write(ChangelogAttributionV3::ApplicationInstallationCampaign)?
        };

        let cached_state = {
            let mut guard = coord
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let queued = guard
                .pending
                .len()
                .min(MAX_GROUPED_WRITE_TRANSITIONS - batch.len());
            batch.extend(guard.pending.drain(..queued));
            // Keep the committed index available while waiting to acquire the
            // native mutation gate. The writer owns it only after admission.
            guard.cached_state.take()
        };

        let mut mem_state = match cached_state {
            Some(state) => state,
            None => self.load_saga_memory_state()?,
        };
        let format = self.saga_row_format()?;

        let mut mutation_count = 0;
        let mut staged_responses = Vec::with_capacity(batch.len());

        for item in batch.iter() {
            let outcome = match &item.request {
                SagaWriteRequest::Admit {
                    instance,
                    saga_id_field,
                } => Self::apply_admit_in_tx(
                    &access,
                    &mut mem_state,
                    &in_store_format(instance, format)?,
                    *saga_id_field,
                    format,
                    &mut mutation_count,
                )?
                .map(|outcome| SagaWriteResponse::Admit(Ok(outcome))),
                SagaWriteRequest::Cas { expected, next } => Self::apply_cas_in_tx(
                    &access,
                    &mut mem_state,
                    *expected,
                    &in_store_format(next, format)?,
                    format,
                    &mut mutation_count,
                )?
                .map(|outcome| SagaWriteResponse::Cas(Ok(outcome))),
                SagaWriteRequest::ClaimDue {
                    owner_id,
                    now,
                    lease_expires_at,
                    max_claims,
                    cursor_partition_hash,
                } => Self::apply_claim_due_in_tx(
                    &access,
                    &mut mem_state,
                    format,
                    *owner_id,
                    *now,
                    *lease_expires_at,
                    *max_claims,
                    *cursor_partition_hash,
                    &mut mutation_count,
                )?
                .map(|outcome| SagaWriteResponse::ClaimDue(Ok(outcome))),
                SagaWriteRequest::DropPendingIfNoTerminal {
                    expected_revision,
                    next,
                    candidates,
                } => Self::apply_drop_pending_in_tx(
                    &access,
                    &mut mem_state,
                    *expected_revision,
                    &in_store_format(next, format)?,
                    candidates,
                    format,
                    &mut mutation_count,
                )?
                .map(|outcome| SagaWriteResponse::DropPending(Ok(outcome))),
            };
            let Some(response) = outcome else { break };
            staged_responses.push(response);
        }
        if staged_responses.len() < batch.len() {
            // Leave room for the mandatory V3 allocator and preserve FIFO when a
            // complete request does not fit after already staged transitions.
            let mut remainder = batch.split_off(staged_responses.len());
            let mut guard = coord
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            remainder.append(&mut guard.pending);
            guard.pending = remainder;
        }

        if mutation_count == 0 {
            access.abort()?;
        } else if journaled {
            access.submit_saga_transitions(mutation_count)?;
        } else {
            access.commit_for(RedbTestOperation::ApplicationInstallationCampaign)?;
        }

        for (item, resp) in batch.iter().zip(staged_responses) {
            item.set_response(resp);
        }
        Ok(mem_state)
    }

    fn fail_batch(batch: &[Arc<SagaBatchItem>], err: &StorageError) {
        for item in batch {
            let cloned_err = storage_error(err.kind());
            match &item.request {
                SagaWriteRequest::Admit { .. } => {
                    item.set_response(SagaWriteResponse::Admit(Err(cloned_err)));
                }
                SagaWriteRequest::Cas { .. } => {
                    item.set_response(SagaWriteResponse::Cas(Err(cloned_err)));
                }
                SagaWriteRequest::ClaimDue { .. } => {
                    item.set_response(SagaWriteResponse::ClaimDue(Err(cloned_err)));
                }
                SagaWriteRequest::DropPendingIfNoTerminal { .. } => {
                    item.set_response(SagaWriteResponse::DropPending(Err(cloned_err)));
                }
            }
        }
    }

    fn apply_admit_in_tx(
        access: &RedbWriteAccess,
        mem_state: &mut SagaMemoryState,
        instance: &StoredSagaInstanceV2,
        saga_id_field: FieldId,
        format: SagaRowFormatV1,
        mutation_count: &mut usize,
    ) -> Result<Option<SagaAdmissionStorageOutcomeV1>, StorageError> {
        let admission_key = SagaAdmissionIndexKey::from_instance(instance);
        let indexed = mem_state
            .index
            .by_admission_key
            .get(&admission_key)
            .copied();
        let existing_id = indexed.unwrap_or_else(|| instance.saga_id());
        let existing_instance = match mem_state.sagas_by_id.get(&existing_id) {
            Some(cached) => Some(cached.clone()),
            None => Self::read_saga_in_write(access, existing_id, format)?,
        };
        if let Some(existing) = existing_instance {
            if indexed.is_none() {
                return Ok(Some(SagaAdmissionStorageOutcomeV1::ConflictingInstanceId));
            }
            if SagaAdmissionIndexKey::from_instance(&existing) != admission_key {
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
            if existing.starter_lineage_id() != instance.starter_lineage_id() {
                return Ok(Some(
                    SagaAdmissionStorageOutcomeV1::KeyHeldByAnotherCapability,
                ));
            }
            if existing.saga_plan_hash() == instance.saga_plan_hash()
                && saga_inputs_match_for_idempotent_replay(&existing, instance, saga_id_field)
            {
                return Ok(Some(SagaAdmissionStorageOutcomeV1::Replayed(Box::new(
                    existing,
                ))));
            }
            return Ok(Some(
                SagaAdmissionStorageOutcomeV1::ConflictingIdempotencyKey,
            ));
        }
        if indexed.is_some() {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }

        Ok(
            Self::stage_saga(access, mem_state, instance, mutation_count)?
                .then(|| SagaAdmissionStorageOutcomeV1::Admitted(Box::new(instance.clone()))),
        )
    }

    fn apply_cas_in_tx(
        access: &RedbWriteAccess,
        mem_state: &mut SagaMemoryState,
        expected: SagaCompareExpectedV1,
        next: &StoredSagaInstanceV2,
        format: SagaRowFormatV1,
        mutation_count: &mut usize,
    ) -> Result<Option<SagaCasOutcomeV1>, StorageError> {
        let saga_id = next.saga_id();
        let current = if let Some(cached) = mem_state.sagas_by_id.get(&saga_id).cloned() {
            Some(cached)
        } else {
            Self::read_saga_in_write(access, saga_id, format)?
        };
        let Some(current) = current else {
            return Ok(Some(SagaCasOutcomeV1::Conflict(None)));
        };
        let fencing_matches = expected
            .fencing_token()
            .is_none_or(|token| current.fencing_token() == token);
        if current.revision() != expected.revision()
            || !fencing_matches
            || next.fencing_token() < current.fencing_token()
            || !current.has_same_admission_identity(next)
            || current.saga_plan_hash() != next.saga_plan_hash()
        {
            return Ok(Some(SagaCasOutcomeV1::Conflict(Some(Box::new(current)))));
        }

        Ok(Self::stage_saga(access, mem_state, next, mutation_count)?
            .then(|| SagaCasOutcomeV1::Applied(Box::new(next.clone()))))
    }

    /// The atomic drop of `ADR-0378` decision 5.
    ///
    /// The admission state is read through this batch's own write access, so
    /// it includes every command batch ordered before it, applied or merely
    /// sealed and not yet acknowledged durable. A legacy `Pending` admission
    /// does not block the drop: its attempt must still pass the saga step
    /// fence, which the replacement written here supersedes.
    fn apply_drop_pending_in_tx(
        access: &RedbWriteAccess,
        mem_state: &mut SagaMemoryState,
        expected_revision: SagaRevision,
        next: &StoredSagaInstanceV2,
        candidates: &IdempotencyLookupCandidatesV1,
        format: SagaRowFormatV1,
        mutation_count: &mut usize,
    ) -> Result<Option<SagaDropPendingOutcomeV1>, StorageError> {
        let saga_id = next.saga_id();
        let current = if let Some(cached) = mem_state.sagas_by_id.get(&saga_id).cloned() {
            Some(cached)
        } else {
            Self::read_saga_in_write(access, saga_id, format)?
        };
        let Some(current) = current else {
            return Ok(Some(SagaDropPendingOutcomeV1::Conflict(None)));
        };
        let droppable = current.revision() == expected_revision
            && next.revision() > current.revision()
            && next.fencing_token() > current.fencing_token()
            && current.lifecycle_status() == SagaLifecycleStatusV1::BlockedAuthority
            && current.has_same_admission_identity(next)
            && current.saga_plan_hash() == next.saga_plan_hash()
            && current.pending_invocation().is_some_and(|pending| {
                let scope = &candidates.as_slice()[0];
                pending.direction() == riffdb_types::SagaStepDirectionV1::Forward
                    && scope.database_id() == current.database_id()
                    && scope.environment() == current.environment()
                    && scope.tenant_scope() == pending.tenant_scope()
                    && scope.principal_id() == pending.delegated_actor_id()
                    && scope.contract_lineage() == pending.contract_lineage()
                    && scope.command_id() == pending.command_id()
            });
        if !droppable {
            return Ok(Some(SagaDropPendingOutcomeV1::Conflict(Some(Box::new(
                current,
            )))));
        }
        if crate::application::matching_admissions(access, candidates)?
            .iter()
            .any(|state| {
                matches!(
                    state,
                    riffdb_storage_api::StoredAdmissionStateV1::StoredOutcome(_)
                        | riffdb_storage_api::StoredAdmissionStateV1::ExecutionFailed(_)
                )
            })
        {
            return Ok(Some(SagaDropPendingOutcomeV1::TerminalOutcomeExists));
        }
        Ok(Self::stage_saga(access, mem_state, next, mutation_count)?
            .then(|| SagaDropPendingOutcomeV1::Dropped(Box::new(next.clone()))))
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_claim_due_in_tx(
        access: &RedbWriteAccess,
        mem_state: &mut SagaMemoryState,
        format: SagaRowFormatV1,
        owner_id: [u8; 16],
        now: Timestamp,
        lease_expires_at: Timestamp,
        max_claims: usize,
        cursor_partition_hash: u64,
        mutation_count: &mut usize,
    ) -> Result<Option<Vec<StoredSagaInstanceV2>>, StorageError> {
        let claim_budget = max_claims.min(MAX_GROUPED_WRITE_TRANSITIONS - *mutation_count);
        if claim_budget == 0 {
            return Ok(None);
        }
        let candidate_ids =
            mem_state
                .index
                .select_due_candidate_ids(now, claim_budget, cursor_partition_hash);
        let mut claimed = Vec::with_capacity(candidate_ids.len());
        for saga_id in candidate_ids {
            let current = if let Some(cached) = mem_state.sagas_by_id.get(&saga_id).cloned() {
                Some(cached)
            } else {
                Self::read_saga_in_write(access, saga_id, format)?
            };
            let Some(current) = current else {
                continue;
            };
            if !current
                .lifecycle_status()
                .is_auto_claimable(current.retry_count())
                || current.next_wakeup_at() > now
                || current
                    .lease()
                    .is_some_and(|lease| lease.expires_at() > now)
            {
                continue;
            }
            let updated =
                Self::build_claimed_saga_instance(&current, owner_id, now, lease_expires_at)?;
            if !Self::stage_saga(access, mem_state, &updated, mutation_count)? {
                return Ok((!claimed.is_empty()).then_some(claimed));
            }
            claimed.push(updated);
        }
        Ok(Some(claimed))
    }

    fn read_saga_in_write(
        access: &RedbWriteAccess,
        id: SagaId,
        format: SagaRowFormatV1,
    ) -> Result<Option<StoredSagaInstanceV2>, StorageError> {
        access
            .read_command_value(SAGA_TABLE, id.as_bytes())?
            .map(|value| decode_saga_row_for_format(id.as_bytes(), &value, format))
            .transpose()
            .map(Option::flatten)
    }

    fn stage_saga(
        access: &RedbWriteAccess,
        mem_state: &mut SagaMemoryState,
        instance: &StoredSagaInstanceV2,
        mutation_count: &mut usize,
    ) -> Result<bool, StorageError> {
        if *mutation_count == MAX_GROUPED_WRITE_TRANSITIONS {
            return Ok(false);
        }
        let saga_id = instance.saga_id();
        let key = saga_id.as_bytes();
        let envelope = encode_saga_envelope(instance)?;
        let encoded = encode_application_installation_campaign_v1(&envelope)?;
        if !access.saga_put_fits(key, encoded.as_bytes())? {
            if *mutation_count == 0 {
                return Err(storage_error(StorageErrorKind::LimitExceeded));
            }
            return Ok(false);
        }
        let prior = access.read_command_value(SAGA_TABLE, key)?;
        if let Some(prior) = prior.as_deref()
            && decode_saga_row_for_format(key, prior, instance.row_format())?.is_none()
        {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }

        access.put_proven_command_value(SAGA_TABLE, key.to_vec(), prior, encoded)?;
        mem_state.upsert(instance.clone());
        *mutation_count += 1;
        Ok(true)
    }

    fn build_claimed_saga_instance(
        current: &StoredSagaInstanceV2,
        owner_id: [u8; 16],
        now: Timestamp,
        lease_expires_at: Timestamp,
    ) -> Result<StoredSagaInstanceV2, StorageError> {
        let next_revision = current
            .revision()
            .checked_next()
            .ok_or_else(|| storage_error(StorageErrorKind::SequenceExhausted))?;
        let next_fencing = current
            .fencing_token()
            .checked_next()
            .ok_or_else(|| storage_error(StorageErrorKind::SequenceExhausted))?;
        let next_status = match current.lifecycle_status() {
            SagaLifecycleStatusV1::BlockedRetryable => {
                if current
                    .pending_invocation()
                    .is_some_and(|p| p.direction() == riffdb_types::SagaStepDirectionV1::Compensate)
                    || current.cancel_requested()
                {
                    SagaLifecycleStatusV1::Compensating
                } else {
                    SagaLifecycleStatusV1::RunningForward
                }
            }
            other => other,
        };
        let lease = SagaLeaseStateV1::new(owner_id, next_fencing, lease_expires_at);
        let mut parts = current.to_parts();
        parts.revision = next_revision;
        parts.fencing_token = next_fencing;
        parts.lifecycle_status = next_status;
        parts.lease = Some(lease);
        parts.updated_at = now;
        parts
            .build()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))
    }

    fn has_due_saga_candidate(&self, now: Timestamp) -> Result<bool, StorageError> {
        let coord = self.saga_coordinator();
        {
            let guard = coord
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(ref mem) = guard.cached_state {
                return Ok(mem.index.has_due_candidate(now));
            }
        }
        let built = self.load_saga_memory_state()?;
        let has_due = built.index.has_due_candidate(now);
        let mut guard = coord
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.cached_state.is_none() && !guard.writer_active {
            guard.cached_state = Some(built);
        }
        Ok(has_due)
    }

    /// Returns whether any active saga is in a claimable lifecycle state
    /// (`RunningForward`, `Compensating`, or `BlockedRetryable`), including
    /// instances waiting for a future retry deadline or lease expiration.
    pub fn has_claimable_saga(&self) -> Result<bool, StorageError> {
        let coord = self.saga_coordinator();
        {
            let guard = coord
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(ref mem) = guard.cached_state {
                return Ok(mem.index.has_claimable_saga());
            }
        }
        let built = self.load_saga_memory_state()?;
        let has_claimable = built.index.has_claimable_saga();
        let mut guard = coord
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.cached_state.is_none() && !guard.writer_active {
            guard.cached_state = Some(built);
        }
        Ok(has_claimable)
    }

    /// Returns the earliest timestamp at which any active claimable saga is
    /// eligible to be claimed (taking into account both `next_wakeup_at` and
    /// any active `lease.expires_at`).
    pub fn next_saga_wakeup_at(&self) -> Result<Option<Timestamp>, StorageError> {
        let coord = self.saga_coordinator();
        {
            let guard = coord
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(ref mem) = guard.cached_state {
                return Ok(mem.index.next_claimable_wakeup_at());
            }
        }
        let built = self.load_saga_memory_state()?;
        let next_wakeup = built.index.next_claimable_wakeup_at();
        let mut guard = coord
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.cached_state.is_none() && !guard.writer_active {
            guard.cached_state = Some(built);
        }
        Ok(next_wakeup)
    }
}

/// Reads the saga instance as one command batch's write transaction sees it
/// (`ADR-0378`): the same point read the saga writer itself issues.
pub(crate) fn read_saga_in_write_access(
    access: &RedbWriteAccess,
    id: SagaId,
    format: SagaRowFormatV1,
) -> Result<Option<StoredSagaInstanceV2>, StorageError> {
    RedbOperationalPorts::read_saga_in_write(access, id, format)
}

/// Returns `row` in the store's layout. A row the service built from a row
/// the store returned already carries it; a freshly admitted row is stamped
/// with it. A row that cannot be held in the store's layout (a pin, stuck
/// reason or abandon record for a V1 store, an unpinned ledger entry for a V2
/// store) is an invariant violation, never silently reduced.
fn in_store_format(
    row: &StoredSagaInstanceV2,
    format: SagaRowFormatV1,
) -> Result<StoredSagaInstanceV2, StorageError> {
    if row.row_format() == format {
        return Ok(row.clone());
    }
    row.clone()
        .with_row_format(format)
        .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))
}

#[cfg(feature = "test-fixtures")]
impl RedbOperationalPorts {
    /// Fixture-only observation of the single mutation gate, for proofs that a
    /// lease is held across a span of storage calls. Normal builds omit it.
    #[doc(hidden)]
    pub fn mutation_gate_is_held_for_test(&self) -> Result<bool, StorageError> {
        self.shared.mutation_gate.is_busy()
    }

    /// Fixture-only writer fault: before this store's first saga access, makes
    /// its saga writer encode V1 rows, the rows and journal frames a catalog
    /// V2 binary writes, whatever catalog the store declares. Proofs use it to
    /// put an old-format row or frame on a catalog V3 store. Returns `false`
    /// when the saga layout was already resolved. Normal builds omit it.
    #[doc(hidden)]
    pub fn write_legacy_saga_rows_for_test(&self) -> bool {
        self.saga_coordinator()
            .row_format
            .set(SagaRowFormatV1::V1)
            .is_ok()
    }
}

fn saga_inputs_match_for_idempotent_replay(
    existing: &StoredSagaInstanceV2,
    candidate: &StoredSagaInstanceV2,
    saga_id_field: FieldId,
) -> bool {
    let (
        Ok(riffdb_types::CanonicalValue::Record(existing_rec)),
        Ok(riffdb_types::CanonicalValue::Record(candidate_rec)),
    ) = (
        riffdb_types::decode_canonical_value(existing.saga_input_bytes()),
        riffdb_types::decode_canonical_value(candidate.saga_input_bytes()),
    )
    else {
        return false;
    };
    if existing_rec.fields().len() != candidate_rec.fields().len() {
        return false;
    }
    let existing_uuid = riffdb_types::CanonicalValue::Uuid(existing.saga_id().into_bytes());
    let candidate_uuid = riffdb_types::CanonicalValue::Uuid(candidate.saga_id().into_bytes());
    let mut saw_saga_id = false;
    let matches = existing_rec
        .fields()
        .iter()
        .zip(candidate_rec.fields().iter())
        .all(
            |((existing_field, existing_value), (candidate_field, candidate_value))| {
                if existing_field != candidate_field {
                    return false;
                }
                if *existing_field == saga_id_field {
                    saw_saga_id = true;
                    *existing_value == existing_uuid && *candidate_value == candidate_uuid
                } else {
                    existing_value == candidate_value
                }
            },
        );
    matches && saw_saga_id
}

impl SagaCoordinationRepository for RedbOperationalPorts {
    fn read_command_commit_capability(
        &self,
        request_id: riffdb_types::RequestId,
    ) -> Result<Option<(riffdb_types::CapabilityId, std::num::NonZeroU64)>, StorageError> {
        self.command_commit_capability(request_id)
    }

    fn admit_or_get_saga(
        &self,
        instance: &StoredSagaInstanceV2,
        saga_id_field: FieldId,
    ) -> Result<SagaAdmissionStorageOutcomeV1, StorageError> {
        if instance.revision() != riffdb_types::SagaRevision::first()
            || instance.fencing_token() != riffdb_types::SagaFencingToken::first()
        {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        match self.submit_saga_write(SagaWriteRequest::Admit {
            instance: Box::new(instance.clone()),
            saga_id_field,
        }) {
            SagaWriteResponse::Admit(res) => res,
            SagaWriteResponse::Cas(_)
            | SagaWriteResponse::ClaimDue(_)
            | SagaWriteResponse::DropPending(_) => {
                Err(storage_error(StorageErrorKind::InvariantViolation))
            }
        }
    }

    fn read_saga(&self, saga_id: SagaId) -> Result<Option<StoredSagaInstanceV2>, StorageError> {
        let coord = self.saga_coordinator();
        {
            let guard = coord
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(ref mem) = guard.cached_state {
                return Ok(mem.sagas_by_id.get(&saga_id).cloned());
            }
        }
        let built = self.load_saga_memory_state()?;
        let found = built.sagas_by_id.get(&saga_id).cloned();
        let mut guard = coord
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.cached_state.is_none() && !guard.writer_active {
            guard.cached_state = Some(built);
        }
        Ok(found)
    }

    fn compare_and_swap_saga(
        &self,
        expected: SagaCompareExpectedV1,
        next: &StoredSagaInstanceV2,
    ) -> Result<SagaCasOutcomeV1, StorageError> {
        if next.revision() <= expected.revision() {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        match self.submit_saga_write(SagaWriteRequest::Cas {
            expected,
            next: Box::new(next.clone()),
        }) {
            SagaWriteResponse::Cas(res) => res,
            SagaWriteResponse::Admit(_)
            | SagaWriteResponse::ClaimDue(_)
            | SagaWriteResponse::DropPending(_) => {
                Err(storage_error(StorageErrorKind::InvariantViolation))
            }
        }
    }

    fn drop_pending_saga_step_if_no_terminal(
        &self,
        expected_revision: SagaRevision,
        next: &StoredSagaInstanceV2,
        candidates: &IdempotencyLookupCandidatesV1,
    ) -> Result<SagaDropPendingOutcomeV1, StorageError> {
        // The replacement must be the dropped successor and nothing else: no
        // pending step, a later revision, and a fencing token that supersedes
        // every attempt submitted under the dropped invocation.
        if next.revision() <= expected_revision
            || next.pending_invocation().is_some()
            || !matches!(
                next.lifecycle_status(),
                SagaLifecycleStatusV1::Compensating | SagaLifecycleStatusV1::AbortedClean
            )
        {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        match self.submit_saga_write(SagaWriteRequest::DropPendingIfNoTerminal {
            expected_revision,
            next: Box::new(next.clone()),
            candidates: Box::new(candidates.clone()),
        }) {
            SagaWriteResponse::DropPending(res) => res,
            SagaWriteResponse::Admit(_)
            | SagaWriteResponse::Cas(_)
            | SagaWriteResponse::ClaimDue(_) => {
                Err(storage_error(StorageErrorKind::InvariantViolation))
            }
        }
    }

    fn claim_due_sagas(
        &self,
        owner_id: [u8; 16],
        now: Timestamp,
        lease_expires_at: Timestamp,
        max_claims: usize,
        cursor_partition_hash: u64,
    ) -> Result<Vec<StoredSagaInstanceV2>, StorageError> {
        if max_claims == 0 {
            return Ok(Vec::new());
        }
        if !self.has_due_saga_candidate(now)? {
            return Ok(Vec::new());
        }
        match self.submit_saga_write(SagaWriteRequest::ClaimDue {
            owner_id,
            now,
            lease_expires_at,
            max_claims,
            cursor_partition_hash,
        }) {
            SagaWriteResponse::ClaimDue(res) => res,
            SagaWriteResponse::Admit(_)
            | SagaWriteResponse::Cas(_)
            | SagaWriteResponse::DropPending(_) => {
                Err(storage_error(StorageErrorKind::InvariantViolation))
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::num::NonZeroU64;
    use std::path::PathBuf;
    use std::sync::Arc;

    use riffdb_storage_api::{
        ApplicationInstallationCampaignRepository, ApplicationInstallationCampaignWriteResultV1,
        SagaAdmissionStorageOutcomeV1, SagaCasOutcomeV1, SagaCompareExpectedV1,
        SagaCoordinationRepository, StoredApplicationInstallationCampaignV1,
    };
    use riffdb_types::{
        ActorId, ActorKind, ApplicationInstallationCampaignId, ApplicationInstallationPlanHash,
        Audience, CanonicalRecord, CanonicalValue, CapabilityId, ContractBundleHash,
        ContractLineage, ContractVersion, DatabaseId, Environment, FieldId, IdempotencyKey,
        PlanHash, SagaFencingToken, SagaId, SagaLifecycleStatusV1, SagaRetainedAuthorityV1,
        SagaRevision, StoredSagaInstanceV2, TenantScope, Timestamp, encode_canonical_record,
        format_saga_delegated_actor_id,
    };

    use crate::store::{RedbDormantPorts, RedbStore};

    struct TestPath(
        PathBuf,
        #[expect(
            dead_code,
            reason = "RAII guard keeps scoped test directory alive until Drop"
        )]
        crate::test_path::ScopedDirectory,
    );

    impl TestPath {
        fn new() -> Self {
            let scope = crate::test_path::ScopedDirectory::new("saga-storage");
            Self(scope.join("db.redb"), scope)
        }
    }

    fn uuid(seed: u8) -> [u8; 16] {
        let mut bytes = [seed; 16];
        bytes[6] = 0x70 | (seed & 0x0f);
        bytes[8] = 0x80 | (seed & 0x3f);
        bytes
    }

    pub(crate) fn sample_saga(
        seed: u8,
        idempotency_key: &str,
        partition_hash: u64,
        input_bytes: Vec<u8>,
    ) -> StoredSagaInstanceV2 {
        let lineage = ContractLineage::new("OrderDesk").expect("lineage");
        let delegated = format_saga_delegated_actor_id(&lineage, "PlaceOrder", "CheckoutService")
            .expect("delegated");
        let now = Timestamp::new(1_700_000_000, 0).expect("ts");
        let authority = SagaRetainedAuthorityV1::new(
            CapabilityId::from_bytes(uuid(0x21)).expect("cap"),
            NonZeroU64::MIN,
            ActorId::new("user:alice").expect("actor"),
            ActorKind::Human,
            Audience::new("riffdb:OrderDesk").expect("audience"),
            TenantScope::Global,
            now,
        );
        let saga_id = SagaId::from_bytes(uuid(seed)).expect("saga_id");
        let saga_input = CanonicalRecord::new(vec![
            (
                FieldId::new(1).unwrap(),
                CanonicalValue::Uuid(saga_id.into_bytes()),
            ),
            (
                FieldId::new(2).unwrap(),
                CanonicalValue::bytes(input_bytes).unwrap(),
            ),
        ])
        .unwrap();
        let row = StoredSagaInstanceV2::new(
            saga_id,
            DatabaseId::from_bytes(uuid(1)).expect("db"),
            Environment::new("prod").expect("env"),
            TenantScope::Global,
            lineage,
            ContractVersion::new(1).expect("v1"),
            ContractBundleHash::from_bytes([0x11; 32]),
            PlanHash::from_bytes([0x22; 32]),
            "PlaceOrder",
            "CheckoutService",
            delegated,
            partition_hash,
            IdempotencyKey::new(idempotency_key).expect("idem"),
            authority,
            SagaRevision::first(),
            SagaFencingToken::first(),
            SagaLifecycleStatusV1::RunningForward,
            0,
            false,
            0,
            now,
            None,
            encode_canonical_record(&saga_input).unwrap(),
            None,
            Vec::new(),
            None,
            None,
            now,
            now,
        )
        .expect("saga");
        in_leg_format(row)
    }

    /// The row in the layout of the store under test: a catalog V3 store holds
    /// V2 rows (`ADR-0381` decision 1), so each committed step carries the pin
    /// of the saga's retained capability.
    fn in_leg_format(row: StoredSagaInstanceV2) -> StoredSagaInstanceV2 {
        let pin = riffdb_types::StepAuthorityPinV1::Pinned {
            capability_id: row.retained_authority().capability_id(),
            capability_revision: row.retained_authority().capability_revision(),
        };
        let mut parts = row.to_parts();
        parts.step_ledger = row
            .step_ledger()
            .iter()
            .map(|entry| entry.clone().with_authority_pin(pin))
            .collect();
        parts.row_format = riffdb_types::SagaRowFormatV1::V2;
        parts.build().expect("V2 row")
    }

    // req: WF-002
    #[test]
    fn each_store_keeps_one_coordinator_and_a_lookup_holds_no_store() {
        let open = |seed| {
            let path = TestPath::new();
            let mut store = RedbStore::open(&path.0).expect("open");
            store
                .initialize_database(DatabaseId::from_bytes(uuid(seed)).expect("database"))
                .expect("initialize");
            let ports = RedbDormantPorts {
                shared: store.shared,
            }
            .into_operational_after_catalog_validation()
            .expect("activate");
            (path, ports)
        };
        let (_first_path, first) = open(0x31);
        let (_second_path, second) = open(0x32);
        let first_coordinator = first.saga_coordinator();
        assert!(Arc::ptr_eq(&first_coordinator, &first.saga_coordinator()));
        assert!(!Arc::ptr_eq(&first_coordinator, &second.saga_coordinator()));
        // Looking up one store never takes a strong reference to another,
        // so the other's owner stays its last owner.
        let strong = Arc::strong_count(&second.shared);
        for _ in 0..64 {
            first.saga_coordinator();
        }
        assert_eq!(Arc::strong_count(&second.shared), strong);
        let second_store = Arc::downgrade(&second.shared);
        drop(second);
        assert_eq!(
            second_store.strong_count(),
            0,
            "the owner's drop closed the store"
        );
        assert!(Arc::ptr_eq(&first_coordinator, &first.saga_coordinator()));
    }

    // req: WF-002, WF-005, ID-001, ID-002
    #[test]
    fn saga_admit_fenced_cas_claim_and_domain_separation_round_trip() {
        let path = TestPath::new();
        let mut store = RedbStore::open(&path.0).expect("open");
        store
            .initialize_database(DatabaseId::from_bytes(uuid(1)).expect("database"))
            .expect("initialize");
        let mut ports = RedbDormantPorts {
            shared: store.shared,
        }
        .into_operational_after_catalog_validation()
        .expect("activate");

        let s1 = sample_saga(2, "order-1", 10, vec![1, 2, 3]);
        assert_eq!(
            ports
                .admit_or_get_saga(&s1, FieldId::new(1).unwrap())
                .expect("admit"),
            SagaAdmissionStorageOutcomeV1::Admitted(Box::new(s1.clone()))
        );

        // Idempotent replay with different SagaId but same caller_idempotency_key returns existing s1.
        let s1_retry = sample_saga(3, "order-1", 10, vec![1, 2, 3]);
        assert_eq!(
            ports
                .admit_or_get_saga(&s1_retry, FieldId::new(1).unwrap())
                .expect("replay"),
            SagaAdmissionStorageOutcomeV1::Replayed(Box::new(s1.clone()))
        );

        // Conflicting input bytes on the same caller_idempotency_key is detected.
        let s1_conflict = sample_saga(4, "order-1", 10, vec![9, 9, 9]);
        assert_eq!(
            ports
                .admit_or_get_saga(&s1_conflict, FieldId::new(1).unwrap())
                .expect("conflict"),
            SagaAdmissionStorageOutcomeV1::ConflictingIdempotencyKey
        );

        // Domain separation: ApplicationInstallationCampaignRepository does not see saga rows
        // and refuses overwriting a saga row.
        let campaign_id = ApplicationInstallationCampaignId::from_bytes(s1.saga_id().into_bytes())
            .expect("campaign id");
        assert_eq!(
            ports
                .read_application_installation_campaign(campaign_id)
                .expect("read campaign"),
            None
        );
        let colliding_campaign = StoredApplicationInstallationCampaignV1::new(
            campaign_id,
            ContractLineage::new("OrderDesk").expect("lineage"),
            ApplicationInstallationPlanHash::from_bytes([7; 32]),
            b"campaign-state".to_vec(),
        )
        .expect("campaign");
        assert_eq!(
            ports
                .compare_and_swap_application_installation_campaign(None, &colliding_campaign)
                .expect("refuse overwrite"),
            ApplicationInstallationCampaignWriteResultV1::CompareMismatch
        );

        // Claim due sagas in partition_hash order.
        let s2 = sample_saga(5, "order-2", 20, vec![4, 5, 6]);
        ports
            .admit_or_get_saga(&s2, FieldId::new(1).unwrap())
            .expect("admit s2");
        let now = Timestamp::new(1_700_000_005, 0).expect("now");
        let expires = Timestamp::new(1_700_000_035, 0).expect("expires");
        let claimed = ports
            .claim_due_sagas([0xAA; 16], now, expires, 1, 15)
            .expect("claim");
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].saga_id(), s2.saga_id());
        assert_eq!(claimed[0].revision().get(), 2);
        assert_eq!(claimed[0].fencing_token().get(), 2);

        // Stale fencing token CAS fails closed.
        let stale_expected =
            SagaCompareExpectedV1::fenced(claimed[0].revision(), SagaFencingToken::first());
        let mut next = claimed[0].clone();
        next = in_leg_format(
            StoredSagaInstanceV2::new(
                next.saga_id(),
                next.database_id(),
                next.environment().clone(),
                next.tenant_scope().clone(),
                next.contract_lineage().clone(),
                next.contract_version(),
                next.contract_bundle_hash(),
                next.saga_plan_hash(),
                next.saga_name().to_owned(),
                next.execution_role().to_owned(),
                next.delegated_actor_id().clone(),
                next.partition_hash(),
                next.caller_idempotency_key().clone(),
                next.retained_authority().clone(),
                next.revision().checked_next().expect("rev 3"),
                next.fencing_token(),
                SagaLifecycleStatusV1::RunningForward,
                0,
                false,
                0,
                now,
                next.lease().copied(),
                next.saga_input_bytes().to_vec(),
                None,
                Vec::new(),
                None,
                None,
                next.created_at(),
                now,
            )
            .expect("next"),
        );
        assert!(matches!(
            ports
                .compare_and_swap_saga(stale_expected, &next)
                .expect("stale cas"),
            SagaCasOutcomeV1::Conflict(Some(_))
        ));

        // Matching revision and fencing token succeeds.
        let valid_expected =
            SagaCompareExpectedV1::fenced(claimed[0].revision(), claimed[0].fencing_token());
        assert_eq!(
            ports
                .compare_and_swap_saga(valid_expected, &next)
                .expect("valid cas"),
            SagaCasOutcomeV1::Applied(Box::new(next))
        );
    }

    // req: WF-002, WF-005, WF-011, WF-012, WF-013, ID-001, ID-002, TXN-001
    #[test]
    fn active_and_terminal_sagas_round_trip_across_backup_restore_and_startup_validation() {
        use riffdb_types::{
            CommandId, CommittedSagaStepRecordV1, OutcomeId, PendingStepInvocationV1,
            SagaStepDirectionV1, SagaStepEffectDispositionV1, SagaTerminalOutcomeRecordV1,
        };

        let path = TestPath::new();
        let backup_scope = crate::test_path::ScopedDirectory::new("saga-storage-restored");
        let db_id = DatabaseId::from_bytes(uuid(1)).expect("database");
        let now = Timestamp::new(1_700_000_010, 0).expect("now");

        let (active_saga_id, terminal_saga_id, expected_active, expected_terminal) = {
            let mut store = RedbStore::open(&path.0).expect("open");
            store.initialize_database(db_id).expect("initialize");
            let ports = RedbDormantPorts {
                shared: store.shared,
            }
            .into_operational_after_catalog_validation()
            .expect("activate");

            let base_active = sample_saga(10, "backup-active-1", 101, vec![10, 20, 30]);
            ports
                .admit_or_get_saga(&base_active, FieldId::new(1).unwrap())
                .expect("admit active saga");
            let claimed = ports
                .claim_due_sagas(
                    [0xBB; 16],
                    now,
                    Timestamp::new(1_700_000_040, 0).unwrap(),
                    1,
                    15,
                )
                .expect("claim active");
            assert_eq!(claimed.len(), 1);

            let pending = PendingStepInvocationV1::new(
                0,
                SagaStepDirectionV1::Forward,
                CommandId::new(1).unwrap(),
                claimed[0].contract_lineage().clone(),
                claimed[0].contract_version(),
                claimed[0].contract_bundle_hash(),
                PlanHash::from_bytes([0x33; 32]),
                vec![0xAA, 0xBB],
                claimed[0].tenant_scope().clone(),
                claimed[0].delegated_actor_id().clone(),
                IdempotencyKey::new("saga-step:018f:0:forward").unwrap(),
            )
            .unwrap();
            let active_prepared = in_leg_format(
                StoredSagaInstanceV2::new(
                    claimed[0].saga_id(),
                    claimed[0].database_id(),
                    claimed[0].environment().clone(),
                    claimed[0].tenant_scope().clone(),
                    claimed[0].contract_lineage().clone(),
                    claimed[0].contract_version(),
                    claimed[0].contract_bundle_hash(),
                    claimed[0].saga_plan_hash(),
                    claimed[0].saga_name().to_owned(),
                    claimed[0].execution_role().to_owned(),
                    claimed[0].delegated_actor_id().clone(),
                    claimed[0].partition_hash(),
                    claimed[0].caller_idempotency_key().clone(),
                    claimed[0].retained_authority().clone(),
                    claimed[0].revision().checked_next().unwrap(),
                    claimed[0].fencing_token(),
                    SagaLifecycleStatusV1::RunningForward,
                    0,
                    false,
                    0,
                    now,
                    claimed[0].lease().copied(),
                    claimed[0].saga_input_bytes().to_vec(),
                    Some(pending),
                    Vec::new(),
                    None,
                    None,
                    claimed[0].created_at(),
                    now,
                )
                .unwrap(),
            );
            ports
                .compare_and_swap_saga(
                    SagaCompareExpectedV1::fenced(
                        claimed[0].revision(),
                        claimed[0].fencing_token(),
                    ),
                    &active_prepared,
                )
                .expect("prepare active step");

            let base_terminal = sample_saga(11, "backup-terminal-1", 202, vec![40, 50, 60]);
            ports
                .admit_or_get_saga(&base_terminal, FieldId::new(1).unwrap())
                .expect("admit terminal saga");
            let committed_step = CommittedSagaStepRecordV1::new(
                0,
                SagaStepDirectionV1::Forward,
                OutcomeId::new(1).unwrap(),
                SagaStepEffectDispositionV1::Effectful,
                vec![0xCC, 0xDD],
            )
            .unwrap();
            let terminal_outcome = SagaTerminalOutcomeRecordV1::new(
                OutcomeId::new(10).unwrap(),
                "OrderCompleted",
                vec![1, 2],
            )
            .unwrap();
            let terminal_completed = in_leg_format(
                StoredSagaInstanceV2::new(
                    base_terminal.saga_id(),
                    base_terminal.database_id(),
                    base_terminal.environment().clone(),
                    base_terminal.tenant_scope().clone(),
                    base_terminal.contract_lineage().clone(),
                    base_terminal.contract_version(),
                    base_terminal.contract_bundle_hash(),
                    base_terminal.saga_plan_hash(),
                    base_terminal.saga_name().to_owned(),
                    base_terminal.execution_role().to_owned(),
                    base_terminal.delegated_actor_id().clone(),
                    base_terminal.partition_hash(),
                    base_terminal.caller_idempotency_key().clone(),
                    base_terminal.retained_authority().clone(),
                    base_terminal.revision().checked_next().unwrap(),
                    base_terminal.fencing_token(),
                    SagaLifecycleStatusV1::Completed,
                    1,
                    false,
                    0,
                    now,
                    None,
                    base_terminal.saga_input_bytes().to_vec(),
                    None,
                    vec![committed_step],
                    Some(terminal_outcome),
                    None,
                    base_terminal.created_at(),
                    now,
                )
                .unwrap(),
            );

            ports
                .compare_and_swap_saga(
                    SagaCompareExpectedV1::fenced(
                        base_terminal.revision(),
                        base_terminal.fencing_token(),
                    ),
                    &terminal_completed,
                )
                .expect("complete terminal saga");

            let read = ports
                .begin_composite_read()
                .expect("published changelog read");
            let history = crate::changelog_v3_cursor::history(&read).expect("v3 history present");
            assert!(
                history.tail().sequence().get() >= 5,
                "expected saga transitions to advance V3 changelog history, got {:?}",
                history.tail().sequence()
            );

            drop(read);
            assert!(
                ports
                    .complete_graceful_close()
                    .disposition()
                    .is_successful()
            );

            (
                active_prepared.saga_id(),
                terminal_completed.saga_id(),
                active_prepared,
                terminal_completed,
            )
        };

        assert!(
            !super::saga_wal_path(&path.0).exists(),
            "saga transitions must use the authoritative storage and V3 changelog"
        );

        use riffdb_storage_api::{
            BackupBuildMetadataV1, OfflineBackupPersistencePort, OfflineRestoreOverwritePolicyV1,
            OfflineRestorePersistencePort,
        };
        let backup_dir = backup_scope.join("backup");
        let restored_dir = backup_scope.join("restored");
        let build =
            BackupBuildMetadataV1::new("0.1.0", "0123456789abcdef", "rustc-1.97.0", 1, Vec::new())
                .expect("build metadata");
        crate::backup::RedbOfflineBackup::bind(&path.0, &backup_dir)
            .create_offline_backup(&build)
            .expect("create supported offline backup");
        crate::backup::RedbOfflineRestore::bind(&backup_dir, &restored_dir)
            .restore_offline_backup(OfflineRestoreOverwritePolicyV1::RefuseNonEmpty)
            .expect("restore supported offline backup");

        let restored_db_path = restored_dir.join(crate::backup::DATABASE_ARTIFACT_FILE_NAME);
        let restored_store = RedbStore::open(&restored_db_path).expect("open restored backup");
        let restored_ports = RedbDormantPorts {
            shared: restored_store.shared,
        }
        .into_operational_after_catalog_validation()
        .expect("activate restored ports");

        let restored_active = restored_ports
            .read_saga(active_saga_id)
            .expect("read restored active")
            .expect("active saga present");
        let restored_terminal = restored_ports
            .read_saga(terminal_saga_id)
            .expect("read restored terminal")
            .expect("terminal saga present");

        assert_eq!(restored_active, expected_active);
        assert_eq!(
            restored_active.saga_plan_hash(),
            expected_active.saga_plan_hash()
        );
        assert_eq!(
            restored_active.fencing_token(),
            expected_active.fencing_token()
        );
        assert_eq!(
            restored_active
                .pending_invocation()
                .unwrap()
                .caller_idempotency_key(),
            expected_active
                .pending_invocation()
                .unwrap()
                .caller_idempotency_key()
        );

        assert_eq!(restored_terminal, expected_terminal);
        assert_eq!(
            restored_terminal.step_ledger()[0].outcome_payload_bytes(),
            expected_terminal.step_ledger()[0].outcome_payload_bytes()
        );
    }

    // req: WF-005
    #[test]
    fn saga_stops_auto_claiming_at_max_retry_count_and_preserves_pending_invocation_for_resume() {
        use super::SagaIndexState;
        use riffdb_types::{CommandId, PendingStepInvocationV1, SagaStepDirectionV1};
        let base = sample_saga(0x61, "retry-cap-key", 11, b"{}".to_vec());
        let now = Timestamp::new(1_700_000_000, 0).expect("ts");
        let pending = PendingStepInvocationV1::new(
            0,
            SagaStepDirectionV1::Forward,
            CommandId::new(1).expect("cmd"),
            base.contract_lineage().clone(),
            base.contract_version(),
            base.contract_bundle_hash(),
            PlanHash::from_bytes([0x33; 32]),
            b"{\"qty\":1}".to_vec(),
            base.tenant_scope().clone(),
            base.delegated_actor_id().clone(),
            IdempotencyKey::new("step-idem-0").expect("step idem"),
        )
        .expect("pending");

        let mut index = SagaIndexState::empty();
        // Below MAX_SAGA_RETRY_COUNT_V1 (7 < 8): auto-claimable.
        let retry_7 = in_leg_format(
            StoredSagaInstanceV2::new(
                base.saga_id(),
                base.database_id(),
                base.environment().clone(),
                base.tenant_scope().clone(),
                base.contract_lineage().clone(),
                base.contract_version(),
                base.contract_bundle_hash(),
                base.saga_plan_hash(),
                base.saga_name().to_owned(),
                base.execution_role().to_owned(),
                base.delegated_actor_id().clone(),
                base.partition_hash(),
                base.caller_idempotency_key().clone(),
                base.retained_authority().clone(),
                base.revision(),
                base.fencing_token(),
                SagaLifecycleStatusV1::BlockedRetryable,
                0,
                false,
                riffdb_types::MAX_SAGA_RETRY_COUNT_V1 - 1,
                now,
                None,
                base.saga_input_bytes().to_vec(),
                Some(pending.clone()),
                Vec::new(),
                None,
                Some("transient".to_owned()),
                now,
                now,
            )
            .expect("retry 7"),
        );
        index.upsert(&retry_7);
        assert!(index.has_claimable_saga());
        assert_eq!(
            index.select_due_candidate_ids(now, 4, 0),
            vec![base.saga_id()]
        );

        // At MAX_SAGA_RETRY_COUNT_V1 (8): automatic claiming stops while pending_invocation remains intact.
        let retry_8 = in_leg_format(
            StoredSagaInstanceV2::new(
                base.saga_id(),
                base.database_id(),
                base.environment().clone(),
                base.tenant_scope().clone(),
                base.contract_lineage().clone(),
                base.contract_version(),
                base.contract_bundle_hash(),
                base.saga_plan_hash(),
                base.saga_name().to_owned(),
                base.execution_role().to_owned(),
                base.delegated_actor_id().clone(),
                base.partition_hash(),
                base.caller_idempotency_key().clone(),
                base.retained_authority().clone(),
                base.revision().checked_next().unwrap(),
                base.fencing_token(),
                SagaLifecycleStatusV1::BlockedRetryable,
                0,
                false,
                riffdb_types::MAX_SAGA_RETRY_COUNT_V1,
                now,
                None,
                base.saga_input_bytes().to_vec(),
                Some(pending.clone()),
                Vec::new(),
                None,
                Some("transient".to_owned()),
                now,
                now,
            )
            .expect("retry 8"),
        );
        index.upsert(&retry_8);
        assert!(!index.has_claimable_saga());
        assert!(index.select_due_candidate_ids(now, 4, 0).is_empty());
        assert_eq!(retry_8.pending_invocation(), Some(&pending));
        assert!(retry_8.lifecycle_status().is_resumable());

        // Explicit resume resets retry_count to 0 and makes the exact pending invocation claimable again.
        let resumed = in_leg_format(
            StoredSagaInstanceV2::new(
                base.saga_id(),
                base.database_id(),
                base.environment().clone(),
                base.tenant_scope().clone(),
                base.contract_lineage().clone(),
                base.contract_version(),
                base.contract_bundle_hash(),
                base.saga_plan_hash(),
                base.saga_name().to_owned(),
                base.execution_role().to_owned(),
                base.delegated_actor_id().clone(),
                base.partition_hash(),
                base.caller_idempotency_key().clone(),
                base.retained_authority().clone(),
                retry_8.revision().checked_next().unwrap(),
                base.fencing_token().checked_next().unwrap(),
                SagaLifecycleStatusV1::RunningForward,
                0,
                false,
                0,
                now,
                None,
                base.saga_input_bytes().to_vec(),
                Some(pending.clone()),
                Vec::new(),
                None,
                None,
                now,
                now,
            )
            .expect("resumed"),
        );
        index.upsert(&resumed);
        assert!(index.has_claimable_saga());
        assert_eq!(
            index.select_due_candidate_ids(now, 4, 0),
            vec![base.saga_id()]
        );
        assert_eq!(resumed.pending_invocation(), Some(&pending));
    }
}
