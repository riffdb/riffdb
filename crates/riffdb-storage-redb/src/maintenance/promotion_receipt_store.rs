//! External audit only. No method grants peer trust, cutover, or primary readiness.
use super::*;
use crate::maintenance::codec::{
    MAX_PROMOTION_RECEIPT_BYTES, decode_promotion_receipt, encode_promotion_receipt,
};
use riffdb_storage_api::{
    MAX_REPLICATION_PROMOTION_RECEIPTS_V1, ReplicationPromotionPhaseV1 as Phase,
    ReplicationPromotionReceiptInventoryV1 as Inventory, ReplicationPromotionReceiptV1 as Receipt,
    ReplicationPromotionStepV1 as Step,
};
use riffdb_types::RequestId;

const SUFFIX: &str = ".receipt-v1";
const TEMP_SUFFIX: &str = ".receipt-v1.tmp";

impl RedbMaintenanceStorage {
    #[cfg(test)]
    pub(in crate::maintenance) fn arm_promotion_test_controller(
        &mut self,
        controller: RedbMaintenanceTestController,
    ) {
        self.test_controller = Some(controller);
    }

    /// Acquires the existing maintenance lock to inspect or persist external
    /// promotion audit. Does not reconcile a database, authorize a retry, or
    /// grant readiness. Ordinary maintenance remains fenced by unresolved audit.
    pub fn open_for_promotion_recovery(
        database_file: impl AsRef<Path>,
        backup_root: impl AsRef<Path>,
    ) -> Result<Self, StorageError> {
        let storage = Self::acquire_for_startup_recovery(database_file, backup_root)?;
        storage.reconcile_promotion_temporaries_for_startup()?;
        Ok(storage)
    }

    /// Acquires exclusive directory custody for startup before inspecting durable receipts.
    #[doc(hidden)]
    pub fn acquire_for_startup_recovery(
        database_file: impl AsRef<Path>,
        backup_root: impl AsRef<Path>,
    ) -> Result<Self, StorageError> {
        Self::acquire_owner(database_file.as_ref(), backup_root.as_ref(), None)
    }

    /// Reconciles unpublished promotion receipt temporaries after directory custody is established.
    #[doc(hidden)]
    pub fn reconcile_promotion_temporaries_for_startup(&self) -> Result<(), StorageError> {
        let (_, temporaries) = self.read_promotion_inventory()?;
        self.remove_unpublished_promotion_temps(&temporaries)
    }

    /// Complete canonical published attempt inventory. No decoded phase proves
    /// that a runtime precondition or committed cutover exists.
    pub fn promotion_receipts(&self) -> Result<Inventory, StorageError> {
        self.verify_path_custody()?;
        let (inventory, temporaries) = self.read_promotion_inventory()?;
        if !temporaries.is_empty() {
            return Err(invariant());
        }
        Ok(inventory)
    }

    /// Selects the sole unresolved pre-cutover operation under pinned custody.
    /// This is audit inventory, never authorization, a follower-open proof or
    /// permission to cut over. The caller must independently validate local
    /// attached state and reconcile any already committed promotion first.
    pub fn pending_promotion_request(
        &self,
    ) -> Result<Option<riffdb_storage_api::ReplicationPromotionRequestV1>, StorageError> {
        let inventory = self.promotion_receipts()?;
        let mut pending = None;
        for receipt in inventory.receipts() {
            if matches!(
                receipt.phase(),
                Phase::CutoverCommitted | Phase::Validated | Phase::Succeeded
            ) {
                return Err(invariant());
            }
            if !receipt.is_terminal() || receipt.selection().is_some() {
                if pending.is_some_and(|request| request != receipt.request()) {
                    return Err(invariant());
                }
                pending = Some(receipt.request());
            }
        }
        if pending.is_some() {
            // Attached followers cannot originate ordinary backup, restore,
            // retirement or migration operations. Never use promotion recovery
            // to waive an ordinary maintenance operation or its artifact custody.
            for directory in [
                &self.receipts_directory_guard,
                &self.staged_directory_guard,
                &self.retired_directory_guard,
                &self.migrations_directory_guard,
            ] {
                directory.verify()?;
                directory.visit_entries_bounded(1, |_, _| Err(invariant()))?;
            }
        }
        self.verify_path_custody()?;
        Ok(pending)
    }

    /// Publishes one exact new attempt or monotonic replacement under exclusive
    /// ownership. The full proposed inventory freezes selection across attempts.
    /// Callers must await success before any lifecycle action or terminal reply.
    pub fn persist_promotion_receipt(&mut self, receipt: &Receipt) -> Result<(), StorageError> {
        self.verify_path_custody()?;
        let (inventory, temporaries) = self.read_promotion_inventory()?;
        let mut receipts = inventory.receipts().to_vec();
        match receipts.binary_search_by_key(&receipt.request_id(), Receipt::request_id) {
            Ok(index) => {
                if !receipt.monotonically_extends(&receipts[index]) {
                    return Err(invariant());
                }
                receipts[index] = receipt.clone();
            }
            Err(index) => {
                // A conflicting request can only enter as an atomic denial;
                // publishing its bare Attempted phase would retarget the operation.
                if receipt.phase() != Phase::Attempted
                    || !(receipt.steps().len() == 1
                        || (receipt.steps().len() == 2
                            && matches!(receipt.steps().last(), Some(Step::Denied(_)))))
                {
                    return Err(invariant());
                }
                if receipts.len() == MAX_REPLICATION_PROMOTION_RECEIPTS_V1 {
                    return Err(limit_exceeded());
                }
                receipts.insert(index, receipt.clone());
            }
        }
        Inventory::new(receipts).map_err(value_error)?;
        let encoded = encode_promotion_receipt(receipt)?;
        // Only unpublished staging names may be removed, and only after all
        // published evidence and the complete proposed replacement are checked.
        self.remove_unpublished_promotion_temps(&temporaries)?;
        if self.promotion_directory_guard.is_none() {
            self.promotion_directory_guard = Some(
                self.maintenance_directory_guard
                    .create_private_child(OsStr::new(PROMOTIONS_DIRECTORY_NAME))?,
            );
        }
        self.verify_path_custody()?;
        let directory = self
            .promotion_directory_guard
            .as_ref()
            .ok_or_else(invariant)?;
        let name = file_name(receipt.request_id());
        if inventory.receipts().iter().any(|prior| prior == receipt) {
            // Retrying an uncertain rename must establish file and directory
            // durability again before reporting success, even for identical bytes.
            directory
                .open_file(OsStr::new(&name))?
                .sync_all()
                .map_err(io_unavailable)?;
            directory.sync()?;
            return self.verify_path_custody();
        }
        let temporary = format!(".{}{TEMP_SUFFIX}", receipt.request_id());
        let mut file = directory
            .create_new_file(OsStr::new(&temporary))?
            .into_std();
        file.write_all(&encoded).map_err(io_unavailable)?;
        self.hit(RedbMaintenanceFailpoint::BeforeReceiptFileSync, false)?;
        file.sync_all().map_err(io_unavailable)?;
        self.hit(RedbMaintenanceFailpoint::AfterReceiptFileSync, false)?;
        self.verify_path_custody()?;
        if !directory.regular_file_matches(OsStr::new(&temporary), &file)? {
            return Err(corrupt());
        }
        self.hit(RedbMaintenanceFailpoint::BeforeReceiptRename, false)?;
        directory.rename(OsStr::new(&temporary), OsStr::new(&name))?;
        self.hit(RedbMaintenanceFailpoint::AfterReceiptRename, true)?;
        directory
            .sync()
            .map_err(|_| storage_error(StorageErrorKind::CommitStatusUnknown))?;
        self.hit(RedbMaintenanceFailpoint::AfterReceiptParentSync, true)?;
        self.verify_path_custody()
    }

    pub(super) fn require_no_unreconciled_promotion(&self) -> Result<(), StorageError> {
        let (inventory, temporaries) = self.read_promotion_inventory()?;
        // Only this continuous owner's completed reconciliation can join a
        // successful external receipt. A decoded phase cannot mint that proof.
        // Require its continued presence as well as equality: deleting all
        // evidence must not turn a previously reconciled ledger into an empty one.
        let joined = self.reconciled_promotion.as_ref();
        if !temporaries.is_empty()
            || joined.is_some_and(|proof| {
                proof.requires_receipt()
                    && !inventory
                        .receipts()
                        .iter()
                        .any(|receipt| proof.matches(receipt))
            })
            || inventory.receipts().iter().any(|receipt| {
                let resolved =
                    joined.is_some_and(|proof| proof.covers_pre_cutover_attempt(receipt));
                (!receipt.is_terminal() && !resolved)
                    || (receipt.phase() == Phase::Succeeded
                        && !joined.is_some_and(|proof| proof.matches(receipt)))
                    || (receipt.phase() != Phase::Succeeded
                        && receipt.selection().is_some()
                        && !resolved)
            })
        {
            return Err(invariant());
        }
        if let Some(joined) = joined {
            joined.verify_restores(self)?;
        }
        Ok(())
    }

    pub(super) fn read_promotion_inventory(
        &self,
    ) -> Result<(Inventory, Vec<OsString>), StorageError> {
        let mut receipts = Vec::new();
        let mut temporaries = Vec::new();
        if let Some(directory) = &self.promotion_directory_guard {
            directory.verify_private()?;
            directory.visit_entries_bounded(
                MAX_REPLICATION_PROMOTION_RECEIPTS_V1 + 1,
                |name, is_dir| {
                    if is_dir {
                        return Err(corrupt());
                    }
                    let text = name.to_str().ok_or_else(corrupt)?;
                    if let Some(id) = text
                        .strip_prefix('.')
                        .and_then(|s| s.strip_suffix(TEMP_SUFFIX))
                    {
                        canonical_request_id(id)?;
                        if !temporaries.is_empty() {
                            return Err(limit_exceeded());
                        }
                        // A torn, unpublished write is disposable. Bound and inspect
                        // its file shape before any cleanup; never follow a symlink.
                        read_bounded(directory, name)?;
                        temporaries.push(name.to_os_string());
                    } else {
                        let id =
                            canonical_request_id(text.strip_suffix(SUFFIX).ok_or_else(corrupt)?)?;
                        if receipts.len() == MAX_REPLICATION_PROMOTION_RECEIPTS_V1 {
                            return Err(limit_exceeded());
                        }
                        let receipt = decode_promotion_receipt(&read_bounded(directory, name)?)?;
                        if receipt.request_id() != id {
                            return Err(corrupt());
                        }
                        receipts.push(receipt);
                    }
                    Ok(())
                },
            )?;
        }
        receipts.sort_by_key(Receipt::request_id);
        Ok((Inventory::new(receipts).map_err(value_error)?, temporaries))
    }

    fn remove_unpublished_promotion_temps(
        &self,
        temporaries: &[OsString],
    ) -> Result<(), StorageError> {
        self.verify_path_custody()?;
        if let Some(directory) = &self.promotion_directory_guard {
            for name in temporaries {
                directory.remove_file_if_present(name)?;
            }
            if !temporaries.is_empty() {
                directory.sync()?;
            }
        }
        self.verify_path_custody()
    }

    /// Reads the durable `(promised_leadership_epoch, candidate_hold_id)` record
    /// from the pinned maintenance directory (`ADR-0337` Decision 2).
    pub fn read_promised_leadership_epoch(
        &self,
    ) -> Result<
        Option<(
            riffdb_types::LeadershipEpochV1,
            riffdb_types::ReplicationSourceHoldIdV1,
        )>,
        StorageError,
    > {
        use sha2::{Digest, Sha256};

        const PROMISED_FILE: &str = "promised-epoch.v1";
        const PROMISED_MAGIC: &[u8; 9] = b"RIFF_EPR1";

        self.verify_path_custody()?;
        let directory = &self.maintenance_directory_guard;
        let name = OsStr::new(PROMISED_FILE);
        if directory.regular_file_length(name)?.is_none() {
            return Ok(None);
        }
        let mut std_file = directory.open_file(name)?.into_std();
        let mut bytes = Vec::with_capacity(65);
        Read::by_ref(&mut std_file)
            .take(66)
            .read_to_end(&mut bytes)
            .map_err(io_unavailable)?;
        if bytes.len() != 65
            || &bytes[0..9] != PROMISED_MAGIC
            || !directory.regular_file_matches(name, &std_file)?
        {
            return Err(corrupt());
        }
        let expected: [u8; 32] = Sha256::digest(&bytes[0..33]).into();
        if bytes[33..65] != expected {
            return Err(corrupt());
        }
        let epoch = riffdb_types::LeadershipEpochV1::new(u64::from_be_bytes(
            bytes[9..17].try_into().map_err(|_| corrupt())?,
        ))
        .ok_or_else(corrupt)?;
        let candidate = riffdb_types::ReplicationSourceHoldIdV1::new(
            bytes[17..33].try_into().map_err(|_| corrupt())?,
        )
        .ok_or_else(corrupt)?;
        Ok(Some((epoch, candidate)))
    }

    /// Durably persists a voter's epoch promise (`promised_leadership_epoch = epoch`)
    /// for `candidate` before granting a `RequestReplicationEpochVote` (`ADR-0337` Decision 2).
    /// Returns `Ok(true)` if the promise was durably granted (including idempotent retry
    /// for the same `(epoch, candidate)`), or `Ok(false)` if a higher epoch or a
    /// conflicting candidate in the same epoch was already promised.
    pub fn persist_promised_leadership_epoch(
        &self,
        epoch: riffdb_types::LeadershipEpochV1,
        candidate: riffdb_types::ReplicationSourceHoldIdV1,
    ) -> Result<bool, StorageError> {
        use sha2::{Digest, Sha256};

        const PROMISED_FILE: &str = "promised-epoch.v1";
        const PROMISED_TMP: &str = ".promised-epoch.v1.tmp";
        const PROMISED_MAGIC: &[u8; 9] = b"RIFF_EPR1";

        self.verify_path_custody()?;
        let directory = &self.maintenance_directory_guard;
        if let Some((prior_epoch, prior_candidate)) = self.read_promised_leadership_epoch()? {
            if epoch < prior_epoch {
                return Ok(false);
            }
            if epoch == prior_epoch {
                if candidate != prior_candidate {
                    return Ok(false);
                }
                directory
                    .open_file(OsStr::new(PROMISED_FILE))?
                    .sync_all()
                    .map_err(io_unavailable)?;
                directory.sync()?;
                return Ok(true);
            }
        }
        directory.remove_file_if_present(OsStr::new(PROMISED_TMP))?;
        let mut payload = Vec::with_capacity(65);
        payload.extend_from_slice(PROMISED_MAGIC);
        payload.extend_from_slice(&epoch.get().to_be_bytes());
        payload.extend_from_slice(candidate.as_bytes());
        let checksum: [u8; 32] = Sha256::digest(&payload).into();
        payload.extend_from_slice(&checksum);

        let mut file = directory
            .create_new_file(OsStr::new(PROMISED_TMP))?
            .into_std();
        file.write_all(&payload).map_err(io_unavailable)?;
        file.sync_all().map_err(io_unavailable)?;
        if !directory.regular_file_matches(OsStr::new(PROMISED_TMP), &file)? {
            return Err(corrupt());
        }
        directory.rename(OsStr::new(PROMISED_TMP), OsStr::new(PROMISED_FILE))?;
        directory.sync()?;
        self.verify_path_custody()?;
        Ok(true)
    }
}

/// The external `replication_promotion_receipt_loss_acknowledgement/v1` record
/// (`ADR-0379` decisions 11 and 13), beside the promotion ledger in the
/// maintenance directory. One fixed 145-byte frame: magic, the retired
/// promotion's catalog V3 lineage, the control row's sequence and
/// `control_record_sha256`, then a SHA-256 of everything before it. At most one
/// exists; a later acknowledgement replaces it atomically.
pub(super) const RECEIPT_LOSS_ACKNOWLEDGEMENT_FILE: &str =
    "promotion-receipt-loss-acknowledgement.v1";
pub(super) const RECEIPT_LOSS_ACKNOWLEDGEMENT_TEMP: &str =
    ".promotion-receipt-loss-acknowledgement.v1.tmp";
const RECEIPT_LOSS_ACKNOWLEDGEMENT_MAGIC: &[u8; 9] = b"RIFF_PRA1";
const RECEIPT_LOSS_ACKNOWLEDGEMENT_BYTES: usize = 9 + 16 + 8 + 8 + 32 + 8 + 32 + 32;

/// Encodes the acknowledgement frame that binds `retirement`'s promotion.
pub(crate) fn encode_receipt_loss_acknowledgement(
    retirement: &riffdb_storage_api::StoredPromotionRetirementAdministrationV1,
) -> Vec<u8> {
    use sha2::{Digest, Sha256};
    let lineage = retirement.lineage();
    let mut frame = Vec::with_capacity(RECEIPT_LOSS_ACKNOWLEDGEMENT_BYTES);
    frame.extend_from_slice(RECEIPT_LOSS_ACKNOWLEDGEMENT_MAGIC);
    frame.extend_from_slice(lineage.database_id().as_bytes());
    frame.extend_from_slice(&lineage.history_incarnation().to_be_bytes());
    frame.extend_from_slice(&lineage.leadership_epoch().get().to_be_bytes());
    frame.extend_from_slice(&lineage.catalog_digest());
    frame.extend_from_slice(&retirement.control_sequence().get().to_be_bytes());
    frame.extend_from_slice(retirement.control_record_sha256());
    let checksum: [u8; 32] = Sha256::digest(&frame).into();
    frame.extend_from_slice(&checksum);
    frame
}

/// Rebinds a well-formed acknowledgement frame to another control sequence and
/// reseals its checksum, as an acknowledgement of a different promotion of the
/// same lineage would read. `None` for a frame of the wrong size or magic.
#[cfg(feature = "test-fixtures")]
pub(crate) fn rebind_receipt_loss_acknowledgement(
    frame: &[u8],
    control_sequence: u64,
) -> Option<Vec<u8>> {
    use sha2::{Digest, Sha256};
    const CONTROL_SEQUENCE: std::ops::Range<usize> = 9 + 16 + 8 + 8 + 32..9 + 16 + 8 + 8 + 32 + 8;
    let body = RECEIPT_LOSS_ACKNOWLEDGEMENT_BYTES - 32;
    if frame.len() != RECEIPT_LOSS_ACKNOWLEDGEMENT_BYTES
        || &frame[..9] != RECEIPT_LOSS_ACKNOWLEDGEMENT_MAGIC
    {
        return None;
    }
    let mut frame = frame[..body].to_vec();
    frame[CONTROL_SEQUENCE].copy_from_slice(&control_sequence.to_be_bytes());
    let checksum: [u8; 32] = Sha256::digest(&frame).into();
    frame.extend_from_slice(&checksum);
    Some(frame)
}

impl RedbMaintenanceStorage {
    /// Takes a receipt ledger directory restored since this owner opened into
    /// custody, after verifying it is a real owner-only directory. Returns
    /// whether it adopted one; an unsafe directory is corruption and is not
    /// adopted.
    pub(in crate::maintenance) fn adopt_restored_promotion_directory(
        &mut self,
    ) -> Result<bool, StorageError> {
        if self.promotion_directory_guard.is_some() {
            return Ok(false);
        }
        let Some(directory) = self
            .maintenance_directory_guard
            .child_directory(OsStr::new(PROMOTIONS_DIRECTORY_NAME))?
        else {
            return Ok(false);
        };
        directory.verify_private()?;
        self.promotion_directory_guard = Some(directory);
        Ok(true)
    }

    /// Gives up a ledger directory adopted for a join that then refused, so
    /// the refusal leaves this owner's custody exactly as it was.
    pub(in crate::maintenance) fn release_adopted_promotion_directory(&mut self) {
        self.promotion_directory_guard = None;
    }

    /// Whether the acknowledgement beside the ledger binds exactly
    /// `retirement`'s promotion. An acknowledgement for another promotion is
    /// ignored; a torn or malformed one is corruption.
    pub(in crate::maintenance) fn receipt_loss_acknowledged(
        &self,
        retirement: &riffdb_storage_api::StoredPromotionRetirementAdministrationV1,
    ) -> Result<bool, StorageError> {
        use sha2::{Digest, Sha256};
        self.verify_path_custody()?;
        let directory = &self.maintenance_directory_guard;
        let name = OsStr::new(RECEIPT_LOSS_ACKNOWLEDGEMENT_FILE);
        if directory.regular_file_length(name)?.is_none() {
            return Ok(false);
        }
        let mut file = directory.open_file(name)?.into_std();
        let mut bytes = Vec::with_capacity(RECEIPT_LOSS_ACKNOWLEDGEMENT_BYTES);
        Read::by_ref(&mut file)
            .take(RECEIPT_LOSS_ACKNOWLEDGEMENT_BYTES as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(io_unavailable)?;
        let body = RECEIPT_LOSS_ACKNOWLEDGEMENT_BYTES - 32;
        if bytes.len() != RECEIPT_LOSS_ACKNOWLEDGEMENT_BYTES
            || &bytes[..9] != RECEIPT_LOSS_ACKNOWLEDGEMENT_MAGIC
            || !directory.regular_file_matches(name, &file)?
            || bytes[body..] != <[u8; 32]>::from(Sha256::digest(&bytes[..body]))
        {
            return Err(corrupt());
        }
        Ok(bytes == encode_receipt_loss_acknowledgement(retirement))
    }

    /// Durably writes the acknowledgement for `retirement`'s promotion: a
    /// synced temporary renamed over the single record, then a parent sync.
    /// Rewriting an identical record re-establishes its durability.
    pub(in crate::maintenance) fn write_receipt_loss_acknowledgement(
        &self,
        retirement: &riffdb_storage_api::StoredPromotionRetirementAdministrationV1,
    ) -> Result<(), StorageError> {
        self.write_classified_receipt_loss_acknowledgement(retirement)
            .map_err(AcknowledgementWriteFailure::into_error)
    }

    /// Writes the acknowledgement and says whether a failure can have left it
    /// durable. Everything up to and including the rename leaves the final
    /// name untouched on failure (a rename either happens or does not);
    /// everything after it, the directory sync and the custody check, may
    /// fail with the record already in place.
    pub(in crate::maintenance) fn write_classified_receipt_loss_acknowledgement(
        &self,
        retirement: &riffdb_storage_api::StoredPromotionRetirementAdministrationV1,
    ) -> Result<(), AcknowledgementWriteFailure> {
        use AcknowledgementWriteFailure::{NotWritten, Uncertain};
        self.verify_path_custody().map_err(NotWritten)?;
        let directory = &self.maintenance_directory_guard;
        let temporary = OsStr::new(RECEIPT_LOSS_ACKNOWLEDGEMENT_TEMP);
        directory
            .remove_file_if_present(temporary)
            .map_err(NotWritten)?;
        let mut file = directory
            .create_new_file(temporary)
            .map_err(NotWritten)?
            .into_std();
        file.write_all(&encode_receipt_loss_acknowledgement(retirement))
            .map_err(|error| NotWritten(io_unavailable(error)))?;
        file.sync_all()
            .map_err(|error| NotWritten(io_unavailable(error)))?;
        if !directory
            .regular_file_matches(temporary, &file)
            .map_err(NotWritten)?
        {
            return Err(NotWritten(corrupt()));
        }
        directory
            .rename(temporary, OsStr::new(RECEIPT_LOSS_ACKNOWLEDGEMENT_FILE))
            .map_err(NotWritten)?;
        self.hit(RedbMaintenanceFailpoint::AfterAcknowledgementRename, true)
            .map_err(Uncertain)?;
        acknowledgement_edge("renamed").map_err(Uncertain)?;
        directory.sync().map_err(Uncertain)?;
        acknowledgement_edge("synced").map_err(Uncertain)?;
        self.verify_path_custody().map_err(Uncertain)
    }
}

/// A failed acknowledgement write, by whether the record can be durable.
#[derive(Debug)]
pub(in crate::maintenance) enum AcknowledgementWriteFailure {
    /// Nothing was renamed into place.
    NotWritten(StorageError),
    /// The record was renamed into place and may be durable.
    Uncertain(StorageError),
}

impl AcknowledgementWriteFailure {
    fn into_error(self) -> StorageError {
        match self {
            Self::NotWritten(error) | Self::Uncertain(error) => error,
        }
    }
}

/// Test-only cuts after the acknowledgement's rename (`ADR-0379` decision 11):
/// `fail-<edge>` fails there and `abort-<edge>` aborts the process there.
fn acknowledgement_edge(_name: &str) -> Result<(), StorageError> {
    #[cfg(any(test, feature = "test-fixtures"))]
    if let Ok(edge) = std::env::var("RIFFDB_PROMOTION_ACKNOWLEDGEMENT_EDGE") {
        if edge.strip_prefix("abort-") == Some(_name) {
            crate::hooks::abort_without_core_dump();
        }
        if edge.strip_prefix("fail-") == Some(_name) {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
    }
    Ok(())
}

fn canonical_request_id(text: &str) -> Result<RequestId, StorageError> {
    let id = RequestId::from_bytes(parse_uuid_bytes(text).ok_or_else(corrupt)?)
        .map_err(|_| corrupt())?;
    if id.to_string() != text {
        return Err(corrupt());
    }
    Ok(id)
}
fn file_name(request_id: RequestId) -> String {
    format!("{request_id}{SUFFIX}")
}
fn read_bounded(directory: &PinnedDirectory, name: &OsStr) -> Result<Vec<u8>, StorageError> {
    let mut file = directory.open_file(name)?.into_std();
    if file.metadata().map_err(io_unavailable)?.len() > MAX_PROMOTION_RECEIPT_BYTES as u64 {
        return Err(limit_exceeded());
    }
    let mut bytes = Vec::new();
    Read::by_ref(&mut file)
        .take(MAX_PROMOTION_RECEIPT_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(io_unavailable)?;
    if bytes.len() > MAX_PROMOTION_RECEIPT_BYTES || !directory.regular_file_matches(name, &file)? {
        return Err(corrupt());
    }
    Ok(bytes)
}
