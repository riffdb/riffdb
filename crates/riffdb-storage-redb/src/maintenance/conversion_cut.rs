//! The commits of the stopped-node catalog conversion (`ADR-0384` decision
//! 10 (v) and (vi), decisions 11 and 12): the one cut, the saga-row
//! conversion, the deletion of the `.sagalog`, and the complete validation
//! at and above the cut anchor.
//!
//! Every step runs on the held, journal-free store whose markers the host
//! has raised, through the inspection engine: no ordinary open, which the
//! raised markers refuse, takes part. Each step is idempotent, so a rerun
//! after a crash repeats it from the state the crash left.
use super::*;
use crate::error::{precommit_storage_error, table_error};
use redb::{ReadableDatabase as _, ReadableTable as _};
use riffdb_storage_api::{
    AuthoritativeMutationV3, AuthoritativeNamespaceV1, NativeLegacyControlsCommitmentV1,
};
use riffdb_types::SagaRowFormatV1;
use std::sync::Arc;

/// Saga rows one conversion commit rewrites at most.
const SAGA_ROWS_PER_COMMIT: usize = 64;

/// The exact records of a converted store a dry run reports.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConvertedRecordsV1 {
    /// The cut receipt's exact history row.
    pub cut_receipt: Vec<u8>,
    /// The promotion retirement's exact Audit row, when one is current.
    pub retirement: Option<Vec<u8>>,
}

impl ConversionStoreV1<'_> {
    fn held_file(&self) -> Result<std::fs::File, StorageError> {
        self.owner.verify_path_custody()?;
        let name = self.database.file_name().ok_or_else(invariant)?;
        Ok(self.parent.open_file_read_write(name)?.into_std())
    }

    /// The committed catalog of the held, journal-free store, read without
    /// any marker preflight.
    pub fn conversion_catalog(&self) -> Result<ConversionCatalogV1, StorageError> {
        let file = self.held_file()?;
        // A crash after any commit leaves allocator state to repair; that
        // repair keeps every committed row, as intake's open does.
        let engine = InspectionEngine::open(&file)?;
        let read = engine.begin_read()?;
        // Only the declared history root decides the catalog: a predecessor
        // registry is admitted by intake, not by this read.
        let meta = read.open_table(crate::layout::META).map_err(table_error)?;
        let key = AuthoritativeNamespaceV1::ChangelogHistoryState
            .metadata_key()
            .ok_or_else(invariant)?;
        let row = meta
            .get(key)
            .map_err(precommit_storage_error)?
            .ok_or_else(corrupt)?;
        let history =
            *riffdb_storage_api::proto_codec::decode_changelog_history_state_v3(row.value())
                .map_err(crate::error::codec_error)?
                .value();
        super::conversion_intake::catalog_of(&history)
    }

    /// Decision 11: the one cut commit, after the marker floor. `edge` is
    /// called inside the transaction at each of its stages and after it.
    pub fn commit_conversion_cut(
        &self,
        predecessor: &ConversionPredecessorV1,
        edge: &dyn Fn(&'static str),
    ) -> Result<(), StorageError> {
        if !matches!(
            self.conversion_marker_inventory()?,
            ConversionMarkerInventoryV1::Raised(Some(_))
        ) {
            return Err(storage_error(StorageErrorKind::IncompatibleFormat));
        }
        let file = self.held_file()?;
        // A crash after any commit leaves allocator state to repair; that
        // repair keeps every committed row, as intake's open does.
        let engine = InspectionEngine::open(&file)?;
        let database = engine.into_writable(&file)?;
        crate::native_source_fresh::cut::commit_v2_to_v3_cut(
            &database,
            NativeLegacyControlsCommitmentV1::from_bytes(predecessor.legacy_controls_commitment),
            edge,
        )?;
        edge("cut-committed");
        Ok(())
    }

    /// Decision 10 (v), after the cut: rewrites every V1 saga row, and every
    /// `.sagalog` saga with a higher revision than its row, in the V2 layout,
    /// in bounded direct commits under `StorageFormatMigration`; a V2 row at
    /// or above the log's revision is skipped, so a rerun converts no row
    /// twice. The table is streamed: each commit reads at most
    /// `SAGA_ROWS_PER_COMMIT` rows to convert after the last key the previous
    /// commit covered, converts them and commits them before reading on.
    /// Then deletes the `.sagalog` and syncs the directory. Returns the rows
    /// this run rewrote.
    pub fn convert_sagas_after_cut(
        &self,
        edge: &dyn Fn(&'static str),
    ) -> Result<u64, StorageError> {
        let file = self.held_file()?;
        let engine = InspectionEngine::open(&file)?;
        let database = engine.into_writable(&file)?;
        {
            let read = database
                .begin_read()
                .map_err(crate::error::transaction_error)?;
            let history =
                crate::changelog_v3_roots::read_checkpoint_roots(&read)?.ok_or_else(corrupt)?;
            if super::conversion_intake::catalog_of(&history)? != ConversionCatalogV1::V3 {
                return Err(storage_error(StorageErrorKind::IncompatibleFormat));
            }
        }
        // The legacy log's newest revision of each saga it holds, read one
        // frame at a time. No release writes the log, so the fold holds at
        // most one revision per saga of the file an earlier build left.
        let mut logged: std::collections::BTreeMap<_, riffdb_types::StoredSagaInstanceV2> =
            std::collections::BTreeMap::new();
        crate::saga::visit_legacy_saga_log(&self.database, |saga| {
            if logged
                .get(&saga.saga_id())
                .is_none_or(|kept| kept.revision() < saga.revision())
            {
                logged.insert(saga.saga_id(), saga);
            }
            Ok(())
        })?;
        let mut converted = 0u64;
        // The table in key order, resumed after the last key read.
        let mut after: Option<Vec<u8>> = None;
        loop {
            let (batch, last, done) = {
                let read = database
                    .begin_read()
                    .map_err(crate::error::transaction_error)?;
                let table = read
                    .open_table(crate::layout::APPLICATION_INSTALLATION_CAMPAIGNS)
                    .map_err(table_error)?;
                let range = match &after {
                    Some(key) => table.range::<&[u8]>((
                        std::ops::Bound::Excluded(key.as_slice()),
                        std::ops::Bound::Unbounded,
                    )),
                    None => table.iter(),
                }
                .map_err(precommit_storage_error)?;
                let mut batch = Vec::with_capacity(SAGA_ROWS_PER_COMMIT);
                let mut last = None;
                let mut done = true;
                for row in range {
                    let (key, value) = row.map_err(precommit_storage_error)?;
                    last = Some(key.value().to_vec());
                    let Some(row) =
                        crate::saga::decode_saga_row_if_present(key.value(), value.value())?
                    else {
                        continue;
                    };
                    let newer_log = logged
                        .get(&row.saga_id())
                        .filter(|log| log.revision() > row.revision())
                        .cloned();
                    let newest = match newer_log {
                        Some(log) => log,
                        None if row.row_format() == SagaRowFormatV1::V2 => continue,
                        None => row,
                    };
                    batch.push(converted_row(&read, newest, Some(value.value().to_vec()))?);
                    if batch.len() == SAGA_ROWS_PER_COMMIT {
                        done = false;
                        break;
                    }
                }
                (batch, last, done)
            };
            converted += commit_saga_batch(&database, &batch, edge)?;
            after = last;
            if done {
                break;
            }
        }
        // Sagas only the log holds, once the table pass is done; a rerun
        // finds each one already written as a V2 row and skips it.
        let mut batch = Vec::with_capacity(SAGA_ROWS_PER_COMMIT);
        for (saga_id, saga) in logged {
            let read = database
                .begin_read()
                .map_err(crate::error::transaction_error)?;
            let table = read
                .open_table(crate::layout::APPLICATION_INSTALLATION_CAMPAIGNS)
                .map_err(table_error)?;
            if table
                .get(saga_id.as_bytes().as_slice())
                .map_err(precommit_storage_error)?
                .is_some()
            {
                continue;
            }
            batch.push(converted_row(&read, saga, None)?);
            if batch.len() == SAGA_ROWS_PER_COMMIT {
                converted += commit_saga_batch(&database, &batch, edge)?;
                batch.clear();
            }
        }
        converted += commit_saga_batch(&database, &batch, edge)?;
        drop(database);
        edge("sagas-folded");
        crate::saga_conversion::remove_legacy_saga_log(&self.database)?;
        edge("sagas-converted");
        Ok(converted)
    }

    /// Decision 12, after (vi): the retirement of a converted store's
    /// unretired catalog V2 promotion at the tail, under the converted
    /// lineage. The control row is found through the cut fact's predecessor
    /// anchor and the receipt join is repeated, so a rerun after a crash
    /// between the cut and the retirement decides exactly as the first run
    /// did; a receipt gone since needs the operator's acceptance and a
    /// contradicting one refuses. On the held store an accepted loss is then
    /// acknowledged in the maintenance store; a dry run's copy writes nothing
    /// outside the scratch directory. Returns whether this call wrote it.
    pub fn retire_converted_promotion(
        &self,
        accept_missing_promotion_receipt: bool,
        edge: &dyn Fn(&'static str),
    ) -> Result<Result<bool, ConversionIntakeRefusalV1>, StorageError> {
        use crate::promotion_cutover::CurrentPromotion;
        let file = self.held_file()?;
        // A crash after any commit leaves allocator state to repair; that
        // repair keeps every committed row, as intake's open does.
        let engine = InspectionEngine::open(&file)?;
        let record = {
            let read = engine.begin_read()?;
            match crate::promotion_cutover::current_promotion(&read)? {
                CurrentPromotion::None => return Ok(Ok(false)),
                // A crash between the retirement and its acknowledgement:
                // the rerun completes the acknowledgement, which is
                // idempotent, as the ordinary retirement's rerun does.
                CurrentPromotion::Retired(_, retirement) => {
                    if retirement.receipt_evidence()
                        == riffdb_storage_api::PromotionReceiptEvidenceV1::AbsentAccepted
                        && self.database == self.owner.database_file
                    {
                        self.owner.write_receipt_loss_acknowledgement(&retirement)?;
                    }
                    return Ok(Ok(false));
                }
                CurrentPromotion::Unretired(record) => record,
            }
        };
        let (inventory, _) = self.owner.read_promotion_inventory()?;
        let evidence = match super::conversion_intake::join_promotion_receipt(
            &inventory,
            &record,
            accept_missing_promotion_receipt,
        ) {
            Ok(true) => riffdb_storage_api::PromotionReceiptEvidenceV1::Joined,
            Ok(false) => riffdb_storage_api::PromotionReceiptEvidenceV1::AbsentAccepted,
            Err(refusal) => return Ok(Err(refusal)),
        };
        let database = engine.into_writable(&file)?;
        let _below = crate::changelog_v3_roots::ConvertedPredecessorRowsScopeV1::enter();
        let (retirement, outcome) = super::promotion_retirement::commit_promotion_retirement(
            &database,
            &record,
            evidence,
            super::promotion_retirement::Placement::Tail,
            &|| self.owner.verify_path_custody(),
        )?;
        drop(database);
        edge("promotion-retirement-committed");
        if evidence == riffdb_storage_api::PromotionReceiptEvidenceV1::AbsentAccepted
            && self.database == self.owner.database_file
        {
            self.owner.write_receipt_loss_acknowledgement(&retirement)?;
        }
        Ok(Ok(
            outcome == super::promotion_retirement::PromotionRetirementOutcomeV1::Retired,
        ))
    }

    /// The records a converted store holds that a dry run predicts (`ADR-0384`
    /// decision 9): the exact cut receipt row and, for a retired promotion,
    /// the exact retirement Audit row. Neither carries a wall-clock time or a
    /// random identifier, so a copy's equal the original's byte for byte.
    pub fn converted_records(&self) -> Result<ConvertedRecordsV1, StorageError> {
        use crate::promotion_cutover::CurrentPromotion;
        let file = self.held_file()?;
        let engine = InspectionEngine::open(&file)?;
        let read = engine.begin_read()?;
        let meta = read.open_table(crate::layout::META).map_err(table_error)?;
        let key = AuthoritativeNamespaceV1::ChangelogHistoryState
            .metadata_key()
            .ok_or_else(invariant)?;
        let history = *riffdb_storage_api::proto_codec::decode_changelog_history_state_v3(
            meta.get(key)
                .map_err(precommit_storage_error)?
                .ok_or_else(corrupt)?
                .value(),
        )
        .map_err(crate::error::codec_error)?
        .value();
        let table = read
            .open_table(crate::changelog_v3_activation::HISTORY)
            .map_err(table_error)?;
        let cut_receipt = crate::history_stub::resolve_history_value(
            table
                .get(history.anchor().sequence().get().to_be_bytes().as_slice())
                .map_err(precommit_storage_error)?
                .ok_or_else(corrupt)?
                .value(),
        )?
        .to_vec();
        let retirement = match crate::promotion_cutover::current_promotion(&read)? {
            CurrentPromotion::Retired(_, retirement) => {
                let audit = read.open_table(crate::layout::AUDIT).map_err(table_error)?;
                Some(
                    audit
                        .get(
                            crate::keys::encode_audit_key(retirement.administration_sequence())
                                .as_slice(),
                        )
                        .map_err(precommit_storage_error)?
                        .ok_or_else(corrupt)?
                        .value()
                        .to_vec(),
                )
            }
            _ => None,
        };
        Ok(ConvertedRecordsV1 {
            cut_receipt,
            retirement,
        })
    }

    /// Decision 10 (vi): the complete validation of everything at and above
    /// the cut anchor and of every kept namespace, through the ordinary
    /// source validation the release runs at start, with the catalog V2 rows
    /// below the cut excluded from the V3 chain and bound to it instead: the
    /// row directly below the anchor must be the fact's predecessor tail.
    pub fn validate_converted(
        &self,
        inputs: StartupValidationInputs,
        cancellation: Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<(), StorageError> {
        {
            let file = self.held_file()?;
            let engine = InspectionEngine::open(&file)?;
            let read = engine.begin_read()?;
            let _below = crate::changelog_v3_roots::ConvertedPredecessorRowsScopeV1::enter();
            let history =
                crate::changelog_v3_roots::validate_retained_history(&read)?.ok_or_else(corrupt)?;
            let audit = read.open_table(crate::layout::AUDIT).map_err(table_error)?;
            let predecessor =
                crate::native_source_fresh::cut::read_cut_predecessor(&audit, history)?
                    .ok_or_else(corrupt)?;
            let table = read
                .open_table(crate::changelog_v3_activation::HISTORY)
                .map_err(table_error)?;
            let below = table
                .get(predecessor.tail().sequence().get().to_be_bytes().as_slice())
                .map_err(precommit_storage_error)?
                .ok_or_else(corrupt)?;
            let summary = crate::history_stub::resolve_history_summary(below.value())?;
            summary
                .validate_terminal_receipt(predecessor)
                .map_err(|_| corrupt())?;
        }
        let _below = crate::changelog_v3_roots::ConvertedPredecessorRowsScopeV1::enter();
        crate::startup::validate_for_conversion(&self.database, None, inputs, cancellation)
    }
}

/// One saga converted to its V2 row: its key, the row it replaces, and the
/// new row.
fn converted_row(
    read: &redb::ReadTransaction,
    saga: riffdb_types::StoredSagaInstanceV2,
    before: Option<Vec<u8>>,
) -> Result<SagaRowChangeV1, StorageError> {
    let key = saga.saga_id().as_bytes().to_vec();
    let converted = crate::saga_conversion::convert_saga_row_for_conversion(read, saga)?;
    let (encoded_key, after) = crate::saga_conversion::encode_saga_row_for_conversion(&converted)?;
    if encoded_key != key || before.as_deref() == Some(after.as_slice()) {
        return Err(corrupt());
    }
    Ok((key, before, after))
}

/// A saga row's key, the row it replaces, and its V2 row.
type SagaRowChangeV1 = (Vec<u8>, Option<Vec<u8>>, Vec<u8>);

/// Commits one bounded batch of converted saga rows under
/// `StorageFormatMigration`; an empty batch commits nothing.
fn commit_saga_batch(
    database: &redb::Database,
    batch: &[SagaRowChangeV1],
    edge: &dyn Fn(&'static str),
) -> Result<u64, StorageError> {
    if batch.is_empty() {
        return Ok(0);
    }
    let mut transaction = database
        .begin_write()
        .map_err(crate::error::transaction_error)?;
    transaction.set_two_phase_commit(true);
    transaction
        .set_durability(redb::Durability::Immediate)
        .map_err(|_| invariant())?;
    let history = crate::changelog_v3_roots::read_checkpoint_roots_for_write(&transaction)?
        .ok_or_else(corrupt)?;
    let namespace = AuthoritativeNamespaceV1::ApplicationInstallationCampaigns;
    let mut mutations = Vec::with_capacity(batch.len());
    for (key, before, after) in batch {
        mutations.push(
            match before {
                Some(before) => AuthoritativeMutationV3::replace(namespace, key, before, after),
                None => AuthoritativeMutationV3::put(namespace, key, None, after),
            }
            .map_err(|_| invariant())?,
        );
    }
    crate::native_source_fresh::cut::stage_storage_format_migration(
        &transaction,
        history,
        mutations,
    )?;
    edge("sagas-staged");
    transaction.commit().map_err(crate::error::commit_error)?;
    edge("sagas-committed");
    u64::try_from(batch.len()).map_err(|_| invariant())
}
