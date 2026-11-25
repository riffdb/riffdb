//! Test evidence only: forgeries of a catalog V3 lossless switchover's
//! field-17 reference and of its stored control sequence, for the real-daemon
//! tests that prove each is refused where ADR-0395 decision 3 checks it. No
//! production path reaches this module; it exists only under the
//! non-default `test-fixtures` feature.

use crate::error::{codec_error, precommit_storage_error, storage_error, table_error};
use crate::promotion_cutover::{corrupt, decode_control};
use redb::{ReadableDatabase as _, ReadableTable as _};
use riffdb_storage_api::{
    AuthoritativeNamespaceV1, AuthoritativeTransactionV3, PromotionIncarnationFactReferenceV1,
    StorageError, StorageErrorKind, StoredPromotionAdministrationV1,
};
use riffdb_types::{AdministrationSequence, ProjectionSourceWorkingBudgetV1};
use std::path::Path;

/// Audit rows a fixture copies at most; the drills write far fewer.
const MAX_FIXTURE_AUDIT_ROWS: usize = 65_536;

/// One forgery of the control row at a switchover anchor.
#[derive(Clone, Copy, Debug)]
pub enum SwitchoverControlForgeryV1 {
    /// Field 17 replaced by this reference; every other field kept.
    Reference(PromotionIncarnationFactReferenceV1),
    /// The stored control sequence moved one row later, implying four items.
    ShiftedControlSequence,
}

fn unavailable() -> StorageError {
    storage_error(StorageErrorKind::Unavailable)
}

/// SHA-256 of the complete canonical envelope a stopped store retains in its
/// Audit row at `sequence`, or `None` when no row is there.
pub fn audit_row_digest_fixture(
    database_path: &Path,
    sequence: AdministrationSequence,
) -> Result<Option<[u8; 32]>, StorageError> {
    let database = redb::ReadOnlyDatabase::open(database_path).map_err(|_| unavailable())?;
    let read = database
        .begin_read()
        .map_err(crate::error::transaction_error)?;
    let audit = read.open_table(crate::layout::AUDIT).map_err(table_error)?;
    Ok(audit
        .get(crate::keys::encode_audit_key(sequence).as_slice())
        .map_err(precommit_storage_error)?
        .map(|row| crate::native_source_fresh::inheritance::canonical_envelope_digest(row.value())))
}

/// Runs the cold source open's anchor-control walk over a stopped store's
/// retained Audit rows at its current history anchor, with the anchor's
/// control row replaced by `forgery` when one is given. The store itself is
/// only read: the rows are copied into an in-memory engine first.
pub fn resolve_anchor_control_fixture(
    database_path: &Path,
    forgery: Option<SwitchoverControlForgeryV1>,
) -> Result<(), StorageError> {
    let database = redb::ReadOnlyDatabase::open(database_path).map_err(|_| unavailable())?;
    let read = database
        .begin_read()
        .map_err(crate::error::transaction_error)?;
    let history = crate::changelog_v3_roots::read_checkpoint_roots_for_registry_completion(&read)?
        .ok_or_else(corrupt)?;
    let overlay = redb::Database::builder()
        .create_with_backend(redb::backends::InMemoryBackend::new())
        .map_err(|_| unavailable())?;
    let write = overlay
        .begin_write()
        .map_err(crate::error::transaction_error)?;
    {
        let mut copy = write
            .open_table(crate::layout::AUDIT)
            .map_err(table_error)?;
        let audit = read.open_table(crate::layout::AUDIT).map_err(table_error)?;
        for (index, entry) in audit.iter().map_err(precommit_storage_error)?.enumerate() {
            if index >= MAX_FIXTURE_AUDIT_ROWS {
                return Err(unavailable());
            }
            let (key, value) = entry.map_err(precommit_storage_error)?;
            copy.insert(key.value(), value.value())
                .map_err(precommit_storage_error)?;
        }
        if let Some(forgery) = forgery {
            let success = history
                .anchor()
                .frontier()
                .administration()
                .ok_or_else(corrupt)?;
            let control = AdministrationSequence::new(success.get() - 1).ok_or_else(corrupt)?;
            let key = crate::keys::encode_audit_key(control);
            let encoded = copy
                .get(key.as_slice())
                .map_err(precommit_storage_error)?
                .ok_or_else(corrupt)?
                .value()
                .to_vec();
            let forged = match forgery {
                SwitchoverControlForgeryV1::Reference(reference) => {
                    encode(&forged_record(&encoded, reference)?)?
                }
                SwitchoverControlForgeryV1::ShiftedControlSequence => {
                    riffdb_storage_api::proto_codec::shift_promotion_control_sequence_v2_fixture(
                        &encoded,
                    )
                    .map_err(codec_error)?
                }
            };
            copy.insert(key.as_slice(), forged.as_slice())
                .map_err(precommit_storage_error)?;
        }
    }
    write.commit().map_err(crate::error::commit_error)?;
    let read = overlay
        .begin_read()
        .map_err(crate::error::transaction_error)?;
    let audit = read.open_table(crate::layout::AUDIT).map_err(table_error)?;
    crate::native_source_fresh::inheritance::read_anchor_control(
        &audit,
        history.anchor(),
        &ProjectionSourceWorkingBudgetV1::new(),
    )
    .map(drop)
}

/// The exact switchover anchor receipt `encoded` rebuilt around a control
/// record whose field 17 is `reference`: a self-consistent receipt that only
/// the demotion's own minting-fact check can refuse.
pub fn forge_switchover_anchor_receipt_fixture(
    encoded: &[u8],
    reference: PromotionIncarnationFactReferenceV1,
) -> Result<Vec<u8>, StorageError> {
    let receipt = AuthoritativeTransactionV3::decode(encoded).map_err(|_| corrupt())?;
    let control = receipt
        .mutations()
        .iter()
        .filter(|mutation| mutation.namespace() == AuthoritativeNamespaceV1::Audit)
        .filter_map(|mutation| mutation.value())
        .find(|value| matches!(decode_control(value), Ok(Some(_))))
        .ok_or_else(corrupt)?;
    crate::promotion_cutover::receipt(&forged_record(control, reference)?)?
        .encode()
        .map_err(|_| corrupt())
}

fn forged_record(
    encoded: &[u8],
    reference: PromotionIncarnationFactReferenceV1,
) -> Result<StoredPromotionAdministrationV1, StorageError> {
    let record = decode_control(encoded)?.ok_or_else(corrupt)?;
    StoredPromotionAdministrationV1::from_catalog_bound_canonical_parts(
        record.administration_sequence(),
        record.attempt().clone(),
        record.timestamp(),
        record.ingress(),
        Some(reference),
    )
    .map_err(|_| corrupt())
}

fn encode(record: &StoredPromotionAdministrationV1) -> Result<Vec<u8>, StorageError> {
    Ok(
        riffdb_storage_api::proto_codec::encode_promotion_administration(record)
            .map_err(codec_error)?
            .as_bytes()
            .to_vec(),
    )
}
