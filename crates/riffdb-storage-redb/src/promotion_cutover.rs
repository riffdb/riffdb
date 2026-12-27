//! Exact physical promotion evidence. This module grants no runtime authority.
use crate::error::{codec_error, precommit_storage_error, storage_error};
use crate::source_validation_read::{PointRead, ReceiptRead};
use redb::ReadableTable as _;
use riffdb_storage_api::{
    AuthoritativeMutationV3 as Mutation, AuthoritativeNamespaceV1 as N,
    AuthoritativeTransactionBindingV3, AuthoritativeTransactionV3, ChangelogAttributionV3,
    ChangelogHistoryPointV3, ChangelogHistoryStateV3, ChangelogTransactionSequence,
    DurableCodecErrorKind, StorageError, StorageErrorKind,
    StoredPromotionAdministrationV1 as Record,
    StoredPromotionRetirementAdministrationV1 as Retirement, proto_codec::*,
};

pub(crate) fn corrupt() -> StorageError {
    storage_error(StorageErrorKind::CorruptData)
}

/// An ordinary source open is permitted when the lineage was not created by a
/// discoverable promotion, or when it holds the exact, single retirement of its
/// promotion control row (ADR-0379 decision 5). An unretired current-lineage
/// promotion is never an ordinary source-open path: it needs the exclusive
/// owner's exact external reconciliation. Anything that claims to retire the
/// control row without matching it exactly is corruption. This check precedes
/// journal recovery and writer construction, including when all ledger files
/// were lost.
pub(crate) fn require_reconciled_source_open(
    transaction: &redb::ReadTransaction,
) -> Result<(), StorageError> {
    match current_promotion(transaction)? {
        CurrentPromotion::None | CurrentPromotion::Retired(..) => Ok(()),
        CurrentPromotion::Unretired(_) => Err(storage_error(StorageErrorKind::Unavailable)),
    }
}

pub(crate) const RETIREMENT_RECORD_TYPE: &str =
    "riffdb.storage.v1.StoredPromotionRetirementAdministrationV1";

/// A promotion request owns its start and terminal service audits and at most
/// one retirement (ADR-0379 decision 5). A fourth request-index entry is
/// corruption, so a lookup never reads more than this many rows.
pub(crate) const MAX_PROMOTION_REQUEST_INDEX_ROWS: usize = 3;

/// The current-lineage promotion and whether its lineage retired it.
#[derive(Clone, Eq, PartialEq)]
#[expect(
    clippy::large_enum_variant,
    reason = "a short-lived private discovery result, matched once per open"
)]
pub(crate) enum CurrentPromotion {
    /// This lineage was not created by a discoverable promotion.
    None,
    /// The promotion control row has no retirement record.
    Unretired(Record),
    /// Exactly one retirement record matches the control row.
    Retired(Record, Retirement),
}

/// Bounded discovery: the control row from the immutable anchor, then at most
/// three request-index rows and one Audit point read per row. A record that
/// claims to retire the control row without matching it exactly is corruption.
pub(crate) fn current_promotion(
    transaction: &redb::ReadTransaction,
) -> Result<CurrentPromotion, StorageError> {
    use crate::error::table_error;
    let Some((record, current)) = current_record_and_lineage(transaction)? else {
        return Ok(CurrentPromotion::None);
    };
    let audit = transaction
        .open_table(crate::layout::AUDIT)
        .map_err(table_error)?;
    let index = match transaction.open_table(crate::layout::AUDIT_BY_REQUEST) {
        Ok(index) => index,
        Err(redb::TableError::TableDoesNotExist(_)) => {
            return Ok(CurrentPromotion::Unretired(record));
        }
        Err(error) => return Err(table_error(error)),
    };
    Ok(match retirement_of(&record, &audit, &index)? {
        // The retirement is written under the promotion's lineage, which the
        // current lineage is or continues by epoch steps (ADR-0403 decision 1).
        Some(retirement) if retirement.lineage().continues_into(current) => {
            CurrentPromotion::Retired(record, retirement)
        }
        Some(_) => return Err(corrupt()),
        None => CurrentPromotion::Unretired(record),
    })
}

/// The only retirement of `control`, found through the promotion's request
/// index: at most three index rows and one Audit point read per row, plus one
/// read of the control row so the digest covers its retained bytes. Any
/// retirement under that request that does not match `control` exactly, a
/// second one, or one at or before the promotion's terminal audit is corruption.
pub(crate) fn retirement_of(
    control: &Record,
    audit: &impl redb::ReadableTable<&'static [u8], &'static [u8]>,
    index: &impl redb::ReadableTable<&'static [u8], &'static [u8]>,
) -> Result<Option<Retirement>, StorageError> {
    let stored_control = audit
        .point(crate::keys::encode_audit_key(control.administration_sequence()).as_slice())?
        .ok_or_else(corrupt)?;
    let request = control.attempt().request_id();
    let prefix = crate::keys::encode_audit_by_request_prefix(request);
    let mut found = None;
    let rows = index
        .range((
            std::ops::Bound::Included(prefix.as_slice()),
            std::ops::Bound::Unbounded,
        ))
        .map_err(precommit_storage_error)?;
    for (visited, row) in rows.enumerate() {
        let (key, _) = row.map_err(precommit_storage_error)?;
        if !key.value().starts_with(prefix.as_slice()) {
            break;
        }
        if visited == MAX_PROMOTION_REQUEST_INDEX_ROWS {
            return Err(corrupt());
        }
        let (indexed_request, sequence) =
            crate::keys::decode_audit_by_request_key(key.value()).map_err(|_| corrupt())?;
        if indexed_request != request {
            return Err(corrupt());
        }
        let Some(row) = audit.point(crate::keys::encode_audit_key(sequence).as_slice())? else {
            return Err(corrupt());
        };
        if riffdb_proto::durable::readable_record_registry().peek_compact_record_type(&row)
            != Some(RETIREMENT_RECORD_TYPE)
        {
            continue;
        }
        let decoded = decode_promotion_retirement_administration_v1(&row).map_err(codec_error)?;
        let retirement = *decoded.value();
        if found.is_some()
            || retirement.administration_sequence() != sequence
            || !retirement.retires(control, &stored_control)
        {
            return Err(corrupt());
        }
        found = Some(retirement);
    }
    Ok(found)
}

/// Whether `retirement` is the exact and only retirement of the promotion
/// control row it names, under the closed request-index shape. Structural
/// validators use this for a record of any lineage retained in the Audit table.
pub(crate) fn retirement_is_exact(
    retirement: &Retirement,
    audit: &impl redb::ReadableTable<&'static [u8], &'static [u8]>,
    index: &impl redb::ReadableTable<&'static [u8], &'static [u8]>,
) -> Result<bool, StorageError> {
    let Some(stored_control) =
        audit.point(crate::keys::encode_audit_key(retirement.control_sequence()).as_slice())?
    else {
        return Ok(false);
    };
    let control = match decode_control(&stored_control) {
        Ok(Some(control)) => control,
        Ok(None) | Err(_) => return Ok(false),
    };
    if control.attempt().request_id() != retirement.request_id() {
        return Ok(false);
    }
    match retirement_of(&control, audit, index) {
        Ok(found) => Ok(found.as_ref() == Some(retirement)),
        Err(error) if error.kind() == StorageErrorKind::CorruptData => Ok(false),
        Err(error) => Err(error),
    }
}

/// Decodes a promotion control row of either catalog's revision, or `None`
/// for any other registered record type.
pub(crate) fn decode_control(encoded: &[u8]) -> Result<Option<Record>, StorageError> {
    match decode_promotion_administration(encoded) {
        Ok(record) => Ok(Some(record.value().clone())),
        Err(error) if error.kind() == DurableCodecErrorKind::UnexpectedRecordType => Ok(None),
        Err(error) => Err(codec_error(error)),
    }
}

/// Bounded original-control discovery only. The returned decoded record does
/// not prove the external attempt, current source validity or readiness.
pub(crate) fn current_record(
    transaction: &redb::ReadTransaction,
) -> Result<Option<Record>, StorageError> {
    Ok(current_record_and_lineage(transaction)?.map(|(record, _)| record))
}

/// [`current_record`] with the current lineage it was matched against.
fn current_record_and_lineage(
    transaction: &redb::ReadTransaction,
) -> Result<Option<(Record, riffdb_storage_api::ChangelogLineageV3)>, StorageError> {
    use crate::{
        error::table_error,
        layout::{AUDIT, META},
    };
    let meta = match transaction.open_table(META) {
        Ok(meta) => meta,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(error) => return Err(table_error(error)),
    };
    let Some(row) = meta
        .get(
            N::ChangelogHistoryState
                .metadata_key()
                .ok_or_else(corrupt)?,
        )
        .map_err(precommit_storage_error)?
    else {
        return Ok(None);
    };
    let current = *decode_changelog_history_state_v3(row.value())
        .map_err(codec_error)?
        .value();
    let catalog = current.lineage().catalog_digest();
    if catalog != riffdb_storage_api::AuthoritativeStateCatalogV3.digest() {
        return Ok(None);
    }
    let audit = transaction.open_table(AUDIT).map_err(table_error)?;
    let named = current;
    // A promotion's anchor covers exactly start/control/success, so its control
    // key is determined by the retained anchor even after history reclamation.
    // This is one bounded lookup, preserving the existing V1 CLEAN open path.
    let Some(sequence) = named
        .anchor()
        .frontier()
        .administration()
        .filter(|last| last.get() >= 3)
        .and_then(|last| riffdb_types::AdministrationSequence::new(last.get() - 1))
    else {
        return Ok(None);
    };
    let Some(value) = audit
        .get(crate::keys::encode_audit_key(sequence).as_slice())
        .map_err(precommit_storage_error)?
    else {
        return Ok(None);
    };
    // Catalog V2 writes promotion revision 1 and catalog V3 revision 2
    // (ADR-0325 decision 2); the outer record identity selects the decoder.
    // The published lineage is the lineage the promotion's anchor created;
    // epoch steps after that anchor raise the store's epoch without moving
    // the anchor (ADR-0403 decisions 1 and 10).
    let published = named.lineage();
    let lineage = current.lineage();
    let Some(record) = decode_control(value.value())?.filter(|record| {
        record
            .attempt()
            .selection()
            .is_some_and(|selection| selection.published_lineage().continues_into(published))
    }) else {
        return Ok(None);
    };
    // The promotion is current only when the history its anchor established
    // has the store's anchor, as validation requires (`observe`,
    // `validate_record`); a step moves the lineage, never the anchor.
    if history_in(&record, &audit)?.anchor() != current.anchor() {
        return Ok(None);
    }
    Ok(Some((record, lineage)))
}

/// Reconstructs every new administration row and secondary index of a
/// promotion whose anchor carries no inheritance fact: a catalog V2 promotion
/// or a catalog V3 lossless switchover. A catalog V3 promotion that mints an
/// incarnation needs its exact inheritance fact; see [`receipt_with`].
pub(crate) fn receipt(record: &Record) -> Result<AuthoritativeTransactionV3, StorageError> {
    receipt_with(record, None)
}

/// [`receipt`] for a promotion read from a store: a catalog V3 promotion that
/// mints an incarnation reconstructs its anchor from the inheritance fact
/// retained at its inheritance sequence (ADR-0326 decision 15).
pub(crate) fn receipt_in(
    record: &Record,
    audit: &impl PointRead,
) -> Result<AuthoritativeTransactionV3, StorageError> {
    match record.inheritance_sequence() {
        None => receipt_with(record, None),
        Some(sequence) => {
            let fact = audit
                .point(crate::keys::encode_audit_key(sequence).as_slice())?
                .ok_or_else(corrupt)?;
            receipt_with(record, Some(&fact))
        }
    }
}

/// The closed Promotion anchor recipe. Catalog V2 and a catalog V3 lossless
/// switchover write start, control and success with their request-index rows
/// and the administration allocator. A catalog V3 promotion that mints an
/// incarnation also writes its inheritance fact `fact` first and attributes
/// every stamp the new incarnation changes: the incarnation, the source
/// allocator at `Next(1)` and a rebound watermark (ADR-0326 decisions 13 and
/// 15, ADR-0325 decision 9). The lineage stamp and watermark rebind establish
/// the anchor's initial snapshot; they are not predecessor-lineage replay.
pub(crate) fn receipt_with(
    record: &Record,
    fact: Option<&[u8]>,
) -> Result<AuthoritativeTransactionV3, StorageError> {
    let selection = record.attempt().selection().ok_or_else(corrupt)?;
    let lineage = selection.published_lineage();
    let catalog_v3 =
        lineage.catalog_digest() == riffdb_storage_api::AuthoritativeStateCatalogV3.digest();
    let mut mutations = Vec::with_capacity(12);
    let control = encode_promotion_administration(record).map_err(codec_error)?;
    mutations.push(
        Mutation::put(
            N::Audit,
            &crate::keys::encode_audit_key(record.administration_sequence()),
            None,
            control.as_bytes(),
        )
        .map_err(|_| corrupt())?,
    );
    for audit in record.service_audits().map_err(|_| corrupt())? {
        let encoded = encode_service_audit_record_v3(&audit).map_err(codec_error)?;
        mutations.push(
            Mutation::put(
                N::Audit,
                &crate::keys::encode_audit_key(audit.administration_sequence()),
                None,
                encoded.as_bytes(),
            )
            .map_err(|_| corrupt())?,
        );
        let index = encode_service_audit_request_index_v1(StoredServiceAuditRequestIndexV1::new(
            audit.request_id(),
            audit.administration_sequence(),
        ))
        .map_err(codec_error)?;
        mutations.push(
            Mutation::put(
                N::AuditByRequest,
                &crate::keys::encode_audit_by_request_key(
                    audit.request_id(),
                    audit.administration_sequence(),
                ),
                None,
                index.as_bytes(),
            )
            .map_err(|_| corrupt())?,
        );
    }
    // The allocator preimage is the first item this promotion assigns: its
    // inheritance fact when it mints an incarnation, else its start.
    let first = record
        .inheritance_sequence()
        .unwrap_or(record.started_sequence());
    let before = encode_administration_sequence_allocator_v1(
        riffdb_storage_api::AdministrationSequenceAllocator::next(first),
    )
    .map_err(codec_error)?;
    let after = encode_administration_sequence_allocator_v1(record.next_administration())
        .map_err(codec_error)?;
    mutations.push(
        Mutation::replace(
            N::NextAdministrationSequence,
            crate::layout::META_ADMINISTRATION_SEQUENCE.as_bytes(),
            before.as_bytes(),
            after.as_bytes(),
        )
        .map_err(|_| corrupt())?,
    );
    let (predecessor, sequence, prior_history_hash) = if selection.is_lossless_switchover() {
        (
            Some(selection.applied().sequence()),
            selection
                .applied()
                .sequence()
                .checked_next()
                .ok_or_else(corrupt)?,
            selection.applied().history_hash(),
        )
    } else {
        (
            None,
            ChangelogTransactionSequence::new(1).ok_or_else(corrupt)?,
            [0; 32],
        )
    };
    let binding = AuthoritativeTransactionBindingV3 {
        database_id: lineage.database_id(),
        history_incarnation: lineage.history_incarnation(),
        predecessor,
        sequence,
        predecessor_frontier: selection.applied().frontier(),
        covered_frontier: record.covered_frontier(),
        prior_history_hash,
    };
    match (catalog_v3 && record.inheritance_sequence().is_some(), fact) {
        (true, Some(encoded)) => {
            mutations.extend(inheritance_mutations(record, binding, encoded)?);
        }
        (false, None) => {}
        _ => return Err(corrupt()),
    }
    mutations.sort_by(|a, b| (a.namespace(), a.key()).cmp(&(b.namespace(), b.key())));
    AuthoritativeTransactionV3::new_for_catalog(
        binding,
        ChangelogAttributionV3::Promotion,
        mutations,
        lineage.catalog_digest(),
    )
    .map_err(|_| corrupt())
}

/// A catalog V3 `Fork` anchor read from its bytes alone (ADR-0410 decision
/// 2): the inheritance fact it writes names the predecessor history whose
/// tail it continues, and the lineage it starts.
pub(crate) struct ForkAnchor {
    pub(crate) predecessor: ChangelogHistoryStateV3,
    pub(crate) successor: riffdb_storage_api::ChangelogLineageV3,
    pub(crate) point: ChangelogHistoryPointV3,
}

/// Checks that `receipt` is exactly the canonical anchor of a catalog V3
/// promotion that minted an incarnation: a `Promotion` at sequence 1 with no
/// predecessor, rebuilt byte for byte from the control record and the
/// inheritance fact it carries (F-08, ADR-0326 decision 15), so no other
/// mutation can ride on it.
pub(crate) fn fork_anchor(
    receipt: &AuthoritativeTransactionV3,
) -> Result<ForkAnchor, StorageError> {
    let binding = receipt.binding();
    if receipt.attribution() != ChangelogAttributionV3::Promotion
        || binding.predecessor.is_some()
        || binding.sequence.get() != 1
    {
        return Err(corrupt());
    }
    let record = receipt
        .mutations()
        .iter()
        .filter(|mutation| mutation.namespace() == N::Audit)
        .find_map(|mutation| {
            mutation
                .value()
                .and_then(|bytes| decode_promotion_administration(bytes).ok())
                .map(|decoded| decoded.value().clone())
        })
        .ok_or_else(corrupt)?;
    let sequence = record.inheritance_sequence().ok_or_else(corrupt)?;
    let audit_put = |key: &[u8]| {
        receipt
            .mutations()
            .iter()
            .find(|mutation| mutation.namespace() == N::Audit && mutation.key() == key)
            .and_then(Mutation::value)
    };
    let fact = audit_put(crate::keys::encode_audit_key(sequence).as_slice()).ok_or_else(corrupt)?;
    if *receipt != receipt_with(&record, Some(fact))? {
        return Err(corrupt());
    }
    let budget = riffdb_types::ProjectionSourceWorkingBudgetV1::new();
    let decoded = decode_source_inheritance_admitted_v1(fact, &budget).map_err(|_| corrupt())?;
    let parts = decoded.value().parts();
    let selection = record.attempt().selection().ok_or_else(corrupt)?;
    if selection.is_lossless_switchover()
        || parts.successor_lineage != selection.published_lineage()
    {
        return Err(corrupt());
    }
    Ok(ForkAnchor {
        predecessor: parts.predecessor_history,
        successor: parts.successor_lineage,
        point: ChangelogHistoryPointV3::from_receipt(receipt).map_err(|_| corrupt())?,
    })
}

/// Checks that `encoded` is exactly the inheritance fact of `record`'s
/// promotion anchor `binding` and returns the anchor mutations it carries.
fn inheritance_mutations(
    record: &Record,
    binding: AuthoritativeTransactionBindingV3,
    encoded: &[u8],
) -> Result<Vec<Mutation>, StorageError> {
    use crate::native_source_fresh::inheritance;
    let selection = record.attempt().selection().ok_or_else(corrupt)?;
    if encoded.is_empty() || encoded.len() > inheritance::INHERITANCE_CAP {
        return Err(corrupt());
    }
    let budget = riffdb_types::ProjectionSourceWorkingBudgetV1::new();
    let decoded = decode_source_inheritance_admitted_v1(encoded, &budget).map_err(|_| corrupt())?;
    let fact = decoded.value();
    let parts = fact.parts();
    if parts.cause != riffdb_storage_api::SourceInheritanceCauseV1::Promotion
        || Some(parts.administration_sequence) != record.inheritance_sequence()
        || parts.successor_lineage != selection.published_lineage()
        || parts.predecessor_history.lineage() != selection.evidence().source_history().lineage()
        || parts.predecessor_history.tail() != selection.applied()
        || parts.anchor_binding != binding
        || parts.authorized_selection != inheritance::promotion_selection_commitment(selection)?
        || !parts.witnesses.is_empty()
    {
        return Err(corrupt());
    }
    inheritance::inheritance_anchor_mutations(fact, encoded).map_err(|_| corrupt())
}

/// Canonical reconstruction of the complete immutable retirement receipt
/// (ADR-0379 decision 3): exactly the Audit row, its request-index row and the
/// administration allocator advance, under the closed catalog V3 attribution
/// `PromotionRetirement`. Any other mutation under that attribution, or the
/// record under any other attribution, cannot reconstruct to these bytes.
pub(crate) fn retirement_receipt(
    record: &Retirement,
) -> Result<AuthoritativeTransactionV3, StorageError> {
    let lineage = record.lineage();
    let allocator =
        riffdb_storage_api::AdministrationSequenceAllocator::next(record.administration_sequence());
    let allocated = allocator.allocate_one().map_err(|_| corrupt())?;
    let encoded = encode_promotion_retirement_administration_v1(record).map_err(codec_error)?;
    let index = encode_service_audit_request_index_v1(StoredServiceAuditRequestIndexV1::new(
        record.request_id(),
        record.administration_sequence(),
    ))
    .map_err(codec_error)?;
    let before = encode_administration_sequence_allocator_v1(allocator).map_err(codec_error)?;
    let after =
        encode_administration_sequence_allocator_v1(allocated.next()).map_err(codec_error)?;
    let mut mutations = vec![
        Mutation::put(
            N::Audit,
            &crate::keys::encode_audit_key(record.administration_sequence()),
            None,
            encoded.as_bytes(),
        )
        .map_err(|_| corrupt())?,
        Mutation::put(
            N::AuditByRequest,
            &crate::keys::encode_audit_by_request_key(
                record.request_id(),
                record.administration_sequence(),
            ),
            None,
            index.as_bytes(),
        )
        .map_err(|_| corrupt())?,
        Mutation::replace(
            N::NextAdministrationSequence,
            crate::layout::META_ADMINISTRATION_SEQUENCE.as_bytes(),
            before.as_bytes(),
            after.as_bytes(),
        )
        .map_err(|_| corrupt())?,
    ];
    mutations.sort_by(|a, b| (a.namespace(), a.key()).cmp(&(b.namespace(), b.key())));
    AuthoritativeTransactionV3::new_for_catalog(
        AuthoritativeTransactionBindingV3 {
            database_id: lineage.database_id(),
            history_incarnation: lineage.history_incarnation(),
            predecessor: Some(record.observed().sequence()),
            sequence: record
                .observed()
                .sequence()
                .checked_next()
                .ok_or_else(corrupt)?,
            predecessor_frontier: record.observed().frontier(),
            covered_frontier: riffdb_types::DualFrontier::new(
                record.observed().frontier().application(),
                Some(record.administration_sequence()),
            ),
            prior_history_hash: record.observed().history_hash(),
        },
        ChangelogAttributionV3::PromotionRetirement,
        mutations,
        lineage.catalog_digest(),
    )
    .map_err(|_| corrupt())
}

/// The closed shape of attribution `PromotionRetirement` (ADR-0379 decision 3),
/// checked for every such retained receipt whether or not the audit walk meets
/// a retirement row: its Audit put decodes as a retirement of the retained
/// chain's database and incarnation at no later epoch than the chain's, and
/// the receipt is exactly that retirement's canonical receipt. Writers retire
/// a promotion only in its own lineage, and a switchover and back keeps the
/// incarnation, so an earlier epoch is a retained earlier promotion; no writer
/// rebinds a retirement into another incarnation. Returns the retired lineage,
/// by which the retained walk orders receipts.
pub(crate) fn validate_retirement_receipt(
    receipt: &AuthoritativeTransactionV3,
    retained: ChangelogHistoryStateV3,
) -> Result<riffdb_storage_api::ChangelogLineageV3, StorageError> {
    if receipt.attribution() != ChangelogAttributionV3::PromotionRetirement {
        return Err(corrupt());
    }
    let audit = riffdb_storage_api::AuthoritativeNamespaceV3::from(N::Audit);
    let mut puts = receipt
        .mutations()
        .iter()
        .filter(|mutation| mutation.namespace() == audit);
    let (Some(put), None) = (puts.next(), puts.next()) else {
        return Err(corrupt());
    };
    let decoded = decode_promotion_retirement_administration_v1(put.value().ok_or_else(corrupt)?)
        .map_err(|_| corrupt())?;
    let record = decoded.value();
    let lineage = record.lineage();
    let chain = retained.lineage();
    if lineage.database_id() != chain.database_id()
        || lineage.history_incarnation() != chain.history_incarnation()
        || lineage.leadership_epoch() > chain.leadership_epoch()
    {
        return Err(corrupt());
    }
    let expected = retirement_receipt(record)?;
    if receipt.encode().map_err(|_| corrupt())? != expected.encode().map_err(|_| corrupt())? {
        return Err(corrupt());
    }
    Ok(lineage)
}

/// Encodes the canonical `AuthoritativeTransactionV3` anchor receipt and point
/// produced by a committed promotion (`ADR-0353` Decision 3 lossless handoff).
pub fn encode_committed_promotion_anchor_receipt(
    record: &Record,
) -> Result<(ChangelogHistoryPointV3, Vec<u8>), StorageError> {
    let tx = receipt(record)?;
    let point = ChangelogHistoryPointV3::from_receipt(&tx).map_err(|_| corrupt())?;
    let encoded = tx.encode().map_err(|_| corrupt())?;
    Ok((point, encoded))
}

/// Test oracle: the initial cutover history of `record` in the store `read`
/// sees (a catalog V3 failover needs its retained inheritance fact).
#[cfg(test)]
pub(crate) fn stored_history(
    read: &redb::ReadTransaction,
    record: &Record,
) -> ChangelogHistoryStateV3 {
    history_in(record, &read.open_table(crate::layout::AUDIT).unwrap()).unwrap()
}

/// Test oracle: the history a reconciled promotion leaves. Catalog V3 retires
/// the promotion as its last step (ADR-0379 decision 4), one transaction past
/// the anchor; catalog V2 keeps the initial cutover roots.
#[cfg(test)]
pub(crate) fn reconciled_history(
    read: &redb::ReadTransaction,
    record: &Record,
) -> ChangelogHistoryStateV3 {
    let initial = stored_history(read, record);
    if initial.lineage().catalog_digest()
        != riffdb_storage_api::AuthoritativeStateCatalogV3.digest()
    {
        return initial;
    }
    let audit = read.open_table(crate::layout::AUDIT).unwrap();
    let index = read.open_table(crate::layout::AUDIT_BY_REQUEST).unwrap();
    let retirement = retirement_of(record, &audit, &index)
        .unwrap()
        .expect("a reconciled catalog V3 promotion is retired");
    let retired = initial
        .advance(&retirement_receipt(&retirement).unwrap())
        .unwrap();
    // ADR-0441 decision 2: after PromotionRetirement, an in-process validated
    // fork promotion commits one ValidatedPrefixCheckpoint transaction stamping
    // CompleteRegistryValidation for the promoted incarnation.
    if let Some(next_seq) = retired.tail().sequence().checked_next()
        && let Ok(history_table) = read.open_table(crate::changelog_v3_activation::HISTORY)
        && let Some(raw) = history_table
            .get(next_seq.get().to_be_bytes().as_slice())
            .unwrap()
    {
        let receipt = riffdb_storage_api::AuthoritativeTransactionV3::decode(raw.value()).unwrap();
        if receipt.attribution()
            == riffdb_storage_api::ChangelogAttributionV3::ValidatedPrefixCheckpoint
        {
            return retired.advance(&receipt).unwrap();
        }
    }
    retired
}

/// [`history`] for a promotion read from a store (see [`receipt_in`]).
pub(crate) fn history_in(
    record: &Record,
    audit: &impl PointRead,
) -> Result<ChangelogHistoryStateV3, StorageError> {
    history_of(record, &receipt_in(record, audit)?)
}

/// The initial history state a promotion's anchor receipt establishes.
pub(crate) fn history_of(
    record: &Record,
    receipt: &AuthoritativeTransactionV3,
) -> Result<ChangelogHistoryStateV3, StorageError> {
    let point = ChangelogHistoryPointV3::from_receipt(receipt).map_err(|_| corrupt())?;
    let lineage = record
        .attempt()
        .selection()
        .ok_or_else(corrupt)?
        .published_lineage();
    // The promotion anchor is a boundary at the published epoch.
    ChangelogHistoryStateV3::new(lineage, point, point, point, lineage.leadership_epoch())
        .map_err(|_| corrupt())
}

/// Complete audit reciprocity is retained even when the physical anchor is
/// below the minimum resume point. The original anchor hash remains in roots.
pub(crate) fn validate_record(
    record: &Record,
    retained: ChangelogHistoryStateV3,
    audit: &impl PointRead,
    indexes: &impl PointRead,
    receipts: &impl ReceiptRead,
) -> Result<(), StorageError> {
    let anchor = receipt_in(record, audit)?;
    let expected = history_of(record, &anchor)?;
    if expected.lineage().database_id() != retained.lineage().database_id()
        || (
            expected.lineage().history_incarnation(),
            expected.lineage().leadership_epoch(),
        ) > (
            retained.lineage().history_incarnation(),
            retained.lineage().leadership_epoch(),
        )
        || Some(record.succeeded_sequence()) > retained.tail().frontier().administration()
    {
        return Err(corrupt());
    }
    for row in record.service_audits().map_err(|_| corrupt())? {
        let encoded = encode_service_audit_record_v3(&row).map_err(codec_error)?;
        if audit
            .point(crate::keys::encode_audit_key(row.administration_sequence()).as_slice())?
            .ok_or_else(corrupt)?
            .as_slice()
            != encoded.as_bytes()
        {
            return Err(corrupt());
        }
        let index = encode_service_audit_request_index_v1(StoredServiceAuditRequestIndexV1::new(
            row.request_id(),
            row.administration_sequence(),
        ))
        .map_err(codec_error)?;
        if indexes
            .point(
                crate::keys::encode_audit_by_request_key(
                    row.request_id(),
                    row.administration_sequence(),
                )
                .as_slice(),
            )?
            .ok_or_else(corrupt)?
            .as_slice()
            != index.as_bytes()
        {
            return Err(corrupt());
        }
    }
    // The current promotion: its lineage at the retained epoch, or its
    // anchor still the retained anchor after epoch steps (ADR-0403
    // decisions 1 and 10). Either names it, and then both must hold.
    if (
        expected.lineage().history_incarnation(),
        expected.lineage().leadership_epoch(),
    ) == (
        retained.lineage().history_incarnation(),
        retained.lineage().leadership_epoch(),
    ) || expected.anchor() == retained.anchor()
    {
        if !expected.lineage().continues_into(retained.lineage())
            || expected.anchor() != retained.anchor()
        {
            return Err(corrupt());
        }
        if retained.minimum_resume() == retained.anchor()
            && let Some(actual) = receipts.receipt(retained.anchor().sequence(), None)?
            && actual.encode().map_err(|_| corrupt())? != anchor.encode().map_err(|_| corrupt())?
        {
            return Err(corrupt());
        }
    }
    Ok(())
}

/// Does not certify a partial census; finish requires the exact audit end.
#[derive(Default)]
pub(crate) struct PromotionValidation {
    current: bool,
    /// Control rows already retired during this walk: one retirement each.
    /// Bounded by the retained promotion control rows, one per lineage.
    retired: Vec<riffdb_types::AdministrationSequence>,
}

impl PromotionValidation {
    pub(crate) fn observe(
        &mut self,
        row: (&[u8], &[u8]),
        retained: ChangelogHistoryStateV3,
        audit: &impl PointRead,
        indexes: &impl PointRead,
        receipts: &impl ReceiptRead,
    ) -> Result<(), StorageError> {
        let (key, encoded) = row;
        if riffdb_proto::durable::readable_record_registry().peek_compact_record_type(encoded)
            == Some(RETIREMENT_RECORD_TYPE)
        {
            return self.observe_retirement((key, encoded), retained, audit, indexes, receipts);
        }
        if crate::source_validation_pin::ValidationSource::is_service_audit_v3_compact_header(
            encoded,
        ) || riffdb_proto::durable::readable_record_registry()
            .peek_compact_record_type(encoded)
            .is_some_and(|record_type| {
                record_type != "riffdb.storage.v1.StoredPromotionAdministrationV1"
                    && record_type != "riffdb.storage.v1.StoredPromotionAdministrationV2"
            })
        {
            return Ok(());
        }
        let decoded = match decode_promotion_administration(encoded) {
            Ok(decoded) => decoded,
            Err(error) if error.kind() == DurableCodecErrorKind::UnexpectedRecordType => {
                return Ok(());
            }
            Err(error) => return Err(codec_error(error)),
        };
        let record = decoded.value();
        if key != crate::keys::encode_audit_key(record.administration_sequence()) {
            return Err(corrupt());
        }
        validate_record(record, retained, audit, indexes, receipts)?;
        // The current promotion is the one whose anchor is the retained
        // chain's anchor. Its anchor is a boundary at its published epoch,
        // and epoch steps after it raise the lineage's epoch without moving
        // the anchor (ADR-0403 decisions 1 and 10), so the retained lineage
        // is its lineage at that epoch or a later one.
        let promoted = history_in(record, audit)?;
        if promoted.anchor() == retained.anchor()
            && promoted.lineage().continues_into(retained.lineage())
        {
            if self.current {
                return Err(corrupt());
            }
            self.current = true;
        }
        Ok(())
    }

    /// A retained retirement of any lineage is valid only as the exact, single
    /// retirement of the control row it names, after that promotion's terminal
    /// audit, indexed under that promotion's request, and, while its original
    /// receipt is retained, carried by exactly the reconstructed receipt.
    fn observe_retirement(
        &mut self,
        row: (&[u8], &[u8]),
        retained: ChangelogHistoryStateV3,
        audit: &impl PointRead,
        indexes: &impl PointRead,
        receipts: &impl ReceiptRead,
    ) -> Result<(), StorageError> {
        let (key, encoded) = row;
        let decoded =
            decode_promotion_retirement_administration_v1(encoded).map_err(codec_error)?;
        let record = decoded.value();
        if key != crate::keys::encode_audit_key(record.administration_sequence()) {
            return Err(corrupt());
        }
        let stored_control = audit
            .point(crate::keys::encode_audit_key(record.control_sequence()).as_slice())?
            .ok_or_else(corrupt)?;
        let control = decode_control(&stored_control)
            .map_err(|_| corrupt())?
            .ok_or_else(corrupt)?;
        if !record.retires(&control, &stored_control)
            || self.retired.contains(&record.control_sequence())
        {
            return Err(corrupt());
        }
        let index = encode_service_audit_request_index_v1(StoredServiceAuditRequestIndexV1::new(
            record.request_id(),
            record.administration_sequence(),
        ))
        .map_err(codec_error)?;
        if indexes
            .point(
                crate::keys::encode_audit_by_request_key(
                    record.request_id(),
                    record.administration_sequence(),
                )
                .as_slice(),
            )?
            .ok_or_else(corrupt)?
            .as_slice()
            != index.as_bytes()
        {
            return Err(corrupt());
        }
        // The receipt table holds only the current lineage's chain; an older
        // lineage's retirement keeps its audit reciprocity alone.
        let expected = retirement_receipt(record)?;
        if record.lineage().continues_into(retained.lineage())
            && expected.binding().sequence > retained.minimum_resume().sequence()
            && let Some(actual) = receipts.receipt(expected.binding().sequence, None)?
            && actual.encode().map_err(|_| corrupt())?
                != expected.encode().map_err(|_| corrupt())?
        {
            return Err(corrupt());
        }
        self.retired
            .try_reserve(1)
            .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?;
        self.retired.push(record.control_sequence());
        Ok(())
    }

    pub(crate) fn finish(
        &self,
        retained: ChangelogHistoryStateV3,
        receipts: &impl ReceiptRead,
    ) -> Result<(), StorageError> {
        // An orphan Promotion anchor is corruption, including erasure of its control row.
        if retained.minimum_resume() == retained.anchor()
            && let Some(row) = receipts.receipt(retained.anchor().sequence(), None)?
            && row.attribution() == ChangelogAttributionV3::Promotion
            && !self.current
        {
            return Err(corrupt());
        }
        Ok(())
    }
}

/// Result of inspecting a candidate online-upgrade stage store for durable promotion evidence.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StagePromotionInspection {
    /// Store file is absent or opened read-only with no committed promotion record.
    Unpromoted,
    /// Store contains a committed `StoredPromotionAdministrationV1` record.
    Promoted,
    /// Store could not be deterministically inspected (locked, unreadable, or corrupt).
    Ambiguous,
}

/// Inspects `database_path` read-only for durable promotion evidence without mutating bytes.
#[must_use]
pub fn inspect_stage_promotion_evidence(
    database_path: &std::path::Path,
) -> StagePromotionInspection {
    use redb::ReadableDatabase as _;
    match std::fs::symlink_metadata(database_path) {
        Ok(meta) if meta.file_type().is_file() => {}
        Ok(_) => return StagePromotionInspection::Ambiguous,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return StagePromotionInspection::Unpromoted;
        }
        Err(_) => return StagePromotionInspection::Ambiguous,
    }
    let Ok(database) = redb::ReadOnlyDatabase::open(database_path) else {
        return StagePromotionInspection::Ambiguous;
    };
    let Ok(read) = database.begin_read() else {
        return StagePromotionInspection::Ambiguous;
    };
    let _resolver = crate::history_stub::HistoryResolver::register_beside(database_path, &read);
    match current_record(&read) {
        Ok(Some(_)) => StagePromotionInspection::Promoted,
        Ok(None) => match crate::follower_lifecycle::is_attached(&read) {
            Ok(_) => StagePromotionInspection::Unpromoted,
            Err(_) => StagePromotionInspection::Ambiguous,
        },
        Err(_) => StagePromotionInspection::Ambiguous,
    }
}

#[cfg(test)]
#[path = "promotion_retirement_receipt_tests.rs"]
mod retirement_receipt_tests;
