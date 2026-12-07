//! Test-only synthetic promotion history for the retirement validators
//! (`ADR-0379`, `PRT-001`). Absent from default builds; call only on a stopped
//! catalog V3 store with no journal sidecar.
//!
//! The store must already be at a later incarnation than its first. The
//! planted promotion is a catalog V3 lossless switchover of this store's
//! database in an earlier incarnation, so it is historical. A switchover
//! keeps its incarnation and so reserves no inheritance fact (ADR-0395
//! decision 2). Its rows enter at the tail through complete
//! receipts of the store's current lineage, so the retained history stays
//! exact. Every planted retirement is a refusal case: no store built without a
//! catalog V3 promotion (WP-968) can hold a valid retirement, since a fresh or
//! restored V3 store is at the first epoch and a retirement must be of the
//! store's incarnation at no later epoch.
use redb::ReadableTable as _;
use std::path::Path;

use redb::{Database, Durability, ReadableDatabase};
use riffdb_storage_api::{
    AdministrationSequenceAllocator, AuditPrincipalV1, AuthoritativeMutationV3 as Mutation,
    AuthoritativeNamespaceV1 as N, AuthoritativeTransactionBindingV3, AuthoritativeTransactionV3,
    ChangelogAttributionV3, ChangelogHistoryPointV3, ChangelogHistoryStateV3, ChangelogLineageV3,
    ChangelogTransactionSequence, PrimaryFenceSourceEvidenceV1,
    PromotionIncarnationFactReferenceV1, PromotionReceiptEvidenceV1, ReplicationFollowerStateV3,
    ReplicationPromotionPhaseV1, ReplicationPromotionReceiptV1, ReplicationPromotionRequestV1,
    ReplicationPromotionSelectionV1, ReplicationPromotionStepV1, StorageError, StorageErrorKind,
    StoredPrimaryFenceAdministrationV1, StoredPromotionAdministrationV1,
    StoredPromotionRetirementAdministrationV1, StoredServiceAuditRequestIndexV1, proto_codec::*,
};
use riffdb_types::{
    ActorId, ActorKind, AdministrationSequence, CapabilityId, DualFrontier, LeadershipEpochV1,
    ReplicationFenceOperationId, ReplicationFollowerAuditTargetV1, ReplicationPromotionOperationId,
    ReplicationSourceHoldIdV1, RequestId, ServiceIngressKindV1, Timestamp,
};

use crate::changelog_v3_activation::HISTORY;
use crate::changelog_v3_write::{apply_mutation, check_predecessor};
use crate::error::{
    codec_error, commit_error, database_error, precommit_storage_error, storage_error, table_error,
    transaction_error,
};
use crate::layout::{AUDIT, META, META_ADMINISTRATION_SEQUENCE};

/// Which retirement rows the fixture plants after the promotion's rows.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PromotionRetirementPlantFixture {
    /// No retirement: the promotion is unretired, and the store is valid.
    None,
    /// The historical promotion's exact retirement, its canonical receipt
    /// rebound into the store's later incarnation. No writer does this: a
    /// promotion is retired only in its own lineage.
    EarlierIncarnationRebound,
    /// A retirement under another lineage (one epoch later).
    OtherLineage,
    /// A retirement that names the promotion's started audit as its control.
    OtherControlSequence,
    /// A retirement whose control digest is not the stored control row's.
    OtherDigest,
    /// The rebound retirement followed by a second retirement of the same row.
    Second,
    /// A promotion of the incarnation just before the store's, so published
    /// in the store's incarnation one epoch above the store's lineage, with
    /// its exact retirement: both are of a future epoch.
    FutureEpoch,
    /// No retirement, but one ordinary service audit row committed under the
    /// closed retirement attribution.
    ServiceAuditUnderRetirementAttribution,
}

fn invalid() -> StorageError {
    storage_error(StorageErrorKind::InvariantViolation)
}

/// Plants a synthetic historical promotion and the chosen retirement rows,
/// each as one complete receipt at the tail. Returns the promotion's control
/// row.
#[doc(hidden)]
pub fn plant_promotion_retirement_fixture(
    path: &Path,
    plant: PromotionRetirementPlantFixture,
) -> Result<StoredPromotionAdministrationV1, StorageError> {
    for journal in [
        crate::journal::journal_path(path),
        crate::journal::checkpoint_journal_path(path),
        crate::journal::spare_journal_path(path),
    ] {
        if journal.try_exists().map_err(|_| invalid())? {
            return Err(invalid());
        }
    }
    let database = Database::open(path).map_err(database_error)?;
    let history = {
        let read = database.begin_read().map_err(transaction_error)?;
        crate::changelog_v3_roots::validate_retained_history(&read)?.ok_or_else(invalid)?
    };
    if history.lineage().catalog_digest()
        != riffdb_storage_api::AuthoritativeStateCatalogV3.digest()
    {
        return Err(invalid());
    }
    // A lossless switchover publishes at its source's incarnation, one epoch
    // up: from two incarnations back it is historical; from the store's own
    // incarnation it is of a future epoch of that incarnation.
    let future = plant == PromotionRetirementPlantFixture::FutureEpoch;
    let (control, encoded_control, history) = plant_control(
        &database,
        history,
        synthetic_control(history, if future { 0 } else { 2 })?,
        !future,
    )?;
    let exact = StoredPromotionRetirementAdministrationV1::for_control(
        &control,
        encoded_control.as_bytes(),
        history.tail(),
        PromotionReceiptEvidenceV1::Joined,
    )
    .map_err(|_| invalid())?;
    let control_digest =
        StoredPromotionRetirementAdministrationV1::control_digest(encoded_control.as_bytes());
    let altered = |lineage: ChangelogLineageV3, control_sequence, digest| {
        StoredPromotionRetirementAdministrationV1::from_canonical_parts(
            exact.administration_sequence(),
            lineage,
            exact.observed(),
            control_sequence,
            digest,
            exact.operation_id(),
            exact.request_id(),
            exact.timestamp(),
            exact.receipt_evidence(),
        )
        .map_err(|_| invalid())
    };
    let retirements = match plant {
        PromotionRetirementPlantFixture::None
        | PromotionRetirementPlantFixture::ServiceAuditUnderRetirementAttribution => Vec::new(),
        PromotionRetirementPlantFixture::EarlierIncarnationRebound
        | PromotionRetirementPlantFixture::FutureEpoch
        | PromotionRetirementPlantFixture::Second => vec![exact],
        PromotionRetirementPlantFixture::OtherLineage => {
            let lineage = exact.lineage();
            vec![altered(
                ChangelogLineageV3::new_with_catalog(
                    lineage.database_id(),
                    lineage.history_incarnation(),
                    LeadershipEpochV1::new(lineage.leadership_epoch().get() + 1)
                        .ok_or_else(invalid)?,
                    lineage.catalog_digest(),
                )
                .map_err(|_| invalid())?,
                exact.control_sequence(),
                control_digest,
            )?]
        }
        PromotionRetirementPlantFixture::OtherControlSequence => vec![altered(
            exact.lineage(),
            control.started_sequence(),
            control_digest,
        )?],
        PromotionRetirementPlantFixture::OtherDigest => vec![altered(
            exact.lineage(),
            exact.control_sequence(),
            [0xa5; 32],
        )?],
    };
    let mut history = history;
    for retirement in retirements {
        history = commit_retirement(&database, history, &retirement)?;
    }
    if plant == PromotionRetirementPlantFixture::Second {
        let second = StoredPromotionRetirementAdministrationV1::from_canonical_parts(
            exact
                .administration_sequence()
                .checked_next()
                .ok_or_else(invalid)?,
            exact.lineage(),
            history.tail(),
            exact.control_sequence(),
            control_digest,
            exact.operation_id(),
            exact.request_id(),
            exact.timestamp(),
            exact.receipt_evidence(),
        )
        .map_err(|_| invalid())?;
        commit_retirement(&database, history, &second)?;
    }
    if plant == PromotionRetirementPlantFixture::ServiceAuditUnderRetirementAttribution {
        // An otherwise ordinary, self-consistent service audit row of another
        // request; only its attribution breaks the closed shape.
        let sequence = history
            .tail()
            .frontier()
            .administration()
            .and_then(AdministrationSequence::checked_next)
            .ok_or_else(invalid)?;
        let request = RequestId::from_unix_milliseconds_and_random(1236, [0x3c; 10])
            .map_err(|_| invalid())?;
        let [started, _] = control.service_audits().map_err(|_| invalid())?;
        let row = riffdb_storage_api::StoredServiceAuditRecordV1::from_stored_parts(
            sequence,
            request,
            started.timestamp(),
            started.operation(),
            started.phase(),
            started.principal().cloned(),
            started.ingress(),
            started.targets().clone(),
            None,
            riffdb_types::ServiceAuditLinkV1::None,
        )
        .map_err(|_| invalid())?;
        let puts = [
            (
                N::Audit,
                crate::keys::encode_audit_key(sequence).to_vec(),
                encode_service_audit_record_v3(&row)
                    .map_err(codec_error)?
                    .as_bytes()
                    .to_vec(),
            ),
            (
                N::AuditByRequest,
                crate::keys::encode_audit_by_request_key(request, sequence).to_vec(),
                encode_service_audit_request_index_v1(StoredServiceAuditRequestIndexV1::new(
                    request, sequence,
                ))
                .map_err(codec_error)?
                .as_bytes()
                .to_vec(),
            ),
        ];
        commit_rows(
            &database,
            history,
            ChangelogAttributionV3::PromotionRetirement,
            &puts,
            DualFrontier::new(history.tail().frontier().application(), Some(sequence)),
            false,
        )?;
    }
    Ok(control)
}

/// Commits `control`'s rows and its service audits with their request index
/// as one receipt at the tail, held to the writer's validation when `checked`.
fn plant_control(
    database: &Database,
    history: ChangelogHistoryStateV3,
    control: StoredPromotionAdministrationV1,
    checked: bool,
) -> Result<
    (
        StoredPromotionAdministrationV1,
        CanonicalStoredEnvelopeV1,
        ChangelogHistoryStateV3,
    ),
    StorageError,
> {
    let encoded_control = encode_promotion_administration(&control).map_err(codec_error)?;
    let mut puts = vec![(
        N::Audit,
        crate::keys::encode_audit_key(control.administration_sequence()).to_vec(),
        encoded_control.as_bytes().to_vec(),
    )];
    for row in control.service_audits().map_err(|_| invalid())? {
        puts.push((
            N::Audit,
            crate::keys::encode_audit_key(row.administration_sequence()).to_vec(),
            encode_service_audit_record_v3(&row)
                .map_err(codec_error)?
                .as_bytes()
                .to_vec(),
        ));
        puts.push((
            N::AuditByRequest,
            crate::keys::encode_audit_by_request_key(
                row.request_id(),
                row.administration_sequence(),
            )
            .to_vec(),
            encode_service_audit_request_index_v1(StoredServiceAuditRequestIndexV1::new(
                row.request_id(),
                row.administration_sequence(),
            ))
            .map_err(codec_error)?
            .as_bytes()
            .to_vec(),
        ));
    }
    let history = commit_rows(
        database,
        history,
        ChangelogAttributionV3::DirectApplicationOrServiceAuditGroup,
        &puts,
        control.covered_frontier(),
        checked,
    )?;
    Ok((control, encoded_control, history))
}

/// A catalog V3 lossless switchover of this database from `back`
/// incarnations before the store's, published in that incarnation one epoch
/// above the store's lineage, whose audits follow the store's administration
/// head. Its fact reference names that earlier incarnation's minting fact,
/// which this store does not retain; no retained validation dereferences a
/// historical control's reference.
fn synthetic_control(
    history: ChangelogHistoryStateV3,
    back: u64,
) -> Result<StoredPromotionAdministrationV1, StorageError> {
    let store = history.lineage();
    let head = history.tail().frontier();
    let head_admin = head.administration().ok_or_else(invalid)?.get();
    let source = ChangelogLineageV3::new_with_catalog(
        store.database_id(),
        store
            .history_incarnation()
            .checked_sub(back)
            .filter(|i| *i > 0)
            .ok_or_else(invalid)?,
        store.leadership_epoch(),
        riffdb_storage_api::AuthoritativeStateCatalogV3.digest(),
    )
    .map_err(|_| invalid())?;
    let point = |sequence: u64, administration: u64| {
        ChangelogTransactionSequence::new(sequence)
            .map(|sequence| {
                ChangelogHistoryPointV3::new(
                    sequence,
                    [sequence.get() as u8; 32],
                    DualFrontier::new(
                        head.application(),
                        AdministrationSequence::new(administration),
                    ),
                )
            })
            .ok_or_else(invalid)
    };
    let uuid = |last: u8| {
        [
            0x01, 0x9b, 0xf6, 0xaa, 0xa6, 0x40, 0x7d, 0xe6, 0x89, 0xc9, 0x8a, 0x7f, 0x70, 0xbb,
            0xbd, last,
        ]
    };
    let target = ReplicationFollowerAuditTargetV1::new(
        source.database_id(),
        source.history_incarnation(),
        source.leadership_epoch(),
        ReplicationSourceHoldIdV1::new([0x52; 16]).ok_or_else(invalid)?,
    )
    .ok_or_else(invalid)?;
    let fence_id = ReplicationFenceOperationId::from_bytes(uuid(0x51)).map_err(|_| invalid())?;
    let generation = ChangelogTransactionSequence::new(4).ok_or_else(invalid)?;
    let principal = AuditPrincipalV1::new(
        ActorId::new("promotion-retirement-fixture").map_err(|_| invalid())?,
        ActorKind::Human,
        CapabilityId::from_bytes(uuid(0x53)).map_err(|_| invalid())?,
        std::num::NonZeroU64::MIN,
    );
    let fence = StoredPrimaryFenceAdministrationV1::new_catalog_bound(
        source,
        AdministrationSequence::new(head_admin).ok_or_else(invalid)?,
        Timestamp::new(1234, 0).map_err(|_| invalid())?,
        fence_id,
        RequestId::from_bytes(uuid(0x54)).map_err(|_| invalid())?,
        principal.clone(),
        None,
        target,
        generation,
        point(9, head_admin - 1)?,
    )
    .map_err(|_| invalid())?;
    let anchor = point(1, 0)?;
    let evidence = PrimaryFenceSourceEvidenceV1::new(
        fence,
        // A switchover applies through the fence: zero RPO.
        point(10, head_admin)?,
        ChangelogHistoryStateV3::new_unstepped_for_test(
            source,
            anchor,
            point(10, head_admin)?,
            anchor,
        )
        .map_err(|_| invalid())?,
    )
    .map_err(|_| invalid())?;
    let request = ReplicationPromotionRequestV1::new_with_mode(
        ReplicationPromotionOperationId::from_bytes(uuid(0x55)).map_err(|_| invalid())?,
        fence_id,
        target,
        generation,
        true,
    );
    let follower = ReplicationFollowerStateV3::attached(
        crate::store::fixture_store_instance_id(
            source.database_id(),
            std::path::Path::new("follower.redb"),
        )?,
        source,
        evidence.applied(),
        Some(anchor),
    )
    .map_err(|_| invalid())?;
    let mut attempt = ReplicationPromotionReceiptV1::attempted(
        request,
        RequestId::from_bytes(uuid(0x56)).map_err(|_| invalid())?,
        principal,
        None,
        Timestamp::new(1234, 5).map_err(|_| invalid())?,
    );
    for phase in [
        ReplicationPromotionPhaseV1::Draining,
        ReplicationPromotionPhaseV1::Offline,
    ] {
        attempt
            .advance(ReplicationPromotionStepV1::Phase(phase))
            .map_err(|_| invalid())?;
    }
    attempt
        .record_selection(
            ReplicationPromotionSelectionV1::new_at_next_epoch(request, follower, evidence)
                .map_err(|_| invalid())?,
        )
        .map_err(|_| invalid())?;
    attempt
        .advance(ReplicationPromotionStepV1::Phase(
            ReplicationPromotionPhaseV1::CutoverPending,
        ))
        .map_err(|_| invalid())?;
    StoredPromotionAdministrationV1::new_catalog_bound(
        attempt,
        Timestamp::new(1235, 0).map_err(|_| invalid())?,
        ServiceIngressKindV1::Grpc,
        Some(PromotionIncarnationFactReferenceV1::new(
            AdministrationSequence::first(),
            [0x57; 32],
        )),
    )
    .map_err(|_| invalid())
}

fn commit_retirement(
    database: &Database,
    history: ChangelogHistoryStateV3,
    retirement: &StoredPromotionRetirementAdministrationV1,
) -> Result<ChangelogHistoryStateV3, StorageError> {
    // The retirement's closed mutations rebound to this store's lineage and
    // tail, which every writer's own validation refuses, so never checked.
    let closed = crate::promotion_cutover::retirement_receipt(retirement)?;
    let lineage = history.lineage();
    let tail = history.tail();
    let receipt = AuthoritativeTransactionV3::new_for_catalog(
        AuthoritativeTransactionBindingV3 {
            database_id: lineage.database_id(),
            history_incarnation: lineage.history_incarnation(),
            predecessor: Some(tail.sequence()),
            sequence: tail.sequence().checked_next().ok_or_else(invalid)?,
            predecessor_frontier: tail.frontier(),
            covered_frontier: closed.binding().covered_frontier,
            prior_history_hash: tail.history_hash(),
        },
        ChangelogAttributionV3::PromotionRetirement,
        closed.mutations().to_vec(),
        lineage.catalog_digest(),
    )
    .map_err(|_| invalid())?;
    commit_receipt(database, history, &receipt, false)
}

/// Commits `puts` (new rows) and the administration allocator advance to
/// `covered` as one receipt under `attribution`.
pub(crate) fn commit_rows(
    database: &Database,
    history: ChangelogHistoryStateV3,
    attribution: ChangelogAttributionV3,
    puts: &[(N, Vec<u8>, Vec<u8>)],
    covered: DualFrontier,
    checked: bool,
) -> Result<ChangelogHistoryStateV3, StorageError> {
    let before = history.tail().frontier();
    let first = before
        .administration()
        .map_or(Some(AdministrationSequence::first()), |head| {
            head.checked_next()
        })
        .ok_or_else(invalid)?;
    let last = covered.administration().ok_or_else(invalid)?;
    let allocator_before =
        encode_administration_sequence_allocator_v1(AdministrationSequenceAllocator::next(first))
            .map_err(codec_error)?;
    {
        let read = database.begin_read().map_err(transaction_error)?;
        let meta = read.open_table(META).map_err(table_error)?;
        let stored = meta
            .get(META_ADMINISTRATION_SEQUENCE)
            .map_err(precommit_storage_error)?
            .map(|value| value.value().to_vec());
        if stored.as_deref() != Some(allocator_before.as_bytes()) {
            return Err(storage_error(StorageErrorKind::LimitExceeded));
        }
    }
    let allocator_after = encode_administration_sequence_allocator_v1(
        AdministrationSequenceAllocator::next(last.checked_next().ok_or_else(invalid)?),
    )
    .map_err(codec_error)?;
    let mut mutations = puts
        .iter()
        .map(|(namespace, key, value)| Mutation::put(*namespace, key, None, value))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| invalid())?;
    mutations.push(
        Mutation::replace(
            N::NextAdministrationSequence,
            META_ADMINISTRATION_SEQUENCE.as_bytes(),
            allocator_before.as_bytes(),
            allocator_after.as_bytes(),
        )
        .map_err(|_| invalid())?,
    );
    mutations.sort_by(|a, b| (a.namespace(), a.key()).cmp(&(b.namespace(), b.key())));
    let lineage = history.lineage();
    let tail = history.tail();
    let receipt = AuthoritativeTransactionV3::new_for_catalog(
        AuthoritativeTransactionBindingV3 {
            database_id: lineage.database_id(),
            history_incarnation: lineage.history_incarnation(),
            predecessor: Some(tail.sequence()),
            sequence: tail.sequence().checked_next().ok_or_else(invalid)?,
            predecessor_frontier: before,
            covered_frontier: covered,
            prior_history_hash: tail.history_hash(),
        },
        attribution,
        mutations,
        lineage.catalog_digest(),
    )
    .map_err(|_| invalid())?;
    commit_receipt(database, history, &receipt, checked)
}

pub(crate) fn commit_receipt(
    database: &Database,
    history: ChangelogHistoryStateV3,
    receipt: &AuthoritativeTransactionV3,
    checked: bool,
) -> Result<ChangelogHistoryStateV3, StorageError> {
    let mut transaction = database.begin_write().map_err(transaction_error)?;
    transaction
        .set_durability(Durability::Immediate)
        .map_err(|_| invalid())?;
    // A plant after a planted corruption checks only that the roots are still
    // the tail it extends.
    let before = if checked {
        crate::changelog_v3_roots::validate_retained_history_for_write(&transaction)?
    } else {
        crate::changelog_v3_roots::read_checkpoint_roots_for_write(&transaction)?
    };
    if before != Some(history) {
        return Err(invalid());
    }
    for mutation in receipt.mutations() {
        check_predecessor(&transaction, mutation)?;
    }
    let after = history.advance(receipt).map_err(|_| invalid())?;
    for mutation in receipt.mutations() {
        apply_mutation(&transaction, mutation)?;
    }
    transaction
        .open_table(HISTORY)
        .map_err(table_error)?
        .insert(
            receipt.binding().sequence.get().to_be_bytes().as_slice(),
            receipt.encode().map_err(|_| invalid())?.as_slice(),
        )
        .map_err(precommit_storage_error)?;
    {
        let mut meta = transaction.open_table(META).map_err(table_error)?;
        meta.insert(
            N::ChangelogHistoryState
                .metadata_key()
                .ok_or_else(invalid)?,
            encode_changelog_history_state_v3(after)
                .map_err(codec_error)?
                .as_bytes(),
        )
        .map_err(precommit_storage_error)?;
        meta.insert(
            N::NextChangelogTransaction
                .metadata_key()
                .ok_or_else(invalid)?,
            encode_changelog_transaction_allocator_v3(after.expected_allocator())
                .map_err(codec_error)?
                .as_bytes(),
        )
        .map_err(precommit_storage_error)?;
        meta.remove(crate::layout::META_CLEAN_CLOSE_LIFECYCLE)
            .map_err(precommit_storage_error)?;
    }
    drop(transaction.open_table(AUDIT).map_err(table_error)?);
    // A planted corruption is exactly what every writer's own validation
    // refuses; only a valid plant is held to it.
    if checked
        && crate::changelog_v3_roots::validate_retained_history_for_write(&transaction)?
            != Some(after)
    {
        return Err(invalid());
    }
    transaction.commit().map_err(commit_error)?;
    Ok(after)
}

/// Rebinds a well-formed `replication_promotion_receipt_loss_acknowledgement/v1`
/// frame to another control sequence and reseals its checksum, as an
/// operator's acknowledgement of a different promotion of the same lineage
/// would read (`ADR-0379` decision 11). The checksum is resealed by the
/// frame's codec owner. `None` for a frame of the wrong size or magic.
#[doc(hidden)]
#[must_use]
pub fn rebind_receipt_loss_acknowledgement_fixture(
    frame: &[u8],
    control_sequence: u64,
) -> Option<Vec<u8>> {
    crate::maintenance::rebind_receipt_loss_acknowledgement(frame, control_sequence)
}
