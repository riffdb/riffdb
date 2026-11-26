//! Receipt-authorized publication of an interior logical stop.
// req: REP-007, REC-001, AFC-007, CVT-004
use super::*;
use riffdb_types::*;

#[test]
fn private_archive_publication_restores_exact_prefix_in_both_profiles() {
    for profile in [RedbCommitProfile::Standard, RedbCommitProfile::Hardened] {
        check_private_archive_case(profile, None, Some("publish"));
    }
}

#[test]
fn private_archive_publication_requires_receipt_and_closed_authorization_readers() {
    for fault in ["no-publication-receipt", "held-publication-reader"] {
        check_private_archive_case(RedbCommitProfile::Hardened, None, Some(fault));
    }
}

pub(super) fn publish(
    candidate: riffdb_storage_redb::RedbValidatedPrivateArchiveRestore,
    maintenance: &mut RedbMaintenanceStorage,
    target: &Path,
    command: &CommandFixture,
    mode: &str,
) {
    publish_candidate(
        PublicationCandidate::Private(Box::new(candidate)),
        maintenance,
        target,
        command,
        mode,
    )
}

pub(super) fn publish_prepared(
    candidate: riffdb_storage_redb::RedbPreparedArchiveRestore,
    maintenance: &mut RedbMaintenanceStorage,
    target: &Path,
    command: &CommandFixture,
    mode: &str,
) {
    publish_candidate(
        PublicationCandidate::Prepared(Box::new(candidate)),
        maintenance,
        target,
        command,
        mode,
    )
}

// Both paths retain exactly the same receipt, incarnation, anchor and public
// state assertions. No private native reader is replaced by a fresh file open.
enum PublicationCandidate {
    Private(Box<riffdb_storage_redb::RedbValidatedPrivateArchiveRestore>),
    Prepared(Box<riffdb_storage_redb::RedbPreparedArchiveRestore>),
}

fn publish_candidate(
    candidate: PublicationCandidate,
    maintenance: &mut RedbMaintenanceStorage,
    target: &Path,
    command: &CommandFixture,
    mode: &str,
) {
    let (selection, frontier) = match &candidate {
        PublicationCandidate::Private(owner) => {
            (owner.selection().clone(), owner.restored_frontier())
        }
        PublicationCandidate::Prepared(owner) => {
            (owner.selection().clone(), owner.restored_frontier())
        }
    };
    assert_eq!(
        selection.terminal_frontier().application(),
        CommitSequence::new(6)
    );
    assert_eq!(frontier.application(), CommitSequence::new(2));
    let database_id = selection.lineage().database_id();
    let stop = ArchiveRestoreStopV1::AtApplicationSequence(frontier.application().unwrap());
    let id =
        OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(1000, [2; 10]).unwrap();
    let name = BackupNameV1::new("baseline").unwrap();
    let archive = ArchiveNameV1::new("daily").unwrap();
    let confirmation = OfflineMaintenanceReplacementConfirmation::NotProvided;
    let mut receipt = OfflineMaintenanceReceiptV3::accepted_archive_restore(
        id,
        name.clone(),
        archive.clone(),
        stop,
        archive_restore_input_hash(&name, &archive, stop, confirmation),
        confirmation,
        OfflineMaintenanceAdmissionV1::new(
            ActorId::new("operator").unwrap(),
            ActorKind::Human,
            CapabilityId::from_unix_milliseconds_and_random(1000, [32; 10]).unwrap(),
            None,
        ),
        None,
    )
    .unwrap();
    receipt.record_selection(selection.clone()).unwrap();
    receipt
        .record_validated_restore(database_id, frontier)
        .unwrap();
    let sealed = match candidate {
        PublicationCandidate::Private(owner) => {
            owner.seal_after_validation(database_id, prefix_predecessors::inputs())
        }
        PublicationCandidate::Prepared(owner) => owner.seal_after_authorization(database_id),
    }
    .unwrap();
    assert_eq!(sealed.restored_frontier(), frontier);
    assert_eq!(sealed.selection(), &selection);
    if mode == "no-publication-receipt" {
        assert!(
            maintenance
                .publish_sealed_archive_restore(
                    sealed,
                    riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                        .unwrap()
                )
                .is_err()
        );
        assert!(!target.exists());
        return;
    }
    maintenance
        .create_or_read_archive_receipt(&receipt)
        .unwrap();
    receipt
        .advance(OfflineMaintenanceReceiptTransitionV1::phase(
            OfflineMaintenanceReceiptPhaseV1::Offline,
        ))
        .unwrap();
    receipt.record_published_incarnation(2).unwrap();
    maintenance.replace_archive_receipt(&receipt).unwrap();
    let result = maintenance
        .publish_sealed_archive_restore(
            sealed,
            riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                .unwrap(),
        )
        .unwrap();
    assert!(
        matches!(result, OfflineArchiveRestorePublicationV3::Published {
        restored_frontier, published_history_incarnation: 2, backup_manifest
    } if restored_frontier == frontier
        && backup_manifest.database_id() == selection.backup().database_id()
        && backup_manifest.last_commit_sequence() == selection.backup().included_application_frontier())
    );
    drop(RedbStore::open(target).unwrap());
    let database = redb::ReadOnlyDatabase::open(target).unwrap();
    let read = database.begin_read().unwrap();
    let entities = read
        .open_table(TableDefinition::<&[u8], &[u8]>::new(N::Entities.table()))
        .unwrap();
    let entity = entities
        .get(command.target.key().as_bytes())
        .unwrap()
        .unwrap();
    assert_eq!(
        decode_entity_record_v1(entity.value()).unwrap().value(),
        command.records.entities()[0].live_post_image().unwrap()
    );
    let meta = read
        .open_table(TableDefinition::<&str, &[u8]>::new("meta"))
        .unwrap();
    let root = meta
        .get(N::ChangelogHistoryState.metadata_key().unwrap())
        .unwrap()
        .unwrap();
    let history = *decode_changelog_history_state_v3(root.value())
        .unwrap()
        .value();
    assert_eq!(history.lineage().history_incarnation(), 2);
    let anchor_frontier = restored_anchor_frontier(history.lineage(), frontier);
    assert_eq!(history.tail().frontier(), anchor_frontier);
    assert_eq!(history.tail().sequence().get(), 1);
    let rows = read
        .open_table(TableDefinition::<&[u8], &[u8]>::new(
            N::ChangelogHistory.table(),
        ))
        .unwrap();
    assert_eq!(rows.len().unwrap(), 1);
    let row = rows.iter().unwrap().next().unwrap().unwrap();
    let anchor = AuthoritativeTransactionV3::decode(row.1.value()).unwrap();
    assert_eq!(anchor.attribution(), ChangelogAttributionV3::RestoreAnchor);
    assert_restore_anchor_inheritance(&anchor, history.lineage(), frontier);
    assert_eq!(anchor.binding().predecessor, None);
    assert_eq!(anchor.binding().prior_history_hash, [0; 32]);
    assert_eq!(anchor.binding().covered_frontier, anchor_frontier);
    assert_ne!(history.lineage(), selection.lineage());
}

/// The frontier a restore anchor covers: the stop itself on catalog V2, and on
/// catalog V3 one more administration item, its inheritance fact.
pub(super) fn restored_anchor_frontier(
    lineage: ChangelogLineageV3,
    stop: DualFrontier,
) -> DualFrontier {
    if lineage.catalog_digest() != AuthoritativeStateCatalogV3.digest() {
        return stop;
    }
    DualFrontier::new(
        stop.application(),
        Some(
            stop.administration()
                .map_or(AdministrationSequence::first(), |sequence| {
                    sequence.checked_next().unwrap()
                }),
        ),
    )
}

/// ADR-0326 decision 14 on catalog V3: the anchor's one Audit mutation is the
/// restore inheritance fact at the next administration sequence, binding the
/// exact anchor and successor lineage with an empty witness list. A catalog V2
/// anchor stays empty.
pub(super) fn assert_restore_anchor_inheritance(
    anchor: &AuthoritativeTransactionV3,
    successor: ChangelogLineageV3,
    stop: DualFrontier,
) {
    if successor.catalog_digest() != AuthoritativeStateCatalogV3.digest() {
        assert!(anchor.mutations().is_empty());
        return;
    }
    let audit: AuthoritativeNamespaceV3 = N::Audit.into();
    let facts = anchor
        .mutations()
        .iter()
        .filter(|mutation| mutation.namespace() == audit)
        .collect::<Vec<_>>();
    assert_eq!(facts.len(), 1);
    let budget = ProjectionSourceWorkingBudgetV1::new();
    let decoded =
        proto_codec::decode_source_inheritance_admitted_v1(facts[0].value().unwrap(), &budget)
            .unwrap();
    let parts = decoded.value().parts();
    assert_eq!(parts.cause, SourceInheritanceCauseV1::Restore);
    assert_eq!(parts.successor_lineage, successor);
    assert_eq!(parts.anchor_binding, anchor.binding());
    assert_eq!(parts.anchor_binding.predecessor_frontier, stop);
    assert!(parts.witnesses.is_empty());
    assert_eq!(
        Some(parts.administration_sequence),
        restored_anchor_frontier(successor, stop).administration()
    );
}

#[cfg(feature = "test-fixtures")]
#[path = "v3_private_publication_crash.rs"]
mod crash;
