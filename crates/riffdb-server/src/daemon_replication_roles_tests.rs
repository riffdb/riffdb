//! Real committed promotion must choose the source role with its old peer absent.
// req: REP-005, REC-001, STO-012
use super::*;
use crate::startup::promotion::tests::{fixture, inputs};
use riffdb_config::{CanonicalHttpsEndpoint, ProtectedFilePath, TlsClientConfig};
use riffdb_storage_api::{ChangelogLineageV3, ReplicationSourceHoldIdV1};

fn source(lineage: ChangelogLineageV3) -> FollowerSourceConfig {
    FollowerSourceConfig {
        tls: Some(
            TlsClientConfig::new(
                CanonicalHttpsEndpoint::parse("https://unavailable-primary.example:7443").unwrap(),
                ProtectedFilePath::new(PathBuf::from("/absent/promotion/ca.pem")).unwrap(),
                TlsServerIdentity::parse("unavailable-primary.example").unwrap(),
                Duration::from_secs(5),
                Duration::from_secs(30),
                NonZeroU32::MIN,
                NonZeroU32::MIN,
            )
            .unwrap(),
        ),
        credential: ProtectedFilePath::new(PathBuf::from("/absent/promotion/token")).unwrap(),
        database: DatabaseAlias::default_alias(),
        lineage,
        hold: ReplicationSourceHoldIdV1::new([0x73; 16]).unwrap(),
    }
}

#[test]
fn daemon_recovers_committed_promotion_without_reading_old_peer_credentials() {
    for profile in [RedbCommitProfile::Standard, RedbCommitProfile::Hardened] {
        for follower_configured in [true, false] {
            let scope = tempfile::tempdir().unwrap();
            let (mut owner, record) = fixture(scope.path());
            owner.apply_promotion_cutover(&record).unwrap();
            let selection = record.attempt().selection().unwrap();
            let source = source(selection.source_history().lineage());
            drop(owner);
            let mut prepared = prepare(
                &scope.path().join("candidate/follower.redb"),
                &DatabaseAlias::default_alias(),
                &scope.path().join("backups"),
                follower_configured.then_some(&source),
                inputs(),
                profile,
                riffdb_storage_redb::JournalExtentProfile::Standard,
            )
            .unwrap();
            let mut startup = prepared
                .promoted
                .take()
                .expect("committed cutover chooses a source");
            assert_eq!(
                startup.database_id(),
                selection.published_lineage().database_id()
            );
            assert_eq!(
                startup.retained_metadata().history_incarnation(),
                selection.published_lineage().history_incarnation()
            );
            assert!(startup.take_replication_publications().is_some());
            assert!(prepared.owner.reconcile_for_startup().is_ok());
            assert!(prepared.reconciliation.receipts().receipts().is_empty());
        }
    }
}

#[test]
fn daemon_does_not_resume_old_applier_over_an_unfinished_promotion_attempt() {
    let scope = tempfile::tempdir().unwrap();
    let (owner, record) = fixture(scope.path());
    let before = owner.promotion_receipts().unwrap();
    let source = source(
        record
            .attempt()
            .selection()
            .unwrap()
            .source_history()
            .lineage(),
    );
    drop(owner);
    let path = scope.path().join("candidate/follower.redb");
    let backups = scope.path().join("backups");
    assert!(
        prepare(
            &path,
            &DatabaseAlias::default_alias(),
            &backups,
            Some(&source),
            inputs(),
            RedbCommitProfile::Standard,
            riffdb_storage_redb::JournalExtentProfile::Standard,
        )
        .is_err()
    );
    let owner = RedbMaintenanceStorage::open_for_promotion_recovery(&path, &backups).unwrap();
    assert_eq!(owner.promotion_receipts().unwrap(), before);
    drop(owner);
    let PreparedReplicationRole::Retry(mut pending) = prepare_role(
        &path,
        &DatabaseAlias::default_alias(),
        &backups,
        Some(&source),
        inputs(),
        RedbCommitProfile::Standard,
        riffdb_storage_redb::JournalExtentProfile::Standard,
    )
    .unwrap() else {
        panic!("pending cutover must select restricted admission")
    };
    assert_eq!(pending.request, record.attempt().request());
    assert_eq!(pending.owner.promotion_receipts().unwrap(), before);
    assert!(pending.owner.reconcile_for_startup().is_err());
    assert!(RedbMaintenanceStorage::open_for_promotion_recovery(&path, &backups).is_err());
}

#[test]
fn daemon_does_not_resume_old_applier_after_a_selected_attempt_fails_or_is_denied() {
    use riffdb_storage_api::{
        ReplicationPromotionFailureV1 as Failure, ReplicationPromotionStepV1 as Step,
    };
    for step in [
        Step::FailedClosed(Failure::StorageUnavailable),
        Step::Denied(Failure::AuthorizationDenied),
    ] {
        for profile in [RedbCommitProfile::Standard, RedbCommitProfile::Hardened] {
            let scope = tempfile::tempdir().unwrap();
            let (owner, record) =
                crate::startup::promotion::tests::fixture_with_selection_result(scope.path(), step);
            let before = owner.promotion_receipts().unwrap();
            let source = source(
                record
                    .attempt()
                    .selection()
                    .unwrap()
                    .source_history()
                    .lineage(),
            );
            drop(owner);
            let path = scope.path().join("candidate/follower.redb");
            let backups = scope.path().join("backups");
            assert!(
                prepare(
                    &path,
                    &DatabaseAlias::default_alias(),
                    &backups,
                    Some(&source),
                    inputs(),
                    profile,
                    riffdb_storage_redb::JournalExtentProfile::Standard,
                )
                .is_err()
            );
            let owner =
                RedbMaintenanceStorage::open_for_promotion_recovery(&path, &backups).unwrap();
            assert_eq!(owner.promotion_receipts().unwrap(), before);
            assert!(owner.discover_committed_promotion().unwrap().is_none());
        }
    }
}

#[test]
fn daemon_refuses_foreign_follower_configuration_before_reconciling_cutover() {
    let scope = tempfile::tempdir().unwrap();
    let (mut owner, record) = fixture(scope.path());
    owner.apply_promotion_cutover(&record).unwrap();
    let before = owner.promotion_receipts().unwrap();
    let mut source = source(
        record
            .attempt()
            .selection()
            .unwrap()
            .source_history()
            .lineage(),
    );
    source.hold = ReplicationSourceHoldIdV1::new([0x74; 16]).unwrap();
    drop(owner);
    let path = scope.path().join("candidate/follower.redb");
    let backups = scope.path().join("backups");
    assert!(
        prepare(
            &path,
            &DatabaseAlias::default_alias(),
            &backups,
            Some(&source),
            inputs(),
            RedbCommitProfile::Standard,
            riffdb_storage_redb::JournalExtentProfile::Standard,
        )
        .is_err()
    );
    let owner = RedbMaintenanceStorage::open_for_promotion_recovery(&path, &backups).unwrap();
    assert_eq!(owner.promotion_receipts().unwrap(), before);
}

#[test]
fn daemon_refuses_committed_promotion_when_external_attempt_is_missing() {
    let scope = tempfile::tempdir().unwrap();
    let (mut owner, record) = fixture(scope.path());
    owner.apply_promotion_cutover(&record).unwrap();
    let source = source(
        record
            .attempt()
            .selection()
            .unwrap()
            .source_history()
            .lineage(),
    );
    drop(owner);
    std::fs::remove_file(
        scope
            .path()
            .join("backups/.maintenance/replication_promotion")
            .join(format!("{}.receipt-v1", record.attempt().request_id())),
    )
    .unwrap();
    assert!(
        prepare(
            &scope.path().join("candidate/follower.redb"),
            &DatabaseAlias::default_alias(),
            &scope.path().join("backups"),
            Some(&source),
            inputs(),
            RedbCommitProfile::Standard,
            riffdb_storage_redb::JournalExtentProfile::Standard,
        )
        .is_err()
    );
}

/// ADR-0405 decision 6: a designation attempt that never reached
/// `CutoverPending` is closed as failed at restart and the follower starts
/// at its anchor; no operator retry is awaited and no cutover happens.
// req: CPC-028
#[test]
fn restart_closes_a_designation_attempt_that_never_selected() {
    use riffdb_storage_api::{
        ReplicationPromotionFailureV1 as Failure, ReplicationPromotionPhaseV1 as Phase,
        ReplicationPromotionStepV1 as Step,
    };
    let scope = tempfile::tempdir().unwrap();
    let (owner, _, lineage) = crate::startup::promotion::tests::designated_fixture(
        scope.path(),
        &[Phase::Draining, Phase::Offline],
        false,
    );
    drop(owner);
    let source = source(lineage);
    let path = scope.path().join("candidate/follower.redb");
    let backups = scope.path().join("backups");
    let prepared = prepare(
        &path,
        &DatabaseAlias::default_alias(),
        &backups,
        Some(&source),
        inputs(),
        RedbCommitProfile::Standard,
        riffdb_storage_redb::JournalExtentProfile::Standard,
    )
    .expect("a stale designation attempt does not block the follower");
    assert!(prepared.promoted.is_none(), "no promotion happened");
    let receipts = prepared.owner.promotion_receipts().unwrap();
    let [closed] = receipts.receipts() else {
        panic!("exactly the one attempt")
    };
    assert_eq!(
        closed.steps().last(),
        Some(&Step::FailedClosed(Failure::DrainFailed))
    );
    assert!(closed.selection().is_none());
    assert!(
        prepared
            .owner
            .discover_committed_promotion()
            .unwrap()
            .is_none()
    );
}

/// ADR-0405 decision 6: a designation attempt at `CutoverPending` is
/// completed at restart from its frozen record, before any control plane
/// could serve a report, publishing exactly E with a new incarnation, and
/// records the node's Primary role state as the live cutover does; a second
/// restart, configured by that role state with no follower source, comes
/// back as the primary over the same single Promotion.
// req: CPC-028
#[test]
fn restart_completes_a_designation_at_cutover_pending_exactly_once() {
    use riffdb_storage_api::ReplicationPromotionPhaseV1 as Phase;
    for profile in [RedbCommitProfile::Standard, RedbCommitProfile::Hardened] {
        let scope = tempfile::tempdir().unwrap();
        let (owner, attempt, lineage) = crate::startup::promotion::tests::designated_fixture(
            scope.path(),
            &[Phase::Draining, Phase::Offline],
            true,
        );
        drop(owner);
        let selection = attempt.selection().unwrap().clone();
        let source = source(lineage);
        let path = scope.path().join("candidate/follower.redb");
        let backups = scope.path().join("backups");
        let published = selection.published_lineage();
        assert_eq!(
            published.leadership_epoch().get(),
            lineage.leadership_epoch().get() + 3
        );
        assert_ne!(
            published.history_incarnation(),
            lineage.history_incarnation()
        );
        let mut committed = None;
        let alias = DatabaseAlias::default_alias();
        for restart in 0..2 {
            // The configuration a start reads: a persisted Primary role
            // state clears the follower source (apply_persisted_role_overrides).
            let configured =
                match crate::replication_role_state::load_verified_role_state(&path, &alias)
                    .unwrap()
                {
                    None => Some(&source),
                    Some(crate::replication_role_state::PersistedReplicationRoleV1::Primary {
                        ..
                    }) => None,
                    Some(_) => panic!("an unexpected role state"),
                };
            assert_eq!(
                configured.is_none(),
                restart == 1,
                "the restart that completed the promotion persisted its Primary role"
            );
            let mut prepared = prepare(
                &path,
                &alias,
                &backups,
                configured,
                inputs(),
                profile,
                riffdb_storage_redb::JournalExtentProfile::Standard,
            )
            .expect("a designation at CutoverPending completes at restart");
            assert!(
                crate::replication_role_state::load_verified_role_state(&path, &alias).unwrap()
                    == Some(
                        crate::replication_role_state::PersistedReplicationRoleV1::Primary {
                            database_id: crate::replication_role_state::format_uuid_hyphenated(
                                published.database_id().as_bytes(),
                            ),
                            history_incarnation: published.history_incarnation(),
                            leadership_epoch: published.leadership_epoch().get(),
                        }
                    ),
                "a promotion completed at restart records the Primary role, as the live cutover does"
            );
            let startup = prepared
                .promoted
                .take()
                .expect("the node starts as primary");
            assert_eq!(
                startup.retained_metadata().history_incarnation(),
                published.history_incarnation()
            );
            drop(startup);
            let record = match prepared.owner.discover_promotion().unwrap() {
                riffdb_storage_redb::PromotionDiscoveryV1::Unretired(record) => *record,
                riffdb_storage_redb::PromotionDiscoveryV1::Retired(retired) => {
                    retired.control().clone()
                }
                riffdb_storage_redb::PromotionDiscoveryV1::None => {
                    panic!("one committed Promotion")
                }
            };
            assert_eq!(record.attempt().request(), attempt.request());
            assert_eq!(
                record.attempt().selection().unwrap().published_lineage(),
                published
            );
            assert_eq!(*committed.get_or_insert_with(|| record.clone()), record);
        }
    }
}

/// ADR-0405 decision 2 and ADR-0387 Amendment 3 item 6: a restart treats a
/// designation attempt as the control plane's under the `riffdb-control-plane`
/// service principal, and as an operator's `cluster promote` under any other
/// principal; the reserved actor id under another kind is refused as corrupt,
/// never routed to the operator retry path, with the ledger unchanged. An
/// attempt that never selected is closed as failed either way; one recording
/// a selection before `CutoverPending` is refused.
// req: CPC-028, CPC-013
#[test]
fn restart_refuses_a_partial_designation_attempt() {
    use riffdb_storage_api::ReplicationPromotionPhaseV1 as Phase;
    for (actor, kind) in [
        ("promotion-operator", riffdb_types::ActorKind::Human),
        ("riffdb-control-plane", riffdb_types::ActorKind::Human),
        ("other-service", riffdb_types::ActorKind::Service),
    ] {
        for select in [false, true] {
            let scope = tempfile::tempdir().unwrap();
            let (owner, _, lineage) = crate::startup::promotion::tests::designated_fixture_as(
                scope.path(),
                &[Phase::Draining, Phase::Offline],
                select,
                actor,
                kind,
            );
            let before = owner.promotion_receipts().unwrap();
            drop(owner);
            let source = source(lineage);
            let path = scope.path().join("candidate/follower.redb");
            let backups = scope.path().join("backups");
            let impostor = actor == "riffdb-control-plane";
            let prepared = prepare_role(
                &path,
                &DatabaseAlias::default_alias(),
                &backups,
                Some(&source),
                inputs(),
                RedbCommitProfile::Standard,
                riffdb_storage_redb::JournalExtentProfile::Standard,
            );
            let owner_after =
                || RedbMaintenanceStorage::open_for_promotion_recovery(&path, &backups).unwrap();
            if impostor {
                assert!(
                    matches!(prepared, Err(DaemonError::MaintenanceDriver)),
                    "{actor} {kind:?} select={select} must be refused, not retried"
                );
                drop(prepared);
                let owner = owner_after();
                assert_eq!(owner.promotion_receipts().unwrap(), before);
                assert!(owner.discover_committed_promotion().unwrap().is_none());
            } else {
                // An operator's designation attempt is recovered as the
                // control plane's is: one that never selected is closed as
                // failed, and one at `CutoverPending` completes with the
                // gRPC ingress its principal implies.
                assert!(
                    prepared.is_ok(),
                    "{actor} {kind:?} select={select}: an operator designation attempt is recovered"
                );
                drop(prepared);
                let owner = owner_after();
                if select {
                    let record = match owner.discover_promotion().unwrap() {
                        riffdb_storage_redb::PromotionDiscoveryV1::Unretired(record) => *record,
                        riffdb_storage_redb::PromotionDiscoveryV1::Retired(retired) => {
                            retired.control().clone()
                        }
                        riffdb_storage_redb::PromotionDiscoveryV1::None => {
                            panic!("the operator's promotion completes")
                        }
                    };
                    assert_eq!(record.ingress(), riffdb_types::ServiceIngressKindV1::Grpc);
                    assert_eq!(record.attempt().principal().principal_id().as_str(), actor);
                } else {
                    assert!(owner.discover_committed_promotion().unwrap().is_none());
                    assert!(
                        owner
                            .promotion_receipts()
                            .unwrap()
                            .receipts()
                            .iter()
                            .all(|receipt| receipt.is_terminal())
                    );
                }
            }
        }
    }
}
