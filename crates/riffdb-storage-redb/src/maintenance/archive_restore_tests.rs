//! Private full-backup replay; final authorization/publication are separate gates.
// req: REP-007, AFC-007
use super::*;
use riffdb_storage_api::*;
use riffdb_types::{DigestKeyId, Timestamp};
use std::sync::{Arc, atomic::AtomicBool};

fn inputs() -> StartupValidationInputs {
    let key = ReadableDigestKey::v1(DigestKeyId::new(1).unwrap());
    StartupValidationInputs::new(
        Timestamp::new(1, 0).unwrap(),
        ReadableCapabilityDigestInventory::new(vec![key]).unwrap(),
        ReadableIdempotencyDigestInventory::new(vec![key]).unwrap(),
    )
}

fn materialize(
    scope: &crate::test_path::ScopedDirectory,
    backup: &Path,
    name: &str,
) -> RedbStagedRestore {
    materialize_at(&scope.join(""), backup, name)
}

fn materialize_at(root: &Path, backup: &Path, name: &str) -> RedbStagedRestore {
    RedbStagedRestore::materialize(
        OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(
            1_700_000_000_000,
            [0x79; 10],
        )
        .unwrap(),
        BackupNameV1::new("baseline").unwrap(),
        backup.to_path_buf(),
        root.join(name),
        root.join("configured.redb"),
        inputs(),
        None,
    )
    .unwrap()
}

fn authority(path: &Path, attached: bool) -> Vec<AuthoritativeStateRowV3> {
    use redb::ReadableDatabase;
    let database = redb::ReadOnlyDatabase::open(path).unwrap();
    let read = database.begin_read().unwrap();
    let history = crate::changelog_v3_roots::validate_retained_history(&read)
        .unwrap()
        .unwrap();
    let root = crate::checkpoint_root::CheckpointRootOwner::new(
        crate::checkpoint_root::CheckpointRoot::new(read, 0).unwrap(),
    );
    let mut cursor = if attached {
        crate::changelog_v3_cursor::state::open_attached(root, history).unwrap()
    } else {
        crate::changelog_v3_cursor::state::open(&crate::store::RedbReadAccess::Current(root))
            .unwrap()
    };
    let mut rows = vec![];
    while let Some(step) = cursor.next_item().unwrap() {
        if let AuthoritativeStateStepV3::Row(row) = step {
            rows.push(row);
        }
    }
    rows
}

fn validated_applier(path: &Path) -> crate::RedbFollowerApplier {
    crate::startup::open_validated_archive_follower(path, inputs(), &AtomicBool::new(false))
        .unwrap()
}

pub(super) fn archive(
    scope: &crate::test_path::ScopedDirectory,
    backup: &Path,
) -> (crate::RedbArchiveRepository, ChangelogHistoryPointV3) {
    let binding = crate::RedbVerifiedArchiveBackup::open(backup).unwrap();
    let history = binding.history();
    let repository = binding
        .open_archive(
            &scope.join("archive"),
            ArchiveEncryptionPostureV1::Unencrypted,
        )
        .unwrap();
    let mut consumer = ArchiveConsumerV1::new(repository, history.lineage(), history.tail());
    let encoded = proto_codec::encode_retention_watermark_v1(
        &StoredRetentionWatermarkV1::new(0, 1, None).unwrap(),
    )
    .unwrap();
    let mut before = history.tail();
    for mutations in [
        vec![
            AuthoritativeMutationV3::put(
                AuthoritativeNamespaceV1::RetentionWatermark,
                AuthoritativeNamespaceV1::RetentionWatermark
                    .metadata_key()
                    .unwrap()
                    .as_bytes(),
                None,
                encoded.as_bytes(),
            )
            .unwrap(),
        ],
        vec![],
    ] {
        let receipt = AuthoritativeTransactionV3::new(
            AuthoritativeTransactionBindingV3 {
                database_id: history.lineage().database_id(),
                history_incarnation: history.lineage().history_incarnation(),
                predecessor: Some(before.sequence()),
                sequence: before.sequence().checked_next().unwrap(),
                predecessor_frontier: before.frontier(),
                covered_frontier: before.frontier(),
                prior_history_hash: before.history_hash(),
            },
            ChangelogAttributionV3::RetentionPrune,
            mutations,
        )
        .unwrap();
        let frame = ChangelogFrameV3::new(
            ChangelogFrameBindingV3::new(
                history.lineage().database_id(),
                history.lineage().history_incarnation(),
                history.lineage().leadership_epoch().get(),
                history.lineage().catalog_digest(),
                before.history_hash(),
            )
            .unwrap(),
            vec![receipt],
        )
        .unwrap()
        .encode()
        .unwrap();
        consumer.begin_stream().unwrap();
        before = consumer.append(frame).unwrap();
    }
    (consumer.into_sink(), before)
}

/// One empty ordinary receipt after `before` under `history`'s lineage.
fn ordinary_after(
    history: ChangelogHistoryStateV3,
    before: ChangelogHistoryPointV3,
) -> AuthoritativeTransactionV3 {
    AuthoritativeTransactionV3::new(
        AuthoritativeTransactionBindingV3 {
            database_id: history.lineage().database_id(),
            history_incarnation: history.lineage().history_incarnation(),
            predecessor: Some(before.sequence()),
            sequence: before.sequence().checked_next().unwrap(),
            predecessor_frontier: before.frontier(),
            covered_frontier: before.frontier(),
            prior_history_hash: before.history_hash(),
        },
        ChangelogAttributionV3::OutboxTransition,
        vec![],
    )
    .unwrap()
}

/// An archive whose frames cross one epoch step (ADR-0403 decisions 6 and
/// 9): an ordinary frame at the backup's epoch, a frame headed at epoch 3
/// carrying an ordinary receipt and the step from 1 to 3 (the sender stepped
/// before emitting it), then an ordinary frame at 3. Returns the archive and
/// the replayed history it must reach.
pub(super) fn archive_across_a_step(
    scope: &crate::test_path::ScopedDirectory,
    backup: &Path,
) -> (crate::RedbArchiveRepository, ChangelogHistoryStateV3) {
    use crate::store::changelog_source_control::epoch_step::canonical_receipt;
    let binding = crate::RedbVerifiedArchiveBackup::open(backup).unwrap();
    let mut history = binding.history();
    let repository = binding
        .open_archive(
            &scope.join("archive"),
            ArchiveEncryptionPostureV1::Unencrypted,
        )
        .unwrap();
    let mut consumer = ArchiveConsumerV1::new(repository, history.lineage(), history.tail())
        .with_epoch_steps(crate::archive_epoch_step_of_receipt_v1);
    let frame = |before: ChangelogHistoryStateV3, header: u64, receipts| {
        ChangelogFrameV3::new(
            ChangelogFrameBindingV3::new(
                before.lineage().database_id(),
                before.lineage().history_incarnation(),
                header,
                before.lineage().catalog_digest(),
                before.tail().history_hash(),
            )
            .unwrap(),
            receipts,
        )
        .unwrap()
        .encode()
        .unwrap()
    };
    let first = ordinary_after(history, history.tail());
    let start = history;
    history = history.advance(&first).unwrap();
    consumer.begin_stream().unwrap();
    consumer.append(frame(start, 1, vec![first])).unwrap();
    let pre = ordinary_after(history, history.tail());
    let start = history;
    history = history.advance(&pre).unwrap();
    let step = StoredEpochStepAdministrationV1::at_anchor(
        history.lineage(),
        history.tail(),
        LeadershipEpochV1::new(3).unwrap(),
        [0x5a; 32],
    )
    .unwrap();
    let step_receipt = canonical_receipt(&step).unwrap();
    history = history.advance_epoch_step(&step_receipt, &step).unwrap();
    consumer.begin_stream().unwrap();
    consumer
        .append(frame(start, 3, vec![pre, step_receipt]))
        .expect("a frame above the lineage carrying its step is archived");
    let after = ordinary_after(history, history.tail());
    let start = history;
    history = history.advance(&after).unwrap();
    consumer.begin_stream().unwrap();
    consumer
        .append(frame(start, 3, vec![after]))
        .expect("the archive extends at the stepped epoch");
    assert_eq!(consumer.position(), history.tail());
    (consumer.into_sink(), history)
}

/// ADR-0403 decision 9: archive replay applies an epoch step as a follower
/// does, so the restored history reaches the stepped epoch and validates.
// req: CPC-027
#[test]
fn archive_replay_applies_an_epoch_step() {
    let scope = crate::test_path::ScopedDirectory::new("archive-replay-step");
    let (backup, original) =
        crate::maintenance::archive_backup_tests::backup_current_source(&scope);
    let (repository, expected) = archive_across_a_step(&scope, &backup);
    assert_eq!(original.lineage().leadership_epoch().get(), 1);
    let stage = materialize(&scope, &backup, "stage");
    let path = stage.staged_database_file().to_path_buf();
    let stage = stage
        .begin_archive_replay(repository, &AtomicBool::new(false))
        .unwrap();
    let applier = validated_applier(&path);
    let replayed = stage.replay(applier, &AtomicBool::new(false)).unwrap();
    assert_eq!(replayed.history(), expected);
    assert_eq!(replayed.history().lineage().leadership_epoch().get(), 3);
    crate::startup::RedbOfflineIntegrityScrub::from_inputs(&path, inputs())
        .run_follower()
        .unwrap();
    replayed.discard().unwrap();
}

/// ADR-0403 decision 9: a backup taken after an epoch step carries the
/// step as history. Its private restore stage reopens at the stepped epoch
/// and passes complete follower validation.
// req: CPC-027
#[test]
fn a_backup_after_an_epoch_step_restores_and_validates() {
    let scope = crate::test_path::ScopedDirectory::new("backup-after-step");
    let source = scope.join("source.redb");
    let mut store = crate::RedbStore::open(&source).unwrap();
    let id = DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x79; 10]).unwrap();
    store.initialize_database(id).unwrap();
    drop(store);
    let stepped = {
        let store = crate::RedbStore::open(&source).unwrap();
        let ports = crate::store::RedbDormantPorts {
            shared: store.shared,
        }
        .into_operational_after_catalog_validation()
        .unwrap();
        let read = || {
            ports
                .published_changelog_snapshot_v3()
                .unwrap()
                .authoritative_state_v3()
                .unwrap()
                .history()
        };
        let before = read();
        let outcome = ports
            .step_epoch(EpochStepRequestV1 {
                to_epoch: LeadershipEpochV1::new(4).unwrap(),
                history_incarnation: before.lineage().history_incarnation(),
                anchor_sequence: before.tail().sequence(),
                anchor_hash: before.tail().history_hash(),
                designation_digest: [0x5d; 32],
            })
            .unwrap();
        assert!(matches!(outcome, EpochStepOutcomeV1::Stepped(_)));
        read()
    };
    assert_eq!(stepped.lineage().leadership_epoch().get(), 4);
    let backup = scope.join("backup");
    crate::RedbOfflineBackup::bind(&source, &backup)
        .create_offline_backup(
            &BackupBuildMetadataV1::new("0.1.0", "abc", "rustc", 1, vec![]).unwrap(),
        )
        .unwrap();
    assert_eq!(
        crate::RedbVerifiedArchiveBackup::open(&backup)
            .unwrap()
            .history(),
        stepped
    );
    let (repository, _) = archive(&scope, &backup);
    let stage = materialize(&scope, &backup, "stage");
    let path = stage.staged_database_file().to_path_buf();
    let stage = stage
        .begin_archive_replay(repository, &AtomicBool::new(false))
        .unwrap();
    let applier = validated_applier(&path);
    assert_eq!(applier.materialized_history().unwrap(), stepped);
    let replayed = stage.replay(applier, &AtomicBool::new(false)).unwrap();
    assert_eq!(replayed.history().lineage(), stepped.lineage());
    crate::startup::RedbOfflineIntegrityScrub::from_inputs(&path, inputs())
        .run_follower()
        .unwrap();
    replayed.discard().unwrap();
}

/// ADR-0403 decision 6 at the archive consumer: a step above its frame's
/// epoch, a raised frame without a step reader and a frame below the stepped
/// lineage are refused, with nothing persisted.
// req: CPC-027, REP-003
#[test]
fn an_archive_consumer_refuses_frames_below_its_lineage_and_steps_above_the_frame() {
    use crate::store::changelog_source_control::epoch_step::canonical_receipt;
    let scope = crate::test_path::ScopedDirectory::new("archive-step-refusals");
    let (backup, history) = crate::maintenance::archive_backup_tests::backup_current_source(&scope);
    let frame = |header: u64, prior: [u8; 32], receipts| {
        ChangelogFrameV3::new(
            ChangelogFrameBindingV3::new(
                history.lineage().database_id(),
                history.lineage().history_incarnation(),
                header,
                history.lineage().catalog_digest(),
                prior,
            )
            .unwrap(),
            receipts,
        )
        .unwrap()
        .encode()
        .unwrap()
    };
    let step = StoredEpochStepAdministrationV1::at_anchor(
        history.lineage(),
        history.tail(),
        LeadershipEpochV1::new(5).unwrap(),
        [0x5a; 32],
    )
    .unwrap();
    let step = canonical_receipt(&step).unwrap();
    let consumer = |name: &str, reader: bool| {
        let repository = crate::RedbVerifiedArchiveBackup::open(&backup)
            .unwrap()
            .open_archive(&scope.join(name), ArchiveEncryptionPostureV1::Unencrypted)
            .unwrap();
        let consumer = ArchiveConsumerV1::new(repository, history.lineage(), history.tail());
        if reader {
            consumer.with_epoch_steps(crate::archive_epoch_step_of_receipt_v1)
        } else {
            consumer
        }
    };
    let prior = history.tail().history_hash();
    let mut above = consumer("above", true);
    assert_eq!(
        above
            .append(frame(4, prior, vec![step.clone()]))
            .unwrap_err(),
        ArchiveConsumerErrorV1::InvalidFrame,
        "a step above its frame's epoch"
    );
    let mut unread = consumer("unread", false);
    assert_eq!(
        unread
            .append(frame(5, prior, vec![step.clone()]))
            .unwrap_err(),
        ArchiveConsumerErrorV1::ForeignLineage,
        "a raised frame without a step reader"
    );
    // A step naming a position other than the one its receipt follows.
    fn misplaced(receipt: &AuthoritativeTransactionV3) -> Option<StoredEpochStepAdministrationV1> {
        let step = crate::archive_epoch_step_of_receipt_v1(receipt)?;
        let at = step.predecessor();
        let elsewhere = ChangelogHistoryPointV3::new(at.sequence(), [0xee; 32], at.frontier());
        StoredEpochStepAdministrationV1::from_canonical_parts(
            step.administration_sequence(),
            step.database_id(),
            step.history_incarnation(),
            step.from_epoch(),
            step.to_epoch(),
            elsewhere,
            *step.designation_digest(),
        )
        .ok()
    }
    let repository = crate::RedbVerifiedArchiveBackup::open(&backup)
        .unwrap()
        .open_archive(
            &scope.join("misplaced"),
            ArchiveEncryptionPostureV1::Unencrypted,
        )
        .unwrap();
    let mut wrong = ArchiveConsumerV1::new(repository, history.lineage(), history.tail())
        .with_epoch_steps(misplaced);
    assert_eq!(
        wrong
            .append(frame(5, prior, vec![step.clone()]))
            .unwrap_err(),
        ArchiveConsumerErrorV1::InvalidFrame,
        "a step naming another predecessor"
    );
    assert_eq!(wrong.into_sink().position(), history.tail());
    let mut stepped = consumer("stepped", true);
    stepped.append(frame(5, prior, vec![step])).unwrap();
    assert_eq!(stepped.lineage().leadership_epoch().get(), 5);
    let below = ordinary_after(history, stepped.position());
    let position = stepped.position();
    stepped.begin_stream().unwrap();
    assert_eq!(
        stepped
            .append(frame(3, position.history_hash(), vec![below]))
            .unwrap_err(),
        ArchiveConsumerErrorV1::ForeignLineage,
        "a frame below the stepped lineage"
    );
    assert_eq!(stepped.into_sink().position(), position);
    for refused in [above, unread] {
        assert_eq!(
            refused.into_sink().position(),
            history.tail(),
            "nothing persisted"
        );
    }
}

#[test]
fn archive_restore_replays_current_v2_source_without_transferring_primary_admission() {
    let scope = crate::test_path::ScopedDirectory::new("archive-replay-v2");
    let (backup, original) =
        crate::maintenance::archive_backup_tests::backup_current_source(&scope);
    let (repository, last) = archive(&scope, &backup);
    let stage = materialize(&scope, &backup, "stage");
    let path = stage.staged_database_file().to_path_buf();
    let before = authority(&path, false);
    let stage = stage
        .begin_archive_replay(repository, &AtomicBool::new(false))
        .unwrap();
    assert_eq!(authority(&path, true), before);
    assert!(crate::RedbStore::open(&path).is_err());
    let applier = validated_applier(&path);
    assert_eq!(applier.materialized_history().unwrap(), original);
    let replayed = stage.replay(applier, &AtomicBool::new(false)).unwrap();
    assert_eq!(replayed.history().tail(), last);
    // Replay keeps the current source catalog: V2 by default, V3 on the leg.
    assert_eq!(
        replayed.history().lineage().catalog_digest(),
        original.lineage().catalog_digest()
    );
    assert_eq!(
        replayed.history().lineage().catalog_digest(),
        riffdb_storage_api::AuthoritativeStateCatalogV3.digest()
    );
    crate::startup::RedbOfflineIntegrityScrub::from_inputs(&path, inputs())
        .run_follower()
        .unwrap();
    replayed.discard().unwrap();
}

#[test]
fn archive_restore_replays_verified_full_backup_through_the_real_follower_applier() {
    let scope = crate::test_path::ScopedDirectory::new("archive-replay");
    let (backup, original) =
        crate::maintenance::archive_backup_tests::backup_current_source(&scope);
    let (repository, last) = archive(&scope, &backup);
    fs::write(scope.join("configured.redb"), b"current database untouched").unwrap();
    let stage = materialize(&scope, &backup, "stage");
    let path = stage.staged_database_file().to_path_buf();
    let before = authority(&path, false);
    let stage = stage
        .begin_archive_replay(repository, &AtomicBool::new(false))
        .unwrap();
    assert_eq!(
        authority(&path, true),
        before,
        "conversion preserves every replicated authoritative row"
    );
    assert!(crate::RedbStore::open(&path).is_err());
    let applier = validated_applier(stage.staged_database_file());
    assert_eq!(applier.materialized_history().unwrap(), original);
    let replayed = stage.replay(applier, &AtomicBool::new(false)).unwrap();
    assert_eq!(replayed.history().tail(), last);
    let after = authority(&path, true);
    let watermark = AuthoritativeNamespaceV1::RetentionWatermark;
    assert_eq!(
        after
            .iter()
            .filter(|row| row.namespace() != watermark)
            .collect::<Vec<_>>(),
        before.iter().collect::<Vec<_>>()
    );
    assert_eq!(
        after
            .iter()
            .filter(|row| row.namespace() == watermark)
            .count(),
        1
    );
    crate::startup::RedbOfflineIntegrityScrub::from_inputs(
        replayed.staged_database_file(),
        inputs(),
    )
    .run_follower()
    .unwrap();
    assert_eq!(
        fs::read(scope.join("configured.redb")).unwrap(),
        b"current database untouched"
    );
    assert_eq!(
        crate::RedbVerifiedArchiveBackup::open(&backup)
            .unwrap()
            .history(),
        original
    );
    replayed.discard().unwrap();
    assert!(!path.exists());
}

#[test]
fn archive_restore_preflight_refuses_damaged_or_foreign_archives_without_changing_copied_bytes() {
    for mode in 0..3 {
        let scope = crate::test_path::ScopedDirectory::new("archive-replay-preflight");
        let (backup, history) =
            crate::maintenance::archive_backup_tests::backup_current_source(&scope);
        let (repository, _) = archive(&scope, &backup);
        let repository = if mode == 1 {
            drop(repository);
            crate::RedbArchiveRepository::open(
                &scope.join("foreign"),
                history.lineage(),
                history.tail(),
                [0x55; 32],
                ArchiveEncryptionPostureV1::Unencrypted,
            )
            .unwrap()
        } else {
            repository
        };
        let stage = materialize(&scope, &backup, "stage");
        let witness = scope.join("witness.redb");
        fs::hard_link(stage.staged_database_file(), &witness).unwrap();
        let before = sha256_file(&witness).unwrap();
        if mode == 0 {
            fs::write(
                scope.join("archive").join(format!(
                    "frame-{:016x}.v3",
                    history.tail().sequence().get() + 1
                )),
                b"truncated",
            )
            .unwrap();
        }
        assert!(
            stage
                .begin_archive_replay(repository, &AtomicBool::new(mode == 2))
                .is_err()
        );
        assert_eq!(sha256_file(&witness).unwrap(), before);
        assert!(!scope.join("stage").exists());
        assert!(!scope.join("configured.redb").exists());
    }
}

#[test]
fn archive_restore_rejects_an_applier_for_another_file_even_with_the_same_history() {
    let scope = crate::test_path::ScopedDirectory::new("archive-replay-wrong-owner");
    let (backup, history) = crate::maintenance::archive_backup_tests::backup_current_source(&scope);
    let (repository, _) = archive(&scope, &backup);
    let stage = materialize(&scope, &backup, "stage")
        .begin_archive_replay(repository, &AtomicBool::new(false))
        .unwrap();
    let binding = crate::RedbVerifiedArchiveBackup::open(&backup).unwrap();
    let second_repository = binding
        .open_archive(
            &scope.join("second-archive"),
            ArchiveEncryptionPostureV1::Unencrypted,
        )
        .unwrap();
    let second = materialize(&scope, &backup, "second-stage")
        .begin_archive_replay(second_repository, &AtomicBool::new(false))
        .unwrap();
    let applier = validated_applier(second.staged_database_file());
    assert!(stage.replay(applier, &AtomicBool::new(false)).is_err());
    let unaffected = validated_applier(second.staged_database_file());
    assert_eq!(unaffected.materialized_history().unwrap(), history);
    unaffected.close().unwrap();
    assert!(!scope.join("stage").exists());
}

#[test]
fn archive_restore_drops_a_partial_private_replay_on_later_corruption() {
    let scope = crate::test_path::ScopedDirectory::new("archive-replay-late-corruption");
    let (backup, _) = crate::maintenance::archive_backup_tests::backup_current_source(&scope);
    let (repository, last) = archive(&scope, &backup);
    let stage = materialize(&scope, &backup, "stage")
        .begin_archive_replay(repository, &AtomicBool::new(false))
        .unwrap();
    let applier = validated_applier(stage.staged_database_file());
    fs::write(
        scope
            .join("archive")
            .join(format!("frame-{:016x}.v3", last.sequence().get())),
        b"corrupt second frame",
    )
    .unwrap();
    assert!(stage.replay(applier, &AtomicBool::new(false)).is_err());
    assert!(!scope.join("stage").exists());
    assert!(!scope.join("configured.redb").exists());
}

#[test]
fn archive_restore_crash_child() {
    let Some(root) = std::env::var_os("RIFFDB_ARCHIVE_REPLAY_ROOT") else {
        return;
    };
    let root = Path::new(&root);
    let backup = root.join("backup");
    let binding = crate::RedbVerifiedArchiveBackup::open(&backup).unwrap();
    let repository = binding
        .open_archive(
            &root.join("archive"),
            ArchiveEncryptionPostureV1::Unencrypted,
        )
        .unwrap();
    let stage = materialize_at(root, &backup, "stage")
        .begin_archive_replay(repository, &AtomicBool::new(false))
        .unwrap();
    let applier = validated_applier(stage.staged_database_file());
    let _replayed = stage.replay(applier, &AtomicBool::new(false)).unwrap();
    panic!("crash boundary did not fire");
}

#[test]
fn archive_restore_crashes_rebuild_the_private_stage_from_the_original_backup() {
    for edge in [
        "conversion-staged",
        "conversion-committed",
        "journal-removed",
        "frame-applied",
    ] {
        let scope = crate::test_path::ScopedDirectory::new("archive-replay-crash");
        let (backup, _) = crate::maintenance::archive_backup_tests::backup_current_source(&scope);
        let (repository, last) = archive(&scope, &backup);
        drop(repository);
        fs::write(scope.join("configured.redb"), b"untouched current").unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "maintenance::staged::archive_tests::archive_restore_crash_child",
                "--nocapture",
            ])
            .env("RIFFDB_ARCHIVE_REPLAY_ROOT", scope.join(""))
            .env("RIFFDB_ARCHIVE_REPLAY_CRASH", edge)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(98), "{edge}");
        assert_eq!(
            fs::read(scope.join("configured.redb")).unwrap(),
            b"untouched current"
        );
        let binding = crate::RedbVerifiedArchiveBackup::open(&backup).unwrap();
        let repository = binding
            .open_archive(
                &scope.join("archive"),
                ArchiveEncryptionPostureV1::Unencrypted,
            )
            .unwrap();
        let stage = materialize(&scope, &backup, "stage")
            .begin_archive_replay(repository, &AtomicBool::new(false))
            .unwrap();
        let applier = validated_applier(stage.staged_database_file());
        let result = stage.replay(applier, &AtomicBool::new(false)).unwrap();
        assert_eq!(result.history().tail(), last);
        crate::startup::RedbOfflineIntegrityScrub::from_inputs(
            result.staged_database_file(),
            inputs(),
        )
        .run_follower()
        .unwrap();
        result.discard().unwrap();
    }
}

#[test]
fn archive_restore_retries_replay_the_frozen_prefix_after_archive_advances() {
    for empty in [false, true] {
        let scope = crate::test_path::ScopedDirectory::new("archive-replay-frozen");
        let (backup, original) =
            crate::maintenance::archive_backup_tests::backup_current_source(&scope);
        let (repository, last) = archive(&scope, &backup);
        let first = repository.frames().next().unwrap().unwrap().0;
        assert_ne!(first.covered(), last);
        let current = fs::read(scope.join("archive/CURRENT")).unwrap();
        let stage = materialize(&scope, &backup, "stage");
        let selection = ArchiveRestoreSelectionV3::new(
            stage.manifest_identity().clone(),
            original.lineage(),
            original.tail(),
            if empty {
                ArchiveRestoreSuffixV3::Empty
            } else {
                ArchiveRestoreSuffixV3::Terminal(Box::new(first))
            },
        )
        .unwrap();
        let expected = if empty {
            original.tail()
        } else {
            first.covered()
        };
        let stage = stage
            .begin_selected_archive_replay(repository, selection.clone(), &AtomicBool::new(false))
            .unwrap();
        let applier = validated_applier(stage.staged_database_file());
        let replayed = stage.replay(applier, &AtomicBool::new(false)).unwrap();
        assert_eq!(replayed.history().tail(), expected);
        assert_eq!(replayed.selection(), &selection);
        crate::startup::RedbOfflineIntegrityScrub::from_inputs(
            replayed.staged_database_file(),
            inputs(),
        )
        .run_follower()
        .unwrap();
        assert_eq!(fs::read(scope.join("archive/CURRENT")).unwrap(), current);
        assert!(!scope.join("configured.redb").exists());
        replayed.discard().unwrap();
    }
}

#[path = "archive_publication_tests.rs"]
mod publication;

#[path = "archive_preparation_tests.rs"]
mod preparation;

// req: REC-001, REC-005, REC-006, REC-007, STO-032
#[test]
fn staged_normalization_preserves_backup_authority_and_configured_source() {
    let scope = crate::test_path::ScopedDirectory::new("staged-normalization-authority");
    let (backup, _) = crate::maintenance::archive_backup_tests::backup_current_source(&scope);
    let original = crate::backup::validate_immutable_backup(&backup).unwrap();
    let configured = scope.join("configured.redb");
    fs::write(&configured, b"configured source remains untouched").unwrap();
    let raw = scope.join("raw");
    let normalized = scope.join("normalized");
    let ordinary = crate::RedbOfflineRestore::bind(&backup, &raw)
        .restore_offline_backup(OfflineRestoreOverwritePolicyV1::RefuseNonEmpty)
        .unwrap();
    let staged = crate::RedbOfflineRestore::bind(&backup, &normalized)
        .restore_staged_backup(&configured)
        .unwrap();
    assert_eq!(ordinary, staged);
    let OfflineRestoreResultV1::Restored { manifest } = staged else {
        panic!("empty target must restore");
    };
    assert_eq!(*manifest, original.0);
    assert_eq!(
        authority(&raw.join(DATABASE_ARTIFACT_FILE_NAME), false),
        authority(&normalized.join(DATABASE_ARTIFACT_FILE_NAME), false)
    );
    assert_eq!(
        crate::backup::validate_immutable_backup(&backup).unwrap(),
        original
    );
    assert_eq!(
        fs::read(&configured).unwrap(),
        b"configured source remains untouched"
    );
    // The public staged owner must still perform its complete physical,
    // structural and catalog validation after the same private normalization.
    let validated = materialize(&scope, &backup, "validated");
    assert_eq!(
        authority(validated.staged_database_file(), false),
        authority(&normalized.join(DATABASE_ARTIFACT_FILE_NAME), false)
    );
    validated.discard().unwrap();
}

// req: REC-001, REC-007, STO-032
#[test]
fn staged_normalization_refuses_a_nonempty_private_target_without_overwrite() {
    let scope = crate::test_path::ScopedDirectory::new("staged-normalization-no-overwrite");
    let (backup, _) = crate::maintenance::archive_backup_tests::backup_current_source(&scope);
    let original = crate::backup::validate_immutable_backup(&backup).unwrap();
    let target = scope.join("occupied");
    fs::create_dir(&target).unwrap();
    let sentinel = target.join("sentinel");
    fs::write(&sentinel, b"existing private target").unwrap();
    let result = crate::RedbOfflineRestore::bind(&backup, &target)
        .restore_staged_backup(&scope.join("configured.redb"))
        .unwrap();
    assert_eq!(result, OfflineRestoreResultV1::TargetNotEmpty);
    assert_eq!(fs::read(&sentinel).unwrap(), b"existing private target");
    assert_eq!(fs::read_dir(&target).unwrap().count(), 1);
    assert_eq!(
        crate::backup::validate_immutable_backup(&backup).unwrap(),
        original
    );
}

fn force_staged_allocator_repair(path: &Path) {
    let mut bytes = std::fs::read(path).unwrap();
    assert_eq!(&bytes[..9], b"redb\x1a\x0a\xa9\x0d\x0a");
    assert_eq!(bytes[9] & 2, 0, "fixture must begin clean");
    bytes[9] = (bytes[9] | 2) & !4;
    std::fs::write(path, bytes).unwrap();
}

// req: REC-001, REC-002, REC-006, END-001
#[test]
fn staged_authorization_open_refuses_engine_repair_without_changing_private_bytes() {
    let scope = crate::test_path::ScopedDirectory::new("stage-auth-repair-refusal");
    let (backup, _) = crate::maintenance::archive_backup_tests::backup_current_source(&scope);
    let original = std::fs::read(backup.join(crate::backup::DATABASE_ARTIFACT_FILE_NAME)).unwrap();
    let stage = materialize(&scope, &backup, "auth-stage");
    force_staged_allocator_repair(stage.staged_database_file());
    let damaged = std::fs::read(stage.staged_database_file()).unwrap();
    let error = stage
        .open_authorization_store(
            crate::RedbCommitProfile::Standard,
            Arc::new(NoChangelogPublicationPort),
        )
        .expect_err("private authorization open must refuse engine repair");
    assert_eq!(error.kind(), StorageErrorKind::CorruptData);
    assert_eq!(
        std::fs::read(stage.staged_database_file()).unwrap(),
        damaged
    );
    assert_eq!(
        std::fs::read(backup.join(crate::backup::DATABASE_ARTIFACT_FILE_NAME)).unwrap(),
        original
    );
    assert!(!scope.join("configured.redb").exists());
}

// req: REC-001, REC-006, END-001
#[test]
fn staged_authorization_open_preserves_native_exclusion_and_healthy_reopen() {
    let scope = crate::test_path::ScopedDirectory::new("stage-auth-native-exclusion");
    let (backup, _) = crate::maintenance::archive_backup_tests::backup_current_source(&scope);
    let original = std::fs::read(backup.join(crate::backup::DATABASE_ARTIFACT_FILE_NAME)).unwrap();
    let stage = materialize(&scope, &backup, "auth-stage");
    let owner = stage
        .open_authorization_store(
            crate::RedbCommitProfile::Standard,
            Arc::new(NoChangelogPublicationPort),
        )
        .expect("healthy private authorization open");
    assert!(
        stage
            .open_authorization_store(
                crate::RedbCommitProfile::Standard,
                Arc::new(NoChangelogPublicationPort),
            )
            .is_err()
    );
    drop(owner);
    let reopened = stage
        .open_authorization_store(
            crate::RedbCommitProfile::Standard,
            Arc::new(NoChangelogPublicationPort),
        )
        .expect("healthy stage reopens after the prior owner releases");
    drop(reopened);
    assert_eq!(
        std::fs::read(backup.join(crate::backup::DATABASE_ARTIFACT_FILE_NAME)).unwrap(),
        original
    );
    assert!(!scope.join("configured.redb").exists());
}

// req: REC-001, REC-002, REC-006, REC-008
#[test]
fn staged_seal_refuses_engine_repair_after_complete_validation() {
    let scope = crate::test_path::ScopedDirectory::new("stage-seal-repair-refusal");
    let (backup, _) = crate::maintenance::archive_backup_tests::backup_current_source(&scope);
    let original = std::fs::read(backup.join(crate::backup::DATABASE_ARTIFACT_FILE_NAME)).unwrap();
    let stage = materialize(&scope, &backup, "seal-stage");
    let id = stage.manifest_identity().database_id();
    force_staged_allocator_repair(stage.staged_database_file());
    let result = stage.seal_after_validation(id).map(|_| ());
    assert_eq!(
        std::fs::read(backup.join(crate::backup::DATABASE_ARTIFACT_FILE_NAME)).unwrap(),
        original
    );
    assert!(!scope.join("configured.redb").exists());
    assert_eq!(
        result
            .expect_err("stage sealing must refuse engine repair")
            .kind(),
        StorageErrorKind::CorruptData
    );
}

// req: REC-001, REC-002, REC-006, REC-008
#[test]
fn staged_stamp_refuses_changed_bytes_after_sealing() {
    let scope = crate::test_path::ScopedDirectory::new("stage-stamp-seal-refusal");
    let (backup, _) = crate::maintenance::archive_backup_tests::backup_current_source(&scope);
    let original = std::fs::read(backup.join(crate::backup::DATABASE_ARTIFACT_FILE_NAME)).unwrap();
    let stage = materialize(&scope, &backup, "stamp-stage");
    let id = stage.manifest_identity().database_id();
    let mut sealed = stage.seal_after_validation(id).unwrap();
    sealed
        .apply_published_history_incarnation(
            2,
            riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                .unwrap(),
        )
        .unwrap();
    sealed
        .apply_published_history_incarnation(
            2,
            riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                .unwrap(),
        )
        .unwrap();
    force_staged_allocator_repair(&sealed.staged_database_file);
    let damaged = std::fs::read(&sealed.staged_database_file).unwrap();
    let result = sealed.apply_published_history_incarnation(
        3,
        riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10]).unwrap(),
    );
    assert_eq!(
        std::fs::read(backup.join(crate::backup::DATABASE_ARTIFACT_FILE_NAME)).unwrap(),
        original
    );
    assert!(!scope.join("configured.redb").exists());
    assert_eq!(
        result
            .expect_err("incarnation stamping must refuse changed sealed bytes")
            .kind(),
        StorageErrorKind::CorruptData
    );
    assert_eq!(
        std::fs::read(&sealed.staged_database_file).unwrap(),
        damaged
    );
    assert_eq!(sealed.staged_history_incarnation(), 2);
}

fn assert_identical_private_artifact_replacement_is_refused(artifact: &str, sealed: bool) {
    let scope = crate::test_path::ScopedDirectory::new("stage-identical-replacement");
    let (backup, _) = crate::maintenance::archive_backup_tests::backup_current_source(&scope);
    let original_backup =
        std::fs::read(backup.join(crate::backup::DATABASE_ARTIFACT_FILE_NAME)).unwrap();
    let stage = materialize(&scope, &backup, "identity-stage");
    let id = stage.manifest_identity().database_id();
    let path = match artifact {
        "primary" => stage.staged_database_file().to_path_buf(),
        "journal" => crate::journal::journal_path(stage.staged_database_file()),
        "marker" => crate::durable_format_marker_path(stage.staged_database_file()),
        _ => unreachable!("closed test artifact selection"),
    };
    let (unsealed_stage, sealed_stage) = if sealed {
        (None, Some(stage.seal_after_validation(id).unwrap()))
    } else {
        (Some(stage), None)
    };
    let bytes = std::fs::read(&path).unwrap();
    std::fs::rename(&path, scope.join("detached-original")).unwrap();
    std::fs::write(&path, &bytes).unwrap();
    let mut replacement = std::fs::File::open(&path).unwrap();
    let result = match sealed_stage {
        Some(mut stage) => stage.apply_published_history_incarnation(
            2,
            riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                .unwrap(),
        ),
        None => unsealed_stage
            .unwrap()
            .seal_after_validation(id)
            .map(|_| ()),
    };
    let mut observed = Vec::new();
    std::io::Read::read_to_end(&mut replacement, &mut observed).unwrap();
    assert!(
        observed == bytes,
        "a replacement is never opened for mutation"
    );
    assert!(
        std::fs::read(backup.join(crate::backup::DATABASE_ARTIFACT_FILE_NAME)).unwrap()
            == original_backup,
        "immutable backup bytes are preserved"
    );
    assert!(!scope.join("configured.redb").exists());
    assert_eq!(
        result
            .expect_err("identical bytes cannot replace retained artifact identity")
            .kind(),
        StorageErrorKind::CorruptData,
    );
}

// req: REC-001, REC-006, END-001
#[test]
fn staged_seal_refuses_identical_primary_replacement() {
    assert_identical_private_artifact_replacement_is_refused("primary", false);
}

// req: REC-001, REC-006, END-001
#[test]
fn staged_seal_refuses_identical_journal_replacement() {
    assert_identical_private_artifact_replacement_is_refused("journal", false);
}

// req: REC-001, REC-006, END-001
#[test]
fn staged_seal_refuses_identical_marker_replacement() {
    assert_identical_private_artifact_replacement_is_refused("marker", false);
}

// req: REC-001, REC-006, END-001
#[test]
fn staged_stamp_refuses_identical_primary_replacement() {
    assert_identical_private_artifact_replacement_is_refused("primary", true);
}

// req: REC-001, REC-006, END-001
#[test]
fn staged_stamp_refuses_identical_journal_replacement() {
    assert_identical_private_artifact_replacement_is_refused("journal", true);
}

// req: REC-001, REC-006, END-001
#[test]
fn staged_stamp_refuses_identical_marker_replacement() {
    assert_identical_private_artifact_replacement_is_refused("marker", true);
}
