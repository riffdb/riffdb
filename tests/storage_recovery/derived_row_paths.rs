//! ADR-0420 decision 2 and Amendment 1 item 5: every path that writes
//! `COMMITS`, `OUTBOX` or `OUTBOX_STATUS` rows outside the primary's own
//! commit, checkpoint and retention keeps the derived `COMMAND_LOCATORS` and
//! `OUTBOX_PENDING` rows exact. Each test builds one history whose events sit
//! in every delivery state with one pruned segment, runs a path (follower
//! bootstrap transfer and receipts, restore from backup, archive replay),
//! then requires complete validation to report no finding and the derived
//! tables to equal the rows recomputed, here, from the path's own sources.
// req: STO-031, REC-001
use super::*;
use riffdb_storage_api::{
    ArchiveConsumerV1, ArchiveEncryptionPostureV1, BackupBuildMetadataV1,
    CommandDerivedIndexKindV1, CommandDerivedMemberV1, OfflineBackupPersistencePort,
    OfflineRestoreOverwritePolicyV1, OfflineRestorePersistencePort, OfflineRestoreResultV1,
    OutboxDeadLetterV1, OutboxDeliveryStateV1, OutboxRetryV1, OutboxSucceedV1,
    StoredOutboxStatusV1, decode_command_segment_v1, locator_segment_decode_work_bound_v1,
    proto_codec::decode_outbox_status_v1,
};
use riffdb_storage_api::{
    OfflineMaintenanceAdmissionV1, OfflineMaintenanceReceiptPersistencePort,
    OfflineMaintenanceReceiptPhaseV1, OfflineMaintenanceReceiptTransitionV1,
    OfflineMaintenanceReceiptV1,
};
use riffdb_storage_redb::{
    RedbMaintenanceStorage, RedbOfflineBackup, RedbOfflineRestore, RedbVerifiedArchiveBackup,
    promote_follower_fixture, resolve_history_row_fixture,
};
use riffdb_types::{
    ActorId, ActorKind, BackupNameV1, CapabilityId, OfflineMaintenanceOperationId,
    OfflineMaintenanceOperationKind, OfflineMaintenanceReplacementConfirmation,
    offline_maintenance_input_hash,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::AtomicBool;

/// Commands, each emitting one event, per committed segment.
const SEGMENT: u64 = 4;
const COMMANDS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("commits");
const INTENTS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("outbox");
const STATUSES: TableDefinition<&[u8], &[u8]> = TableDefinition::new("outbox_status");
const LOCATORS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("command_locators");
const PENDING: TableDefinition<&[u8], &[u8]> = TableDefinition::new("outbox_pending");

/// The derived rows of one store: `COMMAND_LOCATORS` key to value, and the
/// `OUTBOX_PENDING` keys (each value is the version byte).
#[derive(Debug, Eq, PartialEq)]
struct DerivedRows {
    locators: BTreeMap<Vec<u8>, Vec<u8>>,
    pending: BTreeSet<Vec<u8>>,
}

impl DerivedRows {
    fn pending_states(&self) -> BTreeSet<u8> {
        self.pending.iter().map(|key| key[0]).collect()
    }
}

const fn kind_tag(kind: CommandDerivedIndexKindV1) -> u8 {
    match kind {
        CommandDerivedIndexKindV1::Idempotency => 1,
        CommandDerivedIndexKindV1::Provenance => 2,
        CommandDerivedIndexKindV1::AuditSequence => 3,
        CommandDerivedIndexKindV1::AuditRequest => 4,
        CommandDerivedIndexKindV1::EventRoute => 5,
        CommandDerivedIndexKindV1::PendingOutbox => 6,
    }
}

const fn member_tag(member: CommandDerivedMemberV1) -> u8 {
    match member {
        CommandDerivedMemberV1::Command => 1,
        CommandDerivedMemberV1::AuditStarted => 2,
        CommandDerivedMemberV1::AuditTerminal => 3,
        CommandDerivedMemberV1::Event => 4,
    }
}

/// The pending-outbox state an event's status names: 1 for no row or
/// `Pending`, 2 `Delivering`, 3 `DeadLetter`, none once `Delivered`.
fn pending_state(status: Option<&[u8]>) -> Option<u8> {
    let Some(status) = status else {
        return Some(1);
    };
    let status = decode_outbox_status_v1(status)
        .expect("a decodable status row")
        .into_parts()
        .0;
    match status.state() {
        OutboxDeliveryStateV1::Pending(_) => Some(1),
        OutboxDeliveryStateV1::Delivering { .. } => Some(2),
        OutboxDeliveryStateV1::DeadLetter { .. } => Some(3),
        OutboxDeliveryStateV1::Delivered { .. } => None,
    }
}

/// Recomputes the derived rows of a closed store from its `COMMITS`,
/// `OUTBOX` and `OUTBOX_STATUS` rows alone, by the frozen ADR-0420 encoding
/// (decision 1's 15-byte value; Amendment 1's state byte and event key).
fn recomputed_rows(path: &Path) -> DerivedRows {
    let database = Database::open(path).expect("open the closed store raw");
    let read = database.begin_read().expect("raw read");
    let mut locators = BTreeMap::new();
    let mut events = Vec::new();
    for entry in read
        .open_table(COMMANDS)
        .expect("commits")
        .iter()
        .expect("iterate commits")
    {
        let (_, value) = entry.expect("commits row");
        let bytes =
            resolve_history_row_fixture(path, value.value()).expect("resolve a commits row");
        if locator_segment_decode_work_bound_v1(&bytes)
            .expect("classify a commits row")
            .is_none()
        {
            continue;
        }
        let segment = decode_command_segment_v1(&bytes)
            .expect("decode a command segment")
            .into_parts()
            .0;
        let first = segment.first_commit_sequence().get();
        for entry in segment.manifest().entries() {
            let tag = kind_tag(entry.kind());
            let mut key = vec![tag];
            key.extend_from_slice(entry.exact_key());
            let mut row = vec![1, tag];
            row.extend_from_slice(&first.to_be_bytes());
            row.extend_from_slice(&entry.command_ordinal().to_be_bytes());
            row.push(member_tag(entry.member()));
            row.extend_from_slice(&entry.member_ordinal().to_be_bytes());
            if entry.kind() == CommandDerivedIndexKindV1::PendingOutbox {
                events.push(entry.exact_key().to_vec());
            }
            assert!(locators.insert(key, row).is_none(), "one row per key");
        }
    }
    for entry in read
        .open_table(INTENTS)
        .expect("outbox")
        .iter()
        .expect("iterate outbox")
    {
        events.push(entry.expect("outbox row").0.value().to_vec());
    }
    let statuses = read.open_table(STATUSES).expect("outbox_status");
    let mut pending = BTreeSet::new();
    for event in events {
        let status = statuses.get(event.as_slice()).expect("status read");
        if let Some(state) = pending_state(status.as_ref().map(|row| row.value())) {
            let mut key = vec![state];
            key.extend_from_slice(&event);
            assert!(pending.insert(key), "one row per event");
        }
    }
    DerivedRows { locators, pending }
}

/// The derived rows a closed store holds.
fn stored_rows(path: &Path) -> DerivedRows {
    let database = Database::open(path).expect("open the closed store raw");
    let read = database.begin_read().expect("raw read");
    let locators = read
        .open_table(LOCATORS)
        .expect("command_locators")
        .iter()
        .expect("iterate locators")
        .map(|entry| {
            let (key, value) = entry.expect("locator row");
            (key.value().to_vec(), value.value().to_vec())
        })
        .collect();
    let pending = read
        .open_table(PENDING)
        .expect("outbox_pending")
        .iter()
        .expect("iterate pending")
        .map(|entry| {
            let (key, value) = entry.expect("pending row");
            assert_eq!(value.value(), [1_u8], "the pending value is its version");
            key.value().to_vec()
        })
        .collect();
    DerivedRows { locators, pending }
}

/// The derived tables equal the rows recomputed from the store's sources,
/// and the history reached every row kind this test meant it to.
fn assert_exact_derived_rows(path: &Path, what: &str) {
    let expected = recomputed_rows(path);
    assert_eq!(
        stored_rows(path),
        expected,
        "{what}: COMMAND_LOCATORS and OUTBOX_PENDING equal the rows derived from COMMITS, OUTBOX \
         and OUTBOX_STATUS"
    );
    assert!(!expected.locators.is_empty(), "{what}: locator rows exist");
    assert_eq!(
        expected.pending_states(),
        BTreeSet::from([1, 2, 3]),
        "{what}: pending, delivering and dead-letter rows all exist"
    );
}

/// The first sequence of the oldest segment a closed store retains.
fn first_retained_sequence(path: &Path) -> u64 {
    stored_rows(path)
        .locators
        .values()
        .map(|value| u64::from_be_bytes(value[2..10].try_into().expect("first sequence")))
        .min()
        .expect("a retained segment")
}

fn timestamp(seconds: i64) -> Timestamp {
    Timestamp::new(1_700_000_000 + seconds, 0).expect("timestamp")
}

fn destination() -> OutboxDestinationIdV1 {
    OutboxDestinationIdV1::new("derived-row-destination").expect("destination")
}

fn event_at(sequence: u64) -> EventId {
    EventId::new(CommitSequence::new(sequence).expect("event sequence"), 0)
}

fn applied(result: OutboxTransitionResultV1) -> StoredOutboxStatusV1 {
    match result {
        OutboxTransitionResultV1::Applied(status) => status,
        other => panic!("the transition applies: {other:?}"),
    }
}

/// Claims a never-attempted event: `Delivering`.
fn claim(ports: &mut RedbOperationalPorts, sequence: u64) -> StoredOutboxStatusV1 {
    let claim = OutboxClaimV1::new(
        event_at(sequence),
        OutboxStatusObservationV1::AbsentInitialPending,
        destination(),
        timestamp(10),
        timestamp(70),
    )
    .expect("claim");
    applied(ports.claim_outbox(&claim).expect("claim the event"))
}

/// Claims and delivers a never-attempted event: `Delivered`.
fn deliver(ports: &mut RedbOperationalPorts, sequence: u64) {
    let delivering = claim(ports, sequence);
    let success = OutboxSucceedV1::new(delivering, timestamp(20)).expect("success");
    applied(ports.succeed_outbox(&success).expect("deliver the event"));
}

/// Claims and returns an event to explicit `Pending`.
fn retry(ports: &mut RedbOperationalPorts, sequence: u64) -> StoredOutboxStatusV1 {
    let delivering = claim(ports, sequence);
    let retry = OutboxRetryV1::new(delivering, Some(timestamp(30)), None).expect("retry");
    applied(ports.retry_outbox(&retry).expect("retry the event"))
}

/// Claims and delivers an explicitly pending event.
fn deliver_retried(ports: &mut RedbOperationalPorts, pending: StoredOutboxStatusV1) {
    let claim = OutboxClaimV1::new(
        pending.event_id(),
        OutboxStatusObservationV1::Present(pending),
        destination(),
        timestamp(60),
        timestamp(90),
    )
    .expect("claim the retried event");
    let delivering = applied(ports.claim_outbox(&claim).expect("claim the retried event"));
    succeed(ports, delivering);
}

/// Delivers a claimed event.
fn succeed(ports: &mut RedbOperationalPorts, delivering: StoredOutboxStatusV1) {
    let success = OutboxSucceedV1::new(delivering, timestamp(65)).expect("success");
    applied(
        ports
            .succeed_outbox(&success)
            .expect("deliver the claimed event"),
    );
}

/// Dead-letters a never-attempted event.
fn dead_letter(ports: &mut RedbOperationalPorts, sequence: u64) {
    let dead = OutboxDeadLetterV1::new(
        event_at(sequence),
        OutboxStatusObservationV1::AbsentInitialPending,
        Some(destination()),
        timestamp(40),
        None,
    )
    .expect("dead letter");
    applied(
        ports
            .dead_letter_outbox(&dead)
            .expect("dead-letter the event"),
    );
}

/// Commits commands `first..first + SEGMENT` as one segment.
fn commit_segment(ports: &RedbOperationalPorts, first: u64) {
    let batch = (first..first + SEGMENT)
        .map(command_fixture_at)
        .collect::<Vec<_>>();
    commit_command_group(ports, &batch);
}

/// Three segments of one-event commands. The first is delivered and pruned
/// online; the second's events are delivering, delivered, dead-lettered and
/// explicitly pending; the third's have no status row. Returns the
/// delivering status.
fn derived_history(ports: &mut RedbOperationalPorts) -> StoredOutboxStatusV1 {
    for segment in 0..3 {
        commit_segment(ports, 1 + segment * SEGMENT);
    }
    for sequence in 1..=SEGMENT {
        deliver(ports, sequence);
    }
    let delivering = claim(ports, SEGMENT + 1);
    deliver(ports, SEGMENT + 2);
    dead_letter(ports, SEGMENT + 3);
    let _ = retry(ports, SEGMENT + 4);
    prune_first_segment(ports);
    delivering
}

fn prune_first_segment(ports: &RedbOperationalPorts) {
    prune_segment_through(ports, SEGMENT);
}

/// One online step prunes the oldest retained segment, ending at `through`.
fn prune_segment_through(ports: &RedbOperationalPorts, through: u64) {
    assert_eq!(
        ports
            .online_retention_step(
                NonZeroU64::new(2 * SEGMENT).expect("retained"),
                NonZeroU64::new(SEGMENT).expect("step"),
            )
            .expect("prune the oldest segment"),
        riffdb_storage_redb::OnlineRetentionStep::Advanced {
            through,
            sequences: SEGMENT,
        },
        "the delivered oldest segment is pruned"
    );
}

/// Complete validation, without a validated-prefix skip so the derived
/// tables' lengths are compared too, reports no finding.
fn assert_primary_validates(path: &Path, what: &str) {
    strip_checkpoint_meta(path);
    let findings = collect_structural_findings(RedbStore::open(path).expect("open the store"));
    assert!(
        findings.is_empty(),
        "{what}: complete validation: {findings:?}"
    );
}

/// The follower's complete validation, likewise without a skip;
/// `open_follower` asserts that every structural page is empty.
fn assert_follower_validates(path: &Path) {
    strip_checkpoint_meta(path);
    drop(prefix_predecessors::open_follower(path));
}

/// The frames a follower at `baseline` has yet to apply.
fn frames_after(ports: &RedbOperationalPorts, baseline: ChangelogHistoryStateV3) -> Vec<Vec<u8>> {
    let pin = ports.published_changelog_snapshot_v3().expect("pin");
    let mut emitter = riffdb_storage_api::ChangelogFrameCursorV3::open(
        pin.as_ref(),
        riffdb_storage_api::ReplicationHandshakeV3::new(
            baseline.lineage(),
            baseline.tail(),
            riffdb_storage_api::ChangelogFrameV3::IDENTITY,
            baseline.lineage().catalog_digest(),
            riffdb_storage_api::MAX_CHANGELOG_FRAME_BYTES as u64,
            riffdb_storage_api::MAX_STAGED_COMMANDS as u64,
        )
        .expect("handshake"),
    )
    .expect("frame cursor");
    let mut frames = Vec::new();
    while let Some(frame) = emitter.next_coalesced_frame().expect("next frame") {
        assert!(frames.len() < 64, "bounded fixture history");
        frames.push(frame.into_bytes());
    }
    frames
}

// req: STO-031, REC-001, REP-002
/// A follower bootstrapped from a primary whose history holds every delivery
/// state and a pruned segment, then fed receipts that commit a segment, move
/// statuses out of their states and prune a segment the follower holds,
/// keeps exactly the derived rows of its own sources at each point, and its
/// complete validation finds nothing.
#[test]
fn follower_bootstrap_and_receipts_derive_exact_locator_and_pending_rows() {
    let source = TestDatabasePath::new("derived-rows-follower-source");
    install_fixture(&source.0);
    let (mut ports, receiver) = observed_ports(&source.0, RedbCommitProfile::Standard);
    for segment in 0..3 {
        commit_segment(&ports, 1 + segment * SEGMENT);
    }
    for sequence in 1..=SEGMENT {
        deliver(&mut ports, sequence);
    }
    prune_first_segment(&ports);
    // The second segment: delivering, delivered, explicitly pending, and no
    // status row; the third: a dead letter and three without a status row.
    let delivering = claim(&mut ports, SEGMENT + 1);
    deliver(&mut ports, SEGMENT + 2);
    let pending = retry(&mut ports, SEGMENT + 3);
    dead_letter(&mut ports, 2 * SEGMENT + 1);
    let follower = source.0.with_extension("follower.redb");
    let baseline = prefix_predecessors::bootstrap(&ports, &follower);
    assert_follower_validates(&follower);
    assert_exact_derived_rows(&follower, "after the bootstrap transfer");

    // Receipts: a new segment with a claimed event, the second segment's
    // events delivered from each state, and that segment pruned.
    commit_segment(&ports, 1 + 3 * SEGMENT);
    claim(&mut ports, 3 * SEGMENT + 1);
    succeed(&mut ports, delivering);
    deliver_retried(&mut ports, pending);
    deliver(&mut ports, SEGMENT + 4);
    prune_segment_through(&ports, 2 * SEGMENT);
    let frames = frames_after(&ports, baseline);
    assert!(
        !frames.is_empty(),
        "the source wrote receipts after the bootstrap"
    );
    drop(receiver);
    drop(ports);
    {
        let mut applier = prefix_predecessors::open_follower(&follower);
        for frame in &frames {
            applier.apply_frame(frame).expect("apply a received frame");
        }
    }
    assert_follower_validates(&follower);
    assert_exact_derived_rows(&follower, "after the received receipts");
    assert_eq!(
        first_retained_sequence(&follower),
        2 * SEGMENT + 1,
        "the follower applied the received prune"
    );
}

// req: STO-031, REC-001
/// A store restored from an offline backup of a primary whose history holds
/// every delivery state and a pruned segment holds exactly the derived rows
/// of its own sources, and its complete validation finds nothing. An offline
/// backup is taken of a fully checkpointed store (its journal carries no
/// suffix) and restore copies whole files, so the rows travel with the bytes;
/// this test fails if a restore loses or alters any of them.
#[test]
fn restore_from_backup_keeps_exact_locator_and_pending_rows() {
    let scope = ScratchScope::new("derived-rows-restore");
    let source = scope.path().join("source.redb");
    install_fixture(&source);
    let (mut ports, receiver) = observed_ports(&source, RedbCommitProfile::Standard);
    let _ = derived_history(&mut ports);
    commit_segment(&ports, 1 + 3 * SEGMENT);
    deliver(&mut ports, 3 * SEGMENT + 1);
    claim(&mut ports, 3 * SEGMENT + 2);
    drop(receiver);
    // An offline backup requires a store whose journal holds no suffix.
    assert_eq!(
        ports.complete_graceful_close().lifecycle(),
        riffdb_storage_redb::GracefulLifecycleOutcomeV1::CleanCommitted
    );
    drop(ports);

    let backup = scope.path().join("backup");
    RedbOfflineBackup::bind(&source, &backup)
        .create_offline_backup(
            &BackupBuildMetadataV1::new("0.1.0", "0123456789abcdef", "rustc-1.97.0", 1, vec![])
                .expect("build metadata"),
        )
        .expect("offline backup");
    let target = scope.path().join("restored");
    assert!(matches!(
        RedbOfflineRestore::bind(&backup, &target)
            .restore_offline_backup(OfflineRestoreOverwritePolicyV1::RefuseNonEmpty)
            .expect("restore the backup"),
        OfflineRestoreResultV1::Restored { .. }
    ));
    let restored = target.join("database.redb");
    assert_primary_validates(&restored, "the restored store");
    assert_exact_derived_rows(&restored, "the restored store");
    assert_eq!(first_retained_sequence(&restored), SEGMENT + 1, "pruned");
}

// req: STO-031, REC-001
/// A store restored from an online backup of a live Standard primary holds
/// exactly the derived rows of its own sources, and its complete validation
/// finds nothing. The primary is not closed: its last commits and status
/// moves sit in the uncheckpointed journal suffix, which the online backup
/// writes into its artifact beside the checkpoint root's tables, so the
/// suffix's locator and pending rows must travel with it.
#[test]
fn restore_from_online_backup_keeps_exact_locator_and_pending_rows() {
    let scope = ScratchScope::new("derived-rows-online-backup");
    let source = scope.path().join("source.redb");
    let database = install_fixture(&source).lineage().database_id();
    let (mut ports, receiver) = observed_ports(&source, RedbCommitProfile::Standard);
    let shared = ports.shared_ports();
    let _ = derived_history(&mut ports);
    commit_segment(&ports, 1 + 3 * SEGMENT);
    deliver(&mut ports, 3 * SEGMENT + 1);
    claim(&mut ports, 3 * SEGMENT + 2);

    let backups = scope.path().join("backups");
    std::fs::create_dir(&backups).expect("backups directory");
    let (mut maintenance, _) =
        RedbMaintenanceStorage::open(&source, &backups).expect("maintenance beside the primary");
    let name = BackupNameV1::new("online").expect("backup name");
    let operation =
        OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(1234, [0x81; 10])
            .expect("operation id");
    let confirmation = OfflineMaintenanceReplacementConfirmation::NotProvided;
    let mut receipt = OfflineMaintenanceReceiptV1::accepted(
        operation,
        OfflineMaintenanceOperationKind::CreateBackup,
        name.clone(),
        offline_maintenance_input_hash(
            OfflineMaintenanceOperationKind::CreateBackup,
            &name,
            confirmation,
        ),
        confirmation,
        OfflineMaintenanceAdmissionV1::new(
            ActorId::new("operator").expect("actor"),
            ActorKind::Human,
            CapabilityId::from_unix_milliseconds_and_random(1234, [0x82; 10]).expect("capability"),
            None,
        ),
    )
    .expect("accepted receipt");
    receipt
        .record_source_database_id(database)
        .expect("source database");
    for phase in [
        OfflineMaintenanceReceiptPhaseV1::Draining,
        OfflineMaintenanceReceiptPhaseV1::Offline,
    ] {
        receipt
            .advance(OfflineMaintenanceReceiptTransitionV1::phase(phase))
            .expect("advance the receipt");
    }
    maintenance
        .create_or_read_receipt(&receipt)
        .expect("persist the receipt");
    maintenance
        .create_online_named_backup(
            &shared,
            operation,
            &name,
            &BackupBuildMetadataV1::new("0.1.0", "0123456789abcdef", "rustc-1.97.0", 1, vec![])
                .expect("build metadata"),
        )
        .expect("online backup");
    drop(maintenance);
    drop(shared);
    drop(receiver);
    drop(ports);

    let target = scope.path().join("restored");
    assert!(matches!(
        RedbOfflineRestore::bind(backups.join(name.as_str()), &target)
            .restore_offline_backup(OfflineRestoreOverwritePolicyV1::RefuseNonEmpty)
            .expect("restore the online backup"),
        OfflineRestoreResultV1::Restored { .. }
    ));
    let restored = target.join("database.redb");
    assert_primary_validates(&restored, "the store restored from an online backup");
    assert_exact_derived_rows(&restored, "the store restored from an online backup");
    assert_eq!(first_retained_sequence(&restored), SEGMENT + 1, "pruned");
    let delivering = stored_rows(&restored)
        .pending
        .iter()
        .filter(|key| key[0] == 2)
        .count();
    assert_eq!(delivering, 2, "both claims, one from the journal suffix");
}

// req: STO-031, REC-001, REP-002
/// A follower bootstrapped from a primary whose history holds every delivery
/// state and a pruned segment, then promoted by failover through the
/// physical promotion cutover and its reconciliation, is a primary holding
/// exactly the derived rows of its own sources, and its complete validation
/// finds nothing.
#[test]
fn promotion_cutover_keeps_exact_locator_and_pending_rows() {
    let scope = ScratchScope::new("derived-rows-promotion");
    let source = scope.path().join("source.redb");
    install_fixture(&source);
    let (mut ports, receiver) = observed_ports(&source, RedbCommitProfile::Standard);
    let _ = derived_history(&mut ports);
    commit_segment(&ports, 1 + 3 * SEGMENT);
    claim(&mut ports, 3 * SEGMENT + 1);
    let follower = scope.path().join("follower.redb");
    let baseline = prefix_predecessors::bootstrap(&ports, &follower);
    drop(receiver);
    drop(ports);
    assert_exact_derived_rows(&follower, "the follower before its promotion");

    let backups = scope.path().join("follower-backups");
    promote_follower_fixture(
        &follower,
        &backups,
        baseline,
        prefix_predecessors::bootstrapped_store_instance(),
        prefix_predecessors::inputs(),
    )
    .expect("promote the follower");
    assert_primary_validates(&follower, "the promoted primary");
    assert_exact_derived_rows(&follower, "the promoted primary");
    assert_eq!(first_retained_sequence(&follower), SEGMENT + 1, "pruned");
}

// req: STO-031, REC-001
/// A private archive restore replays, onto a copied backup, archived frames
/// that commit segments, move statuses through every state and prune a
/// segment; the replayed store holds exactly the derived rows of its own
/// sources, and its complete validation finds nothing.
#[test]
fn archive_replay_derives_exact_locator_and_pending_rows() {
    let scope = ScratchScope::new("derived-rows-archive");
    let source = scope.path().join("source.redb");
    install_fixture(&source);
    {
        // The baseline holds one undelivered segment.
        let (ports, receiver) = observed_ports(&source, RedbCommitProfile::Standard);
        commit_segment(&ports, 1);
        drop(receiver);
        let _ = ports.complete_graceful_close();
    }
    let backups = scope.path().join("backups");
    std::fs::create_dir(&backups).expect("backups directory");
    let backup = backups.join("baseline");
    RedbOfflineBackup::bind(&source, &backup)
        .create_offline_backup(
            &BackupBuildMetadataV1::new("0.1.0", "0123456789abcdef", "rustc-1.97.0", 1, vec![])
                .expect("build metadata"),
        )
        .expect("offline backup");
    let anchor = RedbVerifiedArchiveBackup::open(&backup)
        .expect("verified backup")
        .history();

    // Archived history after the baseline: two more segments, every delivery
    // state, and the prune of the baseline's segment once it is delivered.
    let (mut ports, receiver) = observed_ports(&source, RedbCommitProfile::Standard);
    for segment in 1..3 {
        commit_segment(&ports, 1 + segment * SEGMENT);
    }
    for sequence in 1..=SEGMENT {
        deliver(&mut ports, sequence);
    }
    claim(&mut ports, SEGMENT + 1);
    deliver(&mut ports, SEGMENT + 2);
    dead_letter(&mut ports, SEGMENT + 3);
    retry(&mut ports, SEGMENT + 4);
    prune_first_segment(&ports);
    let frames = frames_after(&ports, anchor);
    drop(receiver);
    drop(ports);

    let archive = scope.path().join("archive");
    let repository = RedbVerifiedArchiveBackup::open(&backup)
        .expect("verified backup")
        .open_archive(&archive, ArchiveEncryptionPostureV1::Unencrypted)
        .expect("open the archive");
    let mut consumer = ArchiveConsumerV1::new(repository, anchor.lineage(), anchor.tail());
    consumer.begin_stream().expect("begin the archive stream");
    for frame in frames {
        consumer.append(frame).expect("archive a frame");
    }
    drop(consumer);

    let target = scope.path().join("configured.redb");
    let (maintenance, _) = RedbMaintenanceStorage::open(&target, &backups).expect("maintenance");
    let repository = RedbVerifiedArchiveBackup::open(&backup)
        .expect("verified backup")
        .open_archive(&archive, ArchiveEncryptionPostureV1::Unencrypted)
        .expect("reopen the archive");
    let stage = maintenance
        .stage_recovery_restore_candidate(
            OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(1000, [7; 10])
                .expect("operation id"),
            &BackupNameV1::new("baseline").expect("backup name"),
            prefix_predecessors::inputs(),
        )
        .expect("stage the restore candidate")
        .begin_archive_replay(repository, &AtomicBool::new(false))
        .expect("begin the archive replay");
    let applier = prefix_predecessors::open_follower(stage.staged_database_file());
    let replayed = stage
        .replay(applier, &AtomicBool::new(false))
        .expect("replay the archive");
    let replayed_path = replayed.staged_database_file().to_path_buf();
    // Validate the staged restore candidate under Hardened so inspecting the
    // private archive stage does not materialize a new follower journal file
    // before `replayed.discard()` verifies the stage directory.
    drop(prefix_predecessors::open_follower_with_profile(
        &replayed_path,
        RedbCommitProfile::Hardened,
    ));
    assert_exact_derived_rows(&replayed_path, "the replayed archive restore");
    assert_eq!(
        first_retained_sequence(&replayed_path),
        SEGMENT + 1,
        "the replay applied the archived prune"
    );
    replayed.discard().expect("discard the private stage");
}
