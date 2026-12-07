//! ADR-0420: command locators live in redb, written with their command,
//! pruned with it, read through the reader's own view, and refused in a store
//! an earlier format wrote; Amendment 1's durable pending-outbox rows.
// req: TXN-042, STO-031, STO-032, REC-001, REC-005
use super::*;
use riffdb_storage_api::{
    AuthoritativePointReader, DurableFormatMarker, DurableFormatReaderVersion, DurableFormatWriter,
    OwnedSnapshotReader, current_durable_format_marker,
};
use riffdb_storage_api::{
    OutboxClaimV1, OutboxSucceedV1, OutboxTransitionResultV1, UndeliveredOutboxStatusScanRequestV1,
    UndeliveredOutboxStatusScanV1,
};
use riffdb_storage_redb::{OnlineRetentionStep, RedbDurableFormatPreflightError};
use std::collections::BTreeSet;
use std::num::NonZeroU64;

/// Commands per committed segment.
const GROUP: u64 = 4;
/// Whole segments committed before the reopen.
const GROUPS: u64 = 3;

fn page_limit() -> OutboxPageLimit {
    OutboxPageLimit::new(NonZeroU16::new(64).expect("page limit")).expect("outbox limit")
}

fn pending_events(ports: &RedbOperationalPorts) -> Vec<(EventId, OutboxStatusObservationV1)> {
    let PendingOutboxScanV1::ExactEnd { items } = ports
        .scan_pending_outbox(None, page_limit())
        .expect("scan pending outbox")
    else {
        panic!("the backlog fits one exact-end page");
    };
    items
        .iter()
        .map(|item| (item.value().event_id(), item.value().status().clone()))
        .collect()
}

fn undelivered_events(ports: &RedbOperationalPorts) -> Vec<EventId> {
    let UndeliveredOutboxStatusScanV1::ExactEnd { items, .. } = ports
        .scan_undelivered_outbox_statuses(UndeliveredOutboxStatusScanRequestV1::initial(
            None,
            page_limit(),
        ))
        .expect("scan undelivered outbox")
    else {
        panic!("the backlog fits one exact-end page");
    };
    items.iter().map(|item| item.value().event_id()).collect()
}

fn raw_table_len(path: &Path, name: &str) -> u64 {
    let database = Database::open(path).expect("open the closed store raw");
    let read = database.begin_read().expect("raw read");
    read.open_table(TableDefinition::<&[u8], &[u8]>::new(name))
        .unwrap_or_else(|error| panic!("open raw table {name}: {error}"))
        .len()
        .expect("raw table length")
}

/// OBL-0420-9: a backlog of undelivered events is listed after a reopen in
/// event order; delivering it through the public transition API leaves zero
/// pending and undelivered, an empty `OUTBOX_PENDING` and every
/// `OUTBOX_STATUS` row; a later reopen lists nothing.
// req: STO-031, REC-005
#[test]
fn a_reopen_after_delivering_a_backlog_enumerates_only_the_backlog() {
    let path = TestDatabasePath::new("outbox-pending-backlog");
    prepare_command_database(&path.0);
    let mut expected = Vec::new();
    {
        let ports = open_operational_completed_fixture(
            RedbStore::open(&path.0).expect("open the backlog source"),
        );
        for group in 0..GROUPS {
            let batch = (1..=GROUP)
                .map(|ordinal| command_fixture_at(group * GROUP + ordinal))
                .collect::<Vec<_>>();
            commit_command_group(&ports, &batch);
            expected.extend(
                batch
                    .iter()
                    .flat_map(|fixture| fixture.records.events())
                    .map(StoredDurableEventV1::event_id),
            );
        }
    }
    assert_eq!(expected.len() as u64, GROUP * GROUPS);
    assert!(expected.is_sorted());

    let mut ports = open_operational(RedbStore::open(&path.0).expect("reopen the backlog"));
    let pending = pending_events(&ports);
    assert_eq!(
        pending.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        expected,
        "the reopened store lists exactly the backlog, in event order"
    );
    assert_eq!(undelivered_events(&ports), expected);
    assert_eq!(
        ports
            .shared_ports()
            .pending_outbox_delivery_count()
            .expect("undelivered count"),
        expected.len() as u64
    );

    let destination = OutboxDestinationIdV1::new("backlog-destination").expect("destination");
    for (event_id, status) in pending {
        let claim = OutboxClaimV1::new(
            event_id,
            status,
            destination.clone(),
            Timestamp::new(1_700_000_010, 0).expect("claimed at"),
            Timestamp::new(1_700_000_070, 0).expect("lease deadline"),
        )
        .expect("claim");
        let OutboxTransitionResultV1::Applied(delivering) =
            ports.claim_outbox(&claim).expect("claim the event")
        else {
            panic!("a fresh claim applies");
        };
        let success = OutboxSucceedV1::new(
            delivering,
            Timestamp::new(1_700_000_020, 0).expect("delivered at"),
        )
        .expect("success");
        assert!(matches!(
            ports.succeed_outbox(&success).expect("deliver the event"),
            OutboxTransitionResultV1::Applied(_)
        ));
    }
    assert!(pending_events(&ports).is_empty());
    assert!(undelivered_events(&ports).is_empty());
    assert!(!ports.has_undelivered_outbox().expect("has undelivered"));
    assert_eq!(
        ports
            .shared_ports()
            .pending_outbox_delivery_count()
            .expect("undelivered count"),
        0
    );
    // The graceful close barrier drains the journaled transitions into redb,
    // so the raw tables below are the materialized result.
    assert_eq!(
        ports.complete_graceful_close().lifecycle(),
        riffdb_storage_redb::GracefulLifecycleOutcomeV1::CleanCommitted
    );
    drop(ports);

    assert_eq!(
        raw_table_len(&path.0, "outbox_pending"),
        0,
        "a delivered event keeps no pending-outbox row"
    );
    assert_eq!(
        raw_table_len(&path.0, "outbox_status"),
        expected.len() as u64,
        "every delivered status row remains"
    );

    let ports = open_operational(RedbStore::open(&path.0).expect("reopen after delivery"));
    assert!(pending_events(&ports).is_empty());
    assert!(undelivered_events(&ports).is_empty());
    assert_eq!(
        ports
            .shared_ports()
            .pending_outbox_delivery_count()
            .expect("undelivered count"),
        0
    );
}

/// Commands per committed segment in these fixtures.
const LOCATOR_GROUP: u64 = 8;
/// Whole segments committed by `locator_history`.
const LOCATOR_GROUPS: u64 = 4;
/// The authoritative locator table (ADR-0420 decision 1).
const COMMAND_LOCATOR_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("command_locators");
/// Kind byte of a provenance row (ADR-0420 decision 1).
const PROVENANCE_KIND: u8 = 2;

fn locator_sequences(count: u64) -> NonZeroU64 {
    NonZeroU64::new(count).expect("nonzero sequence count")
}

/// Commits `LOCATOR_GROUPS` whole segments and delivers every event, so
/// online retention may prune any of them.
fn locator_history(path: &Path) -> Vec<CommandFixture> {
    prepare_command_database(path);
    let ports =
        open_operational_completed_fixture(RedbStore::open(path).expect("open locator history"));
    let mut fixtures = Vec::new();
    for group in 0..LOCATOR_GROUPS {
        let batch = (1..=LOCATOR_GROUP)
            .map(|ordinal| command_fixture_at(group * LOCATOR_GROUP + ordinal))
            .collect::<Vec<_>>();
        commit_command_group(&ports, &batch);
        fixtures.extend(batch);
    }
    drop(ports);
    let database = Database::open(path).expect("open delivery fixture");
    for sequence in 1..=LOCATOR_GROUP * LOCATOR_GROUPS {
        retention_deliver_outbox_status_at(&database, sequence);
    }
    fixtures
}

/// Every `COMMAND_LOCATORS` row of a closed store as (kind, segment first
/// sequence). The value's bytes 2..10 carry the first sequence (decision 1).
fn locator_rows(path: &Path) -> Vec<(u8, u64)> {
    let database = Database::open(path).expect("open closed store");
    let read = database.begin_read().expect("read");
    let table = read
        .open_table(COMMAND_LOCATOR_TABLE)
        .expect("ADR-0420: the store holds a COMMAND_LOCATORS table");
    table
        .iter()
        .expect("iterate locators")
        .map(|entry| {
            let (key, value) = entry.expect("locator row");
            let value = value.value();
            assert_eq!(value.len(), 15, "a locator value is the 15-byte record");
            assert_eq!(value[0], 1, "locator value version 1");
            let first = u64::from_be_bytes(value[2..10].try_into().expect("first sequence"));
            (key.value()[0], first)
        })
        .collect()
}

// req: STO-031, STO-032
/// OBL-0420-4: online pruning deletes every locator row of each pruned
/// command; the table keeps rows only for retained commands, and pruned
/// commands still answer from their retained views.
#[test]
fn online_retention_removes_every_locator_row_of_a_pruned_command() {
    let path = TestDatabasePath::new("locator-online-prune");
    let fixtures = locator_history(&path.0);
    let ports =
        open_operational_completed_fixture(RedbStore::open(&path.0).expect("open live store"));
    let retained_from = 2 * LOCATOR_GROUP;
    for _ in 0..2 {
        assert!(matches!(
            ports
                .online_retention_step(
                    locator_sequences(LOCATOR_GROUP * LOCATOR_GROUPS - retained_from),
                    locator_sequences(LOCATOR_GROUP),
                )
                .expect("online step"),
            OnlineRetentionStep::Advanced { .. }
        ));
    }
    for fixture in [
        &fixtures[0],
        &fixtures[usize::try_from(retained_from).expect("index")],
    ] {
        assert!(matches!(
            ports
                .lookup_admission(fixture.candidates.clone())
                .expect("lookup admission"),
            AdmissionLookupResultV1::Found(_)
        ));
    }
    // Materialize the journaled prune before reading redb directly.
    let _ = ports.complete_graceful_close();
    drop(ports);
    let rows = locator_rows(&path.0);
    let segments = rows
        .iter()
        .map(|(_, first)| *first)
        .collect::<BTreeSet<_>>();
    assert_eq!(
        segments,
        (2..LOCATOR_GROUPS)
            .map(|group| group * LOCATOR_GROUP + 1)
            .collect::<BTreeSet<_>>(),
        "rows remain only for retained segments"
    );
    assert_eq!(
        rows.iter()
            .filter(|(kind, _)| *kind == PROVENANCE_KIND)
            .count(),
        usize::try_from(LOCATOR_GROUP * LOCATOR_GROUPS - retained_from).expect("count"),
        "one provenance row per retained command"
    );
}

// req: STO-032
/// OBL-0420-2: a view pinned before online retention prunes a command still
/// returns that command's original outcome and provenance; a view opened
/// after the prune gets the retained views.
#[test]
fn captured_read_keeps_outcome_and_provenance_after_online_retention() {
    let path = TestDatabasePath::new("locator-pinned-prune");
    let fixtures = locator_history(&path.0);
    let ports =
        open_operational_completed_fixture(RedbStore::open(&path.0).expect("open live store"));
    let pruned = &fixtures[0];
    let identity = pruned.records.stored_outcome().identity().clone();
    let provenance_id = pruned.records.provenance().provenance_id();
    let pinned = ports.open_owned_snapshot().expect("pin a view");
    assert!(matches!(
        ports
            .online_retention_step(
                locator_sequences(LOCATOR_GROUP * (LOCATOR_GROUPS - 1)),
                locator_sequences(LOCATOR_GROUP),
            )
            .expect("online step"),
        OnlineRetentionStep::Advanced { through, .. } if through == LOCATOR_GROUP
    ));
    assert_eq!(
        pinned
            .read_stored_outcome(&identity)
            .expect("pinned outcome read"),
        Some(pruned.records.stored_outcome().clone()),
        "the pinned view keeps the original outcome"
    );
    assert_eq!(
        pinned
            .read_provenance(provenance_id)
            .expect("pinned provenance read"),
        Some(pruned.records.provenance().clone()),
        "the pinned view keeps the original provenance"
    );
    drop(pinned);
    let later = ports.open_owned_snapshot().expect("a later view");
    assert_eq!(
        later.read_stored_outcome(&identity).expect("later outcome"),
        Some(pruned.records.stored_outcome().clone()),
        "a later view answers from the retained outcome view"
    );
    assert_eq!(
        later
            .read_provenance(provenance_id)
            .expect("later provenance"),
        Some(pruned.records.provenance().clone()),
        "a later view answers from the retained provenance view"
    );
}

/// The identity of the last format without `COMMAND_LOCATORS`: writer 5,
/// minimum reader 5 (ADR-0418), in this release's epoch and layout.
fn marker_without_locator_table() -> DurableFormatMarker {
    let current = current_durable_format_marker();
    DurableFormatMarker::new(
        current.identity().epoch(),
        current.physical_layout_version(),
        DurableFormatReaderVersion::new(5).expect("reader 5"),
        DurableFormatWriter::new(5),
    )
}

fn assert_refused_as_earlier(error: &riffdb_storage_api::StorageError, what: &str) {
    assert_eq!(
        error.kind(),
        riffdb_storage_api::StorageErrorKind::IncompatibleFormat,
        "{what}: {error}"
    );
    assert_eq!(
        error.remedy().map(|remedy| remedy.as_str()),
        Some("create_new_database"),
        "{what}"
    );
    let text = error.to_string();
    assert!(text.contains("RDB-FORMAT-0101"), "{what}: {text}");
    assert!(text.contains("unsupported_format"), "{what}: {text}");
}

// req: REC-005
/// OBL-0420-8: a store, a backup and an archive written by the format before
/// `COMMAND_LOCATORS` are each refused by format preflight before the engine
/// opens, and nothing on disk changes.
#[test]
fn a_store_without_the_locator_table_is_refused_before_open() {
    let root = TestDatabasePath::new("locator-format-refusal");
    let database = root.0.join("source.redb");
    std::fs::create_dir_all(&root.0).expect("root");
    prepare_command_database(&database);
    let earlier = marker_without_locator_table();
    let build = riffdb_storage_api::BackupBuildMetadataV1::new(
        "0.4.0",
        "0123456789abcdef",
        "rustc",
        1,
        vec!["adr-0420".to_owned()],
    )
    .expect("build metadata");

    // A backup and an archive's source backup from the earlier format.
    let backup = root.0.join("earlier.backup");
    riffdb_storage_redb::create_compatible_backup_fixture(
        &database,
        &backup,
        &build,
        Some(earlier),
    )
    .expect("earlier backup");

    // The store itself, as the earlier release left it.
    std::fs::write(
        riffdb_storage_redb::durable_format_marker_path(&database),
        riffdb_storage_api::encode_durable_format_marker(earlier),
    )
    .expect("plant the earlier marker");
    let store_bytes = std::fs::read(&database).expect("store bytes");
    match riffdb_storage_redb::preflight_durable_format_path(&database) {
        Err(error @ RedbDurableFormatPreflightError::Unsupported(_)) => assert_eq!(
            error.next_command(),
            riffdb_storage_api::SafeFormatCommand::CreateNewDatabase
        ),
        other => panic!("an earlier store must be refused before open, got {other:?}"),
    }
    let refused = RedbStore::open(&database).expect_err("an earlier store must not open");
    assert_refused_as_earlier(&refused, "store");
    assert_eq!(
        std::fs::read(&database).expect("store bytes"),
        store_bytes,
        "the refusal never opened the engine"
    );

    let target = root.0.join("restored.redb");
    use riffdb_storage_api::OfflineRestorePersistencePort as _;
    let refused = riffdb_storage_redb::RedbOfflineRestore::bind(&backup, &target)
        .restore_offline_backup(
            riffdb_storage_api::OfflineRestoreOverwritePolicyV1::ExplicitlyAllowDestructive,
        )
        .expect_err("an earlier backup must be refused");
    assert_refused_as_earlier(&refused, "backup");
    assert!(!target.exists(), "a refused restore writes no store");

    let archive = root.0.join("archive");
    std::fs::create_dir(&archive).expect("archive directory");
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&archive, std::fs::Permissions::from_mode(0o700))
            .expect("archive mode");
    }
    let refused =
        riffdb_storage_redb::RedbVerifiedArchiveBackup::open_and_open_archive_cancellable(
            &backup,
            &archive,
            riffdb_storage_api::ArchiveEncryptionPostureV1::Unencrypted,
            &std::sync::atomic::AtomicBool::new(false),
        )
        .err()
        .expect("an archive of an earlier backup must be refused");
    match refused {
        riffdb_storage_redb::RedbArchiveOpenError::UnsupportedFormat(error) => assert_eq!(
            error.next_command(),
            riffdb_storage_api::SafeFormatCommand::CreateNewDatabase,
            "archive"
        ),
        other => {
            panic!("an archive of an earlier backup must be refused as unsupported: {other:?}")
        }
    }
}

// req: REC-005
/// OBL-0420-5: a reopened store serves locator reads and writes at
/// readiness with no locator construction, whatever its retained history:
/// no wait for a builder, no sidecar written at close or read at open.
#[test]
fn reopen_reaches_readiness_without_locator_construction() {
    for groups in [1, LOCATOR_GROUPS * 4] {
        let path = TestDatabasePath::new("locator-readiness");
        prepare_command_database(&path.0);
        let ports = open_operational_completed_fixture(
            RedbStore::open(&path.0).expect("open locator history"),
        );
        let mut fixtures = Vec::new();
        for group in 0..groups {
            let batch = (1..=LOCATOR_GROUP)
                .map(|ordinal| command_fixture_at(group * LOCATOR_GROUP + ordinal))
                .collect::<Vec<_>>();
            commit_command_group(&ports, &batch);
            fixtures.extend(batch);
        }
        drop(ports);
        let sidecar = {
            let mut name = path.0.file_name().expect("file name").to_os_string();
            name.push(".locator.riffsnapshot");
            path.0.with_file_name(name)
        };
        for reopen in 0..2 {
            assert!(
                !sidecar.exists(),
                "{groups} groups, reopen {reopen}: no locator sidecar exists"
            );
            // Readiness only: no builder completion is awaited.
            let ports = open_operational(RedbStore::open(&path.0).expect("reopen"));
            for fixture in [&fixtures[0], fixtures.last().expect("last")] {
                assert!(
                    matches!(
                        ports
                            .lookup_admission(fixture.candidates.clone())
                            .expect("a locator read at readiness"),
                        AdmissionLookupResultV1::Found(_)
                    ),
                    "{groups} groups, reopen {reopen}: a retained command answers at readiness"
                );
            }
            let next = u64::try_from(fixtures.len()).expect("count") + 1;
            let fixture = command_fixture_at(next);
            commit_command_fixture(&ports, &fixture);
            fixtures.push(fixture);
            drop(ports);
        }
        assert!(!sidecar.exists(), "a clean close writes no locator sidecar");
    }
}

// req: STO-032
/// OBL-0420-7: a cached locator answers only after the reader resolves the
/// named segment in its own view and the reciprocal check matches. A row
/// cached for a later command never answers an older view, a row cached for
/// a pruned command never answers a newer one, a row naming another
/// command's place is discarded, and a cache miss is never absence.
#[test]
fn cached_locator_never_answers_for_another_view() {
    let path = TestDatabasePath::new("locator-cache-views");
    let fixtures = locator_history(&path.0);
    let ports =
        open_operational_completed_fixture(RedbStore::open(&path.0).expect("open live store"));
    let identity = |fixture: &CommandFixture| fixture.records.stored_outcome().identity().clone();
    let outcome = |fixture: &CommandFixture| Some(fixture.records.stored_outcome().clone());
    let first_of = |ordinal: u64| CommitSequence::new(ordinal).expect("sequence");

    // A miss is never absence: with nothing cached, every retained command
    // answers through the view.
    ports.clear_command_locator_cache_for_test();
    for fixture in &fixtures {
        assert_eq!(
            ports
                .open_owned_snapshot()
                .expect("view")
                .read_stored_outcome(&identity(fixture))
                .expect("outcome"),
            outcome(fixture)
        );
    }

    // A later command's row, cached, never answers an older view.
    let older = ports.open_owned_snapshot().expect("older view");
    let later = command_fixture_at(LOCATOR_GROUP * LOCATOR_GROUPS + 1);
    commit_command_fixture(&ports, &later);
    let later_first = first_of(LOCATOR_GROUP * LOCATOR_GROUPS + 1);
    ports
        .plant_idempotency_locator_for_test(&identity(&later), later_first, 0)
        .expect("plant the later row");
    assert_eq!(
        older
            .read_stored_outcome(&identity(&later))
            .expect("older outcome"),
        None,
        "the older view never saw the later command"
    );
    assert_eq!(
        ports
            .open_owned_snapshot()
            .expect("newer view")
            .read_stored_outcome(&identity(&later))
            .expect("newer outcome"),
        outcome(&later),
        "the newer view resolves the same row"
    );
    drop(older);

    // A row naming another command's place (a reused or wrong key) fails the
    // reciprocal check and is discarded, in both directions.
    let (a, b) = (
        &fixtures[1],
        &fixtures[usize::try_from(LOCATOR_GROUP + 2).expect("index")],
    );
    ports
        .plant_idempotency_locator_for_test(&identity(a), first_of(LOCATOR_GROUP + 1), 2)
        .expect("plant a wrong place");
    ports
        .plant_idempotency_locator_for_test(&identity(b), first_of(1), 1)
        .expect("plant a wrong place");
    let view = ports.open_owned_snapshot().expect("view");
    assert_eq!(
        view.read_stored_outcome(&identity(a)).expect("a"),
        outcome(a)
    );
    assert_eq!(
        view.read_stored_outcome(&identity(b)).expect("b"),
        outcome(b)
    );
    drop(view);

    // A pruned command's cached row never answers a newer view: its segment
    // is gone, so the read falls through to the retained outcome view.
    let pruned = &fixtures[0];
    ports
        .plant_idempotency_locator_for_test(&identity(pruned), first_of(1), 0)
        .expect("plant the pruned row");
    assert!(matches!(
        ports
            .online_retention_step(
                locator_sequences(LOCATOR_GROUP * (LOCATOR_GROUPS - 1) + 1),
                locator_sequences(LOCATOR_GROUP),
            )
            .expect("online step"),
        OnlineRetentionStep::Advanced { through, .. } if through == LOCATOR_GROUP
    ));
    ports
        .plant_idempotency_locator_for_test(&identity(pruned), first_of(1), 0)
        .expect("plant the pruned row again");
    assert_eq!(
        ports
            .open_owned_snapshot()
            .expect("view after the prune")
            .read_stored_outcome(&identity(pruned))
            .expect("pruned outcome"),
        outcome(pruned),
        "the retained outcome view answers, not the cached row"
    );
    // And an unknown key misses the cache and the view: absence.
    let unknown = command_fixture_at(LOCATOR_GROUP * LOCATOR_GROUPS + 2);
    ports
        .plant_idempotency_locator_for_test(&identity(&unknown), later_first, 0)
        .expect("plant an unknown key on a real place");
    assert_eq!(
        ports
            .open_owned_snapshot()
            .expect("view")
            .read_stored_outcome(&identity(&unknown))
            .expect("unknown"),
        None,
        "a cached row whose command does not own the key never answers"
    );
}

/// Commits one segment per entry of `sizes` (commands per segment) and
/// delivers every event, so online retention may prune any of them.
fn sized_locator_history(path: &Path, sizes: &[u64]) {
    prepare_command_database(path);
    let ports = open_operational_completed_fixture(
        RedbStore::open(path).expect("open sized locator history"),
    );
    let mut next = 1;
    for size in sizes {
        let batch = (next..next + size)
            .map(command_fixture_at)
            .collect::<Vec<_>>();
        commit_command_group(&ports, &batch);
        next += size;
    }
    drop(ports);
    let database = Database::open(path).expect("open delivery fixture");
    retention_deliver_outbox_status_batch(&database, 1..next);
}

/// `COMMAND_LOCATORS` rows of each segment of a closed store, by its first
/// sequence.
fn locator_rows_per_segment(path: &Path) -> std::collections::BTreeMap<u64, u64> {
    let mut rows = std::collections::BTreeMap::new();
    for (_, first) in locator_rows(path) {
        *rows.entry(first).or_insert(0) += 1;
    }
    rows
}

// req: STO-031
/// ADR-0420 Amendment 1 item 1: a step stops before a whole segment whose
/// locator deletes would take it past 1,536, so several small segments are
/// cut at the cap well inside the 256-sequence bound.
#[test]
fn an_online_step_stops_at_the_locator_delete_cap() {
    let path = TestDatabasePath::new("locator-step-cap");
    sized_locator_history(&path.0, &[LOCATOR_GROUP; 33]);
    let per_segment = locator_rows_per_segment(&path.0);
    let rows = *per_segment.get(&1).expect("first segment rows");
    assert!(
        per_segment.values().all(|count| *count == rows),
        "every segment derives the same rows: {per_segment:?}"
    );
    let segments_in_cap = 1_536 / rows;
    assert!(
        segments_in_cap * LOCATOR_GROUP < 256 && segments_in_cap < 33,
        "the fixture reaches the locator cap before the sequence bound ({rows} rows per segment)"
    );
    let ports =
        open_operational_completed_fixture(RedbStore::open(&path.0).expect("open live store"));
    assert_eq!(
        ports
            .online_retention_step(locator_sequences(LOCATOR_GROUP), locator_sequences(256))
            .expect("capped step"),
        OnlineRetentionStep::Advanced {
            through: segments_in_cap * LOCATOR_GROUP,
            sequences: segments_in_cap * LOCATOR_GROUP,
        },
        "the step removes whole segments up to 1,536 locator deletes"
    );
    // Materialize the journaled prune before reading redb directly.
    let _ = ports.complete_graceful_close();
    drop(ports);
    let remaining = locator_rows_per_segment(&path.0);
    assert_eq!(
        remaining.keys().next().copied(),
        Some(segments_in_cap * LOCATOR_GROUP + 1),
        "rows remain only for retained segments"
    );
}

// req: STO-031
/// ADR-0420 Amendment 1 item 1: a first segment with more locator rows than
/// the step budget is removed alone, never split and never wedging the lane.
#[test]
fn an_online_step_removes_a_segment_over_the_locator_cap_alone() {
    let path = TestDatabasePath::new("locator-step-large");
    sized_locator_history(&path.0, &[256, LOCATOR_GROUP, LOCATOR_GROUP]);
    let per_segment = locator_rows_per_segment(&path.0);
    assert!(
        per_segment.get(&1).is_some_and(|rows| *rows > 1_536),
        "the first segment exceeds the step's locator budget: {per_segment:?}"
    );
    let ports =
        open_operational_completed_fixture(RedbStore::open(&path.0).expect("open live store"));
    assert_eq!(
        ports
            .online_retention_step(locator_sequences(LOCATOR_GROUP), locator_sequences(256))
            .expect("oversized first segment"),
        OnlineRetentionStep::Advanced {
            through: 256,
            sequences: 256,
        },
        "the oversized segment is removed alone"
    );
    assert_eq!(
        ports
            .online_retention_step(locator_sequences(LOCATOR_GROUP), locator_sequences(256))
            .expect("next step"),
        OnlineRetentionStep::Advanced {
            through: 256 + LOCATOR_GROUP,
            sequences: LOCATOR_GROUP,
        },
        "the lane continues after it"
    );
    // Materialize the journaled prune before reading redb directly.
    let _ = ports.complete_graceful_close();
    drop(ports);
    assert_eq!(
        locator_rows_per_segment(&path.0)
            .keys()
            .copied()
            .collect::<Vec<_>>(),
        vec![256 + LOCATOR_GROUP + 1]
    );
}

// req: STO-031, STO-032
/// ADR-0420 Amendment 1 item 5: a pruned event's remaining `OUTBOX_PENDING`
/// row is deleted with its before-image in the prune step, and rows of
/// retained events stay.
#[test]
fn an_online_step_deletes_remaining_pending_outbox_rows_of_pruned_events() {
    let path = TestDatabasePath::new("locator-step-pending");
    sized_locator_history(&path.0, &[LOCATOR_GROUP, LOCATOR_GROUP]);
    let pending_key = |sequence: u64| {
        let mut key = vec![1_u8];
        key.extend_from_slice(&retention_event_key(sequence));
        key
    };
    {
        // A row that remains for a delivered event of the first segment, and
        // a genuinely pending event in the retained one.
        let database = Database::open(&path.0).expect("open raw");
        let write = database.begin_write().expect("write");
        {
            let mut pending = write
                .open_table(TableDefinition::<&[u8], &[u8]>::new("outbox_pending"))
                .expect("outbox_pending");
            pending
                .insert(pending_key(2).as_slice(), [1_u8].as_slice())
                .expect("plant a remaining row");
            pending
                .insert(pending_key(LOCATOR_GROUP + 2).as_slice(), [1_u8].as_slice())
                .expect("plant a retained row");
        }
        write.commit().expect("commit planted rows");
    }
    let ports =
        open_operational_completed_fixture(RedbStore::open(&path.0).expect("open live store"));
    assert_eq!(
        ports
            .online_retention_step(locator_sequences(LOCATOR_GROUP), locator_sequences(256))
            .expect("prune the first segment"),
        OnlineRetentionStep::Advanced {
            through: LOCATOR_GROUP,
            sequences: LOCATOR_GROUP,
        }
    );
    // Materialize the journaled prune before reading redb directly.
    let _ = ports.complete_graceful_close();
    drop(ports);
    let database = Database::open(&path.0).expect("open closed store");
    let read = database.begin_read().expect("read");
    let pending = read
        .open_table(TableDefinition::<&[u8], &[u8]>::new("outbox_pending"))
        .expect("outbox_pending");
    assert!(
        pending
            .get(pending_key(2).as_slice())
            .expect("get")
            .is_none(),
        "the pruned event's row was deleted"
    );
    assert!(
        pending
            .get(pending_key(LOCATOR_GROUP + 2).as_slice())
            .expect("get")
            .is_some(),
        "the retained event's row stays"
    );
}

/// One planted defect in an engine-derived table (ADR-0420 decision 9,
/// Amendment 1 item 5).
#[derive(Clone, Copy, Debug)]
enum DerivedRowDefect {
    /// A retained segment's provenance row is missing.
    MissingLocator,
    /// A locator row names another command ordinal of its segment.
    WrongLocator,
    /// A locator row names a segment `COMMITS` lacks.
    OrphanLocator,
    /// An undelivered event's pending-outbox row is missing.
    MissingPending,
    /// A delivered event keeps a pending-outbox row.
    DeliveredPending,
    /// A pending-outbox row names an event that does not exist.
    OrphanPending,
}

fn raw_write(path: &Path, table: &str, write: impl FnOnce(&mut redb::Table<&[u8], &[u8]>)) {
    let database = Database::open(path).expect("open raw");
    let transaction = database.begin_write().expect("raw write");
    {
        let mut table = transaction
            .open_table(TableDefinition::<&[u8], &[u8]>::new(table))
            .expect("raw table");
        write(&mut table);
    }
    transaction.commit().expect("commit raw write");
}

fn first_locator_of_kind(path: &Path, kind: u8) -> (Vec<u8>, Vec<u8>) {
    let database = Database::open(path).expect("open raw");
    let read = database.begin_read().expect("raw read");
    let table = read
        .open_table(COMMAND_LOCATOR_TABLE)
        .expect("command_locators");
    let entry = table
        .range::<&[u8]>([kind].as_slice()..)
        .expect("range")
        .next()
        .expect("a row of the kind")
        .expect("row");
    (entry.0.value().to_vec(), entry.1.value().to_vec())
}

fn pending_key(sequence: u64) -> Vec<u8> {
    let mut key = vec![1_u8];
    key.extend_from_slice(&retention_event_key(sequence));
    key
}

fn plant(path: &Path, defect: DerivedRowDefect) {
    match defect {
        DerivedRowDefect::MissingLocator => {
            let (key, _) = first_locator_of_kind(path, PROVENANCE_KIND);
            raw_write(path, "command_locators", |table| {
                table
                    .remove(key.as_slice())
                    .expect("remove")
                    .expect("present");
            });
        }
        DerivedRowDefect::WrongLocator => {
            let (key, mut value) = first_locator_of_kind(path, PROVENANCE_KIND);
            value[11] ^= 1;
            raw_write(path, "command_locators", |table| {
                table
                    .insert(key.as_slice(), value.as_slice())
                    .expect("insert");
            });
        }
        DerivedRowDefect::OrphanLocator => {
            let (mut key, mut value) = first_locator_of_kind(path, PROVENANCE_KIND);
            key.push(0xff);
            value[2..10].copy_from_slice(&999_u64.to_be_bytes());
            raw_write(path, "command_locators", |table| {
                table
                    .insert(key.as_slice(), value.as_slice())
                    .expect("insert");
            });
        }
        DerivedRowDefect::MissingPending => {
            raw_write(path, "outbox_pending", |table| {
                table
                    .remove(pending_key(LOCATOR_GROUP + 1).as_slice())
                    .expect("remove")
                    .expect("an undelivered event's row");
            });
        }
        DerivedRowDefect::DeliveredPending => {
            raw_write(path, "outbox_pending", |table| {
                table
                    .insert(pending_key(1).as_slice(), [1_u8].as_slice())
                    .expect("insert");
            });
        }
        DerivedRowDefect::OrphanPending => {
            raw_write(path, "outbox_pending", |table| {
                table
                    .insert(pending_key(999).as_slice(), [1_u8].as_slice())
                    .expect("insert");
            });
        }
    }
}

/// Two segments: the first delivered, the second still pending.
fn derived_row_history(path: &Path) {
    prepare_command_database(path);
    let ports =
        open_operational_completed_fixture(RedbStore::open(path).expect("open derived history"));
    for group in 0..2 {
        let batch = (1..=LOCATOR_GROUP)
            .map(|ordinal| command_fixture_at(group * LOCATOR_GROUP + ordinal))
            .collect::<Vec<_>>();
        commit_command_group(&ports, &batch);
    }
    let _ = ports.complete_graceful_close();
    drop(ports);
    let database = Database::open(path).expect("open delivery fixture");
    retention_deliver_outbox_status_batch(&database, 1..=LOCATOR_GROUP);
}

// req: REC-005
/// ADR-0420 decision 9 and Amendment 1 item 5: complete validation and the
/// background scrub verify the derived rows of every retained segment and
/// event against their sources, refusing a planted bad row with a typed
/// cross-link finding, never repairing it; an intact store has no finding.
#[test]
fn validation_and_scrub_refuse_a_planted_bad_derived_row() {
    let intact = TestDatabasePath::new("derived-rows-intact");
    derived_row_history(&intact.0);
    assert!(
        collect_structural_findings(RedbStore::open(&intact.0).expect("open intact")).is_empty(),
        "an intact store has no derived-row finding"
    );
    assert!(
        bounded_dirty_startup::corruption_refusal(&intact.0).is_none(),
        "startup and the scrub accept an intact store"
    );
    for defect in [
        DerivedRowDefect::MissingLocator,
        DerivedRowDefect::WrongLocator,
        DerivedRowDefect::OrphanLocator,
        DerivedRowDefect::MissingPending,
        DerivedRowDefect::DeliveredPending,
        DerivedRowDefect::OrphanPending,
    ] {
        let path = TestDatabasePath::new("derived-rows-defect");
        derived_row_history(&path.0);
        strip_checkpoint_meta(&path.0);
        plant(&path.0, defect);
        let findings = collect_structural_findings(RedbStore::open(&path.0).expect("open planted"));
        assert!(
            findings.iter().any(|finding| {
                finding.scope() == StructuralFindingScope::Authoritative
                    && matches!(
                        finding.code(),
                        StructuralFindingCode::MissingCrossLink
                            | StructuralFindingCode::CrossLinkMismatch
                    )
            }),
            "{defect:?}: complete validation refuses with a cross-link finding: {findings:?}"
        );
        let refusal = bounded_dirty_startup::corruption_refusal(&path.0);
        assert!(
            refusal
                .as_ref()
                .is_some_and(|refusal| refusal.authoritative()),
            "{defect:?}: startup or the scrub refuses the planted row: {refusal:?}"
        );
    }
}

#[cfg(feature = "test-fixtures")]
mod fold_and_prune_regressions {
    use super::*;
    use riffdb_storage_redb::RedbCheckpointTestPoint as Point;

    const FOLD_WATERMARK_KEY: &str = "command_row_fold_watermark/v1";

    fn seal_journaled(ports: &RedbOperationalPorts, ordinal: u64) {
        let epoch = ports
            .begin_deferred_command_epoch()
            .expect("begin command epoch");
        DeferredCommandEpoch::seal(apply_unpublished_command_fixture(
            epoch,
            &command_fixture_at(ordinal),
        ))
        .expect("seal command epoch")
        .wait()
        .expect("wait for journal fence");
    }

    fn deliver_all_pending(ports: &mut RedbOperationalPorts) {
        let destination = OutboxDestinationIdV1::new("prune-destination").expect("destination");
        for (event_id, status) in pending_events(ports) {
            let claim = OutboxClaimV1::new(
                event_id,
                status,
                destination.clone(),
                Timestamp::new(1_700_000_010, 0).expect("claimed at"),
                Timestamp::new(1_700_000_070, 0).expect("lease deadline"),
            )
            .expect("claim");
            let OutboxTransitionResultV1::Applied(delivering) =
                ports.claim_outbox(&claim).expect("claim outbox")
            else {
                panic!("claim must apply");
            };
            let success = OutboxSucceedV1::new(
                delivering,
                Timestamp::new(1_700_000_020, 0).expect("delivered at"),
            )
            .expect("succeed");
            assert!(matches!(
                ports.succeed_outbox(&success).expect("succeed outbox"),
                OutboxTransitionResultV1::Applied(_)
            ));
        }
    }

    fn force_checkpoint_install(
        ports: &RedbOperationalPorts,
        schedule: &riffdb_storage_redb::RedbCheckpointTestSchedule,
    ) {
        schedule.arm(Point::Materialized);
        schedule.request_checkpoint();
        drop(
            ports
                .begin_deferred_command_epoch()
                .expect("start checkpoint"),
        );
        schedule.wait(Point::Materialized);
        schedule.release(Point::Materialized);
        drop(
            ports
                .begin_deferred_command_epoch()
                .expect("install checkpoint"),
        );
    }

    fn raw_fold_watermark(path: &Path) -> Option<u64> {
        let database = Database::open(path).expect("open raw store");
        let read = database.begin_read().expect("raw read");
        let meta = read.open_table(META).expect("meta table");
        meta.get(FOLD_WATERMARK_KEY)
            .expect("read fold watermark")
            .map(|row| {
                let bytes = row.value();
                assert_eq!(bytes.len(), 9);
                assert_eq!(bytes[0], 1);
                u64::from_be_bytes(bytes[1..9].try_into().expect("watermark sequence"))
            })
    }

    // req: STO-032, TXN-042, REC-001
    #[test]
    fn online_retention_over_unfolded_checkpoint_recovers_after_crash() {
        let path = TestDatabasePath::new("locator-prune-unfolded-crash");
        prepare_command_database(&path.0);
        {
            let (controller, schedule) = RedbTestController::checkpoint_schedule();
            let mut ports = open_operational_completed_fixture(
                RedbStore::open_with_test_controller(&path.0, controller)
                    .expect("open controlled store"),
            );
            seal_journaled(&ports, 1);
            seal_journaled(&ports, 2);
            deliver_all_pending(&mut ports);
            force_checkpoint_install(&ports, &schedule);
            // Crash-like drop without graceful close: joins the extent sealer
            // while leaving commands 1..=2 unfolded above watermark 0.
        }
        assert_eq!(raw_fold_watermark(&path.0), Some(0));
        assert_eq!(
            raw_table_len(&path.0, "command_locators"),
            0,
            "the checkpoint deferred its locator rows before any fold"
        );

        {
            let ports = open_operational_completed_fixture(
                RedbStore::open(&path.0).expect("reopen with deferred rows above watermark"),
            );
            seal_journaled(&ports, 3);
            assert_eq!(
                ports
                    .online_retention_step(locator_sequences(1), locator_sequences(256))
                    .expect("online retention step over unfolded checkpoint"),
                OnlineRetentionStep::Advanced {
                    through: 2,
                    sequences: 2,
                }
            );
            // Simulated crash immediately after RetentionPrune syncs to the journal.
        }

        let ports = open_operational_completed_fixture(
            RedbStore::open(&path.0)
                .expect("reopen must recover cleanly after crash following RetentionPrune"),
        );
        for pruned in [1_u64, 2] {
            assert_eq!(
                ports
                    .read_commit(CommitSequence::new(pruned).expect("pruned seq"))
                    .expect_err("pruned commit is absent")
                    .kind(),
                riffdb_storage_api::StorageErrorKind::HistoryPruned
            );
            assert!(matches!(
                ports
                    .lookup_admission(command_fixture_at(pruned).candidates)
                    .expect("pruned idempotency lookup"),
                AdmissionLookupResultV1::Found(_)
            ));
        }
        let f3 = command_fixture_at(3);
        assert_eq!(
            ports
                .read_commit(CommitSequence::new(3).expect("retained seq"))
                .expect("read retained commit"),
            Some(f3.records.commit().clone())
        );
        assert!(matches!(
            ports
                .lookup_admission(f3.candidates)
                .expect("retained idempotency lookup"),
            AdmissionLookupResultV1::Found(_)
        ));
        assert_eq!(
            ports.complete_graceful_close().lifecycle(),
            riffdb_storage_redb::GracefulLifecycleOutcomeV1::CleanCommitted
        );
        drop(ports);
        assert!(
            collect_structural_findings(RedbStore::open(&path.0).expect("open for validation"))
                .is_empty()
        );
    }

    // req: TXN-042, REC-001
    #[test]
    fn standard_direct_commit_writes_derived_rows_to_redb_instead_of_deferring() {
        let path = TestDatabasePath::new("standard-direct-writes-rows");
        prepare_command_database(&path.0);
        {
            let (controller, schedule) = RedbTestController::checkpoint_schedule();
            let ports = open_operational_completed_fixture(
                RedbStore::open_with_test_controller(&path.0, controller)
                    .expect("open controlled store"),
            );
            seal_journaled(&ports, 1);
            seal_journaled(&ports, 2);
            force_checkpoint_install(&ports, &schedule);
            // `deferred_rows` is now non-empty in memory (holding commands 1 and 2).
            // Execute a Standard direct command commit (`DurabilityMode::Sync`).
            commit_command_group(&ports, &[command_fixture_at(3)]);
            // Drop without graceful close so no shutdown fold hides missing redb rows.
        }
        let segments: BTreeSet<u64> = locator_rows(&path.0)
            .into_iter()
            .filter(|(kind, _)| *kind == PROVENANCE_KIND)
            .map(|(_, first)| first)
            .collect();
        assert_eq!(
            segments,
            BTreeSet::from([1, 2, 3]),
            "Standard direct commit must write its own COMMAND_LOCATORS rows directly to redb"
        );
        assert_eq!(
            raw_table_len(&path.0, "outbox_pending"),
            3,
            "Standard direct commit must write its own OUTBOX_PENDING row directly to redb"
        );
    }

    // req: REC-005, TXN-042
    #[test]
    fn standard_materializations_advance_the_fold_watermark_to_the_head() {
        let path = TestDatabasePath::new("standard-watermark-advances");
        prepare_command_database(&path.0);
        // 1. Standard direct commit after a deferring checkpoint advances watermark to 3.
        {
            let (controller, schedule) = RedbTestController::checkpoint_schedule();
            let ports = open_operational_completed_fixture(
                RedbStore::open_with_test_controller(&path.0, controller)
                    .expect("open controlled store"),
            );
            seal_journaled(&ports, 1);
            seal_journaled(&ports, 2);
            force_checkpoint_install(&ports, &schedule);
            commit_command_group(&ports, &[command_fixture_at(3)]);
        }
        assert_eq!(
            raw_fold_watermark(&path.0),
            Some(3),
            "Standard direct transaction must advance META_COMMAND_ROW_FOLD_WATERMARK to 3"
        );

        // 2. Barrier drain (`complete_graceful_close`) when `deferred_rows` is already empty
        //    still advances the active watermark across newly materialized suffix commands 4..=5.
        {
            let ports = open_operational_completed_fixture(
                RedbStore::open(&path.0).expect("reopen at watermark 3"),
            );
            seal_journaled(&ports, 4);
            seal_journaled(&ports, 5);
            assert_eq!(
                ports.complete_graceful_close().lifecycle(),
                riffdb_storage_redb::GracefulLifecycleOutcomeV1::CleanCommitted
            );
        }
        assert_eq!(
            raw_fold_watermark(&path.0),
            Some(5),
            "barrier drain must advance META_COMMAND_ROW_FOLD_WATERMARK to 5"
        );

        // 3. Checkpoint batch ending with a `RetentionPrune` frame advances watermark to 6.
        {
            let (controller, schedule) = RedbTestController::checkpoint_schedule();
            let mut ports = open_operational_completed_fixture(
                RedbStore::open_with_test_controller(&path.0, controller)
                    .expect("reopen controlled at watermark 5"),
            );
            deliver_all_pending(&mut ports);
            force_checkpoint_install(&ports, &schedule);
        }
        {
            let (controller, schedule) = RedbTestController::checkpoint_schedule();
            let ports = open_operational_completed_fixture(
                RedbStore::open_with_test_controller(&path.0, controller)
                    .expect("reopen with sealed extent"),
            );
            seal_journaled(&ports, 6);
            assert!(matches!(
                ports
                    .online_retention_step(locator_sequences(4), locator_sequences(256))
                    .expect("prune step"),
                OnlineRetentionStep::Advanced { .. }
            ));
            force_checkpoint_install(&ports, &schedule);
        }
        assert_eq!(
            raw_fold_watermark(&path.0),
            Some(6),
            "checkpoint batch ending in RetentionPrune must advance META_COMMAND_ROW_FOLD_WATERMARK to 6"
        );
    }

    // req: STO-031, STO-032, TXN-042, REC-001
    #[test]
    fn online_retention_prunes_into_uncheckpointed_suffix_above_folded_checkpoint_and_recovers() {
        for checkpoint_after_prune in [false, true] {
            let path = TestDatabasePath::new("locator-prune-suffix-above-folded-checkpoint");
            prepare_command_database(&path.0);
            {
                let (controller, schedule) = RedbTestController::checkpoint_schedule();
                let mut ports = open_operational_completed_fixture(
                    RedbStore::open_with_test_controller(&path.0, controller)
                        .expect("open controlled store"),
                );
                seal_journaled(&ports, 1);
                seal_journaled(&ports, 2);
                deliver_all_pending(&mut ports);
                force_checkpoint_install(&ports, &schedule);
                riffdb_storage_redb::join_extent_sealing_fixture(&ports);

                // Commit 3 and 4 to the uncheckpointed journal suffix `(2, 4]`.
                seal_journaled(&ports, 3);
                seal_journaled(&ports, 4);
                deliver_all_pending(&mut ports);

                // Fold 1..=2 and prune through `checkpoint_head == 2`, leaving
                // `META_COMMAND_ROW_FOLD_WATERMARK == Some(2)` and `deferred_rows` empty.
                assert_eq!(
                    ports
                        .online_retention_step(locator_sequences(2), locator_sequences(256))
                        .expect("fold and prune through checkpoint_head"),
                    OnlineRetentionStep::Advanced {
                        through: 2,
                        sequences: 2,
                    }
                );

                // Hydrate the uncheckpointed overlay segments 3..=4 so retention
                // reaches the fold-watermark guard directly on `(checkpoint_head, H]`.
                riffdb_storage_redb::hydrate_overlay_commits_fixture(&ports)
                    .expect("hydrate uncheckpointed overlay segments");
                assert_eq!(
                    riffdb_storage_redb::overlay_commits_fixture(&ports)
                        .expect("overlay census")
                        .0,
                    (0, 2),
                );

                // Prune sequence 3 inside the uncheckpointed suffix `(2, 4]`.
                assert_eq!(
                    ports
                        .online_retention_step(locator_sequences(1), locator_sequences(256))
                        .expect("prune into uncheckpointed journal suffix"),
                    OnlineRetentionStep::Advanced {
                        through: 3,
                        sequences: 1,
                    }
                );

                if checkpoint_after_prune {
                    force_checkpoint_install(&ports, &schedule);
                }
                // Drop without graceful close to exercise journal recovery or
                // post-checkpoint reopen after `RetentionPrune(through: 3)`.
            }

            let ports = open_operational_completed_fixture(
                RedbStore::open(&path.0)
                    .expect("reopen must recover cleanly after pruning uncheckpointed suffix"),
            );
            for pruned in [1_u64, 2, 3] {
                assert_eq!(
                    ports
                        .read_commit(CommitSequence::new(pruned).expect("pruned seq"))
                        .expect_err("pruned commit is absent")
                        .kind(),
                    riffdb_storage_api::StorageErrorKind::HistoryPruned
                );
                assert!(matches!(
                    ports
                        .lookup_admission(command_fixture_at(pruned).candidates)
                        .expect("pruned idempotency lookup"),
                    AdmissionLookupResultV1::Found(_)
                ));
            }
            let f4 = command_fixture_at(4);
            assert_eq!(
                ports
                    .read_commit(CommitSequence::new(4).expect("retained seq"))
                    .expect("read retained commit"),
                Some(f4.records.commit().clone())
            );
            assert!(matches!(
                ports
                    .lookup_admission(f4.candidates)
                    .expect("retained idempotency lookup"),
                AdmissionLookupResultV1::Found(_)
            ));
            assert_eq!(
                ports.complete_graceful_close().lifecycle(),
                riffdb_storage_redb::GracefulLifecycleOutcomeV1::CleanCommitted
            );
            drop(ports);
            let retained_segments: BTreeSet<u64> = locator_rows(&path.0)
                .into_iter()
                .filter(|(kind, _)| *kind == PROVENANCE_KIND)
                .map(|(_, first)| first)
                .collect();
            assert_eq!(retained_segments, BTreeSet::from([4]));
            assert!(
                collect_structural_findings(RedbStore::open(&path.0).expect("open for validation"))
                    .is_empty()
            );
        }
    }

    // req: STO-031, STO-032, TXN-042
    #[test]
    fn online_retention_fold_charges_gate_residence() {
        let path = TestDatabasePath::new("locator-fold-gate-phases");
        prepare_command_database(&path.0);
        let (controller, schedule) = RedbTestController::checkpoint_schedule();
        let ports = open_operational_completed_fixture(
            RedbStore::open_with_test_controller(&path.0, controller)
                .expect("open controlled store"),
        );
        // Fold-only turn (fenced after fold by undelivered outbox) must charge
        // its writer-gate residence into `phases.drain_us` / `gate_held_us()`.
        seal_journaled(&ports, 1);
        seal_journaled(&ports, 2);
        force_checkpoint_install(&ports, &schedule);
        riffdb_storage_redb::join_extent_sealing_fixture(&ports);
        seal_journaled(&ports, 3);

        let lane = ports.online_retention_lane();
        let (step, fold_phases) = lane
            .step_timed(locator_sequences(1), locator_sequences(256), false)
            .expect("fold then fence on undelivered outbox");
        assert_eq!(
            step,
            OnlineRetentionStep::Held(riffdb_storage_redb::OnlineRetentionHold::Fenced(
                riffdb_storage_api::RetentionFenceBinding::UndeliveredOutboxLowWater
            ))
        );
        assert!(
            fold_phases.drain_us > 0 && fold_phases.gate_held_us() >= fold_phases.drain_us,
            "fold under mutation_gate must charge writer residence into gate_held_us: {fold_phases:?}"
        );
    }

    // req: STO-031, STO-032, TXN-042
    #[test]
    fn online_retention_fold_publishes_pending_prefix_before_polling_checkpoint() {
        let path = TestDatabasePath::new("locator-fold-publishes-pending-prefix");
        prepare_command_database(&path.0);
        let (controller, schedule) = RedbTestController::checkpoint_schedule();
        let mut ports = open_operational_completed_fixture(
            RedbStore::open_with_test_controller(&path.0, controller)
                .expect("open controlled store"),
        );
        seal_journaled(&ports, 1);
        seal_journaled(&ports, 2);
        deliver_all_pending(&mut ports);
        force_checkpoint_install(&ports, &schedule);
        riffdb_storage_redb::join_extent_sealing_fixture(&ports);

        seal_journaled(&ports, 3);
        deliver_all_pending(&mut ports);

        schedule.arm(Point::BeforeMaterialization);
        schedule.arm(Point::Materialized);
        schedule.request_checkpoint();
        drop(
            ports
                .begin_deferred_command_epoch()
                .expect("start checkpoint on 3"),
        );
        schedule.wait(Point::BeforeMaterialization);

        let epoch4 = ports.begin_deferred_command_epoch().expect("epoch 4");
        let fence4 = DeferredCommandEpoch::seal(apply_unpublished_command_fixture(
            epoch4,
            &command_fixture_at(4),
        ))
        .expect("seal 4 without publishing yet");

        schedule.release(Point::BeforeMaterialization);
        schedule.wait(Point::Materialized);
        schedule.release(Point::Materialized);

        let lane = ports.online_retention_lane();
        let (step, advance_phases) = lane
            .step_timed(locator_sequences(2), locator_sequences(256), false)
            .expect("fold must publish pending prefix and install completed checkpoint");
        assert_eq!(
            step,
            OnlineRetentionStep::Advanced {
                through: 2,
                sequences: 2,
            }
        );
        assert!(
            advance_phases.drain_us > 0 && advance_phases.gate_held_us() > advance_phases.commit_us,
            "fold + prune step must accumulate both gate holds: {advance_phases:?}"
        );
        fence4.wait().expect("fence 4 remains consumable");
    }
}
