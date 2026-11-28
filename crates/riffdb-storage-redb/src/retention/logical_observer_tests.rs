//! Isolated canonical row fixtures prove metric semantics, not command recovery.
// req: STO-030, STO-031, END-007, END-008
use super::*;

fn fixture() -> (
    crate::test_path::ScopedDirectory,
    crate::store::RedbOperationalPorts,
) {
    let scope = crate::test_path::ScopedDirectory::new("logical-byte-rows");
    let mut store = crate::RedbStore::open(scope.join("db.redb")).unwrap();
    let database =
        riffdb_types::DatabaseId::from_unix_milliseconds_and_random(19, [0x67; 10]).unwrap();
    store.initialize_database(database).unwrap();
    (
        scope,
        crate::store::RedbOperationalPorts {
            shared: store.shared,
        },
    )
}

/// Advances the closed store's history incarnation through the production
/// offline restore stamp, as a restore does, and reopens it.
fn restamp(
    scope: &crate::test_path::ScopedDirectory,
    ports: crate::store::RedbOperationalPorts,
    incarnation: u64,
) -> crate::store::RedbOperationalPorts {
    drop(ports);
    crate::backup::stamp_history_incarnation(
        scope.join("db.redb"),
        incarnation,
        riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10]).unwrap(),
    )
    .unwrap();
    let store = crate::RedbStore::open(scope.join("db.redb")).unwrap();
    crate::store::RedbOperationalPorts {
        shared: store.shared,
    }
}

/// The canonical commit row at `sequence`, from the frozen capsule's commit.
fn commit_row(sequence: u64) -> riffdb_storage_api::CanonicalStoredEnvelopeV1 {
    let capsule = super::super::tests::capsule();
    let base = capsule.commit();
    let record = riffdb_storage_api::StoredCommitRecordV1::new(
        CommitSequence::new(sequence).unwrap(),
        base.admission_request_id(),
        base.plan().clone(),
        base.canonical_input_hash(),
        base.actor().clone(),
        base.logical_time(),
        base.partition_hash(),
        (1..=sequence % 4)
            .map(|byte| riffdb_types::ConflictKeyHash::from_bytes([byte as u8; 32]))
            .collect(),
        base.read_dependencies().clone(),
        vec![],
        vec![],
        base.declared_outcome().clone(),
        base.provenance_id(),
        vec![],
        base.durability_mode(),
    )
    .unwrap();
    codec::encode_commit_record_v1(&record).unwrap()
}

fn populate(ports: &crate::store::RedbOperationalPorts, count: u64) -> Vec<usize> {
    use redb::ReadableDatabase;
    let encoded = (1..=count).map(commit_row).collect::<Vec<_>>();
    // A repeated population extends the history: rows already planted are
    // the identical canonical bytes and are not rewritten.
    let present = ports
        .shared
        .database
        .begin_read()
        .unwrap()
        .open_table(COMMITS)
        .unwrap()
        .len()
        .unwrap();
    // Planted under direct receipts on the Fresh V3 store, each within one
    // receipt's command bound.
    let mut next = present + 1;
    while next <= count {
        let last = count.min(next + 127);
        let lease = ports.shared.mutation_gate.acquire().unwrap();
        let write = crate::changelog_v3_write::CapturedImmediateWrite::begin(
            &ports.shared.database,
            crate::RedbCommitProfile::Standard,
            riffdb_storage_api::ChangelogAttributionV3::DirectApplicationOrServiceAuditGroup,
        )
        .unwrap();
        {
            let mut commits = write.open_table(COMMITS).unwrap();
            for sequence in next..=last {
                commits
                    .insert(
                        sequence.to_be_bytes().as_slice(),
                        encoded[usize::try_from(sequence - 1).unwrap()].as_bytes(),
                    )
                    .unwrap();
            }
        }
        let head = codec::encode_application_sequence_allocator_v1(
            riffdb_storage_api::ApplicationSequenceAllocator::Next(
                CommitSequence::new(last + 1).unwrap(),
            ),
        )
        .unwrap();
        write
            .open_table(META)
            .unwrap()
            .insert(META_APPLICATION_SEQUENCE, head.as_bytes())
            .unwrap();
        write.finish().unwrap().commit(&ports.shared).unwrap();
        drop(lease);
        next = last + 1;
    }
    ports.shared.rebuild_test_source_indexes().unwrap();
    encoded.iter().map(|value| value.as_bytes().len()).collect()
}

fn bytes(probe: &Probe, now: Instant) -> Option<Bytes> {
    (probe.completed && now.saturating_duration_since(probe.captured) < MAX_AGE)
        .then_some(probe.bytes)
}

#[test]
fn captured_logical_bytes_remain_pending_without_receipt_validation() {
    let (_scope, ports) = fixture();
    populate(&ports, 1200);
    let lane = ports.online_retention_lane();
    // The Fresh V3 population is receipted. Validating those receipts is
    // gate-bound proof work, which the steps complete before the writer is
    // taken; the population is large enough that captured byte pages remain
    // for the off-gate advance below, which never validates receipts.
    let mut steps = 0;
    loop {
        let (_, phases) = lane
            .step_timed(NonZeroU64::MIN, NonZeroU64::MIN, false)
            .unwrap();
        steps += 1;
        if !phases.receipt_validation_pending {
            break;
        }
        assert!(steps < 64, "receipt validation must end");
    }
    assert!(!lane.physical_observation_pending().unwrap());
    assert!(lane.captured_observations_pending().unwrap());
    let epoch = ports.shared.durable_commit_epoch();
    let before = lane.source_drain_observation().unwrap();
    let writer = ports.begin_deferred_service_audit_write().unwrap();
    for _ in 0..16 {
        if !lane.captured_observations_pending().unwrap() {
            break;
        }
        let phases = lane.advance_captured_observations_off_gate().unwrap();
        assert!(!phases.receipt_validation_pending);
    }
    let still_pending = lane.captured_observations_pending().unwrap();
    writer.abort().unwrap();
    assert!(!still_pending);
    assert_eq!(ports.shared.durable_commit_epoch(), epoch);
    assert_eq!(lane.source_drain_observation().unwrap(), before);
}

fn segment_fixture(
    deliver: bool,
) -> (
    crate::test_path::ScopedDirectory,
    crate::store::RedbOperationalPorts,
    Bytes,
    u64,
    u64,
) {
    let (scope, ports) = fixture();
    let database = crate::store::read_identity_from_read_transaction(
        &ports.shared.database.begin_read().unwrap(),
    )
    .unwrap();
    let commands = super::super::tests::segment()
        .commands()
        .iter()
        .map(|command| {
            riffdb_storage_api::StoredCommandCapsuleV2::from_base(
                super::super::tests::moved(command.base()),
                command.index_generation_transitions().to_vec(),
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    let first = commands[0].commit_sequence();
    let manifest = crate::application::build_command_segment_manifest(&commands, first).unwrap();
    let draft = riffdb_storage_api::StoredCommandSegmentV1::new(
        database,
        1,
        None,
        commands,
        manifest,
        riffdb_storage_api::CommandSegmentDigestV1::from_bytes([0; 32]),
    )
    .unwrap();
    let (segment, encoded) = riffdb_storage_api::seal_and_encode_command_segment_v1(draft).unwrap();
    let first = segment.first_commit_sequence().get();
    let last = segment.last_commit_sequence().get();
    let mut expected = Bytes::default();
    expected.add(encoded.as_bytes().len(), 8).unwrap();
    // One direct receipt covers the planted segment and its rows.
    let lease = ports.shared.mutation_gate.acquire().unwrap();
    let write = crate::changelog_v3_write::CapturedImmediateWrite::begin(
        &ports.shared.database,
        crate::RedbCommitProfile::Standard,
        riffdb_storage_api::ChangelogAttributionV3::DirectApplicationOrServiceAuditGroup,
    )
    .unwrap();
    // The segment, then one ordinary commit after it: the retained head,
    // so a one-sequence retention target leaves the segment eligible.
    let head_row = commit_row(last + 1);
    let mut commits = write.open_table(COMMITS).unwrap();
    commits
        .insert(first.to_be_bytes().as_slice(), encoded.as_bytes())
        .unwrap();
    commits
        .insert((last + 1).to_be_bytes().as_slice(), head_row.as_bytes())
        .unwrap();
    drop(commits);
    for command in segment.commands() {
        for event in command.events() {
            let key = crate::keys::encode_event_key(event.event_id());
            let event_row = codec::encode_durable_event_v1(event).unwrap();
            let intent = codec::encode_outbox_intent_v1(
                &riffdb_storage_api::StoredOutboxIntentV1::new(event.clone()),
            )
            .unwrap();
            for (table, row) in [(EVENTS, &event_row), (OUTBOX, &intent)] {
                write
                    .open_table(table)
                    .unwrap()
                    .insert(key.as_slice(), row.as_bytes())
                    .unwrap();
                expected.add(row.as_bytes().len(), key.len()).unwrap();
            }
            let route = codec::encode_event_route_v1(riffdb_storage_api::StoredEventRouteV1::new(
                event.event_id(),
                event.event_type_id(),
                event.event_hash(),
            ))
            .unwrap();
            let route_key =
                encode_event_route_key(command.base().commit().partition_hash(), event.event_id());
            write
                .open_table(crate::layout::EVENT_ROUTES)
                .unwrap()
                .insert(route_key.as_slice(), route.as_bytes())
                .unwrap();
            if deliver {
                let status = StoredOutboxStatusV1::delivered(
                    event.event_id(),
                    std::num::NonZeroU32::MIN,
                    riffdb_storage_api::OutboxDestinationIdV1::new("fixture-sink").unwrap(),
                    Timestamp::new(1700000000, 0).unwrap(),
                );
                let encoded = codec::encode_outbox_status_v1(&status).unwrap();
                write
                    .open_table(OUTBOX_STATUS)
                    .unwrap()
                    .insert(key.as_slice(), encoded.as_bytes())
                    .unwrap();
                expected.add(encoded.as_bytes().len(), key.len()).unwrap();
            }
        }
    }
    if first > 1 {
        let watermark = StoredRetentionWatermarkV1::new(first - 1, 1, None).unwrap();
        write
            .open_table(META)
            .unwrap()
            .insert(
                META_RETENTION_WATERMARK,
                encode_retention_watermark_v1(&watermark)
                    .unwrap()
                    .as_bytes(),
            )
            .unwrap();
    }
    // Both allocators follow the planted rows: the head commit and the
    // segment's last terminal audit, the physical frontier recovery derives.
    let head = codec::encode_application_sequence_allocator_v1(
        riffdb_storage_api::ApplicationSequenceAllocator::Next(
            CommitSequence::new(last + 2).unwrap(),
        ),
    )
    .unwrap();
    let terminal = segment
        .commands()
        .last()
        .unwrap()
        .base()
        .terminal_audit()
        .administration_sequence();
    let administration = codec::encode_administration_sequence_allocator_v1(
        riffdb_storage_api::AdministrationSequenceAllocator::next(terminal.checked_next().unwrap()),
    )
    .unwrap();
    let mut meta = write.open_table(META).unwrap();
    meta.insert(META_APPLICATION_SEQUENCE, head.as_bytes())
        .unwrap();
    meta.insert(
        crate::layout::META_ADMINISTRATION_SEQUENCE,
        administration.as_bytes(),
    )
    .unwrap();
    drop(meta);
    write.finish().unwrap().commit(&ports.shared).unwrap();
    drop(lease);
    (scope, ports, expected, first, last)
}

#[test]
fn logical_bytes_preserve_segment_at_target_boundary_and_require_actual_delivery() {
    let (_scope, ports, expected, first, last) = segment_fixture(true);
    assert!(last >= first);
    let now = Instant::now();
    let mut probe = Probe::capture(&ports, NonZeroU64::MIN, now).unwrap();
    probe.advance(&ports, now).unwrap();
    assert_eq!(bytes(&probe, now), Some(expected));
    assert_eq!(probe.rows, 1);
    assert_eq!(probe.next, last + 1);
    let mut protected =
        Probe::capture(&ports, NonZeroU64::new(last - first + 2).unwrap(), now).unwrap();
    protected.advance(&ports, now).unwrap();
    assert_eq!(bytes(&protected, now), Some(Bytes::default()));
    let (_scope, ports, _, _, _) = segment_fixture(false);
    let mut pending = Probe::capture(&ports, NonZeroU64::MIN, now).unwrap();
    pending.advance(&ports, now).unwrap();
    assert_eq!(
        bytes(&pending, now),
        Some(Bytes::default()),
        "StepLocal fences alone do not prove delivery"
    );
}

#[test]
fn logical_bytes_cover_complete_original_prefix_beyond_one_deletion_batch() {
    let (_scope, ports) = fixture();
    let lengths = populate(&ports, 302);
    assert!(lengths.iter().max() > lengths.iter().min());
    let now = Instant::now();
    let mut probe = Probe::capture(&ports, NonZeroU64::MIN, now).unwrap();
    assert_eq!(probe.ceiling, 301);
    assert_eq!(bytes(&probe, now), None);
    probe.advance(&ports, now).unwrap();
    assert_eq!(probe.next, 257);
    assert_eq!(
        bytes(&probe, now),
        None,
        "the next deletion batch is not the backlog"
    );
    populate(&ports, 400);
    probe.advance(&ports, now).unwrap();
    assert_eq!(
        bytes(&probe, now),
        Some(Bytes {
            values: lengths[..301].iter().sum::<usize>() as u64,
            keys: 301 * 8
        })
    );
    assert_eq!(probe.pages, 2);
    assert_eq!(probe.rows, 301);
    assert!(probe.read.is_none());
    assert_eq!(
        ports
            .begin_composite_read()
            .unwrap()
            .read_range_to(JournalTable::Commits, &1u64.to_be_bytes(), None, 500)
            .unwrap()
            .len(),
        400,
        "accounting never prunes"
    );
}

#[test]
fn logical_bytes_preserve_original_operator_hold_and_refuse_unknown_prefix_as_zero() {
    let (_scope, ports) = fixture();
    let lengths = populate(&ports, 8);
    let write = ports.shared.database.begin_write().unwrap();
    let hold = riffdb_storage_api::StoredRetentionHoldsV1::new(vec![
        RetentionHoldV1::new("metric-hold", 4, "fixture").unwrap(),
    ])
    .unwrap();
    write
        .open_table(META)
        .unwrap()
        .insert(
            META_RETENTION_HOLDS,
            encode_retention_holds_v1(&hold).unwrap().as_bytes(),
        )
        .unwrap();
    ports.shared.commit_durable(write).unwrap();
    let now = Instant::now();
    let mut probe = Probe::capture(&ports, NonZeroU64::MIN, now).unwrap();
    let limit = probe.ceiling;
    assert!(limit < 7);
    let write = ports.shared.database.begin_write().unwrap();
    write
        .open_table(META)
        .unwrap()
        .remove(META_RETENTION_HOLDS)
        .unwrap();
    ports.shared.commit_durable(write).unwrap();
    probe.advance(&ports, now).unwrap();
    assert_eq!(
        bytes(&probe, now),
        Some(Bytes {
            values: lengths[..limit as usize].iter().sum::<usize>() as u64,
            keys: limit * 8
        })
    );
    let mut newer = Probe::capture(&ports, NonZeroU64::MIN, now).unwrap();
    assert_eq!(bytes(&newer, now), None);
    newer.advance(&ports, now).unwrap();
    assert!(newer.bytes.values > probe.bytes.values);
}

#[test]
fn logical_bytes_only_fresh_complete_empty_prefix_is_zero_and_expiry_releases_pin() {
    let (_scope, ports) = fixture();
    let now = Instant::now();
    let mut probe = Probe::capture(&ports, NonZeroU64::MIN, now).unwrap();
    assert_eq!(bytes(&probe, now), None);
    probe.advance(&ports, now).unwrap();
    assert_eq!(bytes(&probe, now), Some(Bytes::default()));
    assert!(probe.read.is_none());
    assert_eq!(bytes(&probe, now + MAX_AGE), None);
    populate(&ports, 300);
    let mut probe = Probe::capture(&ports, NonZeroU64::MIN, now).unwrap();
    let weak = match probe.read.as_ref().unwrap() {
        RedbReadAccess::Current(root) | RedbReadAccess::Durable(root) => {
            crate::checkpoint_root::CheckpointRoot::downgrade_for_tracking(root)
        }
        RedbReadAccess::Composite(view) => {
            crate::checkpoint_root::CheckpointRoot::downgrade_for_tracking(
                &view.checkpoint_root_shared(),
            )
        }
    };
    probe.advance(&ports, now).unwrap();
    assert!(weak.upgrade().is_some());
    // Retire the cache's legitimate current-root ownership through a real
    // durable publication before testing this observer's old-root lifetime.
    populate(&ports, 301);
    drop(ports.begin_composite_read().unwrap());
    probe.advance(&ports, now + MAX_AGE).unwrap();
    assert!(probe.read.is_none());
    assert!(weak.upgrade().is_none());
    assert_eq!(bytes(&probe, now + MAX_AGE), None);
}

#[test]
fn logical_bytes_gap_refuses_and_owner_retirement_releases_metric_work() {
    let (_scope, ports) = fixture();
    populate(&ports, 8);
    let write = ports.shared.database.begin_write().unwrap();
    write
        .open_table(COMMITS)
        .unwrap()
        .remove(2u64.to_be_bytes().as_slice())
        .unwrap();
    ports.shared.commit_durable(write).unwrap();
    let now = Instant::now();
    let mut observer = Observer {
        probe: Some(Probe::capture(&ports, NonZeroU64::MIN, now).unwrap()),
        next_capture: None,
    };
    assert_eq!(
        observer.advance(&ports, now).unwrap_err().kind(),
        StorageErrorKind::CorruptData
    );
    assert!(observer.probe.is_none());
    populate(&ports, 300);
    observer.probe = Some(Probe::capture(&ports, NonZeroU64::MIN, now).unwrap());
    observer.retire();
    assert!(observer.probe.is_none());
}

#[test]
fn logical_bytes_capture_rate_and_refusal_never_preserve_a_partial_measurement() {
    let (_scope, ports) = fixture();
    let mut observer = Observer::default();
    observer.tick(&ports, NonZeroU64::MIN).unwrap();
    assert!(observer.probe.is_none());
    let next_capture = observer.next_capture.unwrap();
    populate(&ports, 300);
    observer.tick(&ports, NonZeroU64::MIN).unwrap();
    assert!(
        observer.probe.is_none(),
        "a new publication cannot bypass the frozen capture interval"
    );
    assert_eq!(observer.next_capture, Some(next_capture));
    let now = Instant::now();
    observer.probe = Some(Probe::capture(&ports, NonZeroU64::MIN, now).unwrap());
    observer.advance(&ports, now).unwrap();
    assert!(!observer.probe.as_ref().unwrap().completed);
    observer.report_refusal(&ports, &storage_error(StorageErrorKind::LimitExceeded));
    assert!(observer.probe.is_none());
    assert_eq!(observer.next_capture, Some(next_capture));
}

#[test]
fn logical_bytes_and_online_retention_accept_pre_restore_segments_and_tombstones() {
    let (scope, ports, expected, _first, last) = segment_fixture(true);
    let ports = restamp(&scope, ports, 2);
    let now = Instant::now();
    let mut probe = Probe::capture(&ports, NonZeroU64::MIN, now).unwrap();
    probe.advance(&ports, now).unwrap();
    assert_eq!(bytes(&probe, now), Some(expected));
    assert_eq!(probe.next, last + 1);

    let (scope, ports) = fixture();
    populate(&ports, 4);
    let ports = restamp(&scope, ports, 2);
    let root_digest = current_record_registry_digest();
    // The restored incarnation's pruned prefix, under one prune receipt.
    let lease = ports.shared.mutation_gate.acquire().unwrap();
    let write = crate::changelog_v3_write::CapturedImmediateWrite::begin(
        &ports.shared.database,
        crate::RedbCommitProfile::Standard,
        riffdb_storage_api::ChangelogAttributionV3::RetentionPrune,
    )
    .unwrap();
    write
        .open_table(COMMITS)
        .unwrap()
        .remove(1u64.to_be_bytes().as_slice())
        .unwrap();
    let tombstone = StoredHistoryTombstoneV1::new(
        1,
        1,
        1,
        0,
        0,
        0,
        HistoryTombstoneContentDigest::from_bytes([7; 32]),
        Some(history_tombstone_chain_root(root_digest)),
        1,
    )
    .unwrap();
    write
        .open_table(HISTORY_TOMBSTONES)
        .unwrap()
        .insert(
            1u64.to_be_bytes().as_slice(),
            encode_history_tombstone_v1(&tombstone).unwrap().as_bytes(),
        )
        .unwrap();
    let watermark = StoredRetentionWatermarkV1::new(1, 2, Some(root_digest)).unwrap();
    write
        .open_table(META)
        .unwrap()
        .insert(
            META_RETENTION_WATERMARK,
            encode_retention_watermark_v1(&watermark)
                .unwrap()
                .as_bytes(),
        )
        .unwrap();
    write.finish().unwrap().commit(&ports.shared).unwrap();
    drop(lease);
    ports.shared.rebuild_test_source_indexes().unwrap();
    assert_eq!(
        ports
            .online_retention_step(NonZeroU64::MIN, NonZeroU64::new(256).unwrap())
            .unwrap(),
        OnlineRetentionStep::Advanced {
            through: 3,
            sequences: 2,
        }
    );
}
