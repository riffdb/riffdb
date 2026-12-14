//! Unit tests of the journal module, moved out of `journal.rs` unchanged.

use std::fs::OpenOptions;
use std::io::Write;

use super::*;

mod sealing_tests;
use sealing_tests::sealing_extent;
mod zero_fill_tests;

/// Whole-directory scope: `.0` and every side file it grows (journal,
/// checkpoint, spare, rewrite, …) live in one
/// [`crate::test_path::ScopedDirectory`] removed on drop — pass, fail,
/// or panic — so cleanup never depends on a hand-maintained file list.
/// This retires the stale `target/journal-tests` root.
struct TestPath(
    PathBuf,
    // Held only so `Drop` removes the whole scope.
    #[expect(
        dead_code,
        reason = "RAII guard keeps scoped test directory alive until Drop"
    )]
    crate::test_path::ScopedDirectory,
);

impl TestPath {
    fn new(label: &str) -> Self {
        let scope = crate::test_path::ScopedDirectory::new(label);
        Self(scope.join("db.journal"), scope)
    }
}

fn database_id(seed: u8) -> DatabaseId {
    DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [seed; 10])
        .expect("database ID")
}

fn sequence(value: u64) -> CommitSequence {
    CommitSequence::new(value).expect("nonzero sequence")
}

// req: STO-030, REC-001, END-008
#[cfg(unix)]
#[test]
fn retired_append_owner_cannot_reacquire_physical_write_ownership() {
    let path = TestPath::new("retired-append-owner");
    let header = JournalFileHeader::new(database_id(92), None, [0; HASH_BYTES]);
    let mut lane = JournalLane::open(&path.0, &header).unwrap();
    let state = inspect_extent_with_media(&RealJournalMedia, &path.0).unwrap();
    let physical = extent_used_bytes(state.next_position);
    assert!(
        lane.can_reuse_cursor(&RealJournalMedia, &path.0, &header, physical)
            .unwrap()
    );
    drop(lane.sender.take());
    lane.worker.take().unwrap().join().unwrap();
    assert!(
        !lane
            .can_reuse_cursor(&RealJournalMedia, &path.0, &header, physical)
            .unwrap()
    );
}

fn sample_frame() -> JournalFrame {
    JournalFrame::new(
        database_id(3),
        sequence(8),
        sequence(9),
        2,
        [0x44; HASH_BYTES],
        vec![
            JournalMutation::put(JournalTable::Entities, vec![1], vec![2, 3]).expect("put"),
            JournalMutation::delete_matching(JournalTable::SecondaryIndexes, vec![4], &[9])
                .expect("delete"),
            JournalMutation::put(JournalTable::Commits, vec![8], vec![8]).expect("commit"),
            JournalMutation::put(JournalTable::Commits, vec![9], vec![9]).expect("commit"),
        ],
    )
    .expect("frame")
}

#[test]
fn validated_checkpoint_handoff_preserves_transaction_current_checks() {
    let database_path = TestPath::new("validated-checkpoint-handoff");
    let database = create_database(&database_path.0);
    let insert = riffdb_storage_api::CompositeMutationV1::put(
        riffdb_storage_api::CompositeTableV1::Entities,
        [0x10].as_slice(),
        [0x20].as_slice(),
    )
    .expect("validated insert");
    let transaction = database.begin_write().expect("begin checkpoint apply");
    apply_validated_composite_mutation(&transaction, &insert).expect("apply validated insert");
    transaction.commit().expect("commit validated insert");

    let replace = riffdb_storage_api::CompositeMutationV1::replace(
        riffdb_storage_api::CompositeTableV1::Entities,
        [0x10].as_slice(),
        [0x20].as_slice(),
        [0x30].as_slice(),
    )
    .expect("validated replacement");
    let transaction = database.begin_write().expect("begin replacement");
    apply_validated_composite_mutation(&transaction, &replace)
        .expect("apply validated replacement");
    transaction.commit().expect("commit replacement");

    let stale = riffdb_storage_api::CompositeMutationV1::replace(
        riffdb_storage_api::CompositeTableV1::Entities,
        [0x10].as_slice(),
        [0x20].as_slice(),
        [0x40].as_slice(),
    )
    .expect("stale replacement");
    let transaction = database.begin_write().expect("begin stale replacement");
    assert_eq!(
        apply_validated_composite_mutation(&transaction, &stale),
        Err(JournalIoError::Corrupt),
        "the handoff never bypasses the redb before-image check"
    );
    transaction.abort().expect("abort stale replacement");

    let transaction = database.begin_read().expect("read final value");
    assert_eq!(
        transaction
            .open_table(ENTITIES)
            .expect("entities")
            .get([0x10].as_slice())
            .expect("read entity")
            .map(|value| value.value().to_vec()),
        Some(vec![0x30])
    );
}

#[test]
fn decoded_journal_frame_converts_to_the_shared_overlay_descriptor() {
    let frame = sample_frame();
    let composite = frame.composite().expect("composite frame");
    assert_eq!(
        composite.kind(),
        riffdb_storage_api::CompositeFrameKindV1::Command
    );
}

#[test]
fn service_audit_frame_round_trips_dual_frontier_and_rejects_open_tables() {
    let mutations = vec![
        JournalMutation::put(JournalTable::Audit, vec![1], vec![11]).expect("audit one"),
        JournalMutation::put(JournalTable::Audit, vec![2], vec![12]).expect("audit two"),
        JournalMutation::put(JournalTable::AuditByRequest, vec![3], vec![13]).expect("request one"),
        JournalMutation::put(JournalTable::AuditByRequest, vec![4], vec![14]).expect("request two"),
        JournalMutation::replace(
            JournalTable::Meta,
            crate::layout::META_ADMINISTRATION_SEQUENCE
                .as_bytes()
                .to_vec(),
            &[21],
            vec![22],
        )
        .expect("allocator"),
    ];
    let frame = JournalFrame::service_audit(
        database_id(4),
        Some(sequence(7)),
        None,
        AdministrationSequence::new(2),
        2,
        [0x55; HASH_BYTES],
        mutations.clone(),
    )
    .expect("service-audit frame");
    let encoded = frame.encode().expect("encode service-audit frame");
    let (decoded, _) = JournalFrame::decode(encoded.as_bytes()).expect("decode frame");
    assert_eq!(decoded, frame);
    assert_eq!(decoded.kind(), JournalFrameKind::ServiceAudit);
    assert_eq!(decoded.predecessor_sequence(), Some(sequence(7)));
    assert_eq!(decoded.covered_sequence(), Some(sequence(7)));
    assert_eq!(
        decoded.covered_administration_sequence(),
        AdministrationSequence::new(2)
    );

    let mut open_mutations = mutations;
    open_mutations.push(
        JournalMutation::put(JournalTable::Entities, vec![9], vec![9])
            .expect("open-table mutation"),
    );
    assert_eq!(
        JournalFrame::service_audit(
            database_id(4),
            Some(sequence(7)),
            None,
            AdministrationSequence::new(2),
            2,
            [0x55; HASH_BYTES],
            open_mutations,
        ),
        Err(JournalCodecError::InvalidValue)
    );
}

fn create_database(path: &Path) -> Database {
    let database = redb::Builder::new().create(path).expect("create database");
    let mut transaction = database.begin_write().expect("begin initialize");
    transaction.set_two_phase_commit(true);
    transaction
        .set_durability(Durability::Immediate)
        .expect("set durability");
    crate::layout::create_all_tables(&transaction).expect("create tables");
    transaction.commit().expect("commit initialize");
    database
}

fn recovery_frame(database_id: DatabaseId) -> JournalFrame {
    recovery_frame_with_frontier(database_id, None)
}

/// The recovery frame whose administration frontier is the one its segment
/// names, for tests that compare the materialized redb frontier with it.
fn audited_recovery_frame(database_id: DatabaseId) -> JournalFrame {
    recovery_frame_with_frontier(
        database_id,
        Some(crate::command_locators::fixture_terminal_administration(
            sequence(1),
        )),
    )
}

fn recovery_frame_with_frontier(
    database_id: DatabaseId,
    administration: Option<AdministrationSequence>,
) -> JournalFrame {
    JournalFrame::command(
        database_id,
        None,
        Some(sequence(1)),
        None,
        administration,
        1,
        [0; HASH_BYTES],
        vec![
            JournalMutation::put(
                JournalTable::Commits,
                crate::keys::encode_application_sequence_key(sequence(1)).to_vec(),
                crate::command_locators::fixture_commit_value(),
            )
            .expect("commit mutation"),
            JournalMutation::put(JournalTable::Entities, vec![0x10], vec![0x20])
                .expect("entity mutation"),
        ],
    )
    .expect("recovery frame")
}

fn write_recovery_journal(
    database_path: &Path,
    database_id: DatabaseId,
    frame: &EncodedJournalFrame,
    torn_tail: Option<&EncodedJournalFrame>,
) {
    let path = journal_path(database_path);
    let header = JournalFileHeader::new(database_id, None, [0; HASH_BYTES]);
    initialize_or_validate_file(&path, &header).expect("initialize recovery journal");
    write_physical_frame(&path, frame, false);
    if let Some(tail) = torn_tail {
        write_physical_frame(&path, tail, true);
    }
}

fn write_physical_frame(path: &Path, frame: &EncodedJournalFrame, torn: bool) {
    let state = inspect_extent(path).expect("inspect extent");
    let physical = EncodedExtentFrame::encode(state.header.generation, state.next_position, frame)
        .expect("encode physical frame");
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .expect("open recovery journal");
    let bytes = if torn {
        &physical.bytes[..physical.bytes.len() / 2]
    } else {
        physical.bytes.as_slice()
    };
    write_all_at(&mut file, bytes, physical.position).expect("write physical frame");
    file.sync_data().expect("sync recovery journal");
}

// req: REC-006, STO-031
#[test]
fn sealed_full_reader_refuses_footer_tail_beyond_index_limit() {
    let database_path = TestPath::new("sealed-footer-allocation-bound");
    let database_id = database_id(87);
    let active = journal_path(&database_path.0);
    reset_journal(
        &active,
        &JournalFileHeader::new(database_id, None, [0; HASH_BYTES]),
    )
    .expect("empty journal");
    std::fs::rename(&active, sealing_journal_path(&database_path.0)).expect("sealing journal");
    let sealed = seal_extent_with_media(&RealJournalMedia, &database_path.0, database_id)
        .expect("seal empty journal")
        .expect("sealed path");
    assert!(read_sealed_extent_with_media(&RealJournalMedia, &sealed, database_id).is_ok());
    assert!(read_sealed_index_with_media(&RealJournalMedia, &sealed, database_id).is_ok());
    // A sealed extent now holds every frame since its rotation, so the
    // reader's bound is the per-extent footer entry ceiling (ADR-0417
    // decision 3), not one checkpoint's suffix.
    let maximum = SealedExtentFooter::encoded_len(MAX_SEALED_FOOTER_ENTRIES)
        .and_then(|bytes| align_up(bytes, EXTENT_FRAME_ALIGNMENT))
        .expect("bounded footer ceiling");
    let oversized = EXTENT_DATA_OFFSET + maximum + EXTENT_FRAME_ALIGNMENT;
    assert!(oversized < extent_file_bytes(LEGACY_EXTENT_DATA_BYTES));
    let file = OpenOptions::new()
        .write(true)
        .open(&sealed)
        .expect("owned sealed file");
    file.set_len(oversized as u64)
        .expect("append bounded zero padding");
    file.sync_all().expect("sync test corruption");
    assert!(matches!(
        read_sealed_index_with_media(&RealJournalMedia, &sealed, database_id),
        Err(JournalIoError::Corrupt)
    ));
    assert!(
        matches!(
            read_sealed_extent_with_media(&RealJournalMedia, &sealed, database_id),
            Err(JournalIoError::Corrupt)
        ),
        "full reader must refuse an oversized footer before allocation"
    );
    assert_eq!(
        std::fs::metadata(&sealed).expect("preserved source").len(),
        oversized as u64
    );
}

#[test]
fn frame_round_trips_and_hash_binds_every_byte() {
    let frame = sample_frame();
    let encoded = frame.encode().expect("encode");
    let (decoded, hash) = JournalFrame::decode(encoded.as_bytes()).expect("decode");
    assert_eq!(decoded, frame);
    assert_eq!(hash, encoded.frame_hash());

    let mut substituted = encoded.as_bytes().to_vec();
    substituted[FRAME_HEADER_BYTES + MUTATION_HEADER_BYTES] ^= 1;
    assert_eq!(
        JournalFrame::decode(&substituted),
        Err(JournalCodecError::Checksum)
    );
}

#[test]
fn buffered_writer_is_byte_identical_to_the_closed_frame_encoder() {
    let frame = sample_frame();
    let expected = frame.encode().expect("closed encoder");
    let mut mutations = JournalMutationBuffer::default();
    mutations
        .extend(sample_frame().mutations)
        .expect("buffer mutations");
    let actual = JournalFrame::encode_buffered_command(
        database_id(3),
        Some(sequence(7)),
        Some(sequence(9)),
        None,
        None,
        2,
        [0x44; HASH_BYTES],
        mutations,
        None,
    )
    .expect("buffered encoder");
    assert_eq!(actual.as_bytes(), expected.as_bytes());
    assert_eq!(actual.frame_hash(), expected.frame_hash());
}

#[test]
fn typed_command_segment_append_preserves_mutation_bytes_and_proven_counts() {
    let key = vec![0x31, 0x32];
    let value = vec![0x41, 0x42, 0x43];

    let mut ordinary = JournalMutationBuffer::default();
    ordinary
        .extend([
            JournalMutation::put(JournalTable::Commits, key.clone(), value.clone())
                .expect("ordinary commit put"),
        ])
        .expect("buffer ordinary put");

    let mut typed = JournalMutationBuffer::default();
    let raw_envelope_bytes = value.len();
    typed
        .push_command_segment(key, value, 2, raw_envelope_bytes)
        .expect("buffer typed segment put");

    assert_eq!(typed.bytes, ordinary.bytes);
    assert_eq!(typed.mutation_count, ordinary.mutation_count);
    assert_eq!(typed.logical_command_put_count, 2);
    assert_eq!(typed.command_audit_count, 4);
}

#[test]
fn typed_command_segment_carries_exact_raw_equivalent_frame_charge() {
    let key = vec![0x31, 0x32];
    let value = vec![0x41, 0x42, 0x43];
    let selected = value.len();
    let raw = selected + 101;
    let mut buffer = JournalMutationBuffer::default();
    buffer
        .push_command_segment(key, value, 2, raw)
        .expect("buffer compact segment");
    let frame = JournalFrame::encode_buffered_command(
        database_id(4),
        None,
        Some(sequence(2)),
        None,
        AdministrationSequence::new(4),
        2,
        [0x22; HASH_BYTES],
        buffer,
        None,
    )
    .expect("encode compact frame");
    assert_eq!(frame.selected_command_segment_bytes(), selected);
    assert_eq!(frame.raw_command_segment_bytes(), raw);
    assert_eq!(
        frame.raw_equivalent_frame_bytes(),
        frame.as_bytes().len() + raw - selected
    );
}

// req: REC-001, REC-006, REC-007
#[test]
fn historical_locator_frame_tags_remain_byte_exact_across_supported_versions() {
    // These are frozen historical tags, not a new writer configuration.
    // Build independently of the retired variants so this test also
    // compiles against the decoder that accidentally removed them.
    for version in [
        FRAME_VERSION_V2,
        FRAME_VERSION_V3,
        FRAME_VERSION_V4,
        FRAME_VERSION_V5,
    ] {
        for historical_tag in [18_u8, 19, 20] {
            let encoded = sample_frame().encode_as(version).unwrap();
            let mut bytes = encoded.as_bytes().to_vec();
            let header = if version == FRAME_VERSION_V2 {
                FRAME_HEADER_BYTES_V2
            } else {
                FRAME_HEADER_BYTES
            };
            bytes[header] = historical_tag;
            let footer = bytes.len() - FRAME_FOOTER_BYTES;
            let hash = digest(&bytes[..footer]);
            bytes[footer + 16..].copy_from_slice(&hash);
            let (frame, actual_hash) = JournalFrame::decode(&bytes)
                .expect("already acknowledged locator-bearing frames remain supported");
            assert_eq!(frame.mutations()[0].table() as u8, historical_tag);
            assert_eq!(actual_hash, hash);
            assert_eq!(frame.encode().unwrap().as_bytes(), bytes);
            let mutations = frame
                .mutations()
                .iter()
                .map(JournalMutation::composite)
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert_eq!(mutations.len(), frame.mutations().len());
            assert_eq!(mutations[0].key(), frame.mutations()[0].key());
            assert_eq!(mutations[0].value(), frame.mutations()[0].value());
            // Unknown tags and corruption retain their existing refusals.
            bytes[header] = 0xff;
            let hash = digest(&bytes[..footer]);
            bytes[footer + 16..].copy_from_slice(&hash);
            assert_eq!(
                JournalFrame::decode(&bytes),
                Err(JournalCodecError::UnknownTable)
            );
        }
    }
}

#[test]
fn frame_rejects_torn_tail_unknown_table_and_sequence_mismatch() {
    let frame = sample_frame();
    let encoded = frame.encode().expect("encode");
    assert_eq!(
        JournalFrame::decode(&encoded.as_bytes()[..encoded.as_bytes().len() - 1]),
        Err(JournalCodecError::Truncated)
    );

    let mut unknown = encoded.as_bytes().to_vec();
    unknown[FRAME_HEADER_BYTES] = 0xff;
    let footer = unknown.len() - FRAME_FOOTER_BYTES;
    let hash = digest(&unknown[..footer]);
    unknown[footer + 16..].copy_from_slice(&hash);
    assert_eq!(
        JournalFrame::decode(&unknown),
        Err(JournalCodecError::UnknownTable)
    );

    assert_eq!(
        JournalFrame::new(
            database_id(3),
            sequence(8),
            sequence(10),
            2,
            [0; 32],
            vec![
                JournalMutation::delete_matching(JournalTable::Entities, vec![1], &[9],)
                    .expect("delete")
            ],
        ),
        Err(JournalCodecError::InvalidValue)
    );
}

#[test]
fn journal_bounds_keep_one_frame_and_unpublished_prefix_independent() {
    assert_eq!(MAX_JOURNAL_TRANSITIONS, 256);
    assert_eq!(MAX_JOURNAL_FRAME_BYTES, 16 * 1024 * 1024);
    assert_eq!(MAX_JOURNAL_SUFFIX_TRANSITIONS, 65_536);
    assert_eq!(MAX_JOURNAL_SUFFIX_BYTES, 256 * 1024 * 1024);
    assert_eq!(LEGACY_PRODUCTION_EXTENT_DATA_BYTES, 320 * 1024 * 1024);
    assert_eq!(PRODUCTION_EXTENT_DATA_BYTES, 128 * 1024 * 1024);
    assert_eq!(LEGACY_EXTENT_DATA_BYTES, 40 * 1024 * 1024);
    assert_eq!(EXTENT_DATA_BYTES, LEGACY_EXTENT_DATA_BYTES, "test builds");
    let maximum_physical_frame =
        extent_frame_bytes(MAX_JOURNAL_FRAME_BYTES).expect("maximum frame fits extent");
    assert!(maximum_physical_frame > MAX_JOURNAL_FRAME_BYTES);
    assert!(maximum_physical_frame < LEGACY_EXTENT_DATA_BYTES);
    // ADR-0435 Decision 3 & 4: the 128 MiB extent holds the 64 MiB checkpoint
    // start threshold plus one maximum padded frame without forcing an early
    // rotation.
    assert!(64 * 1024 * 1024 + maximum_physical_frame <= PRODUCTION_EXTENT_DATA_BYTES);
}

#[test]
fn lane_groups_ready_frames_behind_fewer_durable_flushes() {
    let path = TestPath::new("grouped");
    let database_id = database_id(9);
    let header = JournalFileHeader::new(database_id, None, [0; 32]);
    let lane = JournalLane::open(&path.0, &header).expect("open lane");
    let mut receipts = Vec::new();
    let mut previous_hash = [0; 32];
    for ordinal in 1..=100_u64 {
        let frame = JournalFrame::new(
            database_id,
            sequence(ordinal),
            sequence(ordinal),
            1,
            previous_hash,
            vec![
                JournalMutation::put(
                    JournalTable::Commits,
                    ordinal.to_be_bytes().to_vec(),
                    vec![0x55; 512],
                )
                .expect("mutation"),
            ],
        )
        .expect("frame")
        .encode()
        .expect("encode frame");
        previous_hash = frame.frame_hash();
        receipts.push(lane.submit(frame).expect("submit frame"));
    }
    for (index, receipt) in receipts.into_iter().enumerate() {
        assert_eq!(
            receipt.wait().expect("durable frame").covered_sequence,
            Some(sequence(u64::try_from(index + 1).expect("bounded index")))
        );
    }
    assert!(lane.durable_flushes() < 100);
}

#[test]
fn cloned_receipts_observe_one_idempotent_durability_result() {
    let path = TestPath::new("shared-receipt");
    let database_id = database_id(10);
    let header = JournalFileHeader::new(database_id, None, [0; 32]);
    let lane = JournalLane::open(&path.0, &header).expect("open lane");
    let frame = JournalFrame::new(
        database_id,
        sequence(1),
        sequence(1),
        1,
        [0; 32],
        vec![JournalMutation::put(JournalTable::Commits, vec![1], vec![2]).expect("put")],
    )
    .expect("frame")
    .encode()
    .expect("encode");
    let first = lane.submit(frame).expect("submit");
    let second = first.clone();

    let expected = first.wait().expect("first receipt");
    assert_eq!(second.wait(), Ok(expected));
    assert_eq!(first.try_wait(), Ok(Some(expected)));
}

#[test]
fn lane_rejects_a_cross_database_existing_header() {
    let path = TestPath::new("cross-database");
    let first = JournalFileHeader::new(database_id(1), None, [0; 32]);
    drop(JournalLane::open(&path.0, &first).expect("open first lane"));
    let second = JournalFileHeader::new(database_id(2), None, [0; 32]);
    assert!(matches!(
        JournalLane::open(&path.0, &second),
        Err(JournalIoError::Corrupt)
    ));
}

#[test]
fn extent_header_recycle_advances_generation_without_zeroing_stale_frames() {
    let path = TestPath::new("extent-recycle");
    let database_id = database_id(21);
    let header = JournalFileHeader::new(database_id, None, [0; 32]);
    initialize_or_validate_file(&path.0, &header).expect("initialize extent");
    let frame = JournalFrame::new(
        database_id,
        sequence(1),
        sequence(1),
        1,
        [0; 32],
        vec![JournalMutation::put(JournalTable::Commits, vec![1], vec![2]).expect("put")],
    )
    .expect("frame")
    .encode()
    .expect("encode");
    write_physical_frame(&path.0, &frame, false);
    let before = inspect_extent(&path.0).expect("inspect first generation");
    assert_eq!(before.header.generation, 1);
    assert!(before.next_position > EXTENT_DATA_OFFSET);

    reset_journal(&path.0, &header).expect("recycle extent");
    let after = inspect_extent(&path.0).expect("inspect recycled generation");
    assert_eq!(after.header.generation, 2);
    assert_eq!(after.header.slot, 1);
    assert_eq!(after.next_position, EXTENT_DATA_OFFSET);
    let (_, tail) = scan_journal(&path.0, database_id, |_| Ok(()))
        .expect("scan recycled extent")
        .expect("extent exists");
    assert_eq!(tail.transition_count, 0);
    assert!(!tail.incomplete_tail);
}

#[test]
fn recreated_spare_generation_stays_ahead_of_recovered_active_extent() {
    let active = TestPath::new("active-generation-predecessor");
    let spare = TestPath::new("recreated-spare-generation");
    let header = JournalFileHeader::new(database_id(44), None, [0; HASH_BYTES]);
    initialize_or_validate_file(&active.0, &header).expect("initialize active extent");
    for _ in 0..32 {
        reset_journal(&active.0, &header).expect("advance active generation");
    }
    let active_generation = inspect_extent(&active.0)
        .expect("inspect active generation")
        .header
        .generation;

    reset_journal_after_with_media(&RealJournalMedia, &spare.0, &header, &active.0)
        .expect("recreate spare after active generation");
    let first_spare_generation = inspect_extent(&spare.0)
        .expect("inspect recreated spare")
        .header
        .generation;
    assert!(first_spare_generation > active_generation);

    reset_journal_after_with_media(&RealJournalMedia, &spare.0, &header, &active.0)
        .expect("prepare existing spare again");
    let second_spare_generation = inspect_extent(&spare.0)
        .expect("inspect advanced spare")
        .header
        .generation;
    assert!(second_spare_generation > first_spare_generation);
}

#[test]
fn shorter_recycled_suffix_writes_a_zero_tail_over_stale_frame_interior() {
    let path = TestPath::new("shorter-recycled-suffix");
    let database_id = database_id(24);
    let header = JournalFileHeader::new(database_id, None, [0; 32]);
    initialize_or_validate_file(&path.0, &header).expect("initialize extent");
    let stale = JournalFrame::new(
        database_id,
        sequence(1),
        sequence(1),
        1,
        [0; 32],
        vec![
            JournalMutation::put(JournalTable::Commits, vec![1], vec![7; 12_000])
                .expect("stale put"),
        ],
    )
    .expect("stale frame")
    .encode()
    .expect("encode stale");
    write_physical_frame(&path.0, &stale, false);
    reset_journal(&path.0, &header).expect("recycle extent");

    let current = JournalFrame::new(
        database_id,
        sequence(1),
        sequence(1),
        1,
        [0; 32],
        vec![JournalMutation::put(JournalTable::Commits, vec![2], vec![8]).expect("put")],
    )
    .expect("current frame")
    .encode()
    .expect("encode current");
    {
        let lane = JournalLane::open(&path.0, &header).expect("open recycled lane");
        lane.submit(current)
            .expect("submit current")
            .wait()
            .expect("fence current");
    }

    let mut visited = 0;
    let (_, tail) = scan_journal(&path.0, database_id, |_| {
        visited += 1;
        Ok(())
    })
    .expect("scan current suffix")
    .expect("extent exists");
    assert_eq!(visited, 1);
    assert_eq!(tail.transition_count, 1);
    assert!(!tail.incomplete_tail);
}

#[test]
fn current_generation_overwrite_cannot_join_stale_residue() {
    let path = TestPath::new("stale-residue");
    let database_id = database_id(22);
    let header = JournalFileHeader::new(database_id, None, [0; 32]);
    initialize_or_validate_file(&path.0, &header).expect("initialize extent");
    let stale = JournalFrame::new(
        database_id,
        sequence(1),
        sequence(1),
        1,
        [0; 32],
        vec![
            JournalMutation::put(JournalTable::Commits, vec![1], vec![7; 12_000])
                .expect("stale put"),
        ],
    )
    .expect("stale frame")
    .encode()
    .expect("encode stale");
    write_physical_frame(&path.0, &stale, false);
    reset_journal(&path.0, &header).expect("recycle extent");

    let current = JournalFrame::new(
        database_id,
        sequence(1),
        sequence(1),
        1,
        [0; 32],
        vec![JournalMutation::put(JournalTable::Commits, vec![2], vec![8]).expect("put")],
    )
    .expect("current frame")
    .encode()
    .expect("encode current");
    write_physical_frame(&path.0, &current, true);

    let mut visited = 0;
    let (_, tail) = scan_journal(&path.0, database_id, |_| {
        visited += 1;
        Ok(())
    })
    .expect("scan torn current frame")
    .expect("extent exists");
    assert_eq!(visited, 0);
    assert_eq!(tail.transition_count, 0);
    assert!(tail.incomplete_tail);
}

// req: REC-005
#[test]
fn a_capacity_change_retires_an_extent_that_retains_frames_instead_of_replacing_it() {
    let database_path = TestPath::new("capacity-retained");
    let database_id = database_id(32);
    let (first, second) = sealing_extent(&database_path.0, database_id);
    let active = journal_path(&database_path.0);
    let sealing = sealing_journal_path(&database_path.0);
    std::fs::rename(&sealing, &active).expect("back to the active name");
    let (_, tail) = scan_journal(&active, database_id, |_| Ok(()))
        .expect("scan")
        .expect("extent exists");
    let anchored = JournalFileHeader::with_frontiers(
        database_id,
        tail.last_sequence,
        tail.last_administration_sequence,
        tail.last_hash,
    );
    advance_journal_anchor_with_media(&RealJournalMedia, &active, &anchored)
        .expect("materialized frames stay behind the anchor");
    let generation = inspect_extent(&active).expect("active").header.generation;

    normalize_active_capacity_to(
        &RealJournalMedia,
        &database_path.0,
        database_id,
        PRODUCTION_EXTENT_DATA_BYTES,
    )
    .expect("retire the retained extent");
    let retired = inspect_extent(&sealing).expect("retired extent");
    assert_eq!(retired.header.generation, generation);
    let successor = inspect_extent(&active).expect("successor");
    assert_eq!(successor.header.generation, generation + 1);
    assert_eq!(successor.header.logical, anchored, "the chain continues");
    assert_eq!(successor.next_position, EXTENT_DATA_OFFSET);

    // History stubs naming the retired frames still resolve, before and
    // after the retired extent is sealed.
    let placement =
        frame_placement_after(frame_physical_bytes(&first), &second).expect("placement");
    for _ in 0..2 {
        let frame = read_retained_frame_with_media(
            &RealJournalMedia,
            &database_path.0,
            database_id,
            placement,
            generation,
        )
        .expect("retained frame");
        assert_eq!(frame.covered_sequence(), Some(sequence(2)));
        seal_extent_with_media(&RealJournalMedia, &database_path.0, database_id).expect("seal");
    }
    assert!(sealed_journal_path(&database_path.0, generation).exists());
}

// req: REC-005
#[test]
fn a_renewed_extent_rises_above_every_retained_generation_and_keeps_its_anchor() {
    let database_path = TestPath::new("renew-above");
    let database_id = database_id(35);
    let _ = sealing_extent(&database_path.0, database_id);
    let active = journal_path(&database_path.0);
    std::fs::rename(sealing_journal_path(&database_path.0), &active).expect("activate");
    let (_, tail) = scan_journal(&active, database_id, |_| Ok(()))
        .expect("scan")
        .expect("extent exists");
    let anchored = JournalFileHeader::with_frontiers(
        database_id,
        tail.last_sequence,
        tail.last_administration_sequence,
        tail.last_hash,
    );
    advance_journal_anchor_with_media(&RealJournalMedia, &active, &anchored).expect("anchor");
    let before = inspect_extent(&active).expect("before");

    renew_extent_above_with_media(&RealJournalMedia, &active, 0).expect("already above");
    assert_eq!(inspect_extent(&active).expect("unchanged"), before);

    let floor = before.header.generation + 5;
    renew_extent_above_with_media(&RealJournalMedia, &active, floor).expect("renew");
    let renewed = inspect_extent(&active).expect("renewed");
    assert_eq!(renewed.header.generation, floor + 1);
    assert_eq!(renewed.header.logical, anchored, "the chain continues");
    assert_eq!(
        renewed.next_position, EXTENT_DATA_OFFSET,
        "no retained prefix"
    );
    assert_eq!(
        extent_generation_with_media(&RealJournalMedia, &active).expect("generation"),
        Some(floor + 1)
    );
}

// req: REC-005
#[test]
fn a_missing_active_extent_is_recreated_after_the_extent_waiting_to_seal() {
    let database_path = TestPath::new("missing-active");
    let database_id = database_id(33);
    let _ = sealing_extent(&database_path.0, database_id);
    let sealing = sealing_journal_path(&database_path.0);
    let predecessor = inspect_extent(&sealing).expect("sealing extent");
    let active = journal_path(&database_path.0);
    assert!(!active.exists());

    recreate_missing_active_with_media(&RealJournalMedia, &database_path.0)
        .expect("recreate the active extent");
    let recreated = inspect_extent(&active).expect("recreated");
    assert_eq!(
        recreated.header.generation,
        predecessor.header.generation + 1,
        "never a generation a retained extent can hold"
    );
    assert_eq!(recreated.header.logical, predecessor.header.logical);
    recreate_missing_active_with_media(&RealJournalMedia, &database_path.0)
        .expect("an existing active extent is left alone");
    assert_eq!(inspect_extent(&active).expect("unchanged"), recreated);
}

// req: REC-005
#[test]
fn a_legacy_capacity_extent_is_replaced_at_the_configured_capacity_only_when_empty() {
    let path = TestPath::new("capacity-empty");
    let database_id = database_id(31);
    let header = JournalFileHeader::new(database_id, Some(sequence(9)), [0x31; 32]);
    initialize_or_validate_file(&path.0, &header).expect("initialize legacy extent");
    assert_eq!(
        inspect_extent(&path.0).expect("legacy").header.data_bytes,
        LEGACY_EXTENT_DATA_BYTES
    );

    assert!(
        normalize_extent_capacity_to(&RealJournalMedia, &path.0, PRODUCTION_EXTENT_DATA_BYTES)
            .expect("replace empty legacy extent")
    );
    let replaced = inspect_extent(&path.0).expect("replaced extent");
    assert_eq!(replaced.header.data_bytes, PRODUCTION_EXTENT_DATA_BYTES);
    assert_eq!(replaced.header.generation, 2);
    assert_eq!(
        replaced.header.logical, header,
        "the checkpoint anchor carries over"
    );
    assert_eq!(replaced.next_position, EXTENT_DATA_OFFSET);
    assert_eq!(
        usize::try_from(std::fs::metadata(&path.0).expect("metadata").len())
            .expect("bounded file length"),
        extent_file_bytes(PRODUCTION_EXTENT_DATA_BYTES)
    );
    assert!(
        !normalize_extent_capacity_to(&RealJournalMedia, &path.0, PRODUCTION_EXTENT_DATA_BYTES)
            .expect("already configured"),
        "an extent at the configured capacity is left alone"
    );

    let nonempty = TestPath::new("capacity-nonempty");
    let header = JournalFileHeader::new(database_id, None, [0; 32]);
    initialize_or_validate_file(&nonempty.0, &header).expect("initialize legacy extent");
    let frame = JournalFrame::new(
        database_id,
        sequence(1),
        sequence(1),
        1,
        [0; 32],
        vec![JournalMutation::put(JournalTable::Commits, vec![1], vec![7]).expect("put")],
    )
    .expect("frame")
    .encode()
    .expect("encode");
    write_physical_frame(&nonempty.0, &frame, false);
    assert_eq!(
        normalize_extent_capacity_to(&RealJournalMedia, &nonempty.0, PRODUCTION_EXTENT_DATA_BYTES),
        Err(JournalIoError::Corrupt),
        "a suffix that recovery has not re-anchored is never dropped"
    );
    assert_eq!(
        inspect_extent(&nonempty.0)
            .expect("unchanged")
            .header
            .data_bytes,
        LEGACY_EXTENT_DATA_BYTES
    );
}

// req: REC-005
#[test]
fn an_extent_header_with_an_unknown_capacity_is_refused() {
    let path = TestPath::new("capacity-unknown");
    let header = JournalFileHeader::new(database_id(32), None, [0; 32]);
    let state = initialize_or_validate_file(&path.0, &header).expect("initialize extent");
    let mut bytes = state.header.encode();
    bytes[96..104].copy_from_slice(&(48_u64 * 1024 * 1024).to_be_bytes());
    let checksum = digest(&bytes[..EXTENT_HEADER_CHECKSUM_OFFSET]);
    bytes[EXTENT_HEADER_CHECKSUM_OFFSET..].copy_from_slice(&checksum);
    assert_eq!(
        ExtentHeader::decode(&bytes, 0),
        Err(JournalCodecError::UnknownVersion)
    );
}

fn sample_changelog_binding() -> FrameChangelogBinding {
    FrameChangelogBinding {
        history_incarnation: 7,
        predecessor: riffdb_storage_api::ChangelogTransactionSequence::new(41),
        sequence: riffdb_storage_api::ChangelogTransactionSequence::new(42).expect("nonzero"),
        prior_history_hash: [0x5a; HASH_BYTES],
        catalog_digest: [0xc3; HASH_BYTES],
    }
}

// req: REC-005
#[test]
fn a_version_3_frame_round_trips_its_changelog_binding_and_version_2_carries_none() {
    let binding = sample_changelog_binding();
    let frame = sample_frame().with_changelog(Some(binding));
    let encoded = frame.encode().expect("encode v3");
    assert_eq!(
        read_u16(encoded.as_bytes(), 8).expect("version"),
        FORMAT_VERSION
    );
    let (decoded, hash) = JournalFrame::decode(encoded.as_bytes()).expect("decode v3");
    assert_eq!(hash, encoded.frame_hash());
    assert_eq!(decoded.changelog(), Some(&binding));
    assert_eq!(decoded, frame);

    let unbound = sample_frame();
    let (decoded, _) = JournalFrame::decode(unbound.encode().expect("encode").as_bytes())
        .expect("decode unbound v3");
    assert_eq!(decoded.changelog(), None);
    let legacy = unbound.encode_version_2().expect("encode v2");
    assert_eq!(
        legacy.as_bytes().len() + FRAME_BINDING_BYTES,
        unbound.encode().expect("encode").as_bytes().len()
    );
    let (decoded, _) = JournalFrame::decode(legacy.as_bytes()).expect("decode v2");
    assert_eq!(decoded.changelog(), None);
    assert_eq!(
        decoded,
        JournalFrame {
            format_version: FRAME_VERSION_V2,
            ..unbound
        }
    );
}

fn hex_bytes(text: &str) -> Vec<u8> {
    let text = text.trim();
    (0..text.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&text[index..index + 2], 16).expect("hex fixture"))
        .collect()
}

fn lower_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

// req: STO-030, STO-032, REC-005
#[test]
fn retention_frame_version_preserves_frozen_prior_readers() {
    assert_eq!(
        FRAME_VERSION_V4, 4,
        "the frozen pruning format remains distinct"
    );
    for fixture in [
        include_str!("../../../../fixtures/compatibility/journal-frame-v2.hex"),
        include_str!("../../../../fixtures/compatibility/journal-frame-v3.hex"),
    ] {
        let bytes = hex_bytes(fixture);
        let (decoded, hash) =
            JournalFrame::decode(&bytes).expect("frozen prior frame remains readable");
        let round_trip = decoded.encode().expect("preserve original version");
        assert_eq!(round_trip.as_bytes(), bytes);
        assert_eq!(round_trip.frame_hash(), hash);
    }
}

// req: REC-005
#[test]
fn journal_frame_encodings_match_their_compatibility_fixtures() {
    let v2 = include_str!("../../../../fixtures/compatibility/journal-frame-v2.hex");
    let v3 = include_str!("../../../../fixtures/compatibility/journal-frame-v3.hex");
    let unbound = sample_frame();
    let bound = sample_frame().with_changelog(Some(sample_changelog_binding()));
    let encoded_v2 = unbound.encode_version_2().expect("encode v2");
    let encoded_v3 = bound.encode_as(FRAME_VERSION_V3).expect("encode v3");
    if std::env::var_os("RIFFDB_REGENERATE_JOURNAL_FRAME_FIXTURES").is_some() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/compatibility");
        std::fs::write(
            root.join("journal-frame-v2.hex"),
            lower_hex(encoded_v2.as_bytes()) + "\n",
        )
        .expect("write v2 fixture");
        std::fs::write(
            root.join("journal-frame-v3.hex"),
            lower_hex(encoded_v3.as_bytes()) + "\n",
        )
        .expect("write v3 fixture");
        return;
    }
    assert_eq!(lower_hex(encoded_v2.as_bytes()), v2.trim());
    assert_eq!(lower_hex(encoded_v3.as_bytes()), v3.trim());
    assert_eq!(
        JournalFrame::decode(&hex_bytes(v2)).expect("decode v2").0,
        JournalFrame {
            format_version: FRAME_VERSION_V2,
            ..unbound
        }
    );
    let (decoded, _) = JournalFrame::decode(&hex_bytes(v3)).expect("decode v3");
    assert_eq!(
        decoded,
        JournalFrame {
            format_version: FRAME_VERSION_V3,
            ..bound
        }
    );
    assert_eq!(decoded.changelog(), Some(&sample_changelog_binding()));
}

fn sample_extent_header(version: u16) -> [u8; EXTENT_HEADER_SLOT_BYTES] {
    let logical = JournalFileHeader::new(database_id(33), Some(sequence(9)), [0x33; 32]);
    let header = ExtentHeader::initial(logical.clone());
    if version == EXTENT_HEADER_VERSION_V3 {
        let mut bytes = header.encode();
        bytes[8..10].copy_from_slice(&EXTENT_HEADER_VERSION_V3.to_be_bytes());
        bytes[104..120].fill(0);
        let checksum = digest(&bytes[..EXTENT_HEADER_CHECKSUM_OFFSET]);
        bytes[EXTENT_HEADER_CHECKSUM_OFFSET..].copy_from_slice(&checksum);
        return bytes;
    }
    header
        .anchored(logical, EXTENT_DATA_OFFSET + 3 * EXTENT_FRAME_ALIGNMENT)
        .expect("anchored header")
        .encode()
}

// req: STO-032, REC-001
#[test]
fn a_sealed_footer_at_the_maximum_entry_count_fits_its_compiled_bounds() {
    // Every frame of a full Standard extent starts below the rotation
    // threshold, one per 4 KiB alignment unit at most.
    let standard =
        (PRODUCTION_EXTENT_DATA_BYTES - MAX_JOURNAL_FRAME_BYTES).div_ceil(EXTENT_FRAME_ALIGNMENT);
    assert!(standard <= MAX_SEALED_FOOTER_ENTRIES);
    let compact = JournalExtentProfile::Compact
        .rotation_threshold_bytes(0)
        .unwrap();
    assert!(compact.div_ceil(EXTENT_FRAME_ALIGNMENT) <= MAX_SEALED_FOOTER_ENTRIES);
    // The largest footer passes the reader's preflight bound, and an
    // aligned footer one entry larger does not.
    let largest = align_up(
        SealedExtentFooter::encoded_len(MAX_SEALED_FOOTER_ENTRIES).unwrap(),
        EXTENT_FRAME_ALIGNMENT,
    )
    .unwrap();
    let anchor = EXTENT_FRAME_ALIGNMENT * MAX_SEALED_FOOTER_ENTRIES;
    assert_eq!(
        bounded_sealed_footer_bytes(anchor + largest, anchor).unwrap(),
        largest
    );
    let beyond = largest + 1;
    assert!(bounded_sealed_footer_bytes(anchor + beyond, anchor).is_err());
    let first = recovery_frame(database_id(40));
    let footer = SealedExtentFooter {
        generation: 7,
        origin: (None, None, [0; HASH_BYTES]),
        entries: vec![
            SealedFrameEntry::from_frame(
                &first,
                FramePlacement {
                    position: EXTENT_DATA_OFFSET,
                    padded_len: EXTENT_FRAME_ALIGNMENT,
                    frame_hash: [0x31; HASH_BYTES],
                },
            );
            MAX_SEALED_FOOTER_ENTRIES
        ],
    };
    let encoded = footer.encode().unwrap();
    assert_eq!(encoded.len(), largest);
    // The seal walk holds its index and the encoding at once: under
    // 32 MiB for the largest footer.
    let seal_memory =
        MAX_SEALED_FOOTER_ENTRIES * std::mem::size_of::<SealedFrameEntry>() + encoded.len();
    assert!(seal_memory < 32 * 1024 * 1024, "{seal_memory}");
}

// req: REC-005
#[test]
fn sealed_footer_encoding_matches_its_compatibility_fixture() {
    let fixture = include_str!("../../../../fixtures/compatibility/journal-sealed-footer-v1.hex");
    let first = recovery_frame(database_id(40)).with_changelog(Some(sample_changelog_binding()));
    let second = recovery_frame(database_id(40));
    let footer = SealedExtentFooter {
        generation: 7,
        origin: (None, None, [0; HASH_BYTES]),
        entries: vec![
            SealedFrameEntry::from_frame(
                &first,
                FramePlacement {
                    position: EXTENT_DATA_OFFSET,
                    padded_len: EXTENT_FRAME_ALIGNMENT,
                    frame_hash: [0x31; HASH_BYTES],
                },
            ),
            SealedFrameEntry::from_frame(
                &second,
                FramePlacement {
                    position: EXTENT_DATA_OFFSET + EXTENT_FRAME_ALIGNMENT,
                    padded_len: 2 * EXTENT_FRAME_ALIGNMENT,
                    frame_hash: [0x32; HASH_BYTES],
                },
            ),
        ],
    };
    let encoded = footer.encode().expect("encode footer");
    if std::env::var_os("RIFFDB_REGENERATE_JOURNAL_FRAME_FIXTURES").is_some() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/compatibility");
        std::fs::write(
            root.join("journal-sealed-footer-v1.hex"),
            lower_hex(&encoded) + "\n",
        )
        .expect("write sealed footer fixture");
        return;
    }
    assert_eq!(lower_hex(&encoded), fixture.trim());
    assert_eq!(
        SealedExtentFooter::decode(&hex_bytes(fixture)).expect("decode fixture"),
        footer
    );
}

// req: REC-005
#[test]
fn extent_header_encodings_match_their_compatibility_fixtures() {
    let v3 = include_str!("../../../../fixtures/compatibility/journal-extent-header-v3.hex");
    let v4 = include_str!("../../../../fixtures/compatibility/journal-extent-header-v4.hex");
    let encoded_v3 = sample_extent_header(EXTENT_HEADER_VERSION_V3);
    let encoded_v4 = sample_extent_header(EXTENT_FORMAT_VERSION);
    if std::env::var_os("RIFFDB_REGENERATE_JOURNAL_FRAME_FIXTURES").is_some() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/compatibility");
        std::fs::write(
            root.join("journal-extent-header-v3.hex"),
            lower_hex(&encoded_v3) + "\n",
        )
        .expect("write v3 header fixture");
        std::fs::write(
            root.join("journal-extent-header-v4.hex"),
            lower_hex(&encoded_v4) + "\n",
        )
        .expect("write v4 header fixture");
        return;
    }
    assert_eq!(lower_hex(&encoded_v3), v3.trim());
    assert_eq!(lower_hex(&encoded_v4), v4.trim());
    let legacy = ExtentHeader::decode(&hex_bytes(v3), 0).expect("decode v3 header");
    assert_eq!(
        (legacy.revision, legacy.anchor_position),
        (0, EXTENT_DATA_OFFSET)
    );
    let current = ExtentHeader::decode(&hex_bytes(v4), 1).expect("decode v4 header");
    assert_eq!(
        (current.revision, current.anchor_position),
        (1, EXTENT_DATA_OFFSET + 3 * EXTENT_FRAME_ALIGNMENT)
    );
    assert_eq!(current.generation, legacy.generation);
    assert_eq!(current.logical, legacy.logical);
}

// req: REC-005
#[test]
fn a_non_canonical_changelog_binding_block_is_refused() {
    let mut valid = FrameChangelogBinding::encode(Some(&sample_changelog_binding()));
    assert!(
        FrameChangelogBinding::decode(&valid)
            .expect("valid")
            .is_some()
    );
    let mutations: [fn(&mut [u8; FRAME_BINDING_BYTES]); 5] = [
        |bytes| bytes[0] = 2,
        |bytes| bytes[3] = 1,
        |bytes| bytes[24..32].copy_from_slice(&0_u64.to_be_bytes()),
        |bytes| bytes[24..32].copy_from_slice(&43_u64.to_be_bytes()),
        |bytes| bytes[8..16].copy_from_slice(&0_u64.to_be_bytes()),
    ];
    for mutate in mutations {
        let mut bytes = valid;
        mutate(&mut bytes);
        assert_eq!(
            FrameChangelogBinding::decode(&bytes),
            Err(JournalCodecError::InvalidValue)
        );
    }
    valid = [0; FRAME_BINDING_BYTES];
    valid[40] = 1;
    assert_eq!(
        FrameChangelogBinding::decode(&valid),
        Err(JournalCodecError::InvalidValue),
        "an absent binding is all zero"
    );
}

#[test]
fn torn_inactive_header_falls_back_to_the_complete_generation() {
    let path = TestPath::new("torn-recycle-header");
    let database_id = database_id(23);
    let header = JournalFileHeader::new(database_id, None, [0; 32]);
    let state = initialize_or_validate_file(&path.0, &header).expect("initialize extent");
    let successor = state
        .header
        .successor(header.clone())
        .expect("successor header")
        .encode();
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path.0)
        .expect("open extent");
    write_all_at(
        &mut file,
        &successor[..successor.len() / 2],
        EXTENT_HEADER_SLOT_BYTES,
    )
    .expect("write torn inactive header");
    file.sync_data().expect("sync torn header");
    let selected = inspect_extent(&path.0).expect("select complete header");
    assert_eq!(selected.header.generation, 1);
    assert_eq!(selected.header.slot, 0);
}

#[test]
fn legacy_journal_is_refused_empty_or_not_and_never_migrated() {
    let empty = TestPath::new("legacy-empty");
    let database_id = database_id(24);
    let header = JournalFileHeader::new(database_id, None, [0; 32]);
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&empty.0)
        .expect("create legacy empty journal");
    file.write_all(&header.encode())
        .expect("write legacy header");
    file.sync_data().expect("sync legacy header");
    drop(file);
    let before = std::fs::read(&empty.0).expect("read legacy empty journal");
    assert_eq!(
        initialize_or_validate_file(&empty.0, &header),
        Err(JournalIoError::LegacyFormat)
    );
    assert_eq!(
        std::fs::read(&empty.0).expect("reread legacy empty journal"),
        before,
        "an empty legacy journal must never be migrated"
    );

    let nonempty = TestPath::new("legacy-nonempty");
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&nonempty.0)
        .expect("create legacy nonempty journal");
    file.write_all(&header.encode())
        .expect("write legacy header");
    let frame = JournalFrame::new(
        database_id,
        sequence(1),
        sequence(1),
        1,
        [0; 32],
        vec![JournalMutation::put(JournalTable::Commits, vec![1], vec![2]).expect("put")],
    )
    .expect("legacy frame")
    .encode_version_2()
    .expect("encode legacy frame");
    file.write_all(frame.as_bytes())
        .expect("write legacy suffix");
    file.sync_data().expect("sync legacy suffix");
    drop(file);
    assert_eq!(
        initialize_or_validate_file(&nonempty.0, &header),
        Err(JournalIoError::LegacyFormat)
    );
}

#[test]
fn extent_preflight_maps_only_storage_exhaustion_to_capacity() {
    assert_eq!(
        classify_journal_write_error(&io::Error::from(io::ErrorKind::StorageFull)),
        JournalIoError::StorageExhausted
    );
    assert_eq!(
        classify_journal_write_error(&io::Error::from(io::ErrorKind::QuotaExceeded)),
        JournalIoError::StorageExhausted
    );
    assert_eq!(
        classify_journal_write_error(&io::Error::other("injected non-capacity failure")),
        JournalIoError::Io
    );
}

/// A frame append or sync that finds the device full may still have left
/// the frame on media: its receipt reads an unknown outcome caused by
/// exhausted storage, so the fence it sets refuses later writes for capacity.
// req: TXN-042
#[test]
fn a_full_device_at_a_frame_append_is_an_uncertain_capacity_failure() {
    let failure = classify_journal_write_error(&io::Error::from(io::ErrorKind::StorageFull));
    let error = crate::store::journal_receipt_error(failure);
    assert_eq!(
        error.kind(),
        riffdb_storage_api::StorageErrorKind::CommitStatusUnknown
    );
    assert_eq!(
        error.capacity_refusal(),
        Some(riffdb_storage_api::StorageCapacityRefusal::StorageExhausted)
    );
    let other = crate::store::journal_receipt_error(JournalIoError::Io);
    assert_eq!(
        other.kind(),
        riffdb_storage_api::StorageErrorKind::CommitStatusUnknown
    );
    assert_eq!(other.capacity_refusal(), None);
}

#[test]
fn incomplete_preallocation_is_rejected_before_lane_readiness() {
    let path = TestPath::new("short-extent");
    let database_id = database_id(25);
    let header = JournalFileHeader::new(database_id, None, [0; 32]);
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path.0)
        .expect("create short extent");
    file.write_all(&ExtentHeader::initial(header.clone()).encode())
        .expect("write extent header");
    file.set_len(u64::try_from(EXTENT_DATA_OFFSET).expect("bounded offset"))
        .expect("truncate extent");
    file.sync_data().expect("sync short extent");
    drop(file);
    assert!(matches!(
        JournalLane::open(&path.0, &header),
        Err(JournalIoError::Corrupt)
    ));
}

#[test]
fn scanner_visits_a_gap_free_chain_and_reports_the_exact_tail() {
    let path = TestPath::new("scan-complete");
    let database_id = database_id(10);
    let header = JournalFileHeader::new(database_id, None, [0; 32]);
    initialize_or_validate_file(&path.0, &header).expect("initialize journal");

    let first = JournalFrame::new(
        database_id,
        sequence(1),
        sequence(1),
        1,
        [0; 32],
        vec![
            JournalMutation::put(JournalTable::Commits, vec![1], vec![2]).expect("first mutation"),
        ],
    )
    .expect("first frame")
    .encode()
    .expect("encode first");
    let second = JournalFrame::new(
        database_id,
        sequence(2),
        sequence(2),
        1,
        first.frame_hash(),
        vec![
            JournalMutation::put(JournalTable::Commits, vec![3], vec![4]).expect("second mutation"),
        ],
    )
    .expect("second frame")
    .encode()
    .expect("encode second");
    write_physical_frame(&path.0, &first, false);
    write_physical_frame(&path.0, &second, false);

    let mut visited = Vec::new();
    let (actual_header, tail) = scan_journal(&path.0, database_id, |frame| {
        visited.push((frame.predecessor_sequence(), frame.covered_sequence()));
        Ok(())
    })
    .expect("scan")
    .expect("journal exists");
    assert_eq!(actual_header, header);
    assert_eq!(
        visited,
        vec![
            (None, Some(sequence(1))),
            (Some(sequence(1)), Some(sequence(2)))
        ]
    );
    assert_eq!(tail.last_sequence, Some(sequence(2)));
    assert_eq!(tail.last_hash, second.frame_hash());
    assert!(!tail.incomplete_tail);
}

#[test]
fn scanner_ignores_only_an_incomplete_terminal_frame() {
    let path = TestPath::new("scan-torn-tail");
    let database_id = database_id(11);
    let header = JournalFileHeader::new(database_id, None, [0; 32]);
    initialize_or_validate_file(&path.0, &header).expect("initialize journal");
    let first = JournalFrame::new(
        database_id,
        sequence(1),
        sequence(1),
        1,
        [0; 32],
        vec![
            JournalMutation::put(JournalTable::Commits, vec![1], vec![2]).expect("first mutation"),
        ],
    )
    .expect("first frame")
    .encode()
    .expect("encode first");
    let second = JournalFrame::new(
        database_id,
        sequence(2),
        sequence(2),
        1,
        first.frame_hash(),
        vec![
            JournalMutation::put(JournalTable::Commits, vec![3], vec![4]).expect("second mutation"),
        ],
    )
    .expect("second frame")
    .encode()
    .expect("encode second");
    write_physical_frame(&path.0, &first, false);
    write_physical_frame(&path.0, &second, true);

    let mut visited = 0;
    let (_, tail) = scan_journal(&path.0, database_id, |_| {
        visited += 1;
        Ok(())
    })
    .expect("scan")
    .expect("journal exists");
    assert_eq!(visited, 1);
    assert_eq!(tail.last_sequence, Some(sequence(1)));
    assert_eq!(tail.last_hash, first.frame_hash());
    assert!(tail.incomplete_tail);
}

#[test]
fn scanner_rejects_a_complete_reordered_frame() {
    let path = TestPath::new("scan-reordered");
    let database_id = database_id(12);
    let header = JournalFileHeader::new(database_id, None, [0; 32]);
    initialize_or_validate_file(&path.0, &header).expect("initialize journal");
    let frame = JournalFrame::new(
        database_id,
        sequence(2),
        sequence(2),
        1,
        [0; 32],
        vec![JournalMutation::put(JournalTable::Commits, vec![1], vec![2]).expect("mutation")],
    )
    .expect("frame")
    .encode()
    .expect("encode");
    write_physical_frame(&path.0, &frame, false);

    assert_eq!(
        scan_journal(&path.0, database_id, |_| Ok(())),
        Err(JournalIoError::Corrupt)
    );
}

// req: REC-001, REC-002, REC-005, REC-008
#[test]
fn offline_journal_verification_requires_exact_materialization_without_replay_or_reanchor() {
    let path = TestPath::new("offline-materialized-journal");
    let database = create_database(&path.0);
    let database_id = database_id(0x69);
    let frame = audited_recovery_frame(database_id);
    let encoded = frame.encode().unwrap();
    write_recovery_journal(&path.0, database_id, &encoded, None);
    let journal = journal_path(&path.0);
    let before = std::fs::read(&journal).unwrap();
    assert_eq!(
        verify_materialized_journal_with_media(&RealJournalMedia, &database, &journal, database_id,),
        Err(JournalIoError::Io)
    );
    assert_eq!(std::fs::read(&journal).unwrap(), before);
    assert_eq!(read_redb_frontier(&database).unwrap(), (None, None));
    replay_frames(&database, std::slice::from_ref(&frame), &[None]).unwrap();
    verify_materialized_journal_with_media(&RealJournalMedia, &database, &journal, database_id)
        .unwrap();
    assert_eq!(std::fs::read(&journal).unwrap(), before);
    assert_eq!(read_redb_frontier(&database).unwrap().0, Some(sequence(1)));
    let write = database.begin_write().unwrap();
    write
        .open_table(ENTITIES)
        .unwrap()
        .insert([0x10].as_slice(), [0x21].as_slice())
        .unwrap();
    write.commit().unwrap();
    assert_eq!(
        verify_materialized_journal_with_media(&RealJournalMedia, &database, &journal, database_id,),
        Err(JournalIoError::Corrupt)
    );
    assert_eq!(std::fs::read(&journal).unwrap(), before);
}

// req: REC-005
#[test]
fn recovery_replays_a_complete_suffix_and_anchors_after_it() {
    let database_path = TestPath::new("recovery-replay");
    let database = create_database(&database_path.0);
    let database_id = database_id(13);
    let frame = recovery_frame(database_id).encode().expect("encode frame");
    write_recovery_journal(&database_path.0, database_id, &frame, None);

    recover_journal(&database, &database_path.0, database_id).expect("recover journal");
    let transaction = database.begin_read().expect("begin read");
    let entities = transaction.open_table(ENTITIES).expect("open entities");
    assert_eq!(
        entities
            .get([0x10].as_slice())
            .expect("read entity")
            .map(|value| value.value().to_vec()),
        Some(vec![0x20])
    );
    let (_, tail) = scan_journal(&journal_path(&database_path.0), database_id, |_| Ok(()))
        .expect("scan anchored journal")
        .expect("journal exists");
    assert_eq!(tail.last_sequence, Some(sequence(1)));
    assert_eq!(tail.command_count, 0, "no suffix remains after the anchor");
    assert!(!tail.incomplete_tail);
    let anchored = inspect_extent(&journal_path(&database_path.0)).expect("anchored extent");
    assert_eq!(
        anchored.header.anchor_position,
        EXTENT_DATA_OFFSET + frame_physical_bytes(&frame),
        "the replayed frame is retained before the anchor"
    );
    assert_eq!(anchored.header.revision, 1);
    recover_journal(&database, &database_path.0, database_id).expect("recover again");
    assert_eq!(
        inspect_extent(&journal_path(&database_path.0)).expect("unchanged"),
        anchored,
        "an exact anchor is not rewritten"
    );
}

// req: REC-005
#[test]
fn frames_appended_after_an_anchor_are_retained_through_a_second_recovery() {
    let database_path = TestPath::new("recovery-anchor-twice");
    let database = create_database(&database_path.0);
    let database_id = database_id(16);
    let first = recovery_frame(database_id).encode().expect("encode first");
    write_recovery_journal(&database_path.0, database_id, &first, None);
    recover_journal(&database, &database_path.0, database_id).expect("first recovery");
    let path = journal_path(&database_path.0);
    let first_anchor = inspect_extent(&path).expect("first anchor").header;

    let second = JournalFrame::new(
        database_id,
        sequence(2),
        sequence(2),
        1,
        first.frame_hash(),
        vec![
            JournalMutation::put(
                JournalTable::Commits,
                crate::keys::encode_application_sequence_key(sequence(2)).to_vec(),
                crate::command_locators::fixture_commit_value_at(sequence(2)),
            )
            .expect("commit mutation"),
            JournalMutation::put(JournalTable::Entities, vec![0x11], vec![0x21])
                .expect("entity mutation"),
        ],
    )
    .expect("second frame")
    .encode()
    .expect("encode second");
    write_physical_frame(&path, &second, false);
    recover_journal(&database, &database_path.0, database_id).expect("second recovery");

    let anchored = inspect_extent(&path).expect("second anchor").header;
    assert_eq!(
        anchored.generation, first_anchor.generation,
        "no generation bump"
    );
    assert_eq!(anchored.revision, first_anchor.revision + 1);
    assert_eq!(
        anchored.anchor_position,
        first_anchor.anchor_position + frame_physical_bytes(&second),
        "both frames stay in the extent, before the anchor"
    );
    assert_eq!(anchored.logical.checkpoint_sequence(), Some(sequence(2)));
    let transaction = database.begin_read().expect("begin read");
    let entities = transaction.open_table(ENTITIES).expect("open entities");
    assert!(entities.get([0x11].as_slice()).expect("read").is_some());
}

// req: REC-005
#[test]
fn a_torn_anchored_header_falls_back_to_the_previous_revision() {
    let database_path = TestPath::new("torn-anchor-header");
    let database = create_database(&database_path.0);
    let database_id = database_id(17);
    let frame = recovery_frame(database_id).encode().expect("encode frame");
    write_recovery_journal(&database_path.0, database_id, &frame, None);
    let path = journal_path(&database_path.0);
    let before = inspect_extent(&path).expect("before").header;
    let anchored = before
        .anchored(
            JournalFileHeader::with_frontiers(
                database_id,
                Some(sequence(1)),
                None,
                frame.frame_hash(),
            ),
            EXTENT_DATA_OFFSET + frame_physical_bytes(&frame),
        )
        .expect("anchored")
        .encode();
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .expect("open extent");
    write_all_at(
        &mut file,
        &anchored[..anchored.len() / 2],
        EXTENT_HEADER_SLOT_BYTES,
    )
    .expect("write torn anchored header");
    file.sync_data().expect("sync");
    drop(file);
    assert_eq!(inspect_extent(&path).expect("fallback").header, before);
    recover_journal(&database, &database_path.0, database_id)
        .expect("recovery replays the frame the torn anchor would have covered");
    assert_eq!(
        inspect_extent(&path)
            .expect("anchored")
            .header
            .anchor_position,
        EXTENT_DATA_OFFSET + frame_physical_bytes(&frame)
    );
}

fn frame_physical_bytes(frame: &EncodedJournalFrame) -> usize {
    frame.physical_frame_bytes().expect("frame fits an extent")
}

#[test]
fn retention_witness_requires_the_recovered_empty_extent_and_no_scratch_name() {
    let database_path = TestPath::new("retention-rebase-witness");
    let database = create_database(&database_path.0);
    let database_id = database_id(27);
    let frame = recovery_frame(database_id).encode().expect("encode frame");
    write_recovery_journal(&database_path.0, database_id, &frame, None);

    assert!(matches!(
        verify_retention_journal_rebase_with_media(
            &RealJournalMedia,
            &database_path.0,
            database_id,
            Some(sequence(1)),
            None,
        ),
        Err(JournalIoError::Corrupt)
    ));

    recover_journal(&database, &database_path.0, database_id).expect("recover and rebase");
    let witness = verify_retention_journal_rebase_with_media(
        &RealJournalMedia,
        &database_path.0,
        database_id,
        Some(sequence(1)),
        None,
    )
    .expect("empty successor extent proves preparation");
    assert!(witness._selected_generation.is_some());

    let active = journal_path(&database_path.0);
    reset_journal_after_with_media(
        &RealJournalMedia,
        &spare_journal_path(&database_path.0),
        &JournalFileHeader::with_frontiers(
            database_id,
            Some(sequence(1)),
            None,
            witness._terminal_frame_hash,
        ),
        &active,
    )
    .expect("prepare scratch extent");
    assert!(matches!(
        verify_retention_journal_rebase_with_media(
            &RealJournalMedia,
            &database_path.0,
            database_id,
            Some(sequence(1)),
            None,
        ),
        Err(JournalIoError::Corrupt)
    ));
}

#[test]
fn recovery_accepts_checkpoint_before_reclamation_only_after_exact_tail_verification() {
    let database_path = TestPath::new("recovery-verify");
    let database = create_database(&database_path.0);
    let database_id = database_id(14);
    let frame = audited_recovery_frame(database_id);
    let encoded = frame.encode().expect("encode frame");
    write_recovery_journal(&database_path.0, database_id, &encoded, None);
    replay_frames(&database, std::slice::from_ref(&frame), &[None]).expect("simulate checkpoint");

    recover_journal(&database, &database_path.0, database_id).expect("verify checkpointed tail");

    let corrupt_path = TestPath::new("recovery-verify-corrupt");
    let corrupt_database = create_database(&corrupt_path.0);
    let mut transaction = corrupt_database
        .begin_write()
        .expect("begin corrupting write");
    transaction
        .set_durability(Durability::Immediate)
        .expect("set durability");
    for mutation in frame.mutations() {
        apply_mutation(&transaction, mutation).expect("apply original mutation");
    }
    transaction
        .open_table(ENTITIES)
        .expect("open entities")
        .insert([0x10].as_slice(), [0x21].as_slice())
        .expect("replace entity");
    transaction.commit().expect("commit replacement");
    write_recovery_journal(&corrupt_path.0, database_id, &encoded, None);
    assert_eq!(
        recover_journal(&corrupt_database, &corrupt_path.0, database_id),
        Err(JournalIoError::Corrupt)
    );
}

#[test]
fn recovery_reanchors_an_empty_extent_behind_the_redb_checkpoint() {
    let database_path = TestPath::new("recovery-empty-reanchor");
    let database = create_database(&database_path.0);
    let database_id = database_id(26);
    let frame = recovery_frame(database_id);
    replay_frames(&database, std::slice::from_ref(&frame), &[None])
        .expect("advance redb checkpoint");
    let path = journal_path(&database_path.0);
    initialize_or_validate_file(
        &path,
        &JournalFileHeader::new(database_id, None, [0; HASH_BYTES]),
    )
    .expect("create stale empty extent");

    recover_journal(&database, &database_path.0, database_id).expect("reanchor stale empty extent");
    let (header, tail) = scan_journal(&path, database_id, |_| Ok(()))
        .expect("scan reanchored extent")
        .expect("extent exists");
    assert_eq!(header.checkpoint_sequence(), Some(sequence(1)));
    assert_eq!(tail.last_sequence, Some(sequence(1)));
    assert_eq!(tail.transition_count, 0);
}

#[test]
fn recovery_discards_only_a_torn_terminal_tail() {
    let database_path = TestPath::new("recovery-torn");
    let database = create_database(&database_path.0);
    let database_id = database_id(15);
    let frame = recovery_frame(database_id).encode().expect("encode frame");
    let torn = recovery_frame(database_id)
        .encode()
        .expect("encode torn frame");
    write_recovery_journal(&database_path.0, database_id, &frame, Some(&torn));

    recover_journal(&database, &database_path.0, database_id).expect("recover complete prefix");
    let (_, tail) = scan_journal(&journal_path(&database_path.0), database_id, |_| Ok(()))
        .expect("scan anchored journal")
        .expect("journal exists");
    assert_eq!(tail.command_count, 0);
    assert!(
        !tail.incomplete_tail,
        "the torn frame is fenced before the anchor names it"
    );
    assert_eq!(
        inspect_extent(&journal_path(&database_path.0))
            .expect("anchored extent")
            .header
            .anchor_position,
        EXTENT_DATA_OFFSET + frame_physical_bytes(&frame)
    );
}

#[test]
fn sealed_extent_verified_sha_cache_invalidates_on_digest_change_and_bounds_capacity() {
    let sha1 = riffdb_storage_api::BackupIntegrityChecksumV1::new(vec![0x11; 32]).expect("sha1");
    let sha2 = riffdb_storage_api::BackupIntegrityChecksumV1::new(vec![0x22; 32]).expect("sha2");
    let mut cache: BoundedSealedFooterCache<SealedExtentShaCacheKey> =
        BoundedSealedFooterCache::new();
    let footer = SealedExtentFooter {
        generation: 7,
        origin: (None, None, [0; 32]),
        entries: Vec::new(),
    };
    let db = database_id(42);
    let key1 = (sha1.clone(), db, 7, 4096, 512 * 1024);
    cache.insert(key1.clone(), footer.clone());
    assert_eq!(cache.get(&key1), Some(footer.clone()));

    // Any content mutation alters the verified SHA-256 digest and misses.
    assert_eq!(cache.get(&(sha2.clone(), db, 7, 4096, 512 * 1024)), None);

    // Capacity stays bounded at 64 entries with FIFO eviction.
    for generation in 0..80_u64 {
        cache.insert(
            (sha2.clone(), db, generation, 4096, 512 * 1024),
            footer.clone(),
        );
    }
    assert_eq!(cache.entries.len(), 64);
    assert_eq!(cache.get(&(sha2.clone(), db, 0, 4096, 512 * 1024)), None);
    assert_eq!(cache.get(&(sha2, db, 79, 4096, 512 * 1024)), Some(footer));
}

#[test]
fn sealed_extent_verified_sha_cache_bounds_its_total_frame_entries() {
    // The budget is the frame entries 64 footers of 32,768 held; larger
    // footers evict by entries, not only by count.
    assert_eq!(
        BoundedSealedFooterCache::<u64>::FRAME_ENTRY_BUDGET,
        64 * 32_768
    );
    let footer = |entries: usize| SealedExtentFooter {
        generation: 7,
        origin: (None, None, [0; 32]),
        entries: vec![
            SealedFrameEntry::from_frame(
                &recovery_frame(database_id(43)),
                FramePlacement {
                    position: EXTENT_DATA_OFFSET,
                    padded_len: EXTENT_FRAME_ALIGNMENT,
                    frame_hash: [0x31; HASH_BYTES],
                },
            );
            entries
        ],
    };
    let mut cache = BoundedSealedFooterCache::<u64>::with_frame_entry_budget(100);
    for key in 0..10_u64 {
        cache.insert(key, footer(30));
        assert!(cache.frame_entries <= 100);
        assert_eq!(
            cache.frame_entries,
            cache
                .entries
                .iter()
                .map(|(_, f)| f.entries.len())
                .sum::<usize>()
        );
    }
    // Three 30-entry footers fit a 100-entry budget; the oldest went.
    assert_eq!(cache.entries.len(), 3);
    assert_eq!(cache.get(&6), None);
    assert!(cache.get(&9).is_some());
    // Re-inserting a key replaces its entries rather than adding them.
    cache.insert(9, footer(10));
    assert_eq!(cache.frame_entries, 70);
    // A footer larger than the whole budget is never cached.
    cache.insert(11, footer(101));
    assert_eq!(cache.get(&11), None);
    assert_eq!(cache.frame_entries, 70);
}

/// ADR-0039 Amendment 2 decisions 2 and 3: the recovery window admits a
/// command at the 4 MiB cap beside the epoch base at one mutation, and the
/// ledger accumulates each reserved bound over what the epoch already holds.
// req: TXN-041
#[test]
fn the_frame_ledger_admits_the_cap_and_accumulates_reservations() {
    let mutations = COMMAND_EPOCH_BASE_MUTATIONS + 1;
    let payload = riffdb_storage_api::MAX_COMMAND_WRITE_BYTES + COMMAND_EPOCH_BASE_PAYLOAD_BYTES;
    assert!(recovery_memory::admit_native_layout(mutations, payload).is_ok());
    assert!(command_frame_admits(
        mutations,
        payload,
        MAX_JOURNAL_FRAME_BYTES
    ));

    let ledger = CommandFrameLedger::open(MAX_JOURNAL_FRAME_BYTES, 7, 900).expect("ledger");
    assert_eq!(
        ledger.reserved_mutations(),
        COMMAND_EPOCH_BASE_MUTATIONS + 7
    );
    assert_eq!(
        ledger.reserved_payload(),
        COMMAND_EPOCH_BASE_PAYLOAD_BYTES + 900
    );
    assert!(ledger.covers(
        COMMAND_EPOCH_BASE_MUTATIONS + 7,
        COMMAND_EPOCH_BASE_PAYLOAD_BYTES + 900
    ));
    assert!(!ledger.covers(COMMAND_EPOCH_BASE_MUTATIONS + 8, 0));
    assert!(!ledger.covers(0, COMMAND_EPOCH_BASE_PAYLOAD_BYTES + 901));
}
