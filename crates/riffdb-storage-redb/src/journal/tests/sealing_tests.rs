//! Sealing an installed or full extent, its footer and crash resumption,
//! and physical recovery admission of retained frames.
use super::*;

/// A two-frame extent at the sealing name, as an installed checkpoint
/// leaves it, plus the two encoded frames.
pub(super) fn sealing_extent(
    database_path: &Path,
    database_id: DatabaseId,
) -> (EncodedJournalFrame, EncodedJournalFrame) {
    let first = recovery_frame(database_id)
        .with_changelog(Some(sample_changelog_binding()))
        .encode()
        .expect("encode first");
    write_recovery_journal(database_path, database_id, &first, None);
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
                vec![0x42],
            )
            .expect("commit mutation"),
        ],
    )
    .expect("second frame")
    .encode()
    .expect("encode second");
    write_physical_frame(&journal_path(database_path), &second, false);
    std::fs::rename(
        journal_path(database_path),
        sealing_journal_path(database_path),
    )
    .expect("move to the sealing name");
    (first, second)
}

// req: REC-005
#[test]
fn a_sealed_extent_can_exceed_the_online_retention_step_bound() {
    let database_path = TestPath::new("seal-retention-bound");
    let database_id = database_id(37);
    let first = recovery_frame(database_id).encode().expect("first frame");
    write_recovery_journal(&database_path.0, database_id, &first, None);
    let mut previous_hash = first.frame_hash();
    let count = crate::retention::ONLINE_RETENTION_STEP_SEQUENCES + 1;
    for ordinal in 2..=count {
        let frame = JournalFrame::new(
            database_id,
            sequence(ordinal),
            sequence(ordinal),
            1,
            previous_hash,
            vec![
                JournalMutation::put(
                    JournalTable::Commits,
                    crate::keys::encode_application_sequence_key(sequence(ordinal)).to_vec(),
                    vec![0x42],
                )
                .expect("commit mutation"),
            ],
        )
        .expect("bounded frame")
        .encode()
        .expect("encoded frame");
        write_physical_frame(&journal_path(&database_path.0), &frame, false);
        previous_hash = frame.frame_hash();
    }
    std::fs::rename(
        journal_path(&database_path.0),
        sealing_journal_path(&database_path.0),
    )
    .expect("installed checkpoint extent");
    let sealed = seal_extent_with_media(&RealJournalMedia, &database_path.0, database_id)
        .expect("legal extent seals")
        .expect("sealed extent");
    let footer = read_sealed_extent_with_media(&RealJournalMedia, &sealed, database_id)
        .expect("every frame and footer validates");
    assert_eq!(footer.entries.len(), usize::try_from(count).expect("count"));
    assert_eq!(footer.entries[0].predecessor_sequence, None);
    assert_eq!(
        footer.entries.last().unwrap().covered_sequence,
        Some(sequence(count))
    );
    assert!(count > crate::retention::ONLINE_RETENTION_STEP_SEQUENCES);
}

// req: STO-032
#[test]
fn recycled_extent_preserves_allocated_frames_but_fences_every_stale_byte() {
    let database_path = TestPath::new("reuse-sealed-extent");
    let database_id = database_id(38);
    let (first, second) = sealing_extent(&database_path.0, database_id);
    let sealed = seal_extent_with_media(&RealJournalMedia, &database_path.0, database_id)
        .unwrap()
        .unwrap();
    let prior = read_sealed_extent_with_media(&RealJournalMedia, &sealed, database_id).unwrap();
    let old = std::fs::read(&sealed).unwrap();
    let index = read_sealed_index_with_media(&RealJournalMedia, &sealed, database_id).unwrap();
    assert_eq!(index, prior);
    std::fs::rename(&sealed, recycled_journal_path(&database_path.0)).unwrap();
    let header = JournalFileHeader::new(database_id, Some(sequence(2)), second.frame_hash());
    assert!(
        prepare_spare_extent_with_media(
            &RealJournalMedia,
            &database_path.0,
            &header,
            &std::sync::Mutex::new(())
        )
        .unwrap()
    );
    let spare = spare_journal_path(&database_path.0);
    let state = inspect_extent(&spare).unwrap();
    assert!(state.header.generation > prior.generation);
    assert_eq!(state.header.anchor_position, EXTENT_DATA_OFFSET);
    let (_, tail) = scan_journal(&spare, database_id, |_| panic!("stale frame replayed"))
        .unwrap()
        .unwrap();
    assert_eq!(tail.transition_count, 0);
    assert!(!tail.incomplete_tail);
    let reused = std::fs::read(&spare).unwrap();
    let first_end = EXTENT_DATA_OFFSET + first.physical_frame_bytes().unwrap();
    assert_eq!(
        &reused[EXTENT_DATA_OFFSET..first_end],
        &old[EXTENT_DATA_OFFSET..first_end]
    );
    assert_eq!(reused.len(), extent_file_bytes(EXTENT_DATA_BYTES));
    assert!(!recycled_journal_path(&database_path.0).exists());
    assert!(!preparing_spare_journal_path(&database_path.0).exists());
}

// req: REC-005
#[test]
fn sealing_writes_a_footer_indexing_every_retained_frame_and_trims_the_extent() {
    let database_path = TestPath::new("seal-extent");
    let database_id = database_id(18);
    let (first, second) = sealing_extent(&database_path.0, database_id);
    let generation = inspect_extent(&sealing_journal_path(&database_path.0))
        .expect("sealing extent")
        .header
        .generation;

    let sealed = seal_extent_with_media(&RealJournalMedia, &database_path.0, database_id)
        .expect("seal")
        .expect("an extent was waiting");
    assert_eq!(sealed, sealed_journal_path(&database_path.0, generation));
    assert!(!sealing_journal_path(&database_path.0).exists());
    let footer =
        read_sealed_extent_with_media(&RealJournalMedia, &sealed, database_id).expect("read");
    assert_eq!(footer.generation, generation);
    assert_eq!(footer.entries.len(), 2);
    assert_eq!(footer.entries[0].placement.position, EXTENT_DATA_OFFSET);
    assert_eq!(footer.entries[0].placement.frame_hash, first.frame_hash());
    assert_eq!(
        footer.entries[0].changelog,
        Some(sample_changelog_binding())
    );
    assert_eq!(footer.entries[1].placement.frame_hash, second.frame_hash());
    assert_eq!(footer.entries[1].covered_sequence, Some(sequence(2)));
    assert_eq!(footer.origin, (None, None, [0; HASH_BYTES]));
    let tail = EXTENT_DATA_OFFSET + frame_physical_bytes(&first) + frame_physical_bytes(&second);
    assert_eq!(
        usize::try_from(std::fs::metadata(&sealed).expect("metadata").len()).expect("len"),
        tail + footer.encode().expect("encode footer").len(),
        "the sealed extent keeps only its frames and footer"
    );
    assert_eq!(
        seal_extent_with_media(&RealJournalMedia, &database_path.0, database_id)
            .expect("nothing waiting"),
        None
    );
}

// req: REC-005
#[test]
fn sealing_resumes_from_every_crash_point_to_the_same_sealed_extent() {
    let reference = TestPath::new("seal-reference");
    let database_id = database_id(19);
    sealing_extent(&reference.0, database_id);
    let generation = inspect_extent(&sealing_journal_path(&reference.0))
        .expect("sealing extent")
        .header
        .generation;
    let expected = std::fs::read(
        seal_extent_with_media(&RealJournalMedia, &reference.0, database_id)
            .expect("seal")
            .expect("sealed"),
    )
    .expect("read sealed");

    for stop_after in ["anchor", "footer", "trim"] {
        let database_path = TestPath::new(&format!("seal-resume-{stop_after}"));
        sealing_extent(&database_path.0, database_id);
        let path = sealing_journal_path(&database_path.0);
        // Replay the seal's first steps by hand, then stop as a crash would.
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .expect("open");
        let state = inspect_extent_with_media(&RealJournalMedia, &path);
        assert!(state.is_ok());
        let reference_sealed = sealed_journal_path(&reference.0, generation);
        let footer =
            read_sealed_extent_with_media(&RealJournalMedia, &reference_sealed, database_id)
                .expect("reference footer");
        let tail = footer
            .entries
            .last()
            .map(|entry| entry.placement.position + entry.placement.padded_len);
        let tail = tail.expect("frames");
        let mut header = [0_u8; EXTENT_HEADER_SLOT_BYTES];
        let reference_file = std::fs::read(&reference_sealed).expect("reference bytes");
        let anchored_slot = (0..EXTENT_HEADER_SLOT_COUNT)
            .map(|slot| {
                ExtentHeader::decode(
                    &reference_file
                        [slot * EXTENT_HEADER_SLOT_BYTES..(slot + 1) * EXTENT_HEADER_SLOT_BYTES],
                    u16::try_from(slot).expect("slot"),
                )
            })
            .filter_map(Result::ok)
            .max_by_key(|header| header.revision)
            .expect("anchored header");
        header.copy_from_slice(&anchored_slot.encode());
        write_all_at(
            &mut file,
            &header,
            usize::from(anchored_slot.slot) * EXTENT_HEADER_SLOT_BYTES,
        )
        .expect("anchor");
        if stop_after != "anchor" {
            write_all_at(&mut file, &footer.encode().expect("footer"), tail).expect("footer");
        }
        if stop_after == "trim" {
            file.set_len(u64::try_from(reference_file.len()).expect("len"))
                .expect("trim");
        }
        file.sync_all().expect("sync");
        drop(file);
        let sealed = seal_extent_with_media(&RealJournalMedia, &database_path.0, database_id)
            .expect("resume seal")
            .expect("sealed");
        assert_eq!(
            std::fs::read(&sealed).expect("read"),
            expected,
            "resuming after the {stop_after} step reaches the same sealed extent"
        );
    }
}

// req: REC-005
#[test]
fn a_proven_frame_decodes_only_under_the_hash_it_was_recorded_with() {
    let encoded = recovery_frame(database_id(34)).encode().expect("encode");
    let (full, hash) = JournalFrame::decode(encoded.as_bytes()).expect("full decode");
    assert_eq!(
        JournalFrame::decode_proven(encoded.as_bytes(), &hash).expect("proven decode"),
        full
    );
    let mut other = hash;
    other[0] ^= 1;
    assert_eq!(
        JournalFrame::decode_proven(encoded.as_bytes(), &other),
        Err(JournalCodecError::Checksum),
        "a frame is never accepted under another frame's hash"
    );
}

// req: REC-001, REC-005, REC-006
#[test]
fn physical_recovery_admission_hashes_the_same_logical_bytes_once() {
    let frame = recovery_frame(database_id(34)).with_changelog(Some(sample_changelog_binding()));
    let encoded = frame.encode().unwrap();
    let physical = EncodedExtentFrame::encode(1, EXTENT_DATA_OFFSET, &encoded).unwrap();
    LOGICAL_FRAME_HASH_PASSES.with(|passes| passes.set(0));
    let (decoded, hash) = decode_physical_frame(
        &physical.bytes,
        1,
        EXTENT_DATA_OFFSET,
        encoded.physical_payload_len(),
        None,
        true,
    )
    .unwrap()
    .unwrap();
    assert_eq!(decoded, frame);
    assert_eq!(hash, encoded.frame_hash());
    assert_eq!(
        LOGICAL_FRAME_HASH_PASSES.with(|passes| passes.get()),
        1,
        "admission and complete decoding share one checked immutable logical buffer"
    );
}

// req: REC-001, REC-005, REC-006
#[test]
fn physical_recovery_admission_preserves_complete_semantic_count_validation() {
    let frame = recovery_frame(database_id(35)).with_changelog(Some(sample_changelog_binding()));
    let mut encoded = frame.encode().unwrap();
    // A correct checksum does not prove the claimed command count: replace
    // its only commit mutation by a different, correctly framed namespace.
    std::sync::Arc::make_mut(&mut encoded.bytes)[FRAME_HEADER_BYTES] = JournalTable::Entities as u8;
    let footer = encoded.bytes.len() - FRAME_FOOTER_BYTES;
    let hash = digest(&encoded.bytes[..footer]);
    std::sync::Arc::make_mut(&mut encoded.bytes)[footer + 16..footer + 16 + HASH_BYTES]
        .copy_from_slice(&hash);
    encoded.frame_hash = hash;
    assert!(matches!(
        JournalFrame::decode(encoded.as_bytes()),
        Err(JournalCodecError::InvalidValue)
    ));
    let physical = EncodedExtentFrame::encode(1, EXTENT_DATA_OFFSET, &encoded).unwrap();
    assert!(matches!(
        decode_physical_frame(
            &physical.bytes,
            1,
            EXTENT_DATA_OFFSET,
            encoded.as_bytes().len(),
            None,
            true,
        ),
        Err(JournalIoError::Corrupt)
    ));
}

// req: REC-001, REC-005, REC-006
#[test]
fn physical_recovery_admission_cannot_be_rebound_to_another_buffer() {
    let frame = recovery_frame(database_id(36)).with_changelog(Some(sample_changelog_binding()));
    let encoded = frame.encode().unwrap();
    let admitted =
        recovery_memory::admit_physical_recovery(encoded.as_bytes(), &encoded.frame_hash())
            .unwrap()
            .unwrap();
    let other = encoded.as_bytes().to_vec();
    assert_eq!(JournalFrame::decode(&other).unwrap().0, frame);
    assert!(matches!(
        JournalFrame::decode_with(&other, None, Some(admitted), true),
        Err(JournalCodecError::InvalidValue)
    ));
    let mut damaged = other;
    damaged[FRAME_HEADER_BYTES + MUTATION_HEADER_BYTES] ^= 1;
    assert!(matches!(
        recovery_memory::admit_physical_recovery(&damaged, &encoded.frame_hash()),
        Err(JournalIoError::Corrupt)
    ));
}

// req: REC-005
#[test]
fn a_sealed_footer_round_trips_an_origin_that_continues_an_earlier_extent() {
    // Every extent after the first continues a real frame hash, whose
    // final bytes must not be mistaken for the reserved field after it.
    let footer = SealedExtentFooter {
        generation: 7,
        origin: (Some(sequence(9)), None, [0xa5; HASH_BYTES]),
        entries: Vec::new(),
    };
    let encoded = footer.encode().expect("encode");
    assert_eq!(
        SealedExtentFooter::decode(&encoded).expect("decode"),
        footer
    );

    let mut reserved = encoded.clone();
    reserved[72] = 1;
    let body_len = SEALED_FOOTER_HEADER_BYTES;
    let checksum = digest(&reserved[..body_len]);
    reserved[body_len..body_len + HASH_BYTES].copy_from_slice(&checksum);
    assert_eq!(
        SealedExtentFooter::decode(&reserved),
        Err(JournalIoError::Corrupt),
        "a nonzero reserved byte is refused even under a valid checksum"
    );
}

/// Writes `first` and a second frame starting at `second_first` that
/// continues its hash chain, and moves the extent to the sealing name.
fn sealing_extent_with_second_at(database_path: &Path, database_id: DatabaseId, second_first: u64) {
    let first = recovery_frame(database_id).encode().expect("encode first");
    write_recovery_journal(database_path, database_id, &first, None);
    let second_sequence = sequence(second_first);
    let second = JournalFrame::new(
        database_id,
        second_sequence,
        second_sequence,
        1,
        first.frame_hash(),
        vec![
            JournalMutation::put(
                JournalTable::Commits,
                crate::keys::encode_application_sequence_key(second_sequence).to_vec(),
                vec![0x42],
            )
            .expect("commit mutation"),
        ],
    )
    .expect("second frame")
    .encode()
    .expect("encode second");
    write_physical_frame(&journal_path(database_path), &second, false);
    std::fs::rename(
        journal_path(database_path),
        sealing_journal_path(database_path),
    )
    .expect("move to the sealing name");
}

// req: REC-005
#[test]
fn sealing_crosses_a_direct_commit_between_frames_but_never_a_backward_step() {
    // Commit 2 was direct: frame two continues the hash chain at commit 3.
    let database_path = TestPath::new("seal-gap");
    let database_id = database_id(36);
    sealing_extent_with_second_at(&database_path.0, database_id, 3);
    let sealed = seal_extent_with_media(&RealJournalMedia, &database_path.0, database_id)
        .expect("a forward gap seals")
        .expect("an extent was waiting");
    let footer =
        read_sealed_extent_with_media(&RealJournalMedia, &sealed, database_id).expect("read");
    assert_eq!(footer.entries.len(), 2);
    assert_eq!(footer.entries[1].predecessor_sequence, Some(sequence(2)));

    // A frame that steps back behind its predecessor is never history.
    let backward = TestPath::new("seal-backward");
    sealing_extent_with_second_at(&backward.0, database_id, 1);
    assert_eq!(
        seal_extent_with_media(&RealJournalMedia, &backward.0, database_id),
        Err(JournalIoError::Corrupt)
    );
}

// req: REC-005
#[test]
fn sealing_never_overwrites_an_existing_sealed_extent() {
    let database_path = TestPath::new("seal-collision");
    let database_id = database_id(20);
    sealing_extent(&database_path.0, database_id);
    let generation = inspect_extent(&sealing_journal_path(&database_path.0))
        .expect("sealing extent")
        .header
        .generation;
    std::fs::write(
        sealed_journal_path(&database_path.0, generation),
        b"occupied",
    )
    .expect("occupy the sealed name");
    assert_eq!(
        seal_extent_with_media(&RealJournalMedia, &database_path.0, database_id),
        Err(JournalIoError::Corrupt)
    );
    assert_eq!(
        std::fs::read(sealed_journal_path(&database_path.0, generation)).expect("read"),
        b"occupied"
    );
}

/// A chained one-mutation frame whose padded extent footprint is exactly
/// `padded` bytes (a multiple of the 4 KiB alignment, at most one maximum
/// padded frame).
fn frame_with_padded_len(
    database_id: DatabaseId,
    ordinal: u64,
    previous_hash: [u8; HASH_BYTES],
    padded: usize,
) -> EncodedJournalFrame {
    let build = |value_len: usize| {
        let mut state = 0x9e37_79b9_7f4a_7c15_u64 ^ ordinal.wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let value: Vec<u8> = (0..value_len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state & 0xff) as u8
            })
            .collect();
        JournalFrame::new(
            database_id,
            sequence(ordinal),
            sequence(ordinal),
            1,
            previous_hash,
            vec![
                JournalMutation::put(
                    JournalTable::Commits,
                    crate::keys::encode_application_sequence_key(sequence(ordinal)).to_vec(),
                    value,
                )
                .expect("commit mutation"),
            ],
        )
        .expect("bounded frame")
        .encode()
        .expect("encoded frame")
    };
    let overhead = build(1).as_bytes().len() - 1;
    let target = (padded - EXTENT_FRAME_HEADER_BYTES - EXTENT_FRAME_FOOTER_BYTES)
        .min(MAX_JOURNAL_FRAME_BYTES);
    let frame = build(target - overhead);
    assert_eq!(frame_physical_bytes(&frame), padded, "exact padded frame");
    frame
}

// req: STO-032, REC-005
#[test]
fn a_full_extent_of_small_frames_then_a_maximum_frame_seals_and_reads_back() {
    // The review's scenario (ADR-0417 Amendment 1): many small frames, then
    // fillers to one page below the fullness threshold, then one maximum
    // frame, each admitted only while the extent is not full. Every footer
    // entry costs 192 bytes, so a threshold that reserved only one maximum
    // frame let the seal outgrow the extent file and every reader refused it.
    let database_path = TestPath::new("seal-footer-reserve");
    let database_id = database_id(41);
    let profile = JournalExtentProfile::Standard;
    let maximum = extent_frame_bytes(profile.max_frame_bytes()).expect("maximum frame");
    let first = recovery_frame(database_id).encode().expect("first frame");
    write_recovery_journal(&database_path.0, database_id, &first, None);
    let active = journal_path(&database_path.0);
    let mut used = frame_physical_bytes(&first);
    let mut frames = 1_usize;
    let mut previous = first.frame_hash();
    let mut ordinal = 2_u64;
    let mut admit = |padded: usize, used: &mut usize, frames: &mut usize| {
        assert!(
            !profile.extent_is_full(*used, *frames),
            "frame {ordinal} is admitted only below fullness"
        );
        let frame = frame_with_padded_len(database_id, ordinal, previous, padded);
        write_physical_frame(&active, &frame, false);
        *used += frame_physical_bytes(&frame);
        *frames += 1;
        previous = frame.frame_hash();
        ordinal += 1;
    };
    while frames < 64 {
        admit(EXTENT_FRAME_ALIGNMENT, &mut used, &mut frames);
    }
    loop {
        // One page below the threshold the extent has once this filler is in.
        let target = profile
            .rotation_threshold_bytes(frames + 1)
            .expect("threshold")
            - EXTENT_FRAME_ALIGNMENT;
        if used >= target {
            break;
        }
        admit((target - used).min(maximum), &mut used, &mut frames);
    }
    admit(maximum, &mut used, &mut frames);
    assert!(
        profile.extent_is_full(used, frames),
        "the maximum frame fills it"
    );
    std::fs::rename(&active, sealing_journal_path(&database_path.0))
        .expect("installed checkpoint extent");
    let sealed = seal_extent_with_media(&RealJournalMedia, &database_path.0, database_id)
        .expect("a full extent seals")
        .expect("sealed extent");
    let length =
        usize::try_from(std::fs::metadata(&sealed).expect("metadata").len()).expect("length");
    assert!(
        length <= extent_file_bytes(profile.extent_data_bytes()),
        "sealed length {length} within the extent file"
    );
    let footer = read_sealed_extent_with_media(&RealJournalMedia, &sealed, database_id)
        .expect("every frame and the footer read back");
    assert_eq!(footer.entries.len(), frames);
    assert_eq!(
        footer.entries.last().expect("last").placement.padded_len,
        maximum
    );
    assert_eq!(
        read_sealed_index_with_media(&RealJournalMedia, &sealed, database_id)
            .expect("the index reads back"),
        footer
    );
}

// req: STO-032, REC-005
#[test]
fn a_seal_past_the_extent_file_refuses_and_never_renames() {
    // Written below the fullness rule: frames to one page below capacity, so
    // a footer of more than one page cannot fit. The seal refuses typed,
    // writes nothing and keeps the sealing name (ADR-0417 Amendment 1 item 3).
    let database_path = TestPath::new("seal-past-file");
    let database_id = database_id(42);
    let maximum = extent_frame_bytes(MAX_JOURNAL_FRAME_BYTES).expect("maximum frame");
    let first = recovery_frame(database_id).encode().expect("first frame");
    write_recovery_journal(&database_path.0, database_id, &first, None);
    let active = journal_path(&database_path.0);
    let mut used = frame_physical_bytes(&first);
    let mut previous = first.frame_hash();
    let mut ordinal = 2_u64;
    let target = EXTENT_DATA_BYTES - EXTENT_FRAME_ALIGNMENT;
    while used < target {
        let padded = if ordinal <= 64 {
            EXTENT_FRAME_ALIGNMENT
        } else {
            (target - used).min(maximum)
        };
        let frame = frame_with_padded_len(database_id, ordinal, previous, padded);
        write_physical_frame(&active, &frame, false);
        used += frame_physical_bytes(&frame);
        previous = frame.frame_hash();
        ordinal += 1;
    }
    let sealing = sealing_journal_path(&database_path.0);
    std::fs::rename(&active, &sealing).expect("sealing name");
    let before = std::fs::read(&sealing).expect("bytes before");
    for _ in 0..2 {
        assert_eq!(
            seal_extent_with_media(&RealJournalMedia, &database_path.0, database_id),
            Err(JournalIoError::Capacity)
        );
        assert_eq!(std::fs::read(&sealing).expect("bytes after"), before);
    }
    let generation = inspect_extent(&sealing)
        .expect("still an extent")
        .header
        .generation;
    assert!(!sealed_journal_path(&database_path.0, generation).exists());
}
