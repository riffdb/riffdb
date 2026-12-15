//! Extent preparation never queues more than one bounded chunk of unsynced
//! zero-fill ahead of the live journal's next `fdatasync`.
// req: STO-032, REC-001
use super::*;
use crate::media::{JournalMediaDirectory, JournalMediaFile, MediaFile, MediaFileMetadata};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::sync::Mutex;

#[derive(Debug, Default)]
struct WriteSyncCensus {
    unsynced: usize,
    max_unsynced: usize,
    data_syncs: usize,
    positional_writes: Vec<(usize, usize)>,
}

impl WriteSyncCensus {
    fn wrote(&mut self, bytes: usize) {
        self.unsynced += bytes;
        self.max_unsynced = self.max_unsynced.max(self.unsynced);
    }

    fn wrote_at(&mut self, offset: usize, bytes: usize) {
        self.wrote(bytes);
        self.positional_writes.push((offset, bytes));
    }
}

/// A real file whose writes and syncs are counted per media instance.
#[derive(Debug)]
struct CountedFile {
    file: File,
    census: Arc<Mutex<WriteSyncCensus>>,
}

impl JournalMediaFile for CountedFile {
    fn len(&mut self) -> io::Result<u64> {
        self.file.metadata().map(|metadata| metadata.len())
    }
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        Read::read(&mut self.file, out)
    }
    fn read_exact(&mut self, out: &mut [u8]) -> io::Result<()> {
        Read::read_exact(&mut self.file, out)
    }
    fn write_all(&mut self, data: &[u8]) -> io::Result<()> {
        std::io::Write::write_all(&mut self.file, data)?;
        self.census.lock().unwrap().wrote(data.len());
        Ok(())
    }
    fn write_all_at(&mut self, data: &[u8], offset: usize) -> io::Result<()> {
        write_all_at(&mut self.file, data, offset)?;
        self.census.lock().unwrap().wrote_at(offset, data.len());
        Ok(())
    }
    fn read_exact_at(&mut self, out: &mut [u8], offset: usize) -> io::Result<()> {
        read_exact_at(&mut self.file, out, offset)
    }
    fn sync_data(&mut self) -> io::Result<()> {
        self.file.sync_data()?;
        let mut census = self.census.lock().unwrap();
        census.unsynced = 0;
        census.data_syncs += 1;
        Ok(())
    }
    fn sync_all(&mut self) -> io::Result<()> {
        self.file.sync_all()?;
        self.census.lock().unwrap().unsynced = 0;
        Ok(())
    }
    fn set_len(&mut self, len: u64) -> io::Result<()> {
        self.file.set_len(len)
    }
}

/// Real filesystem media whose writable handles are [`CountedFile`]s.
#[derive(Debug, Default)]
struct CountingMedia {
    census: Arc<Mutex<WriteSyncCensus>>,
}

impl CountingMedia {
    fn counted(&self, file: io::Result<MediaFile>) -> io::Result<MediaFile> {
        match file? {
            MediaFile::Fs(file) => Ok(MediaFile::Port(Box::new(CountedFile {
                file,
                census: Arc::clone(&self.census),
            }))),
            port @ MediaFile::Port(_) => Ok(port),
        }
    }

    fn census(&self) -> (usize, usize) {
        let census = self.census.lock().unwrap();
        (census.max_unsynced, census.data_syncs)
    }
}

impl JournalMedia for CountingMedia {
    fn open_directory(&self, path: &Path) -> io::Result<Box<dyn JournalMediaDirectory>> {
        RealJournalMedia.open_directory(path)
    }
    fn try_exists(&self, path: &Path) -> io::Result<bool> {
        RealJournalMedia.try_exists(path)
    }
    fn metadata(&self, path: &Path) -> io::Result<MediaFileMetadata> {
        RealJournalMedia.metadata(path)
    }
    fn open_read(&self, path: &Path) -> io::Result<MediaFile> {
        RealJournalMedia.open_read(path)
    }
    fn open_read_write(&self, path: &Path) -> io::Result<MediaFile> {
        self.counted(RealJournalMedia.open_read_write(path))
    }
    fn create_new_read_write(&self, path: &Path) -> io::Result<MediaFile> {
        self.counted(RealJournalMedia.create_new_read_write(path))
    }
    fn create_new_write_only(&self, path: &Path) -> io::Result<MediaFile> {
        self.counted(RealJournalMedia.create_new_write_only(path))
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        RealJournalMedia.rename(from, to)
    }
    fn remove_file(&self, path: &Path) -> io::Result<()> {
        RealJournalMedia.remove_file(path)
    }
    fn sync_parent_data(&self, path: &Path) -> io::Result<()> {
        RealJournalMedia.sync_parent_data(path)
    }
    fn sync_parent_all(&self, path: &Path) -> io::Result<()> {
        RealJournalMedia.sync_parent_all(path)
    }
}

/// Independent ceiling on unsynced zero-fill ahead of the journal: one 2 MiB
/// chunk plus the write that completes it. Deliberately not derived from the
/// implementation constant, so raising that constant fails these tests.
const MAX_UNSYNCED_ZERO_FILL: usize = 3 * 1024 * 1024;

/// Bytes `[from, to)` of `path` are all zero, read in bounded pieces.
fn assert_zero_range(path: &Path, from: usize, to: usize) {
    let mut file = File::open(path).unwrap();
    file.seek(SeekFrom::Start(u64::try_from(from).unwrap()))
        .unwrap();
    let mut buffer = vec![0_u8; 1024 * 1024];
    let mut remaining = to - from;
    while remaining != 0 {
        let count = remaining.min(buffer.len());
        file.read_exact(&mut buffer[..count]).unwrap();
        assert!(buffer[..count].iter().all(|byte| *byte == 0));
        remaining -= count;
    }
}

#[test]
fn fresh_spare_zero_fill_syncs_each_bounded_chunk_and_stays_an_empty_extent() {
    let database_path = TestPath::new("zero-fill-fresh-spare");
    let database_id = database_id(61);
    let media = CountingMedia::default();
    let header = JournalFileHeader::new(database_id, None, [0; HASH_BYTES]);
    assert!(
        prepare_spare_extent_with_media(&media, &database_path.0, &header, &Mutex::new(()))
            .unwrap()
    );
    let (max_unsynced, data_syncs) = media.census();
    assert!(
        max_unsynced <= MAX_UNSYNCED_ZERO_FILL,
        "{max_unsynced} unsynced bytes queued ahead of the journal"
    );
    assert!(data_syncs >= extent_file_bytes(EXTENT_DATA_BYTES) / MAX_UNSYNCED_ZERO_FILL);

    let spare = spare_journal_path(&database_path.0);
    assert_eq!(
        std::fs::metadata(&spare).unwrap().len(),
        u64::try_from(extent_file_bytes(EXTENT_DATA_BYTES)).unwrap()
    );
    let state = inspect_extent(&spare).unwrap();
    assert_eq!(state.header.anchor_position, EXTENT_DATA_OFFSET);
    let (_, tail) = scan_journal(&spare, database_id, |_| panic!("fresh spare has a frame"))
        .unwrap()
        .unwrap();
    assert_eq!(tail.transition_count, 0);
    assert!(!tail.incomplete_tail);
    assert_zero_range(
        &spare,
        EXTENT_DATA_OFFSET,
        extent_file_bytes(EXTENT_DATA_BYTES),
    );
    assert!(!preparing_spare_journal_path(&database_path.0).exists());
}

#[test]
fn recycled_spare_zero_fill_syncs_each_bounded_chunk_and_keeps_allocated_frames() {
    let database_path = TestPath::new("zero-fill-recycled-spare");
    let database_id = database_id(62);
    let (first, second) = sealing_extent(&database_path.0, database_id);
    let sealed = seal_extent_with_media(&RealJournalMedia, &database_path.0, database_id)
        .unwrap()
        .unwrap();
    let old = std::fs::read(&sealed).unwrap();
    let trimmed = old.len();
    std::fs::rename(&sealed, recycled_journal_path(&database_path.0)).unwrap();

    let media = CountingMedia::default();
    let header = JournalFileHeader::new(database_id, Some(sequence(2)), second.frame_hash());
    assert!(
        prepare_spare_extent_with_media(&media, &database_path.0, &header, &Mutex::new(()))
            .unwrap()
    );
    let (max_unsynced, data_syncs) = media.census();
    assert!(
        max_unsynced <= MAX_UNSYNCED_ZERO_FILL,
        "{max_unsynced} unsynced bytes queued ahead of the journal"
    );
    assert!(
        data_syncs >= (extent_file_bytes(EXTENT_DATA_BYTES) - trimmed) / MAX_UNSYNCED_ZERO_FILL
    );

    let spare = spare_journal_path(&database_path.0);
    let reused = std::fs::read(&spare).unwrap();
    assert_eq!(reused.len(), extent_file_bytes(EXTENT_DATA_BYTES));
    let first_end = EXTENT_DATA_OFFSET + first.physical_frame_bytes().unwrap();
    assert_eq!(
        &reused[EXTENT_DATA_OFFSET..first_end],
        &old[EXTENT_DATA_OFFSET..first_end]
    );
    assert!(reused[trimmed..].iter().all(|byte| *byte == 0));
    let (_, tail) = scan_journal(&spare, database_id, |_| panic!("stale frame replayed"))
        .unwrap()
        .unwrap();
    assert_eq!(tail.transition_count, 0);
    assert!(!tail.incomplete_tail);
}

/// Counting media with a deterministic preparation clock and a recorded,
/// non-sleeping pause, so pacing is observed without wall time (ADR-0113).
#[derive(Debug, Default)]
struct PacedMedia {
    counting: CountingMedia,
    /// Each data sync is charged this many milliseconds of device time.
    sync_millis: u64,
    /// (pause, unsynced bytes when it began).
    pauses: Mutex<Vec<(Duration, usize)>>,
}

impl JournalMedia for PacedMedia {
    fn open_directory(&self, path: &Path) -> io::Result<Box<dyn JournalMediaDirectory>> {
        self.counting.open_directory(path)
    }
    fn try_exists(&self, path: &Path) -> io::Result<bool> {
        self.counting.try_exists(path)
    }
    fn metadata(&self, path: &Path) -> io::Result<MediaFileMetadata> {
        self.counting.metadata(path)
    }
    fn open_read(&self, path: &Path) -> io::Result<MediaFile> {
        self.counting.open_read(path)
    }
    fn open_read_write(&self, path: &Path) -> io::Result<MediaFile> {
        self.counting.open_read_write(path)
    }
    fn create_new_read_write(&self, path: &Path) -> io::Result<MediaFile> {
        self.counting.create_new_read_write(path)
    }
    fn create_new_write_only(&self, path: &Path) -> io::Result<MediaFile> {
        self.counting.create_new_write_only(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.counting.rename(from, to)
    }
    fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.counting.remove_file(path)
    }
    fn sync_parent_data(&self, path: &Path) -> io::Result<()> {
        self.counting.sync_parent_data(path)
    }
    fn sync_parent_all(&self, path: &Path) -> io::Result<()> {
        self.counting.sync_parent_all(path)
    }
    fn extent_preparation_clock(&self) -> Duration {
        let syncs = self.counting.census.lock().unwrap().data_syncs;
        Duration::from_millis(self.sync_millis * u64::try_from(syncs).unwrap())
    }
    fn pause_extent_preparation(
        &self,
        pause: Duration,
        _pacing: &crate::media::ExtentPreparationPacing,
    ) {
        let unsynced = self.counting.census.lock().unwrap().unsynced;
        self.pauses.lock().unwrap().push((pause, unsynced));
    }
}

fn paced_media() -> PacedMedia {
    PacedMedia {
        sync_millis: 7,
        ..PacedMedia::default()
    }
}

/// Prepares a fresh spare under `pacing` and returns the recorded pauses.
fn prepare_paced_spare(
    label: &str,
    media: &PacedMedia,
    pacing: &crate::media::ExtentPreparationPacing,
) -> Vec<(Duration, usize)> {
    let database_path = TestPath::new(label);
    let header = JournalFileHeader::new(database_id(63), None, [0; HASH_BYTES]);
    assert!(
        prepare_spare_extent_with_media_and_capacity(
            media,
            &database_path.0,
            &header,
            &Mutex::new(()),
            EXTENT_DATA_BYTES,
            Some(pacing),
        )
        .unwrap()
    );
    let spare = spare_journal_path(&database_path.0);
    assert_eq!(
        std::fs::metadata(&spare).unwrap().len(),
        u64::try_from(extent_file_bytes(EXTENT_DATA_BYTES)).unwrap()
    );
    let (_, tail) = scan_journal(&spare, database_id(63), |_| {
        panic!("paced spare has a frame")
    })
    .unwrap()
    .unwrap();
    assert_eq!(tail.transition_count, 0);
    assert!(!preparing_spare_journal_path(&database_path.0).exists());
    let (max_unsynced, _) = media.counting.census();
    assert!(
        max_unsynced <= MAX_UNSYNCED_ZERO_FILL,
        "{max_unsynced} unsynced bytes queued ahead of the journal"
    );
    media.pauses.lock().unwrap().clone()
}

fn progress_at(millionths: u32) -> Arc<std::sync::atomic::AtomicU32> {
    Arc::new(std::sync::atomic::AtomicU32::new(millionths))
}

// req: STO-032, REC-001, PERF-008
#[test]
fn paced_spare_zero_fill_pauses_between_synced_chunks_for_each_chunks_duration() {
    // Progress has not moved since preparation started, so every chunk is on
    // schedule: the preparer pauses after each synced chunk except the last,
    // for exactly that chunk's measured write and sync, with nothing unsynced.
    let media = paced_media();
    let pacing = crate::media::ExtentPreparationPacing::new(progress_at(250_000));
    let pauses = prepare_paced_spare("paced-zero-fill-on-schedule", &media, &pacing);
    // The extent's header slots make it 8 KiB longer than whole chunks, so
    // every synced 2 MiB chunk leaves work behind it and is followed by a pause.
    let total = extent_file_bytes(EXTENT_DATA_BYTES);
    let chunk = 2 * 1024 * 1024;
    let synced_chunks = total / chunk;
    let followed = if total.is_multiple_of(chunk) {
        synced_chunks - 1
    } else {
        synced_chunks
    };
    assert!(followed >= 2);
    assert_eq!(
        pauses.len(),
        followed,
        "one pause after each synced chunk that leaves work behind it"
    );
    for (pause, unsynced) in pauses {
        assert_eq!(pause, Duration::from_millis(7), "a pause lasts one chunk");
        assert_eq!(unsynced, 0, "a pause never holds an unsynced chunk");
    }
}

// req: STO-032, REC-001, PERF-008
#[test]
fn paced_spare_zero_fill_never_pauses_behind_schedule_urgent_or_past_the_due_point() {
    // Behind schedule: progress already reached the due point, so the filled
    // fraction is always short of the spent interval.
    let progress = progress_at(250_000);
    let pacing = crate::media::ExtentPreparationPacing::new(Arc::clone(&progress));
    progress.store(875_000, std::sync::atomic::Ordering::Release);
    let media = paced_media();
    assert!(prepare_paced_spare("paced-zero-fill-behind", &media, &pacing).is_empty());

    // Urgent: a rotation is waiting, so the preparation runs unpaced.
    let pacing = crate::media::ExtentPreparationPacing::new(progress_at(250_000));
    pacing.mark_urgent();
    let media = paced_media();
    assert!(prepare_paced_spare("paced-zero-fill-urgent", &media, &pacing).is_empty());

    // Started at or past seven eighths: never paused.
    let pacing = crate::media::ExtentPreparationPacing::new(progress_at(875_000));
    let media = paced_media();
    assert!(prepare_paced_spare("paced-zero-fill-late-start", &media, &pacing).is_empty());
}

// req: STO-032, REC-001, PERF-008
#[test]
fn paced_spare_schedule_compares_filled_fraction_with_spent_interval() {
    // p0 = 1/4 and due at 7/8: the interval is 625,000 millionths.
    let progress = progress_at(250_000);
    let pacing = crate::media::ExtentPreparationPacing::new(Arc::clone(&progress));
    // Half the interval spent (p = 562,500): half filled is on schedule,
    // anything less is behind.
    progress.store(562_500, std::sync::atomic::Ordering::Release);
    assert!(pacing.on_schedule(50, 100));
    assert!(!pacing.on_schedule(49, 100));
    // Progress that falls (a rotation reset it) counts as nothing spent.
    progress.store(0, std::sync::atomic::Ordering::Release);
    assert!(pacing.on_schedule(0, 100));
    // An urgent preparation is never on schedule.
    pacing.mark_urgent();
    assert!(!pacing.on_schedule(100, 100));
}

// req: STO-032, REC-001, PERF-008
#[test]
fn paced_recycled_spare_zero_fill_pauses_only_between_synced_chunks() {
    let database_path = TestPath::new("paced-zero-fill-recycled");
    let database_id = database_id(64);
    let (_, second) = sealing_extent(&database_path.0, database_id);
    let sealed = seal_extent_with_media(&RealJournalMedia, &database_path.0, database_id)
        .unwrap()
        .unwrap();
    std::fs::rename(&sealed, recycled_journal_path(&database_path.0)).unwrap();
    let media = paced_media();
    let pacing = crate::media::ExtentPreparationPacing::new(progress_at(300_000));
    let header = JournalFileHeader::new(database_id, Some(sequence(2)), second.frame_hash());
    assert!(
        prepare_spare_extent_with_media_and_capacity(
            &media,
            &database_path.0,
            &header,
            &Mutex::new(()),
            EXTENT_DATA_BYTES,
            Some(&pacing),
        )
        .unwrap()
    );
    let (max_unsynced, _) = media.counting.census();
    assert!(max_unsynced <= MAX_UNSYNCED_ZERO_FILL);
    let pauses = media.pauses.lock().unwrap().clone();
    assert!(
        !pauses.is_empty(),
        "a recycled extent's fill is paced like a fresh one"
    );
    assert!(pauses.iter().all(|(_, unsynced)| *unsynced == 0));
}

// req: STO-032, REC-001, PERF-008
#[test]
fn coalesced_flush_tail_sentinel_stays_4kib_page_aligned() {
    let database_path = TestPath::new("coalesced-flush-4kib-aligned");
    let database_id = database_id(77);
    let media = CountingMedia::default();
    let header = JournalFileHeader::new(database_id, None, [0_u8; 32]);
    let extent_path = journal_path(&database_path.0);
    let lane = JournalLane::open_with_media_and_capacity(
        &media,
        &extent_path,
        &header,
        EXTENT_DATA_BYTES,
        #[cfg(feature = "test-fixtures")]
        None,
    )
    .expect("open journal lane");
    media.census.lock().unwrap().positional_writes.clear();

    let first = recovery_frame(database_id).encode().expect("encode first");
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
                vec![0x42; 64],
            )
            .expect("commit mutation"),
        ],
    )
    .expect("second frame")
    .encode()
    .expect("encode second");
    lane.submit(first.clone())
        .expect("submit first")
        .wait()
        .expect("first durable");
    lane.submit(second.clone())
        .expect("submit second")
        .wait()
        .expect("second durable");
    drop(lane);

    let writes = media.census.lock().unwrap().positional_writes.clone();
    assert!(
        writes.len() >= 2,
        "expected at least two coalesced frame flushes, observed {writes:?}"
    );
    for (offset, len) in &writes {
        assert!(
            *offset >= EXTENT_DATA_OFFSET,
            "data flush offset {offset} must be inside extent data region"
        );
        assert_eq!(
            offset % EXTENT_FRAME_ALIGNMENT,
            0,
            "coalesced flush offset {offset} must be 4 KiB aligned"
        );
        assert_eq!(
            len % EXTENT_FRAME_ALIGNMENT,
            0,
            "coalesced flush length {len} must be 4 KiB aligned to avoid ext4 read-modify-write"
        );
    }

    let (_, tail, _) = scan_extent_with_media(
        &RealJournalMedia,
        &extent_path,
        Some(database_id),
        |_, _| Ok(()),
    )
    .expect("recover extent");
    assert_eq!(tail.last_sequence, Some(sequence(2)));
    assert_eq!(tail.last_hash, second.frame_hash());
}
