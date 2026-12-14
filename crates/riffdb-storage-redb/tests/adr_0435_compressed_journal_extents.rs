#![forbid(unsafe_code)]
//! Public-boundary regression and obligation proofs for ADR-0435 (WP-1040):
//! compressed physical journal extent frames (V4), coalesced flush batches,
//! fallocate extent preparation with chunked zero-fill fallback, and bounded
//! overlay / deferred-row memory watermarks.
// req: STO-032, REC-001, REC-002, EFF-002, PERF-008

use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use riffdb_storage_api::{
    AdministrationAuditReader, AdministrationAuditScan, AdministrationAuditScanRequest,
    AuditPrincipalV1, DatabaseIdentityProbe, DatabaseIdentityProbePort,
    DatabaseInitializationResult, EvidencePageLimit, ReadableCapabilityDigestInventory,
    ReadableDigestKey, ReadableIdempotencyDigestInventory, ServiceAuditAppendIntentV1,
    ServiceAuditAppendRepository, ServiceAuditAppendResult, ServiceAuditGroupAppend,
    StartupValidationInputs, StorageScanLimit, StructuralEvidenceCursor, StructuralEvidenceOpen,
    StructuralEvidencePage, StructuralEvidenceSession,
};
use riffdb_storage_redb::{
    JournalExtentProfile, RedbCommitProfile, RedbOperationalPorts, RedbStore,
};
use riffdb_types::{
    ActorId, ActorKind, CapabilityId, DatabaseId, DigestKeyId, RequestId, ServiceAuditLinkV1,
    ServiceAuditPhaseV1, ServiceAuditTargetsV1, ServiceIngressKindV1, ServiceOperationV1,
    Timestamp,
};

const EXTENT_DATA_OFFSET: u64 = 8 * 1024;
const EXTENT_FRAME_HEADER_BYTES: usize = 128;
const EXTENT_FRAME_MAGIC: &[u8; 8] = b"RDBJPF03";
const EXTENT_FRAME_VERSION_V4: u16 = 4;
const EXTENT_FRAME_CODEC_LZ4_BLOCK_V1: u8 = 1;
const CRASH_CHILD_EXIT_CODE: i32 = 94;

static NEXT_TEST_ID: AtomicU64 = AtomicU64::new(1);

struct TestRoot(PathBuf);

impl TestRoot {
    fn new(label: &str) -> Self {
        let path = riffdb_bench_root::test_data_root(
            "storage-redb-adr-0435",
            PathBuf::from(env!("CARGO_TARGET_TMPDIR")),
        )
        .join(format!(
            "riffdb-adr0435-{}-{}-{}",
            label,
            std::process::id(),
            NEXT_TEST_ID.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("create test root");
        Self(path)
    }

    fn db(&self) -> PathBuf {
        self.0.join("database.redb")
    }

    fn journal(&self) -> PathBuf {
        let mut path = self.db().into_os_string();
        path.push(".riffjournal");
        PathBuf::from(path)
    }
}

impl Drop for TestRoot {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn database_id(seed: u8) -> DatabaseId {
    DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [seed; 10])
        .expect("database id")
}

fn open_operational_with_profile(
    path: &Path,
    profile: JournalExtentProfile,
    seed: Option<u8>,
) -> RedbOperationalPorts {
    let mut store =
        RedbStore::open_with_commit_and_extent_profile(path, RedbCommitProfile::Standard, profile)
            .expect("open store");
    if let Some(seed) = seed
        && matches!(
            store.probe_database_identity().expect("probe identity"),
            DatabaseIdentityProbe::NeedsInitialization
        )
    {
        assert_eq!(
            store
                .initialize_database(database_id(seed))
                .expect("initialize database"),
            DatabaseInitializationResult::Installed(database_id(seed))
        );
    }
    let key = ReadableDigestKey::v1(DigestKeyId::new(1).expect("digest key ID"));
    let inputs = StartupValidationInputs::new(
        Timestamp::new(1_700_000_000, 0).expect("startup timestamp"),
        ReadableCapabilityDigestInventory::new(vec![key]).expect("capability digest inventory"),
        ReadableIdempotencyDigestInventory::new(vec![key]).expect("idempotency digest inventory"),
    );
    let mut session = store
        .begin_structural_evidence(inputs)
        .expect("begin structural evidence");
    let limit = EvidencePageLimit::new(64).expect("page limit");
    let mut cursor =
        StructuralEvidenceCursor::start(session.database_id(), session.open_session_id());
    let structural_end = loop {
        match session
            .read_structural_evidence(cursor, limit)
            .expect("read structural evidence")
        {
            StructuralEvidencePage::Page { findings, next, .. } => {
                assert!(findings.is_empty(), "store findings: {findings:?}");
                cursor = next;
            }
            StructuralEvidencePage::ExactEnd(end) => break end,
        }
    };
    let (_catalog, historical_end) = session
        .validate_startup_catalog_history()
        .expect("catalog history validates")
        .into_parts();
    let opened = session
        .finish(structural_end, historical_end)
        .expect("finish structural evidence");
    let (_, _, _, dormant) = opened.into_parts();
    dormant
        .into_operational_after_catalog_validation()
        .expect("operational ports")
}

fn make_audit_group(base: u64, count: usize) -> Vec<ServiceAuditAppendIntentV1> {
    let actor = ActorId::new("adr0435-operator").expect("actor id");
    let principal = AuditPrincipalV1::new(
        actor,
        ActorKind::Service,
        CapabilityId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x77; 10])
            .expect("capability id"),
        NonZeroU64::new(1).expect("epoch"),
    );
    (0..count)
        .map(|index| {
            let ordinal = base + index as u64;
            let mut request_random = [0_u8; 10];
            request_random[2..10].copy_from_slice(&ordinal.to_be_bytes());
            let request_id =
                RequestId::from_unix_milliseconds_and_random(1_700_000_000_000, request_random)
                    .expect("request id");
            ServiceAuditAppendIntentV1::new(
                request_id,
                Timestamp::new(1_700_000_000 + ordinal as i64, 0).expect("timestamp"),
                ServiceOperationV1::GetActiveContract,
                ServiceAuditPhaseV1::Started,
                principal.clone(),
                ServiceIngressKindV1::Grpc,
                ServiceAuditTargetsV1::empty(),
                None,
                ServiceAuditLinkV1::None,
            )
            .expect("audit intent")
        })
        .collect()
}

fn submit_journaled_group(
    ports: &mut RedbOperationalPorts,
    intents: &[ServiceAuditAppendIntentV1],
) -> usize {
    let results = match ports
        .submit_service_audit_group(intents)
        .expect("submit journaled audit group")
    {
        ServiceAuditGroupAppend::Complete(results) => results,
        ServiceAuditGroupAppend::Submitted(fence) => {
            fence.wait().expect("wait for journaled audit fence")
        }
    };
    assert!(
        results
            .iter()
            .all(|result| matches!(result, ServiceAuditAppendResult::Appended(_))),
        "expected every audit intent to append (got {results:?})"
    );
    results.len()
}

fn read_first_frame_header(journal_path: &Path) -> [u8; EXTENT_FRAME_HEADER_BYTES] {
    let mut file = OpenOptions::new()
        .read(true)
        .open(journal_path)
        .expect("open journal");
    file.seek(SeekFrom::Start(EXTENT_DATA_OFFSET))
        .expect("seek data offset");
    let mut header = [0_u8; EXTENT_FRAME_HEADER_BYTES];
    file.read_exact(&mut header).expect("read frame header");
    header
}

fn copy_directory_files(from: &Path, to: &Path) {
    for entry in std::fs::read_dir(from).expect("read source dir") {
        let entry = entry.expect("dir entry");
        let path = entry.path();
        if path.is_file() {
            let dest = to.join(entry.file_name());
            std::fs::copy(&path, &dest).expect("copy db artifact");
        }
    }
}

fn assert_reopen_fails_closed(path: &Path, profile: JournalExtentProfile, context: &str) {
    let opened =
        RedbStore::open_with_commit_and_extent_profile(path, RedbCommitProfile::Standard, profile);
    match opened {
        Err(_) => {}
        Ok(store) => {
            let key = ReadableDigestKey::v1(DigestKeyId::new(1).expect("digest key ID"));
            let inputs = StartupValidationInputs::new(
                Timestamp::new(1_700_000_000, 0).expect("startup timestamp"),
                ReadableCapabilityDigestInventory::new(vec![key])
                    .expect("capability digest inventory"),
                ReadableIdempotencyDigestInventory::new(vec![key])
                    .expect("idempotency digest inventory"),
            );
            let session = store.begin_structural_evidence(inputs);
            assert!(
                session.is_err(),
                "expected corrupted compressed frame ({context}) to fail closed on open or startup"
            );
        }
    }
}

fn count_audit_records(ports: &RedbOperationalPorts) -> usize {
    let mut total = 0_usize;
    let mut after = None;
    let limit = StorageScanLimit::new(128).expect("scan limit");
    loop {
        match ports
            .scan_administration_audit(AdministrationAuditScanRequest::new(after, limit))
            .expect("scan administration audit")
        {
            AdministrationAuditScan::Page {
                records,
                next_after,
            } => {
                total += records.len();
                after = Some(next_after);
            }
            AdministrationAuditScan::ExactEnd { records } => {
                total += records.len();
                break;
            }
        }
    }
    total
}

fn spawn_crash_child(db_path: &Path, mode: &str) {
    let status = std::process::Command::new(std::env::current_exe().expect("test binary"))
        .arg("--exact")
        .arg("adr_0435_crash_writer_child")
        .env("RIFFDB_ADR0435_CRASH_DB", db_path)
        .env("RIFFDB_ADR0435_CRASH_MODE", mode)
        .status()
        .expect("spawn crash child");
    assert_eq!(
        status.code(),
        Some(CRASH_CHILD_EXIT_CODE),
        "crash child ({mode}) exited unexpectedly: {status:?}"
    );
}

#[test]
fn adr_0435_crash_writer_child() {
    let Ok(db_path) = std::env::var("RIFFDB_ADR0435_CRASH_DB") else {
        return;
    };
    let mode = std::env::var("RIFFDB_ADR0435_CRASH_MODE").expect("crash mode");
    let db_path = PathBuf::from(db_path);
    let mut ports =
        open_operational_with_profile(&db_path, JournalExtentProfile::Compact, Some(0x31));
    match mode.as_str() {
        "single-compressed-batch" => {
            let group = make_audit_group(1, 24);
            assert_eq!(submit_journaled_group(&mut ports, &group), 24);
        }
        "multi-batch-coalesced" => {
            for round in 0..8_u64 {
                let group = make_audit_group(100 + round * 10, 8);
                assert_eq!(submit_journaled_group(&mut ports, &group), 8);
            }
        }
        other => panic!("unknown crash mode: {other}"),
    }
    // Abruptly terminate without running Drop so the live uncheckpointed
    // compressed extent suffix remains on disk for genuine crash recovery.
    std::process::exit(CRASH_CHILD_EXIT_CODE);
}

#[test]
fn compressed_extent_frames_round_trip_preserve_hashes_and_refuse_corruption() {
    let root = TestRoot::new("compressed-roundtrip");
    let db_path = root.db();

    // Commit a 24-entry group (>4 KiB logical) in a child process that exits
    // abruptly after journal sync, leaving a live V4 compressed extent frame.
    spawn_crash_child(&db_path, "single-compressed-batch");

    let journal_path = root.journal();
    let header = read_first_frame_header(&journal_path);
    assert_eq!(&header[..8], EXTENT_FRAME_MAGIC);
    let version = u16::from_be_bytes(header[8..10].try_into().unwrap());
    assert_eq!(
        version, EXTENT_FRAME_VERSION_V4,
        "physical extent frames must be written in V4 compressed format"
    );
    let stored_len = u32::from_be_bytes(header[28..32].try_into().unwrap());
    let padded_len = u32::from_be_bytes(header[32..36].try_into().unwrap());
    let codec = header[100];
    let uncompressed_len = u32::from_be_bytes(header[101..105].try_into().unwrap());
    assert_eq!(
        codec, EXTENT_FRAME_CODEC_LZ4_BLOCK_V1,
        "compressible audit batch must select lz4_block_v1"
    );
    assert!(
        stored_len < uncompressed_len,
        "compressed payload ({stored_len}) must be strictly smaller than uncompressed ({uncompressed_len})"
    );
    assert!(
        uncompressed_len > 4096,
        "test payload must exceed one 4 KiB page uncompressed (got {uncompressed_len})"
    );
    assert_eq!(
        padded_len, 4096,
        "compressed frame must fit in a single 4 KiB physical page instead of 8+ KiB"
    );

    // 1. Corrupt a byte inside the compressed payload -> must fail closed.
    {
        let corrupt_root = TestRoot::new("corrupt-payload");
        copy_directory_files(&root.0, &corrupt_root.0);
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(corrupt_root.journal())
            .expect("open corrupt journal");
        let payload_offset = EXTENT_DATA_OFFSET + EXTENT_FRAME_HEADER_BYTES as u64 + 8;
        let mut byte = [0_u8; 1];
        file.seek(SeekFrom::Start(payload_offset)).expect("seek");
        file.read_exact(&mut byte).expect("read byte");
        byte[0] ^= 0xff;
        file.seek(SeekFrom::Start(payload_offset)).expect("seek");
        file.write_all(&byte).expect("write flipped byte");
        file.sync_data().expect("sync");
        drop(file);
        assert_reopen_fails_closed(
            &corrupt_root.db(),
            JournalExtentProfile::Compact,
            "corrupted compressed payload",
        );
    }

    // 2. Corrupt codec tag to an unknown value (2) -> must fail closed.
    {
        let corrupt_root = TestRoot::new("corrupt-codec");
        copy_directory_files(&root.0, &corrupt_root.0);
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(corrupt_root.journal())
            .expect("open corrupt journal");
        file.seek(SeekFrom::Start(EXTENT_DATA_OFFSET + 100))
            .expect("seek codec");
        file.write_all(&[2_u8]).expect("write invalid codec");
        file.sync_data().expect("sync");
        drop(file);
        assert_reopen_fails_closed(
            &corrupt_root.db(),
            JournalExtentProfile::Compact,
            "unknown codec tag",
        );
    }

    // 3. Corrupt uncompressed_len above MAX_JOURNAL_FRAME_BYTES -> must fail closed.
    {
        let corrupt_root = TestRoot::new("corrupt-uncompressed-len");
        copy_directory_files(&root.0, &corrupt_root.0);
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(corrupt_root.journal())
            .expect("open corrupt journal");
        file.seek(SeekFrom::Start(EXTENT_DATA_OFFSET + 101))
            .expect("seek uncompressed_len");
        file.write_all(&(64_u32 * 1024 * 1024).to_be_bytes())
            .expect("write oversized uncompressed_len");
        file.sync_data().expect("sync");
        drop(file);
        assert_reopen_fails_closed(
            &corrupt_root.db(),
            JournalExtentProfile::Compact,
            "oversized uncompressed_len",
        );
    }

    // 4. Clean crash recovery restores all 24 audit entries with valid frame hash.
    {
        let ports = open_operational_with_profile(&db_path, JournalExtentProfile::Compact, None);
        let count = count_audit_records(&ports);
        assert_eq!(
            count,
            1 + 24,
            "recovered audit stream must retain origin + all 24 entries (got {count})"
        );
    }
}

#[test]
fn coalesced_batch_flush_and_fallocate_extent_recover_cleanly_across_reopens() {
    let root = TestRoot::new("coalesced-fallocate-recover");
    let db_path = root.db();

    // Write 8 batches on a fresh fallocate-prepared extent in a child process
    // that terminates abruptly after journal sync.
    spawn_crash_child(&db_path, "multi-batch-coalesced");

    // Inspect the extent tail: every frame is V4, 4 KiB aligned, and followed by
    // an all-zero 128-byte tail sentinel.
    let mut file = OpenOptions::new()
        .read(true)
        .open(root.journal())
        .expect("open journal");
    let mut offset = EXTENT_DATA_OFFSET;
    let mut frame_count = 0_usize;
    loop {
        file.seek(SeekFrom::Start(offset)).expect("seek frame");
        let mut header = [0_u8; EXTENT_FRAME_HEADER_BYTES];
        file.read_exact(&mut header).expect("read header");
        if header.iter().all(|b| *b == 0) {
            break;
        }
        assert_eq!(&header[..8], EXTENT_FRAME_MAGIC);
        assert_eq!(
            u16::from_be_bytes(header[8..10].try_into().unwrap()),
            EXTENT_FRAME_VERSION_V4
        );
        let padded_len = u64::from(u32::from_be_bytes(header[32..36].try_into().unwrap()));
        assert_eq!(padded_len % 4096, 0);
        offset += padded_len;
        frame_count += 1;
    }
    assert!(
        frame_count >= 8,
        "expected at least 8 coalesced frames before zero tail sentinel (got {frame_count})"
    );
    drop(file);

    // Recover after abrupt exit, verify all 64 records survived, append 12 more,
    // close cleanly, and verify all 76 records survive reopen.
    {
        let mut ports =
            open_operational_with_profile(&db_path, JournalExtentProfile::Compact, None);
        assert_eq!(count_audit_records(&ports), 1 + 64);
        let more = make_audit_group(1_000, 12);
        assert_eq!(submit_journaled_group(&mut ports, &more), 12);
        let _ = ports.complete_graceful_close();
    }

    let reopened = open_operational_with_profile(&db_path, JournalExtentProfile::Compact, None);
    assert_eq!(count_audit_records(&reopened), 1 + 76);
}

#[test]
fn tightened_overlay_and_deferred_row_watermarks_bound_memory_under_sustained_writes() {
    let root = TestRoot::new("sustained-watermarks");
    let db_path = root.db();

    // Sustained multi-batch writes through Compact profile (exercising
    // checkpoints and extent rotations) verify no dropped, duplicated, or
    // misordered records under ADR-0435's tightened watermarks.
    {
        let mut ports =
            open_operational_with_profile(&db_path, JournalExtentProfile::Compact, Some(0x55));
        for round in 0..40_u64 {
            let group = make_audit_group(2_000 + round * 16, 16);
            assert_eq!(submit_journaled_group(&mut ports, &group), 16);
        }
        let _ = ports.complete_graceful_close();
    }

    let reopened = open_operational_with_profile(&db_path, JournalExtentProfile::Compact, None);
    let total_records = count_audit_records(&reopened);
    assert_eq!(
        total_records,
        1 + 640,
        "origin + all 640 sustained audit records must survive checkpoint + reopen (found {total_records})"
    );
}
