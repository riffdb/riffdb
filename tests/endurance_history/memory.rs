//! The complete check's memory does not grow with history length.
//!
//! A child process checks a history on one hot key, the worst case for every
//! per-key join, and reports its peak resident set. Two shapes are checked:
//! `n` acknowledged appends, and 256 appends followed by `n` reads that each
//! return the full 256-entry window, the largest fact a sort holds. The
//! peak for a history four times longer must stay within a few mebibytes of
//! the shorter one's. Debug builds compare 50,000 with 200,000 appends and
//! 2,000 with 8,000 reads; release builds compare 250,000 with 1,000,000
//! appends and 8,000 with 32,000 reads.

use riffdb_testkit::scratch::ScratchDir;
use riffdb_testkit_server::history::record::*;
use riffdb_testkit_server::history::{Config, check_complete};
use std::fs::File;
use std::io::{BufWriter, Write as _};
use std::path::{Path, PathBuf};
use std::process::Command;

const CHILD: &str = "RIFFDB_HISTORY_MEMORY_CHILD";
const TEST: &str = "memory::complete_check_memory_does_not_grow_with_history_length";
/// The window every read of the read-heavy shape returns.
const WINDOW: u64 = 256;
const MS: u64 = 1_000_000;
const T0: u64 = 10_000 * 1_000 * MS;

fn line(out: &mut BufWriter<File>, record: &Record) {
    serde_json::to_writer(&mut *out, record).unwrap();
    out.write_all(b"\n").unwrap();
}

fn header(out: &mut BufWriter<File>, worker: &str) {
    line(
        out,
        &Record::Header(Header {
            schema: HISTORY_SCHEMA.into(),
            worker: worker.into(),
            language: Language::Rust,
            clock: HISTORY_CLOCK.into(),
            anchor: ClockAnchor {
                monotonic_ns: 1,
                unix_ns: 1_800_000_000_000_000_000,
            },
        }),
    );
}

/// Writes `appends` appends to one key, 10 ms apart, then `reads` reads of
/// its whole window, then the final checkpoint.
fn hot_key_history(dir: &Path, appends: u64, reads: u64) -> Vec<PathBuf> {
    let n = appends;
    let writes = dir.join("hot.history.jsonl");
    let mut out = BufWriter::new(File::create(&writes).unwrap());
    header(&mut out, "hot");
    for i in 1..=n {
        let invoke = T0 + i * 10 * MS;
        line(
            &mut out,
            &Record::Write(Write {
                op: format!("w{i}"),
                attempt: 0,
                invoke_ns: invoke,
                return_ns: invoke + MS,
                node: "primary".into(),
                database: "default".into(),
                key: "hot".into(),
                element: format!("e{i}"),
                idempotency_key: format!("k{i}"),
                input_digest: format!("{i:064x}"),
                result: ResultClass::Ok,
                error: None,
                commit_sequence: Some(i),
                incarnation: Some(1),
                contract_version: Some(1),
                replayed: false,
                outcome_digest: Some(format!("{:064x}", i + (1 << 40))),
                position: Some(i),
            }),
        );
    }
    let tail: Vec<TailEntry> = (n.saturating_sub(WINDOW) + 1..=n)
        .map(|position| TailEntry {
            position,
            element: format!("e{position}"),
        })
        .collect();
    for j in 1..=reads {
        let invoke = T0 + (n + j) * 10 * MS;
        line(
            &mut out,
            &Record::Read(Read {
                op: format!("r{j}"),
                attempt: 0,
                invoke_ns: invoke,
                return_ns: invoke + MS,
                node: "primary".into(),
                database: "default".into(),
                key: "hot".into(),
                policy: ReadPolicy::Available,
                token_sequence: None,
                result: ResultClass::Ok,
                error: None,
                snapshot: Some(n),
                contract_version: Some(1),
                length: Some(n),
                window: WINDOW as u16,
                tail: tail.clone(),
            }),
        );
    }
    out.flush().unwrap();
    let orchestrator = dir.join("orchestrator.history.jsonl");
    let mut out = BufWriter::new(File::create(&orchestrator).unwrap());
    header(&mut out, "orchestrator");
    line(
        &mut out,
        &Record::Profile(DatabaseProfile {
            database: "default".into(),
            profile: Profile::A,
        }),
    );
    let started = T0 + (n + reads + 1) * 10 * MS;
    line(
        &mut out,
        &Record::Checkpoint(Checkpoint {
            id: "final".into(),
            database: "default".into(),
            started_ns: started,
            reached_ns: started + MS,
            bound_ns: 60_000 * MS,
            final_checkpoint: true,
            nodes: vec![CheckpointNode {
                node: "primary".into(),
                applied_sequence: n,
                content_digest: "content".into(),
                projections: Vec::new(),
            }],
        }),
    );
    let mut offset = 0;
    while offset < n {
        let end = (offset + MAX_CHUNK as u64).min(n);
        line(
            &mut out,
            &Record::Log(LogChunk {
                checkpoint: "final".into(),
                node: "primary".into(),
                database: "default".into(),
                key: "hot".into(),
                offset,
                length: n,
                elements: (offset + 1..=end).map(|i| format!("e{i}")).collect(),
            }),
        );
        offset = end;
    }
    out.flush().unwrap();
    vec![writes, orchestrator]
}

/// Peak resident set of this process, in KiB.
fn peak_rss_kib() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    status
        .lines()
        .find_map(|l| l.strip_prefix("VmHWM:"))
        .and_then(|v| v.trim().trim_end_matches("kB").trim().parse().ok())
        .expect("VmHWM in /proc/self/status")
}

fn child(dir: &str, appends: u64, reads: u64) {
    let dir = Path::new(dir);
    let files = hot_key_history(dir, appends, reads);
    let scratch = dir.join("scratch");
    std::fs::create_dir(&scratch).unwrap();
    let before = peak_rss_kib();
    let config = Config {
        sort_bytes: 2 << 20,
        ..super::support::config()
    };
    let report = check_complete(&files, &scratch, &config).unwrap();
    assert!(report.passed(), "{:?}", report.violations);
    assert_eq!(report.totals.write_attempts, appends);
    assert_eq!(report.totals.read_attempts, reads);
    assert_eq!(std::fs::read_dir(&scratch).unwrap().count(), 0);
    println!("peak_rss_kib={} before={before}", peak_rss_kib());
}

/// Checks a hot-key history in a child process; its peak RSS in KiB.
fn measure(appends: u64, reads: u64) -> u64 {
    let dir = ScratchDir::new("history-memory").unwrap();
    let output = Command::new(std::env::current_exe().unwrap())
        .args([TEST, "--exact", "--nocapture", "--test-threads", "1"])
        .env(CHILD, format!("{}:{appends}:{reads}", dir.path().display()))
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "child for {appends} appends and {reads} reads failed: {stdout}{}",
        String::from_utf8_lossy(&output.stderr)
    );
    // The harness prints the line after the test's name.
    stdout
        .split("peak_rss_kib=")
        .nth(1)
        .and_then(|v| v.split_whitespace().next()?.parse().ok())
        .expect("the child reports its peak")
}

// req: END-020
#[test]
fn complete_check_memory_does_not_grow_with_history_length() {
    if let Ok(spec) = std::env::var(CHILD) {
        let (rest, reads) = spec.rsplit_once(':').unwrap();
        let (dir, appends) = rest.rsplit_once(':').unwrap();
        child(dir, appends.parse().unwrap(), reads.parse().unwrap());
        return;
    }
    let (short, long, few, many) = if cfg!(debug_assertions) {
        (50_000, 200_000, 2_000, 8_000)
    } else {
        (250_000, 1_000_000, 8_000, 32_000)
    };
    let small = measure(short, 0);
    let large = measure(long, 0);
    println!("peak RSS: {short} appends {small} KiB, {long} appends {large} KiB");
    assert!(
        large <= small + 16 * 1024,
        "peak RSS grew from {small} KiB at {short} appends to {large} KiB at {long}"
    );
    let small = measure(WINDOW, few);
    let large = measure(WINDOW, many);
    println!("peak RSS: {few} full-window reads {small} KiB, {many} reads {large} KiB");
    assert!(
        large <= small + 16 * 1024,
        "peak RSS grew from {small} KiB at {few} reads to {large} KiB at {many}"
    );
}
