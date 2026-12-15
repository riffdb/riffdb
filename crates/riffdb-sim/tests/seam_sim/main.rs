#![forbid(unsafe_code)]
// req: SIM-001, SIM-002, SIM-004, SIM-010, CPC-004

//! Production deterministic simulator of the control-plane and data-plane seam
//! (ADR-0423, WP-1020, WP-1021).
//!
//! - `seam_simulation_reproduces_a_seed_byte_for_byte` (`OBL-0423-1`): verifies
//!   SIM-001 trace digest identity across repeated runs of the same seed and
//!   sensitivity to seed and fault-decision changes.
//! - `seam_simulation_checks_every_invariant_after_every_step` (`OBL-0423-2`):
//!   runs clean seeds across all 6 ADR-0423 decision 4 invariants, then arms
//!   each of the 6 decision 5 negative controls one by one and asserts the
//!   simulator catches each with its expected invariant.
//! - `seam_sim_sweep_driver` (`#[ignore]`): environment-driven sweep, replay,
//!   and teeth runner invoked by `scripts/seam-sim-teeth` and
//!   `scripts/seam-sim-sweep`.

mod cluster;
mod invariants;
mod network;
mod ports;
mod storage;

use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;

use cluster::{RunOptions, run_seed};
use invariants::InvariantKind;

/// Serializes negative-control tests that toggle process-global `test-fixtures`
/// mutation switches so tests in this binary never interfere with each other.
static NEG_CONTROL_LOCK: Mutex<()> = Mutex::new(());

struct NegControlReset;

impl Drop for NegControlReset {
    fn drop(&mut self) {
        riffdb_commit::seam_commit_neg_controls::set_bypass_vote_epoch_admission(false);
        riffdb_replication::seam_replication_neg_controls::set_inverted_ranking(false);
        riffdb_storage_redb::seam_storage_neg_controls::set_release_before_quorum(false);
        riffdb_storage_redb::seam_storage_neg_controls::set_write_past_handoff(false);
        riffdb_storage_redb::seam_storage_neg_controls::set_permission_survives_switchover(false);
        riffdb_server::seam_sim_bridge::set_skip_retire_before_fork_crossing(false);
    }
}

/// OBL-0423-1 (SIM-001): the same seed produces a byte-identical trace digest
/// across repeated runs, and a different seed or a changed fault decision
/// produces a different trace digest.
// req: SIM-001
#[test]
fn seam_simulation_reproduces_a_seed_byte_for_byte() {
    let _guard = NEG_CONTROL_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let _reset = NegControlReset;

    let seed = 0x0423_0001;
    let first = run_seed(seed, RunOptions::default()).expect("clean seed must pass");
    let second = run_seed(seed, RunOptions::default()).expect("repeated clean seed must pass");
    assert_eq!(
        first.trace_format_version, second.trace_format_version,
        "trace format version must match across runs"
    );
    assert_eq!(
        first.trace_digest, second.trace_digest,
        "SIM-001 violation: same seed 0x{seed:x} produced different digests (0x{:016x} vs 0x{:016x})",
        first.trace_digest, second.trace_digest
    );
    assert_eq!(
        first.steps, second.steps,
        "same seed must execute identical step count"
    );

    let other = run_seed(seed + 1, RunOptions::default()).expect("other clean seed must pass");
    assert_ne!(
        first.trace_digest, other.trace_digest,
        "SIM-001 violation: different seeds must produce distinct trace digests"
    );

    let perturbed = run_seed(
        seed,
        RunOptions {
            force_pending_manifest_crossing: false,
            perturb_fault_decision: true,
        },
    )
    .expect("perturbed clean seed must pass");
    assert_ne!(
        first.trace_digest, perturbed.trace_digest,
        "SIM-001 violation: changing a fault decision must change the trace digest"
    );
}

/// OBL-0423-2 (ADR-0423 decisions 4 and 5): every decision 4 invariant passes
/// on clean production code and fails under its decision 5 negative control
/// within a bounded seed budget.
// req: SIM-001, SIM-002, CPC-004
#[test]
fn seam_simulation_checks_every_invariant_after_every_step() {
    let _guard = NEG_CONTROL_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let _reset = NegControlReset;

    // 1. Clean production code passes all 6 invariants across representative seeds
    //    (including forced pending-manifest Fork crossing).
    for seed in 1_u64..=8 {
        let summary = run_seed(
            seed,
            RunOptions {
                force_pending_manifest_crossing: seed == 1,
                perturb_fault_decision: false,
            },
        )
        .unwrap_or_else(|v| panic!("clean production seed {seed} failed:\n{v}"));
        assert!(
            summary.steps > 0,
            "seed {seed} must execute simulation steps"
        );
    }

    // 2. Decision 5 negative control #1: release before quorum -> NoAcknowledgedLoss.
    {
        let _r = NegControlReset;
        riffdb_storage_redb::seam_storage_neg_controls::set_release_before_quorum(true);
        let caught = (1_u64..=16)
            .find_map(|s| run_seed(s, RunOptions::default()).err())
            .expect("release_before_quorum negative control must be caught");
        assert_eq!(
            caught.invariant,
            InvariantKind::NoAcknowledgedLoss,
            "unexpected invariant:\n{caught}"
        );
    }

    // 3. Decision 5 negative control #2: bypass vote/epoch admission -> OneWriterPerEpoch.
    {
        let _r = NegControlReset;
        riffdb_commit::seam_commit_neg_controls::set_bypass_vote_epoch_admission(true);
        let caught = (1_u64..=16)
            .find_map(|s| run_seed(s, RunOptions::default()).err())
            .expect("bypass_vote_epoch_admission negative control must be caught");
        assert_eq!(
            caught.invariant,
            InvariantKind::OneWriterPerEpoch,
            "unexpected invariant:\n{caught}"
        );
    }

    // 4. Decision 5 negative control #3: write past S_handoff -> NoCrossingOverAcknowledgedData.
    {
        let _r = NegControlReset;
        riffdb_storage_redb::seam_storage_neg_controls::set_write_past_handoff(true);
        let caught = (1_u64..=16)
            .find_map(|s| run_seed(s, RunOptions::default()).err())
            .expect("write_past_handoff negative control must be caught");
        assert_eq!(
            caught.invariant,
            InvariantKind::NoCrossingOverAcknowledgedData,
            "unexpected invariant:\n{caught}"
        );
    }

    // 5. Decision 5 negative control #4: permission survives switchover -> Permissions.
    {
        let _r = NegControlReset;
        riffdb_storage_redb::seam_storage_neg_controls::set_permission_survives_switchover(true);
        let caught = (1_u64..=16)
            .find_map(|s| run_seed(s, RunOptions::default()).err())
            .expect("permission_survives_switchover negative control must be caught");
        assert_eq!(
            caught.invariant,
            InvariantKind::Permissions,
            "unexpected invariant:\n{caught}"
        );
    }

    // 6. Decision 5 negative control #5: inverted ranking -> Ranking (CPC-004).
    {
        let _r = NegControlReset;
        riffdb_replication::seam_replication_neg_controls::set_inverted_ranking(true);
        let caught = (1_u64..=16)
            .find_map(|s| run_seed(s, RunOptions::default()).err())
            .expect("inverted_ranking negative control must be caught");
        assert_eq!(
            caught.invariant,
            InvariantKind::Ranking,
            "unexpected invariant:\n{caught}"
        );
    }

    // 7. Decision 5 negative control #6: omit retire_before_fork_crossing -> Liveness.
    {
        let _r = NegControlReset;
        riffdb_server::seam_sim_bridge::set_skip_retire_before_fork_crossing(true);
        let caught = (1_u64..=16)
            .find_map(|s| {
                run_seed(
                    s,
                    RunOptions {
                        force_pending_manifest_crossing: true,
                        perturb_fault_decision: false,
                    },
                )
                .err()
            })
            .expect("skip_retire_before_fork_crossing negative control must be caught");
        assert_eq!(
            caught.invariant,
            InvariantKind::Liveness,
            "unexpected invariant:\n{caught}"
        );
    }
}

/// OBL-0423-3: validates the checked `fixtures/seam-sim/teeth-receipt.json`
/// produced by `scripts/seam-sim-teeth` (which reverts and re-finds each of the
/// four WP-984 seam fixes `c21aca4e0`, `d0ebe107e`, `3bc494e31`, `b8add1e54`)
/// and replays every caught seed on the un-reverted production code, asserting
/// exact `SIM-001`/`SIM-004` fixed-digest reproduction.
// req: SIM-001, SIM-002, SIM-004, CPC-004
#[test]
fn seam_sim_teeth_receipt_replays_all_four_wp984_fixes() {
    let _guard = NEG_CONTROL_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let _reset = NegControlReset;

    let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let receipt_path = manifest_dir.join("../../fixtures/seam-sim/teeth-receipt.json");
    let text = std::fs::read_to_string(&receipt_path)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", receipt_path.display()));
    for commit in ["c21aca4e0", "d0ebe107e", "3bc494e31", "b8add1e54"] {
        assert!(
            text.contains(commit),
            "teeth receipt missing required WP-984 commit {commit}"
        );
    }
    let expected = [
        (1_u64, 0xb50e_808f_c50b_931a_u64),
        (2_u64, 0xecfa_732c_3f84_8b72_u64),
        (8_u64, 0x930c_f4d5_5b19_0314_u64),
    ];
    for (seed, expected_digest) in expected {
        let summary = run_seed(seed, RunOptions::default())
            .unwrap_or_else(|v| panic!("teeth regression seed {seed} failed:\n{v}"));
        assert_eq!(
            summary.trace_digest, expected_digest,
            "teeth regression seed {seed} digest drifted: got 0x{:016x}, expected 0x{expected_digest:016x}",
            summary.trace_digest
        );
    }
}

/// OBL-0423-5 (`SIM-004`, `SIM-010`): replays every seed in the checked corpus
/// `fixtures/seam-sim/corpus.json` and verifies its trace format version and
/// pinned digest match bit-for-bit.
// req: SIM-001, SIM-004, SIM-010
#[test]
fn seam_sim_corpus_replays_to_pinned_digests() {
    let _guard = NEG_CONTROL_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let _reset = NegControlReset;

    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let corpus_path = manifest_dir.join("../../fixtures/seam-sim/corpus.json");
    replay_corpus_file(&corpus_path, 1)
        .unwrap_or_else(|err| panic!("checked seam-sim corpus replay failed:\n{err}"));
}

#[derive(Debug)]
struct CorpusEntry {
    seed: u64,
    trace_format_version: u32,
    digest: u64,
    reason: String,
}

fn parse_corpus_file(path: &Path) -> Result<Vec<CorpusEntry>, String> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| format!("failed to read corpus {}: {e}", path.display()))?;
    let value: serde_json::Value = serde_json::from_str(&text)
        .map_err(|e| format!("invalid JSON in corpus {}: {e}", path.display()))?;
    let schema = value
        .get("schema_version")
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| format!("corpus {} missing integer schema_version", path.display()))?;
    if schema != 1 {
        return Err(format!(
            "unsupported corpus schema_version {schema} in {}",
            path.display()
        ));
    }
    let seeds = value
        .get("seeds")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| format!("corpus {} missing seeds array", path.display()))?;
    if seeds.is_empty() {
        return Err(format!("corpus {} must not be empty", path.display()));
    }
    let mut entries = Vec::with_capacity(seeds.len());
    for (idx, item) in seeds.iter().enumerate() {
        let seed = item
            .get("seed")
            .and_then(serde_json::Value::as_u64)
            .ok_or_else(|| format!("corpus entry {idx} missing integer seed"))?;
        let trace_format_version = item
            .get("trace_format_version")
            .and_then(serde_json::Value::as_u64)
            .and_then(|v| u32::try_from(v).ok())
            .ok_or_else(|| {
                format!("corpus entry {idx} (seed {seed}) missing trace_format_version")
            })?;
        let digest_hex = item
            .get("digest")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| format!("corpus entry {idx} (seed {seed}) missing digest string"))?;
        let digest =
            u64::from_str_radix(digest_hex.trim().trim_start_matches("0x"), 16).map_err(|e| {
                format!("corpus entry {idx} (seed {seed}) invalid hex digest {digest_hex:?}: {e}")
            })?;
        let reason = item
            .get("reason")
            .and_then(serde_json::Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| format!("corpus entry {idx} (seed {seed}) missing non-empty reason"))?
            .to_owned();
        entries.push(CorpusEntry {
            seed,
            trace_format_version,
            digest,
            reason,
        });
    }
    Ok(entries)
}

fn replay_corpus_file(path: &Path, workers: usize) -> Result<usize, String> {
    let entries = parse_corpus_file(path)?;
    let total = entries.len();
    let workers = workers.max(1).min(total);
    let next_idx = AtomicU64::new(0);
    let failed = AtomicBool::new(false);
    let first_err: Mutex<Option<String>> = Mutex::new(None);

    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| {
                loop {
                    if failed.load(Ordering::Acquire) {
                        break;
                    }
                    let idx = next_idx.fetch_add(1, Ordering::Relaxed) as usize;
                    let Some(entry) = entries.get(idx) else {
                        break;
                    };
                    match run_seed(entry.seed, RunOptions::default()) {
                        Ok(summary) => {
                            if summary.trace_format_version != entry.trace_format_version
                                || summary.trace_digest != entry.digest
                            {
                                failed.store(true, Ordering::Release);
                                let mut slot = first_err
                                    .lock()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                                if slot.is_none() {
                                    *slot = Some(format!(
                                        "SIM-004 corpus drift on seed {} ({}): got trace_v={} digest=0x{:016x}, expected trace_v={} digest=0x{:016x}\nreplay: ./scripts/seam-sim-sweep --replay {}",
                                        entry.seed,
                                        entry.reason,
                                        summary.trace_format_version,
                                        summary.trace_digest,
                                        entry.trace_format_version,
                                        entry.digest,
                                        entry.seed
                                    ));
                                }
                                break;
                            }
                        }
                        Err(violation) => {
                            failed.store(true, Ordering::Release);
                            let mut slot = first_err
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            if slot.is_none() {
                                *slot = Some(format!(
                                    "corpus seed {} ({}) violated invariant:\n{violation}\nreplay: ./scripts/seam-sim-sweep --replay {}",
                                    entry.seed, entry.reason, entry.seed
                                ));
                            }
                            break;
                        }
                    }
                }
            });
        }
    });

    if let Some(err) = first_err
        .into_inner()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
    {
        return Err(err);
    }
    Ok(total)
}

/// Environment-driven sweep and replay driver for `scripts/seam-sim-sweep` and
/// `scripts/seam-sim-teeth`.
///
/// Environment variables:
/// - `RIFFDB_SEAM_SIM_CORPUS=<path>`: replay every pinned seed in `<path>` and
///   assert exact `(trace_format_version, digest)` reproduction.
/// - `RIFFDB_SEAM_SIM_REPLAY=<u64>`: run a single seed, print its digest, and
///   optionally check `RIFFDB_SEAM_SIM_EXPECT_DIGEST=<hex>` and
///   `RIFFDB_SEAM_SIM_EXPECT_VERSION=<u32>`.
/// - `RIFFDB_SEAM_SIM_START=<u64>` + `RIFFDB_SEAM_SIM_COUNT=<u64>`: run a
///   contiguous range of seeds `[start, start + count)` in parallel across
///   `RIFFDB_SEAM_SIM_WORKERS` threads (default: available parallelism).
/// - `RIFFDB_SEAM_SIM_FORCE_CROSSING=1`: force pending-manifest crossing on
///   every seed in the range.
// req: SIM-001, SIM-004, SIM-010
#[test]
#[ignore = "invoked explicitly by scripts/seam-sim-sweep and scripts/seam-sim-teeth"]
fn seam_sim_sweep_driver() {
    let force_crossing = std::env::var("RIFFDB_SEAM_SIM_FORCE_CROSSING")
        .is_ok_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
    let opts = RunOptions {
        force_pending_manifest_crossing: force_crossing,
        perturb_fault_decision: false,
    };
    let workers: usize = std::env::var("RIFFDB_SEAM_SIM_WORKERS")
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|&w| w > 0)
        .unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(std::num::NonZeroUsize::get)
                .unwrap_or(1)
        });

    if let Ok(corpus_str) = std::env::var("RIFFDB_SEAM_SIM_CORPUS") {
        let started = Instant::now();
        let count = replay_corpus_file(Path::new(&corpus_str), workers)
            .unwrap_or_else(|err| panic!("{err}"));
        println!(
            "SEAM_SIM_CORPUS_OK path={} count={} workers={} elapsed_ms={}",
            corpus_str,
            count,
            workers,
            started.elapsed().as_millis()
        );
        return;
    }

    if let Ok(replay_str) = std::env::var("RIFFDB_SEAM_SIM_REPLAY") {
        let seed: u64 = replay_str
            .parse()
            .expect("RIFFDB_SEAM_SIM_REPLAY must be a u64");
        let summary = run_seed(seed, opts).unwrap_or_else(|v| {
            eprintln!("{v}");
            panic!("seam_sim replay failed for seed {seed}");
        });
        println!(
            "SEAM_SIM_OK seed={} trace_v={} digest=0x{:016x} steps={} global_ms={}",
            summary.seed,
            summary.trace_format_version,
            summary.trace_digest,
            summary.steps,
            summary.global_ms,
        );
        if let Ok(expected_ver_str) = std::env::var("RIFFDB_SEAM_SIM_EXPECT_VERSION") {
            let expected_ver: u32 = expected_ver_str
                .trim()
                .parse()
                .expect("RIFFDB_SEAM_SIM_EXPECT_VERSION must be a u32");
            assert_eq!(
                summary.trace_format_version, expected_ver,
                "SIM-004 trace_format_version mismatch on replay of seed {seed}: got {}, expected {}",
                summary.trace_format_version, expected_ver
            );
        }
        if let Ok(expected_hex) = std::env::var("RIFFDB_SEAM_SIM_EXPECT_DIGEST") {
            let trimmed = expected_hex.trim().trim_start_matches("0x");
            let expected = u64::from_str_radix(trimmed, 16)
                .expect("RIFFDB_SEAM_SIM_EXPECT_DIGEST must be hex");
            assert_eq!(
                summary.trace_digest, expected,
                "SIM-004 digest mismatch on replay of seed {seed}: got 0x{:016x}, expected 0x{:016x}",
                summary.trace_digest, expected
            );
        }
        return;
    }

    let start: u64 = std::env::var("RIFFDB_SEAM_SIM_START")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1);
    let count: u64 = std::env::var("RIFFDB_SEAM_SIM_COUNT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(100);

    let started = Instant::now();
    let workers = workers
        .max(1)
        .min(usize::try_from(count).unwrap_or(usize::MAX).max(1));
    let next_offset = AtomicU64::new(0);
    let passed = AtomicU64::new(0);
    let failed = AtomicBool::new(false);
    let first_failure: Mutex<Option<(u64, String)>> = Mutex::new(None);

    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| {
                loop {
                    if failed.load(Ordering::Acquire) {
                        break;
                    }
                    let offset = next_offset.fetch_add(1, Ordering::Relaxed);
                    if offset >= count {
                        break;
                    }
                    let seed = start.wrapping_add(offset);
                    match run_seed(seed, opts) {
                        Ok(_) => {
                            let done = passed.fetch_add(1, Ordering::Relaxed) + 1;
                            if count >= 2_000 && done.is_multiple_of(500) {
                                eprintln!(
                                    "seam-sim progress: {done}/{count} seeds ({} ms)",
                                    started.elapsed().as_millis()
                                );
                            }
                        }
                        Err(violation) => {
                            failed.store(true, Ordering::Release);
                            let mut slot = first_failure
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            if slot.is_none() {
                                *slot = Some((seed, violation.to_string()));
                            }
                            break;
                        }
                    }
                }
            });
        }
    });

    if let Some((seed, violation)) = first_failure
        .into_inner()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
    {
        eprintln!("{violation}");
        eprintln!("replay: ./scripts/seam-sim-sweep --replay {seed}");
        panic!("seam_sim violation found at seed {seed}");
    }

    println!(
        "SEAM_SIM_SWEEP_OK start={} count={} passed={} workers={} elapsed_ms={}",
        start,
        count,
        passed.load(Ordering::Acquire),
        workers,
        started.elapsed().as_millis()
    );
}
