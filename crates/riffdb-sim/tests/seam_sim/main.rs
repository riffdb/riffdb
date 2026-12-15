#![forbid(unsafe_code)]
// req: SIM-001, SIM-002, SIM-004, CPC-004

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

use std::sync::Mutex;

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

/// Environment-driven sweep and replay driver for `scripts/seam-sim-sweep` and
/// `scripts/seam-sim-teeth`.
///
/// Environment variables:
/// - `RIFFDB_SEAM_SIM_REPLAY=<u64>`: run a single seed, print its digest, and
///   optionally check `RIFFDB_SEAM_SIM_EXPECT_DIGEST=<hex>`.
/// - `RIFFDB_SEAM_SIM_START=<u64>` + `RIFFDB_SEAM_SIM_COUNT=<u64>`: run a
///   contiguous range of seeds `[start, start + count)`.
/// - `RIFFDB_SEAM_SIM_FORCE_CROSSING=1`: force pending-manifest crossing on
///   every seed in the range.
// req: SIM-001, SIM-004
#[test]
#[ignore = "invoked explicitly by scripts/seam-sim-sweep and scripts/seam-sim-teeth"]
fn seam_sim_sweep_driver() {
    let force_crossing = std::env::var("RIFFDB_SEAM_SIM_FORCE_CROSSING")
        .is_ok_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
    let opts = RunOptions {
        force_pending_manifest_crossing: force_crossing,
        perturb_fault_decision: false,
    };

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

    let mut passed = 0_u64;
    for offset in 0..count {
        let seed = start.wrapping_add(offset);
        match run_seed(seed, opts) {
            Ok(_) => passed += 1,
            Err(violation) => {
                eprintln!("{violation}");
                panic!("seam_sim violation found at seed {seed}");
            }
        }
    }
    println!(
        "SEAM_SIM_SWEEP_OK start={} count={} passed={}",
        start, count, passed
    );
}
