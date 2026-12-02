#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Real-daemon proof of ADR-0417 decisions 3, 5 and 7: an in-place
//! checkpoint's anchored header follows its durable redb commit, and a crash
//! on either side of that header recovers every acknowledged command exactly
//! once. The journal rotates only when its extent is full.
// req: STO-032, REC-001, REC-002
#[allow(
    dead_code,
    reason = "each journal daemon test uses part of the shared harness"
)]
#[path = "journal_daemon_support.rs"]
mod support;

use support::*;

/// Ordered commands written before each round's allocations: past the
/// 256-transition source bound, so the outbox admission that follows
/// checkpoints the suffix in place.
const ORDERED_PER_ROUND: u64 = 320;
/// Allocations per round; each emits one event the outbox delivers.
const ALLOCATIONS_PER_ROUND: u64 = 64;
/// Bound on the rounds of one load phase.
const MAX_ROUNDS: usize = 200;

// req: STO-032, REC-001, REC-002
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_place_checkpoint_crash_recovers_every_acknowledged_command() -> TestResult<()> {
    // A scheduled in-place checkpoint needs 32,768 suffix transitions or
    // 128 MiB within one extent; at this workload's frame size a standard
    // extent fills and rotates first, so only on-demand cuts are killed here.
    for trigger in ["on_demand"] {
        for point in [
            "abort_before_commit",
            "abort_before_header",
            "abort_during_header",
            "abort_after_header",
        ] {
            crash_at(point, trigger)
                .await
                .map_err(|error| failure(format!("{point} ({trigger}): {error}")))?;
        }
    }
    Ok(())
}

/// Kills the first in-place checkpoint with `trigger` at `point`. An
/// on-demand checkpoint is started by an outbox admission that finds an
/// oversized suffix; a scheduled one by ordered writes alone reaching
/// 32,768 suffix transitions.
async fn crash_at(point: &str, trigger: &str) -> TestResult<()> {
    let mut database = Database::with_outbox("in-place-crash", Profile::Standard)?;
    let mut daemon = database.spawn_killing_in_place_anchor(&format!("{point}:{trigger}"))?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    let mut acknowledged = database.write(address, WRITERS as u64, false).await?;
    let mut written = 0;
    while !daemon.exited() {
        if written >= MAX_LOAD_COMMANDS {
            return Err(failure("no in-place checkpoint reached the kill point"));
        }
        acknowledged.extend(database.write(address, ORDERED_PER_ROUND, true).await?);
        written += ORDERED_PER_ROUND;
        if trigger == "on_demand" {
            acknowledged.extend(
                database
                    .allocate_until_failure(address, ALLOCATIONS_PER_ROUND)
                    .await?,
            );
            written += ALLOCATIONS_PER_ROUND;
        }
    }
    let status = daemon.wait_for_exit(PROCESS_STOP_TIMEOUT)?;
    if status.success() {
        return Err(failure(
            "the daemon exited cleanly instead of at its kill point",
        ));
    }
    // The checkpoint was in place: nothing rotated or sealed.
    if database.sealed_extents()? != 0 || database.checkpoint_extent().exists() {
        return Err(failure("the killed checkpoint rotated the journal"));
    }
    for reopen in 1..=2 {
        let daemon = database.spawn(None)?;
        let address = daemon.address()?;
        // Every acknowledged command replays its original result: none is
        // lost, and none replays twice under a new sequence.
        database.verify_recovered(address, &acknowledged).await?;
        // With the outbox idle, no drain runs while the ordered writes grow
        // the suffix past the source bound.
        database.wait_for_outbox_idle(address).await?;
        acknowledged.extend(database.write(address, ORDERED_PER_ROUND, false).await?);
        acknowledged.extend(database.allocate(address, ALLOCATIONS_PER_ROUND).await?);
        database.verify_recovered(address, &acknowledged).await?;
        let (_, stderr) = daemon.shutdown()?;
        let census = SpareCensus::parse(&stderr)?;
        if census.rotations()? != 0 {
            return Err(failure(format!(
                "reopen {reopen} rotated a journal that was not full: {census:?}"
            )));
        }
    }
    Ok(())
}

// req: STO-032, REC-001, PERF-008
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn journal_rotates_only_when_the_extent_is_full() -> TestResult<()> {
    // Compact extents fill in a few thousand frames, so load with on-demand
    // checkpoints between rotations reaches several of each.
    let mut database = Database::with_outbox("in-place-fullness", Profile::Compact)?;
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    let mut acknowledged = database.write(address, WRITERS as u64, false).await?;
    // One round is a small fraction of a compact extent: it checkpoints in
    // place and never rotates.
    acknowledged.extend(database.write(address, ORDERED_PER_ROUND, false).await?);
    acknowledged.extend(database.allocate(address, ALLOCATIONS_PER_ROUND).await?);
    if database.sealed_extents()? != 0 || database.checkpoint_extent().exists() {
        return Err(failure(
            "an on-demand checkpoint rotated an extent that was not full",
        ));
    }
    let mut rounds = 1;
    while database.sealed_extents()? < 2 {
        if rounds >= MAX_ROUNDS {
            return Err(failure("two fullness rotations never came"));
        }
        // With the outbox idle, no drain runs while the ordered writes grow
        // the suffix past the source bound.
        database.wait_for_outbox_idle(address).await?;
        acknowledged.extend(database.write(address, ORDERED_PER_ROUND, false).await?);
        acknowledged.extend(database.allocate(address, ALLOCATIONS_PER_ROUND).await?);
        rounds += 1;
    }
    database.verify_recovered(address, &acknowledged).await?;
    let (_, stderr) = daemon.shutdown()?;
    let census = SpareCensus::parse(&stderr)?;
    let rotations = census.get("rotations_fullness")?;
    let in_place = census.get("in_place_on_demand")?;
    // Every rotation was by fullness, and several in-place checkpoints ran
    // within each extent before it filled.
    if rotations < 2
        || census.get("rotations_reanchor")? != 0
        || in_place < 2 * rotations
        || census.get("rotation_waits")? != 0
    {
        return Err(failure(format!(
            "the journal rotated other than at fullness: {census:?}"
        )));
    }
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.verify_recovered(address, &acknowledged).await?;
    daemon.shutdown()?;
    Ok(())
}
