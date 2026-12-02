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
/// The scheduled trigger a killed daemon runs with: at real workloads a
/// standard extent fills long before 32,768 suffix transitions, so the
/// `test-fixtures` build lowers the trigger to reach a scheduled cut within
/// a few rounds. The trigger is the only thing it changes.
const LOWERED_SCHEDULED_TRANSITIONS: u64 = 512;

// req: STO-032, REC-001, REC-002
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_place_checkpoint_crash_recovers_every_acknowledged_command() -> TestResult<()> {
    // A scheduled cut is started by ordered writes alone, at a lowered
    // trigger; an on-demand one by an outbox admission that finds an
    // oversized suffix.
    for trigger in ["scheduled", "on_demand"] {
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
/// oversized suffix; a scheduled one by ordered writes alone reaching the
/// lowered transition trigger.
async fn crash_at(point: &str, trigger: &str) -> TestResult<()> {
    let mut database = Database::with_outbox("in-place-crash", Profile::Standard)?;
    let armed = format!("{point}:{trigger}");
    let mut daemon = if trigger == "scheduled" {
        database.spawn_killing_scheduled_anchor(&armed, LOWERED_SCHEDULED_TRANSITIONS)?
    } else {
        database.spawn_killing_in_place_anchor(&armed)?
    };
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

/// Sequences the retention lane of the retirement test keeps below the
/// head: more than one round, so every command of the last round stays
/// resolvable, and far fewer than a compact extent holds.
const RETAINED_SEQUENCES: u64 = 512;
/// Commands written between retirement polls, to keep checkpoints waking
/// the retention lane without outrunning it.
const IDLE_ROUND: u64 = 8;
/// Bound on the wait for retention to retire the first sealed extent.
const RETIREMENT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(300);

// req: STO-032, REC-001, REC-002
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_extent_retires_and_a_mid_extent_backup_restores() -> TestResult<()> {
    // Beside `journal_rotates_only_when_the_extent_is_full`: the same
    // compact, outbox-delivering load, with the online retention lane on.
    let mut database = Database::with_outbox_and_retention(
        "in-place-retire",
        Profile::Compact,
        RETAINED_SEQUENCES,
    )?;
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    database.write(address, WRITERS as u64, false).await?;
    // Fill extents until two have sealed by fullness, so the first is wholly
    // behind the head.
    let mut rounds = 0;
    while database.sealed_extent_names()?.len() < 2 {
        if rounds >= MAX_ROUNDS {
            return Err(failure("two fullness rotations never came"));
        }
        database.wait_for_outbox_idle(address).await?;
        database.write(address, ORDERED_PER_ROUND, false).await?;
        database.allocate(address, ALLOCATIONS_PER_ROUND).await?;
        rounds += 1;
    }
    // Then let retention catch up: under saturating writes the lane keeps
    // up with only a fraction of the write rate (WP-761), so its watermark
    // would never pass the first extent. A small round every few seconds
    // keeps checkpoints waking the lane. Physical reclamation retires whole
    // sealed extents only (ADR-0417 decision 10).
    let seen = database.sealed_extent_names()?;
    let deadline = std::time::Instant::now() + RETIREMENT_TIMEOUT;
    let retired = loop {
        let now = database.sealed_extent_names()?;
        if let Some(retired) = seen.difference(&now).next().cloned() {
            break retired;
        }
        if std::time::Instant::now() > deadline {
            let (stdout, stderr) = daemon.shutdown()?;
            let retention = stdout
                .iter()
                .chain(&stderr)
                .filter(|line| line.contains("retention") || line.contains("census"))
                .cloned()
                .collect::<Vec<_>>();
            return Err(failure(format!(
                "retention never retired one of {} sealed extents: {retention:?}",
                seen.len()
            )));
        }
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        database.write(address, IDLE_ROUND, false).await?;
    };
    // One more round lands in the active extent, which stays part full: no
    // extent seals while it is written, so the round is checkpointed in
    // place and the backup copies a live extent anchored mid-file.
    database.wait_for_outbox_idle(address).await?;
    let sealed_before = database.sealed_extent_names()?;
    let mut tail = database.write(address, ORDERED_PER_ROUND, false).await?;
    tail.extend(database.allocate(address, ALLOCATIONS_PER_ROUND).await?);
    database.wait_for_outbox_idle(address).await?;
    let backup = database.backup(address, "mid-extent").await?;
    if database
        .sealed_extent_names()?
        .difference(&sealed_before)
        .next()
        .is_some()
    {
        return Err(failure(
            "the extent filled during the mid-extent round; the backup is not mid-extent",
        ));
    }
    // The retired extent is gone from the live store, and the backup holds
    // no copy of it.
    let generation = retired
        .rsplit_once(".sealed.")
        .map_or(retired.as_str(), |(_, generation)| generation)
        .to_owned();
    let in_backup = std::fs::read_dir(&backup)?
        .filter_map(Result::ok)
        .any(|entry| {
            let name = entry.file_name().to_string_lossy().into_owned();
            name.contains(".sealed.") && name.ends_with(&generation)
        });
    if database.sealed_extent_names()?.contains(&retired) || in_backup {
        return Err(failure(format!("the retired extent {retired} came back")));
    }
    let (_, stderr) = daemon.shutdown()?;
    let census = SpareCensus::parse(&stderr)?;
    if census.get("rotations_fullness")? == 0
        || census.get("rotations_reanchor")? != 0
        || census.get("rotation_waits")? != 0
        || census.get("in_place_on_demand")? == 0
    {
        return Err(failure(format!(
            "the journal rotated other than at fullness: {census:?}"
        )));
    }

    // The mid-extent backup restores into a fresh directory, recovers every
    // command of the last round with its original result, and serves new
    // writes and deliveries.
    let mut restored = database.restored_from(&backup, "in-place-restored")?;
    let daemon = restored.spawn(None)?;
    let address = daemon.address()?;
    restored.verify_recovered(address, &tail).await?;
    let more = restored.write(address, ORDERED_PER_ROUND, false).await?;
    restored.verify_recovered(address, &more).await?;
    restored.wait_for_outbox_idle(address).await?;
    daemon.shutdown()?;

    // The source still serves the same commands after its backup.
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.verify_recovered(address, &tail).await?;
    daemon.shutdown()?;
    Ok(())
}
