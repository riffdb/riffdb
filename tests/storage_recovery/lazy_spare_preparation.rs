#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Real-daemon proof of ADR-0317 Amendments 1 and 2 as amended by ADR-0417:
//! a journal spare extent is prepared only once the active extent's fullness
//! reaches a quarter, is paced to be ready before the rotation that consumes
//! it, and a crash anywhere in a paced preparation loses no acknowledged
//! command. A failed fill refuses one admission instead of fencing the store,
//! and preparation never waits for an in-flight checkpoint to read progress.
// req: STO-032, REC-001, PERF-008
#[allow(
    dead_code,
    reason = "each journal daemon test uses part of the shared harness"
)]
#[path = "journal_daemon_support.rs"]
mod support;

use support::*;

// req: STO-032, REC-001, PERF-008
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fresh_database_first_deploy_prepares_no_spare_extent() -> TestResult<()> {
    let mut database = Database::new("lazy-spare-first-deploy", Profile::Standard)?;

    // Bootstrap and the first deploy write a few dozen transitions, far below
    // a quarter of extent fullness: nothing is zero-filled.
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    database.assert_no_spare_or_scratch("after the first deploy")?;
    let (stdout, stderr) = daemon.shutdown()?;
    database.assert_no_spare_or_scratch("after a clean close")?;
    let census = SpareCensus::parse(&stderr)?;
    if census.get("started")? != 0 || census.get("maintenance_jobs")? != 0 {
        return Err(failure(format!(
            "bootstrap and the first deploy entered extent maintenance: {census:?}"
        )));
    }
    if checkpoint_starts(&stdout)? != 0 || census.rotations()? != 0 {
        return Err(failure(
            "the first deploy checkpointed or rotated the journal",
        ));
    }

    // Load past a quarter of extent fullness publishes a spare before the
    // rotation that will consume it.
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.assert_no_spare_or_scratch("after reopening")?;
    let mut acknowledged = Vec::new();
    database
        .load_until(
            address,
            |database| Ok(database.spare().is_file()),
            &mut acknowledged,
        )
        .await?;
    if database.sealed_extents()? != 0 {
        return Err(failure(
            "the journal rotated before the spare was published",
        ));
    }
    let (_, stderr) = daemon.shutdown()?;
    let census = SpareCensus::parse(&stderr)?;
    if census.get("started")? != 1
        || census.get("prepared")? != 1
        || census.get("rotation_waits")? != 0
        || census.get("min_start_progress_ppm")? < QUARTER_PROGRESS
    {
        return Err(failure(format!(
            "load past a quarter did not prepare exactly one spare at the threshold: {census:?}"
        )));
    }
    if census.rotations()? != 0 {
        return Err(failure(format!(
            "the journal rotated before the spare was used: {census:?}"
        )));
    }
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.verify_recovered(address, &acknowledged).await?;
    daemon.shutdown()?;
    Ok(())
}

// req: STO-032, REC-001, PERF-008
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sustained_writes_never_rotate_onto_an_unprepared_spare() -> TestResult<()> {
    // At the test clients' maximum rate, through at least four rotations,
    // every rotation consumes a published spare.
    let mut database = Database::new("lazy-spare-sustained", Profile::Compact)?;
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    let mut acknowledged = Vec::new();
    database
        .load_until(
            address,
            |database| Ok(database.sealed_extents()? >= 5),
            &mut acknowledged,
        )
        .await?;
    let (_, stderr) = daemon.shutdown()?;
    let census = SpareCensus::parse(&stderr)?;
    let rotations = census.get("rotations_fullness")?;
    if rotations < 4
        || census.get("rotation_waits")? != 0
        || census.get("prepared")? < 4
        || census.get("min_start_progress_ppm")? < QUARTER_PROGRESS
    {
        return Err(failure(format!(
            "{rotations} fullness rotations did not all consume a published spare: {census:?}"
        )));
    }

    // Control: the first preparation is held at a test-fixtures hook, so the
    // first rotation finds no spare, completes one synchronously, and counts
    // one wait. No acknowledged command is lost.
    let mut database = Database::new("lazy-spare-held", Profile::Compact)?;
    let daemon = database.spawn(Some("hold_first"))?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    let mut acknowledged = Vec::new();
    database
        .load_until(
            address,
            |database| Ok(database.sealed_extents()? >= 2),
            &mut acknowledged,
        )
        .await?;
    let (_, stderr) = daemon.shutdown()?;
    let census = SpareCensus::parse(&stderr)?;
    if census.rotations()? < 2
        || census.get("rotation_waits")? != 1
        || census.get("waits_fullness")? != 1
    {
        return Err(failure(format!(
            "a held preparation did not make exactly one rotation wait: {census:?}"
        )));
    }
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.verify_recovered(address, &acknowledged).await?;
    daemon.shutdown()?;
    Ok(())
}

// req: STO-032, REC-001, PERF-008
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn crash_during_paced_spare_preparation_recovers_and_reprepares_at_threshold()
-> TestResult<()> {
    for point in [
        "abort_in_pause",
        "abort_between_chunks",
        "abort_before_header",
        "abort_before_publication_sync",
    ] {
        crash_at(point)
            .await
            .map_err(|error| failure(format!("{point}: {error}")))?;
    }
    Ok(())
}

async fn crash_at(point: &str) -> TestResult<()> {
    let mut database = Database::new("lazy-spare-crash", Profile::Compact)?;
    let mut daemon = database.spawn(Some(point))?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    // Load until the armed preparation kills the process.
    let mut acknowledged = Vec::new();
    let mut written = 0;
    while !daemon.exited() {
        if written >= MAX_LOAD_COMMANDS {
            return Err(failure(
                "the armed preparation never reached its kill point",
            ));
        }
        acknowledged.extend(database.write(address, ROUND_COMMANDS, true).await?);
        written += ROUND_COMMANDS;
    }
    let status = daemon.wait_for_exit(PROCESS_STOP_TIMEOUT)?;
    if status.success() {
        return Err(failure(
            "the daemon exited cleanly instead of at its kill point",
        ));
    }
    if acknowledged.is_empty() {
        return Err(failure("no command was acknowledged before the crash"));
    }
    database.assert_killed_at(point)?;

    for reopen in 1..=2 {
        let daemon = database.spawn(None)?;
        let address = daemon.address()?;
        // Recovery deletes any scratch or spare before the writer opens, and
        // the next preparation waits for the threshold again.
        database.assert_no_spare_or_scratch(&format!("reopen {reopen} before writes"))?;
        database.verify_recovered(address, &acknowledged).await?;
        database
            .load_until(
                address,
                |database| Ok(database.spare().is_file()),
                &mut acknowledged,
            )
            .await?;
        database.verify_recovered(address, &acknowledged).await?;
        let (_, stderr) = daemon.shutdown()?;
        let census = SpareCensus::parse(&stderr)?;
        if census.get("started")? == 0 || census.get("min_start_progress_ppm")? < QUARTER_PROGRESS {
            return Err(failure(format!(
                "reopen {reopen} prepared below a quarter of extent fullness: {census:?}"
            )));
        }
    }
    Ok(())
}

/// The client side of one failed fill: at least one refused submission, each
/// a typed retryable storage refusal, never an unknown outcome. Every
/// refused command then committed afresh under its own key.
fn assert_retryable_refusals(refusals: &[Refusal]) -> TestResult<()> {
    if refusals.is_empty() {
        return Err(failure("the failed fill refused no admission"));
    }
    if let Some(refusal) = refusals
        .iter()
        .find(|refusal| **refusal != Refusal::StorageUnavailable)
    {
        return Err(failure(format!(
            "a failed fill was refused as {refusal:?}, not a retryable storage refusal: \
             {refusals:?}"
        )));
    }
    Ok(())
}

// req: STO-032, REC-001, PERF-008
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_spare_fill_refuses_one_admission_and_keeps_serving() -> TestResult<()> {
    // The threshold preparation is held until a fullness rotation needs it,
    // then fails, and the rotation's own unpaced fill fails once too. The
    // rotation refuses that one admission with a typed retryable error; the
    // store is not fenced and keeps serving every later request.
    let mut database = Database::new("lazy-spare-inline-failure", Profile::Compact)?;
    let daemon = database.spawn(Some("hold_first_fail_inline"))?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    let mut acknowledged = Vec::new();
    let mut refusals = Vec::new();
    let mut written = 0;
    while database.sealed_extents()? < 2 {
        if written >= MAX_LOAD_COMMANDS {
            return Err(failure(format!(
                "two rotations not reached after {written} commands: {refusals:?}"
            )));
        }
        let submitted = database
            .write_retrying_refusals(address, ROUND_COMMANDS)
            .await?;
        acknowledged.extend(submitted.acknowledged);
        refusals.extend(submitted.refusals);
        written += ROUND_COMMANDS;
    }
    assert_retryable_refusals(&refusals)?;
    // Reads still serve: every acknowledged command replays without reopen.
    database.verify_recovered(address, &acknowledged).await?;
    let (_, stderr) = daemon.shutdown()?;
    let census = SpareCensus::parse(&stderr)?;
    if census.get("fill_refusals")? != 1
        || census.get("failed")? < 2
        || census.get("prepared")? < 1
        || census.get("waits_fullness")? < 1
    {
        return Err(failure(format!(
            "an in-line fill failure did not refuse exactly one admission: {census:?}"
        )));
    }
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.verify_recovered(address, &acknowledged).await?;
    daemon.shutdown()?;
    Ok(())
}

// req: STO-032, REC-001, PERF-008
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stale_progress_never_delays_spare_preparation() -> TestResult<()> {
    // The first checkpoint, the first fullness rotation of a compact extent,
    // is held at a test-fixtures hook, so its extent stays at the checkpoint
    // name until the test releases it.
    let mut database = Database::new("lazy-spare-stale-progress", Profile::Compact)?;
    let daemon = database.spawn(Some("hold_first_checkpoint"))?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    let mut acknowledged = Vec::new();
    let mut to_rotation = 0;
    while !database.checkpoint_extent().is_file() {
        if to_rotation >= MAX_LOAD_COMMANDS {
            return Err(failure("the first rotation never came"));
        }
        acknowledged.extend(database.write(address, ROUND_COMMANDS, false).await?);
        to_rotation += ROUND_COMMANDS;
    }
    // Writes now fill the new active extent while the checkpoint is in
    // flight. Past a quarter of its fullness, and well before its rotation,
    // preparation must start without waiting for the checkpoint.
    let bound = to_rotation * 3 / 4;
    let mut written = 0;
    while !database.spare().exists() && !database.scratch_spare().exists() {
        if !database.checkpoint_extent().is_file() {
            return Err(failure("the held checkpoint installed"));
        }
        if written >= bound {
            return Err(failure(format!(
                "no preparation started in {written} commands (three quarters of the \
                 {to_rotation} that rotated) while the checkpoint was held"
            )));
        }
        acknowledged.extend(database.write(address, ROUND_COMMANDS, false).await?);
        written += ROUND_COMMANDS;
    }
    if !database.checkpoint_extent().is_file() {
        return Err(failure(
            "preparation started only once the checkpoint was no longer held",
        ));
    }
    write_protected_file(&database.checkpoint_release(), b"release\n")?;
    database
        .load_until(
            address,
            |database| Ok(database.sealed_extents()? >= 1),
            &mut acknowledged,
        )
        .await?;
    database.verify_recovered(address, &acknowledged).await?;
    let (_, stderr) = daemon.shutdown()?;
    let census = SpareCensus::parse(&stderr)?;
    if census.get("started")? < 2 || census.get("min_start_progress_ppm")? < QUARTER_PROGRESS {
        return Err(failure(format!(
            "preparation started below a quarter of fullness: {census:?}"
        )));
    }
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.verify_recovered(address, &acknowledged).await?;
    daemon.shutdown()?;
    Ok(())
}
