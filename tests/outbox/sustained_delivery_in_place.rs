#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Real-daemon proof of ADR-0417 decisions 1, 2 and 9: while the durable
//! local outbox delivers beside ordered writers, every outbox admission that
//! finds a suffix past the 256-transition source bound checkpoints it in
//! place. The journal rotates only when its extent is full, so sustained
//! delivery never seals an extent, never fills a spare, and loses no
//! acknowledged command.
//!
//! The consumer variant ADR-0417's Checks name stays lib-level
//! (`sustained_consumer_delivery_never_rotates_the_journal` in
//! `riffdb-storage-redb`). An event-consumer transition reaches the store
//! through the same attributed-write admission as the outbox transition this
//! test drives, and the drain's choice (materialize under the lease, or yield
//! to an in-place checkpoint) depends only on that admission and the suffix
//! it finds, never on which daemon lane called it. A daemon-level consumer
//! would add a client-paced acknowledgement loop over gRPC and reach no other
//! storage path. ADR-0418 (WP-1012) journals both transitions and removes
//! this drain.
// req: STO-032, REC-001, OUT-001, EFF-002
#[allow(
    dead_code,
    reason = "each journal daemon test uses part of the shared harness"
)]
#[path = "../storage_recovery/journal_daemon_support.rs"]
mod support;

use support::*;

/// Ordered commands written before each round's allocations: past the
/// 256-transition source bound, so the outbox admission that follows finds
/// an oversized suffix and checkpoints it on demand.
const ORDERED_PER_ROUND: u64 = 320;
/// Allocations per round; each emits one event the outbox delivers.
const ALLOCATIONS_PER_ROUND: u64 = 64;
/// Load rounds: each forces at least one on-demand checkpoint.
const ROUNDS: usize = 8;

// req: STO-032, REC-001, OUT-001, EFF-002
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sustained_outbox_delivery_never_rotates_the_journal() -> TestResult<()> {
    let mut database = Database::with_outbox("in-place-outbox", Profile::Standard)?;
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    // The budgets each writer allocates from.
    let mut acknowledged = database.write(address, WRITERS as u64, false).await?;
    for round in 0..ROUNDS {
        // With the outbox idle, no drain runs while the ordered writes grow
        // the suffix past the source bound.
        database.wait_for_outbox_idle(address).await?;
        acknowledged.extend(database.write(address, ORDERED_PER_ROUND, false).await?);
        acknowledged.extend(database.allocate(address, ALLOCATIONS_PER_ROUND).await?);
        // An on-demand rotation would seal the extent it leaves.
        if database.sealed_extents()? != 0 || database.checkpoint_extent().exists() {
            return Err(failure(format!(
                "round {round}: outbox delivery rotated the journal ({} sealed extents)",
                database.sealed_extents()?
            )));
        }
    }
    // Every emitted event is delivered.
    database.wait_for_outbox_idle(address).await?;
    database.verify_recovered(address, &acknowledged).await?;
    let (stdout, stderr) = daemon.shutdown()?;
    let census = SpareCensus::parse(&stderr)?;
    if census.rotations()? != 0
        || census.get("rotation_waits")? != 0
        || census.get("fill_refusals")? != 0
    {
        return Err(failure(format!(
            "outbox delivery rotated or filled a spare: {census:?}"
        )));
    }
    let on_demand = census.get("in_place_on_demand")?;
    if on_demand < 4 || checkpoint_starts(&stdout)? < on_demand {
        return Err(failure(format!(
            "the outbox did not checkpoint its oversized suffixes in place: {census:?}"
        )));
    }
    if database.sealed_extents()? != 0 {
        return Err(failure("a clean close sealed an extent"));
    }
    // Reopen recovers from the in-place anchor and replays every command.
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.verify_recovered(address, &acknowledged).await?;
    daemon.shutdown()?;
    Ok(())
}
