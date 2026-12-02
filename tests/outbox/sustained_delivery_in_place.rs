#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Real-daemon proof of ADR-0417 decisions 1, 2 and 9: while the durable
//! local outbox delivers beside ordered writers, every outbox admission that
//! finds a suffix past the 256-transition source bound checkpoints it in
//! place. The journal rotates only when its extent is full, so sustained
//! delivery never rotates on demand, never waits on or fills a spare, and
//! delivers every event exactly once.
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

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use riffdb_proto::v1;
use support::*;

/// The ordered-write rate ADR-0417's Checks name, paced across
/// [`ORDERED_CLIENTS`] clients.
const ORDERED_RATE_PER_SECOND: u64 = 2_000;
const ORDERED_CLIENTS: u64 = 16;
/// Ordered writes between two allocations: past the 256-transition source
/// bound, so each delivery's admission finds an oversized suffix.
const ORDERED_PER_DELIVERY: u64 = 320;
/// Ordered writes in all: enough for well over 200 such drain turns.
const ORDERED_COMMANDS: u64 = 224 * ORDERED_PER_DELIVERY;
/// Drain turns that find an oversized suffix and checkpoint it in place.
const MIN_ON_DEMAND_CHECKPOINTS: u64 = 200;
/// The ordered-write rate a debug build must still reach. The release
/// profile's 2,000 per second is proven by ADR-0417's C3D perf gate, which
/// runs the perf-surface outbox variant at 32 clients.
const DEBUG_MIN_ORDERED_RATE: f64 = 100.0;
/// Each paced client reconnects this often, as a long-running application
/// would, rather than holding one connection for the whole load.
const CONNECTION_LIFETIME: Duration = Duration::from_secs(60);
/// After reopen, every allocation and every this-many-th ordered write
/// replays its original commit.
const REPLAY_STRIDE: usize = 64;

/// Paced ordered writes on `ORDERED_CLIENTS` clients: client `c` writes
/// indexes `first + c`, `first + c + ORDERED_CLIENTS`, ...
async fn ordered_writes(
    address: SocketAddr,
    metadata: riffdb_client_rust::CallMetadata,
    first: u64,
    progress: Arc<tokio::sync::watch::Sender<u64>>,
) -> TestResult<Vec<Acknowledged>> {
    let period = Duration::from_micros(1_000_000 * ORDERED_CLIENTS / ORDERED_RATE_PER_SECOND);
    let mut tasks = Vec::new();
    for client_index in 0..ORDERED_CLIENTS {
        let metadata = metadata.clone();
        let progress = Arc::clone(&progress);
        let mut client = connect(address).await?;
        tasks.push(tokio::spawn(async move {
            let mut acknowledged = Vec::new();
            let mut tick = tokio::time::interval(period);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut index = first + client_index;
            let mut connected = Instant::now();
            while index < first + ORDERED_COMMANDS {
                tick.tick().await;
                if connected.elapsed() > CONNECTION_LIFETIME {
                    client = connect(address).await?;
                    connected = Instant::now();
                }
                acknowledged
                    .push(committed(&mut client, Workload::Create, index, &metadata).await?);
                progress.send_modify(|written| *written += 1);
                index += ORDERED_CLIENTS;
            }
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(acknowledged)
        }));
    }
    let mut acknowledged = Vec::new();
    for task in tasks {
        acknowledged.extend(task.await??);
    }
    Ok(acknowledged)
}

/// One allocation, so one event to deliver, after every
/// [`ORDERED_PER_DELIVERY`] acknowledged ordered writes, until those end:
/// allocation `n` uses index `first + n` and budget `n % WRITERS`.
async fn allocations(
    address: SocketAddr,
    metadata: riffdb_client_rust::CallMetadata,
    first: u64,
    mut progress: tokio::sync::watch::Receiver<u64>,
) -> TestResult<Vec<Acknowledged>> {
    let mut client = connect(address).await?;
    let mut connected = Instant::now();
    let mut acknowledged = Vec::new();
    let mut index = first;
    let mut next = ORDERED_PER_DELIVERY;
    // The sender drops when the ordered writes end.
    while progress.wait_for(|written| *written >= next).await.is_ok() {
        if connected.elapsed() > CONNECTION_LIFETIME {
            client = connect(address).await?;
            connected = Instant::now();
        }
        acknowledged.push(committed(&mut client, Workload::Allocate, index, &metadata).await?);
        index += 1;
        next += ORDERED_PER_DELIVERY;
    }
    Ok(acknowledged)
}

async fn committed(
    client: &mut riffdb_client_rust::RiffDbClient,
    workload: Workload,
    index: u64,
    metadata: &riffdb_client_rust::CallMetadata,
) -> TestResult<Acknowledged> {
    let (status, commit_sequence) = rpc(
        "paced command",
        execute(client, workload, index, one_attempt(), metadata),
    )
    .await?;
    if status != v1::execute_command_response::CompletionStatus::Committed as i32 {
        return Err(failure(format!(
            "new {workload:?} command {index} completed as {status}"
        )));
    }
    Ok(Acknowledged {
        workload,
        index,
        commit_sequence,
    })
}

/// Every allocation's event is in the local archive once, with its own
/// payload, and the archive holds nothing else.
fn delivered_exactly_once(
    database: &Database,
    incarnation: u64,
    allocations: &[Acknowledged],
) -> TestResult<()> {
    let (archive, binding) = database.archive()?;
    let records = archive.observation()?.records();
    if records != u64::try_from(allocations.len())? {
        return Err(failure(format!(
            "the archive holds {records} records for {} allocations",
            allocations.len()
        )));
    }
    for entry in allocations {
        // Each allocation emits one event, ordinal 0 of its commit.
        let mut key = [0; 36];
        key[..16].copy_from_slice(binding.as_bytes());
        key[16..24].copy_from_slice(&incarnation.to_be_bytes());
        key[24..32].copy_from_slice(&entry.commit_sequence.to_be_bytes());
        let record = archive.read(&key)?.ok_or_else(|| {
            failure(format!(
                "allocation {} at sequence {} was never delivered",
                entry.index, entry.commit_sequence
            ))
        })?;
        let matter_id = allocation(entry.index).matter_id;
        if !record
            .event()
            .payload_encoded()
            .windows(matter_id.len())
            .any(|window| window == matter_id)
        {
            return Err(failure(format!(
                "the event at sequence {} does not carry allocation {}'s matter",
                entry.commit_sequence, entry.index
            )));
        }
    }
    Ok(())
}

// req: STO-032, REC-001, OUT-001, EFF-002
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sustained_outbox_delivery_never_rotates_the_journal() -> TestResult<()> {
    let mut database = Database::with_outbox("in-place-outbox", Profile::Standard)?;
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.bootstrap_and_deploy(address).await?;
    // The budgets each allocation writer allocates from.
    let mut acknowledged = database.write(address, WRITERS as u64, false).await?;
    database.wait_for_outbox_idle(address).await?;
    // Ordered writes at the paced rate, and allocations beside them whose
    // events the outbox delivers while the suffix keeps growing past the
    // source bound.
    let metadata = database.authenticated()?;
    let ordered_first = database.next_command;
    database.next_command += ORDERED_COMMANDS;
    let (progress, watched) = tokio::sync::watch::channel(0);
    let allocating = tokio::spawn(allocations(
        address,
        metadata.clone(),
        database.next_allocation,
        watched,
    ));
    let started = Instant::now();
    let ordered = ordered_writes(address, metadata, ordered_first, Arc::new(progress)).await;
    let elapsed = started.elapsed();
    let ordered = match ordered {
        Ok(ordered) => ordered,
        Err(error) => {
            eprintln!("sustained-outbox: failed after {elapsed:?}: {error}");
            let _ = allocating.await;
            eprintln!("sustained-outbox: daemon tail: {}", daemon.tail());
            match daemon.shutdown() {
                Ok((stdout, stderr)) => {
                    for line in stdout.iter().chain(&stderr) {
                        if line.contains("census") || line.contains("stages") {
                            eprintln!("sustained-outbox: {line}");
                        }
                    }
                }
                Err(shutdown) => eprintln!("sustained-outbox: shutdown failed: {shutdown}"),
            }
            return Err(error);
        }
    };
    let allocated = allocating.await??;
    database.next_allocation += u64::try_from(allocated.len())?;
    let rate = ordered.len() as f64 / elapsed.as_secs_f64();
    eprintln!(
        "sustained-outbox: {} ordered writes in {elapsed:?} ({rate:.0} per second, \
         target {ORDERED_RATE_PER_SECOND}) beside {} allocations",
        ordered.len(),
        allocated.len()
    );
    let floor = if cfg!(debug_assertions) {
        DEBUG_MIN_ORDERED_RATE
    } else {
        0.9 * ORDERED_RATE_PER_SECOND as f64
    };
    if rate < floor {
        return Err(failure(format!(
            "ordered writes reached {rate:.0} per second, under {floor:.0}"
        )));
    }
    // Every emitted event is delivered.
    database.wait_for_outbox_idle(address).await?;
    let incarnation = database.stats(address).await?.history_incarnation;
    let (stdout, stderr) = daemon.shutdown()?;
    let census = SpareCensus::parse(&stderr)?;
    eprintln!("sustained-outbox: {census:?}");
    // The test build's 40 MiB standard extents fill under this load, so
    // the journal rotates, but only at fullness and never waiting on a spare.
    if census.get("rotations_reanchor")? != 0
        || census.get("rotation_waits")? != 0
        || census.get("fill_refusals")? != 0
        || u64::try_from(database.sealed_extents()?)? > census.get("rotations_fullness")?
    {
        return Err(failure(format!(
            "outbox delivery rotated the journal other than at fullness or waited on a \
             spare: {census:?}"
        )));
    }
    let on_demand = census.get("in_place_on_demand")?;
    if on_demand < MIN_ON_DEMAND_CHECKPOINTS || checkpoint_starts(&stdout)? < on_demand {
        return Err(failure(format!(
            "fewer than {MIN_ON_DEMAND_CHECKPOINTS} drain turns checkpointed an oversized \
             suffix in place: {census:?}"
        )));
    }
    delivered_exactly_once(&database, incarnation, &allocated)?;
    // Reopen recovers from the in-place anchor and replays every allocation
    // and a stride of the ordered writes.
    acknowledged.extend(ordered.into_iter().step_by(REPLAY_STRIDE));
    acknowledged.extend(allocated);
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database.verify_recovered(address, &acknowledged).await?;
    daemon.shutdown()?;
    Ok(())
}
