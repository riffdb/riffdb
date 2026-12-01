//! Replication delivery never waits on an acknowledgement (ADR-0416): a
//! stream outlives the request deadline, and a sparsely written database's
//! applied frontier keeps tracking the primary while an acknowledgement turn
//! of its follower is in flight at the source.
use super::causal_query_wait::{ORGANIZATION, authority, deploy};
use super::columnar_reads::write;
use super::support::*;
use riffdb_client_rust::{CallMetadata, v1};
use std::time::{Duration, Instant};

/// Sparse writes, one every [`SPARSE_INTERVAL`]: together they span well
/// past the 30 seconds after which the follower used to end its stream.
const SPARSE_WRITES: u8 = 24;
const SPARSE_INTERVAL: Duration = Duration::from_secs(2);
/// The longest the follower's applied frontier may trail one sparse write.
const TRACKING_BOUND: Duration = Duration::from_secs(5);
/// The first sparse write's document and request id.
const FIRST_SPARSE: u8 = 0x30;

/// Waits at most `bound` for the follower's applied frontier to reach
/// `expected`, and returns how long it took, or the frontier it saw.
async fn applied_within(
    fixture: &Fixture,
    metadata: &CallMetadata,
    expected: u64,
    bound: Duration,
) -> Result<Duration, Option<u64>> {
    let mut reader = fixture.client("follower").await;
    let started = Instant::now();
    let mut observed = None;
    while started.elapsed() < bound {
        let stats = reader
            .stats(
                v1::StatsRequest {
                    request_id: request_id(96),
                },
                metadata,
            )
            .await
            .unwrap();
        observed = stats.last_commit_sequence;
        if observed.is_some_and(|value| value >= expected) {
            return Ok(started.elapsed());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Err(observed)
}

// req: REP-003, REP-006
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sparse_database_keeps_tracking_while_an_acknowledgement_turn_is_in_flight() {
    let fixture = Fixture::new();
    let mut initial = fixture.start("primary", None);
    stop(&mut initial);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    // Every paced acknowledgement turn rests for its whole lifetime and the
    // first rest is announced, so a turn stays in flight without timing.
    let mut primary =
        fixture.start_with_env("primary", None, &[("RIFFDB_TEST_ACK_PACING_REST", "hold")]);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    let module = deploy(&mut client, &admin).await;
    let caller = authority(&mut client, &admin, module).await;
    fixture.configure_follower(lineage, &replication);
    let mut follower = fixture.start("follower", Some("follower"));

    // Writes until the follower's acknowledgements reach a paced turn,
    // which then rests at the source for the rest of the test.
    let mut id = 0x0a;
    let first = write(&mut client, &caller, id, ORGANIZATION, "warm", [1.0, 0.0, 0.0, 0.0]).await;
    super::wait_for_commit(&fixture, &admin, first).await;
    for _ in 0..8 {
        id += 1;
        eprintln!("warm write {id}");
        let last = write(&mut client, &caller, id, ORGANIZATION, "warm", [1.0, 0.0, 0.0, 0.0]).await;
        super::wait_for_commit(&fixture, &admin, last).await;
    }
    primary
        .wait_for_readiness("riffdbd-test-ack-resting-v1", STARTUP_TIMEOUT)
        .unwrap();

    // Sparse writes past the 30-second mark: each one must reach the
    // follower's applied frontier within the bound, whatever the in-flight
    // acknowledgement turn does.
    let started = Instant::now();
    let mut lags = Vec::new();
    for id in FIRST_SPARSE..FIRST_SPARSE + SPARSE_WRITES {
        // The interval spaces the writes; it synchronizes nothing.
        tokio::time::sleep(SPARSE_INTERVAL).await;
        eprintln!("sparse write {id} at {:?}", started.elapsed());
        let sequence =
            write(&mut client, &caller, id, ORGANIZATION, "sparse", [0.0, 1.0, 0.0, 0.0]).await;
        match applied_within(&fixture, &admin, sequence, TRACKING_BOUND).await {
            Ok(lag) => lags.push(lag),
            Err(observed) => panic!(
                "{:?} into the sparse writes the follower's applied frontier stalled at \
                 {observed:?} behind commit {sequence} for {TRACKING_BOUND:?}; lags so far: \
                 {lags:?}",
                started.elapsed()
            ),
        }
    }
    eprintln!(
        "{SPARSE_WRITES} sparse writes over {:?}; follower lags {lags:?}",
        started.elapsed()
    );

    stop(&mut follower);
    stop(&mut primary);
}
