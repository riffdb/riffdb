//! A follower makes the frames it has already received durable in one
//! storage transaction per batch, with its local acknowledgement inside that
//! transaction, and serves a causal read once the batch holding the token is
//! durable (REP-002, REP-004).
use super::causal_query_wait::{ORGANIZATION, authority, deploy, title_query};
use super::columnar_reads::{create_document, write};
use super::support::*;
use riffdb_client_rust::ApplicationValue;
use std::time::{Duration, Instant};

const WRITES: u8 = 64;
/// The first held write's document and request id, clear of the fixture's.
const FIRST_HELD: u8 = 0x10;
/// The most follower durable transactions that may make the 64 held writes
/// durable once all of them have been received: the held frame alone, the
/// first frame of the stream's header epoch (ADR-0415 decision 2), then
/// batches of up to 31 frames (the acknowledgement window less that frame)
/// and 32. The writes travel in at most 64 frames.
const MOST_TRANSACTIONS: usize = 3;

/// The follower's durable transactions on its receive path, in order: each
/// line is the application frontier that transaction made durable.
fn transactions(log: &std::path::Path) -> Vec<u64> {
    std::fs::read_to_string(log)
        .unwrap_or_default()
        .lines()
        .map(|line| line.parse().unwrap())
        .collect()
}

/// A follower makes a held backlog of 64 writes durable in at most three
/// transactions once the backlog has been delivered. A batch takes only the
/// frames the transport has already delivered and never waits for one
/// (ADR-0415 decision 1), so the test releases the hold only after the
/// follower has received every write.
// req: REP-002, REP-004
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn follower_makes_a_held_backlog_durable_in_at_most_three_transactions() {
    let fixture = Fixture::new();
    let mut initial = fixture.start("primary", None);
    stop(&mut initial);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    let module = deploy(&mut client, &admin).await;
    let caller = authority(&mut client, &admin, module).await;
    let first = write(
        &mut client,
        &caller,
        0x0a,
        ORGANIZATION,
        "first",
        [1.0, 0.0, 0.0, 0.0],
    )
    .await;
    fixture.configure_follower(lineage, &replication);
    let hold = fixture.root().join("follower-apply.hold");
    let log = fixture.root().join("follower-transactions.log");
    let received = fixture.root().join("follower-received.log");
    let mut follower = fixture.start_with_env(
        "follower",
        Some("follower"),
        &[
            ("RIFFDB_TEST_STREAM_HOLD", hold.to_str().unwrap()),
            ("RIFFDB_TEST_FOLLOWER_TRANSACTIONS", log.to_str().unwrap()),
            ("RIFFDB_TEST_STREAM_RECEIVED", received.to_str().unwrap()),
        ],
    );
    super::wait_for_commit(&fixture, &admin, first).await;

    // The follower holds the next frame it receives before applying it, so
    // every write below waits, received or in transport, behind its applier.
    std::fs::write(&hold, b"").unwrap();
    let mut last = 0;
    for id in FIRST_HELD..FIRST_HELD + WRITES {
        let request = create_document(id, ORGANIZATION, "held", [0.0, 1.0, 0.0, 0.0]);
        let response = client.execute(request, &caller).await.unwrap();
        assert_eq!(response.outcome_type, "Created");
        last = response.commit_sequence;
    }
    let held = transactions(&log);
    assert!(
        held.iter().all(|&frontier| frontier < last),
        "the held follower applied the last write: {held:?}"
    );
    // Batching takes only frames the transport has already delivered and
    // never waits for one (ADR-0415 decision 1), so the bound below holds
    // for a delivered backlog: the hold is released once the follower has
    // received every write.
    let deadline = Instant::now() + Duration::from_secs(60);
    while transactions(&received)
        .last()
        .is_none_or(|&frontier| frontier < last)
    {
        assert!(
            Instant::now() < deadline,
            "the held follower never received the last write: {:?}",
            transactions(&received)
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    std::fs::remove_file(&hold).unwrap();

    // A causal read of the last token waits for the batch holding it.
    let started = Instant::now();
    let result = fixture
        .application_client_for("follower")
        .await
        .execute_named_query(title_query(module, FIRST_HELD + WRITES - 1, last), &caller)
        .await
        .expect("the follower serves the causal read once the backlog is durable");
    assert_eq!(result.outcome, "Found");
    assert!(result.application_head >= last);
    assert_eq!(
        result.fields["document"].records[0].fields["title"],
        ApplicationValue::String("held".into())
    );
    let served = started.elapsed();
    assert!(served < Duration::from_secs(10));

    let released = transactions(&log)[held.len()..].to_vec();
    let made_durable = released
        .iter()
        .position(|&frontier| frontier >= last)
        .map(|index| index + 1)
        .unwrap_or_else(|| panic!("no transaction made the last write durable: {released:?}"));
    eprintln!(
        "{made_durable} follower durable transactions made {WRITES} held writes durable; \
         causal read served in {served:?}"
    );
    assert!(
        made_durable <= MOST_TRANSACTIONS,
        "{made_durable} follower durable transactions made {WRITES} held writes durable: \
         {released:?}"
    );

    stop(&mut follower);
    stop(&mut primary);
}
