//! Follower apply capacity: an already-published backlog is shipped as bounded
//! multi-transaction frames, so the follower spends at most one durable
//! storage transaction per frame rather than one per source transaction.
use super::{oracle, proxy, support::*, wait_for_commit, workload};

// A follower that applies one source transaction per durable local commit is
// capped by its device's flush latency, well below a primary that group-commits
// (measured: two flushes per transaction, about 55 transactions/s, against a
// primary emitting 68). The proof is the frame count over the public stream,
// not a wall-clock rate: no frame costs more than one follower storage
// transaction (a batch of frames already received costs one), and the backlog below is fully published before the follower
// reconnects, so how it is framed does not depend on scheduling.
// req: REP-002, REP-004
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn follower_catch_up_coalesces_published_backlog_into_bounded_frames() {
    let fixture = Fixture::new();
    let mut initial = fixture.start("primary", None);
    stop(&mut initial);
    let (lineage, metadata, _) = seed_primary(&fixture.database("primary"));
    let baseline = oracle::baseline(&fixture.database("primary"));
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let token = create_replication_capability(&mut client, &metadata).await;
    let proxy = proxy::Proxy::start(fixture.channel("primary").await).await;
    fixture.configure_follower_via(lineage, &token, proxy.endpoint());
    workload::deploy(&mut client, &metadata).await;
    let mut follower = fixture.start("follower", Some("follower"));
    // The follower applies the first workload commit live, then stops: every
    // later commit is durably published before it reconnects.
    let mut attached = None;
    let last_commit =
        workload::run_observed(&fixture, &mut client, &metadata, async |count, commit| {
            if count == 1 {
                wait_for_commit(&fixture, &metadata, commit).await;
                stop(&mut follower);
                attached = Some(commit);
            }
        })
        .await;
    let backlog = usize::try_from(last_commit - attached.unwrap()).unwrap();
    proxy.take_relayed_receipts();
    let mut follower = fixture.start("follower", Some("follower"));
    wait_for_commit(&fixture, &metadata, last_commit).await;
    let frames = proxy.take_relayed_receipts();
    let receipts: usize = frames.iter().sum();
    // Application commits are a subset of the transactions the stream carries.
    assert!(
        receipts >= backlog,
        "resumed stream carried {receipts} receipts for {backlog} application commits"
    );
    assert!(
        frames.first().is_some_and(|first| *first > 1),
        "the first resumed frame must group the already-published backlog: {frames:?}"
    );
    assert!(
        frames.len() * 8 <= receipts,
        "{} follower storage transactions for {receipts} source transactions",
        frames.len()
    );
    stop(&mut follower);
    drop(client);
    stop(&mut primary);
    proxy.shutdown().await;
    // Grouped frames apply byte-faithfully: the follower equals the primary.
    oracle::compare(
        baseline,
        &fixture.database("primary"),
        &fixture.database("follower"),
        last_commit,
    );
}
