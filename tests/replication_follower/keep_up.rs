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

// A fresh follower bootstrap must batch source construction, receiver staging,
// and materialization into bounded multi-page durable transactions rather than
// performing two-phase `Durability::Immediate` commits per 256-row page, which
// causes bootstrap latency to exceed startup readiness bounds on multi-hundred-
// thousand-row stores. The proof is the durable commit count emitted on the
// real primary and follower processes, not a wall-clock rate.
// req: REP-002, REP-003
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follower_bootstrap_stays_bounded_as_authoritative_pages_grow() {
    use riffdb_client_rust::AttemptBudget;
    use riffdb_ticketdesk::{CreateOrganizationInput, CreateOrganizationOutcome, TicketDeskClient};

    fn parse_diagnostic_field(log_path: &std::path::Path, prefix: &str, field: &str) -> u64 {
        let content = std::fs::read_to_string(log_path).expect("read daemon stderr log");
        let line = content
            .lines()
            .find(|line| line.starts_with(prefix))
            .unwrap_or_else(|| panic!("missing `{prefix}` diagnostic in {}", log_path.display()));
        line.split('\t')
            .find_map(|token| {
                token
                    .strip_prefix(&format!("{field}="))
                    .and_then(|value| value.split_whitespace().next())
                    .and_then(|value| value.parse::<u64>().ok())
            })
            .unwrap_or_else(|| panic!("missing `{field}=` in diagnostic line: {line}"))
    }

    let fixture = Fixture::new();
    let mut initial = fixture.start("primary", None);
    stop(&mut initial);
    let (lineage, metadata, _) = seed_primary(&fixture.database("primary"));
    let baseline = oracle::baseline(&fixture.database("primary"));
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let token = create_replication_capability(&mut client, &metadata).await;
    fixture.configure_follower(lineage, &token);
    workload::deploy(&mut client, &metadata).await;

    let app_meta = workload::authority_with_seed(&mut client, &metadata, 7).await;
    let total_orgs: u32 = 2_500;
    let workers: u32 = 8;
    let mut handles = Vec::new();
    for worker in 0..workers {
        let app_client = fixture.application_client().await;
        let worker_meta = app_meta.clone();
        handles.push(tokio::spawn(async move {
            let mut td =
                TicketDeskClient::new(app_client, worker_meta, AttemptBudget::new(4).unwrap());
            let mut max_seq = 0_u64;
            let mut idx = worker;
            while idx < total_orgs {
                let org_uuid = format!("00000000-0000-4000-8000-{idx:012x}");
                let result = td
                    .create_organization(CreateOrganizationInput {
                        name: format!("Bootstrap Org {idx:06}"),
                        organization_id: org_uuid.clone(),
                        idempotency_key: format!("bootstrap-org-{idx:06}"),
                    })
                    .await
                    .unwrap();
                assert!(matches!(
                    result.outcome,
                    CreateOrganizationOutcome::Created { .. }
                ));
                max_seq = max_seq.max(result.commit_sequence.unwrap());
                idx += workers;
            }
            max_seq
        }));
    }
    let mut last_commit = 0_u64;
    for handle in handles {
        last_commit = last_commit.max(handle.await.unwrap());
    }
    assert!(last_commit >= u64::from(total_orgs));

    let mut follower = fixture.start("follower", Some("follower"));
    wait_for_commit(&fixture, &metadata, last_commit).await;

    stop(&mut follower);
    drop(client);
    stop(&mut primary);
    oracle::compare(
        baseline,
        &fixture.database("primary"),
        &fixture.database("follower"),
        last_commit,
    );

    let source_pages = parse_diagnostic_field(
        &fixture.stderr_log("primary"),
        "riffdb-bootstrap-source-v1\t",
        "pages",
    );
    let build_commits = parse_diagnostic_field(
        &fixture.stderr_log("primary"),
        "riffdb-bootstrap-source-v1\t",
        "build_commits",
    );
    let receiver_pages = parse_diagnostic_field(
        &fixture.stderr_log("follower"),
        "riffdb-bootstrap-receiver-v1\t",
        "pages",
    );
    let transfer_commits = parse_diagnostic_field(
        &fixture.stderr_log("follower"),
        "riffdb-bootstrap-receiver-v1\t",
        "transfer_commits",
    );
    let materialize_commits = parse_diagnostic_field(
        &fixture.stderr_log("follower"),
        "riffdb-bootstrap-receiver-v1\t",
        "materialize_commits",
    );
    assert_eq!(source_pages, receiver_pages);
    assert!(
        source_pages >= 40,
        "expected >= 40 bootstrap pages for {total_orgs} organizations, got {source_pages}"
    );
    assert!(
        build_commits * 16 <= source_pages,
        "source build used {build_commits} durable commits for {source_pages} pages"
    );
    assert!(
        transfer_commits * 16 <= receiver_pages,
        "receiver staging used {transfer_commits} durable commits for {receiver_pages} pages"
    );
    assert!(
        materialize_commits * 16 <= receiver_pages,
        "receiver materialization used {materialize_commits} durable commits for {receiver_pages} pages"
    );
}
