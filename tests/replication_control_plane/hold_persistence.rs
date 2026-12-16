//! ADR-0413 Amendments 1 and 2 over real daemons: quorum release counts the
//! points a follower acknowledged to this primary process, in memory. The
//! acknowledgement path commits no hold receipt; a persisted hold is
//! retention only and counts toward no release, after a restart or at a
//! `Fork` anchor, until the member acknowledges under the current epoch.
// req: REP-006

use super::*;
use redb::ReadableTable as _;

const VOTER: [u8; 16] = [0x02; 16];

/// One primary with one registered, attached follower hold, acknowledging by
/// quorum of one. Returns the fixture, the stopped processes' names are
/// "primary" and "follower".
async fn quorum_of_one(
    seed: u8,
) -> (
    support::Fixture,
    riffdb_client_rust::CallMetadata,
    riffdb_client_rust::CallMetadata,
) {
    quorum_of_one_with_budget(seed, 1 << 20).await
}

/// As [`quorum_of_one`], with the hold's budget in application sequences.
async fn quorum_of_one_with_budget(
    seed: u8,
    budget: u64,
) -> (
    support::Fixture,
    riffdb_client_rust::CallMetadata,
    riffdb_client_rust::CallMetadata,
) {
    let (fixture, admin, application, _) = quorum_of_one_with_token(seed, budget).await;
    (fixture, admin, application)
}

/// As [`quorum_of_one_with_budget`], also returning the replication
/// credential the follower streams with.
async fn quorum_of_one_with_token(
    seed: u8,
    budget: u64,
) -> (
    support::Fixture,
    riffdb_client_rust::CallMetadata,
    riffdb_client_rust::CallMetadata,
    String,
) {
    let fixture = Fixture::new();
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    workload::deploy(&mut client, &admin).await;
    register_hold(&mut client, &admin, lineage, VOTER, budget).await;
    let application = riffdb_client_rust::CallMetadata::authenticated(
        riffdb_client_rust::BearerCredential::new(
            &workload::authority_token_with_seed(&mut client, &admin, seed).await,
        )
        .unwrap(),
    );
    fixture.configure_source_with_hold(
        "follower",
        lineage,
        &replication,
        &fixture.endpoint("primary"),
        &hex(&VOTER),
    );
    drop(client);
    stop(&mut primary);
    append_replication(
        &fixture,
        "primary",
        "commit_acknowledgement = \"quorum\"\nquorum_ack_followers = 1\nquorum_ack_timeout_ms = 2000\n",
    );
    (fixture, admin, application, replication)
}

/// The follower registration's recorded degradation point, read from the
/// closed primary store's registration row.
fn degraded_at(fixture: &support::Fixture) -> Option<riffdb_storage_api::ChangelogHistoryPointV3> {
    use redb::ReadableDatabase as _;
    let database = redb::ReadOnlyDatabase::open(fixture.database("primary")).unwrap();
    let read = database.begin_read().unwrap();
    let table = read
        .open_table(redb::TableDefinition::<&[u8], &[u8]>::new(
            riffdb_storage_api::AuthoritativeNamespaceV1::ReplicationSourceHolds.table(),
        ))
        .unwrap();
    let key = riffdb_storage_api::ReplicationSourceHoldV1::storage_key_for(
        riffdb_storage_api::ReplicationSourceHoldIdV1::new(VOTER).unwrap(),
        riffdb_storage_api::ReplicationSourceHoldKindV1::FollowerAcknowledgement,
    );
    let row = table
        .get(key.as_slice())
        .unwrap()
        .expect("the follower registration");
    match *riffdb_storage_api::decode_replication_source_hold(row.value())
        .unwrap()
        .value()
    {
        riffdb_storage_api::ReplicationSourceHoldStateV1::Registered(policy) => {
            policy.degraded_at()
        }
        riffdb_storage_api::ReplicationSourceHoldStateV1::Legacy(_) => {
            panic!("the follower hold is a registration")
        }
    }
}

/// The follower hold's persisted fence and the retained history's oldest
/// resumable point, read from the closed primary store.
fn persisted_hold(
    fixture: &support::Fixture,
) -> (
    riffdb_storage_api::ChangelogHistoryPointV3,
    riffdb_storage_api::ChangelogHistoryStateV3,
) {
    let snapshot = open_primary(&fixture.database("primary"))
        .published_changelog_snapshot_v3()
        .unwrap();
    let progress = snapshot.replication_source_progress_v3().unwrap();
    assert_eq!(progress.follower_count(), 1);
    (
        progress.oldest_acknowledged().expect("the follower's hold"),
        snapshot.authoritative_state_v3().unwrap().history(),
    )
}

/// The attribution of every retained receipt after `after`, read from the
/// closed primary store. Retention may have pruned below the persisted hold,
/// so the read starts at the later of `after` and the oldest resumable point.
fn attributions_after(
    fixture: &support::Fixture,
    after: riffdb_storage_api::ChangelogHistoryStateV3,
) -> Vec<riffdb_storage_api::ChangelogAttributionV3> {
    let ports = open_primary(&fixture.database("primary"));
    // Journaled receipts are read once materialized.
    ports
        .shared_ports()
        .flush_journal_checkpoint_for_online_cutover()
        .unwrap();
    let pin = ports.published_changelog_snapshot_v3().unwrap();
    let retained = pin.authoritative_state_v3().unwrap().history();
    let from = if after.tail().precedes_or_equals(retained.minimum_resume()) {
        retained.minimum_resume()
    } else {
        after.tail()
    };
    let mut cursor = pin.changelog_receipts_v3(after.lineage(), from).unwrap();
    let mut attributions = Vec::new();
    while let Some(receipt) = cursor.next_receipt().unwrap_or_else(|error| {
        panic!(
            "{error:?} after {attributions:?} from {from:?}, lineage {:?} now {:?}",
            after.lineage(),
            retained.lineage()
        )
    }) {
        assert!(attributions.len() < 1 << 16, "bounded read");
        attributions.push(receipt.attribution());
    }
    attributions
}

/// Amendment 1 decisions 1 to 3 and Amendment 2: twenty application writes
/// in a row are each released by the follower's acknowledgement, which is
/// counted in memory after read-only checks. Not one `ReplicationSourceHold`
/// receipt is committed on the way, and the hold's persisted advance, carried
/// by the transactions that materialize the journal and by the clean close,
/// reaches the last released write without a receipt of its own.
// req: REP-006
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_quorum_release_commits_no_hold_receipt_and_the_carried_hold_reaches_it() {
    let (fixture, _admin, application) = quorum_of_one(0x51).await;
    let deadline = Instant::now() + GROUP_TIMEOUT;
    let mut primary = fixture.start("primary", None);
    let mut follower = fixture.start("follower", Some("follower"));
    await_quorum_acknowledged_write(&fixture, &application, deadline).await;
    stop(&mut follower);
    stop(&mut primary);
    let (_, before) = persisted_hold(&fixture);

    let mut primary = fixture.start("primary", None);
    let mut follower = fixture.start("follower", Some("follower"));
    for probe in 0x60..0x74_u32 {
        await_quorum_acknowledged_probe(&fixture, &application, probe, deadline).await;
    }
    stop(&mut follower);
    stop(&mut primary);

    let attributions = attributions_after(&fixture, before);
    assert!(
        !attributions.is_empty(),
        "the retained history after the released writes"
    );
    assert!(
        !attributions.contains(&riffdb_storage_api::ChangelogAttributionV3::ReplicationSourceHold),
        "an acknowledgement commits no hold receipt: {attributions:?}"
    );
    let (hold, after) = persisted_hold(&fixture);
    assert!(
        hold.sequence() > before.tail().sequence(),
        "the carried advance persisted the hold past the earlier tail"
    );
    assert!(after.minimum_resume().precedes_or_equals(hold));
}

/// Amendment 1 decisions 4 and 5 with Amendment 2: the persisted hold trails
/// the follower until a transaction that materializes the journal carries
/// it, but budget health judges a follower from the point it acknowledged to
/// this process. Writes far past the hold's budget, each released by the
/// follower's acknowledgement, leave a caught-up follower: replication health
/// is not degraded by it, and a capability created under quorum is released
/// instead of being refused as unreachable.
// req: REP-006
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_caught_up_follower_is_never_degraded_by_its_lazily_persisted_hold() {
    let (fixture, admin, application) = quorum_of_one_with_budget(0x53, 2).await;
    let deadline = Instant::now() + GROUP_TIMEOUT;
    let mut primary = fixture.start("primary", None);
    let mut follower = fixture.start("follower", Some("follower"));
    await_quorum_acknowledged_write(&fixture, &application, deadline).await;
    for probe in 0x60..0x6c_u32 {
        await_quorum_acknowledged_probe(&fixture, &application, probe, deadline).await;
    }
    let mut client = fixture.client("primary").await;
    // Every write above was released, so the follower acknowledged each of
    // them to this process: it is caught up, whatever its persisted hold.
    // A health read's own audit can leave the follower a few administration
    // sequences behind until it acknowledges them, so health is read until
    // one observation finds it fully caught up; that one must be healthy.
    let component = loop {
        let (component, _) = replication_health_and_statistics(&mut client, &admin).await;
        let counters = component.replication.expect("replication counters");
        assert_eq!(
            counters.application_lag_sequences,
            Some(0),
            "the follower acknowledged every released write: {component:?}"
        );
        if counters.administration_lag_sequences == Some(0) {
            break component;
        }
        assert!(
            Instant::now() < deadline,
            "the follower never acknowledged the health reads' audits: {component:?}"
        );
        // The polling period of the observation; it synchronizes nothing.
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(
        component.status,
        v1::HealthComponentStatus::Healthy as i32,
        "a caught-up follower is not degraded by its persisted hold: {component:?}"
    );
    // Under quorum a capability is created only while enough followers are
    // not degraded; a caught-up follower is one, so this is released.
    let token = create_replication_capability_numbered(&mut client, &admin, 0x0e).await;
    assert!(!token.is_empty());
    drop(client);
    stop(&mut follower);
    stop(&mut primary);
}

/// Amendment 1 decision 5 with Amendment 2, for the registration
/// maintenance worker: it judges a follower's budget from the point the
/// follower acknowledged to this process, as health does. Writes far past a
/// budget of two sequences, each released by the follower's
/// acknowledgement, leave the persisted hold trailing past its budget until
/// a carrying commit, while the follower stays caught up. Over an
/// observation window of several maintenance passes (one a second) the
/// worker records no degradation for it: the source commits no hold receipt,
/// which that record would append, moving the qualification epoch.
// req: REP-006
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn registration_maintenance_records_no_degradation_for_a_caught_up_follower() {
    /// Several passes of the maintenance worker, which observes once a
    /// second; an observation window for a property that must not occur,
    /// not a synchronization.
    const WINDOW: Duration = Duration::from_secs(4);
    let (fixture, _admin, application) = quorum_of_one_with_budget(0x54, 2).await;
    let deadline = Instant::now() + GROUP_TIMEOUT;
    let mut primary = fixture.start("primary", None);
    let mut follower = fixture.start("follower", Some("follower"));
    await_quorum_acknowledged_write(&fixture, &application, deadline).await;
    stop(&mut follower);
    stop(&mut primary);
    let (_, before) = persisted_hold(&fixture);

    let mut primary = fixture.start("primary", None);
    let mut follower = fixture.start("follower", Some("follower"));
    let window = Instant::now();
    let mut probe = 0x60_u32;
    while window.elapsed() < WINDOW || probe < 0x6c {
        await_quorum_acknowledged_probe(&fixture, &application, probe, deadline).await;
        probe = probe.checked_add(1).expect("bounded probes");
    }
    stop(&mut follower);
    stop(&mut primary);

    let attributions = attributions_after(&fixture, before);
    assert!(
        !attributions.is_empty(),
        "the retained history after the released writes"
    );
    assert!(
        !attributions.contains(&riffdb_storage_api::ChangelogAttributionV3::ReplicationSourceHold),
        "a caught-up follower is recorded degraded by no maintenance step: {attributions:?}"
    );
    assert_eq!(
        degraded_at(&fixture),
        None,
        "the registration records no degradation for a caught-up follower"
    );
}

/// Amendment 1 decision 5's positive control: health and the registration
/// maintenance step judge a follower from its in-memory point, so a truly
/// stuck follower is degraded. The follower attaches and acknowledges, then
/// stops; a scripted connection of it reopens its stream at its persisted
/// hold, which counts that point in memory, and then acknowledges nothing
/// more while the stream stays open, as a follower whose applies paused does.
/// Writes carry the history past its budget of two sequences: replication
/// health reports it degraded and lagging by every write, and the
/// maintenance step records its degradation, whose receipt the stuck stream
/// is served.
// req: REP-006
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stuck_follower_past_its_budget_is_degraded_by_health_and_registration_maintenance() {
    const WRITES: u8 = 4;
    let (fixture, admin, application, replication) = quorum_of_one_with_token(0x55, 2).await;
    let deadline = Instant::now() + GROUP_TIMEOUT;
    let mut primary = fixture.start("primary", None);
    let mut follower = fixture.start("follower", Some("follower"));
    await_quorum_acknowledged_write(&fixture, &application, deadline).await;
    stop(&mut follower);
    stop(&mut primary);
    let (hold, history) = persisted_hold(&fixture);
    assert_eq!(degraded_at(&fixture), None, "a caught-up follower");
    // Without quorum acknowledgement, writes are released with the follower
    // stuck.
    let config = fixture.config("primary");
    let document = std::fs::read_to_string(&config).unwrap();
    let (local, _) = document
        .split_once("\n[server.replication]\n")
        .expect("the quorum section");
    std::fs::write(&config, local).unwrap();

    let mut primary = fixture.start("primary", None);
    let (served, reader) = stuck_follower(&fixture, &replication, history, hold).await;
    for probe in 0..WRITES {
        await_quorum_acknowledged_probe(&fixture, &application, 0x60 + u32::from(probe), deadline)
            .await;
    }
    let mut client = fixture.client("primary").await;
    let (component, _) = replication_health_and_statistics(&mut client, &admin).await;
    let counters = component.replication.expect("replication counters");
    assert!(
        counters
            .application_lag_sequences
            .is_some_and(|lag| lag >= u64::from(WRITES)),
        "the stuck follower lags by every write: {component:?}"
    );
    assert_eq!(
        component.status,
        v1::HealthComponentStatus::Degraded as i32,
        "a follower past its budget is degraded: {component:?}"
    );
    // The maintenance worker observes once a second; its degradation record
    // is a hold receipt the stuck stream is served.
    while !served
        .lock()
        .unwrap()
        .contains(&riffdb_storage_api::ChangelogAttributionV3::ReplicationSourceHold)
    {
        assert!(
            Instant::now() < deadline,
            "the maintenance step never recorded the degradation"
        );
        // The polling period of the observation; it synchronizes nothing.
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    reader.abort();
    drop(client);
    stop(&mut primary);
    let degraded = degraded_at(&fixture).expect("the registration records its degradation");
    assert!(
        hold.sequence() < degraded.sequence(),
        "degraded at a point past the stuck follower's: {degraded:?} after {hold:?}"
    );
}

/// Opens the follower hold's stream as the follower would at `hold`, which
/// acknowledges `hold`, and never acknowledges again; records the
/// attribution of every receipt the stream is served.
async fn stuck_follower(
    fixture: &support::Fixture,
    token: &str,
    history: riffdb_storage_api::ChangelogHistoryStateV3,
    hold: riffdb_storage_api::ChangelogHistoryPointV3,
) -> (
    std::sync::Arc<std::sync::Mutex<Vec<riffdb_storage_api::ChangelogAttributionV3>>>,
    tokio::task::JoinHandle<()>,
) {
    use riffdb_storage_api::ChangelogFrameV3;
    let frontier = |value: Option<u64>| {
        Some(v1::FrontierPosition {
            position: Some(match value {
                Some(value) => v1::frontier_position::Position::AppliedThrough(value),
                None => v1::frontier_position::Position::BeforeFirst(v1::Unit {}),
            }),
        })
    };
    let lineage = history.lineage();
    let mut request = tonic::Request::new(v1::StreamChangelogRequest {
        request_id: fresh_request_id(),
        database_id: lineage.database_id().as_bytes().to_vec(),
        history_incarnation: lineage.history_incarnation(),
        leadership_epoch: lineage.leadership_epoch().get(),
        readable_format: ChangelogFrameV3::IDENTITY.into(),
        catalog_digest: lineage.catalog_digest().to_vec(),
        after: Some(v1::ReplicationPosition {
            transaction_sequence: hold.sequence().get(),
            history_hash: hold.history_hash().to_vec(),
            application_frontier: frontier(hold.frontier().application().map(|v| v.get())),
            administration_frontier: frontier(hold.frontier().administration().map(|v| v.get())),
        }),
        maximum_frame_bytes: riffdb_storage_api::MAX_CHANGELOG_FRAME_BYTES as u64,
        maximum_transitions: riffdb_storage_api::MAX_STAGED_COMMANDS as u64,
        follower_hold_id: VOTER.to_vec(),
        replication_protocol: 3,
        ..Default::default()
    });
    let mut credential: tonic::metadata::MetadataValue<_> =
        format!("Bearer {token}").parse().unwrap();
    credential.set_sensitive(true);
    request.metadata_mut().insert("authorization", credential);
    let mut stream =
        riffdb_api_grpc::generated::replication_service_client::ReplicationServiceClient::new(
            fixture.channel("primary").await,
        )
        .max_decoding_message_size(riffdb_storage_api::MAX_CHANGELOG_FRAME_BYTES + 1024)
        .stream_changelog(riffdb_proto::replication_open_only(request))
        .await
        .unwrap()
        .into_inner();
    let served = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorded = std::sync::Arc::clone(&served);
    let reader = tokio::spawn(async move {
        while let Ok(Some(message)) = stream.message().await {
            let Some(v1::stream_changelog_response::Item::Frame(bytes)) = message.item else {
                continue;
            };
            let frame = ChangelogFrameV3::decode(&bytes).unwrap();
            let mut served = recorded.lock().unwrap();
            for receipt in frame.receipts() {
                served.push(receipt.attribution());
            }
        }
    });
    (served, reader)
}

/// Amendment 1 decisions 1, 2 and 4: after a primary restart the persisted
/// hold is retention only. With the follower down, a write is not released
/// on the hold the earlier process persisted, and the history at and above
/// the hold is retained. Once the follower re-attaches and acknowledges
/// under the current epoch, the next write is released.
// req: REP-006
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn after_a_primary_restart_no_release_counts_a_follower_before_it_reacknowledges() {
    use riffdb_ticketdesk::*;
    let (fixture, _admin, application) = quorum_of_one(0x52).await;
    let deadline = Instant::now() + GROUP_TIMEOUT;
    let mut primary = fixture.start("primary", None);
    let mut follower = fixture.start("follower", Some("follower"));
    await_quorum_acknowledged_write(&fixture, &application, deadline).await;
    await_quorum_acknowledged_probe(&fixture, &application, 0x61, deadline).await;
    stop(&mut follower);
    stop(&mut primary);
    let (hold, history) = persisted_hold(&fixture);
    assert!(history.minimum_resume().precedes_or_equals(hold));

    // The primary restarts alone: its persisted hold counts toward nothing.
    let mut primary = fixture.start("primary", None);
    let mut client = TicketDeskClient::new(
        fixture.application_client().await,
        application.clone(),
        riffdb_client_rust::AttemptBudget::new(1).unwrap(),
    );
    let attempt = client
        .create_organization(CreateOrganizationInput {
            name: "restart probe".into(),
            organization_id: riffdb_app_baseline_core::format_uuid([0x62; 16]),
            idempotency_key: "restart-probe".into(),
        })
        .await;
    let Err(error) = attempt else {
        panic!("released on a persisted hold: {attempt:?}")
    };
    assert!(
        matches!(
            &error,
            riffdb_client_rust::ApplicationClientError::Client(client)
                if matches!(client, riffdb_client_rust::ClientError::OutcomeUnknown(_))
                    || client.public_error().map(|public| public.kind())
                        == Some(riffdb_errors::PublicErrorKind::OutcomeUnknown)
                    || client.application_error().map(|error| error.code())
                        == Some(riffdb_errors::ApplicationErrorCode::OutcomeUnknown)
        ),
        "an unreleased write answers OutcomeUnknown: {error:?}"
    );
    drop(client);
    stop(&mut primary);
    // Retention kept every frame the follower may need from its hold.
    let (kept, history) = persisted_hold(&fixture);
    assert_eq!(kept, hold, "no acknowledgement moved the hold");
    assert!(history.minimum_resume().precedes_or_equals(kept));

    // The follower re-attaches and acknowledges under the current epoch;
    // new writes are released.
    let mut primary = fixture.start("primary", None);
    let mut follower = fixture.start("follower", Some("follower"));
    await_quorum_acknowledged_probe(&fixture, &application, 0x63, deadline).await;
    await_quorum_acknowledged_probe(&fixture, &application, 0x64, deadline).await;
    stop(&mut follower);
    stop(&mut primary);
}

/// ADR-0410 Amendment 2 with ADR-0413 Amendment 1: after a `Fork`
/// designation the designee holds the other members' registrations at its
/// anchor for retention. They count toward no release: while the other
/// survivor is held before it crosses the designee's anchor it has
/// acknowledged nothing under the designee's epoch, so the earlier write's
/// retry and a new write both answer `OutcomeUnknown` on the designee. Once
/// it crosses and acknowledges under the new epoch, both are released.
///
/// The hold is what makes the first half meaningful: without it the other
/// survivor crosses within about a second of the designation (ADR-0410
/// decision 2) and its acknowledgement legitimately releases the retry.
// req: REP-006, REP-005
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_registration_at_a_fork_anchor_counts_toward_no_release() {
    use super::failover::{Voters, await_designee, released_on, unreleased_on};
    let deadline = Instant::now() + 6 * GROUP_TIMEOUT;
    let mut voters = Voters::prepare(48).await;
    let held = voters.fixture.root().join("crossing.hold");
    std::fs::write(&held, b"").unwrap();
    let held_path = held.to_str().unwrap().to_owned();
    voters
        .form(
            &[("RIFFDB_TEST_CROSSING_HOLD", held_path.as_str())],
            deadline,
        )
        .await;
    let acknowledged = released_on(&voters, 1, 0x74, deadline).await;
    assert!(!acknowledged.replayed);
    voters.kill(1);
    let (designee, _) = await_designee(&voters, None, deadline);
    let other = 5 - designee;
    expect_line(
        voters.node(other),
        &format!("{OBSERVED}\tcrossing-held"),
        deadline,
    );
    unreleased_on(&voters, designee, 0x74, deadline).await;
    unreleased_on(&voters, designee, 0x75, deadline).await;
    // The other survivor crosses and acknowledges under the new epoch.
    std::fs::remove_file(&held).unwrap();
    assert!(
        released_on(&voters, designee, 0x74, deadline)
            .await
            .replayed
    );
    released_on(&voters, designee, 0x75, deadline).await;
    voters.stop(other);
    voters.stop(designee);
    let lineage = super::failover::assert_promoted_once(&voters, designee);
    assert!(lineage.leadership_epoch() > voters.lineage.leadership_epoch());
}
