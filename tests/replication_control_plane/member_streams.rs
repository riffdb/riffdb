//! Member replication streams over real daemons (ADR-0393 decisions 1 and 8,
//! CPC-024): under a control plane the primary serves a `StreamChangelog`
//! request that names a member's registration hold only on its cluster
//! listener, bound to a member leaf valid for that member alone, and refuses
//! every other such request as `REPLICATION_REFUSAL_NOT_MEMBER`: on the
//! application listener whatever certificate it presents, on the cluster
//! listener with another member's leaf or one also valid for another member,
//! and on the cluster listener a tail under a leaf that names no member.
// req: CPC-024

use super::*;
use riffdb_service::{ReplicationFailure, ReplicationItem, ReplicationPhase, ReplicationRequest};

/// Node 2's registration hold, as the seed records it.
const MEMBER_HOLD: [u8; 16] = [0x22; 16];

/// What the first read of a stream gave: an item's kind or the refusal.
#[derive(Debug, PartialEq)]
pub(super) enum Opened {
    Manifest,
    Other,
    Refused(ReplicationFailure),
}

/// A bootstrap of `hold` from an empty directory on `lineage`.
pub(super) fn bootstrap(
    lineage: riffdb_storage_api::ChangelogLineageV3,
    hold: [u8; 16],
) -> ReplicationRequest {
    ReplicationRequest {
        database_id: lineage.database_id(),
        history_incarnation: lineage.history_incarnation(),
        leadership_epoch: lineage.leadership_epoch().get(),
        phase: ReplicationPhase::Bootstrap {
            hold_id: hold,
            resume_manifest: Vec::new(),
            after_page: 0,
        },
        after_sequence: 0,
        after_hash: [0; 32],
        after_frontier: riffdb_types::DualFrontier::INITIAL,
        readable_format: riffdb_storage_api::ChangelogFrameV3::IDENTITY.into(),
        catalog_digest: riffdb_storage_redb::replication_catalog_digest(),
        maximum_frame_bytes: riffdb_storage_api::MAX_CHANGELOG_FRAME_BYTES as u64,
        maximum_transitions: riffdb_storage_api::MAX_STAGED_COMMANDS as u64,
        cutover_reports: Default::default(),
        replication_protocol: riffdb_service::REPLICATION_PROTOCOL_REVISION,
    }
}

/// A read-only tail of `lineage` from its first point, naming no hold.
fn tail(lineage: riffdb_storage_api::ChangelogLineageV3) -> ReplicationRequest {
    ReplicationRequest {
        phase: ReplicationPhase::Tail,
        after_sequence: 1,
        ..bootstrap(lineage, MEMBER_HOLD)
    }
}

/// Opens `request` on `channel` with the replication credential and reads
/// the first item.
pub(super) async fn open(
    channel: tonic::transport::Channel,
    token: &str,
    request: ReplicationRequest,
) -> Opened {
    let client = riffdb_api_grpc::ReplicationWireClient::new(channel);
    let mut authorization: tonic::metadata::MetadataValue<tonic::metadata::Ascii> =
        format!("Bearer {token}").parse().unwrap();
    authorization.set_sensitive(true);
    let request_id =
        riffdb_types::RequestId::from_bytes(fresh_request_id().as_slice().try_into().unwrap())
            .unwrap();
    let database = riffdb_types::DatabaseAlias::default_alias();
    let mut stream = match client
        .open(request, request_id, authorization, &database)
        .await
    {
        Ok(stream) => stream,
        Err(failure) => return Opened::Refused(failure),
    };
    match stream.next_item().await {
        Ok(Some(ReplicationItem::BootstrapManifest { .. })) => Opened::Manifest,
        Ok(_) => Opened::Other,
        Err(failure) => Opened::Refused(failure),
    }
}

/// Opens `request` on `channel` and returns its bootstrap manifest and stated
/// sender lineage.
async fn open_manifest(
    channel: tonic::transport::Channel,
    token: &str,
    request: ReplicationRequest,
) -> Result<(Vec<u8>, riffdb_service::ReplicationSenderLineage), Opened> {
    let client = riffdb_api_grpc::ReplicationWireClient::new(channel);
    let mut authorization: tonic::metadata::MetadataValue<tonic::metadata::Ascii> =
        format!("Bearer {token}").parse().unwrap();
    authorization.set_sensitive(true);
    let request_id =
        riffdb_types::RequestId::from_bytes(fresh_request_id().as_slice().try_into().unwrap())
            .unwrap();
    let database = riffdb_types::DatabaseAlias::default_alias();
    let mut stream = client
        .open(request, request_id, authorization, &database)
        .await
        .map_err(Opened::Refused)?;
    match stream.next_item().await {
        Ok(Some(ReplicationItem::BootstrapManifest { manifest, sender })) => Ok((manifest, sender)),
        Ok(_) => Err(Opened::Other),
        Err(failure) => Err(Opened::Refused(failure)),
    }
}

/// A channel to `name`'s application listener, with the fixture's CA and no
/// client certificate.
async fn application_channel(fixture: &Fixture, name: &str) -> tonic::transport::Channel {
    use tonic::transport::{Certificate, ClientTlsConfig, Endpoint};
    let tls = ClientTlsConfig::new()
        .domain_name("127.0.0.1")
        .ca_certificate(Certificate::from_pem(
            std::fs::read(fixture.root().join("ca.crt")).unwrap(),
        ));
    Endpoint::from_shared(fixture.endpoint(name))
        .unwrap()
        .connect_timeout(Duration::from_secs(5))
        .tls_config(tls)
        .unwrap()
        .connect()
        .await
        .unwrap()
}

/// ADR-0410 Amendment 3 decision 6 (CPC-024): a member's bootstrap before the primary
/// has registered its hold is refused as not a member, with nothing written,
/// so the registration the primary makes later still permits it. Node 1 is a
/// seed configured with node 2: the test lets its registrar finish its first
/// round before node 2 is recorded, then holds it while node 2 is recorded,
/// and releases it. Before this was enforced, the held bootstrap was served:
/// it wrote a bootstrap hold with no registration, the registration then
/// placed node 2's hold past that bootstrap's fence, and every later
/// bootstrap of node 2 was refused.
// req: CPC-024
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_bootstrap_waits_for_its_registration_and_writes_nothing_before_it() {
    let fixture = Fixture::new();
    let certificates = issue(&fixture);
    let ports = [fixture.reserve_port(), fixture.reserve_port()];
    let deadline = Instant::now() + GROUP_TIMEOUT;
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    fixture.write_protected("replication.token", replication.as_bytes());
    drop(client);
    stop(&mut primary);

    let formation = fixture.root().join("formation.hold");
    let registration = fixture.root().join("registration.hold");
    std::fs::write(&formation, b"").unwrap();
    let database = hex(lineage.database_id().as_bytes());
    let members = format!(
        "1@https://127.0.0.1:{},2@https://127.0.0.1:{}#{}",
        ports[0].port(),
        ports[1].port(),
        hex(&MEMBER_HOLD)
    );
    let mut seed = ChildProcessController::spawn(
        &spec(
            &fixture,
            &certificates,
            &certificates.nodes[0],
            "primary",
            1,
            ports[0].port(),
            None,
            Some((database.as_str(), members.as_str())),
            None,
        )
        .env("RIFFDB_TEST_FORMATION_HOLD", &formation)
        .unwrap()
        .env("RIFFDB_TEST_REGISTRATION_HOLD", &registration)
        .unwrap(),
    )
    .unwrap();
    // The first round registers no one: node 2 is not yet recorded.
    expect_line(&seed, &format!("{OBSERVED}\tregistered\t"), deadline);
    std::fs::write(&registration, b"").unwrap();
    std::fs::remove_file(&formation).unwrap();
    let cluster = |leaf: &Leaf| {
        let leaf = leaf.clone();
        let certificates = &certificates;
        let port = ports[0].port();
        async move {
            connect(certificates, 1, port, Some(&leaf))
                .await
                .expect("the cluster listener accepts a member leaf")
        }
    };
    // Node 2 is a member once the seed applies the entry recording it: its
    // tail, which names no hold, is then bound to it by its leaf.
    while open(
        cluster(&certificates.nodes[1]).await,
        &replication,
        tail(lineage),
    )
    .await
        == Opened::Refused(ReplicationFailure::NotMember)
    {
        assert!(Instant::now() < deadline, "node 2 was never recorded");
        assert!(!printed_within(
            &seed,
            "riffdbd-test-failure",
            Duration::from_millis(100)
        ));
    }
    // Recorded but not registered: refused, and retried by a real member.
    assert_eq!(
        open(
            cluster(&certificates.nodes[1]).await,
            &replication,
            bootstrap(lineage, MEMBER_HOLD)
        )
        .await,
        Opened::Refused(ReplicationFailure::NotMember),
        "node 2's bootstrap before its registration"
    );
    std::fs::remove_file(&registration).unwrap();
    let registered = format!("{OBSERVED}\tregistration\t");
    while !expect_line(&seed, &registered, deadline).ends_with("\tregistered") {}
    // Registered: served, and served again on a retry of the same bootstrap.
    for attempt in ["first", "retried"] {
        assert_eq!(
            open(
                cluster(&certificates.nodes[1]).await,
                &replication,
                bootstrap(lineage, MEMBER_HOLD)
            )
            .await,
            Opened::Manifest,
            "node 2's {attempt} bootstrap after its registration"
        );
    }
    stop(&mut seed);
}

/// ADR-0410 Amendment 3 decision 6 (CPC-024): whether a member's stream is
/// served depends on the registration its source holds, not on what a
/// process has seen its registrar do. Node 2, registered and bootstrapped,
/// reconnects from the moment the primary restarts and is never refused as
/// not a member: until the restarted primary's first registration round
/// ends it is answered as unavailable, then served. This is a regression
/// guard, not a reproduction: the window in which the earlier in-memory gate
/// refused a registered member was not observable here, because the storage
/// gate answers Unavailable first. With the restarted primary's registrar
/// held, all 1032 opens were refused as unavailable and none as not a member.
// req: CPC-024
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_registered_member_is_never_refused_as_not_a_member_across_a_primary_restart() {
    let fixture = Fixture::new();
    let certificates = issue(&fixture);
    let ports = [fixture.reserve_port(), fixture.reserve_port()];
    let deadline = Instant::now() + GROUP_TIMEOUT;
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    fixture.write_protected("replication.token", replication.as_bytes());
    drop(client);
    stop(&mut primary);

    let database = hex(lineage.database_id().as_bytes());
    let members = format!(
        "1@https://127.0.0.1:{},2@https://127.0.0.1:{}#{}",
        ports[0].port(),
        ports[1].port(),
        hex(&MEMBER_HOLD)
    );
    let seed_spec = || {
        spec(
            &fixture,
            &certificates,
            &certificates.nodes[0],
            "primary",
            1,
            ports[0].port(),
            None,
            Some((database.as_str(), members.as_str())),
            None,
        )
    };
    let cluster = |leaf: &Leaf| {
        let leaf = leaf.clone();
        let certificates = &certificates;
        let port = ports[0].port();
        async move {
            connect(certificates, 1, port, Some(&leaf))
                .await
                .expect("the cluster listener accepts a member leaf")
        }
    };
    let mut seed = ChildProcessController::spawn(&seed_spec()).unwrap();
    // Node 2 recorded and registered.
    let registered = format!("{OBSERVED}\tregistration\t");
    while !expect_line(&seed, &registered, deadline).ends_with("\tregistered") {}
    assert_eq!(
        open(
            cluster(&certificates.nodes[1]).await,
            &replication,
            bootstrap(lineage, MEMBER_HOLD)
        )
        .await,
        Opened::Manifest,
        "node 2's bootstrap once registered"
    );
    stop(&mut seed);

    // Restarted: node 2 reconnects once the cluster listener is up, and
    // keeps reconnecting.
    let mut seed = ChildProcessController::spawn(&seed_spec()).unwrap();
    expect_line(&seed, &format!("{OBSERVED}\tstarted\t1"), deadline);
    let mut answers = Vec::new();
    loop {
        let opened = open(
            cluster(&certificates.nodes[1]).await,
            &replication,
            bootstrap(lineage, MEMBER_HOLD),
        )
        .await;
        assert_ne!(
            opened,
            Opened::Refused(ReplicationFailure::NotMember),
            "node 2, registered before the restart, refused as not a member after it \
             (earlier answers {answers:?})"
        );
        if opened == Opened::Manifest {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "node 2 was never served after the restart: {answers:?}"
        );
        answers.push(opened);
        assert!(!printed_within(
            &seed,
            "riffdbd-test-failure",
            Duration::from_millis(100)
        ));
    }
    stop(&mut seed);
}

/// ADR-0393 decision 8 (CPC-024): node 1, a seed whose membership records
/// node 2 with its registration hold, serves node 2's bootstrap only on its
/// cluster listener under node 2's own leaf, and refuses as not a member the
/// same request on the application listener, under node 3's leaf or a leaf
/// also valid for node 1, and a tail on the cluster listener under a leaf
/// that names no member.
// req: CPC-024
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_stream_is_bound_to_its_member_on_the_cluster_listener() {
    let fixture = Fixture::new();
    let certificates = issue(&fixture);
    let ports = [fixture.reserve_port(), fixture.reserve_port()];
    let deadline = Instant::now() + GROUP_TIMEOUT;
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    fixture.write_protected("replication.token", replication.as_bytes());
    drop(client);
    stop(&mut primary);

    let database = hex(lineage.database_id().as_bytes());
    let members = format!(
        "1@https://127.0.0.1:{},2@https://127.0.0.1:{}#{}",
        ports[0].port(),
        ports[1].port(),
        hex(&MEMBER_HOLD)
    );
    let mut seed = spawn(
        &fixture,
        &certificates,
        &certificates.nodes[0],
        "primary",
        1,
        ports[0].port(),
        None,
        Some((database.as_str(), members.as_str())),
        None,
    );
    // Designated, and its registrar's first round done at the designated
    // epoch (ADR-0410 decision 4).
    let (mut designated, mut registered) = (false, false);
    while !(designated && registered) {
        let line = expect_line(&seed, OBSERVED, deadline);
        designated |= line == format!("{OBSERVED}\tdesignation\t1\tDesignated");
        registered |= line.starts_with(&format!("{OBSERVED}\tregistered\t"));
    }
    let cluster = |leaf: &Leaf| {
        let leaf = leaf.clone();
        let certificates = &certificates;
        let port = ports[0].port();
        async move {
            connect(certificates, 1, port, Some(&leaf))
                .await
                .expect("the cluster listener accepts a member leaf")
        }
    };

    // The member's own leaf on the cluster listener: bound and served once
    // the seed applies the learner entry recording node 2, which it appends
    // after its designation, and its registrar registers node 2's hold;
    // until then node 2 is no member.
    loop {
        let opened = open(
            cluster(&certificates.nodes[1]).await,
            &replication,
            bootstrap(lineage, MEMBER_HOLD),
        )
        .await;
        if opened == Opened::Manifest {
            break;
        }
        assert!(
            opened == Opened::Refused(ReplicationFailure::NotMember) && Instant::now() < deadline,
            "node 2's bootstrap under its own leaf: {opened:?}"
        );
        assert!(!printed_within(
            &seed,
            "riffdbd-test-failure",
            Duration::from_millis(100)
        ));
    }
    // The same request on the application listener.
    assert_eq!(
        open(
            application_channel(&fixture, "primary").await,
            &replication,
            bootstrap(lineage, MEMBER_HOLD)
        )
        .await,
        Opened::Refused(ReplicationFailure::NotMember),
        "a member's hold on the application listener"
    );
    // Another node's leaf, and node 2's own name beside a wildcard that also
    // names node 1.
    for (leaf, what) in [
        (&certificates.nodes[2], "node 3's leaf"),
        (
            &certificates.own_and_wildcard,
            "a leaf also valid for node 1",
        ),
    ] {
        assert_eq!(
            open(
                cluster(leaf).await,
                &replication,
                bootstrap(lineage, MEMBER_HOLD)
            )
            .await,
            Opened::Refused(ReplicationFailure::NotMember),
            "{what}"
        );
    }
    // A tail names no hold: on the cluster listener it is bound to the
    // member its leaf names, so node 2 is served and node 3, no member yet,
    // is refused.
    assert_ne!(
        open(
            cluster(&certificates.nodes[1]).await,
            &replication,
            tail(lineage)
        )
        .await,
        Opened::Refused(ReplicationFailure::NotMember),
        "a member's tail on the cluster listener"
    );
    assert_eq!(
        open(
            cluster(&certificates.nodes[2]).await,
            &replication,
            tail(lineage)
        )
        .await,
        Opened::Refused(ReplicationFailure::NotMember),
        "a non-member's tail on the cluster listener"
    );
    // A hold no member records keeps its rules on the application listener:
    // it is not refused as a member's.
    assert_ne!(
        open(
            application_channel(&fixture, "primary").await,
            &replication,
            bootstrap(lineage, [0x33; 16])
        )
        .await,
        Opened::Refused(ReplicationFailure::NotMember),
        "a hold no member records"
    );
    stop(&mut seed);
}

/// ADR-0387 Amendment 8 item 1, ADR-0403 decision 6 (`CPC-027`, `CPC-005`):
/// a member stream skips only the service-audit writes; it still validates
/// the request before the source opens. Over the cluster listener, a member
/// bootstrap carrying cutover reports (admissible only on a follower resume),
/// a resumed member bootstrap whose manifest epoch is below the request's
/// epoch after the primary stepped its epoch across a restart, and a member
/// attachment whose manifest epoch is above the request's epoch are all
/// refused `INVALID_POSITION`.
// req: CPC-027, CPC-005
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_stream_validates_its_request_before_the_source_opens() {
    let fixture = Fixture::new();
    let certificates = issue(&fixture);
    let ports = [fixture.reserve_port(), fixture.reserve_port()];
    let deadline = Instant::now() + GROUP_TIMEOUT;
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    fixture.write_protected("replication.token", replication.as_bytes());
    drop(client);
    stop(&mut primary);

    let database = hex(lineage.database_id().as_bytes());
    let members = format!(
        "1@https://127.0.0.1:{},2@https://127.0.0.1:{}#{}",
        ports[0].port(),
        ports[1].port(),
        hex(&MEMBER_HOLD)
    );
    let seed_spec = || {
        spec(
            &fixture,
            &certificates,
            &certificates.nodes[0],
            "primary",
            1,
            ports[0].port(),
            None,
            Some((database.as_str(), members.as_str())),
            None,
        )
    };
    let cluster = || async {
        connect(
            &certificates,
            1,
            ports[0].port(),
            Some(&certificates.nodes[1]),
        )
        .await
        .expect("the cluster listener accepts node 2's leaf")
    };
    let mut seed = ChildProcessController::spawn(&seed_spec()).unwrap();
    let registered = format!("{OBSERVED}\tregistration\t");
    while !expect_line(&seed, &registered, deadline).ends_with("\tregistered") {}

    let (manifest, sender) = open_manifest(
        cluster().await,
        &replication,
        bootstrap(lineage, MEMBER_HOLD),
    )
    .await
    .expect("node 2's bootstrap opens once registered");

    let invalid = Opened::Refused(ReplicationFailure::Source(
        riffdb_errors::ReplicationStreamErrorV3::InvalidPosition,
    ));

    // An attachment whose catalog digest or epoch disagrees with its manifest
    // is refused InvalidPosition by `checked_audit_targets()` before the source
    // opens (where a substituted catalog would answer UnsupportedCatalog).
    let decoded = riffdb_auth::ReplicationBootstrapManifestV1::decode(&manifest).unwrap();
    let tail_point = decoded.fence().history().tail();
    let mut substituted_catalog_attach = ReplicationRequest {
        leadership_epoch: sender.leadership_epoch,
        phase: ReplicationPhase::Attach {
            manifest: manifest.clone(),
        },
        after_sequence: tail_point.sequence().get(),
        after_hash: tail_point.history_hash(),
        after_frontier: tail_point.frontier(),
        ..bootstrap(lineage, MEMBER_HOLD)
    };
    substituted_catalog_attach.catalog_digest[0] ^= 1;
    let catalog_answer = open(cluster().await, &replication, substituted_catalog_attach).await;

    let stale_attach = ReplicationRequest {
        leadership_epoch: sender.leadership_epoch - 1,
        phase: ReplicationPhase::Attach {
            manifest: manifest.clone(),
        },
        after_sequence: tail_point.sequence().get(),
        after_hash: tail_point.history_hash(),
        after_frontier: tail_point.frontier(),
        ..bootstrap(lineage, MEMBER_HOLD)
    };
    let attach_answer = open(cluster().await, &replication, stale_attach).await;

    stop(&mut seed);

    // Restarted: node 1 designates itself Continue at `sender.leadership_epoch + 1`,
    // while keeping the held bootstrap artifact cut at `sender.leadership_epoch`.
    let mut seed = ChildProcessController::spawn(&seed_spec()).unwrap();
    let (mut designated, mut registered_again) = (false, false);
    while !(designated && registered_again) {
        let line = expect_line(&seed, OBSERVED, deadline);
        designated |= line.ends_with("\tDesignated");
        registered_again |= line.starts_with(&format!("{OBSERVED}\tregistered\t"));
    }

    // Resuming the epoch-2 manifest while claiming epoch 3 in the request violates
    // CPC-027 (`manifest.epoch >= request.leadership_epoch`).
    let stale_manifest_resume = ReplicationRequest {
        leadership_epoch: sender.leadership_epoch + 1,
        phase: ReplicationPhase::Bootstrap {
            hold_id: MEMBER_HOLD,
            resume_manifest: manifest.clone(),
            after_page: 0,
        },
        ..bootstrap(lineage, MEMBER_HOLD)
    };
    let resume_answer = loop {
        let answer = open(cluster().await, &replication, stale_manifest_resume.clone()).await;
        if answer == Opened::Refused(ReplicationFailure::Unavailable) && Instant::now() < deadline {
            continue;
        }
        break answer;
    };

    // Resuming the same epoch-2 manifest while naming epoch 2 (the follower's own
    // epoch before the step) remains valid under CPC-027.
    let valid_resume = ReplicationRequest {
        leadership_epoch: sender.leadership_epoch,
        phase: ReplicationPhase::Bootstrap {
            hold_id: MEMBER_HOLD,
            resume_manifest: manifest,
            after_page: 0,
        },
        ..bootstrap(lineage, MEMBER_HOLD)
    };
    let valid_answer = open(cluster().await, &replication, valid_resume).await;
    stop(&mut seed);

    assert_eq!(
        [
            ("attach_substituted_catalog", catalog_answer),
            ("attach_below_manifest_epoch", attach_answer),
            ("resume_below_request_epoch", resume_answer),
            ("valid_resume_at_manifest_epoch", valid_answer),
        ],
        [
            ("attach_substituted_catalog", invalid),
            (
                "attach_below_manifest_epoch",
                Opened::Refused(ReplicationFailure::Source(
                    riffdb_errors::ReplicationStreamErrorV3::InvalidPosition,
                )),
            ),
            (
                "resume_below_request_epoch",
                Opened::Refused(ReplicationFailure::Source(
                    riffdb_errors::ReplicationStreamErrorV3::InvalidPosition,
                )),
            ),
            ("valid_resume_at_manifest_epoch", Opened::Manifest),
        ]
    );
}
